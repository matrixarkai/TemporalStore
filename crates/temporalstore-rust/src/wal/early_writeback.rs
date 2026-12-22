// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Start writeback of completed local WAL ranges ahead of the sealing barrier.

use std::ffi::c_int;
use std::fs::File;
use std::os::fd::AsRawFd;
use std::sync::{mpsc, OnceLock};

const CHUNK: u64 = 32 * 1024 * 1024;
const SYNC_FILE_RANGE_WRITE: c_int = 2;

unsafe extern "C" {
    fn sync_file_range(fd: c_int, offset: i64, count: i64, flags: c_int) -> c_int;
}

struct Range {
    file: File,
    start: i64,
    len: i64,
}

static WORKER: OnceLock<Option<mpsc::SyncSender<Range>>> = OnceLock::new();
static ENABLED: OnceLock<bool> = OnceLock::new();

pub(super) fn schedule(file: &File, append_start: u64, append_end: u64) {
    let start = append_start / CHUNK * CHUNK;
    let end = append_end / CHUNK * CHUNK;
    if start >= end
        || !crate::env_flag::startup_value(&ENABLED, || {
            crate::env_flag::env_bool("TS_WAL_EARLY_WRITEBACK", false)
        })
    {
        return;
    }
    let (Ok(start), Ok(len)) = (i64::try_from(start), i64::try_from(end - start)) else {
        return;
    };
    let worker = WORKER.get_or_init(|| {
        // At most one hint can be in flight. Rollover still syncs the entire piece
        // if the worker is busy, a filesystem rejects the hint, or a hint is skipped.
        let (sender, receiver) = mpsc::sync_channel::<Range>(0);
        std::thread::Builder::new()
            .name("wal-early-writeback".into())
            .spawn(move || {
                while let Ok(range) = receiver.recv() {
                    // The cloned handle identifies this inode even if it rolls
                    // before the worker runs. The hint never extends the file.
                    let result = unsafe {
                        sync_file_range(
                            range.file.as_raw_fd(),
                            range.start,
                            range.len,
                            SYNC_FILE_RANGE_WRITE,
                        )
                    };
                    if result == 0 {
                        crate::durability_metrics::record_scan(
                            "wal_early_writeback_bytes",
                            range.len as u64,
                        );
                    }
                }
            })
            .ok()
            .map(|_| sender)
    });
    if let Some(worker) = worker {
        if let Ok(file) = file.try_clone() {
            let _ = worker.try_send(Range { file, start, len });
        }
    }
}
