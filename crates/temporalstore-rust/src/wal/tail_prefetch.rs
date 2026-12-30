// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Read-fault the already reserved local WAL tail away from the append thread.

use std::ffi::{c_int, c_void};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, OnceLock};

const MIN_PREFETCH_BYTES: u64 = 1024 * 1024;
const MAX_PREFETCH_BYTES: u64 = 16 * 1024 * 1024;
const PROT_READ: c_int = 1;
const MAP_SHARED: c_int = 1;
const MADV_POPULATE_READ: c_int = 22;

unsafe extern "C" {
    fn getpagesize() -> c_int;
    fn mmap(
        address: *mut c_void,
        len: usize,
        protection: c_int,
        flags: c_int,
        fd: c_int,
        offset: i64,
    ) -> *mut c_void;
    fn madvise(address: *mut c_void, len: usize, advice: c_int) -> c_int;
    fn munmap(address: *mut c_void, len: usize) -> c_int;
}

struct Tail {
    path: PathBuf,
    start: u64,
    end: u64,
}

static WORKER: OnceLock<Option<mpsc::SyncSender<Tail>>> = OnceLock::new();
static ENABLED: OnceLock<bool> = OnceLock::new();

pub(super) fn schedule(path: &Path, written_end: u64, physical_end: u64) {
    if physical_end.saturating_sub(written_end) < MIN_PREFETCH_BYTES
        || !crate::env_flag::startup_value(&ENABLED, || {
            crate::env_flag::env_bool("TS_WAL_PREFETCH_TAIL", false)
        })
    {
        return;
    }
    let worker = WORKER.get_or_init(|| {
        // No queue: when a prefetch is in flight, another append can skip the hint.
        let (sender, receiver) = mpsc::sync_channel::<Tail>(0);
        std::thread::Builder::new()
            .name("wal-tail-prefetch".into())
            .spawn(move || {
                while let Ok(tail) = receiver.recv() {
                    populate(tail);
                }
            })
            .ok()
            .map(|_| sender)
    });
    if let Some(worker) = worker {
        let _ = worker.try_send(Tail {
            path: path.to_path_buf(),
            start: written_end,
            end: physical_end,
        });
    }
}

fn populate(tail: Tail) {
    let Ok(file) = File::open(tail.path) else {
        return;
    };
    let Ok(metadata) = file.metadata() else {
        return;
    };
    if !metadata.is_file() {
        return;
    }
    let page = unsafe { getpagesize() } as u64;
    let start = tail.start.div_ceil(page) * page;
    let end = tail.end.min(metadata.len()) / page * page;
    let length = end.saturating_sub(start).min(MAX_PREFETCH_BYTES) as usize;
    if length < MIN_PREFETCH_BYTES as usize {
        return;
    }
    let Ok(offset) = i64::try_from(start) else {
        return;
    };
    // The mapping is never dereferenced. If a rollover truncates it during the
    // hint, madvise returns an error instead of accessing the mapping in Rust.
    unsafe {
        let address = mmap(
            std::ptr::null_mut(),
            length,
            PROT_READ,
            MAP_SHARED,
            file.as_raw_fd(),
            offset,
        );
        if address as isize != -1 {
            if madvise(address, length, MADV_POPULATE_READ) == 0 {
                crate::durability_metrics::record_scan("wal_tail_prefetch_bytes", length as u64);
            }
            munmap(address, length);
        }
    }
}
