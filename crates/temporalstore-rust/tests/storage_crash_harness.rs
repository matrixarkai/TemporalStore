// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::process::Command;

use serde::Deserialize;
use temporalstore_rust::StorageRecoveryReport;

#[derive(Debug, Deserialize)]
struct CrashHarnessSummary {
    before_value: Option<String>,
    after_value: Option<String>,
    recovery: StorageRecoveryReport,
}

fn assert_index_only(dir: &std::path::Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        assert!(
            !name.contains("manifest")
                && !name.starts_with("slab-index-")
                && name != ".block_segment_identity_v2",
            "unexpected metadata file {path:?}"
        );
        if entry.file_type().unwrap().is_dir() {
            assert_index_only(&path);
        }
    }
}

#[test]
fn storage_crash_harness_recovers_after_abrupt_process_abort() {
    // Asserts an artefact of the two-copy placement (a block segment on disk, a per-write index-log
    // delta, an advancing index-log sequence). The single-copy placement has none of them by design,
    // and has its own crash tests in `engine/tests/sync_value_once.rs`.
    let bin = env!("CARGO_BIN_EXE_storage_crash_harness");
    let dir = tempfile::tempdir().unwrap();

    let aborted = Command::new(bin)
        .env("TS_SYNC_VALUE_ONCE", "0")
        .args([
            "--root",
            dir.path().to_str().unwrap(),
            "--mode",
            "write-abort",
        ])
        .output()
        .expect("write-abort harness should run");
    assert!(
        !aborted.status.success(),
        "write-abort should terminate the process abruptly"
    );
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&aborted.status),
        Some(6),
        "{aborted:?}"
    );
    assert_index_only(dir.path());

    let recovered = Command::new(bin)
        .env("TS_SYNC_VALUE_ONCE", "0")
        .args(["--root", dir.path().to_str().unwrap(), "--mode", "recover"])
        .output()
        .expect("recover harness should run");
    assert!(
        recovered.status.success(),
        "recover failed: stdout={} stderr={}",
        String::from_utf8_lossy(&recovered.stdout),
        String::from_utf8_lossy(&recovered.stderr)
    );

    assert_index_only(dir.path());
    let summary: CrashHarnessSummary =
        serde_json::from_slice(&recovered.stdout).expect("recover output should be JSON");
    assert_eq!(summary.before_value.as_deref(), Some("before-value"));
    assert_eq!(summary.after_value.as_deref(), Some("after-value"));
    assert_eq!(summary.recovery.wal_records, 2);
    // Both data deltas and slab metadata are recorded in the shared index log.
    assert!(summary.recovery.index_log_records > summary.recovery.wal_records);
    assert_eq!(summary.recovery.live_block_slab_ids.len(), 2);
    for id in &summary.recovery.live_block_slab_ids {
        assert!(summary.recovery.active_block_slab_ids.contains(id));
    }
    assert_eq!(summary.recovery.total_block_refs, 2);
    assert_eq!(summary.recovery.readable_block_refs, 2);
    assert!(summary.recovery.all_live_blocks_readable);
    for id in &summary.recovery.live_block_slab_ids {
        assert!(summary.recovery.slab_descriptors.iter().any(|s| s.block_slab_id == *id));
        assert!(summary.recovery.block_slab_reports.iter().any(|s| {
            s.block_slab_id == *id && s.owner_shard_id == Some(1)
        }));
    }
    assert!(summary
        .recovery
        .block_slab_reports
        .iter()
        .all(|report| report.first_error.is_none()));
}

#[test]
fn storage_crash_harness_reports_corrupt_block_after_process_abort() {
    // Asserts an artefact of the two-copy placement (a block segment on disk, a per-write index-log
    // delta, an advancing index-log sequence). The single-copy placement has none of them by design,
    // and has its own crash tests in `engine/tests/sync_value_once.rs`.
    let bin = env!("CARGO_BIN_EXE_storage_crash_harness");
    let dir = tempfile::tempdir().unwrap();

    let aborted = Command::new(bin)
        .env("TS_SYNC_VALUE_ONCE", "0")
        .args([
            "--root",
            dir.path().to_str().unwrap(),
            "--mode",
            "write-abort",
        ])
        .output()
        .expect("write-abort harness should run");
    assert!(
        !aborted.status.success(),
        "write-abort should terminate the process abruptly"
    );
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&aborted.status),
        Some(6),
        "{aborted:?}"
    );
    assert_index_only(dir.path());

    let corrupted = Command::new(bin)
        .env("TS_SYNC_VALUE_ONCE", "0")
        .args([
            "--root",
            dir.path().to_str().unwrap(),
            "--mode",
            "corrupt-page",
        ])
        .output()
        .expect("corrupt-page harness should run");
    assert!(
        corrupted.status.success(),
        "corrupt-page failed: stdout={} stderr={}",
        String::from_utf8_lossy(&corrupted.stdout),
        String::from_utf8_lossy(&corrupted.stderr)
    );

    let recovered = Command::new(bin)
        .env("TS_SYNC_VALUE_ONCE", "0")
        .args(["--root", dir.path().to_str().unwrap(), "--mode", "recover"])
        .output()
        .expect("recover harness should run");
    assert!(
        recovered.status.success(),
        "recover failed: stdout={} stderr={}",
        String::from_utf8_lossy(&recovered.stdout),
        String::from_utf8_lossy(&recovered.stderr)
    );

    assert_index_only(dir.path());
    let summary: CrashHarnessSummary =
        serde_json::from_slice(&recovered.stdout).expect("recover output should be JSON");
    // WHAT THIS TEST IS FOR, which is what its name says: the corrupt block is REPORTED. That is
    // the block of assertions below, and none of it is about what a read answers.
    //
    // This line used to read `assert_eq!(summary.before_value, None)` -- "a corrupt block is a
    // read miss". That was true when a load went to the block store for its answers. It is not
    // the design any more: reconstruction on the default path is the durable base plus a replay
    // of the WAL tail past its anchor (see the header of `delta_index_log_gc.rs`), and the WAL
    // here still holds both records, so `before` comes back from the replay while its block stays
    // corrupt and unreadable. The engine is not hiding the damage -- it reports it below -- it is
    // answering from the log, which is the authority the block only materialises.
    //
    // The old form was also satisfied by ANY absent answer: a shard that failed to load, a
    // harness whose recover mode did nothing, a key that was never written. A test that passes
    // when its own setup dies is the shape that hid a rename for six days in #1639, so assert the
    // value that must be there and say loudly what a miss would and would not prove.
    assert!(
        summary.recovery.wal_records >= 2,
        "the WAL must still hold both records for the replay to serve `before` past its corrupt \
         block -- the report says {} record(s), so this is no longer a test about corruption, it \
         is a test about a truncated WAL",
        summary.recovery.wal_records
    );
    assert_eq!(
        summary.before_value.as_deref(),
        Some("before-value"),
        "`before` must come back from the WAL replay even though the block holding it is corrupt. \
         Getting nothing here would NOT prove the corruption was detected -- it is equally what a \
         shard that never loaded answers. Detection is proved by the unreadable-block-ref \
         assertions below, and those are this test's subject."
    );
    assert_eq!(summary.after_value.as_deref(), Some("after-value"));
    assert_eq!(summary.recovery.total_block_refs, 2);
    assert_eq!(summary.recovery.live_block_slab_ids.len(), 2);
    assert_eq!(summary.recovery.readable_block_refs, 1);
    assert!(!summary.recovery.all_live_blocks_readable);
    assert_eq!(summary.recovery.unreadable_block_refs.len(), 1);
    assert_eq!(
        summary.recovery.unreadable_block_refs[0].block_slab_id,
        summary.recovery.live_block_slab_ids[0]
    );
    for id in &summary.recovery.live_block_slab_ids {
        assert!(summary.recovery.slab_descriptors.iter().any(|s| s.block_slab_id == *id));
        assert!(summary.recovery.block_slab_reports.iter().any(|s| {
            s.block_slab_id == *id && s.owner_shard_id == Some(1)
        }));
    }
    assert!(summary
        .recovery
        .block_slab_reports
        .iter()
        .any(|report| report.first_error.is_some()));
    assert!(
        summary.recovery.unreadable_block_refs[0]
            .error
            .contains("checksum")
            || summary.recovery.unreadable_block_refs[0]
                .error
                .contains("corrupt page envelope")
    );
}
