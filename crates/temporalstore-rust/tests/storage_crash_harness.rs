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
        assert!(summary
            .recovery
            .slab_descriptors
            .iter()
            .any(|s| s.block_slab_id == *id));
        assert!(summary
            .recovery
            .block_slab_reports
            .iter()
            .any(|s| { s.block_slab_id == *id && s.owner_shard_id == Some(1) }));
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
    // Replay repairs the live references. The physical scan must still report
    // the checksum failure on the original slab.
    let report = &summary.recovery;
    assert!(report.wal_records >= 2);
    assert_eq!(summary.before_value.as_deref(), Some("before-value"));
    assert_eq!(summary.after_value.as_deref(), Some("after-value"));
    assert_eq!(report.total_block_refs, 2);
    assert_eq!(report.readable_block_refs, 2);
    assert!(report.all_live_blocks_readable);
    assert!(report.unreadable_block_refs.is_empty());
    let mut owned: Vec<_> = report
        .block_slab_reports
        .iter()
        .filter(|s| s.owner_shard_id == Some(1))
        .collect();
    owned.sort_by_key(|s| s.block_slab_id);
    assert_eq!(owned.len(), 2);
    let error = owned[0].first_error.as_deref().expect("damaged slab");
    assert!(
        error.contains("checksum") || error.contains("corrupt page envelope"),
        "{error}"
    );
    assert!(owned[0].has_corruption);
    assert!(owned[1].first_error.is_none());
    assert_eq!(report.live_block_slab_ids, vec![owned[1].block_slab_id]);
}
