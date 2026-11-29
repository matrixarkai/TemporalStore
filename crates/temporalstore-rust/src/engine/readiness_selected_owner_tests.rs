// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

struct ReleaseOwner(Option<mpsc::Sender<()>>);

impl Drop for ReleaseOwner {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

#[test]
fn readiness_for_one_shard_does_not_wait_for_an_unrelated_owner() {
    let directory = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        directory.path().join("cache"),
        directory.path().join("blocks"),
        directory.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.load_shard(2);
    for shard_id in [1, 2] {
        assert!(engine.execute(ExecuteRequest {
            shard_id,
            command: Command::StringSet {
                key: "readiness-record".into(),
                value: vec![shard_id as u8; 32],
            },
        }).status.ok);
    }

    // Also retain the unloaded-shard fallback, without sampling other owners.
    for selected in [1, 9] {
        let expected = engine.storage_production_readiness_report(selected);
        let held = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let release = ReleaseOwner(Some(release_tx));
            let engine_ref = &engine;
            let held_ref = &held;
            let owner = scope.spawn(move || {
                engine_ref.shards.with_state_mut(2, |state| {
                    assert!(state.is_some());
                    held_ref.store(true, Ordering::SeqCst);
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(10))
                        .expect("owner release must be explicit, not the watchdog");
                    held_ref.store(false, Ordering::SeqCst);
                });
            });
            entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            let (report_tx, report_rx) = mpsc::channel();
            let engine_ref = &engine;
            let reporter = scope.spawn(move || {
                report_tx.send(engine_ref.storage_production_readiness_report(selected)).unwrap();
            });
            let before_release = report_rx.recv_timeout(Duration::from_secs(3));
            let still_held = held.load(Ordering::SeqCst);
            drop(release);
            owner.join().unwrap();
            reporter.join().unwrap();

            assert!(still_held, "completion must precede owner release");
            let actual = before_release.expect("report must not sample the unrelated owner");
            assert_eq!(actual.shard_id, selected);
            assert_eq!(actual.production_ready, expected.production_ready);
            assert_eq!(actual.blockers, expected.blockers);
            assert_eq!(actual.warnings, expected.warnings);
            assert_eq!(actual.dirty_bucket_count, expected.dirty_bucket_count);
            assert_eq!(actual.undumped_wal_records, expected.undumped_wal_records);
            assert_eq!(actual.cache_memory_bytes, expected.cache_memory_bytes);
            assert_eq!(actual.cache_disk_bytes, expected.cache_disk_bytes);
            assert_eq!(actual.block_store_bytes_written, expected.block_store_bytes_written);
        });
    }
}
