// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::engine::shard_guard::{measure_shard_locks_if_unmeasured, ShardLockDiagnostics};
use std::sync::OnceLock;
use std::time::Instant;

#[derive(Clone, Debug)]
struct Observation {
    shard_id: u64,
    stage: &'static str,
    elapsed_ns: u64,
    unwound: bool,
    locks: Option<ShardLockDiagnostics>,
}

fn enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = FORCE.with(std::cell::Cell::get) {
        return enabled;
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("TS_MAINTENANCE_LOCK_DIAGNOSTICS")
            .is_ok_and(|value| value == "1" || value.eq_ignore_ascii_case("true"))
    })
}

/// Scope this on the thread doing the work, not around dispatch to another worker.
/// Covers shard-owner/registry and synchronous WAL writer/admission guards on this worker.
/// Spawned flush workers, coordinator condition waits and other stream locks are separate.
pub(super) fn measure<R>(shard_id: u64, stage: &'static str, run: impl FnOnce() -> R) -> R {
    if !enabled() {
        return run();
    }
    let started = Instant::now();
    let (outcome, locks) = measure_shard_locks_if_unmeasured(|| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(run))
    });
    let observation = Observation {
        shard_id,
        stage,
        elapsed_ns: started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
        unwound: outcome.is_err(),
        locks,
    };
    emit(observation);
    match outcome {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

fn emit(observation: Observation) {
    #[cfg(test)]
    if CAPTURE.with(|slot| {
        if let Some(rows) = slot.borrow_mut().as_mut() {
            rows.push(observation.clone());
            true
        } else {
            false
        }
    }) {
        return;
    }
    tracing::info!(
        target: "maintenance_lock_measurements",
        shard_id = observation.shard_id,
        stage = observation.stage,
        elapsed_ns = observation.elapsed_ns,
        unwound = observation.unwound,
        worker = ?std::thread::current().id(),
        scope = "shard_owner_registry_wal_writer_admission",
        measurements_available = observation.locks.is_some(),
        locks = ?observation.locks,
        "maintenance worker lock measurements"
    );
}

#[cfg(test)]
thread_local! {
    static FORCE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    static CAPTURE: std::cell::RefCell<Option<Vec<Observation>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn capture<R>(enabled: bool, run: impl FnOnce() -> R) -> (R, Vec<Observation>) {
    assert!(CAPTURE.with(|slot| slot.borrow().is_none()));
    let previous = FORCE.with(|force| force.replace(Some(enabled)));
    CAPTURE.with(|slot| *slot.borrow_mut() = Some(Vec::new()));
    struct Reset(Option<bool>);
    impl Drop for Reset {
        fn drop(&mut self) {
            FORCE.with(|force| force.set(self.0));
            CAPTURE.with(|slot| drop(slot.borrow_mut().take()));
        }
    }
    let reset = Reset(previous);
    let value = run();
    let rows = CAPTURE.with(|slot| slot.borrow_mut().take().unwrap());
    drop(reset);
    (value, rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::shard_guard::{measure_shard_locks, ShardLockSite};
    use crate::engine::TemporalEngine;

    fn engine(root: &std::path::Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        engine.load_shard(1);
        engine
    }

    #[test]
    fn disabled_worker_measurement_returns_the_result_without_a_report() {
        let (value, rows) = capture(false, || measure(1, "expire", || 17));
        assert_eq!(value, 17);
        assert!(rows.is_empty());
    }

    #[test]
    fn a_real_worker_reports_its_owner_lock_while_the_dispatching_thread_observes_none() {
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(engine(dir.path()));
        let ((released, rows), parent) = measure_shard_locks(|| {
            std::thread::spawn(move || capture(true, || {
                measure(1, "reclaim_index", || engine.released_bucket_index_buckets(1))
            })).join().unwrap()
        });
        assert!(released.is_empty());
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].shard_id, rows[0].stage), (1, "reclaim_index"));
        let worker = rows[0].locks.as_ref().unwrap().times(ShardLockSite::OwnerAccess, false);
        assert!(worker.acquired > 0);
        assert_eq!(worker.wait_buckets.iter().sum::<u64>(), worker.acquired);
        assert_eq!(worker.hold_buckets.iter().sum::<u64>(), worker.acquired);
        assert_eq!(parent.times(ShardLockSite::OwnerAccess, false).acquired, 0);
    }

    #[test]
    fn a_worker_report_attributes_a_real_wal_append_to_the_worker_not_dispatcher() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let ((sequence, rows), parent) = measure_shard_locks(|| {
            std::thread::spawn(move || {
                let store = crate::wal::LocalWriteAheadLogStore::new(root);
                let result = capture(true, || measure(1, "wal_append_probe", || {
                    store.append_with_sync(1, crate::types::Command::StringSet {
                        key: "worker".into(), value: b"value".to_vec(),
                    }, false).unwrap().sequence
                }));
                store.flush(1).unwrap();
                result
            }).join().unwrap()
        });
        assert_eq!(sequence, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].shard_id, rows[0].stage), (1, "wal_append_probe"));
        let worker = rows[0].locks.as_ref().unwrap().times(ShardLockSite::WalWriter, true);
        assert!(worker.acquired > 0);
        assert_eq!(worker.hold_buckets.iter().sum::<u64>(), worker.acquired);
        assert_eq!(parent.times(ShardLockSite::WalWriter, true).acquired, 0);
        assert_eq!(parent.times(ShardLockSite::WalBufferedAdmission, true).acquired, 0);
        let reopened = crate::wal::LocalWriteAheadLogStore::new(dir.path());
        let (records, truncated) = reopened.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(!truncated);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1.command, Some(crate::types::Command::StringSet {
            key: "worker".into(), value: b"value".to_vec(),
        }));
    }

    #[test]
    fn an_existing_scope_is_explicitly_unavailable_at_the_inner_stage_not_zero() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        let ((released, rows), outer) = measure_shard_locks(|| capture(true, || {
            measure(1, "reap_metrics", || engine.released_bucket_index_buckets(1))
        }));
        assert!(released.is_empty());
        assert_eq!(rows.len(), 1);
        assert!(rows[0].locks.is_none());
        assert!(outer.times(ShardLockSite::OwnerAccess, false).acquired > 0);
    }

    #[test]
    fn a_failed_worker_resets_measurement_before_the_next_stage() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        let panic_payload = std::sync::Arc::new(());
        let expected_payload = panic_payload.clone();
        let (value, rows) = capture(true, || {
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                measure(1, "compact_pages", || {
                    assert!(engine.released_bucket_index_buckets(1).is_empty());
                    std::panic::panic_any(panic_payload);
                })
            }));
            let actual = failed.unwrap_err().downcast::<std::sync::Arc<()>>().unwrap();
            assert!(std::sync::Arc::ptr_eq(&actual, &expected_payload));
            measure(1, "reap_metrics", || 9)
        });
        assert_eq!(value, 9);
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].stage, rows[0].unwound), ("compact_pages", true));
        assert!(rows[0].locks.as_ref().unwrap().times(ShardLockSite::OwnerAccess, false).acquired > 0);
        assert_eq!((rows[1].stage, rows[1].unwound), ("reap_metrics", false));
        assert!(rows[0].locks.is_some());
        assert!(rows[1].locks.is_some());
    }

    #[test]
    fn the_real_quiet_tick_emits_each_enabled_stage_in_execution_order() {
        use crate::data_node::{DataNodeRuntime, DataNodeRuntimeOptions, StorageManagerOptions};
        use crate::data_node::round_budget::ShardRoundState;

        let dir = tempfile::tempdir().unwrap();
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine(dir.path()), DataNodeRuntimeOptions {
                worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
            },
        );
        let options = StorageManagerOptions {
            enable_prepare: false,
            enable_wal_reclaim: true,
            enable_expire: true,
            enable_evict: true,
            enable_block_gc: true,
            enable_index_gc: true,
            enable_block_compaction: true,
            enable_metrics_reap: true,
            ..StorageManagerOptions::default()
        };
        let period = std::time::Duration::from_secs(60);
        let mut state = ShardRoundState::new(Instant::now(), period);
        let (_, rows) = capture(true, || {
            runtime.run_storage_manager_tick(1, &options, &mut state, period)
        });
        assert_eq!(rows.iter().map(|row| row.stage).collect::<Vec<_>>(), [
            "slab_tally_refresh", "reclaim_wal", "expire", "evict", "reclaim_page", "reclaim_index",
            "compact_pages", "reap_metrics",
        ]);
        assert!(rows.iter().all(|row| row.shard_id == 1 && row.locks.is_some()));
    }
}
