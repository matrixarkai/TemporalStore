// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LOG GATE ANSWERS FROM COUNTERS FROM THE MOMENT A SHARD IS LOADED. The undumped byte figure is
//! read from the log writer's byte marks; a shard just reopened has none until this process appends,
//! and the figure read `None`, so the tick's write-ahead-log gate fell back to its period while the
//! log a previous process left undumped sat there. The load seeds the undumped counter from the log
//! on disk above the replay start; that seed is now the answer when no mark exists.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "log-gate-reopen".to_string(),
        shard_uri: "local://log-gate-reopen/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

/// Write without dumping, reopen, and ask before any append. Planted fault: answering `None` when
/// the writer has no mark (the old behaviour) leaves the gate on its period and turns this red.
#[test]
fn a_reopened_shard_reports_its_undumped_log_before_any_append() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        for item in 0..200 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("gate-{item:04}"), value: vec![b'v'; 96] },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    assert!(
        runtime.inner.engine.oldest_dirty_claim(1).is_some(),
        "CONTROL: the replayed tail left no dirty bucket with a log claim"
    );
    let (records, bytes) = runtime
        .undumped_wal_from_counters(1)
        .expect("a reopened shard's undumped log must be known from its counters before any append");
    assert!(records > 0, "the replayed tail counts no undumped records");
    assert!(bytes > 0, "the replayed tail counts no undumped bytes");
    let options = StorageManagerOptions { min_undumped_wal_bytes: 1, ..StorageManagerOptions::default() };
    assert!(
        matches!(runtime.wal_slot_gate(1, &options), crate::data_node::runtime_storage::SlotGate::Counter(true)),
        "with the byte gate at one byte, the reopened shard's log gate must open by its counters"
    );
}

#[test]
fn a_missing_claim_on_a_dirty_shard_keeps_the_periodic_check() {
    use crate::data_node::runtime_storage::SlotGate;
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let engine = &runtime.inner.engine;
    let mut options = StorageManagerOptions { enable_wal_reclaim: true, ..Default::default() };
    assert_eq!(runtime.undumped_wal_from_counters(1), Some((0, 0)));
    assert!(matches!(runtime.wal_slot_gate(1, &options), SlotGate::Counter(false)));
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "gate".to_string(), value: vec![1; 96] },
    });
    assert!(response.status.ok);
    engine.write_ahead_log_store().flush(1).unwrap();
    assert!(engine.oldest_dirty_claim(1).is_some());
    engine.clear_claim_gauge_for_test(1);
    assert!(engine.dirty_bucket_count(1) > 0);
    assert_eq!(runtime.undumped_wal_from_counters(1), None);
    assert!(matches!(runtime.wal_slot_gate(1, &options), SlotGate::Period));
    options.enable_wal_reclaim = false;
    assert!(matches!(runtime.wal_slot_gate(1, &options), SlotGate::Counter(false)));
}

#[test]
fn metrics_keep_wal_position_and_claim_bytes_together_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    for reopened in [false, true] {
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            open(dir.path()),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
        );
        let engine = &runtime.inner.engine;
        let wal = engine.write_ahead_log_store();
        let options = StorageManagerOptions { reap_metrics_max_buckets_per_round: 0, ..Default::default() };
        for index in 0..=8 {
            if index > 0 {
                assert!(engine.execute(ExecuteRequest {
                    shard_id: 1, command: Command::StringSet {
                        key: format!("metrics-{reopened}-{index}"), value: vec![7; index * 37],
                    },
                }).status.ok);
                wal.flush(1).unwrap();
            }
            let expected = runtime.undumped_wal_from_counters(1).unwrap();
            let before = wal.stats_without_rescan(1);
            let sample = runtime.metrics_reap_step(1, &options);
            assert_eq!(sample.wal.stats_full_scans, before.stats_full_scans);
            assert_eq!(sample.wal.last_sequence, before.last_sequence);
            assert_eq!((sample.undumped_wal_records, sample.wal_bytes), expected);
            if index > 0 || reopened {
                assert!(sample.undumped_wal_records > 0 && sample.wal_bytes > 0);
            } else {
                assert_eq!(expected, (0, 0));
            }
        }
    }
}
