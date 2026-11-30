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
