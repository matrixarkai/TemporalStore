// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE PREPARE STEP REFRESHES THE INDEX META ABOUT ONCE A SECOND. The first prepare appends one
//! meta record to the shard's index log (version bumped, timestamp stamped, nothing else changed),
//! a prepare inside the next second appends none, and one after it appends another. A restart over
//! a log that carries those records must still find every key.
#![allow(clippy::all)]
use super::*;
use crate::data_node::round_budget::ShardRoundState;
use std::time::Duration;

const SHARD: ShardId = 1;
const KEYS: usize = 300;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "meta-refresh".to_string(),
        shard_uri: "local://meta-refresh/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    engine
}

fn value_for(item: usize) -> Vec<u8> {
    format!("meta-value-{item:05}-{}", "m".repeat(48)).into_bytes()
}

fn runtime_over(engine: TemporalEngine) -> DataNodeRuntime {
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    )
}

/// Only prepare runs, so the index log moves by the meta refresh alone.
fn prepare_only() -> StorageManagerOptions {
    StorageManagerOptions {
        enable_prepare: true,
        enable_wal_reclaim: false,
        enable_expire: false,
        enable_evict: false,
        enable_block_gc: false,
        enable_index_gc: false,
        enable_block_compaction: false,
        enable_metrics_reap: false,
        ..StorageManagerOptions::default()
    }
}

/// Planted fault: refreshing on every prepare appends a record on the second tick and turns this
/// red; never refreshing leaves the first tick without one.
#[test]
fn the_prepare_step_refreshes_the_index_meta_once_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_over(open(dir.path()));
    let options = prepare_only();
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let log = runtime.inner.engine.index_log_store();
    let length = || {
        runtime.inner.engine.flush_shard_index(SHARD);
        log.log_len_bytes_unflushed(SHARD)
    };

    let before = length();
    runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
    let after_first = length();
    assert!(after_first > before, "the first prepare appended no meta record ({before} -> {after_first})");

    runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
    assert_eq!(length(), after_first, "a prepare inside the same second appended another meta record");

    std::thread::sleep(Duration::from_millis(1_100));
    runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
    assert!(length() > after_first, "a prepare more than a second later appended no meta record");
}

/// A RESTART OVER A LOG WITH REFRESHED META FINDS EVERY KEY. Writes, then ticks of the shipped loop
/// spread over two seconds (three meta refreshes) with more writes between them, the index flushed,
/// then a reopen over the same files reads every key back. Planted fault: a refresh that moves the
/// recorded dumped log sequence past every record makes the reopen skip the log, and keys come back
/// missing.
#[test]
fn a_restart_after_meta_refreshes_finds_every_value() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_over(open(dir.path()));
    let write = |from: usize, to: usize| {
        for item in from..to {
            let response = runtime.inner.engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: format!("meta-key-{item:05}"), value: value_for(item) },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
    };
    let options = StorageManagerOptions::default();
    let period = Duration::from_secs(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let before = runtime.stats().storage_manager_prepare_runs;
    for third in 0..3 {
        write(third * KEYS / 3, (third + 1) * KEYS / 3);
        runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
        if third < 2 {
            std::thread::sleep(Duration::from_millis(1_050));
        }
    }
    assert_eq!(runtime.stats().storage_manager_prepare_runs - before, 3, "CONTROL: three prepares ran");
    runtime.inner.engine.flush_shard_index(SHARD);
    drop(runtime);

    let reopened = open(dir.path());
    for item in 0..KEYS {
        let response = reopened.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: format!("meta-key-{item:05}") },
        });
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } => {
                assert_eq!(bytes, value_for(item), "key {item} came back wrong after the restart")
            }
            other => panic!("key {item} is missing after the restart: {other:?} {:?}", response.status),
        }
    }
}
