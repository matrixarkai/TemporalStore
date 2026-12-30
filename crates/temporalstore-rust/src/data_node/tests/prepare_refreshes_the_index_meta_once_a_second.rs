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

#[test]
fn matrixobject_prepare_retries_a_failed_queue_before_advancing_meta() {
    use crate::data_node::runtime_storage::tick_probe::FAIL_NEXT_PREPARE;
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    use std::time::Instant;

    struct Mounted(SharedRoots);
    impl Drop for Mounted {
        fn drop(&mut self) {
            FAIL_NEXT_PREPARE.with(|next| next.set(None));
            stop_shared_roots(&self.0);
        }
    }
    let backend = crate::served_storage::tests::matrixobject();
    let mount = |dir: &std::path::Path| {
        let roots = SharedRoots::under(&dir.join("indexes"), &dir.join("blocks"));
        serve_shared_roots(&roots, backend.clone(), "prepare/").unwrap();
        Mounted(roots)
    };
    let _flusher = crate::index_log::flusher_in_test(false);
    let (base, frontier) = {
        let dir = tempfile::tempdir().unwrap();
        let _mounted = mount(dir.path());
        let runtime = runtime_over(open(dir.path()));
        let log = runtime.inner.engine.index_log_store();
        let options = prepare_only();
        let period = Duration::from_secs(30);
        let mut state = ShardRoundState::new(Instant::now(), period);
        let tick = |state: &mut ShardRoundState| {
            runtime.run_storage_manager_tick(SHARD, &options, state, period);
        };
        // Provision the writer before counting refreshes. Its initial slab
        // catalog has its own durable meta records.
        runtime.inner.engine.block_store().prepare_next_slab_for_shard(
            SHARD, crate::storage_config::effective_block_slab_target_bytes(),
        ).unwrap();
        log.commit_queued(SHARD).unwrap();
        let base = log.last_sequence_unflushed(SHARD);
        let frontier = log.dumped_wal_sequence(SHARD).unwrap();
        FAIL_NEXT_PREPARE.with(|next| next.set(Some(SHARD)));
        tick(&mut state);
        assert!(state.last_index_meta_refresh.is_none());
        assert_eq!(runtime.inner.stats.lock().unwrap().storage_manager_prepare_failures, 1);
        assert_eq!(log.last_sequence_unflushed(SHARD), base);
        let written = log.log_len_bytes_unflushed(SHARD);
        {
            let _queued = crate::index_log::group_write_in_test(true);
            tick(&mut state);
            assert!(state.last_index_meta_refresh.is_some());
            assert_eq!(log.last_sequence_unflushed(SHARD), base + 1);
            assert_eq!(log.log_len_bytes_unflushed(SHARD), written);
        }
        // Force the next refresh through the existing pending frame first.
        let _inline = crate::index_log::group_write_in_test(false);
        runtime.inner.engine.expire_prepare_refresh_for_test(SHARD);
        crate::index_log::fail_next_pending_index_write_for_test();
        tick(&mut state);
        assert_eq!(log.log_len_bytes_unflushed(SHARD), written);
        assert_eq!(log.last_sequence_unflushed(SHARD), base + 1);
        assert_eq!(runtime.inner.stats.lock().unwrap().storage_manager_prepare_failures, 2);
        // The failed attempt must not throttle the immediate retry.
        tick(&mut state);
        log.commit_queued(SHARD).unwrap();
        assert_eq!(log.last_sequence_unflushed(SHARD), base + 2);
        (base, frontier)
    };
    let fresh = tempfile::tempdir().unwrap();
    let _mounted = mount(fresh.path());
    // Inspect the recovered queue before owner adoption appends its slab catalog.
    let log = crate::index_log::LocalIndexLogStore::new(fresh.path().join("indexes/indexlogs"));
    let records = log.read_delta_records(SHARD, base).unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].sequence, base + 1);
    assert_eq!(records[1].sequence, base + 2);
    let first = records[0].meta.as_ref().unwrap();
    let second = records[1].meta.as_ref().unwrap();
    assert_eq!(second.version, first.version + 1);
    assert!(first.timestamp_ms > 0 && second.timestamp_ms >= first.timestamp_ms);
    assert_eq!(log.dumped_wal_sequence(SHARD).unwrap(), frontier);
    drop(log);
    let reopened = open(fresh.path());
    assert_eq!(reopened.index_log_store().dumped_wal_sequence(SHARD).unwrap(), frontier);
}

#[test]
fn prepare_refresh_uses_whole_milliseconds_and_a_strict_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let log = engine.index_log_store();
    let base = log.last_sequence_unflushed(SHARD);
    let start = std::time::Instant::now();
    let refresh = |us| engine.refresh_prepare_meta_at(SHARD, start + Duration::from_micros(us)).unwrap();
    assert_eq!(refresh(0), Some(start));
    assert_eq!(refresh(1_000_000), Some(start));
    assert_eq!(refresh(1_000_999), Some(start));
    assert_eq!(log.last_sequence_unflushed(SHARD), base + 1);
    let next = start + Duration::from_millis(1_001);
    assert_eq!(refresh(1_001_000), Some(next));
    assert_eq!(refresh(0), Some(next));
    assert_eq!(log.last_sequence_unflushed(SHARD), base + 2);
}
