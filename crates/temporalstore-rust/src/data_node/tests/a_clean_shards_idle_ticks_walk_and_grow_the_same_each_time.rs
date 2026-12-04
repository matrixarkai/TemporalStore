// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CLEAN SHARD'S IDLE TICKS DO THE SAME WORK EACH TIME. After every dirty bucket is dumped and
//! the writes stop, each further tick of the shipped loop must walk the block store's directories
//! the same number of times and over the same number of entries, and must grow the index log by
//! the same number of bytes (one meta refresh a second, nothing else). A tick that does more than
//! the one before it is something accumulating on a shard nobody writes to.
//!
//! The counters are process-wide, so run it alone (`--test-threads=1`, as the pinned tests do).
//! It prints the figures it compares (`IDLE_TICKS ...`), which is how the size of one idle meta
//! record is read off.
#![allow(clippy::all)]
use super::*;
use crate::data_node::round_budget::ShardRoundState;
use std::time::Duration;

const SHARD: ShardId = 1;
const IDLE_TICKS: usize = 5;

fn counter(name: &str) -> u64 {
    crate::durability_metrics::snapshot().get(name).copied().unwrap_or_default()
}

#[test]
fn a_clean_shards_idle_ticks_walk_and_grow_the_same_each_time() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "idle-ticks".to_string(),
        shard_uri: "local://idle-ticks/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard: {:?}", response.status);
    for item in 0..300 {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("idle-{item:05}"), value: vec![b'v'; 96] },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    // Every stage, with the byte gate at one byte so the dump runs, until nothing is dirty.
    let options = StorageManagerOptions { min_undumped_wal_bytes: 1, ..StorageManagerOptions::default() };
    let period = Duration::from_millis(30);
    let mut state = ShardRoundState::new(std::time::Instant::now(), period);
    let mut settle = 0;
    loop {
        let (pressure, _) = runtime.storage_manager_pressure_snapshot(SHARD, &options);
        if pressure.dirty_bucket_count == 0 {
            break;
        }
        settle += 1;
        assert!(settle <= 64, "{} dirty buckets left after {settle} ticks", pressure.dirty_bucket_count);
        runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
    }
    assert!(settle > 0, "the fixture was never dirty");

    // The idle phase: no writes. One tick per second, so each one refreshes the index meta.
    let log = runtime.inner.engine.index_log_store();
    let mut rows = Vec::new();
    for tick in 0..IDLE_TICKS {
        std::thread::sleep(Duration::from_millis(1_100));
        runtime.inner.engine.flush_shard_index(SHARD);
        let (log_before, walks_before, entries_before, trash_before) = (
            log.log_len_bytes_unflushed(SHARD),
            counter("block_store_root_dir_walk"),
            counter("block_store_root_dir_entries"),
            counter("block_store_trash_dir_walk"),
        );
        runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
        runtime.inner.engine.flush_shard_index(SHARD);
        rows.push((
            tick,
            log.log_len_bytes_unflushed(SHARD) - log_before,
            counter("block_store_root_dir_walk") - walks_before,
            counter("block_store_root_dir_entries") - entries_before,
            counter("block_store_trash_dir_walk") - trash_before,
        ));
    }
    for (tick, growth, walks, entries, trash) in &rows {
        eprintln!("IDLE_TICKS tick={tick} index_log_growth_bytes={growth} root_walks={walks} root_entries={entries} trash_walks={trash}");
    }
    // NON-VACUITY: the loop really ran its stages and the meta refreshed on the first idle tick.
    assert!(rows[0].1 > 0, "the first idle tick appended nothing: {rows:?}");
    // The first idle tick is the reference (the state after settling); each later one matches it.
    let (_, growth, walks, entries, trash) = rows[1];
    for row in &rows[2..] {
        assert_eq!(row.1, growth, "an idle tick grew the index log by a different amount: {rows:?}");
        assert_eq!(row.2, walks, "an idle tick walked the store root a different number of times: {rows:?}");
        assert_eq!(row.3, entries, "an idle tick walked a different number of root entries: {rows:?}");
        assert_eq!(row.4, trash, "an idle tick walked the trash a different number of times: {rows:?}");
    }
}
