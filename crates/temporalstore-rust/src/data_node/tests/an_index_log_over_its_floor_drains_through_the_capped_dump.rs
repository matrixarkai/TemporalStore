// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AN INDEX LOG OVER ITS FLOOR IS DRAINED BY THE RECLAIM_WAL STAGE'S CAPPED DUMP.
//!
//! The index log is truncated only up to the dump frontier, so once it reaches max(1 MiB, the last
//! image) a dump must be taken whatever the write-ahead log's gate says. The reclaim_wal stage
//! now takes that dump itself, under its per-round bucket cap, so it no longer depends on an
//! uncapped dump of the whole dirty set elsewhere.
//!
//! Here the shard is filled until its index log passes the floor, with the write-ahead log's
//! gate at its shipped values (closed: far below 128 MiB, the record arm off). Writes then stop,
//! and rounds run with a small cap. The reclaim_wal stage must dump under the index log's
//! reason, never more than the cap per round, and the log must be back under its floor, with the
//! gauge reading zero, within ceil(dirty / cap) rounds.
//!
//! Planted fault: `TS_PLANT_NO_INDEX_LOG_TRIGGER` removes the trigger from the reclaim_wal stage,
//! which must turn this red.
#![allow(clippy::all)]
use super::*;

const LAST_BUCKET: u32 = 63;
const CAP: usize = 8;
const BATCH: usize = 2_000;
const MAX_KEYS: usize = 400_000;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "index-log-drain".to_string(),
        shard_uri: "local://index-log-drain/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

#[test]
fn an_index_log_over_its_floor_drains_through_the_capped_dump_once_writes_stop() {
    let floor = crate::engine::reports::DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD;
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let engine = &runtime.inner.engine;
    let mut written = 0usize;
    while engine.index_log_store().log_len_bytes(1) < floor {
        assert!(written < MAX_KEYS, "{written} keys left the index log at {} bytes, under {floor}",
            engine.index_log_store().log_len_bytes(1));
        for item in written..written + BATCH {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("ixdrain-{item:06}"), value: vec![3; 64] },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
        written += BATCH;
        engine.flush_shard_index(1);
    }
    let start_log = engine.index_log_store().log_len_bytes(1);
    // NON-VACUITY: no dump has been taken, so the floor is the fixed 1 MiB and the log is past it.
    assert_eq!(engine.latest_bucket_dump_image_bytes(1), 0, "a dump ran during the fill");
    assert!(start_log >= floor);

    // The shipped options: the write-ahead log's gate stays closed, so only the index log can ask.
    let options = StorageManagerOptions { max_dump_buckets_per_round: CAP, ..StorageManagerOptions::default() };
    let mut report = runtime.run_storage_manager_once(1, options.clone());
    assert!(report.status.ok, "{report:?}");
    let dirty = report.pressure.dirty_bucket_count;
    assert!(dirty > CAP, "the fill must leave more dirty buckets ({dirty}) than one round's cap ({CAP})");
    let bound = (dirty + CAP - 1) / CAP;
    let mut rounds = 1usize;
    let mut dumped_buckets = runtime.stats().storage_manager_dump_buckets;
    assert!(dumped_buckets as usize <= CAP, "round 1 dumped {dumped_buckets} buckets past the cap {CAP}");
    let mut trail = vec![(engine.index_log_store().log_len_bytes(1), runtime.stats().storage_manager_index_log_bytes_over_floor)];
    while runtime.stats().storage_manager_index_log_bytes_over_floor > 0 || rounds == 1 {
        assert!(rounds <= bound + 1, "the index log is still over its floor after {rounds} rounds \
            (dirty {dirty}, cap {CAP}, bound {bound}); (log bytes, over floor) per round: {trail:?}");
        report = runtime.run_storage_manager_once(1, options.clone());
        assert!(report.status.ok, "{report:?}");
        rounds += 1;
        let stats = runtime.stats();
        assert!((stats.storage_manager_dump_buckets - dumped_buckets) as usize <= CAP,
            "round {rounds}: the reclaim_wal stage dumped past its cap");
        dumped_buckets = stats.storage_manager_dump_buckets;
        trail.push((engine.index_log_store().log_len_bytes(1), stats.storage_manager_index_log_bytes_over_floor));
    }
    let stats = runtime.stats();
    println!("dirty {dirty} cap {CAP} bound {bound}: drained in {rounds} rounds; trail {trail:?}");
    assert!(stats.storage_manager_wal_stage_dumps_forced_by_index_log >= 1,
        "the reclaim_wal stage never dumped for the index log; trail {trail:?}");
    let now = engine.index_log_store().log_len_bytes(1);
    let dump_at = floor.max(engine.latest_bucket_dump_image_bytes(1));
    assert!(now < dump_at, "the index log ({now} bytes) is not under its floor ({dump_at})");
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&stats);
    assert!(metrics.get("storage_manager_wal_stage_dump_forced_index_log_count").copied().unwrap_or(0) >= 1);
    assert_eq!(metrics.get("storage_manager_index_log_bytes_over_floor").copied(), Some(0));
}
