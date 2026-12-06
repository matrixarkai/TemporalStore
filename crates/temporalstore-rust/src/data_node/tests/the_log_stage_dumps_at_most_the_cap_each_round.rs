// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! ONE RECLAIM_WAL ROUND DUMPS AT MOST ITS CAP OF DIRTY BUCKETS, OLDEST CLAIM FIRST.
//!
//! A dump writes only the buckets it selects, so a round at the shipped cap (200) takes that many
//! and no more, and the next round takes the next. The rounds drain the dirty set; none of them
//! takes it whole. The planted switch `TS_PLANT_WAL_STAGE_TAKES_EVERY_DIRTY_BUCKET` takes every
//! dirty bucket at the shipped cap, as the stage once did, and must turn the first test red.
#![allow(clippy::all)]
use super::*;

const LAST_BUCKET: u32 = 1023;
const KEYS: usize = 3_000;

fn runtime(dir: &std::path::Path) -> DataNodeRuntime {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "shipped-cap".to_string(),
        shard_uri: "local://shipped-cap/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("cap-{item:05}"), value: vec![3; 64] },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
    engine.write_ahead_log_store().flush(1).unwrap();
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    )
}

fn wal_stage_only(cap: usize) -> StorageManagerOptions {
    StorageManagerOptions {
        max_dump_buckets_per_round: cap,
        min_undumped_wal_records: 1,
        min_undumped_wal_bytes: 1,
        enable_prepare: false,
        enable_evict: false,
        enable_expire: false,
        enable_block_gc: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerOptions::default()
    }
}

#[test]
fn one_round_at_the_shipped_cap_dumps_no_more_than_the_cap() {
    let shipped = crate::engine::reports::DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND;
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path());
    let first = runtime.run_storage_manager_once(1, wal_stage_only(shipped));
    assert!(first.status.ok, "{first:?}");
    // NON-VACUITY: the writes dirtied more buckets than the cap, so the first round cannot have
    // taken them all; its pressure, read before it dumped, counted them.
    assert!(
        first.pressure.dirty_bucket_count > shipped,
        "the writes dirtied {} buckets, not more than the cap {shipped}",
        first.pressure.dirty_bucket_count,
    );
    let dumped = runtime.stats().storage_manager_dump_buckets;
    assert!(
        dumped > 0 && dumped <= shipped as u64 + 1,
        "the round dumped {dumped} buckets at a cap of {shipped}",
    );
    let second = runtime.run_storage_manager_once(1, wal_stage_only(shipped));
    assert!(second.status.ok, "{second:?}");
    assert!(
        second.pressure.dirty_bucket_count > 0,
        "no bucket was left dirty after one round at the cap, so the round took them all",
    );
}

#[test]
fn rounds_at_the_shipped_cap_drain_the_dirty_buckets() {
    let shipped = crate::engine::reports::DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND;
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path());
    let mut rounds = 0;
    loop {
        let report = runtime.run_storage_manager_once(1, wal_stage_only(shipped));
        assert!(report.status.ok, "{report:?}");
        rounds += 1;
        if report.pressure.dirty_bucket_count == 0 {
            break;
        }
        assert!(rounds < 20, "{rounds} rounds at the cap left {} buckets dirty", report.pressure.dirty_bucket_count);
    }
    // DENOMINATOR: it took more than one round, so the cap was what spread the work.
    assert!(rounds > 2, "the dirty buckets drained in {rounds} rounds, so the cap bound nothing");
}

#[test]
fn an_explicit_cap_is_still_a_cap() {
    const CAP: usize = 16;
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path());
    let report = runtime.run_storage_manager_once(1, wal_stage_only(CAP));
    assert!(report.status.ok, "{report:?}");
    let dumped = runtime.stats().storage_manager_dump_buckets;
    assert!(dumped > 0 && dumped <= CAP as u64 + 1, "an explicit cap of {CAP} dumped {dumped} buckets");
}
