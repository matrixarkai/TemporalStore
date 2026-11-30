// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AT THE SHIPPED CAP, ONE RECLAIM_WAL ROUND DUMPS EVERY DIRTY BUCKET.
//!
//! While a dump writes the shard's whole index image, a capped dump costs as much as an uncapped
//! one, so a round at the shipped cap dumps all the dirty buckets; an explicit cap is still a cap.
//! The planted switch `TS_PLANT_WAL_STAGE_KEEPS_SHIPPED_DUMP_CAP` keeps the shipped cap and must
//! turn the first test red.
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
        enable_memory_reclaim: false,
        enable_expire: false,
        enable_block_gc: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerOptions::default()
    }
}

#[test]
fn one_round_at_the_shipped_cap_dumps_every_dirty_bucket() {
    let shipped = crate::engine::reports::DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND;
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path());
    let report = runtime.run_storage_manager_once(1, wal_stage_only(shipped));
    assert!(report.status.ok, "{report:?}");
    let dumped = runtime.stats().storage_manager_dump_buckets;
    // NON-VACUITY: the writes dirtied more buckets than the shipped cap, so a capped round leaves some.
    assert!(dumped > shipped as u64, "the round dumped {dumped} buckets, not past the shipped cap {shipped}");
    let after = runtime.run_storage_manager_once(1, wal_stage_only(shipped));
    assert!(after.status.ok, "{after:?}");
    assert_eq!(after.pressure.dirty_bucket_count, 0, "buckets stayed dirty after a round at the shipped cap");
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
