// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE RECLAIM_WAL STAGE PRUNES THE MANIFESTS ITS DUMP SUPERSEDES, AND NEVER WAITS TO.
//!
//! Two tests, both with the stage running alone (the index stage off, so nothing else prunes):
//! - a second dump over the same buckets supersedes the first manifest, and the same round
//!   removes it. The planted fault `TS_PLANT_WAL_STAGE_LEAVES_MANIFESTS` skips the prune and must
//!   turn this red;
//! - with the shard's compaction pass lock held, the round still dumps and returns, skips the
//!   prune, and counts the skip; the next round with the lock free prunes.
#![allow(clippy::all)]
use super::*;

const LAST_BUCKET: u32 = 15;
const KEYS: usize = 64;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "wal-stage-prune".to_string(),
        shard_uri: "local://wal-stage-prune/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn runtime(dir: &std::path::Path) -> DataNodeRuntime {
    DataNodeRuntime::new_without_workers_with_options(
        open(dir),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    )
}

/// The reclaim_wal stage alone, opened by any undumped record, with a cap that takes every bucket.
fn wal_stage_only() -> StorageManagerOptions {
    StorageManagerOptions {
        max_dump_buckets_per_round: 4096,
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

fn write_all(runtime: &DataNodeRuntime, generation: u8) {
    for item in 0..KEYS {
        let response = runtime.inner.engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("prune-{item:03}"), value: vec![generation; 128] },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
    runtime.inner.engine.write_ahead_log_store().flush(1).unwrap();
}

fn dumped_round(runtime: &DataNodeRuntime) {
    let dumps = runtime.stats().dump_runs;
    let report = runtime.run_storage_manager_once(1, wal_stage_only());
    assert!(report.status.ok, "{report:?}");
    assert_eq!(runtime.stats().dump_runs, dumps + 1, "the round did not dump: {report:?}");
}

#[test]
fn a_second_dump_over_the_same_buckets_retires_the_first_manifest_in_the_same_round() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path());
    write_all(&runtime, 1);
    dumped_round(&runtime);
    assert_eq!(runtime.inner.engine.bucket_dump_manifest_count(1), 1, "the first dump wrote no manifest");
    assert_eq!(runtime.stats().storage_manager_wal_stage_manifests_pruned, 0, "nothing was superseded yet");

    write_all(&runtime, 2);
    dumped_round(&runtime);
    let stats = runtime.stats();
    println!("manifests {}, pruned {}, skipped busy {}", runtime.inner.engine.bucket_dump_manifest_count(1),
        stats.storage_manager_wal_stage_manifests_pruned, stats.storage_manager_wal_stage_manifest_work_skipped_busy);
    assert!(stats.storage_manager_wal_stage_manifests_pruned >= 1, "the round left the superseded manifest");
    assert_eq!(runtime.inner.engine.bucket_dump_manifest_count(1), 1, "only the newest manifest should remain");
    assert_eq!(stats.storage_manager_wal_stage_manifest_work_skipped_busy, 0);
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&stats);
    assert_eq!(metrics.get("storage_manager_wal_stage_manifests_pruned_count").copied(),
        Some(stats.storage_manager_wal_stage_manifests_pruned));

    // The data is still what the second generation wrote, after a reopen from the kept manifest.
    drop(runtime);
    let reopened = open(dir.path());
    for item in 0..KEYS {
        let response = reopened.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("prune-{item:03}") },
        });
        assert!(response.status.ok, "read {item}: {:?}", response.status);
        assert!(format!("{:?}", response.response).contains(&format!("{:?}", vec![2u8; 128])),
            "key {item} lost its last write: {:?}", response.response);
    }
}

#[test]
fn a_held_compaction_pass_lock_skips_the_prune_instead_of_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path());
    write_all(&runtime, 1);
    dumped_round(&runtime);
    write_all(&runtime, 2);
    // Another thread holds the lock and lets go after 30 s at the latest. A stage that waited for
    // it would return only after that, find the lock free and prune, which the asserts below
    // catch; a stage that skips returns at once.
    let started = std::time::Instant::now();
    runtime.inner.engine.with_compaction_pass_lock_held_for_test(
        1, std::time::Duration::from_secs(30), || dumped_round(&runtime));
    assert!(started.elapsed() < std::time::Duration::from_secs(25),
        "the round waited {:?} for the held lock", started.elapsed());
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_wal_stage_manifest_work_skipped_busy, 1, "the held lock was not reported as a skip");
    assert_eq!(stats.storage_manager_wal_stage_manifests_pruned, 0, "pruned while the lock was held");
    assert_eq!(runtime.inner.engine.bucket_dump_manifest_count(1), 2, "the superseded manifest went while the lock was held");

    // Lock free: the next dump's round prunes both older manifests.
    write_all(&runtime, 3);
    dumped_round(&runtime);
    let stats = runtime.stats();
    assert!(stats.storage_manager_wal_stage_manifests_pruned >= 2, "pruned {}", stats.storage_manager_wal_stage_manifests_pruned);
    assert_eq!(runtime.inner.engine.bucket_dump_manifest_count(1), 1);
    assert_eq!(stats.storage_manager_wal_stage_manifest_work_skipped_busy, 1);
}
