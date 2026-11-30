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
//! gate at its shipped values (closed: far below 128 MiB, the record arm off). Writes then stop.
//! First the reclaim_wal stage runs ALONE, with a small cap, so no other dump can take the work:
//! it must dump under the index log's reason, never more than the cap per round, and clear the
//! dirty set within ceil(dirty / cap) rounds. Then full rounds run: the reclaim_index stage must
//! find nothing to dump and only truncate, the log must be back under its floor, and the gauge
//! must read zero.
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

    // PHASE 1: THE RECLAIM_WAL STAGE ALONE. Every other stage is off, so no other dump can run --
    // in particular not the reclaim_index stage's uncapped one -- and the cap and the round bound
    // are this stage's alone. The write-ahead log's gate is at its shipped values (closed), so
    // only the index log can open the dump.
    let wal_stage_only = StorageManagerOptions {
        max_dump_buckets_per_round: CAP,
        enable_prepare: false,
        enable_memory_reclaim: false,
        enable_expire: false,
        enable_block_gc: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        ..StorageManagerOptions::default()
    };
    let mut report = runtime.run_storage_manager_once(1, wal_stage_only.clone());
    assert!(report.status.ok, "{report:?}");
    let dirty = report.pressure.dirty_bucket_count;
    assert!(dirty > CAP, "the fill must leave more dirty buckets ({dirty}) than one round's cap ({CAP})");
    let over = runtime.stats().storage_manager_index_log_bytes_over_floor;
    assert_eq!(over, start_log - floor, "the gauge must read the log's bytes past its floor");
    let bound = (dirty + CAP - 1) / CAP;
    let mut rounds = 1usize;
    let mut dumped_buckets = runtime.stats().storage_manager_dump_buckets;
    assert!(dumped_buckets as usize <= CAP, "round 1 dumped {dumped_buckets} buckets past the cap {CAP}");
    // `pressure` is read at the START of a round, so round N's report shows what round N-1 left.
    let mut trail = vec![dirty];
    loop {
        report = runtime.run_storage_manager_once(1, wal_stage_only.clone());
        assert!(report.status.ok, "{report:?}");
        trail.push(report.pressure.dirty_bucket_count);
        if report.pressure.dirty_bucket_count == 0 {
            break;
        }
        rounds += 1;
        assert!(rounds <= bound, "dirty buckets remain after {rounds} capped rounds \
            (dirty {dirty}, cap {CAP}, bound {bound}); dirty at the start of each round: {trail:?}");
        let stats = runtime.stats();
        assert!((stats.storage_manager_dump_buckets - dumped_buckets) as usize <= CAP,
            "round {rounds}: the reclaim_wal stage dumped past its cap; {trail:?}");
        dumped_buckets = stats.storage_manager_dump_buckets;
    }
    let stats = runtime.stats();
    println!("dirty {dirty} cap {CAP} bound {bound}: cleared in {rounds} rounds; dirty per round {trail:?}");
    assert!(stats.storage_manager_wal_stage_dumps_forced_by_index_log >= rounds as u64,
        "every clearing round must have dumped for the index log: {} dumps in {rounds} rounds",
        stats.storage_manager_wal_stage_dumps_forced_by_index_log);

    // PHASE 2: ONE FULL ROUND TRUNCATES. The reclaim_index stage finds nothing dirty, so its own
    // forced dump has nothing to take; it only truncates up to the frontier the capped dumps
    // already moved, and the log is back under its floor.
    // As many rounds as the collector's per-round read takes (below); never a dump of its own.
    // "No dump of its own" is read from the manifests, not from a per-stage counter, so this holds
    // whichever stage counters exist: the newest manifest must stay the one phase 1 wrote.
    let newest = |engine: &TemporalEngine| engine.list_bucket_dump_manifests(1).into_iter()
        .max_by_key(|manifest| (manifest.index_log_sequence, manifest.created_unix_ms))
        .map(|manifest| manifest.manifest_id);
    let phase_one_newest = newest(engine);
    assert!(phase_one_newest.is_some(), "phase 1 wrote no manifest");
    let full = StorageManagerOptions { max_dump_buckets_per_round: CAP, ..StorageManagerOptions::default() };
    let mut lengths = Vec::new();
    // THE COLLECTOR TRUNCATES IN STEPS: a round reads at most 200 frames of the oldest sealed piece
    // and unlinks the piece only once it has read all of it, so the first piece goes after
    // ceil(records in it / 200) rounds. Bounded by every record in the log, which no piece exceeds.
    let records = engine.index_log_store().last_sequence_unflushed(1) as usize;
    let truncation_rounds = (records + 199) / 200 + 2;
    for _ in 0..truncation_rounds {
        let report = runtime.run_storage_manager_once(1, full.clone());
        assert!(report.status.ok, "{report:?}");
        assert_eq!(newest(engine), phase_one_newest,
            "a full round wrote a dump: the capped dumps left work behind; lengths {lengths:?}");
        let now = engine.index_log_store().log_len_bytes(1);
        lengths.push(now);
        if now < floor.max(engine.latest_bucket_dump_image_bytes(1)) {
            break;
        }
    }
    println!("index log from {start_log} bytes, per full round {lengths:?}");
    let now = engine.index_log_store().log_len_bytes(1);
    let dump_at = floor.max(engine.latest_bucket_dump_image_bytes(1));
    if now >= dump_at {
        // DIAGNOSIS, on failure only: what the index collector says about the log it left. Run
        // after the rounds above, so it cannot change what they did. The log's reclaim plan first,
        // read before the collector runs: whether the frontier is safe, what blocks it, and the
        // index-log floor it sets against the log's last sequence.
        let wal = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        let gc = engine.apply_periodic_index_gc(
            crate::engine::reports::StorageLifecycleRequest { shard_id: 1, ..Default::default() },
            None,
            usize::MAX,
        );
        panic!("the index log ({now} bytes, from {start_log}) is not under its floor ({dump_at}); per round {lengths:?}; \
            wal plan: safe {}, blockers {:?}, index-log retain_from {} of current {}, wal retain_from {} of current {}, \
            covered {} uncovered {} buckets, missing generations {:?}; \
            collector: skipped {:?}, retain_from {:?}, removable {} of {} bytes ({} of {} records), threshold {} triggered {}, \
            ratio {} bp (trigger {} bp) triggered {}, safe_to_truncate {}, applied {}, removed {} records, after {} bytes",
            wal.safe_to_reclaim, wal.blocker_reasons, wal.retain_from_index_log_sequence, wal.current_index_log_sequence,
            wal.retain_from_wal_sequence, wal.current_wal_sequence, wal.covered_bucket_count, wal.uncovered_bucket_count,
            wal.missing_bucket_generations,
            gc.skipped_reason, gc.retain_from_index_log_sequence, gc.removable_bytes_before, gc.bytes_before,
            gc.removable_records_before_budget, gc.records_before, gc.bytes_threshold, gc.threshold_triggered,
            gc.usage_ratio_basis_points, gc.usage_ratio_trigger_basis_points, gc.usage_ratio_triggered,
            gc.safe_to_truncate, gc.applied, gc.records_removed, gc.bytes_after);
    }
    // The gauge is set at the top of a round, so the round after the truncation reads it.
    assert!(runtime.run_storage_manager_once(1, full).status.ok);
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_index_log_bytes_over_floor, 0);
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&stats);
    assert!(metrics.get("storage_manager_wal_stage_dump_forced_index_log_count").copied().unwrap_or(0) >= 1);
    assert_eq!(metrics.get("storage_manager_index_log_bytes_over_floor").copied(), Some(0));
}
