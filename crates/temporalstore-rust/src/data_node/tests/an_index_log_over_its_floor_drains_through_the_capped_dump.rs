// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AN INDEX LOG WITH A FLOOR'S WORTH OF GARBAGE IS DRAINED BY THE RECLAIM_WAL STAGE'S CAPPED DUMP.
//!
//! The index log is truncated only up to the dump frontier, so once the log holds a floor's worth
//! of garbage (1 MiB, the collector's byte threshold) while its live share is at or under the usage
//! trigger, a dump must be taken whatever the write-ahead log's gate says. The reclaim_wal stage
//! takes that dump itself, under its per-round bucket cap. The trigger is the collector's own skip
//! rule: a log that is long but mostly live (a dump's own records are live until superseded) has
//! nothing a dump could free and forces none.
//!
//! Here the shard's keys are overwritten until the log holds a floor of garbage under the trigger,
//! with the write-ahead log's gate at its shipped values (closed: far below 128 MiB, the record arm
//! off). Writes then stop. First the reclaim_wal stage runs ALONE, with a small cap, so no other
//! dump can take the work: it must dump under the index log's reason, never more than the cap per
//! round, and clear the dirty set within ceil(dirty / cap) rounds. Then full rounds run: the
//! reclaim_index stage must find nothing to dump and only truncate. At the end no dump is being
//! forced (the collection is not due: its garbage is under the floor or its share is above the
//! trigger) and the gauge reads zero.
//!
//! Planted faults: `TS_PLANT_NO_INDEX_LOG_TRIGGER` removes the trigger from the reclaim_wal stage;
//! `TS_PLANT_INDEX_LOG_TRIGGER_WEIGHS_TOTAL_LENGTH` restores the old one, the log's total length
//! against the floor, which keeps forcing for as long as the log is long. Each must turn this red.
#![allow(clippy::all)]
use super::*;

const LAST_BUCKET: u32 = 63;
const CAP: usize = 8;
const KEYS: usize = 4_000;
const MAX_PASSES: usize = 40;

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

fn trigger() -> u64 {
    crate::engine::reports::StorageManagerCycleRequest::default().index_gc_usage_ratio_trigger_basis_points
}

#[test]
fn an_index_log_with_a_floors_worth_of_garbage_drains_through_the_capped_dump_once_writes_stop() {
    let floor = crate::engine::reports::DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD;
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let engine = &runtime.inner.engine;
    // Overwrite the same keys, pass after pass: each pass supersedes the one before, so the log
    // fills with garbage while the live items stay KEYS.
    let due = |engine: &TemporalEngine| {
        engine.index_log_gc_due(1, engine.index_log_store().log_len_bytes(1), floor, trigger())
    };
    let mut passes = 0usize;
    while due(engine).is_none() {
        assert!(passes < MAX_PASSES, "{passes} passes left the log at {} bytes with no collection due",
            engine.index_log_store().log_len_bytes(1));
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("ixdrain-{item:06}"), value: vec![passes as u8; 64] },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
        passes += 1;
        engine.flush_shard_index(1);
    }
    let start_log = engine.index_log_store().log_len_bytes(1);
    let start_garbage = due(engine).unwrap();
    // NON-VACUITY: the garbage reaches the fixed 1 MiB floor, with the live share under the trigger.
    assert!(start_garbage >= floor, "garbage {start_garbage} under the floor {floor}");

    // PHASE 1: THE RECLAIM_WAL STAGE ALONE. Every other stage is off, so no other dump can run --
    // in particular not the reclaim_index stage's uncapped one -- and the cap and the round bound
    // are this stage's alone. The write-ahead log's gate is at its shipped values (closed), so
    // only the index log can open the dump.
    let wal_stage_only = StorageManagerOptions {
        max_dump_buckets_per_round: CAP,
        enable_prepare: false,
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
    assert!(over > 0 && over <= start_garbage - floor,
        "the gauge must read the garbage past the floor: {over}, garbage {start_garbage}, floor {floor}");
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
    assert!(stats.storage_manager_wal_stage_dumps_forced_by_index_log >= 1,
        "no round dumped for the index log: {} dumps in {rounds} rounds",
        stats.storage_manager_wal_stage_dumps_forced_by_index_log);

    // PHASE 2: FULL ROUNDS ONLY TRUNCATE. The dirty set is empty, so the reclaim_index stage's own
    // forced dump has nothing to take. "No dump of its own" is read from the dumped frontier the
    // index log records: it must stay where phase 1 left it.
    let newest = |engine: &TemporalEngine| engine.index_log_store().dumped_wal_sequence(1).ok().flatten();
    let phase_one_newest = newest(engine);
    assert!(phase_one_newest.is_some(), "phase 1 recorded no dumped frontier");
    // CONTROL: phase 1 appended bucket records for the dirty buckets, so the dumps really ran.
    let mut bucket_records = 0usize;
    engine.index_log_store().for_each_bucket_dump_record(1, |_| bucket_records += 1).unwrap();
    assert!(bucket_records >= dirty, "{bucket_records} bucket records for {dirty} dirty buckets");
    let full = StorageManagerOptions { max_dump_buckets_per_round: CAP, ..StorageManagerOptions::default() };
    let mut lengths = Vec::new();
    // THE COLLECTOR TRUNCATES IN STEPS: a round reads at most 200 frames of the oldest sealed piece
    // and unlinks the piece only once it has read all of it. Bounded by every record in the log.
    let records = engine.index_log_store().last_sequence_unflushed(1) as usize;
    let truncation_rounds = (records + 199) / 200 + 2;
    for _ in 0..truncation_rounds {
        let report = runtime.run_storage_manager_once(1, full.clone());
        assert!(report.status.ok, "{report:?}");
        assert_eq!(newest(engine), phase_one_newest,
            "a full round moved the dumped frontier: the capped dumps left work behind; lengths {lengths:?}");
        let now = engine.index_log_store().log_len_bytes(1);
        lengths.push(now);
        if due(engine).is_none() {
            break;
        }
    }
    println!("index log from {start_log} bytes (garbage {start_garbage}), per full round {lengths:?}");
    // THE END STATE: the collection is not due, so no dump is being forced. The log may still be
    // longer than the floor: its live records (the dumps') are not garbage, and a log above the
    // trigger's live share is declined by the collector as well.
    let now = engine.index_log_store().log_len_bytes(1);
    assert!(due(engine).is_none(),
        "the collection is still due after the drain: log {now} bytes, garbage {:?}, per round {lengths:?}", due(engine));
    // The gauge is set at the top of a round, so the round after the truncation reads it.
    assert!(runtime.run_storage_manager_once(1, full).status.ok);
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_index_log_bytes_over_floor, 0);
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&stats);
    assert!(metrics.get("storage_manager_wal_stage_dump_forced_index_log_count").copied().unwrap_or(0) >= 1);
    assert_eq!(metrics.get("storage_manager_index_log_bytes_over_floor").copied(), Some(0));
}
