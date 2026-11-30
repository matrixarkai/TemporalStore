// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DIRTY BUCKET WITH NO LOG CLAIM IS DUMPED BY THE RECLAIM_WAL STAGE.
//!
//! A bucket dirty at claim 0 adds nothing to the undumped bytes or records the stage's gate reads,
//! and a dirty bucket holds the log's reclaim frontier at its manifest, so unless something dumps
//! it the log is never trimmed past that point. The stage opens for such a bucket itself, under its
//! per-round cap, and with writes stopped every claim-0 bucket must be dumped within
//! ceil(claim-0 buckets / cap) rounds.
//!
//! The periodic move no longer makes one: it re-files a bucket with the record its value lived in
//! as the claim, as a write names the record it appended. Replay is the source left: a replayed
//! owner whose claim is unknown stays dirty at claim 0 until a dump clears it. The test makes that
//! state with `forget_dirty_claims_for_test` after a move, so the buckets are dirty with no dirty
//! object, as a move leaves them, and at claim 0, as replay leaves them.
//!
//! Planted faults, each of which must turn this red: `TS_PLANT_MOVE_LEAVES_NO_CLAIM` re-files at
//! claim 0, `TS_PLANT_NO_UNCLAIMED_TRIGGER` removes the trigger, and
//! `TS_PLANT_RANK_ONLY_WITH_DIRTY_OBJECTS` ranks dirty buckets only when an object is dirty, which
//! leaves a bucket with no dirty object out of every plan.
#![allow(clippy::all)]
use super::*;

const LAST_BUCKET: u32 = 63;
const CAP: usize = 8;
const KEYS: usize = 600;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "unclaimed-dirty".to_string(),
        shard_uri: "local://unclaimed-dirty/1".to_string(),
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
fn a_dirty_bucket_with_no_log_claim_is_dumped_by_the_capped_stage() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let engine = &runtime.inner.engine;
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("unclaimed-{item:04}"), value: vec![5; 256] },
        });
        assert!(response.status.ok, "write {item}: {:?}", response.status);
    }
    engine.dump_without_moving_for_test(1, 0..=LAST_BUCKET);
    // Every value moves, so no later round's move re-files anything.
    assert_eq!(engine.materialize_periodic_resident_blocks(1, 0), KEYS, "the move did not move every value");
    // THE MOVE NAMES ITS CLAIM: every bucket it re-filed is dirty under the record it moved from.
    assert!(!engine.has_dirty_bucket_without_wal_claim(1),
        "the move re-filed a bucket dirty with no log claim; it must name the record the value lived in");
    // Replay's state: the same buckets, at claim 0.
    let unclaimed = engine.forget_dirty_claims_for_test(1);
    assert!(unclaimed > CAP, "only {unclaimed} buckets dirty; the cap is not exercised");
    assert!(engine.has_dirty_bucket_without_wal_claim(1));

    // The stage alone, at its shipped gate: nothing but the unclaimed buckets can open it.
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
    assert!(dirty >= 1, "the round saw nothing dirty");
    assert_eq!(runtime.stats().storage_manager_wal_stage_dumps_forced_by_unclaimed_dirty, 1,
        "round 1 must dump for the unclaimed buckets, and only for them (the gate itself stayed shut)");
    // TERMINATION: with writes stopped and nothing left to move, each open round dumps at most a
    // cap of buckets, so the claim-0 set is gone within ceil(claim-0 buckets / cap) rounds.
    let bound = (unclaimed + CAP - 1) / CAP;
    let mut rounds = 1usize;
    let mut trail = vec![dirty];
    while engine.has_dirty_bucket_without_wal_claim(1) {
        report = runtime.run_storage_manager_once(1, wal_stage_only.clone());
        assert!(report.status.ok, "{report:?}");
        trail.push(report.pressure.dirty_bucket_count);
        rounds += 1;
        assert!(rounds <= bound, "claim-0 buckets remain after {rounds} capped rounds \
            (claim-0 {unclaimed}, cap {CAP}, bound {bound}); dirty at the start of each round: {trail:?}");
    }
    let stats = runtime.stats();
    println!("claim-0 {unclaimed} cap {CAP} bound {bound}: cleared in {rounds} rounds; trail {trail:?}");
    assert_eq!(stats.storage_manager_wal_stage_dumps_forced_by_unclaimed_dirty, rounds as u64);
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&stats);
    assert_eq!(metrics.get("storage_manager_wal_stage_dump_forced_unclaimed_dirty_count").copied(), Some(rounds as u64));
}
