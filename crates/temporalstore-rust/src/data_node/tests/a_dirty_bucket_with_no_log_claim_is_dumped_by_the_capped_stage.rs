// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DIRTY BUCKET WITH NO LOG CLAIM IS DUMPED BY THE RECLAIM_WAL STAGE.
//!
//! The periodic move re-files a clean bucket dirty without writing a log record, so the bucket
//! names no log claim and adds nothing to the undumped bytes or records the stage's gate reads.
//! A dirty bucket holds the log's reclaim frontier at its manifest, so unless something dumps it
//! the log is never trimmed past that point. The stage now opens for such a bucket itself, under
//! its per-round cap. An open round also runs the periodic move, which can leave another bucket
//! dirty at claim 0, so with writes stopped the dirty set must clear within
//! ceil(log-resident values / cap) + ceil(buckets / cap) rounds.
//!
//! Replay is the other source of a claim-0 dirty bucket: a replayed owner whose claim is unknown
//! stays dirty at claim 0, and only a dump clears it, so the trigger dumps those as well.
//!
//! THE MOVE NOW CLAIMS ITS SOURCE RECORD, so it no longer makes a claim-0 bucket; replay still can,
//! and the trigger stays for it. This test keeps the claim-0 shape the trigger answers by running
//! with `MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT` on, the switch that leaves a moved bucket unclaimed.
//!
//! Planted faults, each of which must turn this red: `TS_PLANT_NO_UNCLAIMED_TRIGGER` removes the
//! trigger, and `TS_PLANT_RANK_ONLY_WITH_DIRTY_OBJECTS` ranks dirty buckets only when an object is
//! dirty, which leaves a bucket re-filed by the move out of every plan.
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
    struct PlantOff;
    impl Drop for PlantOff {
        fn drop(&mut self) {
            crate::engine::MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(|cell| cell.set(false));
        }
    }
    let _plant_off = PlantOff;
    crate::engine::MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(|cell| cell.set(true));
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
    // ONE CAP'S WORTH MOVES, the rest stays log-resident: every round the trigger opens runs the
    // periodic move again, which re-dirties more buckets at claim 0, so the drain has to outlast
    // the move as well as the dump.
    assert_eq!(engine.materialize_periodic_resident_blocks(1, CAP), CAP, "the bounded move did not move a cap's worth");
    let resident = engine.wal_resident_block_count(1);
    // NON-VACUITY: the move re-dirtied buckets that name no log claim, and values remain to move.
    assert!(engine.has_dirty_bucket_without_wal_claim(1), "the move left no bucket dirty without a log claim");
    assert!(resident > CAP, "only {resident} values left log-resident; the move-driven re-dirtying is not exercised");

    // The stage alone, at its shipped gate: nothing but the unclaimed buckets can open it.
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
    assert!(dirty >= 1, "the move left nothing dirty");
    assert_eq!(runtime.stats().storage_manager_wal_stage_dumps_forced_by_unclaimed_dirty, 1,
        "round 1 must dump for the unclaimed buckets, and only for them (the gate itself stayed shut)");
    // TERMINATION: with writes stopped, each open round moves at most a cap of values and dumps
    // at most a cap of buckets, so the moves run out within ceil(resident / cap) rounds and the
    // buckets they leave dirty within ceil(every bucket / cap) more.
    let buckets = LAST_BUCKET as usize + 1;
    let bound = (resident + CAP - 1) / CAP + (buckets + CAP - 1) / CAP;
    let mut rounds = 1usize;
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
            (resident {resident}, cap {CAP}, bound {bound}); dirty at the start of each round: {trail:?}");
    }
    let stats = runtime.stats();
    println!("resident {resident} dirty {dirty} cap {CAP} bound {bound}: cleared in {rounds} rounds; \
        still resident {}; trail {trail:?}", engine.wal_resident_block_count(1));
    assert_eq!(stats.storage_manager_wal_stage_dumps_forced_by_unclaimed_dirty, rounds as u64);
    assert!(!engine.has_dirty_bucket_without_wal_claim(1));
    let metrics = crate::data_node::data_node_storage_lifecycle_metrics(&stats);
    assert_eq!(metrics.get("storage_manager_wal_stage_dump_forced_unclaimed_dirty_count").copied(), Some(rounds as u64));
}

/// THE WRITE-AHEAD-LOG SLOT OPENS ON THE NEXT TICK FOR A DIRTY BUCKET WITH NO LOG CLAIM. Its byte
/// and record gates cannot see such a bucket and the dirty-count gate ships shut, so the slot must
/// read the claim itself, from the published gauges and without the shard guard, or the stage's
/// own trigger never runs. Planted fault: dropping the claim-0 arm from the slot gate leaves the
/// tick without a write-ahead-log step.
#[test]
fn a_dirty_bucket_with_no_log_claim_opens_the_wal_slot_on_the_next_tick() {
    use crate::data_node::round_budget::{HeavySlot, ShardRoundState};
    use crate::engine::shard_guard;
    let _on = crate::engine::value_once_in_test(true);
    let period = std::time::Duration::from_secs(600);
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
    assert_eq!(engine.materialize_periodic_resident_blocks(1, CAP), CAP, "the bounded move did not move a cap's worth");
    let options = StorageManagerOptions { max_dump_buckets_per_round: CAP, ..StorageManagerOptions::default() };
    // NON-VACUITY: a claim-0 bucket is dirty, and neither the byte nor the record gate is open.
    assert!(engine.has_dirty_bucket_without_wal_claim(1), "CONTROL: the move left no bucket dirty without a log claim");
    assert_eq!(runtime.undumped_wal_from_counters(1), Some((0, 0)), "CONTROL: the byte and record gates see undumped log");

    shard_guard::reset_holds();
    shard_guard::set_hold_probe(true);
    let decided = runtime.wal_slot_gate(1, &options);
    shard_guard::set_hold_probe(false);
    assert!(shard_guard::hold_report().0.is_empty(), "the write-ahead-log slot decision took the shard lock");
    assert!(matches!(decided, crate::data_node::runtime_storage::SlotGate::Counter(true)), "a claim-0 dirty bucket left the slot gate shut: {decided:?}");

    let mut fresh = ShardRoundState::new(std::time::Instant::now(), period);
    let ran = runtime.run_storage_manager_tick(1, &options, &mut fresh, period);
    let (_, report) = ran
        .iter()
        .find(|(slot, _)| *slot == HeavySlot::WalReclaim)
        .expect("a claim-0 dirty bucket did not open the write-ahead-log slot on a tick no period was due");
    assert!(report.wal_reclaim_round.dumped, "the slot ran for the claim-0 bucket and did not dump");
    assert!(runtime.stats().storage_manager_wal_stage_dumps_forced_by_unclaimed_dirty >= 1,
        "the dump was not the one the unclaimed trigger forces");
}
