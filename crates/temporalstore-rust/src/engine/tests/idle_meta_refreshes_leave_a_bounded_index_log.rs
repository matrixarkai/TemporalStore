// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! AN IDLE SHARD'S INDEX LOG DOES NOT GROW WITH ITS META REFRESHES.
//!
//! The tick loop appends one meta record a second whether or not anything changed, and every one
//! lands above the recorded dump frontier. Each is replaced by the next, so once nothing but meta
//! records lies above the frontier the retain floor rises to the newest of them and the older ones
//! are truncated. The sequence still advances once a refresh; the log's LENGTH is what is bounded.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "idle-meta".to_string(),
        shard_uri: "local://idle-meta/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

const REFRESHES: u64 = 100;

/// One idle shard: a write, a dump that records the frontier, then `REFRESHES` refreshes with a
/// collection to the plan's floor after every tenth. Returns (log length, last sequence, floor).
fn idle_run(planted: bool) -> (u64, u64, u64) {
    crate::index_log::META_RUN_NEVER_SUPERSEDES_FOR_PLANT.with(|plant| plant.set(planted));
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "idle".to_string(), value: b"v".to_vec() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    assert!(
        engine.first_bucket_dump_record_above_base(1).is_none(),
        "the fixture left a bucket dump record above the base, which pins the prefix by its own rule"
    );
    let mut floor = 0;
    for round in 1..=REFRESHES {
        engine.index_log_store().refresh_meta(1).unwrap();
        if round % 10 == 0 {
            let plan = engine
                .storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[])
                .expect("the dump recorded a frontier");
            floor = plan.retain_from_index_log_sequence;
            engine.index_log_store().gc_before_sequence(1, floor).unwrap();
        }
    }
    crate::index_log::META_RUN_NEVER_SUPERSEDES_FOR_PLANT.with(|plant| plant.set(false));
    let store = engine.index_log_store();
    (store.log_len_bytes(1), store.stats_without_rescan(1).last_sequence, floor)
}

/// The plant makes the run unknown, so no older meta may be truncated and the log keeps one record
/// per refresh; unplanted, the same rounds leave a log a small fraction of that length while the
/// sequence advances exactly as far.
#[test]
fn idle_meta_refreshes_leave_a_bounded_index_log() {
    let (planted_len, planted_last, planted_floor) = idle_run(true);
    let (len, last, floor) = idle_run(false);
    assert_eq!(last, planted_last, "the refresh cadence must not change: {last} vs {planted_last}");
    assert!(
        planted_len > 0 && len * 4 < planted_len,
        "with the floor rise the idle log is {len} bytes; without it {planted_len}"
    );
    assert!(floor > planted_floor, "the floor did not rise: {floor} vs {planted_floor}");
    assert!(floor <= last, "the floor {floor} passed the tail {last}");
}
