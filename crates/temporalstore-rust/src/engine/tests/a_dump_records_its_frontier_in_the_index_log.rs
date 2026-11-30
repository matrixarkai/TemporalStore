// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DUMP RECORDS ITS FRONTIER IN THE SHARD'S INDEX LOG, and the reclaim reads it back.
//!
//! A completing dump clears the buckets it captured and computes, once, where that leaves the logs
//! (`ShardState::dumped_log_frontier`). That same value is made durable as one meta record in the
//! index log, after the shard's write hold is released, and read back across a reopen. A bucket that
//! cannot name its first-dirty claim -- as a replay leaves it -- is bounded by that record instead of
//! sending the round to the whole plan.
//!
//! The plant for all three: `SKIP_DUMPED_FRONTIER_RECORD`, a dump that completes and records nothing.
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
        table_name: "recorded-frontier".to_string(),
        shard_uri: "local://recorded-frontier/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn set(engine: &TemporalEngine, key: &str, value: &[u8]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: value.to_vec() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

fn in_memory(engine: &TemporalEngine) -> Option<crate::engine::state::DumpedLogFrontier> {
    engine.shards.with_state(1, |state| state.unwrap().dumped_log_frontier)
}

fn durable(engine: &TemporalEngine) -> Option<(u64, u64)> {
    engine.index_log_store.dumped_wal_sequence(1).unwrap()
}

fn dump_everything(engine: &TemporalEngine, record: bool) {
    crate::engine::bucket_dump_manifest_methods::SKIP_DUMPED_FRONTIER_RECORD.with(|skip| skip.set(!record));
    let dumped = engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), true);
    crate::engine::bucket_dump_manifest_methods::SKIP_DUMPED_FRONTIER_RECORD.with(|skip| skip.set(false));
    dumped.unwrap();
}

#[test]
fn a_completed_dump_makes_the_frontier_it_computed_durable() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("recorded-{item:02}"), &[b'a'; 48]);
    }
    assert_eq!(durable(&engine), None, "nothing is recorded before the first dump");
    dump_everything(&engine, true);
    let computed = in_memory(&engine).expect("every claim is known, so the clear computes a frontier");
    assert_eq!(
        durable(&engine),
        Some((computed.wal_sequence, computed.index_log_sequence)),
        "the index log must hold the one value the clear computed",
    );
}

#[test]
fn the_recorded_frontier_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let recorded = {
        let engine = open(dir.path());
        for item in 0..16 {
            set(&engine, &format!("reopened-{item:02}"), &[b'a'; 48]);
        }
        dump_everything(&engine, true);
        durable(&engine).expect("the dump recorded a frontier")
    };
    let reopened = open(dir.path());
    assert_eq!(in_memory(&reopened), None, "the in-memory copy starts empty after a load");
    assert_eq!(durable(&reopened), Some(recorded), "the index log lost the dumped frontier across a reopen");
}

fn get(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("{key}: {other:?}"),
    }
}

/// THE CRASH: the base image a dump made durable is what a crash brings back, whatever the file
/// said afterwards. Writes after the dump are captured by a clear that syncs nothing (so the file
/// moves ahead of its durable version), the log is reclaimed, and the base is put back to the
/// bytes the dump made durable. Every acknowledged key must load. The plant truncates by the base
/// file as it reads now, which frees the records the durable version still needs to replay.
#[test]
fn a_crash_back_to_the_durable_base_finds_every_acknowledged_key() {
    let run = |plant: bool| {
        let _blocks = crate::engine::value_once_in_test(false);
        let dir = tempfile::tempdir().unwrap();
        let durable_base;
        {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("before-{item:02}"), &[b'a'; 48]);
            }
            dump_everything(&engine, true);
            durable_base = std::fs::read(engine.index_path(1)).unwrap();
            for item in 0..16 {
                set(&engine, &format!("after-{item:02}"), &[b'b'; 48]);
            }
            // Captured and cleared, but with no durability barrier and no recorded frontier.
            let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
            engine.clear_dumped_bucket_dirty_state(1, &manifest);
            crate::engine::storage_lifecycle_methods::TRUNCATE_BY_THE_CURRENT_BASE.with(|cell| cell.set(plant));
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let report = engine.apply_storage_wal_reclaim(plan);
            crate::engine::storage_lifecycle_methods::TRUNCATE_BY_THE_CURRENT_BASE.with(|cell| cell.set(false));
            let _ = report;
        }
        std::fs::write(dir.path().join("indexes").join("shard-1.index.json"), &durable_base).unwrap();
        let reopened = open(dir.path());
        (0..16).filter(|item| get(&reopened, &format!("after-{item:02}")).is_none()).count()
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see a truncation past the durable base");
    assert_eq!(run(false), 0, "a crash back to the durable base lost acknowledged keys");
}

/// THE CAP: a dump whose base image lags the log -- the later per-command rewrites never reached
/// the disk -- must record a frontier no higher than the anchor of the bytes it made durable. The
/// base is put back to an older version before the dump, the dump makes that version durable, the
/// log is reclaimed, and the shard reopens from it. The plant records the frontier uncapped, which
/// lets the reclaim free the records that version needs to replay.
#[test]
fn a_dump_over_a_lagging_base_records_no_frontier_above_it() {
    let run = |plant: bool| {
        let _blocks = crate::engine::value_once_in_test(false);
        let dir = tempfile::tempdir().unwrap();
        let base_path = dir.path().join("indexes").join("shard-1.index.json");
        {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("early-{item:02}"), &[b'a'; 48]);
            }
            let lagging = std::fs::read(&base_path).unwrap();
            for item in 0..16 {
                set(&engine, &format!("late-{item:02}"), &[b'b'; 48]);
            }
            std::fs::write(&base_path, &lagging).unwrap();
            crate::engine::bucket_dump_manifest_methods::UNCAPPED_DUMPED_FRONTIER.with(|cell| cell.set(plant));
            dump_everything(&engine, true);
            crate::engine::bucket_dump_manifest_methods::UNCAPPED_DUMPED_FRONTIER.with(|cell| cell.set(false));
            let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
            let _ = engine.apply_storage_wal_reclaim(plan);
            // What survives is the version the dump made durable, whatever was written since.
            let durable = std::fs::read(&base_path).unwrap();
            drop(engine);
            std::fs::write(&base_path, &durable).unwrap();
        }
        let reopened = open(dir.path());
        (0..16).filter(|item| get(&reopened, &format!("late-{item:02}")).is_none()).count()
    };
    assert!(run(true) > 0, "the plant lost nothing, so this test cannot see an uncapped frontier");
    assert_eq!(run(false), 0, "a frontier above the durable base's anchor let the reclaim free its records");
}

/// THE ROUND AFTER A RELOAD: the in-memory frontier is gone and a bucket's claim is unknown, yet the
/// round's plan comes from the recorded frontier and lists no block. The control records nothing, and
/// the same round has to build the whole plan, which lists the dirty buckets' blocks.
#[test]
fn after_a_reload_a_round_with_an_unknown_claim_lists_no_block() {
    let run = |record: bool| {
        let dir = tempfile::tempdir().unwrap();
        {
            let engine = open(dir.path());
            for item in 0..16 {
                set(&engine, &format!("reloaded-{item:02}"), &[b'a'; 48]);
            }
            dump_everything(&engine, record);
        }
        let engine = open(dir.path());
        assert_eq!(in_memory(&engine), None, "a load starts with no in-memory frontier");
        let key = "written-after-the-reload";
        set(&engine, key, b"after");
        let bucket = engine.routing_bucket_for_key(1, key);
        engine.shards.with_state_mut(1, |state| {
            let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
            node.first_dirty_index_log_sequence = 0;
        });
        crate::engine::reset_live_block_scan_entries();
        let plan = engine.storage_wal_reclaim_plan_for_round(1, Vec::new(), Vec::new());
        (crate::engine::live_block_scan_entries(), plan, durable(&engine))
    };

    let (control_visits, _, nothing) = run(false);
    assert_eq!(nothing, None, "the plant must leave no frontier recorded");
    assert!(control_visits > 0, "with nothing recorded the round must build the whole plan");

    let (visits, plan, recorded) = run(true);
    let (wal, _) = recorded.expect("the dump recorded a frontier");
    assert_eq!(visits, 0, "the recorded frontier could answer, yet the round listed blocks");
    assert!(plan.durable_bucket_generation_frontier_wal_sequence <= wal, "{plan:?}");
}

/// THE READER: a dirty bucket with no index claim -- the state a replay leaves -- is bounded by the
/// recorded frontier. The control is the same state with no frontier recorded, where the claims
/// still cannot answer.
#[test]
fn an_unknown_claim_is_bounded_by_the_recorded_frontier() {
    let run = |record: bool| {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        for item in 0..16 {
            set(&engine, &format!("before-{item:02}"), &[b'a'; 48]);
        }
        dump_everything(&engine, record);
        let key = "written-after-the-dump";
        set(&engine, key, b"after");
        let bucket = engine.routing_bucket_for_key(1, key);
        engine.shards.with_state_mut(1, |state| {
            let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
            assert!(node.dirty(), "the bucket written after the dump must be dirty");
            node.first_dirty_index_log_sequence = 0;
        });
        let plan = engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]);
        (plan, durable(&engine))
    };

    let (control, nothing) = run(false);
    assert_eq!(nothing, None, "the plant must leave no frontier recorded");
    assert!(control.is_none(), "with nothing recorded an unknown claim must still decline");

    let (plan, recorded) = run(true);
    let (wal, index_log) = recorded.expect("the dump recorded a frontier");
    let plan = plan.expect("an unknown claim is bounded by the recorded frontier");
    assert!(
        plan.durable_bucket_generation_frontier_wal_sequence <= wal
            && plan.durable_bucket_generation_frontier_index_log_sequence <= index_log,
        "the floor rose above the recorded frontier ({wal}, {index_log}): {plan:?}",
    );
}
