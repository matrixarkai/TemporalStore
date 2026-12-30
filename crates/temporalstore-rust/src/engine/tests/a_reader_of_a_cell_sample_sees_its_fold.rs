// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY READER OF A STORED CELL SAMPLE SEES THE FOLD OF ITS TAIL, BYTE FOR BYTE.
//!
//! A sample can carry a tail: merge writes its stored bytes have not absorbed. A reader must see the
//! sample a whole-sample write of the same requests would have stored, so the readers do not know
//! tails exist (`sample_value` is the one door). Nothing writes a tail yet, so the tail is installed
//! directly and each reader is compared with the same data written whole.
//!
//!   WHOLE:  merge {1}, then merge {2}, both at stamp 100. The sample holds both cells.
//!   TAILED: merge {1}, then a tail write of {2} at stamp 100. The stored sample holds one cell.
//!
//! The readers compared: a range read of the raw values, a ranked read, a fan-in read over two keys,
//! and the merge planner (which must see {2} as already there). The CONTROL is the TAILED engine read
//! without its tail: it must differ, or the comparison proves nothing about the fold.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, rank_spec as spec, stored_key};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::{plan_tail_write, TailPlan};

const STAMP: u64 = 100;
const LATER: u64 = 200;

fn request(member: u64, hits: i64) -> Vec<u8> {
    cell_set::encode_value(&header(), &[Cell { member: Member::U64(member), labels: vec![0], lanes: vec![hits, hits] }])
        .expect("a one-cell request encodes")
}

fn engine_in(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(1 << 20, dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    let loaded = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    assert!(loaded.status.ok, "{:?}", loaded.status);
    engine
}

fn merge(engine: &TemporalEngine, key: &str, stamp: u64, member: u64, hits: i64) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: stamp, value: request(member, hits) }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn raw(engine: &TemporalEngine, key: &str) -> Vec<(u64, Vec<u8>)> {
    match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: Some(100) },
        })
        .response
    {
        CommandResponse::FeaturePoints { points } => points.into_iter().map(|p| (p.timestamp_ms, p.value)).collect(),
        other => panic!("expected FeaturePoints, got {other:?}"),
    }
}

fn ranked(engine: &TemporalEngine, command: Command) -> String {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::WindowReduceRanking { ranked } => {
            assert!(ranked.refused.is_empty(), "refused: {}", ranked.refused);
            assert!(!ranked.rows.is_empty(), "the read ranked nothing, so it proves nothing");
            format!("{ranked:?}")
        }
        other => panic!("not a ranking: {other:?}"),
    }
}

/// `key` written whole (both requests merged) on one engine, and tailed on the other.
fn pair(dir: &std::path::Path, key: &str) -> (TemporalEngine, TemporalEngine) {
    let (whole, tailed) = (engine_in(&dir.join("whole")), engine_in(&dir.join("tailed")));
    for engine in [&whole, &tailed] {
        merge(engine, key, STAMP, 1, 5);
        merge(engine, key, LATER, 3, 7);
    }
    merge(&whole, key, STAMP, 2, 11);
    let base = raw(&tailed, key).into_iter().find(|(stamp, _)| *stamp == STAMP).expect("the sample at the stamp").1;
    let write = match plan_tail_write(&base, None, &request(2, 11)).expect("the request plans") {
        TailPlan::Tail { write, .. } => write,
        other => panic!("a request under the stored header rides as a tail write, got {other:?}"),
    };
    tailed.shards.with_state_mut(1, |state| {
        let shard = state.expect("shard 1 is loaded");
        shard.sample_tails_for_write(key).tail_or_start(STAMP, write.base_cells).expect("room for a tail").push(&write);
    });
    (whole, tailed)
}

fn forget(engine: &TemporalEngine, key: &str) {
    engine.shards.with_state_mut(1, |state| {
        state.expect("shard 1 is loaded").forget_sample_tails(key);
    });
}

#[test]
fn a_range_read_returns_the_bytes_a_whole_write_would_have_stored() {
    let dir = tempfile::tempdir().unwrap();
    let (whole, tailed) = pair(dir.path(), &stored_key(1));
    let (a, b) = (raw(&whole, &stored_key(1)), raw(&tailed, &stored_key(1)));
    assert_eq!(a.len(), 2);
    assert_eq!(a, b, "a range read of a tailed sample did not return the fold");
    // THE CONTROL: the same tailed engine, its tail forgotten, answers the base alone.
    forget(&tailed, &stored_key(1));
    assert_ne!(a, raw(&tailed, &stored_key(1)), "the tail changed nothing, so the comparison above proves nothing");
}

#[test]
fn a_ranked_read_ranks_the_fold() {
    let dir = tempfile::tempdir().unwrap();
    let (whole, tailed) = pair(dir.path(), &stored_key(1));
    let command = || Command::WindowReduceRank { key: stored_key(1), spec: spec() };
    let expected = ranked(&whole, command());
    assert_eq!(expected, ranked(&tailed, command()), "a ranked read of a tailed sample did not rank the fold");
    forget(&tailed, &stored_key(1));
    assert_ne!(expected, ranked(&tailed, command()), "the tail changed nothing, so the comparison proves nothing");
}

#[test]
fn a_fan_in_read_folds_each_keys_tail() {
    let dir = tempfile::tempdir().unwrap();
    let (whole, tailed) = pair(dir.path(), &stored_key(1));
    // A second key without a tail, on both engines, so the fan-in mixes a tailed key with a plain one.
    for engine in [&whole, &tailed] {
        merge(engine, &stored_key(2), STAMP, 4, 3);
    }
    let command = || Command::WindowReduceFanInRank { keys: vec![stored_key(1), stored_key(2)], spec: spec() };
    assert_eq!(
        ranked(&whole, command()),
        ranked(&tailed, command()),
        "a fan-in read did not fold the tail of one of its keys"
    );
}

#[test]
fn the_merge_planner_sees_a_cell_the_tail_holds_as_already_there() {
    let dir = tempfile::tempdir().unwrap();
    let (whole, tailed) = pair(dir.path(), &stored_key(1));
    // Merge member 2 again. In the WHOLE engine it is stored, so the write MERGES a cell; the tailed
    // one must say the same although its stored bytes do not hold the member.
    let again = Command::FeatureAppendWithPolicy {
        key: stored_key(1),
        points: vec![FeaturePoint { timestamp_ms: STAMP, value: request(2, 1) }],
        policy: FeatureWritePolicy::MergeReduce,
        retry_token: None,
    };
    let counts = |engine: &TemporalEngine| {
        // Validation plans the write without storing it: `CountOnly` through the shared planner.
        engine.shards.with_state(1, |state| {
            let shard = state.expect("shard 1 is loaded");
            let (start, end) = shard.routing_range();
            let Command::FeatureAppendWithPolicy { points, .. } = &again else { unreachable!() };
            let plan = crate::engine::cell_merge_append::plan_cell_merge(
                &engine.cache.for_shard(1),
                &engine.block_store,
                1,
                shard.features().get(&stored_key(1)[..]),
                shard.sample_tails(&stored_key(1)),
                &stored_key(1),
                crate::engine::hashing::block_routing_bucket(&stored_key(1), start, end),
                points,
                crate::engine::cell_merge_append::PlanOutput::CountOnly,
            )
            .expect("the request plans");
            (plan.cells_created, plan.cells_merged)
        })
    };
    assert_eq!(counts(&whole), (0, 1), "the control engine stores member 2 whole");
    assert_eq!(counts(&tailed), counts(&whole), "the planner did not see the cell the tail holds");
    forget(&tailed, &stored_key(1));
    assert_eq!(counts(&tailed), (1, 0), "without its tail the planner sees a new cell: the control");
}
