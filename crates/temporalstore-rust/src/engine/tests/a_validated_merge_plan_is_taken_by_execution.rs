// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE MERGE A MERGE-REDUCE WRITE VALIDATES IS THE MERGE IT EXECUTES, DONE ONCE.
//!
//! Validation merges the request into the stored samples to know it is accepted, and execution
//! merges the same request into the same samples to encode what it writes. Validation leaves its
//! merged cells for execution, which takes them when nothing they were made from has changed.
//!
//!   * `execution_takes_the_plan_validation_left` counts the plans execution took: one per write
//!     through the real `execute` path, for a write into nothing, into a stored sample, and across
//!     several timestamps. A path that never leaves the plan, or never takes it, reads zero.
//!   * `a_write_with_the_plan_taken_stores_what_a_write_that_merged_again_stores` drives one random
//!     sequence of writes (new members, repeated members, several timestamps, a request that
//!     repeats a timestamp, one refused for passing the cell limit) twice, once with the plan left
//!     and once without, and compares every receipt, every refusal and every stored value byte for
//!     byte.
//!   * a refused request leaves nothing behind: the next write of another key does not take it.

#![allow(clippy::all)]
use super::*;

use crate::engine::cell_merge_append::{HANDOFF_HITS, HANDOFF_OFF};
use crate::engine::cell_set::{
    self, Cell, CellHeader, CellKey, DimSpec, DimType, DimValue, EntityType, EntityValue, KeySpec, LaneReducer,
    LaneSpec, Member, HEADER_VERSION, MAX_CELLS_PER_SAMPLE,
};

fn spec() -> KeySpec {
    KeySpec {
        namespace: "ns".to_string(),
        entity: EntityType::U64,
        dimensions: vec![DimSpec { name: "channel".to_string(), ty: DimType::U16, required: true }],
    }
}

fn header() -> CellHeader {
    CellHeader {
        version: HEADER_VERSION,
        key: spec(),
        labels: vec!["slot".to_string()],
        lanes: vec![
            LaneSpec { name: "watch".to_string(), reducer: LaneReducer::Sum },
            LaneSpec { name: "peak".to_string(), reducer: LaneReducer::Max },
        ],
    }
}

fn key_for(entity: u64) -> String {
    cell_set::encode_key(
        &spec(),
        &CellKey { entity: EntityValue::U64(entity), dims: vec![Some(DimValue::U16(3))] },
    )
    .expect("the key fits the spec")
}

fn point(timestamp_ms: u64, members: impl Iterator<Item = u64>, salt: i64) -> FeaturePoint {
    let cells: Vec<Cell> = members
        .map(|m| Cell { member: Member::U64(m), labels: vec![m % 7], lanes: vec![salt + (m % 5) as i64, salt * (m % 3) as i64] })
        .collect();
    FeaturePoint { timestamp_ms, value: cell_set::encode_value(&header(), &cells).expect("the request encodes") }
}

fn engine_on(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(1 << 20, dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    engine.load_shard(1);
    engine
}

fn merge(engine: &TemporalEngine, key: &str, points: Vec<FeaturePoint>) -> ExecuteResponse {
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points,
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    })
}

fn stored(engine: &TemporalEngine, key: &str) -> Vec<FeaturePoint> {
    match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: Some(1_000_000) },
        })
        .response
    {
        CommandResponse::FeaturePoints { points } => points,
        other => panic!("expected FeaturePoints, got {other:?}"),
    }
}

fn hits() -> u64 {
    HANDOFF_HITS.with(|n| n.get())
}

#[test]
fn execution_takes_the_plan_validation_left() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path());
    // This test is about the whole-sample path, which a write takes only while tails are off.
    crate::engine::sample_tail::set_tails_enabled(false);
    let key = key_for(1);
    HANDOFF_OFF.with(|off| off.set(false));

    let before = hits();
    assert!(merge(&engine, &key, vec![point(100, 0..64, 1)]).status.ok);
    assert_eq!(hits() - before, 1, "a write into nothing takes the plan validation left");

    let before = hits();
    assert!(merge(&engine, &key, vec![point(100, 10..11, 2)]).status.ok);
    assert_eq!(hits() - before, 1, "one cell into a stored sample takes it");

    let before = hits();
    assert!(merge(&engine, &key, vec![point(100, 0..4, 3), point(200, 0..4, 3), point(300, 5..9, 3)]).status.ok);
    assert_eq!(hits() - before, 1, "a write over several timestamps takes one plan, not one per timestamp");

    let before = hits();
    assert!(merge(&engine, &key, vec![point(200, 0..2, 4), point(200, 2..4, 4)]).status.ok);
    assert_eq!(hits() - before, 1, "a request that repeats a timestamp takes it too");
}

#[test]
fn a_refused_request_leaves_no_plan_for_the_next_write() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path());
    // This test is about the whole-sample path, which a write takes only while tails are off.
    crate::engine::sample_tail::set_tails_enabled(false);
    let (a, b) = (key_for(1), key_for(2));
    HANDOFF_OFF.with(|off| off.set(false));
    assert!(merge(&engine, &a, vec![point(100, 0..16, 1)]).status.ok);

    // The same sample written under another lane reducer: the header check refuses it, after the
    // merge has begun and before it can finish.
    let mut other = header();
    other.lanes[0].reducer = LaneReducer::Max;
    let cells = vec![Cell { member: Member::U64(3), labels: vec![3], lanes: vec![1, 1] }];
    let refused = merge(
        &engine,
        &a,
        vec![FeaturePoint { timestamp_ms: 100, value: cell_set::encode_value(&other, &cells).unwrap() }],
    );
    assert!(!refused.status.ok, "a request under another header is refused");

    let before = hits();
    assert!(merge(&engine, &b, vec![point(100, 0..8, 1)]).status.ok);
    assert_eq!(hits() - before, 1, "the next write takes its own plan");
    let written = stored(&engine, &b);
    assert_eq!(written.len(), 1);
    let (_, cells) = cell_set::decode_value(&written[0].value).expect("a cell sample");
    assert_eq!(cells.len(), 8, "and stores its own cells, not another request's");
}

/// A small deterministic generator, so a failure names its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// One sequence of writes against a fresh engine; the receipts and refusals it answered and what
/// every key then stores.
fn run(seed: u64, plan_left: bool) -> (Vec<String>, Vec<Vec<(u64, Vec<u8>)>>) {
    HANDOFF_OFF.with(|off| off.set(!plan_left));
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path());
    // This test is about the whole-sample path, which a write takes only while tails are off.
    crate::engine::sample_tail::set_tails_enabled(false);
    let mut rng = Rng(seed | 1);
    let mut answers = Vec::new();
    for _ in 0..120 {
        let key = key_for(1 + rng.below(3));
        let points = (0..1 + rng.below(3))
            .map(|_| {
                let at = 100 * (1 + rng.below(4));
                let start = rng.below(300);
                let width = 1 + rng.below(40);
                let width = if rng.below(40) == 0 { MAX_CELLS_PER_SAMPLE as u64 } else { width };
                point(at, start..start + width, rng.below(9) as i64)
            })
            .collect();
        let response = merge(&engine, &key, points);
        answers.push(format!("{} {:?}", response.status.ok, response.response));
    }
    let stores = (1..=3)
        .map(|e| stored(&engine, &key_for(e)).into_iter().map(|p| (p.timestamp_ms, p.value)).collect())
        .collect();
    HANDOFF_OFF.with(|off| off.set(false));
    (answers, stores)
}

#[test]
fn a_write_with_the_plan_taken_stores_what_a_write_that_merged_again_stores() {
    for seed in [3u64, 17, 29, 101, 977] {
        let before = hits();
        let with = run(seed, true);
        let taken = hits() - before;
        let before = hits();
        let without = run(seed, false);
        assert_eq!(hits() - before, 0, "seed {seed}: with no plan left, none is taken");
        assert!(taken > 0, "seed {seed}: the sequence took no plan, so it compared nothing");
        assert_eq!(with.0, without.0, "seed {seed}: every receipt and refusal is the same");
        assert_eq!(with.1, without.1, "seed {seed}: every stored value is the same bytes");
    }
}
