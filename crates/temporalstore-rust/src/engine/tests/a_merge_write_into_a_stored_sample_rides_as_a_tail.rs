// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A MERGE WRITE INTO A STORED SAMPLE RIDES AS A TAIL, AND NOTHING CAN TELL FROM THE ANSWERS.
//!
//! With tails on (a test turns them on for its own thread; the engine ships them off until the
//! clears that make them safe exist), a merge-reduce append into a stamp that already holds a stored
//! sample is appended to that sample's tail instead of rewriting it. Two engines take the same
//! requests, one with tails off and one with them on, and everything a client can ask is compared:
//! the receipts, a range read of the raw values, a ranked read.
//!
//! WHAT EACH GUARD CAN ONLY PASS ON THE NEW PATH.
//!   * the second write is a tail write: the stamp's block address is the one it was before the
//!     write (nothing was rewritten) and the tail holds one write. THE CONTROL is the engine with
//!     tails off, whose address moves with every write.
//!   * a request too wide for the tail's room is stored whole, which folds the tail into the new
//!     sample and clears it.
//!   * a restart brings the tail back, whether it comes from the image or from the log.
//!   * the replay arm applies an item once however often a record is replayed, clears on a clear
//!     item, forgets the tails of a key with no series and refuses a value that is not one item.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, rank_spec, stored_key};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::{set_tails_enabled, TailItem};
use crate::engine::timestamped_series::TimestampedSeries;
use crate::wal::WalOutcomeItem;

const STAMP: u64 = 100;

fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn engine_on(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(1 << 20, dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    engine.load_shard(1);
    engine
}

/// (samples written, cells created, cells merged)
fn merge(engine: &TemporalEngine, tails: bool, key: &str, cells: &[(u64, i64)]) -> (u64, u64, u64) {
    set_tails_enabled(tails);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: STAMP, value: value_of(cells) }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    });
    set_tails_enabled(false);
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::CellMergeReceipt { samples_written, cells_created, cells_merged, replayed } => {
            assert!(!replayed);
            (samples_written, cells_created, cells_merged)
        }
        other => panic!("a merge-reduce append answers a receipt, got {other:?}"),
    }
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

fn ranked(engine: &TemporalEngine, key: &str) -> String {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::WindowReduceRank { key: key.to_string(), spec: rank_spec() },
    });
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

/// How many writes the stamp's tail holds, `None` for no tail.
fn tail_writes(engine: &TemporalEngine, key: &str) -> Option<usize> {
    engine.shards.with_state(1, |state| {
        state.expect("shard 1 is loaded").sample_tails(key).and_then(|tails| tails.tail(STAMP)).map(|t| t.write_count())
    })
}

fn address(engine: &TemporalEngine, key: &str) -> Option<crate::block_store::ElementEntry> {
    engine.shards.with_state(1, |state| {
        state.expect("shard 1 is loaded").features().get(key).and_then(|series| series.get(STAMP)).cloned()
    })
}

fn same_answers(a: &TemporalEngine, b: &TemporalEngine, key: &str) {
    assert_eq!(raw(a, key), raw(b, key), "a range read differs");
    assert_eq!(ranked(a, key), ranked(b, key), "a ranked read differs");
}

#[test]
fn a_second_write_rides_as_a_tail_and_every_answer_is_what_a_whole_write_gives() {
    let dir = tempfile::tempdir().unwrap();
    let (whole, tailed) = (engine_on(&dir.path().join("whole")), engine_on(&dir.path().join("tailed")));
    let key = stored_key(1);

    // The first write has no base to ride on: stored whole by both.
    for (engine, tails) in [(&whole, false), (&tailed, true)] {
        assert_eq!((1, 1, 0), merge(engine, tails, &key, &[(1, 5)]));
    }
    assert_eq!(None, tail_writes(&tailed, &key), "a first write made a tail");
    let base = address(&tailed, &key);

    // The second and third are merges into it: a new member, then an existing one.
    for cells in [&[(2u64, 11i64)][..], &[(1, 2)][..]] {
        let expected = merge(&whole, false, &key, cells);
        assert_eq!(expected, merge(&tailed, true, &key, cells), "the receipt differs");
        same_answers(&whole, &tailed, &key);
    }
    assert_eq!(Some(2), tail_writes(&tailed, &key), "the two merges were not tail writes");
    assert_eq!(base, address(&tailed, &key), "a tail write rewrote the sample");
    // THE CONTROL: the engine with tails off rewrote it each time.
    assert_eq!(None, tail_writes(&whole, &key));
    assert_ne!(base, address(&whole, &key), "the whole path did not move the address, so the comparison above proves nothing");
}

#[test]
fn a_write_too_wide_for_the_tail_is_stored_whole_and_clears_it() {
    let dir = tempfile::tempdir().unwrap();
    let (whole, tailed) = (engine_on(&dir.path().join("whole")), engine_on(&dir.path().join("tailed")));
    let key = stored_key(2);
    for (engine, tails) in [(&whole, false), (&tailed, true)] {
        merge(engine, tails, &key, &[(1, 5)]);
        merge(engine, tails, &key, &[(2, 7)]);
    }
    assert_eq!(Some(1), tail_writes(&tailed, &key));
    let before = address(&tailed, &key);

    // More cells than the tail may hold (a tail over a one-cell sample holds 64): stored whole.
    let wide: Vec<(u64, i64)> = (100..170).map(|m| (m, 1)).collect();
    assert_eq!(merge(&whole, false, &key, &wide), merge(&tailed, true, &key, &wide));
    assert_eq!(None, tail_writes(&tailed, &key), "a whole write left the tail it folded");
    assert_ne!(before, address(&tailed, &key), "the wide write did not rewrite the sample");
    same_answers(&whole, &tailed, &key);

    // And the key rides on a fresh tail afterwards.
    assert_eq!(merge(&whole, false, &key, &[(3, 1)]), merge(&tailed, true, &key, &[(3, 1)]));
    assert_eq!(Some(1), tail_writes(&tailed, &key));
    same_answers(&whole, &tailed, &key);
}

#[test]
fn a_restart_brings_the_tail_back() {
    let dir = tempfile::tempdir().unwrap();
    let whole = engine_on(&dir.path().join("whole"));
    let key = stored_key(3);
    merge(&whole, false, &key, &[(1, 5)]);
    merge(&whole, false, &key, &[(2, 11)]);
    merge(&whole, false, &key, &[(1, 2)]);
    {
        let tailed = engine_on(&dir.path().join("tailed"));
        merge(&tailed, true, &key, &[(1, 5)]);
        merge(&tailed, true, &key, &[(2, 11)]);
        merge(&tailed, true, &key, &[(1, 2)]);
        assert_eq!(Some(2), tail_writes(&tailed, &key));
    }
    // Reopened, twice: whatever the load replays, the tail and the answers are the same.
    for _ in 0..2 {
        let reopened = engine_on(&dir.path().join("tailed"));
        assert_eq!(Some(2), tail_writes(&reopened, &key), "the tail did not survive the restart");
        same_answers(&whole, &reopened, &key);
    }
}

fn item(key: &str, value: Option<Vec<u8>>) -> WalOutcomeItem {
    WalOutcomeItem {
        kind: "sample_tail".into(),
        object_key: key.to_string(),
        element_name: None,
        object_id: 0,
        routing_bucket: 0,
        address: None,
        value,
        ttl: None,
        deleted: false,
        meta: true,
    }
}

fn write_item(at: usize, cells: &[(u64, i64)]) -> TailItem {
    let value = value_of(cells);
    let (_, packed) = cell_set::split_value_raw(&value).expect("a cell sample");
    TailItem { stamp: STAMP, base_cells: 1, cells: cells.len(), packed: packed.to_vec(), at }
}

#[test]
fn the_replay_arm_applies_an_item_once_clears_on_a_clear_and_refuses_what_is_not_an_item() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path());
    let key = stored_key(4);
    merge(&engine, false, &key, &[(1, 5)]);
    let install = |value: Option<Vec<u8>>| engine.apply_outcome_item(1, &item(&key, value), &[]);

    assert!(install(Some(write_item(0, &[(2, 11)]).encode())));
    assert_eq!(Some(1), tail_writes(&engine, &key));
    // The same record replayed again (the image was flushed after it): nothing changes.
    assert!(install(Some(write_item(0, &[(2, 11)]).encode())));
    assert_eq!(Some(1), tail_writes(&engine, &key), "an item applied twice made two writes");
    // The next write, and the one after it applied out of order.
    assert!(install(Some(write_item(1, &[(1, 2)]).encode())));
    assert_eq!(Some(2), tail_writes(&engine, &key));
    assert!(install(Some(write_item(5, &[(9, 9)]).encode())));
    assert_eq!(Some(2), tail_writes(&engine, &key), "an item from a later stretch of the log was applied");

    // What a reader sees is the fold of the two writes.
    let whole = engine_on(&dir.path().join("whole"));
    merge(&whole, false, &key, &[(1, 5)]);
    merge(&whole, false, &key, &[(2, 11)]);
    merge(&whole, false, &key, &[(1, 2)]);
    same_answers(&whole, &engine, &key);

    assert!(install(Some(TailItem::clear(STAMP).encode())));
    assert_eq!(None, tail_writes(&engine, &key), "a clear item left the tail");

    // A value that is not one item in its one spelling is refused, and so is a missing one.
    assert!(!install(Some(vec![1, 2, 3])));
    assert!(!install(None));

    // A key that holds no series remembers no tail.
    let absent = stored_key(5);
    assert!(engine.apply_outcome_item(1, &item(&absent, Some(write_item(0, &[(2, 11)]).encode())), &[]));
    assert_eq!(None, tail_writes(&engine, &absent));
}
