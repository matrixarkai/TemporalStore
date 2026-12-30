// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A TAIL ENDS WITH THE SAMPLE IT WAS WRITTEN AGAINST, WHATEVER ENDS THE SAMPLE.
//!
//! A tail is a deferred merge into the sample stored at its stamp, so it means something only while
//! that sample is the stored one. This file takes a key that holds a tail at two stamps, ends the
//! sample at one of them by each command that can, and checks two things against an engine that
//! wrote the same requests whole (tails off):
//!
//!   * every answer is the whole engine's, byte for byte, which is what a tail folded into a sample
//!     it was not written against would break;
//!   * the tail of the ended stamp is gone and the tail of the other stamp is not touched, so the
//!     clear is as narrow as the change.
//!
//! The key is then written again, and again the answers match: a leftover tail would fold into the
//! new sample.
//!
//! THE CONTROLS. Each case first asserts that the tail was there to be cleared, and the untouched
//! stamp's tail is asserted to survive, so a command that cleared everything (or nothing, with the
//! answers matching only because the tail never formed) cannot pass.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, stored_key};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::set_tails_enabled;
use crate::types::{CellMemberFilter, CellMemberId, WindowReduceRemoveSpec, WindowReduceRollupSpec};

const OLD: u64 = 100;
const NEW: u64 = 200;

fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn merge(engine: &TemporalEngine, tails: bool, key: &str, stamp: u64, cells: &[(u64, i64)]) {
    set_tails_enabled(tails);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppendWithPolicy {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(cells) }],
            policy: FeatureWritePolicy::MergeReduce,
            retry_token: None,
        },
    });
    set_tails_enabled(false);
    assert!(response.status.ok, "{:?}", response.status);
}

fn run(engine: &TemporalEngine, command: Command) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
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

/// The stamps that hold a tail.
fn tailed_stamps(engine: &TemporalEngine, key: &str) -> Vec<u64> {
    engine.shards.with_state(1, |state| {
        state.expect("shard 1 is loaded").sample_tails(key).map(|tails| tails.stamps().collect()).unwrap_or_default()
    })
}

/// Two engines holding the same key: one whole, one with a tail at each of two stamps.
fn pair(dir: &std::path::Path, cap: Option<usize>, key: &str) -> (TemporalEngine, TemporalEngine) {
    let (whole, tailed) = (open(&dir.join("whole"), cap), open(&dir.join("tailed"), cap));
    for (engine, tails) in [(&whole, false), (&tailed, true)] {
        merge(engine, tails, key, OLD, &[(1, 5)]);
        merge(engine, tails, key, NEW, &[(5, 7)]);
        merge(engine, tails, key, OLD, &[(2, 11)]);
        merge(engine, tails, key, NEW, &[(6, 3)]);
    }
    assert_eq!(vec![OLD, NEW], tailed_stamps(&tailed, key), "the tails were not there to be cleared");
    assert!(tailed_stamps(&whole, key).is_empty());
    (whole, tailed)
}

fn same(whole: &TemporalEngine, tailed: &TemporalEngine, key: &str, what: &str) {
    assert_eq!(raw(whole, key), raw(tailed, key), "{what}: the answers differ");
}

/// Ends the sample at `OLD` by `end`, then checks the narrow clear and a write after it.
fn ends_the_old_sample(
    what: &str,
    cap: Option<usize>,
    seed: u64,
    end: impl Fn(&TemporalEngine, &str),
    old_tail_may_survive: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let key = stored_key(seed);
    let (whole, tailed) = pair(dir.path(), cap, &key);
    end(&whole, &key);
    end(&tailed, &key);
    same(&whole, &tailed, &key, what);
    let left = tailed_stamps(&tailed, &key);
    assert!(old_tail_may_survive || !left.contains(&OLD), "{what}: the tail of the ended sample was left ({left:?})");
    assert!(left.contains(&NEW), "{what}: the tail of a sample nothing touched was cleared ({left:?})");

    // The key is written again at both stamps, and the answers still match.
    for (engine, tails) in [(&whole, false), (&tailed, true)] {
        merge(engine, tails, &key, OLD, &[(3, 1)]);
        merge(engine, tails, &key, NEW, &[(7, 2)]);
    }
    same(&whole, &tailed, &key, &format!("{what}, written again"));
}

#[test]
fn a_whole_write_over_the_sample_takes_its_tail() {
    ends_the_old_sample(
        "an upsert",
        None,
        1,
        |engine, key| {
            run(engine, Command::FeatureAppend { key: key.to_string(), points: vec![FeaturePoint { timestamp_ms: OLD, value: value_of(&[(9, 1)]) }] })
        },
        false,
    );
}

#[test]
fn a_rollup_takes_the_tails_of_the_samples_it_folds() {
    ends_the_old_sample(
        "a rollup",
        None,
        2,
        |engine, key| {
            // Everything stamped below 150 folds into one sample at the start of its bucket.
            let spec = WindowReduceRollupSpec {
                older_than_ms: 150,
                bucket_ms: 1000,
                cap: None,
                anchor: Default::default(),
                coarser_tiers: Vec::new(),
                truncate: None,
            };
            run(engine, Command::WindowReduceRollup { key: key.to_string(), spec })
        },
        false,
    );
}

#[test]
fn a_removal_takes_the_tail_of_a_sample_it_rewrites_and_leaves_the_others() {
    ends_the_old_sample(
        "a removal",
        None,
        3,
        |engine, key| {
            // Member 2 exists only in the sample at OLD (the tail wrote it).
            let spec = WindowReduceRemoveSpec {
                start_ms: None,
                end_ms: None,
                members: CellMemberFilter { include: Some(vec![CellMemberId::U64(2)]), exclude: Vec::new() },
                filters: Vec::new(),
            };
            run(engine, Command::WindowReduceRemove { key: key.to_string(), spec })
        },
        false,
    );
}

#[test]
fn a_trim_by_count_takes_the_tail_of_the_sample_it_drops() {
    // Two samples are kept, so an append at a newer stamp drops the oldest, which holds a tail.
    ends_the_old_sample(
        "a trim",
        Some(2),
        4,
        |engine, key| {
            run(engine, Command::FeatureAppend { key: key.to_string(), points: vec![FeaturePoint { timestamp_ms: 300, value: value_of(&[(8, 1)]) }] })
        },
        false,
    );
}

#[test]
fn an_expired_key_starts_again_with_no_tail() {
    let dir = tempfile::tempdir().unwrap();
    let key = stored_key(5);
    let (whole, tailed) = pair(dir.path(), None, &key);
    for engine in [&whole, &tailed] {
        run(engine, Command::CommonExpire { key: key.clone(), ttl_ms: 1 });
    }
    std::thread::sleep(std::time::Duration::from_millis(60));
    // The first write after the deadline retires the old key, tails and all.
    for (engine, tails) in [(&whole, false), (&tailed, true)] {
        merge(engine, tails, &key, OLD, &[(1, 5)]);
    }
    same(&whole, &tailed, &key, "a write after expiry");
    assert!(tailed_stamps(&tailed, &key).is_empty(), "an expired key's tails survived it");
    for (engine, tails) in [(&whole, false), (&tailed, true)] {
        merge(engine, tails, &key, OLD, &[(2, 11)]);
    }
    same(&whole, &tailed, &key, "written again after expiry");
}

#[test]
fn a_clear_is_replayed_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let key = stored_key(6);
    let (whole, tailed) = pair(dir.path(), None, &key);
    let end = |engine: &TemporalEngine| {
        run(engine, Command::FeatureAppend { key: key.clone(), points: vec![FeaturePoint { timestamp_ms: OLD, value: value_of(&[(9, 1)]) }] })
    };
    end(&whole);
    end(&tailed);
    assert_eq!(vec![NEW], tailed_stamps(&tailed, &key));
    drop(tailed);
    for _ in 0..2 {
        let reopened = open(&dir.path().join("tailed"), None);
        assert_eq!(vec![NEW], tailed_stamps(&reopened, &key), "the restart brought a cleared tail back");
        same(&whole, &reopened, &key, "after a restart");
    }
}
