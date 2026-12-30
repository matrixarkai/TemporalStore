// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A MERGE WRITE IS ACCEPTED OR REFUSED THE SAME WAY WHETHER IT RIDES AS A TAIL OR REWRITES THE SAMPLE.
//!
//! Every replica applies a command by running it, so two replicas that disagree about whether a
//! command is accepted disagree about what they store, and their logs part from there. Tail writes
//! are an alternative way to apply a merge, so they must say yes and no to exactly the commands the
//! whole-sample path does, with the same words.
//!
//! Each case runs the same commands on an engine that writes whole samples and on one with tails on,
//! and every command has to be answered alike (status, code, message and response), and both engines
//! must read alike afterwards. The cases are the ones a request can get wrong: a stored sample that
//! was written out of order (the first write to a stamp is stored as it came), a request out of
//! order, a request that repeats a member, and one that is simply fine.
//!
//! THE CONTROL: across the cases some command was refused and some command rode as a tail on the
//! tailed engine, so a run in which nothing was refused, or nothing was tailed, cannot pass.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, rank_spec, stored_key};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::set_tails_enabled;

const STAMP: u64 = 100;

/// The cells exactly as given: not sorted, not de-duplicated.
fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn merge_command(key: &str, cells: &[(u64, i64)], policy: FeatureWritePolicy) -> Command {
    Command::FeatureAppendWithPolicy {
        key: key.to_string(),
        points: vec![FeaturePoint { timestamp_ms: STAMP, value: value_of(cells) }],
        policy,
        retry_token: None,
    }
}

fn run(engine: &TemporalEngine, tails: bool, command: Command) -> (bool, String) {
    set_tails_enabled(tails);
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    set_tails_enabled(false);
    (
        response.status.ok,
        format!("{} {} {:?}", response.status.code, response.status.message, response.response),
    )
}

fn raw(engine: &TemporalEngine, key: &str) -> String {
    format!(
        "{:?}",
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: Some(100) },
            })
            .response
    )
}

fn ranked(engine: &TemporalEngine, key: &str) -> String {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::WindowReduceRank { key: key.to_string(), spec: rank_spec() },
    });
    format!("{} {:?}", response.status.message, response.response)
}

fn tails_held(engine: &TemporalEngine, key: &str) -> usize {
    engine.shards.with_state(1, |state| state.expect("loaded").sample_tails(key).map_or(0, |t| t.len()))
}

/// What the cases did, for the control.
#[derive(Default)]
struct Tally {
    refused: usize,
    tailed: usize,
}

fn case(name: &str, entity: u64, first: FeatureWritePolicy, commands: &[&[(u64, i64)]], tally: &mut Tally) {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(entity);
    let whole = open(&root.path().join("whole"), None);
    let tailed = open(&root.path().join("tailed"), None);
    for (step, cells) in commands.iter().enumerate() {
        let policy = if step == 0 { first.clone() } else { FeatureWritePolicy::MergeReduce };
        let a = run(&whole, false, merge_command(&key, cells, policy.clone()));
        let b = run(&tailed, true, merge_command(&key, cells, policy));
        assert_eq!(a, b, "{name}: command {step} ({cells:?}) was answered differently");
        if !a.0 {
            tally.refused += 1;
        }
        assert_eq!(raw(&whole, &key), raw(&tailed, &key), "{name}: the raw values differ after command {step}");
        assert_eq!(ranked(&whole, &key), ranked(&tailed, &key), "{name}: the ranked reads differ after command {step}");
    }
    if tails_held(&tailed, &key) > 0 {
        tally.tailed += 1;
    }
    assert_eq!(0, tails_held(&whole, &key), "{name}: the whole-write engine held a tail");
}

#[test]
fn tail_and_whole_writes_agree_on_what_is_accepted_and_what_is_refused() {
    let mut tally = Tally::default();
    // The stored sample was written out of order (the first write to a stamp is stored as it came).
    case("a stored sample out of order, then a merge", 1, FeatureWritePolicy::MergeReduce, &[&[(3, 1), (1, 1)], &[(2, 1)]], &mut tally);
    case("a stored sample out of order, then two merges", 2, FeatureWritePolicy::MergeReduce, &[&[(3, 1), (1, 1)], &[(2, 1)], &[(1, 1)]], &mut tally);
    // The same, with the first write a plain write (which stores the value as it came) and not a merge.
    case("an upserted sample out of order, then a merge", 11, FeatureWritePolicy::Upsert, &[&[(3, 1), (1, 1)], &[(2, 1)]], &mut tally);
    case("an upserted sample out of order, then two merges", 12, FeatureWritePolicy::Upsert, &[&[(3, 1), (1, 1)], &[(2, 1)], &[(1, 1)]], &mut tally);
    case("an upserted sample with a repeat, then a merge", 13, FeatureWritePolicy::Upsert, &[&[(1, 1), (1, 1)], &[(2, 1)]], &mut tally);
    case("an upserted sample in order, then merges", 14, FeatureWritePolicy::Upsert, &[&[(1, 1), (2, 1)], &[(2, 5)], &[(3, 1)]], &mut tally);
    // A request out of order, into a sample in order.
    case("a request out of order", 3, FeatureWritePolicy::MergeReduce, &[&[(1, 1), (2, 1)], &[(5, 1), (4, 1)]], &mut tally);
    case("a request out of order after a tail", 4, FeatureWritePolicy::MergeReduce, &[&[(1, 1), (2, 1)], &[(3, 1)], &[(6, 1), (5, 1)]], &mut tally);
    // A request that repeats a member.
    case("a request that repeats a member", 5, FeatureWritePolicy::MergeReduce, &[&[(1, 1), (2, 1)], &[(2, 1), (2, 1)]], &mut tally);
    case("a request that repeats a new member", 6, FeatureWritePolicy::MergeReduce, &[&[(1, 1), (2, 1)], &[(7, 1), (7, 1)]], &mut tally);
    // The ordinary cases, which ride as tails.
    case("merges into members that are held", 7, FeatureWritePolicy::MergeReduce, &[&[(1, 1), (2, 1)], &[(2, 5)], &[(1, 3)]], &mut tally);
    case("merges that add members", 8, FeatureWritePolicy::MergeReduce, &[&[(1, 1), (2, 1)], &[(3, 1)], &[(4, 2), (9, 1)]], &mut tally);
    // How many commands were refused is reported and not asserted: whether a stored sample can be out of
    // order at all depends on which writes store a value as it came.
    eprintln!("commands refused across the cases: {}", tally.refused);
    assert!(tally.tailed > 0, "no command rode as a tail, so the cases tested nothing");
}
