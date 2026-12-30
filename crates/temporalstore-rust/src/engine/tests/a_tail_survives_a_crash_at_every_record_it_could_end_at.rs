// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A TAIL SURVIVES A CRASH AT EVERY RECORD BOUNDARY, AND A TORN RECORD TAKES THE WHOLE WRITE.
//!
//! A tail write is one log item in the record of the command that made it, and a clear is one item
//! in the record of the command that ended the sample. So a log cut at a record boundary has to give
//! exactly the state after that many commands, tail and all, and a log torn inside a record has to
//! give the state before that record: never half of a write, never a clear without its write.
//!
//! The four arms the design names, each cut at every boundary and torn inside every record:
//!   * after a tail write;
//!   * after a whole write that cleared a tail;
//!   * between an image flush that holds a tail and the log written after it;
//!   * a removal, and a trim, after a tail write.
//!
//! HOW A CRASH IS MADE. The engine runs its commands; after each one the log's record end is read
//! from the log itself. The directory is then copied (the engine is idle, nothing is unloaded) and
//! the copy's log is cut at a record end, or torn three bytes before one, and opened.
//!
//! WHAT IT IS COMPARED TO. A second engine takes the same commands with tails off. After each
//! command both engines' answers (a range read of the raw values, a ranked read) are recorded, and
//! a reopened copy has to give the recorded answers of the command it was cut at. The tail state
//! (stamp and writes held) of the live engine after each command is recorded too, and the reopened
//! copy has to hold the same tails, so a tail that the answers cannot show is still checked.
//!
//! THE CONTROLS. Each arm asserts that the tail it is about was there before the command that ends
//! it and gone after, so a scenario in which no tail ever formed cannot pass. A torn record is
//! asserted to lie strictly inside the record, after the previous record's end.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, rank_spec, stored_key};
use crate::control::{Config, LoadShardRequest, SetConfigRequest};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::set_tails_enabled;
use crate::types::{CellMemberFilter, CellMemberId, WindowReduceRemoveSpec};

const OLD: u64 = 100;
const NEW: u64 = 200;

#[derive(Clone, Debug)]
enum Step {
    /// A merge-reduce write of these cells at a stamp.
    Merge(u64, Vec<(u64, i64)>),
    /// A merge wider than any tail holds, so it is stored whole.
    Wide(u64),
    /// A plain append, which replaces the sample at its stamp.
    Upsert(u64, Vec<(u64, i64)>),
    /// Removes one member from every sample.
    Remove(u64),
}

fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn command_of(key: &str, step: &Step) -> Command {
    match step {
        Step::Merge(stamp, cells) => merge_command(key, *stamp, cells),
        Step::Wide(stamp) => {
            let cells: Vec<(u64, i64)> = (1000..1070).map(|m| (m, 1)).collect();
            merge_command(key, *stamp, &cells)
        }
        Step::Upsert(stamp, cells) => Command::FeatureAppend {
            key: key.to_string(),
            points: vec![FeaturePoint { timestamp_ms: *stamp, value: value_of(cells) }],
        },
        Step::Remove(member) => Command::WindowReduceRemove {
            key: key.to_string(),
            spec: WindowReduceRemoveSpec {
                start_ms: None,
                end_ms: None,
                members: CellMemberFilter { include: Some(vec![CellMemberId::U64(*member)]), exclude: Vec::new() },
                filters: Vec::new(),
            },
        },
    }
}

fn merge_command(key: &str, stamp: u64, cells: &[(u64, i64)]) -> Command {
    Command::FeatureAppendWithPolicy {
        key: key.to_string(),
        points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(cells) }],
        policy: FeatureWritePolicy::MergeReduce,
        retry_token: None,
    }
}

fn apply(engine: &TemporalEngine, tails: bool, key: &str, step: &Step) {
    set_tails_enabled(tails);
    let response = engine.execute(ExecuteRequest { shard_id: 1, command: command_of(key, step) });
    set_tails_enabled(false);
    assert!(response.status.ok, "{step:?}: {:?}", response.status);
}

#[derive(Clone, Debug, PartialEq)]
struct Answers {
    raw: Vec<(u64, Vec<u8>)>,
    ranked: String,
}

fn answers(engine: &TemporalEngine, key: &str) -> Answers {
    let raw = match engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: Some(100) },
        })
        .response
    {
        CommandResponse::FeaturePoints { points } => points.into_iter().map(|p| (p.timestamp_ms, p.value)).collect(),
        // A key that holds nothing answers with no response body.
        CommandResponse::Empty => Vec::new(),
        other => panic!("expected FeaturePoints, got {other:?}"),
    };
    let ranked = format!(
        "{:?}",
        engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::WindowReduceRank { key: key.to_string(), spec: rank_spec() },
            })
            .response
    );
    Answers { raw, ranked }
}

/// The tails the key holds: stamp and the writes each holds.
fn tails_of(engine: &TemporalEngine, key: &str) -> Vec<(u64, usize)> {
    engine.shards.with_state(1, |state| {
        let state = state.expect("shard 1 is loaded");
        match state.sample_tails(key) {
            None => Vec::new(),
            Some(tails) => tails.stamps().map(|stamp| (stamp, tails.tail(stamp).unwrap().write_count())).collect(),
        }
    })
}

/// Where the log's records end, read from the log.
fn record_end(engine: &TemporalEngine) -> (std::path::PathBuf, u64) {
    let info = engine.wal_store.info(1).expect("the log reports its length");
    (info.path.clone(), info.persistent_length_bytes)
}

/// A reopened engine. The retention cap is stated again (a refusal, the stored configuration being
/// as new, is not an error), and the load has to say that it succeeded: a load that fails reads as
/// an empty store, which would pass for a write that was lost.
fn reopen(dir: &std::path::Path, cap: Option<usize>) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        256 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let loaded = engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        load_version: 0,
        local_node_id: None,
        shard_uri: String::new(),
        start_routing_bucket: 0,
        end_routing_bucket: u32::MAX,
        readonly: false,
        table_name: String::new(),
    });
    assert!(loaded.status.ok, "the reopen did not load the shard: {} {}", loaded.status.code, loaded.status.message);
    if let Some(cap) = cap {
        let _ = engine.set_config(SetConfigRequest {
            shard_id: 1,
            config: Config { version: 3, feature_max_size: cap, ..Default::default() },
        });
    }
    engine
}

struct Arm {
    name: &'static str,
    cap: Option<usize>,
    steps: Vec<Step>,
    /// The image is flushed after this step (it holds that step), if any.
    image_after: Option<usize>,
    /// The step that ends the sample at `OLD` (and its tail), if the arm has one.
    clears_at: Option<usize>,
}

/// One run of an arm's commands, ended by a crash (both engines dropped, nothing unloaded or
/// dumped). The directory is left as the crash left it; a cut is made in place, on a run of its own.
struct Played {
    root: tempfile::TempDir,
    key: String,
    /// Where each record ends in the log.
    ends: Vec<u64>,
    /// The whole-write engine's answers after each command.
    expected: Vec<Answers>,
    /// The tails the tailed engine held after each command.
    tails: Vec<Vec<(u64, usize)>>,
    log: std::path::PathBuf,
}

fn play(arm: &Arm, seed: u64) -> Played {
    let root = tempfile::tempdir().unwrap();
    let key = stored_key(seed);
    let (whole, tailed) = (open(&root.path().join("whole"), arm.cap), open(&root.path().join("tailed"), arm.cap));
    let mut expected: Vec<Answers> = Vec::new();
    let mut tails: Vec<Vec<(u64, usize)>> = Vec::new();
    let mut ends: Vec<u64> = Vec::new();
    let mut log = None;
    for (index, step) in arm.steps.iter().enumerate() {
        apply(&whole, false, &key, step);
        apply(&tailed, true, &key, step);
        let (path, end) = record_end(&tailed);
        assert!(ends.last().map_or(true, |last| end > *last), "{}: step {index} wrote no record", arm.name);
        ends.push(end);
        log = Some(path);
        let (a, b) = (answers(&whole, &key), answers(&tailed, &key));
        assert_eq!(a, b, "{}: the live engines differ after step {index}", arm.name);
        expected.push(a);
        tails.push(tails_of(&tailed, &key));
        if arm.image_after == Some(index) {
            tailed.flush_shard_index(1);
        }
    }
    assert!(tails.iter().any(|t| !t.is_empty()), "{}: no tail ever formed", arm.name);
    assert!(tails_of(&whole, &key).is_empty());
    if let Some(at) = arm.clears_at {
        assert!(tails[at - 1].iter().any(|(s, _)| *s == OLD), "{}: no tail was there to clear", arm.name);
        assert!(!tails[at].iter().any(|(s, _)| *s == OLD), "{}: step {at} left the tail", arm.name);
    }
    drop(tailed);
    drop(whole);
    Played { root, key, ends, expected, tails, log: log.unwrap() }
}

impl Played {
    /// The log of the dead engine cut to `len` bytes, then opened.
    fn reopened_at(&self, len: u64, cap: Option<usize>) -> TemporalEngine {
        let file = std::fs::OpenOptions::new().write(true).open(&self.log).unwrap();
        file.set_len(len).unwrap();
        drop(file);
        reopen(&self.root.path().join("tailed"), cap)
    }
}

fn run_arm(arm: Arm, seed: u64) {
    let steps = arm.steps.len();
    {
        // THE CONTROL: the log whole, the dead directory opens to the last answers and tails.
        let played = play(&arm, seed);
        let reopened = played.reopened_at(*played.ends.last().unwrap(), arm.cap);
        assert_eq!(
            played.expected.last().unwrap(),
            &answers(&reopened, &played.key),
            "{}: an uncut log reads differently (record ends {:?})",
            arm.name,
            played.ends
        );
        assert_eq!(played.tails.last().unwrap(), &tails_of(&reopened, &played.key), "{}: an uncut log holds other tails", arm.name);
    }

    let first_cut = arm.image_after.unwrap_or(0);
    for cut in first_cut..steps {
        // Cut at the end of record `cut`: the state after `cut + 1` commands, tail for tail.
        let played = play(&arm, seed);
        let reopened = played.reopened_at(played.ends[cut], arm.cap);
        assert_eq!(played.expected[cut], answers(&reopened, &played.key), "{}: a cut after step {cut} reads differently", arm.name);
        assert_eq!(played.tails[cut], tails_of(&reopened, &played.key), "{}: a cut after step {cut} holds other tails", arm.name);
    }
    for torn in (first_cut + 1).max(1)..steps {
        // Torn inside record `torn`: the state after the commands before it.
        let played = play(&arm, seed);
        let len = played.ends[torn] - 3;
        assert!(len > played.ends[torn - 1], "{}: the tear is not inside the record", arm.name);
        let reopened = played.reopened_at(len, arm.cap);
        assert_eq!(played.expected[torn - 1], answers(&reopened, &played.key), "{}: a tear in step {torn} reads differently", arm.name);
        assert_eq!(played.tails[torn - 1], tails_of(&reopened, &played.key), "{}: a tear in step {torn} holds other tails", arm.name);
    }
    if arm.image_after.is_none() {
        // The first record torn: the key was never written.
        let played = play(&arm, seed);
        let reopened = played.reopened_at(played.ends[0] - 3, arm.cap);
        assert!(answers(&reopened, &played.key).raw.is_empty(), "{}: a torn first record left a sample", arm.name);
        assert!(tails_of(&reopened, &played.key).is_empty());
    }
}

#[test]
fn arm_one_a_crash_after_a_tail_write() {
    run_arm(
        Arm {
            name: "after a tail write",
            cap: None,
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Merge(OLD, vec![(1, 2)]),
                Step::Merge(NEW, vec![(5, 7)]),
                Step::Merge(NEW, vec![(6, 3)]),
            ],
            image_after: None,
            clears_at: None,
        },
        11,
    );
}

#[test]
fn arm_two_a_crash_after_a_whole_write_that_cleared_a_tail() {
    run_arm(
        Arm {
            name: "after a whole write that cleared a tail",
            cap: None,
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Wide(OLD),
                Step::Merge(OLD, vec![(3, 1)]),
            ],
            image_after: None,
            clears_at: Some(2),
        },
        12,
    );
}

#[test]
fn arm_two_b_an_upsert_over_the_sample_clears_it_across_a_crash() {
    run_arm(
        Arm {
            name: "after an upsert over a tailed sample",
            cap: None,
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Upsert(OLD, vec![(9, 1)]),
                Step::Merge(OLD, vec![(3, 1)]),
            ],
            image_after: None,
            clears_at: Some(2),
        },
        13,
    );
}

#[test]
fn arm_three_a_crash_between_an_image_flush_that_holds_a_tail_and_the_log_after_it() {
    run_arm(
        Arm {
            name: "image holds a tail, log after it adds",
            cap: None,
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Merge(OLD, vec![(1, 2)]),
                Step::Merge(OLD, vec![(3, 4)]),
                Step::Merge(NEW, vec![(5, 7)]),
            ],
            image_after: Some(2),
            clears_at: None,
        },
        14,
    );
}

#[test]
fn arm_three_b_the_log_after_an_image_with_a_tail_clears_it() {
    // The tear in the clearing record has to give the image's tail, so the image did carry it.
    run_arm(
        Arm {
            name: "image holds a tail, log after it clears",
            cap: None,
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Merge(OLD, vec![(1, 2)]),
                Step::Upsert(OLD, vec![(9, 1)]),
                Step::Merge(OLD, vec![(3, 4)]),
            ],
            image_after: Some(2),
            clears_at: Some(3),
        },
        15,
    );
}

#[test]
fn arm_four_a_removal_after_a_tail_write() {
    run_arm(
        Arm {
            name: "a removal after a tail write",
            cap: None,
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(NEW, vec![(5, 7)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Remove(2),
                Step::Merge(OLD, vec![(4, 1)]),
            ],
            image_after: None,
            clears_at: Some(3),
        },
        16,
    );
}

#[test]
fn arm_four_b_a_trim_after_a_tail_write() {
    // Two samples are kept: the append at a third stamp drops the oldest, which holds a tail.
    run_arm(
        Arm {
            name: "a trim after a tail write",
            cap: Some(2),
            steps: vec![
                Step::Merge(OLD, vec![(1, 5)]),
                Step::Merge(NEW, vec![(5, 7)]),
                Step::Merge(OLD, vec![(2, 11)]),
                Step::Merge(NEW, vec![(6, 3)]),
                Step::Upsert(300, vec![(8, 1)]),
                Step::Merge(300, vec![(8, 2)]),
            ],
            image_after: None,
            clears_at: Some(4),
        },
        17,
    );
}
