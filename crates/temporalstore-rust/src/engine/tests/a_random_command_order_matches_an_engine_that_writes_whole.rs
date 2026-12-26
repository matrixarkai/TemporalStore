// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY COMMAND THAT TOUCHES A CELL SAMPLE, IN RANDOM ORDER, ANSWERS AS A WHOLE-WRITE ENGINE DOES.
//!
//! Two engines take the same commands, one with tails off (every merge rewrites its sample) and one
//! with them on. The commands are drawn from a seeded generator: merge writes of one to three cells at
//! six stamps over two keys, a merge wider than a tail holds, a plain append over a sample, the
//! removal of a member, a rollup, the delete of a key, a flush of the index image, and a restart of
//! the tailed engine (which replays what the log and the image hold). After EVERY command:
//!
//!   * the two engines answered the command alike (status and response);
//!   * both keys read alike: the raw values and a ranked read;
//!   * no tail belongs to a stamp the series no longer holds (an orphan would fold into whatever is
//!     written there next).
//!
//! Half the seeds keep three samples per key, so the trim clears tails too.
//!
//! THE CONTROL: across the whole run the tailed engine must have held tails, ridden writes on them
//! and cleared them by more than one kind of command, so a generator that never formed a tail, or a
//! switch that never turned on, cannot pass.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, rank_spec, stored_key};
use crate::control::{Config, LoadShardRequest, SetConfigRequest};
use crate::engine::cell_set::{self, Cell, Member};
use crate::engine::sample_tail::set_tails_enabled;
use crate::types::{CellMemberFilter, CellMemberId, WindowReduceRemoveSpec, WindowReduceRollupSpec};

const STAMPS: [u64; 6] = [100, 200, 300, 400, 500, 600];

/// A small deterministic generator, so a failing seed replays.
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

fn value_of(cells: &[(u64, i64)]) -> Vec<u8> {
    let cells: Vec<Cell> = cells
        .iter()
        .map(|(member, hits)| Cell { member: Member::U64(*member), labels: vec![0], lanes: vec![*hits, *hits] })
        .collect();
    cell_set::encode_value(&header(), &cells).expect("the request encodes")
}

fn merge(key: &str, stamp: u64, cells: &[(u64, i64)]) -> Command {
    Command::FeatureAppendWithPolicy {
        key: key.to_string(),
        points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(cells) }],
        policy: FeatureWritePolicy::MergeReduce,
        retry_token: None,
    }
}

/// One to three cells, members strictly ascending as a request has to be (a sample that is not
/// ascending is refused the next time it is read for a merge, on the whole path and only there).
fn cells(rng: &mut Rng) -> Vec<(u64, i64)> {
    let count = 1 + rng.below(3);
    let mut cells: std::collections::BTreeMap<u64, i64> = std::collections::BTreeMap::new();
    for _ in 0..count {
        cells.insert(1 + rng.below(12), 1 + rng.below(9) as i64);
    }
    cells.into_iter().collect()
}

/// Opens a directory that already holds a shard: the retention cap is stated again, and a refusal
/// (the stored configuration is as new) is not an error.
fn reopen(dir: &std::path::Path, cap: Option<usize>) -> TemporalEngine {
    try_reopen(dir, cap).unwrap_or_else(|why| panic!("{why}"))
}

fn try_reopen(dir: &std::path::Path, cap: Option<usize>) -> Result<TemporalEngine, String> {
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
    if !loaded.status.ok {
        return Err(format!("the reopen did not load the shard: {} {}", loaded.status.code, loaded.status.message));
    }
    if let Some(cap) = cap {
        let _ = engine.set_config(SetConfigRequest {
            shard_id: 1,
            config: Config { version: 3, feature_max_size: cap, ..Default::default() },
        });
    }
    Ok(engine)
}

/// What a command was, for the control at the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Kind {
    Merge,
    Wide,
    Upsert,
    Remove,
    Rollup,
    Delete,
}

fn draw(rng: &mut Rng, key: &str) -> (Kind, Command) {
    let stamp = STAMPS[rng.below(STAMPS.len() as u64) as usize];
    match rng.below(100) {
        0..=59 => (Kind::Merge, merge(key, stamp, &cells(rng))),
        60..=64 => {
            let wide: Vec<(u64, i64)> = (1000..1070).map(|m| (m, 1)).collect();
            (Kind::Wide, merge(key, stamp, &wide))
        }
        65..=74 => (
            Kind::Upsert,
            Command::FeatureAppend {
                key: key.to_string(),
                points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(&cells(rng)) }],
            },
        ),
        75..=84 => (
            Kind::Remove,
            Command::WindowReduceRemove {
                key: key.to_string(),
                spec: WindowReduceRemoveSpec {
                    start_ms: None,
                    end_ms: None,
                    members: CellMemberFilter {
                        include: Some(vec![CellMemberId::U64(1 + rng.below(12))]),
                        exclude: Vec::new(),
                    },
                    filters: Vec::new(),
                },
            },
        ),
        85..=91 => (
            Kind::Rollup,
            Command::WindowReduceRollup {
                key: key.to_string(),
                spec: WindowReduceRollupSpec {
                    older_than_ms: STAMPS[1 + rng.below(3) as usize],
                    bucket_ms: 1000,
                    cap: None,
                    anchor: Default::default(),
                    coarser_tiers: Vec::new(),
                    truncate: None,
                },
            },
        ),
        _ => (Kind::Delete, Command::CommonDelete { key: key.to_string() }),
    }
}

fn execute(engine: &TemporalEngine, tails: bool, command: Command) -> (bool, String) {
    set_tails_enabled(tails);
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    set_tails_enabled(false);
    let refusal = if response.status.ok { String::new() } else { format!(" refused: {} {}", response.status.code, response.status.message) };
    (response.status.ok, format!("{:?}{refusal}", response.response))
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
        // A key that holds nothing answers with no response body.
        CommandResponse::Empty => Vec::new(),
        other => panic!("expected FeaturePoints, got {other:?}"),
    }
}

fn ranked(engine: &TemporalEngine, key: &str) -> String {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::WindowReduceRank { key: key.to_string(), spec: rank_spec() },
    });
    format!("{:?}", response.response)
}

fn tails_of(engine: &TemporalEngine, key: &str) -> Vec<(u64, usize)> {
    engine.shards.with_state(1, |state| {
        let state = state.expect("shard 1 is loaded");
        match state.sample_tails(key) {
            None => Vec::new(),
            Some(tails) => tails.stamps().map(|stamp| (stamp, tails.tail(stamp).unwrap().write_count())).collect(),
        }
    })
}

#[derive(Default)]
struct Tally {
    /// Steps after which some key held a tail.
    steps_with_a_tail: usize,
    /// Tail writes that grew a tail already held (a second write on a tail).
    tail_growths: usize,
    /// Commands of each kind that removed a tail from a key.
    cleared_by: std::collections::BTreeMap<Kind, usize>,
    restarts: usize,
}

/// What a run does besides commands. A restart reopens the tailed engine from its log; an image
/// flush writes the index image first. `skip` names the kinds of command left out.
#[derive(Clone, Copy)]
struct Mode {
    restarts: bool,
    skip: &'static [&'static str],
}

fn run(seed: u64, cap: Option<usize>, steps: usize, mode: Mode, tally: &mut Tally) {
    let (tails_on, flush_on, skip) = (true, mode.restarts, mode.skip);
    let mut history: Vec<String> = Vec::new();
    let dir = tempfile::tempdir().unwrap();
    let keys = [stored_key(seed * 2 + 1), stored_key(seed * 2 + 2)];
    let whole = open(&dir.path().join("whole"), cap);
    let mut tailed = open(&dir.path().join("tailed"), cap);
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed.wrapping_mul(0xD1B5_4A32_D192_ED03));

    for step in 0..steps {
        // Now and then something that is not a command: an image flush, or a restart.
        match rng.below(100) {
            0..=3 if mode.restarts => {
                if flush_on {
                    tailed.flush_shard_index(1);
                    history.push(format!("{step}:flush"));
                }
                continue;
            }
            4..=7 if mode.restarts => {
                let before: Vec<_> = keys.iter().map(|k| tails_of(&tailed, k)).collect();
                drop(tailed);
                tailed = try_reopen(&dir.path().join("tailed"), cap).unwrap_or_else(|why| {
                    panic!("seed {seed} step {step}: {why}; the last steps: {:?}", &history[history.len().saturating_sub(8)..])
                });
                history.push(format!("{step}:restart"));
                let after: Vec<_> = keys.iter().map(|k| tails_of(&tailed, k)).collect();
                assert_eq!(before, after, "seed {seed} step {step}: a restart changed the tails");
                tally.restarts += 1;
                for key in &keys {
                    assert_eq!(raw(&whole, key), raw(&tailed, key), "seed {seed} step {step}: a restart changed the values");
                }
                continue;
            }
            _ => {}
        }
        let key = &keys[rng.below(2) as usize];
        let (kind, command) = loop {
            let drawn = draw(&mut rng, key);
            let name = format!("{:?}", drawn.0);
            if !skip.iter().any(|k| *k == name) {
                break drawn;
            }
        };
        history.push(format!("{step}:{kind:?}"));
        let held_before = tails_of(&tailed, key);
        let a = execute(&whole, false, command.clone());
        let b = execute(&tailed, tails_on, command);
        assert_eq!(a, b, "seed {seed} step {step} ({kind:?}): the commands were answered differently");

        let held = tails_of(&tailed, key);
        if kind == Kind::Merge && held.iter().any(|(s, n)| held_before.iter().any(|(t, m)| t == s && n > m)) {
            tally.tail_growths += 1;
        }
        if held.len() < held_before.len() || (held.len() == held_before.len() && held != held_before && kind != Kind::Merge) {
            *tally.cleared_by.entry(kind).or_default() += 1;
        }
        for k in &keys {
            assert_eq!(raw(&whole, k), raw(&tailed, k), "seed {seed} step {step} ({kind:?}): the raw values differ");
            assert_eq!(ranked(&whole, k), ranked(&tailed, k), "seed {seed} step {step} ({kind:?}): the ranked reads differ");
            let stamps: Vec<u64> = raw(&tailed, k).into_iter().map(|(s, _)| s).collect();
            for (stamp, _) in tails_of(&tailed, k) {
                assert!(stamps.contains(&stamp), "seed {seed} step {step} ({kind:?}): an orphan tail at {stamp}, series {stamps:?}");
            }
        }
        if keys.iter().any(|k| !tails_of(&tailed, k).is_empty()) {
            tally.steps_with_a_tail += 1;
        }
    }
    assert!(keys.iter().all(|k| tails_of(&whole, k).is_empty()), "the whole engine held a tail");
}

/// Runs every seed in a mode and returns the first disagreement of each.
fn every_seed(mode: Mode, tally: &mut Tally) -> Vec<String> {
    let mut failures = Vec::new();
    for seed in 1..=24u64 {
        let cap = if seed % 2 == 0 { Some(3) } else { None };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(seed, cap, 160, mode, tally)));
        if let Err(payload) = outcome {
            let text = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            failures.push(text);
        }
    }
    failures
}

/// EVERY KIND OF COMMAND, in random order, answered as the whole-write engine answers. No restart:
/// a reopened shard that has seen a rollup, a removal or a delete (without a dump between) refuses
/// to load with `dirty_block_identity_unresolved` with tails off as well, so those restarts are not
/// something this change can be asked to survive; the crash arms in the sibling file cover the
/// restart after a removal, a trim, an upsert and a wide write.
#[test]
fn random_order_agrees_with_the_whole_write_engine_on_every_step() {
    let mut tally = Tally::default();
    let failures = every_seed(Mode { restarts: false, skip: &[] }, &mut tally);
    assert!(failures.is_empty(), "{} of 24 seeds disagreed:\n{}", failures.len(), failures.join("\n"));
    // THE CONTROL: the generator formed tails, grew them, and each kind of command cleared them.
    assert!(tally.steps_with_a_tail > 200, "tails were rarely held: {}", tally.steps_with_a_tail);
    assert!(tally.tail_growths > 50, "a tail grew only {} times", tally.tail_growths);
    for kind in [Kind::Wide, Kind::Upsert, Kind::Remove, Kind::Rollup, Kind::Delete] {
        assert!(tally.cleared_by.get(&kind).copied().unwrap_or(0) > 0, "no {kind:?} ever cleared a tail: {:?}", tally.cleared_by);
    }
}

/// THE SAME WITH RESTARTS AND IMAGE FLUSHES, over the commands a restart can follow: merges, wide
/// merges and upserts. Every restart must give back the tails the engine held and the same values.
#[test]
fn random_order_with_restarts_and_image_flushes_agrees_on_every_step() {
    let mut tally = Tally::default();
    let failures = every_seed(Mode { restarts: true, skip: &["Rollup", "Delete", "Remove"] }, &mut tally);
    assert!(failures.is_empty(), "{} of 24 seeds disagreed:\n{}", failures.len(), failures.join("\n"));
    assert!(tally.restarts > 100, "only {} restarts", tally.restarts);
    assert!(tally.steps_with_a_tail > 200, "tails were rarely held: {}", tally.steps_with_a_tail);
    assert!(tally.tail_growths > 50, "a tail grew only {} times", tally.tail_growths);
}
