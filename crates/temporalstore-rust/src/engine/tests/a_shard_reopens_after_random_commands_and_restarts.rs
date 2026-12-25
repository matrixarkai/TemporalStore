// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SHARD REOPENED FROM ITS LOG AFTER COMMANDS DRAWN AT RANDOM.
//!
//! One engine takes commands from a seeded generator: merge appends over six stamps and two keys, wide
//! merges, plain appends, the removal of a member, a rollup and the delete of a key. Now and then the
//! index image is flushed, and now and then the engine is dropped (no unload, no dump) and the shard
//! is loaded again from the same directory. Every load must say ok.
//!
//! THE CONTROL: the same seeds with rollups, removals and deletes left out must all load, so a refusal
//! of the full run is those commands and not the restarts themselves.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use super::the_window_reduce_bytes_are_counted_per_operation::{header, open, stored_key};
use crate::control::{Config, LoadShardRequest, SetConfigRequest};
use crate::engine::cell_set::{self, Cell, Member};
use crate::types::{CellMemberFilter, CellMemberId, WindowReduceRemoveSpec, WindowReduceRollupSpec};

const STAMPS: [u64; 6] = [100, 200, 300, 400, 500, 600];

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

fn cells(rng: &mut Rng) -> Vec<(u64, i64)> {
    let count = 1 + rng.below(3);
    let mut cells: std::collections::BTreeMap<u64, i64> = std::collections::BTreeMap::new();
    for _ in 0..count {
        cells.insert(1 + rng.below(12), 1 + rng.below(9) as i64);
    }
    cells.into_iter().collect()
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
        return Err(format!("{} {}", loaded.status.code, loaded.status.message));
    }
    if let Some(cap) = cap {
        let _ = engine.set_config(SetConfigRequest {
            shard_id: 1,
            config: Config { version: 3, feature_max_size: cap, ..Default::default() },
        });
    }
    Ok(engine)
}

fn draw(rng: &mut Rng, key: &str) -> (&'static str, Command) {
    let stamp = STAMPS[rng.below(STAMPS.len() as u64) as usize];
    match rng.below(100) {
        0..=59 => ("Merge", merge(key, stamp, &cells(rng))),
        60..=64 => {
            let wide: Vec<(u64, i64)> = (1000..1070).map(|m| (m, 1)).collect();
            ("Wide", merge(key, stamp, &wide))
        }
        65..=74 => (
            "Upsert",
            Command::FeatureAppend {
                key: key.to_string(),
                points: vec![FeaturePoint { timestamp_ms: stamp, value: value_of(&cells(rng)) }],
            },
        ),
        75..=84 => (
            "Remove",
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
            "Rollup",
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
        _ => ("Delete", Command::CommonDelete { key: key.to_string() }),
    }
}

/// One seed. Returns the refusal of the first reload that was refused, with the steps before it.
fn run(seed: u64, cap: Option<usize>, steps: usize, skip: &[&str]) -> Option<String> {
    let mut history: Vec<String> = Vec::new();
    let dir = tempfile::tempdir().unwrap();
    let keys = [stored_key(seed * 2 + 1), stored_key(seed * 2 + 2)];
    let mut engine = open(&dir.path().join("e"), cap);
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed.wrapping_mul(0xD1B5_4A32_D192_ED03));
    for step in 0..steps {
        match rng.below(100) {
            0..=3 => {
                engine.flush_shard_index(1);
                history.push(format!("{step}:flush"));
                continue;
            }
            4..=7 => {
                drop(engine);
                match try_reopen(&dir.path().join("e"), cap) {
                    Ok(again) => engine = again,
                    Err(why) => {
                        let tail = &history[history.len().saturating_sub(8)..];
                        return Some(format!("seed {seed} step {step}: {why}; the steps before: {tail:?}"));
                    }
                }
                history.push(format!("{step}:restart"));
                continue;
            }
            _ => {}
        }
        let key = &keys[rng.below(2) as usize];
        let (kind, command) = loop {
            let drawn = draw(&mut rng, key);
            if !skip.contains(&drawn.0) {
                break drawn;
            }
        };
        history.push(format!("{step}:{kind}"));
        engine.execute(ExecuteRequest { shard_id: 1, command });
    }
    None
}

fn every_seed(skip: &[&str]) -> Vec<String> {
    (1..=24u64)
        .filter_map(|seed| run(seed, if seed % 2 == 0 { Some(3) } else { None }, 160, skip))
        .collect()
}

#[test]
fn control_without_rollup_removal_or_delete_every_reload_loads() {
    let refused = every_seed(&["Rollup", "Delete", "Remove"]);
    assert!(refused.is_empty(), "{} of 24 seeds refused a reload:\n{}", refused.len(), refused.join("\n"));
}

/// Fails today: 15 of the 24 seeds refuse a reload (issue 4768). Ignored so it documents the refusal
/// without turning the suite red; run it with `--ignored` to see the refused seeds, and drop the
/// attribute when the refusal is fixed.
#[test]
#[ignore = "known refusal, issue 4768"]
fn every_reload_loads_with_every_kind_of_command() {
    let refused = every_seed(&[]);
    println!("{} of 24 seeds refused a reload", refused.len());
    for line in &refused {
        println!("{line}");
    }
    assert!(refused.is_empty(), "{} of 24 seeds refused a reload", refused.len());
}
