// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// THE DATA MODELS THE SLAB-OWNERSHIP GUARDS WRITE AND READ BACK.
//
// This file is `include!`d, not registered: the engine guard (reopen and lazy checkpoint restore)
// and the raft guard (snapshot install) share it, so a model is added in ONE place. It declares
// only items and `use` lines, because `include!` allows nothing else.
//
// A model writes ROUNDS rounds with a slab roll after each one, and every round writes DIFFERENT
// keys or elements, so each slab holds a piece no later round rewrites. A slab that goes missing
// is therefore a read that fails, not a superseded value nobody asks for.
//
// `read_all` returns one line per object. `expected` builds the same lines from the data alone,
// never from an engine, so the read-back is checked against what was written.

use crate::types::{Command, CommandResponse, ExecuteRequest, FeaturePoint, SequenceFeatureRow};
use crate::TemporalEngine;

const SHARD: u64 = 1;
const ROUNDS: usize = 3;
// Objects per container model, and elements an object gains in each round.
const OBJECTS: usize = 20;
const PER_ROUND: usize = 5;
// Keys a string round writes: 3 rounds of 100 give 300 keys.
const STRINGS_PER_ROUND: usize = 100;

struct Model {
    name: &'static str,
    write_round: fn(&TemporalEngine, usize),
    read_all: fn(&TemporalEngine) -> Vec<String>,
    expected: fn() -> Vec<String>,
    // True when the model's state reaches a slab only through a dump.
    dump_between_rounds: bool,
}

fn models() -> Vec<Model> {
    vec![
        Model { name: "string", write_round: string_write, read_all: string_read, expected: string_expected, dump_between_rounds: false },
        Model { name: "hash", write_round: hash_write, read_all: hash_read, expected: hash_expected, dump_between_rounds: false },
        Model { name: "set", write_round: set_write, read_all: set_read, expected: set_expected, dump_between_rounds: false },
        Model { name: "zset", write_round: zset_write, read_all: zset_read, expected: zset_expected, dump_between_rounds: false },
        Model { name: "list", write_round: list_write, read_all: list_read, expected: list_expected, dump_between_rounds: false },
        Model { name: "counter", write_round: counter_write, read_all: counter_read, expected: counter_expected, dump_between_rounds: true },
        Model { name: "feature", write_round: feature_write, read_all: feature_read, expected: feature_expected, dump_between_rounds: false },
        Model { name: "sequence", write_round: sequence_write, read_all: sequence_read, expected: sequence_expected, dump_between_rounds: false },
    ]
}

fn model_named(name: &str) -> Model {
    models().into_iter().find(|model| model.name == name).unwrap_or_else(|| panic!("no model named {name}"))
}

fn kv_run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let outcome = engine.execute(ExecuteRequest { shard_id: SHARD, command });
    assert!(outcome.status.ok, "{:?}", outcome.status);
    outcome.response
}

fn kv_dump(engine: &TemporalEngine) {
    engine.apply_storage_lifecycle(crate::StorageLifecycleRequest {
        shard_id: SHARD,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..crate::StorageLifecycleRequest::default()
    });
}

// Writes every round, rolling the shard's slab after each, then checks the engine itself serves
// what was written, so a failure after a reload is about the reload and not about the write.
fn populate(engine: &TemporalEngine, model: &Model) {
    for round in 0..ROUNDS {
        (model.write_round)(engine, round);
        if model.dump_between_rounds {
            kv_dump(engine);
        }
        engine.block_store().roll_slab_for_shard(SHARD).expect("roll the shard's slab");
    }
    assert_reads_back(engine, model, "the original writes");
}

// Every object reads back exactly what was written, and no object is missing or extra.
fn assert_reads_back(engine: &TemporalEngine, model: &Model, way: &str) {
    let got = (model.read_all)(engine);
    let want = (model.expected)();
    assert_eq!(got.len(), want.len(), "{} after {way}: wrong number of objects read", model.name);
    for (have, wanted) in got.iter().zip(want.iter()) {
        assert_eq!(have, wanted, "{} after {way}: an object reads back differently", model.name);
    }
}

// THE TARGET STATE: every slab that holds a key of the shard is owned by the shard.
fn assert_every_slab_is_owned_by(engine: &TemporalEngine, shard: u64, model: &str, way: &str) {
    let live: std::collections::BTreeSet<u64> = engine.live_block_slab_ids(shard).into_iter().collect();
    let held: Vec<_> = engine
        .block_store()
        .slab_descriptors()
        .into_iter()
        .filter(|slab| live.contains(&slab.block_slab_id))
        .collect();
    assert!(!held.is_empty(), "{model} after {way}: no slab of the shard was found, so ownership was not checked");
    let unowned: Vec<u64> =
        held.iter().filter(|slab| slab.owner_shard_id != Some(shard)).map(|slab| slab.block_slab_id).collect();
    let held_rows: Vec<(u64, String, Option<u64>)> =
        held.iter().map(|slab| (slab.block_slab_id, format!("{:?}", slab.state), slab.owner_shard_id)).collect();
    assert!(
        unowned.is_empty(),
        "{model} after {way}: slabs {unowned:?} are not owned by shard {shard}; held (id, state, owner): {held_rows:?}"
    );
}

// ---- string: STRINGS_PER_ROUND keys a round, each key written once ----

fn string_key(round: usize, item: usize) -> String {
    format!("str-{round}-{item:03}")
}

fn string_value(round: usize, item: usize) -> Vec<u8> {
    format!("sv-{round}-{item}-{}", "x".repeat(40)).into_bytes()
}

fn string_write(engine: &TemporalEngine, round: usize) {
    for item in 0..STRINGS_PER_ROUND {
        kv_run(engine, Command::StringSet { key: string_key(round, item), value: string_value(round, item) });
    }
}

fn string_read(engine: &TemporalEngine) -> Vec<String> {
    let mut lines = Vec::new();
    for round in 0..ROUNDS {
        for item in 0..STRINGS_PER_ROUND {
            let key = string_key(round, item);
            match kv_run(engine, Command::StringGet { key: key.clone() }) {
                CommandResponse::Bytes { value } => lines.push(format!("{key}:{value:?}")),
                other => lines.push(format!("{key}:unexpected {other:?}")),
            }
        }
    }
    lines
}

fn string_expected() -> Vec<String> {
    let mut lines = Vec::new();
    for round in 0..ROUNDS {
        for item in 0..STRINGS_PER_ROUND {
            lines.push(format!("{}:{:?}", string_key(round, item), Some(string_value(round, item))));
        }
    }
    lines
}

// ---- hash: OBJECTS hashes, PER_ROUND new fields each per round ----

fn hash_key(object: usize) -> String {
    format!("hash-{object:02}")
}

fn hash_field(round: usize, element: usize) -> String {
    format!("f{round}-{element}")
}

fn hash_value(object: usize, round: usize, element: usize) -> Vec<u8> {
    format!("hv-{object}-{round}-{element}").into_bytes()
}

fn hash_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        for element in 0..PER_ROUND {
            kv_run(engine, Command::HashSet {
                key: hash_key(object),
                field: hash_field(round, element),
                value: hash_value(object, round, element),
            });
        }
    }
}

fn hash_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = hash_key(object);
            let entries = match kv_run(engine, Command::HashGetAll { key: key.clone() }) {
                CommandResponse::HashEntries { mut entries } => {
                    entries.sort();
                    format!("{entries:?}")
                }
                other => format!("unexpected {other:?}"),
            };
            let len = match kv_run(engine, Command::HashLen { key: key.clone() }) {
                CommandResponse::Integer { value } => value,
                _ => -1,
            };
            format!("{key}:len={len}:{entries}")
        })
        .collect()
}

fn hash_expected() -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
            for round in 0..ROUNDS {
                for element in 0..PER_ROUND {
                    entries.push((hash_field(round, element), hash_value(object, round, element)));
                }
            }
            entries.sort();
            format!("{}:len={}:{entries:?}", hash_key(object), ROUNDS * PER_ROUND)
        })
        .collect()
}

// ---- set: OBJECTS sets, PER_ROUND new members each per round ----

fn set_key(object: usize) -> String {
    format!("set-{object:02}")
}

fn set_member(object: usize, round: usize, element: usize) -> Vec<u8> {
    format!("sm-{object}-{round}-{element}").into_bytes()
}

fn set_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        for element in 0..PER_ROUND {
            kv_run(engine, Command::SetAdd { key: set_key(object), member: set_member(object, round, element) });
        }
    }
}

fn set_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = set_key(object);
            let members = match kv_run(engine, Command::SetMembers { key: key.clone() }) {
                CommandResponse::Members { mut members } => {
                    members.sort();
                    format!("{members:?}")
                }
                other => format!("unexpected {other:?}"),
            };
            let card = match kv_run(engine, Command::SetCard { key: key.clone() }) {
                CommandResponse::Integer { value } => value,
                _ => -1,
            };
            format!("{key}:card={card}:{members}")
        })
        .collect()
}

fn set_expected() -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let mut members: Vec<Vec<u8>> = Vec::new();
            for round in 0..ROUNDS {
                for element in 0..PER_ROUND {
                    members.push(set_member(object, round, element));
                }
            }
            members.sort();
            format!("{}:card={}:{members:?}", set_key(object), ROUNDS * PER_ROUND)
        })
        .collect()
}

// ---- zset: OBJECTS sorted sets, PER_ROUND new members each per round, scores all distinct ----

fn zset_key(object: usize) -> String {
    format!("zset-{object:02}")
}

fn zset_member(object: usize, round: usize, element: usize) -> Vec<u8> {
    format!("zm-{object}-{round}-{element}").into_bytes()
}

fn zset_score(round: usize, element: usize) -> f64 {
    (round * PER_ROUND + element) as f64
}

fn zset_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        for element in 0..PER_ROUND {
            kv_run(engine, Command::ZSetAdd {
                key: zset_key(object),
                member: zset_member(object, round, element),
                score: zset_score(round, element),
            });
        }
    }
}

// A range answers each member followed by its score, in score order.
fn zset_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = zset_key(object);
            let ranked = match kv_run(engine, Command::ZSetRange { key: key.clone(), start: 0, stop: -1, rev: false }) {
                CommandResponse::Members { members } => format!("{members:?}"),
                other => format!("unexpected {other:?}"),
            };
            let card = match kv_run(engine, Command::ZSetCard { key: key.clone() }) {
                CommandResponse::Integer { value } => value,
                _ => -1,
            };
            format!("{key}:card={card}:{ranked}")
        })
        .collect()
}

fn zset_expected() -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let mut ranked: Vec<Vec<u8>> = Vec::new();
            for rank in 0..ROUNDS * PER_ROUND {
                ranked.push(zset_member(object, rank / PER_ROUND, rank % PER_ROUND));
                ranked.push(rank.to_string().into_bytes());
            }
            format!("{}:card={}:{ranked:?}", zset_key(object), ROUNDS * PER_ROUND)
        })
        .collect()
}

// ---- list: OBJECTS lists, PER_ROUND new elements pushed on the right per round ----

fn list_key(object: usize) -> String {
    format!("list-{object:02}")
}

fn list_element(object: usize, round: usize, element: usize) -> Vec<u8> {
    format!("lm-{object}-{round}-{element}").into_bytes()
}

fn list_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        for element in 0..PER_ROUND {
            kv_run(engine, Command::ListPush {
                key: list_key(object),
                member: list_element(object, round, element),
                left: false,
            });
        }
    }
}

fn list_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = list_key(object);
            let members = match kv_run(engine, Command::ListRange { key: key.clone(), start: 0, stop: -1 }) {
                CommandResponse::Members { members } => format!("{members:?}"),
                other => format!("unexpected {other:?}"),
            };
            let len = match kv_run(engine, Command::ListLen { key: key.clone() }) {
                CommandResponse::Integer { value } => value,
                _ => -1,
            };
            format!("{key}:len={len}:{members}")
        })
        .collect()
}

fn list_expected() -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let mut members: Vec<Vec<u8>> = Vec::new();
            for round in 0..ROUNDS {
                for element in 0..PER_ROUND {
                    members.push(list_element(object, round, element));
                }
            }
            format!("{}:len={}:{members:?}", list_key(object), ROUNDS * PER_ROUND)
        })
        .collect()
}

// ---- counter: OBJECTS counters, PER_ROUND increments each per round, one day apart ----

const DAY_MS: u64 = 86_400_000;

fn counter_key(object: usize) -> String {
    format!("ctr-{object:02}")
}

fn counter_at(round: usize, element: usize) -> u64 {
    ((round * PER_ROUND + element + 1) as u64) * DAY_MS
}

fn counter_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        for element in 0..PER_ROUND {
            kv_run(engine, Command::ControlStateIncrement {
                key: counter_key(object),
                timestamp_ms: counter_at(round, element),
                amount: element as i64 + 1,
            });
        }
    }
}

fn counter_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = counter_key(object);
            let (points, sum) = match kv_run(engine, Command::ControlStateDetail {
                key: key.clone(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: None,
            }) {
                CommandResponse::FeaturePoints { points } => {
                    let sum: i64 = points
                        .iter()
                        .map(|point| String::from_utf8_lossy(&point.value).parse::<i64>().unwrap_or(i64::MIN / 4))
                        .sum();
                    (points.len() as i64, sum)
                }
                _ => (-1, -1),
            };
            format!("{key}:points={points}:sum={sum}")
        })
        .collect()
}

fn counter_expected() -> Vec<String> {
    // Each round adds the increments 1 + 2 + .. + PER_ROUND, one point apiece.
    let sum = ROUNDS * (PER_ROUND * (PER_ROUND + 1) / 2);
    (0..OBJECTS)
        .map(|object| format!("{}:points={}:sum={sum}", counter_key(object), ROUNDS * PER_ROUND))
        .collect()
}

// ---- feature: OBJECTS series, PER_ROUND new points each per round ----

fn feature_key(object: usize) -> String {
    format!("feat-{object:02}")
}

fn feature_at(round: usize, element: usize) -> u64 {
    ((round * PER_ROUND + element + 1) as u64) * 1_000
}

fn feature_value(object: usize, at: u64) -> Vec<u8> {
    format!("fv-{object}-{at}").into_bytes()
}

fn feature_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        let points = (0..PER_ROUND)
            .map(|element| {
                let at = feature_at(round, element);
                FeaturePoint { timestamp_ms: at, value: feature_value(object, at) }
            })
            .collect();
        kv_run(engine, Command::FeatureAppend { key: feature_key(object), points });
    }
}

fn feature_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = feature_key(object);
            let points = match kv_run(engine, Command::FeatureQuery {
                key: key.clone(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: None,
            }) {
                CommandResponse::FeaturePoints { points } => {
                    let mut pairs: Vec<(u64, Vec<u8>)> =
                        points.into_iter().map(|point| (point.timestamp_ms, point.value)).collect();
                    pairs.sort();
                    format!("{pairs:?}")
                }
                other => format!("unexpected {other:?}"),
            };
            format!("{key}:{points}")
        })
        .collect()
}

fn feature_expected() -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let mut pairs: Vec<(u64, Vec<u8>)> = Vec::new();
            for round in 0..ROUNDS {
                for element in 0..PER_ROUND {
                    let at = feature_at(round, element);
                    pairs.push((at, feature_value(object, at)));
                }
            }
            pairs.sort();
            format!("{}:{pairs:?}", feature_key(object))
        })
        .collect()
}

// ---- sequence: OBJECTS sequences, PER_ROUND new rows each per round ----

fn sequence_key(object: usize) -> String {
    format!("seq-{object:02}")
}

fn sequence_row(object: usize, round: usize, element: usize) -> SequenceFeatureRow {
    let at = ((round * PER_ROUND + element + 1) as u64) * 1_000;
    SequenceFeatureRow {
        timestamp_ms: at,
        gid: at + object as u64,
        action_type: element as u32 + 1,
        duration: round as u32 + 1,
        author_id: object as u64 + 7,
    }
}

fn sequence_tuple(row: &SequenceFeatureRow) -> (u64, u64, u32, u32, u64) {
    (row.timestamp_ms, row.gid, row.action_type, row.duration, row.author_id)
}

fn sequence_write(engine: &TemporalEngine, round: usize) {
    for object in 0..OBJECTS {
        let rows = (0..PER_ROUND).map(|element| sequence_row(object, round, element)).collect();
        kv_run(engine, Command::SequenceAdd { key: sequence_key(object), rows });
    }
}

fn sequence_read(engine: &TemporalEngine) -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let key = sequence_key(object);
            let rows = match kv_run(engine, Command::SequenceQuery {
                key: key.clone(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: 1000,
                filters: Vec::new(),
            }) {
                CommandResponse::SequenceRows { rows } => {
                    let mut tuples: Vec<_> = rows.iter().map(sequence_tuple).collect();
                    tuples.sort();
                    format!("{tuples:?}")
                }
                other => format!("unexpected {other:?}"),
            };
            format!("{key}:{rows}")
        })
        .collect()
}

fn sequence_expected() -> Vec<String> {
    (0..OBJECTS)
        .map(|object| {
            let mut tuples = Vec::new();
            for round in 0..ROUNDS {
                for element in 0..PER_ROUND {
                    tuples.push(sequence_tuple(&sequence_row(object, round, element)));
                }
            }
            tuples.sort();
            format!("{}:{tuples:?}", sequence_key(object))
        })
        .collect()
}
