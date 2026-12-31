// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Property/invariant conformance harness.
//!
//! Instead of sampling behavior with hand-written cases, this drives seeded random command
//! sequences through a real engine and asserts two invariants that catch the bug classes the
//! manual audits kept finding one at a time:
//!   1. NO-PANIC: no generated command (including adversarial reversed range bounds, huge counts,
//!      empty values, duplicate timestamps, cross-model deletes) may panic -- a panic under the
//!      shard write lock poisons it and takes the whole shard down (the reversed-bounds DoS class).
//!   2. RELOAD FIDELITY: the observable state after unload+reload from disk must be byte-identical
//!      to the state before unload -- no lost value, no resurrected delete, no reordering
//!      (the watermark / CP4 / delete_drop / membership-reconcile data-loss classes).
//!
//! Every failure reproduces from its integer seed, so a discovered bug is a deterministic repro.

use super::*;

/// Deterministic xorshift64* PRNG -- no external rand dependency, fully reproducible per seed.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15 | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    /// Model-namespaced key: each model owns a disjoint key space so a key is only ever ONE model
    /// (as real clients use them). This isolates single-model reload fidelity from the separate
    /// cross-model-collision question. `prefix` is the model tag; CommonDelete/Expire pass a union.
    fn model_key(&mut self, prefix: char) -> String {
        format!("{prefix}{}", self.below(4))
    }
    /// A key from ANY model's space, for the cross-model CommonDelete/CommonExpire commands.
    fn any_key(&mut self) -> String {
        let prefix = ['s', 'h', 'e', 'f', 'c', 'i'][self.below(6) as usize];
        self.model_key(prefix)
    }
    fn ts(&mut self) -> u64 {
        self.below(64)
    }
    fn small_bytes(&mut self) -> Vec<u8> {
        let len = self.below(5) as usize;
        (0..len).map(|_| (self.next() & 0xff) as u8).collect()
    }
    fn field(&mut self) -> String {
        format!("f{}", self.below(4))
    }
}

/// A possibly-reversed, possibly-degenerate time range to stress the no-panic invariant.
fn adversarial_bounds(rng: &mut Rng) -> (u64, u64) {
    let a = rng.ts();
    let b = rng.ts();
    match rng.below(4) {
        0 => (b, a),           // possibly reversed (start > end)
        1 => (0, u64::MAX),    // full
        2 => (a, a),           // single point
        _ => (a, b),           // arbitrary
    }
}

fn gen_command(rng: &mut Rng) -> Command {
    match rng.below(20) {
        0 => Command::StringSet {
            key: rng.model_key('s'),
            value: rng.small_bytes(),
        },
        1 => Command::StringDelete {
            key: rng.model_key('s'),
        },
        2 => Command::StringGet {
            key: rng.model_key('s'),
        },
        3 => Command::HashSet {
            key: rng.model_key('h'),
            field: rng.field(),
            value: rng.small_bytes(),
        },
        4 => Command::HashDelete {
            key: rng.model_key('h'),
            field: rng.field(),
        },
        5 => Command::HashIncrBy {
            key: rng.model_key('h'),
            field: rng.field(),
            increment: (rng.below(2001) as i64) - 1000,
        },
        6 => Command::SetAdd {
            key: rng.model_key('e'),
            member: rng.small_bytes(),
        },
        7 => Command::SetRemove {
            key: rng.model_key('e'),
            member: rng.small_bytes(),
        },
        8 => Command::FeatureAppend {
            key: rng.model_key('f'),
            points: (0..1 + rng.below(3))
                .map(|_| FeaturePoint {
                    timestamp_ms: rng.ts(),
                    value: rng.small_bytes(),
                })
                .collect(),
        },
        9 => {
            let (start_ms, end_ms) = adversarial_bounds(rng);
            Command::FeatureQuery {
                key: rng.model_key('f'),
                start_ms,
                end_ms,
                count: if rng.below(3) == 0 {
                    None
                } else {
                    Some(rng.below(10) as usize)
                },
            }
        }
        10 => Command::ControlStateIncrement {
            key: rng.model_key('c'),
            timestamp_ms: rng.ts(),
            amount: (rng.below(2001) as i64) - 1000,
        },
        11 => {
            let (start_ms, end_ms) = adversarial_bounds(rng);
            Command::ControlStateQuery {
                with_detail: false,
                key: rng.model_key('c'),
                start_ms,
                end_ms,
                aggregator: ["sum", "count", "min", "max"][rng.below(4) as usize].to_string(),
                precision_ms: None,
            }
        }
        14 => Command::CommonDelete { key: rng.any_key() },
        15 => Command::SequenceAdd {
            key: rng.model_key('q'),
            rows: (0..1 + rng.below(3))
                .map(|_| SequenceFeatureRow {
                    timestamp_ms: rng.ts(),
                    gid: rng.below(1000),
                    action_type: rng.below(8) as u32,
                    duration: rng.below(100) as u32,
                    author_id: rng.below(1000),
                })
                .collect(),
        },
        16 => {
            let (start_ms, end_ms) = adversarial_bounds(rng);
            Command::FeatureReplace {
                key: rng.model_key('f'),
                start_ms,
                end_ms,
                points: (0..1 + rng.below(3))
                    .map(|_| FeaturePoint {
                        timestamp_ms: rng.ts(),
                        value: rng.small_bytes(),
                    })
                    .collect(),
            }
        }
        17 => Command::FeatureDelete {
            key: rng.model_key('f'),
        },
        18 => Command::ControlStateChangeAdd {
            values: Vec::new(), dont_upgrade: None,
            key: rng.model_key('g'),
            timestamp_ms: rng.ts(),
            value: rng.small_bytes(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
        },
        // Large TTL only: sets the expiry path without firing during the test, so the reload
        // fidelity check stays time-independent (active expiry is covered by its own tests).
        _ => Command::CommonExpire {
            key: rng.any_key(),
            ttl_ms: 1 << 40,
        },
    }
}

/// A deterministic, full-range read of every model for every key -- the observable state used to
/// compare pre-unload vs post-reload. Stringified so any response shape is comparable.
fn read_snapshot(engine: &TemporalEngine) -> Vec<String> {
    let mut snapshot = Vec::new();
    let mut probe = |label: &str, command: Command| {
        let resp = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
        snapshot.push(format!("{label}={:?}", resp.response));
    };
    for n in 0..4 {
        probe(&format!("s{n}"), Command::StringGet { key: format!("s{n}") });
        probe(&format!("h{n}"), Command::HashGetAll { key: format!("h{n}") });
        probe(&format!("e{n}"), Command::SetMembers { key: format!("e{n}") });
        probe(
            &format!("f{n}"),
            Command::FeatureQuery {
                key: format!("f{n}"),
                start_ms: 0,
                end_ms: u64::MAX,
                count: None,
            },
        );
        probe(
            &format!("c{n}"),
            Command::ControlStateQuery {
                with_detail: false,
                key: format!("c{n}"),
                start_ms: 0,
                end_ms: u64::MAX,
                aggregator: "sum".to_string(),
                precision_ms: None,
            },
        );
        probe(
            &format!("q{n}"),
            Command::SequenceQuery {
                key: format!("q{n}"),
                start_ms: 0,
                end_ms: u64::MAX,
                count: 1_000_000,
                filters: Vec::new(),
            },
        );
        probe(
            &format!("g{n}"),
            Command::ControlStateQuery {
                with_detail: false,
                key: format!("g{n}"),
                start_ms: 0,
                end_ms: u64::MAX,
                aggregator: "change".to_string(),
                precision_ms: None,
            },
        );
    }
    drop(probe);
    snapshot
}

fn run_one_sequence(seed: u64, maintenance: bool) -> Result<(), String> {
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let engine =
        TemporalEngine::with_local_dirs(1 << 20, dir.path().join("cache-a"), &blocks, &indexes);
    engine.load_shard(1);

    let mut rng = Rng::new(seed);
    let op_count = 20 + rng.below(50);
    SEQUENCE_TRACE.with(|trace| trace.borrow_mut().clear());
    for _ in 0..op_count {
        // Maintenance ops (real dump/compaction work) are expensive, so they are OFF by default
        // (fast suite run) and enabled for deep hunts via CONFORMANCE_MAINTENANCE=1.
        match if maintenance { rng.below(12) } else { 2 + rng.below(10) } {
            // Interleave storage-lifecycle maintenance so the fuzzer also exercises the dump /
            // clear-dirty / reclaim / compaction paths against reload fidelity (the CP4 / watermark
            // / dump-scheduling bug class) -- not only command execution.
            0 => {
                note_step("apply_storage_lifecycle".to_string());
                let _ = engine.apply_storage_lifecycle(StorageLifecycleRequest {
                    shard_id: 1,
                    purge_delayed_destroy: true,
                    ..Default::default()
                });
            }
            1 => {
                note_step("compact_shard_blocks".to_string());
                let _ = engine.compact_shard_blocks(1);
            }
            _ => {
                let command = gen_command(&mut rng);
                note_step(format!("{command:?}"));
                // A returned error status is fine (e.g. not-an-integer HINCRBY); a PANIC is not --
                // caught by catch_unwind in the caller as a no-panic-invariant violation.
                let _ = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command,
                });
            }
        }
    }

    let before = read_snapshot(&engine);
    engine.unload_shard(1);

    // Two reload cycles: reload-on-load runs reconcile, which may itself persist a rebuilt index.
    // A single reload can hide a bug where reconstruction PERSISTS a subtly-wrong index that only a
    // SECOND reload then reads back wrong (accumulation / non-idempotent reconcile). Every reload's
    // observable state must equal the pre-unload state.
    let mut prior = before.clone();
    for (cycle, cache) in ["cache-b", "cache-c"].into_iter().enumerate() {
        let reloaded =
            TemporalEngine::with_local_dirs(1 << 20, dir.path().join(cache), &blocks, &indexes);
        reloaded.load_shard(1);
        let after = read_snapshot(&reloaded);
        if prior != after {
            let diff = prior
                .iter()
                .zip(after.iter())
                .filter(|(b, a)| b != a)
                .map(|(b, a)| format!("\n  before: {b}\n  after:  {a}"))
                .collect::<String>();
            return Err(format!("reload fidelity mismatch (cycle {cycle}):{diff}"));
        }
        reloaded.unload_shard(1);
        prior = after;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Reference-model oracle: a naive, obviously-correct in-Rust model of the engine's INTENDED
// semantics. Diffing the engine against it after a random sequence catches WRONG-RESULT bugs
// (a query returning the wrong value), which the reload/no-panic invariants cannot see. Scoped to
// the commands with unambiguous semantics (string/hash/set/feature point storage +
// cross-model CommonDelete); the model mirrors the engine's CURRENT documented behavior (e.g.
// HINCRBY parses stored ints strtoll-style skipping leading whitespace, and errors -> no change).
#[derive(Default)]
struct RefModel {
    strings: HashMap<String, Vec<u8>>,
    hashes: HashMap<String, std::collections::BTreeMap<String, Vec<u8>>>,
    sets: HashMap<String, std::collections::BTreeSet<Vec<u8>>>,
    features: HashMap<String, std::collections::BTreeMap<u64, Vec<u8>>>,
    sequences: HashMap<String, std::collections::BTreeMap<u64, SequenceFeatureRow>>,
    // ControlStateIncrement accumulates `amount` into a raw-timestamp bucket.
    control_state: HashMap<String, std::collections::BTreeMap<u64, i64>>,
    // ControlStateChangeAdd inserts distinct values into a raw-timestamp bucket; "change" queries
    // return the distinct-value count over the range (the current, deliberately-distinct semantics).
    control_state_changes:
        HashMap<String, std::collections::BTreeMap<u64, std::collections::BTreeSet<Vec<u8>>>>,
}

impl RefModel {
    fn apply(&mut self, command: &Command) {
        match command {
            Command::StringSet { key, value } => {
                self.strings.insert(key.clone(), value.clone());
            }
            Command::StringDelete { key } => {
                self.strings.remove(key);
            }
            Command::HashSet { key, field, value } => {
                self.hashes
                    .entry(key.clone())
                    .or_default()
                    .insert(field.clone(), value.clone());
            }
            Command::HashDelete { key, field } => {
                if let Some(fields) = self.hashes.get_mut(key) {
                    fields.remove(field);
                    if fields.is_empty() {
                        self.hashes.remove(key); // emptying a hash removes the key (Redis + engine)
                    }
                }
            }
            Command::HashIncrBy {
                key,
                field,
                increment,
            } => {
                let fields = self.hashes.entry(key.clone()).or_default();
                match fields.get(field) {
                    // Absent field increments from 0; only i64 overflow errors.
                    None => {
                        if let Some(next) = 0i64.checked_add(*increment) {
                            fields.insert(field.clone(), next.to_string().into_bytes());
                        }
                    }
                    // Present field: parse like the engine (strtoll -> skip leading ASCII
                    // whitespace). Non-integer or overflow => the engine errors and leaves the
                    // value unchanged.
                    Some(bytes) => {
                        let parsed = std::str::from_utf8(bytes)
                            .ok()
                            .map(|text| text.trim_start_matches(|c: char| c.is_ascii_whitespace()))
                            .and_then(|text| text.parse::<i64>().ok());
                        if let Some(current) = parsed {
                            if let Some(next) = current.checked_add(*increment) {
                                fields.insert(field.clone(), next.to_string().into_bytes());
                            }
                        }
                    }
                }
            }
            Command::SetAdd { key, member } => {
                self.sets.entry(key.clone()).or_default().insert(member.clone());
            }
            Command::SetRemove { key, member } => {
                if let Some(members) = self.sets.get_mut(key) {
                    members.remove(member);
                }
            }
            Command::FeatureAppend { key, points } => {
                let series = self.features.entry(key.clone()).or_default();
                // Last-write-wins per timestamp (matches sorted_feature_points + BTreeMap upsert).
                for point in points {
                    series.insert(point.timestamp_ms, point.value.clone());
                }
            }
            Command::FeatureReplace {
                key,
                start_ms,
                end_ms,
                points,
            } => {
                let series = self.features.entry(key.clone()).or_default();
                // Remove existing points in [start, end] (empty if start > end, matching the engine's
                // reversed-bounds guard), then upsert the new points (which may fall outside the
                // range). feature_max_size trim not modeled -- the generator stays far under 5000.
                if start_ms <= end_ms {
                    series.retain(|timestamp, _| !(*timestamp >= *start_ms && *timestamp <= *end_ms));
                }
                for point in points {
                    series.insert(point.timestamp_ms, point.value.clone());
                }
            }
            Command::FeatureDelete { key } => {
                self.features.remove(key);
            }
            Command::ControlStateIncrementWithOptions {
                key,
                timestamp_ms,
                amount,
                precision_ms,
                ..
            } => {
                let bucket = precision_ms
                    .filter(|precision| *precision > 0)
                    .map(|precision| timestamp_ms - timestamp_ms % precision)
                    .unwrap_or(*timestamp_ms);
                let slot = self
                    .control_state
                    .entry(key.clone())
                    .or_default()
                    .entry(bucket)
                    .or_default();
                *slot = slot.wrapping_add(*amount);
            }
            Command::SequenceAdd { key, rows } => {
                let series = self.sequences.entry(key.clone()).or_default();
                // Last-write-wins per timestamp (matches sorted_feature_points collapse).
                for row in rows {
                    series.insert(row.timestamp_ms, row.clone());
                }
            }
            Command::ControlStateIncrement {
                key,
                timestamp_ms,
                amount,
            } => {
                let bucket = self
                    .control_state
                    .entry(key.clone())
                    .or_default()
                    .entry(*timestamp_ms)
                    .or_default();
                *bucket = bucket.wrapping_add(*amount);
            }
            Command::ControlStateChangeAdd {
                key,
                timestamp_ms,
                value,
                precision_ms,
                ..
            } => {
                // precision_ms=None -> raw-timestamp bucket (the oracle generator uses None).
                let bucket = precision_ms
                    .filter(|precision| *precision > 0)
                    .map(|precision| timestamp_ms - timestamp_ms % precision)
                    .unwrap_or(*timestamp_ms);
                self.control_state_changes
                    .entry(key.clone())
                    .or_default()
                    .entry(bucket)
                    .or_default()
                    .insert(value.clone());
            }
            Command::CommonDelete { key } => {
                self.strings.remove(key);
                self.hashes.remove(key);
                self.sets.remove(key);
                self.features.remove(key);
                self.sequences.remove(key);
                self.control_state.remove(key);
                self.control_state_changes.remove(key);
            }
            // CommonExpire uses a non-firing TTL in the oracle generator -> no observable effect.
            _ => {}
        }
    }
}

fn gen_oracle_command(rng: &mut Rng) -> Command {
    match rng.below(19) {
        0 => Command::StringSet {
            key: rng.model_key('s'),
            value: rng.small_bytes(),
        },
        1 => Command::StringDelete {
            key: rng.model_key('s'),
        },
        2 => Command::HashSet {
            key: rng.model_key('h'),
            field: rng.field(),
            value: rng.small_bytes(),
        },
        3 => Command::HashDelete {
            key: rng.model_key('h'),
            field: rng.field(),
        },
        4 => Command::HashIncrBy {
            key: rng.model_key('h'),
            field: rng.field(),
            increment: (rng.below(2001) as i64) - 1000,
        },
        5 => Command::SetAdd {
            key: rng.model_key('e'),
            member: rng.small_bytes(),
        },
        6 => Command::SetRemove {
            key: rng.model_key('e'),
            member: rng.small_bytes(),
        },
        7 | 8 => Command::FeatureAppend {
            key: rng.model_key('f'),
            points: (0..1 + rng.below(3))
                .map(|_| FeaturePoint {
                    timestamp_ms: rng.ts(),
                    value: rng.small_bytes(),
                })
                .collect(),
        },
        11 => Command::CommonDelete { key: rng.any_key() },
        12 => Command::SequenceAdd {
            key: rng.model_key('q'),
            rows: (0..1 + rng.below(3))
                .map(|_| SequenceFeatureRow {
                    timestamp_ms: rng.ts(),
                    gid: rng.below(1000),
                    action_type: rng.below(8) as u32,
                    duration: rng.below(100) as u32,
                    author_id: rng.below(1000),
                })
                .collect(),
        },
        13 => Command::ControlStateIncrement {
            key: rng.model_key('c'),
            timestamp_ms: rng.ts(),
            amount: (rng.below(2001) as i64) - 1000,
        },
        14 => Command::ControlStateChangeAdd {
            values: Vec::new(), dont_upgrade: None,
            key: rng.model_key('g'),
            timestamp_ms: rng.ts(),
            value: rng.small_bytes(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
        },
        15 => {
            let (start_ms, end_ms) = adversarial_bounds(rng);
            Command::FeatureReplace {
                key: rng.model_key('f'),
                start_ms,
                end_ms,
                points: (0..1 + rng.below(3))
                    .map(|_| FeaturePoint {
                        timestamp_ms: rng.ts(),
                        value: rng.small_bytes(),
                    })
                    .collect(),
            }
        }
        16 => Command::FeatureDelete {
            key: rng.model_key('f'),
        },
        17 => Command::ControlStateIncrementWithOptions {
            key: rng.model_key('c'),
            timestamp_ms: rng.ts(),
            amount: (rng.below(2001) as i64) - 1000,
            // Sometimes bucket by precision (collapses timestamps), sometimes raw.
            precision_ms: if rng.below(2) == 0 {
                None
            } else {
                Some([2, 5, 10, 16][rng.below(4) as usize])
            },
            ttl_ms: None,
            uuid: None,
        },
        _ => Command::CommonExpire {
            key: rng.any_key(),
            ttl_ms: 1 << 40,
        },
    }
}

fn engine_read(engine: &TemporalEngine, command: Command) -> CommandResponse {
    engine
        .execute(ExecuteRequest {
            shard_id: 1,
            command,
        })
        .response
}

fn points_to_pairs(response: CommandResponse) -> Result<Vec<(u64, Vec<u8>)>, String> {
    match response {
        CommandResponse::FeaturePoints { points } => Ok(points
            .into_iter()
            .map(|point| (point.timestamp_ms, point.value))
            .collect()),
        other => Err(format!("expected FeaturePoints, got {other:?}")),
    }
}

// Mirror aggregate_control_state_values (product_model.rs) exactly, including 0-on-empty for
// min/max/first/last and wrapping sum. `values` are the bucket values in timestamp-ascending order.
fn model_cs_aggregate(values: &[i64], aggregator: &str) -> i64 {
    match aggregator {
        "sum" | "count" | "" => values.iter().fold(0i64, |acc, v| acc.wrapping_add(*v)),
        "events" | "len" => values.len() as i64,
        "min" => values.iter().copied().min().unwrap_or(0),
        "max" => values.iter().copied().max().unwrap_or(0),
        "first" => values.first().copied().unwrap_or(0),
        "last" => values.last().copied().unwrap_or(0),
        _ => values.iter().fold(0i64, |acc, v| acc.wrapping_add(*v)),
    }
}

fn oracle_mismatch(engine: &TemporalEngine, model: &RefModel) -> Option<String> {
    for n in 0..4 {
        // String: exact value.
        let key = format!("s{n}");
        match engine_read(engine, Command::StringGet { key: key.clone() }) {
            CommandResponse::Bytes { value } => {
                if value != model.strings.get(&key).cloned() {
                    return Some(format!(
                        "string {key}: engine={value:?} model={:?}",
                        model.strings.get(&key)
                    ));
                }
            }
            other => return Some(format!("string {key}: unexpected {other:?}")),
        }

        // Hash: same field->value set (compare sorted to ignore return order).
        let key = format!("h{n}");
        match engine_read(engine, Command::HashGetAll { key: key.clone() }) {
            CommandResponse::HashEntries { mut entries } => {
                entries.sort();
                let expected: Vec<(String, Vec<u8>)> = model
                    .hashes
                    .get(&key)
                    .map(|fields| fields.iter().map(|(f, v)| (f.clone(), v.clone())).collect())
                    .unwrap_or_default();
                if entries != expected {
                    return Some(format!("hash {key}: engine={entries:?} model={expected:?}"));
                }
            }
            other => return Some(format!("hash {key}: unexpected {other:?}")),
        }

        // Set: same member set (compare sorted).
        let key = format!("e{n}");
        match engine_read(engine, Command::SetMembers { key: key.clone() }) {
            CommandResponse::Members { mut members } => {
                members.sort();
                let expected: Vec<Vec<u8>> = model
                    .sets
                    .get(&key)
                    .map(|members| members.iter().cloned().collect())
                    .unwrap_or_default();
                if members != expected {
                    return Some(format!("set {key}: engine={members:?} model={expected:?}"));
                }
            }
            other => return Some(format!("set {key}: unexpected {other:?}")),
        }

        // Feature: all points, timestamp-ascending, exact values.
        let key = format!("f{n}");
        let engine_points = match points_to_pairs(engine_read(
            engine,
            Command::FeatureQuery {
                key: key.clone(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: None,
            },
        )) {
            Ok(pairs) => pairs,
            Err(err) => return Some(format!("feature {key}: {err}")),
        };
        let expected: Vec<(u64, Vec<u8>)> = model
            .features
            .get(&key)
            .map(|series| series.iter().map(|(t, v)| (*t, v.clone())).collect())
            .unwrap_or_default();
        if engine_points != expected {
            return Some(format!(
                "feature {key}: engine={engine_points:?} model={expected:?}"
            ));
        }

        // Sequence: all rows, timestamp-ascending, exact.
        let key = format!("q{n}");
        match engine_read(
            engine,
            Command::SequenceQuery {
                key: key.clone(),
                start_ms: 0,
                end_ms: u64::MAX,
                count: 1_000_000,
                filters: Vec::new(),
            },
        ) {
            CommandResponse::SequenceRows { rows } => {
                let expected: Vec<SequenceFeatureRow> = model
                    .sequences
                    .get(&key)
                    .map(|series| series.values().cloned().collect())
                    .unwrap_or_default();
                if rows != expected {
                    return Some(format!("sequence {key}: engine={rows:?} model={expected:?}"));
                }
            }
            other => return Some(format!("sequence {key}: unexpected {other:?}")),
        }

        // Control-state increment: every aggregator over the full range. (sum is correct whether
        // the engine takes the raw or the rollup path; min/max/first/last go through
        // aggregate_control_state_values, so the model mirrors it exactly, incl. 0-on-empty.)
        let key = format!("c{n}");
        let cs_values: Vec<i64> = model
            .control_state
            .get(&key)
            .map(|series| series.values().copied().collect())
            .unwrap_or_default();
        for aggregator in ["sum", "min", "max", "first", "last"] {
            match engine_read(
                engine,
                Command::ControlStateQuery {
                    with_detail: false,
                    key: key.clone(),
                    start_ms: 0,
                    end_ms: u64::MAX,
                    aggregator: aggregator.to_string(),
                    precision_ms: None,
                },
            ) {
                CommandResponse::Integer { value } => {
                    let expected = model_cs_aggregate(&cs_values, aggregator);
                    if value != expected {
                        return Some(format!(
                            "control_state {aggregator} {key}: engine={value} model={expected}"
                        ));
                    }
                }
                other => {
                    return Some(format!("control_state {key} ({aggregator}): unexpected {other:?}"))
                }
            }
        }

        // Control-state change: distinct-value count over the full range.
        let key = format!("g{n}");
        match engine_read(
            engine,
            Command::ControlStateQuery {
                with_detail: false,
                key: key.clone(),
                start_ms: 0,
                end_ms: u64::MAX,
                aggregator: "change".to_string(),
                precision_ms: None,
            },
        ) {
            CommandResponse::Integer { value } => {
                let expected = model
                    .control_state_changes
                    .get(&key)
                    .map(|series| {
                        let mut unique = std::collections::BTreeSet::new();
                        for set in series.values() {
                            unique.extend(set.iter().cloned());
                        }
                        unique.len() as i64
                    })
                    .unwrap_or(0);
                if value != expected {
                    return Some(format!(
                        "control_state change {key}: engine={value} model={expected}"
                    ));
                }
            }
            other => return Some(format!("control_state change {key}: unexpected {other:?}")),
        }
    }
    None
}

fn run_one_oracle_sequence(seed: u64) -> Result<(), String> {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut model = RefModel::default();
    let mut rng = Rng::new(seed);
    let op_count = 20 + rng.below(60);
    SEQUENCE_TRACE.with(|trace| trace.borrow_mut().clear());
    for _ in 0..op_count {
        let command = gen_oracle_command(&mut rng);
        note_step(format!("{command:?}"));
        model.apply(&command);
        let _ = engine.execute(ExecuteRequest {
            shard_id: 1,
            command,
        });
    }
    oracle_mismatch(&engine, &model).map_or(Ok(()), Err)
}

#[test]
fn conformance_oracle_matches_reference_model() {
    let count = std::env::var("CONFORMANCE_SEEDS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(64);
    let start = std::env::var("CONFORMANCE_START")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let outcome = with_recording_hook(|| {
        (start..start.saturating_add(count))
            .map(|seed| run_reporting_panics(seed, || run_one_oracle_sequence(seed)))
            .find(Result::is_err)
    });
    if let Some(Err(failure)) = outcome {
        panic!("oracle found an engine-vs-reference-model mismatch: {failure}");
    }
}

#[test]
fn debug_minimize_seed() {
    // Diagnostic tool: replays a seed command-by-command, reporting the first command after which a
    // reload loses state (delta-minimizes a harness failure to its trigger). Set `seed` to a
    // failing seed and run: cargo test --lib debug_minimize_seed -- --nocapture
    let seed = 0u64;
    let mut rng = Rng::new(seed);
    let op_count = 20 + rng.below(50);
    let mut commands = Vec::new();
    for _ in 0..op_count {
        // Mirror run_one_sequence's per-op branch selector (no-maintenance mode) so the rng stream
        // -- and thus the replayed command sequence -- matches the harness exactly.
        let _selector = 2 + rng.below(10);
        commands.push(gen_command(&mut rng));
    }
    for prefix_len in 1..=commands.len() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = dir.path().join("blocks");
        let indexes = dir.path().join("indexes");
        let engine =
            TemporalEngine::with_local_dirs(1 << 20, dir.path().join("a"), &blocks, &indexes);
        engine.load_shard(1);
        for command in &commands[..prefix_len] {
            let _ = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: command.clone(),
            });
        }
        let before = read_snapshot(&engine);
        engine.unload_shard(1);
        let reloaded =
            TemporalEngine::with_local_dirs(1 << 20, dir.path().join("b"), &blocks, &indexes);
        reloaded.load_shard(1);
        let after = read_snapshot(&reloaded);
        if before != after {
            println!("FIRST BREAK at prefix_len={prefix_len}, command = {:?}", commands[prefix_len - 1]);
            println!("full prefix:");
            for (i, c) in commands[..prefix_len].iter().enumerate() {
                println!("  [{i}] {c:?}");
            }
            for (b, a) in before.iter().zip(after.iter()).filter(|(b, a)| b != a) {
                println!("  MISMATCH before={b}  after={a}");
            }
            panic!("reload changed the snapshot after {prefix_len} commands");
        }
    }
    println!("no break found across {} prefixes", commands.len());
}

/// The message and location of the panic the hook below last saw.
///
/// The hook is silenced so a deliberately-provoked panic does not spam stderr, and that left a
/// failure reading only "PANICKED" with the seed: the one fact that says WHAT panicked, and where,
/// was thrown away by the line that silenced it. The hook now keeps it, and the failure quotes it.
/// Sequences run one at a time inside `find`, which stops at the first failure, so the last panic
/// recorded belongs to the seed being reported.
///
/// Kept per thread, because the hook runs on the thread that panicked and two tests in this file
/// install it: a global would let one test report the other's panic.
thread_local! {
    static LAST_PANIC: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
    static SEQUENCE_TRACE: std::cell::RefCell<Vec<String>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Held while a test has the panic hook swapped, so two tests running at once cannot each take the
/// other's hook as "the previous one" and leave the silenced hook installed for the whole process.
static HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Every step the sequence being run has taken, oldest first, so a panic names what led to it.
///
/// A panic location says where the engine gave up and not which command put it in the state it gave
/// up in. The failure quotes the tail of this: the last few steps are the ones that matter.
fn note_step(step: String) {
    SEQUENCE_TRACE.with(|trace| trace.borrow_mut().push(step));
}

fn recent_steps(count: usize) -> String {
    SEQUENCE_TRACE.with(|trace| {
        let trace = trace.borrow();
        let from = trace.len().saturating_sub(count);
        trace[from..]
            .iter()
            .enumerate()
            .map(|(offset, step)| {
                let shown: String = step.chars().take(240).collect();
                format!("\n    step {}: {shown}", from + offset + 1)
            })
            .collect::<String>()
    })
}

/// Run `body` with the default panic hook replaced by one that keeps what panicked and where.
///
/// The hook is silenced so a deliberately-provoked panic does not spam stderr; the keeping is what
/// lets the failure say what it was.
fn with_recording_hook<R>(body: impl FnOnce() -> R) -> R {
    let _held = HOOK_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|info| {
        LAST_PANIC.with(|last| *last.borrow_mut() = info.to_string());
    }));
    let result = body();
    std::panic::set_hook(previous_hook);
    result
}

/// One seeded sequence, with a panic turned into a failure that quotes the panic and the steps
/// that led to it.
fn run_reporting_panics(
    seed: u64,
    sequence: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(sequence)) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(msg)) => Err(format!("seed {seed}: {msg}")),
        Err(_) => Err(format!(
            "seed {seed}: PANICKED (no-panic invariant violated): {}\n  the last steps before \
             it:{}",
            LAST_PANIC.with(|last| last.borrow().clone()),
            recent_steps(12),
        )),
    }
}

#[test]
fn conformance_random_sequences_never_panic_and_survive_reload() {
    // Default 128 seeds in the suite; a deep hunt can widen without recompiling via
    // CONFORMANCE_SEEDS / CONFORMANCE_START (e.g. CONFORMANCE_SEEDS=4000 cargo test ...).
    let count = std::env::var("CONFORMANCE_SEEDS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(64);
    let start = std::env::var("CONFORMANCE_START")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let maintenance = std::env::var("CONFORMANCE_MAINTENANCE").is_ok();
    let outcome = with_recording_hook(|| {
        (start..start.saturating_add(count))
            .map(|seed| run_reporting_panics(seed, || run_one_sequence(seed, maintenance)))
            .find(Result::is_err)
    });
    if let Some(Err(failure)) = outcome {
        panic!("conformance harness found a repro: {failure}");
    }
}

/// After EVERY command of a seeded sequence, can the shard index still be written?
///
/// `run_one_sequence` only finds out at the end -- or when something persists the index and
/// panics -- so a command that leaves the index unwritable is reported many steps after it ran, as
/// a panic in a persist path. This asks after each command and names the first one that does.
/// Mirrors `run_one_sequence`'s generator exactly (the same selector draw, then `gen_command`) so
/// a seed means the same sequence in both.
fn first_step_that_leaves_the_index_unwritable(seed: u64) -> Option<String> {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let mut rng = Rng::new(seed);
    let op_count = 20 + rng.below(50);
    let mut shown_so_far: Vec<String> = Vec::new();
    for step in 1..=op_count {
        let _selector = 2 + rng.below(10);
        let command = gen_command(&mut rng);
        shown_so_far.push(format!("{command:?}"));
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = engine.execute(ExecuteRequest {
                shard_id: 1,
                command,
            });
            engine.shards.with_state(1, |shard| {
                let shard = shard.expect("shard 1");
                serde_json::to_value(shard)
                    .map(|_| ())
                    .map_err(|err| err.to_string())
            })
        }));
        let last = shown_so_far.last().cloned().unwrap_or_default();
        let last: String = last.chars().take(300).collect();
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                return Some(format!(
                    "step {step}: {last}\n  the shard index cannot be written after it: {err}"
                ));
            }
            Err(_) => {
                return Some(format!(
                    "step {step}: {last}\n  it PANICKED: {}",
                    LAST_PANIC.with(|panic| panic.borrow().clone())
                ));
            }
        }
    }
    None
}

#[test]
fn no_command_leaves_the_shard_index_unwritable() {
    let count = std::env::var("CONFORMANCE_SEEDS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(64);
    let start = std::env::var("CONFORMANCE_START")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0);
    // Every seed is run and every failure is listed, so the commands that do it can be compared:
    // one failing seed names a command, several name a family.
    let failures: Vec<String> = with_recording_hook(|| {
        (start..start.saturating_add(count))
            .filter_map(|seed| {
                first_step_that_leaves_the_index_unwritable(seed)
                    .map(|failure| format!("seed {seed}, {failure}"))
            })
            .collect()
    });
    assert!(
        failures.is_empty(),
        "{} of {count} seeds leave the shard index unwritable after a command:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Whether running `commands`, unloading the shard and loading it again panics, and with what.
fn probe_reload_panics(commands: &[Command]) -> Option<String> {
    with_recording_hook(|| {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let dir = tempfile::tempdir().unwrap();
            let blocks = dir.path().join("blocks");
            let indexes = dir.path().join("indexes");
            let engine =
                TemporalEngine::with_local_dirs(1 << 20, dir.path().join("a"), &blocks, &indexes);
            engine.load_shard(1);
            for command in commands {
                let _ = engine.execute(ExecuteRequest { shard_id: 1, command: command.clone() });
            }
            engine.unload_shard(1);
            let reloaded =
                TemporalEngine::with_local_dirs(1 << 20, dir.path().join("b"), &blocks, &indexes);
            reloaded.load_shard(1);
        }));
        outcome.err().map(|_| LAST_PANIC.with(|last| last.borrow().clone()))
    })
}

#[test]
fn a_control_state_block_keeps_its_identity_across_a_reload() {
    // TWO COMMANDS ARE ENOUGH, and neither alone is: a control-state key makes one block, and any
    // other object in the shard makes the inversion name positions. Reloading then rebuilt the
    // control-state rows without the refs they carried, leaving that block live and named by
    // nothing. The minimal pairs were found by cutting seeds 4, 6 and 12 down command by command.
    let pairs: Vec<Vec<Command>> = vec![
        vec![
            Command::ControlStateIncrement { key: "c0".into(), timestamp_ms: 53, amount: 629 },
            Command::HashSet { key: "h3".into(), field: "f0".into(), value: vec![66, 79] },
        ],
        vec![
            Command::ControlStateIncrement { key: "c3".into(), timestamp_ms: 36, amount: 428 },
            Command::StringSet { key: "s1".into(), value: vec![211, 241] },
        ],
    ];
    for commands in pairs {
        let panic = probe_reload_panics(&commands);
        assert!(panic.is_none(), "reloading {commands:?} panicked: {panic:?}");
    }
}
