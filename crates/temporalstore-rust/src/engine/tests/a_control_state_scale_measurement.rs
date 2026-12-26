// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! LARGE-SCALE LATENCY OF THE CONTROL STATE COUNTER, DISTINCT AND SELECTION FAMILIES, THROUGH THE
//! REAL `execute` PATH.
//!
//! Every case prints one `SCALE` line: p50, p99, max, ops/s and the CPU other processes used while
//! it ran (see `scale_measurement_support`). What a run does is chosen by environment, so a tier is
//! a command line, not a code change:
//!
//!   WRX_PHASES    comma list of: pilot growth counter distinct selection   (default pilot)
//!   WRX_KEYS      counter/distinct/selection keys per phase                (default 200)
//!   WRX_POINTS    points written into each Counter series                  (default 2000)
//!   WRX_CAP       `feature_max_size`, which bounds a Counter series        (default 10000, the
//!                 shipped default; `control_state_max_size()` defers to it unless a deployment
//!                 sets `control_state_max` separately)
//!   WRX_RUNS      timed operations per point case                         (default 500)
//!   WRX_DIR       where the data directory goes                           (default /tmp)
//!
//!   WRX_PHASES=pilot cargo test --release --lib control_state_scale_measurement -- --ignored --nocapture --test-threads=1
//!
//! # Tiers
//!
//! * M: `WRX_POINTS=2000`  (a fifth of the shipped cap; the series almost never trims).
//! * L: `WRX_POINTS=9800`  (near the shipped cap of 10,000; most writes land past the point the
//!   series starts trimming its oldest point on every write).
//!
//! # What this compares, and the one place a real C++ counterpart exists
//!
//! `TemporalStore-cpp/src/extension/control_state/` is a named "control_state" extension with the
//! same three families this module ports 1:1 (`HSET`/`HQUERY` = Counter, `CPCSET`/`CPCQUERY` =
//! Distinct, `FOLSET`/`FOLQUERY` = Selection, read `interface.proto`). Its Counter storage
//! (`ControlStateHashModel`, an `OrSetModel` over `PersistentMap`, the same B-tree backing already
//! confirmed for the hash/set container models) does a per-field `Find`/`Put` on every write: O(log
//! n) regardless of how many points the series already holds, and a `LowerBound` range scan for a
//! window query, O(k) in the points the window touches.
//!
//! Rust's Counter write does NOT rewrite its whole series on every increment -- that was true once
//! (see the history recorded in `control_state_block.rs` and the measurement quoted in
//! `control_state_block_is_due`'s doc comment) and is no longer: the resident series lives in a
//! `BTreeMap<u64, i64>` per key (`ShardState::control_state`), so the increment itself is O(log
//! len). What is NOT amortized is the durable block: `persist_control_state_block` re-encodes the
//! WHOLE series (bounded by `feature_max_size`, 10,000 points by default) into one protobuf blob,
//! and that full rewrite fires on the first write to a key and then a deterministic ~1-in-(len/16)
//! sample of the rest (`control_state_block_is_due`) -- so MOST increments are cheap and a FEW pay
//! the full O(len) encode+append. A query reads the resident `BTreeMap` directly
//! (`shard.control_state().get(key).range(..)`), which is also O(log len + k); it does not decode a
//! block. The growth curve and the counter phase below exist to show that shape directly: p50 should
//! stay close to flat as `WRX_POINTS` grows, while p99/max should grow with it, because only the
//! sampled writes pay for the series length. C++'s B-tree point write has no such tail: every write
//! is O(log n), there is no sampled "catch-up" rewrite to spike on.
//!
//! No C++ number is in this file. The box this was authored on was busy with other sessions' release
//! builds and near its memory/disk limits; getting a real C++ timing needs its own quieter window and
//! is tracked separately, not chased here.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::scale_measurement_support::{env_usize, mix, open, report, rss_mb, timed_ops, tree_bytes};
use super::*;
use crate::control::{Config, SetConfigRequest};
use crate::types::{ControlStateFamily, ControlStateSelectionType};

const PHASES_DEFAULT: [&str; 1] = ["pilot"];

struct Tier {
    keys: usize,
    points: usize,
    cap: usize,
    runs: usize,
}

impl Tier {
    fn from_env() -> Tier {
        let cap = env_usize("WRX_CAP", 10_000);
        let points = env_usize("WRX_POINTS", 2_000).min(cap);
        Tier { keys: env_usize("WRX_KEYS", 200), points, cap, runs: env_usize("WRX_RUNS", 500) }
    }

    fn params(&self) -> String {
        format!("keys={} points={} cap={}", self.keys, self.points, self.cap)
    }
}

fn counter_key(k: usize) -> String {
    format!("cs_counter:{k:05}")
}

fn distinct_key(k: usize) -> String {
    format!("cs_distinct:{k:05}")
}

fn selection_key(k: usize) -> String {
    format!("cs_selection:{k:05}")
}

fn open_with_cap(dir: &std::path::Path, cap: usize) -> std::sync::Arc<TemporalEngine> {
    let engine = open(dir);
    assert!(
        engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config { version: 2, feature_max_size: cap, ..Default::default() },
            })
            .ok,
        "the Counter series cap has to be the one under test"
    );
    engine
}

fn exec(engine: &TemporalEngine, command: Command) -> ExecuteResponse {
    engine.execute(ExecuteRequest { shard_id: 1, command })
}

fn integer(r: &ExecuteResponse) -> i64 {
    match r.response {
        CommandResponse::Integer { value } => value,
        _ => i64::MIN,
    }
}

/// Times `n` commands made by `make`, each of which must answer OK.
fn case(engine: &TemporalEngine, label: &str, params: &str, n: usize, mut make: impl FnMut(usize) -> Command) {
    let mut bad = 0usize;
    let mut first = String::new();
    let (us, probe) = timed_ops(n, |i| {
        let r = exec(engine, make(i));
        if !r.status.ok {
            bad += 1;
            if first.is_empty() {
                first = format!("{:?}", r.status).chars().take(300).collect();
            }
        }
    });
    assert!(bad == 0, "{label} {params}: {bad} of {} writes were refused; first: {first}", n + 2);
    report(label, params, us, &probe);
}

/// Fills `key`'s Counter series to `points` points, one per millisecond starting at `base_ms`, and
/// returns the timestamp one past the last point written (so a caller can keep incrementing a
/// series that is already at the size under test).
fn fill_counter_series(engine: &TemporalEngine, key: &str, base_ms: u64, points: usize) -> u64 {
    for i in 0..points as u64 {
        let r = exec(
            engine,
            Command::ControlStateIncrement { key: key.to_string(), timestamp_ms: base_ms + i, amount: 1 },
        );
        assert!(r.status.ok, "seeding {key}: {:?}", r.status);
    }
    base_ms + points as u64
}

/// One key of each family, filled to a small size, exercised once each -- a smoke check that every
/// command answers before a scaled run is attempted.
fn pilot(dir: &std::path::Path) {
    let tier = Tier::from_env();
    let engine = open_with_cap(dir, tier.cap);

    let key = counter_key(0);
    let next = fill_counter_series(&engine, &key, 0, 50.min(tier.points));
    let sum = exec(&engine, Command::ControlStateCount { key: key.clone(), start_ms: 0, end_ms: next });
    eprintln!("SCALE pilot_counter key={key} points=50 sum={}", integer(&sum));
    assert_eq!(integer(&sum), 50.min(tier.points) as i64, "a Counter sum of N +1s should be N");

    let dkey = distinct_key(0);
    for i in 0..50u64 {
        let r = exec(
            &engine,
            Command::ControlStateChangeAdd {
                key: dkey.clone(),
                timestamp_ms: i,
                value: format!("m{i}").into_bytes(),
                precision_ms: None,
                ttl_ms: None,
                uuid: None,
                values: Vec::new(),
                dont_upgrade: None,
            },
        );
        assert!(r.status.ok, "{:?}", r.status);
    }
    let distinct = exec(
        &engine,
        Command::ControlStateQuery { key: dkey.clone(), start_ms: 0, end_ms: 50, aggregator: "change".to_string(), precision_ms: None, with_detail: false },
    );
    eprintln!("SCALE pilot_distinct key={dkey} members=50 distinct={}", integer(&distinct));
    assert_eq!(integer(&distinct), 50, "50 distinct values should count as 50");

    let skey = selection_key(0);
    for (occur, value) in [(300u64, "latest"), (100, "early-first"), (200, "ignored-first")] {
        let r = exec(
            &engine,
            Command::ControlStateSelectionSet {
                key: skey.clone(),
                value: value.as_bytes().to_vec(),
                occur_time_ms: occur,
                ttl_ms: 0,
                selection_type: ControlStateSelectionType::First,
            },
        );
        assert!(r.status.ok, "{:?}", r.status);
    }
    let first = exec(&engine, Command::ControlStateSelectionQuery { key: skey.clone() });
    eprintln!("SCALE pilot_selection key={skey} first={:?}", first.response);
}

/// How long `ControlStateIncrement` and `ControlStateCount` take as a series grows from empty to
/// `tier.cap`, one key, batches of 128 points. Marks the batch that crosses a power-of-two series
/// length so growth is a curve, not two endpoints -- the same idea as the container harness's
/// growth curve, adapted to a single-point-per-write series rather than a many-element batch write.
fn growth_phase(dir: &std::path::Path) {
    let tier = Tier::from_env();
    let engine = open_with_cap(dir, tier.cap);
    let key = counter_key(0);
    // 128 is itself a power of two, so every power-of-two series length the batches pass through
    // (128, 256, 512, 1024, ...) is also a batch boundary -- a step of 100 would skip every one of
    // them, since no multiple of 100 is a power of two past zero.
    const BATCH: u64 = 128;
    let mut at = 0u64;
    while (at as usize) < tier.cap {
        let end = (at + BATCH).min(tier.cap as u64);
        let mark = at > 0 && (at as usize).is_power_of_two();
        let began = std::time::Instant::now();
        for ts in at..end {
            let r = exec(&engine, Command::ControlStateIncrement { key: key.clone(), timestamp_ms: ts, amount: 1 });
            assert!(r.status.ok, "{:?}", r.status);
        }
        let batch_us = began.elapsed().as_nanos() as f64 / 1_000.0;
        if mark {
            let q_began = std::time::Instant::now();
            let q = exec(&engine, Command::ControlStateCount { key: key.clone(), start_ms: 0, end_ms: end });
            let query_us = q_began.elapsed().as_nanos() as f64 / 1_000.0;
            eprintln!(
                "SCALE growth_counter    points_before={at:<7} batch128_us={batch_us:>10.0} per_point_us={:>7.1} count_window_full_us={query_us:>10.0} sum={}",
                batch_us / BATCH as f64,
                integer(&q)
            );
        }
        at = end;
    }
}

/// `ControlStateIncrement` and `ControlStateCount` latency at tier M or L (`WRX_POINTS`), many keys.
/// p50 should stay close to flat across tiers (most increments do not rewrite the block); p99/max
/// should grow with `WRX_POINTS` (the sampled full-series rewrite is O(len)). That shape, not a
/// single ratio, is the point of this phase -- see the module doc.
fn counter_phase(dir: &std::path::Path) {
    let tier = Tier::from_env();
    let engine = open_with_cap(dir, tier.cap);
    let p = tier.params();

    for k in 0..tier.keys {
        fill_counter_series(&engine, &counter_key(k), 0, tier.points);
    }

    let mut next_ts = vec![tier.points as u64; tier.keys];
    case(&engine, "control_state_increment", &p, tier.runs, |i| {
        let k = i % tier.keys;
        let ts = next_ts[k];
        next_ts[k] += 1;
        Command::ControlStateIncrement { key: counter_key(k), timestamp_ms: ts, amount: 1 }
    });

    case(&engine, "control_state_count_full_window", &p, tier.runs, |i| {
        let k = i % tier.keys;
        Command::ControlStateCount { key: counter_key(k), start_ms: 0, end_ms: next_ts[k] }
    });

    case(&engine, "control_state_count_last100", &p, tier.runs, |i| {
        let k = i % tier.keys;
        let end = next_ts[k];
        Command::ControlStateCount { key: counter_key(k), start_ms: end.saturating_sub(100), end_ms: end }
    });

    case(&engine, "control_state_set_and_get", &p, tier.runs, |i| {
        let k = i % tier.keys;
        let ts = next_ts[k];
        next_ts[k] += 1;
        Command::ControlStateSetAndGet {
            family: ControlStateFamily::Counter,
            key: counter_key(k),
            timestamp_ms: ts,
            amount: 1,
            start_ms: 0,
            end_ms: ts + 1,
            aggregator: "sum".to_string(),
        }
    });
}

/// `ControlStateChangeAdd` (distinct) and the `change` aggregate read, at tier M or L. Distinct
/// storage was already compared elsewhere and found to match (an exact 4096-entry sketch fold); this
/// phase exists so a future run can check that still holds for the control_state surface
/// specifically, not infer it from the window-reduce surface's numbers.
fn distinct_phase(dir: &std::path::Path) {
    let tier = Tier::from_env();
    let engine = open_with_cap(dir, tier.cap);
    let p = tier.params();

    for k in 0..tier.keys {
        for i in 0..tier.points as u64 {
            let r = exec(
                &engine,
                Command::ControlStateChangeAdd {
                    key: distinct_key(k),
                    timestamp_ms: i,
                    value: format!("m{}", mix(i ^ (k as u64))).into_bytes(),
                    precision_ms: None,
                    ttl_ms: None,
                    uuid: None,
                    values: Vec::new(),
                    dont_upgrade: None,
                },
            );
            assert!(r.status.ok, "seeding {}: {:?}", distinct_key(k), r.status);
        }
    }

    let mut next_ts = vec![tier.points as u64; tier.keys];
    case(&engine, "control_state_change_add", &p, tier.runs, |i| {
        let k = i % tier.keys;
        let ts = next_ts[k];
        next_ts[k] += 1;
        Command::ControlStateChangeAdd {
            key: distinct_key(k),
            timestamp_ms: ts,
            value: format!("m{}", mix(ts)).into_bytes(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
            values: Vec::new(),
            dont_upgrade: None,
        }
    });

    case(&engine, "control_state_distinct_count", &p, tier.runs, |i| {
        let k = i % tier.keys;
        Command::ControlStateQuery { key: distinct_key(k), start_ms: 0, end_ms: next_ts[k], aggregator: "change".to_string(), precision_ms: None, with_detail: false }
    });
}

/// `ControlStateSelectionSet`/`Query` (FOL) at tier M or L. Already known to match the C++ FOL model
/// exactly (first-or-last, same semantics); measured here for a number on this surface rather than
/// a carried-over one.
fn selection_phase(dir: &std::path::Path) {
    let tier = Tier::from_env();
    let engine = open_with_cap(dir, tier.cap);
    let p = tier.params();

    for k in 0..tier.keys {
        let r = exec(
            &engine,
            Command::ControlStateSelectionSet {
                key: selection_key(k),
                value: b"seed".to_vec(),
                occur_time_ms: 1,
                ttl_ms: 0,
                selection_type: ControlStateSelectionType::First,
            },
        );
        assert!(r.status.ok, "seeding {}: {:?}", selection_key(k), r.status);
    }

    case(&engine, "control_state_selection_set_first", &p, tier.runs, |i| {
        let k = i % tier.keys;
        // Always later than the seed and than any prior case write, so FIRST never replaces it:
        // every write here is a refused candidate, the steady-state cost once a FIRST is settled.
        Command::ControlStateSelectionSet {
            key: selection_key(k),
            value: format!("late{i}").into_bytes(),
            occur_time_ms: 1_000_000 + i as u64,
            ttl_ms: 0,
            selection_type: ControlStateSelectionType::First,
        }
    });

    case(&engine, "control_state_selection_query", &p, tier.runs, |i| {
        Command::ControlStateSelectionQuery { key: selection_key(i % tier.keys) }
    });
}

#[test]
#[ignore]
fn control_state_scale_measurement() {
    let phases = std::env::var("WRX_PHASES").unwrap_or_else(|_| PHASES_DEFAULT.join(","));
    let root = std::env::var("WRX_DIR").unwrap_or_else(|_| "/tmp".to_string());
    for phase in phases.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let dir = tempfile::tempdir_in(&root).unwrap();
        eprintln!("SCALE ---- phase {phase} (rss {:.0}MB)", rss_mb());
        match phase {
            "pilot" => pilot(dir.path()),
            "growth" => growth_phase(dir.path()),
            "counter" => counter_phase(dir.path()),
            "distinct" => distinct_phase(dir.path()),
            "selection" => selection_phase(dir.path()),
            other => panic!("unknown phase {other}"),
        }
        let _ = tree_bytes(dir.path());
    }
}
