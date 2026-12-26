// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! LARGE-SCALE LATENCY OF THE FEATURE-SERIES COMMANDS AND OF TEMPORAL AGGREGATE, THROUGH THE REAL
//! `execute` PATH.
//!
//! The default-path table (`a_latency_and_throughput_harness`) times `FeatureAppend` and `FeatureQuery`
//! by series length up to 4,000 points. This measures the rest of the feature commands -- the write
//! variants, the filtered read, the aggregate and typed-reducer reads, replace and delete, a write into a
//! series already at its size limit -- and `TemporalAggregateIncr` / `TemporalAggregateQuery`, at two
//! tiers, so a case can be read as "does it stay flat as the series grows".
//!
//! Every case prints one `SCALE` line (see `scale_measurement_support`). What a run does is chosen by
//! environment, so a tier is a command line, not a code change:
//!
//!   WRX_PHASES    comma list of: feature tagg fconc                  (default feature)
//!   WRX_KEYS      series per family                                  (default 200)
//!   WRX_POINTS    points (or buckets) in each series                 (default 4000, at least 1100)
//!   WRX_AUX       series of the filtered-read and proto families     (default 20)
//!   WRX_RUNS      timed operations per point case                    (default 200)
//!   WRX_RUNS_WIDE timed operations per heavier case                  (default 50)
//!   WRX_RUNS_WHOLE timed operations per whole-series read            (default 10)
//!   WRX_READERS   reader thread counts for `fconc`                   (default 1,16,64)
//!   WRX_WRITERS   writer threads for `fconc`                         (default 2)
//!   WRX_SECS      seconds per `fconc` case                           (default 5)
//!   WRX_ROUNDS    rounds for `fconc`                                 (default 2)
//!   WRX_DIR       where the data directory goes                      (default /tmp)
//!
//!   WRX_PHASES=feature,tagg cargo test --release --lib feature_and_temporal_aggregate_scale_measurement -- --ignored --nocapture --test-threads=1
//!
//! # What a case measures
//!
//! A series holds `WRX_POINTS` points one second apart, in ascending order. A read takes a window of
//! points the series holds; a write adds points past its end, or rewrites ones it holds. Reads run first,
//! writes next, the delete last.
//!
//! Every case asserts that what it timed was an answer: an OK status and at least the number of items
//! the case names, so a refused write or a window with nothing in it is never timed and believed.
//!
//! Three feature families are seeded. `fnum` holds decimal numbers (the aggregate and reducer reads),
//! `fseq` holds encoded sequence rows (the only value shape a filter can read), `fpn` holds
//! protobuf-encoded integers (`FeatureProtoAggQuery`). The last two use `WRX_AUX` series, not every one.
//!
//! The series size limit is 10,000 points: a series at the limit drops its oldest point on every append.
//! A tier whose `WRX_POINTS` reaches it is labelled `(at limit)` and its appends are that case.
//!
//! `FeatureAppendWithPolicy` with `MergeReduce` is not timed here: its value is a whole cell set, and
//! the Window Reducer harness (`a_window_reduce_scale_measurement`) already times it.
//!
//! # Results (release build, 16 cores, one run per tier)
//!
//! The box was not idle: other work ran beside the runs, and the concurrent cases show it as
//! `other_cpu` of 200% to 300% (two or three cores). The one-shot probes (`growth_*`) each show one
//! slow sample that moves from run to run, so they are noise, not a trend. Cases that last about a
//! millisecond in total print a meaningless `other_cpu`.
//!
//! Does a case stay flat as the series grows? (microseconds, median)
//!
//! ```text
//!                                      200 keys x 4,000      8 keys x 10,000 (at limit)
//!   head / middle / tail 100 points      31 / 42 / 41             26 / 26 / 33        flat
//!   whole-series read                       673                     1,583            linear in points
//!   whole-series sum / count / avg          450 - 500              1,170 - 1,270     linear in points
//!   typed reducers over the whole series    576 - 613              1,476 - 1,609     linear in points
//!   100-point aggregate / reducer           27 - 34                 27 - 33           flat
//!   one append                              866                       852             flat
//!   append of 64 / 256 points               910 / 2,005             (not run)         linear in width
//!   replace a tenth of the series           3,175                   8,979             linear in points
//!   temporal aggregate write                742 - 923                734               flat
//!   temporal aggregate read, 1-1,000 buckets  3 - 17                 3 - 9             flat
//! ```
//!
//! A 128-point batch costs 0.8 - 1.2 ms at every series length from 256 to 8,192 points, and one
//! temporal aggregate write costs 0.7 - 0.9 ms at every bucket count from 1,024 to 8,192: a write is
//! the cost of one log commit, whatever the series holds. Seeding 800,000 buckets took 752 s (0.94 ms
//! each), the same figure.
//!
//! Concurrent readers beside 2 writers, write median (milliseconds), rounds 0 and 1:
//!
//! ```text
//!   readers                       1             4             8            12
//!   200 keys x 4,000      1.06 / 1.17   1.45 / 1.42   2.31 / 1.81   2.50 / 2.31
//!   8 keys x 10,000       1.11 / 1.20   1.58 / 2.36   2.08 / 3.04   2.42 / 2.85
//! ```
//!
//! A write takes about twice as long with twelve readers as with one, and a read takes three to four
//! times as long (36 us with one reader, 107 - 146 us with four or more). With 14 threads on 16 cores
//! that is not oversubscription alone, and it fits a writer waiting for the readers already inside the
//! shard. The runs with 16 and 64 readers (4x the cores) are slower still (write median 2.6 ms and 7.8 ms)
//! and say little about the engine. A few single writes took 90 - 880 ms in a run whose 99th percentile
//! was 5 - 9 ms; with other work on the box these cannot be told from the scheduler.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::scale_measurement_support::{
    env_list, env_usize, mix, open, report, rss_mb, timed_ops, tree_bytes, Probe,
};
use super::*;
use crate::types::{
    CommandResponse, FeatureFilter, FeatureFilterOp, FeaturePoint, FeatureReducer, FeatureRounding,
    FeatureWritePolicy, SequenceFeatureRow, TemporalAggregateOp,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// The most points one feature series keeps; an append past it drops the oldest.
const SERIES_LIMIT: usize = 10_000;
/// The first point's instant, and the interval between points.
const T0: u64 = 1_000_000_000;
const STEP: u64 = 1_000;
/// Points per seeding command.
const SEED_BATCH: usize = 128;

struct Tier {
    keys: usize,
    points: usize,
    aux: usize,
    runs: usize,
    wide: usize,
    whole: usize,
}

impl Tier {
    fn from_env() -> Tier {
        let points = env_usize("WRX_POINTS", 4_000);
        assert!(points >= 1_100, "a series of fewer than 1,100 points cannot hold the 1,001-bucket window");
        let keys = env_usize("WRX_KEYS", 200);
        let runs = env_usize("WRX_RUNS", 200);
        Tier {
            keys,
            points,
            aux: env_usize("WRX_AUX", 20).min(keys),
            runs,
            wide: env_usize("WRX_RUNS_WIDE", 50).min(runs),
            whole: env_usize("WRX_RUNS_WHOLE", 10),
        }
    }

    fn params(&self) -> String {
        let limit = if self.points >= SERIES_LIMIT { " (at limit)" } else { "" };
        format!("keys={} points={}{limit}", self.keys, self.points)
    }
}

fn ts(i: u64) -> u64 {
    T0 + i * STEP
}

fn num_key(k: usize) -> String {
    format!("fnum:{k:05}")
}

fn seq_key(k: usize) -> String {
    format!("fseq:{k:05}")
}

fn pn_key(k: usize) -> String {
    format!("fpn:{k:05}")
}

/// A decimal number from 1 to 1000.
fn num_value(id: u64) -> Vec<u8> {
    format!("{}", 1 + mix(id) % 1000).into_bytes()
}

/// A protobuf integer: field 4, varint.
fn pn_value(id: u64) -> Vec<u8> {
    let mut out = vec![0x20u8];
    let mut v = 1 + mix(id) % 1000;
    loop {
        let byte = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
    out
}

/// A sequence row: one in eight has `action_type` 3.
fn seq_value(id: u64) -> Vec<u8> {
    SequenceFeatureRow {
        timestamp_ms: ts(id),
        gid: id,
        action_type: (id % 8) as u32,
        duration: (1 + id % 600) as u32,
        author_id: id % 1000,
    }
    .encode_feature_proto_value()
}

fn point(kind: &str, i: u64) -> FeaturePoint {
    let value = match kind {
        "num" => num_value(i),
        "seq" => seq_value(i),
        "pn" => pn_value(i),
        other => panic!("unknown kind {other}"),
    };
    FeaturePoint { timestamp_ms: ts(i), value }
}

/// How many things an answer holds.
fn items(r: &ExecuteResponse) -> usize {
    match &r.response {
        CommandResponse::FeaturePoints { points } => points.len(),
        CommandResponse::Aggregate { value } => (*value).max(0) as usize,
        CommandResponse::TemporalAggregate { has_value, .. } => *has_value as usize,
        _ => 0,
    }
}

fn exec(engine: &TemporalEngine, command: Command) -> ExecuteResponse {
    engine.execute(ExecuteRequest { shard_id: 1, command })
}

/// Times `n` commands made by `make`, each of which must answer with an OK status and at least
/// `min_items` items.
fn case(
    engine: &TemporalEngine,
    label: &str,
    params: &str,
    n: usize,
    min_items: usize,
    mut make: impl FnMut(usize) -> Command,
) {
    let mut bad = 0usize;
    let mut first = String::new();
    let (us, probe) = timed_ops(n, |i| {
        let r = exec(engine, make(i));
        if !r.status.ok || items(&r) < min_items {
            bad += 1;
            if first.is_empty() {
                first = format!("{:?} {:?}", r.status, r.response).chars().take(300).collect();
            }
        }
    });
    assert!(bad == 0, "{label} {params}: {bad} of {} answers were not real answers (want ok and {min_items}+ items); first: {first}", n + 2);
    report(label, params, us, &probe);
}

/// A read that finds and a read that does not must not answer the same, or a case of either proves
/// nothing.
fn differs(engine: &TemporalEngine, what: &str, present: Command, absent: Command) {
    let (a, b) = (exec(engine, present), exec(engine, absent));
    assert!(a.status.ok && b.status.ok, "{what}: a probe was refused");
    assert_ne!(format!("{:?}", a.response), format!("{:?}", b.response), "{what}: a present and an absent window answer alike");
}

/// Fills `keys` series of `kind` to `points` points. For the first series of `num` it prints one line
/// each time the series passes a power of two: the cost of one batch and the bytes it added to the
/// data directory, so the growth of a write with the length of the series is a curve.
fn seed(engine: &TemporalEngine, kind: &str, keys: usize, points: usize, dir: &std::path::Path) {
    let (rss0, dir0, started) = (rss_mb(), tree_bytes(dir), Instant::now());
    for k in 0..keys {
        let key = match kind {
            "num" => num_key(k),
            "seq" => seq_key(k),
            _ => pn_key(k),
        };
        let mut at = 0usize;
        while at < points {
            let end = (at + SEED_BATCH).min(points);
            let command = Command::FeatureAppend { key: key.clone(), points: (at..end).map(|i| point(kind, i as u64)).collect() };
            let mark = kind == "num" && k == 0 && at >= 256 && at.is_power_of_two();
            let bytes_before = if mark { tree_bytes(dir) } else { 0 };
            let began = Instant::now();
            let r = exec(engine, command);
            let micros = began.elapsed().as_nanos() as f64 / 1_000.0;
            assert!(r.status.ok, "seeding {key}: {:?}", r.status);
            if mark {
                eprintln!(
                    "SCALE growth_feature            points_before={at:<8} batch{SEED_BATCH}_us={micros:>10.0} dir_added_kb={:>8.0}",
                    (tree_bytes(dir) - bytes_before) as f64 / 1024.0
                );
            }
            at = end;
        }
    }
    let secs = started.elapsed().as_secs_f64();
    let total = (keys * points) as f64;
    eprintln!(
        "SCALE seed_{kind:<20} keys={keys} points={points} seed={secs:.1}s ({:.0} points/s) dir={:.1}MB ({:.0} B/point) rss+={:.1}MB",
        total / secs.max(1e-9),
        (tree_bytes(dir) - dir0) as f64 / 1e6,
        (tree_bytes(dir) - dir0) as f64 / total,
        rss_mb() - rss0
    );
}

/// Ids no case has used: each case takes a span of its own.
struct Fresh(u64);

impl Fresh {
    fn take(&mut self, span: u64) -> u64 {
        let start = self.0;
        self.0 += span;
        start
    }
}

fn true_filters(n: usize) -> Vec<FeatureFilter> {
    let fields = ["gid", "duration", "author_id", "action_type"];
    (0..n)
        .map(|j| FeatureFilter { field: fields[j % 4].to_string(), op: FeatureFilterOp::GreaterOrEqual, value: 0 })
        .collect()
}

fn feature_phase(dir: &std::path::Path) {
    let t = Tier::from_env();
    let e = open(dir);
    seed(&e, "num", t.keys, t.points, dir);
    seed(&e, "seq", t.aux, t.points, dir);
    seed(&e, "pn", t.aux, t.points, dir);
    let (keys, aux, points, runs, wide, whole) = (t.keys, t.aux, t.points as u64, t.runs, t.wide, t.whole);
    let p = t.params();
    let num = |i: usize| num_key(i % keys);
    let seq = |i: usize| seq_key(i % aux);
    let pn = |i: usize| pn_key(i % aux);
    let at = |i: usize, salt: u64| mix(i as u64 ^ salt) % (points - 200) + 50;
    let full_items = t.points.min(SERIES_LIMIT);

    differs(
        &e,
        "feature_query",
        Command::FeatureQuery { key: num(0), start_ms: ts(10), end_ms: ts(110) - 1, count: None },
        Command::FeatureQuery { key: num(0), start_ms: ts(points + 10), end_ms: ts(points + 110), count: None },
    );

    // READS.
    case(&e, "fq_head100", &p, runs, 100, |i| Command::FeatureQuery { key: num(i), start_ms: ts(0), end_ms: ts(100) - 1, count: None });
    case(&e, "fq_mid100", &p, runs, 100, |i| Command::FeatureQuery {
        key: num(i),
        start_ms: ts(points / 2),
        end_ms: ts(points / 2 + 100) - 1,
        count: None,
    });
    case(&e, "fq_tail100", &p, runs, 100, |i| Command::FeatureQuery {
        key: num(i),
        start_ms: ts(points - 100),
        end_ms: ts(points),
        count: None,
    });
    case(&e, "fq_full", &p, whole, full_items, |i| Command::FeatureQuery { key: num(i), start_ms: ts(0), end_ms: ts(points), count: None });

    for name in ["sum", "count", "avg", "min", "max", "first", "last"] {
        case(&e, &format!("fagg_{name}_full"), &p, wide, 1, |i| Command::FeatureAggQuery {
            key: num(i),
            start_ms: ts(0),
            end_ms: ts(points),
            aggregator: name.to_string(),
            count: None,
        });
    }
    for name in ["sum", "max"] {
        case(&e, &format!("fagg_{name}_100"), &p, runs, 1, |i| {
            let a = at(i, 11);
            Command::FeatureAggQuery { key: num(i), start_ms: ts(a), end_ms: ts(a + 100) - 1, aggregator: name.to_string(), count: None }
        });
    }
    case(&e, "fproto_sum_full", &p, wide, 1, |i| Command::FeatureProtoAggQuery {
        key: pn(i),
        start_ms: ts(0),
        end_ms: ts(points),
        aggregator: "sum".to_string(),
        count: None,
    });
    case(&e, "fproto_sum_100", &p, runs, 1, |i| {
        let a = at(i, 12);
        Command::FeatureProtoAggQuery { key: pn(i), start_ms: ts(a), end_ms: ts(a + 100) - 1, aggregator: "sum".to_string(), count: None }
    });

    // Typed reducers. The scale turns a fractional answer into parts per thousand so none rounds to 0.
    let reducers: Vec<(&str, FeatureReducer)> = vec![
        ("mean", FeatureReducer::Mean),
        ("variance", FeatureReducer::Variance { sample: false }),
        ("stddev", FeatureReducer::StdDev { sample: true }),
        ("decayed_sum", FeatureReducer::DecayedSum { half_life_ms: 600_000, as_of_ms: ts(points) }),
        ("ewma", FeatureReducer::Ewma { alpha: 0.1 }),
        ("rate", FeatureReducer::Rate),
        ("ratio", FeatureReducer::Ratio { at_least: 500 }),
        ("wilson", FeatureReducer::Wilson { at_least: 500, z: 1.96 }),
        ("weighted", FeatureReducer::Weighted { weights: vec![0.5; 8] }),
    ];
    for (name, reducer) in &reducers {
        case(&e, &format!("freduce_{name}_full"), &p, wide, 1, |i| Command::FeatureReduceQuery {
            key: num(i),
            start_ms: ts(0),
            end_ms: ts(points),
            reducer: reducer.clone(),
            rounding: FeatureRounding::Nearest,
            scale: 1_000,
            count: None,
        });
    }
    for name in ["mean", "wilson"] {
        let reducer = reducers.iter().find(|(n, _)| *n == name).unwrap().1.clone();
        case(&e, &format!("freduce_{name}_100"), &p, runs, 1, |i| {
            let a = at(i, 13);
            Command::FeatureReduceQuery {
                key: num(i),
                start_ms: ts(a),
                end_ms: ts(a + 100) - 1,
                reducer: reducer.clone(),
                rounding: FeatureRounding::Nearest,
                scale: 1_000,
                count: None,
            }
        });
    }

    // Filtered reads over sequence rows. Every filter here holds for every row, so the answer is the
    // whole window and the case times the filters, not an empty result.
    for nf in [1usize, 3, 8] {
        case(&e, &format!("ffilter_{nf}f_100"), &p, runs, 100, |i| {
            let a = at(i, 14);
            Command::FeatureQueryFiltered { key: seq(i), start_ms: ts(a), end_ms: ts(a + 100) - 1, count: None, filters: true_filters(nf) }
        });
        case(&e, &format!("ffilter_{nf}f_full"), &p, wide, full_items, |i| Command::FeatureQueryFiltered {
            key: seq(i),
            start_ms: ts(0),
            end_ms: ts(points),
            count: None,
            filters: true_filters(nf),
        });
    }
    let selective = vec![FeatureFilter { field: "action_type".to_string(), op: FeatureFilterOp::Equal, value: 3 }];
    case(&e, "ffilter_one_in_eight_full", &p, wide, t.points / 8, |i| Command::FeatureQueryFiltered {
        key: seq(i),
        start_ms: ts(0),
        end_ms: ts(points),
        count: None,
        filters: selective.clone(),
    });

    // WRITES. Every key holds `points` points, so a point at `points + n` is an append to any of them.
    let mut fresh = Fresh(points + 1);
    let base = fresh.take(runs as u64 + 2);
    let tail = |n: u64| FeaturePoint { timestamp_ms: ts(n), value: num_value(n) };
    case(&e, "fw_append_1", &p, runs, 0, |i| Command::FeatureAppend { key: num(i), points: vec![tail(base + i as u64)] });
    let base = fresh.take(runs as u64 + 2);
    case(&e, "fw_append_with_ttl_1", &p, runs, 0, |i| Command::FeatureAppendWithTtl {
        key: num(i),
        points: vec![tail(base + i as u64)],
        ttl_ms: 3_600_000,
    });
    for (name, policy) in [
        ("upsert", FeatureWritePolicy::Upsert),
        ("insert_if_absent", FeatureWritePolicy::InsertIfAbsent),
        // `Block` is refused at admission ("Invalid write policy"), so it has no cost to time.
    ] {
        let base = fresh.take(runs as u64 + 2);
        case(&e, &format!("fw_policy_{name}_new"), &p, runs, 0, |i| Command::FeatureAppendWithPolicy {
            key: num(i),
            points: vec![tail(base + i as u64)],
            policy,
            retry_token: None,
        });
    }
    case(&e, "fw_policy_replace_existing", &p, runs, 0, |i| {
        let a = at(i, 15);
        Command::FeatureAppendWithPolicy { key: num(i), points: vec![FeaturePoint { timestamp_ms: ts(a), value: num_value(a ^ 0x5) }], policy: FeatureWritePolicy::ReplaceExisting, retry_token: None }
    });
    for w in [64u64, 256] {
        let base = fresh.take((wide as u64 + 2) * w);
        case(&e, "fw_append_many", &format!("{p} width={w}"), wide, 0, |i| Command::FeatureAppend {
            key: num(i),
            points: (0..w).map(|j| tail(base + i as u64 * w + j)).collect(),
        });
    }
    // A tenth of the series, in the middle, rewritten.
    let slice = (points / 10).max(1);
    case(&e, "fw_replace_tenth", &p, wide.min(20), 0, |i| {
        let a = points / 2;
        Command::FeatureReplace {
            key: num(i),
            start_ms: ts(a),
            end_ms: ts(a + slice) - 1,
            points: (0..slice).map(|j| FeaturePoint { timestamp_ms: ts(a + j), value: num_value(a + j + i as u64) }).collect(),
        }
    });
    // A series at the limit still answers a full read with the limit, not more.
    let r = exec(&e, Command::FeatureQuery { key: num(0), start_ms: 0, end_ms: u64::MAX, count: None });
    assert!(r.status.ok && items(&r) <= SERIES_LIMIT, "a series holds more than the limit: {}", items(&r));
    // Delete is last, one distinct series per call.
    let dels = wide.min(keys.saturating_sub(2));
    case(&e, "fw_delete", &p, dels, 0, |i| Command::FeatureDelete { key: num_key(i) });
}

fn feature_reader(keys: usize, points: u64, i: usize) -> Command {
    let key = num_key(i % keys);
    // A series at its size limit loses its oldest points to the writers beside the readers, so a
    // window near the start would come back empty: its readers look only at the newer half.
    let floor = if points as usize >= SERIES_LIMIT { points / 2 } else { 50 };
    let a = mix(i as u64) % (points - 200 - floor) + floor;
    match i % 3 {
        0 => Command::FeatureQuery { key, start_ms: ts(a), end_ms: ts(a + 100) - 1, count: None },
        1 => Command::FeatureAggQuery { key, start_ms: ts(a), end_ms: ts(a + 100) - 1, aggregator: "sum".to_string(), count: None },
        _ => Command::FeatureReduceQuery {
            key,
            start_ms: ts(a),
            end_ms: ts(a + 100) - 1,
            reducer: FeatureReducer::Mean,
            rounding: FeatureRounding::Nearest,
            scale: 1_000,
            count: None,
        },
    }
}

/// Many concurrent readers beside steady writers, on feature series. Each writer owns the series whose
/// index is its own modulo the writer count, so every series sees its appends in order.
fn feature_conc_phase(dir: &std::path::Path) {
    let t = Tier::from_env();
    let (keys, points) = (t.keys, t.points as u64);
    let readers = env_list("WRX_READERS", &[1, 16, 64]);
    let writers = env_usize("WRX_WRITERS", 2);
    let secs = env_usize("WRX_SECS", 5) as u64;
    let rounds = env_usize("WRX_ROUNDS", 2);
    let engine = open(dir);
    seed(&engine, "num", t.keys, t.points, dir);
    let mut epoch = 0u64;
    for round in 0..rounds {
        let mut order = readers.clone();
        if round % 2 == 1 {
            order.reverse();
        }
        for r in order {
            epoch += 1;
            let base = points + 1 + epoch * 1_000_000;
            let stop = AtomicBool::new(false);
            let probe = Probe::start();
            let (read_us, write_us) = std::thread::scope(|scope| {
                let mut read_handles = Vec::new();
                for th in 0..r {
                    let (engine, stop) = (&engine, &stop);
                    read_handles.push(scope.spawn(move || {
                        let mut us = Vec::new();
                        let mut i = th * 7919;
                        while !stop.load(Ordering::Relaxed) {
                            let command = feature_reader(keys, points, i);
                            let started = Instant::now();
                            let response = exec(engine, command);
                            us.push(started.elapsed().as_nanos() as f64 / 1_000.0);
                            assert!(response.status.ok && items(&response) > 0, "feature reader: {:?} {:?}", response.status, response.response);
                            i += 1;
                        }
                        us
                    }));
                }
                let mut write_handles = Vec::new();
                for th in 0..writers {
                    let (engine, stop) = (&engine, &stop);
                    write_handles.push(scope.spawn(move || {
                        let mut us = Vec::new();
                        let mut i = 0usize;
                        while !stop.load(Ordering::Relaxed) {
                            let key = num_key((i * writers + th) % keys);
                            let n = base + i as u64;
                            let command = Command::FeatureAppend { key, points: vec![FeaturePoint { timestamp_ms: ts(n), value: num_value(n) }] };
                            let started = Instant::now();
                            let response = exec(engine, command);
                            us.push(started.elapsed().as_nanos() as f64 / 1_000.0);
                            assert!(response.status.ok, "feature writer: {:?}", response.status);
                            i += 1;
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        us
                    }));
                }
                std::thread::sleep(Duration::from_secs(secs));
                stop.store(true, Ordering::Relaxed);
                let reads: Vec<f64> = read_handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
                let writes: Vec<f64> = write_handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
                (reads, writes)
            });
            let params = format!("readers={r} writers={writers} keys={keys} points={points}");
            report(&format!("conc_feature_reads_r{round}"), &params, read_us, &probe);
            report(&format!("conc_feature_writes_r{round}"), &params, write_us, &probe);
        }
    }
}

// ---------------------------------------------------------------------------------------------------
// TEMPORAL AGGREGATE
// ---------------------------------------------------------------------------------------------------

/// A bucket is one second wide; the first bucket starts at `B0`.
const WIDTH: u64 = 1_000;
const B0: u64 = 2_000_000_000;

fn dims(n: usize, k: usize) -> Vec<(String, String)> {
    (0..n).map(|d| (format!("d{d}"), format!("v{}", (k + d) % 8))).collect()
}

fn incr(key: String, d: &[(String, String)], bucket: u64, value: i64, op: TemporalAggregateOp) -> Command {
    Command::TemporalAggregateIncr {
        key,
        metric: "m".to_string(),
        dimensions: d.to_vec(),
        timestamp_ms: B0 + bucket * WIDTH + 7,
        bucket_width_ms: WIDTH,
        value,
        op,
        ttl_ms: None,
    }
}

fn tquery(key: String, d: &[(String, String)], from: u64, buckets: u64, op: TemporalAggregateOp) -> Command {
    Command::TemporalAggregateQuery {
        key,
        metric: "m".to_string(),
        dimensions: d.to_vec(),
        bucket_width_ms: WIDTH,
        start_ms: B0 + from * WIDTH,
        end_ms: B0 + (from + buckets) * WIDTH,
        op,
    }
}

fn tkey(k: usize) -> String {
    format!("tagg:{k:05}")
}

fn tagg_phase(dir: &std::path::Path) {
    use TemporalAggregateOp as Op;
    let t = Tier::from_env();
    let e = open(dir);
    let (keys, points, runs, wide) = (t.keys, t.points as u64, t.runs, t.wide);
    let p = t.params();

    // Seed: `points` buckets in each series, one write per bucket. The first series prints the cost of
    // a thousand writes each time it passes a power of two.
    let (dir0, started) = (tree_bytes(dir), Instant::now());
    for k in 0..keys {
        let d = dims(2, k);
        let mut chunk_start = Instant::now();
        for b in 0..points {
            let r = exec(&e, incr(tkey(k), &d, b, 1 + (mix(b ^ k as u64) % 100) as i64, Op::Sum));
            assert!(r.status.ok, "seeding {}: {:?}", tkey(k), r.status);
            if k == 0 && b >= 1024 && b.is_power_of_two() {
                // The write that opens a power-of-two chunk is timed alone, then the clock restarts.
                let once = Instant::now();
                let r = exec(&e, incr(tkey(k), &d, b, 1, Op::Sum));
                assert!(r.status.ok);
                eprintln!(
                    "SCALE growth_tagg               buckets_before={b:<8} one_write_us={:>10.1} chunk_us_per_write={:.1}",
                    once.elapsed().as_nanos() as f64 / 1_000.0,
                    chunk_start.elapsed().as_nanos() as f64 / 1_000.0 / b as f64
                );
                chunk_start = Instant::now();
            }
        }
    }
    eprintln!(
        "SCALE seed_tagg                 keys={keys} buckets={points} seed={:.1}s dir={:.1}MB ({:.0} B/bucket)",
        started.elapsed().as_secs_f64(),
        (tree_bytes(dir) - dir0) as f64 / 1e6,
        (tree_bytes(dir) - dir0) as f64 / (keys as u64 * points) as f64
    );

    let key = |i: usize| tkey(i % keys);
    let dm = |i: usize| dims(2, i % keys);
    let at = |i: usize, salt: u64| mix(i as u64 ^ salt) % (points - 1_100) + 50;

    differs(
        &e,
        "tagg_query",
        tquery(key(0), &dm(0), 10, 100, Op::Sum),
        tquery(key(0), &dm(0), points + 10, 100, Op::Sum),
    );
    // A window one bucket over the scan limit says so.
    let over = exec(&e, tquery(key(0), &dm(0), 10, 1_001, Op::Sum));
    assert!(
        matches!(over.response, CommandResponse::TemporalAggregate { truncated: true, has_value: true, .. }),
        "a 1,001-bucket window was not reported truncated: {:?}",
        over.response
    );
    let within = exec(&e, tquery(key(0), &dm(0), 10, 1_000, Op::Sum));
    assert!(
        matches!(within.response, CommandResponse::TemporalAggregate { truncated: false, has_value: true, .. }),
        "a 1,000-bucket window was reported truncated: {:?}",
        within.response
    );

    // READS: the window width is the thing that should matter, up to the scan limit.
    for w in [1u64, 10, 100, 1_000, 1_001] {
        let cap = if w == 1_001 { " (over limit, truncated)" } else { "" };
        case(&e, "tagg_query_sum", &format!("{p} window={w}{cap}"), runs, 1, |i| tquery(key(i), &dm(i), at(i, 21), w, Op::Sum));
    }
    for (name, op) in [("count", Op::Count), ("min", Op::Min), ("max", Op::Max)] {
        case(&e, &format!("tagg_query_{name}"), &format!("{p} window=1000"), runs, 1, |i| tquery(key(i), &dm(i), at(i, 22), 1_000, op));
    }

    // WRITES. Every series holds `points` buckets: a bucket at `points + n` is new, one below is not.
    for (name, op) in [("count", Op::Count), ("sum", Op::Sum), ("min", Op::Min), ("max", Op::Max)] {
        case(&e, &format!("tagg_incr_{name}_new"), &p, runs, 1, |i| incr(key(i), &dm(i), points + 10 + i as u64, 5, op));
    }
    for (name, op) in [("sum", Op::Sum), ("max", Op::Max)] {
        case(&e, &format!("tagg_incr_{name}_existing"), &p, runs, 1, |i| incr(key(i), &dm(i), at(i, 23), 5, op));
    }

    // The number of dimensions in the series name: 0, 2 and 8, over a series of 1,000 buckets each.
    for n in [0usize, 2, 8] {
        let d = dims(n, 0);
        let k = format!("taggd{n}");
        for b in 0..1_000u64 {
            let r = exec(&e, incr(k.clone(), &d, b, 1, Op::Sum));
            assert!(r.status.ok);
        }
        let params = format!("dims={n} buckets=1000");
        case(&e, "tagg_incr_sum_existing", &params, runs, 1, |i| incr(k.clone(), &d, mix(i as u64) % 1_000, 1, Op::Sum));
        case(&e, "tagg_query_sum_100", &params, runs, 1, |i| tquery(k.clone(), &d, mix(i as u64) % 800, 100, Op::Sum));
    }
    let _ = wide;
}

#[test]
#[ignore]
fn feature_and_temporal_aggregate_scale_measurement() {
    let phases = std::env::var("WRX_PHASES").unwrap_or_else(|_| "feature".to_string());
    let root = std::env::var("WRX_DIR").unwrap_or_else(|_| "/tmp".to_string());
    for phase in phases.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        // A data directory per phase, removed when the phase ends.
        let dir = tempfile::tempdir_in(&root).unwrap();
        eprintln!("SCALE ---- phase {phase} (rss {:.0}MB)", rss_mb());
        match phase {
            "feature" => feature_phase(dir.path()),
            "fconc" => feature_conc_phase(dir.path()),
            "tagg" => tagg_phase(dir.path()),
            other => panic!("unknown phase {other}"),
        }
    }
}
