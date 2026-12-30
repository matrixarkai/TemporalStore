// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! MEASUREMENT APPARATUS: per-operation latency over object sizes, and write and read
//! throughput at 1, 4 and 16 threads, for string, hash and feature commands. Release build.
//!
//!   cargo test --release --lib latency_table_by_size -- --ignored --nocapture --test-threads=1
//!   cargo test --release --lib throughput_table_by_thread_count -- --ignored --nocapture --test-threads=1
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::FeaturePoint;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const BASE: u64 = 1_787_270_070_000;

fn engine_on(dir: &std::path::Path, bound: usize) -> Arc<TemporalEngine> {
    let engine = Arc::new(TemporalEngine::with_local_dirs(
        256 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    ));
    engine.load_shard(1);
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config {
                    version: 2,
                    feature_max_size: bound,
                    ..Default::default()
                },
            })
            .ok
    );
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> bool {
    engine.execute(ExecuteRequest { shard_id: 1, command }).status.ok
}

fn pt(i: u64) -> FeaturePoint {
    FeaturePoint { timestamp_ms: BASE + i * 1000, value: format!("{}", 1000 + i).into_bytes() }
}

fn latency(engine: &TemporalEngine, name: &str, param: &str, ops: Vec<Command>) {
    let mut times = Vec::with_capacity(ops.len());
    let mut ok = 0usize;
    for command in ops {
        let started = Instant::now();
        if run(engine, command) {
            ok += 1;
        }
        times.push(started.elapsed().as_nanos() as f64 / 1000.0);
    }
    let n = times.len();
    times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "LAT|{name}|{param}|p50us={:.1}|p99us={:.1}|maxus={:.1}|ok={ok}/{n}",
        times[n / 2],
        times[(n * 99 / 100).min(n - 1)],
        times[n - 1]
    );
}

#[test]
#[ignore = "measurement: run with --release --ignored --nocapture"]
fn latency_table_by_size() {
    let n = 200usize;
    // STRING by value size
    for size in [64usize, 4096, 65536, 1 << 20] {
        let dir = tempfile::tempdir().unwrap();
        let e = engine_on(dir.path(), 100_000);
        let v = vec![b'v'; size];
        for i in 0..n {
            run(&e, Command::StringSet { key: format!("s{i}"), value: v.clone() });
            run(&e, Command::StringGet { key: format!("s{i}") });
        }
        let p = format!("size={size}");
        latency(&e, "string_set", &p, (0..n).map(|i| Command::StringSet { key: format!("s{i}"), value: v.clone() }).collect());
        latency(&e, "string_get", &p, (0..n).map(|i| Command::StringGet { key: format!("s{i}") }).collect());
        latency(&e, "string_strlen", &p, (0..n).map(|i| Command::StringLen { key: format!("s{i}") }).collect());
        latency(&e, "string_getrange16", &p, (0..n).map(|i| Command::StringGetRange { key: format!("s{i}"), start: 0, end: 15 }).collect());
    }
    // HASH by field count
    for fields in [100usize, 1000, 4000] {
        let dir = tempfile::tempdir().unwrap();
        let e = engine_on(dir.path(), 100_000);
        let v = vec![b'v'; 64];
        for f in 0..fields {
            run(&e, Command::HashSet { key: "h".into(), field: format!("f{f:06}"), value: v.clone() });
        }
        let p = format!("fields={fields}");
        latency(&e, "hash_get", &p, (0..n).map(|i| Command::HashGet { key: "h".into(), field: format!("f{:06}", i % fields) }).collect());
        latency(&e, "hash_set_over", &p, (0..n).map(|i| Command::HashSet { key: "h".into(), field: format!("f{:06}", i % fields), value: v.clone() }).collect());
        latency(&e, "hash_set_new", &p, (0..n).map(|i| Command::HashSet { key: "h".into(), field: format!("n{i:06}"), value: v.clone() }).collect());
        latency(&e, "hash_len", &p, (0..n).map(|_| Command::HashLen { key: "h".into() }).collect());
        latency(&e, "hash_getall", &p, (0..20).map(|_| Command::HashGetAll { key: "h".into() }).collect());
    }
    // FEATURE by series length (below the cap, and at it)
    for len in [100usize, 1000, 4000] {
        for at_cap in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let e = engine_on(dir.path(), if at_cap { len } else { 100_000 });
            for i in 0..len as u64 {
                run(&e, Command::FeatureAppend { key: "s".into(), points: vec![pt(i)] });
            }
            let p = format!("len={len} at_cap={at_cap}");
            latency(&e, "feature_append", &p, (0..100u64).map(|j| Command::FeatureAppend { key: "s".into(), points: vec![pt(len as u64 + j)] }).collect());
            if !at_cap {
                latency(&e, "feature_query10", &p, (0..100usize).map(|j| Command::FeatureQuery { key: "s".into(), start_ms: BASE + ((len / 2 + j) as u64) * 1000, end_ms: BASE + ((len / 2 + j + 9) as u64) * 1000, count: None }).collect());
                latency(&e, "feature_query_all", &p, (0..20usize).map(|j| Command::FeatureQuery { key: "s".into(), start_ms: 0, end_ms: u64::MAX, count: Some(len + 1 + j) }).collect());
            }
        }
    }
}

fn throughput(name: &str, threads: usize, make: impl Fn(&TemporalEngine, usize, u64) -> bool + Send + Sync + 'static, engine: Arc<TemporalEngine>) {
    let stop = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicU64::new(0));
    let make = Arc::new(make);
    let mut handles = Vec::new();
    for t in 0..threads {
        let (e, stop, count, make) = (engine.clone(), stop.clone(), count.clone(), make.clone());
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if make(&e, t, i) {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                i += 1;
            }
        }));
    }
    let started = Instant::now();
    std::thread::sleep(Duration::from_millis(2500));
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }
    let secs = started.elapsed().as_secs_f64();
    println!("QPS|{name}|threads={threads}|qps={:.0}", count.load(Ordering::Relaxed) as f64 / secs);
}

#[test]
#[ignore = "measurement: run with --release --ignored --nocapture"]
fn throughput_table_by_thread_count() {
    for threads in [1usize, 4, 16] {
        let dir = tempfile::tempdir().unwrap();
        let e = engine_on(dir.path(), 100_000);
        let v = vec![b'v'; 256];
        for t in 0..threads {
            for k in 0..64 {
                run(&e, Command::StringSet { key: format!("s{t}-{k}"), value: v.clone() });
                run(&e, Command::HashSet { key: format!("h{t}"), field: format!("f{k}"), value: v.clone() });
            }
            run(&e, Command::FeatureAppend { key: format!("fa{t}"), points: (0..200u64).map(pt).collect() });
        }
        let v2 = v.clone();
        throughput("string_set_256B", threads, move |e, t, i| run(e, Command::StringSet { key: format!("s{t}-{}", i % 64), value: v2.clone() }), e.clone());
        throughput("string_get_256B", threads, |e, t, i| run(e, Command::StringGet { key: format!("s{t}-{}", i % 64) }), e.clone());
        let v3 = v.clone();
        throughput("hash_set_256B", threads, move |e, t, i| run(e, Command::HashSet { key: format!("h{t}"), field: format!("f{}", i % 64), value: v3.clone() }), e.clone());
        throughput("hash_get", threads, |e, t, i| run(e, Command::HashGet { key: format!("h{t}"), field: format!("f{}", i % 64) }), e.clone());
        throughput("feature_append", threads, |e, t, i| run(e, Command::FeatureAppend { key: format!("fa{t}"), points: vec![pt(1000 + i)] }), e.clone());
        throughput("feature_query10", threads, |e, t, i| run(e, Command::FeatureQuery { key: format!("fa{t}"), start_ms: BASE + (i % 100) * 1000, end_ms: BASE + (i % 100 + 9) * 1000, count: None }), e.clone());
    }
}

// ------------------------------------------------------------------------------------------
// Default-path scale guard: corpus size x thread count, with latency alongside throughput.
// ------------------------------------------------------------------------------------------

/// Runs `make(engine, thread, iteration)` on `threads` threads for `seconds`, on the one engine.
/// Each thread keeps its own latency samples (no cross-thread lock on the hot path); the samples
/// are pooled only after every thread has stopped, so the pool never serializes the run itself.
/// Returns (QPS, pooled per-op microseconds, oks/total).
fn throughput_with_latency(
    threads: usize,
    seconds: f64,
    make: impl Fn(&TemporalEngine, usize, u64) -> bool + Send + Sync + 'static,
    engine: Arc<TemporalEngine>,
) -> (f64, Vec<f64>, (u64, u64)) {
    let stop = Arc::new(AtomicBool::new(false));
    let make = Arc::new(make);
    let mut handles = Vec::new();
    for t in 0..threads {
        let (e, stop, make) = (engine.clone(), stop.clone(), make.clone());
        handles.push(std::thread::spawn(move || {
            let mut i = 0u64;
            let mut times = Vec::new();
            let mut ok = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let started = Instant::now();
                if make(&e, t, i) {
                    ok += 1;
                }
                times.push(started.elapsed().as_nanos() as f64 / 1000.0);
                i += 1;
            }
            (times, ok)
        }));
    }
    let started = Instant::now();
    std::thread::sleep(Duration::from_secs_f64(seconds));
    stop.store(true, Ordering::Relaxed);
    let mut pooled = Vec::new();
    let mut ok_total = 0u64;
    for h in handles {
        let (times, ok) = h.join().unwrap();
        ok_total += ok;
        pooled.extend(times);
    }
    let total = pooled.len() as u64;
    let secs = started.elapsed().as_secs_f64();
    (total as f64 / secs, pooled, (ok_total, total))
}

fn latency_and_throughput_row(name: &str, params: &str, threads: usize, qps: f64, mut times: Vec<f64>, ok: (u64, u64)) {
    times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = times.len().max(1);
    println!(
        "LATQPS|{name}|{params}|threads={threads}|qps={:.0}|p50us={:.1}|p99us={:.1}|maxus={:.1}|ok={}/{}",
        qps,
        times[times.len() / 2],
        times[(times.len() * 99 / 100).min(times.len().saturating_sub(1))],
        times[times.len() - 1],
        ok.0,
        ok.1.max(n as u64),
    );
}

/// THE DEFAULT-PATH SCALE GUARD TABLE: a plain String write and read, at a corpus of `corpus`
/// keys and at 100x that corpus, each at 1, 4 and 16 threads -- p50/p99/max latency alongside
/// throughput, so growth from one corpus size to a hundred times it is visible at every thread
/// count in the same table rather than inferred from two separate runs.
///
///   cargo test --release --lib latency_and_throughput_table_by_corpus_and_thread_count \
///     -- --ignored --nocapture --test-threads=1
#[test]
#[ignore = "measurement: run with --release --ignored --nocapture"]
fn latency_and_throughput_table_by_corpus_and_thread_count() {
    const SECONDS: f64 = 2.0;
    for corpus in [1_000usize, 100_000] {
        for threads in [1usize, 4, 16] {
            let dir = tempfile::tempdir().unwrap();
            let e = engine_on(dir.path(), corpus + 1_000);
            let v = vec![b'v'; 256];
            // `corpus` pre-existing keys, spread evenly across the threads that will touch them,
            // so a larger corpus means a larger working set per thread, not just a longer list.
            for k in 0..corpus as u64 {
                run(&e, Command::StringSet { key: format!("k{k}"), value: v.clone() });
            }
            let v2 = v.clone();
            let corpus_u = corpus as u64;
            let (qps, times, ok) = throughput_with_latency(
                threads,
                SECONDS,
                move |e, t, i| run(e, Command::StringSet { key: format!("k{}", (t as u64 + i * threads as u64) % corpus_u), value: v2.clone() }),
                e.clone(),
            );
            latency_and_throughput_row("string_set_256B", &format!("corpus={corpus}"), threads, qps, times, ok);
            let (qps, times, ok) = throughput_with_latency(
                threads,
                SECONDS,
                move |e, t, i| run(e, Command::StringGet { key: format!("k{}", (t as u64 + i * threads as u64) % corpus_u) }),
                e.clone(),
            );
            latency_and_throughput_row("string_get_256B", &format!("corpus={corpus}"), threads, qps, times, ok);
        }
    }
}

/// RAFT WRITE LATENCY, LOCAL DURABILITY ONLY: what one write costs on the leader of a three-node shard whose
/// write-ahead log syncs before the write is acknowledged (the default), at 1, 4 and 16 writer threads.
///
/// In process, with no network: the leader appends to its own log, syncs it and applies. That is the local
/// durability cost of a write and nothing more -- it does not include a replication round trip to a follower, so it
/// is a floor for a replicated write, not a prediction of one.
///
/// One measured run on a shared box, 4,000 writes of 128 bytes per cell, two rounds interleaved, other sessions'
/// build and test load at about 100-190% CPU. Latency in microseconds:
///
/// | threads | round 1: qps / p50 / p99 / max   | round 2: qps / p50 / p99 / max   |
/// |---------|----------------------------------|----------------------------------|
/// | 1       | 212 / 2714 / 11504 / 25625       | 384 / 2468 / 4311 / 12963        |
/// | 4       | 377 / 9781 / 26690 / 105577      | 815 / 4513 / 10227 / 18898       |
/// | 16      | 936 / 5468 / 147275 / 282941     | 902 / 5575 / 150689 / 456099     |
///
/// The 16-thread row is the reliable one: both rounds agree (p99 near 150 ms, 900-940 writes a second). The 1- and
/// 4-thread rows moved about 2x between rounds with the competing load, so quote them as a range, not a number.
///
///   cargo test --release --lib raft_write_latency_by_thread_count -- --ignored --nocapture --test-threads=1
#[test]
#[ignore = "measurement: run with --release --ignored --nocapture"]
fn raft_write_latency_by_thread_count() {
    use crate::raft::{RaftCluster, RaftConfig};
    const WRITES: u64 = 4_000;
    for threads in [1u64, 4, 16] {
        let dir = tempfile::tempdir().unwrap();
        let cluster = Arc::new(
            RaftCluster::new_single_shard_with_wal(dir.path(), 1, [1, 2, 3], RaftConfig::default()).expect("cluster"),
        );
        cluster.set_local_node_id(1);
        // The first append creates the log file and syncs its directory, a one-off that is not a write's cost.
        cluster
            .propose(Command::StringSet { key: "warmup".into(), value: b"warmup".to_vec() })
            .expect("warmup propose");
        let each = WRITES / threads;
        let started = Instant::now();
        let handles: Vec<_> = (0..threads)
            .map(|thread| {
                let cluster = Arc::clone(&cluster);
                std::thread::spawn(move || {
                    let mut times = Vec::with_capacity(each as usize);
                    for index in 0..each {
                        let at = Instant::now();
                        cluster
                            .propose(Command::StringSet { key: format!("w-{thread:03}-{index:07}"), value: vec![7u8; 128] })
                            .expect("propose");
                        times.push(at.elapsed().as_secs_f64() * 1e6);
                    }
                    times
                })
            })
            .collect();
        let times: Vec<f64> = handles.into_iter().flat_map(|handle| handle.join().expect("writer")).collect();
        let seconds = started.elapsed().as_secs_f64();
        let done = times.len() as u64;
        latency_and_throughput_row(
            "raft_write_128B",
            "wal_sync=on,local_leader_no_network",
            threads as usize,
            done as f64 / seconds,
            times,
            (done, done),
        );
    }
}
