// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHAT ONE HEAP TRIM COSTS A WRITER RUNNING BESIDE IT.
//!
//! `malloc_trim` walks the allocator's free lists and takes each arena's lock as it goes, so a
//! writer that allocates while a trim runs can wait for it, whichever thread runs the trim. This
//! seeds `TRIM_PAUSE_KEYS` keys (default 300,000), reads them all so the cache holds them, drops
//! the shard's cache to free that heap, and then runs one trim while a writer thread sets keys in a
//! loop and times every set. It prints the trim's own duration, the slowest set that overlapped
//! the trim, and the writer's p50/p99/max over a quiet second before it, so the trim's
//! writer-visible pause can be read against the writer's ordinary tail.
//!
//! Timed, so ignored by default; run it alone, with `--ignored --nocapture`.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;

fn set(engine: &TemporalEngine, index: usize, fill: u8) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: format!("trim-{index:07}"), value: vec![fill; 96] },
    });
    assert!(response.status.ok, "write {index}: {:?}", response.status);
}

#[test]
#[ignore = "timed; seeds TRIM_PAUSE_KEYS keys (default 300,000)"]
fn what_a_heap_trim_costs_a_writer() {
    let keys: usize = std::env::var("TRIM_PAUSE_KEYS").ok().and_then(|v| v.parse().ok()).unwrap_or(300_000);
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = std::sync::Arc::new(TemporalEngine::with_local_dirs(
        512 * 1024 * 1024,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    ));
    engine.load_shard(SHARD);
    for index in 0..keys {
        set(&engine, index, b'v');
    }
    for index in 0..keys {
        let _ = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: format!("trim-{index:07}") },
        });
    }
    let cached = engine.cache().stats().memory_bytes;
    engine.cache().invalidate_shard(SHARD).expect("drop the shard's cache");
    let freed = cached.saturating_sub(engine.cache().stats().memory_bytes);

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let engine = engine.clone();
        let stop = stop.clone();
        std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let mut samples: Vec<(u128, u128)> = Vec::new(); // (start offset us, latency us)
            let mut index = 0usize;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let at = std::time::Instant::now();
                set(&engine, index % keys.max(1), b'w');
                samples.push((at.duration_since(started).as_micros(), at.elapsed().as_micros()));
                index += 1;
            }
            (started, samples)
        })
    };
    std::thread::sleep(std::time::Duration::from_secs(1));
    let trim_from = std::time::Instant::now();
    let released = crate::memory_trim::release_free_heap_to_os();
    let trim_us = trim_from.elapsed().as_micros();
    std::thread::sleep(std::time::Duration::from_secs(1));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (writer_started, samples) = writer.join().expect("writer");

    let trim_start = trim_from.duration_since(writer_started).as_micros();
    let trim_end = trim_start + trim_us;
    let overlapping_max = samples
        .iter()
        .filter(|(at, latency)| *at < trim_end && at + latency > trim_start)
        .map(|(_, latency)| *latency)
        .max()
        .unwrap_or(0);
    let mut quiet: Vec<u128> = samples
        .iter()
        .filter(|(at, latency)| at + latency <= trim_start)
        .map(|(_, latency)| *latency)
        .collect();
    quiet.sort_unstable();
    let pick = |fraction: f64| quiet.get(((quiet.len().saturating_sub(1)) as f64 * fraction) as usize).copied().unwrap_or(0);
    println!(
        "TRIM_PAUSE keys={keys} freed_cache_bytes={freed} released={released} trim_us={trim_us} \
         writer_max_overlapping_us={overlapping_max} quiet_p50_us={} quiet_p99_us={} quiet_max_us={} sets={}",
        pick(0.5), pick(0.99), quiet.last().copied().unwrap_or(0), samples.len(),
    );
}
