// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! SHARED PARTS OF THE LARGE-SCALE MEASUREMENTS: environment knobs, the other-process CPU probe, the
//! timed-case runner and the one report line every case prints.
//!
//! Every case prints
//!
//!   SCALE <case> <params> n= p50= p99= max= ops/s= other_cpu=
//!
//! `other_cpu` is the CPU the rest of the machine used while the case ran, in percent of one core
//! (the machine's busy time from `/proc/stat` minus this process's own). A case run beside another
//! heavy process says as much about the neighbour as about the code, so a comparison of two runs
//! discards a case whose `other_cpu` differs from the other's by more than a factor of two.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;
use std::sync::Arc;
use std::time::Instant;

pub(super) fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok()).unwrap_or(default)
}

pub(super) fn env_list(name: &str, default: &[usize]) -> Vec<usize> {
    match std::env::var(name) {
        Ok(v) => v.split(',').filter_map(|s| s.trim().parse().ok()).collect(),
        Err(_) => default.to_vec(),
    }
}

pub(super) fn env_names(name: &str, default: &[&str]) -> Vec<String> {
    match std::env::var(name) {
        Ok(v) => v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
        Err(_) => default.iter().map(|s| s.to_string()).collect(),
    }
}

/// A well-mixed 64-bit value of `x`: the one source of pseudo-random choices, so a run is the same
/// on every machine.
pub(super) fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// An engine over a fresh data directory, one shard loaded.
pub(super) fn open(dir: &std::path::Path) -> Arc<TemporalEngine> {
    let engine = TemporalEngine::with_local_dirs(
        256 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    Arc::new(engine)
}

pub(super) fn tree_bytes(root: &std::path::Path) -> u64 {
    fn walk(path: &std::path::Path, total: &mut u64) {
        let Ok(entries) = std::fs::read_dir(path) else { return };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                walk(&entry.path(), total);
            } else {
                *total += meta.len();
            }
        }
    }
    let mut total = 0;
    walk(root, &mut total);
    total
}

pub(super) fn rss_mb() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse::<f64>().ok()))
        })
        .map(|kb| kb / 1024.0)
        .unwrap_or(0.0)
}

/// (jiffies the whole machine was busy, jiffies this process used). The difference is what every
/// other process used.
fn cpu_now() -> (u64, u64) {
    let busy = std::fs::read_to_string("/proc/stat")
        .ok()
        .and_then(|s| s.lines().next().map(|l| l.to_string()))
        .map(|l| {
            let f: Vec<u64> = l.split_whitespace().skip(1).filter_map(|v| v.parse().ok()).collect();
            let at = |i: usize| f.get(i).copied().unwrap_or(0);
            at(0) + at(1) + at(2) + at(5) + at(6) + at(7)
        })
        .unwrap_or(0);
    let own = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            let after = s.rsplit(')').next()?.to_string();
            let f: Vec<u64> = after.split_whitespace().skip(11).take(2).filter_map(|v| v.parse().ok()).collect();
            Some(f.iter().sum::<u64>())
        })
        .unwrap_or(0);
    (busy, own)
}

pub(super) struct Probe {
    pub(super) started: Instant,
    cpu: (u64, u64),
}

impl Probe {
    pub(super) fn start() -> Probe {
        Probe { started: Instant::now(), cpu: cpu_now() }
    }

    /// The CPU the rest of the machine used while this probe ran, in percent of one core.
    pub(super) fn other_cpu_percent(&self) -> f64 {
        let now = cpu_now();
        let wall = self.started.elapsed().as_secs_f64().max(1e-9);
        let busy = now.0.saturating_sub(self.cpu.0) as f64;
        let own = now.1.saturating_sub(self.cpu.1) as f64;
        (busy - own).max(0.0) / wall
    }
}

pub(super) fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let at = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[at.min(sorted.len() - 1)]
}

pub(super) fn report(case: &str, params: &str, mut micros: Vec<f64>, probe: &Probe) {
    micros.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let wall = probe.started.elapsed().as_secs_f64().max(1e-9);
    eprintln!(
        "SCALE {case:<26} {params:<44} n={:<6} p50={:>11.1}us p99={:>11.1}us max={:>11.1}us ops/s={:>9.1} other_cpu={:>5.0}%",
        micros.len(),
        percentile(&micros, 0.5),
        percentile(&micros, 0.99),
        micros.last().copied().unwrap_or(0.0),
        micros.len() as f64 / wall,
        probe.other_cpu_percent()
    );
}

/// Runs `op` for the indexes `n` and `n + 1` untimed (so an operation that needs an index of its own
/// still gets one nothing else uses), then for `0..n` timed.
pub(super) fn timed_ops(n: usize, mut op: impl FnMut(usize)) -> (Vec<f64>, Probe) {
    op(n);
    op(n + 1);
    let probe = Probe::start();
    let micros = (0..n)
        .map(|i| {
            let started = Instant::now();
            op(i);
            started.elapsed().as_nanos() as f64 / 1_000.0
        })
        .collect();
    (micros, probe)
}
