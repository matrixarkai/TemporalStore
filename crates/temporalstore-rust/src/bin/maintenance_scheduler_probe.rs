// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Run bounded scheduled maintenance, then verify the same directory in a new process.
//! Usage: maintenance_scheduler_probe <seed-run|verify|expiry-run|expiry-verify> <directory> <string|hash>
//! <keys> <rounds> <overwrite_every> <routing_end> <memory_bytes>

use std::path::PathBuf;
use std::time::{Duration, Instant};
use temporalstore_rust::control::{Config, LoadShardRequest, SetConfigRequest};
use temporalstore_rust::data_node::{DataNodeRuntime, DataNodeRuntimeOptions, StorageManagerOptions};
use temporalstore_rust::engine::TemporalEngine;
use temporalstore_rust::types::{Command, CommandResponse, ExecuteRequest};

const SHARD: u64 = 1;

#[derive(Debug)]
struct Args {
    verify: bool,
    expiry: bool,
    directory: PathBuf,
    hash: bool,
    keys: usize,
    rounds: u64,
    overwrite_every: usize,
    routing_end: u32,
    memory_bytes: usize,
}

fn arguments(args: &[String]) -> Args {
    assert_eq!(args.len(), 9, "expected phase, directory, model, keys, rounds, overwrite_every, routing_end, memory_bytes");
    assert!(matches!(args[1].as_str(), "seed-run" | "verify" | "expiry-run" | "expiry-verify"));
    assert!(matches!(args[3].as_str(), "string" | "hash"));
    let result = Args {
        verify: matches!(args[1].as_str(), "verify" | "expiry-verify"),
        expiry: matches!(args[1].as_str(), "expiry-run" | "expiry-verify"),
        directory: PathBuf::from(&args[2]),
        hash: args[3] == "hash",
        keys: args[4].parse().expect("keys must be an integer"),
        rounds: args[5].parse().expect("rounds must be an integer"),
        overwrite_every: args[6].parse().expect("overwrite_every must be an integer"),
        routing_end: args[7].parse().expect("routing_end must be an integer"),
        memory_bytes: args[8].parse().expect("memory_bytes must be an integer"),
    };
    assert!((1..=1_000_000).contains(&result.keys));
    assert!((1..=64).contains(&result.rounds));
    assert!(result.memory_bytes >= 1 << 20);
    result
}

/// One round's spend per stage, recovered without touching the hot path.
///
/// The runtime folds each round's stage spans into cumulative `total_us`/`max_us` and drops the
/// rows, so the final snapshot can report a mean and a worst case but not a median -- and the
/// figure this probe exists to be compared against is a median. The cumulative counters are
/// published with the completed-round count for top-level stages and pressure sub-phases.
/// Differencing a single observed completion recovers those samples; polling frequency alone
/// cannot establish attribution. That keeps the per-round LATENCY detail in the observer: no
/// field, no allocation and no extra clock read on the maintenance loop. Per-stage
/// ALLOCATION cannot be had this way, because nothing accumulates it, so that one is
/// sampled at the stage boundary inside the loop -- where `counted_now` compiles to a
/// literal `None` in any build without the `alloc-probe` feature.
///
/// A stage contributes a sample only in the rounds where it actually ran: `rounds_executed` is
/// the gate. Recording a zero for a skipped stage would pull its median to zero and read as a
/// stage that costs nothing, which is the opposite of what a skipped stage means.
#[derive(Default)]
struct RoundSamples {
    stage_us: std::collections::BTreeMap<String, Vec<u64>>,
    round_us: Vec<u64>,
    prev_stage: std::collections::BTreeMap<String, (u64, u64)>,
    prev_round_us_total: u64,
    prev_loops: u64,
    rounds_sampled: u64,
    rounds_coalesced: u64,
    cumulative_only_subphases: std::collections::BTreeSet<String>,
    unattributed_stage_executions: std::collections::BTreeMap<String, u64>,
}

fn completed_with_round(stage: &str) -> bool {
    !stage.contains('.') || matches!(stage,
        "pressure_snapshot.plan" | "pressure_snapshot.cache" |
        "pressure_snapshot.resident_bytes" | "pressure_snapshot.log_pressure" |
        "pressure_snapshot.queue_lock")
}

impl RoundSamples {
    /// Fold whatever has completed since the last call. Returns the round count observed.
    ///
    /// When more than one round lands between two polls the deltas cover both and cannot be
    /// split, so they are counted as coalesced and dropped rather than attributed to one round.
    /// At a 250 ms interval against a 1 ms poll this should stay zero; it is reported so a reader
    /// can see that it did, instead of trusting that it did.
    fn observe(&mut self, stats: &temporalstore_rust::data_node::DataNodeRuntimeStats) -> u64 {
        let loops = stats.storage_manager_loops;
        let advanced = loops.saturating_sub(self.prev_loops);
        if advanced == 0 {
            return loops;
        }
        let round_delta = stats
            .storage_manager_round_us_total
            .saturating_sub(self.prev_round_us_total);
        if advanced == 1 {
            self.round_us.push(round_delta);
            self.rounds_sampled += 1;
        } else {
            self.rounds_coalesced += advanced;
        }
        for (stage, timing) in &stats.storage_manager_stage_timing {
            if !completed_with_round(stage) {
                self.cumulative_only_subphases.insert(stage.clone());
                continue;
            }
            let (prev_executed, prev_total) = self
                .prev_stage
                .get(stage)
                .copied()
                .unwrap_or((0, 0));
            let executed_delta = timing.rounds_executed.saturating_sub(prev_executed);
            let us_delta = timing.total_us.saturating_sub(prev_total);
            if advanced == 1 && executed_delta == 1 {
                self.stage_us.entry(stage.clone()).or_default().push(us_delta);
            } else if executed_delta > 0 {
                *self.unattributed_stage_executions.entry(stage.clone()).or_default() += executed_delta;
            }
            self.prev_stage
                .insert(stage.clone(), (timing.rounds_executed, timing.total_us));
        }
        self.prev_round_us_total = stats.storage_manager_round_us_total;
        self.prev_loops = loops;
        loops
    }

    fn report(&self) -> serde_json::Value {
        let mut stages = serde_json::Map::new();
        for (stage, samples) in &self.stage_us {
            stages.insert(stage.clone(), distribution(samples));
        }
        serde_json::json!({
            "rounds_sampled": self.rounds_sampled,
            "rounds_coalesced": self.rounds_coalesced,
            "round": distribution(&self.round_us),
            "stage": stages,
            "cumulative_only_subphases": self.cumulative_only_subphases,
            "unattributed_stage_executions": self.unattributed_stage_executions,
            "scope": "one whole-round scheduler without concurrent tick or explicit-cycle producers",
        })
    }
}

/// Nearest-rank percentiles over the samples actually collected.
///
/// `n` is published beside every figure on purpose. This probe runs at most 64 rounds, so a p99
/// over its samples is the maximum wearing a percentile's name; p50 and p90 are the only order
/// statistics a run this short supports, and quoting a third would invite a comparison the sample
/// count cannot carry.
fn distribution(samples: &[u64]) -> serde_json::Value {
    if samples.is_empty() {
        return serde_json::json!({"n": 0});
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = |pct: f64| -> u64 {
        let position = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
        sorted[position.saturating_sub(1).min(sorted.len() - 1)]
    };
    let total: u64 = sorted.iter().sum();
    serde_json::json!({
        "n": sorted.len(),
        "p50_us": rank(50.0),
        "p90_us": rank(90.0),
        "min_us": sorted[0],
        "max_us": sorted[sorted.len() - 1],
        "mean_us": total / sorted.len() as u64,
        "total_us": total,
    })
}

fn key(index: usize) -> String {
    let mut key = format!("k{index}");
    let alphabet = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = index.wrapping_mul(2_654_435_761);
    while key.len() < 16 {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        key.push(alphabet[(state >> 16) % alphabet.len()] as char);
    }
    key
}

fn value(index: usize, overwritten: bool) -> Vec<u8> {
    let mut value = Vec::with_capacity(64);
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    while value.len() < 64 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut bits = state;
        bits = (bits ^ (bits >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        bits = (bits ^ (bits >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        bits ^= bits >> 31;
        value.extend_from_slice(&bits.to_le_bytes());
    }
    value[..8].copy_from_slice(&(index as u64).to_le_bytes());
    value[8..16].copy_from_slice(&u64::from(overwritten).to_le_bytes());
    value
}

fn overwritten(args: &Args, index: usize) -> bool {
    args.overwrite_every != 0 && index % args.overwrite_every == 0
}

fn expires_in_probe(index: usize) -> bool {
    index % 16 != 15
}

fn process_io() -> std::collections::BTreeMap<String, u64> {
    let fields = ["read_bytes", "write_bytes", "cancelled_write_bytes", "rchar", "wchar"];
    let mut result = std::collections::BTreeMap::new();
    for line in std::fs::read_to_string("/proc/self/io").expect("process I/O counters").lines() {
        let (name, value) = line.split_once(':').expect("counter pair");
        if fields.contains(&name) {
            assert!(result.insert(name.to_owned(), value.trim().parse().expect("counter integer")).is_none());
        }
    }
    assert_eq!(result.len(), fields.len());
    result
}

fn expiry_setup(phase: &str, keys: usize, elapsed_us: u128) {
    println!("EXPIRY_SETUP {}", serde_json::json!({ "phase": phase, "keys": keys, "elapsed_us": elapsed_us }));
}

fn expiry_probe(engine: &TemporalEngine, args: &Args) {
    expiry_setup("warm_start", args.keys, 0);
    let warm_started = Instant::now();
    for index in 0..args.keys {
        let command = if args.hash {
            Command::HashGet { key: key(index), field: "f".into() }
        } else { Command::StringGet { key: key(index) } };
        let result = engine.execute(ExecuteRequest { shard_id: SHARD, command });
        assert!(result.status.ok);
        assert_eq!(result.response, CommandResponse::Bytes {
            value: Some(value(index, overwritten(args, index))),
        });
    }
    expiry_setup("warm_complete", args.keys, warm_started.elapsed().as_micros());
    expiry_setup("ttl_start", args.keys, 0);
    let ttl_started = Instant::now();
    for index in (0..args.keys).filter(|&index| expires_in_probe(index)) {
        let result = engine.execute(ExecuteRequest { shard_id: SHARD,
            command: Command::CommonExpire { key: key(index), ttl_ms: 1 },
        });
        assert!(result.status.ok, "TTL {index}: {:?}", result.status);
    }
    expiry_setup("ttl_complete", args.keys, ttl_started.elapsed().as_micros());
    let ttl_barrier = Instant::now();
    engine.write_ahead_log_store().flush(SHARD).expect("flush TTL records");
    expiry_setup("ttl_durable", args.keys, ttl_barrier.elapsed().as_micros());
    std::thread::sleep(Duration::from_millis(20));
    let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions {
        worker_threads: 1, max_queue_depth: 4, max_background_queue_depth: 2,
    });
    let expected = (0..args.keys).filter(|&index| expires_in_probe(index)).count();
    for (name, hot, expected_removed) in [("zero", 0, 0), ("hot", args.keys, expected)] {
        let wal_before = engine.write_ahead_log_store().stats(SHARD);
        let io_before = process_io();
        let started = Instant::now();
        let removed = runtime.sweep_expired_records_bounded(SHARD, hot, 0);
        let elapsed_us = started.elapsed().as_micros();
        let barrier = Instant::now();
        engine.write_ahead_log_store().flush(SHARD).expect("expiry barrier");
        let barrier_us = barrier.elapsed().as_micros();
        let io_after = process_io();
        let io = io_after.iter().map(|(name, after)| {
            (name.clone(), after.checked_sub(io_before[name]).expect("monotonic counter"))
        }).collect::<std::collections::BTreeMap<_, _>>();
        let wal_after = engine.write_ahead_log_store().stats(SHARD);
        println!("EXPIRY_STAGE_COST {}", serde_json::json!({
            "stage": name, "keys": args.keys, "due": expected, "hot_limit": hot, "cold_limit": 0,
            "removed": removed, "elapsed_us": elapsed_us, "barrier_us": barrier_us, "io": io,
            "wal_write_calls": wal_after.writes.saturating_sub(wal_before.writes),
            "wal_bytes": wal_after.persistent_bytes.saturating_sub(wal_before.persistent_bytes),
        }));
        assert_eq!(removed, expected_removed, "{name} expiry work");
        if hot == 0 { assert_eq!(wal_after.writes, wal_before.writes); }
    }
    println!("EXPIRY_COMPLETE keys={} removed={expected} live={}", args.keys, args.keys - expected);
}

fn write(engine: &TemporalEngine, args: &Args, index: usize, overwrite: bool) {
    let command = if args.hash {
        Command::HashSet { key: key(index), field: "f".into(), value: value(index, overwrite) }
    } else {
        Command::StringSet { key: key(index), value: value(index, overwrite) }
    };
    let result = engine.execute(ExecuteRequest { shard_id: SHARD, command });
    assert!(result.status.ok, "write {index}: {:?}", result.status);
}

fn snapshot(engine: &TemporalEngine) -> serde_json::Value {
    let summaries = engine.bucket_storage_summaries(SHARD);
    serde_json::json!({
        "dirty_buckets": summaries.iter().filter(|row| row.dirty_object_count > 0).count(),
        "objects": summaries.iter().map(|row| row.object_count).sum::<u64>(),
        "wal": engine.write_ahead_log_store().stats(SHARD),
        "active_slabs": engine.block_store().slab_ids().expect("active slab inventory"),
        "quarantined_slabs": engine.block_store().delayed_destroy_slab_ids().expect("quarantine inventory"),
        "manifests": engine.list_bucket_dump_manifests(SHARD).len(),
    })
}

fn main() {
    let args = arguments(&std::env::args().collect::<Vec<_>>());
    if args.verify {
        assert!(args.directory.is_dir(), "verification directory is missing");
    } else {
        std::fs::create_dir_all(&args.directory).expect("create probe directory");
        assert!(std::fs::read_dir(&args.directory).unwrap().next().is_none(),
            "seed-run refuses a nonempty directory");
    }
    let open_started = Instant::now();
    let engine = TemporalEngine::with_local_dirs(
        args.memory_bytes, args.directory.join("cache"), args.directory.join("blocks"),
        args.directory.join("indexes"),
    );
    let load_started = Instant::now();
    let loaded = engine.load_shard_with(LoadShardRequest {
        shard_id: SHARD, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: args.routing_end,
        readonly: false, table_name: String::new(),
    });
    assert!(loaded.status.ok, "load failed: {:?}", loaded.status);
    let load_us = load_started.elapsed().as_micros();
    let open_load_us = open_started.elapsed().as_micros();
    if args.verify {
        engine.cache().invalidate_shard(SHARD).expect("invalidate verification cache");
        for index in 0..args.keys {
            let command = if args.hash {
                Command::HashGet { key: key(index), field: "f".into() }
            } else {
                Command::StringGet { key: key(index) }
            };
            let result = engine.execute(ExecuteRequest { shard_id: SHARD, command });
            assert!(result.status.ok, "read {index}: {:?}", result.status);
            assert_eq!(result.response,
                CommandResponse::Bytes { value: (!(args.expiry && expires_in_probe(index)))
                    .then(|| value(index, overwritten(&args, index))) },
                "restored value {index}");
        }
        println!("SCHEDULER_RESTORE {}", serde_json::json!({
            "keys": args.keys, "verified_exact": args.keys, "load_us": load_us,
            "open_load_us": open_load_us, "fresh_process": true, "cold_filesystem_cache": false,
            "expiry_expected_missing": if args.expiry {
                (0..args.keys).filter(|&index| expires_in_probe(index)).count()
            } else { 0 },
        }));
        return;
    }
    assert!(engine.set_config(SetConfigRequest {
        shard_id: SHARD, config: Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    let seed_started = Instant::now();
    if args.expiry { expiry_setup("seed_start", args.keys, 0); }
    for index in 0..args.keys {
        write(&engine, &args, index, false);
    }
    let mut overwrites = 0;
    for index in 0..args.keys {
        if overwritten(&args, index) {
            write(&engine, &args, index, true);
            overwrites += 1;
        }
    }
    engine.write_ahead_log_store().flush(SHARD).expect("flush seeded log");
    if args.expiry {
        expiry_setup("seed_complete", args.keys, seed_started.elapsed().as_micros());
        expiry_probe(&engine, &args);
        return;
    }
    let seed_us = seed_started.elapsed().as_micros();
    let before = snapshot(&engine);
    let runtime = DataNodeRuntime::new(engine.clone(), DataNodeRuntimeOptions {
        worker_threads: 1, max_queue_depth: 4, max_background_queue_depth: 2,
    });
    let initial = runtime.stats();
    assert_eq!(initial.storage_manager_loops, 0);
    let eviction_limit = std::env::var("TS_PROBE_EVICTION_LIMIT_BYTES")
        .map(|value| value.parse::<u64>().expect("eviction limit must be an integer"))
        .unwrap_or(0);
    // The gates for the heavy stages, so a run can actually reach them.
    //
    // With the shipped defaults a seeded quiet shard never runs `reclaim_wal`, `reclaim_memory`
    // or `compact_pages` at all: the first two sit behind undumped-WAL and cache-pressure
    // floors the fixture never crosses, and the third only has work on a SEALED slab, which
    // needs `TS_BLOCK_SLAB_TARGET_BYTES` and `TS_STREAM_MAX_BLOB_SIZE` both lowered because the
    // effective seal target is the MAX of the two. A measurement that silently skips four of
    // ten stages reports them as absent, which reads like "free".
    let env_u64 = |name: &str, fallback: u64| -> u64 {
        std::env::var(name)
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(fallback)
    };
    let defaults = StorageManagerOptions::default();
    let options = StorageManagerOptions {
        eviction_memory_pressure_threshold: eviction_limit,
        min_undumped_wal_records: env_u64(
            "TS_PROBE_MIN_UNDUMPED_WAL_RECORDS",
            defaults.min_undumped_wal_records,
        ),
        min_undumped_wal_bytes: env_u64(
            "TS_PROBE_MIN_UNDUMPED_WAL_BYTES",
            defaults.min_undumped_wal_bytes,
        ),
        cache_memory_bytes_pressure: env_u64(
            "TS_PROBE_CACHE_MEMORY_PRESSURE_BYTES",
            defaults.cache_memory_bytes_pressure,
        ),
        // Exposed so the cap can be A/B'd in ONE binary. Comparing two builds confounds the
        // cap with everything else that differs between the runs -- which is exactly how a
        // 378% whole-round "regression" turned out to be `reclaim_page` running in one run and
        // not the other, and nothing to do with the cap at all.
        index_gc_max_dump_buckets_per_round: env_u64(
            "TS_PROBE_INDEX_GC_MAX_DUMP_BUCKETS",
            defaults.index_gc_max_dump_buckets_per_round as u64,
        ) as usize,
        ..defaults
    };
    println!("PROBE_GATES {}", serde_json::json!({
        "min_undumped_wal_records": options.min_undumped_wal_records,
        "min_undumped_wal_bytes": options.min_undumped_wal_bytes,
        "cache_memory_bytes_pressure": options.cache_memory_bytes_pressure,
        "eviction_memory_pressure_threshold": options.eviction_memory_pressure_threshold,
        "max_dump_buckets_per_round": options.max_dump_buckets_per_round,
        "index_gc_max_dump_buckets_per_round": options.index_gc_max_dump_buckets_per_round,
        "slab_target_env": std::env::var("TS_BLOCK_SLAB_TARGET_BYTES").unwrap_or_default(),
        "stream_max_blob_env": std::env::var("TS_STREAM_MAX_BLOB_SIZE").unwrap_or_default(),
    }));
    let scheduler = runtime.start_storage_manager_scheduler_for_all_shards(
        Duration::from_millis(250), options,
    );
    let scheduled_started = Instant::now();
    let mut samples = RoundSamples::default();
    loop {
        let completed = samples.observe(&runtime.stats());
        assert!(completed <= args.rounds, "observer missed the requested round count");
        if completed == args.rounds { break; }
        assert!(scheduled_started.elapsed() < Duration::from_secs(600), "scheduler did not finish");
        std::thread::sleep(Duration::from_millis(1));
    }
    scheduler.stop();
    let stats = runtime.stats();
    assert_eq!(stats.storage_manager_loops, args.rounds, "extra round after stopping");
    assert_eq!(stats.storage_manager_failed_rounds, 0, "maintenance failed");
    assert!(!stats.storage_manager_stage_timing.is_empty());
    let after = snapshot(&engine);
    engine.write_ahead_log_store().flush(SHARD).expect("flush final log");
    engine.block_store().sync_durable().expect("sync final blocks");
    println!("SCHEDULER_COST {}", serde_json::json!({
        "keys": args.keys, "overwrites": overwrites, "rounds": args.rounds,
        "routing_end": args.routing_end, "memory_bytes": args.memory_bytes,
        "eviction_limit_bytes": eviction_limit,
        "seed_us": seed_us, "scheduler_wall_us_including_intervals": scheduled_started.elapsed().as_micros(),
        "before": before, "after": after,
        "stage_timing": stats.storage_manager_stage_timing,
        "per_round": samples.report(),
        "failed_rounds": stats.storage_manager_failed_rounds,
        "timing_scope": "aggregate execution total/max, plus per-round p50/p90/min/max/mean per stage under per_round; no per-stage work attribution",
        "active_workload": "append and optional overwrite; no TTL workload",
        "path": "all-shards scheduler, compact execution reports",
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timing(count: u64, total: u64) -> temporalstore_rust::data_node::StorageManagerStageTiming {
        temporalstore_rust::data_node::StorageManagerStageTiming {
            rounds_executed: count, total_us: total, ..Default::default()
        }
    }

    #[test]
    fn round_samples_exclude_early_cumulative_subphases() {
        let mut samples = RoundSamples::default();
        let mut stats = temporalstore_rust::data_node::DataNodeRuntimeStats::default();
        stats.storage_manager_stage_timing.insert("reclaim_page.store_gc".into(), timing(1, 500));
        samples.observe(&stats);
        stats.storage_manager_loops = 1;
        stats.storage_manager_round_us_total = 800;
        stats.storage_manager_stage_timing.insert("prepare".into(), timing(1, 10));
        stats.storage_manager_stage_timing.insert("pressure_snapshot.plan".into(), timing(1, 20));
        samples.observe(&stats);
        assert_eq!(samples.stage_us["prepare"], [10]);
        assert_eq!(samples.stage_us["pressure_snapshot.plan"], [20]);
        assert!(!samples.stage_us.contains_key("reclaim_page.store_gc"));
        assert!(samples.cumulative_only_subphases.contains("reclaim_page.store_gc"));
        assert_eq!(samples.round_us, [800]);
    }

    #[test]
    fn coalesced_rounds_are_not_invented_as_single_samples() {
        let mut samples = RoundSamples::default();
        let mut stats = temporalstore_rust::data_node::DataNodeRuntimeStats::default();
        stats.storage_manager_loops = 2;
        stats.storage_manager_round_us_total = 900;
        stats.storage_manager_stage_timing.insert("prepare".into(), timing(2, 60));
        samples.observe(&stats);
        assert!(samples.round_us.is_empty() && samples.stage_us.is_empty());
        assert_eq!(samples.rounds_coalesced, 2);
        assert_eq!(samples.unattributed_stage_executions["prepare"], 2);
        stats.storage_manager_loops = 3;
        stats.storage_manager_round_us_total = 1300;
        stats.storage_manager_stage_timing.insert("prepare".into(), timing(3, 100));
        samples.observe(&stats);
        assert_eq!(samples.stage_us["prepare"], [40]);
        assert_eq!(samples.round_us, [400]);
    }

    #[test]
    fn skipped_stages_do_not_supply_zero_latency_samples() {
        let mut samples = RoundSamples::default();
        let mut stats = temporalstore_rust::data_node::DataNodeRuntimeStats::default();
        stats.storage_manager_loops = 1;
        stats.storage_manager_stage_timing.insert("prepare".into(), timing(1, 30));
        samples.observe(&stats);
        stats.storage_manager_loops = 2;
        samples.observe(&stats);
        assert_eq!(samples.stage_us["prepare"], [30]);
        assert_eq!(samples.rounds_sampled, 2);
    }

    #[test]
    fn multiple_stage_executions_cannot_be_one_round_sample() {
        let mut samples = RoundSamples::default();
        let mut stats = temporalstore_rust::data_node::DataNodeRuntimeStats::default();
        stats.storage_manager_loops = 1;
        stats.storage_manager_stage_timing.insert("prepare".into(), timing(2, 30));
        samples.observe(&stats);
        assert!(!samples.stage_us.contains_key("prepare"));
        assert_eq!(samples.unattributed_stage_executions["prepare"], 2);
    }

    #[test]
    fn distributions_publish_sample_count_and_nearest_rank() {
        assert_eq!(distribution(&[]), serde_json::json!({"n":0}));
        let report = distribution(&[40, 10, 30, 20]);
        assert_eq!(report["n"], 4);
        assert_eq!(report["p50_us"], 20);
        assert_eq!(report["p90_us"], 40);
        assert_eq!(report["mean_us"], 25);
        assert_eq!(report["total_us"], 100);
    }

    #[test]
    fn a_probe_binary_does_not_report_an_uninstalled_library_allocator() {
        assert_eq!(temporalstore_rust::alloc_probe::counted_now(), None);
    }

    fn args() -> Vec<String> {
        ["probe", "seed-run", "unused", "string", "128", "2", "3", "1023", "1048576"]
            .into_iter().map(String::from).collect()
    }

    #[test]
    fn values_distinguish_keys_and_overwrite_generations() {
        assert_eq!(value(0, false).len(), 64);
        assert_ne!(value(0, false), value(1, false));
        assert_ne!(value(0, false), value(0, true));
        assert_eq!(value(123, true), value(123, true));
    }

    #[test]
    fn keys_are_fixed_width_and_distinct() {
        let unique = (0..10_000).map(key).collect::<std::collections::HashSet<_>>();
        assert_eq!(unique.len(), 10_000);
        assert!(unique.iter().all(|key| key.len() == 16));
    }

    #[test]
    fn overwrite_selection_includes_zero_only_when_enabled() {
        let mut configured = arguments(&args());
        assert!(overwritten(&configured, 0));
        assert!(!overwritten(&configured, 1));
        assert!(overwritten(&configured, 3));
        configured.overwrite_every = 0;
        assert!(!overwritten(&configured, 0));
    }

    #[test]
    fn expiry_phases_keep_recovery_separate_from_stage_execution() {
        let mut configured = args();
        configured[1] = "expiry-run".into();
        let run = arguments(&configured);
        assert!(run.expiry && !run.verify);
        configured[1] = "expiry-verify".into();
        let verify = arguments(&configured);
        assert!(verify.expiry && verify.verify);
    }

    #[test]
    fn expiry_population_includes_live_controls_at_both_scales() {
        for keys in [128, 100_000] {
            let due = (0..keys).filter(|&index| expires_in_probe(index)).count();
            assert_eq!(due, keys - keys / 16);
            assert!(due > 0 && due < keys);
        }
    }

    #[test]
    #[should_panic]
    fn zero_rounds_are_refused() {
        let mut configured = args();
        configured[5] = "0".into();
        arguments(&configured);
    }

    #[test]
    #[should_panic]
    fn unknown_phase_is_refused() {
        let mut configured = args();
        configured[1] = "other".into();
        arguments(&configured);
    }
}
