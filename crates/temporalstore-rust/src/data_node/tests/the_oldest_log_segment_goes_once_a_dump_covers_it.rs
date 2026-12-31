// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A LOG SEGMENT THAT A DUMP COVERS MUST BE UNLINKED, EVEN WHEN IT HOLDS VALUES NOBODY REWROTE.
//!
//! With the value kept only in its log record, a key written once and never again holds a
//! registration in the oldest segment, and the lowest registration is the log's retention floor.
//! The loop copied only a fixed count of those values out per dumping round (the bucket cap,
//! 200 by default), so a shard with more untouched keys than that never moved its floor off the
//! first segment: measured on a 100k-key server, 455 MB of log behind a segment from the run's first
//! minute, 75 minutes later.
//!
//! The dump establishes coverage. Page collection relocates the live values,
//! a later dump captures the new addresses, and only then may the log advance.
//! Drive the scheduler so both stages run, including the page cursor.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 600;
// Keep routing dense enough for a bounded dump to cover multiple keys per bucket.
const LAST_BUCKET: u32 = 63;
const CAP: usize = 8;
const CHURN: usize = 3;
const ROUNDS: usize = 20;
// Small enough that the fill alone seals several segments.
const SEGMENT_BYTES: u64 = 8 * 1024;

fn key_at(item: usize) -> String {
    format!("segkey-{item:05}")
}

fn value_for(item: usize, generation: usize) -> Vec<u8> {
    format!("value-{item:05}-g{generation}-{}", "x".repeat(96)).into_bytes()
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "seg-once".to_string(),
        shard_uri: "local://seg-once/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

/// The sealed segments of shard 1, oldest first: `shard-1.wal.<number>.bin`.
fn sealed_segments(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<(u64, String)> = std::fs::read_dir(dir.join("indexes").join("wals"))
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                .filter_map(|name| {
                    let middle = name.strip_prefix("shard-1.wal.")?.strip_suffix(".bin")?;
                    let number = middle.parse::<u64>().ok()?;
                    Some((number, name))
                })
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names.into_iter().map(|(_, name)| name).collect()
}

fn missing(engine: &TemporalEngine, latest: &[usize]) -> Vec<usize> {
    engine.cache().invalidate_shard(1).unwrap();
    (0..KEYS)
        .filter(|item| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key_at(*item) },
            });
            !matches!(&response.response,
                CommandResponse::Bytes { value: Some(bytes) } if *bytes == value_for(*item, latest[*item]))
        })
        .collect()
}

#[test]
fn a_segment_of_untouched_values_is_unlinked_once_a_dump_covers_it() {
    let _on = crate::engine::value_once_in_test(true);
    crate::wal::set_wal_segment_bytes_for_test(Some(SEGMENT_BYTES));
    let dir = tempfile::tempdir().unwrap();
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        open(dir.path()),
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let write = |from: usize, to: usize, generation: usize| {
        for item in from..to {
            let response = runtime.inner.engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: key_at(item), value: value_for(item, generation) },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
    };
    let period = std::time::Duration::from_millis(30);
    let mut state = crate::data_node::round_budget::ShardRoundState::new(
        std::time::Instant::now(), period,
    );
    let options = StorageManagerOptions {
        min_undumped_wal_bytes: 1,
        min_undumped_wal_records: 1,
        enable_block_gc: true,
        enable_block_compaction: true,
        compaction_space_utility_threshold_basis_points: 10_000,
        max_dump_buckets_per_round: CAP,
        ..StorageManagerOptions::default()
    };
    write(0, KEYS, 0);
    let mut latest = vec![0usize; KEYS];
    // NON-VACUITY: the values really are log-resident, and the fill really sealed segments.
    assert!(runtime.inner.engine.synthetic_address_count_for_test(1) > 0, "values are not log-resident");
    let first = sealed_segments(dir.path());
    assert!(first.len() >= 2, "the fill sealed {} segments; the fixture needs several", first.len());
    let oldest = first[0].clone();
    // Complete the initial generation before the capped rounds start adding work.
    let initial = runtime.run_wal_reclaim_slot_for_test(1, &StorageManagerOptions {
        enable_wal_reclaim: true, max_dump_buckets_per_round: 0,
        min_undumped_wal_records: 0, min_undumped_wal_bytes: 0, ..Default::default()
    });
    assert!(initial.status.ok && initial.wal_reclaim_round.dumped, "{initial:?}");
    assert_eq!(initial.wal_reclaim_round.moved_blocks, 0);
    assert!(sealed_segments(dir.path()).contains(&oldest));

    for round in 1..=ROUNDS {
        write(0, CHURN, round);
        for item in 0..CHURN {
            latest[item] = round;
        }
        let reports = runtime.run_storage_manager_tick(1, &options, &mut state, period);
        for (_, report) in reports {
            assert!(report.status.ok, "{:?}", report.status);
        }
        runtime.inner.engine.flush_shard_index(1);
        println!(
            "round {round}: resident {} floor {:?} dump {:?} segments {}",
            runtime.inner.engine.wal_resident_block_count(1),
            runtime.inner.engine.write_ahead_log_store().block_retention_floor(1),
            runtime.inner.engine.storage_dump_wal_sequence(1),
            sealed_segments(dir.path()).len(),
        );
    }
    // Most values were never overwritten and exceed the aggregate bucket budget.
    assert!(KEYS - CHURN > ROUNDS * CAP);
    let after = sealed_segments(dir.path());
    assert!(
        !after.contains(&oldest),
        "the oldest segment {oldest} is still on disk after {ROUNDS} dumping rounds; {} sealed segments remain, \
         resident values {}, retention floor {:?}, newest dump at {:?}",
        after.len(),
        runtime.inner.engine.wal_resident_block_count(1),
        runtime.inner.engine.write_ahead_log_store().block_retention_floor(1),
        runtime.inner.engine.storage_dump_wal_sequence(1),
    );
    let gone = missing(&runtime.inner.engine, &latest);
    assert!(gone.is_empty(), "{} keys wrong or missing while running, first {:?}", gone.len(), &gone[..gone.len().min(5)]);
    drop(runtime);
    crate::wal::set_wal_segment_bytes_for_test(None);

    let reopened = open(dir.path());
    let gone = missing(&reopened, &latest);
    assert!(gone.is_empty(), "{} keys wrong or missing after the restart, first {:?}", gone.len(), &gone[..gone.len().min(5)]);
}
