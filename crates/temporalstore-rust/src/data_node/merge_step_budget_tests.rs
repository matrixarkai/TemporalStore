// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A TICK'S MERGES STOP AT THE STEP'S TIME AND RESUME ON THE NEXT TICK.
//!
//! After a burst of writes a scan finds many objects to merge. A step merges them in order until its
//! time has passed (always at least one), keeps the rest, and the next step merges those before it
//! scans again. The guard sets the step time to zero, so every step merges exactly one candidate:
//! the count is the cost guard, not a wall-clock reading, which a loaded box would make flaky. The
//! plant makes a step ignore its time, and the guard must then see one step merge them all.

use super::*;
use crate::data_node::round_budget::ShardRoundState;
use crate::types::{Command, CommandResponse, ExecuteRequest};
use std::time::Duration;

/// Hashes of `FIELDS` single-field blocks each: every one is a merge candidate.
const HASHES: usize = 30;
const FIELDS: usize = 12;

fn runtime_after_a_burst(dir: &std::path::Path) -> DataNodeRuntime {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: String::new(),
            })
            .status
            .ok
    );
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
            })
            .ok
    );
    for hash in 0..HASHES {
        for field in 0..FIELDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashSet {
                    key: format!("hash-{hash}"),
                    field: format!("f-{field}"),
                    value: vec![(hash * FIELDS + field) as u8; 64],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    }
    // Dumped first: until then the log holds every block and the scan leaves such an object alone.
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    engine.block_store().roll_slab_for_shard(1).unwrap();
    DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    )
}

fn compaction_on() -> StorageManagerOptions {
    StorageManagerOptions { enable_block_compaction: true, ..Default::default() }
}

/// The objects one step merged, read from the run counter around it.
fn step(runtime: &DataNodeRuntime, state: &mut ShardRoundState) -> u64 {
    let before = runtime.stats().compaction_runs;
    let report = runtime.run_compaction_step(1, &compaction_on(), state, Duration::from_secs(30));
    assert!(report.status.ok, "{:?}", report.status);
    runtime.stats().compaction_runs - before
}

fn wrong_fields(runtime: &DataNodeRuntime) -> Vec<(usize, usize)> {
    let mut wrong = Vec::new();
    for hash in 0..HASHES {
        for field in 0..FIELDS {
            let response = runtime.engine().execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashGet { key: format!("hash-{hash}"), field: format!("f-{field}") },
            });
            let expected = vec![(hash * FIELDS + field) as u8; 64];
            if !matches!((response.status.ok, response.response),
                (true, CommandResponse::Bytes { value: Some(value) }) if value == expected)
            {
                wrong.push((hash, field));
            }
        }
    }
    wrong
}

/// One step after the burst with a zero step time, and the pending candidates it left.
fn first_step(plant: bool) -> (tempfile::TempDir, DataNodeRuntime, ShardRoundState, u64, usize) {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime_after_a_burst(dir.path());
    let mut state = ShardRoundState::new(std::time::Instant::now(), Duration::from_secs(30));
    MERGE_STEP_TIME_FOR_TEST.with(|time| time.set(Some(Duration::ZERO)));
    MERGE_STEP_IGNORES_ITS_TIME_FOR_PLANT.with(|ignore| ignore.set(plant));
    let merged = step(&runtime, &mut state);
    MERGE_STEP_IGNORES_ITS_TIME_FOR_PLANT.with(|ignore| ignore.set(false));
    let pending = state.cursors.compaction.pending_merges.len();
    (dir, runtime, state, merged, pending)
}

/// THE COST GUARD: a step after a burst merges one candidate when its time is spent, keeps the rest,
/// and the next step merges from what was kept without scanning. Stepping on merges every hash, and
/// every field reads back.
#[test]
fn a_step_after_a_burst_stops_at_its_time_and_the_next_step_resumes() {
    let (_dir, runtime, mut state, merged, pending) = first_step(false);
    assert_eq!(merged, 1, "a step with no time left merged {merged} objects, not one");
    assert!(pending > 0, "CONTROL: the burst left one candidate, so nothing was kept for the next tick");
    let scan_before = state.cursors.compaction.merge_scan.clone();
    assert_eq!(step(&runtime, &mut state), 1, "the second step did not merge one kept candidate");
    assert_eq!(state.cursors.compaction.pending_merges.len(), pending - 1, "the second step did not take from what was kept");
    assert_eq!(state.cursors.compaction.merge_scan, scan_before, "the second step scanned while candidates were kept");
    let mut total = 2;
    let mut steps = 2;
    while !state.cursors.compaction.pending_merges.is_empty() {
        total += step(&runtime, &mut state);
        steps += 1;
        assert!(steps < 10 * HASHES, "the kept candidates never ran out");
    }
    MERGE_STEP_TIME_FOR_TEST.with(|time| time.set(None));
    assert_eq!(total as usize, pending + 1, "stepping merged {total} of the {} candidates found", pending + 1);
    assert_eq!(wrong_fields(&runtime), Vec::<(usize, usize)>::new(), "a field is wrong after the merges");
}

/// PLANT: the step ignores its time. One step must then merge every candidate, or the guard above
/// cannot see a step that runs past its budget.
#[test]
fn with_the_step_time_planted_away_one_step_merges_every_candidate() {
    let (_dir, _runtime, _state, merged, pending) = first_step(true);
    MERGE_STEP_TIME_FOR_TEST.with(|time| time.set(None));
    assert!(merged > 1, "the planted step merged {merged}, so the guard above proves nothing");
    assert_eq!(pending, 0, "the planted step kept {pending} candidates");
}
