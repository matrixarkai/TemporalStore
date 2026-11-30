// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY WRITTEN KEY STAYS READABLE WHILE THE INDEX STAGE RUNS ITS BUSY PATH.
//!
//! A timed run saw a handful of keys answer not-found for about two minutes inside one long
//! reclaim_index round and then read again. That stage's busy path is the lifecycle apply (plan,
//! a forced dump that first moves log-resident values into blocks and then publishes the image,
//! install roll-forward, manifest prune) followed by the bounded index-log collection. Other
//! callers use the same apply, so the question is about the apply itself.
//!
//! Readers read keys whose writes were acknowledged and check the exact value, continuously,
//! while a writer keeps other keys dirty and the busy path runs round after round. Two pause
//! points inside the dump hold the apply still for a while so the readers land inside it: before
//! the capture (after the value move) and after publication (before the dirty state is cleared).
//!
//! The planted arm proves the readers would see it: at the second pause point it points one key
//! at a sibling's address, waits, and puts it back. The readers must report that key.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Mutex;
use std::time::Duration;

const STABLE_KEYS: usize = 1_500;
const ROUNDS: usize = 6;
const PAUSE: Duration = Duration::from_millis(250);
const PLANTED: &str = "stable-000007";
const SIBLING: &str = "stable-000008";

fn stable_key(index: usize) -> String {
    format!("stable-{index:06}")
}

fn stable_value(index: usize) -> Vec<u8> {
    format!("value-of-{index:06}-{}", "x".repeat(48)).into_bytes()
}

fn set(engine: &TemporalEngine, key: String, value: Vec<u8>) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command: Command::StringSet { key, value } });
    assert!(response.status.ok, "{:?}", response.status);
}

/// What the readers saw that was not the acknowledged value.
#[derive(Default)]
struct Misses {
    reads: AtomicU64,
    reads_inside_apply: AtomicU64,
    wrong: Mutex<Vec<String>>,
}

fn read_loop(engine: &TemporalEngine, stop: &AtomicBool, in_apply: &AtomicBool, misses: &Misses, offset: usize) {
    let mut index = offset;
    while !stop.load(AtomicOrdering::Relaxed) {
        // The planted key is read every eighth read, so a short window on it cannot be missed.
        let slot = if index % 8 == 0 { 7 } else { index % STABLE_KEYS };
        index = index.wrapping_add(1);
        let inside = in_apply.load(AtomicOrdering::Relaxed);
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: stable_key(slot) },
        });
        misses.reads.fetch_add(1, AtomicOrdering::Relaxed);
        if inside {
            misses.reads_inside_apply.fetch_add(1, AtomicOrdering::Relaxed);
        }
        let verdict = if !response.status.ok {
            Some(format!("{}: error {:?}", stable_key(slot), response.status))
        } else {
            match response.response {
                CommandResponse::Bytes { value: Some(value) } if value == stable_value(slot) => None,
                CommandResponse::Bytes { value: None } => Some(format!("{}: not found", stable_key(slot))),
                other => Some(format!("{}: wrong answer {other:?}", stable_key(slot))),
            }
        };
        if let Some(verdict) = verdict {
            misses.wrong.lock().unwrap().push(verdict);
        }
    }
}

/// The stage's busy path, as the reclaim_index stage drives it when its index log forces a dump:
/// the lifecycle apply with the dump gate at (0, 0), then the bounded collection against the
/// apply's own report.
fn busy_index_round(engine: &TemporalEngine) -> bool {
    let request = StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        prune_bucket_dump_manifests: true,
        roll_forward_bucket_dump_installs: true,
        ..Default::default()
    };
    let report = engine.apply_storage_lifecycle_with_report_details(request.clone(), false);
    let dumped = report.dump_manifest.is_some();
    let _ = engine.apply_periodic_index_gc(request, Some(&report), 200);
    dumped
}

/// The reclaim_wal stage's dump, as that stage drives it once its gate is open: the periodic pass
/// that moves up to a cap of the oldest log-resident values into blocks (outside the dump), then
/// the lifecycle apply capped per round, with no prune and no install roll-forward.
fn busy_wal_round(engine: &TemporalEngine) -> bool {
    const CAP: usize = 200;
    let _moved = engine.materialize_periodic_resident_blocks(1, CAP);
    let request = StorageLifecycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: CAP,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        prune_bucket_dump_manifests: false,
        roll_forward_bucket_dump_installs: false,
        ..Default::default()
    };
    engine.apply_storage_lifecycle_with_report_details(request, false).dump_manifest.is_some()
}

#[derive(Clone, Copy)]
enum Stage {
    ReclaimIndex,
    ReclaimWal,
}

fn swap_string_address(handle: &crate::engine::shard_guard::ShardHandle, key: &str, to: &crate::block_store::ElementEntry) -> crate::block_store::ElementEntry {
    handle
        .with_write(|state| {
            let shard = state.expect("loaded");
            assert!(shard.string_address(key).is_some(), "{key} is not a string row");
            let stored = shard
                .bucket_index
                .any_shared_object_key(key)
                .unwrap_or_else(|| std::sync::Arc::<str>::from(key));
            shard.set_string_address(stored, to)
        })
        .expect("the key had an address")
}

fn string_address(engine: &TemporalEngine, key: &str) -> crate::block_store::ElementEntry {
    engine
        .shards
        .with_state(1, |state| state.and_then(|shard| shard.string_address(key)))
        .expect("the key has an address")
}

/// Run the scenario. With `plant`, the post-publication pause point also points PLANTED at
/// SIBLING's address for the length of the pause, then restores it.
fn run(stage: Stage, plant: bool) -> (Vec<String>, u64, u64, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(1);
    for index in 0..STABLE_KEYS {
        set(&engine, stable_key(index), stable_value(index));
    }
    let stop = AtomicBool::new(false);
    let in_apply = AtomicBool::new(false);
    let misses = Misses::default();
    let mut dumps = 0usize;
    std::thread::scope(|scope| {
        for offset in 0..2 {
            let (engine, stop, in_apply, misses) = (&engine, &stop, &in_apply, &misses);
            scope.spawn(move || read_loop(engine, stop, in_apply, misses, offset * 997));
        }
        let churn_stop = AtomicBool::new(false);
        std::thread::scope(|inner| {
            let (engine, churn_stop) = (&engine, &churn_stop);
            inner.spawn(move || {
                let mut index = 0usize;
                while !churn_stop.load(AtomicOrdering::Relaxed) {
                    set(engine, format!("churn-{:06}", index % 4_000), vec![b'c'; 64]);
                    index += 1;
                }
            });
            for _ in 0..ROUNDS {
                // Pause point 1: inside the dump, before the log-resident values move into blocks
                // and the image is captured.
                BEFORE_DUMP_CHECKPOINT_CAPTURE.with(|cell| {
                    *cell.borrow_mut() = Some(Box::new(move || std::thread::sleep(PAUSE)));
                });
                // Pause point 2: the image is published, the dumped buckets' dirty state not yet
                // cleared. The planted arm unpublishes PLANTED here and publishes it back.
                let handle = engine.shards.handle(1).expect("shard is loaded");
                let planted_from = plant.then(|| string_address(engine, SIBLING));
                BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| {
                    *cell.borrow_mut() = Some(Box::new(move || {
                        let previous = planted_from.as_ref().map(|to| swap_string_address(&handle, PLANTED, to));
                        std::thread::sleep(PAUSE);
                        if let Some(previous) = previous {
                            swap_string_address(&handle, PLANTED, &previous);
                        }
                    }));
                });
                in_apply.store(true, AtomicOrdering::Relaxed);
                let dumped = match stage {
                    Stage::ReclaimIndex => busy_index_round(engine),
                    Stage::ReclaimWal => busy_wal_round(engine),
                };
                if dumped {
                    dumps += 1;
                }
                in_apply.store(false, AtomicOrdering::Relaxed);
                BEFORE_DUMP_CHECKPOINT_CAPTURE.with(|cell| { cell.borrow_mut().take(); });
                BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| { cell.borrow_mut().take(); });
            }
            churn_stop.store(true, AtomicOrdering::Relaxed);
        });
        // Let the readers run once more over a settled shard, then stop them.
        std::thread::sleep(Duration::from_millis(100));
        stop.store(true, AtomicOrdering::Relaxed);
    });
    let wrong = std::mem::take(&mut *misses.wrong.lock().unwrap());
    (
        wrong,
        misses.reads.load(AtomicOrdering::Relaxed),
        misses.reads_inside_apply.load(AtomicOrdering::Relaxed),
        dumps,
    )
}

fn assert_every_read_whole(stage: Stage) {
    let (wrong, reads, inside, dumps) = run(stage, false);
    // CONTROLS: the busy path dumped, and the readers really were inside it.
    assert!(dumps >= ROUNDS / 2, "the busy path wrote only {dumps} dumps in {ROUNDS} rounds");
    assert!(inside > 100, "only {inside} of {reads} reads landed inside the apply");
    assert!(wrong.is_empty(), "{} of {reads} reads were not the acknowledged value; first: {:?}",
        wrong.len(), wrong.iter().take(10).collect::<Vec<_>>());
}

#[test]
fn every_written_key_reads_back_while_the_index_stage_runs_its_busy_path() {
    assert_every_read_whole(Stage::ReclaimIndex);
}

/// The same readers through the reclaim_wal stage's dump: the periodic value move outside the
/// dump, then the capped apply (capture, value move, publish, dirty clear) with the same pauses.
#[test]
fn every_written_key_reads_back_while_the_wal_stage_dumps() {
    assert_every_read_whole(Stage::ReclaimWal);
}

/// The instrument check: a key pointed away from its own block for one pause is reported.
#[test]
fn a_key_unpublished_inside_the_apply_is_reported_by_the_readers() {
    let (wrong, reads, inside, dumps) = run(Stage::ReclaimIndex, true);
    assert!(dumps >= ROUNDS / 2, "the busy path wrote only {dumps} dumps in {ROUNDS} rounds");
    assert!(inside > 100, "only {inside} of {reads} reads landed inside the apply");
    assert!(
        wrong.iter().any(|verdict| verdict.starts_with(PLANTED)),
        "the planted key was never reported; {} other verdicts: {:?}",
        wrong.len(), wrong.iter().take(5).collect::<Vec<_>>()
    );
    assert!(
        wrong.iter().all(|verdict| verdict.starts_with(PLANTED)),
        "a key other than the planted one was reported: {:?}",
        wrong.iter().filter(|verdict| !verdict.starts_with(PLANTED)).take(5).collect::<Vec<_>>()
    );
}
