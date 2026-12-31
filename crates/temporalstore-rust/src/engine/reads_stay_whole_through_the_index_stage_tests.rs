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
//!
//! Every arm also reads `block_read_failure::total()` around the run. A block the index names but
//! no copy can produce now answers with an error status and is counted there, so a whole run must
//! leave that counter where it found it; a planted loss of the compaction pass's source slab must
//! move it.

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
    // Publishing an index cut alone leaves WAL strings in place. Include
    // materialization in the busy round to exercise the address transition.
    engine.materialize_periodic_resident_blocks(1, 200);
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

/// The slab compaction stage's sliced pass: roll the shard's slab, drain every older slab in slices
/// of 32 buckets. Each slice copies its blocks with no shard guard and installs the new addresses
/// under it, and the guard is released between slices. Returns whether a pass ran to its end.
fn busy_compaction_round(engine: &TemporalEngine) -> bool {
    engine.block_store.roll_slab_for_shard(1).expect("roll the shard's slab");
    let slabs = engine.block_store.slab_ids().expect("list slabs");
    let newest = *slabs.iter().max().expect("the shard has a slab");
    let drain: std::collections::BTreeSet<u64> = slabs.into_iter().filter(|slab| *slab != newest).collect();
    !drain.is_empty() && engine.compact_shard_blocks_draining_sliced(1, drain, 32).is_ok()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    ReclaimIndex,
    ReclaimWal,
    SlabCompaction,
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

/// Where the instrument check points PLANTED at SIBLING's address for one pause, then restores it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Plant {
    None,
    /// At the dump's post-publication pause point.
    AfterPublication,
    /// Inside the log-resident value move, between the block write and the address publish, when
    /// PLANTED is the key being moved: a wrong address is visible exactly where the value changes
    /// address from the log to a block.
    InsideResidentMove,
    /// At the first slice boundary of a compaction pass, after a slice's install and with the
    /// shard guard released.
    AtSliceBoundary,
    /// At the first slice's copied point of the first compaction pass -- its blocks written to the
    /// target slab, every element still naming its OLD address -- the source slabs are destroyed,
    /// as a pin released early and a reclaim run against a live set that omits them would. Readers
    /// of the old addresses must then see error statuses, and the read-failure counter must move.
    SourceDestroyedAtCopy,
}

fn sibling_address(handle: &crate::engine::shard_guard::ShardHandle) -> crate::block_store::ElementEntry {
    handle
        .with_read(|state| state.and_then(|shard| shard.string_address(SIBLING)))
        .expect("the sibling has an address")
}

/// Run the scenario against one stage's dump path, with an optional planted fault.
fn run(stage: Stage, plant: Plant) -> (Vec<String>, u64, u64, usize, u64) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(1);
    // THE DUMP ARMS NEED VALUES IN THE LOG. A string write lands in a block unless the shard runs
    // async storage, and only a log-resident value is moved by a dump (or by the reclaim_wal
    // stage's periodic pass). Without this every stable value starts in a block, no dump moves
    // anything, and the relocation window these arms exist to test never opens.
    if stage != Stage::SlabCompaction {
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
    }
    for index in 0..STABLE_KEYS {
        set(&engine, stable_key(index), stable_value(index));
    }
    // In the loss control retire the WAL fallback before readers start.
    if plant == Plant::SourceDestroyedAtCopy {
        engine.flush_shard_index(1);
        engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
    }
    // CONTROL (dump arms): the stable values really start in the log.
    if stage != Stage::SlabCompaction {
        let resident = (0..STABLE_KEYS)
            .filter(|&index| {
                crate::wal_record::is_wal_resident(string_address(&engine, &stable_key(index)).block_slab_id())
            })
            .count();
        assert!(resident > 0, "no stable value is log-resident, so no dump can move one");
    }
    // Compaction moves blocks that live in slabs, so its arm starts with every stable value in one.
    if stage == Stage::SlabCompaction {
        engine.materialize_synthetic_blocks(1);
    }
    let first_addresses: Vec<_> = (0..STABLE_KEYS).map(|index| string_address(&engine, &stable_key(index))).collect();
    let stop = AtomicBool::new(false);
    let in_apply = AtomicBool::new(false);
    let misses = Misses::default();
    let mut dumps = 0usize;
    let mut boundary_missed = 0usize;
    let mut copied_missed = 0usize;
    // Slabs the source-loss plant destroyed: its CONTROL, so a plant that destroyed nothing cannot
    // pass for one the readers missed.
    let destroyed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // A delta, not a value: the counter is process-wide and only ever grows.
    let failures_before = crate::engine::block_read_failure::total();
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
                // A WAL locator resolves by object identity. Use a physical sibling
                // for address swaps so the planted fault actually selects its bytes.
                if matches!(plant, Plant::InsideResidentMove | Plant::AfterPublication) {
                    let sibling = engine.routing_bucket_for_key(1, SIBLING);
                    engine.materialize_resident_blocks_in_buckets(1, &std::collections::BTreeSet::from([sibling]));
                }
                // Pause point 3: inside the log-resident value move, after the block copy is
                // written and before the new address is published. Held once per round (on the
                // first key moved), and on PLANTED when that is the planted arm.
                let move_handle = engine.shards.handle(1).expect("shard is loaded");
                let mut paused_this_round = false;
                crate::engine::lifecycle::BEFORE_RESIDENT_MOVE_PUBLISH.with(|cell| {
                    *cell.borrow_mut() = Some(Box::new(move |key: &str| {
                        let planted_here = plant == Plant::InsideResidentMove && key == PLANTED;
                        if paused_this_round && !planted_here {
                            return;
                        }
                        paused_this_round = true;
                        let previous = planted_here.then(|| {
                            let to = sibling_address(&move_handle);
                            swap_string_address(&move_handle, PLANTED, &to)
                        });
                        std::thread::sleep(PAUSE);
                        if let Some(previous) = previous {
                            swap_string_address(&move_handle, PLANTED, &previous);
                        }
                    }));
                });
                BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| {
                    *cell.borrow_mut() = Some(Box::new(move || {
                        let previous = (plant == Plant::AfterPublication).then(|| {
                            let to = sibling_address(&handle);
                            swap_string_address(&handle, PLANTED, &to)
                        });
                        std::thread::sleep(PAUSE);
                        if let Some(previous) = previous {
                            swap_string_address(&handle, PLANTED, &previous);
                        }
                    }));
                });
                // Pause point 4: a compaction slice's copied point, its blocks written to the target
                // slab and every element still naming its old address, with no shard guard held.
                // Held on the first four slices of each pass: this is where a reader depends on the
                // pass's pin keeping the source readable. The source-loss plant fires here, once.
                let copied_hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let copied = std::sync::Arc::clone(&copied_hits);
                let destroyed_here = std::sync::Arc::clone(&destroyed);
                let mut copied_slices = 0usize;
                crate::engine::set_slice_copied_for_test(Some(Box::new(move |engine: &TemporalEngine| {
                    copied.fetch_add(1, AtomicOrdering::Relaxed);
                    copied_slices += 1;
                    if copied_slices > 4 {
                        return;
                    }
                    if plant == Plant::SourceDestroyedAtCopy && destroyed_here.load(AtomicOrdering::Relaxed) == 0 {
                        // Destroy the exact source bytes even when the reader
                        // holds an open file descriptor across an unlink.
                        let address = string_address(engine, PLANTED);
                        let path = engine.block_store.slab_file(address.block_slab_id());
                        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
                        let bytes = file.metadata().unwrap().len();
                        file.set_len(0).unwrap();
                        if bytes > 0 && file.metadata().unwrap().len() == 0 {
                            destroyed_here.fetch_add(1, AtomicOrdering::Relaxed);
                        }
                        // The shard cache still holds copies of the destroyed blocks and would
                        // answer every reader from them; drop it so a read must reach the slab.
                        crate::engine::block_in_wal::clear_shard(&engine.block_store, 1);
                        let _ = engine.invalidate_shard_cache(1);
                        if let Some(cache) = engine.block_store.block_cache() {
                            for index in 0..STABLE_KEYS {
                                let address = string_address(engine, &stable_key(index));
                                let key = crate::block_store::block_cache::BlockCache::key(
                                    engine.block_store.store_id(), 1, address.block_slab_id(),
                                    address.offset() as u64, address.length() as u64,
                                );
                                cache.remove_corrupt(&key);
                            }
                        }
                    }
                    std::thread::sleep(PAUSE);
                })));
                // Pause point 5: a compaction slice boundary, after a slice installed its new
                // addresses and with the shard guard released. The planted arm points PLANTED at
                // SIBLING's address there for one pause and restores it before the pass continues.
                let boundary_handle = engine.shards.handle(1).expect("shard is loaded");
                let mut boundaries = 0usize;
                // The hook lives in a thread-local and fires only on the thread that drives the
                // pass. Counted out of the closure so the compaction arm can prove it fired.
                let boundary_hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let hits = std::sync::Arc::clone(&boundary_hits);
                crate::engine::set_slice_boundary_for_test(Some(Box::new(move |_engine: &TemporalEngine| {
                    hits.fetch_add(1, AtomicOrdering::Relaxed);
                    boundaries += 1;
                    if boundaries > 4 {
                        return;
                    }
                    if !(plant == Plant::AtSliceBoundary && boundaries == 1) {
                        return;
                    }
                    let to = sibling_address(&boundary_handle);
                    let previous = swap_string_address(&boundary_handle, PLANTED, &to);
                    std::thread::sleep(PAUSE);
                    swap_string_address(&boundary_handle, PLANTED, &previous);
                })));
                in_apply.store(true, AtomicOrdering::Relaxed);
                // Select the fault bucket explicitly so a capped pass cannot omit it.
                if plant == Plant::InsideResidentMove {
                    let bucket = engine.routing_bucket_for_key(1, PLANTED);
                    engine.materialize_resident_blocks_in_buckets(1, &std::collections::BTreeSet::from([bucket]));
                }
                let dumped = match stage {
                    Stage::ReclaimIndex => busy_index_round(engine),
                    Stage::ReclaimWal => busy_wal_round(engine),
                    Stage::SlabCompaction => busy_compaction_round(engine),
                };
                crate::engine::set_slice_boundary_for_test(None);
                crate::engine::set_slice_copied_for_test(None);
                // CONTROL (compaction): the pass ran on this thread and reached a slice boundary,
                // so the pauses and the boundary plant really ran. A pass moved to another thread
                // would skip them silently while every other control still passed.
                // Recorded, not asserted here: a panic inside the scope would leave the readers
                // spinning and the scope never joins.
                if stage == Stage::SlabCompaction && dumped && boundary_hits.load(AtomicOrdering::Relaxed) == 0 {
                    boundary_missed += 1;
                }
                if stage == Stage::SlabCompaction && dumped && copied_hits.load(AtomicOrdering::Relaxed) == 0 {
                    copied_missed += 1;
                }
                if dumped {
                    dumps += 1;
                }
                in_apply.store(false, AtomicOrdering::Relaxed);
                BEFORE_DUMP_CHECKPOINT_CAPTURE.with(|cell| { cell.borrow_mut().take(); });
                BEFORE_DUMP_DIRTY_COMPLETION.with(|cell| { cell.borrow_mut().take(); });
                crate::engine::lifecycle::BEFORE_RESIDENT_MOVE_PUBLISH.with(|cell| { cell.borrow_mut().take(); });
            }
            churn_stop.store(true, AtomicOrdering::Relaxed);
        });
        // Let the readers run once more over a settled shard, then stop them.
        std::thread::sleep(Duration::from_millis(100));
        stop.store(true, AtomicOrdering::Relaxed);
    });
    let wrong = std::mem::take(&mut *misses.wrong.lock().unwrap());
    let failures = crate::engine::block_read_failure::total() - failures_before;
    // CONTROL (compaction): every completed pass reached a slice boundary and a copied point on the
    // driving thread, so the pauses and the plants really ran.
    assert_eq!(boundary_missed, 0, "{boundary_missed} compaction passes completed without reaching a slice boundary on this thread");
    assert_eq!(copied_missed, 0, "{copied_missed} compaction passes completed without reaching a copied point on this thread");
    if plant == Plant::SourceDestroyedAtCopy {
        assert!(destroyed.load(AtomicOrdering::Relaxed) > 0, "the source-loss plant destroyed no slab");
        // The pass cannot finish once its source is gone, so the moved-address control below
        // does not apply to this arm.
        return (
            wrong,
            misses.reads.load(AtomicOrdering::Relaxed),
            misses.reads_inside_apply.load(AtomicOrdering::Relaxed),
            dumps,
            failures,
        );
    }
    // CONTROL: values really changed address under the readers (moved into blocks by a dump, or
    // relocated by compaction). A run where nothing moved would test no window at all.
    let moved = (0..STABLE_KEYS)
        .filter(|&index| string_address(&engine, &stable_key(index)) != first_addresses[index])
        .count();
    assert!(moved > 0, "no stable key changed address, so no relocation window was exercised");
    (
        wrong,
        misses.reads.load(AtomicOrdering::Relaxed),
        misses.reads_inside_apply.load(AtomicOrdering::Relaxed),
        dumps,
        failures,
    )
}

fn assert_every_read_whole(stage: Stage) {
    let (wrong, reads, inside, dumps, failures) = run(stage, Plant::None);
    // CONTROLS: the busy path did its work (a dump, or a compaction pass run to its end), and the
    // readers really were inside it.
    assert!(dumps >= ROUNDS / 2, "the busy path completed only {dumps} of {ROUNDS} rounds");
    assert!(inside > 100, "only {inside} of {reads} reads landed inside the apply");
    // A read of a block the index names but cannot produce answers with an error status, so a
    // "not found" here means the key really left the index.
    assert!(wrong.is_empty(), "{} of {reads} reads were not the acknowledged value; first: {:?}",
        wrong.len(), wrong.iter().take(10).collect::<Vec<_>>());
    assert_eq!(failures, 0, "{failures} block reads failed during the run although every read answered");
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

/// The same readers through a compaction pass: every older slab drained in slices, blocks copied
/// with no shard guard and installed under it, the guard released between slices, paused at the
/// first four slice boundaries of each pass.
#[test]
fn every_written_key_reads_back_while_compaction_relocates_it() {
    assert_every_read_whole(Stage::SlabCompaction);
}

/// The instrument check for compaction: PLANTED shows a sibling's address at a slice boundary and
/// the readers must report it.
#[test]
fn a_key_misaddressed_at_a_compaction_slice_boundary_is_reported_by_the_readers() {
    assert_only_the_planted_key_reported(Stage::SlabCompaction, Plant::AtSliceBoundary);
}

/// The instrument check: a key pointed away from its own block for one pause is reported.
#[test]
fn a_key_unpublished_inside_the_apply_is_reported_by_the_readers() {
    assert_only_the_planted_key_reported(Stage::ReclaimIndex, Plant::AfterPublication);
}

/// The instrument check for the value move: PLANTED shows a wrong address between its block
/// write and its publication, and the readers must report it. Without the pause at that point the
/// window is microseconds; with it the WAL arm turns red on exactly this key.
#[test]
fn a_key_misaddressed_inside_the_resident_move_is_reported_by_the_readers() {
    assert_only_the_planted_key_reported(Stage::ReclaimWal, Plant::InsideResidentMove);
}

fn assert_only_the_planted_key_reported(stage: Stage, plant: Plant) {
    let (wrong, reads, inside, dumps, failures) = run(stage, plant);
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
    // A misaddressed key reads a sibling's valid block: the readers report it, but no block read
    // failed, so these plants must leave the counter alone.
    assert_eq!(failures, 0, "a planted address swap made {failures} block reads fail");
}

/// The instrument check for the pass's pin: the compaction pass's source slabs destroyed at a
/// slice's copied point, while every element still names them. The readers must see error
/// statuses -- not "not found", not a value -- and the read-failure counter must move.
#[test]
fn a_source_slab_destroyed_before_the_install_is_reported_by_the_readers() {
    let (wrong, reads, _inside, _dumps, failures) = run(Stage::SlabCompaction, Plant::SourceDestroyedAtCopy);
    assert!(
        wrong.iter().any(|verdict| verdict.contains(": error ")),
        "no reader saw an error status after the source slab was destroyed; {} verdicts of {reads} reads: {:?}",
        wrong.len(), wrong.iter().take(5).collect::<Vec<_>>()
    );
    assert!(
        wrong.iter().all(|verdict| !verdict.ends_with(": not found")),
        "a lost block was answered as an absent key: {:?}",
        wrong.iter().filter(|verdict| verdict.ends_with(": not found")).take(5).collect::<Vec<_>>()
    );
    assert!(failures > 0, "the readers saw {} wrong answers but no block read was counted as failed", wrong.len());
}
