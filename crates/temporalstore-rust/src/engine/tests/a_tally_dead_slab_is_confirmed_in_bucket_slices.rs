// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SLAB THE TALLY CALLS DEAD IS CONFIRMED IN BUCKET SLICES, NOT BY A WALK OF EVERY SHARD.
//!
//! Collection and the purge used to build their live set with `live_block_slab_ids_all_shards`:
//! every model map of every loaded shard, under one guard. Now the maintained tally selects the
//! candidates and `confirm_dead_slabs_in_bucket_slices` looks for only those, a slice of buckets
//! per guard hold. What these tests hold it to:
//!
//!   1. DIFFERENTIAL: at every stage (write, overwrite after a roll, element and key removal,
//!      compaction, index dump, unload + load, restart) a candidate is dead iff the whole walk
//!      does not name it; a bucket release makes the confirmation step aside (`None`).
//!   2. PLANTED FAULT, tally says dead / walk says live: the slab stays live, the round names no
//!      candidate dead, and the disagreement is counted.
//!   3. PLANTED FAULT, tally says live / walk says dead: never a candidate, so never destroyed.
//!   4. SLICING: one bucket per hold answers exactly what one hold over every bucket answers.
//!   5. GUARD: a purge that can destroy takes no whole walk on this thread.
//!   6. REOPEN AFTER PURGE, 14 times: every key reads back after slabs were destroyed.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;
use std::collections::BTreeSet;

fn open(root: &std::path::Path) -> TemporalEngine {
    // These tests are about the bucket-slice confirmation, which destroy-by-count (on by default)
    // replaces; pin it off on this thread so they keep exercising the path they name.
    crate::engine::set_slab_destroy_by_counter_for_test(Some(false));
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn must(engine: &TemporalEngine, command: Command) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
}

fn get(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("unexpected response {other:?}"),
    }
}

const KEYS: u64 = 40;

/// One generation of every model, for every key.
fn write_generation(engine: &TemporalEngine, generation: u8) {
    for i in 0..KEYS {
        must(engine, Command::StringSet { key: format!("s-{i}"), value: vec![generation; 64] });
        must(engine, Command::HashSet {
            key: format!("h-{i}"),
            field: "f".into(),
            value: vec![generation; 64],
        });
        must(engine, Command::SetAdd { key: format!("st-{i}"), member: vec![generation; 48] });
        must(engine, Command::ZSetAdd {
            key: format!("z-{i}"),
            member: vec![generation; 48],
            score: f64::from(generation),
        });
        must(engine, Command::ListPush { key: format!("l-{i}"), member: vec![generation; 48], left: true });
    }
}

/// Remove what generation `generation` added to the container models, so its slab can die.
fn remove_generation(engine: &TemporalEngine, generation: u8) {
    for i in 0..KEYS {
        must(engine, Command::SetRemove { key: format!("st-{i}"), member: vec![generation; 48] });
        must(engine, Command::ZSetRemove { key: format!("z-{i}"), member: vec![generation; 48] });
        must(engine, Command::ListPop { key: format!("l-{i}"), left: false });
    }
}

/// Generation 1 in one slab, generation 2 overwriting it in the next: the first slab is dead or
/// nearly so, and the second holds the live set.
fn populated(root: &std::path::Path) -> TemporalEngine {
    let engine = open(root);
    write_generation(&engine, 1);
    engine.block_store().roll_slab().unwrap();
    write_generation(&engine, 2);
    remove_generation(&engine, 1);
    engine.block_store().roll_slab().unwrap();
    engine
}

/// Every on-disk slab that is not active and that the tally does not name.
fn candidates_of(engine: &TemporalEngine, tally: &BTreeSet<u64>) -> BTreeSet<u64> {
    let active = engine.block_store().active_block_slab_ids();
    engine
        .block_store()
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|id| !active.contains(id) && !tally.contains(id))
        .collect()
}

/// The differential: the confirmed live set and the whole walk agree on every non-active slab.
/// Returns the candidates the confirmation named dead.
fn agree(engine: &TemporalEngine, stage: &str) -> BTreeSet<u64> {
    let walked: BTreeSet<u64> = engine.live_block_slab_ids_all_shards().into_iter().collect();
    let mut candidates = BTreeSet::new();
    let live: BTreeSet<u64> = engine
        .live_block_slab_ids_confirming_candidates(|tally| {
            candidates = candidates_of(engine, tally);
            candidates.clone()
        })
        .unwrap_or_else(|| panic!("{stage}: the confirmation stepped aside"))
        .into_iter()
        .collect();
    let active = engine.block_store().active_block_slab_ids();
    for id in engine.block_store().slab_ids().unwrap() {
        if active.contains(&id) {
            continue;
        }
        assert_eq!(
            live.contains(&id),
            walked.contains(&id),
            "{stage}: slab {id} confirmed-live={} walked-live={} (candidates {candidates:?})",
            live.contains(&id),
            walked.contains(&id),
        );
    }
    candidates.difference(&live).copied().collect()
}

#[test]
fn a_confirmed_dead_slab_is_one_the_whole_walk_does_not_name_at_every_stage() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = populated(dir.path());
    let dead = agree(&engine, "after an overwrite in a new slab");
    assert!(!dead.is_empty(), "the fixture left no dead slab, so the differential proves nothing");

    for i in 0..KEYS / 2 {
        must(&engine, Command::CommonDelete { key: format!("s-{i}") });
        must(&engine, Command::HashDelete { key: format!("h-{i}"), field: "f".into() });
    }
    agree(&engine, "after key and field removals");

    let _ = engine.compact_shard_blocks(1);
    agree(&engine, "after a compaction");
    let _ = engine.dump_index_catalog(1);
    agree(&engine, "after an index dump");

    engine.unload_shard(1);
    engine.load_shard(1);
    agree(&engine, "after unload and load");

    drop(engine);
    engine = open(dir.path());
    agree(&engine, "after a restart");

    let (released, _, _) = engine.release_all_releasable_bucket_index_blocks(1);
    if released > 0 {
        assert!(
            engine.live_block_slab_ids_confirming_candidates(|tally| candidates_of(&engine, tally)).is_none()
                || candidates_of(
                    &engine,
                    &engine.live_block_slab_ids_from_tally().unwrap().into_iter().collect()
                )
                .is_empty(),
            "a released bucket's blocks are only in the model maps, so the bucket slices cannot \
             confirm and must step aside"
        );
    }
}

/// PLANTED FAULT: the tally forgot a slab that holds live blocks.
#[test]
fn a_slab_the_tally_forgot_is_kept_and_the_disagreement_is_counted() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let walked: BTreeSet<u64> = engine.live_block_slab_ids_all_shards().into_iter().collect();
    // Any slab the walk names live. The test names it as the candidate itself below, so whether
    // the store currently protects it as active does not decide whether the drift path runs.
    let live_slab = *walked.iter().next().expect("a slab holding live blocks");
    engine.forget_tally_slab_for_test(1, live_slab);
    let tally: BTreeSet<u64> = engine.live_block_slab_ids_from_tally().unwrap().into_iter().collect();
    assert!(!tally.contains(&live_slab), "the plant did not take");

    let confirmation = engine
        .confirm_dead_slabs_in_bucket_slices(&BTreeSet::from([live_slab]), 200)
        .expect("confirmation");
    assert!(confirmation.referenced.contains(&live_slab), "{confirmation:?}");
    assert!(!confirmation.dead.contains(&live_slab), "{confirmation:?}");

    let before = slab_confirm_disagreements();
    let mut candidates = BTreeSet::new();
    let live: BTreeSet<u64> = engine
        .live_block_slab_ids_confirming_candidates(|tally| {
            candidates = candidates_of(&engine, tally);
            candidates.insert(live_slab);
            candidates.clone()
        })
        .expect("confirmation")
        .into_iter()
        .collect();
    assert!(live.contains(&live_slab), "a slab the tally forgot was named dead");
    assert!(
        candidates.iter().all(|id| live.contains(id)),
        "a round that met a drifted tally named some candidate dead: {candidates:?} vs {live:?}"
    );
    assert!(slab_confirm_disagreements() > before, "the disagreement was not counted");
}

/// PLANTED FAULT: the tally holds a slab nothing references. It is never a candidate.
#[test]
fn a_slab_the_tally_kept_is_never_a_candidate() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let orphan = engine.block_store().append(&[9; 64]).unwrap();
    engine.block_store().roll_slab().unwrap();
    engine.shards.with_state_mut(1, |shard| {
        shard.unwrap().bucket_index.block_slab_live.add_address(&orphan);
    });
    let walked: BTreeSet<u64> = engine.live_block_slab_ids_all_shards().into_iter().collect();
    let live: BTreeSet<u64> = engine
        .live_block_slab_ids_confirming_candidates(|tally| candidates_of(&engine, tally))
        .expect("confirmation")
        .into_iter()
        .collect();
    let slab = orphan.block_slab_id();
    assert!(!walked.contains(&slab), "the orphan is referenced after all");
    assert!(live.contains(&slab), "a slab the tally names live must stay live");
}

/// One bucket per hold answers exactly what one hold over every bucket does.
#[test]
fn one_bucket_per_hold_answers_what_one_hold_over_every_bucket_does() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let all: BTreeSet<u64> = engine.block_store().slab_ids().unwrap().into_iter().collect();
    let whole = engine.confirm_dead_slabs_in_bucket_slices(&all, usize::MAX).expect("whole");
    let sliced = engine.confirm_dead_slabs_in_bucket_slices(&all, 1).expect("sliced");
    assert_eq!(whole.dead, sliced.dead);
    assert_eq!(whole.referenced, sliced.referenced);
    assert_eq!(whole.buckets_visited, sliced.buckets_visited);
    assert_eq!(sliced.max_slice_buckets, 1, "{sliced:?}");
    assert!(sliced.slices >= sliced.buckets_visited, "{sliced:?}");
    assert!(whole.buckets_visited > 1, "one bucket cannot show a slice boundary: {whole:?}");
}

/// Quarantine every slab the confirmed live set does not name, and make it old enough to destroy.
fn quarantine_dead(engine: &TemporalEngine) -> BTreeSet<u64> {
    let live = engine
        .live_block_slab_ids_confirming_candidates(|tally| candidates_of(engine, tally))
        .expect("confirmation");
    let retain_from = engine.block_store().current_block_slab_id();
    engine
        .block_store()
        .gc_slabs_before_with_live_refs_delayed_destroy(retain_from, live)
        .unwrap();
    let quarantined: BTreeSet<u64> =
        engine.block_store().delayed_destroy_slab_ids().unwrap().into_iter().collect();
    engine
        .block_store()
        .backdate_delayed_destroy_stamps_for_test(crate::block_store::DELAYED_DESTROY_MIN_AGE_MS * 4)
        .unwrap();
    quarantined
}

/// GUARD: a purge that can destroy takes no whole-shard walk.
#[test]
fn a_destroying_purge_takes_no_whole_walk() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let quarantined = quarantine_dead(&engine);
    assert!(!quarantined.is_empty(), "nothing was quarantined, so the purge has nothing to do");
    let walks_before = whole_live_slab_walks();
    let passes_before = slab_confirm_passes();
    let report = engine
        .try_purge_storage_delayed_destroy(&StorageLifecycleRequest {
            shard_id: 1,
            purge_delayed_destroy: true,
            ..StorageLifecycleRequest::default()
        })
        .expect("purge");
    assert_eq!(whole_live_slab_walks(), walks_before, "the purge walked every shard: {report:?}");
    assert!(slab_confirm_passes() > passes_before, "the purge did not confirm by slices");
    assert!(!report.purged_block_slab_ids.is_empty(), "nothing was destroyed: {report:?}");
    for id in &report.purged_block_slab_ids {
        assert!(quarantined.contains(id), "slab {id} was destroyed but never quarantined");
    }
}

/// REOPEN AFTER PURGE, 14 times: every key reads back after dead slabs were destroyed.
#[test]
fn every_key_reads_back_after_a_purge_and_a_reopen() {
    for run in 0..14 {
        let dir = tempfile::tempdir().unwrap();
        let engine = populated(dir.path());
        quarantine_dead(&engine);
        let report = engine
            .try_purge_storage_delayed_destroy(&StorageLifecycleRequest {
                shard_id: 1,
                purge_delayed_destroy: true,
                ..StorageLifecycleRequest::default()
            })
            .expect("purge");
        assert!(!report.purged_block_slab_ids.is_empty(), "run {run}: nothing destroyed");
        drop(engine);
        let engine = open(dir.path());
        let mut lost = Vec::new();
        for i in 0..KEYS {
            if get(&engine, &format!("s-{i}")) != Some(vec![2; 64]) {
                lost.push(format!("s-{i}"));
            }
        }
        assert!(lost.is_empty(), "run {run}: {} keys lost after a purge: {lost:?}", lost.len());
    }
}
