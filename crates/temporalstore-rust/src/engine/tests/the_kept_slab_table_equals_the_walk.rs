// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE STORE'S KEPT PER-SLAB TABLE EQUALS THE WALK, AT EVERY STAGE.
//!
//! The shard tallies forward every change to the block store's `SlabLiveStats` on their own
//! mutation path, so the maintenance gates read live bytes per slab with no shard guard. What
//! these tests hold it to:
//!
//!   1. DIFFERENTIAL: after writes, overwrites in a new slab, element and key removals,
//!      compaction, an index dump, a bucket release, a reconcile after forced drift, unload +
//!      load and a restart, the table equals the union of `recompute_block_slab_live` over every
//!      loaded shard, and is ready.
//!   2. DETACH EXACTLY ONCE: unload and load twice in a row leave no drift, and an unloaded
//!      engine leaves the table empty with nothing counted as loaded or attached.
//!   3. A CLONE DOES NOT COUNT: a mutated clone of a shard state, and its drop, leave the table
//!      unchanged.
//!   4. NO WALK: with the table complete, the gate is ready without a publish, and the refresh
//!      the maintenance paths call does not fall back.
//!
//!   5. THE MAINTENANCE STAGES: an expire round, a drained compaction (the periodic loop's
//!      mover) and block-reclaim rounds that quarantine and then purge the drained slabs. Each
//!      must move the table, and the table must equal the walk after each.
//!
//! A count below zero stops the process (`slab_live_stats::below_zero`), so every stage here
//! also proves no path reaches that assert from a correct tally.
//!
//! Planted faults this must catch: a discharge that does not forward (test 1 goes red after the
//! removals), and a clone that keeps the sink (test 3 goes red).
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use std::collections::BTreeMap;

fn open(root: &std::path::Path) -> TemporalEngine {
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

const KEYS: u64 = 40;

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

fn remove_generation(engine: &TemporalEngine, generation: u8) {
    for i in 0..KEYS {
        must(engine, Command::SetRemove { key: format!("st-{i}"), member: vec![generation; 48] });
        must(engine, Command::ZSetRemove { key: format!("z-{i}"), member: vec![generation; 48] });
        must(engine, Command::ListPop { key: format!("l-{i}"), left: false });
    }
}

/// Generation 1 on one slab, generation 2 and the removals of generation 1 on the next, and the
/// shard's writer then on a third. The rolls are the SHARD'S writer: a shard appends through its own
/// writer, so rolling the store's legacy writer seals nothing this shard wrote to.
fn populated(root: &std::path::Path) -> TemporalEngine {
    let engine = open(root);
    write_generation(&engine, 1);
    engine.block_store().roll_slab_for_shard(1).unwrap();
    write_generation(&engine, 2);
    remove_generation(&engine, 1);
    engine.block_store().roll_slab_for_shard(1).unwrap();
    engine
}

/// The union of the walked tally over every loaded shard: slab -> (refs, bytes).
fn walked(engine: &TemporalEngine) -> BTreeMap<u64, (u64, u64)> {
    engine.shards.with_all_states(|shards| {
        let mut union: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        for shard in shards.values() {
            for (slab, tally) in crate::engine::storage_bucket_internals::recompute_block_slab_live(shard) {
                let entry = union.entry(slab).or_default();
                entry.0 += tally.block_refs;
                entry.1 += tally.bytes;
            }
        }
        union.retain(|_, (refs, bytes)| *refs > 0 || *bytes > 0);
        union
    })
}

fn kept(engine: &TemporalEngine) -> BTreeMap<u64, (u64, u64)> {
    engine
        .block_store()
        .slab_live_stats()
        .snapshot()
        .into_iter()
        .map(|(slab, live)| (slab, (live.block_refs, live.bytes)))
        .collect()
}

fn agree(engine: &TemporalEngine, stage: &str) {
    let stats = engine.block_store().slab_live_stats();
    assert_eq!(kept(engine), walked(engine), "{stage}: the kept table and the walk disagree");
    assert!(stats.is_ready(), "{stage}: the kept table is not ready: {stats:?}");
}

#[test]
fn the_kept_table_equals_the_walk_at_every_stage() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = populated(dir.path());
    assert!(!kept(&engine).is_empty(), "the fixture holds no live block, so the differential proves nothing");
    agree(&engine, "after an overwrite in a new slab and element removals");

    for i in 0..KEYS / 2 {
        must(&engine, Command::CommonDelete { key: format!("s-{i}") });
        must(&engine, Command::HashDelete { key: format!("h-{i}"), field: "f".into() });
    }
    agree(&engine, "after key and field removals");

    let _ = engine.compact_shard_blocks(1);
    agree(&engine, "after a compaction");
    let _ = engine.dump_index_catalog(1);
    agree(&engine, "after an index dump");

    let _ = engine.release_all_releasable_bucket_index_blocks(1);
    agree(&engine, "after a bucket release");

    // Forced drift, then the reconcile corrects the tally and the table follows it.
    let dropped = kept(&engine).keys().next().copied().expect("a live slab");
    engine.shards.with_state_mut(1, |state| {
        state.unwrap().bucket_index.block_slab_live.drop_slab_for_test(dropped);
    });
    assert!(!kept(&engine).contains_key(&dropped), "the table follows the tally, drift included");
    let _ = engine.block_slab_live_drift_check(1);
    agree(&engine, "after a reconcile");

    engine.unload_shard(1);
    engine.load_shard(1);
    agree(&engine, "after unload and load");

    drop(engine);
    engine = open(dir.path());
    agree(&engine, "after a restart");
}

#[test]
fn a_dropped_shard_state_leaves_the_table_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let stats = engine.block_store().slab_live_stats();
    agree(&engine, "loaded");
    for round in 0..2 {
        engine.unload_shard(1);
        assert!(kept(&engine).is_empty(), "round {round}: an unloaded shard left figures behind");
        assert_eq!((stats.loaded(), stats.attached()), (0, 0), "round {round}: {stats:?}");
        engine.load_shard(1);
        agree(&engine, &format!("round {round}: reloaded"));
        assert_eq!((stats.loaded(), stats.attached()), (1, 1), "round {round}: {stats:?}");
    }
}

#[test]
fn a_mutated_clone_of_a_shard_state_does_not_move_the_table() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let before = kept(&engine);
    let slab = *before.keys().next().expect("a live slab");
    let mut clone = engine.shards.with_state(1, |state| state.unwrap().clone());
    assert!(!clone.bucket_index.block_slab_live.is_attached(), "a clone must start detached");
    clone.bucket_index.block_slab_live.drop_slab_for_test(slab);
    assert_eq!(kept(&engine), before, "a clone's change reached the table");
    drop(clone);
    assert_eq!(kept(&engine), before, "a clone's drop reached the table");
    agree(&engine, "after the clone");
}

#[test]
fn the_gate_reads_the_kept_table_with_no_publish_and_no_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    assert!(engine.block_store().slab_live_stats().is_ready());
    let gate = engine
        .block_store()
        .reclaim_gate(crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS);
    assert!(gate.ready, "the gate did not see the kept table: {gate:?}");
    assert!(engine.refresh_block_slab_live_bytes(), "the refresh fell back to the all-shard walk");
}

fn maintenance_cycle(engine: &TemporalEngine, expire: bool, block_reclaim: bool) {
    let report = engine.run_storage_manager_cycle(crate::engine::reports::StorageManagerCycleRequest {
        shard_id: 1,
        enable_prepare: false,
        enable_wal_reclaim: false,
        enable_evict: false,
        enable_expire: expire,
        max_expire_hot_buckets_per_round: KEYS as usize * 8,
        max_expire_cold_buckets_per_round: KEYS as usize * 8,
        enable_block_reclaim: block_reclaim,
        enable_block_compaction: false,
        enable_index_gc: false,
        min_undumped_wal_records: u64::MAX,
        min_undumped_wal_bytes: u64::MAX,
        max_dump_buckets_per_round: 0,
        block_gc_delayed_destroy_grace_ms: 0,
        ..crate::engine::reports::StorageManagerCycleRequest::default()
    });
    assert!(report.errors.is_empty(), "the cycle failed: {:?}", report.errors);
}

#[test]
fn the_kept_table_equals_the_walk_through_expire_drained_compaction_and_purge() {
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    agree(&engine, "populated");

    // EXPIRE, through the cycle's expire stage. Every container key of generation 2 gets a 1 ms
    // TTL; the stage, not a read, has to take their blocks out.
    for i in 0..KEYS {
        for key in [format!("st-{i}"), format!("z-{i}"), format!("h-{i}")] {
            must(&engine, Command::CommonExpire { key, ttl_ms: 1 });
        }
    }
    std::thread::sleep(std::time::Duration::from_millis(30));
    let before_expire = kept(&engine);
    maintenance_cycle(&engine, true, false);
    assert_ne!(kept(&engine), before_expire, "the expire stage moved no live block, so it proves nothing");
    agree(&engine, "after the expire stage");

    // DRAINED COMPACTION: the mover the periodic loop runs, over every sealed slab.
    //
    // The expired and emptied containers stay in the index as deleted, dirty entries until a dump
    // records their removal, and those entries keep their slab live; a drain has nothing of
    // theirs to move. So the index is dumped first, as a collection round dumps it before it
    // collects, and only then is every live block expected off the drained slabs.
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    agree(&engine, "after the index dump that records the removals");
    drop(engine);
    let engine = open(dir.path());
    agree(&engine, "reloaded after expiry");
    // Seal the slab the SHARD'S writer is filling and drain every slab but the one it fills next. The
    // store's legacy writer is not the one this shard appends through, so naming its slab as current
    // left the shard's own open slab in the drain set, and a pass rightly leaves the writer's slab
    // alone.
    engine.block_store().roll_slab_for_shard(1).unwrap();
    let current = engine
        .block_store()
        .writer_slab_for_shard(1)
        .unwrap()
        .expect("the shard's writer has a slab after the roll");
    let drain: std::collections::BTreeSet<u64> = engine
        .block_store()
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|slab| *slab != current)
        .collect();
    let live_on_drain = kept(&engine).keys().filter(|slab| drain.contains(slab)).count();
    assert!(live_on_drain > 0, "no live block on a drain slab, so the drain proves nothing");
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).expect("the drained pass");
    agree(&engine, "after a drained compaction");
    let left: Vec<u64> = kept(&engine).keys().copied().filter(|slab| drain.contains(slab)).collect();
    assert!(left.is_empty(), "the drained pass left live blocks on {left:?}");

    // BLOCK RECLAIM: rounds quarantine the drained slabs, then purge them once aged.
    let mut gone = false;
    for round in 0..64 {
        maintenance_cycle(&engine, false, true);
        agree(&engine, &format!("after block-reclaim round {round}"));
        let _ = engine
            .block_store()
            .backdate_delayed_destroy_stamps_for_test(crate::block_store::DELAYED_DESTROY_MIN_AGE_MS * 4);
        let present = engine.block_store().slab_ids().unwrap();
        let quarantined = engine.block_store().delayed_destroy_slab_ids().unwrap();
        if drain.iter().all(|slab| !present.contains(slab) && !quarantined.contains(slab)) {
            gone = true;
            break;
        }
    }
    assert!(gone, "block reclaim never purged the drained slabs, so the purge stage proves nothing");
    agree(&engine, "after the purge");
}
