// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DELAYED DESTROY USES THE GRACE IT IS GIVEN, AND NEVER DESTROYS A LIVE SLAB AT ANY AGE.
//!
//!   1. At the store: a mature quarantine holding one live and one dead slab destroys the dead one
//!      and restores the live one. Its companion arms `PLANT_SKIP_LIVE_RECHECK` and the live slab
//!      is destroyed with the dead one.
//!   2. Through the engine, with a grace of 0 and the purge on: a dead slab is destroyed at once,
//!      a live slab sitting in the same quarantine is restored, and after a reopen every key reads
//!      back. The control asks for the default day: nothing is destroyed, and the live slab is
//!      still restored.

use super::destroy_plants;
use super::*;
use crate::engine::reports::StorageLifecycleRequest;
use crate::engine::TemporalEngine;
use crate::types::{Command, CommandResponse, ExecuteRequest};
use std::collections::BTreeSet;

/// Ages every quarantined slab past the default grace through the arrival the purge reads.
fn mature_quarantine(store: &BlockStore) {
    store.age_quarantine_for_reclaim_test(
        now_unix_ms().saturating_sub(DELAYED_DESTROY_MIN_AGE_MS + 1_000),
    );
}

struct StoreRound {
    purged: Vec<u64>,
    restored: Vec<u64>,
    live_slab_after: Option<Vec<u8>>,
}

/// Slab 0 is still read, slab 1 is dead, slab 2 is current. The collector quarantines 0 and 1,
/// both age past the grace, and the purge is told 0 and 2 are live.
fn purge_a_mature_quarantine_holding_a_live_slab() -> StoreRound {
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::new(dir.path());
    store.install_slab(0, b"still read").unwrap();
    store.install_slab(1, b"dead").unwrap();
    store.install_slab(2, b"current").unwrap();
    store.gc_slabs_before_with_live_refs_delayed_destroy(2, [2]).unwrap();
    assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![0, 1], "DENOMINATOR: two quarantined slabs");
    mature_quarantine(&store);
    let report = store
        .purge_delayed_destroy_slabs_checked(DELAYED_DESTROY_MIN_AGE_MS, [0, 2])
        .unwrap();
    StoreRound {
        purged: report.purged_block_slab_ids,
        restored: report.restored_block_slab_ids,
        live_slab_after: store.read_slab(0).ok(),
    }
}

#[test]
fn a_slab_still_live_at_its_age_is_restored_and_not_destroyed() {
    let round = purge_a_mature_quarantine_holding_a_live_slab();
    assert_eq!(round.purged, vec![1], "only the dead slab is destroyed");
    assert_eq!(round.restored, vec![0], "the live slab goes back into the store");
    assert_eq!(round.live_slab_after.as_deref(), Some(&b"still read"[..]), "and reads back");
}

#[test]
fn a_slab_still_live_at_its_age_is_restored_and_not_destroyed_goes_red_under_its_plant() {
    let _plant = destroy_plants::Armed::new(&destroy_plants::PLANT_SKIP_LIVE_RECHECK);
    let round = purge_a_mature_quarantine_holding_a_live_slab();
    assert_eq!(round.purged, vec![0, 1], "with the re-check skipped, the live slab is destroyed too");
    assert!(round.live_slab_after.is_none(), "and can no longer be read");
}

const KEYS: u64 = 24;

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

fn set_all(engine: &TemporalEngine, prefix: &str, byte: u8) {
    for i in 0..KEYS {
        must(engine, Command::StringSet { key: format!("{prefix}-{i}"), value: vec![byte; 64] });
    }
}

/// Keys whose value is not the expected one after a reopen.
fn lost(engine: &TemporalEngine) -> Vec<String> {
    let expect = [("overwritten", 2u8), ("kept", 7u8)];
    expect
        .iter()
        .flat_map(|(prefix, byte)| (0..KEYS).map(move |i| (format!("{prefix}-{i}"), *byte)))
        .filter(|(key, byte)| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key.clone() },
            });
            !(response.status.ok
                && response.response == (CommandResponse::Bytes { value: Some(vec![*byte; 64]) }))
        })
        .map(|(key, _)| key)
        .collect()
}

struct EngineRound {
    dead: BTreeSet<u64>,
    live: BTreeSet<u64>,
    purged: BTreeSet<u64>,
    restored: BTreeSet<u64>,
    lost: Vec<String>,
}

/// One slab whose values were all overwritten (dead), one whose values are never touched again
/// (live), both quarantined by a collector that ignored liveness. Then one purge with `grace_ms`,
/// repeated while a confirmation pass is still in flight, and a reopen.
fn quarantine_a_live_and_a_dead_slab_then_purge(grace_ms: u64) -> EngineRound {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set_all(&engine, "overwritten", 1);
    engine.block_store().roll_slab_for_shard(1).unwrap();
    set_all(&engine, "kept", 7);
    engine.block_store().roll_slab_for_shard(1).unwrap();
    set_all(&engine, "overwritten", 2);
    engine.block_store().roll_slab_for_shard(1).unwrap();
    assert!(engine.dump_index_catalog(1), "the dump did not publish");
    let live_now: BTreeSet<u64> = engine.live_block_slab_ids_all_shards().into_iter().collect();
    let retain_from = engine.block_store().writer_slab_for_shard(1).unwrap().unwrap();
    // Simulate an old quarantine made before live-byte accounting was
    // available. Restore both sources before the purge makes its decision.
    let store = engine.block_store();
    let live_stats = store.slab_live_stats();
    live_stats.set_withheld_for_test(true);
    let published = store.catalog().live_block_bytes.take();
    engine
        .block_store()
        .gc_slabs_before_with_live_refs_delayed_destroy(retain_from, std::iter::empty())
        .unwrap();
    store.catalog().live_block_bytes = published;
    live_stats.set_withheld_for_test(false);
    let quarantined: BTreeSet<u64> = engine.block_store().delayed_destroy_slab_ids().unwrap().into_iter().collect();
    let live: BTreeSet<u64> = quarantined.intersection(&live_now).copied().collect();
    let dead: BTreeSet<u64> = quarantined.difference(&live_now).copied().collect();
    assert!(!live.is_empty(), "DENOMINATOR: a live slab is quarantined ({quarantined:?}, live {live_now:?})");
    assert!(!dead.is_empty(), "DENOMINATOR: a dead slab is quarantined ({quarantined:?}, live {live_now:?})");
    let request = StorageLifecycleRequest {
        shard_id: 1,
        purge_delayed_destroy: true,
        block_gc_delayed_destroy_grace_ms: grace_ms,
        ..StorageLifecycleRequest::default()
    };
    let mut purged = BTreeSet::new();
    let mut restored = BTreeSet::new();
    for _ in 0..16 {
        let report = engine.try_purge_storage_delayed_destroy(&request).expect("purge");
        purged.extend(report.purged_block_slab_ids);
        restored.extend(report.restored_block_slab_ids);
        if report.examined_block_slabs > 0 {
            break;
        }
    }
    drop(engine);
    let engine = open(dir.path());
    EngineRound { dead, live, purged, restored, lost: lost(&engine) }
}

#[test]
fn a_grace_of_zero_destroys_a_dead_slab_at_once_and_still_restores_a_live_one() {
    let round = quarantine_a_live_and_a_dead_slab_then_purge(0);
    assert_eq!(round.purged, round.dead, "a grace of 0 destroys every dead quarantined slab at once");
    assert_eq!(round.restored, round.live, "and restores every live one");
    assert!(round.lost.is_empty(), "{} keys lost after the purge and a reopen: {:?}", round.lost.len(), round.lost);
}

#[test]
fn the_default_grace_destroys_nothing_young_and_still_restores_a_live_slab() {
    let round = quarantine_a_live_and_a_dead_slab_then_purge(
        crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
    );
    assert!(round.purged.is_empty(), "nothing in a fresh quarantine is a day old: {:?}", round.purged);
    assert_eq!(round.restored, round.live, "a live slab is restored at any age");
    assert!(round.lost.is_empty(), "{} keys lost after the purge and a reopen: {:?}", round.lost.len(), round.lost);
}
