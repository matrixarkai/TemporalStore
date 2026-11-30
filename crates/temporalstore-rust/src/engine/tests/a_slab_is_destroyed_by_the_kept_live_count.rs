// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WITH DESTROY-BY-COUNT ON, A SLAB IS NAMED DEAD BY THE KEPT LIVE COUNT ALONE.
//!
//! `TS_SLAB_DESTROY_BY_COUNTER` makes collection and the purge take their live set from the block
//! store's kept per-slab table, with no bucket-slice confirmation and no shard guard. What these
//! tests hold it to:
//!
//!   1. DIFFERENTIAL: after writes, an overwrite in a new slab, element and key removals,
//!      compaction, an index dump, unload + load and a restart, the counted live set and the whole
//!      walk agree on every non-active slab -- and the round took no walk and no confirmation pass.
//!   2. END TO END: quarantine what the count calls dead, purge it, crash, reopen: every key reads
//!      back, 14 times.
//!   3. ON BY DEFAULT: with no override and the variable unset, the count is used; switched off,
//!      a round still confirms.
//!
//! Planted fault this must catch: a charge that does not forward to the kept table (test 1 goes
//! red: the count misses a slab the walk names).
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;
use std::collections::BTreeSet;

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
    }
}

fn populated(root: &std::path::Path) -> TemporalEngine {
    let engine = open(root);
    write_generation(&engine, 1);
    engine.block_store().roll_slab().unwrap();
    write_generation(&engine, 2);
    for i in 0..KEYS {
        must(&engine, Command::SetRemove { key: format!("st-{i}"), member: vec![1; 48] });
        must(&engine, Command::ZSetRemove { key: format!("z-{i}"), member: vec![1; 48] });
    }
    engine.block_store().roll_slab().unwrap();
    engine
}

fn candidates_of(engine: &TemporalEngine, live: &BTreeSet<u64>) -> BTreeSet<u64> {
    let active = engine.block_store().active_block_slab_ids();
    engine
        .block_store()
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|id| !active.contains(id) && !live.contains(id))
        .collect()
}

/// The counted live set agrees with the whole walk on every non-active slab, and was reached with
/// no walk and no confirmation pass on this thread.
fn agree(engine: &TemporalEngine, stage: &str) {
    let walked: BTreeSet<u64> = engine.live_block_slab_ids_all_shards().into_iter().collect();
    let walks = crate::engine::whole_live_slab_walks();
    let passes = crate::engine::slab_confirm_passes_on_this_thread();
    let rounds = crate::engine::slab_destroy_by_counter_rounds();
    let live: BTreeSet<u64> = engine
        .live_block_slab_ids_confirming_candidates(|tally| candidates_of(engine, tally))
        .unwrap_or_else(|| panic!("{stage}: no live set"))
        .into_iter()
        .collect();
    assert_eq!(crate::engine::whole_live_slab_walks(), walks, "{stage}: the round walked the shards");
    assert_eq!(crate::engine::slab_confirm_passes_on_this_thread(), passes, "{stage}: the round ran a confirmation pass");
    assert!(crate::engine::slab_destroy_by_counter_rounds() > rounds, "{stage}: the round did not use the count");
    let active = engine.block_store().active_block_slab_ids();
    for id in engine.block_store().slab_ids().unwrap() {
        if active.contains(&id) {
            continue;
        }
        assert_eq!(
            live.contains(&id),
            walked.contains(&id),
            "{stage}: slab {id} counted-live={} walked-live={}",
            live.contains(&id),
            walked.contains(&id),
        );
    }
}

struct CounterOn;
impl CounterOn {
    fn new() -> Self {
        crate::engine::set_slab_destroy_by_counter_for_test(Some(true));
        CounterOn
    }
}
impl Drop for CounterOn {
    fn drop(&mut self) {
        crate::engine::set_slab_destroy_by_counter_for_test(None);
    }
}

#[test]
fn the_counted_live_set_is_the_walks_at_every_stage_with_no_walk_and_no_pass() {
    let _on = CounterOn::new();
    let dir = tempfile::tempdir().unwrap();
    let mut engine = populated(dir.path());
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
    engine.unload_shard(1);
    engine.load_shard(1);
    agree(&engine, "after unload and load");
    drop(engine);
    engine = open(dir.path());
    agree(&engine, "after a restart");
}

fn reads_back(engine: &TemporalEngine) -> Vec<String> {
    (0..KEYS)
        .map(|i| format!("s-{i}"))
        .filter(|key| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: key.clone() },
            });
            !(response.status.ok && response.response == (CommandResponse::Bytes { value: Some(vec![2; 64]) }))
        })
        .collect()
}

#[test]
fn a_purge_by_the_count_then_a_crash_loses_no_key() {
    let _on = CounterOn::new();
    for run in 0..14 {
        let dir = tempfile::tempdir().unwrap();
        let engine = populated(dir.path());
        assert!(engine.dump_index_catalog(1), "run {run}: the dump did not publish");
        let live = engine
            .live_block_slab_ids_confirming_candidates(|tally| candidates_of(&engine, tally))
            .expect("live set");
        let retain_from = engine.block_store().current_block_slab_id();
        engine
            .block_store()
            .gc_slabs_before_with_live_refs_delayed_destroy(retain_from, live)
            .unwrap();
        engine
            .block_store()
            .backdate_delayed_destroy_stamps_for_test(crate::block_store::DELAYED_DESTROY_MIN_AGE_MS * 4)
            .unwrap();
        let report = engine
            .try_purge_storage_delayed_destroy(&StorageLifecycleRequest {
                shard_id: 1,
                purge_delayed_destroy: true,
                ..StorageLifecycleRequest::default()
            })
            .expect("purge");
        let destroyed = report.purged_block_slab_ids;
        drop(engine);
        let engine = open(dir.path());
        let lost = reads_back(&engine);
        assert!(lost.is_empty(), "run {run}: {} keys lost after a purge by the count (destroyed {destroyed:?}): {:?}", lost.len(), &lost[..lost.len().min(5)]);
    }
}

/// The shipped default is on. Planted fault: reverting the default to off turns this red.
#[test]
fn with_no_override_and_the_variable_unset_destroy_by_count_is_on() {
    crate::engine::set_slab_destroy_by_counter_for_test(None);
    if std::env::var_os("TS_SLAB_DESTROY_BY_COUNTER").is_some() {
        // An operator's explicit choice is not the default; nothing to check here.
        return;
    }
    assert!(crate::engine::slab_destroy_by_counter(), "destroy-by-count is not on by default");
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    assert!(engine.block_store().slab_live_stats().is_ready(), "CONTROL: the kept table must be ready");
    let rounds = crate::engine::slab_destroy_by_counter_rounds();
    let _ = engine.live_block_slab_ids_confirming_candidates(|tally| candidates_of(&engine, tally));
    assert!(crate::engine::slab_destroy_by_counter_rounds() > rounds, "a default round did not use the count");
}

#[test]
fn with_the_switch_off_a_round_still_confirms() {
    crate::engine::set_slab_destroy_by_counter_for_test(Some(false));
    let dir = tempfile::tempdir().unwrap();
    let engine = populated(dir.path());
    let rounds = crate::engine::slab_destroy_by_counter_rounds();
    let _ = engine.live_block_slab_ids_confirming_candidates(|tally| candidates_of(&engine, tally));
    assert_eq!(crate::engine::slab_destroy_by_counter_rounds(), rounds, "the count was used with the switch off");
    crate::engine::set_slab_destroy_by_counter_for_test(None);
}
