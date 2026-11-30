// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COMPACTION PASS PINS THE BOUND SLABS WITHOUT LISTING THE STORE ROOT.
//!
//! A pass's pin set is the tally's live slabs UNION every slab the block store holds, the second
//! half being the safety net for a tally that under-counts. It used to be read by listing the
//! store root, inside the shard write hold that begins the pass: directory IO with every writer
//! of the shard waiting. It is now read from the durable namespace in memory.
//!
//! The first test pins that the in-memory set is a superset of the listing, before and after a
//! restart: the pin can only grow. The second pins that a pass lists no slab directory while it
//! holds the shard guard, with a positive control that shows a listing there IS counted.

use super::*;
use crate::engine::compaction::ShardGuardHeldForTest;
use crate::snapshot_probe;
use std::collections::BTreeSet;

const ROUTING_END: u32 = 1023;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: ROUTING_END, readonly: false,
        table_name: String::new(),
    }).status.ok);
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: Config { version: 2, async_storage: false, ..Config::default() },
    }).ok);
    engine
}

fn write_strings(engine: &TemporalEngine, prefix: &str, keys: usize) {
    for chunk in (0..keys).collect::<Vec<_>>().chunks(500) {
        let commands = chunk
            .iter()
            .map(|i| Command::StringSet { key: format!("{prefix}-{i}"), value: vec![*i as u8; 64] })
            .collect();
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    }
}

fn assert_bound_covers_listed(engine: &TemporalEngine, when: &str) -> usize {
    let listed: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    let bound: BTreeSet<u64> = engine.block_store.bound_slab_ids().into_iter().collect();
    assert!(!listed.is_empty(), "{when}: the store lists no slab, so this compares nothing");
    let missing: Vec<_> = listed.difference(&bound).collect();
    assert!(
        missing.is_empty(),
        "{when}: the listing holds slabs the namespace does not bind: {missing:?} (listed {listed:?}, bound {bound:?})"
    );
    listed.len()
}

/// THE SAFETY NET STAYS A SUPERSET. Every slab the root lists is in the bound set, with several
/// slabs rolled, and again after the store is reopened from disk.
#[test]
fn the_bound_slab_ids_cover_every_slab_the_root_lists() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine_at(dir.path());
        for round in 0..3 {
            write_strings(&engine, &format!("round-{round}"), 300);
            engine.block_store.roll_slab_for_shard(1).unwrap();
        }
        let listed = assert_bound_covers_listed(&engine, "before the restart");
        assert!(listed >= 3, "three rolls left {listed} slabs listed");
    }
    let engine = engine_at(dir.path());
    assert_bound_covers_listed(&engine, "after the restart");
}

/// THE CHANGE. A pass that begins and moves blocks lists no slab directory while it holds the
/// shard guard.
#[test]
fn a_compaction_pass_lists_no_slab_directory_under_the_shard_guard() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    write_strings(&engine, "key", 2_000);
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
    engine.block_store.roll_slab_for_shard(1).unwrap();

    // POSITIVE CONTROL: a listing taken inside a marked hold is counted as one under the guard.
    snapshot_probe::reset();
    {
        let _held = ShardGuardHeldForTest::enter();
        engine.block_store.slab_ids().unwrap();
    }
    engine.block_store.slab_ids().unwrap();
    let control = snapshot_probe::counts();
    assert_eq!(control.slab_dir_listings, 2, "the probe did not count both listings");
    assert_eq!(
        control.slab_dir_listings_under_shard_guard, 1,
        "a listing inside a marked shard hold was not counted as one under the guard"
    );

    // The pass must start on the tally (the branch that pinned by listing) and move blocks.
    let drain_refs = |engine: &TemporalEngine| {
        engine
            .shards
            .with_state(1, |shard| {
                let tally = &shard.expect("shard 1 is loaded").bucket_index.block_slab_live;
                assert!(tally.is_ready(), "the tally is not ready, so the pass would not start from it");
                drain.iter().map(|slab| tally.tally(*slab).block_refs).sum::<u64>()
            })
    };
    let before = drain_refs(&engine);
    assert!(before > 0, "the drain slabs hold no live block, so no pass would begin");

    snapshot_probe::reset();
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 200).expect("the pass failed");
    let pass = snapshot_probe::counts();
    assert_eq!(drain_refs(&engine), 0, "the pass left live blocks on the slabs it drained");
    assert_eq!(
        pass.slab_dir_listings_under_shard_guard, 0,
        "the pass listed the slab directory {} time(s) while it held the shard guard",
        pass.slab_dir_listings_under_shard_guard
    );
    println!(
        "pass moved {before} block refs; slab dir listings {} in all, {} under the shard guard",
        pass.slab_dir_listings, pass.slab_dir_listings_under_shard_guard
    );
}
