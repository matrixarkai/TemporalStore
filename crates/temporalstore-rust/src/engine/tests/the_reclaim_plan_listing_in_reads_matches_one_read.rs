// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE LISTING TAKEN IN BOUNDED READS EQUALS THE LISTING ONE READ TAKES, AT EVERY STATE A DUMP CYCLE
//! PASSES THROUGH; AND A DUMP THAT LANDS BETWEEN TWO READS REFUSES THE ROUND.
//!
//! The bound is lowered for the test so a few thousand keys need several reads. At four states --
//! nothing dumped, a capped dump, writes after it, a full dump -- the claims, summaries, digests
//! and node count must be exactly those of one read, no read may list more than the bound, and
//! when the dirty blocks exceed twice the bound the listing must have taken at least three reads.
//! Then a full dump and fresh writes are run BETWEEN two reads: the buckets the dump cleaned moved
//! under the listing, so they come back in `moved` and the plan refuses the round.
#![allow(clippy::all)]
use super::*;
use crate::engine::storage_lifecycle_methods::ReclaimPlanScope;
use std::sync::atomic::Ordering;

const SHARD: u64 = 1;
const KEYS: usize = 4_000;
const CAP: usize = 256;

fn async_engine(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: SHARD,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok
    );
    engine
}

fn write(engine: &TemporalEngine, range: std::ops::Range<usize>, generation: usize) {
    for index in range {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet {
                key: format!("reads-{index:05}"),
                value: format!("value-{index}-{generation}").repeat(5).into_bytes(),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn cycle(engine: &TemporalEngine, cap: usize) {
    let request: StorageManagerCycleRequest = serde_json::from_str(&format!(
        r#"{{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0,"max_dump_buckets_per_round":{cap}}}"#
    ))
    .expect("the cycle request parses");
    engine.run_storage_manager_cycle(request);
}

/// What one read of the shard gives, built the way the plan builds it.
fn one_read(engine: &TemporalEngine) -> (String, String, String, usize, u64) {
    let (start, end) = {
        let infos = engine.infos.read().expect("info lock poisoned");
        let info = infos.get(&SHARD).cloned();
        (
            info.as_ref().map(|info| info.start_routing_bucket).unwrap_or_default(),
            info.as_ref().map(|info| info.end_routing_bucket).unwrap_or(u32::MAX),
        )
    };
    let (claims, listing, nodes, blocks) = engine.shards.with_state(SHARD, |shard| {
        let shard = shard.expect("shard loaded");
        let claims = crate::engine::storage_reporting::dirty_bucket_claims(shard);
        let dirty: BTreeSet<u32> = claims.keys().copied().collect();
        let blocks = dirty
            .iter()
            .filter_map(|bucket| shard.bucket_index.bucket_map.get(bucket))
            .map(|node| node.block_index.len() as u64)
            .sum::<u64>();
        let listing = crate::engine::storage_reporting::capture_live_listing_for(shard, &dirty);
        (claims, listing, shard.bucket_index.bucket_map.len(), blocks)
    });
    let (summaries, digests) =
        crate::engine::storage_reporting::build_summaries_and_digests(SHARD, listing, start, end, true);
    let summaries = match crate::engine::bucket_dump_io::latest_bucket_dump_manifest_shared_at(&engine.index_dir, SHARD) {
        Some(manifest) => crate::engine::storage_reporting::merge_last_dump_sequence(summaries, &manifest),
        None => summaries,
    };
    (format!("{claims:?}"), format!("{summaries:?}"), format!("{digests:?}"), nodes, blocks)
}

fn compare(engine: &TemporalEngine, state: &str) -> u64 {
    let (claims, summaries, digests, nodes, blocks) = one_read(engine);
    crate::engine::PLAN_LISTING_HOLDS.store(0, Ordering::Relaxed);
    crate::engine::PLAN_LISTING_MAX_ENTRIES_PER_HOLD.store(0, Ordering::Relaxed);
    let inputs = engine.dirty_bucket_plan_inputs(SHARD);
    let reads = crate::engine::PLAN_LISTING_HOLDS.load(Ordering::Relaxed);
    let widest = crate::engine::PLAN_LISTING_MAX_ENTRIES_PER_HOLD.load(Ordering::Relaxed);
    println!("  {state}: {blocks} dirty blocks, {reads} reads, widest {widest}");
    assert!(inputs.moved.is_empty(), "{state}: nothing wrote, yet {:?} moved", inputs.moved);
    assert!(inputs.late_claims.is_empty(), "{state}: nothing wrote, yet late claims {:?}", inputs.late_claims);
    assert_eq!(format!("{:?}", inputs.claims), claims, "{state}: claims");
    assert_eq!(format!("{:?}", inputs.summaries), summaries, "{state}: summaries");
    assert_eq!(format!("{:?}", inputs.digests), digests, "{state}: digests");
    assert_eq!(inputs.bucket_node_count, nodes, "{state}: bucket node count");
    assert!(widest <= CAP as u64, "{state}: one read listed {widest} blocks, over the bound of {CAP}");
    if blocks > 2 * CAP as u64 {
        assert!(reads >= 3, "{state}: {blocks} blocks over a bound of {CAP} were listed in {reads} reads");
    }
    blocks
}

#[test]
fn the_listing_in_bounded_reads_equals_one_read_at_every_state_of_a_dump_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let engine = async_engine(dir.path());
    crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD_FOR_TEST.with(|cap| cap.set(Some(CAP)));

    write(&engine, 0..KEYS, 0);
    let first = compare(&engine, "nothing dumped");
    // CONTROL: enough dirty blocks that the bound forces at least three reads.
    assert!(first > 2 * CAP as u64, "only {first} dirty blocks, under twice the bound");
    cycle(&engine, 64);
    compare(&engine, "after a capped dump");
    write(&engine, 0..KEYS / 8, 1);
    compare(&engine, "writes after the capped dump");
    cycle(&engine, 1_000_000);
    compare(&engine, "after a full dump");

    crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD_FOR_TEST.with(|cap| cap.set(None));
}

#[test]
fn a_dump_between_two_reads_moves_the_buckets_it_cleaned_and_refuses_the_round() {
    let dir = tempfile::tempdir().unwrap();
    let engine = std::sync::Arc::new(async_engine(dir.path()));
    crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD_FOR_TEST.with(|cap| cap.set(Some(CAP)));
    write(&engine, 0..KEYS, 0);
    let dirty_before = engine.shards.with_state(SHARD, |shard| {
        crate::engine::storage_reporting::dirty_bucket_claims(shard.expect("shard loaded")).len()
    });

    // Between the first and second read: a full dump, then a few keys written again.
    let peer = engine.clone();
    let mut fired = false;
    crate::engine::BETWEEN_PLAN_LISTING_HOLDS.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            if !fired {
                fired = true;
                cycle(&peer, 1_000_000);
                write(&peer, 0..16, 1);
            }
        }));
    });
    let plan = engine.storage_wal_reclaim_plan_in(SHARD, Vec::new(), Vec::new(), ReclaimPlanScope::DirtyBuckets);
    crate::engine::BETWEEN_PLAN_LISTING_HOLDS.with(|slot| *slot.borrow_mut() = None);
    crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD_FOR_TEST.with(|cap| cap.set(None));

    let dirty_after = engine.shards.with_state(SHARD, |shard| {
        crate::engine::storage_reporting::dirty_bucket_claims(shard.expect("shard loaded")).len()
    });
    println!(
        "  dirty before {dirty_before}, after the dump and rewrite {dirty_after}; plan: safe {} missing {} blockers {:?}",
        plan.safe_to_reclaim,
        plan.missing_bucket_generations.len(),
        plan.blocker_reasons
    );
    // CONTROL: the dump cleaned buckets, so the shard did move under the listing.
    assert!(dirty_after < dirty_before, "the dump cleaned nothing: {dirty_before} -> {dirty_after}");
    assert!(!plan.missing_bucket_generations.is_empty(), "no bucket was counted as moved");
    assert!(!plan.safe_to_reclaim, "the plan stayed safe to reclaim while the shard moved under its listing");
    assert!(
        plan.blocker_reasons.iter().any(|reason| reason == "slot_generation_without_durable_dump"),
        "the refusal was not the missing-generation term: {:?}",
        plan.blocker_reasons
    );
}
