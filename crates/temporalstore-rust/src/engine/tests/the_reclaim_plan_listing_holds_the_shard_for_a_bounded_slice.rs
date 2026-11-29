// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE RECLAIM PLAN LISTS THE DIRTY BUCKETS IN BOUNDED READS OF THE SHARD, AND THE PIECES ADD UP TO
//! THE LISTING ONE READ WOULD HAVE TAKEN.
//!
//! A read of the shard blocks every writer on it. While a store is being written nearly every
//! bucket is dirty, so one read that listed every dirty bucket's blocks held the writers for a walk
//! of the whole store. The plan now lists at most `PLAN_LISTING_ENTRIES_PER_HOLD` blocks per read.
//! This checks the bound at two store sizes, that the number of reads grows with the store while
//! the largest read does not, and that the summaries and digests are exactly those of one read.
#![allow(clippy::all)]
use super::*;
use std::sync::atomic::Ordering;

const SHARD: u64 = 1;

fn seeded(root: &std::path::Path, keys: usize) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    engine.load_shard(SHARD);
    for index in 0..keys {
        let scattered = (index as u64).wrapping_mul(2_654_435_761) & 0xffff_ffff;
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("hold-{scattered:010}"), value: vec![b'v'; 128] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    engine
}

/// The listing as it was taken before: every dirty bucket in ONE read, timed.
fn one_read(engine: &TemporalEngine) -> (String, String, u64, f64) {
    let (start, end) = {
        let infos = engine.infos.read().expect("info lock poisoned");
        let info = infos.get(&SHARD).cloned();
        (
            info.as_ref().map(|info| info.start_routing_bucket).unwrap_or_default(),
            info.as_ref().map(|info| info.end_routing_bucket).unwrap_or(u32::MAX),
        )
    };
    let (listing, blocks, held_ms) = engine.shards.with_state(SHARD, |shard| {
        let shard = shard.expect("shard loaded");
        let held = std::time::Instant::now();
        let claims = crate::engine::storage_reporting::dirty_bucket_claims(shard);
        let dirty: BTreeSet<u32> = claims.keys().copied().collect();
        let blocks = dirty
            .iter()
            .filter_map(|bucket| shard.bucket_index.bucket_map.get(bucket))
            .map(|node| node.block_index.len() as u64)
            .sum::<u64>();
        let listing = crate::engine::storage_reporting::capture_live_listing_for(shard, &dirty);
        (listing, blocks, held.elapsed().as_secs_f64() * 1e3)
    });
    let (summaries, digests) =
        crate::engine::storage_reporting::build_summaries_and_digests(SHARD, listing, start, end, true);
    (format!("{summaries:?}"), format!("{digests:?}"), blocks, held_ms)
}

#[test]
fn the_reclaim_plan_listing_holds_the_shard_for_a_bounded_slice_and_adds_up_to_one_listing() {
    let mut largest_hold = Vec::new();
    let mut holds = Vec::new();
    for keys in [3_000usize, 20_000] {
        let root = tempfile::tempdir().expect("tempdir");
        let engine = seeded(root.path(), keys);
        let (one_summaries, one_digests, blocks, one_read_ms) = one_read(&engine);

        crate::engine::PLAN_LISTING_HOLDS.store(0, Ordering::Relaxed);
        crate::engine::PLAN_LISTING_MAX_ENTRIES_PER_HOLD.store(0, Ordering::Relaxed);
        crate::engine::PLAN_LISTING_MAX_HOLD_NANOS.store(0, Ordering::Relaxed);
        let inputs = engine.dirty_bucket_plan_inputs(SHARD);
        let taken = crate::engine::PLAN_LISTING_HOLDS.load(Ordering::Relaxed);
        let widest = crate::engine::PLAN_LISTING_MAX_ENTRIES_PER_HOLD.load(Ordering::Relaxed);
        let longest_ms = crate::engine::PLAN_LISTING_MAX_HOLD_NANOS.load(Ordering::Relaxed) as f64 / 1e6;
        println!(
            "  {keys} keys: {blocks} dirty blocks; one read {one_read_ms:.2} ms; bounded: {taken} reads, \
             widest {widest} blocks, longest {longest_ms:.2} ms"
        );

        assert!(blocks > 0, "{keys} keys: the fixture left no dirty block, so nothing was listed");
        assert!(inputs.moved.is_empty(), "{keys} keys: nothing wrote during the plan, yet {:?} moved", inputs.moved);
        assert!(
            widest <= crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD as u64,
            "{keys} keys: one read listed {widest} blocks, over the bound of {}",
            crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD
        );
        assert!(
            taken >= blocks.div_ceil(crate::engine::PLAN_LISTING_ENTRIES_PER_HOLD as u64),
            "{keys} keys: {blocks} blocks were listed in {taken} reads, fewer than the bound allows"
        );
        assert_eq!(format!("{:?}", inputs.summaries), one_summaries, "{keys} keys: the summaries differ from one read's");
        assert_eq!(format!("{:?}", inputs.digests), one_digests, "{keys} keys: the digests differ from one read's");
        largest_hold.push(widest);
        holds.push(taken);
    }
    assert!(holds[1] > holds[0], "the number of reads did not grow with the store: {holds:?}");
}
