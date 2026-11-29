// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE RECLAIM PLAN COPIES THE DIRTY BUCKETS IN SLICES, ONE READ OF THE SHARD PER SLICE.
//!
//! The plan needs the claim and the live blocks of every dirty bucket. On a freshly written shard
//! every bucket is dirty, so a single read copied every live block of the shard while its writers
//! waited. The copy is now cut into slices of `PLAN_INPUT_BUCKETS_PER_HOLD` buckets.
//!
//! The first test requires every slice to stay within the cap, the slices to cover every dirty
//! bucket exactly once, and the sliced inputs to equal the inputs copied in one read, field by
//! field, at each state a dump cycle passes through. Its control requires enough dirty buckets for
//! at least three slices, so a pass cannot come from a shard that fits in one.
//!
//! The second test changes the shard between slices. A bucket dumped after the dirty set was
//! taken must be left out, and a bucket written after it must keep the claim it had when its
//! slice was read.
#![allow(clippy::all)]
use super::*;
use crate::engine::storage_reporting::{PLAN_INPUT_BUCKETS_PER_HOLD, PLAN_SLICE_SIZES_FOR_TEST};
use std::collections::BTreeMap;

const SHARD: u64 = 1;
const KEYS: usize = 4_000;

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
                config: crate::control::Config {
                    version: 2,
                    async_storage: true,
                    ..Default::default()
                },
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
                key: format!("slice-{index:05}"),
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

/// Builds the sliced inputs, checks every slice against the cap and the slices against the dirty
/// set, and requires the inputs to equal the one-read copy. Returns the dirty bucket count.
fn sliced_equals_one_read(engine: &TemporalEngine, state: &str) -> usize {
    PLAN_SLICE_SIZES_FOR_TEST.with(|sizes| sizes.borrow_mut().clear());
    let sliced = engine.dirty_bucket_plan_inputs(SHARD);
    let sizes = PLAN_SLICE_SIZES_FOR_TEST.with(|sizes| sizes.borrow().clone());
    let whole = engine.dirty_bucket_plan_inputs_in_one_read(SHARD);
    let dirty = whole.claims.len();
    assert!(
        sizes.iter().all(|&size| size <= PLAN_INPUT_BUCKETS_PER_HOLD),
        "{state}: a slice copied more than {PLAN_INPUT_BUCKETS_PER_HOLD} buckets under one read: {sizes:?}"
    );
    assert_eq!(
        sizes.iter().sum::<usize>(),
        dirty,
        "{state}: the slices do not cover the dirty set once"
    );
    assert_eq!(
        sizes.len(),
        dirty.div_ceil(PLAN_INPUT_BUCKETS_PER_HOLD),
        "{state}: slice count"
    );
    assert_eq!(sliced.claims, whole.claims, "{state}: claims");
    assert_eq!(sliced.summaries, whole.summaries, "{state}: summaries");
    assert_eq!(sliced.digests, whole.digests, "{state}: digests");
    assert_eq!(
        sliced.bucket_node_count, whole.bucket_node_count,
        "{state}: bucket node count"
    );
    dirty
}

#[test]
fn the_reclaim_plan_copies_at_most_its_cap_of_dirty_buckets_under_one_read() {
    let dir = tempfile::tempdir().unwrap();
    let engine = async_engine(dir.path());

    write(&engine, 0..KEYS, 0);
    let first = sliced_equals_one_read(&engine, "nothing dumped");
    // CONTROL: enough dirty buckets that the one-read copy would exceed the cap several times over.
    assert!(
        first > 2 * PLAN_INPUT_BUCKETS_PER_HOLD,
        "only {first} dirty buckets: the fixture does not need three slices"
    );

    cycle(&engine, first / 3);
    let second = sliced_equals_one_read(&engine, "after a capped dump");
    assert!(
        second > 0 && second < first,
        "{second} dirty after a capped dump of {first}"
    );

    write(&engine, KEYS / 2..KEYS / 2 + 600, 1);
    sliced_equals_one_read(&engine, "writes after a capped dump");

    cycle(&engine, 1_000_000);
    sliced_equals_one_read(&engine, "after a full dump");
}

#[test]
fn a_bucket_dumped_between_slices_is_left_out_and_a_written_one_keeps_its_claim() {
    let dir = tempfile::tempdir().unwrap();
    let engine = async_engine(dir.path());
    write(&engine, 0..KEYS, 0);
    let before = engine.dirty_bucket_plan_inputs_in_one_read(SHARD);
    let dirty: Vec<u32> = before.claims.keys().copied().collect();
    assert!(
        dirty.len() > PLAN_INPUT_BUCKETS_PER_HOLD,
        "{} dirty buckets",
        dirty.len()
    );

    // Dump everything, then write again into a few keys: most buckets are now clean, a few are dirty
    // with NEW claims. Read the slices as the plan would have after taking the old dirty set.
    cycle(&engine, 1_000_000);
    write(&engine, 0..50, 1);
    let mut claims = BTreeMap::new();
    for slice in dirty.chunks(PLAN_INPUT_BUCKETS_PER_HOLD) {
        let (slice_claims, _listing) = engine
            .shards
            .with_state(SHARD, |shard| {
                shard
                    .map(|shard| crate::engine::storage_reporting::capture_plan_slice(shard, slice))
            })
            .expect("the shard is loaded");
        claims.extend(slice_claims);
    }
    let now = engine.dirty_bucket_plan_inputs_in_one_read(SHARD);
    // Every bucket the slices kept is dirty now, with the claim it has now.
    for (bucket, claim) in &claims {
        assert_eq!(
            now.claims.get(bucket),
            Some(claim),
            "bucket {bucket}: a slice kept a stale claim"
        );
    }
    // Every old dirty bucket that is dirty now was kept; the clean ones were left out.
    let kept_expected: BTreeMap<u32, (u64, u64)> = now
        .claims
        .iter()
        .filter(|(bucket, _)| dirty.contains(bucket))
        .map(|(bucket, claim)| (*bucket, *claim))
        .collect();
    assert_eq!(
        claims, kept_expected,
        "the slices did not follow the shard's current dirty set"
    );
    assert!(
        claims.len() < dirty.len(),
        "the dump cleaned no bucket, so nothing was tested"
    );
    assert!(
        !claims.is_empty(),
        "the second write dirtied no old bucket, so nothing was tested"
    );
}
