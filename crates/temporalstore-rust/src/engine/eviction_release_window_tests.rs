// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! ONE EVICTION BATCH TAKES THE SHARD WRITE GUARD ONCE TO RELEASE, AND SELECTS UNDER A READ GUARD.
//!
//! A batch selects its victims under a read guard (the sampler's state is the shard owner's, not
//! the shard state's), dumps the dirty ones outside every shard guard, and releases in a single
//! write window. The counters read here are charged INSIDE that window and inside the selection
//! guard, so a batch that took a second release window, or selected under a write guard, moves
//! them. The fixture is chosen so the batch has every reason to take more than one: its one victim
//! is dirty, is not an inline string block, and is released only after the dump clears it.

use super::*;
use crate::types::{Command, ExecuteRequest};

#[test]
fn a_dirty_batch_releases_in_one_write_window_and_selects_under_a_read_guard() {
    const TENANT: u64 = 7;
    const NODE: u64 = 4_242;
    let _physical = crate::engine::value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.use_sampled_eviction_for_test();
    let node = serde_json::from_value(serde_json::json!({
        "node_hash": NODE, "canonical_name": "node", "l0": "a summary",
    }))
    .unwrap();
    assert!(engine
        .execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(node) },
        })
        .status
        .ok);
    let key = crate::engine::context::context_node_key(TENANT, NODE);
    let bucket = engine.routing_bucket_for_key(1, &key);
    // The precondition that gives the batch a dump to run between selection and release.
    engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(node.dirty() && node.in_memory());
        assert!(!storage_bucket_internals::releasable_while_dirty(node));
    });

    EVICTION_RELEASE_WINDOWS.with(|count| count.set(0));
    EVICTION_RELEASE_RETRY_LOCKS.with(|count| count.set(0));
    EVICTION_SELECTION_READ_GUARDS.with(|count| count.set(0));
    EVICTION_SELECTION_UNDER_WRITE_GUARD.with(|count| count.set(0));
    let report = engine.apply_storage_eviction(1, 0, 1, true, false);

    // The batch did what it is measured doing: a dirty victim, dumped, then released.
    assert_eq!(report.selected_victims.len(), 1, "{report:?}");
    assert_eq!(report.selected_victims[0].routing_bucket, bucket);
    assert_eq!(report.dump_manifest_ids.len(), 1, "the dirty victim was not dumped: {report:?}");
    assert_eq!(report.bucket_index_buckets_released, 1, "{report:?}");
    assert_eq!(report.bucket_index_release_refused, 0, "{report:?}");

    EVICTION_SELECTION_READ_GUARDS.with(|count| {
        assert_eq!(count.get(), 1, "selection did not run exactly once under the read guard")
    });
    EVICTION_SELECTION_UNDER_WRITE_GUARD.with(|count| {
        assert_eq!(count.get(), 0, "selection ran while a shard write guard was held")
    });
    EVICTION_RELEASE_WINDOWS.with(|count| {
        assert_eq!(count.get(), 1, "the batch took the shard write guard to release more than once")
    });
    // The dump ran BEFORE the release, so the inline pass already saw the bucket clean and
    // released it; the strict pass had nothing left to try.
    EVICTION_RELEASE_RETRY_LOCKS.with(|count| assert_eq!(count.get(), 0));

    // The released bucket reads back.
    engine.cache().invalidate_shard(1).unwrap();
    let read = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetNode { tenant_hash: TENANT, node_hash: NODE },
    });
    assert!(read.status.ok, "{:?}", read.status);
    assert!(format!("{:?}", read.response).contains("a summary"), "{:?}", read.response);
}

/// The sampler is the shard incarnation's own: installing a state (what a load or a reload does)
/// builds a fresh one, so a pass after it starts from the top rather than from a cursor the
/// previous incarnation left -- the same reset it had as a `#[serde(skip)]` field of the state.
#[test]
fn a_reloaded_shard_starts_with_a_fresh_sampler() {
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.use_sampled_eviction_for_test();
    for index in 0..64 {
        assert!(engine
            .execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("key-{index}"), value: vec![1; 32] },
            })
            .status
            .ok);
    }
    let selection = engine.sampled_eviction_victims(1, 1, &BTreeMap::new());
    assert!(!selection.victims.is_empty(), "the fixture selected nothing");
    let before = engine.shards.handle(1).unwrap();
    assert!(before.lock_evict_sampler().last_pass_ms > 0, "the pass left no state to reset");

    let replacement = engine.shards.with_state(1, |state| state.unwrap().clone());
    let retired = engine.shards.install(1, replacement);
    assert!(retired.is_some());
    let after = engine.shards.handle(1).unwrap();
    assert!(!before.same_incarnation(&after), "the install did not build a new owner");
    {
        let sampler = after.lock_evict_sampler();
        assert_eq!((sampler.cursor, sampler.pool.len(), sampler.last_pass_ms), (None, 0, 0));
    }
    // The retired incarnation keeps its own state and cannot reach the replacement's.
    assert!(before.lock_evict_sampler().last_pass_ms > 0);
    drop(retired);
}
