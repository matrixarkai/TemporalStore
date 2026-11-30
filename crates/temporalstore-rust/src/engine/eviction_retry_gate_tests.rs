// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE EVICTION RETRY TAKES A SECOND SHARD WRITE GUARD ONLY WHEN IT COULD RELEASE SOMETHING.
//!
//! An eviction round releases its victims inline first. The retry that follows runs the stricter
//! pass, which can release a victim the inline pass refused only after a dump cleared it, or when
//! the inline pass refused it for model-map disagreement. These pin both sides: no dump and no
//! such refusal takes no second guard and keeps the first refusal; a model-map refusal still runs
//! the retry, and the retry releases, and the value reads back across a reopen.

use super::*;
use crate::types::{Command, CommandResponse, ExecuteRequest};
use std::sync::Arc;

fn engine_at(path: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(1 << 20, path.join("cache"), path.join("blocks"), path.join("indexes"))
}

fn put_node(engine: &TemporalEngine, text: &str) {
    let node = serde_json::from_value(serde_json::json!({
        "node_hash": 7,
        "canonical_name": text,
        "l0": text,
    }))
    .unwrap();
    assert!(engine
        .execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::ContextUpsertNode { tenant_hash: 1, node: Box::new(node) },
        })
        .status
        .ok);
}

/// NO DUMP, NO MODEL-MAP REFUSAL: NO SECOND GUARD. The victim is refused inline (a context node
/// block is not a kind a release can rebuild), nothing could change that, so the round must not
/// take a second write guard, and it still reports the refusal.
#[test]
fn no_dump_preserves_first_refusal_without_a_retry_lock() {
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    engine.load_shard(1);
    put_node(&engine, "initial value");
    EVICTION_RELEASE_RETRY_LOCKS.with(|count| count.set(0));
    let report = engine.apply_storage_eviction(1, 0, 1, false, false);
    assert!(!report.selected_victims.is_empty(), "the round chose no victim, so it measures nothing");
    assert_eq!(report.bucket_index_buckets_released, 0, "{report:?}");
    assert!(report.bucket_index_release_refused > 0, "the inline refusal was dropped: {report:?}");
    EVICTION_RELEASE_RETRY_LOCKS.with(|count| {
        assert_eq!(count.get(), 0, "a round that could release nothing more took a second write guard")
    });
    engine.cache().invalidate_shard(1).unwrap();
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ContextGetNode { tenant_hash: 1, node_hash: 7 },
    });
    assert!(response.status.ok, "{:?}", response.status);
    assert!(matches!(response.response, CommandResponse::ContextNode { node: Some(node), .. }
        if node.canonical_name == "initial value" && node.l0 == "initial value"));
}

/// A MODEL-MAP REFUSAL STILL RUNS THE RETRY, AND THE RETRY RELEASES. Two block handles in one
/// bucket state the same identity, which only the inline pass refuses. The stricter pass releases
/// the bucket, and the value reads back, before and after a reopen.
#[test]
fn inline_identity_refusal_still_runs_the_productive_noninline_fallback() {
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    engine.load_shard(1);
    assert!(engine
        .execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: "inline-victim".into(),
                value: b"actual String bytes".to_vec(),
            },
        })
        .status
        .ok);
    engine.create_bucket_dump_manifest_and_clear(1, Vec::new(), false).unwrap();
    let bucket_id = engine.routing_bucket_for_key(1, "inline-victim");
    // A second handle for the same real block: no fabricated payload or checkpoint.
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let mut bucket = shard.bucket_index.bucket_map.get_mut(&bucket_id).unwrap();
        assert!(!bucket.dirty());
        let (existing, block) = bucket
            .block_index
            .iter()
            .next()
            .map(|(handle, block)| (*handle, block.clone()))
            .unwrap();
        let extra = existing.wrapping_add(1);
        assert!(bucket.block_index.get(&extra).is_none());
        bucket.block_index.insert_released_with_handle(extra, block);
        assert_eq!(bucket.block_index.len(), 2);
        drop(bucket);
        shard.bucket_index.object_block_lookup.file(
            &Arc::from("string"),
            &Arc::from("inline-victim"),
            crate::engine::state::BlockLookupRef { routing_bucket: bucket_id, block_ref_key: extra },
        );
    });
    let mut probe = engine.shards.with_state(1, |state| state.unwrap().clone());
    let mut retired = storage_bucket_internals::RetiredBucketIndexes::with_capacity(1);
    let first = storage_bucket_internals::detach_bucket_blocks(&mut probe, &[bucket_id], true, &mut retired);
    assert_eq!(first.refusals.model_map_disagreement, 1, "the fixture is not a model-map refusal: {first:?}");
    assert!(first.released_buckets.is_empty());
    drop(retired);
    drop(probe);

    EVICTION_RELEASE_RETRY_LOCKS.with(|count| count.set(0));
    let report = engine.apply_storage_eviction(1, 0, 1, false, false);
    assert!(report.dump_manifest_ids.is_empty(), "no dump ran, so only the refusal can open the retry");
    assert_eq!(report.bucket_index_buckets_released, 1, "{report:?}");
    assert_eq!(report.bucket_index_blocks_released, 2, "{report:?}");
    assert_eq!(report.bucket_index_release_refused, 0, "{report:?}");
    EVICTION_RELEASE_RETRY_LOCKS.with(|count| assert_eq!(count.get(), 1, "the retry did not run"));
    let read = |source: &TemporalEngine| {
        source.cache().invalidate_shard(1).unwrap();
        let response = source.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: "inline-victim".into() },
        });
        assert!(response.status.ok, "{:?}", response.status);
        assert!(matches!(response.response, CommandResponse::Bytes { value: Some(bytes) }
            if bytes == b"actual String bytes"));
    };
    read(&engine);
    drop(engine);
    let reopened = engine_at(dir.path());
    reopened.load_shard(1);
    read(&reopened);
}
