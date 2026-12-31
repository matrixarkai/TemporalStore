// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::types::{BatchHashMultiSetRequest, BatchHashMultiSetRow, BatchHashMultiSetValue,
    BatchHashTimestampSetRequest, BatchHashTimestampSetRow};
use crate::engine::hash_field_map::{binary_search_count_for_test, reset_binary_search_count_for_test};
use crate::engine::storage_bucket_internals::bucket_block_upserts;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(64 * 1024 * 1024,
        dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    engine.load_shard(1);
    engine
}

fn shared_rows(engine: &TemporalEngine, fields: &[String], generation: u8) {
    let (response, keys) = engine.batch_execute_shared_hash_rows(BatchHashMultiSetRequest {
        shard_id: 1, fields: fields.to_vec(), ttl_ms: None,
        rows: (0..4).map(|row| BatchHashMultiSetRow(format!("completion-{row}"),
            fields.iter().enumerate().map(|(column, _)|
                BatchHashMultiSetValue(vec![generation + column as u8; 48])).collect())).collect(),
    });
    assert!(response.status.ok, "{:?}", response.status);
    assert_eq!(response.applied, 4);
    assert_eq!(keys.len(), 4);
}

fn verify(engine: &TemporalEngine, fields: &[String], generation: u8) {
    for row in 0..4 {
        let response = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashMultiGet { key: format!("completion-{row}"), fields: fields.to_vec() } });
        assert!(response.status.ok, "{:?}", response.status);
        let CommandResponse::Values { values } = response.response else {
            panic!("expected projected hash values")
        };
        assert_eq!(values, fields.iter().enumerate()
            .map(|(column, _)| Some(vec![generation + column as u8; 48])).collect::<Vec<_>>());
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let key = format!("completion-{row}");
            let addresses: std::collections::BTreeSet<_> = shard.bucket_index.hashes.get(&key).unwrap()
                .values().map(crate::engine::live_block_key).collect();
            assert_eq!(addresses.len(), 1);
            let refs = shard.bucket_index.object_block_refs("hash", &key).unwrap();
            assert_eq!(refs.len(), 1, "the primary packed filing must remain reachable exactly once");
            let block_ref = refs.iter().next().unwrap();
            let bucket = shard.bucket_index.bucket_map.get(&block_ref.routing_bucket).unwrap();
            let block = bucket.block_index.get(&block_ref.block_ref_key).unwrap();
            assert!(!block.deleted());
            assert!(addresses.contains(&crate::engine::live_block_key(&block.address)));
        })
    }
}

#[test]
fn packed_hash_completion_removes_the_second_index_pass() {
    for async_storage in [false, true] {
        for width in [1, 20, 64] {
            let dir = tempfile::tempdir().unwrap();
            let engine = open(dir.path());
            assert!(engine.set_config(crate::SetConfigRequest { shard_id: 1,
                config: crate::Config { version: 2, async_storage, ..crate::Config::default() } }).ok);
            let fields: Vec<_> = (0..width).map(|i| format!("f{i:03}")).collect();
            shared_rows(&engine, &fields, 0);
            reset_binary_search_count_for_test();
            let before = bucket_block_upserts();
            shared_rows(&engine, &fields, 1);
            assert_eq!(bucket_block_upserts() - before, 0, "no redundant maintenance filing");
            let demand_probes = 4 * u64::from(!async_storage
                && std::env::var("TS_HASH_WRITE_AROUND").as_deref() != Ok("0"));
            assert_eq!(binary_search_count_for_test(), demand_probes,
                "one cache-demand lookup per synchronous row, no per-field ordinal or maintenance lookups");
            // Exercise the skipped maintenance as a positive control on both counters.
            let before = bucket_block_upserts();
            reset_binary_search_count_for_test();
            {
                engine.shards.with_state_mut(1, |state| {
                    let shard = state.unwrap();
                    for row in 0..4 {
                        assert!(crate::engine::storage_bucket_internals::sync_written_hash_fields(
                            shard, 1, &format!("completion-{row}"), fields.iter().map(String::as_str)));
                    }
                })
            }
            assert_eq!(bucket_block_upserts() - before, 4);
            assert_eq!(binary_search_count_for_test(), (4 * width) as u64);
            verify(&engine, &fields, 1);
            engine.write_ahead_log_store().flush(1).unwrap();
            drop(engine);
            verify(&open(dir.path()), &fields, 1);
        }
    }
}

#[test]
fn packed_hash_completion_timestamp_rows_keep_stale_writes_inert() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let request = |seconds| BatchHashTimestampSetRequest {
        shard_id: 1, fields: vec!["ts".into(), "value".into()], timestamp_field: "ts".into(), ttl_ms: None,
        rows: vec![BatchHashTimestampSetRow("timed".into(), seconds, 0, vec![
            BatchHashMultiSetValue(prost::Message::encode_to_vec(&HashTimestamp { seconds, nanos: 0 })),
            BatchHashMultiSetValue(vec![seconds as u8; 48]),
        ])],
    };
    assert_eq!(engine.batch_execute_packed_hash_rows(request(10)).0.applied, 1);
    reset_binary_search_count_for_test();
    let before = bucket_block_upserts();
    let response = engine.batch_execute_packed_hash_rows(request(20)).0;
    assert!(response.status.ok);
    assert_eq!((response.applied, response.skipped), (1, 0));
    assert_eq!(bucket_block_upserts() - before, 0);
    let demand_probe = u64::from(std::env::var("TS_HASH_WRITE_AROUND").as_deref() != Ok("0"));
    assert_eq!(binary_search_count_for_test(), 2 + demand_probe,
        "the timestamp condition and hint each locate a field, plus one optional cache-demand probe");
    reset_binary_search_count_for_test();
    let before = bucket_block_upserts();
    let response = engine.batch_execute_packed_hash_rows(request(15)).0;
    assert!(response.status.ok);
    assert_eq!((response.applied, response.skipped), (0, 1));
    assert_eq!(bucket_block_upserts() - before, 0);
    assert_eq!(binary_search_count_for_test(), 1);
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let restored = open(dir.path());
    let response = restored.execute(ExecuteRequest { shard_id: 1,
        command: Command::HashGet { key: "timed".into(), field: "value".into() } });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![20; 48]) });
}

#[test]
fn packed_hash_completion_marker_covers_scalar_writes_but_excludes_empty_updates() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let (start, end) = shard.routing_range();
        let key = "marker";
        let bucket = block_routing_bucket(key, start, end);
        let object = stable_block_object_id(1, "hash", key);
        let (outcome, _, filed) = execute_hash_multi_set_reusing_metadata_at_bucket(
            &engine.cache.for_shard(1), &engine.block_store, 1, bucket, object, shard, true, true,
            key.into(), Vec::new(), true, None, PackedFrameCache::Eager);
        assert!(!outcome.mutated && filed.is_none());
        let (outcome, _, filed) = execute_hash_multi_set_reusing_metadata_at_bucket(
            &engine.cache.for_shard(1), &engine.block_store, 1, bucket, object, shard, true, false,
            key.into(), vec![("a".into(), vec![1; 48])], true, None, PackedFrameCache::Eager);
        assert!(outcome.mutated && filed.is_some());
        let (outcome, _, filed) = execute_hash_multi_set_reusing_metadata_at_bucket(
            &engine.cache.for_shard(1), &engine.block_store, 1, bucket, object, shard, true, true,
            key.into(), vec![("b".into(), vec![2; 48])], true, None, PackedFrameCache::Eager);
        assert!(outcome.mutated && filed.is_some());
        let (outcome, _, filed) = execute_packed_conditional_hash_write_at_bucket(
            &engine.cache.for_shard(1), &engine.block_store, 1, bucket, object, shard, true,
            key.into(), "ts".into(), 30, 0, Some(60_000), Vec::new(), true, None, None, PackedFrameCache::Eager);
        assert!(outcome.mutated && filed.is_none(), "expiry alone is not a completed packed write");
        let _ = crate::engine::block_in_wal::take_outcomes();
    })
}

#[test]
fn packed_hash_completion_ordinal_is_lazy_only_for_wal_frames() {
    for async_storage in [false, true] {
        for length in [64, 8192] {
            let dir = tempfile::tempdir().unwrap();
            let engine = open(dir.path());
            let calls = std::cell::Cell::new(0);
            let address = crate::engine::append_owned_value_of_object(
                &engine.cache.for_shard(1), &engine.block_store, 1, vec![3; length], 42, 1,
                async_storage, PackedFrameCache::Eager, || { calls.set(calls.get() + 1); 7 }).unwrap();
            let physical = !async_storage || length >= 8192;
            assert_eq!(calls.get(), usize::from(physical));
            assert_eq!(address.block_id(), physical.then_some(7));
            let _ = crate::engine::block_in_wal::take_outcomes();
        }
    }
}

#[test]
fn packed_hash_completion_bounds_demand_lookups_for_new_projections() {
    for width in [1, 20, 64] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let old_fields: Vec<_> = (0..20).map(|i| format!("old-{i:03}")).collect();
        let new_fields: Vec<_> = (0..width).map(|i| format!("new-{i:03}")).collect();
        shared_rows(&engine, &old_fields, 0);
        reset_binary_search_count_for_test();
        shared_rows(&engine, &new_fields, 1);
        let demand_probes = 4 * u64::from(
            std::env::var("TS_HASH_WRITE_AROUND").as_deref() != Ok("0"));
        // Partial filing still checks old addresses and inserts each new field. Cache admission
        // adds one lookup per row, not another scan of every new field.
        let filing_lookups = (4 * 2 * width) as u64;
        assert_eq!(binary_search_count_for_test(), filing_lookups + demand_probes,
            "new-field filing plus at most one cache-demand lookup per row");
        let verify_both = |engine: &TemporalEngine| {
            let result = engine.batch_hash_multi_get_compact(BatchHashMultiGetRequest {
                shard_id: 1,
                keys: (0..4).map(|row| format!("completion-{row}")).collect(),
                fields: old_fields.iter().chain(&new_fields).cloned().collect(),
            });
            assert!(result.status.ok && result.errors.is_empty());
            assert_eq!(result.rows.len(), 4);
            let expected: Vec<_> = (0..20).map(|column| Some(vec![column as u8; 48]))
                .chain((0..width).map(|column| Some(vec![1 + column as u8; 48])))
                .collect();
            for row in &result.rows {
                assert_eq!(row.0, expected);
            }
            engine.shards.with_state(1, |state| {
                let shard = state.unwrap();
                for row in 0..4 {
                    let key = format!("completion-{row}");
                    let addresses: std::collections::BTreeSet<_> = shard.bucket_index.hashes.get(&key)
                        .unwrap().values().map(crate::engine::live_block_key).collect();
                    assert_eq!(addresses.len(), 2, "both partial-view frames must remain reachable");
                    assert_eq!(shard.bucket_index.object_block_refs("hash", &key).unwrap().len(), 2);
                }
            })
        };
        verify_both(&engine);
        engine.write_ahead_log_store().flush(1).unwrap();
        drop(engine);
        let restored = open(dir.path());
        verify_both(&restored);
    }
}
