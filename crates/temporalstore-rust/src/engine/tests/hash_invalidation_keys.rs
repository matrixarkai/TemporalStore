// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::types::BatchHashMultiSetValue;

#[path = "lazy_expiry_cache.rs"]
mod lazy_expiry_cache;

#[path = "record_delete_cache.rs"]
mod record_delete_cache;

#[test]
fn indexed_feature_invalidation_refreshes_warm_queries_for_single_and_batch_writes() {
    for batched in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1024 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        engine.load_shard(2);
        let run = |shard_id, command| {
            let reply = engine.execute(ExecuteRequest { shard_id, command });
            assert!(reply.status.ok, "{:?}", reply.status);
            reply.response
        };
        let write = |command| {
            if batched {
                let reply = engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands: vec![command] });
                assert!(reply.status.ok && reply.responses.len() == 1);
                assert!(reply.responses[0].status.ok, "{:?}", reply.responses[0].status);
            } else {
                run(1, command);
            }
        };
        let append = |key: &str, at, value: &[u8]| Command::FeatureAppend {
            key: key.into(), points: vec![crate::types::FeaturePoint { timestamp_ms: at, value: value.to_vec() }],
        };
        let query = |key: &str, start_ms| Command::FeatureQuery {
            key: key.into(), start_ms, end_ms: 100, count: None,
        };
        for (shard, key) in [(1, "history"), (1, "neighbor"), (2, "history")] {
            run(shard, append(key, 10, b"1"));
            let response = run(shard, query(key, 0));
        }
        write(append("history", 20, b"2"));
        for (start, expected) in [(0, vec![(10, b"1".to_vec()), (20, b"2".to_vec())]), (20, vec![(20, b"2".to_vec())])] {
            let CommandResponse::FeaturePoints { points } = run(1, query("history", start)) else { panic!("expected points") };
            assert_eq!(points.into_iter().map(|point| (point.timestamp_ms, point.value)).collect::<Vec<_>>(), expected);
        }
        write(append("history", 20, b"9"));
        let CommandResponse::FeaturePoints { points } = run(1, query("history", 20)) else { panic!("expected points") };
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].value, b"9");
        assert_eq!(run(1, Command::FeatureAggQuery {
            key: "history".into(), start_ms: 0, end_ms: 100, aggregator: "sum".into(), count: None,
        }), CommandResponse::Aggregate { value: 10 });
        write(Command::FeatureDelete { key: "history".into() });
        assert_eq!(run(1, query("history", 0)), CommandResponse::FeaturePoints { points: vec![] });
        write(append("new", 20, b"7"));
        let CommandResponse::FeaturePoints { points } = run(1, query("new", 0)) else { panic!("expected points") };
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].value, b"7");
    }
}

#[test]
fn packed_and_scalar_updates_preserve_cached_siblings() {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1024 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(1);
    let run = |command| {
        let reply = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(reply.status.ok, "{:?}", reply.status);
        reply.response
    };
    for field in ["a", "b", "untouched"] {
        run(Command::HashSet { key: "row".into(), field: field.into(), value: vec![1] });
        assert_eq!(run(Command::HashGet { key: "row".into(), field: field.into() }),
                   CommandResponse::Bytes { value: Some(vec![1]) });
    }
    run(Command::HashMultiSet {
        key: "row".into(), entries: vec![("a".into(), vec![2]), ("b".into(), vec![3])],
    });
    for (field, value) in [("a", vec![2]), ("b", vec![3]), ("untouched", vec![1])] {
        assert_eq!(run(Command::HashGet { key: "row".into(), field: field.into() }),
                   CommandResponse::Bytes { value: Some(value) });
    }
    let response = engine.batch_execute_shared_hash_rows(BatchHashMultiSetRequest {
        shard_id: 1, ttl_ms: None, fields: vec!["a".into(), "b".into()],
        rows: vec![BatchHashMultiSetRow("row".into(), vec![
            BatchHashMultiSetValue(vec![4]), BatchHashMultiSetValue(vec![5]),
        ])],
    }).0;
    assert!(response.status.ok && response.errors.is_empty());
    for (field, value) in [("a", vec![4]), ("b", vec![5]), ("untouched", vec![1])] {
        assert_eq!(run(Command::HashGet { key: "row".into(), field: field.into() }),
                   CommandResponse::Bytes { value: Some(value) });
    }
}

