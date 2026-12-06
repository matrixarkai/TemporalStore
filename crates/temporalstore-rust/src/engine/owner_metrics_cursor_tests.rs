// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::{mpsc, Barrier};
use std::time::Duration;

fn fixture() -> (tempfile::TempDir, TemporalEngine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(1 << 20,
        dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"));
    for shard in [1, 2] {
        engine.load_shard(shard);
        for key in 0..12 {
            put(&engine, shard, &format!("metrics-key-{key}"), vec![key as u8; 32]);
        }
        assert!(engine.bucket_gauge_sweep(shard, None, usize::MAX).gauges.len() >= 3,
                "the cursor must have multiple distinct buckets to visit");
    }
    (dir, engine)
}

fn put(engine: &TemporalEngine, shard_id: ShardId, key: &str, value: Vec<u8>) {
    let result = engine.execute_durable(ExecuteRequest { shard_id,
        command: Command::StringSet { key: key.into(), value } });
    assert!(result.status.ok, "{:?}", result.status);
}

fn value(engine: &TemporalEngine, shard_id: ShardId, key: &str) -> CommandResponse {
    let result = engine.execute(ExecuteRequest { shard_id,
        command: Command::StringGet { key: key.into() } });
    assert!(result.status.ok, "{:?}", result.status);
    result.response
}

#[test]
fn each_owner_metrics_cursor_visits_exactly_its_routing_order_and_wraps() {
    let (_dir, engine) = fixture();
    let expected = engine.bucket_gauge_sweep(1, None, usize::MAX).gauges;
    assert_eq!(engine.metrics_reap_cursor_for_test(1), None);
    let first = engine.bucket_gauge_sweep_for_maintenance(1, 1);
    assert_eq!(first.gauges.len(), 1);
    assert!(first.next_after.is_some());
    assert_eq!(engine.metrics_reap_cursor_for_test(2), None);
    let mut all = first.gauges;
    for round in 0..expected.len() {
        let next = engine.bucket_gauge_sweep_for_maintenance(1, 2);
        assert!(next.gauges.len() <= 2);
        all.extend(next.gauges);
        if next.next_after.is_none() { break; }
        assert!(round + 1 < expected.len(), "cursor failed to reach the end");
    }
    assert_eq!(serde_json::to_vec(&all).unwrap(), serde_json::to_vec(&expected).unwrap());
    assert_eq!(engine.metrics_reap_cursor_for_test(1), None);
    let wrapped = engine.bucket_gauge_sweep_for_maintenance(1, 1);
    assert_eq!(wrapped.gauges[0].routing_bucket, expected[0].routing_bucket);
    let peer = engine.bucket_gauge_sweep_for_maintenance(2, 1);
    assert_eq!(peer.gauges[0].routing_bucket,
               engine.bucket_gauge_sweep(2, None, 1).gauges[0].routing_bucket);
}

#[test]
fn a_held_metrics_cursor_allows_peer_reap_and_same_owner_commands() {
    let (_dir, engine) = fixture();
    let owner = engine.shards.handle(1).unwrap();
    std::thread::scope(|scope| {
        let cursor = owner.lock_metrics_reap_after();
        let (tx, rx) = mpsc::channel();
        let engine = &engine;
        let worker = scope.spawn(move || {
            let peer = engine.bucket_gauge_sweep_for_maintenance(2, 1);
            put(engine, 1, "while-cursor-held", b"new".to_vec());
            tx.send((peer.gauges.len(), value(engine, 1, "while-cursor-held"))).unwrap();
        });
        let before_release = rx.recv_timeout(Duration::from_secs(5));
        drop(cursor);
        worker.join().unwrap();
        assert_eq!(before_release.unwrap(), (1, CommandResponse::Bytes { value: Some(b"new".to_vec()) }));
    });
}

#[test]
fn a_published_gauge_handle_allows_commands_while_directory_publication_is_held() {
    let (_dir, engine) = fixture();
    let stable = engine.shards.gauges(2);
    std::thread::scope(|scope| {
        let directory = engine.shards.hold_gauge_directory_for_test();
        let (tx, rx) = mpsc::channel();
        let engine = &engine;
        let worker = scope.spawn(move || {
            put(engine, 2, "during-gauge-publication", b"visible".to_vec());
            let bytes = engine.bucket_index_resident_bytes_gauge(2);
            tx.send((bytes, value(engine, 2, "during-gauge-publication"))).unwrap();
        });
        let before_release = rx.recv_timeout(Duration::from_secs(5));
        drop(directory);
        worker.join().unwrap();
        let (bytes, read) = before_release.unwrap();
        assert!(bytes > 0);
        assert_eq!(read, CommandResponse::Bytes { value: Some(b"visible".to_vec()) });
    });
    assert!(Arc::ptr_eq(&stable, &engine.shards.gauges(2)));
}

#[test]
fn unloading_and_reloading_restarts_only_the_replaced_owners_metrics_cursor() {
    let (_dir, engine) = fixture();
    engine.bucket_gauge_sweep_for_maintenance(1, 1);
    engine.bucket_gauge_sweep_for_maintenance(2, 1);
    let old = engine.shards.handle(1).unwrap();
    let old_after = *old.lock_metrics_reap_after();
    assert!(old_after.is_some());
    let peer_after = engine.metrics_reap_cursor_for_test(2);
    engine.unload_shard(1);
    assert!(engine.shards.with_state(1, |state| state.is_none()));
    engine.load_shard(1);
    let current = engine.shards.handle(1).unwrap();
    assert!(!old.same_incarnation(&current));
    assert_eq!(*old.lock_metrics_reap_after(), old_after);
    assert_eq!(engine.metrics_reap_cursor_for_test(1), None);
    assert_eq!(engine.metrics_reap_cursor_for_test(2), peer_after);
    let expected = engine.bucket_gauge_sweep(1, None, 1);
    let next = engine.bucket_gauge_sweep_for_maintenance(1, 1);
    assert!(!next.gauges.is_empty());
    assert_eq!(serde_json::to_vec(&next.gauges).unwrap(), serde_json::to_vec(&expected.gauges).unwrap());
    assert_eq!(value(&engine, 1, "metrics-key-7"), CommandResponse::Bytes { value: Some(vec![7; 32]) });
}

#[test]
fn a_retired_cursor_cannot_hold_the_same_ids_replacement_reap() {
    let (_dir, engine) = fixture();
    engine.bucket_gauge_sweep_for_maintenance(1, 1);
    let old = engine.shards.handle(1).unwrap();
    let held = old.lock_metrics_reap_after();
    engine.unload_shard(1);
    engine.load_shard(1);
    let current = engine.shards.handle(1).unwrap();
    assert!(!old.same_incarnation(&current));
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        let engine = &engine;
        let worker = scope.spawn(move || {
            tx.send(engine.bucket_gauge_sweep_for_maintenance(1, 1).gauges.len()).unwrap();
        });
        let before_release = rx.recv_timeout(Duration::from_secs(5));
        drop(held);
        worker.join().unwrap();
        assert_eq!(before_release.unwrap(), 1);
    });
}

#[test]
fn concurrent_same_owner_reaps_advance_two_distinct_windows() {
    let (_dir, engine) = fixture();
    let expected: Vec<_> = engine.bucket_gauge_sweep(1, None, 2).gauges
        .into_iter().map(|gauge| gauge.routing_bucket).collect();
    assert_eq!(expected.len(), 2);
    let start = Barrier::new(3);
    let mut observed = std::thread::scope(|scope| {
        let mut workers = Vec::new();
        for _ in 0..2 {
            let engine = &engine;
            let start = &start;
            workers.push(scope.spawn(move || {
                start.wait();
                engine.bucket_gauge_sweep_for_maintenance(1, 1).gauges[0].routing_bucket
            }));
        }
        start.wait();
        workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    observed.sort_unstable();
    assert_eq!(observed, expected);
    assert_eq!(engine.metrics_reap_cursor_for_test(1), expected.last().copied());
}

#[test]
fn a_zero_metrics_cap_does_not_advance_or_modify_its_owner() {
    let (_dir, engine) = fixture();
    engine.bucket_gauge_sweep_for_maintenance(1, 1);
    let before = engine.metrics_reap_cursor_for_test(1);
    assert!(before.is_some());
    let state = || engine.shards.with_state(1, |state| serde_json::to_vec(state.unwrap()).unwrap());
    let expected = state();
    let skipped = engine.bucket_gauge_sweep_for_maintenance(1, 0);
    assert!(skipped.gauges.is_empty());
    assert_eq!(engine.metrics_reap_cursor_for_test(1), before);
    assert_eq!(state(), expected);
}

#[test]
fn borrowed_barrier_names_keep_the_owned_string_wire_and_decode_independently() {
    use std::borrow::Cow;
    let mut report = crate::data_node::StorageMetricsReapReport::default();
    report.durability_barriers.insert(Cow::Borrowed("barrier_alpha"), 7);
    report.durability_barriers.insert(Cow::Borrowed("barrier_beta"), 0);
    let owned: BTreeMap<String, u64> = [("barrier_alpha".to_owned(), 7),
        ("barrier_beta".to_owned(), 0)].into_iter().collect();
    assert!(report.durability_barriers.keys().all(|key| matches!(key, Cow::Borrowed(_))));
    assert_eq!(serde_json::to_vec(&report.durability_barriers).unwrap(), serde_json::to_vec(&owned).unwrap());
    assert_eq!(rmp_serde::to_vec_named(&report.durability_barriers).unwrap(), rmp_serde::to_vec_named(&owned).unwrap());
    let wire = serde_json::to_string(&report).unwrap();
    let decoded: crate::data_node::StorageMetricsReapReport = serde_json::from_str(&wire).unwrap();
    drop(wire);
    assert_eq!(decoded, report);
    assert!(decoded.durability_barriers.keys().all(|key| matches!(key, Cow::Owned(_))));
}

#[test]
fn missing_owner_gauge_queries_do_not_publish_handles_or_wait_for_the_directory() {
    let (_dir, engine) = fixture();
    let before = engine.shards.gauge_handle_count_for_test();
    assert!(before >= 2);
    std::thread::scope(|scope| {
        let directory = engine.shards.hold_gauge_directory_for_test();
        let (tx, rx) = mpsc::channel();
        let engine = &engine;
        let worker = scope.spawn(move || {
            for shard in 1_000..1_016 {
                assert!(engine.shards.handle(shard).is_none());
                assert!(engine.shards.published_gauges(shard).is_none());
                assert_eq!(engine.dirty_bucket_count(shard), 0);
                assert_eq!(engine.bucket_index_resident_bytes_gauge(shard), 0);
                assert_eq!(engine.oldest_dirty_claim(shard), None);
                assert!(engine.shards.published_gauges(shard).is_none());
            }
            tx.send(engine.shards.gauge_handle_count_for_test()).unwrap();
        });
        let before_release = rx.recv_timeout(Duration::from_secs(5));
        drop(directory);
        worker.join().unwrap();
        assert_eq!(before_release.unwrap(), before);
    });
}
