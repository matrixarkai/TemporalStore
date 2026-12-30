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
    let old_after = old.lock_metrics_reap_after().after;
    assert!(old_after.is_some());
    let peer_after = engine.metrics_reap_cursor_for_test(2);
    engine.unload_shard(1);
    assert!(engine.shards.with_state(1, |state| state.is_none()));
    engine.load_shard(1);
    let current = engine.shards.handle(1).unwrap();
    assert!(!old.same_incarnation(&current));
    assert_eq!(old.lock_metrics_reap_after().after, old_after);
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
    assert_eq!(crate::serde_pb::to_vec(&report.durability_barriers).unwrap(), crate::serde_pb::to_vec(&owned).unwrap());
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

#[test]
fn maintenance_gauges_resume_before_an_oversized_bucket_and_wrap() {
    let _physical = crate::engine::value_once_in_test(false);
    let (_dir, engine) = fixture();
    let expected = engine.bucket_gauge_sweep(1, None, usize::MAX);
    assert!(expected.gauges.iter().filter(|g| g.block_count > 0).count() >= 3);
    for limit in [0, 1, 2, 4096] {
        let mut all = Vec::new();
        for _ in 0..expected.buckets_total {
            let sweep = engine.maintenance_gauges_with_limit(1, 3, limit);
            assert_eq!(sweep.buckets_total, expected.buckets_total);
            assert!((1..=3).contains(&sweep.gauges.len()));
            let blocks: u64 = sweep.gauges.iter().map(|g| g.block_count).sum();
            assert!(blocks <= limit as u64 || sweep.gauges.len() == 1);
            all.extend(sweep.gauges);
            if sweep.next_after.is_none() {
                break;
            }
            assert_eq!(sweep.next_after, all.last().map(|g| g.routing_bucket));
        }
        assert_eq!(all, expected.gauges);
        assert_eq!(engine.metrics_reap_cursor_for_test(1), None);
    }
}

#[test]
fn deferred_gauge_observes_the_captured_bucket_across_an_overwrite() {
    let _physical = crate::engine::value_once_in_test(false);
    let (_dir, engine) = fixture();
    let expected = engine.bucket_gauge_sweep(1, None, 1).gauges.remove(0);
    assert!(expected.block_count > 0);
    let (_, pending) = engine.shards.with_shard(1, |shard, visited| {
        let before = visited.get();
        let sample = read_bucket_gauges(shard, None, 1, 0, None, visited);
        assert_eq!(visited.get() - before, 1, "only the bucket header belongs under the guard");
        sample
    });
    let (bucket, node) = pending.unwrap();
    for key in 0..12 {
        put(&engine, 1, &format!("metrics-key-{key}"), vec![7; 512]);
    }
    assert_eq!(bucket_gauge(bucket, &node), expected);
    assert_ne!(engine.bucket_gauge_sweep(1, None, 1).gauges[0].block_bytes, expected.block_bytes);
}

#[test]
fn oversized_gauge_reuses_only_the_unchanged_node_and_never_pins_its_blocks() {
    let _physical = crate::engine::value_once_in_test(false);
    let (_dir, engine) = fixture();
    let owner = engine.shards.handle(1).unwrap();
    let first = || {
        owner.lock_metrics_reap_after().after = None;
        engine.maintenance_gauges_with_limit(1, 1, 0).gauges.remove(0)
    };
    let expected = first();
    assert!(expected.block_count > 0);
    let identity = owner.lock_metrics_reap_after().large[0].0.clone();
    {
        let mut cursor = owner.lock_metrics_reap_after();
        engine.shards.with_shard(1, |shard, visited| {
            let before = visited.get();
            let (sweep, deferred) = read_bucket_gauges(shard, None, 3, 0, Some(&mut cursor), visited);
            assert!(deferred.is_none());
            assert_eq!(sweep.gauges.as_slice(), std::slice::from_ref(&expected));
            assert_eq!(sweep.next_after, (sweep.buckets_total > 1).then_some(expected.routing_bucket));
            assert_eq!(visited.get() - before, 1);
        });
    }
    assert_eq!(first(), expected);
    assert_eq!(owner.lock_metrics_reap_after().scans, 1);
    for key in 0..12 {
        put(&engine, 1, &format!("metrics-key-{key}"), vec![8; 512]);
    }
    assert!(identity.upgrade().is_none());
    let changed = first();
    assert_ne!(changed.block_bytes, expected.block_bytes);
    assert_eq!(changed, engine.bucket_gauge_sweep(1, None, 1).gauges[0]);
    assert_eq!(owner.lock_metrics_reap_after().scans, 2);
}

#[test]
fn matrixobject_gauge_sweeps_reuse_the_largest_live_nodes_across_wraps() {
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
    struct Mounted(SharedRoots);
    impl Drop for Mounted {
        fn drop(&mut self) { stop_shared_roots(&self.0); }
    }
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let blocks = dir.path().join("blocks");
    let indexes = dir.path().join("indexes");
    let roots = SharedRoots::under(&indexes, &blocks);
    let store = crate::served_storage::tests::matrixobject();
    serve_shared_roots(&roots, store, "metrics/").unwrap();
    let _mount = Mounted(roots);
    let engine = TemporalEngine::with_local_dirs(1 << 20, dir.path().join("cache"), blocks, indexes);
    engine.load_shard(1);
    for key in 0..40 {
        put(&engine, 1, &format!("metrics-key-{key}"), vec![key as u8; 128]);
    }
    let owner = engine.shards.handle(1).unwrap();
    let full = engine.bucket_gauge_sweep(1, None, usize::MAX).gauges;
    let mut ranked: Vec<_> = full.iter().filter(|g| g.block_count != 0)
        .map(|g| (g.block_count, g.routing_bucket)).collect();
    assert!(ranked.len() > 16);
    let misses = ranked.len() - 16;
    ranked.sort_unstable();
    for pass in 0..3 {
        let before = owner.lock_metrics_reap_after().scans;
        for (index, gauge) in full.iter().enumerate() {
            // A zero allowance forces the oversized window. Only misses
            // need a node snapshot outside the guard.
            let sweep = engine.maintenance_gauges_with_limit(1, 1, 0);
            assert_eq!(sweep.gauges.as_slice(), std::slice::from_ref(gauge));
            assert_eq!(sweep.next_after, (index + 1 < full.len()).then_some(gauge.routing_bucket));
        }
        let cursor = owner.lock_metrics_reap_after();
        assert_eq!(cursor.scans - before, if pass == 0 { ranked.len() } else { misses });
        let mut cached: Vec<_> = cursor.large.iter()
            .map(|(_, g)| (g.block_count, g.routing_bucket)).collect();
        cached.sort_unstable();
        assert_eq!(cached.as_slice(), &ranked[misses..]);
    }
}

#[test]
fn oversized_gauge_cache_bounds_retained_identities_even_when_all_nodes_stay_live() {
    let mut cursor = MetricsCursor::default();
    let nodes: Vec<_> = (0..32u32).map(|routing_bucket| {
        Arc::new(BucketNode { routing_bucket, ..BucketNode::default() })
    }).collect();
    for node in &nodes {
        cursor.large_gauge(node.routing_bucket, node);
        assert!(cursor.large.len() <= 16);
        assert_eq!(Arc::strong_count(node), 1);
    }
    cursor.large_gauge(31, &nodes[31]);
    assert_eq!(cursor.scans, 32);
    cursor.large_gauge(0, &nodes[0]);
    assert_eq!(cursor.scans, 33);
    let replacement = Arc::new((*nodes[0]).clone());
    cursor.large_gauge(0, &replacement);
    assert_eq!(cursor.scans, 34);

    // A lower routing number still wins when its scan costs more.
    let _physical = crate::engine::value_once_in_test(false);
    let (_dir, engine) = fixture();
    let (_, capture) = engine.shards.with_shard(1, |shard, visited| {
        read_bucket_gauges(shard, None, 1, 0, None, visited)
    });
    let (_, captured) = capture.unwrap();
    let mut changed = (*captured).clone();
    changed.routing_bucket = 0;
    let costly = Arc::new(changed);
    let expected = bucket_gauge(0, &costly);
    assert!(expected.block_count > 0);
    assert_eq!(cursor.large_gauge(0, &costly), expected);
    for node in &nodes[1..] {
        cursor.large_gauge(node.routing_bucket, node);
    }
    let before = cursor.scans;
    assert_eq!(cursor.large_gauge(0, &costly), expected);
    assert_eq!(cursor.scans, before);
    assert_eq!(cursor.large.len(), 16);
    assert_eq!(Arc::strong_count(&costly), 1);
}

#[test]
fn warm_gauges_keep_the_same_window_without_revisiting_block_entries() {
    let _physical = crate::engine::value_once_in_test(false);
    let (_dir, engine) = fixture();
    let mut cursor = MetricsCursor::default();
    let expected = engine.bucket_gauge_sweep(1, None, 3);
    let blocks: u64 = expected.gauges.iter().map(|g| g.block_count).sum();
    assert!((1..=16).contains(&blocks));
    for pass in 0..2 {
        engine.shards.with_shard(1, |shard, visited| {
            let before = visited.get();
            let (sweep, deferred) = read_bucket_gauges(shard, None, 3, 16, Some(&mut cursor), visited);
            assert!(deferred.is_none());
            assert_eq!(sweep.gauges, expected.gauges);
            assert_eq!(sweep.next_after, expected.next_after);
            let scans = if pass == 0 { blocks } else { 0 };
            assert_eq!(visited.get() - before, expected.gauges.len() as u64 + scans);
        });
    }
    for key in 0..12 {
        put(&engine, 1, &format!("metrics-key-{key}"), vec![8; 512]);
    }
    let fresh = engine.bucket_gauge_sweep(1, None, 3);
    assert_ne!(fresh.gauges, expected.gauges);
    engine.shards.with_shard(1, |shard, visited| {
        let before = visited.get();
        let (sweep, _) = read_bucket_gauges(shard, None, 3, 16, Some(&mut cursor), visited);
        assert_eq!(sweep.gauges, fresh.gauges);
        assert!(visited.get() - before > fresh.gauges.len() as u64);
    });
}

#[test]
fn metrics_live_bytes_ignore_tombstones_in_each_block_layout() {
    use crate::engine::state::BlockIndexMap;
    let _physical = crate::engine::value_once_in_test(false);
    let (_dir, engine) = fixture();
    let (_, capture) = engine.shards.with_shard(1, |shard, visited| {
        read_bucket_gauges(shard, None, 1, 0, None, visited)
    });
    let (_, sample) = capture.unwrap();
    let live = sample.block_index.values()
        .find(|block| !block.deleted() && block.address.length() > 0).unwrap().clone();
    let mut deleted = live.clone();
    deleted.set_deleted(true);
    let check = |index: BlockIndexMap, count: u64| {
        let expected: u64 = index.values().filter(|block| !block.deleted())
            .map(|block| block.address.length()).sum();
        assert_eq!(expected, live.address.length() * count);
        assert_eq!(index.gauge_live_bytes(), expected);
    };
    check(BlockIndexMap::Empty, 0);
    check(BlockIndexMap::One(1, Box::new(live.clone())), 1);
    check(BlockIndexMap::One(1, Box::new(deleted.clone())), 0);
    for size in [2u64, 255, 256, 4095, 4096, 4097, 131072] {
        let blocks = (1..=size).map(|id| {
            (id, if id % 3 == 0 { live.clone() } else { deleted.clone() })
        }).collect();
        check(BlockIndexMap::Many(blocks), size / 3);
    }
}
