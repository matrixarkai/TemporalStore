// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

fn load(engine: &TemporalEngine) {
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, start_routing_bucket: 0, end_routing_bucket: 7,
        load_version: 1, local_node_id: Some(1), shard_uri: "local://inline-pages/1".into(),
        readonly: false, table_name: "inline-pages".into(),
    }).status.ok);
}

// ---- A RELEASED BUCKET RELOADS FROM ITS OWN OBJECTS ----------------------------------------------
//
// The release records which objects the bucket's blocks belonged to, and the reload looks only
// those rows up. The probe bucket holds the same five objects (a string, a hash, a set, a sorted
// set and a list) at both store sizes; everything else written routes elsewhere. So the reload's
// visits must be equal at both sizes. Every scoped reload in a test is also checked against a walk
// of the whole shard (`assert_scoped_reload_matches_the_shard`). The plant
// (`RELOAD_WALKS_THE_SHARD_FOR_TEST`) reloads by walking the shard, and its visits must then grow
// with the store.

fn reload_visits_at(store: usize, plant: bool) -> u64 {
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(1 << 24,
        root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"));
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, start_routing_bucket: 0, end_routing_bucket: 1023,
        load_version: 1, local_node_id: Some(1), shard_uri: "local://reload-scope/1".into(),
        readonly: false, table_name: "reload-scope".into(),
    }).status.ok);
    assert!(engine.set_config(crate::SetConfigRequest {
        shard_id: 1,
        config: crate::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    let run = |command: Command| {
        let response = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
    };
    let probe = engine.routing_bucket_for_key(1, "probe-string");
    let in_probe = |stem: &str| (0..).map(|i| format!("{stem}-{i}"))
        .find(|key| engine.routing_bucket_for_key(1, key) == probe).unwrap();
    let (hash, set, zset, list) = (in_probe("probe-hash"), in_probe("probe-set"), in_probe("probe-zset"), in_probe("probe-list"));
    run(Command::StringSet { key: "probe-string".into(), value: vec![1; 64] });
    run(Command::HashSet { key: hash.clone(), field: "field".into(), value: vec![2; 64] });
    run(Command::SetAdd { key: set.clone(), member: vec![3; 16] });
    run(Command::ZSetAdd { key: zset.clone(), member: vec![4; 16], score: 1.5 });
    run(Command::ListPush { key: list.clone(), member: vec![5; 16], left: false });
    let mut written = 0;
    for index in 0.. {
        if written == store { break; }
        let key = format!("filler-{index}");
        if engine.routing_bucket_for_key(1, &key) == probe { continue; }
        run(Command::StringSet { key, value: vec![6; 32] });
        written += 1;
    }
    let visits = engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let released = release_bucket_blocks_preserving_inline_pages(shard, &[probe]);
        assert_eq!(released.released_buckets, vec![probe], "{released:?}");
        assert_eq!(shard.bucket_index.released_bucket_objects.get(&probe).map(Vec::len), Some(5),
            "the release did not record the probe bucket's five objects");
        super::RELOAD_WALKS_THE_SHARD_FOR_TEST.with(|cell| cell.set(plant));
        assert!(reload_released_bucket(shard, 1, probe));
        super::RELOAD_WALKS_THE_SHARD_FOR_TEST.with(|cell| cell.set(false));
        assert!(!shard.bucket_index.released_bucket_objects.contains_key(&probe), "a reload left its object list behind");
        super::LAST_MODEL_WALK_VISITS.with(std::cell::Cell::get)
    });
    assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::HashGet { key: hash, field: "field".into() } }).response,
        CommandResponse::Bytes { value: Some(vec![2; 64]) });
    assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: "probe-string".into() } }).response,
        CommandResponse::Bytes { value: Some(vec![1; 64]) });
    visits
}

#[test]
fn a_released_bucket_reloads_from_its_own_objects_at_a_cost_the_store_does_not_move() {
    let small = reload_visits_at(1_000, false);
    let large = reload_visits_at(10_000, false);
    assert!(small > 0, "the reload visited nothing, so it measured nothing");
    assert_eq!(small, large, "the reload visited {small} addresses at 1,000 keys and {large} at 10,000");
    // AND THE COST IS THE BUCKET'S: the probe bucket holds five objects, so a reload that visits
    // more than a few dozen addresses at a store of 1,000 keys is reading more than its own objects.
    assert!(small <= 50, "the reload of a five-object bucket visited {small} addresses");
    let planted_small = reload_visits_at(1_000, true);
    let planted_large = reload_visits_at(10_000, true);
    assert!(
        planted_large > planted_small * 5,
        "PLANT: the whole-shard reload visited {planted_small} then {planted_large}, so this test cannot see a store walk"
    );
}

fn open(root: &std::path::Path) -> TemporalEngine {
    open_with_background_flush(root, true)
}

fn open_with_background_flush(root: &std::path::Path, background: bool) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(1 << 20,
        root.join("cache"), root.join("blocks"), root.join("indexes"));
    if !background {
        engine.wal_store.disable_background_flush_for_test();
    }
    load(&engine);
    assert!(engine.set_config(crate::SetConfigRequest {
        shard_id: 1,
        config: crate::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    for index in 0..32 {
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: format!("key-{index}"), value: vec![index as u8; 128] },
        }).status.ok);
    }
    engine
}

fn page_facts(shard: &ShardState) -> Vec<(String, u64, u64, u64, bool, bool)> {
    let mut facts = collect_bucket_index_live_block_entries(shard).into_iter().map(|entry| {
        (entry.object_key.to_string(), entry.address.block_slab_id(), entry.address.offset(),
         entry.address.length(), entry.dirty, entry.deleted)
    }).collect::<Vec<_>>();
    facts.sort();
    facts
}

fn verify(engine: &TemporalEngine) {
    for index in 0..32 {
        assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: format!("key-{index}") },
        }).response, CommandResponse::Bytes { value: Some(vec![index as u8; 128]) });
    }
}

#[test]
fn dirty_inline_pages_keep_exact_flags_across_release_reload_and_capture() {
    let root = tempfile::tempdir().unwrap();
    let engine = open(root.path());
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let buckets = shard.bucket_index.bucket_map.keys().copied().collect::<Vec<_>>();
        let before = page_facts(shard);
        assert_eq!(before.len(), 32);
        assert!(before.iter().all(|entry| entry.4 && !entry.5));
        let control = release_bucket_blocks(shard, &buckets);
        assert!(control.released_buckets.is_empty());
        assert_eq!(control.refusals.bucket_dirty, buckets.len());
        let released = release_bucket_blocks_preserving_inline_pages(shard, &buckets);
        assert_eq!(released.released_buckets, buckets);
        assert_eq!(released.released_blocks, 32);
        assert_eq!(page_facts(shard), before);
        assert!(shard.bucket_index.bucket_map.values().all(|bucket| bucket.dirty() && !bucket.in_memory()));
        assert!(shard.strings().values().all(|slot| slot.record.retained_page_state() == (true, false)));
        let mut captured = shard.clone();
        restore_released_buckets_in_checkpoint(&mut captured, 1);
        assert_eq!(page_facts(&captured), before);
        for bucket in &buckets { assert!(reload_released_bucket(shard, 1, *bucket)); }
        assert_eq!(page_facts(shard), before);
        assert!(shard.bucket_index.released_buckets.is_empty());
        for _ in 0..32 {
            assert_eq!(release_bucket_blocks_preserving_inline_pages(shard, &buckets).released_blocks, 32);
            for bucket in &buckets { assert!(reload_released_bucket(shard, 1, *bucket)); }
            assert_eq!(shard.bucket_index.bucket_owners.get().unwrap().entries(), 32,
                "reload must replace the owner list rather than append another copy");
            assert_eq!(page_facts(shard), before);
        }
        assert_eq!(std::mem::size_of::<super::super::object_record::ObjectRecord>(), 16);
        assert_eq!(std::mem::size_of::<super::super::object_record::ObjectSlot>(), 48);
    });
    verify(&engine);
}

#[test]
fn inline_release_survives_wal_reopen_and_a_later_dump_clears_retained_flags() {
    for dump in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path());
        let buckets = engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let buckets = shard.bucket_index.bucket_map.keys().copied().collect::<Vec<_>>();
            assert_eq!(release_bucket_blocks_preserving_inline_pages(shard, &buckets).released_blocks, 32);
            buckets
        });
        verify(&engine);
        if dump {
            let manifest = engine.create_bucket_dump_manifest(1, buckets.clone()).unwrap();
            let decoded = decode_index_bytes(&manifest.index_bytes).unwrap();
            assert!(page_facts(&decoded).iter().all(|entry| entry.4 && !entry.5));
            engine.clear_dumped_bucket_dirty_state(1, &manifest);
            engine.shards.with_state_mut(1, |state| {
                let shard = state.unwrap();
                assert!(shard.strings().values().all(|slot| slot.record.retained_page_state() == (false, false)));
                for bucket in &buckets { assert!(reload_released_bucket(shard, 1, *bucket)); }
                assert!(page_facts(shard).iter().all(|entry| !entry.4 && !entry.5));
            });
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        drop(engine);
        let reopened = TemporalEngine::with_local_dirs(1 << 20,
            root.path().join("fresh-cache"), root.path().join("blocks"), root.path().join("indexes"));
        load(&reopened);
        verify(&reopened);
    }
}

#[test]
fn inline_release_keeps_mixed_owners_resident_and_a_reload_restores_every_owner() {
    for mismatch in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path());
        if !mismatch {
            // A FEATURE beside the strings: a kind whose block state a release does not keep, so
            // the dirty bucket holding it stays resident. (A hash was used here until a release
            // kept container block state too.)
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::FeatureAppend {
                    key: "key-0".into(),
                    points: vec![crate::FeaturePoint { timestamp_ms: 1_000, value: vec![7] }],
                },
            }).status.ok);
        }
        let bucket = engine.routing_bucket_for_key(1, "key-0");
        if mismatch {
            // A SECOND OWNER in the same bucket, written through the engine so it is filed through
            // the one door that adds an owner entry. The release records both objects and the reload
            // restores both, and the scoped reload is checked against a walk of the shard on the way.
            let second = (0..128).map(|i| format!("second-{i}"))
                .find(|key| block_routing_bucket(key, 0, 7) == bucket).unwrap();
            assert!(engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringSet { key: second, value: vec![8; 16] } }).status.ok);
        }
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let count = shard.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len();
            let states = shard.strings().iter().map(|(key, slot)| (key.clone(), slot.record)).collect::<BTreeMap<_, _>>();
            let outcome = release_bucket_blocks_preserving_inline_pages(shard, &[bucket]);
            if mismatch {
                // Every owner of the bucket is released and every owner comes back.
                assert_eq!(outcome.released_buckets, vec![bucket], "{outcome:?}");
                assert!(reload_released_bucket(shard, 1, bucket));
                assert_eq!(shard.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len(), count);
                // A released inline page is marked dirty; every address is unchanged.
                let after = shard.strings().iter().map(|(key, slot)| (key.clone(), format!("{:?}", slot.record.address()))).collect::<BTreeMap<_, _>>();
                assert_eq!(after, states.iter().map(|(key, record)| (key.clone(), format!("{:?}", record.address()))).collect::<BTreeMap<_, _>>());
            } else {
                assert!(outcome.released_buckets.is_empty(), "{outcome:?}");
                assert_eq!(outcome.refused_buckets, 1);
                assert_eq!(shard.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len(), count);
                assert_eq!(shard.strings().iter().map(|(key, slot)| (key.clone(), slot.record)).collect::<BTreeMap<_, _>>(), states);
            }
        });
    }
}

#[test]
fn inline_string_eviction_does_not_publish_or_encode_a_checkpoint() {
    check_inline_eviction(true);
}

#[test]
fn inline_string_eviction_leaves_pending_wal_writes_alone() {
    check_inline_eviction(false);
}

fn check_inline_eviction(background: bool) {
    use crate::engine::storage_lifecycle_methods::{EVICTION_RELEASE_RETRY_LOCKS, EVICTION_RELEASE_WINDOWS};

    for async_storage in [false, true] {
        for dump_fallback in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let engine = open_with_background_flush(root.path(), background);
            assert!(engine.set_config(crate::SetConfigRequest { shard_id: 1,
                config: crate::Config { version: 3, async_storage, ..Default::default() },
            }).ok);
            engine.use_sampled_eviction_for_test();
            // Keep setup flushes outside the measured interval. The isolated
            // case leaves the writes pending to catch an eviction-side flush.
            let wal = engine.write_ahead_log_store();
            let setup = wal.raw_stats(1);
            assert!(setup.last_sequence > 0);
            if background {
                wal.commit_barrier(1, setup.last_sequence).unwrap();
            } else {
                assert!(!wal.background_flush_started_for_test());
                assert!(setup.last_flushed_sequence < setup.last_sequence);
            }
            let before = wal.stats(1);
            if background {
                assert_eq!(before.last_flushed_sequence, setup.last_sequence);
            }
            let frontier = engine.storage_dump_wal_sequence(1);
            let dirty = engine.shards.with_state(1, |state| {
                state.unwrap().bucket_index.bucket_map.values().filter(|bucket| bucket.dirty()).count()
            });
            crate::engine::reset_index_encode_counts();
            crate::engine::reset_bucket_dump_manifest_io_counts();
            let retry_locks_before = EVICTION_RELEASE_RETRY_LOCKS.with(|count| count.get());
            let windows_before = EVICTION_RELEASE_WINDOWS.with(|count| count.get());
            let heap_by_bucket = engine.shards.with_state(1, |shard| {
                shard.unwrap()
                .bucket_index.bucket_map.iter()
                .map(|(bucket, node)| (*bucket, node.block_index.resident_heap_bytes()))
                .collect::<BTreeMap<_, _>>()
            });
            let report = engine.apply_storage_eviction(1, 0, 1, dump_fallback);
            assert_eq!(report.bucket_index_buckets_released, 1, "{report:?}");
            assert_eq!(EVICTION_RELEASE_RETRY_LOCKS.with(|count| count.get()), retry_locks_before);
            assert_eq!(EVICTION_RELEASE_WINDOWS.with(|count| count.get()), windows_before + 1);
            let released = engine.released_bucket_index_buckets(1);
            assert_eq!(released.len(), 1);
            let released_heap = heap_by_bucket[&released[0]];
            assert!(released_heap > 0);
            assert_eq!(
                report.bucket_index_bytes_before - report.bucket_index_bytes_after,
                released_heap,
            );
            assert!(report.dump_manifest_ids.is_empty(), "{report:?}");
            assert_eq!(report.dropped_object_count, 0);
            assert!(report.bucket_index_bytes_after < report.bucket_index_bytes_before);
            assert_eq!(crate::engine::index_encode_counts().encodes_total, 0);
            assert_eq!(crate::engine::bucket_dump_manifest_io_counts().file_writes, 0);
            assert_eq!(engine.storage_dump_wal_sequence(1), frontier);
            let after = wal.stats(1);
            assert_eq!(wal.raw_stats(1).last_sequence, setup.last_sequence);
            assert_eq!(after.last_flushed_sequence, before.last_flushed_sequence);
            assert_eq!((after.writes, after.flushes, after.syncs), (before.writes, before.flushes, before.syncs));
            assert_eq!(engine.shards.with_state(1, |state| {
                state.unwrap().bucket_index.bucket_map.values().filter(|bucket| bucket.dirty()).count()
            }), dirty);
            verify(&engine);
        }
    }
}

#[test]
fn cold_inline_pages_keep_overwrites_deletes_and_expiry_durable() {
    let root = tempfile::tempdir().unwrap();
    let engine = open(root.path());
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let buckets = shard.bucket_index.bucket_map.keys().copied().collect::<Vec<_>>();
        assert_eq!(release_bucket_blocks_preserving_inline_pages(shard, &buckets).released_blocks, 32);
    });
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringDelete { key: "key-1".into() },
    }).status.ok);
    assert_eq!(engine.shards.with_state(1, |state| {
        state.unwrap().bucket_index.bucket_owners.get().unwrap().entries()
    }), 31);
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringSet { key: "key-0".into(), value: b"new".to_vec() },
    }).status.ok);
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::CommonExpire { key: "key-2".into(), ttl_ms: 1 },
    }).status.ok);
    std::thread::sleep(std::time::Duration::from_millis(20));
    let expected = [("key-0", Some(b"new".to_vec())), ("key-1", None), ("key-2", None)];
    for (key, value) in &expected {
        assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: (*key).into() },
        }).response, CommandResponse::Bytes { value: value.clone() });
    }
    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let reopened = TemporalEngine::with_local_dirs(1 << 20,
        root.path().join("fresh-cache"), root.path().join("blocks"), root.path().join("indexes"));
    load(&reopened);
    for (key, value) in expected {
        assert_eq!(reopened.execute(ExecuteRequest { shard_id: 1,
            command: Command::StringGet { key: key.into() },
        }).response, CommandResponse::Bytes { value });
    }
}

#[test]
fn unsupported_mixed_owners_stay_resident_and_recover_after_dump_fallback() {
    for dump_fallback in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path());
        // A FEATURE beside the strings: a kind a release cannot rebuild, so the bucket holding it
        // must stay resident. (A hash was used here until hashes became releasable.)
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::FeatureAppend {
                key: "key-0".into(),
                points: vec![crate::FeaturePoint { timestamp_ms: 1_000, value: vec![7] }],
            },
        }).status.ok);
        engine.use_sampled_eviction_for_test();
        let mixed = engine.routing_bucket_for_key(1, "key-0");
        let report = engine.apply_storage_eviction(1, 0, 0, dump_fallback);
        assert!(report.bucket_index_buckets_released > 0, "{report:?}");
        assert_eq!(report.dropped_object_count, 0);
        assert_eq!(report.dump_manifest_ids.is_empty(), !dump_fallback, "{report:?}");
        assert_eq!(report.bucket_index_release_refused, 1);
        assert!(engine.shards.with_state(1, |state| {
            state.unwrap().bucket_index.bucket_map.get(&mixed).unwrap().in_memory()
        }));
        verify(&engine);
        let hash = ExecuteRequest { shard_id: 1,
            command: Command::FeatureQuery { key: "key-0".into(), start_ms: 0, end_ms: u64::MAX, count: None } };
        let expected = engine.execute(hash.clone());
        assert!(expected.status.ok, "{:?}", expected.status);
        assert!(format!("{:?}", expected.response).contains("1000"), "{:?}", expected.response);
        engine.write_ahead_log_store().flush(1).unwrap();
        drop(engine);
        let reopened = TemporalEngine::with_local_dirs(1 << 20,
            root.path().join("fresh-cache"), root.path().join("blocks"), root.path().join("indexes"));
        load(&reopened);
        verify(&reopened);
        assert_eq!(reopened.execute(hash).response, expected.response);
    }
}

// ---- A DIRTY CONTAINER BUCKET IS RELEASED WITH NO DUMP FIRST ----------------------------------
//
// An evicted slot is dropped from memory without being dumped; its dirty state stays with it and
// a later dump captures it. A container block (hash, set, sorted set, list) keeps its dirty and
// deleted bits in `released_block_states` across the release, as a string keeps them in its
// record, so a dirty container bucket is released the same way.

const HASH_KEYS: usize = 16;

fn open_with_hashes(root: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(1 << 20,
        root.join("cache"), root.join("blocks"), root.join("indexes"));
    load(&engine);
    assert!(engine.set_config(crate::SetConfigRequest {
        shard_id: 1,
        config: crate::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    for index in 0..HASH_KEYS {
        assert!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashSet {
                key: format!("hash-{index}"), field: "field".into(), value: vec![index as u8; 64],
            },
        }).status.ok);
    }
    engine
}

fn verify_hashes(engine: &TemporalEngine) {
    for index in 0..HASH_KEYS {
        assert_eq!(engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGet { key: format!("hash-{index}"), field: "field".into() },
        }).response, CommandResponse::Bytes { value: Some(vec![index as u8; 64]) });
    }
}

fn hash_block_facts(shard: &ShardState) -> Vec<(String, u64, u64, u64, bool, bool)> {
    let mut facts = collect_bucket_index_live_block_entries(shard).into_iter()
        .filter(|entry| entry.kind.as_str() == "hash")
        .map(|entry| (entry.object_key.to_string(), entry.address.block_slab_id(), entry.address.offset(),
            entry.address.length(), entry.dirty, entry.deleted))
        .collect::<Vec<_>>();
    facts.sort();
    facts
}

/// THE RELEASE KEEPS EACH HASH BLOCK'S DIRTY BIT AND THE RELOAD PUTS IT BACK. The plant
/// (`CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST`) still releases the dirty bucket but keeps no
/// state, and the same comparison must then fail: a reload rebuilds the blocks clean, and the
/// bucket's next dump would no longer see them as dirty.
#[test]
fn a_dirty_hash_bucket_is_released_with_no_dump_and_reloads_with_its_blocks_dirty() {
    for plant in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = open_with_hashes(root.path());
        super::CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST.with(|cell| cell.set(plant));
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let buckets = shard.bucket_index.bucket_map.keys().copied().collect::<Vec<_>>();
            let before = hash_block_facts(shard);
            assert!(before.len() >= HASH_KEYS, "the fixture filed {} hash blocks for {HASH_KEYS} hashes", before.len());
            assert!(before.iter().any(|fact| fact.4), "DENOMINATOR: no hash block was dirty: {before:?}");
            assert!(shard.bucket_index.bucket_map.values().all(|node| node.dirty() && releasable_while_dirty(node)));
            // The strict pass still refuses every one of them: it keeps no state.
            let strict = release_bucket_blocks(shard, &buckets);
            assert!(strict.released_buckets.is_empty(), "{strict:?}");
            assert_eq!(strict.refusals.bucket_dirty, buckets.len());
            let released = release_bucket_blocks_preserving_inline_pages(shard, &buckets);
            assert_eq!(released.released_buckets, buckets, "{released:?}");
            assert!(shard.bucket_index.bucket_map.values().all(|node| node.dirty() && !node.in_memory()),
                "a release must keep the bucket node dirty: its log claim lives there");
            for bucket in &buckets {
                assert!(reload_released_bucket(shard, 1, *bucket));
            }
            assert!(shard.bucket_index.released_block_states.is_empty(), "a reload left kept state behind");
            let after = hash_block_facts(shard);
            if plant {
                assert_ne!(after, before, "PLANT: with no kept state the reload still restored every dirty bit");
            } else {
                assert_eq!(after, before, "a reload did not restore the hash blocks' state");
            }
        });
        super::CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST.with(|cell| cell.set(false));
        verify_hashes(&engine);
    }
}

/// A CHECKPOINT TAKEN WHILE A DIRTY HASH BUCKET IS RELEASED RECORDS ITS BLOCKS DIRTY, AND A RESTORE
/// SERVES EVERY ELEMENT. The whole index image is written while every hash bucket is released, and
/// the hash blocks it records carry the dirty bits they had before the release. A durability guard,
/// not plant-proven: a released bucket stays dirty and its image is completed from the model maps,
/// so dropping the kept per-block bits does not change what the checkpoint records.
#[test]
fn a_checkpoint_taken_while_a_dirty_hash_bucket_is_released_keeps_its_state_and_restores_every_element() {
    let root = tempfile::tempdir().unwrap();
    let engine = open_with_hashes(root.path());
    let before = engine.shards.with_state(1, |state| hash_block_facts(state.unwrap()));
    assert!(before.iter().any(|fact| fact.4), "DENOMINATOR: no hash block was dirty: {before:?}");
    let buckets = engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let buckets = shard.bucket_index.bucket_map.keys().copied().collect::<Vec<_>>();
        let released = release_bucket_blocks_preserving_inline_pages(shard, &buckets);
        assert_eq!(released.released_buckets, buckets, "{released:?}");
        buckets
    });
    assert!(!buckets.is_empty());

    engine.flush_shard_index(1);
    let image = decode_index_bytes(&std::fs::read(engine.index_path(1)).expect("the checkpoint was written"))
        .expect("the checkpoint decodes");
    assert_eq!(hash_block_facts(&image), before, "the checkpoint taken while released lost the hash blocks' state");
    verify_hashes(&engine);

    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let reopened = TemporalEngine::with_local_dirs(1 << 20,
        root.path().join("fresh-cache"), root.path().join("blocks"), root.path().join("indexes"));
    load(&reopened);
    verify_hashes(&reopened);
}

/// THE WHOLE EVICTION, NO DUMP, THEN A DUMP AND A RESTART. The eviction releases the dirty hash
/// buckets without writing a dump or moving the dump frontier, the next dump captures the
/// released buckets as dirty and clears the kept state, and a reopen serves every value.
#[test]
fn a_dirty_hash_bucket_evicted_with_no_dump_is_captured_by_the_next_dump_and_survives_a_restart() {
    let root = tempfile::tempdir().unwrap();
    let engine = open_with_hashes(root.path());
    engine.use_sampled_eviction_for_test();
    let frontier = engine.storage_dump_wal_sequence(1);
    crate::engine::reset_bucket_dump_manifest_io_counts();
    let report = engine.apply_storage_eviction(1, 0, 0, true);
    assert!(report.bucket_index_buckets_released > 0, "{report:?}");
    assert!(report.dump_manifest_ids.is_empty(), "a dirty hash bucket was dumped before eviction: {report:?}");
    assert_eq!(crate::engine::bucket_dump_manifest_io_counts().file_writes, 0);
    assert_eq!(engine.storage_dump_wal_sequence(1), frontier, "the eviction moved the dump frontier");
    verify_hashes(&engine);

    let released = engine.released_bucket_index_buckets(1);
    assert!(!released.is_empty());
    let manifest = engine.create_bucket_dump_manifest(1, released.clone()).unwrap();
    let decoded = decode_index_bytes(&manifest.index_bytes).unwrap();
    assert!(hash_block_facts(&decoded).iter().any(|fact| fact.4),
        "the dump did not capture the released hash blocks as dirty");
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        for bucket in &released {
            assert!(!shard.bucket_index.released_block_states.get(bucket)
                .is_some_and(|kept| kept.iter().any(|state| state.3)),
                "kept state still says dirty after the dump captured bucket {bucket}");
            assert!(reload_released_bucket(shard, 1, *bucket));
        }
        assert!(hash_block_facts(shard).iter().all(|fact| !fact.4 && !fact.5));
    });

    engine.write_ahead_log_store().flush(1).unwrap();
    drop(engine);
    let reopened = TemporalEngine::with_local_dirs(1 << 20,
        root.path().join("fresh-cache"), root.path().join("blocks"), root.path().join("indexes"));
    load(&reopened);
    verify_hashes(&reopened);
}

/// A ROW THE BUCKET NEVER HELD A BLOCK FOR IS NOT RESTORED BY A RELOAD, AND IS NOT LOST BY A RELEASE.
///
/// Two production paths leave a model-map row with an address and no bucket entry: a replayed context
/// node (it installs only the hash element) and a string reconstructed with no filing evidence. The
/// release names blocks from the bucket's block list, so it never drops them, and a reload restores
/// what the release dropped: the block count comes back unchanged and the row still reads.
#[test]
fn a_row_with_no_block_in_the_bucket_is_neither_dropped_by_a_release_nor_invented_by_a_reload() {
    for context_node in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path());
        let bucket = engine.routing_bucket_for_key(1, "key-0");
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let unfiled = (0..128).map(|i| format!("unfiled-{i}"))
                .find(|key| block_routing_bucket(key, 0, 7) == bucket).unwrap();
            let address = ElementEntry::from_parts(9, 999, 3, Some(0), Some(1));
            if context_node {
                shard.bucket_index.hashes.replay_install_element(&unfiled, Arc::from("meta"), address.clone());
            } else {
                let mut slot = shard.strings()["key-0"].clone();
                slot.set_address(&address);
                shard.strings_mut().insert(unfiled.as_str().into(), slot);
                shard.strings_mut().unverify_string(&unfiled);
            }
            let count = shard.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len();
            let outcome = release_bucket_blocks_preserving_inline_pages(shard, &[bucket]);
            assert_eq!(outcome.released_buckets, vec![bucket], "{outcome:?}");
            assert!(reload_released_bucket(shard, 1, bucket));
            assert_eq!(shard.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len(), count,
                "a reload changed the bucket's block count (context_node={context_node})");
            if context_node {
                assert!(shard.bucket_index.hashes.get(&unfiled).is_some(), "the replayed row is gone");
            } else {
                assert_eq!(shard.string_address(&unfiled).map(|a| format!("{a:?}")), Some(format!("{address:?}")));
            }
        });
    }
}
