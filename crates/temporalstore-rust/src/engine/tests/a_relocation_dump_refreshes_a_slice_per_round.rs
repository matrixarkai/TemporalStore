// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A RELOCATION DUMP REFRESHES A CAPPED SLICE PER ROUND, AND NO VACATED SLAB IS RELEASED EARLY.
//!
//! A compaction vacates slabs that the shard's dump manifest still names. The plan refreshes the
//! buckets of that manifest a capped slice per round, until newer manifests cover every one of
//! them and prune drops the old manifest. Checked here:
//!   * the refresh takes several rounds (more buckets than the cap), each within the cap;
//!   * until the set is empty, every vacated slab is still named by a manifest on disk;
//!   * a reopen in the middle reads every key back;
//!   * the set empties within ceil(buckets / cap) + 1 rounds -- including a bucket whose last key
//!     was deleted before the compaction and a bucket whose block list was released, both of which
//!     a dump must still be able to cover, or the round repeats for ever
//!     (`relocation_dump_rounds_without_progress`).

use super::*;
use std::collections::BTreeSet;

const SHARD: u64 = 1;
const ROUTING_END: u32 = 63;
const KEYS: usize = 640;
const CAP: usize = 8;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(16 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: ROUTING_END, readonly: false,
        table_name: String::new(),
    }).status.ok);
    engine
}

fn key_at(item: usize) -> String {
    format!("moved-{item:04}")
}

fn value_for(item: usize) -> Vec<u8> {
    vec![(item % 251) as u8; 80]
}

fn read(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    match engine.execute(ExecuteRequest { shard_id: SHARD, command: Command::StringGet { key: key.to_string() } }).response {
        CommandResponse::Bytes { value } => value,
        _ => None,
    }
}

/// Every slab a dump manifest on disk names.
fn named_slabs(engine: &TemporalEngine) -> BTreeSet<u64> {
    engine
        .list_bucket_dump_manifests(SHARD)
        .iter()
        .flat_map(|manifest| manifest.block_slab_ids.iter().copied())
        .collect()
}

fn round(engine: &TemporalEngine) -> crate::engine::reports::StorageLifecycleReport {
    engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: SHARD,
        max_dump_buckets_per_round: CAP,
        prune_bucket_dump_manifests: true,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    })
}

#[test]
fn a_relocation_dump_refreshes_a_slice_per_round_and_releases_nothing_early() {
    let _physical = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().unwrap();
    let mut engine = engine_at(dir.path());
    let emptied = engine.routing_bucket_for_key(SHARD, &key_at(0));
    let released_bucket = (0..KEYS)
        .map(|item| engine.routing_bucket_for_key(SHARD, &key_at(item)))
        .find(|bucket| *bucket != emptied)
        .expect("a second bucket");
    // A released bucket retains its original page. Give it its own slab so it cannot
    // keep every other key's source slab live after those keys have been relocated.
    for released_phase in [false, true] {
        if released_phase {
            engine.block_store.roll_slab_for_shard(SHARD).unwrap();
        }
        for item in (0..KEYS).filter(|item|
            (engine.routing_bucket_for_key(SHARD, &key_at(*item)) == released_bucket) == released_phase)
        {
            assert!(engine.execute_durable(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: key_at(item), value: value_for(item) },
            }).status.ok);
        }
    }
    let released_source_slabs: BTreeSet<u64> = (0..KEYS)
        .filter(|item| engine.routing_bucket_for_key(SHARD, &key_at(*item)) == released_bucket)
        .map(|item| engine.string_block_address(SHARD, &key_at(item))
            .expect("a seeded released-bucket page").block_slab_id())
        .collect();
    assert!(!released_source_slabs.is_empty());
    assert!((0..KEYS)
        .filter(|item| engine.routing_bucket_for_key(SHARD, &key_at(*item)) != released_bucket)
        .all(|item| !released_source_slabs.contains(&engine.string_block_address(SHARD, &key_at(item))
            .expect("a seeded drainable page").block_slab_id())),
        "the released bucket must not share a source slab with the drainable keys");
    let old = engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true)
        .expect("the clearing dump failed");
    assert!(!old.block_slab_ids.is_empty()
        && old.block_slab_ids.iter().all(|slab| !crate::wal_record::is_wal_resident(*slab)),
        "the relocation fixture needs real physical source slabs");
    let covered: BTreeSet<u32> = old.bucket_ids.iter().copied().collect();
    assert!(covered.len() > CAP * 2, "the dump covers {} buckets, too few for several rounds", covered.len());
    // One bucket loses its last key before the compaction: a dump must still cover it.
    let deleted: BTreeSet<usize> = (0..KEYS).filter(|item| engine.routing_bucket_for_key(SHARD, &key_at(*item)) == emptied).collect();
    for item in &deleted {
        assert!(engine.execute(ExecuteRequest { shard_id: SHARD, command: Command::StringDelete { key: key_at(*item) } }).status.ok);
    }
    engine.write_ahead_log_store().flush(SHARD).expect("commit the deleted bucket before relocation");
    // A second bucket has its block list released: still routable, and a dump must still cover it.
    let (released, _blocks, refused) = engine.release_bucket_index_blocks(SHARD, vec![released_bucket]);
    assert!(released > 0 && refused == 0,
        "bucket {released_bucket} was not released (released {released}, refused {refused}), so that case did not happen");
    let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter()
        .filter(|slab| !released_source_slabs.contains(slab)).collect();
    engine.block_store.roll_slab_for_shard(SHARD).unwrap();
    engine.compact_shard_blocks_draining_sliced(SHARD, drain.clone(), 200).expect("the compaction failed");
    let vacated: BTreeSet<u64> = drain.iter().copied().filter(|slab| old.block_slab_ids.contains(slab)).collect();
    assert!(!vacated.is_empty(), "no vacated slab is named by the dump, so this measures nothing");
    let after_compaction = engine.storage_lifecycle_plan(crate::engine::reports::StorageLifecycleRequest {
        shard_id: SHARD,
        max_dump_buckets_per_round: CAP,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    assert!(vacated.iter().all(|slab| after_compaction.stale_block_slab_ids.contains(slab)),
        "the source slabs must actually be vacated before the refresh starts: {after_compaction:?}");
    assert!(after_compaction.reasons.iter().any(|reason| reason == "slot_dump_refresh_after_relocation"),
        "the real planner must request a relocation refresh: {after_compaction:?}");

    let no_progress_before = crate::engine::relocation_dump_rounds_without_progress();
    let limit = covered.len().div_ceil(CAP) + 1;
    let mut refresh_rounds = 0usize;
    let mut reopened = false;
    for _ in 0..limit + 2 {
        let report = round(&engine);
        if !report.plan.reasons.iter().any(|reason| reason == "slot_dump_refresh_after_relocation") {
            break;
        }
        refresh_rounds += 1;
        assert!(report.plan.selected_dump_buckets.len() <= CAP,
            "a round selected {} buckets, over the cap of {CAP}", report.plan.selected_dump_buckets.len());
        let named = named_slabs(&engine);
        for slab in &vacated {
            assert!(named.contains(slab),
                "vacated slab {slab} stopped being named by a manifest while the refresh was still pending");
        }
        if refresh_rounds == 2 && !reopened {
            drop(engine);
            engine = engine_at(dir.path());
            reopened = true;
            let wrong = (0..KEYS).filter(|item| {
                let expected = (!deleted.contains(item)).then(|| value_for(*item));
                read(&engine, &key_at(*item)) != expected
            }).count();
            assert_eq!(wrong, 0, "{wrong} of {KEYS} keys read back wrong after the reopen in the middle");
        }
    }
    assert!(reopened, "the refresh ended before the reopen, so the reopen measured nothing");
    assert!(refresh_rounds >= 2, "the refresh took {refresh_rounds} round(s): the cap did not bound it");
    assert!(refresh_rounds <= limit,
        "the refresh was still asking after {refresh_rounds} rounds (limit {limit}): a bucket no dump covers keeps it alive");
    assert_eq!(crate::engine::relocation_dump_rounds_without_progress(), no_progress_before,
        "a dump left the relocation set no smaller");
    let named = named_slabs(&engine);
    assert!(vacated.iter().all(|slab| !named.contains(slab)),
        "the refresh ended and a manifest still names a vacated slab: it is pinned for good");
    let wrong = (0..KEYS).filter(|item| {
        let expected = (!deleted.contains(item)).then(|| value_for(*item));
        read(&engine, &key_at(*item)) != expected
    }).count();
    assert_eq!(wrong, 0, "{wrong} of {KEYS} keys read back wrong at the end");
}
