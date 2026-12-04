// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CONTAINER MOVED OUT OF THE LOG RE-FILES ITS BUCKET UNDER THE RECORD IT CAME FROM.
//!
//! The dump's pre-capture move re-points log-resident hash fields, set and sorted-set members and
//! list items into slabs and marks their keys dirty. A bucket marked dirty with no claim reads as
//! "unknown", and one unknown claim anywhere in a shard keeps a dump from answering a frontier. A
//! moved string already claims the record it came from; the container move now does too.
//!
//! WHAT THIS DRIVES. Hashes are written (their blocks stay in the log), their buckets are made clean
//! with no claim, as after a dump, and the container move runs with no bucket selected. No dirty
//! bucket may then be left with an unknown claim.
//!
//! PLANT: `CONTAINER_MOVE_CLAIMS_NOTHING_FOR_PLANT` leaves the claim at 0 and must leave a dirty
//! bucket without one.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "container-claim".to_string(),
        shard_uri: "local://container-claim/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
    engine
}

/// Returns (registrations the container move retired, whether a dirty bucket was left with no claim).
fn move_containers(plant: bool) -> (usize, bool) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for hash in 0..30 {
        for field in 0..4 {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashSet {
                    key: format!("claimed-hash-{hash:02}"),
                    field: format!("f{field}"),
                    value: vec![b'c'; 48],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    }
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    // The buckets go clean with no claim, as they do after a dump that captured them.
    let buckets: Vec<u32> = engine.shards.with_state(SHARD, |state| {
        state
            .map(|shard| shard.bucket_index.bucket_map.dirty_buckets_by_claim().iter().map(|(_, bucket)| *bucket).collect())
            .unwrap_or_default()
    });
    assert!(!buckets.is_empty(), "CONTROL: the writes dirtied no bucket");
    engine.shards.with_state_mut(SHARD, |state| {
        let shard = state.unwrap();
        shard.dirty_objects.drain_buckets(&buckets);
        for bucket in &buckets {
            if let Some(mut node) = shard.bucket_index.bucket_map.get_mut(bucket) {
                node.set_dirty(false);
                node.first_dirty_wal_sequence = 0;
                node.first_dirty_index_log_sequence = 0;
            }
        }
    });
    assert!(
        !engine.has_dirty_bucket_without_wal_claim(SHARD),
        "CONTROL: a bucket was dirty before the move"
    );
    crate::engine::CONTAINER_MOVE_CLAIMS_NOTHING_FOR_PLANT.with(|cell| cell.set(plant));
    let retired = engine.materialize_resident_container_blocks_in_buckets(SHARD, &std::collections::BTreeSet::new());
    crate::engine::CONTAINER_MOVE_CLAIMS_NOTHING_FOR_PLANT.with(|cell| cell.set(false));
    (retired, engine.has_dirty_bucket_without_wal_claim(SHARD))
}

#[test]
fn a_container_move_leaves_no_dirty_bucket_with_an_unknown_claim() {
    let (retired, unclaimed) = move_containers(false);
    assert!(retired > 0, "CONTROL: the move retired no registration, so it moved nothing");
    assert!(!unclaimed, "the container move re-filed a bucket with no claim on the log");
}

#[test]
fn a_container_move_planted_to_claim_nothing_leaves_a_dirty_bucket_with_no_claim() {
    let (retired, unclaimed) = move_containers(true);
    assert!(retired > 0, "CONTROL: the move retired no registration, so it moved nothing");
    assert!(unclaimed, "PLANT: with the claim switched off the move must re-file a bucket with none");
}

/// One bucket is dirty at claim 0 before the move (an unknown debt), the others are clean. Returns
/// (that bucket's claim after the move, how many of the other buckets the move re-filed with a claim).
fn move_with_one_unknown_bucket() -> (u64, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for hash in 0..30 {
        for field in 0..4 {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashSet {
                    key: format!("claimed-hash-{hash:02}"),
                    field: format!("f{field}"),
                    value: vec![b'c'; 48],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    }
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let buckets: Vec<u32> = engine.shards.with_state(SHARD, |state| {
        state
            .map(|shard| shard.bucket_index.bucket_map.dirty_buckets_by_claim().iter().map(|(_, bucket)| *bucket).collect())
            .unwrap_or_default()
    });
    assert!(buckets.len() > 1, "CONTROL: the writes dirtied fewer than two buckets");
    let unknown = buckets[0];
    engine.shards.with_state_mut(SHARD, |state| {
        let shard = state.unwrap();
        for bucket in &buckets {
            if let Some(mut node) = shard.bucket_index.bucket_map.get_mut(bucket) {
                node.first_dirty_wal_sequence = 0;
                node.first_dirty_index_log_sequence = 0;
                if *bucket != unknown {
                    node.set_dirty(false);
                }
            }
        }
        let clean: Vec<u32> = buckets.iter().copied().filter(|bucket| *bucket != unknown).collect();
        shard.dirty_objects.drain_buckets(&clean);
    });
    engine.materialize_resident_container_blocks_in_buckets(SHARD, &std::collections::BTreeSet::new());
    engine.shards.with_state(SHARD, |state| {
        let shard = state.unwrap();
        let claim = |bucket: &u32| shard.bucket_index.bucket_map.get(bucket).map(|node| node.first_dirty_wal_sequence).unwrap_or(0);
        let claimed = buckets.iter().filter(|bucket| **bucket != unknown && claim(bucket) > 0).count();
        (claim(&unknown), claimed)
    })
}

#[test]
fn a_container_move_leaves_a_bucket_already_dirty_at_claim_zero_unknown() {
    let (unknown_claim, claimed) = move_with_one_unknown_bucket();
    assert!(claimed > 0, "CONTROL: the move claimed no other bucket, so it moved nothing here");
    assert_eq!(unknown_claim, 0, "the move narrowed an unknown claim it could not know");
}
