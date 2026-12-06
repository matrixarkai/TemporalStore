// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A VALUE MOVED OUT OF THE LOG RE-FILES ITS BUCKET UNDER THE RECORD IT CAME FROM.
//!
//! A move writes no log record, so a bucket it made dirty used to carry a claim of 0. Such a bucket
//! adds nothing to the undumped figures, so only a forced dump could clear it, and while it stayed
//! dirty the reclaim plan could not name its floor. The re-point now claims the WAL sequence of the
//! record the value was read from: the log keeps that record until a dump captures the new address,
//! and the bucket ranks among the dirty ones by that sequence.
//!
//! PLANT: `MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT` leaves the claim at 0, and the second test requires
//! the old shape -- a dirty bucket with no claim -- so the first test's assertion can fail.

use crate::engine::{MOVED_CLAIM_KEEPS_A_LATER_ONE_FOR_PLANT, MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT};
use crate::engine::{Command, ExecuteRequest, TemporalEngine};

const SHARD: u64 = 1;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    // Routing buckets 0..1023, so that two keys can share a bucket.
    let loaded = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "moved-claim".to_string(),
        shard_uri: "local://moved-claim/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(loaded.status.ok, "load shard {SHARD}: {:?}", loaded.status);
    // THE LOG CARRIES VALUES, as it does on a server: a string stays in its log record until a move.
    let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
    engine
}

/// Writes log-resident values, captures them in a dump that moves nothing, then runs the periodic
/// move with no bound. Returns the engine (dir kept alive by the caller) and the log's last sequence.
fn moved_after_a_clean_dump(dir: &std::path::Path, plant: bool) -> (TemporalEngine, u64) {
    let engine = open(dir);
    for index in 0..64 {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("moved-{index:04}"), value: vec![b'm'; 128] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let last = engine.write_ahead_log_store().stats_without_rescan(SHARD).last_sequence;
    let dirty: Vec<u32> = engine.shards.with_state(SHARD, |state| {
        state
            .map(|shard| shard.bucket_index.bucket_map.dirty_buckets_by_claim().iter().map(|(_, bucket)| *bucket).collect())
            .unwrap_or_default()
    });
    assert!(!dirty.is_empty(), "CONTROL: the writes dirtied no bucket");
    engine.dump_without_moving_for_test(SHARD, dirty);
    // NON-VACUITY: the dump left every bucket clean and every value still in the log.
    assert_eq!(engine.dirty_bucket_count(SHARD), 0, "CONTROL: the dump left a bucket dirty");
    assert!(engine.registration_count_for_test(SHARD) > 0, "CONTROL: no value stayed in the log");

    MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(|cell| cell.set(plant));
    let moved = engine.materialize_periodic_resident_blocks(SHARD, 0);
    MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(|cell| cell.set(false));
    assert!(moved > 0, "CONTROL: the periodic move moved nothing");
    assert!(engine.dirty_bucket_count(SHARD) > 0, "CONTROL: the move re-filed no bucket");
    (engine, last)
}

#[test]
fn a_value_moved_out_of_the_log_refiles_its_bucket_under_the_records_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, last) = moved_after_a_clean_dump(dir.path(), false);
    assert!(
        !engine.has_dirty_bucket_without_wal_claim(SHARD),
        "a bucket the move re-filed carries no log claim"
    );
    let claim = engine.oldest_dirty_claim(SHARD).expect("the re-filed buckets published no oldest claim");
    assert!(claim >= 1 && claim <= last, "claim {claim} outside the log 1..={last}");
    // The claim holds the log from the moved record on, so the undumped figure is not empty.
    assert!(engine.undumped_wal_bytes(SHARD) > 0, "the re-filed buckets count no undumped bytes");
}

#[test]
fn reading_a_moved_bucket_as_unclaimed_restores_the_claim_zero_refile() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) = moved_after_a_clean_dump(dir.path(), true);
    assert!(
        engine.has_dirty_bucket_without_wal_claim(SHARD),
        "PLANT: with the claim left unknown the move must re-file a bucket with no claim"
    );
}

/// Two keys of one routing bucket.
fn two_keys_in_one_bucket(engine: &TemporalEngine) -> (String, String) {
    let mut first_of = std::collections::BTreeMap::new();
    for index in 0..8192 {
        let key = format!("shared-{index:05}");
        let bucket = engine.routing_bucket_for_key(SHARD, &key);
        if let Some(other) = first_of.insert(bucket, key.clone()) {
            return (other, key);
        }
    }
    panic!("no two keys shared a routing bucket");
}

fn set(engine: &TemporalEngine, key: &str, byte: u8) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key.to_string(), value: vec![byte; 128] },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

/// A value is written and dumped, a NEWER write dirties its bucket, then the value is moved out of
/// the log. Returns (the source record's sequence, the bucket's claim after the move).
fn claim_after_moving_under_a_later_claim(dir: &std::path::Path, plant: bool) -> (u64, u64) {
    let engine = open(dir);
    let (older, newer) = two_keys_in_one_bucket(&engine);
    set(&engine, &older, b'a');
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let source = engine.write_ahead_log_store().stats_without_rescan(SHARD).last_sequence;
    set(&engine, &newer, b'b');
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let dirty: Vec<u32> = engine.shards.with_state(SHARD, |state| {
        state
            .map(|shard| shard.bucket_index.bucket_map.dirty_buckets_by_claim().iter().map(|(_, bucket)| *bucket).collect())
            .unwrap_or_default()
    });
    assert!(!dirty.is_empty(), "CONTROL: the writes dirtied no bucket");
    engine.dump_without_moving_for_test(SHARD, dirty);
    assert_eq!(engine.dirty_bucket_count(SHARD), 0, "CONTROL: the dump left a bucket dirty");
    // The later write: the bucket is dirty again, claiming a record after the older value's.
    set(&engine, &newer, b'c');
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let later = engine.oldest_dirty_claim(SHARD).expect("the later write left no claim");
    assert!(later > source, "CONTROL: the bucket's claim {later} is not later than the source record {source}");

    MOVED_CLAIM_KEEPS_A_LATER_ONE_FOR_PLANT.with(|cell| cell.set(plant));
    let moved = engine.materialize_periodic_resident_blocks(SHARD, 0);
    MOVED_CLAIM_KEEPS_A_LATER_ONE_FOR_PLANT.with(|cell| cell.set(false));
    assert!(moved > 0, "CONTROL: the periodic move moved nothing");
    (source, engine.oldest_dirty_claim(SHARD).expect("the move left the bucket with no claim"))
}

#[test]
fn a_bucket_claiming_a_later_record_is_lowered_to_the_one_a_moved_value_came_from() {
    let dir = tempfile::tempdir().unwrap();
    let (source, claim) = claim_after_moving_under_a_later_claim(dir.path(), false);
    assert!(
        claim <= source,
        "the bucket still claims record {claim}, after the record {source} its moved value came from, \
         so the log can be trimmed past the record the last dump's bucket record names"
    );
}

#[test]
fn a_moved_value_that_keeps_a_later_claim_leaves_the_log_free_to_pass_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let (source, claim) = claim_after_moving_under_a_later_claim(dir.path(), true);
    assert!(
        claim > source,
        "PLANT: with a later claim kept the bucket must claim after the source record: {claim} vs {source}"
    );
}

#[test]
fn a_string_move_preserves_a_bucket_that_was_already_dirty_with_an_unknown_claim() {
    let _value_once = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (first, second) = two_keys_in_one_bucket(&engine);
    set(&engine, &first, b'a');
    set(&engine, &second, b'b');
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let bucket = engine.routing_bucket_for_key(SHARD, &first);
    assert_eq!(engine.routing_bucket_for_key(SHARD, &second), bucket);
    assert!(engine.registration_count_for_test(SHARD) >= 2);
    // Legacy or unqualified recovery debt is deliberately introduced, not inferred from a move.
    engine.shards.with_state_mut(SHARD, |state| {
        let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
        assert!(node.dirty() && node.first_dirty_wal_sequence > 0);
        node.first_dirty_wal_sequence = 0;
    });
    let moved = engine.materialize_periodic_resident_blocks(SHARD, 0);
    assert!(moved >= 2, "CONTROL: both actual log-resident strings must move");
    engine.shards.with_state(SHARD, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(node.dirty());
        assert_eq!(node.first_dirty_wal_sequence, 0, "one moved record qualified unrelated unknown debt");
    });
    assert!(engine.has_dirty_bucket_without_wal_claim(SHARD));
    let plan = engine.storage_wal_reclaim_plan(SHARD, Vec::new(), Vec::new());
    assert!(!plan.safe_to_reclaim);
    assert_eq!(engine.apply_storage_wal_reclaim(plan).wal_records_removed, 0);
    let check = |engine: &TemporalEngine| {
        for (key, byte) in [(&first, b'a'), (&second, b'b')] {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD, command: Command::StringGet { key: key.clone() },
            });
            assert!(response.status.ok);
            assert!(matches!(&response.response,
                crate::types::CommandResponse::Bytes { value: Some(value) }
                    if value.as_slice() == vec![byte; 128].as_slice()), "{response:?}");
        }
    };
    check(&engine);
    drop(engine);
    let reopened = open(dir.path());
    check(&reopened);
}
