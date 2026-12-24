// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A DUMP WRITES ITS BUCKET RECORDS WHETHER OR NOT THE CLAIMS COULD ANSWER A FRONTIER.
//!
//! A dump clears the dirty state of the buckets it selected, and its bucket records are what a load
//! folds for them afterwards. The records were appended only when the dump also recorded a frontier,
//! and a frontier is recorded only when every dirty bucket's claim is known. A bucket with an unknown
//! claim (claim 0) anywhere in the shard therefore made a dump clear its buckets and write NO record
//! for them; once a later dump recorded a frontier past them the log behind them was trimmed, and
//! what they held was in no record and no log.
//!
//! WHAT THIS DRIVES. A hash is written once. Another bucket is given an unknown claim, so the claims
//! cannot answer a frontier. A dump of only the hash's bucket runs (it must record no frontier: the
//! control), then a dump of everything else records one, the log is reclaimed past the hash's write,
//! and the engine is reopened. Every field of the hash must read back.
//!
//! PLANT: `DUMP_RECORDS_ONLY_WITH_A_FRONTIER_FOR_PLANT` restores the old shape and must lose the hash.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const FIELDS: usize = 20;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "records-without-a-frontier".to_string(),
        shard_uri: "local://records-without-a-frontier/1".to_string(),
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

fn field_name(field: usize) -> String {
    format!("f{field:02}")
}

fn value(field: usize) -> Vec<u8> {
    format!("kept-{field}").into_bytes()
}

/// Returns (fields of the hash that read back wrong after the reopen, log records the reclaim removed).
fn run(plant: bool) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let removed;
    {
        let engine = open(dir.path());
        let hash = "kept-hash".to_string();
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::HashMultiSet {
                key: hash.clone(),
                entries: (0..FIELDS).map(|field| (field_name(field), value(field))).collect(),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
        let hash_bucket = engine.routing_bucket_for_key(SHARD, &hash);
        // Filler strings in other buckets; one of their buckets is given an unknown claim.
        let mut other_bucket = None;
        for item in 0..64 {
            let key = format!("filler-{item:03}");
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: key.clone(), value: vec![b'f'; 48] },
            });
            assert!(response.status.ok, "{:?}", response.status);
            let bucket = engine.routing_bucket_for_key(SHARD, &key);
            if bucket != hash_bucket && other_bucket.is_none() {
                other_bucket = Some(bucket);
            }
        }
        let other_bucket = other_bucket.expect("every filler routed to the hash's bucket");
        engine.write_ahead_log_store().flush(SHARD).unwrap();
        engine.shards.with_state_mut(SHARD, |state| {
            let nodes = &mut state.unwrap().bucket_index.bucket_map;
            let mut node = nodes.get_mut(&other_bucket).expect("the filler's bucket is not dirty");
            node.first_dirty_wal_sequence = 0;
            node.first_dirty_index_log_sequence = 0;
        });

        // THE DUMP OF THE HASH'S BUCKET ALONE: the other bucket's claim is unknown, so no frontier.
        crate::engine::bucket_dump_manifest_methods::DUMP_RECORDS_ONLY_WITH_A_FRONTIER_FOR_PLANT
            .with(|cell| cell.set(plant));
        engine.create_bucket_dump_manifest_and_clear(SHARD, vec![hash_bucket], true).unwrap();
        crate::engine::bucket_dump_manifest_methods::DUMP_RECORDS_ONLY_WITH_A_FRONTIER_FOR_PLANT
            .with(|cell| cell.set(false));
        assert!(
            engine.index_log_store.dumped_wal_sequence(SHARD).unwrap().is_none(),
            "CONTROL: the dump recorded a frontier although another bucket's claim is unknown"
        );

        // A dump of everything left records a frontier past the hash's write; the log is reclaimed.
        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
        assert!(
            engine.index_log_store.dumped_wal_sequence(SHARD).unwrap().is_some(),
            "CONTROL: the second dump recorded no frontier, so nothing could be trimmed"
        );
        let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
        removed = engine.apply_storage_wal_reclaim(plan).wal_records_removed as usize;
    }
    let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path())));
    let Ok(reopened) = reopened else {
        return (FIELDS, removed);
    };
    let wrong = (0..FIELDS)
        .filter(|field| {
            let response = reopened.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashGet { key: "kept-hash".to_string(), field: field_name(*field) },
            });
            let got = match response.response {
                CommandResponse::Bytes { value } if response.status.ok => value,
                _ => None,
            };
            got != Some(value(*field))
        })
        .count();
    (wrong, removed)
}

#[test]
fn a_hash_in_a_bucket_dumped_while_another_buckets_claim_is_unknown_survives_a_trim_and_a_reopen() {
    let (wrong, removed) = run(false);
    println!("RECORDS WITHOUT A FRONTIER: {wrong} of {FIELDS} fields wrong after the reopen; the reclaim removed {removed} records");
    assert!(removed > 0, "the reclaim removed no record, so a clean reopen proves nothing");
    assert_eq!(wrong, 0, "{wrong} of {FIELDS} fields of a hash dumped without a frontier read back wrong");
}

#[test]
fn a_dump_planted_to_write_its_records_only_with_a_frontier_loses_the_hash() {
    let (wrong, removed) = run(true);
    println!("RECORDS WITHOUT A FRONTIER, PLANT: {wrong} of {FIELDS} fields wrong; the reclaim removed {removed} records");
    assert!(wrong > 0, "PLANT: with the records tied to a frontier nothing was lost, so the test cannot see the loss");
}

/// A dump whose record append fails: returns (the dump failed, the hash's bucket is still dirty).
fn failed_append(plant: bool) -> (bool, bool) {
    use crate::engine::bucket_dump_manifest_methods as m;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let hash = "kept-hash".to_string();
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::HashMultiSet {
            key: hash.clone(),
            entries: (0..FIELDS).map(|field| (field_name(field), value(field))).collect(),
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
    let hash_bucket = engine.routing_bucket_for_key(SHARD, &hash);
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let dirty = |engine: &TemporalEngine| {
        engine.shards.with_state(SHARD, |state| {
            state
                .map(|shard| shard.bucket_index.bucket_map.dirty_buckets_by_claim().iter().any(|(_, b)| *b == hash_bucket))
                .unwrap_or(false)
        })
    };
    assert!(dirty(&engine), "CONTROL: the write left the hash's bucket clean");
    m::DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|cell| cell.set(true));
    m::DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT.with(|cell| cell.set(plant));
    let result = engine.create_bucket_dump_manifest_and_clear(SHARD, vec![hash_bucket], true);
    m::DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|cell| cell.set(false));
    m::DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT.with(|cell| cell.set(false));
    (result.is_err(), dirty(&engine))
}

#[test]
fn a_dump_whose_record_append_fails_leaves_its_buckets_dirty() {
    let (failed, still_dirty) = failed_append(false);
    assert!(failed, "CONTROL: the injected append failure did not fail the dump");
    assert!(still_dirty, "the dump cleared its bucket and then failed to record it");
}

#[test]
fn a_dump_planted_to_append_after_the_clear_leaves_its_buckets_clean_with_no_record() {
    let (failed, still_dirty) = failed_append(true);
    assert!(failed, "CONTROL: the injected append failure did not fail the dump");
    assert!(!still_dirty, "PLANT: appending after the clear must leave the bucket clean");
}

/// A dump of one hash's bucket fails to append its records; a later dump of another bucket succeeds and
/// the log is reclaimed. Returns (fields of the failed hash that read back wrong after a reopen, log
/// records the reclaim removed).
fn failed_append_then_a_later_dump_and_a_trim(plant: bool) -> (usize, usize) {
    use crate::engine::bucket_dump_manifest_methods as m;
    let dir = tempfile::tempdir().unwrap();
    let removed;
    {
        let engine = open(dir.path());
        let put = |key: &str, entries: usize| {
            let response = engine.execute_durable(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashMultiSet {
                    key: key.to_string(),
                    entries: (0..entries).map(|field| (field_name(field), value(field))).collect(),
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
            // Physical Hashes make this a reclaim test, not a retained-carrier test.
            // Resident WAL carriers correctly pin their original source records.
            engine.shards.with_state(SHARD, |state| {
                let state = state.expect("the serving owner is loaded");
                let fields = state.bucket_index.hashes.get(key).expect("the Hash was written");
                assert_eq!(fields.len(), entries);
                assert!(fields.values().all(|address| address.length() > 0
                    && !crate::wal_record::is_wal_resident(address.block_slab_id())),
                    "CONTROL: this fixture requires physical Hash fields");
            });
        };
        // An early hash, dumped whole: this is the last recorded frontier, and the log below it is free.
        put("early-hash", FIELDS);
        engine.write_ahead_log_store().flush(SHARD).unwrap();
        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
        // The hash that will not be recorded, then a filler key in another bucket, both after it.
        put("kept-hash", FIELDS);
        let wal = engine.write_ahead_log_store();
        let kept_sequence = wal.stats_without_rescan(SHARD).last_sequence;
        let kept_record_is_present = || {
            wal.scan(SHARD, 0, u64::MAX, u64::MAX).unwrap().iter().any(|(_, frame)| {
                crate::wal::decode_wal_line(frame).unwrap().sequence == kept_sequence
            })
        };
        assert!(kept_record_is_present(), "CONTROL: the kept Hash has no WAL record");

        // The fixture tests the bucket-record barrier after the Hash is on durable slabs.
        // The write also registered redundant staged WAL copies. Retire only this fixture's
        // registrations after validating the physical addresses and syncing their writer.
        engine.block_store.sync_durable_shard(SHARD).unwrap();
        let object = super::super::stable_block_object_id(SHARD, "hash", "kept-hash");
        let registrations = super::super::block_in_wal::oldest_registered_objects(
            &engine.block_store, SHARD,
        );
        let registrations: Vec<_> = registrations.iter()
            .filter(|(_, key)| key.0 == object)
            .collect();
        assert_eq!(registrations.len(), FIELDS);
        assert!(registrations.iter().all(|(sequence, _)| *sequence == kept_sequence));
        engine.shards.with_state_mut(SHARD, |state| {
            let shard = state.unwrap();
            for (_, key) in registrations {
                let field = key.1.as_deref().unwrap();
                let address = shard.bucket_index.hashes.get("kept-hash").unwrap().get(field).unwrap();
                assert!(address.length() > 0);
                assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
                let placement = shard.wal_resident_blocks.remove(
                    &super::super::block_in_wal::wal_resident_key(object, Some(field)),
                ).expect("CONTROL: the fixture WAL placement is missing");
                assert_eq!(placement.sequence, kept_sequence);
                super::super::block_in_wal::deregister(&engine.block_store, SHARD, object, Some(field));
            }
        });
        for field in 0..FIELDS {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashGet { key: "kept-hash".into(), field: field_name(field) },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(value(field)) });
        }

        let hash_bucket = engine.routing_bucket_for_key(SHARD, "kept-hash");
        let mut filler_bucket = None;
        for item in 0..64 {
            let key = format!("filler-{item:03}");
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringSet { key: key.clone(), value: vec![b'f'; 48] },
            });
            assert!(response.status.ok, "{:?}", response.status);
            let bucket = engine.routing_bucket_for_key(SHARD, &key);
            if bucket != hash_bucket && filler_bucket.is_none() {
                filler_bucket = Some(bucket);
            }
        }
        let filler_bucket = filler_bucket.expect("every filler routed to the hash's bucket");
        engine.write_ahead_log_store().flush(SHARD).unwrap();
        // THE FAILED DUMP of the hash's bucket.
        m::DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|cell| cell.set(true));
        m::DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT.with(|cell| cell.set(plant));
        let failed = engine.create_bucket_dump_manifest_and_clear(SHARD, vec![hash_bucket], true);
        m::DUMP_RECORD_APPEND_FAILS_FOR_TEST.with(|cell| cell.set(false));
        m::DUMP_APPENDS_AFTER_THE_CLEAR_FOR_PLANT.with(|cell| cell.set(false));
        assert!(failed.is_err(), "CONTROL: the injected append failure did not fail the dump");
        // A LATER DUMP of another bucket succeeds. Its frontier is computed over the buckets still dirty.
        // Failed publication keeps a conservative source floor until real discovery runs.
        // Use the same persisted-image and live-registration refresh as WAL reclamation.
        let retained_before_refresh = engine.write_ahead_log_store().block_retention_floor(SHARD);
        engine.refresh_wal_retention_floor(SHARD).expect("source retention discovery failed");
        let retained_after_refresh = engine.write_ahead_log_store().block_retention_floor(SHARD);
        println!("SOURCE FLOOR before {retained_before_refresh:?} after {retained_after_refresh:?}");
        assert!(retained_after_refresh.is_none_or(|floor| floor > kept_sequence),
            "CONTROL: a retained source still pins kept Hash sequence {kept_sequence}");
        let before = engine.index_log_store.dumped_wal_sequence(SHARD).unwrap();
        engine.create_bucket_dump_manifest_and_clear(SHARD, vec![filler_bucket], true).unwrap();
        let after = engine.index_log_store.dumped_wal_sequence(SHARD).unwrap();
        println!("RECORDED FRONTIER before {before:?} after {after:?}");
        let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
        removed = engine.apply_storage_wal_reclaim(plan).wal_records_removed as usize;
        assert_eq!(kept_record_is_present(), !plant,
            "CONTROL: only the early-clear plant should allow reclaim of the kept Hash WAL record");
    }
    let reopened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| open(dir.path())));
    let Ok(reopened) = reopened else {
        return (FIELDS, removed);
    };
    let wrong = (0..FIELDS)
        .filter(|field| {
            let response = reopened.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashGet { key: "kept-hash".to_string(), field: field_name(*field) },
            });
            let got = match response.response {
                CommandResponse::Bytes { value } if response.status.ok => value,
                _ => None,
            };
            got != Some(value(*field))
        })
        .count();
    (wrong, removed)
}

#[test]
fn a_failed_record_append_followed_by_another_dump_and_a_trim_loses_nothing() {
    let (wrong, removed) = failed_append_then_a_later_dump_and_a_trim(false);
    println!("FAILED APPEND THEN TRIM: {wrong} of {FIELDS} fields wrong; the reclaim removed {removed} records");
    assert!(removed > 0, "the reclaim removed no record, so a clean reopen proves nothing");
    assert_eq!(wrong, 0, "{wrong} of {FIELDS} fields of a hash whose dump failed to record read back wrong");
}

#[test]
fn a_dump_planted_to_append_after_the_clear_loses_the_hash_when_another_dump_and_a_trim_follow() {
    let (wrong, removed) = failed_append_then_a_later_dump_and_a_trim(true);
    println!("FAILED APPEND THEN TRIM, PLANT: {wrong} of {FIELDS} fields wrong; the reclaim removed {removed} records");
    assert!(wrong > 0, "PLANT: with the append after the clear nothing was lost, so the test cannot see the loss");
}
