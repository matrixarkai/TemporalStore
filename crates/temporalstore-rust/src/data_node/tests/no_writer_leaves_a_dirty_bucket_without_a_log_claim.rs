// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! NO WRITER LEAVES A DIRTY BUCKET WITHOUT A LOG CLAIM.
//!
//! A dirty bucket that names no write-ahead-log claim (claim 0) holds the recorded frontier at
//! "unknown", so the log cannot be trimmed while one exists, and nothing but a gate that opens
//! for it can clear it. This drives every kind of writer in turn and asks, after each, whether any
//! dirty bucket has no claim: a write of every model, an overwrite, a delete, an expiry, a dump
//! cycle, a write after a dump, a value moved out of the log, an owner released by eviction and
//! written again, and a reload with replay.
//!
//! Run under asynchronous and synchronous storage. The result names the steps that left a claim-0
//! bucket, so a failure says which writer to fix.
//!
//! Plant: `MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT` leaves a moved value's bucket at claim 0, and the
//! planted test must see the step that moved it.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const ITEMS: usize = 120;

fn open(dir: &std::path::Path, async_storage: Option<bool>) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let loaded = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "claims".to_string(),
        shard_uri: "local://claims/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(loaded.status.ok, "load shard 1: {:?}", loaded.status);
    if let Some(on) = async_storage {
        assert!(
            engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: SHARD,
                    config: crate::control::Config { version: 2, async_storage: on, ..Default::default() },
                })
                .ok,
            "the storage mode under test has to be the one that is set"
        );
    }
    engine
}

fn ok(engine: &TemporalEngine, args: &[&str]) {
    let argv: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
    let reply = crate::execute_redis_command(argv, SHARD, |command| {
        let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
        if response.status.ok {
            Ok(response.response)
        } else {
            Err(response.status.message.clone())
        }
    });
    assert!(
        !matches!(reply, crate::RespValue::Error(_)),
        "the fixture's command was rejected, so it does not exercise what it claims: {args:?} -> {reply:?}"
    );
}

fn write_every_model(engine: &TemporalEngine, round: usize) {
    for item in 0..ITEMS {
        ok(engine, &["SET", &format!("s:{item}"), &format!("v{round}-{item}")]);
        ok(engine, &["HSET", &format!("h:{item}"), "f0", &format!("v{round}")]);
        ok(engine, &["RPUSH", &format!("l:{item}"), &format!("e{round}")]);
        ok(engine, &["SADD", &format!("st:{item}"), &format!("m{round}")]);
        ok(engine, &["ZADD", &format!("z:{item}"), &format!("{round}"), &format!("r{round}")]);
        ok(engine, &["INCR", &format!("c:{item}")]);
    }
}

fn cycle(engine: &TemporalEngine) {
    let request: StorageManagerCycleRequest =
        serde_json::from_str(r#"{"shard_id":1,"block_gc_delayed_destroy_grace_ms":0}"#).expect("cycle request");
    let _ = engine.run_storage_manager_cycle(request);
}

/// Records `label` when some dirty bucket has no log claim.
fn check(label: &str, engine: &TemporalEngine, left: &mut Vec<String>) {
    if engine.has_dirty_bucket_without_wal_claim(SHARD) {
        left.push(label.to_string());
    }
}

/// The labels of the steps after which a dirty bucket had no log claim.
fn walk(async_storage: bool, plant_moved_claim_unknown: bool, with_expiry: bool, plant_expiry_unclaimed: bool) -> Vec<String> {
    assert!(!plant_expiry_unclaimed || with_expiry);
    let _value_once = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().expect("tempdir");
    let mut left = Vec::new();
    {
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            open(dir.path(), Some(async_storage)),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
        );
        let engine = &runtime.inner.engine;
        check("a fresh shard", engine, &mut left);
        if with_expiry {
            for item in 0..40 {
                let key = format!("expiry-claim:{item}");
                ok(engine, &["SET", &key, "expires"]);
                ok(engine, &["PEXPIRE", &key, "100"]);
            }
            engine.write_ahead_log_store().flush(SHARD).unwrap();
            let dirty = engine.dirty_bucket_plan_inputs(SHARD).claims;
            engine.dump_without_moving_for_test(SHARD, dirty.into_keys());
            assert_eq!(engine.dirty_bucket_count(SHARD), 0);
            std::thread::sleep(std::time::Duration::from_millis(250));
            {
                struct RestoreExpiry(bool);
                impl Drop for RestoreExpiry {
                    fn drop(&mut self) {
                        crate::engine::MAINTENANCE_DELETION_LEAVES_ITS_BUCKETS_UNCLAIMED_FOR_PLANT
                            .with(|cell| cell.set(self.0));
                    }
                }
                let _plant = RestoreExpiry(
                    crate::engine::MAINTENANCE_DELETION_LEAVES_ITS_BUCKETS_UNCLAIMED_FOR_PLANT
                        .with(|cell| cell.replace(plant_expiry_unclaimed)));
                let sweep = engine.sweep_expired_records(SHARD).unwrap();
                assert_eq!(sweep.expired_records_removed, 40);
            }
            check("an expiry", engine, &mut left);
        }
        write_every_model(engine, 0);
        check("a write of every model", engine, &mut left);
        write_every_model(engine, 1);
        check("an overwrite of every model", engine, &mut left);
        for item in 0..40 {
            for prefix in ["s", "h", "l", "st", "z", "c"] {
                ok(engine, &["DEL", &format!("{prefix}:{item}")]);
            }
        }
        check("a delete of every model", engine, &mut left);
        for round in 0..3 {
            cycle(engine);
            check(&format!("a dump cycle round {round}"), engine, &mut left);
        }
        if async_storage {
            // Give the move clean buckets with known log-resident values. The storage-manager
            // cycles above may already have relocated the values they encountered.
            let value = "m".repeat(128);
            for item in 0..8 {
                ok(engine, &["SET", &format!("move-claim:{item}"), &value]);
            }
            engine.write_ahead_log_store().flush(SHARD).unwrap();
            let dirty = engine.dirty_bucket_plan_inputs(SHARD).claims;
            assert!(!dirty.is_empty(), "the move fixture dirtied no buckets");
            engine.dump_without_moving_for_test(SHARD, dirty.into_keys());
            assert_eq!(engine.dirty_bucket_count(SHARD), 0);
            assert!(engine.registration_count_for_test(SHARD) > 0);
        }
        if plant_moved_claim_unknown {
            crate::engine::MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(|cell| cell.set(true));
        }
        let moved = engine.materialize_periodic_resident_blocks(SHARD, if async_storage { 0 } else { 50 });
        crate::engine::MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(|cell| cell.set(false));
        if async_storage {
            assert!(moved > 0, "the periodic pass moved no values");
        }
        check(&format!("a value moved out of the log ({moved} moved)"), engine, &mut left);
        write_every_model(engine, 2);
        check("a write after a dump", engine, &mut left);
        // An owner released by eviction, then written again.
        let options = StorageManagerOptions {
            enable_evict: true,
            index_resident_limit_bytes: 1,
            min_undumped_wal_bytes: 4_000,
            max_dump_buckets_per_round: 16,
            ..StorageManagerOptions::default()
        };
        for _ in 0..4 {
            let report = runtime.run_storage_manager_once(SHARD, options.clone());
            assert!(report.status.ok, "{report:?}");
            engine.flush_shard_index(SHARD);
        }
        check("an owner released by eviction", engine, &mut left);
        write_every_model(engine, 3);
        check("a released owner written again", engine, &mut left);
        engine.write_ahead_log_store().flush(SHARD).unwrap();
    }
    // A reload: the replay marks dirty what it replays, and each mark must carry its record's claim.
    let reopened = open(dir.path(), None);
    check("a reload and replay", &reopened, &mut left);
    write_every_model(&reopened, 4);
    check("a write after a reload", &reopened, &mut left);
    left
}

#[test]
fn no_writer_leaves_a_dirty_bucket_without_a_log_claim_under_asynchronous_storage() {
    let left = walk(true, false, false, false);
    assert!(left.is_empty(), "these steps left a dirty bucket with no log claim: {left:?}");
}

#[test]
fn no_writer_leaves_a_dirty_bucket_without_a_log_claim_under_synchronous_storage() {
    let left = walk(false, false, false, false);
    assert!(left.is_empty(), "these steps left a dirty bucket with no log claim: {left:?}");
}

/// PLANT: a moved value's bucket is left at claim 0, so the walk must name the step that moved it.
#[test]
fn a_moved_value_planted_to_leave_its_claim_unknown_is_seen_by_the_walk() {
    let left = walk(true, true, false, false);
    assert!(
        left.iter().any(|label| label.starts_with("a value moved out of the log")),
        "the planted claim-0 move was not seen, so the walk would miss a real one: {left:?}"
    );
}

/// An expiry round leaves no dirty bucket without its accepted deletion record's claim.
#[test]
fn an_expiry_round_leaves_no_dirty_bucket_without_a_log_claim() {
    for async_storage in [true, false] {
        let left = walk(async_storage, false, true, false);
        assert!(
            left.is_empty(),
            "these steps left a dirty bucket with no log claim (async {async_storage}): {left:?}"
        );
    }
}

/// PLANT: an expiry round re-files the buckets of the keys it removed without the claim of its
/// tombstone record, so the walk must name the expiry step, in both storage modes.
#[test]
fn an_expiry_planted_to_leave_its_buckets_unclaimed_is_seen_by_the_walk() {
    for async_storage in [true, false] {
        let left = walk(async_storage, false, true, true);
        assert!(
            left.iter().any(|label| label == "an expiry"),
            "the planted unclaimed expiry was not seen (async {async_storage}), so the walk would miss a real one: {left:?}"
        );
    }
}

fn get(engine: &TemporalEngine, key: &str) -> Option<String> {
    let argv: Vec<Vec<u8>> = ["GET", key].iter().map(|a| a.as_bytes().to_vec()).collect();
    match crate::execute_redis_command(argv, SHARD, |command| {
        let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
        if response.status.ok { Ok(response.response) } else { Err(response.status.message.clone()) }
    }) {
        crate::RespValue::Bulk(Some(bytes)) => Some(String::from_utf8_lossy(&bytes).into_owned()),
        _ => None,
    }
}

/// AN EXPIRED KEY STAYS GONE ACROSS A REOPEN, with its bucket claimed: the tombstone record the
/// expiry round appends is what a reload replays, and the claim the round now gives the bucket must
/// not change what it replays. Run under asynchronous and synchronous storage.
#[test]
fn an_expired_key_stays_gone_after_a_reopen_and_its_bucket_is_claimed() {
    for async_storage in [true, false] {
        let _value_once = crate::engine::value_once_in_test(true);
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let runtime = DataNodeRuntime::new_without_workers_with_options(
                open(dir.path(), Some(async_storage)),
                DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
            );
            let engine = &runtime.inner.engine;
            for item in 0..60 {
                ok(engine, &["SET", &format!("keep:{item}"), &format!("kept-{item}")]);
                ok(engine, &["SET", &format!("gone:{item}"), &format!("gone-{item}")]);
                ok(engine, &["PEXPIRE", &format!("gone:{item}"), "100"]);
            }
            std::thread::sleep(std::time::Duration::from_millis(250));
            cycle(engine);
            assert!(
                !engine.has_dirty_bucket_without_wal_claim(SHARD),
                "an expiry round left a dirty bucket without a log claim (async {async_storage})"
            );
            for item in 0..60 {
                assert_eq!(get(engine, &format!("gone:{item}")), None, "gone:{item} is served after its deadline");
            }
            engine.write_ahead_log_store().flush(SHARD).unwrap();
        }
        let reopened = open(dir.path(), None);
        for item in 0..60 {
            assert_eq!(
                get(&reopened, &format!("gone:{item}")),
                None,
                "gone:{item} came back after a reopen (async {async_storage})"
            );
            assert_eq!(
                get(&reopened, &format!("keep:{item}")).as_deref(),
                Some(format!("kept-{item}").as_str()),
                "keep:{item} was lost by the reopen (async {async_storage})"
            );
        }
    }
}
