// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A RESTART AFTER THE LOOP RELEASED DIRTY HASH AND SET BUCKETS FINDS EVERY ELEMENT.
//!
//! Eviction releases a dirty container bucket with no dump first; the blocks' dirty and deleted
//! bits are kept beside the bucket index, so the bucket's next dump still moves them. This drives
//! the loop itself under async storage, with a resident limit low enough that eviction releases
//! container buckets every round, dumps capped so some released buckets wait, and log reclaim
//! running, then reads every element live and again after a reopen over the same files.
//!
//! The plant `CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST` releases the same buckets but keeps no
//! state, so a reload rebuilds their blocks clean; the planted arm must lose an element.
//!
//! rust-internal: drives this crate's own engine, no product behaviour
#![allow(clippy::all)]
use super::*;
use crate::engine::CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST;

const KEYS: usize = 120;
const MEMBERS: usize = 4;

fn hash_key(item: usize) -> String {
    format!("relhash-{item:04}")
}

fn set_key(item: usize) -> String {
    format!("relset-{item:04}")
}

fn field(slot: usize) -> String {
    format!("f{slot}")
}

fn value_for(item: usize, slot: usize, generation: usize) -> Vec<u8> {
    format!("v-{item:04}-{slot}-g{generation}-{}", "y".repeat(48)).into_bytes()
}

fn member(item: usize, slot: usize, generation: usize) -> Vec<u8> {
    format!("m-{item:04}-{slot}-g{generation}").into_bytes()
}

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "release-restart".to_string(),
        shard_uri: "local://release-restart/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

/// Elements that read back wrong or missing.
fn missing_elements(engine: &TemporalEngine, latest: &[usize]) -> Vec<String> {
    let mut missing = Vec::new();
    for item in 0..KEYS {
        for slot in 0..MEMBERS {
            let got = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashGet { key: hash_key(item), field: field(slot) },
            });
            if got.response != (CommandResponse::Bytes { value: Some(value_for(item, slot, latest[item])) }) {
                missing.push(format!("{}/{} {:?}", hash_key(item), field(slot), got.response));
            }
            let got = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::SetIsMember { key: set_key(item), member: member(item, slot, latest[item]) },
            });
            if got.response != (CommandResponse::Integer { value: 1 }) {
                missing.push(format!("{} member {slot} {:?}", set_key(item), got.response));
            }
        }
    }
    missing
}

/// Runs the loop and returns (buckets released, log records left, records written, missing live,
/// missing after the reopen).
fn drive(plant: bool) -> (u64, usize, usize, Vec<String>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok
    );
    let runtime = DataNodeRuntime::new_without_workers_with_options(
        engine,
        DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
    );
    let mut written = 0usize;
    let mut write = |from: usize, to: usize, generation: usize| {
        for item in from..to {
            for slot in 0..MEMBERS {
                let wrote = runtime.inner.engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::HashSet {
                        key: hash_key(item),
                        field: field(slot),
                        value: value_for(item, slot, generation),
                    },
                });
                assert!(wrote.status.ok, "hash write {item}: {:?}", wrote.status);
                if generation > 0 {
                    let removed = runtime.inner.engine.execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::SetRemove { key: set_key(item), member: member(item, slot, generation - 1) },
                    });
                    assert!(removed.status.ok, "set remove {item}: {:?}", removed.status);
                    written += 1;
                }
                let added = runtime.inner.engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::SetAdd { key: set_key(item), member: member(item, slot, generation) },
                });
                assert!(added.status.ok, "set add {item}: {:?}", added.status);
                written += 2;
            }
        }
    };
    let options = StorageManagerOptions {
        enable_evict: true,
        index_resident_limit_bytes: 1,
        min_undumped_wal_bytes: 4_000,
        max_dump_buckets_per_round: 16,
        ..StorageManagerOptions::default()
    };
    CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST.with(|cell| cell.set(plant));
    write(0, KEYS, 0);
    let mut latest = vec![0usize; KEYS];
    let mut released = 0u64;
    for round in 1..=8usize {
        let from = (round * 17) % KEYS;
        let to = (from + 40).min(KEYS);
        write(from, to, round);
        for item in from..to {
            latest[item] = round;
        }
        let report = runtime.run_storage_manager_once(1, options.clone());
        released += report.eviction.as_ref().map_or(0, |eviction| eviction.bucket_index_buckets_released as u64);
        runtime.inner.engine.flush_shard_index(1);
    }
    for _ in 0..3 {
        let report = runtime.run_storage_manager_once(1, options.clone());
        released += report.eviction.as_ref().map_or(0, |eviction| eviction.bucket_index_buckets_released as u64);
        runtime.inner.engine.flush_shard_index(1);
    }
    CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST.with(|cell| cell.set(false));
    let records_left = runtime
        .inner
        .engine
        .write_ahead_log_store()
        .scan(1, 0, u64::MAX, u64::MAX)
        .map(|records| records.len())
        .unwrap_or(usize::MAX);
    let live = missing_elements(&runtime.inner.engine, &latest);
    runtime.inner.engine.write_ahead_log_store().flush(1).unwrap();
    drop(runtime);
    let reopened = open(dir.path());
    let after = missing_elements(&reopened, &latest);
    (released, records_left, written, live, after)
}

#[test]
fn a_restart_after_the_loop_released_dirty_hash_and_set_buckets_finds_every_element() {
    let (released, records_left, written, live, after) = drive(false);
    // NON-VACUITY: eviction released container buckets, and the loop reclaimed some log, so the
    // reopen cannot be served from the log alone.
    assert!(released > 0, "eviction released no bucket, so no dirty container was released");
    assert!(records_left < written, "the log still holds all {written} records, so nothing was reclaimed");
    assert!(live.is_empty(), "{} elements wrong or missing while running: {:?}", live.len(), &live[..live.len().min(8)]);
    assert!(after.is_empty(), "{} elements wrong or missing after the reopen: {:?}", after.len(), &after[..after.len().min(8)]);

    // PLANT: the release keeps no state. The same workload must lose an element somewhere.
    let (released, _, _, live, after) = drive(true);
    assert!(released > 0, "PLANT ARM: eviction released no bucket, so the plant was never exercised");
    assert!(
        !live.is_empty() || !after.is_empty(),
        "PLANT: with no kept state every element still read back, so this test cannot see a lost dirty bit"
    );
}
