// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A dump appends its bucket records in bounded holds of the index log, so writers get in between.

use super::*;
use crate::control::{Config, LoadShardRequest, SetConfigRequest};
use crate::engine::hashing::block_routing_bucket;
use crate::types::{Command, ExecuteRequest};
use std::path::Path;

const END_BUCKET: u32 = 63;
const KEYS: usize = 160;

fn open(root: &Path, async_storage: bool) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 << 20,
        root.join("cache"),
        root.join("blocks"),
        root.join("indexes"),
    );
    let response = engine.load_shard_with(LoadShardRequest {
        shard_id: 1,
        table_name: "dump-fragment".into(),
        shard_uri: "local://dump-fragment/1".into(),
        start_routing_bucket: 0,
        end_routing_bucket: END_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "{:?}", response.status);
    if async_storage {
        assert!(engine
            .set_config(SetConfigRequest {
                shard_id: 1,
                config: Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok);
    }
    engine
}

fn key(index: usize) -> String {
    format!("fragment-key-{index:04}")
}

fn run(engine: &TemporalEngine, command: Command) {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
}

/// A fifth of the keys each: plain strings, strings with a deadline, hashes, sets, sorted sets
/// and lists (the last two share a fifth).
fn write(engine: &TemporalEngine, index: usize, fill: u8) {
    let key = key(index);
    let value = vec![fill; 48];
    match index % 5 {
        0 => run(engine, Command::StringSet { key, value }),
        1 => run(engine, Command::StringSetEx { key, value, ttl_ms: 3_600_000 }),
        2 => {
            for field in ["first", "second"] {
                run(engine, Command::HashSet { key: key.clone(), field: field.into(), value: value.clone() });
            }
        }
        3 => run(engine, Command::SetAdd { key, member: value }),
        _ if index % 2 == 0 => run(engine, Command::ZSetAdd { key, member: value, score: f64::from(fill) }),
        _ => run(engine, Command::ListPush { key, member: value, left: false }),
    }
}

fn read(engine: &TemporalEngine, index: usize) -> String {
    let key = key(index);
    let command = match index % 5 {
        0 | 1 => Command::StringGet { key },
        2 => Command::HashGetAll { key },
        3 => Command::SetMembers { key },
        _ if index % 2 == 0 => Command::ZSetScore { key, member: vec![if index % 7 == 0 { 2 } else { 1 }; 48] },
        _ => Command::ListRange { key, start: 0, stop: -1 },
    };
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    format!("{:?}", response.response)
}

fn seed(engine: &TemporalEngine) {
    for index in 0..KEYS {
        write(engine, index, 1);
    }
    engine.wal_store.flush(1).unwrap();
    engine.refresh_wal_retention_floor(1).unwrap();
}

fn dirty(engine: &TemporalEngine) {
    for index in (0..KEYS).step_by(7) {
        write(engine, index, 2);
    }
    engine.wal_store.flush(1).unwrap();
}

/// The record append releases the index log between holds: a write made there goes through, a
/// compare-and-append of another bucket record waits for the whole dump and is then refused, and a
/// reload reads everything, the write made between the holds included.
#[test]
fn writers_get_in_between_the_holds_of_a_dumps_record_append() {
    for async_storage in [false, true] {
        write_between_the_holds(async_storage);
    }
}

fn write_between_the_holds(async_storage: bool) {
    use crate::index_log::{BucketDump, BETWEEN_BUCKET_DUMP_HOLDS, DUMP_ITEMS_PER_HOLD_FOR_TEST};
    use std::sync::{Arc, Mutex};

    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), async_storage);
    seed(&engine);
    let buckets: BTreeSet<u32> =
        (0..KEYS).map(|index| block_routing_bucket(&key(index), 0, END_BUCKET)).collect();
    // The bucket recorded last, so its record is in a later hold than the one the hook runs after.
    let last = *buckets.iter().next_back().unwrap();
    let noted_before = engine.index_log_store.latest_noted_bucket_record(1, last);
    // A key of that bucket: the write between the holds lands ahead of its bucket's record in the
    // index log while being newer than what the record holds.
    let rewritten = (0..KEYS)
        .find(|&index| block_routing_bucket(&key(index), 0, END_BUCKET) == last)
        .unwrap();
    let writer = engine.clone();
    let recorder = engine.clone();
    let contender: Arc<Mutex<Option<std::thread::JoinHandle<Option<u64>>>>> = Arc::default();
    let started = Arc::clone(&contender);
    let ran = Arc::new(Mutex::new(false));
    let ran_in_hook = Arc::clone(&ran);
    BETWEEN_BUCKET_DUMP_HOLDS.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move || {
            write(&writer, rewritten, 9);
            let handle = std::thread::spawn(move || {
                let record = BucketDump {
                    routing_bucket: last,
                    dumped_wal_sequence: 1,
                    items: Vec::new(),
                    key_states: Vec::new(),
                };
                recorder
                    .index_log_store
                    .append_bucket_dump_if_latest(1, record, noted_before)
                    .unwrap()
            });
            std::thread::sleep(std::time::Duration::from_millis(200));
            assert!(!handle.is_finished(), "a bucket record got in between the holds");
            *started.lock().unwrap() = Some(handle);
            *ran_in_hook.lock().unwrap() = true;
        }))
    });
    // A dump this small would otherwise commit its records and frontier in one write.
    super::USE_SAME_SEGMENT_DUMP_FOR_TEST.set(Some(false));
    DUMP_ITEMS_PER_HOLD_FOR_TEST.with(|items| items.set(Some(8)));
    let dumped = engine.create_bucket_dump_manifest_and_clear(1, buckets.iter().copied(), true);
    DUMP_ITEMS_PER_HOLD_FOR_TEST.with(|items| items.set(None));
    super::USE_SAME_SEGMENT_DUMP_FOR_TEST.set(None);
    dumped.unwrap();
    assert!(*ran.lock().unwrap(), "the dump never released the log between holds");
    let handle = contender.lock().unwrap().take().unwrap();
    assert_eq!(handle.join().unwrap(), None, "a stale record landed after the dump's");

    let expected: Vec<String> = (0..KEYS).map(|index| read(&engine, index)).collect();
    engine.wal_store.flush(1).unwrap();
    drop(engine);
    let reopened = open(dir.path(), async_storage);
    for (index, expected) in expected.iter().enumerate() {
        assert_eq!(&read(&reopened, index), expected, "async_storage={async_storage} key {index}");
    }
}
