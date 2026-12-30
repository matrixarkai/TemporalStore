// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::path::Path;
use std::process::{Child, Command as Process, Stdio};
use std::time::{Duration, Instant};

const CHILD: &str = "engine::stream_batch_methods::fallback_batch_claim_tests::fallback_batch_claim_child";
const KEY: &str = "fallback-claim-key";

struct OwnedChild(Child);

impl Drop for OwnedChild {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn invoke(root: &Path, case: &str, phase: &str) {
    let path = root.join(format!("{phase}.log"));
    let output = std::fs::File::create(&path).unwrap();
    let mut child = OwnedChild(Process::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD, "--test-threads=1", "--color", "never"])
        .env("TS_FALLBACK_BATCH_CLAIM_ROOT", root)
        .env("TS_FALLBACK_BATCH_CLAIM_CASE", case)
        .env("TS_FALLBACK_BATCH_CLAIM_PHASE", phase)
        .env("TS_WAL_DATA_ONLY", "0")
        .env("MATRIXARK_BULK_INGEST", if case == "bulk" && phase == "write" { "1" } else { "0" })
        .env_remove("RUST_TEST_NOCAPTURE")
        .env_remove("TS_TEST_STORE")
        .stdout(Stdio::from(output.try_clone().unwrap()))
        .stderr(Stdio::from(output))
        .spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() { break status; }
        assert!(Instant::now() < deadline, "owned fallback control timed out: {case}/{phase}");
        assert!(std::fs::metadata(&path).unwrap().len() <= 2 << 20, "control output exceeded limit");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(std::fs::metadata(&path).unwrap().len() <= 2 << 20);
    let log = std::fs::read_to_string(path).unwrap();
    assert!(status.success(), "{case}/{phase}: {log}");
    assert_eq!(log.lines().filter(|line| *line == format!("test {CHILD} ... ok")).count(), 1, "{log}");
    assert_eq!(log.lines().filter(|line| line.starts_with(
        "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; ")).count(), 1, "{log}");
}

fn load_request() -> crate::control::LoadShardRequest {
    crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: 7, readonly: false, table_name: String::new(),
    }
}

fn open(root: &Path, indexes: &str) -> TemporalEngine {
    TemporalEngine::with_local_dirs(16 << 20,
        root.join("cache"), root.join("blocks"), root.join(indexes))
}

fn reopen_wal_only(root: &Path) -> TemporalEngine {
    // A new block namespace has no physical bindings to recover from the
    // original Index. The accepted WAL is the only shared storage.
    let mut engine = open(&root.join("wal-only"), "indexes");
    engine.wal_store = LocalWriteAheadLogStore::new(root.join("indexes/wals"));
    let response = engine.load_shard_with(load_request());
    assert!(response.status.ok, "WAL-only reopen failed: {:?}", response.status);
    engine
}

fn peer_key(engine: &TemporalEngine) -> String {
    let bucket = engine.routing_bucket_for_key(1, KEY);
    (0..1024).map(|n| format!("fallback-peer-{n}"))
        .find(|key| engine.routing_bucket_for_key(1, key) == bucket).unwrap()
}

fn read(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: key.into() } });
    assert!(response.status.ok, "{response:?}");
    let CommandResponse::Bytes { value } = response.response else { panic!("expected bytes"); };
    value
}

fn run(case: &str) {
    let dir = tempfile::tempdir().unwrap();
    invoke(dir.path(), case, "write");
    invoke(dir.path(), case, "reopen");
}

#[test]
fn fallback_atomic_batches_claim_accepted_records_without_index_persistence() {
    for case in ["async", "sync", "bulk"] { run(case); }
}

#[test]
fn fallback_atomic_batches_preserve_unknown_and_lower_prior_claims() {
    for case in ["unknown-async", "unknown-sync", "lower-async", "lower-sync"] { run(case); }
}

#[test]
fn failed_fallback_atomic_appends_do_not_mint_claims() {
    for case in ["failed-async", "failed-sync"] { run(case); }
}

#[test]
fn readonly_and_mixed_batches_qualify_only_retained_writes() {
    for case in ["readonly-async", "mixed-async"] { run(case); }
}

#[test]
fn declined_and_invalid_commands_cannot_qualify_fallback_claims() {
    run("declined-async");
}

#[test]
fn async_insert_replays_with_data_only_and_command_wal() {
    let mut stored = vec![0x35; 1024 * 1024];
    stored[0] = 7;
    for force_commands in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), "indexes");
        assert!(engine.load_shard_with(load_request()).status.ok);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let unrelated = "unrelated-expiring-string";
        assert!(engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSetConditional {
                key: unrelated.into(),
                value: vec![8],
                ttl_ms: Some(3_600_000),
                condition: StringSetCondition::Always,
                return_old: false,
                keep_ttl: false,
            },
        }).status.ok);

        let insert = |key: &str, value| Command::StringSetConditional {
            key: key.into(),
            value,
            ttl_ms: Some(3_600_000),
            condition: StringSetCondition::IfNotExists,
            return_old: false,
            keep_ttl: false,
        };
        let second_key = "fallback-clone-second";
        let second_value = vec![0x2d; stored.len()];
        DEFERRED_STRING_WAL_PAYLOADS.with(|count| count.set(0));
        DEFER_STRING_WAL_FOR_TEST.with(|defer| defer.set(true));
        let response = FORCE_STRING_COMMAND_WAL.with(|force| {
            force.set(force_commands);
            let response = engine.batch_execute(BatchExecuteRequest {
                shard_id: 1,
                commands: vec![
                    insert(KEY, stored.clone()),
                    insert(second_key, second_value.clone()),
                    insert(KEY, vec![0x76; stored.len()]),
                ],
            });
            force.set(false);
            response
        });
        DEFER_STRING_WAL_FOR_TEST.with(|defer| defer.set(false));
        assert!(response.status.ok);
        assert!(response.responses.iter().all(|item| item.status.ok));
        assert_eq!(DEFERRED_STRING_WAL_PAYLOADS.with(std::cell::Cell::get), 2);
        let records = engine.wal_store.scan(1, 0, u64::MAX, u64::MAX).unwrap();
        let mut commands = 0;
        for (_, raw) in records {
            let record = crate::wal::decode_wal_line(&raw).unwrap();
            if let Some(Command::StringSetConditional {
                key, value, ttl_ms, condition, ..
            }) = record.command {
                if key == KEY || key == second_key {
                    let expected = if key == KEY { &stored } else { &second_value };
                    assert_eq!(&value, expected);
                    assert_eq!(ttl_ms, Some(3_600_000));
                    assert_eq!(condition, StringSetCondition::IfNotExists);
                    commands += 1;
                }
            }
        }
        assert_eq!(commands, 2 * usize::from(force_commands));
        drop(engine);

        let reopened = reopen_wal_only(dir.path());
        assert_eq!(read(&reopened, KEY), Some(stored.clone()));
        assert_eq!(read(&reopened, second_key), Some(second_value));
    }
}

fn other_bucket_key(engine: &TemporalEngine) -> String {
    let bucket = engine.routing_bucket_for_key(1, KEY);
    (0..1024).map(|n| format!("other-bucket-{n}"))
        .find(|key| engine.routing_bucket_for_key(1, key) != bucket).unwrap()
}

fn reset_claim_work() {
    FALLBACK_CLAIM_CAPTURE_LOOKUPS.with(|count| count.set(0));
    FALLBACK_CLAIM_STAMPED_BUCKETS.with(|count| count.set(0));
}

fn claim_work() -> (usize, usize) {
    (FALLBACK_CLAIM_CAPTURE_LOOKUPS.with(std::cell::Cell::get),
     FALLBACK_CLAIM_STAMPED_BUCKETS.with(std::cell::Cell::get))
}

fn hash_value(engine: &TemporalEngine) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::HashGet { key: KEY.into(), field: "value".into() } });
    assert!(response.status.ok, "{response:?}");
    let CommandResponse::Bytes { value } = response.response else { panic!("expected hash bytes"); };
    value
}

fn qualification_case(root: &Path, case: &str, phase: &str) {
    assert!(!bulk_ingest_mode());
    let declined = case == "declined-async";
    let readonly = case == "readonly-async";
    let mut engine = if phase == "reopen" {
        reopen_wal_only(root)
    } else {
        let mut engine = open(root, "indexes");
        assert!(engine.load_shard_with(load_request()).status.ok);
        engine
    };
    let peer = other_bucket_key(&engine);
    if phase == "reopen" {
        let seed_value = if declined { hash_value(&engine) } else { read(&engine, KEY) };
        let expected_seed = Some(vec![7; 128]);
        if !declined && seed_value != expected_seed {
            let addresses = engine.shards.with_state(1, |state| {
                let shard = state.expect("reopened shard");
                (shard.string_address(KEY), shard.string_address(&peer))
            });
            let (records, _) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
            let seed_outcomes: Vec<_> = records.iter().flat_map(|(_, record)| {
                record.outcomes.iter().filter(|item| item.object_key == KEY).map(move |item| {
                    let carried = record.staged_blocks.iter()
                        .find(|block| block.object_id == item.object_id)
                        .map(|block| (block.bytes.len(), block.bytes.first().copied()));
                    (record.sequence, item.resolved_address(), carried)
                })
            }).collect();
            panic!(
                "seed replay mismatch: expected first byte 7, got {:?}; recovered seed and peer addresses: {addresses:?}; seed WAL (sequence, address, carried length and first byte): {seed_outcomes:?}",
                seed_value.as_ref().and_then(|value| value.first()),
            );
        }
        assert_eq!(seed_value, expected_seed);
        assert_eq!(read(&engine, &peer), (!readonly).then(|| vec![47; 128]));
        return;
    }
    assert_eq!(phase, "write");
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: 1,
        config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    let seed = if declined {
        #[derive(Clone, PartialEq, prost::Message)]
        struct Timestamp {
            #[prost(int64, tag = "1")]
            seconds: i64,
            #[prost(int32, tag = "2")]
            nanos: i32,
        }
        use prost::Message;
        Command::HashMultiSet { key: KEY.into(), entries: vec![
            ("timestamp".into(), Timestamp { seconds: 20, nanos: 7 }.encode_to_vec()),
            ("value".into(), vec![7; 128]),
        ] }
    } else { Command::StringSet { key: KEY.into(), value: vec![7; 128] } };
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command: seed }).status.ok);
    let bucket = engine.routing_bucket_for_key(1, KEY);
    let peer_bucket = engine.routing_bucket_for_key(1, &peer);
    assert_ne!(bucket, peer_bucket);
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        assert!(shard.dirty_objects.has_bucket(bucket));
        let mut owner = shard.bucket_index.bucket_map.get_mut(&bucket).unwrap();
        assert!(owner.dirty() && owner.first_dirty_wal_sequence > 0);
        // Existing unknown debt must not be claimed by a read or a declined/invalid command.
        owner.first_dirty_wal_sequence = 0;
    });
    let before = engine.wal_store.cached_last_sequence(1);
    let writes = vec![Command::StringSet { key: peer.clone(), value: vec![31; 128] },
        Command::StringSet { key: peer.clone(), value: vec![47; 128] }];
    let mut commands = if declined {
        [7, 1_000_000_000].into_iter().map(|nanos| Command::HashMultiSetIfTimestampOlder {
            key: KEY.into(), timestamp_field: "timestamp".into(), timestamp_seconds: 20,
            timestamp_nanos: nanos, ttl_ms: None,
            entries: vec![("value".into(), vec![99; 128])],
        }).collect::<Vec<_>>()
    } else {
        vec![Command::StringGet { key: KEY.into() }]
    };
    if readonly { commands.push(Command::StringGet { key: KEY.into() }); }
    else { commands.extend(writes.clone()); }
    reset_claim_work();
    let response = engine.batch_execute(crate::types::BatchExecuteRequest { shard_id: 1, commands });
    assert!(response.status.ok, "{response:?}");
    if declined {
        assert_eq!(response.responses.len(), 4);
        assert!(response.responses[0].status.ok);
        assert_eq!(response.responses[0].response, CommandResponse::Integer { value: 0 });
        assert_eq!(response.responses[1].status.code, "invalid_argument");
        assert!(response.responses[2..].iter().all(|row| row.status.ok));
        assert_eq!(claim_work(), (2, 1), "declined capture is discarded; invalid command never captures");
    } else {
        assert_eq!(response.responses.len(), if readonly { 2 } else { 3 });
        assert!(response.responses.iter().all(|row| row.status.ok));
        assert_eq!(response.responses[0].response, CommandResponse::Bytes { value: Some(vec![7; 128]) });
        assert_eq!(claim_work(), if readonly { (0, 0) } else { (1, 1) });
    }
    engine.shards.with_state(1, |state| {
        assert_eq!(state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap()
            .first_dirty_wal_sequence, 0);
    });
    let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    let accepted: Vec<_> = records.iter().filter(|(_, record)| record.sequence > before).collect();
    assert_eq!(accepted.len(), if readonly { 0 } else { 2 });
    if readonly { assert_eq!(engine.wal_store.cached_last_sequence(1), before); }
    else {
        let batch_id = accepted[0].1.metadata.as_ref().unwrap().batch_id.unwrap();
        for (index, (_, record)) in accepted.iter().enumerate() {
            assert_eq!(record.sequence, before + index as u64 + 1);
            assert_eq!(record.command.as_ref(), Some(&writes[index]));
            let metadata = record.metadata.as_ref().unwrap();
            assert_eq!(metadata.batch_id, Some(batch_id));
            assert_eq!(metadata.batch_size, Some(2));
            assert_eq!(metadata.batch_index, Some(index as u32 + 1));
        }
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            assert_eq!(shard.bucket_index.bucket_map.get(&peer_bucket)
                .unwrap().first_dirty_wal_sequence, before + 1);
        });
        assert_eq!(read(&engine, &peer), Some(vec![47; 128]));
    }
    assert_eq!(if declined { hash_value(&engine) } else { read(&engine, KEY) }, Some(vec![7; 128]));
    engine.wal_store.flush(1).unwrap();
}

#[test]
fn fallback_batch_claim_child() {
    let Ok(phase) = std::env::var("TS_FALLBACK_BATCH_CLAIM_PHASE") else { return; };
    let case = std::env::var("TS_FALLBACK_BATCH_CLAIM_CASE").unwrap();
    assert!(["async", "sync", "bulk", "unknown-async", "unknown-sync", "lower-async",
        "lower-sync", "failed-async", "failed-sync", "readonly-async", "mixed-async",
        "declined-async"].contains(&case.as_str()));
    assert!(!crate::wal::wal_data_only_enabled());
    let root = std::path::PathBuf::from(std::env::var_os("TS_FALLBACK_BATCH_CLAIM_ROOT").unwrap());
    if ["readonly-async", "mixed-async", "declined-async"].contains(&case.as_str()) {
        qualification_case(&root, &case, &phase);
        return;
    }
    let failed = case.starts_with("failed-");
    if phase == "reopen" {
        assert!(!bulk_ingest_mode());
        // No base or delta image is copied into this directory: only real WAL records can recover it.
        let engine = reopen_wal_only(&root);
        let peer = peer_key(&engine);
        assert_eq!(read(&engine, KEY), (!failed).then(|| vec![31; 128]));
        assert_eq!(read(&engine, &peer), (!failed).then(|| vec![47; 128]));
        return;
    }
    assert_eq!(phase, "write");
    assert_eq!(bulk_ingest_mode(), case == "bulk");
    let asynchronous = case.ends_with("async") || case == "bulk";
    let mut engine = open(&root, "indexes");
    assert!(engine.load_shard_with(load_request()).status.ok);
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: 1,
        config: crate::control::Config { version: 2, async_storage: asynchronous, ..Default::default() },
    }).ok);
    let peer = peer_key(&engine);
    let bucket = engine.routing_bucket_for_key(1, KEY);
    if case.starts_with("unknown-") || case.starts_with("lower-") {
        assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
            command: Command::StringSet { key: KEY.into(), value: vec![7; 128] },
        }).status.ok);
        let prior = engine.wal_store.cached_last_sequence(1);
        assert!(prior > 0);
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            assert!(shard.dirty_objects.has_bucket(bucket));
            let mut owner = shard.bucket_index.bucket_map.get_mut(&bucket).unwrap();
            assert!(owner.dirty());
            assert_eq!(owner.first_dirty_wal_sequence, prior);
            // Explicit legacy debt control, not a claim that a current writer produced it.
            if case.starts_with("unknown-") { owner.first_dirty_wal_sequence = 0; }
        });
    }
    let before = engine.wal_store.cached_last_sequence(1);
    let index_claim = engine.shards.with_state(1, |state| {
        state.unwrap().bucket_index.bucket_map.get(&bucket)
            .map_or(0, |owner| owner.first_dirty_index_log_sequence)
    });
    if failed {
        // The existing cold-open failure shape: the WAL root is an actual regular file.
        let blocked = root.join("blocked-wal-root");
        std::fs::write(&blocked, b"not a directory").unwrap();
        engine.wal_store = LocalWriteAheadLogStore::new(blocked);
        assert_eq!(before, 0);
    }
    let commands = vec![
        Command::StringSet { key: KEY.into(), value: vec![31; 128] },
        Command::StringSet { key: peer.clone(), value: vec![47; 128] },
    ];
    let response = engine.batch_execute(crate::types::BatchExecuteRequest {
        shard_id: 1, commands: commands.clone(),
    });
    if failed {
        // Preserve the existing acknowledgement policy; this patch only changes successful append.
        if asynchronous { assert!(response.status.ok); }
        else { assert_eq!(response.status.code, "wal_commit_failed"); }
        assert_eq!(engine.wal_store.cached_last_sequence(1), 0);
        assert_eq!(std::fs::read(root.join("blocked-wal-root")).unwrap(), b"not a directory");
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            assert!(shard.strings().contains_key(KEY));
            assert!(shard.strings().contains_key(peer.as_str()));
            let owner = shard.bucket_index.bucket_map.get(&bucket).unwrap();
            assert!(owner.dirty());
            assert_eq!(owner.first_dirty_wal_sequence, 0);
            assert_eq!(owner.first_dirty_index_log_sequence, index_claim);
        });
        return;
    }
    assert!(response.status.ok, "{response:?}");
    assert_eq!(response.responses.len(), commands.len());
    assert!(response.responses.iter().all(|result| result.status.ok), "{response:?}");
    let (records, truncated) = engine.wal_store.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    let accepted: Vec<_> = records.iter().filter(|(_, record)| record.sequence > before).collect();
    assert_eq!(accepted.len(), 2, "must use the multi-record atomic fallback, not data-only");
    let batch_id = accepted[0].1.metadata.as_ref().unwrap().batch_id.unwrap();
    for (index, (_, record)) in accepted.iter().enumerate() {
        assert_eq!(record.sequence, before + index as u64 + 1);
        assert_eq!(record.command.as_ref(), Some(&commands[index]));
        let metadata = record.metadata.as_ref().unwrap();
        assert_eq!(metadata.batch_id, Some(batch_id));
        assert_eq!(metadata.batch_size, Some(2));
        assert_eq!(metadata.batch_index, Some(index as u32 + 1));
    }
    let first = accepted[0].1.sequence;
    engine.shards.with_state(1, |state| {
        let shard = state.unwrap();
        assert!(shard.dirty_objects.has_bucket(bucket));
        let owner = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(owner.dirty());
        let expected = if case.starts_with("unknown-") { 0 }
            else if case.starts_with("lower-") { before } else { first };
        assert_eq!(owner.first_dirty_wal_sequence, expected);
        if asynchronous { assert_eq!(owner.first_dirty_index_log_sequence, index_claim); }
    });
    assert_eq!(read(&engine, KEY), Some(vec![31; 128]));
    assert_eq!(read(&engine, &peer), Some(vec![47; 128]));
    engine.wal_store.flush(1).unwrap();
}
