// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use crate::types::{Command, CommandResponse, ExecuteRequest};
use std::time::{Duration, Instant};

fn engine_at(root: &Path, disable_background: bool) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        0, root.join("cache"), root.join("blocks"), root.join("indexes"),
    );
    if disable_background {
        engine.wal_store.disable_background_flush_for_test();
    }
    engine.load_shard(1);
    let mut config = engine.get_config(1).config;
    if !config.async_storage {
        config.version += 1;
        config.async_storage = true;
        assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: 1, config }).ok);
    }
    assert!(engine.get_config(1).config.async_storage);
    engine
}

fn put(engine: &TemporalEngine, key: &str, value: &[u8]) {
    assert!(engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringSet { key: key.into(), value: value.to_vec() },
    }).status.ok);
}

fn get(engine: &TemporalEngine, key: &str, expected: Option<Vec<u8>>) {
    let response = engine.execute(ExecuteRequest { shard_id: 1,
        command: Command::StringGet { key: key.into() },
    });
    assert!(response.status.ok);
    assert_eq!(response.response, CommandResponse::Bytes { value: expected });
}

#[test]
fn async_writes_share_the_existing_admission_buffer() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path(), true);
    for index in 0..64 {
        put(&engine, &format!("key-{index}"), &[index as u8; 32]);
    }
    assert_eq!(engine.wal_store.group_write_counts(), (0, 64));
    assert_eq!(engine.wal_store.durable_sequence_for_test(1), 0);
    engine.wal_store.flush(1).unwrap();
    assert_eq!(engine.wal_store.group_write_counts(), (1, 64));
    let (records, more, _) = engine.wal_store.scan_decoded_window(
        1, crate::wal::ReplayPosition::at_start_of_log(), u64::MAX, true,
    ).unwrap();
    assert!(!more);
    assert_eq!(records.len(), 64);
    for (index, (_, record)) in records.iter().enumerate() {
        assert_eq!(record.sequence, index as u64 + 1);
        assert_eq!(record.staged_blocks.len(), 1);
        assert_eq!(record.outcomes.len(), 1);
        assert_eq!(record.outcomes[0].object_key.as_ref(), format!("key-{index}"));
        assert_eq!(record.staged_blocks[0].object_id, record.outcomes[0].object_id);
        get(&engine, &format!("key-{index}"), Some(vec![index as u8; 32]));
    }
}

#[test]
fn async_tail_is_committed_without_another_client_write() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path(), false);
    put(&engine, "idle-tail", b"one accepted record");
    assert!(engine.wal_store.background_flush_started_for_test());
    let deadline = Instant::now() + Duration::from_secs(5);
    while engine.wal_store.durable_sequence_for_test(1) < 1 {
        assert!(Instant::now() < deadline, "idle async tail was not committed");
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(engine);
    let reopened = engine_at(root.path(), true);
    get(&reopened, "idle-tail", Some(b"one accepted record".to_vec()));
}

#[test]
fn explicit_dump_commits_the_pending_tail_and_reopens() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path(), true);
    put(&engine, "dump-tail", b"retained log page");
    assert_eq!(engine.wal_store.group_write_counts(), (0, 1));
    assert_eq!(engine.wal_store.durable_sequence_for_test(1), 0);
    let dump = engine.create_bucket_dump_manifest_and_clear(1, [], false).unwrap();
    assert_eq!(dump.wal_sequence, 1);
    assert_eq!(engine.wal_store.group_write_counts(), (1, 1));
    assert!(engine.wal_store.stats_without_rescan(1).last_flushed_sequence >= 1);
    drop(engine);
    let reopened = engine_at(root.path(), true);
    get(&reopened, "dump-tail", Some(b"retained log page".to_vec()));
}

#[test]
fn synchronous_write_keeps_its_durable_barrier() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path(), true);
    assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
        command: Command::StringSet { key: "durable".into(), value: b"acknowledged".to_vec() },
    }).status.ok);
    assert!(engine.wal_store.durable_sequence_for_test(1) >= 1);
    drop(engine);
    let reopened = engine_at(root.path(), true);
    get(&reopened, "durable", Some(b"acknowledged".to_vec()));
}

#[test]
fn local_client_reply_writes_the_tail_without_a_durable_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path(), true);
    let request = |key: &str| ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.into(), value: vec![42; 4096] },
    };
    assert!(engine.execute_client_request(request("accepted")).status.ok);
    assert_eq!(engine.wal_store.group_write_counts(), (1, 1));
    assert_eq!(engine.wal_store.durable_sequence_for_test(1), 0);
    crate::wal::set_torn_batch_write(5);
    let failed = engine.execute_client_request(request("failed"));
    assert_eq!(failed.status.code, "wal_commit_failed");
    assert_eq!(engine.wal_store.durable_sequence_for_test(1), 0);
}

#[test]
fn crash_child() {
    let Some(path) = std::env::var_os("TS_ASYNC_STREAM_CRASH_DIRECTORY") else { return };
    let root = PathBuf::from(path);
    let engine = engine_at(&root, true);
    put(&engine, "committed", b"durable prefix");
    engine.wal_store.flush(1).unwrap();
    assert_eq!(engine.wal_store.group_write_counts(), (1, 1));
    assert!(engine.execute_client_request(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "client".into(), value: vec![42; 4096] },
    }).status.ok);
    put(&engine, "pending", b"uncommitted tail");
    assert_eq!(engine.wal_store.group_write_counts(), (2, 3));
    assert_eq!(engine.wal_store.stats_without_rescan(1).last_flushed_sequence, 1);
    std::fs::write(root.join("child-ready"), b"pending record remains buffered").unwrap();
    std::thread::sleep(Duration::from_secs(30));
    panic!("parent did not terminate the crash child");
}

#[test]
fn killed_process_recovers_only_the_committed_prefix() {
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) { let _ = self.0.kill(); let _ = self.0.wait(); }
    }
    let root = tempfile::tempdir().unwrap();
    let stdout = std::fs::File::create(root.path().join("child.stdout")).unwrap();
    let stderr = std::fs::File::create(root.path().join("child.stderr")).unwrap();
    let mut child = Child(std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "engine::async_stream_tests::crash_child", "--test-threads=1"])
        .env("TS_ASYNC_STREAM_CRASH_DIRECTORY", root.path())
        .stdout(stdout).stderr(stderr).spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while !root.path().join("child-ready").exists() {
        assert!(child.0.try_wait().unwrap().is_none(), "crash child exited before its pending-tail witness: {}",
            std::fs::read_to_string(root.path().join("child.stderr")).unwrap());
        assert!(Instant::now() < deadline, "crash child did not reach the pending-tail witness");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(child.0.try_wait().unwrap().is_none());
    child.0.kill().unwrap();
    assert!(!child.0.wait().unwrap().success());
    let reopened = engine_at(root.path(), true);
    get(&reopened, "committed", Some(b"durable prefix".to_vec()));
    get(&reopened, "client", Some(vec![42; 4096]));
    get(&reopened, "pending", None);
}

#[test]
fn maintenance_stats_do_not_drain_the_async_tail() {
    let root = tempfile::tempdir().unwrap();
    let engine = engine_at(root.path(), true);
    put(&engine, "observed-tail", b"still buffered");
    assert_eq!(engine.wal_store.group_write_counts(), (0, 1));
    for _ in 0..16 {
        let stats = engine.wal_store.stats_without_rescan(1);
        assert_eq!(stats.last_sequence, 1);
        assert_eq!(stats.last_flushed_sequence, 0);
        assert_eq!(engine.wal_store.durable_sequence_for_test(1), 0);
        assert_eq!(engine.wal_store.group_write_counts(), (0, 1));
    }
    engine.wal_store.flush(1).unwrap();
    assert_eq!(engine.wal_store.group_write_counts(), (1, 1));
    assert_eq!(engine.wal_store.durable_sequence_for_test(1), 1);
    drop(engine);
    let reopened = engine_at(root.path(), true);
    get(&reopened, "observed-tail", Some(b"still buffered".to_vec()));
}
