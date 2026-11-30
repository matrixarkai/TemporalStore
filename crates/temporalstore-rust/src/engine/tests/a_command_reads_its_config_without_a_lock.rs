// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COMMAND READS ITS SHARD'S CONFIG WITHOUT A LOCK.
//!
//! The config table's writer side is held here, as a `set_config` in progress would hold it, while
//! another thread writes and reads the shard. Both must finish: a command that still read the
//! config through a lock the writer holds would wait for it. Then the writer is released and a new
//! config is set and read back, so the table still changes.

use super::*;
use std::sync::mpsc;
use std::time::Duration;

const SHARD: u64 = 1;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(16 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"));
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 0, end_routing_bucket: 1023, readonly: false,
        table_name: String::new(),
    }).status.ok);
    engine
}

#[test]
fn a_command_completes_while_the_config_writer_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    let (done_tx, done_rx) = mpsc::channel();
    let writer = engine.configs.hold_writer_for_test();
    let worker = engine.clone();
    let handle = std::thread::spawn(move || {
        let wrote = worker.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: "while-held".into(), value: vec![5u8; 24] },
        });
        let read = worker.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: "while-held".into() },
        });
        let _ = done_tx.send((wrote.status.ok, read.response));
    });
    let finished = done_rx.recv_timeout(Duration::from_secs(10));
    drop(writer);
    handle.join().expect("the command thread panicked");
    let (wrote, read) = finished.expect("a command waited for the config writer");
    assert!(wrote, "the write failed");
    assert_eq!(read, CommandResponse::Bytes { value: Some(vec![5u8; 24]) });

    let set = engine.set_config(crate::control::SetConfigRequest {
        shard_id: SHARD,
        config: Config { version: 7, feature_max_size: 33, ..Config::default() },
    });
    assert!(set.ok, "{set:?}");
    assert_eq!(engine.get_config(SHARD).config.feature_max_size, 33, "the new config was not published");
}

/// The same for the shard's serving facts (recovering, read-only, routing range): every command
/// reads them, and a load, a reload or a recovery transition writes them.
#[test]
fn a_command_completes_while_the_shard_info_writer_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    let (done_tx, done_rx) = mpsc::channel();
    let writer = engine.infos.hold_writer_for_test();
    let worker = engine.clone();
    let handle = std::thread::spawn(move || {
        let wrote = worker.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: "info-held".into(), value: vec![6u8; 24] },
        });
        let read = worker.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: "info-held".into() },
        });
        let _ = done_tx.send((wrote.status.ok, read.response));
    });
    let finished = done_rx.recv_timeout(Duration::from_secs(10));
    drop(writer);
    handle.join().expect("the command thread panicked");
    let (wrote, read) = finished.expect("a command waited for the shard info writer");
    assert!(wrote, "the write failed");
    assert_eq!(read, CommandResponse::Bytes { value: Some(vec![6u8; 24]) });
    assert!(engine.get_info(SHARD).info.is_some_and(|info| info.loaded), "the shard's info was lost");
}
