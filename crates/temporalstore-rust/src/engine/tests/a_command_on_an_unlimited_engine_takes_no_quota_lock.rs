// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COMMAND ON AN ENGINE WITH NO RATE LIMIT TAKES NO QUOTA LOCK.
//!
//! Every command asked the engine-wide quota table, under its read lock, whether its shard was
//! limited -- on an engine where no shard ever is. The answer is now a count stored when a limit is
//! set: while it is 0, a command does not touch the table. Held here: the table's write lock, as a
//! `set_shard_quota` in progress holds it; a command on another thread must still finish. Then a
//! limit is set, and a limited shard is still charged (its counters move).

use super::*;
use std::sync::mpsc;
use std::time::Duration;

const SHARD: u64 = 1;

#[test]
fn a_command_completes_while_the_quota_table_is_held() {
    if !TemporalEngine::default_shard_quota().is_unlimited() {
        eprintln!("SKIPPED: the process default quota is limited, so every command is charged");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
    );
    engine.load_shard(SHARD);
    let (done_tx, done_rx) = mpsc::channel();
    let held = engine.hold_quota_table_for_test();
    let worker = engine.clone();
    let handle = std::thread::spawn(move || {
        let wrote = worker.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: "unlimited".into(), value: vec![3u8; 16] },
        });
        let _ = done_tx.send(wrote.status.ok);
    });
    let finished = done_rx.recv_timeout(Duration::from_secs(10));
    drop(held);
    handle.join().expect("the command thread panicked");
    assert_eq!(finished, Ok(true), "a command on an unlimited engine waited for the quota table");

    engine.set_shard_quota(SHARD, crate::engine::quota::ShardQuotaConfig {
        write_qps: 1_000_000, write_burst: 1_000_000, ..Default::default()
    });
    let before = engine.shard_quota_counters(SHARD).expect("the limit was not recorded");
    assert!(engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: "limited".into(), value: vec![4u8; 16] },
    }).status.ok);
    let after = engine.shard_quota_counters(SHARD).expect("the limit was not recorded");
    assert_ne!(before, after, "a limited shard's command was not charged");
}
