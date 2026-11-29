// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A WRITE CHECKS THE SHARD LIFECYCLE WITHOUT A LOCK.
//!
//! Every foreground write asks whether its shard is loading, reloading or unloading. That question
//! took the node-wide lifecycle `Mutex` and cloned the shard's whole lifecycle record, strings
//! included, so every write on every shard queued on one lock that changes only when a shard
//! moves. The node now keeps a count of shards in a write-refusing state, changed under that lock;
//! a write reads the count lock-free and takes the lock only when the count is not zero.
//!
//! The first test holds the lifecycle lock on this thread and asks from another whether a write
//! may proceed: the answer must come back while the lock is still held. The second walks the
//! count through every kind of transition, including a snapshot restore, and checks it against
//! a recount of the map after each step, together with the write verdict it produces.
//!
//! rust-internal: measures this crate's own lock use, no product behaviour

#![allow(clippy::all)]
use super::*;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::time::Duration;

fn a_write(key: &str) -> Command {
    Command::StringSet {
        key: key.to_string(),
        value: b"v".to_vec(),
    }
}

fn loaded_runtime() -> DataNodeRuntime {
    let runtime = DataNodeRuntime::new_without_workers_for_test(TemporalEngine::default(), 8);
    let load = runtime.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 7,
        table_name: "tbl".to_string(),
        shard_uri: "local://tbl/7".to_string(),
        start_routing_bucket: 10,
        end_routing_bucket: 19,
        readonly: false,
        load_version: 42,
        local_node_id: Some(3),
    });
    assert!(load.status.ok, "{load:?}");
    runtime
}

/// The count must equal a recount of the map; returns it.
fn blocking_count_agrees(runtime: &DataNodeRuntime) -> usize {
    let recount = runtime
        .inner
        .lifecycle
        .lock()
        .expect("runtime lifecycle lock poisoned")
        .values()
        .filter(|state| lifecycle_state_blocks_writes(&state.state))
        .count();
    let count = runtime
        .inner
        .lifecycle_blocking_writes
        .load(AtomicOrdering::SeqCst);
    assert_eq!(count, recount, "the blocking count drifted from the lifecycle map");
    count
}

fn write_verdict(runtime: &DataNodeRuntime, shard_id: ShardId) -> Result<(), String> {
    runtime
        .validate_foreground_write_allowed(shard_id, &[a_write("k")])
        .map_err(|status| status.code)
}

#[test]
fn a_write_outside_a_shard_transition_does_not_wait_for_the_lifecycle_lock() {
    let runtime = loaded_runtime();
    assert_eq!(blocking_count_agrees(&runtime), 0, "the load left a shard refusing writes");

    let (sent, answered) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let held = runtime
            .inner
            .lifecycle
            .lock()
            .expect("runtime lifecycle lock poisoned");
        let rt = &runtime;
        scope.spawn(move || {
            let _ = sent.send(write_verdict(rt, 7));
        });
        let verdict = answered.recv_timeout(Duration::from_secs(20));
        // Release before asserting, so a write that did queue on the lock can finish and the scope
        // can join instead of hanging.
        drop(held);
        assert_eq!(
            verdict,
            Ok(Ok(())),
            "a write on a serving shard waited for the node-wide lifecycle lock"
        );
    });
}

#[test]
fn the_blocking_count_follows_every_lifecycle_transition() {
    let runtime = loaded_runtime();
    assert_eq!(blocking_count_agrees(&runtime), 0);
    assert_eq!(write_verdict(&runtime, 7), Ok(()));

    record_lifecycle_state_inner(&runtime.inner, 7, "reloading", "reload", 43, None);
    assert_eq!(blocking_count_agrees(&runtime), 1);
    assert_eq!(write_verdict(&runtime, 7), Err("lifecycle_write_blocked".to_string()));
    // Another shard is not refused just because the count is not zero.
    assert_eq!(write_verdict(&runtime, 8), Ok(()));

    // Refusing to refusing: the count does not move.
    record_lifecycle_state_inner(&runtime.inner, 7, "unloading", "unload", 43, None);
    assert_eq!(blocking_count_agrees(&runtime), 1);

    record_lifecycle_state_inner(&runtime.inner, 8, "loading", "load", 1, None);
    assert_eq!(blocking_count_agrees(&runtime), 2);
    assert_eq!(write_verdict(&runtime, 8), Err("lifecycle_write_blocked".to_string()));

    // Refusing to serving: the count drops and the shard takes writes again.
    record_lifecycle_state_inner(&runtime.inner, 7, "serving", "reload", 43, None);
    assert_eq!(blocking_count_agrees(&runtime), 1);
    assert_eq!(write_verdict(&runtime, 7), Ok(()));

    // Serving to serving: no move.
    record_lifecycle_state_inner(&runtime.inner, 7, "readonly", "reload", 44, None);
    assert_eq!(blocking_count_agrees(&runtime), 1);

    // A restore replaces the whole map and must recount, not add.
    let mut snapshot = runtime.lifecycle_snapshot();
    for state in &mut snapshot.transitions {
        state.state = "unloading".to_string();
    }
    assert!(restore_lifecycle_snapshot_inner(&runtime.inner, snapshot).ok);
    assert_eq!(blocking_count_agrees(&runtime), 2);
    assert_eq!(write_verdict(&runtime, 7), Err("lifecycle_write_blocked".to_string()));

    let empty = DataNodeLifecycleSnapshot {
        format_version: 1,
        transitions: Vec::new(),
        tokens: Vec::new(),
    };
    assert!(restore_lifecycle_snapshot_inner(&runtime.inner, empty).ok);
    assert_eq!(blocking_count_agrees(&runtime), 0);
    assert_eq!(write_verdict(&runtime, 7), Ok(()));
    assert_eq!(write_verdict(&runtime, 8), Ok(()));
}
