// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! ONE MAINTENANCE ACTOR PER SHARD. A scheduled round and a queued task of the same shard (a
//! requested cycle, dump, compaction, GC, load, unload or execute) never run at once: both hold
//! the shard's one slot in the per-shard runner. Before this, the scheduler threads ran rounds
//! beside the runner, so a cycle requested over HTTP could run on a shard mid-round.
#![allow(clippy::all)]
use super::*;

fn runtime_with_shard_one() -> DataNodeRuntime {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    DataNodeRuntime::new_without_workers_for_test(engine, 8)
}

/// A worker holding the shard (here: the slot taken as `pop_ready` takes it) keeps a scheduled
/// round out; once the worker gives the slot back, the round runs, and gives it back in turn.
/// Planted fault: a slot helper that does not claim runs the round while the worker holds it.
#[test]
fn a_scheduled_round_does_not_start_while_a_task_holds_the_shard() {
    let runtime = runtime_with_shard_one();
    assert!(
        runtime.inner.queue.lock().unwrap().try_claim_shard(1),
        "CONTROL: the slot of an idle shard is free"
    );
    let mut ran = false;
    let outcome = runtime.with_shard_runner_slot(1, || ran = true);
    assert!(
        outcome.is_none() && !ran,
        "a scheduled round ran on a shard whose runner slot a task holds"
    );
    // Another shard is not held up by shard 1's task.
    assert!(runtime.with_shard_runner_slot(2, || ()).is_some(), "shard 2 must not wait on shard 1");
    runtime.inner.queue.lock().unwrap().finish_shard(1);
    let outcome = runtime.with_shard_runner_slot(1, || ran = true);
    assert!(outcome.is_some() && ran, "the round must run once the task gave the slot back");
    assert!(
        runtime.inner.queue.lock().unwrap().try_claim_shard(1),
        "the round must give the slot back when it returns"
    );
}

/// The other order: a cycle requested while a scheduled round holds the shard stays queued, and
/// is handed out only after the round returns.
#[test]
fn a_requested_cycle_waits_while_a_scheduled_round_holds_the_shard() {
    let runtime = runtime_with_shard_one();
    let status = runtime.submit_storage_manager_cycle(
        StorageManagerCycleRequest { shard_id: 1, ..Default::default() },
        RequestController::default(),
    );
    assert!(status.status.ok, "submit: {:?}", status.status);
    let during = runtime
        .with_shard_runner_slot(1, || runtime.inner.queue.lock().unwrap().pop_ready().map(|task| task.job_id))
        .expect("CONTROL: the idle shard's slot must be free for the round");
    assert_eq!(during, None, "a worker was handed shard 1's cycle while a round held the shard");
    let after = runtime.inner.queue.lock().unwrap().pop_ready().map(|task| task.job_id);
    assert_eq!(after, Some(status.job_id), "the queued cycle must be handed out after the round");
}
