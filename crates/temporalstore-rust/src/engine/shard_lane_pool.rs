// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! STAGE A: A FIXED PER-SHARD LANE, SO ONE SHARD'S WORK NEVER CONTENDS WITH ANOTHER'S.
//!
//! A small, fixed pool of worker threads, one queue per lane, `shard_id % lanes` picking which
//! lane serves a shard. `execute_with_storage_override` (the single choke point every write and
//! raft-apply path funnels through, see `engine.rs`) posts its whole body as one job to the
//! calling shard's lane and blocks for the reply, instead of running inline on whatever thread
//! called it. Two different shards whose lanes differ never wait on each other; a shard's own
//! lane runs exactly one job for it at a time.
//!
//! REENTRANCY: this engine calls `self.execute(..)` from inside other command-handling code
//! (`execute_replicated`'s Raft/Inherit branch, `execute_checked`, at least) for the SAME shard
//! that is already executing -- a plain blocking dispatch would deadlock a lane against itself on
//! that recursive call. A thread-local records which lane (if any) the current thread IS; `submit`
//! on that same lane from inside itself runs the job inline, no channel round trip, exactly as if
//! the recursive call had simply continued on the stack (which, functionally, it has: nothing
//! else can be running on this shard's lane while it's on the stack either way).
//!
//! The per-shard `StateLock` underneath (`shard_state_registry.rs`) is UNCHANGED by this module --
//! it stays as the safety net for anything that still reaches shard state some other way (a
//! queued task via `RuntimeQueues`, or the maintenance tick thread), until a later stage folds
//! those paths in too and removing it becomes sound.

use crate::types::ShardId;
use std::cell::Cell;
use std::sync::mpsc;

thread_local! {
    /// `Some(lane)` on a thread that IS lane `lane`'s own worker; `None` on every other thread
    /// (an external caller, a different lane's worker, a maintenance-tick thread, ...).
    static CURRENT_LANE: Cell<Option<usize>> = const { Cell::new(None) };
}

pub(crate) struct ShardLanePool {
    senders: Vec<mpsc::Sender<Box<dyn FnOnce() + Send>>>,
}

impl std::fmt::Debug for ShardLanePool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ShardLanePool").field("lanes", &self.senders.len()).finish()
    }
}

/// `TS_SHARD_LANES`: how many worker threads serve all shards, default 4, independently
/// configurable from the number of loaded shards -- the point of a fixed lane count rather
/// than one thread per shard is exactly that it does not grow with how many shards a process
/// holds.
fn lane_count_from_env() -> usize {
    std::env::var("TS_SHARD_LANES")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(4)
}

impl Default for ShardLanePool {
    fn default() -> Self {
        Self::new(lane_count_from_env())
    }
}

impl ShardLanePool {
    pub(crate) fn new(lanes: usize) -> Self {
        let lanes = lanes.max(1);
        let senders = (0..lanes)
            .map(|lane| {
                let (tx, rx) = mpsc::channel::<Box<dyn FnOnce() + Send>>();
                std::thread::Builder::new()
                    .name(format!("ts-shard-lane-{lane}"))
                    .spawn(move || {
                        CURRENT_LANE.with(|current| current.set(Some(lane)));
                        while let Ok(job) = rx.recv() {
                            job();
                        }
                    })
                    .expect("failed to spawn a shard lane worker thread");
                tx
            })
            .collect();
        Self { senders }
    }

    pub(crate) fn lanes(&self) -> usize {
        self.senders.len()
    }

    fn lane_for(&self, shard_id: ShardId) -> usize {
        (shard_id as usize) % self.senders.len()
    }

    /// Run `work` on `shard_id`'s lane and return its result. Called from any thread: an external
    /// caller enqueues and blocks for the reply; a call already running on this exact lane (a
    /// reentrant `self.execute(..)` for the same shard) runs `work` immediately in place instead.
    pub(crate) fn submit<R: Send + 'static>(
        &self, shard_id: ShardId, work: impl FnOnce() -> R + Send + 'static,
    ) -> R {
        let lane = self.lane_for(shard_id);
        if CURRENT_LANE.with(|current| current.get()) == Some(lane) {
            return work();
        }
        let (reply_tx, reply_rx) = mpsc::channel();
        self.senders[lane]
            .send(Box::new(move || {
                let _ = reply_tx.send(work());
            }))
            .expect("shard lane worker thread died");
        reply_rx.recv().expect("shard lane worker dropped the reply without sending")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shard_always_lands_on_its_own_lane() {
        let pool = ShardLanePool::new(4);
        for shard_id in 0u64..16 {
            assert_eq!(pool.lane_for(shard_id), (shard_id as usize) % 4);
        }
    }

    #[test]
    fn a_reentrant_call_on_the_same_lane_runs_inline_not_deadlocked() {
        let pool = std::sync::Arc::new(ShardLanePool::new(2));
        let inner_pool = pool.clone();
        // shard_id 0 and 2 both map to lane 0 with 2 lanes: this also exercises the "different
        // shard, same lane" case, which must also run inline (the pool serializes shard 0 and
        // shard 2 onto one lane by design; a call already on that lane must not re-enqueue either).
        let result = pool.submit(0u64, move || inner_pool.submit(2u64, || 42));
        assert_eq!(result, 42);
    }

    #[test]
    fn a_call_from_an_unrelated_thread_is_not_treated_as_reentrant() {
        let pool = ShardLanePool::new(4);
        // No CURRENT_LANE set on the test thread, so this must take the channel path, not the
        // inline path -- proven only by the fact that it returns the right answer at all, since
        // the inline path and the channel path are indistinguishable from their return value.
        // The real guard against a false-positive inline match is
        // `a_shard_always_lands_on_its_own_lane` plus this pool's own worker threads never
        // sharing CURRENT_LANE with the test thread.
        assert_eq!(pool.submit(7u64, || 99), 99);
    }
}
