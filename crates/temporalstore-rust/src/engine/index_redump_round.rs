// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX STAGE RE-RECORDS THE CLEAN BUCKETS THAT PIN ITS LOG.
//!
//! A bucket's dump record pins the index-log prefix it sits in until a base covers it, and a bucket
//! that stays clean keeps its OLDEST record there however much newer log has been written past it.
//! When the collection gate says the log is worth collecting (enough garbage, a small enough live
//! share) and a round still removed nothing, the records of the oldest such buckets are written
//! again from the buckets' current state (`redump_clean_buckets`). The new record supersedes the old
//! one, the ledger forgets it, and the next round's floor can pass the prefix.
//!
//! BOUNDED. At most [`REDUMP_BUCKETS_PER_ROUND`] buckets per round, oldest record first, one capture
//! walk for all of them. A round that finds a compaction pass in flight does nothing. A bucket with a
//! dirty object is skipped, never recorded: a dump records it.
//!
//! A SKIPPED DIRTY BUCKET SYNCS THE WRITE-AHEAD LOG. The skipped bucket keeps its old record noted,
//! so nothing is collected on its account, and what it holds above that record is in the write-ahead
//! log. That log is made durable here, before a later round's floor moves, rather than left to the
//! next dump.
#![allow(clippy::all, dead_code)]
use super::bucket_redump_methods::RedumpOutcome;
use super::*;

/// The most buckets one round re-records.
pub(crate) const REDUMP_BUCKETS_PER_ROUND: usize = 200;

/// What one round did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RedumpRound {
    /// Buckets with a record above the base that the round asked about.
    pub(crate) asked: usize,
    /// Buckets whose record was written again.
    pub(crate) redumped: usize,
    /// Buckets skipped because they hold a dirty object.
    pub(crate) skipped_dirty: usize,
    /// Buckets skipped for any other reason (superseded, not resident, no position).
    pub(crate) skipped_other: usize,
    /// The write-ahead log was made durable because a dirty bucket was skipped.
    pub(crate) wal_synced: bool,
    /// A compaction pass held the slot, so nothing was asked.
    pub(crate) busy: bool,
}

#[cfg(test)]
thread_local! {
    /// PLANT: a round that skipped a dirty bucket does not make the write-ahead log durable.
    pub(crate) static REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

impl TemporalEngine {
    /// Re-record the clean buckets whose records pin the index log, oldest first, at most `limit`.
    pub(crate) fn redump_pinning_buckets(&self, shard_id: ShardId, limit: usize) -> RedumpRound {
        let mut round = RedumpRound::default();
        if limit == 0 {
            return round;
        }
        let rows = self.oldest_pinning_bucket_records(shard_id, limit);
        if rows.is_empty() {
            return round;
        }
        let slot = self.pass_slot(shard_id);
        let Ok(_pass) = slot.try_lock() else {
            round.busy = true;
            return round;
        };
        let buckets: Vec<u32> = rows.iter().map(|(bucket, _)| *bucket).collect();
        round.asked = buckets.len();
        let outcomes = match self.redump_clean_buckets(shard_id, &buckets) {
            Ok(outcomes) => outcomes,
            Err(status) => {
                tracing::warn!(shard_id, ?status, "index re-record round failed");
                return round;
            }
        };
        for (_, outcome) in &outcomes {
            match outcome {
                RedumpOutcome::Redumped { .. } => round.redumped += 1,
                RedumpOutcome::SkippedDirty => round.skipped_dirty += 1,
                _ => round.skipped_other += 1,
            }
        }
        if round.skipped_dirty > 0 {
            #[cfg(test)]
            let skip_sync = REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let skip_sync = false;
            if !skip_sync {
                round.wal_synced = self.write_ahead_log_store().flush(shard_id).is_ok();
            }
        }
        round
    }
}
