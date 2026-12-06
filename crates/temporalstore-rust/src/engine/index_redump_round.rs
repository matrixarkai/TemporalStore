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

/// Gated rounds that pass without re-recording after a round that asked and re-recorded nothing.
///
/// PACING: one batch per gated round, at most [`REDUMP_BUCKETS_PER_ROUND`] buckets. A round whose
/// every asked bucket was skipped (all dirty, all superseded) re-records nothing, so asking again
/// at once would only repeat it, and each such round syncs the write-ahead log; the next
/// `REDUMP_PAUSE_ROUNDS` gated rounds do not ask. A round that re-recorded anything does not pause:
/// the next batch is the next-oldest buckets.
pub(crate) const REDUMP_PAUSE_ROUNDS: u32 = 10;

/// Rounds left to pause, by engine and shard. Only the periodic stage's entry reads it.
static PAUSES: std::sync::Mutex<std::collections::BTreeMap<(usize, ShardId), u32>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
thread_local! {
    /// PLANT: a round that skipped a dirty bucket does not make the write-ahead log durable.
    pub(crate) static REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

impl TemporalEngine {
    /// The periodic stage's entry: [`Self::redump_pinning_buckets`] with its pacing. `None` while the
    /// shard is paused after a round that asked and re-recorded nothing.
    pub(crate) fn redump_pinning_buckets_if_due(&self, shard_id: ShardId) -> Option<RedumpRound> {
        let key = (self as *const Self as usize, shard_id);
        {
            let mut pauses = PAUSES.lock().expect("redump pause registry poisoned");
            match pauses.get_mut(&key) {
                Some(left) if *left > 0 => {
                    *left -= 1;
                    return None;
                }
                Some(_) => {
                    pauses.remove(&key);
                }
                None => {}
            }
        }
        // No recorded frontier (no dump has completed on this shard) means nothing is known to be
        // pinned beyond what the claims say; ask about nothing.
        let up_to = self
            .shards
            .with_state(shard_id, |state| {
                state.and_then(|shard| shard.dumped_log_frontier.as_ref().map(|f| f.index_log_sequence))
            })?;
        let round = self.redump_pinning_buckets(shard_id, REDUMP_BUCKETS_PER_ROUND, up_to);
        if round.asked > 0 && round.redumped == 0 {
            PAUSES
                .lock()
                .expect("redump pause registry poisoned")
                .insert(key, REDUMP_PAUSE_ROUNDS);
        }
        Some(round)
    }

    /// Re-record the clean buckets whose records pin the index log, oldest first, at most `limit`.
    ///
    /// `up_to` is the index-log sequence the last dump recorded as its frontier: the floor could
    /// rise that far if no bucket record stood in front of it. Only buckets whose oldest record is
    /// at or below it are asked, because re-recording one is what lets the floor pass it. A bucket
    /// whose oldest record is already above `up_to` holds the floor back by nothing, and
    /// re-recording it would append a record and release nothing, so the round would feed itself.
    pub(crate) fn redump_pinning_buckets(&self, shard_id: ShardId, limit: usize, up_to: u64) -> RedumpRound {
        let mut round = RedumpRound::default();
        if limit == 0 {
            return round;
        }
        let mut rows = self.oldest_pinning_bucket_records(shard_id, limit);
        rows.retain(|(_, sequence)| *sequence <= up_to);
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
