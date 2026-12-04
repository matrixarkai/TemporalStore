// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Single-bucket re-dump: append a fresh bucket record for ONE clean bucket, from its current
//! in-memory state, so every older record of that bucket is dead and the index-log prefix those
//! records pinned can be collected.
// No production caller yet: the storage round that drives it is a separate change.
#![allow(dead_code)]
use super::*;

/// What one [`TemporalEngine::redump_clean_bucket`] call did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RedumpOutcome {
    /// A record was appended. The bucket's ledger entries up to `forgot_through` were dropped.
    Redumped { new_sequence: u64, stamp: u64, forgot_through: u64 },
    /// The bucket holds a dirty object, so a dump (not this) records it.
    SkippedDirty,
    /// A record of the bucket landed between the capture and the append; nothing was written.
    SkippedSuperseded,
    /// The bucket is released, absent, or holds no block: there is nothing resident to record.
    SkippedNotResident,
    /// The shard has no WAL position its state can be said to reflect.
    SkippedNoPosition,
}

/// What the capture under the shard's read guard decided.
enum Captured {
    Skip(RedumpOutcome),
    Ready { dump: crate::index_log::BucketDump, expected_latest: Option<u64> },
}

#[cfg(test)]
thread_local! {
    /// PLANT: the record is stamped above the position the captured state reflects. Replay skips a
    /// record at or below a bucket's stamp, so the writes between the position and the stamp are lost.
    pub(crate) static REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// PLANT: the record is appended without comparing the bucket's latest noted record, so a
    /// record built from an older capture can land after a newer one.
    pub(crate) static REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Run after the capture's guard is dropped and before the compare-and-append.
    pub(crate) static BEFORE_REDUMP_APPEND: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

impl TemporalEngine {
    /// Re-record one CLEAN bucket. The caller holds the shard's pass slot; this does not take it.
    ///
    /// No dirty state, claim or dumped-frontier record is touched: the bucket was clean before and
    /// is clean after, and only its record in the index log changes.
    ///
    /// LOCKS. The capture runs under ONE shard read guard and does no IO and no waiting in it; the
    /// only other lock taken inside it is the index log's ledger (a leaf). The append runs after
    /// the guard is dropped, under the index log's stream lock (compare, append and ledger extension
    /// together), so the shard lock is never held across the log's fsync. Order: shard read guard
    /// (released) then stream lock then ledger.
    ///
    /// CONSISTENCY WITH WRITERS. A writer needs the shard's write guard, so while the capture holds
    /// the read guard the state and the position it reflects cannot move apart. A write that lands
    /// after the guard is dropped is at a position above the stamp and replays; it also dirties the
    /// bucket, and a dump that records it appends a record newer than `expected_latest`, which makes
    /// this append lose the compare.
    pub(crate) fn redump_clean_bucket(
        &self,
        shard_id: ShardId,
        routing_bucket: u32,
    ) -> Result<RedumpOutcome, Status> {
        let (start, end) = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        let captured = self.shards.with_state(shard_id, |state| {
            let Some(shard) = state else {
                return Captured::Skip(RedumpOutcome::SkippedNotResident);
            };
            let Some(node) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
                return Captured::Skip(RedumpOutcome::SkippedNotResident);
            };
            if shard.bucket_index.released_buckets.contains(&routing_bucket) || !node.in_memory() {
                return Captured::Skip(RedumpOutcome::SkippedNotResident);
            }
            if node.dirty() || shard.dirty_objects.has_bucket(routing_bucket) {
                return Captured::Skip(RedumpOutcome::SkippedDirty);
            }
            // The position the state reflects: what the dump records as its image anchor.
            let Some(position) = shard.checkpoint_wal_sequence() else {
                return Captured::Skip(RedumpOutcome::SkippedNoPosition);
            };
            // STAMP RULE: the stamp is the position the captured state reflects, never higher.
            // Replay skips the records at or below a bucket's stamp as already in its record, so a
            // higher stamp would skip writes this record does not hold.
            #[cfg(test)]
            let stamp = if REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT.with(std::cell::Cell::get) {
                position + 1000
            } else {
                position
            };
            #[cfg(not(test))]
            let stamp = position;
            // EVERY OBJECT KEY the bucket holds a block of, deleted ones included (their
            // tombstone rows are part of what the bucket records).
            let mut keys = std::collections::BTreeSet::<String>::new();
            super::storage_bucket_internals::visit_owned_bucket_live_block_entries(
                shard,
                &routing_bucket,
                node,
                |entry| {
                    if !keys.contains(&*entry.object_key) {
                        keys.insert(entry.object_key.to_string());
                    }
                },
            );
            if keys.is_empty() {
                // The dump writes no record for a bucket that names no key either.
                return Captured::Skip(RedumpOutcome::SkippedNotResident);
            }
            let keys: Vec<String> = keys.into_iter().collect();
            let dump = super::bucket_dump_manifest_methods::build_bucket_dump(
                shard, routing_bucket, stamp, &keys, start, end,
            );
            let expected_latest =
                self.index_log_store.latest_noted_bucket_record(shard_id, routing_bucket);
            Captured::Ready { dump, expected_latest }
        });
        let (dump, expected_latest) = match captured {
            Captured::Skip(outcome) => return Ok(outcome),
            Captured::Ready { dump, expected_latest } => (dump, expected_latest),
        };
        let stamp = dump.dumped_wal_sequence;
        #[cfg(test)]
        BEFORE_REDUMP_APPEND.with(|cell| {
            let hook = cell.borrow_mut().take();
            if let Some(hook) = hook {
                hook();
            }
        });
        let failed = |err: crate::index_log::IndexLogError| {
            Status::error("redump_failed", format!("bucket re-dump record could not be written: {err}"))
        };
        #[cfg(test)]
        let appended = if REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT.with(std::cell::Cell::get) {
            self.index_log_store
                .append_bucket_dumps(shard_id, vec![dump])
                .map(|sequences| sequences.last().copied())
                .map_err(failed)?
        } else {
            self.index_log_store
                .append_bucket_dump_if_latest(shard_id, dump, expected_latest)
                .map_err(failed)?
        };
        #[cfg(not(test))]
        let appended = self
            .index_log_store
            .append_bucket_dump_if_latest(shard_id, dump, expected_latest)
            .map_err(failed)?;
        let Some(new_sequence) = appended else {
            return Ok(RedumpOutcome::SkippedSuperseded);
        };
        let forgot_through = new_sequence.saturating_sub(1);
        self.index_log_store.forget_bucket_records_through(shard_id, routing_bucket, forgot_through);
        Ok(RedumpOutcome::Redumped { new_sequence, stamp, forgot_through })
    }
}
