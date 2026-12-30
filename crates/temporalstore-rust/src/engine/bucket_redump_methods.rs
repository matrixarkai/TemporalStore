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
    Ready { dump: crate::index_log::CapturedBucketDump, expected_latest: Option<u64> },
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
    /// PLANT: the fresh record's keys come only from the bucket's live block entries, the source
    /// this replaced. A key whose state has no block in the bucket is then left out of the record.
    pub(crate) static REDUMP_KEYS_FROM_BLOCKS_ONLY_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Run after the capture's guard is dropped and before the compare-and-append.
    pub(crate) static BEFORE_REDUMP_APPEND: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// EVERY KEY WHOSE STATE THE RECORD OF A BUCKET MUST CARRY, grouped by routing bucket, for each
/// bucket in `buckets`.
///
/// A bucket record names its keys, and what it carries for a key is what `build_bucket_dump` reads:
/// the key's blocks and the per-key state `capture_key_states` and `every_container_element_of`
/// read. A key can hold state with NO block in the bucket (an expiry, a control-state series, a
/// context node, a string row, a container row), so the live block entries alone are not the
/// authoritative key list. This walks each of those maps ONCE and files each key under its routing
/// bucket (`block_routing_bucket` over `start..=end`), keeping the keys of the asked buckets only:
/// - every object row of every model kind in `bucket_index.objects`. `features()`,
///   `context_events()`, `context_indexes()`, `context_audits()`, `context_children()`,
///   `context_summaries()`, `context_compressions()` and `context_entities()` are all
///   `objects_of_kind(..)` over that one map, so this one loop reads each of them, and the string
///   rows and control-state blocks with them; a kind added later is read without an edit here;
/// - the container maps `bucket_index.{hashes,sets,zsets,lists}`;
/// - the side maps `expires_at_ms()`, `context_nodes()`, and the fields `control_state_changes` and
///   `control_state_selection`;
/// - the tombstone rows of each asked bucket's own node (a deleted element names its object).
///
/// These are exactly the maps `capture_key_states` reads and `apply_key_states` writes (twelve), plus
/// the four container maps the carried element rows come from. The test
/// `the_re_record_key_walk_reads_every_map_the_key_state_capture_reads` pins that.
///
/// COST: O(keys of the shard) per call, whatever the number of asked buckets, except the string rows,
/// which are reached through the asked buckets' owners when the rows are filed under this range.
/// The caller holds the shard's read guard; nothing here takes a lock.
pub(super) fn every_key_routed_to_buckets(
    shard: &ShardState,
    buckets: &std::collections::BTreeSet<u32>,
    start: u32,
    end: u32,
) -> std::collections::BTreeMap<u32, std::collections::BTreeSet<String>> {
    use super::hashing::block_routing_bucket;
    use super::storage_bucket_internals::StoredModelKind;
    let mut found: std::collections::BTreeMap<u32, std::collections::BTreeSet<String>> =
        buckets.iter().map(|bucket| (*bucket, std::collections::BTreeSet::new())).collect();
    let mut file = |key: &str| {
        let bucket = block_routing_bucket(key, start, end);
        if let Some(keys) = found.get_mut(&bucket) {
            if !keys.contains(key) {
                keys.insert(key.to_string());
            }
        }
    };
    for (kind, rows) in shard.bucket_index.objects.iter() {
        if *kind == StoredModelKind::String {
            for (key, _) in rows.rows_routed_into(buckets, (start, end)) {
                file(&**key);
            }
        } else {
            for (key, _) in rows.iter() {
                file(&**key);
            }
        }
    }
    for key in shard.bucket_index.hashes.keys() {
        file(&**key);
    }
    for key in shard.bucket_index.sets.keys() {
        file(&**key);
    }
    for key in shard.bucket_index.zsets.keys() {
        file(&**key);
    }
    for key in shard.bucket_index.lists.keys() {
        file(&**key);
    }
    for key in shard.expires_at_ms().keys() {
        file(&**key);
    }
    for key in shard.context_nodes().keys() {
        file(&**key);
    }
    for key in shard.control_state_changes.keys() {
        file(&**key);
    }
    for key in shard.control_state_selection.keys() {
        file(&**key);
    }
    // A deleted element is named by its bucket's tombstone row: the row's own bucket is the bucket
    // the record is for, whatever the object key routes to, as the block walk files it.
    for bucket in buckets {
        if let Some(node) = shard.bucket_index.bucket_map.get(bucket) {
            if let Some(keys) = found.get_mut(bucket) {
                for row in node.tombstone_elements.iter() {
                    if !keys.contains(&*row.object_key) {
                        keys.insert(row.object_key.to_string());
                    }
                }
            }
        }
    }
    found
}

impl TemporalEngine {
    /// Re-record one CLEAN bucket: a thin wrapper of [`Self::redump_clean_buckets`] with one bucket.
    /// Its capture costs O(keys of the shard) (see `every_key_routed_to_buckets`); a caller with
    /// several buckets to record should use the batch form, which pays that walk once.
    pub(crate) fn redump_clean_bucket(
        &self,
        shard_id: ShardId,
        routing_bucket: u32,
    ) -> Result<RedumpOutcome, Status> {
        let mut outcomes = self.redump_clean_buckets(shard_id, &[routing_bucket])?;
        Ok(outcomes.pop().expect("one bucket asked, one outcome answered").1)
    }

    /// Re-record each of `buckets` that is CLEAN, with one capture walk for all of them. The caller
    /// holds the shard's pass slot; this does not take it. One outcome per asked bucket, in order.
    ///
    /// No dirty state, claim or dumped-frontier record is touched: a bucket was clean before and
    /// is clean after, and only its record in the index log changes.
    ///
    /// KEYS. A record's keys are the UNION of the keys of the bucket's live block entries and every
    /// key present in any per-key state map that routes to the bucket
    /// (`every_key_routed_to_buckets`). The block entries alone would leave out a key whose state
    /// has no block in the bucket, and once the older records are collected that key would be gone
    /// on reload.
    ///
    /// LOCKS. The capture runs under ONE shard read guard for all the buckets and does no IO and no
    /// waiting in it; the only other lock taken inside it is the index log's ledger (a leaf). Each
    /// append runs after the guard is dropped, under the index log's stream lock (compare, append
    /// and ledger extension together), so the shard lock is never held across the log's fsync.
    /// Order: shard read guard (released) then stream lock then ledger. A failed append returns its
    /// error and the buckets after it are not appended; the ones before it are already recorded.
    ///
    /// CONSISTENCY WITH WRITERS. A writer needs the shard's write guard, so while the capture holds
    /// the read guard the state and the position it reflects cannot move apart. A write that lands
    /// after the guard is dropped is at a position above the stamp and replays; it also dirties the
    /// bucket, and a dump that records it appends a record newer than `expected_latest`, which makes
    /// that append lose the compare.
    pub(crate) fn redump_clean_buckets(
        &self,
        shard_id: ShardId,
        buckets: &[u32],
    ) -> Result<Vec<(u32, RedumpOutcome)>, Status> {
        // THE INFO ROW'S RANGE is only the fallback. A served shard is stamped with the range its
        // info row held when it was installed (`install_shard_state`, `engine.rs`), and that stamped
        // range is what filed its blocks and its string rows; the key routing below must be the
        // routing those were filed under. The two agree unless the info row was re-published after
        // the install, and then the shard's own range is the one that describes its contents.
        let (info_start, info_end) = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        let captured: Vec<(u32, Captured)> = self.shards.with_state(shard_id, |state| {
            let mut decided: Vec<(u32, Option<Captured>, Vec<String>)> = Vec::with_capacity(buckets.len());
            let mut ready = std::collections::BTreeSet::<u32>::new();
            for &routing_bucket in buckets {
                let Some(shard) = state else {
                    decided.push((
                        routing_bucket,
                        Some(Captured::Skip(RedumpOutcome::SkippedNotResident)),
                        Vec::new(),
                    ));
                    continue;
                };
                let Some(node) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
                    decided.push((
                        routing_bucket,
                        Some(Captured::Skip(RedumpOutcome::SkippedNotResident)),
                        Vec::new(),
                    ));
                    continue;
                };
                if shard.bucket_index.released_buckets.contains(&routing_bucket) || !node.in_memory() {
                    decided.push((
                        routing_bucket,
                        Some(Captured::Skip(RedumpOutcome::SkippedNotResident)),
                        Vec::new(),
                    ));
                    continue;
                }
                if node.dirty() || shard.dirty_objects.has_bucket(routing_bucket) {
                    decided.push((
                        routing_bucket,
                        Some(Captured::Skip(RedumpOutcome::SkippedDirty)),
                        Vec::new(),
                    ));
                    continue;
                }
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
                ready.insert(routing_bucket);
                decided.push((routing_bucket, None, keys.into_iter().collect()));
            }
            let Some(shard) = state else {
                return decided
                    .into_iter()
                    .map(|(bucket, outcome, _)| (bucket, outcome.expect("no shard, every bucket decided")))
                    .collect();
            };
            let (start, end) = if shard.routing_range_known {
                shard.routing_range()
            } else {
                (info_start, info_end)
            };
            // The position the state reflects: what the dump records as its image anchor.
            let position = shard.checkpoint_wal_sequence();
            // THE KEYS NO BLOCK NAMES: one walk of the shard's per-key state for all the buckets.
            #[cfg(test)]
            let blocks_only = REDUMP_KEYS_FROM_BLOCKS_ONLY_FOR_PLANT.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let blocks_only = false;
            let mut others = if ready.is_empty() || blocks_only || position.is_none() {
                std::collections::BTreeMap::new()
            } else {
                every_key_routed_to_buckets(shard, &ready, start, end)
            };
            decided
                .into_iter()
                .map(|(routing_bucket, outcome, block_keys)| {
                    if let Some(outcome) = outcome {
                        return (routing_bucket, outcome);
                    }
                    let Some(position) = position else {
                        return (routing_bucket, Captured::Skip(RedumpOutcome::SkippedNoPosition));
                    };
                    // STAMP RULE: the stamp is the position the captured state reflects, never
                    // higher. Replay skips the records at or below a bucket's stamp as already in
                    // its record, so a higher stamp would skip writes this record does not hold.
                    #[cfg(test)]
                    let stamp = if REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT.with(std::cell::Cell::get) {
                        position + 1000
                    } else {
                        position
                    };
                    #[cfg(not(test))]
                    let stamp = position;
                    let mut keys: std::collections::BTreeSet<String> = block_keys.into_iter().collect();
                    if let Some(more) = others.get_mut(&routing_bucket) {
                        keys.append(more);
                    }
                    if keys.is_empty() {
                        // The dump writes no record for a bucket that names no key either.
                        return (routing_bucket, Captured::Skip(RedumpOutcome::SkippedNotResident));
                    }
                    let keys: Vec<String> = keys.into_iter().collect();
                    let dump = super::bucket_dump_manifest_methods::build_bucket_dump(
                        shard, routing_bucket, stamp, &keys, start, end,
                    );
                    let expected_latest =
                        self.index_log_store.latest_noted_bucket_record(shard_id, routing_bucket);
                    (routing_bucket, Captured::Ready { dump, expected_latest })
                })
                .collect()
        });
        let mut outcomes = Vec::with_capacity(captured.len());
        #[cfg(test)]
        let mut hook_due = true;
        for (routing_bucket, captured) in captured {
            let (dump, expected_latest) = match captured {
                Captured::Skip(outcome) => {
                    outcomes.push((routing_bucket, outcome));
                    continue;
                }
                Captured::Ready { dump, expected_latest } => (dump, expected_latest),
            };
            let stamp = dump.dumped_wal_sequence;
            #[cfg(test)]
            if hook_due {
                hook_due = false;
                BEFORE_REDUMP_APPEND.with(|cell| {
                    let hook = cell.borrow_mut().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                });
            }
            let failed = |err: crate::index_log::IndexLogError| {
                Status::error("redump_failed", format!("bucket re-dump record could not be written: {err}"))
            };
            #[cfg(test)]
            let appended = if REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT.with(std::cell::Cell::get) {
                self.index_log_store
                    .append_captured_bucket_dumps(shard_id, vec![dump])
                    .map(|sequences| sequences.last().copied())
                    .map_err(failed)?
            } else {
                self.index_log_store
                    .append_captured_bucket_dump_if_latest(shard_id, dump, expected_latest)
                    .map_err(failed)?
            };
            #[cfg(not(test))]
            let appended = self
                .index_log_store
                .append_captured_bucket_dump_if_latest(shard_id, dump, expected_latest)
                .map_err(failed)?;
            let Some(new_sequence) = appended else {
                outcomes.push((routing_bucket, RedumpOutcome::SkippedSuperseded));
                continue;
            };
            let forgot_through = new_sequence.saturating_sub(1);
            self.index_log_store.forget_bucket_records_through(shard_id, routing_bucket, forgot_through);
            outcomes.push((routing_bucket, RedumpOutcome::Redumped { new_sequence, stamp, forgot_through }));
        }
        Ok(outcomes)
    }
}
