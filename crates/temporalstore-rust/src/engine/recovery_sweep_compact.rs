// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Index install/recovery + expiry sweep + block compaction methods for TemporalEngine, split from engine.rs.
use crate::engine::timestamped_series::TimestampedSeries as _;
use super::*;

/// Maintenance rounds that had to walk every shard to publish live bytes because the store's kept
/// per-slab table was not complete. Zero in steady state.
pub static SLAB_LIVE_PUBLISH_FALLBACKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

pub fn slab_live_publish_fallbacks() -> u64 {
    SLAB_LIVE_PUBLISH_FALLBACKS.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
thread_local! {
    /// PLANT: an install that does not ask whether the shard still holds an index log.
    pub(crate) static INSTALL_SKIPS_THE_INDEX_LOG_CHECK_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Calls of the all-shard publish on this thread, so a test can tell the walk from a read of
    /// the kept table.
    static ALL_SHARD_PUBLISH_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// Plant: a direct compaction on this thread does not refuse while a pass is in flight.
    pub(crate) static DIRECT_COMPACTION_IGNORES_A_PASS_IN_FLIGHT_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// How many times this thread has run the all-shard publish.
#[cfg(test)]
pub(crate) fn all_shard_publish_calls() -> u64 {
    ALL_SHARD_PUBLISH_CALLS.with(std::cell::Cell::get)
}

fn visit_compaction_objects<V>(
    objects: &mut std::collections::BTreeMap<crate::engine::state::ModelKey, V>,
    selected: Option<&std::collections::HashSet<crate::engine::state::ModelKey>>,
    mut visit: impl FnMut(&str, &mut V) -> Result<(), Status>,
) -> Result<(), Status> {
    if let Some(keys) = selected {
        for key in keys {
            if let Some(value) = objects.get_mut(&**key) {
                visit(key, value)?;
            }
        }
    } else {
        for (key, value) in objects {
            visit(key, value)?;
        }
    }
    Ok(())
}

// Context-node addresses occupy a side table, not the consolidated object tables.
fn visit_compaction_addresses(
    objects: &mut std::collections::HashMap<crate::engine::state::ModelKey, ElementEntry>,
    selected: Option<&std::collections::HashSet<crate::engine::state::ModelKey>>,
    mut visit: impl FnMut(&str, &mut ElementEntry) -> Result<(), Status>,
) -> Result<(), Status> {
    if let Some(keys) = selected {
        for key in keys {
            if let Some(value) = objects.get_mut(&**key) {
                visit(key, value)?;
            }
        }
    } else {
        for (key, value) in objects {
            visit(key, value)?;
        }
    }
    Ok(())
}

#[path = "compaction_slices.rs"]
mod compaction_slices;
pub(crate) use compaction_slices::PassSlot;
#[allow(unused_imports)]
pub(crate) use compaction_slices::{SliceProgress, COMPACTION_ROUND_BUCKETS, COMPACTION_ROUND_OBJECTS};
#[cfg(test)]
pub(crate) use compaction_slices::{
    ROUND_BYTES_FOR_TEST, ROUND_IGNORES_ITS_BUCKETS_FOR_PLANT, ROUND_IGNORES_ITS_OBJECTS_FOR_PLANT,
    ROUND_OBJECTS_FOR_TEST,
};
#[allow(unused_imports)]
pub(crate) use compaction_slices::{RelocateCursor, RelocateStep};
#[allow(unused_imports)]
pub(crate) use compaction_slices::{
    size_tiered_merge_hint, MergeCandidate, MergeScan, MergeScanCursor, MERGE_SCAN_OBJECTS_PER_STEP,
};
#[cfg(test)]
pub(crate) use compaction_slices::{set_slice_boundary_for_test, set_slice_copied_for_test};

#[cfg(test)]
#[path = "merge_scan_tests.rs"]
mod merge_scan_tests;

#[cfg(test)]
#[path = "compaction_execution_tests.rs"]
mod compaction_execution_tests;

#[cfg(test)]
#[path = "compaction_retention_tests.rs"]
mod compaction_retention_tests;

#[cfg(test)]
#[path = "compaction_slice_tests.rs"]
mod compaction_slice_tests;

#[cfg(test)]
#[path = "compaction_slice_copy_tests.rs"]
mod compaction_slice_copy_tests;

#[cfg(test)]
#[path = "relocation_fold_tests.rs"]
mod relocation_fold_tests;

/// OBSERVATION SEAM: was the shard-table write guard still held when a round PUBLISHED its
/// durable index?
///
/// `the_compaction_flush_stays_inside_its_write_guard` counts served-index ENCODES taken under
/// the guard, and the encode is only the first third of the flush. Dropping the guard between the
/// encode and `persist_index_bytes` leaves that count untouched -- the encode still happened
/// inside the region -- while opening the entire window the invariant exists to close: from the
/// moment the guard drops, `storage_lifecycle_plan` can take its own read lock, derive stale
/// slabs from a live set that no longer names the slabs this round vacated, and reclaim them,
/// while the durable index on disk is still the PRE-compaction one that does name them.
/// Compaction advances no `applied_wal_sequence` and emits no record, so nothing replays that
/// back.
///
/// Measured rather than asserted structurally because the guard is an RAII value: whether it is
/// still alive at a given statement is a fact about the generated code, and reading the
/// write-guard depth at the publish point is the only way to ask.
#[cfg(test)]
thread_local! {
    static FLUSH_PUBLISHED_UNDER_GUARD: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

/// Record the write-guard depth at the moment the round publishes. Called once per round.
#[cfg(test)]
fn note_compaction_flush_publish() {
    let held = super::shard_write_guard::held();
    FLUSH_PUBLISHED_UNDER_GUARD.with(|cell| cell.set(Some(held)));
}

#[cfg(test)]
thread_local! {
    static FAIL_NEXT_BARRIER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// PLANT: a slab-collection round's barrier syncs every shard's writer again, the store-wide
    /// shape it replaced. `a_finishing_slab_round_runs_no_store_wide_barrier` must fail with it on.
    pub(crate) static ROUND_BARRIER_IS_STORE_WIDE_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Make the next compaction durability barrier on this thread fail once.
#[cfg(test)]
pub(crate) fn fail_next_compaction_barrier_for_test(fail: bool) {
    FAIL_NEXT_BARRIER.with(|cell| cell.set(fail));
}

#[cfg(test)]
thread_local! {
    static LAST_ROUND_DECISIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    static LAST_ROUND_INDEX_UPDATE: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

/// 0 before any round, 1 when the last round updated the bucket index in place, 2 when it rebuilt.
#[cfg(test)]
pub(crate) fn last_round_index_update_for_test() -> u8 {
    LAST_ROUND_INDEX_UPDATE.with(|cell| cell.get())
}

/// How many blocks the last round on this thread asked `should_relocate` about.
#[cfg(test)]
pub(crate) fn last_compaction_round_decisions_for_test() -> usize {
    LAST_ROUND_DECISIONS.with(|cell| cell.get())
}

/// `None` until a round has published since the last reset; then whether the guard was held.
#[cfg(test)]
pub(crate) fn compaction_flush_published_under_guard_for_test() -> Option<bool> {
    FLUSH_PUBLISHED_UNDER_GUARD.with(|cell| cell.get())
}

#[cfg(test)]
pub(crate) fn reset_compaction_flush_publish_observation_for_test() {
    FLUSH_PUBLISHED_UNDER_GUARD.with(|cell| cell.set(None));
}

/// WHERE AN EXPIRY ROUND'S SHARD-TABLE WRITE HOLD GOES, phase by phase.
///
/// The sibling logged-deletion path has had `DeleteDropGuardNanos` since #1907, and it is what
/// made "the cache sweep is most of the hold" a number instead of a guess. This sweep had no such
/// seam, so the same question could not be asked of it at all -- the round reports what it
/// REMOVED, never what it HELD.
///
/// THE RESIDUAL IS THE POINT, and it is why `total` is timed by its own clock rather than summed
/// from the rows. `unattributed` is the hold minus every phase below it, so work that belongs to
/// no phase -- or that drifts out of one -- lands there and is visible. A table that summed its
/// own rows would balance no matter what the round actually did.
///
/// Every row is nanoseconds, process-wide, and reset by the reader immediately before the round it
/// measures; the suite that reads them runs `--test-threads=1`.
pub(crate) struct ExpiryGuardNanos {
    /// The whole hold, from the moment the guard is acquired to the moment before it drops.
    pub total: std::sync::atomic::AtomicU64,
    /// `ensure_expiry_order` + both `due_window` reads: choosing what the round will expire.
    pub select: std::sync::atomic::AtomicU64,
    /// Preparing deletion groups and applying their logged exact-record removals.
    pub delete: std::sync::atomic::AtomicU64,
    /// The record-cache pass. ONE `invalidate_records_all_batched` per round; it is handed
    /// `&MultiLayerCache` and a key slice and touches NOTHING on the shard.
    pub invalidate: std::sync::atomic::AtomicU64,
    /// Bounded deletion WAL batches and the mirror hand-off, excluding in-memory apply time.
    pub wal_append: std::sync::atomic::AtomicU64,
    /// Building the checkpoint the unlocked flush is handed: once per round.
    pub checkpoint: std::sync::atomic::AtomicU64,
}

impl ExpiryGuardNanos {
    const fn zeroed() -> Self {
        Self {
            total: std::sync::atomic::AtomicU64::new(0),
            select: std::sync::atomic::AtomicU64::new(0),
            delete: std::sync::atomic::AtomicU64::new(0),
            invalidate: std::sync::atomic::AtomicU64::new(0),
            wal_append: std::sync::atomic::AtomicU64::new(0),
            checkpoint: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn cells(&self) -> [&std::sync::atomic::AtomicU64; 6] {
        [
            &self.total,
            &self.select,
            &self.delete,
            &self.invalidate,
            &self.wal_append,
            &self.checkpoint,
        ]
    }

    pub(crate) fn reset(&self) {
        for cell in self.cells() {
            cell.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// `(total, select, delete, invalidate, wal_append, checkpoint)` in nanoseconds.
    pub(crate) fn read(&self) -> (u64, u64, u64, u64, u64, u64) {
        let [total, select, delete, invalidate, wal_append, checkpoint] = self
            .cells()
            .map(|cell| cell.load(std::sync::atomic::Ordering::Relaxed));
        (total, select, delete, invalidate, wal_append, checkpoint)
    }

    /// The hold this round did not attribute to any phase above. Saturating, so an ordering
    /// surprise reads as zero rather than as an enormous number.
    pub(crate) fn unattributed(&self) -> u64 {
        let (total, select, delete, invalidate, wal_append, checkpoint) = self.read();
        total
            .saturating_sub(select)
            .saturating_sub(delete)
            .saturating_sub(invalidate)
            .saturating_sub(wal_append)
            .saturating_sub(checkpoint)
    }

    fn add_since(&self, cell: &std::sync::atomic::AtomicU64, since: std::time::Instant) {
        cell.fetch_add(
            since.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

pub(crate) static EXPIRY_GUARD_NANOS: ExpiryGuardNanos = ExpiryGuardNanos::zeroed();

/// The same predicate the seam reads, exposed so a test can show it is capable of saying `false`.
#[cfg(test)]
pub(crate) fn shard_write_guard_held_for_test() -> bool {
    super::shard_write_guard::held()
}

/// What an expiry round hands to its flush: a description of what the round REMOVED, or the
/// whole served index.
///
/// Two shapes rather than one because the whole-index write is the measurement arm's subject --
/// see `expiry_index_flush_whole`. Production only ever builds the delta.
enum ExpiryIndexCheckpoint {
    /// O(what changed): one index-log delta record naming the keys this round removed.
    Delta(Box<ExpiryIndexDelta>),
    /// O(shard): the entire served index, re-encoded and rewritten.
    Whole(Box<ShardState>),
}

#[cfg(test)]
thread_local! {
    static AFTER_EXPIRY_CAPTURE: std::cell::RefCell<Option<(
        std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>,
    )>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn pause_after_expiry_capture_for_test(
    arrived: std::sync::mpsc::Sender<()>, resume: std::sync::mpsc::Receiver<()>,
) {
    AFTER_EXPIRY_CAPTURE.with(|pause| assert!(pause.borrow_mut().replace((arrived, resume)).is_none()));
}

/// One expiry delta, admitted in WAL order before releasing the shard owner.
struct ExpiryIndexDelta {
    /// The block items the record carries. Always empty: the round's deletes leave no block for a
    /// covered key, and an empty list against a covered key is how the fold spells a removal.
    /// Kept as a field because it is what the record's wire shape has, and because a future
    /// checkpoint that DOES have blocks to name would fill it rather than grow a second path.
    items: Vec<crate::index_log::IndexItem>,
    /// One blob per covered key, carrying no map fields: the fold reads an absent field as a
    /// removal, so these are tombstones across every per-key map, `expires_at_ms` included.
    key_states: Vec<crate::index_log::KeyState>,
    /// The WAL sequence this checkpoint reflects -- anchored AFTER the round's tombstones, so
    /// folding the anchor and folding the deletions are the same act.
    applied_wal_sequence: Option<u64>,
}

pub(super) fn expiry_record_is_hot(shard: &ShardState, key: &str) -> bool {
    if shard.bucket_index.released_buckets.is_empty() {
        return record_exists_exact(shard, key);
    }
    let (start, end) = shard.routing_range();
    // Released buckets retain model locators, but related records have independent residency.
    let bucket = block_routing_bucket(key, start, end);
    !shard.bucket_index.released_buckets.contains(&bucket) && record_exists_exact(shard, key)
}

/// THE IN-MEMORY EXPIRE SCAN: a cursor over routing buckets, `limit` buckets a round.
///
/// Each round takes the next `limit` buckets after `after` in bucket order. A bucket that is not
/// in memory (released) is passed over and still counts toward `limit`. In every in-memory bucket,
/// every object is checked against its own deadline, and each one that is due is selected. When
/// the scan comes back EMPTY, because the cursor has reached the last bucket, the next cursor is
/// `None`, so the following round starts over from the first bucket. A round therefore costs
/// `limit` buckets whether or not anything is due, and a due key is found when the cursor reaches
/// its bucket.
///
/// Returns the due `(key, deadline)` pairs, the cursor for the next round, and how many buckets
/// this round scanned.
pub(super) fn in_memory_expiry_scan(
    shard: &ShardState,
    now: u64,
    limit: usize,
    after: Option<u32>,
) -> (Vec<(String, u64)>, Option<u32>, usize) {
    let mut next = None;
    let mut walked = 0;
    let mut selected = Vec::new();
    for (routing_bucket, bucket) in shard.bucket_index.bucket_map.range_after(after).take(limit) {
        next = Some(*routing_bucket);
        walked += 1;
        if !bucket.in_memory() {
            continue;
        }
        // Every timed object in the bucket, read from the bucket-grouped deadline view; an object
        // with no deadline is never due, exactly as a zero ttl is skipped.
        selected.extend(
            shard.expiry_by_bucket.due(*routing_bucket, now)
                .map(|(deadline, key)| (key.to_string(), deadline)),
        );
    }
    (selected, next, walked)
}

/// Due entries one shard-guard hold of the periodic expire takes at most.
///
/// The round still covers `max_hot_buckets_per_round` buckets; it does so in as many holds as it
/// needs, each taking at most this many due entries, so the longest a reader or writer waits on
/// the expire stage does not grow with the store.
pub(crate) const EXPIRE_DUE_ENTRIES_PER_HOLD: usize = 512;

/// [`in_memory_expiry_scan`], CAPPED: one hold's share of the in-memory cursor.
///
/// Walks buckets after `after`, up to `limit` of them, taking each in-memory bucket's due entries
/// until `entry_cap` are taken. A bucket's due entries are a PREFIX of its deadline order (the
/// view is ordered by deadline within a bucket), so the walk reads the prefix and stops at the
/// first deadline still in the future; it never reads the bucket's live tail.
///
/// When the cap is reached inside a bucket, that bucket is NOT counted as walked and the cursor is
/// left before it: the next hold reads the same bucket's prefix again, which by then starts at the
/// entries this hold did not take. Returns the selected entries, the cursor, the buckets walked to
/// completion, and the deadline entries read.
pub(super) fn in_memory_expiry_scan_capped(
    shard: &ShardState,
    now: u64,
    limit: usize,
    after: Option<u32>,
    entry_cap: usize,
) -> (Vec<(std::sync::Arc<str>, u64)>, Option<u32>, usize, usize) {
    let mut selected = Vec::new();
    let mut cursor = after;
    let mut walked = 0usize;
    let mut read = 0usize;
    let mut reached_end = true;
    for (routing_bucket, bucket) in shard.bucket_index.bucket_map.range_after(after).take(limit) {
        if bucket.in_memory() {
            let room = entry_cap.saturating_sub(selected.len());
            let mut due = shard.expiry_by_bucket.due(*routing_bucket, now);
            let mut taken = 0usize;
            let mut unfinished = false;
            for (deadline, key) in due.by_ref() {
                read += 1;
                if taken == room {
                    unfinished = true;
                    break;
                }
                selected.push((std::sync::Arc::clone(key), deadline));
                taken += 1;
            }
            if unfinished {
                reached_end = false;
                break;
            }
        }
        cursor = Some(*routing_bucket);
        walked += 1;
        if selected.len() >= entry_cap {
            reached_end = false;
            break;
        }
    }
    // An empty walk from the cursor is the end of the bucket map: start over, as the uncapped scan
    // does. A walk that stopped on the cap keeps its place.
    if walked == 0 && reached_end {
        return (selected, None, 0, read);
    }
    (selected, cursor, walked, read)
}

/// THE EARLIEST DEADLINE OF EVERY OBJECT IN `routing_bucket`, where an object with no deadline
/// counts as 0.
///
/// So the answer is 0 whenever the bucket holds any object that never expires -- fewer timed
/// keys than objects -- and otherwise the first deadline of the bucket's range in
/// `expiry_by_bucket`. A bucket with no objects and no deadlines answers 0 as well. The cold
/// scan loads a bucket only when this is non-zero and has passed.
#[cfg(test)]
pub(super) fn bucket_min_ttl(shard: &ShardState, routing_bucket: u32) -> u64 {
    let objects = shard.bucket_index.bucket_map.get(&routing_bucket)
        .map_or(0, |bucket| bucket.object_index.object_count());
    shard.expiry_by_bucket.covered_deadline(routing_bucket, objects, u64::MAX)
}

// Bound the guard even on a shard with no due entries. The outer round
// keeps its original bucket limits and cutoff across these holds.
const EXPIRE_BUCKETS_PER_HOLD: usize = 512;

struct ExpiryRound {
    more_hot: bool,
    owner: Option<super::shard_guard::ShardHandle>,
    now: u64,
    more_cold: bool,
    applied: usize,
}

struct ColdSelection {
    bucket: Option<u32>,
    after: Option<u32>,
    walked: usize,
    more: bool,
}

// Stop at one load. The bucket is charged once its captured due prefix is
// consumed. An empty walk resets the cursor on the following round.
fn cold_expiry_scan(shard: &ShardState, now: u64, limit: usize) -> ColdSelection {
    let after = cold_expiry_bucket_cursor(shard);
    let mut selection = ColdSelection { bucket: None, after, walked: 0, more: false };
    // A failed append retains the pre-hold cursor. Finish the already
    // loaded bucket before allowing another load to replace its retry.
    let start = match shard.expiry_by_bucket.loaded_for_expiry {
        Some(id) if shard.bucket_index.bucket_map.contains_key(&id) => id.checked_sub(1),
        _ => after,
    };
    let mut buckets = shard.bucket_index.bucket_map.range_after(start).take(limit);
    while let Some((id, bucket)) = buckets.next() {
        let eligible = if bucket.in_memory() {
            shard.expiry_by_bucket.loaded_for_expiry == Some(*id)
        } else {
            shard.expiry_by_bucket.covered_deadline(*id, bucket.object_index.object_count(), now) != 0
        };
        if eligible {
            selection.bucket = Some(*id);
            selection.more = buckets.next().is_some();
            return selection;
        }
        selection.after = Some(*id);
        selection.walked += 1;
        if selection.walked == EXPIRE_BUCKETS_PER_HOLD {
            selection.more = buckets.next().is_some();
            break;
        }
    }
    if selection.walked == 0 {
        selection.after = None;
    }
    selection
}

/// The cold expire cursor, stored in the cold slot of `expiry_scan_positions` the same way as
/// the hot one.
pub(super) fn cold_expiry_bucket_cursor(shard: &ShardState) -> Option<u32> {
    shard.expiry_scan_positions[1]
        .as_ref()
        .and_then(|(bucket, _)| u32::try_from(*bucket).ok())
}

/// The hot expire cursor, stored in the hot slot of `expiry_scan_positions`: the routing bucket
/// the last round stopped at, in the first element. The second element is unused by this scan.
pub(super) fn hot_expiry_bucket_cursor(shard: &ShardState) -> Option<u32> {
    shard.expiry_scan_positions[0]
        .as_ref()
        .and_then(|(bucket, _)| u32::try_from(*bucket).ok())
}

fn hot_expiry_bucket_position(cursor: Option<u32>) -> Option<(u64, Arc<str>)> {
    cursor.map(|bucket| (u64::from(bucket), Arc::from("")))
}

#[cfg(test)]
thread_local! {
    static RECLAIM_REPORT_LIVE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Buckets one shard-guard hold of the dead-slab confirmation visits.
pub(crate) const SLAB_CONFIRM_BUCKETS_PER_SLICE: usize = 200;

static SLAB_CONFIRM_DISAGREEMENTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static SLAB_CONFIRM_PASSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
thread_local! {
    /// Per thread, so a guard is not disturbed by tests running beside it.
    static WHOLE_LIVE_SLAB_WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Confirmation passes completed on this thread. Per thread for the same reason.
    static SLAB_CONFIRM_PASSES_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Confirmation passes completed on THIS thread. For the guards that tell a round that confirmed
/// candidates from one that confirmed nothing.
pub fn slab_confirm_passes_on_this_thread() -> u64 {
    SLAB_CONFIRM_PASSES_HERE.with(std::cell::Cell::get)
}

/// Candidate slabs the tally called dead that a bucket still referenced, since process start.
/// Each one made its round keep every candidate.
pub fn slab_confirm_disagreements() -> u64 {
    SLAB_CONFIRM_DISAGREEMENTS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Sliced confirmation passes completed, since process start.
pub fn slab_confirm_passes() -> u64 {
    SLAB_CONFIRM_PASSES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whole-shard live-slab walks made on THIS thread. For the guard that the purge and collection
/// paths no longer take one when the tally can be confirmed.
pub fn whole_live_slab_walks() -> u64 {
    WHOLE_LIVE_SLAB_WALKS.with(std::cell::Cell::get)
}


/// DESTROY BY THE KEPT COUNT: collection and the purge name a slab dead when the block store's kept
/// per-slab table counts no live block on it, with no bucket-slice confirmation.
///
/// ON BY DEFAULT. The live set a round acts on is the kept table's live slabs plus the slabs a
/// compaction has written but not published, read with no shard guard. The table is the exact sum
/// of the attached shard tallies (`SlabLiveStats`), so a slab it calls dead is one no tally counts;
/// the confirmation pass this replaces checked the same tallies against the bucket index after the
/// fact, and it still runs whenever the table is not ready (a shard not yet attached). Read once per
/// call from `TS_SLAB_DESTROY_BY_COUNTER`: unset, or any value but `0`/`false`/`off`, is on. Set per
/// thread by a test.
pub fn slab_destroy_by_counter() -> bool {
    #[cfg(test)]
    if let Some(on) = DESTROY_BY_COUNTER_OVERRIDE.with(std::cell::Cell::get) {
        return on;
    }
    std::env::var("TS_SLAB_DESTROY_BY_COUNTER")
        .map(|value| !matches!(value.trim(), "0" | "false" | "off"))
        .unwrap_or(true)
}

#[cfg(test)]
thread_local! {
    static DESTROY_BY_COUNTER_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Turn destroy-by-count on or off for THIS thread. `None` restores the environment's choice.
#[cfg(test)]
pub(crate) fn set_slab_destroy_by_counter_for_test(on: Option<bool>) {
    DESTROY_BY_COUNTER_OVERRIDE.with(|cell| cell.set(on));
}

/// Rounds whose live set came from the kept count alone, since process start.
static SLAB_DESTROY_BY_COUNTER_ROUNDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn slab_destroy_by_counter_rounds() -> u64 {
    SLAB_DESTROY_BY_COUNTER_ROUNDS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Buckets one ROUND of a resumable confirmation pass visits at most (a few slices).
pub(crate) const SLAB_CONFIRM_BUCKETS_PER_ROUND: usize = 500;

static SLAB_CONFIRM_PENDING_ROUNDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static ROUND_BUDGET_OVERRIDE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Make every resumable confirmation round on THIS thread visit at most `buckets` buckets, so a
/// test can spread a pass over many rounds on a small store. `None` restores the requested budget.
#[cfg(test)]
pub(crate) fn set_confirm_round_budget_for_test(buckets: Option<usize>) {
    ROUND_BUDGET_OVERRIDE.with(|cell| cell.set(buckets));
}

fn round_budget(requested: usize) -> usize {
    #[cfg(test)]
    if let Some(buckets) = ROUND_BUDGET_OVERRIDE.with(std::cell::Cell::get) {
        return buckets;
    }
    requested
}

/// Rounds that ended with their confirmation pass still in flight, since process start.
pub fn slab_confirm_pending_rounds() -> u64 {
    SLAB_CONFIRM_PENDING_ROUNDS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Who a resumable confirmation pass belongs to. Collection and purge confirm different candidate
/// sets (slabs on disk vs slabs in quarantine), so each keeps its own pass rather than restarting
/// the other's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ConfirmPurpose {
    /// The whole scan in this call, nothing kept between calls.
    OneShot,
    Collect,
    Purge,
}

/// A confirmation pass in flight across rounds.
#[derive(Debug)]
pub(crate) struct SlabConfirmPass {
    candidates: std::collections::BTreeSet<u64>,
    shard_ids: Vec<ShardId>,
    shard_index: usize,
    cursor: Option<u32>,
    found: SlabDeathConfirmation,
    rounds: u64,
}

/// What one round of a resumable pass produced.
#[derive(Debug)]
pub(crate) enum ConfirmStep {
    Pending,
    Done(SlabDeathConfirmation),
}

/// The live set a round may act on, and whether its confirmation is still in flight.
#[derive(Debug)]
pub(crate) struct ConfirmedLive {
    pub(crate) live: Vec<u64>,
    pub(crate) pending: bool,
}

/// What a sliced confirmation found.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SlabDeathConfirmation {
    /// Candidates no bucket referenced and the tally still called dead after the last slice.
    pub dead: std::collections::BTreeSet<u64>,
    /// Candidates a bucket still referenced: the tally had drifted.
    pub referenced: std::collections::BTreeSet<u64>,
    pub buckets_visited: u64,
    pub slices: u64,
    pub max_slice_buckets: u64,
}

impl TemporalEngine {
    /// Install a shard index received from elsewhere -- a snapshot, a checkpoint, a restore.
    ///
    /// TAKES THE ROUTING RANGE, AND IT IS NOT OPTIONAL. An index names buckets, and which bucket a
    /// key belongs to is `start + hash(key) % (end - start + 1)` -- so an index without its range is
    /// a set of bucket numbers with no way to know what produced them. Installing one and letting
    /// the load pick a range is how a store ends up with every block outside every per-bucket sweep,
    /// readable and invisible.
    ///
    /// The range therefore has to TRAVEL with the bytes, and this signature is what forces every
    /// sender to carry it: a caller that cannot say which range the index was built on is a caller
    /// whose payload is missing a field, and the compiler says so here rather than a load failing
    /// somewhere else later.
    ///
    /// Writes the stamp BEFORE the index, so a crash between the two leaves a stamp with no index --
    /// which reads as "no on-disk state", the harmless order. The reverse leaves an index with no
    /// stamp, which is refused.
    ///
    /// REFUSES A SHARD THAT STILL HOLDS REPLAY STATE, and changes nothing when it does. A load folds
    /// every bucket record in the log that is stamped above the base's anchor and starts its replay
    /// at the log's recorded frontier, so a base installed over a log that belongs to an earlier life
    /// of the shard is overlaid with that life's records and replays from the wrong place. The
    /// install permits only physical staging records; the check runs before the stamp or the base is
    /// written.
    pub fn install_index_bytes(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
        routing_range: crate::engine::routing_range_stamp::RoutingRangeStamp,
    ) -> Result<(), std::io::Error> {
        self.refuse_an_install_over_an_index_log(shard_id)?;
        self.write_installed_index_bytes(shard_id, bytes, routing_range)
    }

    /// The write half of an install, with no question about the index log. A caller that has
    /// already asked it before it wrote anything else (the log-tail install asks before it appends
    /// the tail) must not ask again here: the records it appended since are the log it would find.
    pub(crate) fn write_installed_index_bytes(
        &self,
        shard_id: ShardId,
        bytes: &[u8],
        routing_range: crate::engine::routing_range_stamp::RoutingRangeStamp,
    ) -> Result<(), std::io::Error> {
        self.checkpoint_publications.publish_current(shard_id, || {
            fs::create_dir_all(&self.index_dir)?;
            crate::engine::routing_range_stamp::write_routing_range_stamp(
                &self.index_dir,
                shard_id,
                routing_range,
            )?;
            atomic_write_bytes(&self.index_path(shard_id), bytes)
        })
    }

    /// Staging physical files may have used this same log before base installation.
    pub(crate) fn refuse_an_install_over_an_index_log(&self, shard_id: ShardId) -> Result<(), std::io::Error> {
        #[cfg(test)]
        if INSTALL_SKIPS_THE_INDEX_LOG_CHECK_FOR_PLANT.with(std::cell::Cell::get) {
            return Ok(());
        }
        let last_record = self.index_log_store.stats(shard_id).last_sequence;
        if last_record != 0 && !self.index_log_store.only_physical_staging(shard_id, last_record)
            .map_err(std::io::Error::other)? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!(
                    "shard {shard_id} still holds an index log (its last record is number {last_record}) in {logs}; \
                     a load folds every record of a leftover log over an installed base, so a log left by an \
                     earlier life of the shard would overwrite what is installed. Use a fresh destination with matching block and index roots",
                    logs = self.index_dir.join("indexlogs").display(),
                ),
            ));
        }
        Ok(())
    }

    pub fn storage_recovery_report(&self, shard_id: ShardId) -> StorageRecoveryReport {
        let mut report = self.storage_recovery_report_without_boundary(shard_id);
        report.boundary = self.storage_recovery_boundary_report(shard_id);
        report.slab_integrity =
            storage_slab_integrity_report(shard_id, &report, &report.boundary);
        report
    }

    /// The reclaim candidates, built once from the narrow view and once from the full report.
    ///
    /// Same selection function, two sources for the tally it reads. The narrow view leaves the
    /// read-dependent fields at zero, so this is the check that the planner never looked at
    /// them.
    #[cfg(test)]
    pub(crate) fn reclaim_candidates_two_ways_for_test(
        &self,
        shard_id: ShardId,
    ) -> (Vec<StorageReclaimCandidate>, Vec<StorageReclaimCandidate>) {
        let live = self
            .live_block_slab_ids(shard_id)
            .into_iter()
            .collect::<BTreeSet<_>>();
        let stale = self
            .block_store
            .slab_ids()
            .unwrap_or_default()
            .into_iter()
            .filter(|id| !live.contains(id))
            .collect::<BTreeSet<_>>();
        let narrow = storage_reclaim_candidates_from_slab_reports(
            &self.storage_reclaim_slab_reports(shard_id),
            &stale,
        );
        let full = storage_reclaim_candidates_from_slab_reports(
            &self.storage_recovery_report(shard_id).block_slab_live_reports,
            &stale,
        );
        (narrow, full)
    }

    /// Each dirty bucket's first undumped write sequence, for the test that pins it.
    #[cfg(test)]
    pub(crate) fn first_dirty_sequences_for_test(&self, shard_id: ShardId) -> Vec<(u32, u64)> {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return Vec::new();
            };
            let mut out = shard
                .bucket_index
                .bucket_map
                .iter()
                .map(|(routing_bucket, bucket)| (*routing_bucket, bucket.first_dirty_wal_sequence))
                .collect::<Vec<_>>();
            out.sort();
            out
        })
    }

    /// The per-slab live/stale tally the reclaim planner reads, without the whole-store scan.
    ///
    /// `storage_reclaim_candidates_from_slab_reports` consumes seven fields off each of these:
    /// the slab id, its physical bytes and block count, its live block refs and live physical
    /// bytes, and the two figures derived from those. Not one of them needs the block itself --
    /// a block's physical size is in the address that names it. The recovery report supplied
    /// them anyway, and supplied them by reading every live block off the block store to fill
    /// in `live_logical_bytes`, which the planner never reads.
    ///
    /// The fields that DO require the read -- `live_logical_bytes`, `readable_live_page_refs`,
    /// `unreadable_live_block_refs` -- are left at zero here, so this is not a drop-in for the
    /// report: it is the planner's view, and `the_reclaim_planner_sees_the_same_candidates`
    /// pins it to the answer the report produced.
    pub(super) fn storage_reclaim_slab_reports(
        &self,
        shard_id: ShardId,
    ) -> Vec<StorageRecoverySlabLiveReport> {
        // Counted by header walk, not `slab_reports()`. That function calls
        // `decode_block_record` on every record in every slab -- a CRC32C verify and a
        // decompress each -- which is a full integrity pass over the whole store, and the
        // selection below reads two fields out of it: the slab's size and its block count.
        // Measured at 32,000 records: 12.95 ms against 0.37 ms, 35x, with identical counts.
        //
        // `logical_bytes` is left at zero here for the same reason as the read-dependent
        // fields: `storage_reclaim_candidates_from_slab_reports` does not read it, and
        // `the_reclaim_planner_sees_the_same_candidates` is what holds that true.
        let block_slab_counts = self.block_store.slab_block_counts().unwrap_or_default();
        self.storage_reclaim_slab_reports_from_counts(shard_id, &block_slab_counts)
    }

    pub(super) fn storage_reclaim_candidates_for_execution(
        &self,
        shard_id: ShardId,
        fully_stale_slab_ids: &BTreeSet<u64>,
    ) -> Vec<StorageReclaimCandidate> {
        // SEALED SLABS ONLY. Execution never acts on a writer's slab (compaction filters it out
        // of its pick, and the collector protects it), and counting it was the one census read the
        // loop paid on every tick after a write. The detailed report still counts it.
        let counts = self.block_store.sealed_slab_block_counts();
        // A successful empty header census has no physical work to rank.
        // Logical-only rows have zero physical bytes and zero block count, so
        // none can produce a candidate. On error retain the existing fallback.
        if counts.as_ref().is_ok_and(Vec::is_empty) {
            return Vec::new();
        }
        let reports = self.storage_reclaim_slab_reports_from_counts(
            shard_id, &counts.unwrap_or_default(),
        );
        storage_reclaim_candidates_from_slab_reports(&reports, fully_stale_slab_ids)
    }

    fn storage_reclaim_slab_reports_from_counts(
        &self,
        shard_id: ShardId,
        block_slab_counts: &[(u64, u64, u64)],
    ) -> Vec<StorageRecoverySlabLiveReport> {
        self.shards.with_state(shard_id, |shard| {
            // THE MAINTAINED TALLY FIRST, AND THE WALK ONLY IF THERE ISN'T ONE.
            //
            // Everything below builds a per-slab live/stale view out of `live_page_refs` and
            // `live_physical_bytes`, and those two are exactly what the shard now keeps a running
            // total of. Taking them from the tally makes this round cost the number of SLABS; walking
            // for them costs the number of live BLOCKS, on a loop that ticks every thirty seconds per
            // shard for the life of the process.
            //
            // The fallback is not decoration. A shard whose tally has never been derived reports
            // `is_ready() == false`, and an empty tally is indistinguishable from a shard holding no
            // live blocks at all -- which would make every slab look like pure garbage. So an
            // underived tally costs the old cost rather than producing a confident wrong answer.
            //
            // `live_object_count` and `live_routing_bucket_count` are left at zero on the maintained
            // path, joining the read-dependent fields already documented above:
            // `storage_reclaim_candidates_from_slab_reports` reads neither, and
            // `the_reclaim_planner_sees_the_same_candidates` is what holds that true.
            let maintained = shard
                .filter(|shard| shard.bucket_index.block_slab_live.is_ready())
                .map(|shard| shard.bucket_index.block_slab_live.iter().collect::<Vec<_>>());
            // ENTRIES, NOT ADDRESSES, AND THAT IS NOT A NEW COST. `collect_live_block_addresses` is
            // `collect_live_block_entries(..).map(|entry| entry.address)`, so the entries were already
            // being materialized and thrown away; keeping them drops a second `Vec` rather than adding
            // work. What the key buys is `live_routing_bucket_count`, which the address alone can no
            // longer answer.
            let live_entries = match maintained {
                Some(_) => Vec::new(),
                None => shard
                    .map(collect_live_block_entries)
                    .unwrap_or_default(),
            };
            #[cfg(test)]
            RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.set(visits.get() + live_entries.len()));
            let mut reports = block_slab_counts
                .iter()
                .map(|(block_slab_id, physical_bytes, block_count)| {
                    (
                        *block_slab_id,
                        StorageRecoverySlabLiveReport {
                            block_slab_id: *block_slab_id,
                            physical_bytes: *physical_bytes,
                            block_count: *block_count,
                            ..StorageRecoverySlabLiveReport::default()
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>();
            if let Some(maintained) = maintained {
                for (block_slab_id, tally) in maintained {
                    let slab_report =
                        reports
                            .entry(block_slab_id)
                            .or_insert(StorageRecoverySlabLiveReport {
                                block_slab_id,
                                ..StorageRecoverySlabLiveReport::default()
                            });
                    slab_report.live_block_refs = tally.block_refs;
                    slab_report.live_physical_bytes = tally.bytes;
                }
            }
            let mut live_object_ids = BTreeMap::<u64, BTreeSet<u64>>::new();
            let mut live_routing_buckets = BTreeMap::<u64, BTreeSet<u32>>::new();
            for live_entry in &live_entries {
                let address = &live_entry.address;
                let slab_report = reports.entry(address.block_slab_id()).or_insert(
                    StorageRecoverySlabLiveReport {
                        block_slab_id: address.block_slab_id(),
                        ..StorageRecoverySlabLiveReport::default()
                    },
                );
                slab_report.live_block_refs = slab_report.live_block_refs.saturating_add(1);
                slab_report.live_physical_bytes = slab_report
                    .live_physical_bytes
                    .saturating_add(address.length());
                {
                    let objects = live_object_ids.entry(address.block_slab_id()).or_default();
                    objects.insert(expected_live_block_object_id(shard_id, live_entry));
                    slab_report.live_object_count = objects.len() as u64;
                }
                if let Some(routing_bucket) = live_entry.filed_bucket() {
                    let buckets = live_routing_buckets
                        .entry(address.block_slab_id())
                        .or_default();
                    buckets.insert(routing_bucket);
                    slab_report.live_routing_bucket_count = buckets.len() as u64;
                }
            }
            reports
                .into_values()
                .map(|mut report| {
                    report.stale_block_estimate =
                        report.block_count.saturating_sub(report.live_block_refs);
                    report.live_ref_density_basis_points = if report.block_count == 0 {
                        0
                    } else {
                        report.live_block_refs.saturating_mul(10_000) / report.block_count
                    };
                    report
                })
                .collect()
        })
    }

    /// The object-lifecycle view on its own, without the whole-store scan around it.
    ///
    /// The recovery report produces this field as a by-product of reading EVERY live block off
    /// disk, which is how it counts the readable ones. Two callers on the maintenance path want
    /// nothing else from that report, so they were paying a full-store read to get it -- on a
    /// loop that runs every thirty seconds, for the life of the process.
    ///
    /// Nothing here reads a block. Every count comes from the shard's own maps, the ownership
    /// validation and the slab reports, which is all the field was ever made of:
    ///
    /// | at 32,000 live blocks | the report | this |
    /// |---|---|---|
    /// | wall time | ~840 ms | ~45 ms |
    /// | blocks read from the block store | 32,000 | 0 |
    ///
    /// `object_lifecycle_snapshot_matches_the_recovery_report` holds the two to the same answer,
    /// so a change to either that separates them fails there rather than in a shipped round.
    /// The snapshot, and the live block count, for the tests that hold it to the report.
    #[cfg(test)]
    pub(crate) fn storage_object_lifecycle_snapshot_for_test(
        &self,
        shard_id: ShardId,
    ) -> StorageObjectLifecycleReport {
        self.storage_object_lifecycle_snapshot(shard_id)
    }

    #[cfg(test)]
    pub(crate) fn live_block_count_for_test(&self, shard_id: ShardId) -> usize {
        self.shards.with_state(shard_id, |shard| {
            shard
                .map(|shard| collect_live_block_addresses(shard).len())
                .unwrap_or_default()
        })
    }

    pub(super) fn storage_object_lifecycle_snapshot(
        &self,
        shard_id: ShardId,
    ) -> StorageObjectLifecycleReport {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return StorageObjectLifecycleReport::default();
            };
            // ONE walk, three consumers.
            //
            // This used to walk the shard THREE times over identical, immutable state: once inside
            // `validate_shard_block_ownership`, once inside `storage_object_lifecycle_report`, and once
            // in `collect_live_block_addresses`. Each call to `collect_live_block_entries` materializes
            // every live block in the shard into a fresh Vec, and measured at 4,000 objects this single
            // function accounted for 3.0x the shard -- the largest piece of `apply_storage_lifecycle`,
            // itself 12.0x (`what_each_plan_call_walks`).
            //
            // Hoisting is safe HERE in a way it is not across a maintenance round: the read lock is
            // held for all three, `&ShardState` is immutable throughout, and nothing between them can
            // change what a walk would find. Elsewhere in the round the stages genuinely mutate
            // between calls, which is why this is a hoist and not a cache.
            //
            let entries = collect_live_block_entries(shard);
            self.storage_object_lifecycle_snapshot_from_entries(shard_id, shard, &entries)
        })
    }

    /// The snapshot over a listing the caller already took under its own read of the shard, so the
    /// lifecycle apply can feed this and its report samples from one listing.
    pub(super) fn storage_object_lifecycle_snapshot_from_entries(
        &self,
        shard_id: ShardId,
        shard: &ShardState,
        entries: &[LiveBlockEntry],
    ) -> StorageObjectLifecycleReport {
        // Header walk, not a full decode of every record -- see `storage_reclaim_slab_reports`.
        // Only the per-slab block count is read below.
        let block_slab_counts = self.block_store.slab_block_counts().unwrap_or_default();

        let (start_routing_bucket, end_routing_bucket) = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        let ownership = validate_bucket_ownership_index_from_entries(
            shard_id,
            shard,
            entries,
            start_routing_bucket,
            end_routing_bucket,
        );

        // stale_object_ids is the per-slab shortfall of live refs against the slab's own block
        // count, summed. An address naming a slab the store has no report for contributes
        // nothing (the report path gives it block_count 0, so its shortfall saturates to 0).
        let mut live_block_refs_by_slab = BTreeMap::<u64, u64>::new();
        for entry in entries {
            *live_block_refs_by_slab
                .entry(entry.address.block_slab_id())
                .or_default() += 1;
        }

        let mut report = object_lifecycle_report_from_entry_slice(
            shard_id,
            shard,
            entries,
            &BTreeSet::new(),
            |_| 0,
        );
        report.owner_mismatch_block_refs = ownership.mismatches.len() as u64;
        report.missing_owner_block_refs = ownership.missing_owner_block_refs as u64;
        report.stale_object_ids = block_slab_counts
            .iter()
            .map(|(block_slab_id, _physical_bytes, block_count)| {
                block_count.saturating_sub(
                    live_block_refs_by_slab
                        .get(block_slab_id)
                        .copied()
                        .unwrap_or_default(),
                )
            })
            .sum();
        report
    }

    pub(super) fn storage_recovery_report_without_boundary(&self, shard_id: ShardId) -> StorageRecoveryReport {
        self.storage_recovery_report_without_boundary_sampled(shard_id, 0)
    }

    /// The same report, reading at most `readable_probe_limit` live blocks this call.
    ///
    /// The readability check is the only part of this report that reads a block, and it reads
    /// EVERY live one: measured at 32,000 records it is 575 ms and 32,000 reads, about a fifth
    /// of a maintenance round, growing with the store.
    ///
    /// The maintenance cycle wants this report for the two dump sequences and the two replay
    /// sequences -- none of which reads a block. It never consults
    /// `unreadable_page_refs` or `unreadable_page_bytes`, but it does CARRY them in the report it
    /// returns, so simply not filling them in would be a silent lie to whoever reads that report.
    /// Sampling is the honest version: corruption is still found, over rounds rather than all in
    /// one, and `readable_probe_limit` says how much of the store this particular call looked at.
    ///
    /// "Over rounds" needs the sample to MOVE, which is the part that was missing. A bounded
    /// call read `addresses[0 .. limit]` and began at the front again next round, so the blocks
    /// past the first window were never read by the periodic loop -- on a shard with more live
    /// blocks than the budget, corruption outside that prefix was undiscoverable, in any number
    /// of rounds, while the report kept saying the blocks it had read were fine. A bounded call
    /// now resumes at `recovery_probe_cursors` and wraps, so the rounds together cover the whole
    /// shard; `readable_probe_cursor` on the report says where this one started.
    ///
    /// 0 means no bound, matching every other round bound here. The diagnostic endpoint and the
    /// harnesses keep passing 0 and so keep scanning everything.
    pub(super) fn storage_recovery_report_without_boundary_sampled(
        &self,
        shard_id: ShardId,
        readable_probe_limit: usize,
    ) -> StorageRecoveryReport {
        // Durable served-index size. The base is materialized only at compaction, so a fresh
        // crash-recovered shard has no base file yet -- the durable served index is the base
        // folded with the index-log deltas, whose reconstructed size we report (via the
        // served-index funnel) so recovery diagnostics reflect real durable state.
        let base_index_bytes = self.base_index_bytes_on_disk(shard_id);
        let index_bytes = if base_index_bytes == 0 {
            self.load_served_index_bytes(shard_id)
                .map(|bytes| bytes.len() as u64)
                .unwrap_or_default()
        } else {
            base_index_bytes
        };
        // Counted, not collected. Both of these used to read their whole log into a vector
        // and take its length -- on the plan path of every maintenance round.
        let wal_records = self.wal_store.record_count(shard_id).unwrap_or_default();
        let index_log_records = self.index_log_store.record_count(shard_id).unwrap_or_default();
        let active_block_slab_ids = self.block_store.slab_ids().unwrap_or_default();
        let slab_descriptors = self.block_store.slab_descriptors();
        let slab_summary = self.block_store.slab_summary();
        let block_slab_reports = self.block_store.slab_reports().unwrap_or_default();
        self.shards.with_state(shard_id, |shard| {
            // ONE walk, three consumers, under the guard that is already held.
            //
            // This function walked the whole live-block set THREE times: here for the addresses it
            // probes, again inside `validate_shard_block_ownership`, again inside
            // `storage_object_lifecycle_report`. `a_round_walks_the_live_block_set_a_constant_number_of_times`
            // counts all three, and they were three of the whole-store passes one periodic
            // round makes.
            //
            // Safe for the same reason the hoist in `storage_object_lifecycle_snapshot` above is, and
            // NOT for the reason a round-scoped memo would need: the `shards` read guard taken on the
            // line above is held across all three, so `&ShardState` cannot change between them and a
            // second walk could only rebuild what the first one already holds. Nothing here is cached
            // past the guard, so there is no invalidation question to get wrong.
            //
            // The addresses vector is GONE rather than moved: the probe loop below reads
            // `entry.address` straight out of the entries it now has, so the second `Vec` this
            // function used to keep alive beside them is not allocated at all.
            // Called directly rather than through `.map`, so `#[track_caller]` attributes the walk
            // to this file and `live_block_scan_sites_snapshot` keeps naming a real site.
            let live_entries = match shard {
                Some(shard) => collect_live_block_entries(shard),
                None => Vec::new(),
            };
            let total_block_refs = live_entries.len();
            // WHERE this call reads, not just how much.
            //
            // A bounded call used to read `addresses[0 .. limit]` and nothing else, every round. The
            // budget made the cost constant; starting from the front every time made the COVERAGE
            // constant too, so a live block at an index past the budget was never read by the
            // periodic loop at all. The doc above promises corruption is "still found, over rounds
            // rather than all in one", and that promise needs the window to MOVE.
            //
            // So a bounded call resumes where the last one stopped and wraps at the end. Unbounded
            // calls (`readable_probe_limit == 0`) read everything, so they start at 0 and leave the
            // stored position untouched -- a diagnostic call must not shift the loop's window.
            //
            // The position is clamped rather than trusted: the live-block vector is rebuilt each
            // round and can shrink (compaction, eviction, expiry), and a stale index past its end
            // would otherwise skip the whole round.
            let probe_window_start = if readable_probe_limit > 0 && total_block_refs > 0 {
                self.recovery_probe_cursors
                    .read()
                    .expect("recovery probe cursor lock poisoned")
                    .get(&shard_id)
                    .copied()
                    .filter(|start| *start < total_block_refs)
                    .unwrap_or(0)
            } else {
                0
            };
            let probe_window_len = if readable_probe_limit == 0 {
                total_block_refs
            } else {
                readable_probe_limit.min(total_block_refs)
            };
            // Whether index `position` falls in the window `[start, start + len)` taken modulo the
            // live-block count. Written as a distance from the start so the wrap needs no second
            // range and no branch on whether the window crosses the end.
            let in_probe_window = |position: usize| -> bool {
                if probe_window_len == 0 {
                    return false;
                }
                if probe_window_len >= total_block_refs {
                    return true;
                }
                let distance = if position >= probe_window_start {
                    position - probe_window_start
                } else {
                    position + total_block_refs - probe_window_start
                };
                distance < probe_window_len
            };
            let mut readable_block_refs = 0usize;
            let mut probed_block_refs = 0usize;
            let mut unreadable_block_refs = Vec::new();
            let mut owner_mismatch_block_refs = Vec::new();
            let mut missing_owner_block_refs = 0usize;
            let mut object_lifecycle = StorageObjectLifecycleReport::default();
            let mut feature_block_layout = StorageFeatureBlockLayoutReport::default();
            let mut block_slab_live_reports = block_slab_reports
                .iter()
                .map(|report| {
                    (
                        report.block_slab_id,
                        StorageRecoverySlabLiveReport {
                            block_slab_id: report.block_slab_id,
                            physical_bytes: report.physical_bytes,
                            logical_bytes: report.logical_bytes,
                            block_count: report.block_count,
                            ..StorageRecoverySlabLiveReport::default()
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>();
            let mut live_object_ids = BTreeMap::<u64, BTreeSet<u64>>::new();
            let mut live_routing_buckets = BTreeMap::<u64, BTreeSet<u32>>::new();
            // Bucket entries can omit hash field names. Resolve them by the exact
            // live address under this guard, once per hash touched by the probe.
            let mut hash_fields = std::collections::HashMap::new();
            for (position, live_entry) in live_entries.iter().enumerate() {
                let address = &live_entry.address;
                let slab_report = block_slab_live_reports
                    .entry(address.block_slab_id())
                    .or_insert(StorageRecoverySlabLiveReport {
                        block_slab_id: address.block_slab_id(),
                        ..StorageRecoverySlabLiveReport::default()
                    });
                slab_report.live_block_refs = slab_report.live_block_refs.saturating_add(1);
                slab_report.live_physical_bytes = slab_report
                    .live_physical_bytes
                    .saturating_add(address.length());
                {
                    let objects = live_object_ids.entry(address.block_slab_id()).or_default();
                    objects.insert(expected_live_block_object_id(shard_id, live_entry));
                    slab_report.live_object_count = objects.len() as u64;
                }
                if let Some(routing_bucket) = live_entry.filed_bucket() {
                    let buckets = live_routing_buckets
                        .entry(address.block_slab_id())
                        .or_default();
                    buckets.insert(routing_bucket);
                    slab_report.live_routing_bucket_count = buckets.len() as u64;
                }
                // Outside this call's window it stops READING, and keeps everything above that does
                // not need a read -- the per-slab live tallies are what the reclaim planner and the
                // object-lifecycle report are built from, and they must stay complete whatever the
                // window is. Only the reads below are sampled.
                //
                // This used to test `probed_page_refs >= readable_probe_limit`, which is the same
                // budget but anchored at the front: it always admitted the first `limit` entries and
                // never any other. The window test admits `limit` entries too -- so the per-round
                // cost is unchanged -- but a different `limit` of them each round.
                if !in_probe_window(position) {
                    continue;
                }
                probed_block_refs += 1;
                // Counted against the shard-table guard. This probe DOES read under the read guard,
                // and unlike the warm-up it is bounded -- `readable_probe_limit` stops the reads
                // while the per-slab tallies above keep going. Routed through the counter so the
                // measurement covers both of the engine's maintenance block readers and a claim about
                // one of them is made against a total that includes the other.
                // WAL addresses carry a sequence in the offset and a reserved slab ID.
                // Verify the registered record directly, even when a cached value exists.
                let probe = if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                    shard_write_guard::note_block_read();
                    let element = live_entry.element_name.as_deref().or_else(|| {
                        if live_entry.kind != StoredModelKind::Hash {
                            return None;
                        }
                        let key = live_entry.object_key.as_ref();
                        let fields = shard?.bucket_index.hashes.get(key)?;
                        hash_fields.entry(key).or_insert_with(|| {
                            fields.entries()
                                .filter(|(_, entry)| crate::wal_record::is_wal_resident(entry.block_slab_id()))
                                .map(|(field, entry)| (live_block_key(entry), field.as_ref()))
                                .collect::<std::collections::HashMap<_, &str>>()
                        }).get(&live_block_key(address)).copied()
                    });
                    block_in_wal::read_block_at(
                        &self.block_store,
                        shard_id,
                        expected_live_block_object_id(shard_id, live_entry),
                        element,
                        address,
                    ).ok_or_else(|| "WAL-backed block is unavailable".to_owned())
                } else {
                    self.read_block_counted(address).map_err(|err| err.to_string())
                };
                match probe {
                    Ok(bytes) => {
                        readable_block_refs += 1;
                        slab_report.readable_live_block_refs =
                            slab_report.readable_live_block_refs.saturating_add(1);
                        slab_report.live_logical_bytes = slab_report
                            .live_logical_bytes
                            .saturating_add(bytes.len() as u64);
                    }
                    Err(err) => {
                        slab_report.unreadable_live_block_refs =
                            slab_report.unreadable_live_block_refs.saturating_add(1);
                        unreadable_block_refs.push(StorageRecoveryBlockError {
                            block_slab_id: address.block_slab_id(),
                            offset: address.offset(),
                            length: address.length(),
                            error: err.to_string(),
                        });
                    }
                }
            }
            // Derived BEFORE the report below consumes the entries. Same set, same order, same
            // answer as the address vector this used to be built from.
            let mut live_block_slab_ids = live_entries
                .iter()
                .map(|entry| entry.address.block_slab_id())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            live_block_slab_ids.sort_unstable();
            if let Some(shard) = shard {
                // `validate_shard_block_ownership` reads the routing range and then walks; the range
                // is read here and the walk it would have made is the one already in hand.
                let (start_routing_bucket, end_routing_bucket) = self
                    .infos
                    .read()
                    .expect("info lock poisoned")
                    .get(&shard_id)
                    .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
                    .unwrap_or((0, u32::MAX));
                let ownership = validate_bucket_ownership_index_from_entries(
                    shard_id,
                    shard,
                    &live_entries,
                    start_routing_bucket,
                    end_routing_bucket,
                );
                owner_mismatch_block_refs = ownership.mismatches;
                missing_owner_block_refs = ownership.missing_owner_block_refs;
                // The live entries come from the same bucket-index walk when the map
                // is populated. With an empty map they come directly from the model maps,
                // so the layout report still needs its own bucket-index fallback.
                let indexed_entries = (!shard.bucket_index.bucket_map.is_empty())
                    .then_some(live_entries.as_slice());
                feature_block_layout =
                    storage_feature_block_layout_report(&self.block_store, shard, indexed_entries);
                // `storage_object_lifecycle_report` is this call with an empty bucket selection and a
                // routing function it never reaches -- see `storage_object_lifecycle_report_for_buckets`.
                object_lifecycle = object_lifecycle_report_from_entries(
                    shard_id,
                    shard,
                    live_entries,
                    &BTreeSet::new(),
                    |_| 0,
                );
                object_lifecycle.owner_mismatch_block_refs = owner_mismatch_block_refs.len() as u64;
                object_lifecycle.missing_owner_block_refs = missing_owner_block_refs as u64;
            }
            let block_slab_live_reports = block_slab_live_reports
                .into_values()
                .map(|mut report| {
                    report.stale_block_estimate =
                        report.block_count.saturating_sub(report.live_block_refs);
                    report.live_ref_density_basis_points = if report.block_count == 0 {
                        0
                    } else {
                        report.live_block_refs.saturating_mul(10_000) / report.block_count
                    };
                    report
                })
                .collect::<Vec<_>>();
            object_lifecycle.stale_object_ids = block_slab_live_reports
                .iter()
                .map(|report| report.stale_block_estimate)
                .sum();

            // Hand the next round the position after this window, wrapping at the end.
            //
            // Advanced by the window LENGTH rather than by `probed_page_refs` so a round that found
            // fewer readable blocks than it looked at still moves on. Those are the same number today
            // -- every entry in the window is probed -- but tying the advance to a success count is
            // how a sampler gets stuck re-reading the region it is failing on.
            //
            // Only bounded callers write it, for the reason on the field itself: an unbounded call
            // has already read the whole shard, and moving the position would make the periodic
            // loop skip a window it had not covered.
            if readable_probe_limit > 0 && total_block_refs > 0 {
                let next = (probe_window_start + probe_window_len) % total_block_refs;
                self.recovery_probe_cursors
                    .write()
                    .expect("recovery probe cursor lock poisoned")
                    .insert(shard_id, next);
            }
            StorageRecoveryReport {
                shard_id,
                index_bytes,
                index_write_atomic: true,
                wal_records,
                index_log_records,
                active_block_slab_ids,
                live_block_slab_ids,
                slab_descriptors,
                slab_summary,
                block_slab_reports,
                block_slab_live_reports,
                total_block_refs,
                readable_block_refs,
                probed_block_refs,
                readable_probe_cursor: probe_window_start,
                unreadable_block_refs,
                owner_mismatch_block_refs,
                missing_owner_block_refs,
                object_lifecycle,
                // Against what was PROBED, not against every live block. With a sample budget the
                // two differ, and reading it as "every block is readable" when only some were tried
                // is exactly the false assurance this field exists to avoid.
                all_live_blocks_readable: probed_block_refs == readable_block_refs,
                boundary: StorageRecoveryBoundaryReport::default(),
                slab_integrity: StorageSlabIntegrityReport::default(),
                feature_block_layout,
            }
        })
    }

    /// Hand the block store the per-slab live tally this engine's shards maintain.
    ///
    /// ONE ENGINE, ONE BLOCK STORE, MANY SHARDS -- and two shards' blocks can land in the same
    /// slab, so the figure the store needs is the UNION. Returns how many shards contributed.
    ///
    /// Publishes only when EVERY loaded shard has a derived tally. A partial union would
    /// understate the live bytes of any slab a not-yet-derived shard points into, and while that
    /// direction cannot delete anything (the live slab id set gates deletion and is computed
    /// fresh), a figure that is wrong for a reason nobody can see is not worth publishing.
    ///
    /// Costs SLABS, not blocks -- which is the whole point of maintaining the tally.
    ///
    /// The maintenance paths call [`Self::refresh_block_slab_live_bytes`] instead, which skips
    /// this walk whenever the store's kept per-slab table is complete.
    pub fn publish_block_slab_live_bytes(&self) -> usize {
        #[cfg(test)]
        ALL_SHARD_PUBLISH_CALLS.with(|calls| calls.set(calls.get() + 1));
        let published = self.shards.with_all_states(|shards| {
            if shards.is_empty() {
                return Err(0);
            }
            let mut live: BTreeMap<u64, BlockStoreSlabLive> = BTreeMap::new();
            let mut ready_shards = 0_usize;
            for shard in shards.values() {
                if !shard.bucket_index.block_slab_live.is_ready() {
                    continue;
                }
                ready_shards = ready_shards.saturating_add(1);
                for (block_slab_id, tally) in shard.bucket_index.block_slab_live.iter() {
                    let entry = live.entry(block_slab_id).or_default();
                    entry.live_block_refs = entry.live_block_refs.saturating_add(tally.block_refs);
                    entry.live_bytes = entry.live_bytes.saturating_add(tally.bytes);
                }
            }
            if ready_shards != shards.len() {
                return Err(ready_shards);
            }
            Ok((live, ready_shards))
        });
        let (live, ready_shards) = match published {
            Ok(tallies) => tallies,
            Err(ready_shards) => return ready_shards,
        };
        self.block_store.publish_live_block_bytes(live);
        ready_shards
    }

    /// Make sure the block store can read per-slab live bytes. When every loaded shard's tally
    /// forwards to the store's kept table, there is nothing to do and no shard guard is taken.
    /// Otherwise -- a shard whose tally is not derived yet -- fall back to the all-shard publish.
    ///
    /// Returns whether the kept table was used.
    pub fn refresh_block_slab_live_bytes(&self) -> bool {
        if self.block_store.slab_live_stats().is_ready() {
            return true;
        }
        SLAB_LIVE_PUBLISH_FALLBACKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.publish_block_slab_live_bytes();
        false
    }

    /// Live block bytes summed over every loaded shard, and whether every shard's tally is
    /// derived. O(shards): one read of each shard's running total, no walk of any slab map.
    ///
    /// The sum is additive across shards even where two shards' blocks share a slab, because each
    /// shard's total is the sum of its own charges. `ready` is false when any shard has not
    /// derived its tally; a caller must then treat the figure as unknown, never as zero.
    pub fn block_slab_live_total(&self) -> (u64, bool) {
        self.shards.with_all_states(|shards| {
            let mut total = 0_u64;
            let mut ready = true;
            for shard in shards.values() {
                if !shard.bucket_index.block_slab_live.is_ready() {
                    ready = false;
                    continue;
                }
                total = total.saturating_add(shard.bucket_index.block_slab_live.total_live_bytes());
            }
            (total, ready)
        })
    }

    /// FORGET THE RECORDED STALE RANGES FOR SLABS THE COLLECTOR HAS TAKEN. The prune.
    ///
    /// THIS IS WHAT BOUNDS THE RECORD BY SOMETHING REAL. The per-slab range list is capped and its
    /// ranges merge, but a cap alone leaves the map holding detail for slabs that no longer exist --
    /// so a range leaves when the space it describes does.
    /// Called with the slabs a reclaim round removed outright or quarantined for destruction: their
    /// bytes have stopped being PENDING a discard -- the discard happened, or is scheduled and
    /// already counted as `reclaimable_physical_bytes` -- and leaving them would report the same
    /// garbage twice in two fields of one report.
    ///
    /// EVERY LOADED SHARD, not just the one being cycled, and for the same reason the reclaim stage
    /// retains across shards: slabs are shared through the engine's block store, so a slab the
    /// collector destroyed may carry ranges recorded by a shard other than the one whose round
    /// destroyed it. Pruning only the cycling shard would leave those behind permanently.
    ///
    /// Costs one map removal per (shard, slab) named. Returns how many range lists were dropped, so
    /// a caller can tell a prune that found something from one that found nothing. Each shard is
    /// pruned under its own guard, one shard at a time: no shard waits for another's prune.
    pub fn discard_recorded_stale_ranges(
        &self,
        block_slab_ids: impl IntoIterator<Item = u64>,
    ) -> usize {
        let block_slab_ids = block_slab_ids.into_iter().collect::<Vec<_>>();
        if block_slab_ids.is_empty() {
            return 0;
        }
        let mut dropped = 0_usize;
        for shard_id in self.shards.shard_ids() {
            dropped = dropped.saturating_add(self.shards.with_state_mut_capped(shard_id, "stale_slab_discard", |shard, visited| {
                let Some(shard) = shard else { return 0 };
                visited.add(block_slab_ids.len() as u64);
                let before = shard.bucket_index.block_slab_live.stale_slab_count();
                shard
                    .bucket_index
                    .block_slab_live
                    .discard_stale_slabs(block_slab_ids.iter().copied());
                before.saturating_sub(shard.bucket_index.block_slab_live.stale_slab_count())
            }));
        }
        dropped
    }

    /// The recorded stale summary as one shard holds it, for the reports and the measurements.
    ///
    /// `None` when the shard is absent. NOT gated on `is_ready`: that flag describes the LIVE half,
    /// which is derived from the index, and the retired half is appended to rather than derived --
    /// so it is exactly as true before the first seed as after it.
    pub(super) fn recorded_stale_summary(
        &self,
        shard_id: ShardId,
    ) -> Option<crate::engine::state::SlabStaleSummary> {
        self.shards.with_state(shard_id, |shard| {
            shard
                .map(|shard| shard.bucket_index.block_slab_live.stale_summary())
        })
    }

    /// Withhold this shard's maintained tally, so the next consumer takes its walk fallback.
    ///
    /// For the A arm of the measurement only. Nothing repairs it except a reconcile or a seed.
    #[cfg(test)]
    pub(crate) fn forget_block_slab_live_for_test(&self, shard_id: ShardId) {
        self.shards.with_state_mut(shard_id, |shard| {
            if let Some(shard) = shard {
                shard.bucket_index.block_slab_live.forget_for_test();
            }
        })
    }

    /// The per-slab live/stale tally the reclaim planner reads, exposed for the measurement.
    #[cfg(test)]
    pub(crate) fn storage_reclaim_slab_reports_for_test(
        &self,
        shard_id: ShardId,
    ) -> Vec<StorageRecoverySlabLiveReport> {
        self.storage_reclaim_slab_reports(shard_id)
    }

    /// Compare the maintained per-slab live tally against the walk, correct it, and report.
    ///
    /// The guard's entry point, and an operator's. Running it costs the walk it exists to
    /// replace, so nothing on the serving path calls it; the wholesale-rebuild paths seed instead.
    pub fn block_slab_live_drift_check(&self, shard_id: ShardId) -> BlockSlabLiveDriftReport {
        self.shards.with_state_mut(shard_id, |shard| {
            match shard {
                Some(shard) => crate::engine::storage_bucket_internals::reconcile_block_slab_live(shard),
                None => BlockSlabLiveDriftReport::default(),
            }
        })
    }

    /// The maintained tally as this shard holds it: `(block_slab_id, live block refs, live bytes)`.
    ///
    /// For the guards and the measurements. `None` when the shard is absent or its tally has
    /// never been derived -- the second is not the same as "no live pages" and must not read as
    /// it.
    pub fn block_slab_live_tallies(&self, shard_id: ShardId) -> Option<Vec<(u64, u64, u64)>> {
        self.shards.with_state(shard_id, |shard| {
            let shard = shard?;
            if !shard.bucket_index.block_slab_live.is_ready() {
                return None;
            }
            Some(
                shard
                    .bucket_index
                    .block_slab_live
                    .iter()
                    .map(|(block_slab_id, tally)| (block_slab_id, tally.block_refs, tally.bytes))
                    .collect(),
            )
        })
    }

    /// The slabs holding a live block according to the MAINTAINED tally, across every loaded shard
    /// plus the slabs a compaction has written but not yet published -- with no walk of any index.
    ///
    /// `None` unless every loaded shard's tally has been derived: an empty tally that was never
    /// derived looks the same as a shard holding nothing, and only the walk can tell them apart.
    ///
    /// NOT AN AUTHORITY FOR DESTROYING ANYTHING. The tally is held to the walk by a drift check
    /// that corrects it after the fact, so it can be wrong for a while. A caller may use it to
    /// decide that nothing is collectable, where a wrong answer costs a skipped round; it must
    /// not use it to decide that something is, which the walk has to confirm.
    pub(crate) fn live_block_slab_ids_from_tally(&self) -> Option<Vec<u64>> {
        Some(self.live_slab_tally_set()?.into_iter().collect())
    }

    fn live_slab_tally_set(&self) -> Option<BTreeSet<u64>> {
        // THE KEPT TABLE IS THE SAME UNION, read with no shard guard. It is ready exactly when every
        // loaded shard's tally is attached and derived, the condition the walk below checks shard
        // by shard, and it holds their sum.
        let kept = self.block_store.slab_live_stats();
        if kept.is_ready() {
            let mut ids = kept.referenced_slab_ids();
            for pinned in self.distinct_compaction_pins() {
                ids.extend(pinned.iter().copied());
            }
            return Some(ids);
        }
        self.shards.with_all_states(|shards| {
            let mut ids = std::collections::BTreeSet::new();
            for shard in shards.values() {
                if !shard.bucket_index.block_slab_live.is_ready() {
                    return None;
                }
                ids.extend(shard.bucket_index.block_slab_live.live_slab_ids());
            }
            for pinned in self.distinct_compaction_pins() {
                ids.extend(pinned.iter().copied());
            }
            Some(ids)
        })
    }

    /// Make one shard's tally forget a slab, for the guard that needs it wrong.
    #[cfg(test)]
    pub(crate) fn forget_tally_slab_for_test(&self, shard_id: ShardId, block_slab_id: u64) {
        self.shards.with_state_mut(shard_id, |shard| {
            if let Some(shard) = shard {
                shard
                    .bucket_index
                    .block_slab_live
                    .drop_slab_for_test(block_slab_id);
            }
        })
    }

    pub fn live_block_slab_ids(&self, shard_id: ShardId) -> Vec<u64> {
        self.shards.with_state(shard_id, |shard| {
            let mut ids = shard
                .map(collect_live_block_slab_ids)
                .unwrap_or_default();
            let pinned = self.unpublished_compaction_slabs
                .read().expect("unpublished compaction lock poisoned").get(&shard_id).cloned();
            if let Some(pinned) = pinned {
                ids.extend(pinned.iter().copied());
            }
            ids.into_iter().collect()
        })
    }

    /// Union of live block-slab ids across EVERY shard currently loaded into this engine.
    ///
    /// One engine owns a single `page_store` shared by all shards it hosts, and the current
    /// append cursor + slab counter are global, so two shards' blocks can land in the same slab.
    /// Any slab referenced by *any* loaded shard is live and must not be reclaimed. A single
    /// shard's live set is therefore an unsafe basis for GC: a slab live only in shard B looks
    /// stale to shard A's cycle and would be deleted, silently destroying B's committed blocks.
    /// Reclaim must be driven by this union so a slab referenced by any shard is retained.
    ///
    /// For a single loaded shard this equals `live_block_slab_ids(that_shard)`, so single-shard
    /// callers are unaffected.
    pub fn live_block_slab_ids_all_shards(&self) -> Vec<u64> {
        WHOLE_LIVE_SLAB_WALKS.with(|walks| walks.set(walks.get() + 1));
        self.shards.with_all_states(|shards| {
            let mut ids = shards
                .values()
                .flat_map(|shard| collect_live_block_slab_ids(shard))
                .collect::<std::collections::BTreeSet<_>>();
            for pinned in self.distinct_compaction_pins() {
                ids.extend(pinned.iter().copied());
            }
            ids.into_iter().collect()
        })
    }

    /// The slabs holding a live block, with the whole-shard walk replaced by a check of only the
    /// slabs the tally calls dead.
    ///
    /// `candidates_of` receives the tally's live set and names the slabs the caller would act on
    /// if they were dead (collect, or purge from quarantine). Each candidate is then looked for in
    /// every bucket of every loaded shard, a slice of [`SLAB_CONFIRM_BUCKETS_PER_SLICE`] buckets
    /// per shard-guard hold, so no hold is longer than one slice whatever the size of the store.
    ///
    /// THE TALLY SELECTS, THE BUCKET INDEX CONFIRMS, AND NOTHING IS NAMED DEAD ON THE TALLY ALONE.
    /// A candidate any bucket still references is a tally that drifted: the round then names NO
    /// candidate dead (every one stays live, so a quarantined one is restored rather than
    /// destroyed) and the disagreement is counted in [`slab_confirm_disagreements`].
    ///
    /// `None` means "use the whole walk": a tally not yet derived, a shard whose bucket index is
    /// empty or has released buckets (their blocks are only in the model maps), or a shard that
    /// was loaded or unloaded while the slices ran.
    pub(crate) fn live_block_slab_ids_confirming_candidates(
        &self,
        candidates_of: impl FnOnce(&std::collections::BTreeSet<u64>) -> std::collections::BTreeSet<u64>,
    ) -> Option<Vec<u64>> {
        self.live_block_slab_ids_confirming_within(ConfirmPurpose::OneShot, usize::MAX, candidates_of)
            .map(|confirmed| confirmed.live)
    }

    /// As [`Self::live_block_slab_ids_confirming_candidates`], with the bucket scan spread over
    /// rounds: this call visits at most `buckets_per_round` buckets (still in holds of at most
    /// [`SLAB_CONFIRM_BUCKETS_PER_SLICE`]) and the next call for the same `purpose` resumes where it
    /// stopped. A round whose pass has not visited every bucket yet names NO candidate dead and says
    /// so in `pending`; the caller decides what that means for it (collection keeps the candidates,
    /// the purge skips its round rather than restore them).
    ///
    /// A pass confirms the candidate set it started with. A slab that became a candidate while the
    /// pass ran was not looked for in the buckets already visited, so it is not named dead by this
    /// pass and waits for the next one; a candidate that stopped being one is simply not acted on.
    pub(crate) fn live_block_slab_ids_confirming_within(
        &self,
        purpose: ConfirmPurpose,
        buckets_per_round: usize,
        candidates_of: impl FnOnce(&std::collections::BTreeSet<u64>) -> std::collections::BTreeSet<u64>,
    ) -> Option<ConfirmedLive> {
        if slab_destroy_by_counter() && self.block_store.slab_live_stats().is_ready() {
            // The kept count alone: no candidate set, no bucket slice, no shard guard.
            let live = self.live_block_slab_ids_from_tally()?;
            SLAB_DESTROY_BY_COUNTER_ROUNDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Some(ConfirmedLive { live, pending: false });
        }
        let live = self.live_slab_tally_set()?;
        let candidates = candidates_of(&live);
        if candidates.is_empty() {
            return Some(ConfirmedLive { live: live.into_iter().collect(), pending: false });
        }
        let buckets_per_round = round_budget(buckets_per_round);
        let step = if purpose == ConfirmPurpose::OneShot {
            ConfirmStep::Done(
                self.confirm_dead_slabs_in_bucket_slices(&candidates, SLAB_CONFIRM_BUCKETS_PER_SLICE)?,
            )
        } else {
            self.advance_slab_confirmation(purpose, &candidates, buckets_per_round)?
        };
        match &step {
            ConfirmStep::Pending => {
                SLAB_CONFIRM_PENDING_ROUNDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            ConfirmStep::Done(confirmation) if !confirmation.referenced.is_empty() => {
                SLAB_CONFIRM_DISAGREEMENTS.fetch_add(
                    confirmation.referenced.len() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            ConfirmStep::Done(_) => {}
        }
        Some(Self::confirmed_slab_union(&live, &candidates, step))
    }

    fn confirmed_slab_union(
        live: &BTreeSet<u64>, candidates: &BTreeSet<u64>, step: ConfirmStep,
    ) -> ConfirmedLive {
        // A completed pass can describe an earlier candidate set. Exclude
        // only confirmed deaths still proposed and never override live IDs.
        let pending = matches!(&step, ConfirmStep::Pending);
        let ids = match step {
            ConfirmStep::Done(result) if result.referenced.is_empty() => {
                let mut retained = live.iter().copied().peekable();
                let mut ids = Vec::with_capacity(live.len());
                for &id in candidates.difference(&result.dead) {
                    while retained.peek().is_some_and(|&next| next < id) {
                        ids.push(retained.next().unwrap());
                    }
                    if retained.peek() != Some(&id) {
                        ids.push(id);
                    }
                }
                ids.extend(retained);
                ids
            }
            _ => live.union(candidates).copied().collect(),
        };
        ConfirmedLive { live: ids, pending }
    }

    /// One round of the `purpose`'s resumable confirmation pass, starting one if none is in flight.
    /// `None` voids the pass (the caller falls back to the whole walk).
    pub(crate) fn advance_slab_confirmation(
        &self,
        purpose: ConfirmPurpose,
        candidates: &std::collections::BTreeSet<u64>,
        buckets_per_round: usize,
    ) -> Option<ConfirmStep> {
        let mut passes = self.slab_confirm_passes.lock().expect("slab confirm pass lock poisoned");
        if !passes.contains_key(&purpose) {
            passes.insert(purpose, self.start_slab_confirm_pass(candidates.clone()));
        }
        let pass = passes.get_mut(&purpose).expect("pass just inserted");
        pass.rounds += 1;
        let finished = match self.run_slab_confirm_pass(pass, buckets_per_round, SLAB_CONFIRM_BUCKETS_PER_SLICE) {
            Some(finished) => finished,
            None => {
                passes.remove(&purpose);
                return None;
            }
        };
        if !finished {
            return Some(ConfirmStep::Pending);
        }
        let pass = passes.remove(&purpose).expect("pass present");
        drop(passes);
        self.finish_slab_confirm_pass(pass).map(ConfirmStep::Done)
    }

    /// Rounds and buckets the `purpose`'s in-flight pass has spent so far. For the guards.
    #[cfg(test)]
    pub(crate) fn slab_confirm_pass_progress(&self, purpose: ConfirmPurpose) -> Option<(u64, u64)> {
        self.slab_confirm_passes
            .lock()
            .expect("slab confirm pass lock poisoned")
            .get(&purpose)
            .map(|pass| (pass.rounds, pass.found.buckets_visited))
    }

    /// Which of `candidates` no bucket of any loaded shard references, looked for in slices of
    /// `buckets_per_slice` buckets, one shard-guard hold per slice, all in this one call. See
    /// [`Self::live_block_slab_ids_confirming_candidates`] for when it answers `None`.
    ///
    /// A REFERENCE ADDED WHILE THE SLICES RUN CANNOT BE MISSED. New writes and compaction land in
    /// slabs that are active or unpublished, which are never candidates. A load seeds the shard's
    /// tally from its index, and the tally is read again after the last slice: a candidate it then
    /// names live is not dead. A shard loaded or unloaded during the pass voids the pass.
    pub(crate) fn confirm_dead_slabs_in_bucket_slices(
        &self,
        candidates: &std::collections::BTreeSet<u64>,
        buckets_per_slice: usize,
    ) -> Option<SlabDeathConfirmation> {
        let mut pass = self.start_slab_confirm_pass(candidates.clone());
        let finished = self.run_slab_confirm_pass(&mut pass, usize::MAX, buckets_per_slice)?;
        debug_assert!(finished, "an unbounded round must finish its pass");
        self.finish_slab_confirm_pass(pass)
    }

    fn start_slab_confirm_pass(&self, candidates: std::collections::BTreeSet<u64>) -> SlabConfirmPass {
        SlabConfirmPass {
            candidates,
            // The loaded shards, read from the registry: no shard's guard is taken.
            shard_ids: self.shards.shard_ids(),
            shard_index: 0,
            cursor: None,
            found: SlabDeathConfirmation::default(),
            rounds: 0,
        }
    }

    fn record_candidate_slabs(
        candidates: &BTreeSet<u64>, referenced: &mut BTreeSet<u64>,
        ids: impl Iterator<Item = u64>,
    ) {
        if referenced.len() == candidates.len() {
            return;
        }
        let mut previous = None;
        for id in ids {
            if previous == Some(id) {
                continue;
            }
            previous = Some(id);
            if candidates.contains(&id) {
                referenced.insert(id);
                if referenced.len() == candidates.len() {
                    break;
                }
            }
        }
    }

    /// Visit at most `bucket_budget` more buckets of `pass`, in holds of at most
    /// `buckets_per_slice`. `Some(true)` once every bucket of every shard has been visited,
    /// `Some(false)` when the budget ran out first, `None` when the pass must be abandoned.
    fn run_slab_confirm_pass(
        &self,
        pass: &mut SlabConfirmPass,
        bucket_budget: usize,
        buckets_per_slice: usize,
    ) -> Option<bool> {
        let buckets_per_slice = buckets_per_slice.max(1);
        let mut left = bucket_budget;
        while pass.shard_index < pass.shard_ids.len() {
            if left == 0 {
                return Some(false);
            }
            let take = buckets_per_slice.min(left);
            let shard_id = pass.shard_ids[pass.shard_index];
            let cursor = pass.cursor;
            let candidates = &pass.candidates;
            let referenced = &mut pass.found.referenced;
            let (last, buckets) = self.shards.with_state(shard_id, |shard| {
                let shard = shard?;
                let index = &shard.bucket_index;
                if !index.block_slab_live.is_ready()
                    || index.bucket_map.is_empty()
                    || !index.released_buckets.is_empty()
                {
                    return None;
                }
                let mut last = None;
                let mut buckets = 0u64;
                for (routing_bucket, bucket) in index.bucket_map.range_after(cursor).take(take) {
                    buckets += 1;
                    last = Some(*routing_bucket);
                    // Keep counting bucket visits and validating each shard even
                    // after every candidate has a witness.
                    if referenced.len() < candidates.len() {
                        let blocks = bucket.block_index.iter()
                            .map(|(_, block)| block.address.block_slab_id());
                        let tombstones = bucket.tombstone_elements.iter().map(|row| row.block.0);
                        Self::record_candidate_slabs(candidates, referenced, blocks.chain(tombstones));
                    }
                }
                Some((last, buckets))
            })?;
            pass.found.slices += 1;
            pass.found.buckets_visited += buckets;
            pass.found.max_slice_buckets = pass.found.max_slice_buckets.max(buckets);
            left = left.saturating_sub(buckets as usize);
            if (buckets as usize) < take {
                pass.shard_index += 1;
                pass.cursor = None;
            } else {
                pass.cursor = last;
            }
        }
        Some(true)
    }

    /// The re-read that ends a pass. A shard set that moved voids it; a candidate the tally now names
    /// live, or that a compaction has since pinned, is not dead.
    fn finish_slab_confirm_pass(&self, pass: SlabConfirmPass) -> Option<SlabDeathConfirmation> {
        let SlabConfirmPass { candidates, shard_ids, mut found, .. } = pass;
        let mut dead = candidates;
        dead.retain(|id| !found.referenced.contains(id));
        self.shards.with_all_states(|shards| {
            if !shards.keys().copied().eq(shard_ids.iter().copied()) {
                return None;
            }
            for shard in shards.values() {
                if dead.is_empty() {
                    break;
                }
                shard.bucket_index.block_slab_live.exclude_live_slabs(&mut dead);
            }
            Some(())
        })?;
        // Capture all pins at one instant after the tally check. Read the
        // immutable sets outside the lock, including pins from other shards.
        if !dead.is_empty() {
            for pinned in self.distinct_compaction_pins() {
                if dead.is_empty() {
                    break;
                }
                Self::exclude_compaction_pins(&mut dead, &pinned);
            }
        }
        found.dead = dead;
        SLAB_CONFIRM_PASSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        SLAB_CONFIRM_PASSES_HERE.with(|passes| passes.set(passes.get() + 1));
        Some(found)
    }

    /// [`Self::live_block_slab_ids_all_shards`] read off the maintained per-slab tally instead of
    /// walking every live block, or `None` when any loaded shard's tally has not been derived yet.
    ///
    /// The tally counts what the bucket index holds; the walk reads the serving maps plus retained
    /// removal rows. These representations have not been shown equal on every model, so it is only for a caller that
    /// cannot destroy on the strength of it: a purge whose quarantine is too young to age out can only
    /// restore, and a name this set misses delays a restore rather than losing a slab.
    pub(crate) fn live_block_slab_ids_all_shards_from_tally(&self) -> Option<Vec<u64>> {
        self.shards.with_all_states(|shards| {
            let mut ids = std::collections::BTreeSet::new();
            for shard in shards.values() {
                let tally = &shard.bucket_index.block_slab_live;
                if !tally.is_ready() {
                    return None;
                }
                ids.extend(tally.iter().map(|(block_slab_id, _)| block_slab_id));
            }
            for pinned in self.distinct_compaction_pins() {
                ids.extend(pinned.iter().copied());
            }
            Some(ids.into_iter().collect())
        })
    }

/// How far a round may walk to fill its window.
///
/// The window is the useful work; the budget stops a long run of keys in the other category from
/// turning a bounded round back into a walk of everything. Zero limits mean no limit, and then
/// there is nothing to bound.
fn expiry_scan_budget(limit: usize) -> usize {
    if limit == 0 {
        return 0;
    }
    limit.saturating_mul(8).max(64)
}

    pub fn sweep_expired_records(
        &self,
        shard_id: ShardId,
    ) -> Result<ShardExpirySweepReport, Status> {
        self.sweep_expired_records_with_request(ShardExpirySweepRequest {
            shard_id,
            load_cold_buckets: true,
            ..ShardExpirySweepRequest::default()
        })
    }

    pub fn sweep_expired_records_with_request(
        &self,
        request: ShardExpirySweepRequest,
    ) -> Result<ShardExpirySweepReport, Status> {
        let shard_id = request.shard_id;
        let outcome = self.sweep_expired_records_with_budget_mode(request, None);
        self.wal_store.request_background_flush(shard_id);
        outcome
    }

    /// Maintenance budgets disable a residency class at zero; explicit sweeps remain unbounded.
    pub(crate) fn sweep_expired_records_for_maintenance(
        &self,
        request: ShardExpirySweepRequest,
    ) -> Result<ShardExpirySweepReport, Status> {
        self.sweep_expired_records_counted(request).1
    }

    #[cfg(test)]
    pub(crate) fn fail_expiry_append_after_for_test(frames: Option<usize>) {
        super::maintenance_log::FAIL_APPEND_AFTER.with(|slot| slot.set(frames));
    }

    pub(crate) fn sweep_expired_records_counted(
        &self,
        request: ShardExpirySweepRequest,
    ) -> (usize, Result<ShardExpirySweepReport, Status>) {
        let shard_id = request.shard_id;
        let mut round = ExpiryRound {
            owner: self.shards.handle(shard_id), now: now_ms(), more_hot: false, more_cold: false, applied: 0,
        };
        let outcome = self.sweep_expired_records_in_capped_holds(request, &mut round);
        // EVERY ROUND ENDS WITH A COMMIT OF ITS LOG, and the commit does not wait. The round's
        // deletions are appended unsynced (`MaintenanceDeletion`, `sync = false`), so without this
        // they would become durable only at some later barrier. Done on every round, whether it
        // removed anything, failed, or had both limits at zero, so a quiet shard's tail is synced too.
        self.wal_store.request_background_flush(shard_id);
        (round.applied, outcome)
    }

    /// ONE MAINTENANCE ROUND, IN AS MANY CAPPED HOLDS AS IT NEEDS.
    ///
    /// The round covers `max_hot_buckets_per_round` buckets of the in-memory cursor and
    /// `max_cold_buckets_per_round` of the cold one, as before. Each in-memory hold takes at most
    /// `EXPIRE_DUE_ENTRIES_PER_HOLD` due entries, so a round over buckets with many due keys takes
    /// several holds. Cold holds follow with the same entry cap and at most
    /// one reload each. Each hold appends its own deletion record.
    ///
    /// Another in-memory hold is taken only when the last one stopped on its cap. A hold that
    /// walked fewer buckets without reaching the cap reached the end of the bucket map, and the
    /// round ends there: the next round finds the scan empty and starts over, as before.
    fn sweep_expired_records_in_capped_holds(
        &self,
        request: ShardExpirySweepRequest,
        round: &mut ExpiryRound,
    ) -> Result<ShardExpirySweepReport, Status> {
        let hot_limit = request.max_hot_buckets_per_round;
        let cold_limit = request.max_cold_buckets_per_round;
        if hot_limit == 0 && cold_limit == 0 {
            return self.sweep_expired_records_with_budget_mode(request, Some(&mut *round));
        }
        let mut total = ShardExpirySweepReport {
            shard_id: request.shard_id,
            round_limit: hot_limit.saturating_add(cold_limit),
            load_on_expire_only_when_needed: true,
            ..ShardExpirySweepReport::default()
        };
        let mut hot_left = hot_limit;
        while hot_left > 0 {
            let slice = self.sweep_expired_records_with_budget_mode(
                ShardExpirySweepRequest {
                    max_hot_buckets_per_round: hot_left,
                    max_cold_buckets_per_round: 0,
                    ..request.clone()
                },
                Some(&mut *round),
            )?;
            hot_left = hot_left.saturating_sub(slice.hot_buckets_scanned);
            total.expired_records_removed =
                total.expired_records_removed.saturating_add(slice.expired_records_removed);
            total.hot_buckets_scanned = total.hot_buckets_scanned.saturating_add(slice.hot_buckets_scanned);
            total.scanned_records = total.scanned_records.saturating_add(slice.scanned_records);
            total.skipped_records = total.skipped_records.saturating_add(slice.skipped_records);
            if !round.more_hot {
                break;
            }
        }
        let mut cold_left = cold_limit;
        while cold_left > 0 {
            round.more_cold = false;
            let cold = self.sweep_expired_records_with_budget_mode(
                ShardExpirySweepRequest {
                    max_hot_buckets_per_round: 0, max_cold_buckets_per_round: cold_left, ..request.clone()
                },
                Some(&mut *round),
            )?;
            cold_left = cold_left.saturating_sub(cold.cold_buckets_scanned);
            total.expired_records_removed =
                total.expired_records_removed.saturating_add(cold.expired_records_removed);
            total.cold_buckets_scanned += cold.cold_buckets_scanned;
            total.scanned_records = total.scanned_records.saturating_add(cold.scanned_records);
            total.skipped_records = total.skipped_records.saturating_add(cold.skipped_records);
            total.loaded_for_expire += cold.loaded_for_expire;
            if !round.more_cold {
                break;
            }
        }
        Ok(total)
    }

    #[cfg(test)]
    fn sweep_expired_records_in_capped_holds_at(
        &self,
        request: ShardExpirySweepRequest,
        round_now: u64,
    ) -> Result<ShardExpirySweepReport, Status> {
        let mut round = ExpiryRound {
            owner: self.shards.handle(request.shard_id), now: round_now, more_hot: false, more_cold: false, applied: 0,
        };
        self.sweep_expired_records_in_capped_holds(request, &mut round)
    }

    fn sweep_expired_records_with_budget_mode(
        &self,
        request: ShardExpirySweepRequest,
        round: Option<&mut ExpiryRound>,
    ) -> Result<ShardExpirySweepReport, Status> {
        let shard_id = request.shard_id;
        let outcome = self.sweep_expired_records_with_request_uncounted(request, round);
        if let Err(status) = &outcome {
            // The runtime drops this error and moves to the next shard, so without a count a
            // sweep that fails every tick is indistinguishable from one with nothing due.
            self.expiry_sweep_failures
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(
                shard_id,
                error = %status.message,
                "expiry sweep failed",
            );
        }
        outcome
    }

    fn sweep_expired_records_with_request_uncounted(
        &self,
        request: ShardExpirySweepRequest,
        mut round: Option<&mut ExpiryRound>,
    ) -> Result<ShardExpirySweepReport, Status> {
        let zero_disables = round.is_some();
        if zero_disables && request.max_hot_buckets_per_round == 0
            && request.max_cold_buckets_per_round == 0
        {
            if self.shards.handle(request.shard_id).is_none() {
                return Err(Status::error("shard_not_loaded", "shard is not loaded"));
            }
            return Ok(ShardExpirySweepReport {
                shard_id: request.shard_id,
                load_on_expire_only_when_needed: true,
                ..ShardExpirySweepReport::default()
            });
        }
        let (report, pending_index_flush) = self.shards.with_state_mut_capped(request.shard_id, "expire_sweep", |shard, visited| {
            // Started AFTER the guard is acquired, so this is the HOLD and not the wait for it.
            let guard_held = std::time::Instant::now();
            let Some(shard) = shard else {
                return Err(Status::error("shard_not_loaded", "shard is not loaded"));
            };
            let now = if let Some(round) = round.as_deref() {
                if !self.shards.handle(request.shard_id).zip(round.owner.as_ref())
                    .is_some_and(|(current, owner)| current.same_incarnation(owner))
                {
                    return Err(Status::error("shard_not_loaded", "expiry owner changed"));
                }
                round.now
            } else {
                now_ms()
            };
            #[cfg(test)]
            expiry_round_clock_tests::observe_cutoff(now);
            let hot_limit = request.max_hot_buckets_per_round;
            let cold_limit = request.max_cold_buckets_per_round;
            let scan_budget = Self::expiry_scan_budget(hot_limit.max(cold_limit));
            let phase = std::time::Instant::now();
            crate::engine::ensure_expiry_order(shard);
            // THE EXPLICIT SWEEP reads every due key, split by residency class.
            let explicit = |limit, hot| {
                let keep = |key: &str| expiry_record_is_hot(shard, key) == hot;
                crate::engine::due_window(shard, now, limit, scan_budget, keep)
            };
            // THE PERIODIC EXPIRER, on the maintenance path, is two bucket cursors.
            //   * IN MEMORY: `hot_limit` buckets a round; every object in each in-memory bucket is
            //     checked against its own deadline (`in_memory_expiry_scan`).
            //   * COLD: `cold_limit` buckets a round; a released bucket whose earliest deadline has
            //     passed (`bucket_min_ttl`) is LOADED, and then every due object in it expires
            //     (`cold_expiry_scan`). A bucket holding any object with no deadline has an
            //     earliest deadline of 0 and is not loaded.
            // On the maintenance path this hold takes at most `EXPIRE_DUE_ENTRIES_PER_HOLD` due
            // entries; `sweep_expired_records_for_maintenance` takes further holds until the round's
            // buckets are walked.
            let (hot_selected, next_hot_bucket, hot_buckets_walked) = if zero_disables {
                if hot_limit == 0 {
                    (Vec::new(), hot_expiry_bucket_cursor(shard), 0)
                } else {
                    let (selected, next, walked, read) = in_memory_expiry_scan_capped(
                        shard, now, hot_limit.min(EXPIRE_BUCKETS_PER_HOLD),
                        hot_expiry_bucket_cursor(shard), EXPIRE_DUE_ENTRIES_PER_HOLD,
                    );
                    // Do not consume the empty wrap round when a slice
                    // ends exactly at the final bucket.
                    round.as_deref_mut().expect("maintenance hold").more_hot =
                        walked < hot_limit
                        && (walked == EXPIRE_BUCKETS_PER_HOLD || selected.len() == EXPIRE_DUE_ENTRIES_PER_HOLD)
                        && shard.bucket_index.bucket_map.range_after(next).next().is_some();
                    // The hold diagnostic counts deadline entries, including
                    // the lookahead. Bucket visits are reported separately.
                    visited.add(read as u64);
                    (selected, next, walked)
                }
            } else {
                let selected = explicit(hot_limit, true);
                visited.add(selected.len() as u64);
                let walked = selected.len();
                (selected, None, walked)
            };
            let mut loaded_for_expire = 0usize;
            let mut partial_cold = false;
            let (mut cold_selected, next_cold_bucket, cold_buckets_walked) = if zero_disables {
                if cold_limit == 0 || !request.load_cold_buckets {
                    (Vec::new(), cold_expiry_bucket_cursor(shard), 0)
                } else {
                    let mut selection = cold_expiry_scan(shard, now, cold_limit);
                    let mut due = Vec::new();
                    if let Some(bucket) = selection.bucket {
                        let resident = shard.bucket_index.bucket_map.get(&bucket)
                            .is_some_and(|node| node.in_memory());
                        let ready = resident || super::storage_bucket_internals::reload_released_bucket(
                            shard, request.shard_id, bucket,
                        );
                        // A successful reload can retire an empty bucket.
                        if ready && shard.bucket_index.bucket_map.get(&bucket)
                            .is_some_and(|node| node.in_memory()) {
                            loaded_for_expire = usize::from(!resident);
                            shard.expiry_by_bucket.loaded_for_expiry = Some(bucket);
                            let mut entries = shard.expiry_by_bucket.due(bucket, now);
                            due.extend(entries.by_ref().take(EXPIRE_DUE_ENTRIES_PER_HOLD)
                                .map(|(deadline, key)| (std::sync::Arc::clone(key), deadline)));
                            partial_cold = entries.next().is_some();
                        }
                        if !partial_cold {
                            selection.after = Some(bucket);
                            selection.walked += 1;
                        }
                    }
                    round.as_deref_mut().expect("maintenance hold").more_cold = partial_cold || selection.more;
                    visited.add((selection.walked + due.len() + usize::from(partial_cold)) as u64);
                    (due, selection.after, selection.walked)
                }
            } else {
                let selected = explicit(cold_limit, false);
                visited.add(selected.len() as u64);
                let walked = selected.len();
                (selected, None, walked)
            };
            // A key the in-memory scan already took is not expired twice.
            if !hot_selected.is_empty() && !cold_selected.is_empty() {
                let taken: std::collections::HashSet<&str> =
                    hot_selected.iter().map(|(key, _)| key.as_ref()).collect();
                cold_selected.retain(|(key, _)| !taken.contains::<str>(key.as_ref()));
            }
            EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.select, phase);
            let mut expired_records_removed = 0;
            let mut skipped_records = 0usize;
            let mut deletions = Vec::new();
            let mut pending_index_flush: Option<ExpiryIndexCheckpoint> = None;
            for (key, expires_at) in hot_selected.iter() {
                if *expires_at <= now {
                    let phase = std::time::Instant::now();
                    let removed = super::maintenance_log::MaintenanceDeletion::capture_exact(shard, key);
                    EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.delete, phase);
                    if let Some(deletion) = removed {
                        deletions.push(deletion);
                        expired_records_removed += 1;
                    } else if zero_disables {
                        // A deadline naming no record. Cleared, as the cold arm does, so it cannot
                        // stay at the front of its bucket's due prefix and hold the capped cursor
                        // in place.
                        crate::engine::clear_expiry(shard, key);
                    }
                } else {
                    skipped_records = skipped_records.saturating_add(1);
                }
            }
            for (key, expires_at) in cold_selected.iter() {
                if *expires_at <= now && (zero_disables || request.load_cold_buckets) {
                    let phase = std::time::Instant::now();
                    let removed = super::maintenance_log::MaintenanceDeletion::capture_exact(shard, key);
                    EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.delete, phase);
                    if let Some(deletion) = removed {
                        deletions.push(deletion);
                        expired_records_removed += 1;
                    } else {
                        crate::engine::clear_expiry(shard, key);
                    }
                } else {
                    skipped_records = skipped_records.saturating_add(1);
                }
            }
            if expired_records_removed > 0 {
                // Capture the logged deletion set before applying it. Absent family names have no
                // tombstone to describe and must not inflate checkpoint sorting or state capture.
                let phase = std::time::Instant::now();
                let delta_keys: Vec<String> = deletions
                    .iter()
                    .flat_map(|deletion| deletion.records().iter().cloned())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.checkpoint, phase);
                // Expiry IS a logged,
                // replicated delete. Batch exact-record tombstones into buffered, unfsynced
                // WAL frames, preserving the fire-and-forget commit, so followers and WAL
                // replay observe the deletion instead of relying on each node running its own
                // sweep with its own clock/enable_expire. Then anchor the served snapshot past
                // the tombstones so a restart does not resurrect the key by replaying the
                // earlier SET/EXPIRE records.
                if !replaying_wal() {
                    // ONE mirror lookup for the whole run, taken before the loop.
                    //
                    // The per-key form takes the mirror lock and bumps an Arc refcount for every
                    // tombstone, and this loop runs inside the shard-table WRITE guard -- the one
                    // lock that excludes every reader and writer on the shard -- so a round removing
                    // N keys took N of them in the worst place to take a lock. One lookup also gives
                    // the whole run ONE destination, where a sink swapped mid-loop would split a
                    // single round's tombstones across two mirrors and leave neither complete.
                    let phase = std::time::Instant::now();
                    let result = self.append_maintenance_deletions(request.shard_id, shard, deletions, || {});
                    EXPIRY_GUARD_NANOS.delete.fetch_add(result.apply_ns, std::sync::atomic::Ordering::Relaxed);
                    EXPIRY_GUARD_NANOS.wal_append.fetch_add(
                        (phase.elapsed().as_nanos() as u64).saturating_sub(result.apply_ns),
                        std::sync::atomic::Ordering::Relaxed);
                    if let Some(error) = result.error {
                        // Earlier frames in this hold have already been applied.
                        if let Some(round) = round.as_deref_mut() {
                            round.applied = round.applied.saturating_add(result.removed_keys);
                        }
                        return Err(error);
                    }
                    expired_records_removed = result.removed_keys;
                } else {
                    let phase = std::time::Instant::now();
                    expired_records_removed = 0;
                    for deletion in deletions {
                        let mut removed = false;
                        for record in deletion.records() { removed |= delete_record_exact(shard, record); }
                        expired_records_removed += usize::from(removed);
                    }
                    EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.delete, phase);
                }
                let phase = std::time::Instant::now();
                // The selected delta is admitted under the same owner as its WAL
                // tombstones. A later write must not publish its Index anchor before
                // these deletions. The grouped path queues the bounded delta.
                shard.index_format_version = super::SHARD_INDEX_FORMAT_VERSION;
                // WHAT THE ROUND WRITES IS WHAT THE ROUND CHANGED.
                //
                // This used to clone the whole shard and hand it to an encode of the ENTIRE served
                // index. The round's own work is bounded -- `due_window` looks at the due set, ten
                // records whether the shard holds two thousand live keys or a hundred thousand --
                // but the checkpoint that followed it was not: measured, ten due keys cost 109 ms at
                // 2,000 live and 922 ms at 20,000, the same ten records looked at both times. The
                // cost tracked LIVE KEYS. Moving that encode off the write guard (#1620) changed who
                // waited for it, not how much of it there was.
                //
                // The index log already carries the record shape this wants: a DELTA naming the keys
                // a write touched, which no load folds any more. The
                // ordinary delete path has written exactly this shape for every `CommonDelete` it
                // applies; expiry IS a logged delete, so it writes the same one. Each expired key
                // contributes one key-state blob carrying NO map fields, which the fold reads as "this
                // key is in none of these maps" -- a tombstone in all thirteen, `expires_at_ms`
                // included -- and `delta_record_covered_keys` reads the covered set from those blobs,
                // so the block wipe reaches the keys even though they contribute no block items.
                //
                // The record carries the exact applied sequence after the tombstones.
                // The WAL-cut recheck at admission refuses a stale capture.
                //
                // ON THE SINGLE-BARRIER PATH (the default) THE ROUND WRITES NO INDEX RECORD: it
                // writes its log and nothing else. A load there starts from the base image's own
                // anchor and folds only relocations and the catalog
                // (`load_durable_index_with_catalog`), so no reader would use the record. The
                // deletions reach the index through the next dump, which serializes the buckets
                // the deletions dirtied, and WAL reclaim already treats those buckets as holding an
                // unknown claim bounded by the dumped frontier.
                let whole = self
                    .expiry_index_flush_whole
                    .load(std::sync::atomic::Ordering::Relaxed);
                let writes_index_record = whole
                    || self.expiry_index_delta_forced.load(std::sync::atomic::Ordering::Relaxed);
                pending_index_flush = shard.checkpoint_wal_sequence().filter(|_| writes_index_record).map(|_| {
                    if whole {
                        ExpiryIndexCheckpoint::Whole(Box::new(shard.clone()))
                    } else {
                        // Existing related records are already included in the captured deletion
                        // groups. Use that exact set rather than generating absent family names.
                        ExpiryIndexCheckpoint::Delta(Box::new(ExpiryIndexDelta {
                            // NO BLOCK ITEMS, and that is the whole content of the record's block half.
                            //
                            // `mark_bucket_index_object_deleted` has already run for each of these
                            // keys, and it retains every block carrying the key OUT of every bucket
                            // that holds one -- the buckets come from `object_block_refs` across every
                            // model kind, or from the whole bucket map when the lookup is not
                            // established. So by the time this record is built there is no block left
                            // to describe, and an empty item list against a covered key is exactly
                            // how the fold spells a removal: `fold_delta_block_items` wipes every page
                            // of every covered key and then restores the items carried, which is
                            // none.
                            //
                            // This was `collect_command_index_items_for`, collecting rather than
                            // asserting -- and it cost: that helper walks the ENTIRE block index of
                            // every bucket the keys hash into, so a round clearing 8,000 due keys
                            // walked a large part of the shard to build a list that is empty by
                            // construction. Measured, it took the per-key cost of a round from
                            // linear in the due set to 3.11x between 1,000 and 8,000 due keys.
                            //
                            // The invariant is not assumed silently: `the_expiry_delta_names_what_
                            // the_round_removed_and_anchors_no_further` asserts the record carries no
                            // items, so a delete that starts leaving blocks behind fails there rather
                            // than quietly wiping them on the next fold.
                            items: Vec::new(),
                            key_states: super::capture_key_states(shard, &delta_keys),
                            applied_wal_sequence: shard.applied_wal_sequence,
                        }))
                    }
                });
                EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.checkpoint, phase);
            }
            if let Some(round) = round.as_deref_mut() {
                round.applied = round.applied.saturating_add(expired_records_removed);
            }
            // An append error leaves the previous positions intact so unlogged work can retry.
            // Policy-disabled cold scans still report skipped work, without advancing cold expiry.
            if zero_disables {
                shard.expiry_scan_positions[0] = hot_expiry_bucket_position(next_hot_bucket);
                shard.expiry_scan_positions[1] = hot_expiry_bucket_position(next_cold_bucket);
                if cold_limit > 0 && request.load_cold_buckets && !partial_cold {
                    shard.expiry_by_bucket.loaded_for_expiry = None;
                }
            }
            // Admit deltas before releasing the owner. The whole-image measurement
            // still has a guarded control and a separate detached arm.
            if matches!(&pending_index_flush, Some(ExpiryIndexCheckpoint::Delta(_)))
                || self.expiry_index_flush_under_lock.load(std::sync::atomic::Ordering::Relaxed)
            {
                if let Some(checkpoint) = pending_index_flush.take() {
                    if let Err(error) = self.flush_expiry_index(request.shard_id, checkpoint) {
                        if error.code == "expire_index_admission_failed" {
                            // The WAL tombstones are already applied. Keep the
                            // last recoverable Index anchor until replay fills the
                            // missing delta. Returning the error alone cannot do this.
                            shard.wal_apply_discontinuous = true;
                        }
                        return Err(error);
                    }
                }
            }
            EXPIRY_GUARD_NANOS.add_since(&EXPIRY_GUARD_NANOS.total, guard_held);
            let report = ShardExpirySweepReport {
                shard_id: request.shard_id,
                expired_records_removed,
                hot_buckets_scanned: hot_buckets_walked,
                cold_buckets_scanned: cold_buckets_walked,
                scanned_records: hot_selected.len().saturating_add(cold_selected.len()),
                skipped_records,
                loaded_for_expire,
                round_limit: hot_limit.saturating_add(cold_limit),
                load_on_expire_only_when_needed: true,
            };
            Ok((report, pending_index_flush))
        })?;
        #[cfg(test)]
        if let Some((arrived, resume)) = AFTER_EXPIRY_CAPTURE.with(|pause| pause.borrow_mut().take()) {
            arrived.send(()).unwrap();
            resume.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        }
        if let Some(checkpoint) = pending_index_flush {
            self.flush_expiry_index(request.shard_id, checkpoint)?;
        }
        Ok(report)
    }

    /// Write the expiry sweep's served-index checkpoint.
    ///
    /// One body, called from both arms of the flush, so the arm that ships and the arm the guard
    /// measures against cannot drift into doing different work.
    fn flush_expiry_index(
        &self,
        shard_id: ShardId,
        checkpoint: ExpiryIndexCheckpoint,
    ) -> Result<(), Status> {
        match checkpoint {
            ExpiryIndexCheckpoint::Delta(delta) => {
                let delta = *delta;
                // `durable` fsyncs the record before returning, decided by the same rule the
                // ordinary write path's delta uses. Deferring it is sound here for the reason
                // stated at the call site: the WAL tombstones are already appended, so a lost
                // delta tail leaves the anchor behind them and replay re-derives the deletions.
                let durable = false;
                // A deletion delta replaces each covered key with the captured state.
                // Expiry while replaying may have no logged deletion to bind.
                if let Some(cut) = delta.applied_wal_sequence.filter(|_| !replaying_wal()) {
                    self.index_log_store.append_expiry_delta(
                        shard_id, delta.items, delta.key_states, cut, durable, Some(&self.wal_store),
                    ).map_err(|error| Status::error("expire_index_admission_failed", error.to_string()))?;
                } else {
                    let _ = self.index_log_store.append_delta(
                        shard_id, delta.items, delta.key_states, delta.applied_wal_sequence,
                        None, false, durable,
                    );
                }
                Ok(())
            }
            ExpiryIndexCheckpoint::Whole(snapshot) => {
                let index_bytes = super::serialize_index(&snapshot);
                self.persist_index_bytes(shard_id, &index_bytes)
                    .map_err(|err| Status::error("expire_sweep_failed", err.to_string()))?;
                let _ = self
                    .index_log_store
                    .append_index_bytes(shard_id, &index_bytes);
                Ok(())
            }
        }
    }

    /// Test-only: sweeps every loaded shard, unbounded.
    pub fn sweep_all_expired_records(&self) -> Vec<ShardExpirySweepReport> {
        self.loaded_shard_ids()
            .into_iter()
            .filter_map(|shard_id| self.sweep_expired_records(shard_id).ok())
            .collect()
    }

    pub(super) fn validate_shard_block_ownership(
        &self,
        shard_id: ShardId,
        shard: &ShardState,
    ) -> StorageBlockOwnershipValidation {
        let (start_routing_bucket, end_routing_bucket) = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        validate_bucket_ownership_index(shard_id, shard, start_routing_bucket, end_routing_bucket)
    }

    /// What a compaction round would relocate on this shard, asked one object at a time.
    ///
    /// Takes the reclaim candidates rather than computing them, because every caller already has
    /// a lifecycle plan holding them and recomputing means another whole-shard walk.
    ///
    /// NOT what `compact_shard_blocks` consults. A direct compaction -- the operator RPC, the
    /// on-demand cycle, and the suite -- is an instruction, not a suggestion, and still relocates
    /// everything. This is what the PERIODIC loop asks before deciding to issue one.
    pub fn compaction_relocation_hint(
        &self,
        shard_id: ShardId,
        reclaim_candidates: &[StorageReclaimCandidate],
    ) -> ShardCompactionRelocationHint {
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return ShardCompactionRelocationHint {
                    shard_id,
                    ..ShardCompactionRelocationHint::default()
                };
            };
            compaction_relocation_hint_per_object(shard_id, shard, reclaim_candidates)
        })
    }

    /// Compact every live block of the shard, as a sliced pass with its report (see
    /// [`Self::compact_shard_blocks_sliced_reported`]).
    pub fn compact_shard_blocks(&self, shard_id: ShardId) -> Result<ShardCompactionReport, Status> {
        self.compact_shard_blocks_sliced_reported(shard_id, None)
    }

    /// Compact, relocating ONLY the blocks that sit on `drain_block_slab_ids`.
    ///
    /// This is what the PERIODIC loop issues, and it is the round the relocation hint describes.
    /// `compact_shard_blocks` above relocates every live block, which is what a direct
    /// instruction has always meant -- but for the loop that is far more work than the result
    /// needs. A relocation recovers space only for the slab it VACATES:
    /// `compact_block_addresses` copies a block's bytes verbatim and appends them elsewhere, so
    /// a block moved off a slab with no dead space comes out byte for byte what it went in as, on
    /// a slab that is now the one carrying the dead space. The live bytes are unchanged and there
    /// is one more emptied slab for the collector to destroy.
    ///
    /// So a single overwritten record anywhere in the shard used to cost a rewrite of the WHOLE
    /// live set, spread over `live_page_refs / COMPACTION_ROUND_BLOCK_REFS` rounds of shard
    /// write lock, to recover one block. Naming the drain set bounds the work by the size of the
    /// holed slabs instead of by the size of the store.
    ///
    /// The set costs no walk: `compaction_drain_block_slab_ids` reads it off the reclaim plan
    /// the maintenance round has already built, and it is the SAME plan the round's gate consults
    /// -- so what the round is allowed to move and what it was started for now come from one
    /// snapshot instead of two.
    pub fn compact_shard_blocks_draining(
        &self,
        shard_id: ShardId,
        drain_block_slab_ids: BTreeSet<u64>,
    ) -> Result<ShardCompactionReport, Status> {
        // A sliced pass with its report: the shard write guard is taken per slice, never across IO.
        self.compact_shard_blocks_sliced_reported(shard_id, Some(drain_block_slab_ids))
    }

    /// Compact, relocating at most `budget_bytes` of blocks this round.
    ///
    /// The budget is a parameter and not only a constant so a test can force MANY rounds over a
    /// handful of blocks. A boundary that only appears once a store passes 256 MiB is a boundary
    /// no test would reach, and the rules that make a bounded round correct -- a round resumes
    /// onto the slab it was filling rather than rolling again, and rounds together still move
    /// every block -- all live at that boundary.
    /// Compact with a byte budget only, leaving the ref count unbounded.
    ///
    /// This is what the byte-budget probe measures and what every existing caller wants: adding
    /// a ref bound here would silently change what those measurements mean.
    pub(crate) fn compact_shard_blocks_with_budget(
        &self,
        shard_id: ShardId,
        budget_bytes: u64,
    ) -> Result<ShardCompactionReport, Status> {
        self.compact_shard_blocks_with_budgets(shard_id, budget_bytes, usize::MAX)
    }

    fn exclude_compaction_pins(dead: &mut BTreeSet<u64>, pinned: &BTreeSet<u64>) {
        let (Some(&first), Some(&last), Some(&low), Some(&high)) =
            (dead.first(), dead.last(), pinned.first(), pinned.last())
        else {
            return;
        };
        let start = first.max(low);
        let end = last.min(high);
        if start > end {
            return;
        }
        // Even a very large pin tree can overlap the candidates at just
        // one endpoint. The interval bounds the number of distinct pins.
        if pinned.len() <= dead.len() || end - start < dead.len() as u64 {
            for id in pinned.range(start..=end) {
                dead.remove(id);
            }
        } else {
            dead.retain(|id| !pinned.contains(id));
        }
    }

    fn pins_cover(held: &BTreeSet<u64>, wanted: &BTreeSet<u64>) -> bool {
        if wanted.is_empty() {
            return true;
        }
        if held.len() < wanted.len() {
            return false;
        }
        let first = *held.first().unwrap();
        let last = *held.last().unwrap();
        if *wanted.first().unwrap() < first || *wanted.last().unwrap() > last {
            return false;
        }
        // Distinct IDs filling the entire interval prove coverage even for
        // a sparse request. Compare distances to avoid wrapping at u64::MAX.
        last - first == (held.len() - 1) as u64 || wanted.is_subset(held)
    }

    fn distinct_compaction_pins(&self) -> Vec<std::sync::Arc<BTreeSet<u64>>> {
        use std::sync::Arc;
        let mut snapshots: Vec<_> = self.unpublished_compaction_slabs
            .read().expect("unpublished compaction lock poisoned")
            .values().cloned().collect();
        // Multiple shards may hold one catalog snapshot. Keep the handles
        // alive while comparing allocations, outside the shared lock.
        snapshots.sort_unstable_by_key(Arc::as_ptr);
        snapshots.dedup_by(|a, b| Arc::ptr_eq(a, b));
        snapshots
    }

    fn replace_compaction_pins(
        &self, shard_id: ShardId, expected: &std::sync::Arc<BTreeSet<u64>>,
        updated: std::sync::Arc<BTreeSet<u64>>,
    ) -> bool {
        let mut pins = self.unpublished_compaction_slabs
            .write().expect("unpublished compaction lock poisoned");
        let Some(current) = pins.get_mut(&shard_id) else { return false };
        if !std::sync::Arc::ptr_eq(current, expected) {
            return false;
        }
        // The caller still owns expected, so replacement cannot free a
        // large tree under this guard.
        *current = updated;
        true
    }

    /// Hold the slabs the on-disk index may still name until a round publishes.
    fn pin_unpublished_compaction(
        &self, shard_id: ShardId, incoming: &std::sync::Arc<BTreeSet<u64>>,
    ) {
        use std::sync::Arc;
        loop {
            let prior = {
                let mut pins = self.unpublished_compaction_slabs
                    .write().expect("unpublished compaction lock poisoned");
                let Some(held) = pins.get(&shard_id) else {
                    pins.insert(shard_id, Arc::clone(incoming));
                    return;
                };
                if Arc::ptr_eq(held, incoming) || incoming.is_empty() {
                    return;
                }
                Arc::clone(held)
            };
            // Build against immutable inputs. A concurrent publication or
            // clear invalidates this merge, including any retired sources.
            let updated = if Self::pins_cover(&prior, incoming) {
                Arc::clone(&prior)
            } else if Self::pins_cover(incoming, &prior) {
                Arc::clone(incoming)
            } else {
                Arc::new(prior.union(incoming).copied().collect())
            };
            if self.replace_compaction_pins(shard_id, &prior, updated) {
                return;
            }
        }
    }

    /// The block durability barrier, with a test seam in front of it.
    fn compaction_barrier(&self) -> Result<(), crate::block_store::BlockStoreError> {
        #[cfg(test)]
        if FAIL_NEXT_BARRIER.with(|cell| cell.replace(false)) {
            return Err(std::io::Error::other("injected barrier failure").into());
        }
        self.block_store.sync_durable()
    }

    /// The barrier one shard's slab-collection round needs: that shard's writer and the shared
    /// legacy writer, and no other shard's. The round's records and image name blocks the shard's
    /// own writer appended, so the store-wide barrier made a finishing round take every other
    /// shard's writer lock (to stage and to finish the sync) and fsync their slabs, stalling
    /// appends on shards that were not collecting. Same injected-failure seam as
    /// [`Self::compaction_barrier`].
    fn compaction_barrier_for_shard(&self, shard_id: ShardId) -> Result<(), crate::block_store::BlockStoreError> {
        #[cfg(test)]
        if FAIL_NEXT_BARRIER.with(|cell| cell.replace(false)) {
            return Err(std::io::Error::other("injected barrier failure").into());
        }
        #[cfg(test)]
        if ROUND_BARRIER_IS_STORE_WIDE_FOR_PLANT.with(std::cell::Cell::get) {
            return self.block_store.sync_durable();
        }
        self.block_store.sync_durable_shard(shard_id)
    }

    fn clear_unpublished_compaction(&self, shard_id: ShardId) {
        let retired = self.unpublished_compaction_slabs
            .write().expect("unpublished compaction lock poisoned").remove(&shard_id);
        drop(retired);
    }

    // Called under the shard write guard, after the block durability barrier succeeds.
    fn publish_compacted_container_index(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        stats: &CompactionRewriteStats,
        target_block_slab_id: u64,
    ) -> Result<Vec<u8>, Status> {
        if shard.checkpoint_wal_sequence().is_none() {
            return Err(Status::error("checkpoint_wal_apply_incomplete",
                "cannot publish compacted state with an unapplied WAL prefix"));
        }
        let mut removed = Vec::new();
        for (object_id, element_name) in &stats.retired_container_wal_blocks {
            let key = super::block_in_wal::wal_resident_key(*object_id, Some(element_name));
            if let Some(placement) = shard.wal_resident_blocks.remove(&key) {
                removed.push((key, placement));
            }
        }
        // Only the new slab passed this round's durability barrier. Unmoved
        // objects may still need their WAL fallback, including after a failed read.
        // WITH NO REGISTRATION THERE IS NOTHING TO RETIRE, and the walk of every live block that
        // decides which are unreferenced is skipped: both functions below return nothing then.
        let mut retirements = Vec::new();
        if super::block_in_wal::has_registrations(&self.block_store, shard_id) {
            let retained_objects =
                retained_objects_outside_slab(shard, shard_id, target_block_slab_id);
            retirements = super::block_in_wal::unreferenced_registrations(
                &self.block_store, shard_id, &self.wal_store, &retained_objects,
            );
            retirements.extend(super::block_in_wal::unreferenced_physical_registrations(
                &self.block_store, shard_id, &self.wal_store, shard, true,
            ));
        }
        retirements.retain(|retirement| shard.wal_resident_blocks.get(&retirement.folded_key)
            .is_some_and(|placement| placement.log_id == retirement.log_id
                && placement.sequence == retirement.sequence));
        for retirement in &retirements {
            if let Some(placement) = shard.wal_resident_blocks.remove(&retirement.folded_key) {
                removed.push((retirement.folded_key, placement));
            }
        }
        let bytes = super::serialize_index_stamped(shard);
        if let Err(err) = self.persist_index_bytes_durable(shard_id, &bytes) {
            shard.wal_resident_blocks.extend(removed);
            return Err(Status::error("block_compaction_failed", err.to_string()));
        }
        for (object_id, element_name) in &stats.retired_container_wal_blocks {
            super::block_in_wal::deregister(
                &self.block_store, shard_id, *object_id, Some(element_name),
            );
        }
        super::block_in_wal::retire_unchanged_registrations(&self.block_store, shard_id, &retirements);
        Ok(bytes)
    }

    pub(crate) fn compact_shard_blocks_with_budgets(
        &self,
        shard_id: ShardId,
        budget_bytes: u64,
        budget_block_refs: usize,
    ) -> Result<ShardCompactionReport, Status> {
        self.compact_shard_blocks_relocating(shard_id, budget_bytes, budget_block_refs, None)
    }

    /// The round itself. `drain_block_slab_ids` is `None` for "every live block" -- a
    /// direct instruction -- and `Some` for "only the slabs named", which is what the
    /// periodic loop asks for. Everything else about a round is identical either way, so the two
    /// share one body and one set of rules about resuming, budgets and the write guard.
    pub(super) fn compact_shard_blocks_relocating(
        &self,
        shard_id: ShardId,
        budget_bytes: u64,
        budget_block_refs: usize,
        drain_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<ShardCompactionReport, Status> {
        self.compact_shard_blocks_relocating_inner(
            shard_id, budget_bytes, budget_block_refs, drain_block_slab_ids, true,
        )?.ok_or_else(|| Status::error("block_compaction_failed", "requested compaction report was not collected"))
    }

    pub(crate) fn compact_shard_blocks_draining_background(
        &self,
        shard_id: ShardId,
        drain_block_slab_ids: BTreeSet<u64>,
    ) -> Result<(), Status> {
        self.compact_shard_blocks_draining_sliced(
            shard_id,
            drain_block_slab_ids,
            crate::engine::COMPACTION_ROUND_BUCKETS,
        )
    }

    /// A compaction with its detailed report, run as a SLICED pass: the shard write guard is taken
    /// for each slice's scan and install and never across a block read, an append, a sync or the
    /// publish. `None` drains every live slab of the shard, which is what "compact everything" means.
    ///
    /// The report's `before` figures are read under a read guard just before the pass and its
    /// `after` figures just after it, so both may include writes that landed concurrently. Its
    /// counts are the pass's own, summed over its slices. A sliced pass rolls its slab when it
    /// begins and does not keep the slab it rolled from, so `previous_block_slab_id` is 0.
    pub fn compact_shard_blocks_sliced_reported(
        &self,
        shard_id: ShardId,
        drain_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<ShardCompactionReport, Status> {
        // A PASS IN FLIGHT OWNS THE SHARD. A direct compaction drives the shard's pass slot, so
        // without this it would take up the pass another caller began and finish it with its own
        // drain set, then report it as its own.
        #[cfg(test)]
        let skip = DIRECT_COMPACTION_IGNORES_A_PASS_IN_FLIGHT_FOR_PLANT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let skip = false;
        if !skip && self.sliced_pass_active(shard_id) {
            return Err(Status::error(
                "compaction_pass_in_progress",
                "a sliced compaction pass owns this shard; a direct compaction would take it over",
            ));
        }
        let explicit_drain = drain_block_slab_ids.is_some();
        let drain_block_slab_ids = match drain_block_slab_ids {
            Some(drain) => drain,
            // EVERY LIVE SLAB BUT THE ONE THE SHARD'S WRITER IS FILLING. A pass appends what it moves
            // to that slab, so it is the pass's target and can never be one it drains: naming it here
            // made every direct compaction of a shard with live blocks on its writer's slab refuse
            // (`compaction_target_is_draining`). Blocks already on the writer's slab stay where they are,
            // as a write's do.
            None => {
                let writer = self.block_store.writer_slab_for_shard(shard_id).ok().flatten();
                let live = self.live_block_slab_ids(shard_id);
                let drain: BTreeSet<u64> = live
                    .iter()
                    .copied()
                    .filter(|slab| Some(*slab) != writer)
                    .collect();
                // EVERY LIVE BLOCK, NOT EVERY LIVE BLOCK BUT ONE. A direct compaction's own doc
                // promises to relocate every live block; a shard whose only live slab is the one
                // the writer is filling would otherwise drain nothing at all, silently, which is
                // issue #4421. Rolling the writer onto a fresh slab first -- the same primitive a
                // resumed pass already uses under its own guard -- seals the old slab so it can be
                // drained like any other, without changing anything for the common case where the
                // shard already has a slab besides the one it is filling.
                if drain.is_empty() && !live.is_empty() {
                    self.block_store
                        .roll_slab_for_shard(shard_id)
                        .map_err(|err| Status::error("block_compaction_failed", err.to_string()))?;
                    let writer = self.block_store.writer_slab_for_shard(shard_id).ok().flatten();
                    self.live_block_slab_ids(shard_id)
                        .into_iter()
                        .filter(|slab| Some(*slab) != writer)
                        .collect()
                } else {
                    drain
                }
            }
        };
        let (diagnostics, off_drain) = self
            .shards
            .with_state(shard_id, |shard| {
                shard.map(|shard| {
                    let entries = collect_live_block_entries(shard);
                    // Slices visit only the selected slabs. Count the live blocks they bypass.
                    let off_drain = if explicit_drain {
                        entries.iter().filter(|entry| {
                            !entry.deleted && !entry.log_backed
                                && !drain_block_slab_ids.contains(&entry.address.block_slab_id())
                        }).count()
                    } else {
                        0
                    };
                    (compaction_diagnostics(&self.block_store, shard, &entries), off_drain)
                })
            })
            .ok_or_else(|| Status::error("shard_not_loaded", "shard is not loaded"))?;
        begin_sliced_pass_totals();
        let moved = self.compact_shard_blocks_draining_sliced(
            shard_id,
            drain_block_slab_ids,
            crate::engine::COMPACTION_ROUND_BUCKETS,
        );
        let (mut totals, target_block_slab_id) = take_sliced_pass_totals();
        moved?;
        if explicit_drain {
            totals.skipped_off_drain_set = off_drain;
        }
        self.shards
            .with_state(shard_id, |shard| {
                shard.map(|shard| {
                    build_compaction_report(
                        &self.block_store,
                        shard_id,
                        shard,
                        diagnostics,
                        totals,
                        0,
                        target_block_slab_id,
                    )
                })
            })
            .ok_or_else(|| Status::error("shard_not_loaded", "shard is not loaded"))
    }

    /// The arms that visit only the selected keys: strings and the four containers. Each
    /// moves the blocks of one key at a time, so a caller can bound the work by naming fewer keys.
    pub(super) fn relocate_keyed_blocks(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        selected_keys: Option<&std::collections::HashSet<crate::engine::state::ModelKey>>,
        rewrite_stats: &mut CompactionRewriteStats,
    ) -> Result<(), Status> {
        // EVERY ARM PAIRS AN ADDRESS WITH ITS KEY'S BUCKET *AND* WITH THE KEY, and the arms that
        // iterated `values_mut()` iterate `iter_mut()` to get both. Nothing new is computed per
        // BLOCK: a bucket is one FNV-1a over the key, and the keyed arms compute it once per key for
        // however many blocks that key owns. The key is LENT rather than copied -- `Cow::Borrowed`
        // everywhere but the entity arm, which composes its key and so owns it -- and it is the same
        // string the bucket beside it was derived from, which is the property that matters: a read
        // that named a different string would look for a block in a bucket nothing filed it under.
        let bucket_of = |key: &str| {
            block_routing_bucket(key, start_routing_bucket, end_routing_bucket)
        };
        // THE STRING ARM STAGES ITS ADDRESSES, because the row is a slot and the address is
        // DERIVED from the record's words rather than stored beside them -- so there is no
        // `&mut ElementEntry` inside it to lend out. The addresses are materialised, rewritten by
        // the same helper over the same iterator shape, and written back through `set_address`.
        //
        // THE WRITE-BACK MUST GO THROUGH THE SETTER AND NOT BUILD A FRESH ROW. `set_address`
        // rewrites the block word, the block size and the two block flags and touches nothing else,
        // so the deadline, the model id and the dirty bit survive a relocation. A fresh row would
        // drop them, and would not fail today because those fields are still unfilled --
        // `compacting_a_record_keeps_everything_that_is_not_the_address` is the arm that says so.
        let mut staged: Vec<(crate::engine::state::ModelKey, crate::block_store::ElementEntry)> =
            match selected_keys {
                Some(keys) => keys
                    .iter()
                    .filter_map(|key| shard.string_address(key)
                        .map(|address| (std::sync::Arc::clone(key), address)))
                    .collect(),
                None => shard
                .strings()
                .iter()
                .map(|(key, slot)| (std::sync::Arc::clone(key), slot.address()))
                .collect(),
            };
        compact_block_addresses(
            &self.block_store,
            &self.cache.for_shard(shard_id),
            shard_id,
            "string",
            staged
                .iter_mut()
                .map(|(key, address)| (bucket_of(key), std::borrow::Cow::Borrowed(&**key), address)),
            rewrite_stats,
        )?;
        // A whole round's load pass moved nothing, so it has nothing to write back.
        if !round_is_loading() {
            for (key, address) in &staged {
                if let Some(slot) = shard.string_row_mut(&**key) {
                    slot.set_address(address);
                }
            }
        }
        // THE FOUR CONTAINER ARMS BATCH, and each hands over the element's KEY BYTES rather than
        // its element name: `container_blocks::element_name_from_element_key` renders the element name from
        // them, so the four inline renderings the write sites spell out are not copied here. That is
        // the second copy `read_block_bytes_for_compaction` documented as the reason these arms
        // could not name their elements at all, and it no longer has to exist.
        //
        // `iter_mut()` and not `values_mut()`, because the map's KEY is the element and it is what
        // the frame has to carry -- and it is also what the read's element name is rendered from, so
        // these arms now name the block they read instead of asking for the whole of it.
        //
        // THE OBJECT KEY GOES IN ONCE PER ARM rather than once per item. `compact_block_addresses`
        // pairs a key with every address because its string arm walks a map of many objects; each of
        // these four arms is already standing on exactly one, so it says so once.
        shard.bucket_index.hashes.try_visit_element_values_mut(selected_keys, |key, mut addresses| {
            let routing_bucket = bucket_of(key);
            compact_container_blocks_batched(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "hash",
                key,
                routing_bucket,
                addresses.iter_mut().map(|(field, address)| ContainerElementRef::bytes(
                    // A hash field's element name IS the field name, so its key bytes are the name's.
                    field.as_bytes(),
                    address,
                )),
                rewrite_stats,
            )
        })?;
        shard.bucket_index.zsets.try_visit_element_values_mut(selected_keys, |key, mut members| {
            let routing_bucket = bucket_of(key);
            compact_container_blocks_batched(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "zset",
                key,
                routing_bucket,
                members.iter_mut().map(|(member, entry)| {
                    // The biased score big-endian, then the member: the two halves the element name
                    // spells as sixteen hex characters and then the member's hex.
                    ContainerElementRef::prefixed(entry.0.to_be_bytes(), member, &mut entry.1)
                }),
                rewrite_stats,
            )
        })?;
        shard.bucket_index.lists.try_visit_element_values_mut(selected_keys, |key, mut elements| {
            let routing_bucket = bucket_of(key);
            compact_container_blocks_batched(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "list",
                key,
                routing_bucket,
                elements.iter_mut().map(|(sequence, address)| ContainerElementRef::inline(
                    // The same two's-complement bias `ListPush` renders as sixteen hex characters,
                    // as the eight bytes underneath that rendering.
                    (*sequence as u64)
                        .wrapping_sub(i64::MIN as u64)
                        .to_be_bytes(),
                    address,
                )),
                rewrite_stats,
            )
        })?;
        shard.bucket_index.sets.try_visit_element_values_mut(selected_keys, |key, mut addresses| {
            let routing_bucket = bucket_of(key);
            compact_container_blocks_batched(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "set",
                key,
                routing_bucket,
                addresses.iter_mut().map(|(member, address)| ContainerElementRef::bytes(
                    // A set member's element name renders the member and nothing else, in whichever
                    // spelling it was filed under, so the member IS the key.
                    member,
                    address,
                )),
                rewrite_stats,
            )
        })?;
        Ok(())
    }

    /// Features, control state and context objects, restricted to selected owners in a slice.
    fn relocate_unkeyed_blocks(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        selected_keys: Option<&std::collections::HashSet<crate::engine::state::ModelKey>>,
        rewrite_stats: &mut CompactionRewriteStats,
    ) -> Result<(), Status> {
        let bucket_of = |key: &str| {
            block_routing_bucket(key, start_routing_bucket, end_routing_bucket)
        };
        visit_compaction_objects(shard.features_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "feature",
                &key[..],
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        // A TWO-PASS, BECAUSE THE SHARED SIGNATURE IS DELIBERATELY LEFT ALONE.
        //
        // `compact_block_addresses` rewrites addresses through `&mut ElementEntry`, and this map's
        // value is a record now, which holds its address decomposed. Teaching that function to
        // speak records is the obvious fix and is REFUSED: it has four call sites and one of them
        // is the `string` arm, which another lane is mid-flight in. A changed signature there
        // turns its rebase from mechanical into painful, and buys nothing this call site needs.
        //
        // So addresses are staged out, rewritten by the unchanged function, and written back
        // through `set_address`, which touches the address word, the block size and the two bits
        // that are part of what an address MEANS -- and cannot reach the deadline, the state bits
        // or the model id. Building a fresh record from the rewritten address would drop those,
        // and would not fail today because they are unused; the guard against that is
        // `compacting_a_record_keeps_everything_that_is_not_the_address`.
        let mut staged: Vec<(u32, String, ElementEntry)> = match selected_keys {
            Some(keys) => keys.iter().filter_map(|key| {
                shard.control_state_blocks().get(&**key)
                    .map(|record| (bucket_of(key), key.to_string(), record.address()))
            }).collect(),
            None => shard.control_state_blocks().iter()
                .map(|(key, record)| (bucket_of(key), key.to_string(), record.address()))
                .collect(),
        };
        compact_block_addresses(
            &self.block_store,
            &self.cache.for_shard(shard_id),
            shard_id,
            "control_state",
            staged.iter_mut().map(|(routing_bucket, key, address)| {
                (*routing_bucket, std::borrow::Cow::Borrowed(key.as_str()), address)
            }),
            rewrite_stats,
        )?;
        if !round_is_loading() {
            for (_, key, address) in &staged {
                shard.with_control_state_block_mut(key.as_str(), |record| {
                    record.set_address(address);
                });
            }
        }
        visit_compaction_addresses(shard.context_nodes_mut(), selected_keys, |key, address| {
            compact_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_node",
                std::iter::once((bucket_of(key), std::borrow::Cow::Borrowed(key), address)),
                rewrite_stats,
            )
        })?;
        // A PLAIN `iter_mut`, where a live mirror needed a whole-map closure that re-mirrored on
        // exit. This rewrites an address in every series of every key, so under a mirror it is the
        // widest divergence window there is: every address stale in the copy a reader might be
        // served, for the whole duration of a compaction round.
        visit_compaction_objects(shard.context_events_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_event",
                key,
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        visit_compaction_objects(shard.context_indexes_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_index",
                &key[..],
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        visit_compaction_objects(shard.context_audits_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_audit",
                &key[..],
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        visit_compaction_objects(shard.context_children_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_child",
                &key[..],
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        visit_compaction_objects(shard.context_summaries_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_summary",
                &key[..],
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        visit_compaction_objects(shard.context_compressions_mut(), selected_keys, |key, series| {
            let routing_bucket = bucket_of(key);
            compact_feature_block_addresses(
                &self.block_store,
                &self.cache.for_shard(shard_id),
                shard_id,
                "context_compression",
                &key[..],
                series,
                rewrite_stats,
                routing_bucket,
            )
        })?;
        // THE ENTITY ARM DERIVES ITS BUCKET FROM THE PER-ENTITY KEY, not from the collection key
        // this map is keyed by: `ContextUpsertEntity` files the block under
        // `context_entity_key(..)`, which is the collection key with the entity hash appended, and
        // that is the string the bucket comes from. Composing it per entity is what the model-map
        // walk does for the same reason.
        if let Some(keys) = selected_keys {
            use crate::engine::timestamped_series::{TimestampedSeries, TimestampedSeriesWrite};
            for key in keys {
                let Some((collection, encoded_entity)) = key.rsplit_once(':') else { continue };
                let Ok(entity) = encoded_entity.parse::<u64>() else { continue };
                if entity.to_string() != encoded_entity { continue; }
                let Some(series) = shard.context_entities_mut().get_mut(collection) else { continue };
                let Some(mut address) = TimestampedSeries::get(series, entity).cloned() else { continue };
                compact_block_addresses(
                    &self.block_store,
                    &self.cache.for_shard(shard_id),
                    shard_id,
                    "context_entity",
                    std::iter::once((bucket_of(key), std::borrow::Cow::Borrowed(&**key), &mut address)),
                    rewrite_stats,
                )?;
                if !round_is_loading() {
                    TimestampedSeriesWrite::set(series, entity, address);
                }
            }
            return Ok(());
        }
        compact_block_addresses(
            &self.block_store,
            &self.cache.for_shard(shard_id),
            shard_id,
            "context_entity",
            shard.context_entities_mut().iter_mut().flat_map(|(key, series)| {
                series.points_mut().map(move |(entity_hash, address)| {
                    // COMPOSED ONCE AND USED TWICE, which is the point of hoisting it into a
                    // binding: the bucket is derived from this string and the identity names it, and
                    // if the two ever came from different spellings the read would look for the page
                    // in a bucket nothing filed it under. The `format!` is not new -- this arm has
                    // always built it to derive the bucket -- it is simply no longer thrown away,
                    // which is what `Cow::Owned` carries out of here.
                    let entity_key = format!("{key}:{entity_hash}");
                    (
                        block_routing_bucket(
                            &entity_key,
                            start_routing_bucket,
                            end_routing_bucket,
                        ),
                        std::borrow::Cow::Owned(entity_key),
                        address,
                    )
                })
            }),
            rewrite_stats,
        )?;
        Ok(())
    }

    /// A round whose walk finished is still a failure if any block would not read.
    fn unreadable_blocks_failure(rewrite_stats: &CompactionRewriteStats) -> Result<(), Status> {
        // THE WALK FINISHED, AND THE ROUND IS STILL A FAILURE if any block would not read.
        //
        // The load pass already read every block, so this is reached only by a block the load pass
        // read but did not keep and that no longer reads in the move pass. That block is left where
        // it is, the walk continues, and the error is raised HERE, after the walk, so the failure
        // stays loud and the handler below commits the consistent partial index and keeps the
        // round open.
        if rewrite_stats.skipped_unreadable > 0 {
            return Err(Status::error(
                    "block_compaction_failed",
                    format!(
                        "{} block(s) could not be read during compaction and were left in place",
                        rewrite_stats.skipped_unreadable
                    ),
                ));
            }

        Ok(())
    }

    fn compact_shard_blocks_relocating_inner(
        &self,
        shard_id: ShardId,
        budget_bytes: u64,
        budget_block_refs: usize,
        drain_block_slab_ids: Option<BTreeSet<u64>>,
        detailed_report: bool,
    ) -> Result<Option<ShardCompactionReport>, Status> {
        // CAPTURED BEFORE ANYTHING IS REWRITTEN, so a successful round can open the write-
        // amplification window at this point and count its own relocation as the window's first
        // writes. Reading it after the rewrite would open the window at 0 bytes and report 0.000x.
        if self.sliced_pass_active(shard_id) {
            return Err(Status::error(
                "compaction_pass_in_progress",
                "a sliced compaction pass owns this shard; a whole round would roll a second slab",
            ));
        }
        let bytes_written_before_relocation = self.block_store.compaction_write_baseline();
        let (start_routing_bucket, end_routing_bucket) = self
            .infos
            .read()
            .expect("shard info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        self.shards.with_state_mut(shard_id, |shard| {
            let Some(shard) = shard else {
                return Err(Status::error("shard_not_loaded", "shard is not loaded"));
            };
            // Ownership validation is mandatory, including for timers that need no diagnostics.
            // Detailed callers share its entries with the utility report before relocation.
            let entries = collect_live_block_entries(shard);
            let ownership = validate_bucket_ownership_index_from_entries(
                shard_id,
                shard,
                &entries,
                start_routing_bucket,
                end_routing_bucket,
            );
            if !ownership.mismatches.is_empty() {
                return Err(Status::error(
                    "block_compaction_owner_mismatch",
                    format!(
                        "refusing compaction because {} live block refs disagree with object/block/slot ownership",
                        ownership.mismatches.len()
                    ),
                ));
            }
            let diagnostics_before = detailed_report
                .then(|| compaction_diagnostics(&self.block_store, shard, &entries));
            // Every slab the DURABLE index may name: what this round vacates in memory is only safe to
            // reclaim once the new index is on disk. See `unpublished_compaction_slabs`.
            let pre_round_slabs = entries
                .iter()
                .map(|entry| entry.address.block_slab_id())
                .collect::<BTreeSet<u64>>();
            let pre_round_slabs = std::sync::Arc::new(pre_round_slabs);
            // WHICH OBJECTS HAVE A BLOCK ON A SLAB THIS ROUND WANTS EMPTIED. The arms below used to
            // visit every key of five models and let `should_relocate` decline each block, which is
            // O(shard) work for a round whose drain set names a handful of slabs. The entries above are
            // the same refs the arms would see (ownership validation refused the round otherwise), so
            // the keys that own a block on a drain slab are read off them here, and the other keys are
            // skipped. A key with ANY block on a drain slab is still visited whole, so the order and
            // the budget charged to the blocks that do move are unchanged. The blocks of skipped keys
            // are counted per slab so `blocks_left_off_drain_set` still reports them.
            let mut drain_object_keys: Option<std::collections::HashSet<crate::engine::state::ModelKey>> = None;
            let mut skipped_key_blocks_by_slab: BTreeMap<u64, usize> = BTreeMap::new();
            if let Some(drain) = drain_block_slab_ids.as_ref() {
                let skippable = |kind: StoredModelKind| matches!(
                    kind,
                    StoredModelKind::String | StoredModelKind::Hash | StoredModelKind::Set
                        | StoredModelKind::Zset | StoredModelKind::List
                );
                let keys = entries
                    .iter()
                    .filter(|entry| skippable(entry.kind) && drain.contains(&entry.address.block_slab_id()))
                    .map(|entry| entry.object_key.clone())
                    .collect::<std::collections::HashSet<_>>();
                for entry in entries.iter().filter(|entry| skippable(entry.kind)) {
                    if !keys.contains(&entry.object_key) {
                        *skipped_key_blocks_by_slab.entry(entry.address.block_slab_id()).or_default() += 1;
                    }
                }
                drain_object_keys = Some(keys);
            }
            drop(entries);
            // Start a round, or continue the one a budget cut short.
            //
            // A round rolls a fresh slab and relocates live blocks onto it. Rolling AGAIN while a
            // round is unfinished would re-move everything the last round moved -- the blocks it just
            // relocated would no longer be on the newest slab -- so a bounded round would shuffle
            // rather than progress. Continuing to fill the same slab is what makes each round move
            // blocks that have not moved yet.
            let resumed = self
                .compaction_rounds
                .read()
                .expect("compaction round lock poisoned")
                .get(&shard_id)
                .copied();
            let (previous_block_slab_id, target_block_slab_id) = match resumed {
                Some(round) => round,
                None => {
                    let roll = self
                        .block_store
                        .roll_slab_for_shard(shard_id)
                        .map_err(|err| Status::error("block_compaction_failed", err.to_string()))?;
                    (roll.previous_block_slab_id, roll.new_block_slab_id)
                }
            };
            let mut rewrite_stats = match drain_block_slab_ids {
                Some(drain_block_slab_ids) => CompactionRewriteStats::for_drain_round(
                    target_block_slab_id,
                    budget_bytes,
                    budget_block_refs,
                    drain_block_slab_ids,
                ),
                None => CompactionRewriteStats::for_round(
                    target_block_slab_id,
                    budget_bytes,
                    budget_block_refs,
                ),
            };

            // The blocks of skipped keys, counted as `should_relocate` would have counted them: off the
            // drain set, and not already on the slab this round fills.
            rewrite_stats.skipped_off_drain_set = rewrite_stats.skipped_off_drain_set.saturating_add(
                skipped_key_blocks_by_slab
                    .iter()
                    .filter(|(slab, _)| **slab != target_block_slab_id)
                    .map(|(_, count)| *count)
                    .sum::<usize>(),
            );
            // THE BUCKET INDEX MUST NAME EVERY LIVE BLOCK BEFORE ANY BLOCK MOVES. The update after the
            // arms replaces the entry of each block a round moved, so an entry the index never held has
            // nothing to replace and would stay missing from the image the round publishes. The whole
            // rebuild this update replaced filed every block from the model maps and so completed an
            // index that was behind them; the engine's own repair for that state is this call, which is
            // a walk that asks and rebuilds only when something is missing, and it has to run before
            // the arms because afterwards every moved block reads as missing.
            storage_bucket_internals::promote_model_maps_to_bucket_index_authority(
                shard_id, shard, start_routing_bucket, end_routing_bucket,
            );
            // LOAD BEFORE MOVING. The arms run once to read every block this round will move, and
            // write nothing. A block that will not read fails the round here, with every address
            // where it was, so there is no partial state to commit: the durable index already matches.
            // The round stays open on its slab, so the next one fills that slab instead of rolling.
            let round_load = RoundLoadGuard::load();
            let mut load_stats = rewrite_stats.for_load_pass();
            let loaded: Result<(), Status> = (|| {
                self.relocate_keyed_blocks(
                    shard_id, shard, start_routing_bucket, end_routing_bucket, drain_object_keys.as_ref(),
                    &mut load_stats,
                )?;
                self.relocate_unkeyed_blocks(
                    shard_id, shard, start_routing_bucket, end_routing_bucket, None, &mut load_stats,
                )
            })();
            let loaded = loaded.and_then(|()| {
                if load_stats.skipped_unreadable == 0 {
                    return Ok(());
                }
                tracing::error!(
                    shard_id,
                    unreadable = load_stats.skipped_unreadable,
                    "compaction round could not read its blocks; nothing moved"
                );
                Err(Status::error(
                    "block_compaction_failed",
                    format!(
                        "{} block(s) could not be read; the compaction round moved nothing",
                        load_stats.skipped_unreadable
                    ),
                ))
            });
            if let Err(err) = loaded {
                drop(round_load);
                self.compaction_rounds
                    .write()
                    .expect("compaction round lock poisoned")
                    .insert(shard_id, (previous_block_slab_id, target_block_slab_id));
                return Err(err);
            }
            drop(load_stats);
            if let Some((held_length, held_refs)) = round_load.start_moving() {
                rewrite_stats.limit_to_loaded(held_length, held_refs);
            }
            // Relocate every model's live blocks onto the freshly rolled slab. A mid-way failure
            // (a failed append, or a block the load pass did not keep that no longer reads) is caught
            // below so we can durably commit the consistent partial state instead of leaving the
            // volatile index half-advanced but unpersisted -- see the `if let Err(err)` handler
            // after this block for why.
            let relocation_result: Result<(), Status> = (|| {
                self.relocate_keyed_blocks(
                    shard_id, shard, start_routing_bucket, end_routing_bucket, drain_object_keys.as_ref(),
                    &mut rewrite_stats,
                )?;
                self.relocate_unkeyed_blocks(
                    shard_id, shard, start_routing_bucket, end_routing_bucket, None, &mut rewrite_stats,
                )?;
                Self::unreadable_blocks_failure(&rewrite_stats)
            })();
            drop(round_load);
            if let Err(err) = relocation_result {
                // A relocation failed partway. The in-memory index is now a CONSISTENT partial
                // snapshot -- blocks already moved point at the fresh durable slab, the rest still point
                // at their old slabs -- but it has DIVERGED from the on-disk index, which still
                // references the now-vacated old slabs. Returning here without persisting (the old
                // behavior) let the independent next-cycle reclaim trust this volatile index, see a
                // fully-vacated old slab as stale, quarantine+purge it, and a later reload of the STALE
                // on-disk index would then dangle at the deleted slab -> silent durable data loss.
                // A compactor that leaves the index untouched on failure and commits the rewrite
                // atomically avoids the desync structurally. We instead
                // durably commit the consistent partial: rebuild the secondary views so the serialized
                // index is internally consistent, fsync the relocated bytes so the index never names a
                // non-durable block, then persist -- leaving volatile == durable so reclaim is safe --
                // and propagate the original error so the caller knows compaction did not fully
                // complete (a later run retries the not-yet-moved blocks).
                update_compacted_bucket_views(
                    shard_id, shard, start_routing_bucket, end_routing_bucket, &rewrite_stats.moved,
                    CompactionIndexRefresh::Complete,
                );
                if let Err(barrier) = self.compaction_barrier() {
                    self.pin_unpublished_compaction(shard_id, &pre_round_slabs);
                    return Err(Status::error(
                        "block_compaction_failed",
                        format!(
                            "durability barrier failed while committing a partial compaction: {barrier}"
                        ),
                    ));
                }
                rewrite_stats.note_relocated_wal_blocks(shard_id, shard);
                let partial_index_bytes = match self.publish_compacted_container_index(shard_id, shard, &rewrite_stats, target_block_slab_id) {
                    Ok(bytes) => bytes,
                    Err(publish) => {
                        self.pin_unpublished_compaction(shard_id, &pre_round_slabs);
                        return Err(publish);
                    }
                };
                self.clear_unpublished_compaction(shard_id);
                let _ = self.index_log_store.append_index_bytes(shard_id, &partial_index_bytes);
                // Keep the round OPEN. A relocation that failed partway left work behind by
                // definition -- the blocks it had not reached yet are still on their old slabs -- and
                // this used to return without recording the anchor, so the next round read
                // `resumed = None`, rolled a SECOND fresh slab, and re-moved every block this one had
                // already moved. That is exactly the shuffle the note above the resume read exists to
                // rule out, and the failure path was the one way into it. It costs repeated work and
                // one extra slab per failure rather than data loss, which is why it survived.
                //
                // Recorded UNCONDITIONALLY here, not under `left_work_behind()`: that flag is
                // `skipped_by_budget > 0`, which a failed READ never sets, so gating on it would
                // leave the anchor unwritten in precisely the case this handler exists for.
                self.compaction_rounds
                    .write()
                    .expect("compaction round lock poisoned")
                    .insert(shard_id, (previous_block_slab_id, target_block_slab_id));
                return Err(err);
            }

            // A round that spent its budget stays open, so the next one fills the same slab instead
            // of rolling a new one and re-moving what this one moved. A round that relocated
            // everything closes, and the next starts fresh.
            {
                let mut rounds = self
                    .compaction_rounds
                    .write()
                    .expect("compaction round lock poisoned");
                if rewrite_stats.left_work_behind() {
                    rounds.insert(shard_id, (previous_block_slab_id, target_block_slab_id));
                } else {
                    rounds.remove(&shard_id);
                }
            }
            update_compacted_bucket_views(
                shard_id, shard, start_routing_bucket, end_routing_bucket, &rewrite_stats.moved,
                CompactionIndexRefresh::Complete,
            );
            // Durability barrier BEFORE publishing the base index that names the relocated blocks.
            // The block store defers its data fsync (block_store_append.rs), so compaction relocates blocks fsync-deferred, so the moved
            // bytes may still be in the page cache. Persisting a base index that references them
            // and crashing before the next barrier would leave dangling references at an un-synced
            // slab (compaction does not advance applied_wal_sequence, so WAL replay does not
            // re-derive them) = permanent silent loss. The partial-failure path above already
            // syncs here; the success path must too. Unconditional, matching that path.
            if let Err(barrier) = self.compaction_barrier() {
                self.pin_unpublished_compaction(shard_id, &pre_round_slabs);
                return Err(Status::error(
                    "block_compaction_failed",
                    format!(
                        "durability barrier failed before publishing the compacted base index: {barrier}"
                    ),
                ));
            }
            // THIS FLUSH STAYS UNDER THE WRITE GUARD. DO NOT GIVE IT THE EVICTION/EXPIRY
            // TREATMENT.
            //
            // It is the same shape as the two flushes that were moved out -- encode the whole index,
            // write two files -- and `the_expiry_sweep_flush_waits_for_the_write_guard_to_drop`
            // measures it still running inside the region, so it looks like the next one to move.
            // It is not, and the difference is not about this function: it is that the work it is
            // publishing exists NOWHERE ELSE.
            //
            // An expiry sweep and a delete_drop eviction both write a WAL tombstone per key before
            // they flush, so a flush that lands late, lands stale, or never lands is re-derived by
            // replay. Compaction deliberately does not advance `applied_wal_sequence` and emits no
            // record: relocating a block changes only the volatile index and this file. From the
            // moment the guard drops, `storage_lifecycle_plan` can take its own read lock, derive
            // stale slabs as `page_store.slab_ids()` minus the volatile live set -- which now
            // excludes the slabs this round just vacated -- and reclaim them. Crash in that window
            // and the durable index is the PRE-compaction one, still naming slabs that have been
            // destroyed, with no log to replay them back. That is the silent durable loss the
            // partial-failure handler above exists to avoid, reached by a different route.
            //
            // Holding the guard across the encode is what makes that window not exist: no other
            // thread can observe the vacated volatile index until the durable one names the new
            // slab. The cost is real and measured; it buys the invariant.
            // The PUBLISH, not just the encode, is what has to happen inside the region. See
            // `FLUSH_PUBLISHED_UNDER_GUARD`.
            #[cfg(test)]
            {
                note_compaction_flush_publish();
                LAST_ROUND_DECISIONS.with(|cell| cell.set(rewrite_stats.decisions));
            }
            rewrite_stats.note_relocated_wal_blocks(shard_id, shard);
            let index_bytes = match self.publish_compacted_container_index(shard_id, shard, &rewrite_stats, target_block_slab_id) {
                Ok(bytes) => bytes,
                Err(publish) => {
                    self.pin_unpublished_compaction(shard_id, &pre_round_slabs);
                    return Err(publish);
                }
            };
            self.clear_unpublished_compaction(shard_id);
            let _ = self.index_log_store.append_index_bytes(shard_id, &index_bytes);
            let rewritten_object_blocks = rewrite_stats.rewritten_block_refs;
            // Only actual relocation opens a write-amplification window. A budgeted/drained
            // round covers a partial consolidation; the diagnostic report retains that limitation.
            if rewritten_object_blocks > 0 {
                self.block_store
                    .mark_write_window_at_compaction(bytes_written_before_relocation);
            }
            // No report escapes the timer path: it still completed the same durable publication.
            let Some(diagnostics) = diagnostics_before else {
                return Ok(None);
            };
            Ok(Some(build_compaction_report(
                &self.block_store,
                shard_id,
                shard,
                diagnostics,
                rewrite_stats,
                previous_block_slab_id,
                target_block_slab_id,
            )))
        })
    }
}

/// Bring the bucket views up to date with the blocks a round moved.
///
/// A round moves addresses in the model maps and nothing else, so the bucket index, the block
/// lookup and the per-slab live tally describe the old addresses until they are updated. The moved
/// blocks are known, so each one's entry is replaced in place and the work follows the blocks moved.
/// When an entry cannot be found where the index should hold it the views are rebuilt from the
/// model maps instead, which is always correct: the ownership rebuild clears and refiles every
/// bucket and carries over what the maps cannot re-derive (tombstone rows) and what a rebuild must
/// not reset (each bucket's dirty generation).
pub(super) enum CompactionIndexRefresh {
    Complete,
    ChangedBuckets,
}

pub(super) fn update_compacted_bucket_views(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    moved: &[super::compaction::MovedBlock],
    refresh: CompactionIndexRefresh,
) {
    #[cfg(test)]
    let _work = compaction_view_rebuild_tests::UpdateWork::start();
    #[cfg(test)]
    let ordered_moves = dirty_owner_rebuild_tests::order_moves_for_test(moved);
    #[cfg(test)]
    let moved = ordered_moves.as_deref().unwrap_or(moved);
    let in_place = apply_relocations_in_place(shard, moved);
    #[cfg(test)]
    LAST_ROUND_INDEX_UPDATE.with(|cell| cell.set(if in_place { 1 } else { 2 }));
    #[cfg(test)]
    {
        // The observer enumerates model rows to validate the partial move; it is not production work.
        let _pause = compaction_view_rebuild_tests::PausedWork::start();
        dirty_owner_rebuild_tests::observe_partial_move_for_test(shard, moved, in_place);
    }
    if !in_place {
        storage_bucket_internals::rebuild_bucket_block_ownership_with_relocations(
            shard_id, shard, start_routing_bucket, end_routing_bucket, moved,
        );
    }
    if in_place && matches!(refresh, CompactionIndexRefresh::ChangedBuckets) {
        storage_bucket_internals::refresh_pending_bucket_runtime_flags(shard);
    } else {
        refresh_bucket_runtime_flags(shard);
    }
}

#[cfg(test)]
#[path = "dirty_owner_rebuild_tests.rs"]
mod dirty_owner_rebuild_tests;

#[cfg(test)]
#[path = "compaction_view_rebuild_tests.rs"]
pub(super) mod compaction_view_rebuild_tests;

#[track_caller]
fn retained_objects_outside_slab(
    shard: &ShardState,
    shard_id: ShardId,
    target_block_slab_id: u64,
) -> std::collections::HashSet<u64> {
    use storage_bucket_internals::visit_model_retention_blocks;

    let mut retained = std::collections::HashSet::new();
    visit_model_retention_blocks(
        shard,
        target_block_slab_id,
        |kind, key, _| {
            retained.insert(stable_block_object_id(shard_id, kind.as_str(), key.as_str()));
        },
    );
    retained
}

fn compaction_bucket_layout_states(shard: &ShardState) -> Vec<BucketLayoutStateCount> {
    let mut counts = BTreeMap::<&'static str, u64>::new();
    for bucket in shard.bucket_index.bucket_map.values() {
        let count = bucket.object_index.object_count() as u64;
        counts
            .entry(bucket_layout_name(bucket.layout))
            .and_modify(|total| *total = total.saturating_add(count))
            .or_insert(count);
    }
    counts
        .into_iter()
        .map(|(state, object_count)| BucketLayoutStateCount {
            state: state.to_string(),
            object_count,
        })
        .collect()
}


#[cfg(test)]
mod physical_empty_reclaim_ranking_tests {
    use super::*;

    #[test]
    fn slab_union_preserves_new_candidates_and_live_ids_after_a_resumed_pass() {
        let live = BTreeSet::from([0, 3, 5, u64::MAX]);
        let candidates = BTreeSet::from([1, 2, 3, 5, 6, u64::MAX]);
        let combine = |step| TemporalEngine::confirmed_slab_union(&live, &candidates, step);
        let pending = combine(ConfirmStep::Pending);
        assert!(pending.pending);
        assert_eq!(pending.live, [0, 1, 2, 3, 5, 6, u64::MAX]);
        let mut pass = SlabDeathConfirmation::default();
        pass.dead = BTreeSet::from([0, 1, 4, 5, u64::MAX]);
        let done = combine(ConfirmStep::Done(pass.clone()));
        assert!(!done.pending);
        assert_eq!(done.live, [0, 2, 3, 5, 6, u64::MAX]);
        pass.referenced.insert(4);
        let drift = combine(ConfirmStep::Done(pass));
        assert!(!drift.pending);
        assert_eq!(drift.live, pending.live);
    }

    #[test]
    fn slab_confirmation_stops_at_the_last_distinct_candidate_across_slices() {
        let candidates = BTreeSet::from([0, 9, u64::MAX]);
        let mut seen = BTreeSet::new();
        TemporalEngine::record_candidate_slabs(&candidates, &mut seen,
            std::iter::repeat(9).take(65_536).chain([2, 9, 0]));
        assert_eq!(seen, BTreeSet::from([0, 9]));
        TemporalEngine::record_candidate_slabs(&candidates, &mut seen,
            [7, 9, u64::MAX].into_iter().chain(std::iter::once_with(|| panic!("read suffix"))));
        assert_eq!(seen, candidates);
        TemporalEngine::record_candidate_slabs(&candidates, &mut seen,
            std::iter::once_with(|| panic!("read completed slice")));
        TemporalEngine::record_candidate_slabs(&BTreeSet::new(), &mut BTreeSet::new(),
            std::iter::once_with(|| panic!("read with no candidates")));
    }

    #[test]
    fn slab_confirmation_excludes_only_pins_inside_the_candidate_range() {
        let mut dead = (0..65_536u64).collect::<BTreeSet<_>>();
        let pinned = (65_535..=131_072u64).collect::<BTreeSet<_>>();
        TemporalEngine::exclude_compaction_pins(&mut dead, &pinned);
        assert_eq!(dead, (0..65_535u64).collect::<BTreeSet<_>>());
        let sets: Vec<BTreeSet<u64>> = (0..64u32).map(|mask| {
            [0, 1, 9, 10, u64::MAX - 1, u64::MAX].into_iter().enumerate()
                .filter_map(|(i, id)| (mask & (1 << i) != 0).then_some(id)).collect()
        }).collect();
        for candidates in &sets {
            for pins in &sets {
                let mut result = candidates.clone();
                TemporalEngine::exclude_compaction_pins(&mut result, pins);
                assert_eq!(result, candidates - pins);
            }
        }
    }

    #[test]
    fn compaction_pin_coverage_checks_holes_and_terminal_ids() {
        let sets: Vec<BTreeSet<u64>> = (0..64u32).map(|bits| {
            [0, 1, 2, u64::MAX - 2, u64::MAX - 1, u64::MAX]
                .into_iter().enumerate()
                .filter_map(|(i, id)| (bits & (1 << i) != 0).then_some(id)).collect()
        }).collect();
        for held in &sets {
            for wanted in &sets {
                assert_eq!(TemporalEngine::pins_cover(held, wanted), wanted.is_subset(held));
            }
        }
        let mut held: BTreeSet<u64> = (0..65_536).collect();
        let wanted: BTreeSet<u64> = (0..65_536).step_by(2).collect();
        assert!(TemporalEngine::pins_cover(&held, &wanted));
        held.remove(&32_768);
        assert!(!TemporalEngine::pins_cover(&held, &wanted));
    }

    #[test]
    fn final_confirmation_checks_late_peer_pins_and_preserves_walk_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        let _placement = crate::engine::value_once_in_test(false);
        for shard_id in [1, 2] {
            engine.load_shard(shard_id);
            assert!(engine.execute(ExecuteRequest {
                shard_id,
                command: Command::SetAdd { key: format!("pin-{shard_id}"), member: vec![7; 64] },
            }).status.ok);
        }
        let live = engine.live_block_slab_ids(1)[0];
        let peer = live + 100;
        for count in [1_u64, 4096] {
            let mut pass = engine.start_slab_confirm_pass(BTreeSet::from([live, peer, peer + 1, peer + 2]));
            assert_eq!(engine.run_slab_confirm_pass(&mut pass, usize::MAX, 1), Some(true));
            assert!(pass.found.referenced.contains(&live));
            let pins: BTreeSet<_> = std::iter::once(peer).chain((peer + 3)..(peer + 2 + count)).collect();
            engine.pin_unpublished_compaction(2, &pins.into());
            let result = engine.finish_slab_confirm_pass(pass).unwrap();
            assert_eq!(result.dead, BTreeSet::from([peer + 1, peer + 2]));
            assert_eq!(result.referenced, BTreeSet::from([live]));
            engine.clear_unpublished_compaction(2);
        }
    }

    #[test]
    fn empty_physical_ranking_matches_diagnostics_with_unready_wal_only_rows() {
        for clean in [128, 4096] {
            let dir = tempfile::tempdir().unwrap();
            let engine = TemporalEngine::with_local_dirs(
                64 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
            );
            engine.load_shard(1);
            assert!(engine.set_config(SetConfigRequest {
                shard_id: 1,
                config: Config { version: 2, async_storage: true, ..Default::default() },
            }).ok);
            let insert = |index| {
                assert!(engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("rank-{index:06}"), value: vec![7; 64] },
                }).status.ok);
            };
            for index in 0..clean { insert(index); }
            let baseline = engine.apply_storage_lifecycle(StorageLifecycleRequest {
                shard_id: 1,
                ..Default::default()
            });
            let checkpoint = baseline.dump_manifest.expect("the clean corpus needs a durable checkpoint");
            assert_eq!(engine.wal_resident_block_count(1), clean);
            assert!(engine.storage_lifecycle_plan(StorageLifecycleRequest {
                shard_id: 1,
                ..Default::default()
            }).dirty_buckets.is_empty());
            for index in clean..clean+64 { insert(index); }
            engine.wal_store.flush(1).unwrap();
            assert_eq!(engine.wal_resident_block_count(1), clean + 64);
            engine.forget_block_slab_live_for_test(1);
            assert!(engine.block_store.slab_block_counts().unwrap().is_empty(), "WAL-only fixture");
            let stale = BTreeSet::new();

            RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.set(0));
            let reports = engine.storage_reclaim_slab_reports(1);
            assert_eq!(RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.replace(0)), clean + 64);
            assert!(reports.iter().any(|row| row.block_count == 0 && row.live_block_refs > 0));
            let expected = storage_reclaim_candidates_from_slab_reports(&reports, &stale);
            assert!(expected.is_empty());
            assert_eq!(engine.storage_reclaim_candidates_for_execution(1, &stale), expected);
            assert_eq!(RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.replace(0)), 0);

            // A non-directory at the owned temporary slab root produces a real
            // inventory error, so it must still execute the legacy fallback.
            let blocks = dir.path().join("blocks");
            let saved = dir.path().join("blocks-saved");
            std::fs::rename(&blocks, &saved).unwrap();
            std::fs::write(&blocks, b"not a directory").unwrap();
            let inventory_failed = engine.block_store.slab_block_counts().is_err();
            let failed_rank = engine.storage_reclaim_candidates_for_execution(1, &stale);
            let failure_visits = RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.replace(0));
            std::fs::remove_file(&blocks).unwrap();
            std::fs::rename(&saved, &blocks).unwrap();
            assert!(inventory_failed);
            assert_eq!(failed_rank, expected);
            assert_eq!(failure_visits, clean + 64);

            let resident = engine.wal_resident_block_count(1);
            assert!(resident > 1, "the materialization control leaves some WAL rows");
            assert_eq!(engine.materialize_oldest_resident_blocks(1, resident - 1), 1);
            engine.block_store.sync_durable().unwrap();
            assert!(!engine.block_store.slab_block_counts().unwrap().is_empty(), "mixed fixture");
            // Execution ranks sealed slabs only. A writer alone must skip the census.
            assert!(engine.storage_reclaim_candidates_for_execution(1, &stale).is_empty());
            assert_eq!(RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.replace(0)), 0);
            let writer = engine.block_store.roll_slab_for_shard(1).unwrap().new_block_slab_id;
            engine.forget_block_slab_live_for_test(1);
            let reports = engine.storage_reclaim_slab_reports(1);
            assert!(reports.iter().any(|row| row.block_count > 0 && row.live_block_refs > 0));
            assert!(reports.iter().any(|row| row.block_count == 0 && row.live_block_refs > 0));
            let sealed: Vec<_> = reports.into_iter().filter(|r| r.block_slab_id != writer).collect();
            let expected = storage_reclaim_candidates_from_slab_reports(&sealed, &stale);
            assert_eq!(RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.replace(0)), clean + 64);
            assert_eq!(engine.storage_reclaim_candidates_for_execution(1, &stale), expected);
            assert_eq!(RECLAIM_REPORT_LIVE_VISITS.with(|visits| visits.replace(0)), clean + 64);
            assert!(engine.list_bucket_dump_manifests(1).is_empty());
            // The first log value was pinned at capture. The reclaimable WAL
            // frontier must stay below it even after one block materializes.
            assert!(checkpoint.wal_sequence > 0);
            assert_eq!(engine.index_log_store.dumped_wal_sequence(1).unwrap(), None);
            drop(engine);
            let reopened = TemporalEngine::with_local_dirs(
                64 << 20, dir.path().join("fresh-cache"), dir.path().join("blocks"), dir.path().join("indexes"),
            );
            reopened.load_shard(1);
            for index in 0..clean+64 {
                let answer = reopened.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: format!("rank-{index:06}") },
                });
                assert!(answer.status.ok);
                assert_eq!(answer.response, crate::types::CommandResponse::Bytes { value: Some(vec![7; 64]) });
            }
        }
    }
}

/// Tests outside this module choose the release finish (records only, `true`) or the image fallback.
#[cfg(test)]
pub(crate) fn set_finish_without_image_for_test(on: bool) {
    compaction_slices::FINISH_WITHOUT_IMAGE.with(|cell| cell.set(on));
}

/// Whole-shard finishes taken on the calling thread (see `compaction_whole_shard_finishes`).
#[cfg(test)]
pub(crate) fn whole_shard_finishes_on_this_thread_for_test() -> u64 {
    compaction_slices::WHOLE_SHARD_FINISHES_ON_THIS_THREAD.with(std::cell::Cell::get)
}

/// What a detailed round reads before it moves anything, for its report.
pub(super) struct CompactionDiagnostics {
    slabs: BTreeSet<u64>,
    before: ShardCompactionUtilityReport,
    model_layouts: Vec<ShardCompactionModelLayoutReport>,
    delete_marked_object_ids: u64,
}

pub(super) fn compaction_diagnostics(
    block_store: &BlockStore,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
) -> CompactionDiagnostics {
    CompactionDiagnostics {
        slabs: collect_live_block_slab_ids(shard),
        before: compaction_utility_report_from_entries(block_store, shard, entries),
        model_layouts: compaction_model_layout_reports(block_store, shard),
        delete_marked_object_ids: storage_reporting::storage_delete_marked_object_count(shard),
    }
}

/// The detailed report of a round, from what it read before (`diagnostics`), what it did
/// (`rewrite_stats`) and the shard as it is now. A whole round calls this under the write guard that
/// moved the blocks; a sliced pass calls it under a read guard after the pass, so there the `before`
/// and `after` figures are taken around the pass and may include concurrent writes.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_compaction_report(
    block_store: &BlockStore,
    shard_id: ShardId,
    shard: &ShardState,
    diagnostics: CompactionDiagnostics,
    rewrite_stats: CompactionRewriteStats,
    previous_block_slab_id: u64,
    target_block_slab_id: u64,
) -> ShardCompactionReport {
    let CompactionDiagnostics {
        slabs: before_slabs,
        before,
        model_layouts: model_layouts_before,
        delete_marked_object_ids: delete_marked_object_ids_before,
    } = diagnostics;
    let rewritten_object_blocks = rewrite_stats.rewritten_block_refs;
    let after_slabs = collect_live_block_slab_ids(shard);
    let after = compaction_utility_report(block_store, shard);
    let delete_marked_object_ids_after =
        storage_reporting::storage_delete_marked_object_count(shard);
    let bucket_layout_transition_count_before = 0u64;
    let bucket_layout_transition_count_after = 0u64;
    let bucket_layout_states_after = compaction_bucket_layout_states(shard);
    let stale_block_slab_ids = before_slabs.difference(&after_slabs).copied().collect::<Vec<_>>();
    let reclaimable_stale_block_slab_count = stale_block_slab_ids.len();
    let model_policy_family_count = before.model_policies.len();
    let delete_marker_policy_model_count = before.model_policies.iter()
        .filter(|policy| policy.delete_marker_compaction_triggered).count();
    let stale_density_policy_model_count = before.model_policies.iter()
        .filter(|policy| policy.stale_density_triggered).count();
    let layout_aware_policy_model_count = before.model_policies.iter()
        .filter(|policy| policy.layout_aware_rewrite_required).count();
    let bucket_layout_transition_count =
        bucket_layout_transition_count_after.saturating_sub(bucket_layout_transition_count_before);
    let has_model_layouts = !model_layouts_before.is_empty();
    let preserves_delete_markers = delete_marked_object_ids_after >= delete_marked_object_ids_before;
    let improves_density =
        before.live_ref_density_basis_points <= after.live_ref_density_basis_points;
    let has_layout_transitions = bucket_layout_transition_count > 0
        || bucket_layout_states_after
            .iter()
            .any(|state| state.object_count > 0);
    let mut model_layout_compaction_blockers = Vec::new();
    if rewritten_object_blocks == 0 {
        model_layout_compaction_blockers.push("no live block refs were rewritten".to_string());
    }
    if !has_model_layouts {
        model_layout_compaction_blockers.push("model layout report is empty".to_string());
    }
    if !preserves_delete_markers {
        model_layout_compaction_blockers
            .push("tombstone object count decreased during compaction".to_string());
    }
    if !improves_density {
        model_layout_compaction_blockers
            .push("live-ref density did not improve or remain stable".to_string());
    }
    if !has_layout_transitions {
        model_layout_compaction_blockers
            .push("slot layout transition evidence is missing".to_string());
    }
    ShardCompactionReport {
        shard_id,
        model_layout_compaction_ready: model_layout_compaction_blockers.is_empty(),
        model_layout_compaction_evidence: vec![
            "compaction rewrites live refs by model layout".to_string(),
            "packed timestamped model layouts preserve shared block refs".to_string(),
            "tombstone object ids are preserved across compaction".to_string(),
            "stale block density is removed from the compacted live set".to_string(),
            "slot layout transition counts and states are reported after compaction"
                .to_string(),
            "per-model policies expose tombstone density, stale-block density, object-block packing, and cold-block rewrite eligibility".to_string(),
            "stale segments left behind by moved indexes are reported as reclaimable".to_string(),
        ],
        model_layout_compaction_blockers,
        previous_block_slab_id,
        compacted_block_slab_id: target_block_slab_id,
        blocks_left_by_budget: rewrite_stats.skipped_by_budget,
        bytes_left_by_budget: rewrite_stats.skipped_by_budget_bytes,
        blocks_left_off_drain_set: rewrite_stats.skipped_off_drain_set,            rewritten_block_refs: rewrite_stats.rewritten_block_refs,
        relocated_bytes: rewrite_stats.relocated_bytes,
        cold_block_rewrite_refs: rewrite_stats.cold_block_rewrite_refs,
        object_block_pack_group_count: before
            .model_policies
            .iter()
            .map(|policy| policy.object_block_pack_group_count as usize)
            .sum(),
        stale_block_slab_ids,
        reclaimable_stale_block_slab_count,
        model_policy_family_count,
        delete_marker_policy_model_count,
        stale_density_policy_model_count,
        layout_aware_policy_model_count,
        model_rewrite_policies: rewrite_stats.into_reports(&before),
        rewritten_object_blocks,
        bucket_layout_transition_count,
        bucket_layout_states_after,
        delete_marked_object_ids_before,
        delete_marked_object_ids_after,
        model_layouts: model_layouts_before,
        before,
        after,
    }
}

#[cfg(test)]
mod sealed_census_tests {
    use super::*;

    fn full_reads() -> u64 {
        crate::block_store::SLAB_COUNT_FULL_READS.with(std::cell::Cell::get)
    }

    /// A write between two loop ticks lands on the writer's slab and moves its length. The tick's
    /// slab pressure ranks candidates for execution, which never acts on that slab, so it must not
    /// read the slab again to count it. The full census still does.
    #[test]
    fn a_write_between_ticks_does_not_make_the_next_tick_read_the_writer_slab() {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let write = |key: String, value: &[u8]| {
            assert!(engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key, value: value.to_vec() },
            }).status.ok);
        };
        for index in 0..200 {
            write(format!("census-{index:04}"), b"first value");
        }
        engine.block_store().roll_slab_for_shard(1).unwrap();
        for index in 0..200 {
            write(format!("census-{index:04}"), b"second value, longer");
        }
        let (writer, _) = engine.block_store.writer_slab_and_len_for_test(1);
        let tick = engine.storage_slab_pressure(1, false, false);
        assert!(
            tick.reclaim_candidates.iter().any(|candidate| candidate.block_slab_id != writer
                && candidate.stale_physical_bytes > 0),
            "CONTROL: the fixture must leave a sealed candidate, or an empty census passes this test",
        );
        let slab_len = || {
            let (id, len) = engine.block_store.writer_slab_and_len_for_test(1);
            assert_eq!(id, writer, "CONTROL: the writer moved to another slab mid-test");
            len
        };
        let before = full_reads();
        for round in 0..3 {
            let len_before = slab_len();
            write(format!("census-late-{round}"), b"a write between two ticks");
            assert!(slab_len() > len_before, "CONTROL: the write did not land on the writer's slab {writer}");
            let tick = engine.storage_slab_pressure(1, false, false);
            assert!(!tick.reclaim_candidates.is_empty(), "the sealed candidate went missing on round {round}");
        }
        assert_eq!(
            full_reads() - before,
            0,
            "a tick read a slab in full to count it after a write that only moved the writer's slab",
        );
        // CONTROL: the full census, which still counts the writer's slab, reads it after a write.
        write("census-control".to_string(), b"one more write");
        let before_full = full_reads();
        engine.block_store.slab_block_counts().unwrap();
        assert!(full_reads() > before_full, "CONTROL: the full census did not read the grown writer slab");
    }
}

#[cfg(test)]
mod expiry_round_clock_tests {
    use super::*;

    thread_local! {
        static CUTOFFS: std::cell::RefCell<Option<Vec<u64>>> = const { std::cell::RefCell::new(None) };
    }

    pub(super) fn observe_cutoff(now: u64) {
        CUTOFFS.with(|slot| {
            if let Some(values) = slot.borrow_mut().as_mut() {
                values.push(now);
            }
        });
    }

    fn engine_at(root: &std::path::Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        engine.load_shard(1);
        engine
    }

    #[test]
    fn matrixobject_sparse_expiry_releases_the_guard_and_preserves_the_empty_wrap() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Mount(SharedRoots);
        impl Drop for Mount {
            fn drop(&mut self) {
                CUTOFFS.with(|slot| { slot.borrow_mut().take(); });
                stop_shared_roots(&self.0);
            }
        }
        for count in [EXPIRE_BUCKETS_PER_HOLD * 2, EXPIRE_BUCKETS_PER_HOLD * 2 + 1] {
            let dir = tempfile::tempdir().unwrap();
            let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
            serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "sparse/").unwrap();
            let _mount = Mount(roots);
            let engine = engine_at(dir.path());
            let mut seen = std::collections::BTreeSet::new();
            let commands: Vec<_> = (0..count * 4).map(|i| format!("sparse-{i}"))
                .filter(|key| seen.insert(engine.routing_bucket_for_key(1, key)))
                .take(count)
                .map(|key| Command::StringSetEx { key, value: vec![1], ttl_ms: 600_000 })
                .collect();
            assert_eq!(commands.len(), count);
            for chunk in commands.chunks(500) {
                assert!(engine.batch_execute(crate::types::BatchExecuteRequest {
                    shard_id: 1, commands: chunk.to_vec(),
                }).status.ok);
            }
            let cutoff = now_ms();
            let run = |limit, expected, holds| {
                assert!(CUTOFFS.with(|slot| slot.borrow_mut().replace(Vec::new())).is_none());
                let report = engine.sweep_expired_records_in_capped_holds_at(ShardExpirySweepRequest {
                    shard_id: 1, max_hot_buckets_per_round: limit, max_cold_buckets_per_round: limit,
                    load_cold_buckets: true,
                }, cutoff).unwrap();
                let visits = CUTOFFS.with(|slot| slot.borrow_mut().take().unwrap());
                assert_eq!(visits, vec![cutoff; holds]);
                assert_eq!((report.hot_buckets_scanned, report.cold_buckets_scanned), (expected, expected));
                assert_eq!((report.expired_records_removed, report.loaded_for_expire), (0, 0));
            };
            run(count + 1, count, 2 * count.div_ceil(EXPIRE_BUCKETS_PER_HOLD));
            run(count + 1, 0, 2);
            run(EXPIRE_BUCKETS_PER_HOLD + 1, EXPIRE_BUCKETS_PER_HOLD + 1, 4);
            run(count, count - EXPIRE_BUCKETS_PER_HOLD - 1, 2);
        }
    }

    #[test]
    fn one_expiry_round_keeps_its_cutoff_across_hot_holds_and_cold_loading() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_at(dir.path());
        let keys: Vec<_> = (0..EXPIRE_DUE_ENTRIES_PER_HOLD * 2 + 1)
            .map(|index| format!("round-clock-hot-{index:04}"))
            .collect();
        let hot_buckets: std::collections::BTreeSet<_> = keys.iter()
            .map(|key| engine.routing_bucket_for_key(1, key)).collect();
        let later = "round-clock-later".to_string();
        let later_bucket = engine.routing_bucket_for_key(1, &later);
        let cold = (0..100_000).map(|index| format!("round-clock-cold-{index}"))
            .find(|key| {
                let bucket = engine.routing_bucket_for_key(1, key);
                bucket != later_bucket && !hot_buckets.contains(&bucket)
            })
            .expect("a separate cold bucket");
        let commands: Vec<_> = keys.iter().chain([&cold, &later]).map(|key| {
            Command::StringSetEx { key: key.clone(), value: key.as_bytes().to_vec(), ttl_ms: 600_000 }
        }).collect();
        for chunk in commands.chunks(500) {
            assert!(engine.batch_execute(crate::types::BatchExecuteRequest {
                shard_id: 1, commands: chunk.to_vec(),
            }).status.ok);
        }
        // Future cutoffs make the two rounds deterministic, without sleeping or changing the
        // process clock. Accepted deletion records, not an elapsed-clock read, drive replay.
        let cutoff = now_ms().saturating_add(120_000);
        engine.shards.with_state_mut(1, |shard| {
            let shard = shard.unwrap();
            for key in keys.iter().chain([&cold]) {
                crate::engine::set_expiry(shard, key.clone(), cutoff);
            }
            crate::engine::set_expiry(shard, later.clone(), cutoff + 1);
        });
        // The deadline control changed only memory. A completing dump records those exact TTLs
        // for recovery; create-only capture plus a manual clear does not persist them.
        let dump = engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
        drop(dump);
        let cold_bucket = engine.routing_bucket_for_key(1, &cold);
        assert_ne!(cold_bucket, engine.routing_bucket_for_key(1, &later));
        engine.shards.with_state_mut(1, |shard| {
            let released = super::super::storage_bucket_internals::release_bucket_blocks(
                shard.unwrap(), &[cold_bucket],
            );
            assert_eq!(released.released_buckets, vec![cold_bucket]);
        });
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) { CUTOFFS.with(|slot| { slot.borrow_mut().take(); }); }
        }
        assert!(CUTOFFS.with(|slot| slot.borrow_mut().replace(Vec::new())).is_none());
        let reset = Reset;
        let report = engine.sweep_expired_records_in_capped_holds_at(ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 2048, max_cold_buckets_per_round: 2048,
            load_cold_buckets: true,
        }, cutoff);
        let cutoffs = CUTOFFS.with(|slot| slot.borrow_mut().take().unwrap());
        drop(reset);
        let report = report.unwrap();
        assert!(cutoffs.len() >= 3, "multiple hot holds and the cold hold must run: {cutoffs:?}");
        assert!(cutoffs.iter().all(|observed| *observed == cutoff));
        assert_eq!(report.expired_records_removed, keys.len() + 1);
        assert_eq!(report.loaded_for_expire, 1);
        engine.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            for key in keys.iter().chain([&cold]) {
                assert!(!shard.strings().contains_key(key.as_str()));
            }
            assert!(shard.strings().contains_key(later.as_str()));
            assert_eq!(shard.expires_at_ms().get(later.as_str()), Some(&(cutoff + 1)));
        });
        engine.write_ahead_log_store().flush(1).unwrap();
        drop(engine);
        let reopened = engine_at(dir.path());
        assert_eq!(reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: later.clone() },
        }).response, CommandResponse::Bytes { value: Some(later.as_bytes().to_vec()) });
        for key in keys.iter().chain([&cold]) {
            assert_eq!(reopened.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: key.clone() },
            }).response, CommandResponse::Bytes { value: None });
        }
        reopened.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            assert_eq!(shard.expires_at_ms().get(later.as_str()), Some(&(cutoff + 1)),
                "recovery must use the dumped deadline, not the original 600-second WAL TTL");
            assert_eq!(hot_expiry_bucket_cursor(shard), None);
            assert_eq!(cold_expiry_bucket_cursor(shard), None);
        });
        let request = ShardExpirySweepRequest {
            shard_id: 1, max_hot_buckets_per_round: 2048, max_cold_buckets_per_round: 2048,
            load_cold_buckets: true,
        };
        let not_due = reopened.sweep_expired_records_in_capped_holds_at(request.clone(), cutoff).unwrap();
        assert_eq!(not_due.expired_records_removed, 0, "the recovered deadline is still one tick ahead");
        assert!(not_due.hot_buckets_scanned > 0 && not_due.cold_buckets_scanned > 0);
        reopened.shards.with_state(1, |shard| {
            assert_eq!(shard.unwrap().expires_at_ms().get(later.as_str()), Some(&(cutoff + 1)));
        });
        // A cursor reaching the end wraps on the next empty pass, not inside the same round.
        let wrap = reopened.sweep_expired_records_in_capped_holds_at(request.clone(), cutoff).unwrap();
        assert_eq!(wrap.expired_records_removed, 0);
        assert_eq!(wrap.hot_buckets_scanned, 0);
        assert_eq!(wrap.cold_buckets_scanned, 0);
        reopened.shards.with_state(1, |shard| {
            let shard = shard.unwrap();
            assert_eq!(hot_expiry_bucket_cursor(shard), None);
            assert_eq!(cold_expiry_bucket_cursor(shard), None);
        });
        let next = reopened.sweep_expired_records_in_capped_holds_at(request, cutoff + 1).unwrap();
        assert_eq!(next.expired_records_removed, 1);
        reopened.write_ahead_log_store().flush(1).unwrap();
        drop(reopened);
        let final_reopen = engine_at(dir.path());
        assert_eq!(final_reopen.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: later },
        }).response, CommandResponse::Bytes { value: None });
    }
}
