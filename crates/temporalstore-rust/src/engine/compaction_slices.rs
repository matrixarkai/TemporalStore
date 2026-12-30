// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A compaction pass in slices: the shard write guard is held for one slice, not for the pass.
//!
//! A whole round holds the guard from validation to the published index, so every writer of the
//! shard waits for all of it. A sliced pass does the same work in steps and lets go of the guard
//! between them:
//!
//!   * SETUP (one guard hold): validate ownership, name the keys that own a block on a drain slab,
//!     roll the slab the pass fills, pin the slabs the durable index still names, make the bucket
//!     index complete.
//!   * EACH SLICE (one guard hold): move the blocks of the next `round_size` routing buckets (keys, for a keyed pass) and update the
//!     bucket index for the blocks moved.
//!   * FINISH: capture the complete physical-only image under one guard hold, then sync and publish
//!     outside that guard. Registration retirement keeps the guarded finish.
//!
//! THE INVARIANT AT EVERY POINT WHERE THE GUARD IS FREE: every key reads at its old address or its
//! new one, and the bucket index, the object block lookup and the per-slab live tally agree with
//! the model maps. A slice ends only after the in-place update for the blocks it moved, so a reader
//! or a writer that arrives between slices finds a shard no different from one between two writes.
//!
//! WHAT KEEPS THE DURABLE IMAGE SAFE WHILE THE GUARD IS FREE: the durable index still names the old
//! slabs and the volatile one does not, so reclaim must not purge them. The pin
//! (`unpublished_compaction_slabs`) holds every slab the durable index may name from setup until the
//! finish has published. A crash between slices loses nothing: the old slabs exist and the old
//! index names only them.
//!
//! WHAT A WRITER CAN DO BETWEEN SLICES, AND WHY IT IS HARMLESS. A write appends to the slab the pass
//! fills or a later one and files its own index entry; it moves no block of the drain set. A key
//! deleted between slices simply has no blocks left for a later slice to find. A container element
//! rewritten between slices gets a fresh registration of its own in the log, and the finish retires
//! only the registrations a slice saw and that are still the ones the slice saw.

use super::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// How far a slice got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SliceProgress {
    /// Work remains; the guard is free until the next slice.
    More,
    /// The pass is over: the index is published and the pin released, or there was nothing to move.
    Done,
}

/// Where a slab's move stands, for the stage that steps it: the last routing bucket the pass walked.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RelocateCursor {
    pub(crate) after_bucket: Option<u32>,
}

/// The container kinds whose objects a merge rewrites: their elements are re-batched by the same
/// container batching relocation uses.
const MERGE_KINDS: &[&str] = &["hash", "set", "zset", "list"];

/// The size tiers of the per-object merge hint. The first tier holds blocks up to this many bytes.
pub(crate) const MERGE_MIN_TIER_BYTES: u64 = 1024;
/// Each later tier is this many times the one before.
pub(crate) const MERGE_TIER_STEP: u64 = 2;
/// Tiers above this many bytes are never merged.
pub(crate) const MERGE_MAX_TIER_BYTES: u64 = 200 * 1024;
/// A tier merges once it holds MORE than this many blocks.
pub(crate) const MERGE_MAX_BLOCKS_PER_TIER: usize = 2;
/// Objects one merge-scan call examines.
pub(crate) const MERGE_SCAN_OBJECTS_PER_STEP: usize = 200;

/// Where the per-object merge scan stands: the routing bucket it is in and the position of the next
/// owner of that bucket to look at. The default starts from the first bucket.
///
/// A POSITION, NOT A KEY. A bucket's owners are a vector that drops entries by swapping, so an owner
/// removed between two steps can make the scan skip one object or look at one twice before it wraps.
/// For a merge hint that is harmless: the next lap sees the object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct MergeScanCursor {
    pub(crate) bucket: Option<u32>,
    pub(crate) next_owner: usize,
}

/// One object the merge hint picked, and the blocks of it to merge.
#[derive(Clone, Debug)]
pub(crate) struct MergeCandidate {
    pub(crate) object_key: Arc<str>,
    pub(crate) blocks: Vec<crate::block_store::ElementEntry>,
    /// The picked tier is the oldest one: a merge of it may drop what was deleted.
    pub(crate) remove_tombstone: bool,
}

/// What one `merge_scan_step` found.
#[derive(Clone, Debug, Default)]
pub(crate) struct MergeScan {
    /// Buckets the scan entered.
    pub(crate) examined_buckets: usize,
    /// Owners the scan looked at; at most the step's object budget.
    pub(crate) examined_objects: usize,
    pub(crate) candidates: Vec<MergeCandidate>,
    /// The scan reached the last bucket and the cursor starts over.
    pub(crate) wrapped: bool,
}

/// WHICH OF ONE OBJECT'S BLOCKS TO MERGE, size-tiered. `blocks` is the object's distinct blocks,
/// oldest first, each `(length, held only by the log)`. Walking newest to oldest, blocks fall into
/// tiers: the first holds blocks up to [`MERGE_MIN_TIER_BYTES`], and a new tier, [`MERGE_TIER_STEP`]
/// times larger, opens when a block AND the next older one both exceed the current tier. A tier
/// larger than [`MERGE_MAX_TIER_BYTES`] ends the search; any tier before it holding more than
/// [`MERGE_MAX_BLOCKS_PER_TIER`] blocks overflows, and `pick` chooses one overflowing tier. Returns
/// the indexes (into `blocks`) of the chosen tier and whether it is the oldest tier. A block held
/// only by the log, or no overflowing tier, gives `None`.
pub(crate) fn size_tiered_merge_hint(blocks: &[(u64, bool)], pick: usize) -> Option<(Vec<usize>, bool)> {
    merge_tier_range(blocks, pick).map(|(range, oldest)| (range.collect(), oldest))
}

// A tier is contiguous because the scan only moves toward older blocks.
// Keep its boundaries so the guarded scan never searches a list of picks.
fn merge_tier_range(blocks: &[(u64, bool)], pick: usize) -> Option<(std::ops::Range<usize>, bool)> {
    merge_tier_by(blocks, pick, |block| *block)
}

fn merge_tier_by<T>(
    blocks: &[T], pick: usize, describe: impl Fn(&T) -> (u64, bool),
) -> Option<(std::ops::Range<usize>, bool)> {
    let mut end = blocks.len();
    let mut bytes = MERGE_MIN_TIER_BYTES;
    let mut overflowing = Vec::new();
    for index in (0..end).rev() {
        let (length, in_log) = describe(&blocks[index]);
        if in_log {
            return None;
        }
        if bytes > MERGE_MAX_TIER_BYTES {
            // Older log-resident blocks still disqualify the entire object.
            continue;
        }
        if length > bytes && (index == 0 || describe(&blocks[index - 1]).0 > bytes) {
            let start = index + 1;
            if end - start > MERGE_MAX_BLOCKS_PER_TIER {
                overflowing.push(start..end);
            }
            end = start;
            bytes = bytes.saturating_mul(MERGE_TIER_STEP);
        }
    }
    if bytes <= MERGE_MAX_TIER_BYTES && end > MERGE_MAX_BLOCKS_PER_TIER {
        overflowing.push(0..end);
    }
    if overflowing.is_empty() {
        return None;
    }
    let range = overflowing[pick % overflowing.len()].clone();
    let oldest = range.start == 0;
    Some((range, oldest))
}

/// A varying choice among overflowing tiers, so one tier is not always taken first.
fn next_merge_pick() -> usize {
    thread_local! {
        static PICK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    PICK.with(|pick| {
        let next = pick.get().wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        pick.set(next);
        next >> 33
    })
}

/// What one `relocate_slab_step` did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RelocateStep {
    /// Routing buckets examined (keys, for a pass that could not take the bucket cursor).
    pub(crate) examined_slots: usize,
    /// Bytes of blocks installed at a new address during this step.
    pub(crate) moved_bytes: u64,
    /// The pass published: nothing more of the slab is named by the index.
    pub(crate) complete: bool,
}

/// One line per phase of a pass, to stderr, when `TS_COMPACTION_PHASE_TIMING=1`: the duration of the
/// setup, each slice and finish. Physical-only finish reports its short guarded capture separately. Off by
/// default; the read is one cached env lookup.
fn phase_timing_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        matches!(std::env::var("TS_COMPACTION_PHASE_TIMING").as_deref(), Ok("1") | Ok("true"))
    })
}

fn phase_timing(phase: &str, shard_id: ShardId, started: std::time::Instant) {
    if phase_timing_on() {
        eprintln!(
            "COMPACTION_PHASE shard={shard_id} phase={phase} us={}",
            started.elapsed().as_micros()
        );
    }
}

/// [`phase_timing`] with the number of string and container elements the round handled: the scan
/// and the install walk every element of the chosen objects, so this is what their holds scale with.
fn phase_timing_elements(phase: &str, shard_id: ShardId, started: std::time::Instant, elements: usize) {
    if phase_timing_on() {
        eprintln!(
            "COMPACTION_PHASE shard={shard_id} phase={phase} us={} elements={elements}",
            started.elapsed().as_micros()
        );
    }
}

/// The copy phase split into its parts, one line each beside `copy`: `copy_read` (the block reads:
/// positioned read, decompression, checksum), `copy_encode` (checksum and compression of the
/// rewritten records) and `copy_write` (writer lock, roll check, `write`, accounting). Whatever the
/// three do not cover (container framing, cache puts, bookkeeping) is `copy` minus their sum.
fn copy_split_timing(shard_id: ShardId, elements: usize) {
    let read_ns = take_copy_read_ns();
    let (encode_ns, write_ns) = crate::block_store::take_append_split_ns();
    if phase_timing_on() {
        for (phase, ns) in [("copy_read", read_ns), ("copy_encode", encode_ns), ("copy_write", write_ns)] {
            eprintln!("COMPACTION_PHASE shard={shard_id} phase={phase} us={} elements={elements}", ns / 1000);
        }
    }
}

/// Report the durable outcome after the terminal attempt.
/// Target slabs rolled INSIDE the shard write hold, across the process: the fallback taken when
/// the tally could not say before the guard whether a pass has work, or said it had none and a
/// write gave it some before the guard was taken. Read by the round's receipt and by
/// [`compaction_rolls_under_guard`]; a value that grows with every round says the fallback is not
/// the rare path it is meant to be.
pub(crate) static COMPACTION_ROLLS_UNDER_GUARD: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Passes refused because their target slab was one they were draining. Always 0 unless a defect
/// lets a pass pick such a target; each one stops that pass, not the node.
pub(crate) static COMPACTION_TARGET_ON_DRAIN: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many compaction passes were refused because their target was a drain slab.
pub fn compaction_targets_on_drain() -> u64 {
    COMPACTION_TARGET_ON_DRAIN.load(std::sync::atomic::Ordering::Relaxed)
}

/// How many compaction target slabs were rolled inside the shard write hold since the process began.
pub fn compaction_rolls_under_guard() -> u64 {
    COMPACTION_ROLLS_UNDER_GUARD.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
thread_local! {
    /// The same count, for the calling thread only, so a test is not read by another test's pass.
    pub(crate) static ROLLS_UNDER_GUARD_ON_THIS_THREAD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Finishes that captured or walked the WHOLE SHARD inside the shard write hold: the image fallback
/// (`prepare_off_guard_publish`, a checkpoint capture) and the guarded finish (`finish_pass`). The
/// records-only finish -- the default -- takes neither: its last round's records are its commit.
/// Each one is a hold that grows with the store, so it is also reported to the capped hold count
/// at the shard's object count (`note_whole_shard_finish`).
pub(crate) static COMPACTION_WHOLE_SHARD_FINISHES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many compaction finishes captured or walked the whole shard under its write hold.
pub fn compaction_whole_shard_finishes() -> u64 {
    COMPACTION_WHOLE_SHARD_FINISHES.load(std::sync::atomic::Ordering::Relaxed)
}

/// How many MERGE passes needed the whole-shard image finish: a merge ran beside a log registration
/// the hint did not see. The hint asks a block's dirty flag, not its registration (the index names no
/// element beside a block), so a registration on a block that is no longer dirty gets through and shows here.
pub(crate) static MERGE_WHOLE_SHARD_FINISHES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The merge passes that paid a whole-shard finish.
pub fn merge_whole_shard_finishes() -> u64 {
    MERGE_WHOLE_SHARD_FINISHES.load(std::sync::atomic::Ordering::Relaxed)
}

#[cfg(test)]
thread_local! {
    /// The same count as `MERGE_WHOLE_SHARD_FINISHES`, for the calling thread only.
    pub(crate) static MERGE_WHOLE_SHARD_FINISHES_ON_THIS_THREAD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// The same count, for the calling thread only.
    pub(crate) static WHOLE_SHARD_FINISHES_ON_THIS_THREAD: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// A finish is about to capture or walk the whole shard inside its write hold: count it, and report
/// the hold to the capped hold count at the shard's object count, so a guard over hold sizes sees a
/// hold that grows with the store instead of the round's few elements. O(routing buckets).
fn note_whole_shard_finish(shard: &ShardState, visited: &crate::engine::shard_guard::EntriesVisited) {
    COMPACTION_WHOLE_SHARD_FINISHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    WHOLE_SHARD_FINISHES_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
    visited.add(
        shard
            .bucket_index
            .bucket_map
            .values()
            .map(|bucket| bucket.object_index.object_count() as u64)
            .sum(),
    );
}

fn pass_summary(shard_id: ShardId, pass: &SlicedPass, succeeded: bool) {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let on = *ON.get_or_init(|| {
        matches!(std::env::var("TS_COMPACTION_PHASE_TIMING").as_deref(), Ok("1") | Ok("true"))
    });
    if on || cfg!(test) {
        let pending = pass.pending_relocations.len();
        let complete = pass.records_failed == 0 && pending == 0
            && pass.records_written == pass.rewritten_block_refs;
        let summary = format!(
            "COMPACTION_PASS shard={shard_id} slices={} moved_refs={} drain_slabs={} records={} records_complete={complete} records_failed={} records_pending={pending} image_published={} rolls_under_guard={} whole_shard_finishes={} status={}",
            pass.slices,
            pass.rewritten_block_refs,
            pass.drain_block_slab_ids.len(),
            pass.records_written,
            pass.records_failed,
            pass.image_published,
            compaction_rolls_under_guard(),
            compaction_whole_shard_finishes(),
            if succeeded { "ok" } else { "error" },
        );
        if on {
            eprintln!("{summary}");
        }
        #[cfg(test)]
        PASS_SUMMARY.with(|receipt| receipt.replace(Some(summary)));
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static PASS_SUMMARY: std::cell::RefCell<Option<String>> = const {
        std::cell::RefCell::new(None)
    };
    pub(super) static FAIL_FINAL_RELOCATION_APPEND: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
    /// The test build's finish. `true`, as in release: a pass ends on its relocation records. A test
    /// of the image-writing finish opts in by setting it to `false` and restores `true` after.
    pub(super) static FINISH_WITHOUT_IMAGE: std::cell::Cell<bool> = const {
        std::cell::Cell::new(true)
    };
    /// PLANT: a merge waits on other objects' log registrations again, so it takes the image
    /// finish whenever any exist. The test that a merge ends on its records must go red with it.
    pub(super) static MERGE_FINISH_WAITS_ON_REGISTRATIONS_FOR_PLANT: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
    /// PLANT: a merge's relocation records are counted written but never appended. A reopen then
    /// finds the object on its old blocks, which the merge test must report.
    pub(super) static MERGE_RECORDS_NOT_APPENDED_FOR_PLANT: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
}

/// What one guarded step of a pass hands back: its result, or a finished pass whose image is to be
/// written once the shard guard is released.
enum SliceStep {
    Finished(Result<SliceProgress, Status>),
    PublishOffGuard(Box<OffGuardPublish>),
    /// A finished pass whose moves are all to be named by durable relocation records: no image is
    /// captured under the guard, and none is written unless a record could not be made durable.
    FinishWithoutImage(Box<SlicedPass>),
}

/// Whether a finish whose every move is on a durable relocation record skips the whole-shard image.
/// Tests run the release default (`true`); a test of the image-writing finish opts out.
#[cfg(not(test))]
fn finish_without_image_enabled() -> bool {
    true
}

#[cfg(test)]
fn finish_without_image_enabled() -> bool {
    FINISH_WITHOUT_IMAGE.with(std::cell::Cell::get)
}

/// Drains that ended because their slabs' live count reached zero, before the cursor walked every
/// bucket, so a test can tell that end from a full walk.
pub(crate) static DRAINS_ENDED_ON_THE_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    /// PLANT: a drain is taken as counted out while this many live blocks are still on its slabs.
    /// The test of the counted-out end must go red with it above zero.
    pub(super) static COUNTED_OUT_WITH_BLOCKS_LEFT_FOR_PLANT: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Whether the maintained per-slab tally shows no live block on any drain slab: O(drain slabs).
/// Never for a drain of log-resident addresses, which the tally keeps no count for.
fn drain_counted_out(shard: &ShardState, drain_block_slab_ids: &BTreeSet<u64>) -> bool {
    #[cfg(test)]
    let allowed = COUNTED_OUT_WITH_BLOCKS_LEFT_FOR_PLANT.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let allowed = 0;
    let tally = &shard.bucket_index.block_slab_live;
    tally.is_ready()
        && !drain_block_slab_ids
            .iter()
            .any(|id| crate::wal_record::is_wal_resident(*id))
        && drain_block_slab_ids
            .iter()
            .all(|slab| tally.tally(*slab).block_refs <= allowed)
}

/// Opts the calling thread into the IMAGE finish until dropped. The test build's default is the
/// release finish (records only); a test of the image-writing finish says so, on every thread
/// that runs a pass.
#[cfg(test)]
pub(super) struct ImageFinish;

#[cfg(test)]
impl ImageFinish {
    pub(super) fn opt_in() -> Self {
        FINISH_WITHOUT_IMAGE.with(|on| on.set(false));
        ImageFinish
    }
}

#[cfg(test)]
impl Drop for ImageFinish {
    fn drop(&mut self) {
        FINISH_WITHOUT_IMAGE.with(|on| on.set(true));
    }
}

/// A finished pass and the checkpoint captured for it under the guard: the image, the WAL anchor it
/// reflects, and the publication it must be written as.
struct OffGuardPublish {
    pass: SlicedPass,
    capture: state::checkpoint_capture::ShardCheckpointCapture,
    anchor: u64,
    publication: checkpoint_publication::CheckpointPublication,
    /// Log-resident container blocks this pass moved, with the placement the live shard held
    /// when they were chosen. Left out of the image; given up by the live shard only once the
    /// image is durable, and only if the placement is still that one.
    retire_containers: Vec<ContainerRetirement>,
    /// Whether the shard held registrations when the capture was taken. The registrations to retire
    /// are chosen from the capture after the guard is released (`publish_off_guard`), with the same
    /// rule and the same re-check as the containers.
    has_registrations: bool,
}

/// A log-resident container block a finish retires: its owner, its element, its folded key and
/// the placement the live shard held when the finish chose it (`None` when it held none).
struct ContainerRetirement {
    object_id: u64,
    element_name: String,
    key: u64,
    placement: Option<(u64, u64)>,
}

#[cfg(test)]
thread_local! {
    /// Runs after a finish's image is durable and before the live shard gives up its retirements.
    pub(super) static BEFORE_RETIRE_AFTER_PUBLISH: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine)>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static BEFORE_RELOCATION_INDEX: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine)>>> =
        const { std::cell::RefCell::new(None) };
    static OFF_GUARD_CAPTURED: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine, &SlicedPass)>>> =
        const { std::cell::RefCell::new(None) };
    static OFF_GUARD_BEFORE_ANCHOR: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine)>>> =
        const { std::cell::RefCell::new(None) };
    /// A record-only finish, after the barrier and before the last records are appended.
    pub(super) static NO_IMAGE_BEFORE_LAST_RECORD: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine)>>> =
        const { std::cell::RefCell::new(None) };
    /// A record-only finish, after the last records are durable and before the pin is released.
    pub(super) static NO_IMAGE_BEFORE_PIN_RELEASE: std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine)>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn no_image_hook(
    hook: &'static std::thread::LocalKey<std::cell::RefCell<Option<Box<dyn FnOnce(&TemporalEngine)>>>>,
    engine: &TemporalEngine,
) {
    if let Some(hook) = hook.with(|cell| cell.borrow_mut().take()) {
        hook(engine);
    }
}

/// Routing buckets one compaction round scans: the drain's per-round slot cap. A drain round moves
/// the live blocks out of the slabs being emptied, so it scans as many slots as a slab drain does
/// per round. A round takes whole buckets from the pass's persistent cursor, so a bucket is never
/// split across rounds.
pub(crate) const COMPACTION_ROUND_BUCKETS: usize = 500;

// A ROUND IS CAPPED BY ITS BUCKETS, ITS OBJECTS, AND ITS BYTES, WHICHEVER COMES FIRST:
// `COMPACTION_ROUND_BUCKETS` routing buckets, `COMPACTION_ROUND_OBJECTS` objects, and
// `COMPACTION_ROUND_BYTES` bytes to copy. The object cap is what keeps a round's install hold from
// growing with key density the way the bucket cap alone would let it: a bucket can hold many
// objects, so a round over dense buckets now stops on its objects before its buckets run out. A
// round of a few large objects still stops on bytes. Tests can still shrink the round with the
// per-thread object and block caps below, to make a small fixture take several rounds.

/// Objects a drain round takes before it stops, once its buckets have not already stopped it. A
/// round's cost should stay flat in key count rather than grow with how densely its buckets are
/// packed: without this cap, a round over dense buckets could take many more objects than one over
/// sparse buckets for the same number of buckets scanned. A bucket is still taken whole, so a round
/// can pass this cap by one bucket's objects -- the closest equivalent, since splitting a bucket
/// across rounds is not done.
pub(crate) const COMPACTION_ROUND_OBJECTS: usize = 500;

/// A compaction round also stops taking buckets once the blocks it will copy hold this many bytes,
/// whichever of the three caps is reached first: a round of a few large objects would otherwise copy
/// all of them inside one install. Counted over the blocks on drain slabs only -- the bytes the
/// round actually copies -- and, like the other caps, a bucket is taken whole, so a round can pass
/// it by one bucket's blocks.
pub(crate) const COMPACTION_ROUND_BYTES: u64 = 1024 * 1024;

#[cfg(test)]
thread_local! {
    /// A block cap for a test, so a fixture of a few thousand keys takes several rounds. No cap
    /// applies outside a test.
    pub(crate) static ROUND_BLOCKS_FOR_TEST: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// An object cap for a test. No cap applies outside a test.
    pub(crate) static ROUND_OBJECTS_FOR_TEST: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    pub(crate) static ROUND_BYTES_FOR_TEST: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// PLANT: a round ignores its bucket cap and stops on its bytes only.
    /// `a_round_planted_to_ignore_its_buckets_breaks_the_bound` must fail the bound with it on.
    pub(crate) static ROUND_IGNORES_ITS_BUCKETS_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// PLANT: a round ignores its object cap and stops on its buckets and bytes only.
    /// `a_round_planted_to_ignore_its_objects_breaks_the_bound` must fail the bound with it on.
    pub(crate) static ROUND_IGNORES_ITS_OBJECTS_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn round_byte_cap() -> u64 {
    #[cfg(test)]
    if let Some(cap) = ROUND_BYTES_FOR_TEST.with(|cap| cap.get()) {
        return cap;
    }
    COMPACTION_ROUND_BYTES
}

fn round_object_cap() -> usize {
    #[cfg(test)]
    if let Some(cap) = ROUND_OBJECTS_FOR_TEST.with(|cap| cap.get()) {
        return cap.max(1);
    }
    COMPACTION_ROUND_OBJECTS
}

fn round_block_cap() -> usize {
    #[cfg(test)]
    if let Some(cap) = ROUND_BLOCKS_FOR_TEST.with(|cap| cap.get()) {
        return cap.max(1);
    }
    usize::MAX
}

/// The two index items a relocation record carries for one moved block, and its element name: the
/// block named at its old address and at its new one. Built from the block's own parts, the same
/// way the write path builds an item, so the record names it exactly as the index does.
fn relocation_pair(
    shard_id: ShardId,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    moved: &super::compaction::MovedBlock,
) -> (crate::index_log::IndexItem, crate::index_log::IndexItem, String) {
    let routing_bucket = block_routing_bucket(&moved.object_key, start_routing_bucket, end_routing_bucket);
    let object_id = stable_block_object_id(shard_id, &moved.model_id, &moved.object_key);
    let item = |address: &crate::block_store::ElementEntry| crate::index_log::IndexItem {
        kind: crate::index_log::IndexItemKind::Block,
        routing_bucket,
        block_ref_key: crate::index_log::block_ref_key_from_parts(
            &moved.model_id,
            &moved.object_key,
            None,
            address.block_slab_id(),
            address.offset(),
            address.length(),
            address.block_id().unwrap_or_default(),
            address.generation().unwrap_or_default(),
        ),
        object_key: std::sync::Arc::from(moved.object_key.as_str()),
        model_id: moved.model_id.clone(),
        object_id,
        deleted: false,
        entry: Some(address.clone()),
    };
    (item(&moved.old), item(&moved.new), moved.element_name.clone().unwrap_or_default())
}

/// One shard's pass in flight. Memory only: a restart starts a new pass, which is safe because a
/// pass only moves blocks that are still on a drain slab.
#[derive(Debug)]
pub(crate) struct SlicedPass {
    target_block_slab_id: u64,
    drain_block_slab_ids: BTreeSet<u64>,
    /// Every slab the durable index may name when the pass began.
    pre_round_slabs: std::sync::Arc<BTreeSet<u64>>,
    /// Keys still to move, the next ones at the end. Used only by a pass that could not take the
    /// bucket cursor (see `by_bucket`).
    remaining_keys: Vec<crate::engine::state::ModelKey>,
    /// THE CURSOR PASS. When the per-slab tally is ready and no bucket is released, the pass names no
    /// key up front: each slice walks the next buckets after `bucket_cursor`, picks the keys that own
    /// a block on a drain slab, validates those buckets' ownership and moves the keys. Setup is then
    /// O(slabs), not O(shard), and a restart of the pass resumes from a bucket id, not a key list.
    by_bucket: bool,
    bucket_cursor: Option<u32>,
    buckets_exhausted: bool,
    /// Container blocks that were in the log before a slice moved them, and the placement each had
    /// then. The finish retires a registration only if it is still that placement.
    retired_container_wal_blocks: Vec<(u64, String)>,
    wal_placements_seen: HashMap<u64, (u64, u64)>,
    /// Every block a slice moved that the log was holding, any address kind, with the placement it
    /// had at that slice. The finish passes on the ones whose placement is still that one.
    relocated_wal_blocks: Vec<super::compaction::RelocatedWalBlock>,
    rewritten_block_refs: usize,
    /// Bytes of the blocks this pass installed at a new address: what `relocate_slab_step` stops on.
    moved_bytes: u64,
    /// Slices run so far; read only by the per-pass summary line.
    slices: usize,
    /// Relocation records (old item, new item, element name) for the blocks moved since the last
    /// flush. Made durable, blocks first, by [`TemporalEngine::flush_relocation_records`].
    pending_relocations: Vec<(crate::index_log::IndexItem, crate::index_log::IndexItem, String)>,
    /// Counts of relocation pairs whose batch committed or failed.
    records_written: usize,
    records_failed: usize,
    image_published: bool,
    bytes_written_before_relocation: u64,
    /// The blocks a per-object merge folds, `(slab, offset)`; `None` for a relocation pass.
    merge_blocks: Option<HashSet<(u64, u64)>>,
}

pub(crate) type PassSlot = Arc<Mutex<Option<SlicedPass>>>;

/// Visit every string and container element of `keys`, handing each one's model, object key, element
/// name and address to `visit`. A string's address is written back only when `visit` changed it.
fn visit_slice_elements(
    shard: &mut ShardState,
    keys: &HashSet<crate::engine::state::ModelKey>,
    visit: &mut dyn FnMut(&str, &str, Option<String>, &mut crate::block_store::ElementEntry),
) {
    for key in keys {
        if let Some(mut address) = shard.string_address(key) {
            let before = address.clone();
            visit("string", key, None, &mut address);
            if address != before {
                if let Some(row) = shard.string_row_mut(key) {
                    row.set_address(&address);
                }
            }
        }
    }
    let _ = shard.bucket_index.hashes.try_visit_element_values_mut(Some(keys), |key, mut fields| {
        for (field, address) in fields.iter_mut() {
            let element = ContainerElementRef::bytes(field.as_bytes(), address).element_name("hash");
            visit("hash", key, element, address);
        }
        Ok::<(), Status>(())
    });
    let _ = shard.bucket_index.zsets.try_visit_element_values_mut(Some(keys), |key, mut members| {
        for (member, entry) in members.iter_mut() {
            let element = ContainerElementRef::prefixed(entry.0.to_be_bytes(), member, &mut entry.1)
                .element_name("zset");
            visit("zset", key, element, &mut entry.1);
        }
        Ok::<(), Status>(())
    });
    let _ = shard.bucket_index.lists.try_visit_element_values_mut(Some(keys), |key, mut elements| {
        for (sequence, address) in elements.iter_mut() {
            let element = ContainerElementRef::inline(
                (*sequence as u64).wrapping_sub(i64::MIN as u64).to_be_bytes(),
                address,
            )
            .element_name("list");
            visit("list", key, element, address);
        }
        Ok::<(), Status>(())
    });
    let _ = shard.bucket_index.sets.try_visit_element_values_mut(Some(keys), |key, mut members| {
        for (member, address) in members.iter_mut() {
            let element = ContainerElementRef::bytes(member, address).element_name("set");
            visit("set", key, element, address);
        }
        Ok::<(), Status>(())
    });
    visit_unkeyed_elements(shard, keys, &mut |model, key, element, address| visit(model, key, element, address));
}

/// The series, control-state and context blocks of `keys`, each handed to `visit` with the model and
/// object key its moves are recorded under -- the same names the relocation of these arms has always
/// used, so a record names the block exactly as before. A series block is shared by every point it
/// holds, so `visit` sees its address once per point. An address is written back only when `visit`
/// changed it.
fn visit_unkeyed_elements(
    shard: &mut ShardState,
    keys: &HashSet<crate::engine::state::ModelKey>,
    visit: &mut dyn FnMut(&'static str, &str, Option<String>, &mut crate::block_store::ElementEntry),
) {
    use crate::engine::timestamped_series::{TimestampedSeries, TimestampedSeriesWrite};
    macro_rules! series_arm {
        ($model:expr, $table:expr) => {
            let _ = super::visit_compaction_objects($table, Some(keys), |key, series| {
                for (_, address) in series.points_mut() {
                    visit($model, key, None, address);
                }
                Ok(())
            });
        };
    }
    series_arm!("feature", shard.features_mut());
    series_arm!("context_event", shard.context_events_mut());
    series_arm!("context_index", shard.context_indexes_mut());
    series_arm!("context_audit", shard.context_audits_mut());
    series_arm!("context_child", shard.context_children_mut());
    series_arm!("context_summary", shard.context_summaries_mut());
    series_arm!("context_compression", shard.context_compressions_mut());
    for key in keys {
        shard.with_control_state_block_mut(key, |record| {
            let mut address = record.address();
            let before = address.clone();
            visit("control_state", key, None, &mut address);
            if address != before {
                record.set_address(&address);
            }
        });
    }
    let _ = super::visit_compaction_addresses(shard.context_nodes_mut(), Some(keys), |key, address| {
        visit("context_node", key, None, address);
        Ok(())
    });
    // AN ENTITY IS NAMED BY ITS PER-ENTITY KEY, `<collection>:<entity>`, as the write path files it;
    // the map is keyed by the collection. Only the canonical numeric spelling names an entity.
    for key in keys {
        let Some((collection, encoded_entity)) = key.rsplit_once(':') else { continue };
        let Ok(entity) = encoded_entity.parse::<u64>() else { continue };
        if entity.to_string() != encoded_entity {
            continue;
        }
        let Some(series) = shard.context_entities_mut().get_mut(collection) else { continue };
        let Some(mut address) = TimestampedSeries::get(series, entity).cloned() else { continue };
        let before = address.clone();
        visit("context_entity", key, None, &mut address);
        if address != before {
            TimestampedSeriesWrite::set(series, entity, address);
        }
    }
}

/// Install, under the shard guard, the moves a round copied without it: PER OBJECT, ALL OR NOTHING.
///
/// An object's moves are installed only if EVERY block of it the round copied is still at the
/// address it was copied from. If a writer rewrote any one of them meanwhile (or deleted it, or
/// another stage moved it), none of that object's moves is installed: its blocks stay where they
/// are for a later round, and its copies are left on the target slab with nothing pointing at them.
/// An object is never left half on its old blocks and half on its new ones by a round.
///
/// A rejected move gives back its counts (`CompactionRewriteStats::reject_move`), so only installed
/// moves become relocation records. A read that failed during the copy for a block no element of
/// these keys holds any more is a dropped move, not an unreadable block.
fn install_copied_moves(
    shard_id: ShardId,
    shard: &mut ShardState,
    keys: &HashSet<crate::engine::state::ModelKey>,
    stats: &mut CompactionRewriteStats,
) {
    let unreadable = std::mem::take(&mut stats.unreadable_addresses);
    let moved = std::mem::take(&mut stats.moved);
    // AN ELEMENT MAY HAVE SEVERAL MOVES: a series object's blocks all carry the element name `None`,
    // and a series block is visited once for every point it holds. So the moves are listed per
    // element, and a visited address picks the move that was copied from it. The index BORROWS its
    // keys from `moved`: this runs inside the shard write guard, and an owned key cost three string
    // copies per move to build and two more per visited element to look up.
    let mut index: HashMap<(&str, &str, Option<&str>), Vec<usize>> = HashMap::new();
    for (at, block) in moved.iter().enumerate() {
        index
            .entry((
                block.model_id.as_str(),
                block.object_key.as_str(),
                block.element_name.as_deref(),
            ))
            .or_default()
            .push(at);
    }
    // CHECK: is each copied block still where it was copied from?
    let mut still_old = vec![false; moved.len()];
    let mut current: HashSet<crate::block_store::ElementEntry> = HashSet::new();
    visit_slice_elements(shard, keys, &mut |model, key, element, address| {
        current.insert(address.clone());
        if let Some(candidates) = index.get(&(model, key, element.as_deref())) {
            for &at in candidates {
                if *address == moved[at].old {
                    still_old[at] = true;
                }
            }
        }
    });
    let mut intact: HashMap<(String, String), bool> = HashMap::new();
    for (at, block) in moved.iter().enumerate() {
        *intact
            .entry((block.model_id.clone(), block.object_key.clone()))
            .or_insert(true) &= still_old[at];
    }
    #[cfg(test)]
    let (check, per_object) = (
        INSTALL_CHECK.with(|cell| cell.get()),
        INSTALL_PER_OBJECT.with(|cell| cell.get()),
    );
    #[cfg(not(test))]
    let (check, per_object) = (true, true);
    let install = |at: usize| -> bool {
        if !check {
            return true;
        }
        if per_object {
            intact
                .get(&(moved[at].model_id.clone(), moved[at].object_key.clone()))
                .copied()
                .unwrap_or(false)
        } else {
            still_old[at]
        }
    };
    // INSTALL, in the same hold as the check, so nothing can change in between.
    let mut applied = vec![false; moved.len()];
    visit_slice_elements(shard, keys, &mut |model, key, element, address| {
        let Some(candidates) = index.get(&(model, key, element.as_deref())) else {
            return;
        };
        // The move copied from this address. With the check off (a test control), an element with one
        // move takes it whatever it holds now: that is the lost write the control must be able to see.
        let found = candidates
            .iter()
            .copied()
            .find(|&at| *address == moved[at].old)
            .or_else(|| (!check && candidates.len() == 1).then(|| candidates[0]));
        if let Some(at) = found {
            if install(at) {
                *address = moved[at].new.clone();
                applied[at] = true;
            }
        }
    });
    // The index borrows from `moved`, which the loop below consumes.
    drop(index);
    let object_was_intact = |block: &super::compaction::MovedBlock| {
        intact
            .get(&(block.model_id.clone(), block.object_key.clone()))
            .copied()
            .unwrap_or(false)
    };
    for (at, block) in moved.into_iter().enumerate() {
        if applied[at] {
            debug_assert!(
                !check || !per_object || object_was_intact(&block),
                "a move of an object with a changed block was installed: {} {}",
                block.model_id,
                block.object_key
            );
            stats.moved.push(block);
        } else {
            #[cfg(test)]
            REJECTED_MOVES.with(|count| count.set(count.get() + 1));
            stats.reject_move(shard_id, &block);
        }
    }
    let replaced = unreadable.iter().filter(|address| !current.contains(*address)).count();
    stats.forgive_unreadable(replaced);
    let still_unreadable = unreadable.into_iter().filter(|address| current.contains(address));
    stats.unreadable_addresses.extend(still_unreadable);
}

#[cfg(test)]
thread_local! {
    /// Whether the install step compares the current address with the copied one. Switched off only
    /// by the test that proves the comparison is what keeps a concurrent write.
    pub(crate) static INSTALL_CHECK: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    /// Whether the install step installs an object's moves all or nothing. Switched off only by the
    /// test that proves the per-object rule is what keeps a half-moved object out.
    pub(crate) static INSTALL_PER_OBJECT: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    /// Copied moves the install step rejected on this thread.
    pub(crate) static REJECTED_MOVES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// Called with the engine at each slice boundary, with no guard held.
    static SLICE_BOUNDARY: std::cell::RefCell<Option<Box<dyn FnMut(&TemporalEngine)>>> =
        std::cell::RefCell::new(None);
}

/// Install (or clear) the callback run between slices of the passes this thread drives.
#[cfg(test)]
pub(crate) fn set_slice_boundary_for_test(hook: Option<Box<dyn FnMut(&TemporalEngine)>>) {
    SLICE_BOUNDARY.with(|cell| *cell.borrow_mut() = hook);
}

#[cfg(test)]
thread_local! {
    /// Called with the engine inside each slice, after its blocks are copied and before their new
    /// addresses are installed, with no shard guard held.
    static SLICE_COPIED: std::cell::RefCell<Option<Box<dyn FnMut(&TemporalEngine)>>> =
        std::cell::RefCell::new(None);
}

/// Install (or clear) the callback run between each slice's copy and its install, for the passes
/// this thread drives. Readers running then see every element of the slice at its OLD address.
#[cfg(test)]
pub(crate) fn set_slice_copied_for_test(hook: Option<Box<dyn FnMut(&TemporalEngine)>>) {
    SLICE_COPIED.with(|cell| *cell.borrow_mut() = hook);
}

#[cfg(test)]
thread_local! {
    /// Called with the engine inside a slice, after its keys are chosen and before their blocks
    /// are copied, with no shard guard held.
    static SLICE_COPY: std::cell::RefCell<Option<Box<dyn FnMut(&TemporalEngine)>>> =
        std::cell::RefCell::new(None);
}

/// Install (or clear) the callback run inside each slice between choosing its keys and copying
/// their blocks.
#[cfg(test)]
#[cfg(test)]
thread_local! {
    /// Runs on the slicing thread right before a pass rolls its target slab outside the guard.
    pub(crate) static BEFORE_PASS_ROLL: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_slice_copy_for_test(hook: Option<Box<dyn FnMut(&TemporalEngine)>>) {
    SLICE_COPY.with(|cell| *cell.borrow_mut() = hook);
}

#[cfg(test)]
mod pass_lookup_tests {
    use super::*;
    use std::sync::{mpsc, Barrier};
    use std::time::Duration;

    fn engine(dir: &std::path::Path) -> TemporalEngine {
        TemporalEngine::with_local_dirs(1 << 20, dir.join("cache"), dir.join("blocks"), dir.join("indexes"))
    }

    #[test]
    fn a_published_pass_lookup_does_not_wait_for_directory_publication_or_a_peer_pass() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        let first = engine.pass_slot(1);
        let expected = engine.pass_slot(2);
        let _first_busy = first.lock().unwrap();
        std::thread::scope(|scope| {
            let publication = engine.compaction_passes.hold_writer_for_test();
            let (tx, rx) = mpsc::channel();
            let expected = Arc::clone(&expected);
            let engine = &engine;
            let worker = scope.spawn(move || {
                let slot = engine.pass_slot(2);
                let ready = slot.try_lock().is_ok();
                tx.send((Arc::ptr_eq(&slot, &expected), ready)).unwrap();
            });
            assert_eq!(rx.recv_timeout(Duration::from_secs(3)).unwrap(), (true, true));
            drop(publication);
            worker.join().unwrap();
        });
    }

    #[test]
    fn a_peer_unload_finishes_while_pass_directory_publication_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        engine.load_shard(1);
        engine.load_shard(2);
        assert!(engine.shards.with_state(2, |state| state.is_some()));
        let first = engine.pass_slot(1);
        let _first_busy = first.lock().unwrap();
        std::thread::scope(|scope| {
            let publication = engine.compaction_passes.hold_writer_for_test();
            let (tx, rx) = mpsc::channel();
            let engine = &engine;
            let worker = scope.spawn(move || {
                let reply = engine.unload_shard_with(crate::control::UnloadShardRequest { shard_id: 2 });
                tx.send((reply.status.ok, engine.shards.with_state(2, |state| state.is_none()))).unwrap();
            });
            assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), (true, true));
            drop(publication);
            worker.join().unwrap();
        });
        assert!(engine.shards.with_state(1, |state| state.is_some()));
    }

    #[test]
    fn racing_first_pass_lookups_publish_one_shared_same_id_gate() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        let start = Barrier::new(9);
        let slots = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8).map(|_| {
                let engine = &engine;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    engine.pass_slot(77)
                })
            }).collect();
            start.wait();
            workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
        });
        let published = engine.pass_slot(77);
        assert!(slots.iter().all(|slot| Arc::ptr_eq(slot, &published)));
        assert_eq!(engine.compaction_passes.read().unwrap().len(), 1);
    }

    #[test]
    fn unload_reload_keeps_the_original_same_id_pass_gate() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        engine.load_shard(1);
        let original = engine.pass_slot(1);
        engine.unload_shard(1);
        assert!(engine.shards.with_state(1, |state| state.is_none()));
        assert!(Arc::ptr_eq(&original, &engine.pass_slot(1)));
        engine.load_shard(1);
        assert!(engine.shards.with_state(1, |state| state.is_some()));
        assert!(Arc::ptr_eq(&original, &engine.pass_slot(1)));
    }

    #[test]
    fn a_poisoned_pass_is_not_replaced_by_lookup_and_does_not_poison_its_peer() {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine(dir.path());
        let original = engine.pass_slot(1);
        let copied = Arc::clone(&original);
        assert!(std::thread::spawn(move || {
            let _guard = copied.lock().unwrap();
            panic!("leave this pass poisoned");
        }).join().is_err());
        let looked_up = engine.pass_slot(1);
        assert!(Arc::ptr_eq(&original, &looked_up));
        assert!(looked_up.lock().is_err());
        assert!(engine.pass_slot(2).lock().is_ok());
    }
}

impl TemporalEngine {
    pub(in crate::engine) fn pass_slot(&self, shard_id: ShardId) -> PassSlot {
        if let Some(slot) = self.compaction_passes.get(shard_id) {
            return slot;
        }
        self.compaction_passes.update(|passes| {
            Arc::clone(passes.entry(shard_id).or_default())
        })
    }

    /// Whether a sliced pass is in flight on this shard, for a caller that steps one.
    #[cfg(test)]
    pub(crate) fn compaction_pass_in_flight(&self, shard_id: ShardId) -> bool {
        self.sliced_pass_active(shard_id)
    }

    /// Whether a full promote scan has already confirmed this shard's bucket index in step with its
    /// model maps AND the write path keeps it so: the same test the per-command scan uses to skip
    /// itself (`flat_append` and `promote_scan_done`). `promote_scan_done` is not serialized, so a
    /// freshly loaded shard answers `false` until its first command pays one scan; a compaction that
    /// meets such a shard still walks, as before.
    fn bucket_index_is_confirmed_authoritative(&self, shard: &ShardState) -> bool {
        self.wal_store.flat_append() && shard.promote_scan_done
    }

    /// ONE STEP OF MOVING ONE SLAB'S LIVE BLOCKS OFF IT, for the slab-collection stage.
    ///
    /// The stage picks the victim (the lowest-utility sealed slab), owns its gate, and quarantines
    /// or purges the slab; this only moves. Each call examines at most `max_slots` routing buckets
    /// and stops after the bucket on which the pass's moved bytes reached `max_bytes`, checked after
    /// every bucket as a scan checks after every slot. The moved blocks go to the slab the shard's
    /// writer is filling, so nothing is sealed early.
    ///
    /// The pass itself (target, pinned slabs, pending relocation records, bucket cursor) is kept in
    /// the shard's pass slot, so a step resumes where the last one stopped; `cursor` mirrors the
    /// bucket cursor for the caller. `complete` is set only once the pass has published: every
    /// relocation record for a moved block is durable, so the caller may quarantine the slab. A
    /// pass for another slab still in flight answers incomplete with nothing examined.
    pub(crate) fn relocate_slab_step(
        &self,
        shard_id: ShardId,
        slab: u64,
        cursor: &mut RelocateCursor,
        max_slots: usize,
        max_bytes: u64,
    ) -> Result<RelocateStep, Status> {
        let drain = BTreeSet::from([slab]);
        if let Ok(pass) = self.pass_slot(shard_id).try_lock() {
            if pass.as_ref().is_some_and(|pass| pass.drain_block_slab_ids != drain) {
                return Ok(RelocateStep::default());
            }
        }
        let moved_before = self.pass_moved_bytes(shard_id);
        let mut step = RelocateStep::default();
        while step.examined_slots < max_slots.max(1) {
            let progress = self.compact_shard_blocks_slice(shard_id, &drain, 1)?;
            step.examined_slots += 1;
            match progress {
                SliceProgress::Done => {
                    // The finish published and cleared the pass: its bytes were counted by the
                    // slices before it.
                    step.complete = true;
                    *cursor = RelocateCursor::default();
                    break;
                }
                SliceProgress::More => {
                    let (after_bucket, moved) = self.pass_progress(shard_id);
                    cursor.after_bucket = after_bucket;
                    step.moved_bytes = moved.saturating_sub(moved_before);
                    if step.moved_bytes >= max_bytes {
                        break;
                    }
                }
            }
        }
        Ok(step)
    }

    /// The pass's bucket cursor and the bytes it has moved, or `(None, 0)` with no pass in flight.
    fn pass_progress(&self, shard_id: ShardId) -> (Option<u32>, u64) {
        self.pass_slot(shard_id)
            .lock()
            .expect("compaction pass lock poisoned")
            .as_ref()
            .map(|pass| (pass.bucket_cursor, pass.moved_bytes))
            .unwrap_or((None, 0))
    }

    fn pass_moved_bytes(&self, shard_id: ShardId) -> u64 {
        self.pass_progress(shard_id).1
    }

    /// MERGE ONE OBJECT'S CHOSEN BLOCKS INTO AS FEW AS ITS ELEMENTS FIT. The elements those blocks
    /// hold are read and re-batched (at most [`super::engine_compaction::CONTAINER_BATCH_ELEMENT_CAP`]
    /// elements, chunked to the block target) onto the slab the shard's writer is filling, and the
    /// index is swapped only where an element still names the block it was read from -- the
    /// slice's copy and install, with its staleness check, so a write that lands meanwhile wins. The
    /// pass publishes its relocation records before it returns.
    ///
    /// Returns `false` without doing anything when another pass holds the shard (a slab is being
    /// emptied), when the bucket index is not yet confirmed authoritative, or when fewer than two
    /// blocks were named.
    pub(crate) fn merge_object_blocks(&self, shard_id: ShardId, candidate: &MergeCandidate) -> Result<bool, Status> {
        if candidate.blocks.len() < 2 {
            return Ok(false);
        }
        let blocks: HashSet<(u64, u64)> = candidate
            .blocks
            .iter()
            .map(|address| (address.block_slab_id(), address.offset()))
            .collect();
        let drain: BTreeSet<u64> = candidate.blocks.iter().map(|address| address.block_slab_id()).collect();
        let (_, target_block_slab_id) = self.pass_target_slab(shard_id, false)?;
        {
            let slot = self.pass_slot(shard_id);
            let Ok(mut slot) = slot.try_lock() else {
                return Ok(false);
            };
            if slot.is_some() {
                return Ok(false);
            }
            let bytes_written_before_relocation = self.block_store.compaction_write_baseline();
            let pass = self.shards.with_state(shard_id, |shard| {
                let shard = shard?;
                if !self.bucket_index_is_confirmed_authoritative(shard) {
                    return None;
                }
                // The slabs the durable index may name while the merge is unpublished: the tally's
                // live slabs and every slab the store holds, as a pass pins them.
                let pre_round_slabs = shard.bucket_index.block_slab_live.compaction_pins(&self.block_store);
                Some(SlicedPass {
                    target_block_slab_id,
                    drain_block_slab_ids: drain.clone(),
                    pre_round_slabs,
                    remaining_keys: vec![candidate.object_key.clone()],
                    by_bucket: false,
                    bucket_cursor: None,
                    buckets_exhausted: true,
                    retired_container_wal_blocks: Vec::new(),
                    wal_placements_seen: HashMap::new(),
                    relocated_wal_blocks: Vec::new(),
                    rewritten_block_refs: 0,
                    moved_bytes: 0,
                    slices: 0,
                    pending_relocations: Vec::new(),
                    records_written: 0,
                    records_failed: 0,
                    image_published: false,
                    bytes_written_before_relocation,
                    merge_blocks: Some(blocks.clone()),
                })
            });
            let Some(pass) = pass else {
                return Ok(false);
            };
            self.compaction_rounds
                .write()
                .expect("compaction round lock poisoned")
                .insert(shard_id, (target_block_slab_id, target_block_slab_id));
            self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
            *slot = Some(pass);
        }
        loop {
            match self.compact_shard_blocks_slice(shard_id, &drain, 1)? {
                SliceProgress::Done => return Ok(true),
                SliceProgress::More => {}
            }
        }
    }

    /// ONE STEP OF THE PER-OBJECT MERGE SCAN: at most `max_objects` objects from `cursor`, read under
    /// the shard READ guard with no block read. The scan walks each bucket's owners, so it looks at
    /// objects and not at their blocks. An object whose homes hold fewer than two refs has at most one
    /// block and is passed over before anything is allocated for it. Only a container object with
    /// two or more refs gets its distinct blocks in the bucket resolved, oldest first, and passed
    /// through [`size_tiered_merge_hint`]. An object the hint picks is returned with the blocks to
    /// merge. The cursor wraps to the start once the buckets run out, as a slot iterator is renewed
    /// when its scan ends.
    ///
    /// Strings and series are never candidates: a string is one block, and series blocks are packed
    /// by their own chunker. An object with a block still held only by the write log is skipped.
    ///
    /// WITHOUT THE OWNERS INDEX (it is derived, and optional) the step falls back to walking whole
    /// buckets, `max_objects` of them, as it did before the index existed.
    pub(crate) fn merge_scan_step(
        &self,
        shard_id: ShardId,
        cursor: &mut MergeScanCursor,
        max_objects: usize,
    ) -> MergeScan {
        let mut scan = MergeScan::default();
        if max_objects == 0 {
            return scan;
        }
        self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return;
            };
            #[cfg(test)]
            let walk_buckets = MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let walk_buckets = false;
            match shard.bucket_index.bucket_owners.get() {
                Some(owners) if !walk_buckets => merge_scan_owners(shard, owners, cursor, max_objects, &mut scan),
                _ => merge_scan_by_bucket_walk(shard, cursor, max_objects, &mut scan),
            }
        });
        scan
    }
}

#[cfg(test)]
thread_local! {
    /// PLANT: the merge scan walks whole buckets (every block of every object) even with the owners
    /// index present. The cost guard of the object scan must go red with it set.
    pub(super) static MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The object scan: the owners of each bucket from the cursor's position, `budget` of them at most.
fn merge_scan_owners(
    shard: &ShardState,
    owners: &super::bucket_owners::BucketOwners,
    cursor: &mut MergeScanCursor,
    budget: usize,
    scan: &mut MergeScan,
) {
    let mut position = cursor.clone();
    let mut buckets = owners.from_bucket(position.bucket);
    let mut offered = std::collections::HashSet::<&str>::new();
    // Reset buckets can retain an empty owner list. Charge those visits
    // independently so a sparse range cannot consume a whole shard in one tick.
    while scan.examined_objects < budget && scan.examined_buckets < budget {
        let Some((routing_bucket, list)) = buckets.next() else {
            position = MergeScanCursor::default();
            scan.wrapped = true;
            break;
        };
        if position.bucket != Some(routing_bucket) {
            position = MergeScanCursor { bucket: Some(routing_bucket), next_owner: 0 };
            scan.examined_buckets += 1;
        }
        while scan.examined_objects < budget && position.next_owner < list.len() {
            let Some((kind, key)) = list.get(position.next_owner) else { break };
            position.next_owner += 1;
            scan.examined_objects += 1;
            if !MERGE_KINDS.contains(&kind.as_str()) || offered.contains(key.as_ref()) {
                continue;
            }
            if let Some(candidate) = merge_candidate_of(shard, routing_bucket, kind, key) {
                offered.insert(key.as_ref());
                scan.candidates.push(candidate);
            }
        }
    }
    *cursor = position;
}

#[cfg(test)]
thread_local! {
    /// PLANT: the merge hint offers an object whose blocks still hold log registrations, as it did
    /// before it asked. The guard that a registered object gets no candidate must go red with it set.
    pub(super) static MERGE_HINT_IGNORES_REGISTRATIONS_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Whether the merge hint has any registration to ask about: the shard holds one, and the plant is off.
fn merge_checks_registrations(shard: &ShardState) -> bool {
    #[cfg(test)]
    if MERGE_HINT_IGNORES_REGISTRATIONS_FOR_PLANT.with(std::cell::Cell::get) {
        return false;
    }
    !shard.wal_resident_blocks.is_empty()
}

/// One container object's merge candidate in one bucket, read from the object's own refs.
fn merge_candidate_of(
    shard: &ShardState,
    routing_bucket: u32,
    kind: crate::engine::storage_bucket_internals::StoredModelKind,
    key: &Arc<str>,
) -> Option<MergeCandidate> {
    let index = &shard.bucket_index;
    // Every home that can hold the object's refs, as the identity walk reads them.
    let slot = index
        .objects
        .get(&kind)
        .and_then(|table| table.get_key_value(&**key))
        .and_then(|(_, slot)| slot.refs());
    let looked_up = index.object_block_lookup.get(kind.as_str(), key);
    let recorded = match kind.as_str() {
        "hash" => index.hashes.refs(key),
        "set" => index.sets.refs(key),
        "zset" => index.zsets.refs(key),
        "list" => index.lists.refs(key),
        _ => None,
    };
    let homes = [slot, looked_up, recorded];
    // PASSED OVER BEFORE ANYTHING IS ALLOCATED: fewer than two refs is at most one block, and one
    // block has nothing to merge with.
    if homes.iter().flatten().map(|refs| refs.len()).sum::<usize>() < 2 {
        return None;
    }
    let bucket = index.bucket_map.get(&routing_bucket)?;
    // A BLOCK NOT YET DUMPED IS NOT MERGED. While the shard holds a log registration, a block whose items
    // no dump has taken out of the log may be one of them; the index names no element beside a block, so
    // the block's own flag is the question asked, NOT the registration. LIMITATION: a registration left on
    // a block that is no longer dirty is not seen. Its merge is still correct (it takes the whole-shard
    // image finish) and costs the latency this check removes; `merge_whole_shard_finishes` counts those.
    // When the shard holds no registration the check is skipped.
    let registrations = merge_checks_registrations(shard);
    // The shard guard covers selection. Only selected addresses escape.
    let mut blocks = Vec::new();
    for refs in homes.into_iter().flatten() {
        for block_ref in refs.iter() {
            if block_ref.routing_bucket != routing_bucket {
                continue;
            }
            let Some(block) = bucket.block_index.get(&block_ref.block_ref_key) else {
                continue;
            };
            if block.deleted() || !MERGE_KINDS.contains(&block.model_id().as_str()) {
                continue;
            }
            if registrations && block.dirty() {
                return None;
            }
            let slab = block.address.block_slab_id();
            let in_log = block.log_backed() || crate::wal_record::is_wal_resident(slab);
            if in_log {
                return None;
            }
            blocks.push(&block.address);
        }
    }
    blocks.sort_by_key(|entry| (entry.block_slab_id(), entry.offset()));
    blocks.dedup_by_key(|entry| (entry.block_slab_id(), entry.offset()));
    let (picked, remove_tombstone) =
        merge_tier_by(&blocks, next_merge_pick(), |entry| (entry.length(), false))?;
    let chosen = blocks[picked].iter().copied().cloned().collect();
    Some(MergeCandidate { object_key: Arc::clone(key), blocks: chosen, remove_tombstone })
}

/// THE BUCKET WALK, for a shard without the owners index: whole buckets after the cursor's bucket,
/// `max_buckets` of them, every block of every object materialized and grouped by object.
fn merge_scan_by_bucket_walk(
    shard: &ShardState,
    cursor: &mut MergeScanCursor,
    max_buckets: usize,
    scan: &mut MergeScan,
) {
    let mut after = cursor.bucket;
    let mut remaining = shard.bucket_index.bucket_map.range_after(after);
    while scan.examined_buckets < max_buckets {
        let Some((routing_bucket, bucket)) = remaining.next()
        else {
            after = None;
            scan.wrapped = true;
            break;
        };
        after = Some(*routing_bucket);
        scan.examined_buckets += 1;
        // One ordered map holds both the hint inputs and the address to install.
        type Blocks = BTreeMap<(u64, u64), (u64, bool, crate::block_store::ElementEntry)>;
        let mut objects: BTreeMap<Arc<str>, Blocks> = BTreeMap::new();
        // Objects with a block no dump has taken out of the log, while the shard holds a registration: not offered.
        let mut registered: BTreeSet<Arc<str>> = BTreeSet::new();
        let check_registrations = merge_checks_registrations(shard);
        storage_bucket_internals::visit_owned_bucket_live_block_entries(
            shard,
            routing_bucket,
            bucket,
            |entry| {
                if !MERGE_KINDS.contains(&entry.kind.as_str()) || entry.deleted {
                    return;
                }
                if check_registrations && entry.dirty {
                    registered.insert(entry.object_key.clone());
                }
                let slab = entry.address.block_slab_id();
                let at = (slab, entry.address.offset());
                let in_log = entry.log_backed || crate::wal_record::is_wal_resident(slab);
                let length = entry.address.length();
                objects.entry(entry.object_key).or_default().entry(at)
                    .and_modify(|block| block.1 |= in_log)
                    .or_insert((length, in_log, entry.address));
            },
        );
        for (object_key, blocks) in objects {
            if registered.contains(&object_key) {
                continue;
            }
            let ordered: Vec<_> = blocks.values().map(|block| (block.0, block.1)).collect();
            let Some((picked, remove_tombstone)) = size_tiered_merge_hint(&ordered, next_merge_pick()) else {
                continue;
            };
            // The selected tier is contiguous and ordered oldest first.
            let chosen = blocks
                .into_values()
                .skip(picked[0])
                .take(picked.len())
                .map(|block| block.2)
                .collect();
            scan.candidates.push(MergeCandidate { object_key, blocks: chosen, remove_tombstone });
        }
    }
    *cursor = MergeScanCursor { bucket: after, next_owner: 0 };
}

impl TemporalEngine {
    /// Whether a sliced pass owns this shard's compaction, so a whole round must not start.
    pub(super) fn sliced_pass_active(&self, shard_id: ShardId) -> bool {
        let slot = self.pass_slot(shard_id);
        let active = slot.try_lock().map(|pass| pass.is_some()).unwrap_or(true);
        active
    }

    /// Drain the named slabs in rounds of `round_size` routing buckets (keys, for a keyed pass), releasing the shard write guard
    /// between slices. Returns when the pass has published, or on the first failure.
    pub(crate) fn compact_shard_blocks_draining_sliced(
        &self,
        shard_id: ShardId,
        drain_block_slab_ids: BTreeSet<u64>,
        round_size: usize,
    ) -> Result<(), Status> {
        loop {
            match self.compact_shard_blocks_slice(shard_id, &drain_block_slab_ids, round_size)? {
                SliceProgress::Done => return Ok(()),
                SliceProgress::More => {
                    #[cfg(test)]
                    {
                        let hook = SLICE_BOUNDARY.with(|cell| cell.borrow_mut().take());
                        if let Some(mut hook) = hook {
                            hook(self);
                            SLICE_BOUNDARY.with(|cell| *cell.borrow_mut() = Some(hook));
                        }
                    }
                    // A yield alone can reacquire the lock before a woken writer runs. Give
                    // queued foreground work a scheduling window between blocking-pass slices.
                    std::thread::sleep(std::time::Duration::from_micros(50));
                }
            }
        }
    }

    /// One step of a pass: setup if none is in flight, otherwise the next keys; the finish when
    /// none remain.
    pub(crate) fn compact_shard_blocks_slice(
        &self,
        shard_id: ShardId,
        drain_block_slab_ids: &BTreeSet<u64>,
        round_size: usize,
    ) -> Result<SliceProgress, Status> {
        let slot = self.pass_slot(shard_id);
        let mut slot = slot.lock().expect("compaction pass lock poisoned");
        let recipients = self.maintenance_roots();
        if recipients.lost_owner() {
            *slot = None;
            return Err(Status::error("compaction_owner_lost", "storage ownership lost before copy"));
        }
        if recipients.layout_fenced() {
            *slot = None;
            return Err(Status::error("compaction_layout_fenced", "storage layout uncertain before copy"));
        }
        let (start_routing_bucket, end_routing_bucket) = self
            .infos
            .read()
            .expect("shard info lock poisoned")
            .get(&shard_id)
            .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
            .unwrap_or((0, u32::MAX));
        // A SLICE IS THREE STEPS, and only the first and the last hold the shard guard.
        //
        // 1. Under the guard: begin the pass if none is in flight, choose the slice's keys, and copy
        //    out where each of their string and container blocks lives. O(the slice's elements).
        // 2. With NO shard guard held (the pass slot still is): read every block that has to move
        //    and append it to the target slab. This is the block IO that used to keep every writer
        //    of the shard waiting.
        // 3. Under the guard: install each new address ONLY where the element still holds the
        //    address that was copied. An element a writer replaced, deleted or that another stage
        //    moved meanwhile keeps what it has now, and its copy is left on the target slab
        //    pointed at by nothing -- the live tally counts only what the index names, so those bytes are
        //    dead from the moment they are written. Series, control-state and context objects are
        //    copied in step 2 and installed here like every other object; no block is read or
        //    appended while this hold is taken.
        //
        // The source blocks stay readable through step 2 because the pass pinned every slab with
        // live refs when it began (`pin_unpublished_compaction`), and that pin is in the live set
        // page collection and purge consult. Only moves step 3 installs reach `stats.moved`, so
        // only they become relocation records.
        let mut strings = Vec::new();
        let mut hashes = Vec::new();
        let mut zsets = Vec::new();
        let mut lists = Vec::new();
        let mut sets = Vec::new();
        let mut unkeyed: Vec<(&'static str, String, crate::block_store::ElementEntry)> = Vec::new();
        // A pass that is about to begin rolls its target slab here, with no shard guard held.
        let rolled_before_guard = if slot.is_none() {
            self.roll_target_before_guard(shard_id, drain_block_slab_ids)?
        } else {
            None
        };
        let chosen = self.shards.with_state_mut_capped(shard_id, "compaction_scan", |shard, visited| {
            #[cfg(test)]
            let _held = super::compaction::ShardGuardHeldForTest::enter();
            let Some(shard) = shard else {
                *slot = None;
                return Err(Status::error("shard_not_loaded", "shard is not loaded"));
            };
            if slot.is_none() {
                let started = std::time::Instant::now();
                let begun = self.begin_pass(
                    shard_id,
                    shard,
                    start_routing_bucket,
                    end_routing_bucket,
                    drain_block_slab_ids,
                    rolled_before_guard,
                )?;
                phase_timing("setup", shard_id, started);
                match begun {
                    Some(pass) => *slot = Some(pass),
                    None => return Ok(None),
                }
            }
            let scan_started = std::time::Instant::now();
            let pass = slot.as_mut().expect("a pass was just begun");
            let keys = Self::slice_keys(
                shard_id, shard, start_routing_bucket, end_routing_bucket, pass, round_size,
            );
            if let Ok(keys) = &keys {
                for key in keys {
                    if let Some(address) = shard.string_address(key) {
                        strings.push((std::sync::Arc::clone(key), address));
                    }
                }
                let _ = shard.bucket_index.hashes.try_visit_element_values_mut(Some(keys), |key, mut fields| {
                    hashes.push((key.to_string(), fields.iter_mut().map(|(field, address)| (field.clone(), address.clone())).collect::<Vec<_>>()));
                    Ok::<(), Status>(())
                });
                let _ = shard.bucket_index.zsets.try_visit_element_values_mut(Some(keys), |key, mut members| {
                    zsets.push((key.to_string(), members.iter_mut().map(|(member, entry)| (member.clone(), entry.clone())).collect::<Vec<_>>()));
                    Ok::<(), Status>(())
                });
                let _ = shard.bucket_index.lists.try_visit_element_values_mut(Some(keys), |key, mut elements| {
                    lists.push((key.to_string(), elements.iter_mut().map(|(sequence, address)| (*sequence, address.clone())).collect::<Vec<_>>()));
                    Ok::<(), Status>(())
                });
                let _ = shard.bucket_index.sets.try_visit_element_values_mut(Some(keys), |key, mut members| {
                    sets.push((key.to_string(), members.iter_mut().map(|(member, address)| (member.clone(), address.clone())).collect::<Vec<_>>()));
                    Ok::<(), Status>(())
                });
                // Each distinct series, control-state and context block once: a series block is
                // held by every point it carries, and is copied once.
                let mut seen = HashSet::new();
                visit_unkeyed_elements(shard, keys, &mut |model, key, _element, address| {
                    if seen.insert((model, key.to_string(), address.clone())) {
                        unkeyed.push((model, key.to_string(), address.clone()));
                    }
                });
            }
            let elements = strings.len()
                + hashes.iter().map(|(_, fields)| fields.len()).sum::<usize>()
                + zsets.iter().map(|(_, members)| members.len()).sum::<usize>()
                + lists.iter().map(|(_, items)| items.len()).sum::<usize>()
                + sets.iter().map(|(_, members)| members.len()).sum::<usize>()
                + unkeyed.len();
            phase_timing_elements("scan", shard_id, scan_started, elements);
            visited.add(elements as u64);
            Ok(Some(keys))
        })?;
        let Some(keys) = chosen else {
            return Ok(SliceProgress::Done);
        };

        #[cfg(test)]
        SLICE_COPY.with(|cell| {
            if let Some(hook) = cell.borrow_mut().as_mut() {
                hook(self);
            }
        });
        let pass = slot.as_ref().expect("a pass is in flight");
        let mut stats = CompactionRewriteStats::for_drain_round(
            pass.target_block_slab_id,
            u64::MAX,
            usize::MAX,
            pass.drain_block_slab_ids.clone(),
        )
        .with_merge_blocks(pass.merge_blocks.clone());
        let bucket_of = |key: &str| block_routing_bucket(key, start_routing_bucket, end_routing_bucket);
        let copy_started = std::time::Instant::now();
        // ONE WRITE FOR THE ROUND. Every block the slice moves is read and encoded first and staged in
        // `round`; the round then hands all of them to the block store at once (one writer lock, one
        // `write` per stretch between slab rolls), and only then points the elements at their new
        // addresses. A failed write moves nothing.
        // Whatever an earlier dump on this thread left in the split counters is not this copy's.
        let _ = take_copy_read_ns();
        let _ = crate::block_store::take_append_split_ns();
        let copied: Result<(), Status> = (|| {
            let cache = self.cache.for_shard(shard_id);
            let mut round = RoundAppends::default();
            stage_block_addresses(
                &self.block_store,
                &cache,
                shard_id,
                "string",
                strings
                    .iter_mut()
                    .map(|(key, address)| (bucket_of(key), std::borrow::Cow::Borrowed(&**key), address)),
                &mut stats,
                &mut round,
            )?;
            for (key, fields) in hashes.iter_mut() {
                stage_container_blocks_batched(
                    &self.block_store, &cache, shard_id, "hash", key, bucket_of(key),
                    fields.iter_mut().map(|(field, address)| ContainerElementRef::bytes(field.as_bytes(), address)),
                    &mut stats,
                    &mut round,
                )?;
            }
            for (key, members) in zsets.iter_mut() {
                stage_container_blocks_batched(
                    &self.block_store, &cache, shard_id, "zset", key, bucket_of(key),
                    members.iter_mut().map(|(member, entry)| {
                        ContainerElementRef::prefixed(entry.0.to_be_bytes(), member, &mut entry.1)
                    }),
                    &mut stats,
                    &mut round,
                )?;
            }
            for (key, elements) in lists.iter_mut() {
                stage_container_blocks_batched(
                    &self.block_store, &cache, shard_id, "list", key, bucket_of(key),
                    elements.iter_mut().map(|(sequence, address)| ContainerElementRef::inline(
                        (*sequence as u64).wrapping_sub(i64::MIN as u64).to_be_bytes(),
                        address,
                    )),
                    &mut stats,
                    &mut round,
                )?;
            }
            for (key, members) in sets.iter_mut() {
                stage_container_blocks_batched(
                    &self.block_store, &cache, shard_id, "set", key, bucket_of(key),
                    members.iter_mut().map(|(member, address)| ContainerElementRef::bytes(member, address)),
                    &mut stats,
                    &mut round,
                )?;
            }
            for (model, key, address) in unkeyed.iter_mut() {
                stage_block_addresses(
                    &self.block_store,
                    &cache,
                    shard_id,
                    model,
                    std::iter::once((bucket_of(key), std::borrow::Cow::Borrowed(key.as_str()), address)),
                    &mut stats,
                    &mut round,
                )?;
            }
            // A BLOCK THAT WOULD NOT READ FAILS THE WHOLE ROUND, AND THE ROUND MOVES NOTHING. Every
            // block was read before anything is written, so nothing staged reaches the slab and every
            // element keeps the block it had; the pass ends with the error and the next round starts
            // over and meets the same block again. Moving the readable blocks and skipping the rest
            // is gone.
            if stats.skipped_unreadable > 0 {
                let unreadable = stats.skipped_unreadable;
                stats.reject_round_for_unreadable_blocks();
                tracing::error!(
                    shard_id,
                    unreadable,
                    drain_slabs = ?stats.drain_block_slab_ids(),
                    "compaction round could not read its blocks; nothing moved"
                );
                return Err(Status::error(
                    "block_compaction_failed",
                    format!("{unreadable} block(s) could not be read; the compaction round moved nothing"),
                ));
            }
            round.write(&self.block_store, shard_id, &mut stats)
        })();
        let copy_elements = strings.len()
            + hashes.iter().map(|(_, fields)| fields.len()).sum::<usize>()
            + zsets.iter().map(|(_, members)| members.len()).sum::<usize>()
            + lists.iter().map(|(_, items)| items.len()).sum::<usize>()
            + sets.iter().map(|(_, members)| members.len()).sum::<usize>()
            + unkeyed.len();
        phase_timing_elements("copy", shard_id, copy_started, copy_elements);
        copy_split_timing(shard_id, copy_elements);
        // Between the copy and the install, with no shard guard held: the slice's new blocks are
        // written, and every element still names its old address on a slab the pass has pinned.
        #[cfg(test)]
        {
            let hook = SLICE_COPIED.with(|cell| cell.borrow_mut().take());
            if let Some(mut hook) = hook {
                hook(self);
                SLICE_COPIED.with(|cell| *cell.borrow_mut() = Some(hook));
            }
        }

        // Leave earlier slices pinned. The failure path for a partial move
        // publishes an image, which a displaced owner must never attempt.
        if !recipients.same_routes(&self.maintenance_roots()) || recipients.lost_owner() {
            *slot = None;
            return Err(Status::error("compaction_owner_lost", "storage ownership changed during copy"));
        }
        if recipients.layout_fenced() {
            *slot = None;
            return Err(Status::error("compaction_layout_fenced", "storage layout uncertain during copy"));
        }
        let round_elements = (strings.len()
            + hashes.iter().map(|(_, fields)| fields.len()).sum::<usize>()
            + zsets.iter().map(|(_, members)| members.len()).sum::<usize>()
            + lists.iter().map(|(_, items)| items.len()).sum::<usize>()
            + sets.iter().map(|(_, members)| members.len()).sum::<usize>()
            + unkeyed.len()) as u64;
        let step = self.shards.with_state_mut_capped(shard_id, "compaction_install", |shard, visited| {
            visited.add(round_elements);
            #[cfg(test)]
            let _held = super::compaction::ShardGuardHeldForTest::enter();
            let Some(shard) = shard else {
                *slot = None;
                return Err(Status::error("shard_not_loaded", "shard is not loaded"));
            };
            let slice_started = std::time::Instant::now();
            if recipients.lost_owner() {
                *slot = None;
                return Err(Status::error("compaction_owner_lost", "storage ownership lost before install"));
            }
            if recipients.layout_fenced() {
                *slot = None;
                return Err(Status::error("compaction_layout_fenced", "storage layout uncertain before install"));
            }
            let pass = slot.as_mut().expect("a pass is in flight");
            let moved = match keys {
                Err(err) => Err(err),
                Ok(keys) if keys.is_empty() => Ok(()),
                Ok(keys) => {
                    install_copied_moves(shard_id, shard, &keys, &mut stats);
                    copied.and_then(|()| Self::unreadable_blocks_failure(&stats))
                }
            };
            // The index is brought up to date for what the slice moved even when it failed part way:
            // the blocks it did move are where the maps say, and the index must say the same.
            update_compacted_bucket_views(
                shard_id, shard, start_routing_bucket, end_routing_bucket, &stats.moved,
                CompactionIndexRefresh::ChangedBuckets,
            );
            pass.note_slice(shard_id, shard, stats, start_routing_bucket, end_routing_bucket);
            phase_timing("slice", shard_id, slice_started);
            // A DRAIN ENDS WHEN ITS SLABS COUNT ZERO LIVE BLOCKS, not when the cursor has walked every
            // bucket of the shard: the buckets after the last one holding a drained block have
            // nothing to move. The tally is the one `begin_pass` already trusts to skip a pass.
            if moved.is_ok()
                && pass.by_bucket
                && !pass.buckets_exhausted
                && drain_counted_out(shard, &pass.drain_block_slab_ids)
            {
                pass.buckets_exhausted = true;
                DRAINS_ENDED_ON_THE_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            let pass_ended = moved.is_err()
                || if pass.by_bucket {
                    pass.buckets_exhausted
                } else {
                    pass.remaining_keys.is_empty()
                };
            if !pass_ended {
                return Ok(SliceStep::Finished(Ok(SliceProgress::More)));
            }
            let mut pass = slot.take().expect("the pass is in flight");
            // NO IMAGE AT ALL when the relocation records can carry the pass: every slice so far made
            // its records durable, nothing log-resident is to be retired, and the bucket index is kept
            // complete by the write path. The guard is released here with nothing captured; the last
            // records are written after it (see `finish_without_image`).
            // NOT IN BULK-INGEST MODE: its portable export reads the base image file as it is, without
            // the index log, so the base must name where the blocks are.
            if moved.is_ok()
                && finish_without_image_enabled()
                && !crate::engine::bulk_ingest_mode()
                && pass.records_failed == 0
                && self.finish_can_publish_off_guard(shard_id, &pass)
                && self.bucket_index_is_confirmed_authoritative(shard)
            {
                phase_timing("finish_guarded", shard_id, std::time::Instant::now());
                return Ok(SliceStep::FinishWithoutImage(Box::new(pass)));
            }
            // THE IMAGE IS CUT OUTSIDE THE SHARD GUARD, log-resident blocks or not. Under the guard the
            // finish only completes the index, chooses the registrations it will retire and captures;
            // the barrier, the serialize and the durable write run after the guard is released, and
            // the retirements are applied in a short second hold once the image is durable (see
            // `publish_off_guard` and `retire_after_publish`).
            if moved.is_ok() {
                let started = std::time::Instant::now();
                note_whole_shard_finish(shard, visited);
                return Ok(match self.prepare_off_guard_publish(
                    shard_id, shard, pass, start_routing_bucket, end_routing_bucket,
                ) {
                    Ok(publish) => {
                        phase_timing("finish_guarded", shard_id, started);
                        SliceStep::PublishOffGuard(Box::new(publish))
                    }
                    Err((pass, status)) => {
                        pass_summary(shard_id, &pass, false);
                        SliceStep::Finished(Err(status))
                    }
                });
            }
            let result = match moved {
                Err(err) => Err(self.fail_pass(shard_id, shard, &mut pass, err)),
                // Every successful pass took the off-guard finish above; this arm cannot be reached.
                // It answers an error rather than panicking inside the shard guard.
                Ok(()) => {
                    debug_assert!(false, "a successful pass reached the guarded finish");
                    self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
                    Err(Status::error(
                        "compaction_finish_unreachable",
                        "a successful pass reached the guarded finish",
                    ))
                }
            };
            pass_summary(shard_id, &pass, result.is_ok());
            Ok(SliceStep::Finished(result))
        })?;
        match step {
            SliceStep::Finished(result) => {
                // THE ROUND'S COMMIT: the records of the moves this round installed are appended and
                // made durable now, once per round, with no shard guard held. Their destination
                // blocks are synced first (`flush_relocation_records`), so a record never names a
                // block that is not on disk.
                if matches!(result, Ok(SliceProgress::More)) {
                    if let Some(pass) = slot.as_mut() {
                        if !pass.pending_relocations.is_empty() {
                            if let Err(status) = self.flush_relocation_records(shard_id, pass, true) {
                                *slot = None;
                                return Err(status);
                            }
                        }
                    }
                }
                result
            }
            SliceStep::PublishOffGuard(publish) => {
                // The pass slot is still held, so no other pass of this shard can begin while the
                // image is written; writers run.
                let started = std::time::Instant::now();
                let (pass, result) = self.publish_off_guard(shard_id, *publish);
                phase_timing("finish", shard_id, started);
                pass_summary(shard_id, &pass, result.is_ok());
                result.map(|()| SliceProgress::Done)
            }
            SliceStep::FinishWithoutImage(pass) => {
                let started = std::time::Instant::now();
                let (pass, result) = self.finish_without_image(
                    shard_id, *pass, start_routing_bucket, end_routing_bucket,
                );
                phase_timing("finish", shard_id, started);
                pass_summary(shard_id, &pass, result.is_ok());
                result.map(|()| SliceProgress::Done)
            }
        }
    }

    /// Finish a pass on its relocation records alone. After the barrier the last records are made
    /// durable; when every moved block is then named by a durable record, the pin is released and no
    /// image is written. Every load folds those records onto the base it reads (they carry no WAL
    /// anchor, so no base is taken to reflect them), and the index-log sweep keeps a record until a
    /// published image has captured it, so the old slabs are no longer needed by any durable state.
    /// When a record is missing, the finish falls back to capturing and publishing the image.
    fn finish_without_image(
        &self,
        shard_id: ShardId,
        mut pass: SlicedPass,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
    ) -> (SlicedPass, Result<(), Status>) {
        // Relocation records do not carry the source range. Publish the first base for a
        // managed export before finishing the move, so a cold delta fold keeps that range.
        #[cfg(target_os = "linux")]
        if pass.rewritten_block_refs != 0 && self.block_store.has_stored_export_range(shard_id) {
            match self.index_path(shard_id).try_exists() {
                Ok(false) => return self.finish_sliced_with_base(
                    shard_id, pass, start_routing_bucket, end_routing_bucket,
                ),
                Ok(true) => {}
                Err(err) => {
                    self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
                    return (pass, Err(Status::error("block_compaction_failed", err.to_string())));
                }
            }
        }
        let barrier_started = std::time::Instant::now();
        if let Err(barrier) = self.compaction_barrier_for_shard(shard_id) {
            self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
            if let Err(status) = self.check_compaction_publication() {
                return (pass, Err(status));
            }
            return (pass, Err(Status::error(
                "block_compaction_failed",
                format!("durability barrier failed before the last relocation records: {barrier}"),
            )));
        }
        phase_timing("finish_barrier", shard_id, barrier_started);
        #[cfg(test)]
        no_image_hook(&NO_IMAGE_BEFORE_LAST_RECORD, self);
        // The barrier just synced every block, so the last records follow it with no second sync.
        // The append is fsynced before it returns: THAT is the commit point of this finish, and
        // the pin may only be released after it.
        let records_started = std::time::Instant::now();
        if let Err(status) = self.flush_relocation_records(shard_id, &mut pass, false) {
            return (pass, Err(status));
        }
        phase_timing("finish_records", shard_id, records_started);
        if pass.records_failed == 0
            && pass.pending_relocations.is_empty()
            && pass.records_written == pass.rewritten_block_refs
        {
            #[cfg(test)]
            no_image_hook(&NO_IMAGE_BEFORE_PIN_RELEASE, self);
            if let Err(status) = self.check_compaction_publication() {
                return (pass, Err(status));
            }
            self.clear_unpublished_compaction(shard_id);
            self.compaction_rounds
                .write()
                .expect("compaction round lock poisoned")
                .remove(&shard_id);
            if pass.rewritten_block_refs > 0 {
                self.block_store
                    .mark_write_window_at_compaction(pass.bytes_written_before_relocation);
            }
            return (pass, Ok(()));
        }
        // A record is missing: retain the old slabs through the base publication instead.
        self.finish_sliced_with_base(shard_id, pass, start_routing_bucket, end_routing_bucket)
    }

    fn finish_sliced_with_base(
        &self,
        shard_id: ShardId,
        pass: SlicedPass,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
    ) -> (SlicedPass, Result<(), Status>) {
        let prepared = self.shards.with_state_mut_capped(shard_id, "compaction_install", |shard, visited| match shard {
            Some(shard) => {
                note_whole_shard_finish(shard, visited);
                self.prepare_off_guard_publish(
                    shard_id, shard, pass, start_routing_bucket, end_routing_bucket,
                )
            }
            None => Err((pass, Status::error("shard_not_loaded", "shard is not loaded"))),
        });
        match prepared {
            Ok(publish) => self.publish_off_guard(shard_id, publish),
            Err((pass, status)) => {
                self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
                (pass, Err(status))
            }
        }
    }

    /// Whether this pass's finish can write its image outside the shard guard: no log-resident
    /// block registration to retire, because retiring one needs the served state under the guard
    /// after the image is durable (`publish_compacted_container_index`).
    ///
    /// A MERGE IS NOT HELD BACK BY OTHER OBJECTS' REGISTRATIONS. The image finish chooses which
    /// registrations to retire by walking every live block, so a drain with any registration in the
    /// shard takes it. A merge moves only blocks the size-tiered hint picked, and the hint never
    /// picks an object with a block still held by the log, so a merge has no registration of its own
    /// to retire (the two lists above stay empty). Registrations other objects hold are retired by
    /// the next image finish that walks them. Without this, every merge after a burst of writes paid
    /// a whole-shard image for a few blocks of one object.
    fn finish_can_publish_off_guard(&self, shard_id: ShardId, pass: &SlicedPass) -> bool {
        #[cfg(test)]
        let merge_waits = MERGE_FINISH_WAITS_ON_REGISTRATIONS_FOR_PLANT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let merge_waits = false;
        let off_guard = pass.retired_container_wal_blocks.is_empty()
            && pass.relocated_wal_blocks.is_empty()
            && ((pass.merge_blocks.is_some() && !merge_waits)
                || !crate::engine::block_in_wal::has_registrations(&self.block_store, shard_id));
        if !off_guard && pass.merge_blocks.is_some() {
            // A MERGE THAT STILL PAYS THE IMAGE: the hint's dirty-flag check let through a block that holds a
            // log registration. Counted, so the leftover case shows up in a measurement.
            MERGE_WHOLE_SHARD_FINISHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            #[cfg(test)]
            MERGE_WHOLE_SHARD_FINISHES_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
        }
        off_guard
    }

    /// The guarded half of an off-guard finish: complete the index, refresh the flags, and capture
    /// the image and the publication it belongs to. Nothing here writes to disk.
    fn prepare_off_guard_publish(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        pass: SlicedPass,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
    ) -> Result<OffGuardPublish, (SlicedPass, Status)> {
        if !self.bucket_index_is_confirmed_authoritative(shard) {
            storage_bucket_internals::promote_model_maps_to_bucket_index_authority(
                shard_id, shard, start_routing_bucket, end_routing_bucket,
            );
        }
        let Some(anchor) = shard.checkpoint_wal_sequence() else {
            self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
            return Err((pass, Status::error(
                "checkpoint_wal_apply_incomplete",
                "cannot publish compacted state with an unapplied WAL prefix",
            )));
        };
        // NO FLAG REFRESH UNDER THE GUARD: the image's flags are refreshed on the captured copy, after
        // the guard is released (see `publish_off_guard`). The live shard keeps its pending set, and
        // the next pending refresh on the write path covers the buckets the slices touched.
        // THE CONTAINER RETIREMENTS ARE CHOSEN HERE, from the blocks this pass moved, against the
        // placements the live shard holds now, and applied to nothing yet. The registrations are
        // chosen after the guard is released, from the capture (`publish_off_guard`): that walk
        // reads every registration and every retained object of the shard, and a writer must not
        // wait on it. The image leaves both out; the live shard gives them up only once that image
        // is durable (`retire_after_publish`), because until then the log record is the only durable
        // copy of the block.
        let retire_containers = pass
            .retired_container_wal_blocks
            .iter()
            .filter_map(|(object_id, element_name)| {
                let key = crate::engine::block_in_wal::wal_resident_key(
                    *object_id,
                    Some(element_name.as_str()),
                );
                let placement = shard
                    .wal_resident_blocks
                    .get(&key)
                    .map(|placement| (placement.log_id, placement.sequence));
                (placement == pass.wal_placements_seen.get(&key).copied()).then(|| ContainerRetirement {
                    object_id: *object_id,
                    element_name: element_name.clone(),
                    key,
                    placement,
                })
            })
            .collect::<Vec<_>>();
        let has_registrations = crate::engine::block_in_wal::has_registrations(&self.block_store, shard_id);
        let publication = self.checkpoint_publications.capture(shard_id);
        let capture = shard.capture_for_checkpoint();
        Ok(OffGuardPublish {
            pass,
            capture,
            anchor,
            publication,
            retire_containers,
            has_registrations,
        })
    }

    /// The unguarded half: sync the blocks the capture names, make the last relocation records
    /// durable, then serialize the captured image and write it as a checkpoint publication. A
    /// publication that a newer one superseded (a dump published after this capture) is not written,
    /// and the pass's slab pin is then KEPT: that newer image may have been captured before some of
    /// this pass's moves, so the old slabs can still be named by the durable index.
    fn publish_off_guard(&self, shard_id: ShardId, publish: OffGuardPublish) -> (SlicedPass, Result<(), Status>) {
        let OffGuardPublish {
            mut pass,
            capture,
            anchor,
            publication,
            retire_containers,
            has_registrations,
        } = publish;
        #[cfg(test)]
        if let Some(hook) = OFF_GUARD_CAPTURED.with(|cell| cell.borrow_mut().take()) {
            hook(self, &pass);
        }
        let barrier_started = std::time::Instant::now();
        if let Err(barrier) = self.compaction_barrier_for_shard(shard_id) {
            self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
            if let Err(status) = self.check_compaction_publication() {
                return (pass, Err(status));
            }
            return (pass, Err(Status::error(
                "block_compaction_failed",
                format!("durability barrier failed before publishing the compacted base index: {barrier}"),
            )));
        }
        phase_timing("finish_barrier", shard_id, barrier_started);
        if let Err(status) = self.flush_relocation_records(shard_id, &mut pass, false) {
            return (pass, Err(status));
        }
        let publish_started = std::time::Instant::now();
        let mut snapshot = capture.finish();
        snapshot.applied_wal_sequence = Some(anchor);
        // THE REGISTRATIONS ARE CHOSEN HERE, on the captured image, with no shard guard held. The
        // capture is the live shard as the guarded step left it, so the same walks over it choose what
        // they would have chosen under the guard. A registration a writer added or replaced since then
        // names a placement the capture does not hold, and the filter leaves it out; the live shard
        // re-checks every one again before giving it up (`retire_after_publish`).
        let mut retire_registrations = Vec::new();
        if has_registrations {
            let retained_objects = super::retained_objects_outside_slab(
                &snapshot,
                shard_id,
                pass.target_block_slab_id,
            );
            retire_registrations = crate::engine::block_in_wal::unreferenced_registrations(
                &self.block_store,
                shard_id,
                &self.wal_store,
                &retained_objects,
            );
            retire_registrations.extend(crate::engine::block_in_wal::unreferenced_physical_registrations(
                &self.block_store,
                shard_id,
                &self.wal_store,
                &snapshot,
                true,
            ));
        }
        retire_registrations.retain(|retirement| {
            snapshot.wal_resident_blocks.get(&retirement.folded_key).is_some_and(|placement| {
                placement.log_id == retirement.log_id && placement.sequence == retirement.sequence
            })
        });
        // The image names these blocks where the pass moved them, not in the log: a load from it
        // must not look for them there once the log has let the records go.
        for key in retire_containers
            .iter()
            .map(|retirement| retirement.key)
            .chain(retire_registrations.iter().map(|retirement| retirement.folded_key))
        {
            snapshot.wal_resident_blocks.remove(&key);
        }
        // Preserve the guarded finish's complete flag and TTL refresh on the owned capture.
        // Pending write-path flags alone do not certify a checkpoint's expiry rollups.
        let flags_started = std::time::Instant::now();
        storage_bucket_internals::refresh_bucket_runtime_flags_after_reconstruct(&mut snapshot);
        phase_timing("finish_flags", shard_id, flags_started);
        storage_bucket_internals::restore_released_buckets_in_checkpoint(&mut snapshot, shard_id);
        let index_bytes = serialize_index_stamped(&mut snapshot);
        drop(snapshot);
        let written = self.checkpoint_publications.publish(&publication, || {
            self.check_compaction_publication()
                .map_err(|_| std::io::Error::from(std::io::ErrorKind::WouldBlock))?;
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes(&self.index_path(shard_id), &index_bytes)?;
            #[cfg(test)]
            if let Some(hook) = OFF_GUARD_BEFORE_ANCHOR.with(|cell| cell.borrow_mut().take()) {
                hook(self);
            }
            // Keep the optional history anchor in this same publication order. A newer
            // checkpoint must not publish between this base and its anchor append.
            self.check_compaction_publication()
                .map_err(|_| std::io::Error::from(std::io::ErrorKind::WouldBlock))?;
            let _ = self.index_log_store.append_index_bytes(shard_id, &index_bytes);
            Ok(())
        });
        if let Err(status) = self.check_compaction_publication() {
            return (pass, Err(status));
        }
        match written {
            Err(err) => {
                self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
                return (pass, Err(Status::error("block_compaction_failed", err.to_string())));
            }
            Ok(None) => {}
            Ok(Some(())) => {
                pass.image_published = true;
                self.clear_unpublished_compaction(shard_id);
                self.retire_after_publish(shard_id, retire_containers, retire_registrations);
            }
        }
        phase_timing("finish_publish", shard_id, publish_started);
        self.compaction_rounds
            .write()
            .expect("compaction round lock poisoned")
            .remove(&shard_id);
        if pass.rewritten_block_refs > 0 {
            self.block_store
                .mark_write_window_at_compaction(pass.bytes_written_before_relocation);
        }
        (pass, Ok(()))
    }

    /// The third step of an off-guard finish, run once its image is durable: the live shard gives up
    /// each retirement whose placement is still the one the finish chose it at. A placement a writer
    /// replaced since names a newer record, past the image's anchor, which replay registers again;
    /// it is left alone. One short write hold, sized by the retirements, not by the shard.
    fn retire_after_publish(
        &self,
        shard_id: ShardId,
        containers: Vec<ContainerRetirement>,
        mut registrations: Vec<crate::engine::block_in_wal::RegistrationRetirement>,
    ) {
        if containers.is_empty() && registrations.is_empty() {
            return;
        }
        #[cfg(test)]
        if let Some(hook) = BEFORE_RETIRE_AFTER_PUBLISH.with(|cell| cell.borrow_mut().take()) {
            hook(self);
        }
        self.shards.with_state_mut_capped(shard_id, "compaction_retire", |shard, visited| {
            let Some(shard) = shard else {
                return;
            };
            visited.add((containers.len() + registrations.len()) as u64);
            for retirement in &containers {
                let now = shard
                    .wal_resident_blocks
                    .get(&retirement.key)
                    .map(|placement| (placement.log_id, placement.sequence));
                if now == retirement.placement {
                    shard.wal_resident_blocks.remove(&retirement.key);
                    crate::engine::block_in_wal::deregister(
                        &self.block_store,
                        shard_id,
                        retirement.object_id,
                        Some(retirement.element_name.as_str()),
                    );
                }
            }
            registrations.retain(|retirement| {
                shard.wal_resident_blocks.get(&retirement.folded_key).is_some_and(|placement| {
                    placement.log_id == retirement.log_id && placement.sequence == retirement.sequence
                })
            });
            for retirement in &registrations {
                shard.wal_resident_blocks.remove(&retirement.folded_key);
            }
            crate::engine::block_in_wal::retire_unchanged_registrations(
                &self.block_store,
                shard_id,
                &registrations,
            );
        });
    }

    /// Validate, name the keys, roll or resume the slab, pin. `None` when no block sits on a drain
    /// slab, which needs no pass at all.
    fn begin_pass(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        drain_block_slab_ids: &BTreeSet<u64>,
        // The target slab, rolled BEFORE the shard guard was taken (`roll_target_before_guard`).
        // `None` when the round resumes, or when the tally could not say whether there is work.
        rolled_before_guard: Option<(u64, u64)>,
    ) -> Result<Option<SlicedPass>, Status> {
        let bytes_written_before_relocation = self.block_store.compaction_write_baseline();
        let by_bucket = shard.bucket_index.block_slab_live.is_ready()
            && shard.bucket_index.released_buckets.is_empty()
            && !shard.bucket_index.bucket_map.is_empty();
        if by_bucket { shard.bucket_index.ensure_bucket_owners(); }
        let (pre_round_slabs, remaining_keys) = if by_bucket {
            // THE GATE AND THE PIN COME FROM THE MAINTAINED TALLY: O(slabs). No block is walked
            // here; the slices walk the buckets they reach.
            let tally = &shard.bucket_index.block_slab_live;
            // A drain of log-resident addresses (a portable checkpoint moving what only the log holds
            // into blocks) names no slab file, and the per-slab tally keeps no count for it: the
            // slices walk the buckets and find those blocks themselves, so the tally may not end
            // such a pass before it starts.
            let drains_the_log = drain_block_slab_ids
                .iter()
                .any(|id| crate::wal_record::is_wal_resident(*id));
            if !drains_the_log
                && !drain_block_slab_ids
                    .iter()
                    .any(|slab| tally.tally(*slab).block_refs > 0)
            {
                return Ok(None);
            }
            // THE TALLY ONLY SKIPS WORK, IT NEVER AUTHORISES ONE. An under-counted tally would leave
            // a slab the durable index names out of the pin, and reclaim could then purge it. So the
            // pin is the tally's slabs UNION every slab the block store holds: a superset, O(slabs).
            // "Every slab the store holds" is read from the namespace in memory, not by listing the
            // store root: no directory IO runs inside this shard write hold. The bound set is a
            // superset of what a listing returns, so the pin can only grow.
            (tally.compaction_pins(&self.block_store), Vec::new())
        } else {
            let entries = collect_live_block_entries(shard);
            let ownership = validate_bucket_ownership_index_from_entries(
                shard_id,
                shard,
                &entries,
                start_routing_bucket,
                end_routing_bucket,
            );
            if !ownership.mismatches.is_empty() {
                return Err(Self::owner_mismatch_failure(ownership.mismatches.len()));
            }
            if !entries
                .iter()
                .any(|entry| drain_block_slab_ids.contains(&entry.address.block_slab_id()))
            {
                return Ok(None);
            }
            let pre_round_slabs = entries
                .iter()
                .map(|entry| entry.address.block_slab_id())
                .collect::<BTreeSet<u64>>();
            let mut remaining_keys = entries
                .iter()
                .filter(|entry| {
                    drain_block_slab_ids.contains(&entry.address.block_slab_id())
                })
                .map(|entry| entry.object_key.clone())
                .collect::<HashSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            remaining_keys.sort();
            remaining_keys.reverse();
            (std::sync::Arc::new(pre_round_slabs), remaining_keys)
        };
        let resumed = self
            .compaction_rounds
            .read()
            .expect("compaction round lock poisoned")
            .get(&shard_id)
            .copied();
        // THE TARGET IS THE SLAB THE SHARD'S WRITER IS FILLING: the pass appends its moved blocks there
        // like any other write, and seals nothing early. A resumed round's recorded slab is not reused,
        // since it may have been sealed since and become a slab to drain.
        let _ = resumed;
        let (previous_block_slab_id, target_block_slab_id) = match rolled_before_guard {
            Some(target) => target,
            // THE FALLBACK, under the guard: the tally was not ready, or a write gave the drain slabs a
            // live ref after the pre-check. Reading the writer's slab takes its lock and opens no file;
            // only a writer with no slab yet rolls one here, and that roll is counted.
            None => self.pass_target_slab(shard_id, true)?,
        };
        // The target is never a slab the pass is draining. A violation stops THIS pass with an error
        // and is counted; it must not take the node down (a test still panics on it).
        if drain_block_slab_ids.contains(&target_block_slab_id) {
            COMPACTION_TARGET_ON_DRAIN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            debug_assert!(
                false,
                "a compaction pass would move blocks onto slab {target_block_slab_id}, which it is draining"
            );
            return Err(Status::error(
                "compaction_target_is_draining",
                format!("the pass's target slab {target_block_slab_id} is one it is draining"),
            ));
        }
        self.compaction_rounds
            .write()
            .expect("compaction round lock poisoned")
            .insert(shard_id, (previous_block_slab_id, target_block_slab_id));
        self.pin_unpublished_compaction(shard_id, &pre_round_slabs);
        // The bucket index must name every live block before any block moves; see the whole round.
        // The check walks every live block of the shard, so it is skipped while the write path has
        // already confirmed the index authoritative (`bucket_index_is_confirmed_authoritative`).
        if !self.bucket_index_is_confirmed_authoritative(shard) {
            storage_bucket_internals::promote_model_maps_to_bucket_index_authority(
                shard_id, shard, start_routing_bucket, end_routing_bucket,
            );
        }
        Ok(Some(SlicedPass {
            target_block_slab_id,
            drain_block_slab_ids: drain_block_slab_ids.clone(),
            pre_round_slabs,
            remaining_keys,
            by_bucket,
            bucket_cursor: None,
            buckets_exhausted: false,
            retired_container_wal_blocks: Vec::new(),
            wal_placements_seen: HashMap::new(),
            relocated_wal_blocks: Vec::new(),
            rewritten_block_refs: 0,
            moved_bytes: 0,
            slices: 0,
            pending_relocations: Vec::new(),
            records_written: 0,
            records_failed: 0,
            image_published: false,
            bytes_written_before_relocation,
            merge_blocks: None,
        }))
    }

    /// Roll the pass's target slab BEFORE the shard guard is taken. A roll creates a slab file and
    /// writes the slab manifest, and no file IO may run inside a shard write hold. Whether the pass
    /// has work is asked first, under a READ of the shard, from the maintained tally (O(drain
    /// slabs)): a round with nothing to move must not roll a slab. Returns `None` -- and leaves the
    /// roll to `begin_pass` -- when a round is being resumed or the tally cannot answer.
    fn roll_target_before_guard(
        &self,
        shard_id: ShardId,
        drain_block_slab_ids: &BTreeSet<u64>,
    ) -> Result<Option<(u64, u64)>, Status> {
        let has_work = self.shards.with_state(shard_id, |shard| {
            let shard = shard?;
            let tally = &shard.bucket_index.block_slab_live;
            let by_bucket = tally.is_ready()
                && shard.bucket_index.released_buckets.is_empty()
                && !shard.bucket_index.bucket_map.is_empty();
            by_bucket.then(|| {
                drain_block_slab_ids
                    .iter()
                    .any(|slab| tally.tally(*slab).block_refs > 0)
            })
        });
        if has_work != Some(true) {
            return Ok(None);
        }
        #[cfg(test)]
        BEFORE_PASS_ROLL.with(|cell| {
            if let Some(hook) = cell.borrow_mut().take() {
                hook();
            }
        });
        self.pass_target_slab(shard_id, false).map(Some)
    }

    /// The slab a pass relocates into: the one the shard's writer is filling now, as
    /// `(previous, target)` with both the same slab. Only a writer with no slab yet rolls one.
    /// `under_guard` counts that roll as the fallback the shard guard had to take.
    fn pass_target_slab(&self, shard_id: ShardId, under_guard: bool) -> Result<(u64, u64), Status> {
        let current = self
            .block_store
            .writer_slab_for_shard(shard_id)
            .map_err(|err| Status::error("block_compaction_failed", err.to_string()))?;
        if let Some(slab) = current {
            return Ok((slab, slab));
        }
        if under_guard {
            COMPACTION_ROLLS_UNDER_GUARD.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            #[cfg(test)]
            ROLLS_UNDER_GUARD_ON_THIS_THREAD.with(|count| count.set(count.get() + 1));
        }
        let roll = self
            .block_store
            .roll_slab_for_shard(shard_id)
            .map_err(|err| Status::error("block_compaction_failed", err.to_string()))?;
        Ok((roll.previous_block_slab_id, roll.new_block_slab_id))
    }

    /// Move the selected owners across every model, without a whole-shard first slice.
    #[allow(clippy::too_many_arguments)]
    /// The keys of the next round. `round_size` counts ROUTING BUCKETS for a pass that walks the
    /// bucket cursor (the ordinary case: up to 200 whole buckets), and KEYS for a pass that carries an
    /// explicit key list, which takes the next `round_size` of its remaining keys.
    fn slice_keys(
        shard_id: ShardId,
        shard: &ShardState,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        pass: &mut SlicedPass,
        round_size: usize,
    ) -> Result<HashSet<crate::engine::state::ModelKey>, Status> {
        if pass.by_bucket {
            Self::next_bucket_keys(
                shard_id, shard, start_routing_bucket, end_routing_bucket, pass, round_size,
            )
        } else {
            let take = pass.remaining_keys.len().min(round_size.max(1));
            Ok(pass.remaining_keys
                .split_off(pass.remaining_keys.len() - take)
                .into_iter()
                .collect())
        }
    }

    fn owner_mismatch_failure(mismatches: usize) -> Status {
        Status::error(
            "block_compaction_owner_mismatch",
            format!(
                "refusing compaction because {mismatches} live block refs disagree with object/block/slot ownership"
            ),
        )
    }

    /// The owners holding a block on a drain slab in the next `buckets_per_round` routing buckets
    /// after the pass's cursor, stopping early once the buckets taken hold
    /// [`COMPACTION_ROUND_OBJECTS`] objects or [`COMPACTION_ROUND_BYTES`] bytes to copy (or a test's
    /// block cap). A bucket is taken whole, never split across rounds, and each is validated before
    /// any of its blocks moves. The scan reads the index only; no block is read.
    fn next_bucket_keys(
        shard_id: ShardId,
        shard: &ShardState,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
        pass: &mut SlicedPass,
        buckets_per_round: usize,
    ) -> Result<HashSet<crate::engine::state::ModelKey>, Status> {
        let budget = buckets_per_round.max(1);
        #[cfg(test)]
        let budget = if ROUND_IGNORES_ITS_BUCKETS_FOR_PLANT.with(std::cell::Cell::get) { usize::MAX } else { budget };
        let block_cap = round_block_cap();
        let object_cap = round_object_cap();
        #[cfg(test)]
        let object_cap = if ROUND_IGNORES_ITS_OBJECTS_FOR_PLANT.with(std::cell::Cell::get) { usize::MAX } else { object_cap };
        let byte_cap = round_byte_cap();
        let mut scanned = 0usize;
        let mut blocks = 0usize;
        let mut bytes = 0u64;
        let mut keys = HashSet::new();
        while scanned < budget && blocks < block_cap && keys.len() < object_cap && bytes < byte_cap {
            let Some((routing_bucket, bucket)) = shard
                .bucket_index
                .bucket_map
                .range_after(pass.bucket_cursor)
                .next()
            else {
                pass.buckets_exhausted = true;
                break;
            };
            pass.bucket_cursor = Some(*routing_bucket);
            scanned += 1;
            let mut entries = Vec::new();
            storage_bucket_internals::visit_owned_bucket_live_block_entries(
                shard, routing_bucket, bucket,
                |entry| entries.push(entry),
            );
            let ownership = validate_bucket_ownership_index_from_entries(
                shard_id, shard, &entries, start_routing_bucket, end_routing_bucket,
            );
            if !ownership.mismatches.is_empty() {
                return Err(Self::owner_mismatch_failure(ownership.mismatches.len()));
            }
            blocks = blocks.saturating_add(entries.len());
            for entry in entries {
                if pass.drain_block_slab_ids.contains(&entry.address.block_slab_id()) {
                    bytes = bytes.saturating_add(entry.address.length());
                    keys.insert(entry.object_key);
                }
            }
        }
        Ok(keys)
    }

    /// A slice failed part way. Commit the consistent partial state the way a whole round does, keep
    /// the anchor so the next pass resumes on the same slab, and hand back the original error.
    fn fail_pass(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        pass: &mut SlicedPass,
        err: Status,
    ) -> Status {
        if let Err(barrier) = self.compaction_barrier_for_shard(shard_id) {
            self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
            return Status::error(
                "block_compaction_failed",
                format!(
                    "durability barrier failed while committing a partial compaction: {barrier}"
                ),
            );
        }
        match self.publish_pass(shard_id, shard, pass) {
            Ok(()) => err,
            Err(publish) => {
                self.pin_unpublished_compaction(shard_id, &pass.pre_round_slabs);
                publish
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn before_relocation_index_for_test(hook: Option<Box<dyn FnOnce(&TemporalEngine)>>) {
        BEFORE_RELOCATION_INDEX.with(|slot| *slot.borrow_mut() = hook);
    }

    fn check_compaction_publication(&self) -> Result<(), Status> {
        let roots = self.maintenance_roots();
        if roots.lost_owner() {
            return Err(Status::error("compaction_owner_lost", "storage ownership lost during publication"));
        }
        if roots.layout_fenced() {
            return Err(Status::error("compaction_layout_fenced", "storage layout uncertain during publication"));
        }
        Ok(())
    }

    /// Make the relocation records of the blocks a pass has moved durable: the blocks they name first
    /// (`sync_block_store`), then ONE fsynced record. A record must never name bytes that are not on
    /// disk, so a failed block sync writes no record and marks the pass incomplete; a failed append
    /// marks it incomplete too. Nothing is lost either way: the base still names the old addresses and
    /// the pass's pin keeps the old slabs.
    fn flush_relocation_records(&self, shard_id: ShardId, pass: &mut SlicedPass, sync_block_store: bool) -> Result<(), Status> {
        if pass.pending_relocations.is_empty() {
            return self.check_compaction_publication();
        }
        let batch = std::mem::take(&mut pass.pending_relocations);
        // The block store's own sync, not `compaction_barrier`: that one carries the injected-failure
        // seam the barrier tests arm for the finish.
        let blocks = batch.len();
        // Only the new addresses are published by this delta. Old addresses stay pinned;
        // full-base publication below still needs the complete durability barrier.
        if sync_block_store && (batch.iter().any(|(_, new, _)| new.entry.is_none())
            || self.block_store.sync_relocation_destinations(
                shard_id,
                batch.iter().filter_map(|(_, new, _)| new.entry.as_ref()),
            ).is_err()) {
            pass.records_failed += blocks;
            return self.check_compaction_publication();
        }
        let mut from = Vec::with_capacity(blocks);
        let mut to = Vec::with_capacity(blocks);
        let mut elements = Vec::with_capacity(blocks);
        for (old, new, element) in batch {
            from.push(old);
            to.push(new);
            elements.push(element);
        }
        #[cfg(test)]
        if !sync_block_store && FAIL_FINAL_RELOCATION_APPEND.with(|fail| fail.replace(false)) {
            pass.records_failed += blocks;
            return self.check_compaction_publication();
        }
        #[cfg(test)]
        if pass.merge_blocks.is_some() && MERGE_RECORDS_NOT_APPENDED_FOR_PLANT.with(std::cell::Cell::get) {
            pass.records_written += blocks;
            return self.check_compaction_publication();
        }
        #[cfg(test)]
        if let Some(hook) = BEFORE_RELOCATION_INDEX.with(|slot| slot.borrow_mut().take()) {
            hook(self);
        }
        self.check_compaction_publication()?;
        match self.index_log_store.append_relocation(shard_id, from, to, elements) {
            Ok(sequence) if sequence > 0 => pass.records_written += blocks,
            _ => pass.records_failed += blocks,
        }
        self.check_compaction_publication()
    }

    /// Publish the index the pass has built and release the pin. The registrations retired are the
    /// ones no writer has replaced since a slice saw them.
    fn publish_pass(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        pass: &mut SlicedPass,
    ) -> Result<(), Status> {
        // Slices maintain object membership, including the ownership-rebuild fallback.
        // Publication still owes current flags and TTLs, but not another object-list rebuild.
        let flags_started = std::time::Instant::now();
        storage_bucket_internals::refresh_bucket_runtime_flags_after_reconstruct(shard);
        phase_timing("finish_flags", shard_id, flags_started);
        let publish_started = std::time::Instant::now();
        let mut stats = CompactionRewriteStats::for_drain_round(
            pass.target_block_slab_id,
            u64::MAX,
            usize::MAX,
            pass.drain_block_slab_ids.clone(),
        )
        .with_merge_blocks(pass.merge_blocks.clone());
        stats.retired_container_wal_blocks = pass
            .retired_container_wal_blocks
            .iter()
            .filter(|(object_id, element_name)| {
                let key = crate::engine::block_in_wal::wal_resident_key(*object_id, Some(element_name));
                let now = shard
                    .wal_resident_blocks
                    .get(&key)
                    .map(|placement| (placement.log_id, placement.sequence));
                now == pass.wal_placements_seen.get(&key).copied()
            })
            .cloned()
            .collect();
        // THE BLOCKS THE LOG WAS HOLDING THAT THIS PASS TOOK OUT, those whose placement is still the
        // one a slice saw. A registration a writer has replaced since names a newer record, which the
        // pass did not move and must not be told it may retire.
        stats.relocated_wal_blocks = pass
            .relocated_wal_blocks
            .iter()
            .filter(|block| {
                let key = crate::engine::block_in_wal::wal_resident_key(
                    block.object_id,
                    block.element_name.as_deref(),
                );
                shard
                    .wal_resident_blocks
                    .get(&key)
                    .is_some_and(|now| now.log_id == block.from_log_id && now.sequence == block.from_sequence)
            })
            .cloned()
            .collect();
        self.check_compaction_publication()?;
        let index_bytes = self.publish_compacted_container_index(
            shard_id, shard, &stats, pass.target_block_slab_id,
        )?;
        self.check_compaction_publication()?;
        pass.image_published = true;
        phase_timing("finish_publish", shard_id, publish_started);
        self.clear_unpublished_compaction(shard_id);
        let anchor_started = std::time::Instant::now();
        let _ = self.index_log_store.append_index_bytes(shard_id, &index_bytes);
        phase_timing("finish_anchor", shard_id, anchor_started);
        Ok(())
    }
}

#[cfg(test)]
mod off_guard_finish_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    fn put(engine: &TemporalEngine, shard_id: ShardId, key: &str, value: &[u8]) {
        let result = engine.execute_durable(ExecuteRequest {
            shard_id,
            command: Command::StringSet { key: key.into(), value: value.to_vec() },
        });
        assert!(result.status.ok, "{:?}", result.status);
    }

    fn check(engine: &TemporalEngine, updated: bool) {
        check_key_zero(engine, updated.then_some(b"later".as_slice()));
    }

    fn check_key_zero(engine: &TemporalEngine, key_zero: Option<&[u8]>) {
        engine.cache().invalidate_shard(1).unwrap();
        for index in 0..8 {
            let expected = if index == 0 && key_zero.is_some() { key_zero.unwrap().to_vec() }
                else { format!("value-{index}").into_bytes() };
            let response = engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: format!("key-{index}") },
            });
            assert!(response.status.ok, "{:?}", response.status);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(expected) });
        }
    }

    fn fixture(root: &std::path::Path, retire: bool) -> (TemporalEngine, BTreeSet<u64>) {
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, root.join("cache"), root.join("blocks"), root.join("indexes"),
        );
        engine.load_shard(1);
        engine.load_shard(2);
        for index in 0..8 {
            put(&engine, 1, &format!("key-{index}"), format!("value-{index}").as_bytes());
        }
        assert!(engine.registration_count_for_test(1) > 0);
        if retire {
            engine.dump_and_reclaim_index_logs_with_min_reclaimable(1, 0).unwrap();
            assert_eq!(engine.registration_count_for_test(1), 0);
        }
        // The keys sit on the slab the writer is filling, which a pass never drains (it is the pass's
        // target). Seal it, so the slab these tests drain is one a pass may take.
        engine.block_store().roll_slab_for_shard(1).unwrap();
        let drain = (0..8).map(|index| {
            let address = engine.string_block_address(1, &format!("key-{index}")).unwrap();
            assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
            address.block_slab_id()
        }).collect();
        (engine, drain)
    }

    fn reopen(root: &std::path::Path, engine: TemporalEngine, updated: bool) -> TemporalEngine {
        reopen_key_zero(root, engine, updated.then_some(b"later".as_slice()))
    }

    fn reopen_key_zero(root: &std::path::Path, engine: TemporalEngine, key_zero: Option<&[u8]>) -> TemporalEngine {
        check_key_zero(&engine, key_zero);
        drop(engine);
        let recovered = TemporalEngine::with_local_dirs(
            1 << 20, root.join("restart-cache"), root.join("blocks"), root.join("indexes"),
        );
        recovered.load_shard(1);
        check_key_zero(&recovered, key_zero);
        recovered
    }

    fn parked_finish(supersede: bool) {
        struct ReleaseOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl ReleaseOnDrop {
            fn release(&mut self) {
                if let Some(sender) = self.0.take() { let _ = sender.send(()); }
            }
        }
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) { self.release(); }
        }
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), true);
        let old = engine.string_block_address(1, "key-0").unwrap();
        let parked = Arc::new(AtomicBool::new(false));
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut release = ReleaseOnDrop(Some(release_tx));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let compact_engine = engine.clone();
        let hook_parked = Arc::clone(&parked);
        let compact = std::thread::spawn(move || {
            let _placement = crate::engine::value_once_in_test(false);
            let _image = super::ImageFinish::opt_in();
            OFF_GUARD_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move |_, pass| {
                assert!(pass.rewritten_block_refs > 0);
                hook_parked.store(true, Ordering::Release);
                arrived_tx.send(()).unwrap();
                let result = release_rx.recv_timeout(Duration::from_secs(10));
                hook_parked.store(false, Ordering::Release);
                result.expect("finish was not explicitly released");
            })));
            compact_engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
            PASS_SUMMARY.with(|cell| cell.borrow().clone().unwrap())
        });
        arrived_rx.recv_timeout(Duration::from_secs(12)).unwrap();
        let foreground = engine.clone();
        let expected_old = old.clone();
        let writer = std::thread::spawn(move || {
            let _placement = crate::engine::value_once_in_test(false);
            let _image = super::ImageFinish::opt_in();
            assert_ne!(foreground.string_block_address(1, "key-0").unwrap(), expected_old);
            foreground.shards.with_state_mut(1, |state| assert!(state.is_some()));
            put(&foreground, 2, "peer", b"peer-value");
            if supersede {
                put(&foreground, 1, "key-0", b"later");
                foreground.flush_shard_index(1);
            }
            done_tx.send(std::fs::read(foreground.index_path(1)).unwrap()).unwrap();
        });
        let completed = done_rx.recv_timeout(Duration::from_secs(3));
        let completed_while_parked = completed.is_ok() && parked.load(Ordering::Acquire);
        release.release();
        writer.join().unwrap();
        let summary = compact.join().unwrap();
        assert!(completed_while_parked, "owner/peer progress required before finish release");
        assert!(summary.contains(if supersede { "image_published=false" } else { "image_published=true" }));
        let pins = engine.unpublished_compaction_slabs.read().unwrap();
        assert_eq!(pins.get(&1).is_some_and(|slabs| slabs.contains(&old.block_slab_id())), supersede);
        drop(pins);
        if supersede {
            assert_eq!(std::fs::read(engine.index_path(1)).unwrap(), completed.unwrap());
        }
        reopen(root.path(), engine, supersede);
    }

    #[test]
    fn productive_finish_publishes_physical_capture_off_guard() { parked_finish(false); }

    #[test]
    fn newer_checkpoint_wins_while_finish_is_parked() { parked_finish(true); }

    #[test]
    fn repeated_compaction_pins_union_prior_sources_per_shard() {
        let _placement = crate::engine::value_once_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let (engine, _) = fixture(root.path(), true);
        let original = std::sync::Arc::new(BTreeSet::from([1, 3]));
        engine.pin_unpublished_compaction(1, &original);
        engine.pin_unpublished_compaction(1, &original);
        let snapshot = engine.unpublished_compaction_slabs.read().unwrap()[&1].clone();
        assert!(std::sync::Arc::ptr_eq(&original, &snapshot));
        engine.pin_unpublished_compaction(2, &BTreeSet::from([9]).into());
        engine.pin_unpublished_compaction(1, &BTreeSet::from([2, 3]).into());
        engine.pin_unpublished_compaction(1, &BTreeSet::new().into());
        let pins = engine.unpublished_compaction_slabs.read().unwrap();
        assert_eq!(*pins[&1], BTreeSet::from([1, 2, 3]));
        assert_eq!(*pins[&2], BTreeSet::from([9]));
        assert_eq!(*snapshot, BTreeSet::from([1, 3]));
        drop(pins);
        let stale = std::sync::Arc::new(BTreeSet::from([1, 3, 99]));
        assert!(!engine.replace_compaction_pins(1, &original, stale.clone()));
        let larger = std::sync::Arc::new((1..=4096).collect::<BTreeSet<u64>>());
        for shard in 1..=64 {
            engine.pin_unpublished_compaction(shard, &larger);
        }
        engine.pin_unpublished_compaction(1, &original);
        let shared = engine.distinct_compaction_pins();
        assert_eq!(shared.len(), 1);
        assert!(std::sync::Arc::ptr_eq(&shared[0], &larger));
        engine.clear_unpublished_compaction(1);
        assert!(!engine.replace_compaction_pins(1, &larger, stale));
        engine.pin_unpublished_compaction(1, &BTreeSet::from([7000]).into());
        let current = engine.distinct_compaction_pins();
        assert_eq!(current.len(), 2);
        assert!(current.iter().any(|ids| ids.len() == 1 && ids.contains(&7000)));
        assert_eq!(shared[0].len(), 4096);
        assert!(!shared[0].contains(&7000));
    }

    #[test]
    fn failed_detached_barrier_keeps_sources_and_previous_base() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), true);
        let before = std::fs::read(engine.index_path(1)).unwrap();
        let expected = drain.clone();
        OFF_GUARD_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(|_, pass| {
            assert!(pass.rewritten_block_refs > 0);
            super::super::FAIL_NEXT_BARRIER.with(|cell| cell.set(true));
        })));
        let error = engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap_err();
        assert!(error.message.contains("injected barrier failure"), "{error:?}");
        assert_eq!(std::fs::read(engine.index_path(1)).unwrap(), before);
        assert!(expected.is_subset(engine.unpublished_compaction_slabs.read().unwrap().get(&1).unwrap()));
        reopen(root.path(), engine, false);
    }

    #[test]
    fn history_anchor_stays_inside_the_same_publication_gate() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), true);
        let visited = Arc::new(AtomicBool::new(false));
        let hook_visited = Arc::clone(&visited);
        OFF_GUARD_BEFORE_ANCHOR.with(|cell| *cell.borrow_mut() = Some(Box::new(move |engine| {
            assert!(!super::super::super::shard_write_guard::held());
            assert!(engine.checkpoint_publications.active_publication_is_locked_for_test(1));
            hook_visited.store(true, Ordering::Release);
        })));
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        assert!(visited.load(Ordering::Acquire));
        reopen(root.path(), engine, false);
    }

    #[test]
    fn detached_finish_preserves_the_changed_deadline_and_refreshes_its_rollup() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), true);
        let changed = engine.execute_durable(ExecuteRequest {
            shard_id: 1, command: Command::CommonExpire { key: "key-0".into(), ttl_ms: 3_600_000 },
        });
        assert!(changed.status.ok, "{:?}", changed.status);
        assert_eq!(engine.registration_count_for_test(1), 0);
        let deadline = engine.shards.with_state(1, |state| {
            *state.unwrap().expires_at_ms().get("key-0").unwrap()
        });
        std::thread::sleep(Duration::from_millis(20));
        let before = now_ms();
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        let after = now_ms();
        assert!(PASS_SUMMARY.with(|cell| cell.borrow().as_ref().unwrap().contains("image_published=true")));
        let bytes = std::fs::read(engine.index_path(1)).unwrap();
        let snapshot = decode_index_bytes(&bytes).unwrap();
        assert_eq!(snapshot.expires_at_ms().get("key-0"), Some(&deadline));
        let bucket = block_routing_bucket("key-0", 0, u32::MAX);
        let ttl = snapshot.bucket_index.bucket_map.get(&bucket).unwrap().ttl_ms.ms().unwrap();
        assert!((deadline.saturating_sub(after)..=deadline.saturating_sub(before)).contains(&ttl));
        drop(snapshot);
        let recovered = reopen(root.path(), engine, false);
        recovered.shards.with_state(1, |state| {
            assert_eq!(state.unwrap().expires_at_ms().get("key-0"), Some(&deadline));
        });
    }

    /// A SHARD WITH REGISTRATIONS FINISHES OFF THE GUARD. It used to finish entirely under the
    /// shard write guard (store-wide barrier, record fsync, serialize, image write), and that was
    /// every finish of a shard holding a log-resident block. The off-guard publish now runs for it:
    /// its hook fires, a write to the shard completes while the image is still to be written, and
    /// every value reads back after a restart.
    #[test]
    fn a_registered_shard_finishes_off_the_guard() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), false);
        assert!(engine.registration_count_for_test(1) > 0, "the shard must hold registrations");
        let reached = Arc::new(AtomicBool::new(false));
        let wrote = Arc::new(AtomicBool::new(false));
        let hook_reached = Arc::clone(&reached);
        let hook_wrote = Arc::clone(&wrote);
        OFF_GUARD_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move |this, _| {
            hook_reached.store(true, Ordering::Release);
            let writer = this.clone();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _placement = crate::engine::value_once_in_test(false);
                put(&writer, 1, "written-during-the-finish", b"while-the-image-waits");
                let _ = done_tx.send(());
            });
            hook_wrote.store(done_rx.recv_timeout(Duration::from_secs(5)).is_ok(), Ordering::Release);
        })));
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        OFF_GUARD_CAPTURED.with(|cell| cell.borrow_mut().take());
        assert!(reached.load(Ordering::Acquire), "a registered shard did not take the off-guard finish");
        assert!(wrote.load(Ordering::Acquire), "a write waited on the finish: the shard guard was held");
        let summary = PASS_SUMMARY.with(|cell| cell.borrow().clone().unwrap());
        assert!(summary.contains("image_published=true"), "{summary}");
        let recovered = reopen(root.path(), engine, false);
        let response = recovered.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: "written-during-the-finish".into() },
        });
        assert_eq!(
            response.response,
            CommandResponse::Bytes { value: Some(b"while-the-image-waits".to_vec()) }
        );
    }

    /// A REGISTERED SHARD'S FINISH WALKS NO REGISTRATION UNDER THE GUARD. Choosing what the finish
    /// retires reads every registration of the shard and every object it retains; that walk runs on
    /// the captured image after the guard is released. The fixture must reach the walk, or the
    /// count of zero proves nothing.
    #[test]
    fn a_registered_shards_finish_chooses_its_retirements_off_the_guard() {
        use crate::engine::compaction::{REGISTRY_WALKS_UNDER_SHARD_GUARD, ShardGuardHeldForTest};
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), false);
        assert!(engine.registration_count_for_test(1) > 0, "the shard must hold registrations");
        REGISTRY_WALKS_UNDER_SHARD_GUARD.with(|count| count.set(0));
        let reached = Arc::new(AtomicBool::new(false));
        let hook_reached = Arc::clone(&reached);
        OFF_GUARD_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(move |_, _| {
            hook_reached.store(true, Ordering::Release);
        })));
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        OFF_GUARD_CAPTURED.with(|cell| cell.borrow_mut().take());
        assert!(reached.load(Ordering::Acquire), "the finish did not take the off-guard publish");
        let under_guard = REGISTRY_WALKS_UNDER_SHARD_GUARD.with(|count| count.get());
        assert_eq!(under_guard, 0, "the finish walked the shard's registrations under the guard");
        // The same walk, marked, is counted: the instrument can see one.
        {
            let _held = ShardGuardHeldForTest::enter();
            crate::engine::block_in_wal::unreferenced_registrations(
                &engine.block_store, 1, &engine.wal_store, &Default::default(),
            );
        }
        assert!(REGISTRY_WALKS_UNDER_SHARD_GUARD.with(|count| count.get()) >= 1);
        reopen(root.path(), engine, false);
    }

    /// A VALUE REPLACED BETWEEN THE CAPTURE AND THE CHOICE KEEPS ITS NEW VALUE. The finish chooses
    /// its registrations from the capture after the guard is released, so a writer can replace a
    /// registered value first. Its new placement is not the one the capture holds, so it is not
    /// chosen, and the value it wrote reads back after a restart.
    #[test]
    fn a_value_replaced_before_the_choice_reads_back_new() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), false);
        assert!(engine.registration_count_for_test(1) > 0, "the shard must hold registrations");
        OFF_GUARD_CAPTURED.with(|cell| *cell.borrow_mut() = Some(Box::new(|this, _| {
            put(this, 1, "key-0", b"replaced-before-the-choice");
        })));
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        OFF_GUARD_CAPTURED.with(|cell| cell.borrow_mut().take());
        let recovered = reopen_key_zero(root.path(), engine, Some(b"replaced-before-the-choice"));
        let response = recovered.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: "key-0".into() },
        });
        assert_eq!(
            response.response,
            CommandResponse::Bytes { value: Some(b"replaced-before-the-choice".to_vec()) }
        );
    }

    /// A VALUE REPLACED BETWEEN THE DURABLE IMAGE AND THE RETIREMENT KEEPS ITS NEW VALUE. The finish
    /// chose its retirements against the placements it saw; a write after that names a newer record,
    /// which the re-check must leave registered, and which replay must give back after a restart.
    #[test]
    fn a_value_replaced_before_the_retirement_reads_back_new() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), false);
        let fired = Arc::new(AtomicBool::new(false));
        let hook_fired = Arc::clone(&fired);
        BEFORE_RETIRE_AFTER_PUBLISH.with(|cell| *cell.borrow_mut() = Some(Box::new(move |this| {
            hook_fired.store(true, Ordering::Release);
            put(this, 1, "key-0", b"later");
        })));
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        BEFORE_RETIRE_AFTER_PUBLISH.with(|cell| cell.borrow_mut().take());
        assert!(
            fired.load(Ordering::Acquire),
            "the finish retired nothing, so this fixture does not reach the re-check"
        );
        reopen(root.path(), engine, true);
    }

    /// A DUMP BETWEEN THE DURABLE IMAGE AND THE RETIREMENT LOSES NO VALUE. The dump captures the live
    /// shard while the finish's retirements are still registered, so its image -- the new base --
    /// can name a block by its log placement. The finish then retires that registration, and a log
    /// reclaim follows. The reclaim must keep every record the base still names: the persisted base
    /// image's floor is what holds them, and it is the only thing that does. A restart from that
    /// base must read every value back.
    ///
    /// PLANT: make the base image contribute no floor (`checked_wal_floor` -> `Ok(None)` in
    /// `persisted_images_wal_floor`); this test must then fail.
    #[test]
    fn a_dump_between_the_image_and_the_retirement_loses_no_value() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), false);
        let dumped = Arc::new(AtomicBool::new(false));
        let hook_dumped = Arc::clone(&dumped);
        BEFORE_RETIRE_AFTER_PUBLISH.with(|cell| *cell.borrow_mut() = Some(Box::new(move |this| {
            this.create_bucket_dump_manifest_and_clear(1, Vec::new(), false)
                .expect("the interleaved dump");
            hook_dumped.store(true, Ordering::Release);
        })));
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        BEFORE_RETIRE_AFTER_PUBLISH.with(|cell| cell.borrow_mut().take());
        assert!(
            dumped.load(Ordering::Acquire),
            "the finish retired nothing, so no dump ran between its image and its retirement"
        );
        let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        let _ = engine.apply_storage_wal_reclaim(plan);
        reopen(root.path(), engine, false);
    }

    /// NO CAPPED MAINTENANCE HOLD DOES DURABILITY IO. Every writer of a shard waits for a hold on it,
    /// so a maintenance step must not wait on IO inside one. A whole compaction pass on a shard that
    /// holds registrations -- the case whose finish used to fsync and write its image under the
    /// guard -- must take no barrier, relocation sync, image write, slab roll or slab directory
    /// listing inside any `with_state_mut_capped` hold. The positive control shows such IO inside a
    /// capped hold IS counted.
    ///
    /// PLANT: put `self.block_store.slab_ids()` back in `begin_pass`'s pin, or move the image
    /// write back under the guard; this test must then fail.
    #[test]
    fn no_capped_maintenance_hold_does_durability_io() {
        let _placement = crate::engine::value_once_in_test(false);
        let _image = super::ImageFinish::opt_in();
        let root = tempfile::tempdir().unwrap();
        let (engine, drain) = fixture(root.path(), false);
        assert!(engine.registration_count_for_test(1) > 0, "the shard must hold registrations");

        crate::snapshot_probe::reset();
        engine.shards.with_state_mut_capped(1, "io_control", |_, _| {
            engine.block_store.sync_durable().unwrap();
        });
        assert_eq!(
            crate::snapshot_probe::counts().io_under_shard_guard,
            1,
            "a barrier inside a capped hold was not counted, so a zero below would mean nothing"
        );

        crate::snapshot_probe::reset();
        engine.compact_shard_blocks_draining_sliced(1, drain, 2).unwrap();
        let counts = crate::snapshot_probe::counts();
        let summary = PASS_SUMMARY.with(|cell| cell.borrow().clone().unwrap());
        assert!(summary.contains("image_published=true"), "the pass published no image: {summary}");
        assert_eq!(counts.io_under_shard_guard, 0, "durability IO inside a capped hold: {counts:?}");
        assert_eq!(
            counts.slab_dir_listings_under_shard_guard, 0,
            "a slab directory listing inside a capped hold: {counts:?}"
        );
        reopen(root.path(), engine, false);
    }
}

impl SlicedPass {
    /// Fold one slice's outcome into the pass, and record the placement each container block the
    /// slice retired had in the log when it did, so the finish can tell a registration a writer has
    /// since replaced from one nobody has touched.
    fn note_slice(
        &mut self,
        shard_id: ShardId,
        shard: &ShardState,
        mut stats: CompactionRewriteStats,
        start_routing_bucket: u32,
        end_routing_bucket: u32,
    ) {
        add_to_sliced_pass_totals(&stats, self.target_block_slab_id);
        // THE RECORDS FOR WHAT THIS SLICE MOVED are built here, under the guard that moved it, and made
        // durable later, outside it (see `flush_relocation_records`).
        for moved in &stats.moved {
            if moved.old != moved.new {
                self.moved_bytes = self.moved_bytes.saturating_add(moved.new.length());
                self.pending_relocations.push(relocation_pair(
                    shard_id,
                    start_routing_bucket,
                    end_routing_bucket,
                    moved,
                ));
            }
        }
        stats.note_relocated_wal_blocks(shard_id, shard);
        self.relocated_wal_blocks.append(&mut stats.relocated_wal_blocks);
        for (object_id, element_name) in &stats.retired_container_wal_blocks {
            let key = crate::engine::block_in_wal::wal_resident_key(*object_id, Some(element_name));
            if let Some(placement) = shard.wal_resident_blocks.get(&key) {
                self.wal_placements_seen
                    .entry(key)
                    .or_insert((placement.log_id, placement.sequence));
            }
        }
        self.retired_container_wal_blocks.extend(stats.retired_container_wal_blocks);
        self.rewritten_block_refs += stats.rewritten_block_refs;
        self.slices += 1;
    }
}

#[cfg(test)]
mod relocation_barrier_tests {
    use super::*;

    fn pending(old: crate::block_store::ElementEntry, new: crate::block_store::ElementEntry) -> SlicedPass {
        let moved = super::super::compaction::MovedBlock {
            model_id: "string".into(), object_key: "key".into(), element_name: None,
            old: old.clone(), new: new.clone(),
        };
        SlicedPass {
            target_block_slab_id: new.block_slab_id(),
            drain_block_slab_ids: BTreeSet::from([old.block_slab_id()]),
            pre_round_slabs: BTreeSet::from([old.block_slab_id()]).into(),
            remaining_keys: Vec::new(), by_bucket: false, bucket_cursor: None,
            buckets_exhausted: true,
            retired_container_wal_blocks: Vec::new(), wal_placements_seen: HashMap::new(),
            relocated_wal_blocks: Vec::new(), rewritten_block_refs: 1, moved_bytes: 0, slices: 1,
            pending_relocations: vec![relocation_pair(0, 0, u32::MAX, &moved)],
            records_written: 0, records_failed: 0, image_published: false, bytes_written_before_relocation: 0,
            merge_blocks: None,
        }
    }

    #[test]
    fn delta_flush_validates_destination_owner_before_publishing() {
        for (owner, missing) in [(0, false), (42, false), (0, true)] {
            let root = tempfile::tempdir().unwrap();
            let engine = TemporalEngine::with_local_dirs(
                1 << 20, root.path().join("cache"), root.path().join("blocks"),
                root.path().join("indexes"),
            );
            let old = engine.block_store.append_block_of_object_for_shard(
                0, b"old", None, None, 0,
            ).unwrap();
            let new = engine.block_store.append_block_of_object_for_shard(
                owner, b"new", None, None, 0,
            ).unwrap();
            let mut pass = pending(old, new.clone());
            if missing { pass.pending_relocations[0].1.entry = None; }
            let before = engine.index_log_store.record_count(0).unwrap();
            engine.flush_relocation_records(0, &mut pass, true).unwrap();
            let valid = owner == 0 && !missing;
            assert_eq!(pass.records_failed, usize::from(!valid));
            assert_eq!(pass.records_written, usize::from(valid));
            assert_eq!(engine.index_log_store.record_count(0).unwrap(), before + usize::from(valid));
            assert_eq!(pass.pre_round_slabs.len(), 1);
            if valid { assert_eq!(engine.block_store.read(&new).unwrap(), b"new"); }
        }
    }
}

#[cfg(test)]
mod unkeyed_install_tests {
    use super::*;
    use crate::block_store::ElementEntry;
    use crate::engine::timestamped_series::{TimestampedSeries, TimestampedSeriesWrite};
    use std::collections::BTreeMap;

    fn block(engine: &TemporalEngine, model: &str, key: &str, bytes: &[u8]) -> ElementEntry {
        append_value(
            &engine.cache.for_shard(1), &engine.block_store, 1, bytes,
            Some(stable_block_object_id(1, model, key)), None,
            Some(block_routing_bucket(key, 0, u32::MAX)), false,
        )
        .unwrap()
    }

    /// A feature "f" whose points 1 and 2 share block A and whose point 3 is on block B, and a
    /// context node "n" on block C. The round snapshots and copies both objects with no guard; then
    /// `rewrite_point_three` stands in for a writer that replaced point 3 before the install.
    struct Round {
        _dir: tempfile::TempDir,
        engine: TemporalEngine,
        shard: ShardState,
        keys: HashSet<crate::engine::state::ModelKey>,
        stats: CompactionRewriteStats,
        a: ElementEntry,
        b: ElementEntry,
        c: ElementEntry,
        target: u64,
    }

    fn copied_round() -> Round {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let a = block(&engine, "feature", "f", b"points-one-and-two");
        let b = block(&engine, "feature", "f", b"point-three");
        let c = block(&engine, "context_node", "n", b"node");
        let mut shard = ShardState::default();
        shard.features_mut().insert(
            "f".into(),
            BTreeMap::from([(1u64, a.clone()), (2u64, a.clone()), (3u64, b.clone())]).into(),
        );
        shard.context_nodes_mut().insert("n".into(), c.clone());
        let target = engine.block_store.roll_slab_for_shard(1).unwrap().new_block_slab_id;
        let keys: HashSet<crate::engine::state::ModelKey> = HashSet::from([Arc::from("f"), Arc::from("n")]);
        // STEP 1: the snapshot names each distinct block once per object.
        let mut snapshot: Vec<(&'static str, String, ElementEntry)> = Vec::new();
        let mut seen = HashSet::new();
        visit_unkeyed_elements(&mut shard, &keys, &mut |model, key, _element, address| {
            if seen.insert((model, key.to_string(), address.clone())) {
                snapshot.push((model, key.to_string(), address.clone()));
            }
        });
        snapshot.sort_by(|left, right| (left.1.as_str(), left.2.block_slab_id(), left.2.offset())
            .cmp(&(right.1.as_str(), right.2.block_slab_id(), right.2.offset())));
        assert_eq!(snapshot.len(), 3, "blocks A and B of the feature and C of the node, once each");
        assert_eq!(snapshot.iter().filter(|(model, key, _)| *model == "feature" && key == "f").count(), 2);
        assert_eq!(snapshot.iter().filter(|(model, key, _)| *model == "context_node" && key == "n").count(), 1);
        // STEP 2: copy from the snapshot; the live maps are untouched.
        let mut stats = CompactionRewriteStats::for_round(target, u64::MAX, usize::MAX);
        for (model, key, address) in snapshot.iter_mut() {
            let bucket = block_routing_bucket(key, 0, u32::MAX);
            compact_block_addresses(
                &engine.block_store, &engine.cache.for_shard(1), 1, model,
                std::iter::once((bucket, std::borrow::Cow::Borrowed(key.as_str()), address)),
                &mut stats,
            )
            .unwrap();
        }
        assert_eq!(stats.moved.len(), 3);
        let series = shard.features_mut().get("f").unwrap();
        assert_eq!(TimestampedSeries::get(series, 3), Some(&b), "the copy must not touch the live series");
        Round { _dir: dir, engine, shard, keys, stats, a, b, c, target }
    }

    fn rewrite_point_three(round: &mut Round) -> ElementEntry {
        let fresh = block(&round.engine, "feature", "f", b"point-three-rewritten");
        let series = round.shard.features_mut().get_mut("f").unwrap();
        TimestampedSeriesWrite::set(series, 3, fresh.clone());
        fresh
    }

    fn point(round: &mut Round, at: u64) -> ElementEntry {
        let series = round.shard.features_mut().get("f").unwrap();
        TimestampedSeries::get(series, at).unwrap().clone()
    }

    fn node(round: &mut Round) -> ElementEntry {
        round.shard.context_nodes_mut().get("n").unwrap().clone()
    }

    #[test]
    fn an_unkeyed_round_with_no_writer_installs_every_copied_block() {
        let mut round = copied_round();
        let rejected = REJECTED_MOVES.with(std::cell::Cell::get);
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        assert_eq!(REJECTED_MOVES.with(std::cell::Cell::get), rejected);
        assert_eq!(round.stats.moved.len(), 3);
        let (one, two, three) = (point(&mut round, 1), point(&mut round, 2), point(&mut round, 3));
        assert_eq!(one, two, "two points that shared a block share its copy");
        for address in [one, three, node(&mut round)] {
            assert_eq!(address.block_slab_id(), round.target);
        }
        assert_ne!(point(&mut round, 1).block_slab_id(), round.a.block_slab_id());
        let _ = (&round.b, &round.c);
    }

    #[test]
    fn an_unkeyed_object_a_writer_changed_between_copy_and_install_keeps_every_block() {
        let mut round = copied_round();
        let fresh = rewrite_point_three(&mut round);
        let rejected = REJECTED_MOVES.with(std::cell::Cell::get);
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        // The feature lost block B to the writer, so NONE of its moves is installed: points 1 and 2
        // stay on A rather than the object being left half moved, and point 3 keeps the write.
        assert_eq!(REJECTED_MOVES.with(std::cell::Cell::get) - rejected, 2);
        assert_eq!(point(&mut round, 1), round.a);
        assert_eq!(point(&mut round, 2), round.a);
        assert_eq!(point(&mut round, 3), fresh);
        // The untouched object in the same round is installed.
        assert_eq!(node(&mut round).block_slab_id(), round.target);
        assert_eq!(round.stats.moved.len(), 1);
        assert_eq!(round.stats.moved[0].model_id, "context_node");
    }

    #[test]
    fn without_the_per_object_rule_a_changed_unkeyed_object_is_left_half_moved() {
        let mut round = copied_round();
        let fresh = rewrite_point_three(&mut round);
        INSTALL_PER_OBJECT.with(|rule| rule.set(false));
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        INSTALL_PER_OBJECT.with(|rule| rule.set(true));
        // What the rule prevents: A's copy is installed while B's move is dropped.
        assert_eq!(point(&mut round, 1).block_slab_id(), round.target);
        assert_eq!(point(&mut round, 3), fresh);
    }

    #[test]
    fn a_failed_read_of_a_still_named_unkeyed_block_stays_unreadable() {
        let mut round = copied_round();
        let named = round.b.clone();
        round.stats.unreadable_addresses.push(named.clone());
        round.stats.skipped_unreadable += 1;
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        assert_eq!(round.stats.unreadable_addresses, vec![named]);
        assert_eq!(round.stats.skipped_unreadable, 1);
    }
}


#[cfg(test)]
mod unkeyed_delete_install_tests {
    //! The install step for objects whose blocks carry no element name: a series names one block
    //! from many points, so its moves are matched by address, per object, all or nothing.
    use super::*;
    use crate::block_store::ElementEntry;
    use crate::engine::timestamped_series::{TimestampedSeries, TimestampedSeriesWrite};
    use std::collections::BTreeMap;

    fn block(engine: &TemporalEngine, model: &str, key: &str, bytes: &[u8]) -> ElementEntry {
        append_value(
            &engine.cache.for_shard(1), &engine.block_store, 1, bytes,
            Some(stable_block_object_id(1, model, key)), None,
            Some(block_routing_bucket(key, 0, u32::MAX)), false,
        )
        .unwrap()
    }

    /// A feature "f" whose points 1 and 2 share block A and whose point 3 is on block B, and a
    /// context node "n" on block C, snapshotted and copied the way a round does it (steps 1 and 2).
    struct Round {
        _dir: tempfile::TempDir,
        engine: TemporalEngine,
        shard: ShardState,
        keys: HashSet<crate::engine::state::ModelKey>,
        stats: CompactionRewriteStats,
        a: ElementEntry,
        b: ElementEntry,
        target: u64,
    }

    fn copied_round() -> Round {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        let a = block(&engine, "feature", "f", b"points-one-and-two");
        let b = block(&engine, "feature", "f", b"point-three");
        let c = block(&engine, "context_node", "n", b"node");
        let mut shard = ShardState::default();
        shard.features_mut().insert(
            "f".into(),
            BTreeMap::from([(1u64, a.clone()), (2u64, a.clone()), (3u64, b.clone())]).into(),
        );
        shard.context_nodes_mut().insert("n".into(), c);
        let target = engine.block_store.roll_slab_for_shard(1).unwrap().new_block_slab_id;
        let keys: HashSet<crate::engine::state::ModelKey> = HashSet::from([Arc::from("f"), Arc::from("n")]);
        // STEP 1, as the round does it: each distinct block once.
        let mut seen = HashSet::new();
        let mut unkeyed: Vec<(&'static str, String, ElementEntry)> = Vec::new();
        visit_unkeyed_elements(&mut shard, &keys, &mut |model, key, _element, address| {
            if seen.insert((model, key.to_string(), address.clone())) {
                unkeyed.push((model, key.to_string(), address.clone()));
            }
        });
        assert_eq!(unkeyed.len(), 3, "A is shared by two points and must be copied once");
        // STEP 2: copy from the snapshot only.
        let mut stats = CompactionRewriteStats::for_round(target, u64::MAX, usize::MAX);
        for (model, key, address) in unkeyed.iter_mut() {
            compact_block_addresses(
                &engine.block_store, &engine.cache.for_shard(1), 1, model,
                std::iter::once((block_routing_bucket(key, 0, u32::MAX), std::borrow::Cow::Borrowed(key.as_str()), address)),
                &mut stats,
            )
            .unwrap();
        }
        assert_eq!(stats.moved.len(), 3);
        let series = shard.features_mut().get("f").unwrap();
        assert_eq!(TimestampedSeries::get(series, 3), Some(&b), "the copy must not touch the live series");
        Round { _dir: dir, engine, shard, keys, stats, a, b, target }
    }

    fn point(round: &mut Round, at: u64) -> Option<ElementEntry> {
        let series = round.shard.features_mut().get("f").unwrap();
        TimestampedSeries::get(series, at).cloned()
    }

    fn node_slab(round: &mut Round) -> u64 {
        round.shard.context_nodes_mut().get("n").unwrap().block_slab_id()
    }

    fn rejected() -> usize {
        REJECTED_MOVES.with(std::cell::Cell::get)
    }

    #[test]
    fn a_series_block_shared_by_several_points_is_installed_once_for_all_of_them() {
        let mut round = copied_round();
        let before = rejected();
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        assert_eq!(rejected(), before);
        assert_eq!(round.stats.moved.len(), 3);
        let (one, two, three) = (point(&mut round, 1).unwrap(), point(&mut round, 2).unwrap(), point(&mut round, 3).unwrap());
        assert_eq!(one, two, "two points that shared a block must share its one copy");
        assert_ne!(one, round.a);
        assert_eq!(one.block_slab_id(), round.target);
        assert_eq!(three.block_slab_id(), round.target);
        assert_eq!(node_slab(&mut round), round.target);
    }

    #[test]
    fn a_series_point_deleted_between_copy_and_install_leaves_the_whole_series_unmoved() {
        let mut round = copied_round();
        // A writer drops point 3, the only point naming B.
        TimestampedSeriesWrite::clear(round.shard.features_mut().get_mut("f").unwrap(), 3);
        let before = rejected();
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        // B is no longer named, so the series is not intact and NONE of its moves is installed:
        // points 1 and 2 stay on A rather than the object being left half moved.
        assert_eq!(rejected() - before, 2);
        assert_eq!(point(&mut round, 1), Some(round.a.clone()));
        assert_eq!(point(&mut round, 2), Some(round.a.clone()));
        assert_eq!(point(&mut round, 3), None, "the delete must survive the install");
        // The untouched object in the same round is installed.
        assert_eq!(node_slab(&mut round), round.target);
        assert_eq!(round.stats.moved.len(), 1);
        assert_eq!(round.stats.moved[0].model_id, "context_node");
    }

    #[test]
    fn without_the_per_object_rule_a_series_with_a_deleted_point_is_left_half_moved() {
        let mut round = copied_round();
        TimestampedSeriesWrite::clear(round.shard.features_mut().get_mut("f").unwrap(), 3);
        INSTALL_PER_OBJECT.with(|rule| rule.set(false));
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        INSTALL_PER_OBJECT.with(|rule| rule.set(true));
        // CONTROL: what the rule prevents -- A's copy installed while B's move is dropped.
        assert_eq!(point(&mut round, 1).unwrap().block_slab_id(), round.target);
        assert_eq!(point(&mut round, 3), None);
    }

    #[test]
    fn a_failed_read_of_a_still_named_series_block_stays_unreadable() {
        let mut round = copied_round();
        let named = round.b.clone();
        round.stats.unreadable_addresses.push(named.clone());
        round.stats.skipped_unreadable += 1;
        install_copied_moves(1, &mut round.shard, &round.keys, &mut round.stats);
        assert_eq!(round.stats.unreadable_addresses, vec![named]);
        assert_eq!(round.stats.skipped_unreadable, 1, "a block a point still names must fail the pass");
        let _ = &round.engine;
    }
}

#[test]
fn merge_range_preserves_tier_order_tombstones_and_log_veto() {
    let mut blocks = vec![(2048, false); 4];
    blocks.extend([(1024, false); 3]);
    assert_eq!(merge_tier_range(&blocks, 0), Some((4..7, false)));
    assert_eq!(merge_tier_range(&blocks, 1), Some((0..4, true)));
    assert_eq!(merge_tier_range(&blocks, 2), Some((4..7, false)));
    let mut large = vec![(u64::MAX, false); 32];
    large.extend([(64, false); 65_536]);
    assert_eq!(merge_tier_range(&large, 0), Some((32..65_568, false)));
    large[0].1 = true;
    assert_eq!(merge_tier_range(&large, 0), None);
    assert_eq!(merge_tier_range(&[(64, false); 2], 0), None);
    assert_eq!(merge_tier_range(&[], 0), None);
}

#[test]
fn merge_owner_budget_crosses_reset_buckets_and_resumes_the_last_list() {
    use crate::engine::bucket_owners::BucketOwners;
    use crate::engine::storage_bucket_internals::StoredModelKind;
    let mut owners = BucketOwners::default();
    let key: Arc<str> = Arc::from("unmerged");
    let kind = StoredModelKind::ALL[0];
    for id in 0..4096 {
        owners.add(id, kind, &key);
        owners.reset_bucket(id);
    }
    for _ in 0..5 {
        owners.add(u32::MAX, kind, &key);
    }
    let shard = ShardState::default();
    let mut cursor = MergeScanCursor::default();
    let step = |owners: &BucketOwners, cursor: &mut MergeScanCursor, limit| {
        let mut scan = MergeScan::default();
        merge_scan_owners(&shard, owners, cursor, limit, &mut scan);
        assert!(scan.examined_objects <= limit && scan.examined_buckets <= limit);
        assert!(scan.candidates.is_empty());
        scan
    };
    for page in 0..64 {
        let scan = step(&owners, &mut cursor, 64);
        assert_eq!((scan.examined_buckets, scan.examined_objects), (64, 0));
        assert!(!scan.wrapped);
        assert_eq!(cursor.bucket, Some(page * 64 + 63));
        owners.forget_bucket(page * 64 + 63);
    }
    let first = step(&owners, &mut cursor, 2);
    assert_eq!((first.examined_buckets, first.examined_objects), (1, 2));
    assert_eq!(cursor.bucket, Some(u32::MAX));
    assert_eq!(cursor.next_owner, 2);
    let saved = cursor.clone();
    assert!(!step(&owners, &mut cursor, 0).wrapped);
    assert_eq!(cursor, saved);
    assert_eq!(step(&owners, &mut cursor, 2).examined_objects, 2);
    assert_eq!(cursor.next_owner, 4);
    let last = step(&owners, &mut cursor, 2);
    assert_eq!(last.examined_objects, 1);
    assert!(last.wrapped);
    assert_eq!(cursor, MergeScanCursor::default());
}
