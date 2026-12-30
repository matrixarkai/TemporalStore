// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Storage snapshot/sample reporting + bucket-index maintenance internals, split from engine.rs.
use crate::engine::timestamped_series::TimestampedSeries as _;
use super::*;

#[path = "affected_bucket_survivors.rs"]
mod affected_bucket_survivors;

#[path = "rebuild_dirty_capture.rs"]
mod rebuild_dirty_capture;
use rebuild_dirty_capture::{DirtyPositions, DirtyRebuildFailure};

#[cfg(test)]
#[path = "checked_rebuild_page_flags_tests.rs"]
mod checked_rebuild_page_flags_tests;

struct PreparedRebuildPages {
    entries: Vec<LiveBlockEntry>,
    known_clean: HashSet<(StoredModelKind, Arc<str>, ElementEntry)>,
}

fn prepare_rebuild_pages(shard: &ShardState, start: u32, end: u32)
    -> Result<PreparedRebuildPages, DirtyRebuildFailure>
{
    let mut dirty = DirtyPositions::default();
    for (bucket_id, bucket) in &shard.bucket_index.bucket_map {
        for (handle, block) in bucket.block_index.iter() {
            dirty.observe(*bucket_id, *handle, block);
        }
    }
    let qualified = dirty.qualify(&shard.bucket_index, &shard.dirty_objects)?;
    let mut entries = collect_model_live_block_entries_with_retained::<true>(shard);
    let known_clean = qualified.apply_for_first_index(&mut entries, start, end)?;
    Ok(PreparedRebuildPages { entries, known_clean })
}

pub(super) fn try_rebuild_bucket_block_ownership(
    shard_id: ShardId, shard: &mut ShardState, start: u32, end: u32,
) -> Result<(), DirtyRebuildFailure> {
    let prepared = prepare_rebuild_pages(shard, start, end)?;
    rebuild_bucket_block_ownership_from_entries(shard_id, shard, start, end, Some(prepared.entries));
    Ok(())
}

pub(super) fn try_rebuild_bucket_first_index(
    shard_id: ShardId, shard: &mut ShardState, start: u32, end: u32,
) -> Result<(), DirtyRebuildFailure> {
    let prepared = prepare_rebuild_pages(shard, start, end)?;
    rebuild_bucket_first_index_from_prepared::<true>(
        shard_id, shard, start, end, update_bucket_layout_with_live_objects, Some(prepared),
    );
    Ok(())
}

#[cfg(test)]
thread_local! {
    static SET_WRITE_SCANS: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
thread_local! {
    static VACATED_BLOCK_WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many times retiring a vacated block had to WALK the object's refs because the block it
/// computed was not the one filed, on this thread since the last reset.
#[cfg(test)]
pub(in crate::engine) fn vacated_block_walks_for_test(reset: bool) -> u64 {
    VACATED_BLOCK_WALKS.with(|walks| {
        let now = walks.get();
        if reset {
            walks.set(0);
        }
        now
    })
}

#[cfg(test)]
pub(super) fn note_set_write_scan(dirty: bool) {
    SET_WRITE_SCANS.with(|counts| {
        let (supersede, propagation) = counts.get();
        counts.set((supersede + u64::from(!dirty), propagation + u64::from(dirty)));
    });
}

#[cfg(test)]
#[path = "set_batch_work_tests.rs"]
mod set_batch_work_tests;

#[cfg(test)]
pub(super) fn dirty_propagation_visits() -> u64 {
    SET_WRITE_SCANS.with(|counts| counts.get().1)
}
use crate::engine::reports::StageWalkCharges;
use std::sync::Arc;


/// Drift checks run so far, and how many of them found a disagreement.
///
/// Process-wide and monotonic, so a soak can ask whether the maintained tally has EVER been wrong
/// without a report having to be plumbed anywhere. Reset only by the tests that read them.
pub static BLOCK_SLAB_LIVE_RECONCILES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub static BLOCK_SLAB_LIVE_DRIFTS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The per-slab live tally AS THE WALK SEES IT. This is the DEFINITION; the maintained counter is
/// held to it.
///
/// Deliberately built from `collect_live_block_entries` and not from the model maps: that walk is
/// what every existing per-slab live figure is built from -- the bucket index, plus the model-map
/// supplement for released buckets -- so the two sides of the drift check are the same question
/// asked twice, not two different questions that happen to be close.
pub(super) fn recompute_block_slab_live(shard: &ShardState) -> BTreeMap<u64, SlabLiveTally> {
    let mut tallies: BTreeMap<u64, SlabLiveTally> = BTreeMap::new();
    for entry in collect_live_block_entries(shard) {
        let tally = tallies.entry(entry.address.block_slab_id()).or_default();
        tally.block_refs = tally.block_refs.saturating_add(1);
        tally.bytes = tally.bytes.saturating_add(entry.address.length());
    }
    tallies
}

/// Compare the maintained tally against the walk, CORRECT the maintained one, and REPORT.
///
/// Three things in a fixed order, and the order is the design:
///
///   1. RECOMPUTE. The walk is the definition.
///   2. CORRECT. Recomputation wins. A maintained counter that has drifted is worse than one that
///      was never maintained, because everything downstream believes it; leaving it wrong to
///      preserve the evidence would be preserving evidence in the serving path.
///   3. REPORT. The difference is returned and tallied in `BLOCK_SLAB_LIVE_DRIFTS`. Never an
///      assert: a counting bug must not become an outage.
///
/// Called where the index is rebuilt wholesale -- a load, a manifest install, a bucket-ownership
/// rebuild -- which is where a walk is already being paid for, and on demand by the guard.
pub(super) fn reconcile_block_slab_live(shard: &mut ShardState) -> BlockSlabLiveDriftReport {
    let recomputed = recompute_block_slab_live(shard);
    let was_ready = shard.bucket_index.block_slab_live.is_ready();
    let mut report = BlockSlabLiveDriftReport {
        was_ready,
        ..BlockSlabLiveDriftReport::default()
    };
    let mut slabs: BTreeSet<u64> = recomputed.keys().copied().collect();
    slabs.extend(shard.bucket_index.block_slab_live.iter().map(|(id, _)| id));
    report.slabs_compared = slabs.len() as u64;
    if was_ready {
        let mut worst_bytes = 0_i64;
        for block_slab_id in slabs {
            let maintained = shard.bucket_index.block_slab_live.tally(block_slab_id);
            let walked = recomputed.get(&block_slab_id).copied().unwrap_or_default();
            let refs = maintained.block_refs as i64 - walked.block_refs as i64;
            let bytes = maintained.bytes as i64 - walked.bytes as i64;
            if refs == 0 && bytes == 0 {
                continue;
            }
            report.drifted_slabs = report.drifted_slabs.saturating_add(1);
            report.block_ref_drift = report.block_ref_drift.saturating_add(refs);
            report.byte_drift = report.byte_drift.saturating_add(bytes);
            if bytes.abs() > worst_bytes.abs() || report.worst_block_slab_id.is_none() {
                worst_bytes = bytes;
                report.worst_block_slab_id = Some(block_slab_id);
            }
        }
        BLOCK_SLAB_LIVE_RECONCILES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if !report.is_clean() {
            BLOCK_SLAB_LIVE_DRIFTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    shard.bucket_index.block_slab_live.reset_from(recomputed);
    report
}

/// Seed the maintained tally from the index, without reporting anything.
///
/// For the load and rebuild paths, where there is nothing to have drifted from: the index has just
/// been built or replaced, so a comparison against the walk would compare the walk with itself.
pub(super) fn seed_block_slab_live(shard: &mut ShardState) {
    let recomputed = recompute_block_slab_live(shard);
    shard.bucket_index.block_slab_live.reset_from(recomputed);
}

pub(super) fn storage_slab_integrity_report(
    shard_id: ShardId,
    recovery: &StorageRecoveryReport,
    boundary: &StorageRecoveryBoundaryReport,
) -> StorageSlabIntegrityReport {
    let indexed_block_slab_count = recovery.active_block_slab_ids.len();
    let discovered_block_slab_count = recovery.block_slab_reports.len();
    let live_block_slab_count = recovery.live_block_slab_ids.len();
    let orphan_block_slab_count = boundary.orphan_block_slab_ids.len();
    let stale_block_ref_count = boundary.stale_index_block_refs.len();
    let corrupt_block_slab_count = boundary.corrupt_block_slab_ids.len();
    let unreadable_block_ref_count = recovery.unreadable_block_refs.len();
    let unreadable_block_bytes = boundary.unreadable_block_bytes;
    let owner_mismatch_block_ref_count = boundary.owner_mismatch_block_refs.len();
    let missing_owner_block_ref_count = boundary.missing_owner_block_refs;
    let reclaim_required = orphan_block_slab_count > 0
        || recovery
            .block_slab_live_reports
            .iter()
            .any(|report| report.stale_block_estimate > 0);
    let integrity_ok = stale_block_ref_count == 0
        && corrupt_block_slab_count == 0
        && unreadable_block_ref_count == 0
        && unreadable_block_bytes == 0
        && owner_mismatch_block_ref_count == 0
        && missing_owner_block_ref_count == 0
        && recovery.all_live_blocks_readable;

    StorageSlabIntegrityReport {
        shard_id,
        indexed_block_slab_count,
        discovered_block_slab_count,
        live_block_slab_count,
        orphan_block_slab_count,
        stale_block_ref_count,
        corrupt_block_slab_count,
        unreadable_block_ref_count,
        unreadable_block_bytes,
        owner_mismatch_block_ref_count,
        missing_owner_block_ref_count,
        reclaim_required,
        integrity_ok,
    }
}

/// The slabs worth reclaiming, chosen from the per-slab live/stale tally.
///
/// This took a whole `StorageRecoveryReport` and read one field off it. Taking that field
/// directly is what lets the planner build the tally without the report's whole-store block
/// scan -- see `storage_reclaim_slab_reports`.
pub(super) fn storage_reclaim_candidates_from_slab_reports(
    block_slab_live_reports: &[StorageRecoverySlabLiveReport],
    fully_stale_slab_ids: &BTreeSet<u64>,
) -> Vec<StorageReclaimCandidate> {
    let mut candidates = block_slab_live_reports
        .iter()
        .filter_map(|report| {
            let fully_stale = fully_stale_slab_ids.contains(&report.block_slab_id);
            let stale_block_estimate = if fully_stale {
                report.block_count
            } else {
                report.stale_block_estimate
            };
            let stale_physical_bytes = if fully_stale {
                report.physical_bytes
            } else {
                report
                    .physical_bytes
                    .saturating_sub(report.live_physical_bytes)
            };
            if stale_block_estimate == 0 && stale_physical_bytes == 0 {
                return None;
            }
            let reclaim_score = stale_physical_bytes
                .saturating_mul(10_000_u64.saturating_sub(report.live_ref_density_basis_points))
                .saturating_div(10_000)
                .saturating_add(stale_block_estimate);
            // An entirely live owned slab includes a fixed format header in its physical
            // extent. Those bytes cannot be reclaimed by relocating its live records.
            if !fully_stale
                && reclaim_score == 0
                && report.live_block_refs == report.block_count
                && report.block_count != 0
            {
                return None;
            }
            Some(StorageReclaimCandidate {
                block_slab_id: report.block_slab_id,
                physical_bytes: report.physical_bytes,
                live_physical_bytes: report.live_physical_bytes,
                stale_physical_bytes,
                block_count: report.block_count,
                live_block_refs: report.live_block_refs,
                stale_block_estimate,
                live_ref_density_basis_points: report.live_ref_density_basis_points,
                reclaim_score,
                reason: if fully_stale {
                    "orphan_segment".to_string()
                } else {
                    "low_live_density".to_string()
                },
                // Marked by the plan, which can ask the block store.
                writer_slab: false,
            })
        })
        .collect::<Vec<_>>();
    candidates.sort_by(|left, right| {
        right
            .reclaim_score
            .cmp(&left.reclaim_score)
            .then_with(|| right.stale_physical_bytes.cmp(&left.stale_physical_bytes))
            .then_with(|| left.block_slab_id.cmp(&right.block_slab_id))
    });
    candidates
}

pub(super) fn annotate_storage_manager_admin_stage_fields(
    stages: &mut [StorageManagerStageReport],
    last_run_unix_ms: u64,
    duration_ms: u64,
    errors: &[String],
    retention_blockers: usize,
) {
    // `duration_ms` is deliberately NOT set here. It used to be, to the whole round's duration, for
    // every stage -- so all eight phases reported the same number and the published
    // `..._phase_duration_ms` series could not say which phase was slow, which is the only question
    // a per-phase duration exists to answer. Each stage now times itself as it is recorded, and the
    // round total lives on the cycle report instead of being copied across the stages.
    let _ = duration_ms;
    for stage in stages {
        stage.last_run_unix_ms = last_run_unix_ms;
        if stage.skipped && stage.skipped_reason.is_empty() {
            stage.skipped_reason = stage.reason.clone();
        }
        if !errors.is_empty() {
            let prefix = format!("{}:", stage.stage);
            stage.errors = errors
                .iter()
                .filter(|error| error.starts_with(&prefix))
                .cloned()
                .collect();
        }
        stage.bytes_reclaimed = stage
            .block_bytes_reclaimed
            .max(stage.cache_disk_bytes_removed)
            .max(stage.before_bytes.saturating_sub(stage.after_bytes));
        stage.blocks_compacted = stage.rewritten_block_refs;
        if stage.wal_floor_sequence == 0 {
            stage.wal_floor_sequence = stage.retain_from_wal_sequence;
        }
        if stage.index_log_floor_sequence == 0 {
            stage.index_log_floor_sequence = stage.retain_from_index_log_sequence;
        }
        if stage.retention_blockers == 0 {
            stage.retention_blockers = retention_blockers;
        }
        if stage.pressure_before == 0 {
            stage.pressure_before = stage.eviction_pressure_before.max(stage.before_bytes);
        }
        if stage.pressure_after == 0 {
            stage.pressure_after = stage.eviction_pressure_after.max(stage.after_bytes);
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct StorageManagerPhaseExecutor {
    round_started_unix_ms: u64,
    /// Monotonic start, for the DURATION.
    ///
    /// The unix millisecond above says WHEN the round began and is comparable across processes.
    /// It cannot say how LONG the round took: the clock behind it is adjustable, and an
    /// adjustment mid-round is indistinguishable from work -- which showed up as a round whose
    /// reported duration was shorter than the stages inside it.
    ///
    /// Passed in rather than captured here, because this executor is constructed at the END of a
    /// cycle. Capturing it here measures the finish and reports a round of zero, which is how the
    /// first version of this fix was caught.
    round_started_at: std::time::Instant,
}

impl StorageManagerPhaseExecutor {
    pub(super) fn new(round_started_unix_ms: u64, round_started_at: std::time::Instant) -> Self {
        Self {
            round_started_unix_ms,
            round_started_at,
        }
    }

    pub(super) fn annotate_reports(
        &self,
        stages: &mut [StorageManagerStageReport],
        errors: &[String],
        retention_blockers: usize,
    ) -> (u64, u64) {
        let round_elapsed = self.round_started_at.elapsed();
        let round_duration_ms = round_elapsed.as_millis() as u64;
        let round_duration_us = round_elapsed.as_micros() as u64;
        annotate_storage_manager_admin_stage_fields(
            stages,
            self.round_started_unix_ms,
            round_duration_ms,
            errors,
            retention_blockers,
        );
        (round_duration_ms, round_duration_us)
    }
}

#[derive(Debug, Clone)]
pub(super) struct LiveBlockEntry {
    pub(super) object_key: Arc<str>,
    pub(super) kind: StoredModelKind,
    pub(super) element_name: Option<Arc<str>>,
    pub(super) address: ElementEntry,
    pub(super) dirty: bool,
    pub(super) deleted: bool,
    pub(super) log_backed: bool,
    /// THE BUCKET THIS BLOCK IS ACTUALLY FILED UNDER, when the walk that produced the entry knew
    /// it -- which is whenever the entry came out of the bucket index.
    ///
    /// An address carries no routing bucket of its own: the wire slot `rs` is retired from
    /// `BlockAddressWire` entirely, so every index decodes into blocks that carry none -- one
    /// written before the field existed, one written while it did, and one written now all alike
    /// -- and `rebuild_bucket_first_index` stamps only the
    /// object id onto an address, so a block comes out of a reconstruct still unrouted. Five
    /// readers then had to answer "which bucket is this block in?" for themselves, and each
    /// answered it with `block_routing_bucket(key, 0, u32::MAX)` -- a hash over the WHOLE range,
    /// which is the bucket the block is filed under only when the shard is loaded on the whole
    /// range too. On a shard loaded `0..1023` it names a bucket the shard does not hold.
    ///
    /// `collect_bucket_index_live_block_entries` walks `bucket_map` and therefore HAS the answer;
    /// it was iterating `.values()` and discarding the key. Carrying it costs NOTHING -- see the
    /// note on the two-field shape below -- and removes the guess. An unset `filing_is_known`
    /// means the entry came from the model maps, where there is no filing to report; those
    /// callers keep the fallback they had.
    ///
    /// NOT the same question as `address.routing_bucket()`, which is what the BLOCK claims. This
    /// is where the INDEX has it. `validate_bucket_ownership_index_from_entries` exists to
    /// report when those two disagree, so the two must stay separately answerable.
    ///
    /// A BARE `u32` AND A FLAG RATHER THAN AN `Option<u32>`, AND THE DIFFERENCE IS 8 BYTES PER
    /// LIVE BLOCK. This struct aligns to 8 -- three `Arc` pointers and a `BlockAddress` -- so its
    /// three flags sat in three bytes with five of tail padding. A `u32` and a fourth flag fit
    /// that padding; an `Option<u32>` is eight bytes of its own and took the struct from 104 to
    /// 112. `a_live_block_entry_carries_pointers_not_text_and_the_hoist_lowered_the_peak` caught
    /// that, and it is the guard on a walk that materializes EVERY live block in the shard, so the
    /// right answer was to stop paying the eight bytes rather than to widen the bound.
    ///
    /// Read through [`LiveBlockEntry::filed_bucket`], never as the two fields.
    pub(super) filed_routing_bucket: u32,
    pub(super) filing_is_known: bool,
}

impl LiveBlockEntry {
    /// The bucket the INDEX has this block under, when the walk that produced the entry knew it.
    pub(super) fn filed_bucket(&self) -> Option<u32> {
        self.filing_is_known.then_some(self.filed_routing_bucket)
    }
}

#[derive(Debug, Default)]
pub(super) struct StorageBlockOwnershipValidation {
    pub(super) mismatches: Vec<StorageRecoveryBlockOwnerMismatch>,
    pub(super) missing_owner_block_refs: usize,
}

/// A key as a walk arm has it: a SHARED HANDLE where one exists, characters where none does.
///
/// WHY AN ENUM AND NOT A TYPE CHANGE. The `emit` closure took `&str`, which meant every arm handed
/// over characters and `collect_model_live_block_entries` rebuilt a handle from them -- measured at
/// two of the three allocations it makes per entry, 67% of the count on a whole-shard walk
/// (`what_a_whole_shard_live_block_walk_allocates_per_entry`).
///
/// A uniform `&ModelKey` parameter is impossible, and that is the whole reason this is an enum.
/// Every arm but one lends the handle it holds. The exception is the `context_entities` arm, which
/// COMPOSES its key from the collection key and the entity hash -- so the key it emits exists
/// nowhere to be borrowed, and no signature reaches that.
///
/// THIS LIST USED TO NAME TWO EXCEPTIONS AND IT WAS WRONG WITHIN TWO CHANGES. It also named the
/// timestamped-series arm, "generic over its map's key type and reaches `&str` through `Borrow`, so
/// it cannot produce a `&ModelKey` at all". That was true of the signature as written and not of
/// the code: all seven of its callers pass a `HashMap<ModelKey, _>`, so the bound was wider than
/// any of its uses, and narrowing it let the arm lend with zero call-site edits. The deferral was
/// an inference about callers I had not checked.
///
/// The same mistake sat in `emit_one_entry_a_block`'s note, which claimed its callers had no handle
/// and was corrected the same way. Two stale claims in this file, both mine, both written while
/// generalising from the arms I had looked at to the ones I had not.
///
/// So the enum carries whichever the arm actually has, and the caller decides what to do with it:
/// `as_str` to inspect, `to_handle` to keep. A handle-lending arm costs the caller a refcount bump
/// where it used to cost a `String` and an `Arc` built from it.
#[derive(Clone, Copy)]
pub(super) enum KeyRef<'a> {
    Shared(&'a ModelKey),
    Borrowed(&'a str),
}

impl<'a> KeyRef<'a> {
    pub(super) fn as_str(self) -> &'a str {
        match self {
            KeyRef::Shared(handle) => handle,
            KeyRef::Borrowed(text) => text,
        }
    }

    /// The handle to keep. Free for a lending arm -- a refcount bump -- and one allocation for an
    /// arm that had only characters, which is what it used to cost for every arm.
    pub(super) fn to_handle(self) -> ModelKey {
        match self {
            KeyRef::Shared(handle) => Arc::clone(handle),
            KeyRef::Borrowed(text) => Arc::from(text),
        }
    }
}

pub(super) fn live_block_entry(
    object_key: ModelKey,
    kind: impl AsRef<str>,
    element_name: Option<String>,
    address: ElementEntry,
) -> LiveBlockEntry {
    LiveBlockEntry {
        object_key,
        kind: stored_model_kind(kind.as_ref()),
        element_name: element_name.map(Arc::from),
        // A block materialized in the block store carries a real page_id; a block
        // backed only by the hot/append-log buffer does not. Evaluate before the
        // `address` field moves it.
        log_backed: address.block_id().is_none(),
        address,
        dirty: false,
        deleted: false,
        // A model-map walk reads the blocks an object owns, not the index that files them, so
        // this walk genuinely does not know. Says so rather than guessing.
        filed_routing_bucket: 0,
        filing_is_known: false,
    }
}

/// The same entry from a walk that DOES know the filing.
///
/// A bucket-scoped model-map walk selected this block BY its bucket, so it knows the answer as
/// exactly as the bucket-index walk does -- and an entry that reported "not filed" would send the
/// five `filed_bucket()` readers to a hash over the WHOLE keyspace, which names a bucket a shard
/// loaded on a narrow range does not hold. That fallback used to be unreachable because the address
/// answered first; it is reachable now, so the walks that know have to say so.
pub(super) fn live_block_entry_filed(
    object_key: ModelKey,
    kind: impl AsRef<str>,
    element_name: Option<String>,
    address: ElementEntry,
    routing_bucket: u32,
) -> LiveBlockEntry {
    let mut entry = live_block_entry(object_key, kind, element_name, address);
    entry.filed_routing_bucket = routing_bucket;
    entry.filing_is_known = true;
    entry
}

pub(super) fn storage_page_address_sample(
    shard_id: ShardId,
    address: &ElementEntry,
) -> StoragePageAddressSample {
    StoragePageAddressSample {
        shard_id,
        stored_slab_id: address.block_slab_id(),
        slab_id: address.block_slab_id(),
        block_id: address.block_id().unwrap_or(address.block_slab_id()),
        offset: address.offset(),
        length: address.length(),
        generation: address.generation().unwrap_or(0),
    }
}

pub(super) fn storage_block_address_sample(
    shard_id: ShardId,
    address: &ElementEntry,
) -> StorageBlockAddressSample {
    StorageBlockAddressSample {
        shard_id,
        stored_slab_id: address.block_slab_id(),
        block_id: address.block_slab_id(),
        offset: address.offset(),
        length: address.length(),
        // Not carried in the index any more; the block envelope holds it.
        checksum: String::new(),
    }
}

pub(super) fn storage_index_snapshot_with_samples(
    shard_id: ShardId,
    shard: &ShardState,
    snapshot: StorageIndexSnapshot,
) -> StorageIndexSnapshot {
    storage_index_snapshot_with_samples_from_entries(
        shard_id,
        &collect_live_block_entries(shard),
        snapshot,
    )
}

/// The same samples, from live-block entries the caller ALREADY has.
///
/// All four `*_snapshot_with_samples` builders run back to back inside ONE read lock in
/// `apply_storage_lifecycle`, and each was calling `collect_live_block_entries` for its own copy of
/// every live block -- then sorting all of it to take EIGHT samples. `who_walks_the_shard` measured
/// the four at 1.0x the shard apiece.
///
/// They differ only in sort order, so one walk serves all four and each sorts a vector of
/// REFERENCES rather than owning entries -- the shared walk is not traded for four clones.
///
/// Safe for the same reason as #1586: one lock, an unchanged `&ShardState`, nothing mutating
/// between them. And these feed report SAMPLES rather than a decision, so unlike the freshness
/// walk in `clear_dumped_bucket_dirty_state` (#1607) a shared snapshot cannot change what the
/// system DOES -- it only makes the four samples describe one moment instead of four.
pub(super) fn storage_index_snapshot_with_samples_from_entries(
    shard_id: ShardId,
    entries: &[LiveBlockEntry],
    mut snapshot: StorageIndexSnapshot,
) -> StorageIndexSnapshot {
    let mut entries: Vec<&LiveBlockEntry> = entries.iter().collect();
    entries.sort_by(|left, right| {
        (
            left.kind.as_str(),
            left.object_key.as_ref(),
            left.element_name.as_deref().unwrap_or(""),
            left.address.block_slab_id(),
            left.address.offset(),
        )
            .cmp(&(
                right.kind.as_str(),
                right.object_key.as_ref(),
                right.element_name.as_deref().unwrap_or(""),
                right.address.block_slab_id(),
                right.address.offset(),
            ))
    });

    const MAX_STORAGE_INDEX_SAMPLES: usize = 8;
    snapshot.page_index_entry_samples = entries
        .iter()
        .take(MAX_STORAGE_INDEX_SAMPLES)
        .map(|entry| {
            let page_address = storage_page_address_sample(shard_id, &entry.address);
            StoragePageIndexEntrySample {
                logical_key: entry.object_key.clone().to_string(),
                timestamp_range: None,
                block_addresses: vec![page_address],
                append_watermark: entry.address.offset(),
                generation: expected_live_block_object_id(shard_id, entry),
            }
        })
        .collect();
    snapshot.block_index_entry_samples = entries
        .iter()
        .take(MAX_STORAGE_INDEX_SAMPLES)
        .map(|entry| {
            let page_address = storage_page_address_sample(shard_id, &entry.address);
            let block_address = storage_block_address_sample(shard_id, &entry.address);
            StorageBlockIndexEntrySample {
                stored_slab_id: entry
                    .address
                    .slab_id()
                    .unwrap_or(entry.address.block_slab_id()),
                checksum: String::new(),
                generation: expected_live_block_object_id(shard_id, entry),
                page_address,
                block_address,
            }
        })
        .collect();

    let mut object_entries: BTreeMap<(String, String, String), StorageObjectIndexEntrySample> =
        BTreeMap::new();
    for entry in entries
        .iter()
        .take(MAX_STORAGE_INDEX_SAMPLES.saturating_mul(4))
    {
        let key = (
            entry.kind.to_string(),
            entry.kind.to_string(),
            entry.object_key.to_string(),
        );
        let sample = object_entries
            .entry(key)
            .or_insert_with(|| StorageObjectIndexEntrySample {
                model: entry.kind.to_string(),
                table: entry.kind.to_string(),
                object_key: entry.object_key.to_string(),
                block_chain: Vec::new(),
                delete_marker: entry.deleted,
                generation: expected_live_block_object_id(shard_id, entry),
            });
        if sample.block_chain.len() < MAX_STORAGE_INDEX_SAMPLES {
            sample
                .block_chain
                .push(storage_page_address_sample(shard_id, &entry.address));
        }
        sample.delete_marker |= entry.deleted;
        sample.generation = sample.generation.max(expected_live_block_object_id(shard_id, entry));
    }
    snapshot.object_index_entry_samples = object_entries
        .into_iter()
        .map(|(_, sample)| sample)
        .take(MAX_STORAGE_INDEX_SAMPLES)
        .collect();
    snapshot
}

pub(super) fn storage_gc_ref(entry: &LiveBlockEntry) -> String {
    match entry.element_name.as_deref() {
        Some(element_name) if !element_name.is_empty() => {
            format!("{}:{}:{}", entry.kind, entry.object_key, element_name)
        }
        _ => format!("{}:{}", entry.kind, entry.object_key),
    }
}

pub(super) fn storage_watermark_snapshot_with_samples(
    shard_id: ShardId,
    shard: &ShardState,
    snapshot: StorageWatermarkSnapshot,
) -> StorageWatermarkSnapshot {
    storage_watermark_snapshot_with_samples_from_entries(
        shard_id,
        shard,
        &collect_live_block_entries(shard),
        snapshot,
    )
}

/// The same samples, from live-block entries the caller ALREADY has. See
/// `storage_index_snapshot_with_samples_from_entries` for why sharing one walk across the four
/// sampling builders is safe.
///
/// This one is shaped differently from the other three and the difference is worth keeping in
/// view: it does NOT sort. It folds every entry into a per-bucket watermark map, so it reads the
/// entries once in whatever order they arrive. Anything that rewrites these four as a group has to
/// notice that -- treating them as one template is how a bulk edit of this set goes wrong.
pub(super) fn storage_watermark_snapshot_with_samples_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    mut snapshot: StorageWatermarkSnapshot,
) -> StorageWatermarkSnapshot {
    const MAX_STORAGE_WATERMARK_SAMPLES: usize = 8;
    let timestamp_ms = now_ms();
    let mut bucket_watermarks = BTreeMap::<u32, u64>::new();

    for (bucket_id, runtime_bucket) in &shard.bucket_index.bucket_map {
        bucket_watermarks.insert(*bucket_id, runtime_bucket.dirty_generation);
    }
    for entry in entries {
        let bucket_id = entry
            .filed_bucket()
            .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
        let generation = expected_live_block_object_id(shard_id, entry);
        bucket_watermarks
            .entry(bucket_id)
            .and_modify(|current| *current = (*current).max(generation))
            .or_insert(generation);
    }

    snapshot.append_watermark_samples = bucket_watermarks
        .iter()
        .take(MAX_STORAGE_WATERMARK_SAMPLES)
        .map(|(bucket_id, generation)| StorageAppendWatermarkSample {
            shard_id,
            bucket_id: *bucket_id,
            log_index: (*generation).max(snapshot.append_watermark),
            timestamp_ms,
        })
        .collect();
    if snapshot.append_watermark_samples.is_empty() && snapshot.append_watermark > 0 {
        snapshot
            .append_watermark_samples
            .push(StorageAppendWatermarkSample {
                shard_id,
                bucket_id: 0,
                log_index: snapshot.append_watermark,
                timestamp_ms,
            });
    }

    snapshot.compaction_watermark_samples = vec![StorageCompactionWatermarkSample {
        shard_id,
        safe_generation: snapshot.compaction_watermark,
        safe_timestamp_ms: snapshot.follower_cursor_safe_watermark,
        follower_floor: snapshot.follower_cursor_retention_floor,
    }];
    snapshot
}

pub(super) fn storage_gc_snapshot_with_samples(
    shard_id: ShardId,
    shard: &ShardState,
    snapshot: StorageGcSnapshot,
) -> StorageGcSnapshot {
    storage_gc_snapshot_with_samples_from_entries(
        shard_id,
        shard,
        &collect_live_block_entries(shard),
        snapshot,
    )
}

/// The same samples, from live-block entries the caller ALREADY has. See
/// `storage_index_snapshot_with_samples_from_entries` for why sharing one walk across the four
/// sampling builders is safe: one lock, an unchanged `&ShardState`, and these feed report SAMPLES
/// rather than a decision.
pub(super) fn storage_gc_snapshot_with_samples_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    mut snapshot: StorageGcSnapshot,
) -> StorageGcSnapshot {
    let mut entries: Vec<&LiveBlockEntry> = entries.iter().collect();
    entries.sort_by(|left, right| {
        (
            left.deleted,
            left.kind.as_str(),
            left.object_key.as_ref(),
            left.element_name.as_deref().unwrap_or(""),
            left.address.block_slab_id(),
            left.address.offset(),
        )
            .cmp(&(
                right.deleted,
                right.kind.as_str(),
                right.object_key.as_ref(),
                right.element_name.as_deref().unwrap_or(""),
                right.address.block_slab_id(),
                right.address.offset(),
            ))
    });

    const MAX_STORAGE_GC_SAMPLES: usize = 8;
    let now = now_ms();
    snapshot.delete_marker_samples = entries
        .iter()
        .filter(|entry| entry.deleted)
        .take(MAX_STORAGE_GC_SAMPLES)
        .map(|entry| StorageDeleteMarkerSample {
            ref_id: storage_gc_ref(entry),
            generation: expected_live_block_object_id(shard_id, entry),
            deleted_at_ms: now,
            reason: "object_tombstone".to_string(),
        })
        .collect();

    let follower_safe = snapshot.follower_cursor_safe_to_reclaim;
    let mut eligibility_samples: Vec<StorageGcEligibilitySample> = entries
        .iter()
        .filter_map(|entry| {
            let eligible_after_ms = shard
                .expires_at_ms()
                .get(entry.object_key.as_ref())
                .copied()
                .unwrap_or(0);
            let has_delete_marker = entry.deleted;
            let ttl_eligible = eligible_after_ms > 0 && eligible_after_ms <= now;
            if !has_delete_marker && !ttl_eligible {
                return None;
            }
            Some(StorageGcEligibilitySample {
                ref_id: storage_gc_ref(entry),
                eligible_after_ms,
                has_delete_marker,
                follower_safe,
                reclaimable_bytes: if follower_safe {
                    entry.address.length()
                } else {
                    0
                },
            })
        })
        .take(MAX_STORAGE_GC_SAMPLES)
        .collect();

    if eligibility_samples.is_empty() && snapshot.gc_eligible_record_count > 0 {
        eligibility_samples.push(StorageGcEligibilitySample {
            ref_id: "aggregate:gc_eligible_records".to_string(),
            eligible_after_ms: 0,
            has_delete_marker: snapshot.delete_marker_records > 0,
            follower_safe,
            reclaimable_bytes: if follower_safe {
                snapshot.reclaimable_bytes
            } else {
                0
            },
        });
    }
    snapshot.gc_eligibility_samples = eligibility_samples;

    snapshot.follower_cursor_safety_samples = vec![StorageFollowerCursorSafetySample {
        min_follower_cursor: snapshot.follower_cursor_retention_floor,
        blocked_reclaim_bytes: if follower_safe {
            0
        } else {
            snapshot.reclaimable_bytes
        },
        safe_to_reclaim: follower_safe,
    }];
    snapshot
}

pub(super) fn storage_topology_snapshot_with_samples(
    shard_id: ShardId,
    shard: &ShardState,
    snapshot: StorageTopologySnapshot,
) -> StorageTopologySnapshot {
    storage_topology_snapshot_with_samples_from_entries(
        shard_id,
        shard,
        &collect_live_block_entries(shard),
        snapshot,
    )
}

/// The same samples, from live-block entries the caller ALREADY has. See
/// `storage_index_snapshot_with_samples_from_entries` for why sharing one walk across the four
/// sampling builders is safe: one lock, an unchanged `&ShardState`, and these feed report SAMPLES
/// rather than a decision.
pub(super) fn storage_topology_snapshot_with_samples_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    mut snapshot: StorageTopologySnapshot,
) -> StorageTopologySnapshot {
    let mut entries: Vec<&LiveBlockEntry> = entries.iter().collect();
    entries.sort_by(|left, right| {
        (
            left.address
                .slab_id()
                .unwrap_or(left.address.block_slab_id()),
            left.address.block_slab_id(),
            left.address.offset(),
            left.kind.as_str(),
            left.object_key.as_ref(),
        )
            .cmp(&(
                right
                    .address
                    .slab_id()
                    .unwrap_or(right.address.block_slab_id()),
                right.address.block_slab_id(),
                right.address.offset(),
                right.kind.as_str(),
                right.object_key.as_ref(),
            ))
    });

    const MAX_STORAGE_TOPOLOGY_SAMPLES: usize = 8;
    #[derive(Default)]
    struct SlabUsageAcc {
        used_bytes: u64,
        stale_bytes: u64,
        slabs: BTreeSet<u64>,
        generation: u64,
    }
    #[derive(Default)]
    struct SlabAcc {
        stored_slab_id: u64,
        start_offset: u64,
        generation: u64,
        deleted_refs: u64,
        live_refs: u64,
    }
    #[derive(Default)]
    struct SlabAccumulator {
        min_offset: u64,
        max_offset: u64,
        generation: u64,
        deleted_refs: u64,
        live_refs: u64,
    }
    #[derive(Default)]
    struct BucketAcc {
        dirty_generation: u64,
        object_refs: BTreeSet<u64>,
        block_refs: Vec<StoragePageAddressSample>,
        delete_markers: BTreeSet<String>,
    }

    let mut slabs_usage = BTreeMap::<u64, SlabUsageAcc>::new();
    let mut slabs = BTreeMap::<u64, SlabAcc>::new();
    let mut slab_ranges = BTreeMap::<u64, SlabAccumulator>::new();
    let mut buckets = BTreeMap::<u32, BucketAcc>::new();

    for entry in &entries {
        let stored_slab_id = entry
            .address
            .slab_id()
            .unwrap_or(entry.address.block_slab_id());
        let slab_id = entry.address.block_slab_id();
        let generation = expected_live_block_object_id(shard_id, entry);
        let usage = slabs_usage.entry(stored_slab_id).or_default();
        usage.slabs.insert(slab_id);
        usage.generation = usage.generation.max(generation);
        if entry.deleted {
            usage.stale_bytes = usage.stale_bytes.saturating_add(entry.address.length());
        } else {
            usage.used_bytes = usage.used_bytes.saturating_add(entry.address.length());
        }

        let slab = slabs.entry(slab_id).or_insert_with(|| SlabAcc {
            stored_slab_id,
            start_offset: entry.address.offset(),
            ..SlabAcc::default()
        });
        slab.start_offset = slab.start_offset.min(entry.address.offset());
        slab.generation = slab.generation.max(generation);
        if entry.deleted {
            slab.deleted_refs = slab.deleted_refs.saturating_add(1);
        } else {
            slab.live_refs = slab.live_refs.saturating_add(1);
        }

        let range = slab_ranges
            .entry(stored_slab_id)
            .or_insert_with(|| SlabAccumulator {
                min_offset: entry.address.offset(),
                max_offset: entry.address.offset().saturating_add(entry.address.length()),
                ..SlabAccumulator::default()
            });
        range.min_offset = range.min_offset.min(entry.address.offset());
        range.max_offset = range
            .max_offset
            .max(entry.address.offset().saturating_add(entry.address.length()));
        range.generation = range.generation.max(generation);
        if entry.deleted {
            range.deleted_refs = range.deleted_refs.saturating_add(1);
        } else {
            range.live_refs = range.live_refs.saturating_add(1);
        }

        let bucket_id = entry
            .filed_bucket()
            .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
        let bucket = buckets.entry(bucket_id).or_default();
        bucket.dirty_generation = bucket.dirty_generation.max(generation);
        bucket.object_refs.insert(generation);
        if bucket.block_refs.len() < MAX_STORAGE_TOPOLOGY_SAMPLES {
            bucket.block_refs
                .push(storage_page_address_sample(shard_id, &entry.address));
        }
        if entry.deleted {
            bucket.delete_markers.insert(storage_gc_ref(entry));
        }
    }

    // Deleted identities come directly from the bucket rows, never from the live lookup.
    for (bucket_id, runtime_bucket) in &shard.bucket_index.bucket_map {
        let bucket = buckets.entry(*bucket_id).or_default();
        bucket.dirty_generation = bucket.dirty_generation.max(runtime_bucket.dirty_generation);
        bucket.object_refs
            .extend(runtime_bucket.object_index.iter().copied());
        for (_, block) in runtime_bucket.block_index.iter() {
            if bucket.block_refs.len() >= MAX_STORAGE_TOPOLOGY_SAMPLES {
                break;
            }
            bucket.block_refs
                .push(storage_page_address_sample(shard_id, &block.address));
            // Keep the scalar reader's first-row semantics without inverting every live ref.
            if let Some(beside) = block
                .deleted()
                .then(|| runtime_bucket.tombstone_element_at(&block.address))
                .flatten()
            {
                bucket.delete_markers
                    .insert(format!("{}:{}", block.model_id(), beside.object_key));
            }
        }
    }

    snapshot.storage_slab_usage_samples = slabs_usage
        .into_iter()
        .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
        .map(|(stored_slab_id, usage)| StorageSlabUsageSample {
            stored_slab_id,
            total_bytes: usage.used_bytes.saturating_add(usage.stale_bytes),
            used_bytes: usage.used_bytes,
            stale_bytes: usage.stale_bytes,
            slabs: usage.slabs.into_iter().collect(),
        })
        .collect();
    let stream_slabs = slabs.keys().copied().collect::<Vec<_>>();
    snapshot.stream_samples = (!stream_slabs.is_empty())
        .then(|| StorageStreamSample {
            stream_id: format!("shard:{shard_id}:block_stream"),
            rollover_count: snapshot.slab_open_count.saturating_sub(1),
            sealed_slab_count: snapshot.slab_sealed_count,
            slabs: stream_slabs
                .iter()
                .copied()
                .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
                .collect(),
        })
        .into_iter()
        .collect();
    snapshot.slab_samples = slabs
        .into_iter()
        .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
        .map(|(slab_id, slab)| StorageSlabSample {
            slab_id,
            stored_slab_id: slab.stored_slab_id,
            start_offset: slab.start_offset,
            sealed: slab.live_refs == 0 || slab.deleted_refs > 0,
            generation: slab.generation,
        })
        .collect();
    snapshot.slab_range_samples = slab_ranges
        .into_iter()
        .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
        .map(|(stored_slab_id, range)| StorageSlabSlabSample {
            stored_slab_id,
            block_range: vec![range.min_offset, range.max_offset],
            reclaim_state: if range.deleted_refs > 0 && range.live_refs == 0 {
                "reclaimable".to_string()
            } else if range.deleted_refs > 0 {
                "mixed_live_stale".to_string()
            } else {
                "live".to_string()
            },
            generation: range.generation,
        })
        .collect();
    snapshot.bucket_samples = buckets
        .into_iter()
        .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
        .map(|(bucket_id, bucket)| StorageBucketSample {
            bucket_id,
            dirty_generation: bucket.dirty_generation,
            object_refs: bucket
                .object_refs
                .into_iter()
                .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
                .collect(),
            block_refs: bucket
                .block_refs
                .into_iter()
                .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
                .collect(),
            delete_markers: bucket
                .delete_markers
                .into_iter()
                .take(MAX_STORAGE_TOPOLOGY_SAMPLES)
                .collect(),
            owner_mismatch_count: 0,
        })
        .collect();
    snapshot
}

/// Running total of live-block entries materialized by [`collect_live_block_entries`].
///
/// This walk is `O(live blocks)` and clones two strings per entry, and several callers run it on
/// a background loop, so its cost is easy to introduce and hard to notice. The counter makes it
/// measurable: a test can assert that a code path's scan volume does not grow with the store.
static LIVE_BLOCK_SCAN_ENTRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Live-block entries materialized since the last reset.
pub fn live_block_scan_entries() -> u64 {
    LIVE_BLOCK_SCAN_ENTRIES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the scan counter. For tests measuring one operation's scan volume.
pub fn reset_live_block_scan_entries() {
    LIVE_BLOCK_SCAN_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Live-block entries MATERIALIZED by the two bucket-scoped model-map walks, across every call.
///
/// [`release_bucket_blocks`] and [`reload_released_bucket`] each ask one question of the model
/// maps about a NAMED set of buckets. Nothing indexes the model maps by routing bucket, so both
/// have to walk them to ask it -- but neither has to build an owned entry for every live block in
/// the store on the way past, and until this counter existed nothing said which they did.
///
/// Distinct from [`LIVE_BLOCK_SCAN_ENTRIES`], which counts only what the wrapper
/// `collect_live_block_entries` materializes. Both of these paths call
/// `collect_model_live_block_entries` DIRECTLY and are invisible to that counter, which is why a
/// round whose release allocated four times per object in the store could report zero entries
/// scanned.
///
/// COUNTED, not timed, and independent of the counting allocator: a guard can assert this number
/// tracks the victims without `alloc-probe` being on. Process-wide, so a reader must reset it
/// immediately before the call it is measuring, and the suite it is read in runs single-threaded.
static BUCKET_SCOPED_MODEL_ENTRIES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Entries materialized by the bucket-scoped model-map walks since the last reset.
pub fn bucket_scoped_model_entries() -> u64 {
    BUCKET_SCOPED_MODEL_ENTRIES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the bucket-scoped walk counter. Pairs with [`bucket_scoped_model_entries`].
pub fn reset_bucket_scoped_model_entries() {
    BUCKET_SCOPED_MODEL_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Model-map addresses a walk LOOKED AT, across every tally.
///
/// [`BUCKET_SCOPED_MODEL_ENTRIES`] counts what a bucket-scoped walk EMITS, and that is bounded by
/// the buckets it was asked about. The pass underneath it is not: the maps are keyed by object
/// and the routing bucket is a field of the ADDRESS, so `accept` runs on every live address in
/// the shard before any of them is filtered away. A release of four buckets and a release of four
/// buckets on a store ten times the size therefore report the same emitted count while doing ten
/// times the work, and until this counter existed nothing in the tree could tell them apart.
///
/// Charged once per walk from a local tally, so the walk pays one atomic and not one per address.
/// Process-wide like its neighbours: reset immediately before the call being measured, and read
/// it in a single-threaded run.
static MODEL_MAP_ADDRESSES_VISITED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Model-map addresses visited since the last reset.
pub fn model_map_addresses_visited() -> u64 {
    MODEL_MAP_ADDRESSES_VISITED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the model-map visit counter. Pairs with [`model_map_addresses_visited`].
pub fn reset_model_map_addresses_visited() {
    MODEL_MAP_ADDRESSES_VISITED.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Times [`release_bucket_blocks`] actually ran its whole-store derivation.
///
/// [`MODEL_MAP_ADDRESSES_VISITED`] says how big the pass was; this says whether it happened. The
/// two are different questions and only one of them survives a store of any particular size: a
/// release that never reaches the model-map comparison visits zero addresses, and zero is also
/// what a counter wired to nothing reads. Counting the derivations separately means a guard can
/// assert the pass did NOT run without that assertion being satisfied by the counter being dead.
///
/// At most one per `release_bucket_blocks` call by construction -- the derivation covers the whole
/// candidate set in one pass and is memoized for the rest of the batch -- so the identity a guard
/// pins is `derivations == 1 if any candidate reached the comparison else 0`, whatever the batch
/// size and whatever the store size.
static BUCKET_RELEASE_MODEL_DERIVATIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Whole-store derivations run by the bucket release since the last reset.
pub fn bucket_release_model_derivations() -> u64 {
    BUCKET_RELEASE_MODEL_DERIVATIONS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the release-derivation counter. Pairs with [`bucket_release_model_derivations`].
pub fn reset_bucket_release_model_derivations() {
    BUCKET_RELEASE_MODEL_DERIVATIONS.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Actual bucket nodes visited while initializing resident-size accounting.
///
/// Deliberately its own counter rather than a site on [`BUCKET_BLOCK_INDEX_VISITS`]. That total
/// is asserted on by existing guards around maintenance rounds, and folding a new walk into it
/// would move their numbers without any of them being about this walk. What this one is for is
/// the eviction round, which reads resident bytes before and after its actuator. Warm reads use
/// the maintained total; a bulk mutable borrow invalidates it and the next read rebuilds it.
static BUCKET_INDEX_RESIDENT_BYTES_VISITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Bucket-index entries visited by the resident-bytes walk since the last reset.
pub fn bucket_index_resident_bytes_visits() -> u64 {
    BUCKET_INDEX_RESIDENT_BYTES_VISITS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the resident-bytes walk counter. Pairs with [`bucket_index_resident_bytes_visits`].
pub fn reset_bucket_index_resident_bytes_visits() {
    BUCKET_INDEX_RESIDENT_BYTES_VISITS.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Running total of bucket `block_index` entries visited by the bucket-maintenance walks.
///
/// Distinct from [`LIVE_BLOCK_SCAN_ENTRIES`], which counts materialized live-block entries. This
/// one counts the cheaper-looking `bucket.block_index.values()` passes -- `update_bucket_layout`
/// and the per-object dirty-state clear. Each is `O(blocks in the bucket)` and they run inside
/// loops over buckets, so their cost is a product, not a sum, and does not show up in any single
/// obvious place.
static BUCKET_BLOCK_INDEX_VISITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Bucket `block_index` entries visited since the last reset.
pub fn bucket_block_index_visits() -> u64 {
    BUCKET_BLOCK_INDEX_VISITS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Reset the bucket-visit counter. For tests measuring one operation's maintenance volume.
pub fn reset_bucket_block_index_visits() {
    BUCKET_BLOCK_INDEX_VISITS.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// The same two walks, accumulated for the STAGE of a maintenance round that is running.
///
/// Separate atomics rather than a second read of the two above, because the two questions have
/// different spans. [`LIVE_BLOCK_SCAN_ENTRIES`] answers "how much did this whole call walk", and
/// a reader resets it once around the call. These answer "how much did THIS STAGE walk", and are
/// read-and-cleared at every stage boundary -- the same discipline the round's `stage_clock`
/// already uses for `duration_ms`, so the stage rows tile the round rather than overlapping it.
///
/// KEEPING THEM SEPARATE IS THE POINT, not an accident of implementation. A residual computed as
/// "the whole call minus the stages" is only a reading if the two sides are measured by different
/// instruments; if the stage rows were slices of the same counter the subtraction would be an
/// identity, and an identity cannot notice a stage boundary that has drifted or a walk made
/// outside every stage. Both are charged by the same primitives below, and neither is derived
/// from the other.
static STAGE_LIVE_BLOCK_SCAN_ENTRIES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static STAGE_BUCKET_BLOCK_INDEX_VISITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
/// Served-index encodes charged to the stage that is running, and their bytes.
///
/// A WHOLE-STORE COST NEITHER WALK COUNTER CAN SEE. `serialize_index` encodes the entire served
/// index for the shard; its cost is the store, and it materialises no live-block entry and visits
/// no bucket `block_index`, so both counters above read zero across it. It is charged here so the
/// round's own rows account for it -- and so the part of the round that does it OUTSIDE every
/// stage shows up as a residual instead of as nothing.
static STAGE_INDEX_ENCODES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static STAGE_INDEX_ENCODE_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Charge one served-index encode to the running stage. Called by `note_index_encode`.
pub(super) fn note_stage_index_encode(bytes: usize) {
    STAGE_INDEX_ENCODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    STAGE_INDEX_ENCODE_BYTES.fetch_add(bytes as u64, std::sync::atomic::Ordering::Relaxed);
}

/// Read the current stage's walk charges and clear them for the next stage.
///
/// Read-and-clear in one call, so a stage cannot be charged twice and the next stage cannot
/// inherit this one's total.
pub fn take_stage_walk_charges() -> StageWalkCharges {
    StageWalkCharges {
        live_block_entries: STAGE_LIVE_BLOCK_SCAN_ENTRIES.swap(0, std::sync::atomic::Ordering::Relaxed),
        bucket_block_index_visits: STAGE_BUCKET_BLOCK_INDEX_VISITS
            .swap(0, std::sync::atomic::Ordering::Relaxed),
        index_encodes: STAGE_INDEX_ENCODES.swap(0, std::sync::atomic::Ordering::Relaxed),
        index_encode_bytes: STAGE_INDEX_ENCODE_BYTES
            .swap(0, std::sync::atomic::Ordering::Relaxed),
    }
}

/// Clear both stage accumulators without reporting them, so the first stage of a round is not
/// charged for whatever ran before the round started.
pub fn reset_stage_walk_charges() {
    STAGE_LIVE_BLOCK_SCAN_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
    STAGE_BUCKET_BLOCK_INDEX_VISITS.store(0, std::sync::atomic::Ordering::Relaxed);
    STAGE_INDEX_ENCODES.store(0, std::sync::atomic::Ordering::Relaxed);
    STAGE_INDEX_ENCODE_BYTES.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Charge both the whole-call and the per-stage live-block counters by `count`.
///
/// Tests only, and it exists for one job: planting a known quantity into the residual instrument
/// so a test can prove the subtraction recovers it exactly, rather than trusting that a zero
/// means nothing was missed.
#[cfg(test)]
pub fn plant_live_block_scan_entries_for_test(count: u64) {
    LIVE_BLOCK_SCAN_ENTRIES.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
    STAGE_LIVE_BLOCK_SCAN_ENTRIES.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
}

/// Which tally a model-map walk is charged to.
///
/// Named by the caller, applied by [`visit_model_live_blocks`] itself. The charge happens where
/// the blocks are EMITTED, not at the call site, because a call site that counts is a call site
/// the next caller forgets: [`LIVE_BLOCK_SCAN_ENTRIES`] was charged in exactly one place --
/// `collect_live_block_entries` -- while seven production call sites reached the same two walks
/// directly and were charged nothing at all.
///
/// There is deliberately NO uncounted variant. Every way of walking the model maps names one of
/// these three, so a walk added later cannot compile without saying where it is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ModelWalkTally {
    /// Walking every live block, owned or borrowed: [`LIVE_BLOCK_SCAN_ENTRIES`].
    WholeShardEntries,
    /// Materializing the blocks of NAMED routing buckets: [`BUCKET_SCOPED_MODEL_ENTRIES`].
    BucketScopedEntries,
    /// The promotion check's borrow-only pass: `PROMOTE_MODEL_MAP_BLOCKS`.
    PromotionCheckBlocks,
}

/// Charge live-block entries to the scan counter AND to the caller that asked for them.
///
/// `#[track_caller]` all the way down from the public walks, so a charge moved inward still
/// attributes to the same source line it did when the wrapper counted.
#[track_caller]
pub(super) fn note_live_block_scan(count: usize) {
    LIVE_BLOCK_SCAN_ENTRIES.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
    STAGE_LIVE_BLOCK_SCAN_ENTRIES.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
    let caller = std::panic::Location::caller();
    if let Ok(mut sites) = live_block_scan_sites().lock() {
        *sites
            .entry(format!("{}:{}", caller.file(), caller.line()))
            .or_insert(0) += count as u64;
    }
}

pub(super) fn note_bucket_block_visits(count: usize) {
    BUCKET_BLOCK_INDEX_VISITS.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
    STAGE_BUCKET_BLOCK_INDEX_VISITS.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
}

/// Per-site attribution for [`BUCKET_BLOCK_INDEX_VISITS`], so a scaling result names the walk that
/// caused it rather than leaving it to be inferred from arithmetic.
pub mod bucket_visit_sites {
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(super) static LAYOUT: AtomicU64 = AtomicU64::new(0);
    pub(super) static CLEAR_DIRTY: AtomicU64 = AtomicU64::new(0);
    /// THE TTL ROLLUP, NOT THE WHOLE REFRESH -- which the name does not say and a reader needs to
    /// know before drawing a conclusion from a zero.
    ///
    /// This is charged inside `refresh_one_bucket_runtime_flags`, but inside the
    /// `BucketTtlRollup::Recompute` arm AND inside the `else` of `if expires_at_ms.is_empty()`. So
    /// it counts blocks only when the caller asked for a TTL recompute and the shard holds at least
    /// one expiry. The write path passes `LeaveStale`, and a store that never sets a TTL takes the
    /// short-circuit, so on both of those this counter is zero no matter how many blocks the refresh
    /// walked.
    ///
    /// The refresh's own two folds are counted by [`FLAG_FOLDS`]. A probe reading this one to price
    /// them reported 0 against a bucket of 321 blocks, and a positive control -- calling the sweep
    /// deliberately -- also reported 0, which is how the gap was found.
    pub(super) static REFRESH_FLAGS: AtomicU64 = AtomicU64::new(0);
    pub(super) static REMOVE_ALL_BUCKETS: AtomicU64 = AtomicU64::new(0);
    /// Blocks actually visited by the two unconditional folds in `refresh_one_bucket_runtime_flags`:
    /// `all(block.deleted)` and `any(block.dirty)`.
    ///
    /// ITERATIONS TAKEN, NOT BUCKET LENGTH. Both folds short-circuit -- the comment at the fold says
    /// so -- so a bucket of 321 blocks can decide on block one. Charging `block_index.len()` would
    /// report the walk this refresh did NOT do; `inspect` charges what it did.
    pub(super) static FLAG_FOLDS: AtomicU64 = AtomicU64::new(0);

    /// `(layout, clear_dirty, refresh_flags, remove_all_buckets)` visits since the last reset.
    ///
    /// `refresh_flags` is the TTL rollup only -- see [`REFRESH_FLAGS`]. For the refresh's own folds
    /// call [`flag_folds`]; it is deliberately not in this tuple, so that adding it cannot silently
    /// change what an existing destructuring of four means.
    pub fn snapshot() -> (u64, u64, u64, u64) {
        (
            LAYOUT.load(Ordering::Relaxed),
            CLEAR_DIRTY.load(Ordering::Relaxed),
            REFRESH_FLAGS.load(Ordering::Relaxed),
            REMOVE_ALL_BUCKETS.load(Ordering::Relaxed),
        )
    }

    /// Blocks visited by the refresh's own folds since the last reset. See [`FLAG_FOLDS`].
    pub fn flag_folds() -> u64 {
        FLAG_FOLDS.load(Ordering::Relaxed)
    }

    pub fn reset() {
        for counter in [
            &LAYOUT,
            &CLEAR_DIRTY,
            &REFRESH_FLAGS,
            &REMOVE_ALL_BUCKETS,
            &FLAG_FOLDS,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
    }
}

fn note_site(site: &std::sync::atomic::AtomicU64, count: usize) {
    site.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
    note_bucket_block_visits(count);
}

/// Per-CALLER attribution for [`LIVE_BLOCK_SCAN_ENTRIES`], keyed by the source location that asked.
///
/// The total alone says a round walks the shard N times; it does not say WHO. Attributing it by
/// hand hit a wall: `apply_storage_lifecycle` measures 10.0x while every one of its callees sums
/// to 6.0x, and the remaining four walks are inside the body where no probe row can reach them.
/// Two earlier attributions failed the same way and were only closed by finding a call that no
/// grep had matched -- once a bare expression at the end of a function.
///
/// `#[track_caller]` gives the answer with NO call-site changes, which matters because this
/// function has about twenty of them and a threaded-through label would have to be right at every
/// one to be trustworthy. The location is resolved at compile time; the cost here is one map
/// update per CALL, on a path that is already walking every live block in the shard.
fn live_block_scan_sites() -> &'static std::sync::Mutex<std::collections::BTreeMap<String, u64>> {
    static SITES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
    > = std::sync::OnceLock::new();
    SITES.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()))
}

/// Entries materialized per calling site since the last reset, as `file:line -> entries`.
pub fn live_block_scan_sites_snapshot() -> std::collections::BTreeMap<String, u64> {
    live_block_scan_sites()
        .lock()
        .map(|sites| sites.clone())
        .unwrap_or_default()
}

/// Clear the per-site tallies. Pairs with [`reset_live_block_scan_entries`].
pub fn reset_live_block_scan_sites() {
    if let Ok(mut sites) = live_block_scan_sites().lock() {
        sites.clear();
    }
    #[cfg(test)]
    {
        if let Ok(mut times) = live_block_walk_times().lock() {
            times.clear();
        }
    }
}

/// How long each whole-shard walk ran, per calling site, in test builds: `file:line -> (calls,
/// total microseconds, longest microseconds)`. The entry counts above say how MANY blocks a site
/// walked; this says how long it held whatever guard its caller held while it did, which is what a
/// writer waiting on that guard sees. Also names the writer-stall probe's phase for the duration of
/// each walk (`walk file:line`), so a write that began inside a walk is attributed to it.
#[cfg(test)]
fn live_block_walk_times(
) -> &'static std::sync::Mutex<std::collections::BTreeMap<String, (u64, u128, u128)>> {
    static TIMES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeMap<String, (u64, u128, u128)>>,
    > = std::sync::OnceLock::new();
    TIMES.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()))
}

#[cfg(test)]
pub fn live_block_walk_times_snapshot() -> std::collections::BTreeMap<String, (u64, u128, u128)> {
    live_block_walk_times()
        .lock()
        .map(|times| times.clone())
        .unwrap_or_default()
}

/// Whether walks are timed. OFF unless a harness switches it on: a timer allocates (a site label,
/// a map entry), and the allocation guards that count a walk's bytes to the byte must not see it.
#[cfg(test)]
static WALK_TIMING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Switch the per-site walk timing on or off. Test builds only; the writer-wait harness turns it on
/// for its own rounds and off again.
#[cfg(test)]
pub fn set_walk_timing(on: bool) {
    WALK_TIMING.store(on, std::sync::atomic::Ordering::Relaxed);
}

/// Times one whole-shard walk for the writer-stall probe. Test builds only, and a no-op that
/// allocates nothing unless [`set_walk_timing`] switched it on.
#[cfg(test)]
pub(super) struct WalkTimer {
    previous: &'static str,
    site: String,
    started: std::time::Instant,
    armed: bool,
}

#[cfg(test)]
impl WalkTimer {
    #[track_caller]
    pub(super) fn start() -> Self {
        if !WALK_TIMING.load(std::sync::atomic::Ordering::Relaxed) {
            return Self {
                previous: "",
                site: String::new(),
                started: std::time::Instant::now(),
                armed: false,
            };
        }
        let caller = std::panic::Location::caller();
        let site = format!("{}:{}", caller.file(), caller.line());
        // The probe's phase is a `&'static str`; one leaked label per distinct site, in tests only.
        static LABELS: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<String, &'static str>>,
        > = std::sync::OnceLock::new();
        let label = *LABELS
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .entry(site.clone())
            .or_insert_with(|| Box::leak(format!("walk {site}").into_boxed_str()));
        let previous = super::writer_stall_probe::current_phase();
        super::writer_stall_probe::set_phase(label);
        Self {
            previous,
            site,
            started: std::time::Instant::now(),
            armed: true,
        }
    }
}

#[cfg(test)]
impl Drop for WalkTimer {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let elapsed = self.started.elapsed().as_micros();
        if let Ok(mut times) = live_block_walk_times().lock() {
            let entry = times.entry(self.site.clone()).or_insert((0, 0, 0));
            entry.0 += 1;
            entry.1 += elapsed;
            entry.2 = entry.2.max(elapsed);
        }
        super::writer_stall_probe::set_phase(self.previous);
    }
}

/// Both arms charge themselves, so this wrapper is no longer the only counted way in. It stays
/// `#[track_caller]` so a charge made further down still attributes to ITS caller.
#[track_caller]
pub(super) fn collect_live_block_entries(shard: &ShardState) -> Vec<LiveBlockEntry> {
    if shard.bucket_index.bucket_map.is_empty() {
        return collect_model_live_block_entries(shard);
    }
    let mut entries = Vec::new();
    visit_live_block_entries(shard, |entry| entries.push(entry));
    entries
}

#[track_caller]
pub(super) fn visit_live_block_entries(shard: &ShardState, mut visit: impl FnMut(LiveBlockEntry)) {
    if !shard.bucket_index.bucket_map.is_empty() {
        visit_bucket_index_live_block_entries(shard, visit);
    } else {
        for entry in collect_model_live_block_entries(shard) {
            visit(entry);
        }
    }
}

/// The live blocks relevant to a dump round selecting selected_buckets: a bucket-scoped walk
/// over those buckets' own nodes, supplemented -- per selected bucket that is ALSO released --
/// from that one bucket's own tracked released objects (or a bucket-scoped model-map fallback
/// if the per-bucket object list was not retained). Unlike visit_live_block_entries, this
/// never walks a bucket outside selected_buckets, so its cost is bounded by the round's own
/// cap rather than by the whole shard. Falls back to the whole-shard walk when
/// selected_buckets is empty, matching a bulk/full dump's existing behavior exactly.
#[track_caller]
pub(super) fn visit_live_block_entries_for_selected_buckets(
    shard: &ShardState,
    selected_buckets: &std::collections::BTreeSet<u32>,
    selected_owners: Option<&super::bucket_owners::BucketOwners>,
    mut visit: impl FnMut(LiveBlockEntry),
) {
    if selected_buckets.is_empty() {
        visit_live_block_entries(shard, visit);
        return;
    }
    let selected_vec: Vec<u32> = selected_buckets.iter().copied().collect();
    let buckets_iter = selected_vec.iter().filter_map(|bucket| {
        shard.bucket_index.bucket_map.get(bucket).map(|node| (bucket, node))
    });
    visit_bucket_nodes_live_block_entries_inner(
        shard, buckets_iter, Some(&selected_vec), selected_owners, &mut visit,
    );
    for &bucket in &selected_vec {
        if !shard.bucket_index.released_buckets.contains(&bucket) {
            continue;
        }
        let entries = match shard.bucket_index.released_bucket_objects.get(&bucket) {
            Some(objects) => collect_model_live_block_entries_of(shard, bucket, objects),
            None => collect_model_live_block_entries_in_bucket(shard, bucket),
        };
        for entry in entries {
            visit(entry);
        }
    }
}

/// Mark one object, and its bucket, dirty.
///
/// # IT IS NOT ASYNC-SPECIFIC, WHATEVER ITS OLD NAME SAID
///
/// This was `mark_async_dirty_object`, and the name cost a wrong conclusion: reading it, the
/// synchronous write path looked as though it already wrote through. It does not.
/// `what_a_synchronous_write_leaves_pending` measures both paths leaving the whole corpus pending,
/// 64 of 64, and the synchronous site called straight into here.
///
/// So the name described the caller it was first written for rather than a condition, and dirtying
/// is unconditional. Removing the write-back set needs the write path to become write-through,
/// which is a build and not a setting.
pub(super) fn mark_object_dirty(
    shard: &mut ShardState,
    object_key: &str,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) {
    let routing_bucket = block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
    mark_object_dirty_at_bucket(shard, object_key, routing_bucket);
}

pub(super) fn mark_object_dirty_at_bucket(
    shard: &mut ShardState,
    object_key: &str,
    routing_bucket: u32,
) {
    mark_object_dirty_at_bucket_with_policy::<true>(shard, object_key, routing_bucket);
}

/// Marks the object dirty and answers whether its existing blocks still need the push: false when
/// the object was already marked under this bucket, in which case an earlier mark already reached
/// every block it had.
pub(super) fn mark_object_dirty_at_bucket_deferred(
    shard: &mut ShardState,
    object_key: &str,
    routing_bucket: u32,
) -> bool {
    mark_object_dirty_at_bucket_with_policy::<false>(shard, object_key, routing_bucket)
}

fn mark_object_dirty_at_bucket_with_policy<const PROPAGATE: bool>(
    shard: &mut ShardState,
    object_key: &str,
    routing_bucket: u32,
) -> bool {
    // A MARK ON AN OBJECT THAT IS ALREADY MARKED HAS NOTHING LEFT TO PUSH.
    //
    // The push below visits every block the object has, so a write to a collection of N elements
    // cost N bucket and block lookups to set a flag that was already set: measured with callgrind
    // at 53% of the instructions of a run of single-element writes into sets of 10,000, and the
    // reason a write took 140 microseconds at 100 elements and 5,500 at 100,000.
    //
    // It is skipped only when the object is in the dirty index under THIS bucket, and that is
    // enough because the two ways a block stops being dirty both remove the object from the index
    // in the same step (the dump clears the blocks of each bucket it cleared and then drains
    // exactly those buckets; the per-object clear drops the key and then clears its blocks), and a
    // block filed after the mark is filed dirty by the writer that files it. The first mark after
    // either of those finds the object absent and pushes, as before.
    //
    // WHAT A BLOCK'S OWN BIT STILL MEANS INSIDE A MARKED OBJECT. A block filed or re-filed after the
    // mark (a rebuild of the ownership, a compaction move) may be clean while its object is marked.
    // That changes no answer, because the dirty index is what keeps the bucket dirty: the flag
    // refresh combines it with the blocks, and `clear_published_object_dirty_state`, which used to
    // assign from the blocks alone, now does too. This mark also sets the bucket dirty below.
    //
    // The deferred form is used only inside a batch, which pushes once at its end while it still
    // holds the shard, so the dirty index never holds an object whose push is outstanding when a
    // single write looks at it.
    let already_marked = shard.dirty_objects.is_marked_at(object_key, routing_bucket);
    // Recorded WITH the bucket that was just computed for it. Every consumer that asks which
    // bucket a dirty object belongs to used to recompute this hash for itself.
    // ONE COPY OF THE CHARACTERS -- see `DirtyObjectIndex::insert_shared`. The handle is read out
    // before the mutable borrow so the two do not overlap.
    let shared = shard.bucket_index.any_shared_object_key(object_key);
    match shared {
        Some(shared) => shard.dirty_objects.insert_shared(shared, routing_bucket),
        None => shard.dirty_objects.insert(object_key, routing_bucket),
    }
    // PUSHED, NOT PULLED -- see `push_object_dirty_onto_its_existing_blocks`. This is the second of
    // exactly two sites that mark an object dirty, and the invariant the tests pin is that BOTH
    // push: a mark that does not reach its blocks leaves the bucket reading clean.
    if PROPAGATE && !already_marked {
        super::push_object_dirty_onto_its_existing_blocks(shard, object_key);
    }
    let mut bucket = shard
        .bucket_index
        .bucket_map
        .entry(routing_bucket)
        .or_insert_with(|| BucketNode {
            routing_bucket,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true),
            ..BucketNode::default()
        });
    bucket.set_dirty(true);
    bucket.dirty_generation = bucket.dirty_generation.saturating_add(1).max(1);
    drop(bucket);
    note_bucket_flags_stale(shard, routing_bucket);
    !already_marked
}

fn collect_rebuild_tombstones<const INDEXED: bool>(shard: &ShardState)
    -> Vec<(u32, BlockIndex, Option<TombstoneElement>)>
{
    let mut entries = Vec::new();
    for (routing_bucket, bucket) in &shard.bucket_index.bucket_map {
        let indexed = INDEXED.then(|| {
            let mut rows = HashMap::new();
            for row in bucket.tombstone_elements.iter() {
                rows.entry(row.block).or_insert(row);
            }
            rows
        });
        for block in bucket.block_index.values().filter(|block| block.deleted()) {
            let row = match &indexed {
                Some(rows) => rows.get(&crate::engine::state::tombstone_block_key(&block.address)).copied(),
                None => bucket.tombstone_element_at(&block.address),
            };
            entries.push((*routing_bucket, block.clone(), row.cloned()));
        }
    }
    entries
}

fn file_rebuilt_block_refs(
    index: &mut CoreIndex,
    filed_blocks: &mut [(u32, u64, Arc<str>, BlockIndex)],
) {
    // The same ordering as BlockLookupRef. Each object's subsequence is ascending,
    // so fresh ref vectors append instead of shifting an ever-growing suffix.
    filed_blocks.sort_unstable_by_key(|row| (row.0, row.1));
    for (routing_bucket, handle, object_key, block) in filed_blocks {
        index.insert_object_block_lookup(*routing_bucket, *handle, object_key, block);
    }
}

#[cfg(test)]
#[path = "rebuilt_ref_filing_tests.rs"]
mod rebuilt_ref_filing_tests;

/// File a block at its new address, once. Several elements of a folded container point at one new
/// block, and a block whose handle is already held is not in the map twice, so it must not be in the
/// lookup twice either: the filing is skipped when the handle is already there.
#[allow(clippy::too_many_arguments)]
fn file_moved_block(
    shard: &mut ShardState,
    kind: StoredModelKind,
    object_key: &str,
    routing_bucket: u32,
    new: &ElementEntry,
    dirty: bool,
    deleted: bool,
) {
    let key: Arc<str> = shard
        .bucket_index
        .shared_object_key(kind.as_str(), object_key)
        .or_else(|| shard.bucket_index.any_shared_object_key(object_key))
        .unwrap_or_else(|| Arc::from(object_key));
    let entry = BlockIndex::new(kind, new.clone(), dirty, deleted);
    let handle = {
        let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
            return;
        };
        if bucket.block_index.get(&crate::engine::state::block_index_handle(&key, &entry)).is_some() {
            return;
        }
        bucket.insert_block(&key, entry.clone(), &mut shard.bucket_index.block_slab_live)
    };
    shard.bucket_index.insert_object_block_lookup(routing_bucket, handle, &key, &entry);
}

/// Replace, in the bucket index, the entry of each block a round moved. Returns false, having
/// changed nothing it cannot account for, when any block's old entry is not where the index should
/// hold it -- the caller then rebuilds from the model maps, which is always correct.
///
/// A relocation changes one thing about a block: its address. The handle a block is filed under
/// hashes the address, so the entry is removed under its old handle (which discharges the old slab
/// from the live tally) and filed under the new one (which charges the new slab), and the object's
/// lookup ref follows. The flags the entry carried travel with it. Nothing is staged for the WAL:
/// compaction records no outcome, the durable index is the only record of a move.
///
/// THE ENTRY IS FOUND THROUGH THE LOOKUP, the object's own slot, so the cost follows the blocks
/// moved and not the size of the shard. An entry that cannot be found there -- a released bucket,
/// or a folded block another element of the same object already moved -- is the fallback, not an
/// error.
pub(super) fn apply_relocations_in_place(
    shard: &mut ShardState,
    moved: &[super::compaction::MovedBlock],
) -> bool {
    if moved.is_empty() {
        return true;
    }
    if shard.bucket_index.names_no_object_blocks() {
        return false;
    }
    let mut touched: Vec<u32> = Vec::with_capacity(moved.len());
    // What each old block was, once it has been taken out: several elements can name one old block
    // (a folded container block), and each of them still has a new block to file.
    let mut taken: HashMap<(String, String, ElementEntry), (u32, bool, bool)> = HashMap::new();
    for block in moved {
        let taken_key = (block.model_id.clone(), block.object_key.clone(), block.old.clone());
        if let Some(&(routing_bucket, dirty, deleted)) = taken.get(&taken_key) {
            let kind = stored_model_kind(&block.model_id);
            file_moved_block(shard, kind, &block.object_key, routing_bucket, &block.new, dirty, deleted);
            continue;
        }
        let kind = stored_model_kind(&block.model_id);
        let found = shard
            .bucket_index
            .block_refs_for(kind.as_str(), &block.object_key, None)
            .and_then(|refs| {
                refs.iter()
                    .find(|block_ref| {
                        shard
                            .bucket_index
                            .bucket_map
                            .get(&block_ref.routing_bucket)
                            .and_then(|bucket| bucket.block_index.get(&block_ref.block_ref_key))
                            .is_some_and(|held| held.address == block.old)
                    })
                    .cloned()
            });
        let Some(block_ref) = found else {
            return false;
        };
        shard.bucket_index.remove_object_block_lookup_ref(
            kind.as_str(),
            &block.object_key,
            None,
            &block_ref,
        );
        let removed = {
            let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&block_ref.routing_bucket) else {
                return false;
            };
            // Taken out against a throwaway tally and discharged from the real one WITHOUT a stale
            // record: a block a round moved did not retire, its bytes are still where the old slab
            // is read from until the slab is dropped whole, and the funnel that records staleness
            // would claim them as garbage pending discard.
            bucket.block_index.remove(
                &block_ref.block_ref_key,
                &mut crate::engine::state::BlockSlabLiveIndex::default(),
                crate::engine::state::StaleCause::Overwrite,
            )
        };
        let Some(removed) = removed else {
            return false;
        };
        shard.bucket_index.block_slab_live.remove_address_unrecorded(&removed.address);
        taken.insert(taken_key, (block_ref.routing_bucket, removed.dirty(), removed.deleted()));
        file_moved_block(
            shard,
            kind,
            &block.object_key,
            block_ref.routing_bucket,
            &block.new,
            removed.dirty(),
            removed.deleted(),
        );
        touched.push(block_ref.routing_bucket);
    }
    touched.sort_unstable();
    touched.dedup();
    for routing_bucket in touched {
        note_bucket_flags_stale(shard, routing_bucket);
    }
    true
}

/// Build from the actual stores when a decoded owner is installed or its range changes.
pub(super) fn rebuild_live_blockless_owners(shard: &mut ShardState) {
    let (start, end) = shard.routing_range();
    let mut by_bucket = BTreeMap::<u32, BTreeSet<Arc<str>>>::new();
    for key in shard.seen.keys().chain(shard.buckets.keys())
        .chain(shard.control_state_changes.keys()).chain(shard.control_state_selection.keys())
    {
        let id = block_routing_bucket(key, start, end);
        by_bucket.entry(id).or_default().insert(Arc::clone(key));
    }
    shard.blockless_owners = by_bucket;
    for id in shard.blockless_owners.keys() {
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(id) {
            if bucket.deleted() {
                bucket.set_deleted(false);
            }
        }
    }
}

/// Reconcile one logical key after its accepted metadata change or removal.
/// Several metadata models at one key contribute one live owner.
pub(super) fn refresh_live_blockless_owner(shard: &mut ShardState, key: &str, start: u32, end: u32) {
    let routing_bucket = block_routing_bucket(key, start, end);
    let live_key = shard.seen.get_key_value(key).map(|(key, _)| key)
        .or_else(|| shard.buckets.get_key_value(key).map(|(key, _)| key))
        .or_else(|| shard.control_state_changes.get_key_value(key).map(|(key, _)| key))
        .or_else(|| shard.control_state_selection.get_key_value(key).map(|(key, _)| key));
    let had_owner = shard.blockless_owners.contains_key(&routing_bucket);
    let changed = match live_key {
        Some(key) => shard.blockless_owners.entry(routing_bucket).or_default().insert(Arc::clone(key)),
        None => {
            let Some(keys) = shard.blockless_owners.get_mut(&routing_bucket) else { return; };
            let removed = keys.remove(key);
            if keys.is_empty() {
                shard.blockless_owners.remove(&routing_bucket);
            }
            removed
        }
    };
    if changed || had_owner {
        let released = shard.bucket_index.released_buckets.contains(&routing_bucket);
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
            if shard.blockless_owners.contains_key(&routing_bucket) {
                bucket.set_deleted(false);
            } else {
                // Release retains the object identities after dropping the resident block map.
                // Deleted identities can also remain in that index, so count only live ones.
                let has_released_live_object = released
                    && bucket.object_index.iter().any(|id| !bucket.deleted_object_index.contains(id));
                let deleted = !has_released_live_object
                    && bucket.block_index.values().all(|block| block.deleted());
                bucket.set_deleted(deleted);
            }
        }
    }
}

pub(super) fn rebuild_bucket_block_ownership(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) {
    rebuild_bucket_block_ownership_with_relocations(
        shard_id, shard, start_routing_bucket, end_routing_bucket, &[],
    );
}

pub(super) struct StringRelocations<'a> {
    by_key: BTreeMap<&'a str, Option<&'a super::compaction::MovedBlock>>,
}

impl<'a> StringRelocations<'a> {
    pub(super) fn new(moved: &'a [super::compaction::MovedBlock]) -> Self {
        let mut by_key: BTreeMap<&str, Option<&super::compaction::MovedBlock>> = BTreeMap::new();
        for movement in moved {
            if movement.model_id != "string" || movement.element_name.is_some() {
                continue;
            }
            by_key.entry(movement.object_key.as_str())
                .and_modify(|prior| {
                    if prior.is_some_and(|held| held.old != movement.old || held.new != movement.new) {
                        *prior = None;
                    }
                })
                .or_insert(Some(movement));
        }
        Self { by_key }
    }

    pub(super) fn get(&self, key: &str) -> Option<&'a super::compaction::MovedBlock> {
        self.by_key.get(key).copied().flatten()
    }
}

pub(super) fn indexed_string_page_flags(
    shard: &ShardState,
    entry: &LiveBlockEntry,
    movement: Option<&super::compaction::MovedBlock>,
) -> Option<(bool, bool)> {
    if entry.kind.as_str() != "string"
        || shard.strings().get(entry.object_key.as_ref())?.address() != entry.address
    {
        return None;
    }
    let movement = movement.filter(|movement| {
        movement.model_id == "string"
            && movement.object_key.as_str() == entry.object_key.as_ref()
            && movement.element_name.is_none()
            && movement.new == entry.address
    });
    let mut current = None;
    let mut prior = None;
    let mut current_conflict = false;
    let mut prior_conflict = false;
    for block_ref in shard.bucket_index.object_block_refs("string", &entry.object_key)?.iter() {
        let block = shard.bucket_index.bucket_map.get(&block_ref.routing_bucket)?
            .block_index.get(&block_ref.block_ref_key)?;
        if block.model_id().as_str() != "string" {
            continue;
        }
        let flags = (block.dirty(), block.deleted());
        if block.address == entry.address {
            current_conflict |= current.is_some_and(|held| held != flags);
            current = Some(flags);
        } else if movement.is_some_and(|movement| block.address == movement.old) {
            prior_conflict |= prior.is_some_and(|held| held != flags);
            prior = Some(flags);
        }
    }
    if current.is_some() {
        (!current_conflict).then_some(current).flatten()
    } else {
        (!prior_conflict).then_some(prior).flatten()
    }
}

pub(super) fn rebuild_bucket_block_ownership_with_relocations(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    moved: &[super::compaction::MovedBlock],
) {
    let string_moves = StringRelocations::new(moved);
    let mut entries = Vec::new();
    // Capture page bits before the existing rebuild detaches their indexed authority.
    visit_model_live_blocks(
        shard,
        ModelWalkTally::WholeShardEntries,
        |_, _| true,
        |kind, object_key, element_name, address| {
            let mut entry = live_block_entry(
                object_key.to_handle(), kind.as_str(), element_name.map(str::to_string), address.clone(),
            );
            if kind == ModelKind::String {
                let bucket = block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket);
                if shard.bucket_index.released_buckets.contains(&bucket) {
                    restore_retained_inline_page_state(shard, &mut entry);
                } else if let Some(flags) = indexed_string_page_flags(
                    shard, &entry, string_moves.get(entry.object_key.as_ref()),
                ) {
                    (entry.dirty, entry.deleted) = flags;
                }
            }
            entries.push(entry);
        },
    );
    rebuild_bucket_block_ownership_from_entries(
        shard_id, shard, start_routing_bucket, end_routing_bucket, Some(entries),
    );
}

fn rebuild_bucket_block_ownership_from_entries(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    prepared_entries: Option<Vec<LiveBlockEntry>>,
) {
    // AND THE TOMBSTONE ENTRIES, WHICH THE MODEL MAPS CANNOT RE-DERIVE.
    //
    // This function rebuilds every bucket from `collect_model_live_block_entries`, and those maps hold
    // only LIVE elements -- a removed one is gone from `shard.bucket_index.sets` by construction. So a rebuild
    // produces one entry per live element and NONE for a removal, and the entry that keeps a removal's
    // tombstone block reachable is erased by any round that rebuilds. `compact_shard_blocks` calls this
    // directly, twice, and `promote_model_maps_to_bucket_index_authority` calls it as well; so before
    // this, a removal stopped being recorded in the blocks at the next compaction round and a
    // block-derived membership would have resurrected the element.
    //
    // THE ENTRIES ARE CARRIED OVER RATHER THAN RE-DERIVED, because they cannot be re-derived: nothing
    // outside the index knows a removal happened except the WAL, and a rebuild is not a replay. They
    // are filed back after the live rebuild, by the same function the removal path uses, so the
    // bucket accounting and the lookup skip are the ones that own those rules.
    //
    // Serialization is what makes this enough on the reload path: `block_index` carries `deleted` on
    // the wire, so a tombstone entry read back from a stored index survives, and a REPLAY re-files it
    // from the outcome's address instead. Between them the two paths cover every way an index arrives.
    // AND THE ELEMENT ROW BESIDE EACH, because the entry no longer names its element. A tombstone
    // carried across without its row survives as an entry nothing can identify: the next re-add
    // cannot find it to clear, so the removal is restated for ever and the retention stops being
    // bounded at one row per distinct element removed.
    let preserved_tombstones = collect_rebuild_tombstones::<true>(shard);
    // A physical rebuild has no durable publication receipt for either log.
    // Move the bucket's exact outstanding claims and deleted IDs to the
    // rebuilt node, including owners with no surviving block.
    let retained_owners = shard.bucket_index.bucket_map.iter_mut().filter_map(|(id, bucket)| {
        let dirty = bucket.dirty() || shard.dirty_objects.has_bucket(*id);
        let deleted = bucket.deleted();
        let has_empty_identity = bucket.block_index.is_empty() && !bucket.object_index.is_empty();
        (dirty || deleted || has_empty_identity || bucket.dirty_generation != 0
            || bucket.first_dirty_wal_sequence != 0 || bucket.first_dirty_index_log_sequence != 0
            || !bucket.deleted_object_index.is_empty()).then(|| {
            (*id, (
                bucket.dirty_generation,
                bucket.first_dirty_wal_sequence,
                bucket.first_dirty_index_log_sequence,
                std::mem::take(&mut bucket.deleted_object_index),
                has_empty_identity.then(|| std::mem::take(&mut bucket.object_index)),
                dirty,
                deleted,
            ))
        })
    }).collect::<BTreeMap<_, _>>();
    shard.bucket_index.bucket_map.clear();
    // AND THE LOOKUP WITH IT, because it describes the map that was just emptied.
    //
    // It used to survive this clear and be rebuilt wholesale at the end of the function. Now that
    // the refile below files each block as it goes, a surviving pre-compaction entry would be a
    // position naming a block that no longer exists -- so the structure has to start empty for the
    // filing to be the whole story. The ref total goes back to the zero a fresh index carries, for
    // the same reason: `insert_object_block_lookup` counts up from it, and a total carried over
    // from the emptied map would count blocks twice.
    shard.bucket_index.clear_object_blocks();
    shard.bucket_index.object_element_name_block_refs = Some(0);
    // The tally counts the map that was just emptied. Emptied with it, and re-earned by the
    // charges the inserts below make -- not by a walk afterwards, which is the walk this whole
    // change exists to remove and which a compaction round would pay twice.
    shard.bucket_index.block_slab_live.clear();
    // Released page bits were captured above from their separate authority. Membership remains
    // until refile finishes; no later whole-index walk may supplement these entries twice.
    // WHAT THE REFILE PLACES, SO THE LOOKUP CAN BE FILED FROM IT.
    //
    // Collected rather than filed inside the loop: the filing takes the whole index mutably and
    // the loop holds one bucket out of it, so it cannot happen there -- the same shape
    // `reload_released_bucket` already uses for the same reason.
    let mut filed_blocks: Vec<(u32, u64, Arc<str>, BlockIndex)> = Vec::new();
    for entry in prepared_entries.unwrap_or_else(|| collect_model_live_block_entries(shard)) {
        let routing_bucket =
            block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket);
        // THE OUT-OF-RANGE FILTER THAT STOOD HERE CANNOT FIRE ANY MORE, so it is gone rather than
        // kept as a `continue` nothing reaches.
        //
        // It read `if routing_bucket < start || routing_bucket > end { continue; }` and its only
        // possible input was an EXPLICIT bucket carried on the address -- a block whose stored bucket
        // fell outside the range the shard was loaded on. There are no explicit buckets: the line
        // above DERIVES the bucket as `start + FNV-1a-64(key) % (end - start + 1)`, which is inside
        // `start..=end` by construction (and `start` itself for a degenerate range).
        // `a_derived_bucket_is_always_inside_the_range_it_was_derived_on` drives that over many keys
        // and several ranges rather than leaving it as arithmetic in a comment.
        //
        // What this removes is not a check but a HAZARD: mx#1974 measured this filter dropping a
        // block from the index entirely when an explicit bucket sat outside the range, and bounded it
        // by showing the engine does not produce that state. It now cannot be produced at all.
        let object_id = expected_live_block_object_id(shard_id, &entry);
        let mut bucket = shard
            .bucket_index
            .bucket_map
            .entry(routing_bucket)
            .or_insert_with(|| {
                BucketNode {
                    routing_bucket,
                    flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
                    ..BucketNode::default()
                }
            });
        bucket.object_index.insert(object_id);
        // Charged as it goes, and then replaced wholesale by the `seed_block_slab_live` at the end
        // of this rebuild. Both, deliberately: the charge keeps this site honest if the shape of
        // the function changes, and the seed is what makes the result independent of whatever the
        // tally held before `bucket_map.clear()` above.
        let object_key = Arc::clone(&entry.object_key);
        let handle = bucket.insert_block(
            &object_key,
            BlockIndex::new(entry.kind, entry.address, entry.dirty, entry.deleted),
            &mut shard.bucket_index.block_slab_live,
        );
        // THE BLOCK IS TAKEN BACK OUT BY ITS HANDLE rather than cloned on the way in, so the
        // entry the lookup records is the entry the map HOLDS. A block whose handle collided
        // with an earlier one is not in the map twice and must not be in the lookup twice
        // either; that is the decoder's rule, read off the same reasoning.
        if let Some(placed) = bucket.block_index.get(&handle) {
            filed_blocks.push((routing_bucket, handle, object_key, placed.clone()));
        }
    }
    // The blocks are resident again. Clear before any later walk could supplement them twice.
    shard.bucket_index.released_buckets.clear();
    shard.bucket_index.released_block_states.clear();
    shard.bucket_index.released_bucket_objects.clear();
    file_rebuilt_block_refs(&mut shard.bucket_index, &mut filed_blocks);
    // FILE THE TOMBSTONE ENTRIES BACK, after the live rebuild and before the flag pass below, so the
    // `every_block_deleted` computation sees the finished bucket rather than a half-built one.
    //
    // Into the bucket each was FILED IN, not one recomputed from the key: the removal recorded that
    // bucket deliberately, because `block_routing_bucket(key, 0, u32::MAX)` -- the form the WAL outcome
    // uses -- is a different number from the shard's own range, and filing a tombstone under it put the
    // entry in a bucket holding nothing else for its object. That made the bucket all-tombstone (so a
    // twelve-member set reported as a deleted object) and made ownership validation refuse a whole
    // compaction round. Carrying the recorded bucket cannot reintroduce either.
    //
    // A tombstone whose element is LIVE AGAIN is dropped rather than filed. A re-add clears the
    // tombstone through `upsert_bucket_index_block_inner`'s retain, and a rebuild has to reach the same
    // state or it would resurrect a removal the store has already undone -- the mirror image of the
    // defect this whole change is about, and the one direction nothing else here would catch.
    let mut tombstones_refiled = 0usize;
    let mut rebuilt_rows = BTreeMap::<u32, Vec<TombstoneElement>>::new();
    for (routing_bucket, tombstone, element) in preserved_tombstones {
        let Some(element) = element else {
            // A TOMBSTONE NAMING NO ELEMENT CANNOT BE REFILED, and this is where that becomes
            // visible rather than theoretical. The handle a block is filed under is hashed from its
            // identity; a deleted block is not in the object lookup, so its row is the only thing
            // beside it that states one -- and a tombstone with no row states nothing. It is
            // dropped rather than filed under a guessed identity.
            //
            // MEASURED NOT TO HAPPEN, over 272 tests in the nine removal-shaped filters: the one
            // producer, `insert_container_tombstone_entry`, was never once reached with no element
            // to name. The detector was proved live by inverting it -- 22 hits under
            // `container_tombstone` when it asked for the opposite -- so the zero is a measurement
            // and not a sweep that matched nothing. `insert_container_tombstone_entry` now refuses
            // one in a debug build, which is what keeps this branch unreachable rather than rare.
            continue;
        };

        // IS THE ELEMENT LIVE AGAIN -- ASKED OF THE RESIDENT MAP, NOT OF THE LIVE ENTRIES.
        //
        // This compared the tombstone's name against the names on this object's LIVE entries. A
        // live entry carries no element name, so that test answered `Some(x) == None` for every
        // pair and never fired: the branch read as a correctness check and was unreachable. The
        // resident map is where the elements are named, and it is what the live entries above were
        // just derived from, so asking it is reading the same authority one element at a time.
        //
        // A tombstone with NO element row cannot be asked at all. It is refiled, which is the safe
        // direction: a refiled tombstone over a live element is still outranked by the live block's
        // later append position, where a DROPPED tombstone over a removed element resurrects it.
        let live_again = resident_holds_element_name(
            shard,
            tombstone.model_id(),
            &element.object_key,
            &element.element_name,
        );
        if live_again {
            continue;
        }
        let mut bucket = shard
            .bucket_index
            .bucket_map
            .entry(routing_bucket)
            .or_insert_with(|| {
                BucketNode {
                    routing_bucket,
                    flags: BucketFlags::default()
                        .with(BucketFlags::META_LOADED, true)
                        .with(BucketFlags::IN_MEMORY, true),
                    ..BucketNode::default()
                }
            });
        let address = tombstone.address.clone();
        let model_id = tombstone.model_id();
        bucket.insert_block(
            &element.object_key,
            tombstone,
            &mut shard.bucket_index.block_slab_live,
        );
        // AND ITS ELEMENT ROW TRAVELS WITH IT -- UNCONDITIONALLY NOW, because a tombstone with no
        // row was dropped above rather than refiled. Without the row the tombstone survives the
        // rebuild as an entry whose element nothing can name, so the next re-add cannot find it to
        // clear and the retention bound is gone.
        let mut element = element;
        element.model_id = model_id;
        element.block = crate::engine::state::tombstone_block_key(&address);
        rebuilt_rows.entry(routing_bucket).or_default().push(element);
        tombstones_refiled += 1;
    }
    for (routing_bucket, rows) in rebuilt_rows {
        let mut bucket = shard.bucket_index.bucket_map.get_mut(&routing_bucket).expect("refiled bucket exists");
        bucket.rebuild_tombstone_elements(rows);
    }
    for (routing_bucket, (generation, wal_claim, index_claim, deleted_ids, empty_identity, dirty, deleted)) in retained_owners {
        let mut bucket = shard.bucket_index.bucket_map.entry(routing_bucket)
            .or_insert_with(|| BucketNode { routing_bucket, ..BucketNode::default() });
        bucket.dirty_generation = generation;
        bucket.first_dirty_wal_sequence = wal_claim;
        bucket.first_dirty_index_log_sequence = index_claim;
        bucket.deleted_object_index = deleted_ids;
        let dirty = dirty || bucket.dirty();
        bucket.set_dirty(dirty);
        if bucket.block_index.is_empty() {
            if let Some(objects) = empty_identity {
                bucket.object_index = objects;
            }
            bucket.set_deleted(deleted && !shard.blockless_owners.contains_key(&routing_bucket));
        }
    }
    note_tombstones_refiled(tombstones_refiled);
    // THE WHOLE-SHARD REBUILD IS GONE FROM HERE, and the claim it stood for is checked instead.
    //
    // It cleared the lookup and re-filed every block in the shard, reading the object key off each
    // one. The refile above files as it goes, so there is nothing left for it to discover -- and
    // the rebuild was the last whole-shard reader of the identity ON a block, rebuilding the very
    // structure that is the identity BESIDE a block, which is circular and is why it has to go
    // rather than be rewritten to take the identities as a parameter.
    //
    // In a release build this is one fewer O(blocks) pass per compaction round, and the debug
    // verification that earned the removal has now been spent: it compared the lookup against the
    // blocks' own copies of the identity and the blocks have none. `engine_storage_state.rs` carries why a version
    // of it over one source would compare that source with itself.
    // THE INVERSION IS HOISTED, AND THE TWO BORROWS ARE SPLIT BY NAMING THE FIELDS. The derive
    // reads the object lookup while this loop holds the bucket map mutably, and both are fields of
    // one index -- so the split has to be written where the places are named, rather than inside a
    // method that would borrow the whole index. Built ONCE above a whole-shard pass, which is the
    // order that pass already pays; built per bucket it would be that order per bucket.
    let index = &mut shard.bucket_index;
    let keys = crate::engine::state::BlockKeysByPosition::from_homes(
        &index.objects,
        &index.object_block_lookup,
        &index.hashes,
        &index.sets,
        &index.zsets,
        &index.lists,
    );
    for bucket in index.bucket_map.values_mut() {
        bucket.set_meta_loaded(true);
        bucket.set_loading(false);
        bucket.set_in_memory(!bucket.block_index.is_empty());
        if !bucket.block_index.is_empty() {
            let every_block_deleted = bucket.block_index.values().all(|block| block.deleted());
            let has_live_blockless_owner = shard.blockless_owners.contains_key(&bucket.routing_bucket);
            bucket.set_deleted(every_block_deleted && !has_live_blockless_owner);
        }
        update_bucket_layout(shard_id, bucket, &keys);
    }
    // Every block above was charged as it was filed, and the tally started empty, so it now
    // describes exactly what `bucket_map` holds. Declaring that is the last step; confirming it
    // with a walk would cost a compaction round two whole-shard scans it does not need.
    shard.bucket_index.block_slab_live.mark_ready();
}

#[cfg(test)]
#[test]
fn physical_ownership_rebuild_preserves_pending_claims_and_empty_owner_state() {
    let mut shard = ShardState::default();
    let key = "restored-live-key";
    shard.set_routing_range(17, 19);
    let (start, end) = shard.routing_range();
    let live = block_routing_bucket(key, start, end);
    let mut empty = (start..=end).filter(|id| *id != live);
    let deleted_empty = empty.next().unwrap();
    let live_empty = empty.next().unwrap();
    // A physical inline String has ordinal zero. Check the complete stored address
    // before rebuild so the oracle measures rebuild, rather than inline encoding.
    let address = ElementEntry::try_from_parts(3, 16, 32, Some(0), None).unwrap();
    shard.set_string_address(key.into(), &address);
    assert_eq!(shard.string_address(key), Some(address.clone()));
    for (id, generation, wal, index, deleted) in [
        (live, 7, 41, 19, false),
        (deleted_empty, 8, 42, 20, true),
        (live_empty, 9, 43, 21, false),
    ] {
        let mut node = BucketNode {
            routing_bucket: id, dirty_generation: generation,
            first_dirty_wal_sequence: wal, first_dirty_index_log_sequence: index,
            ..BucketNode::default()
        };
        node.set_dirty(true);
        node.set_deleted(deleted);
        if deleted {
            node.deleted_object_index.insert(17);
        }
        shard.bucket_index.bucket_map.insert(id, node);
    }
    rebuild_bucket_block_ownership(1, &mut shard, start, end);
    refresh_bucket_runtime_flags_after_reconstruct(&mut shard);
    for (id, generation, wal, index, deleted) in [
        (live, 7, 41, 19, false),
        (deleted_empty, 8, 42, 20, true),
        (live_empty, 9, 43, 21, false),
    ] {
        let node = shard.bucket_index.bucket_map.get(&id).unwrap();
        assert!(node.dirty());
        assert_eq!(node.deleted(), deleted);
        assert_eq!(node.dirty_generation, generation);
        assert_eq!(node.first_dirty_wal_sequence, wal);
        assert_eq!(node.first_dirty_index_log_sequence, index);
        assert_eq!(node.deleted_object_index.contains(&17), deleted);
        assert_eq!(node.block_index.is_empty(), id != live);
    }
    assert_eq!(shard.string_address(key), Some(address));
}

#[cfg(test)]
#[test]
fn a_real_wal_resident_readd_clears_the_empty_deleted_owner_before_refresh() {
    let root = tempfile::tempdir().unwrap();
    let _value_once = super::value_once_in_test(true);
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"),
        root.path().join("indexes"),
    );
    engine.load_shard(1);
    let key = "compaction-owner-readd";
    let execute = |command| {
        let response = engine.execute_durable(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
    };
    execute(Command::StringSet { key: key.into(), value: vec![1; 96] });
    let (start, end) = engine.shards.with_state(1, |shard| shard.unwrap().routing_range());
    let bucket = block_routing_bucket(key, start, end);
    let id = stable_block_object_id(1, "string", key);
    engine.shards.with_state(1, |shard| {
        let address = shard.unwrap().string_address(key).unwrap();
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
    });
    execute(Command::StringDelete { key: key.into() });
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.unwrap();
        assert!(shard.string_address(key).is_none());
        let node = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(node.block_index.is_empty() && node.deleted());
        assert!(node.deleted_object_index.contains(&id));
        assert!(node.object_index.contains(&id));
        rebuild_bucket_block_ownership(1, shard, start, end);
        refresh_bucket_runtime_flags_after_reconstruct(shard);
        let node = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(node.deleted());
        assert!(node.object_index.contains(&id));
        assert!(node.deleted_object_index.contains(&id));
    });
    assert_eq!(engine.object_manager_runtime_report(1).delete_marker_object_count, 1);
    execute(Command::StringSet { key: key.into(), value: vec![2; 96] });
    engine.shards.with_state_mut(1, |shard| {
        let shard = shard.unwrap();
        let address = shard.string_address(key).unwrap();
        assert!(crate::wal_record::is_wal_resident(address.block_slab_id()));
        let node = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(!node.deleted());
        assert!(!node.deleted_object_index.contains(&id));
        refresh_bucket_runtime_flags_after_reconstruct(shard);
        let node = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(!node.deleted());
    });
    assert_eq!(
        engine.execute(ExecuteRequest { shard_id: 1, command: Command::StringGet { key: key.into() } }).response,
        CommandResponse::Bytes { value: Some(vec![2; 96]) },
    );
}

#[cfg(test)]
#[test]
fn accepted_blockless_request_revives_owner_without_erasing_deleted_string_identity() {
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"),
        root.path().join("indexes"),
    );
    engine.load_shard(1);
    let key = "compaction-blockless-readd";
    let execute = |command| {
        let response = engine.execute_durable(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
        response.response
    };
    execute(Command::StringSet { key: key.into(), value: vec![1; 96] });
    execute(Command::StringDelete { key: key.into() });
    let (start, end) = engine.shards.with_state(1, |shard| shard.unwrap().routing_range());
    let bucket = block_routing_bucket(key, start, end);
    let id = stable_block_object_id(1, "string", key);
    engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(node.block_index.is_empty() && node.deleted());
        assert!(node.object_index.contains(&id));
    });
    assert_eq!(
        execute(Command::SeenCheck { key: key.into(), member: b"first".to_vec(), window_ms: 60000 }),
        CommandResponse::Integer { value: 0 },
    );
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        rebuild_bucket_block_ownership(1, shard, start, end);
        refresh_bucket_runtime_flags_after_reconstruct(shard);
        let node = shard.bucket_index.bucket_map.get(&bucket).unwrap();
        assert!(node.block_index.is_empty() && !node.deleted());
        assert!(node.object_index.contains(&id));
        assert!(node.deleted_object_index.contains(&id));
    });
    assert_eq!(execute(Command::SeenCard { key: key.into() }), CommandResponse::Integer { value: 1 });
    assert_eq!(engine.object_manager_runtime_report(1).delete_marker_object_count, 1);
}

#[cfg(test)]
#[test]
fn deleting_the_last_physical_key_preserves_a_live_blockless_peer_in_its_bucket() {
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"),
        root.path().join("indexes"),
    );
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 17, end_routing_bucket: 17, readonly: false, table_name: String::new(),
    }).status.ok);
    let execute = |command| {
        let response = engine.execute_durable(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
        response.response
    };
    let physical = "physical";
    let metadata = "metadata";
    execute(Command::StringSet { key: physical.into(), value: vec![1; 96] });
    execute(Command::SeenCheck { key: metadata.into(), member: b"accepted".to_vec(), window_ms: 60000 });
    execute(Command::StringDelete { key: physical.into() });
    let id = stable_block_object_id(1, "string", physical);
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        let node = shard.bucket_index.bucket_map.get(&17).unwrap();
        assert!(node.block_index.is_empty() && !node.deleted());
        let claims = (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.dirty_generation);
        rebuild_bucket_block_ownership(1, shard, 17, 17);
        refresh_bucket_runtime_flags_after_reconstruct(shard);
        let node = shard.bucket_index.bucket_map.get(&17).unwrap();
        assert!(node.block_index.is_empty() && !node.deleted());
        assert_eq!((node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.dirty_generation), claims);
        assert!(node.deleted_object_index.contains(&id) && node.object_index.contains(&id));
    });
    assert_eq!(execute(Command::SeenCard { key: metadata.into() }), CommandResponse::Integer { value: 1 });
    assert_eq!(engine.object_manager_runtime_report(1).delete_marker_object_count, 1);
    drop(engine);
    let reopened = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"),
        root.path().join("indexes"),
    );
    assert!(reopened.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 17, end_routing_bucket: 17, readonly: false, table_name: String::new(),
    }).status.ok);
    assert_eq!(reopened.execute(ExecuteRequest {
        shard_id: 1, command: Command::SeenCard { key: metadata.into() },
    }).response, CommandResponse::Integer { value: 1 });
    reopened.shards.with_state(1, |state| {
        let shard = state.unwrap();
        assert!(shard.blockless_owners.get(&17).is_some_and(|keys| keys.contains(metadata)));
        assert!(shard.bucket_index.bucket_map.get(&17).is_none_or(|bucket| !bucket.deleted()));
    });
}

#[cfg(test)]
#[test]
fn deleting_last_metadata_keeps_released_physical_owner_live() {
    let _physical = crate::engine::value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        root.path().join("cache"),
        root.path().join("blocks"),
        root.path().join("indexes"),
    );
    assert!(engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
        start_routing_bucket: 17, end_routing_bucket: 17, readonly: false, table_name: String::new(),
    }).status.ok);
    let execute = |command| {
        let response = engine.execute_durable(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
        response.response
    };
    let physical = "released-physical";
    let metadata = "last-metadata";
    let value = vec![7; 128];
    execute(Command::StringSet { key: physical.into(), value: value.clone() });
    execute(Command::SeenCheck {
        key: metadata.into(), member: b"accepted".to_vec(), window_ms: 60000,
    });
    assert_eq!(execute(Command::SeenCard { key: metadata.into() }), CommandResponse::Integer { value: 1 });

    // Complete the durable manifest and acknowledge the two published records before ordinary release.
    engine.create_bucket_dump_manifest(1, [17]).expect("durable bucket image");
    let id = stable_block_object_id(1, "string", physical);
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        clear_published_object_dirty_state(shard, metadata);
        clear_published_object_dirty_state(shard, physical);
        let node = shard.bucket_index.bucket_map.get(&17).unwrap();
        assert!(node.in_memory() && !node.dirty() && !node.deleted());
        assert!(node.object_index.contains(&id));
        let address = shard.strings().get(physical).unwrap();
        assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
    });
    assert_eq!(engine.release_bucket_index_blocks(1, vec![17]), (1, 1, 0));
    assert_eq!(engine.released_bucket_index_buckets(1), vec![17]);

    execute(Command::StringDelete { key: metadata.into() });
    engine.shards.with_state_mut(1, |state| {
        let shard = state.unwrap();
        assert!(!shard.seen.contains_key(metadata));
        assert!(!shard.blockless_owners.contains_key(&17));
        assert!(shard.bucket_index.released_buckets.contains(&17));
        let node = shard.bucket_index.bucket_map.get(&17).unwrap();
        assert!(node.block_index.is_empty() && !node.deleted());
        assert!(node.object_index.contains(&id) && !node.deleted_object_index.contains(&id));
        let claims = (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.dirty_generation);
        refresh_bucket_runtime_flags_after_reconstruct(shard);
        let node = shard.bucket_index.bucket_map.get(&17).unwrap();
        assert!(!node.deleted() && node.object_index.contains(&id));
        assert_eq!((node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.dirty_generation), claims);
    });
    assert_eq!(engine.object_manager_runtime_report(1).delete_marker_object_count, 0);
    engine.cache.invalidate_shard(1).unwrap();
    assert_eq!(execute(Command::StringGet { key: physical.into() }), CommandResponse::Bytes { value: Some(value) });
}

#[cfg(test)]
#[test]
fn element_tombstone_keeps_a_live_blockless_peer_in_both_orders() {
    for metadata_first in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"),
            root.path().join("indexes"),
        );
        assert!(engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
            start_routing_bucket: 17, end_routing_bucket: 17, readonly: false, table_name: String::new(),
        }).status.ok);
        let execute = |command| {
            let response = engine.execute_durable(ExecuteRequest { shard_id: 1, command });
            assert!(response.status.ok, "{:?}", response.status);
            response.response
        };
        let physical = "physical";
        let metadata = "metadata";
        let member = vec![1; 96];
        execute(Command::SetAdd { key: physical.into(), member: member.clone() });
        let add_metadata = || execute(Command::SeenCheck {
            key: metadata.into(), member: b"accepted".to_vec(), window_ms: 60000,
        });
        if metadata_first {
            add_metadata();
        }
        execute(Command::SetRemove { key: physical.into(), member: member.clone() });
        if !metadata_first {
            engine.shards.with_state_mut(1, |state| {
                let shard = state.unwrap();
                refresh_bucket_runtime_flags_after_reconstruct(shard);
                let node = shard.bucket_index.bucket_map.get(&17).unwrap();
                assert!(!node.block_index.is_empty() && node.block_index.values().all(|block| block.deleted()));
                assert!(node.deleted());
            });
            add_metadata();
        }
        assert_eq!(execute(Command::SetCard { key: physical.into() }), CommandResponse::Integer { value: 0 });
        let id = stable_block_object_id(1, "set", physical);
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let node = shard.bucket_index.bucket_map.get(&17).unwrap();
            assert!(!node.block_index.is_empty() && node.block_index.values().all(|block| block.deleted()));
            assert!(!node.deleted());
            let claims = (node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.dirty_generation);
            rebuild_bucket_block_ownership(1, shard, 17, 17);
            assert!(!shard.bucket_index.bucket_map.get(&17).unwrap().deleted());
            refresh_bucket_runtime_flags_after_reconstruct(shard);
            let node = shard.bucket_index.bucket_map.get(&17).unwrap();
            assert!(!node.block_index.is_empty() && node.block_index.values().all(|block| block.deleted()));
            assert!(!node.deleted());
            assert_eq!((node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence, node.dirty_generation), claims);
            assert!(node.deleted_object_index.contains(&id));
        });
        assert_eq!(execute(Command::SeenCard { key: metadata.into() }), CommandResponse::Integer { value: 1 });
        drop(engine);
        let reopened = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"),
            root.path().join("indexes"),
        );
        assert!(reopened.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1, load_version: 0, local_node_id: None, shard_uri: String::new(),
            start_routing_bucket: 17, end_routing_bucket: 17, readonly: false, table_name: String::new(),
        }).status.ok);
        assert_eq!(reopened.execute(ExecuteRequest {
            shard_id: 1, command: Command::SeenCard { key: metadata.into() },
        }).response, CommandResponse::Integer { value: 1 });
        assert_eq!(reopened.execute(ExecuteRequest { shard_id: 1, command: Command::SetCard { key: physical.into() } }).response, CommandResponse::Integer { value: 0 });
        reopened.shards.with_state(1, |state| {
            let shard = state.unwrap();
            assert!(shard.blockless_owners.get(&17).is_some_and(|keys| keys.contains(metadata)));
            assert!(shard.bucket_index.bucket_map.get(&17).is_none_or(|bucket| !bucket.deleted()));
        });
    }
}

/// Tombstone entries carried across an index rebuild.
///
/// A COUNTER AND NOT A DERIVED FIGURE, for the reason every counter in this area exists: "the tombstone
/// count did not change" is also what a rebuild that never ran reports, and a guard needs to tell the
/// two apart. A rebuild that carried none over a store that had removals is the defect; a rebuild that
/// carried none because a re-add had cleared them is correct.
static TOMBSTONES_REFILED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn note_tombstones_refiled(count: usize) {
    TOMBSTONES_REFILED.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
}

/// Tombstone entries an index rebuild has carried over since the last reset.
pub fn tombstones_refiled_count() -> u64 {
    TOMBSTONES_REFILED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Forget the count, so a test measures its own rebuilds.
pub fn reset_tombstones_refiled_count() {
    TOMBSTONES_REFILED.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// What the promotion check decided, since the last reset.
///
/// #1888 reported that on a restore the answer is always "the index already names everything",
/// so the whole walk is spent returning `false`. That was MEASURED in its configurations, which
/// is not the same as the positive arm being unreachable -- and a precondition whose positive arm
/// nobody can construct is a precondition nobody has tested. These make the question answerable
/// from a guard rather than from a reading of the four call sites.
///
/// `PAGES` is what the walk actually offered the test. A guard asserting the check is cheap needs
/// it: a walk that visited nothing is cheap for the wrong reason, and would pass the same guard.
///
/// COUNTED, not timed, and independent of the counting allocator. Process-wide and monotonic, so
/// a reader resets immediately before the call it is measuring and reads it in a single-threaded
/// suite -- the same contract as [`bucket_scoped_model_entries`] above.
static PROMOTE_MODEL_MAP_CHECKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static PROMOTE_MODEL_MAP_REBUILDS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static PROMOTE_MODEL_MAP_BLOCKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Promotion checks run, promotions that REBUILT, and model-map blocks the checks walked.
pub(super) fn promote_model_map_check_counts() -> (u64, u64, u64) {
    (
        PROMOTE_MODEL_MAP_CHECKS.load(std::sync::atomic::Ordering::Relaxed),
        PROMOTE_MODEL_MAP_REBUILDS.load(std::sync::atomic::Ordering::Relaxed),
        PROMOTE_MODEL_MAP_BLOCKS.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Reset the promotion-check counters. Pairs with [`promote_model_map_check_counts`].
pub(super) fn reset_promote_model_map_check_counts() {
    PROMOTE_MODEL_MAP_CHECKS.store(0, std::sync::atomic::Ordering::Relaxed);
    PROMOTE_MODEL_MAP_REBUILDS.store(0, std::sync::atomic::Ordering::Relaxed);
    PROMOTE_MODEL_MAP_BLOCKS.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// Make the bucket index name every live model-map block, if it does not already.
///
/// A PRECONDITION, and preconditions on this path have teeth: #1822 was the default recovery arm
/// calling `rebuild_bucket_block_ownership` without one of these in front of it, and a restart
/// served 0 of 6 hash fields against 6 of 6 strings. So WHAT THIS DECIDES is fixed, and the note
/// below about cost changes none of it.
///
/// The decision, in three parts:
///
///   1. no live model-map block at all -> `false`, having established nothing. (The per-execute
///      caller in `engine.rs` reads exactly this to know not to latch its fast-skip flag.)
///   2. otherwise: is `bucket_map` empty, OR is there a live block the index does not name at the
///      same address? A block routing to a RELEASED bucket is absent on purpose and is not one.
///   3. only if so, rebuild ownership over the routing range, refresh the runtime flags, `true`.
///
/// WHAT IS NOT MATERIALISED, and why that changes nothing above. This opened with
/// `collect_model_live_block_entries(shard)`, which walks the same blocks this walks and turns
/// every one of them into an owned `LiveBlockEntry` -- an owned key and an owned kind, each built
/// as a `String` and then copied into an `Arc<str>`, plus the vector holding them -- to ask an
/// `any()` a question answerable from the borrowed fields the walk is already holding. Since
/// step 2's answer is normally "no", the vector was built in full to return `false`: 4.0
/// allocations per record the shard holds, 22% of a restore's index fold and 10% of the whole
/// restore, and again on the per-execute path in `engine.rs` whenever its fast-skip is not
/// latched.
///
/// `visit_model_live_blocks` offers `emit` the kind, key, element name and address as borrows, and
/// those are exactly the four arguments `contains_object_block_address` takes -- the same values
/// the old `any()` tested, in the same order, block for block. The walk IS the check and stays
/// whole; only the vector goes.
///
/// It does not stop the WALK at the first missing block. `any()` stopped there, and the visitor
/// four callers share has no way to be told to stop; what it does stop is the LOOKUP, which is
/// the part that costs more than a field read. On the path this was measured on nothing is ever
/// missing, so the early exit was never reached and removing it costs nothing measured.
pub(super) fn promote_model_maps_to_bucket_index_authority(
    shard_id: ShardId, shard: &mut ShardState, start: u32, end: u32,
) -> bool {
    match promote_model_maps_with_rebuild(shard_id, shard, start, end, |id, state, first, last| {
        rebuild_bucket_block_ownership(id, state, first, last);
        Ok::<(), std::convert::Infallible>(())
    }) {
        Ok(promoted) => promoted,
        Err(never) => match never {},
    }
}

pub(super) fn try_promote_model_maps_to_bucket_index_authority(
    shard_id: ShardId, shard: &mut ShardState, start: u32, end: u32,
) -> Result<bool, DirtyRebuildFailure> {
    promote_model_maps_with_rebuild(shard_id, shard, start, end, try_rebuild_bucket_block_ownership)
}

fn promote_model_maps_with_rebuild<E>(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    mut rebuild: impl FnMut(ShardId, &mut ShardState, u32, u32) -> Result<(), E>,
) -> Result<bool, E> {
    PROMOTE_MODEL_MAP_CHECKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (saw_model_entry, bucket_index_missing_entry) = {
        let shard: &ShardState = shard;
        // Read once, ahead of the walk, because the old form was
        // `bucket_map.is_empty() || entries.iter().any(..)` and the left arm short-circuited the
        // right one. An empty index names nothing, so every block would test missing anyway --
        // asking per block would be an index lookup per block for an answer already in hand.
        let bucket_map_empty = shard.bucket_index.bucket_map.is_empty();
        let mut saw_model_entry = false;
        let mut missing_entry = false;
        visit_model_live_blocks(
            shard,
            ModelWalkTally::PromotionCheckBlocks,
            |_, _| true,
            |kind, object_key, element_name, address| {
                saw_model_entry = true;
                // The early return below bypasses the LOOKUP, not the count. `visit_model_live_blocks`
                // charges every block it emits before this body runs at all, so a walk over a large
                // shard can no longer read as a walk over a small one by returning early -- and the
                // guard that reads the block count can no longer pass because the check looked cheap.
                if bucket_map_empty || missing_entry {
                    return;
                }
                // A RELEASED bucket is absent on purpose. Without this the first command after a
                // release would find every released block "missing" from the index and rebuild the
                // whole shard -- which is a correct index and a release that never survives one
                // execute.
                let routing_bucket = block_routing_bucket(
                    object_key.as_str(),
                    start_routing_bucket,
                    end_routing_bucket,
                );
                let released = shard.bucket_index.released_buckets.contains(&routing_bucket);
                if !released
                    && !shard.bucket_index.contains_object_block_address_with_bucket_hint(
                        kind.as_str(),
                        object_key.as_str(),
                        element_name,
                        address,
                        routing_bucket,
                    )
                {
                    missing_entry = true;
                }
            },
        );
        (saw_model_entry, bucket_map_empty || missing_entry)
    };
    if !saw_model_entry {
        return Ok(false);
    }
    if !bucket_index_missing_entry {
        return Ok(false);
    }
    PROMOTE_MODEL_MAP_REBUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    rebuild(shard_id, shard, start_routing_bucket, end_routing_bucket)?;
    refresh_bucket_runtime_flags(shard);
    Ok(true)
}

/// Rebuild ONLY the model maps that are `skip_serializing`, from the durable bucket index. A
/// freshly deserialized index never carries them, so anything deriving state from the model maps
/// would see a shard with no objects of those kinds at all.
///
/// THIS COVERS ONE OF THREE, and the sentence here used to say there was only one. Checked field
/// by field against `collect_model_live_block_entries`, which is what the manifest cross-check
/// reads: of the twelve maps it walks, three are `skip_serializing` --
///
///   * `hashes`            rebuilt below
///   * `context_events`    NOT rebuilt
///   * `context_indexes`   NOT rebuilt
///
/// so a slot dump whose buckets hold context-event or context-index blocks decodes with those maps
/// empty, the model-map derivation misses every one of those blocks, the bucket-index derivation
/// does not, and `install_bucket_dump_manifest` rejects a perfectly good manifest with
/// `slot_dump_object_lifecycle_mismatch`. That is the live failure of
/// `rust_executes_temporalstore_corpus` and
/// `rust_storage_replays_migration_corpus_across_lifecycle_paths`, both on case
/// `native_logical_storage_models_packed_timestamped_pages` -- timestamped being the shape of
/// exactly these two maps, which are keyed by `u64`.
///
/// NOT fixed here, because the two obvious repairs are not equivalent and the choice is not a
/// detail:
///
///   1. Rebuild them too. But these maps are keyed by TIMESTAMP and the bucket-index entries for
///      them carry `element_name: None` (see the `context_event` arm of
///      `collect_model_live_block_entries`), so the keys are not recoverable from the index.
///      Synthesising keys would make the cross-check agree while putting invented timestamps into
///      a time-keyed map, which is worse than the failure it cures.
///   2. Have the cross-check compare only the maps that SURVIVE serialization. A map the manifest
///      does not carry cannot disagree with the manifest, so it is outside what the check is for
///      -- its stated purpose is a manifest whose serialized model maps contradict its bucket
///      index. On this reading the `hashes` rebuild below is also unnecessary for the check.
///
/// The second looks right, but it narrows a durability check, so it wants the owner of the dump
/// format rather than an inference from a failing test.
///
/// Deliberately narrow: the serialized maps are left exactly as decoded. Rebuilding those from
/// the bucket index too would overwrite whatever the index actually said, which is precisely
/// the disagreement a manifest cross-check exists to detect -- a tampered `strings` object_id
/// would be silently repaired instead of rejected.
pub(super) fn rebuild_unserialized_model_maps_from_bucket_index(shard: &mut ShardState) {
    if shard.bucket_index.bucket_map.is_empty() {
        return;
    }
    // THE DERIVED VIEW IS EMPTY NOW, AND IT IS EMPTY STRUCTURALLY RATHER THAN BY CIRCUMSTANCE.
    //
    // This built a `hashes` map by walking the index and reading each entry's field name out of
    // `BlockIndex::element_name`. An entry has no such field, so there is nothing to derive FROM: not
    // "no fields were found this time" but "a field name is not representable on an entry". The
    // durable map is the sole source, which is what the four `durable_outranks_derived` arms are
    // about.
    //
    // WHAT WENT WITH THE LOOP, AND WHY REMOVING IT IS NOT THE SAME AS REMOVING THE RECONCILE. The
    // loop also counted entries that named no field and printed a line per load saying they had
    // been skipped rather than defaulted to the empty field name -- the right thing while an entry
    // COULD name one and some did not. With no entry able to name one, that count is simply the
    // number of live hash blocks in the shard and the line would fire on every load of every
    // populated store, reporting a structural fact as an anomaly. So it goes with the loop that
    // produced it.
    //
    // THE RECONCILE BELOW STAYS, AND IT IS STILL LOAD-BEARING. `reconcile_from_durable` is
    // `fill_absent_elements(derived, persisted, live, refused)`: the persisted map is deserialized
    // BEFORE it and the call FILTERS that map against the live block set as well as merging the
    // derived view into it. Dropping the call would therefore leave MORE in the map, not less --
    // every durable element whose block the settled index no longer holds would be restored. An
    // empty derived view is passed instead, so the merge contributes nothing and the live-block
    // refusal still runs, which is the half this function keeps.
    let hashes = HashMap::<super::state::ModelKey, super::hash_field_map::HashFieldMap>::new();
    // THE SAME LIVE-ADDRESS SET THE RECONCILE BUILDS, and built from the same walk the derived view
    // below is built from, so the filter can only ever remove what the derived view also lacks.
    // An empty persisted map has no fields to filter. Reconciliation still runs below to
    // invalidate its cached ordinals and timestamp hints, without naming unrelated blocks.
    let live_blocks_by_address: std::collections::HashSet<super::LiveBlockKey> =
        if shard.bucket_index.hashes.is_empty() {
            std::collections::HashSet::new()
        } else {
            let walked = collect_bucket_index_live_block_entries(shard);
            walked
                .iter()
                .filter(|entry| !entry.deleted)
                .map(|entry| super::live_block_key(&entry.address))
                .collect()
        };
    // MERGED, NOT ASSIGNED, AND THE `is_empty` GATE WENT WITH THE ASSIGNMENT. While `hashes` was
    // `skip_serializing` there was nothing in `shard.bucket_index.hashes` to protect, so overwriting it whenever
    // the index said anything was harmless and the gate only avoided clearing it to empty. It is
    // durable now, so a wholesale assignment here would discard exactly the elements this function's
    // own header warns about discarding -- a field whose block the index cannot NAME is a field the
    // durable map is now the only record of. The merge keeps it; the live-address filter still drops
    // a durable element whose block the settled index does not hold.
    let mut resurrections_refused = 0usize;
    shard.bucket_index.hashes.reconcile_from_durable(
        hashes,
        &live_blocks_by_address,
        &mut resurrections_refused,
    );
    if resurrections_refused > 0 {
        eprintln!(
            "rebuild_unserialized_model_maps: {resurrections_refused} persisted hash field(s) named a block the bucket index does not hold and were not restored"
        );
    }
}

#[track_caller]
pub(super) fn collect_bucket_index_live_block_entries(shard: &ShardState) -> Vec<LiveBlockEntry> {
    let mut entries = Vec::new();
    visit_bucket_index_live_block_entries(shard, |entry| entries.push(entry));
    entries
}

#[track_caller]
fn visit_bucket_index_live_block_entries(shard: &ShardState, mut visit: impl FnMut(LiveBlockEntry)) {
    visit_bucket_nodes_live_block_entries(shard, shard.bucket_index.bucket_map.iter(), &mut visit);
    // A RELEASED bucket holds no block entries, and every caller of this walk -- the dump
    // manifest, WAL reclaim, compaction, the GC snapshot -- reads "no entries" as "no live
    // blocks". Left alone that is not a cheaper index, it is a block whose backing record may be
    // reclaimed. So the released buckets are supplemented from the model maps, which is the same
    // source `reload_released_bucket` would rebuild them from: what this returns is what the
    // bucket index WOULD say if nothing were released.
    //
    // Exact, not approximate, because a release refuses any bucket holding a block whose KEY does
    // not route to it -- `BucketReleaseRefusal::BlockRoutingMismatch` -- so the bucket computed
    // below is the bucket the released node held the block under, and cannot claim a block for the
    // wrong bucket.
    if !shard.bucket_index.released_buckets.is_empty() {
        let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
        let routing_bucket_for = |key: &str| {
            block_routing_bucket(key, start_routing_bucket, end_routing_bucket)
        };
        visit_model_live_blocks(
            shard,
            ModelWalkTally::WholeShardEntries,
            |key, _| shard.bucket_index.released_buckets.contains(&routing_bucket_for(key)),
            |kind, key, element_name, address| {
                // Filter before building owned entries. The shard range also determines
                // the filing, including for a narrow shard and retained inline pages.
                let routing_bucket = routing_bucket_for(key.as_str());
                let mut entry = live_block_entry_filed(
                    key.to_handle(),
                    kind.as_str(),
                    element_name.map(str::to_string),
                    address.clone(),
                    routing_bucket,
                );
                restore_retained_inline_page_state(shard, &mut entry);
                visit(entry);
            },
        );
    }
}

/// The live blocks of the buckets `buckets` yields, as the whole walk emits them for those buckets,
/// charged the same way. A sweep that holds a bucket cursor walks a few buckets per step through
/// this and pays for those buckets only. It does NOT supplement released buckets: a caller that
/// can meet one must use the whole walk.
#[track_caller]
pub(super) fn visit_bucket_nodes_live_block_entries<'a>(
    shard: &ShardState,
    buckets: impl Iterator<Item = (&'a u32, &'a BucketNode)>,
    visit: impl FnMut(LiveBlockEntry),
) {
    visit_bucket_nodes_live_block_entries_inner(shard, buckets, None, None, visit);
}

pub(super) fn visit_owned_bucket_live_block_entries(
    shard: &ShardState,
    routing_bucket: &u32,
    bucket: &BucketNode,
    visit: impl FnMut(LiveBlockEntry),
) {
    visit_bucket_nodes_live_block_entries_inner(
        shard, std::iter::once((routing_bucket, bucket)), Some(&[*routing_bucket]), None, visit,
    );
}

pub(super) fn visit_selected_bucket_nodes_live_block_entries<'a>(
    shard: &ShardState,
    buckets: impl Iterator<Item = (&'a u32, &'a BucketNode)>,
    selected: &[u32],
    visit: impl FnMut(LiveBlockEntry),
) {
    visit_bucket_nodes_live_block_entries_inner(shard, buckets, Some(selected), None, visit);
}

#[track_caller]
fn visit_bucket_nodes_live_block_entries_inner<'a>(
    shard: &ShardState,
    buckets: impl Iterator<Item = (&'a u32, &'a BucketNode)>,
    scoped_bucket: Option<&[u32]>,
    captured_owners: Option<&super::bucket_owners::BucketOwners>,
    mut visit: impl FnMut(LiveBlockEntry),
) {
    #[cfg(test)]
    let _walk_timer = WalkTimer::start();
    // Charged here rather than by whoever called: three production callers reach this walk
    // without going through `collect_live_block_entries`, and the wrapper's charge could not see
    // the supplement walk below either -- it charged what was RETURNED, while the walk
    // materializes the indexed blocks and then, whenever anything is released, the whole shard.
    let mut from_index = 0usize;
    // THE IDENTITY COMES FROM BESIDE THE BLOCK, once for the walk. `shard` is immutable here.
    let identities = match scoped_bucket {
        Some(buckets) => crate::engine::state::BlockKeysByPosition::from_homes_for_owned_buckets(
            &shard.bucket_index.objects, &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
            captured_owners.or_else(|| shard.bucket_index.bucket_owners.get()), buckets,
        ),
        None => shard.bucket_index.block_identities(),
    };
    // A misfiled block may be absent from the scoped owners. Name it through the complete
    // index so ownership validation still reports it, rather than dropping the damaged row.
    let fallback = std::cell::OnceCell::new();
    for (routing_bucket, bucket) in buckets {
        // Preserve the scalar lookup's first match without rescanning all tombstones per block.
        // This borrowed map lives for one bucket only, not for the shard's lifetime.
        let mut deleted_keys = HashMap::new();
        for row in bucket.tombstone_elements.iter() {
            deleted_keys.entry(row.block).or_insert(&row.object_key);
        }
        for (handle, block) in bucket.block_index.iter() {
            // A ROW THIS WALK CANNOT NAME IS NOT EMITTED. `LiveBlockEntry::object_key` is the
            // whole point of the row -- five readers downstream key off it -- so a row carrying
            // no object would be worse than an absent one. The skip is refused outside the one
            // window that explains it.
            // NAMED WHEREVER IT IS FILED, which is what this walk's consumer needs.
            //
            // `identity_of` asks by POSITION and so cannot name a block filed in a bucket the
            // lookup does not record it under -- and that block is exactly the subject of
            // `validate_bucket_ownership_index_from_entries`, which these rows feed. Dropping it
            // would hand that check an empty set and have it report a damaged index as healthy.
            // So: the position index first, for a deleted block's tombstone row as well, then the
            // handle index for a live block the lookup names somewhere else.
            let beside = if block.deleted() {
                deleted_keys.get(&live_block_key(&block.address)).copied()
            } else {
                identities
                    .identity_of(bucket, *handle, block)
                    .map(|named| named.object_key)
            }
                .or_else(|| {
                    let complete = if scoped_bucket.is_some() {
                        fallback.get_or_init(|| shard.bucket_index.block_identities())
                    } else { &identities };
                    complete.identity_anywhere(*handle).map(|(_, key)| key)
                });
            let Some(beside) = beside else {
                debug_assert!(
                    fallback.get().unwrap_or(&identities).names_no_position(),
                    "bucket {} holds a block the index cannot name at any position while the \
                     lookup DOES name positions, so this walk is dropping a row outside the one \
                     window that explains it",
                    bucket.routing_bucket
                );
                continue;
            };
            from_index += 1;
            visit(LiveBlockEntry {
                object_key: Arc::clone(beside),
                kind: block.model_id(),
                // `None`: THIS WALK IS OVER THE INDEX, AND AN INDEX ENTRY NAMES A BLOCK.
                //
                // This cloned `block.element_name`, under a note about avoiding a double allocation
                // through a `String`. There is no name on an entry to clone, and there was no
                // value in it before the field was removed either -- every entry's element name was
                // `None`. So a `LiveBlockEntry` produced from the INDEX carries no element name,
                // which is what makes the two derived-view rebuilds below unable to recover a
                // container element from it: see `rebuild_unserialized_model_maps_from_bucket_index`.
                element_name: None,
                address: block.address.clone(),
                dirty: block.dirty(),
                deleted: block.deleted(),
                log_backed: block.log_backed(),
                // The key of the map being walked. This walk always knew it; it was iterating
                // `.values()` and throwing it away, which is why five readers downstream had to
                // guess it back out of the object key.
                filed_routing_bucket: *routing_bucket,
                filing_is_known: true,
            });
        }
    }
    note_live_block_scan(from_index);
}

/// The identity a released block is compared by, so a release can prove it is reversible.
///
/// `object_id` is not part of it, and no longer COULD be: an address does not carry one. The reason
/// it was excluded while it did is worth keeping, because it is why removing the field was safe
/// here -- the bucket index stamped an id into the address it filed while the model map's copy of
/// the same block did not, so comparing on it would have refused every release over a difference
/// reload reproduces on its own. Two stored copies that could disagree became one derivation that
/// cannot, which is the same conclusion arrived at for free.
type ReleasedBlockIdentity = (String, String, Option<String>, u64, u64, u64, Option<u64>, Option<u64>);

fn released_block_identity(
    model_id: &str,
    object_key: &str,
    element_name: Option<&str>,
    address: &ElementEntry,
) -> ReleasedBlockIdentity {
    released_block_identity_owned(
        model_id.to_string(),
        object_key.to_string(),
        element_name.map(str::to_string),
        address,
    )
}

/// The same identity, for a caller that already owns its strings.
///
/// The derivation below is handed owned keys by the walk and would otherwise copy each one a
/// second time to hand it to the borrowing form. One definition of the tuple, so the resident side
/// and the derived side cannot drift into comparing differently-ordered fields.
fn released_block_identity_owned(
    model_id: String,
    object_key: String,
    element_name: Option<String>,
    address: &ElementEntry,
) -> ReleasedBlockIdentity {
    (
        model_id,
        object_key,
        element_name,
        address.block_slab_id(),
        address.offset(),
        address.length(),
        address.block_id(),
        address.generation(),
    )
}

/// Model kinds a bucket may be released while holding.
///
/// An ALLOW-list, not a deny-list, and deliberately short. Two independent things have to be true
/// of a kind before a bucket holding it can lose its block entries, and both are properties of the
/// kind rather than of the bucket:
///
///   1. ITS MAP MUST SURVIVE SERIALIZATION. `context_events` and `context_indexes` are
///      `skip_serializing` on `ShardState` and are rebuilt FROM the bucket index on load, so a
///      released bucket of one of those kinds would have nothing to rebuild from the moment the
///      index was written and read back. `hashes` WAS in that list and is not any more -- it is
///      durable now -- so this term no longer holds it out. Term 2 does, and it is the only thing
///      holding it out, which is worth knowing before anyone reads this list as settled.
///   2. A READ MUST STILL RESOLVE IT. `bucket_index_block_address` -- the slow read path -- looks
///      an address up THROUGH the bucket index, so a released block has to be findable in its model
///      map by `(kind, object_key, element_name)` alone. `model_map_block_address` is that lookup, and
///      it is a point lookup, not a scan. Kinds whose objects span element names or timestamps
///      (`set`, `zset`, `list`, `feature`, the context series) are also read whole through
///      `bucket_index_element_name_block_addresses`, which has no equivalent point lookup, so they
///      stay out until one exists.
///
/// That leaves the two element-name-less, single-block, serialized kinds -- which is also where the
/// index cost being reclaimed actually is: one block and one node per key.
///
/// HASH JOINED THE LIST. Term 1 already admitted it (`hashes` is durable). Term 2 is met because a
/// field is read through `shard.hashes` by field name, not through the bucket index, and the
/// whole-object form of a released hash is answered from the same map
/// (`released_container_block_addresses`).
///
/// SET AND ZSET JOINED NEXT, on the same two terms: both maps are durable, a member listing reads
/// `shard.sets` / `shard.zsets` and no block, and their whole-object form is answered from the same
/// maps.
///
/// LIST JOINED LAST: a range read takes its window of addresses from `shard.lists` and reads those
/// blocks by address, never through the bucket index, and its whole-object form is the map's
/// distinct addresses like the others.
fn released_model_kind_is_addressable(kind: &str) -> bool {
    RELEASABLE_MODEL_KINDS.contains(&kind)
}

/// The address of a block held by a RELEASED bucket, from the model map the block lives in.
///
/// The counterpart to `bucket_index_block_address`: same question, asked of the maps instead of the
/// index. Only the kinds `released_model_kind_is_addressable` admits are answerable here, and that
/// is not a coincidence -- it is the same list, for this reason.
/// IS THIS ELEMENT RESIDENT -- asked of the map that is keyed BY THE ELEMENT.
///
/// # WHO NEEDS IT AND WHY NOTHING ELSE WILL DO
///
/// Both rebuilds carry an object's TOMBSTONE entries across a rebuild they cannot re-derive, and
/// each has to decide whether a tombstone's element has since been written back -- a tombstone
/// restated over a live element would undo a re-add the store has already accepted. They used to
/// answer it by comparing the tombstone's name against the LIVE ENTRIES' names. A live entry does
/// not name its element, so that comparison answers `Some(x) == None` for every pair and the test
/// is dead: it never fires, and a rebuild restates every tombstone it ever held.
///
/// The resident maps DO name elements, and they are what both rebuilds derive their live entries
/// FROM -- so this is the same source those rebuilds already trust, read one element at a time
/// rather than in bulk.
///
/// # THE SPELLINGS ARE THE WRITE PATH'S, AND AN UNREADABLE ONE ANSWERS FALSE
///
/// `member_element_name` for a set member and for a zset member, base sixteen for a list's biased
/// sequence, the field itself for a hash -- each the same rendering the write path files. A name
/// this cannot parse answers FALSE rather than defaulting to element zero or to the empty member:
/// an unreadable name names nothing, which is the rule every arm of the derived view already
/// follows, and the direction that errs towards keeping a tombstone rather than dropping one.
pub(super) fn resident_holds_element_name(
    shard: &ShardState,
    model_id: StoredModelKind,
    object_key: &str,
    element_name: &str,
) -> bool {
    // THROUGH THE ONE SPELLING TABLE. This had its own four-arm decode; `container_block_ordinal`
    // needed the same four arms for a different question, and two copies of a decode is how two
    // readers come to disagree about what an element name means. `state::resident_element_name_address`
    // is the single table, and the value it finds -- an address -- is what the other callers want
    // anyway.
    crate::engine::state::resident_element_name_address(
        shard,
        model_id.as_str(),
        object_key,
        element_name,
    )
    .is_some()
}

pub(super) fn model_map_block_address(
    shard: &ShardState,
    model_id: &str,
    object_key: &str,
    element_name: Option<&str>,
) -> Option<ElementEntry> {
    match (model_id, element_name) {
        ("string", None) => shard.string_address(object_key),
        ("context_node", None) => shard.context_nodes().get(object_key).cloned(),
        ("hash", Some(field)) => shard.bucket_index.hashes.get(object_key)?.get(field).cloned(),
        _ => None,
    }
}

/// The same, but only when the block really does belong to a released bucket.
///
/// The guard matters: without it this would answer for a block whose bucket is resident and whose
/// index entry is absent for some other reason -- which is a disagreement the promote reconcile
/// exists to find and repair, not one to paper over on the read path.
pub(super) fn released_bucket_block_address(
    shard: &ShardState,
    model_id: &str,
    object_key: &str,
    element_name: Option<&str>,
) -> Option<ElementEntry> {
    if shard.bucket_index.released_buckets.is_empty() {
        return None;
    }
    let address = model_map_block_address(shard, model_id, object_key, element_name)?;
    // THE CONTAINER'S ABSENCE IS THE CONDITION; THE BUCKET ID IS STILL KNOWN. This asks whether a
    // SPECIFIC bucket is released, and which bucket that is comes from the key, not from the block:
    // `released_buckets` is keyed by bucket id and the key's bucket is what a release recorded.
    // The address used to carry it and an address carrying none returned `None` here, which was a
    // second answer to a question the key already answers.
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket =
        block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
    shard
        .bucket_index
        .released_buckets
        .contains(&routing_bucket)
        .then_some(address)
}

/// The model kinds a released bucket may hold, in the form the delete path needs them.
///
/// `released_model_kind_is_addressable` answers the question one kind at a time, which is what the
/// read path asks. A whole-object delete names a key and no kind at all, so settling the released
/// side of it means asking each releasable kind whether this key is one of its blocks. Same list,
/// same reasons, stated once.
pub(super) const RELEASABLE_MODEL_KINDS: [&str; 6] = ["string", "context_node", "hash", "set", "zset", "list"];

/// Blocks released, per releasable kind, in `RELEASABLE_MODEL_KINDS` order. Process-wide and
/// monotonic, so a run can show which kinds an eviction actually gave back.
pub(crate) static RELEASED_BLOCKS_BY_KIND: [std::sync::atomic::AtomicU64; RELEASABLE_MODEL_KINDS.len()] =
    [const { std::sync::atomic::AtomicU64::new(0) }; RELEASABLE_MODEL_KINDS.len()];

fn note_released_block_kind(kind: &str) {
    if let Some(position) = RELEASABLE_MODEL_KINDS.iter().position(|releasable| *releasable == kind) {
        RELEASED_BLOCKS_BY_KIND[position].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// `(kind, blocks released so far)` for every releasable kind.
pub(crate) fn released_blocks_by_kind() -> Vec<(&'static str, u64)> {
    RELEASABLE_MODEL_KINDS
        .iter()
        .zip(RELEASED_BLOCKS_BY_KIND.iter())
        .map(|(kind, count)| (*kind, count.load(std::sync::atomic::Ordering::Relaxed)))
        .collect()
}

/// Whether `object_key` is an object of `model_id` whose bucket is RELEASED.
///
/// For a kind with one block per object that is "the point lookup answers"; a hash has a block per
/// group of fields and no single address for the whole object, so it is "the hash map holds the key".
pub(super) fn released_bucket_holds_object(shard: &ShardState, model_id: &str, object_key: &str) -> bool {
    if let Some(addresses) = container_element_addresses(shard, model_id, object_key) {
        if shard.bucket_index.released_buckets.is_empty() || addresses.is_empty() {
            return false;
        }
        let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
        let routing_bucket = block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
        return shard.bucket_index.released_buckets.contains(&routing_bucket);
    }
    released_bucket_block_address(shard, model_id, object_key, None).is_some()
}

/// The element addresses a container object's own map holds, or `None` for a kind that is not a
/// releasable container. Hash fields, set members and zset members each map to the block their
/// element was written into.
pub(super) fn container_element_addresses(
    shard: &ShardState,
    model_id: &str,
    object_key: &str,
) -> Option<Vec<ElementEntry>> {
    match model_id {
        "hash" => Some(
            shard.bucket_index.hashes.get(object_key)
                .map(|fields| fields.values().cloned().collect())
                .unwrap_or_default(),
        ),
        "set" => Some(
            shard.bucket_index.sets.get(object_key)
                .map(|members| members.values().cloned().collect())
                .unwrap_or_default(),
        ),
        "zset" => Some(
            shard.bucket_index.zsets.get(object_key)
                .map(|members| members.values().map(|(_biased, address)| address.clone()).collect())
                .unwrap_or_default(),
        ),
        "list" => Some(
            shard.bucket_index.lists.get(object_key)
                .map(|elements| elements.values().cloned().collect())
                .unwrap_or_default(),
        ),
        _ => None,
    }
}

/// Every distinct block a RELEASED container's elements point at. Elements share blocks, and the
/// index files one entry per block with no element name, so the whole-object answer is the distinct
/// addresses, not one per element.
pub(super) fn released_container_block_addresses(
    shard: &ShardState,
    model_id: &str,
    object_key: &str,
) -> Vec<ElementEntry> {
    if !released_bucket_holds_object(shard, model_id, object_key) {
        return Vec::new();
    }
    let mut seen = BTreeSet::new();
    let mut addresses = Vec::new();
    for address in container_element_addresses(shard, model_id, object_key).unwrap_or_default() {
        let identity = (address.block_slab_id(), address.offset(), address.length(), address.block_id());
        if seen.insert(identity) {
            addresses.push(address);
        }
    }
    addresses
}

/// Drop a deleted object's id from its RELEASED bucket's object index.
///
/// `release_bucket_blocks` empties `block_index` and KEEPS `object_index`; the keeping is the only
/// thing that tells a released bucket from one legitimately holding nothing, and since
/// `classify_bucket_layout` was corrected the object count is the sole authority for whether a
/// bucket is empty at all. Both delete paths remove an object by walking `block_index` -- which a
/// release has already emptied -- so a delete arriving while the bucket is released dropped the
/// block from the model map and left the id claimed. The node then reported an object that no
/// longer existed, and reported it as LIVE: the resident path tombstones what it removes in
/// `deleted_object_index`, and none of that ran either.
///
/// `reload_released_bucket` re-derives the set from the model maps and settles it -- but only
/// whenever a reload happens, and the point of a release is that one may not for a long time. So
/// this is that same re-derivation, for the one id, performed at the delete. It must run BEFORE
/// the model map entry goes, which is the order every delete path already uses, because the map
/// is where the block's address -- and with it the routing bucket and the object id -- is read.
///
/// TWO THINGS ARE DELIBERATELY NOT DONE HERE.
///
///   * The node is left in the map when its last object goes. `reload_released_bucket` removes a
///     node it finds no blocks for, and bringing that removal forward would take a bucket out of
///     the reclaim plan's view earlier than anything has asked for. Leaving it costs one node and
///     the bucket now reports `empty`, which is true.
///   * No tombstone is written. The resident path keeps the id and records it in
///     `deleted_object_index` because the id stays; here the id goes, and a tombstone for an
///     absent id is an entry nothing would ever read. A reload derives no tombstone either, which
///     is the state this is bringing forward.
pub(super) fn settle_released_bucket_object_delete(
    shard: &mut ShardState,
    object_key: &str,
) -> bool {
    if shard.bucket_index.released_buckets.is_empty() {
        return false;
    }
    // NO SHARD, NO DERIVATION. A state that never entered the engine has no id to derive with, and
    // there is no id that is safe to guess here: a zero would name a member of a different shard.
    let Some(shard_id) = shard.shard_id() else {
        return false;
    };
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let mut settled = false;
    for model_id in RELEASABLE_MODEL_KINDS {
        // Answers only for a block whose bucket really is released -- a resident bucket with a
        // missing index entry is a disagreement for the promote reconcile, not for a delete.
        if !released_bucket_holds_object(shard, model_id, object_key) {
            continue;
        }
        // The bucket is the KEY's bucket -- `released_bucket_block_address` above answered for
        // exactly that bucket, so asking again here gets the same number.
        //
        // THE ID IS NOW DERIVED RATHER THAN SKIPPED, and that IS the behaviour it always had. The
        // skip existed because an address could carry no object id; an address carries none at all
        // now, so skipping unconditionally would mean never removing a member -- which is a
        // behaviour change, where deriving is not. Every address this path saw was written by a
        // write path that put the derived id on it, so the derivation answers what the field held.
        let routing_bucket =
            block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
        let object_id = stable_block_object_id(shard_id, model_id, object_key);
        let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
            continue;
        };
        if bucket.object_index.remove(&object_id) {
            classify_bucket_layout_in_place(&mut bucket);
            settled = true;
        }
        drop(bucket);
        if let Some(owners) = shard.bucket_index.bucket_owners.get_mut() {
            owners.forget_key(routing_bucket, object_key);
        }
    }
    settled
}

/// WHICH precondition a refusal failed, at the granularity of the term that decided it.
///
/// `refused_buckets` is one number for eleven different answers, and that is not enough to
/// assert on: a test that pins it to 1 passes when the WRONG term fired, so every term was
/// verifiable only by however pure the scenario a test happened to build was. Each term counts
/// itself here, and each has a guard that fails on its own number.
///
/// Refusal is attributed to the FIRST failing term, in the order the function tests them. A
/// bucket that is both dirty and deleted is one refusal, counted as dirty, and the totals stay
/// equal to `refused_buckets` -- which is the invariant `refusals_total_matches_refused_buckets`
/// pins.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct BucketReleaseRefusals {
    /// Not resident, so there is no resident block list to drop.
    pub(super) not_in_memory: usize,
    /// A load is in flight and the block list is not settled.
    pub(super) loading: usize,
    /// The bucket still pins the log and this release route cannot retain its exact dirty state.
    pub(super) bucket_dirty: usize,
    /// Deleted: its blocks are not a set a reload should rebuild.
    pub(super) bucket_deleted: usize,
    /// Nothing resident to release.
    pub(super) empty_block_index: usize,
    /// A block carries an unwritten change the model maps do not record.
    pub(super) block_dirty: usize,
    /// A block is delete-marked, which the model maps do not record either.
    pub(super) block_deleted: usize,
    /// A block's address does not name THIS bucket, so which entries are this bucket's could
    /// only be answered by a hash fallback.
    pub(super) block_routing_mismatch: usize,
    /// A block's kind is not one `released_model_kind_is_addressable` admits.
    pub(super) block_kind_not_addressable: usize,
    /// A block's lookup refs are held by some other bucket.
    pub(super) lookup_not_local: usize,
    /// The model maps would not rebuild what is resident.
    pub(super) model_map_disagreement: usize,
}

impl BucketReleaseRefusals {
    /// Every refusal counted, whatever the reason. Equal to `refused_buckets` by construction.
    pub(super) fn total(&self) -> usize {
        self.not_in_memory
            + self.loading
            + self.bucket_dirty
            + self.bucket_deleted
            + self.empty_block_index
            + self.block_dirty
            + self.block_deleted
            + self.block_routing_mismatch
            + self.block_kind_not_addressable
            + self.lookup_not_local
            + self.model_map_disagreement
    }

    /// Add another release's refusals to these, term by term.
    pub(super) fn add(&mut self, other: &BucketReleaseRefusals) {
        self.not_in_memory += other.not_in_memory;
        self.loading += other.loading;
        self.bucket_dirty += other.bucket_dirty;
        self.bucket_deleted += other.bucket_deleted;
        self.empty_block_index += other.empty_block_index;
        self.block_dirty += other.block_dirty;
        self.block_deleted += other.block_deleted;
        self.block_routing_mismatch += other.block_routing_mismatch;
        self.block_kind_not_addressable += other.block_kind_not_addressable;
        self.lookup_not_local += other.lookup_not_local;
        self.model_map_disagreement += other.model_map_disagreement;
    }
}

/// The term a refusal failed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BucketReleaseRefusal {
    NotInMemory,
    Loading,
    BucketDirty,
    BucketDeleted,
    EmptyBlockIndex,
    BlockDirty,
    BlockDeleted,
    BlockRoutingMismatch,
    BlockKindNotAddressable,
    LookupNotLocal,
    ModelMapDisagreement,
}

/// What one call to [`release_bucket_blocks`] managed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct BucketReleaseOutcome {
    pub(super) released_buckets: Vec<u32>,
    pub(super) released_blocks: usize,
    /// Candidates that failed a precondition. A release that quietly did nothing and a release
    /// that was refused are different answers, and the eviction report publishes both.
    pub(super) refused_buckets: usize,
    /// The same number, broken out by the term that decided it.
    pub(super) refusals: BucketReleaseRefusals,
}

impl BucketReleaseOutcome {
    /// Record one refusal against the term that caused it.
    fn refuse(&mut self, reason: BucketReleaseRefusal) {
        self.refused_buckets = self.refused_buckets.saturating_add(1);
        let counter = match reason {
            BucketReleaseRefusal::NotInMemory => &mut self.refusals.not_in_memory,
            BucketReleaseRefusal::Loading => &mut self.refusals.loading,
            BucketReleaseRefusal::BucketDirty => &mut self.refusals.bucket_dirty,
            BucketReleaseRefusal::BucketDeleted => &mut self.refusals.bucket_deleted,
            BucketReleaseRefusal::EmptyBlockIndex => &mut self.refusals.empty_block_index,
            BucketReleaseRefusal::BlockDirty => &mut self.refusals.block_dirty,
            BucketReleaseRefusal::BlockDeleted => &mut self.refusals.block_deleted,
            BucketReleaseRefusal::BlockRoutingMismatch => {
                &mut self.refusals.block_routing_mismatch
            }
            BucketReleaseRefusal::BlockKindNotAddressable => {
                &mut self.refusals.block_kind_not_addressable
            }
            BucketReleaseRefusal::LookupNotLocal => &mut self.refusals.lookup_not_local,
            BucketReleaseRefusal::ModelMapDisagreement => {
                &mut self.refusals.model_map_disagreement
            }
        };
        *counter = counter.saturating_add(1);
    }
}

/// Dump-and-release: drop the named buckets' resident block lists, keeping the nodes routable.
///
/// This is the half that was missing. `evict_cache` drops CACHED BLOCKS and leaves every
/// `BucketNode` whole, so eviction could free only what the cache held and the index -- the part
/// that actually grows one entry per record -- was untouchable. Releasing a bucket frees its
/// `block_index` and its lookup refs while the node, its `object_index` and its durable watermarks
/// stay, so the next read through `reload_released_bucket` rebuilds exactly what was dropped.
///
/// Every precondition is CHECKED here, against this shard's live state, rather than assumed from
/// how the caller chose its candidates. See the residency-flag doc on `BucketNode` for why each
/// one is needed.
pub(super) fn release_bucket_blocks(
    shard: &mut ShardState,
    candidates: &[u32],
) -> BucketReleaseOutcome {
    release_bucket_blocks_inner(shard, candidates, false, None)
}

/// Derived bucket indexes removed from serving state. Drop these after releasing the shard owner.
pub(super) struct RetiredBucketIndexes(Vec<crate::engine::state::BlockIndexMap>);

impl RetiredBucketIndexes {
    pub(super) fn with_capacity(candidates: usize) -> Self {
        Self(Vec::with_capacity(candidates))
    }
}

#[cfg(test)]
type BeforeRetiredBucketDrop = Box<dyn FnOnce(usize)>;

#[cfg(test)]
std::thread_local! {
    static BEFORE_RETIRED_BUCKET_DROP: std::cell::RefCell<Option<BeforeRetiredBucketDrop>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
impl Drop for RetiredBucketIndexes {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            let hook = BEFORE_RETIRED_BUCKET_DROP.with(|hook| hook.borrow_mut().take());
            if let Some(hook) = hook {
                hook(self.0.len());
            }
        }
    }
}

pub(super) fn detach_bucket_blocks(
    shard: &mut ShardState,
    candidates: &[u32],
    preserve_inline_pages: bool,
    retired: &mut RetiredBucketIndexes,
) -> BucketReleaseOutcome {
    release_bucket_blocks_inner(shard, candidates, preserve_inline_pages, Some(retired))
}

#[cfg(test)]
#[path = "inline_page_eviction_tests.rs"]
mod inline_page_eviction_tests;

/// Inline string records retain the address and exact page flags while the derived list is cold.
pub(super) fn release_bucket_blocks_preserving_inline_pages(
    shard: &mut ShardState,
    candidates: &[u32],
) -> BucketReleaseOutcome {
    release_bucket_blocks_inner(shard, candidates, true, None)
}

/// Whether `bucket` may be released while DIRTY, with no dump first: every resident block is a
/// live block of a kind whose dirty and deleted bits survive the release. A string keeps them in
/// its own record's flags; a hash, set, sorted-set or list block keeps them in
/// `released_block_states`. A reload puts them back, so the bucket's next dump still captures what
/// was dirty, and its log claim is on the bucket node, which a release keeps. The inline release
/// pass relaxes dirtiness for exactly these buckets, and eviction's dump decision reads the same
/// predicate. The other kinds still need the dump first.
pub(super) fn releasable_while_dirty(bucket: &BucketNode) -> bool {
    !bucket.block_index.is_empty()
        && bucket.block_index.values().all(|block| {
            !block.deleted() && keeps_state_across_release(block.model_id().as_str())
        })
}

/// The kinds whose blocks' dirty and deleted bits a release keeps: `string` in its record,
/// the four containers in `released_block_states`.
fn keeps_state_across_release(model_id: &str) -> bool {
    matches!(model_id, "string" | "hash" | "set" | "zset" | "list")
}

#[cfg(test)]
thread_local! {
    /// The plant for the dirty-container release guards: the release still admits a dirty
    /// container bucket but keeps none of its blocks' state, so a reload rebuilds them clean.
    pub(super) static CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The address identity a released container block is matched by on reload.
fn released_block_address(address: &ElementEntry) -> crate::engine::state::ReleasedBlockAddress {
    (address.block_slab_id(), address.offset(), address.length(), address.block_id(), address.generation())
}

fn release_bucket_blocks_inner(
    shard: &mut ShardState,
    candidates: &[u32],
    preserve_inline_pages: bool,
    mut retired: Option<&mut RetiredBucketIndexes>,
) -> BucketReleaseOutcome {
    let mut outcome = BucketReleaseOutcome::default();
    if candidates.is_empty() {
        return outcome;
    }
    shard.bucket_index.ensure_bucket_owners();
    let wanted: BTreeSet<u32> = candidates.iter().copied().collect();
    // One model-map walk for the whole batch, not one per bucket. This is the set a reload would
    // rebuild from, so comparing the resident blocks against it is the proof the release is
    // reversible.
    // WHAT A RELOAD WOULD REBUILD for each wanted bucket, and nothing else. Comparing the
    // resident blocks against it is the proof the release is reversible.
    //
    // This walks the model maps and it has to: the maps are keyed by object, the routing bucket
    // is a field of the ADDRESS, and no index runs the other way. What the walk no longer does is
    // build an owned entry for every live block in the store before throwing all but the wanted
    // ones away -- four allocations per object in the store, to release four buckets.
    //
    // THE REMAINING COST IS THE VISIT, AND IT IS PAID ONLY WHEN A CANDIDATE ASKS FOR IT. #1884
    // removed what this pass ALLOCATES; the pass still runs `accept` on every live address in the
    // shard, which is 200,000 field reads at 200,000 records to answer a question about at most
    // `batch_limit` buckets, and no allocation table can see it because the walk is borrow-only.
    // Every term tested below the derivation -- the five residency terms, the four per-block
    // terms, and the lookup-locality term -- reads the CANDIDATE's own state and nothing the
    // derivation produces, so a candidate that fails one of them never consults the derived map.
    // At the shipped `eviction_dump_before_evict` false a freshly written bucket is dirty and
    // every candidate is refused on `bucket_dirty`, so the whole-store pass was run and then
    // entirely discarded, once per round, for ever.
    //
    // WHAT IS NOT CHANGED, and the reason this is a memoization rather than a reorder: the terms
    // keep their order relative to one another, the derivation still covers the WHOLE candidate
    // set in one pass, and it is still computed before any bucket is mutated -- the first
    // candidate that reaches the comparison has not released anything yet, and a release touches
    // only `bucket_index`, which the derivation does not read. So the map built here is the map
    // that was built eagerly, at the same shard state, and every outcome field is identical.
    // `refuse` is a set of counters with no ordering, and `released_buckets` is still pushed in
    // candidate order.
    let mut names_by_bucket = None;
    let lookup_established = !shard.bucket_index.names_no_object_blocks();
    // The shard's own range, for the per-block routing term below.
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    // Iterated by reference rather than consumed, because the derivation below is handed the same
    // set and is now reached from inside the loop. Same order, same elements, no allocation.
    for routing_bucket in wanted.iter().copied() {
        let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) else {
            continue;
        };
        let inline_pages = preserve_inline_pages && releasable_while_dirty(bucket);
        // The residency terms, tested in order so a refusal can name the one that decided it.
        // Same set, same order, same answer as the `||` chain this replaces -- what is new is
        // that the outcome can say WHICH, which is what makes one guard per term possible.
        let residency_refusal = if !bucket.in_memory() {
            Some(BucketReleaseRefusal::NotInMemory)
        } else if bucket.loading() {
            Some(BucketReleaseRefusal::Loading)
        } else if bucket.dirty() && !inline_pages {
            Some(BucketReleaseRefusal::BucketDirty)
        } else if bucket.deleted() {
            Some(BucketReleaseRefusal::BucketDeleted)
        } else if bucket.block_index.is_empty() {
            Some(BucketReleaseRefusal::EmptyBlockIndex)
        } else {
            None
        };
        if let Some(reason) = residency_refusal {
            outcome.refuse(reason);
            continue;
        }
        // The per-block terms, likewise. `find_map` stops at the first block that fails, which
        // is the same set as the `all` it replaces: `all` is false exactly when `find_map` is
        // Some.
        // THE IDENTITY OF EVERY BLOCK IN THIS BUCKET, TAKEN ONCE FOR THE FOUR READERS BELOW.
        //
        // All four asked each block which object it belonged to. The projection is OWNED, so it
        // outlives the immutable borrow of the bucket and is still in hand when the un-filing
        // further down takes the index mutably.
        // Keep only owned candidate identities across mutations. A successful release removes
        // lookup rows local to that bucket, so it cannot change another candidate's identities.
        let names = names_by_bucket.get_or_insert_with(|| {
            // ONE INVERSION FOR THE BATCH, from the owners of every wanted bucket.
            let wanted_buckets: Vec<u32> = wanted.iter().copied().collect();
            let keys = crate::engine::state::BlockKeysByPosition::from_homes_for_owned_buckets(
                &shard.bucket_index.objects,
                &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
                shard.bucket_index.bucket_owners.get(),
                &wanted_buckets,
            );
            wanted.iter().filter_map(|routing_bucket| {
                shard.bucket_index.bucket_map.get(routing_bucket)
                    .filter(|node| {
                        node.in_memory() && !node.loading()
                            && (!node.dirty() || preserve_inline_pages && releasable_while_dirty(node))
                            && !node.deleted() && !node.block_index.is_empty()
                    })
                    .map(|node| {
                        (*routing_bucket, crate::engine::state::block_identities_in(node, &keys))
                    })
            }).collect::<BTreeMap<_, _>>()
        }).get(&routing_bucket).expect("candidate bucket was read above");
        let block_refusal = bucket.block_index.iter().find_map(|(handle, block)| {
            let Some(beside) = names.get(handle) else {
                // A BLOCK THE INDEX CANNOT NAME REFUSES THE RELEASE, and `LookupNotLocal` is
                // exactly what that is: the lookup holds no entry for this block, so dropping this
                // bucket's lookup entries cannot be shown to drop only its own.
                return Some(BucketReleaseRefusal::LookupNotLocal);
            };
            if block.dirty() && !inline_pages {
                Some(BucketReleaseRefusal::BlockDirty)
            } else if block.deleted() {
                Some(BucketReleaseRefusal::BlockDeleted)
            } else if block_routing_bucket(
                beside,
                start_routing_bucket,
                end_routing_bucket,
            ) != routing_bucket
            {
                // STILL A CHECK THAT CAN FAIL, and it now compares two INDEPENDENT things rather
                // than a block's copy of its bucket against the bucket holding it. Where the block
                // IS (the key of the map being walked) against where its KEY routes: a block filed
                // under a stale range, or moved by hand, fails here. The old form compared a field
                // the filing site had just written against the filing site's own key.
                Some(BucketReleaseRefusal::BlockRoutingMismatch)
            } else if !released_model_kind_is_addressable(block.model_id().as_str()) {
                Some(BucketReleaseRefusal::BlockKindNotAddressable)
            } else if inline_pages && block.model_id().as_str() == "string"
                && !shard.strings().get(beside.as_ref()).is_some_and(|slot| {
                matches!(slot.record.block_address(), super::object_record::BlockAddress::One(_))
            }) {
                Some(BucketReleaseRefusal::ModelMapDisagreement)
            } else {
                None
            }
        });
        if let Some(reason) = block_refusal {
            outcome.refuse(reason);
            continue;
        }
        // The lookup refs for each block must point at THIS bucket, or dropping the block's lookup
        // entry below would also drop a ref some other bucket still owns.
        let lookup_is_local = !lookup_established
            || bucket.block_index.iter().all(|(handle, block)| {
                names.get(handle).is_some_and(|beside| {
                    shard.bucket_index.block_refs_for(block.model_id().as_str(), beside, None)
                        .map(|refs| {
                            refs.iter().all(|block_ref| block_ref.routing_bucket == routing_bucket)
                        })
                        .unwrap_or(false)
                })
            });
        if !lookup_is_local {
            outcome.refuse(BucketReleaseRefusal::LookupNotLocal);
            continue;
        }
        // NO WHOLE-STORE PASS ON THIS PATH. A release is the local act of clearing one bucket's
        // block list; a reload rebuilds it from the model maps, so a block the maps hold and the
        // bucket does not is added back, not lost. The comparison of the two sets is
        // `verify_release_matches_model_maps`, run by tests and by verify, not per batch.
        //
        // The one set comparison that stays is local to the bucket: with inline pages, two blocks
        // that state the same identity would collapse into one and a reload would not restore
        // both, so the resident identities must be as many as the resident blocks.
        if inline_pages {
            let resident: BTreeSet<ReleasedBlockIdentity> = bucket
                .block_index
                .iter()
                .filter_map(|(handle, block)| {
                    names.get(handle).map(|beside| {
                        released_block_identity(block.model_id().as_str(), beside, None, &block.address)
                    })
                })
                .collect();
            if resident.len() != bucket.block_index.len() {
                outcome.refuse(BucketReleaseRefusal::ModelMapDisagreement);
                continue;
            }
        }
        let dropped: Vec<(StoredModelKind, Arc<str>, bool, bool)> = bucket
            .block_index
            .iter()
            .filter_map(|(handle, block)| {
                names.get(handle).map(|beside| (block.model_id(), Arc::clone(beside), block.dirty(), block.deleted()))
            })
            .collect();
        // THE CONTAINER BLOCKS' STATE, kept where a reload finds it. Only blocks that carry a bit
        // worth keeping: a clean live block reloads clean from the model maps anyway.
        let kept: Vec<crate::engine::state::ReleasedBlockState> = bucket
            .block_index
            .iter()
            .filter(|(_, block)| block.dirty() || block.deleted())
            .filter(|(_, block)| block.model_id().as_str() != "string")
            .filter_map(|(handle, block)| {
                names.get(handle).map(|beside| (
                    block.model_id().as_str(),
                    Arc::clone(beside),
                    released_block_address(&block.address),
                    block.dirty(),
                    block.deleted(),
                ))
            })
            .collect();
        #[cfg(test)]
        let kept = if CONTAINER_STATE_DROPPED_AT_RELEASE_FOR_TEST.with(std::cell::Cell::get) {
            Vec::new()
        } else {
            kept
        };
        let block_count = dropped.len();
        for (kind, key, dirty, deleted) in &dropped {
            if kind.as_str() == "string" {
                if let Some(slot) = shard.string_row_mut(key.as_ref()) {
                    slot.record.retain_page_state(*dirty, *deleted);
                }
            }
        }
        if kept.is_empty() {
            shard.bucket_index.released_block_states.remove(&routing_bucket);
        } else {
            shard.bucket_index.released_block_states.insert(routing_bucket, kept);
        }
        // THE OBJECTS THIS BUCKET'S BLOCKS BELONG TO, which is all a reload needs to look up: it
        // rebuilds the bucket from these rows of the model maps instead of walking the shard.
        let mut objects: Vec<crate::engine::state::ReleasedObject> = dropped
            .iter()
            .map(|(kind, key, _, _)| (*kind, Arc::clone(key)))
            .collect();
        objects.sort_by(|a, b| (a.0.as_str(), &*a.1).cmp(&(b.0.as_str(), &*b.1)));
        objects.dedup_by(|a, b| a.0.as_str() == b.0.as_str() && a.1 == b.1);
        shard.bucket_index.released_bucket_objects.insert(routing_bucket, objects);
        if lookup_established {
            for (model_id, object_key, _, _) in &dropped {
                shard.bucket_index.remove_object_block_lookup_entry(
                    model_id.as_str(),
                    object_key,
                    // `None` -- the slot the lookup filed every block of this object under. The
                    // triple this walked used to carry `block.element_name` as its third term and the
                    // term was `None` for every entry, so the un-filing it drives does not move.
                    None,
                );
            }
        }
        let mut bucket = shard
            .bucket_index
            .bucket_map
            .get_mut(&routing_bucket)
            .expect("bucket read immutably above");
        if let Some(retired) = retired.as_deref_mut() {
            retired.0.push(std::mem::replace(
                &mut bucket.block_index,
                crate::engine::state::BlockIndexMap::Empty,
            ));
        } else {
            bucket.block_index = crate::engine::state::BlockIndexMap::Empty;
        }
        bucket.set_meta_loaded(true);
        bucket.set_loading(false);
        bucket.set_in_memory(false);
        // `object_index` is deliberately kept: it is what keeps the bucket countable and is the
        // only thing distinguishing a released bucket from one that legitimately holds nothing.
        bucket.layout = classify_bucket_layout(bucket.object_index.object_count(), 0);
        shard.bucket_index.released_buckets.insert(routing_bucket);
        outcome.released_buckets.push(routing_bucket);
        outcome.released_blocks = outcome.released_blocks.saturating_add(block_count);
        for (kind, _key, _dirty, _deleted) in &dropped {
            note_released_block_kind(kind.as_str());
        }
    }
    outcome
}

/// Load a released bucket's block list back, from the maps a read already resolves through.
///
/// The mirror of [`release_bucket_blocks`], and the reason releasing is safe. Returns false when
/// the bucket is not released -- an already-resident bucket is a no-op, not an error, which is
/// what lets every mutation site call this unconditionally.
pub(super) fn reload_released_bucket(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
) -> bool {
    if !shard.bucket_index.released_buckets.contains(&routing_bucket) {
        return false;
    }
    // FROM THE BUCKET'S OWN OBJECTS when the release recorded them: their model-map rows, looked
    // up by key, so the reload costs the bucket and not the shard. A bucket with no list walks.
    #[cfg(test)]
    let planted = RELOAD_WALKS_THE_SHARD_FOR_TEST.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let planted = false;
    let entries = match shard.bucket_index.released_bucket_objects.get(&routing_bucket) {
        Some(objects) if !planted => {
            let entries = collect_model_live_block_entries_of(shard, routing_bucket, objects);
            #[cfg(test)]
            assert_scoped_reload_matches_the_shard(shard, routing_bucket, objects, &entries);
            entries
        }
        _ => collect_model_live_block_entries_in_bucket(shard, routing_bucket),
    };
    install_released_bucket_entries(shard, shard_id, routing_bucket, entries)
}

/// TEST ONLY: a reload from the bucket's own objects rebuilds exactly what a walk of the whole
/// shard would. Runs on every scoped reload a test makes, and leaves the last-walk visit count as
/// the scoped walk set it.
#[cfg(test)]
fn assert_scoped_reload_matches_the_shard(
    shard: &ShardState,
    routing_bucket: u32,
    objects: &[crate::engine::state::ReleasedObject],
    scoped: &[LiveBlockEntry],
) {
    let scoped_visits = LAST_MODEL_WALK_VISITS.with(std::cell::Cell::get);
    let scoped_entries = bucket_scoped_model_entries();
    let project = |entries: &[LiveBlockEntry]| {
        let mut facts = entries
            .iter()
            .map(|entry| (
                entry.kind.as_str().to_string(),
                entry.object_key.to_string(),
                entry.address.block_slab_id(),
                entry.address.offset(),
                entry.address.length(),
                entry.dirty,
                entry.deleted,
            ))
            .collect::<Vec<_>>();
        facts.sort();
        facts
    };
    // WHAT THE RELEASE DROPPED, and nothing else. A walk of the shard also enumerates a row that was
    // never filed in the bucket (a replayed context node, a reconstructed string with no filing
    // evidence), and a reload that restored it would invent an entry the bucket never held.
    let whole: Vec<LiveBlockEntry> = collect_model_live_block_entries_in_bucket(shard, routing_bucket)
        .into_iter()
        .filter(|entry| objects.iter().any(|(kind, key)| *kind == entry.kind && **key == *entry.object_key))
        .collect();
    assert_eq!(
        project(scoped),
        project(&whole),
        "bucket {routing_bucket}: the reload from its own objects differs from a walk of the shard"
    );
    LAST_MODEL_WALK_VISITS.with(|last| last.set(scoped_visits));
    BUCKET_SCOPED_MODEL_ENTRIES.store(scoped_entries, std::sync::atomic::Ordering::Relaxed);
}

/// Complete an owned checkpoint before memory-only release markers leave its stored form.
pub(super) fn restore_released_buckets_in_checkpoint(shard: &mut ShardState, shard_id: ShardId) {
    if shard.bucket_index.released_buckets.is_empty() {
        return;
    }
    let released = shard.bucket_index.released_buckets.clone();
    let (start, end) = shard.routing_range();
    let mut by_bucket = BTreeMap::<u32, Vec<LiveBlockEntry>>::new();
    // One pass regardless of how many buckets were released. Single-bucket reloads
    // each inspect the model maps, so calling them in a loop multiplies that work.
    visit_model_live_blocks(
        shard,
        ModelWalkTally::BucketScopedEntries,
        |key, _| released.contains(&block_routing_bucket(key, start, end)),
        |kind, key, element, address| {
            let bucket = block_routing_bucket(key.as_str(), start, end);
            let mut entry = live_block_entry_filed(
                key.to_handle(), kind.as_str(), element.map(str::to_string), address.clone(), bucket,
            );
            restore_retained_inline_page_state(shard, &mut entry);
            by_bucket.entry(bucket).or_default().push(entry);
        },
    );
    for bucket in released {
        install_released_bucket_entries(
            shard, shard_id, bucket, by_bucket.remove(&bucket).unwrap_or_default(),
        );
    }
}

fn install_released_bucket_entries(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    entries: Vec<LiveBlockEntry>,
) -> bool {
    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
        // Held across the derivation below. Under the shard write lock nothing can observe it
        // today; it is the state a queued concurrent loader would wait on if this ever became
        // asynchronous, and setting it is what makes that a wiring change rather than a design.
        bucket.set_loading(true);
    } else {
        shard.bucket_index.released_buckets.remove(&routing_bucket);
        shard.bucket_index.released_block_states.remove(&routing_bucket);
        shard.bucket_index.released_bucket_objects.remove(&routing_bucket);
        return false;
    }
    // THE IDENTITY TRAVELS WITH THE BLOCK, in the tuple, because the model-map entry it is read
    // off is the only place it exists on this path and the block is about to stop carrying one.
    let mut blocks: Vec<(Arc<str>, BlockIndex, u64)> = Vec::new();
    for entry in entries {
        let object_id = expected_live_block_object_id(shard_id, &entry);
        let address = entry.address;
        blocks.push((
            Arc::clone(&entry.object_key),
            BlockIndex::new(entry.kind, address, entry.dirty, entry.deleted),
            object_id,
        ));
    }
    let mut bucket = shard
        .bucket_index
        .bucket_map
        .get_mut(&routing_bucket)
        .expect("bucket present: checked above and the shard is locked");
    let mut installed: Vec<(u64, Arc<str>, BlockIndex)> = Vec::with_capacity(blocks.len());
    for (object_key, block, object_id) in blocks {
        bucket.object_index.insert(object_id);
        // NOT charged. `release_bucket_blocks` did not discharge these -- the blocks stayed live
        // the whole time it held them out of the index -- so counting them here would double
        // every released bucket the first time anything touched it again.
        let handle = bucket.insert_released_block(&object_key, block.clone());
        installed.push((handle, object_key, block));
    }
    bucket.set_meta_loaded(true);
    let resident = !bucket.block_index.is_empty();
    bucket.set_in_memory(resident);
    bucket.set_loading(false);
    if bucket.block_index.is_empty() {
        // Everything the bucket held was deleted while it was released. Nothing routes here any
        // more, so the node goes rather than lingering with a stale object index.
        drop(bucket);
        shard.bucket_index.bucket_map.remove(&routing_bucket);
        shard.bucket_index.released_buckets.remove(&routing_bucket);
        shard.bucket_index.released_block_states.remove(&routing_bucket);
        shard.bucket_index.released_bucket_objects.remove(&routing_bucket);
        if let Some(owners) = shard.bucket_index.bucket_owners.get_mut() {
            owners.forget_bucket(routing_bucket);
        }
        return true;
    }
    // THE LIVE SET FROM WHAT WAS JUST INSTALLED, which is every block this bucket now holds: the
    // release emptied the block index, so `installed` is not a subset of it but the whole of it. The
    // identity is in hand here, and the object lookup has nothing to say yet -- the refiling in the
    // loop below is what puts these blocks back into it.
    let live_object_ids: BTreeSet<u64> = installed
        .iter()
        .filter(|(_, _, block)| !block.deleted())
        .map(|(_, object_key, block)| {
            crate::engine::hashing::stable_block_object_id(
                shard_id,
                block.model_id().as_str(),
                object_key,
            )
        })
        .collect();
    update_bucket_layout_with_live_objects(&mut bucket, &live_object_ids);
    drop(bucket);
    if let Some(owners) = shard.bucket_index.bucket_owners.get_mut() {
        owners.reset_bucket(routing_bucket);
    }
    for (handle, object_key, block) in installed {
        shard
            .bucket_index
            .insert_object_block_lookup(routing_bucket, handle, &object_key, &block);
    }
    shard.bucket_index.released_buckets.remove(&routing_bucket);
    shard.bucket_index.released_block_states.remove(&routing_bucket);
    shard.bucket_index.released_bucket_objects.remove(&routing_bucket);
    note_bucket_flags_stale(shard, routing_bucket);
    true
}

/// The node-only floor: one `BucketNode` width per resident bucket.
///
/// ONE AUTHORITY, BECAUSE THERE ARE TWO READERS AND THEY MUST NOT DRIFT. `persistence` publishes
/// this as `bucket_index_resident_bytes_floor` and [`bucket_index_resident_bytes`] uses it as its
/// own first term; both used to spell `bucket_map.len() * size_of::<BucketNode>()` out for
/// themselves. Two copies of one product agree until one of them is edited, and the failure that
/// produces is the published floor ceasing to be a floor of the published total -- which nothing
/// would have failed on, because each site would still be internally consistent.
/// `the_published_floor_is_the_node_term_of_the_published_total` is the standing assertion that
/// the two are one quantity.
pub(super) fn bucket_index_node_bytes(shard: &ShardState) -> u64 {
    (shard.bucket_index.bucket_map.len() as u64)
        .saturating_mul(std::mem::size_of::<BucketNode>() as u64)
}

/// What the resident bucket index costs: one node per bucket plus what that bucket's block index
/// owns on the heap.
///
/// The published `bucket_index_resident_bytes_floor` counts NODES only, so it cannot move when a
/// bucket is released -- the node stays. The per-block entries are the part that grows with the
/// corpus and the part a release actually frees, so the eviction gate needs this number and not
/// that one.
///
/// THE BLOCK TERM IS ASKED OF THE CONTAINER, NOT COMPUTED FROM A BLOCK COUNT. It was
/// `blocks * size_of::<BlockIndex>()`, and measured against the counting allocator that is right on
/// one of the three arms and wrong on the one the shipped routing range puts every bucket into:
/// 0.6817 of what the allocator held at 4,000 records on `0..1023` and 0.8542 at 40,000, because
/// a `Many` arm's element is the eight-byte-wider PAIR and its buffer is owned at CAPACITY. The
/// arithmetic now lives on `BlockIndexMap::resident_heap_bytes`, beside the arms, where each term
/// is the width of the type that arm holds. `the_resident_index_report_is_measured_against_the_allocator`
/// measures this against the allocator at two corpus sizes, both routing ranges and both block
/// populations, and `the_resident_index_report_reconstructs_from_the_widths_the_containers_declare`
/// fails if a field changes width without this moving.
///
/// WHY IT MATTERS MORE THAN A DASHBOARD ROW. This is a term in the eviction pressure score
/// `storage_manager_cycle` reads. A figure that reads low is an engine holding an index it should
/// have released.
///
/// WHAT IT STILL CANNOT SEE, STATED RATHER THAN IMPLIED. Four things, and all four push the same
/// way -- this remains a FLOOR:
///
///   1. REQUEST BYTES, NOT CHUNK BYTES. Every term here is what the container asked for.
///      `ALLOC_CHUNK_BYTES` reads `malloc_usable_size`, which is a floor above the request and not
///      an equality (#1969: a 104-byte request read 128). Asking the allocator is not something a
///      serving binary can do per figure, and modelling a rounding rule here would make this a
///      claim about the platform's allocator rather than about this engine's containers.
///   2. THE BUCKET MAP'S OWN SPINE. `nodes * size_of::<BucketNode>()` charges the node's WIDTH.
///      The `BTreeMap` that holds it allocates in whole nodes sized for eleven entries whether or
///      not they fill, and that overhead is not here.
///   3. THE OTHER TWO INDEXES ON EVERY NODE. `object_index` and `deleted_object_index` are inside
///      `size_of::<BucketNode>()` as containers, so whatever THEY hold out of line is not counted.
///   4. THE SHARED NAMES, AND THIS ONE IS DELIBERATE. `resident_heap_bytes` says why: measured,
///      this index never owns them, so charging them here would double-count the model maps that
///      do.
pub(super) fn bucket_index_resident_bytes(shard: &ShardState) -> u64 {
    let (block_heap, visits) = shard.bucket_index.bucket_map.resident_block_heap_bytes();
    if visits != 0 {
        BUCKET_INDEX_RESIDENT_BYTES_VISITS
            .fetch_add(visits, std::sync::atomic::Ordering::Relaxed);
    }
    bucket_index_node_bytes(shard).saturating_add(block_heap)
}

/// Cheap O(1)-per-map check for whether the shard holds ANY live model-map entry that
/// `collect_model_live_block_entries` would enumerate. Used to avoid latching the phase-1
/// `promote_scan_done` fast-skip flag before the shard has any state to reconcile. Short-circuits
/// on the first non-empty map; never clones.
pub(super) fn shard_has_model_entries(shard: &ShardState) -> bool {
    !shard.strings().is_empty()
        || !shard.bucket_index.hashes.is_empty()
        || !shard.bucket_index.sets.is_empty()
        || !shard.bucket_index.lists.is_empty()
        || !shard.bucket_index.zsets.is_empty()
        || !shard.features().is_empty()
        || !shard.control_state_blocks().is_empty()
        || !shard.context_nodes().is_empty()
        || !shard.context_events().is_empty()
        || !shard.context_indexes().is_empty()
        || !shard.context_audits().is_empty()
        || !shard.context_entities().is_empty()
        || !shard.context_children().is_empty()
        || !shard.context_summaries().is_empty()
        || !shard.context_compressions().is_empty()
}

/// Bring the bucket index up to date for ONE object key, across every context kind.
///
/// A context write does not register its block. The shard rebuilds the whole first-index afterwards
/// instead -- `rebuild_bucket_first_index`, which walks every live block in the store -- and with
/// several context writes per add that was the last term in an add that grows with the corpus.
/// Measured before coalescing: 5 762 400 block visits across 600 adds, per-add cost doubling as the
/// corpus doubled.
///
/// Feature and Sequence writes already maintain the index this way on the write path, and REPLAY
/// already does it for these very kinds (`lifecycle.rs`, via the same `sync_bucket_index_object_blocks`).
/// The context write path was the one that did not.
///
/// The kinds and the maps below mirror `collect_model_live_block_entries` arm for arm, deliberately:
/// maintenance and rebuild then derive from the same source and cannot disagree about which kind a
/// block belongs to. `context_entity` composes its key from the collection key and the entity hash,
/// which is exactly the sort of detail a hand-written command-to-kind mapping gets wrong.
///
/// Returns whether anything was synced, so the caller can fall back to a rebuild for a write this
/// does not cover rather than silently leaving the index stale.
/// Keys `sync_context_blocks_for_object` found nothing for, recorded so they can be named.
///
/// One uncovered key forces a rebuild for the whole write, so what matters is WHICH keys are
/// uncovered, not how many. Reading the command list to guess at them has already been wrong more
/// than once in this area.
#[cfg(test)]
pub mod uncovered_maintenance {
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    pub(super) static UNCOVERED_MAINTENANCE_KEYS: Mutex<Option<BTreeSet<String>>> =
        Mutex::new(None);

    pub(super) fn note(object_key: &str) {
        let mut guard = UNCOVERED_MAINTENANCE_KEYS.lock().expect("uncovered key tally poisoned");
        guard.get_or_insert_with(BTreeSet::new).insert(object_key.to_string());
    }

    pub fn reset() {
        *UNCOVERED_MAINTENANCE_KEYS.lock().expect("uncovered key tally poisoned") =
            Some(BTreeSet::new());
    }

    pub fn snapshot() -> Vec<String> {
        UNCOVERED_MAINTENANCE_KEYS
            .lock()
            .expect("uncovered key tally poisoned")
            .as_ref()
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }
}

/// Sync only the element names a command actually wrote.
///
/// [`sync_context_blocks_for_object`] is given an object key and nothing else, so it re-upserts
/// EVERY field that object holds. For a record hash carrying one field per record that is one
/// upsert per stored record on every write, and each upsert removes and reinserts an entry in the
/// object's element name vector -- two `Vec` shifts whose tails are the whole object. The cost is
/// quadratic in the object's field count.
///
/// Measured on a production-corpus one-box at a 260 MB store: a single-message ingest cost 40.1 s
/// of datanode CPU out of a 52 s wall, and a DWARF-unwound profile put 60.9% of engine CPU in
/// memmove under `remove_object_block_lookup_entry`, reached from here. With this path taken the
/// same ingest cost 0.13 s of datanode CPU.
///
/// The batch path already knows the exact `(kind, object_key, element_name)` a command wrote --
/// `command_upsert_element_names` computes it and the index-log delta has been built from it all
/// along. Given that list the maintenance is one upsert per WRITTEN element name instead of one per
/// STORED element name.
///
/// Returns false if any element name's address is not in the shard maps; the caller then runs the
/// whole-object sync exactly as before, so a shape this does not model costs a fallback rather
/// than a stale index.
pub(super) fn sync_blocks_for_written_element_names(
    shard: &mut ShardState,
    shard_id: ShardId,
    element_names: &[(&'static str, String, Option<String>)],
) -> bool {
    if element_names.is_empty() {
        return false;
    }
    for (kind, object_key, element_name) in element_names {
        // Read the address back from the map the write just updated, exactly as
        // `collect_upsert_index_items` does, so the block filed here is the block a reload serves.
        let address = match (*kind, element_name.as_deref()) {
            ("hash", Some(field)) => shard
                .bucket_index.hashes
                .get(object_key)
                .and_then(|fields| fields.get(field))
                .cloned(),
            ("string", None) => shard.string_address(object_key.as_str()),
            _ => None,
        };
        let Some(address) = address else {
            return false;
        };
        // dirty: true, stage: false -- the flags the whole-object sync uses for a hash field: the
        // write staged its own outcome already and a second would have replay install the same
        // block twice.
        upsert_bucket_index_block_with(
            shard,
            shard_id,
            kind,
            object_key,
            element_name.clone(),
            address,
            true,
            false,
        );
    }
    true
}

/// File the blocks of the hash fields a command wrote, and no others.
///
/// [`sync_context_blocks_for_object`] files every field the hash holds, and its filter against
/// re-filing cannot work: it asks a lookup that resolves no named element. This reads each written
/// field's address back from the map the write just updated -- the arm
/// [`sync_blocks_for_written_element_names`] takes for a hash field -- without building a list of
/// kind, key and name triples first.
///
/// Returns false if any field's address is not in the hash; the caller then runs the whole-object
/// sync exactly as before, so a shape this does not model costs a fallback rather than a stale
/// index.
pub(super) fn sync_written_hash_fields<'a>(
    shard: &mut ShardState,
    shard_id: ShardId,
    object_key: &str,
    fields: impl IntoIterator<Item = &'a str>,
) -> bool {
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = block_routing_bucket(
        object_key,
        start_routing_bucket,
        end_routing_bucket,
    );
    let object_id = stable_block_object_id(shard_id, "hash", object_key);
    sync_written_hash_fields_at_bucket(
        shard,
        shard_id,
        object_key,
        routing_bucket,
        object_id,
        fields,
    )
}

pub(super) fn sync_written_hash_fields_at_bucket<'a>(
    shard: &mut ShardState,
    shard_id: ShardId,
    object_key: &str,
    routing_bucket: u32,
    object_id: u64,
    fields: impl IntoIterator<Item = &'a str>,
) -> bool {
    let mut fields = fields.into_iter().peekable();
    if fields.peek().is_none() {
        return false;
    }
    let mut previous_address = None;
    for field in fields {
        let address = shard
            .bucket_index.hashes
            .get(object_key)
            .and_then(|held| held.get(field))
            .cloned();
        let Some(address) = address else {
            return false;
        };
        // Packed fields share one block, but each re-added field must still sweep its tombstone.
        if previous_address.as_ref() == Some(&address)
            && shard
                .bucket_index
                .bucket_map
                .get(&routing_bucket)
                .is_none_or(|bucket| {
                    bucket
                        .tombstone_element_block(object_key, stored_model_kind("hash"), field)
                        .is_none()
                })
        {
            continue;
        }
        previous_address = Some(address.clone());
        // dirty: true, stage: false -- the flags the whole-object sync uses for a hash field: the
        // write staged its own outcome already and a second would have replay install the same
        // block twice.
        upsert_bucket_index_block_with_routing_and_object_id(
            shard,
            shard_id,
            routing_bucket,
            object_id,
            "hash",
            object_key,
            Some(field.to_string()),
            address,
            true,
            false,
        );
    }
    true
}

pub(super) fn sync_context_blocks_for_object(
    shard: &mut ShardState,
    shard_id: ShardId,
    object_key: &str,
) -> bool {
    // Read every kind's live addresses first, so the shared borrow ends before the sync below
    // takes a mutable one.
    let mut groups: Vec<(&'static str, String, Vec<ElementEntry>)> = Vec::new();

    if let Some(address) = shard.context_nodes().get(object_key) {
        groups.push(("context_node", object_key.to_string(), vec![address.clone()]));
    }
    // THE EVENT SERIES IS NO LONGER THE SAME TYPE AS THE OTHER FIVE, so it cannot ride in the
    // array below -- an array needs one element type, and this coupling is exactly the "all six or
    // none" the series trait was introduced to break. Lifted out, with the SAME selection rule.
    //
    // THE RULE IS `max_by` OVER THE ADDRESS ORDERING AND NOT THE LAST INSTANT. Those are different
    // answers: the loop below takes the greatest (slab, offset, length), which is what the
    // deduplicated sorted list it replaced ended on, and the greatest INSTANT is a different
    // address whenever a later point was written to an earlier slab. Written as `next_back()`
    // first, which is the ordering this representation makes convenient rather than the one the
    // caller needs.
    // THE NEWEST ADDRESS A SERIES HOLDS, over whichever representation holds it.
    //
    // Three callers below want exactly this and they no longer agree on the container:
    // `context_events` and `context_indexes` hold the owned sorted array, the four maps after them
    // still hold a B-tree a key. Taken through the shared trait, so the answer cannot drift between
    // the one written twice and the one written once.
    //
    // ONLY THE NEWEST BLOCK IS FILED, which is what makes a maximum sufficient: the caller pops the
    // last address and drops the rest, because these kinds carry no element name and the index holds
    // one ref per object. Collecting every address the series ever held, into a HashSet and then a
    // sorted Vec, made a write carry the node's whole history -- 8,322 bytes to add a summary to a
    // node holding 20, 78,626 to add one to a node holding 320, 90.7% of the write and still
    // climbing. The maximum equals the last element of that deduplicated sorted list, so this is
    // the same address by the same ordering, without the set or the sort.
    fn newest_filed_address<S>(series: &S) -> Option<ElementEntry>
    where
        S: super::timestamped_series::TimestampedSeries,
    {
        series
            .addresses()
            .max_by(|left, right| {
                left.block_slab_id()
                    .cmp(&right.block_slab_id())
                    .then(left.offset().cmp(&right.offset()))
                    .then(left.length().cmp(&right.length()))
            })
            .cloned()
    }

    if let Some(newest) = shard
        .context_events()
        .get(object_key)
        .and_then(newest_filed_address)
    {
        groups.push(("context_event", object_key.to_string(), vec![newest]));
    }
    // `context_indexes` IS NOT IN THE LITERAL BELOW, because it no longer shares a type with the
    // four that are. Pulled out rather than converted at the call, so this files from the array it
    // holds instead of building a B-tree to read once and drop -- the same split `context_events`
    // above already has, for the same reason.
    if let Some(newest) = shard
        .context_indexes()
        .get(object_key)
        .and_then(newest_filed_address)
    {
        groups.push(("context_index", object_key.to_string(), vec![newest]));
    }
    // `context_children` IS NOT IN THE LITERAL ANY MORE, for the reason `context_events` and
    // `context_indexes` are not: it lives in the consolidated map now, so its value type is
    // `ObjectSlot` and the literal's members must share one. Pulled out rather than converted at
    // the call, so this files from the slot it holds.
    if let Some(newest) = shard
        .context_children()
        .get(object_key)
        .and_then(newest_filed_address)
    {
        groups.push(("context_child", object_key.to_string(), vec![newest]));
    }
    for (kind, series) in [
        ("context_audit", shard.context_audits()),
        ("context_summary", shard.context_summaries()),
        ("context_compression", shard.context_compressions()),
    ] {
        if let Some(newest) = series.get(object_key).and_then(newest_filed_address) {
            groups.push((kind, object_key.to_string(), vec![newest]));
        }
    }
    // Entities live grouped by node but index one entry per entity, under the composed key.
    if let Some(series) = shard.context_entities().get(object_key) {
        for (entity_hash, address) in series.points() {
            groups.push((
                "context_entity",
                format!("{object_key}:{entity_hash}"),
                vec![address.clone()],
            ));
        }
    } else if let Some((collection_key, entity_hash)) = split_context_entity_key(object_key) {
        // A PERSISTED per-entity key names one entity inside a node's collection, and that is
        // what an entity write reports as its object key. The index groups entities under the
        // COLLECTION key, so the lookup above finds nothing, the object reports as uncovered,
        // and the caller rebuilds the whole bucket index -- on every entity upsert. Measured at
        // 4.27 MB per upsert into a 3,200-entity store, 99.8% of the write, all of it the
        // rebuild and its flag refresh.
        //
        // File the ONE block this key names. The composed key above is
        // `{collection_key}:{entity_hash}`, which IS this key, so both paths file the same shape.
        if let Some(address) = shard
            .context_entities()
            .get(&collection_key[..])
            .and_then(|series| series.get(entity_hash))
        {
            groups.push((
                "context_entity",
                object_key.to_string(),
                vec![address.clone()],
            ));
        }
    }

    // A context node's block lives in `shard.hashes` under a single field, so the rebuild derives
    // it as kind "hash" with that field as the element name -- a different shape from the kinds
    // above, which carry no element name. It is filed here the same way the rebuild would file it.
    //
    // Only the fields whose block is not already filed. This ran on every write and re-filed
    // EVERY field of the object each time -- cloning each field name to do it -- so writing a
    // hash cost work proportional to the fields it already had: 800 allocations per write at 100
    // fields, 8,388 at 1,600. Filtering before the clone makes the ordinary case, where the write
    // path already registered its own block, cost nothing here.
    //
    // `had_hash_blocks` still asks whether the object HAS hash blocks, not how many needed filing.
    // Those differ once the filter can empty the list, and answering the second question would
    // report an already-synced object as uncovered -- which sends the caller into a full rebuild.
    let had_hash_blocks = shard
        .bucket_index.hashes
        .get(object_key)
        .is_some_and(|fields| !fields.is_empty());
    let hash_fields: Vec<(super::hash_field_map::FieldName, ElementEntry)> = shard
        .bucket_index.hashes
        .get(object_key)
        .map(|fields| {
            fields
                .iter()
                .filter(|(field, address)| {
                    !shard.bucket_index.contains_object_block_address(
                        "hash",
                        object_key,
                        Some(&field[..]),
                        address,
                    )
                })
                .map(|(field, address)| (field.clone(), address.clone()))
                .collect()
        })
        .unwrap_or_default();
    for (field, address) in hash_fields {
        // `stage: false` -- the write staged its own outcome under its own kind already, and a
        // second one would have replay install the same block twice.
        upsert_bucket_index_block_with(
            shard,
            shard_id,
            "hash",
            object_key,
            // The ELEMENT NAME position is still an owned name; that one belongs to the
            // bucket index and is converted separately.
            Some(field.to_string()),
            address,
            true,
            false,
        );
    }

    if groups.is_empty() && !had_hash_blocks {
        #[cfg(test)]
        uncovered_maintenance::note(object_key);
        return false;
    }
    for (kind, key, mut live) in groups {
        // File the newest block, not every block the object has ever had.
        //
        // These kinds carry no element name, so all of an object's blocks file under the same
        // (kind, key, None). `upsert_bucket_index_block_with` drops that entry's existing refs
        // before inserting, so filing a list leaves only its last element -- the other entries
        // are removed again on the way past. The index holds ONE ref per object here either way;
        // this reaches it without the removals and inserts in between.
        //
        // That is worth stating plainly because the list is the object's whole series and this
        // runs on every write: a node holding 850 events re-filed 850 blocks to add its 851st, so
        // filling a node cost the square of its length -- 2,072 allocations per message at 50
        // events, 23,822 at 800.
        //
        // Whether the index SHOULD hold every block of a series rather than the newest is a
        // separate question. It holds one today, and this keeps that.
        if live.len() > 1 {
            let newest = live.pop().expect("length checked");
            live.clear();
            live.push(newest);
        }
        sync_bucket_index_object_blocks(shard, shard_id, kind, &key, live, true);
    }
    true
}

/// THE MODEL KINDS A LIVE-BLOCK WALK CAN EMIT, AND THE BYTE EACH ONE PACKS AS, DECLARED ONCE.
///
/// WHAT THIS REPLACES, AND THE TWO SETS THAT WERE NEVER COMPARED. `storage_model_code` in
/// `storage_reporting.rs` hand-listed fifteen `&str` arms beside the walk below, which emits a
/// DIFFERENT fifteen. Both differences mattered, and in opposite ways:
///
///   * `zset` and `list` ARE emitted by the arms below and had no entry, so both fell through the
///     list's `_ => 0` arm. Zero is also what that arm handed a model id the reporting path
///     cannot name at all, so the packed block-index byte could not tell a zset block from a block
///     whose kind the engine does not recognise. Three different answers behind one byte.
///   * `sequence` and `context_embedding` had entries and are NOT emitted -- and those two are
///     not drift. Both are RETIRED spellings, and a byte code any binary has ever written keeps
///     its meaning here whether or not a live structure still spells the kind: Sequence rows live
///     in `features` under a typed row codec, and `restore_model_maps_from_bucket_index` says in
///     as many words that `context_embedding` entries from pre-retirement indexes fall through to
///     its ignore arm. A report has to be able to NAME what it finds rather than calling it
///     unknown. They are declared as retired rather than deleted, each with its reason beside it,
///     because an exemption list whose entries are not justified is a hiding place.
///
/// HOW THE SET IS CLOSED AT COMPILE TIME, which is the part a table beside a walk cannot do.
/// [`visit_model_live_blocks`] hands `emit` a `ModelKind`, not a `&str`. So an arm added to the
/// walk cannot name a kind this declaration does not have -- that is a type error, not a missing
/// table row -- and each variant's report code comes off the same declaration as the variant, so
/// a kind that exists has a code by construction. Model ids are `&'static str` literals and this
/// is the only place they are written, which is what makes the set genuinely closed rather than
/// merely tidy.
///
/// THE ONE DIRECTION THE COMPILER CANNOT SEE is a variant no arm emits, and
/// `the_walk_emits_every_model_kind_the_registry_declares` drives it on a shard holding one block
/// in each map, comparing SETS by name rather than counting.
///
/// AND AN UNKNOWN NAME FAILS LOUDLY. [`model_report_code`] panics naming the model id rather
/// than returning 0. Every model id that reaches it came either from an arm below or from a
/// stored index this engine opened, so a name it cannot place is the engine and the store
/// disagreeing about what kinds exist -- and 0 is now reserved for the one thing the packed byte
/// still has to be able to say, which is that the bucket names no block at all.
macro_rules! model_kind_registry {
    (
        live { $($variant:ident = $name:literal @ $code:literal,)+ }
        retired { $($retired_variant:ident = $retired_name:literal @ $retired_code:literal,)+ }
    ) => {
        /// One model kind, spelled as the stored index spells it. Closed by declaration.
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
        pub(super) enum ModelKind {
            $($variant,)+
        }

        impl ModelKind {
            /// Every kind that exists, in declaration order. Derived, so a variant cannot be
            /// missing from it.
            pub(super) const ALL: &'static [ModelKind] = &[$(ModelKind::$variant,)+];

            /// The stored spelling. This IS the `model_id` the index writes.
            pub(super) const fn as_str(self) -> &'static str {
                match self {
                    $(ModelKind::$variant => $name,)+
                }
            }

            /// The byte the packed reporting path writes for this kind.
            pub(super) const fn report_code(self) -> u8 {
                match self {
                    $(ModelKind::$variant => $code,)+
                }
            }

            /// The kind a stored `model_id` names, or `None` for a name no live arm emits.
            pub(super) fn from_stored_name(model_id: &str) -> Option<Self> {
                match model_id {
                    $($name => Some(ModelKind::$variant),)+
                    _ => None,
                }
            }
        }

        /// Spellings a stored index can still carry that no live arm emits, with the code each
        /// one already had. Not an escape hatch: adding a row here is a claim that an older
        /// index can hold the name, and each row carries the reason it can.
        pub(super) const RETIRED_MODEL_REPORT_CODES: &[(&str, u8)] =
            &[$(($retired_name, $retired_code),)+];

        /// EVERY SPELLING A STORED BLOCK ENTRY CAN CARRY, live and retired, in ONE BYTE.
        ///
        /// `ModelKind` is the LIVE walk's kind: `emit` hands one out, so it deliberately has no
        /// variant for a spelling no arm emits, and that is what makes the walk's set closed.
        /// A BLOCK ENTRY asks a different question. It is read back off a store this engine may
        /// not have written, and the two retired spellings are precisely the names such a store
        /// can still hold -- so an entry typed as `ModelKind` would be unable to represent a
        /// store that loads today. This enum is the entry's type: the SAME declaration, both
        /// halves, and a live kind converts into it infallibly.
        ///
        /// ONE BYTE, floored below, which is the whole point -- the entry used to spend sixteen
        /// on a fat pointer to a string drawn from this seventeen-element set.
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
        pub(super) enum StoredModelKind {
            $($variant,)+
            $($retired_variant,)+
        }

        impl StoredModelKind {
            /// Every spelling that exists, live then retired, in declaration order.
            pub(super) const ALL: &'static [StoredModelKind] =
                &[$(StoredModelKind::$variant,)+ $(StoredModelKind::$retired_variant,)+];

            /// The stored spelling. This IS what the index writes and reads back.
            pub(super) const fn as_str(self) -> &'static str {
                match self {
                    $(StoredModelKind::$variant => $name,)+
                    $(StoredModelKind::$retired_variant => $retired_name,)+
                }
            }

            /// The byte the packed reporting path writes for this spelling.
            pub(super) const fn report_code(self) -> u8 {
                match self {
                    $(StoredModelKind::$variant => $code,)+
                    $(StoredModelKind::$retired_variant => $retired_code,)+
                }
            }

            /// The spelling a stored `model_id` names, or `None` for one NEITHER half declares.
            /// Every caller turns that `None` into a refusal that names the spelling.
            pub(super) fn from_stored_name(model_id: &str) -> Option<Self> {
                match model_id {
                    $($name => Some(StoredModelKind::$variant),)+
                    $($retired_name => Some(StoredModelKind::$retired_variant),)+
                    _ => None,
                }
            }

            /// THE DENSE CODE THE PACKED ENTRY HOLDS, which is a POSITION and not `report_code`.
            ///
            /// `report_code` is unique and non-zero but NOT dense -- it is a reporting byte and
            /// nothing bounds it below 32. The flag word on a block entry has five bits for this,
            /// so the code has to be an index into [`StoredModelKind::ALL`], which is dense by
            /// construction and derived from the declaration rather than listed beside it.
            ///
            /// `the_packed_model_code_round_trips_every_spelling` drives both directions over
            /// `ALL`, and a `const` below floors the width, so adding an eighteenth spelling is
            /// fine and a thirty-third fails the build naming the budget.
            pub(super) fn packed_code(self) -> u8 {
                Self::ALL
                    .iter()
                    .position(|candidate| *candidate == self)
                    .expect("every spelling is in ALL by construction") as u8
            }

            /// The spelling a packed code names, or `None` for a code no declaration covers.
            pub(super) fn from_packed_code(code: u8) -> Option<Self> {
                Self::ALL.get(usize::from(code)).copied()
            }
            /// Whether NO live arm emits this spelling. Derived as the complement of the live
            /// half rather than listed, so it cannot disagree with the declaration.
            pub(super) const fn is_retired(self) -> bool {
                match self {
                    $(StoredModelKind::$variant => false,)+
                    $(StoredModelKind::$retired_variant => true,)+
                }
            }
        }

        /// A live kind IS a stored spelling. Infallible, and exhaustive over `ModelKind`, so a
        /// variant added to the walk cannot fail to have an entry spelling.
        impl From<ModelKind> for StoredModelKind {
            fn from(kind: ModelKind) -> Self {
                match kind {
                    $(ModelKind::$variant => StoredModelKind::$variant,)+
                }
            }
        }

        /// FLOORS ON THE DERIVATION. The point of deriving the registry is that it cannot go
        /// stale beside the walk; the point of these is that it cannot go EMPTY either. A
        /// declaration that lost rows would otherwise compile, and a registry of one kind maps
        /// every other kind onto the panic below rather than onto a code.
        const _: () = assert!(ModelKind::ALL.len() >= 15);
        const _: () = assert!(RETIRED_MODEL_REPORT_CODES.len() >= 2);
        /// The entry's spelling is BOTH halves, so its count is floored against the live half
        /// rather than on its own: a retired row lost would otherwise still satisfy a bare
        /// `>= 17`, and a store that carries the name would stop loading.
        const _: () = assert!(StoredModelKind::ALL.len() == ModelKind::ALL.len() + RETIRED_MODEL_REPORT_CODES.len());
        const _: () = assert!(StoredModelKind::ALL.len() >= 17);
        /// AND THE CEILING THE PACKED CODE NEEDS, which is a different claim from the floor
        /// above: the floor says the registry did not lose rows, this says a code still fits
        /// the five bits the block entry's flag word sets aside for it. Adding a spelling is
        /// free until the thirty-third, and then this fails naming the budget rather than a
        /// width silently refusing to move.
        const _: () = assert!(StoredModelKind::ALL.len() <= 32);
        /// ONE BYTE. The reason the entry can hold it where it held a fat pointer.
        const _: () = assert!(std::mem::size_of::<StoredModelKind>() == 1);

        /// NO CODE IS 0, AND NO TWO CODES COLLIDE -- live and retired counted together, because
        /// the reporting path reads one byte and does not know which list answered. A duplicate
        /// would put two kinds back behind one value, which is the defect this registry exists
        /// to remove; a 0 would collide with "this bucket names no block".
        const _: () = {
            let codes: &[u8] = &[$($code,)+ $($retired_code,)+];
            let mut left = 0;
            while left < codes.len() {
                assert!(codes[left] != 0);
                let mut right = left + 1;
                while right < codes.len() {
                    assert!(codes[left] != codes[right]);
                    right += 1;
                }
                left += 1;
            }
        };
    };
}

model_kind_registry! {
    live {
        String = "string" @ 1,
        Hash = "hash" @ 2,
        Set = "set" @ 3,
        Feature = "feature" @ 4,
        ControlState = "control_state" @ 7,
        ContextNode = "context_node" @ 8,
        ContextEvent = "context_event" @ 9,
        ContextIndex = "context_index" @ 10,
        ContextAudit = "context_audit" @ 11,
        ContextEntity = "context_entity" @ 13,
        ContextChild = "context_child" @ 14,
        ContextSummary = "context_summary" @ 16,
        ContextCompression = "context_compression" @ 17,
        // THE TWO THE PACKED REPORT COULD NOT NAME. 6 and 12 are the two codes the old table
        // skipped, so every code any engine has ever written keeps the meaning it had and these
        // two stop sharing a byte with "unknown".
        Zset = "zset" @ 6,
        List = "list" @ 12,
    }
    retired {
        // Sequence is Feature with a typed row codec over identical timestamped-KV storage; the
        // fold moved its data into `features` and no live structure spells the kind any more. No
        // arm emits it; a stored byte written before the fold still names it, which is why the
        // code keeps its meaning here.
        Sequence = "sequence" @ 5,
        // The rows `context_embedding` addressed have no readers left, and
        // `restore_model_maps_from_bucket_index` drops the entries on purpose. An index written
        // before that retirement still carries them, and a report over one still has to name
        // the kind rather than calling it unknown.
        ContextEmbedding = "context_embedding" @ 15,
    }
}

/// The one-byte spelling for a kind THIS ENGINE spells itself, refusing loudly if the registry
/// does not declare it.
///
/// Every caller passes a `&'static str` literal from a command arm or a walk, so a refusal here
/// is a kind the engine writes and the registry has never heard of -- the same disagreement
/// [`model_report_code`] refuses, caught at the write rather than at the report. Returning some
/// default variant instead would file the block under a kind it does not have.
pub(super) fn stored_model_kind(kind: &str) -> StoredModelKind {
    StoredModelKind::from_stored_name(kind).unwrap_or_else(|| {
        panic!(
            "no stored model kind for model id {kind:?}. This spelling is written by this engine \
             and the registry does not declare it, so the block would be filed under a kind it \
             does not have. Declare it in `model_kind_registry`: under `live` if an arm of \
             `visit_model_live_blocks` emits it, under `retired` -- with the reason an older \
             index can carry it -- if not."
        )
    })
}

/// Reads as the stored spelling, so a message that used to interpolate the `Arc<str>` still
/// says the same word.
impl std::fmt::Display for StoredModelKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// THE WIRE DOES NOT MOVE. A block entry's model spelling is written as the STRING it has always
/// been written as, and read back as one; only the in-memory width changes, from a sixteen-byte
/// fat pointer to one byte.
///
/// That is deliberate and it is the cheap half of the change. #1969 found the index log packs
/// POSITIONALLY -- a plain `rmp_serde::Serializer`, no field names -- so every field after a
/// changed one shifts, and a store written by an older engine would mis-parse. Keeping the
/// spelling on the wire means there is no migration to get wrong, no decoy field to pay for, and
/// `core_index_loads_legacy_bucket_page_field_names` keeps asserting what it always asserted.
impl serde::Serialize for StoredModelKind {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

/// AND AN UNKNOWN SPELLING FAILS LOUDLY, NAMING IT.
///
/// This is the one direction that must not be quiet. A block entry names the object a block belongs
/// to; a spelling silently mapped onto some default variant would file the block under a kind it
/// does not have, and a block filed under the wrong kind is still on its slab and nothing looks
/// for it. That is silent corruption, not a failing test.
///
/// It refuses the same way [`model_report_code`] refuses, for the same reason and with the same
/// instruction: a spelling neither half of `model_kind_registry` declares is the engine and the
/// store disagreeing about which kinds exist, and the fix is a declared row, not a fallback.
impl<'de> serde::Deserialize<'de> for StoredModelKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let spelling = <std::borrow::Cow<'de, str> as serde::Deserialize>::deserialize(deserializer)?;
        match StoredModelKind::from_stored_name(&spelling) {
            Some(kind) => Ok(kind),
            // AN `Err` AND NOT A PANIC, which the doc comment above already claimed and
            // the code did not do. The distinction is the whole difference between a store
            // that falls back to replaying its operation log and a store that cannot be
            // opened at all. Every caller of this decode is a load path, and `load_index`
            // turns an `Err` into exactly that fallback. It is the trade
            // `ObjectRecord::try_from` states in as many words -- REFUSES, AS AN `Err` AND
            // NEVER AS A PANIC, because a panic there makes a store UNOPENABLE. The message
            // below is unchanged, instruction included.
            //
            // REACHABLE FROM A STORED INDEX, AND MORE SO NOW. The doc above says a spelling
            // arrives either from a live walk arm or from a stored index, so this was
            // already reachable from bytes this engine did not write. Making this enum the
            // durable outer key of the consolidated object map widens that, which is why it
            // is corrected here rather than left for the path that trips it.
            None => Err(serde::de::Error::custom(format!(
                "no stored model kind for model id {spelling:?}. A page entry's model spelling \
                 comes either from a live-block walk arm or from a stored index this engine \
                 opened, so a name that cannot be placed is the engine and the store disagreeing \
                 about which kinds exist -- and mapping it onto a kind it does not have would \
                 file the block under the wrong object. Declare it in `model_kind_registry`: \
                 under `live` if an arm of `visit_model_live_blocks` emits it, under `retired` -- \
                 with the reason an older index can carry it -- if not."
            ))),
        }
    }
}

/// The byte the packed reporting path writes for a stored `model_id`.
///
/// ONE LOOKUP OVER BOTH HALVES, then a refusal that NAMES the id. The refusal is the behaviour
/// change #1970 made: this used to be a `_ => 0` arm, and 0 is the same byte the packed node writes
/// for a bucket that holds no block at all, so an unrecognised kind was reported as an absence. A
/// caller cannot handle what it cannot see.
///
/// IT USED TO BE TWO LOOKUPS -- `ModelKind::from_stored_name` and then a linear scan of
/// `RETIRED_MODEL_REPORT_CODES` -- because the live set and the retired set were two different
/// shapes. `StoredModelKind` is both halves of the declaration in one closed enum, so this is now a
/// single match over seventeen spellings and the retired half is no longer a scan.
///
/// A MUTATION RUN IS WHY THIS CHANGED. Mutating `StoredModelKind::report_code` so every spelling
/// packed as the same byte killed nothing, because at the time this function read
/// `ModelKind::report_code` and the new accessor had no production caller at all -- a second
/// derivation of the report byte that nothing reached. Routing the report through it makes the
/// accessor reachable, and `a_zset_and_a_list_block_pack_as_their_own_kind_and_not_as_the_empty_code`
/// then kills that mutant: it derives its expectation from `ModelKind::report_code`, which is a
/// genuinely independent derivation rather than the same function compared against itself.
pub(super) fn model_report_code(model_id: &str) -> u8 {
    if let Some(kind) = StoredModelKind::from_stored_name(model_id) {
        return kind.report_code();
    }
    panic!(
        "no packed report code for model id {model_id:?}. Every model id reaching here comes \
         either from a live-block walk arm or from a stored index this engine opened, so a name \
         that cannot be placed is the engine and the store disagreeing about which kinds exist. \
         Declare it in `model_kind_registry`: under `live` if an arm of `visit_model_live_blocks` \
         emits it, under `retired` -- with the reason an older index can carry it -- if not."
    );
}

/// Offer every live model-map block in the shard to `accept`, and hand the accepted ones to
/// `emit`.
///
/// ONE arm list, for every caller that asks the model maps what blocks are live.
/// `collect_model_live_block_entries` is this walk with `accept` always true; the release and
/// reload paths pass a routing-bucket filter. Sharing the arms matters more than it looks: a kind
/// present in one hand-written arm list and missing from another would make the release's "what a
/// reload would rebuild" derivation disagree with what the reload actually rebuilds, and it would
/// disagree in the direction that silently ALLOWS a release rather than refusing one.
///
/// `accept` is given the OBJECT KEY AND THE ADDRESS, and the key is what a routing-bucket filter
/// needs now that a block's bucket is `block_routing_bucket(object_key, ..)` rather than a field on
/// the address. Everything owned is still built after it: several arms compose their element name with
/// `format!` or `member_element_name`, and a `LiveBlockEntry` costs four allocations -- an owned key and an
/// owned kind, each built as a `String` and then copied into an `Arc<str>`. None of that runs for a
/// block the caller is not going to keep.
///
/// ONE ARM PAYS FOR THE KEY EARLIER THAN IT DID. `context_entities` emits a COMPOSED key
/// (`{collection_key}:{entity_hash}`), and that string is what the block is filed under -- so a
/// bucket filter has to see it. The `format!` therefore moves ahead of `accept` on that arm only,
/// which means a bucket-scoped walk now builds one `String` for an entity it goes on to reject.
/// Every other arm's key is borrowed from the map and costs nothing.
///
/// The timestamped-series kinds dedup and sort their addresses, and that helper allocates, so the
/// series is first asked -- without allocating -- whether ANY of its addresses is accepted. The
/// addresses emitted, and their order within a series, are unchanged.
/// Walk every live model-map block, and CHARGE what the walk emits.
///
/// The charge is here, not at the call sites, and `tally` has no uncounted variant -- so a new
/// way of walking the model maps cannot compile without saying which counter it belongs to.
/// That is the whole point: [`LIVE_BLOCK_SCAN_ENTRIES`] was charged by one wrapper while seven
/// production call sites reached the same walks around it, and nothing failed.
#[track_caller]
pub(super) fn visit_model_live_blocks(
    shard: &ShardState,
    tally: ModelWalkTally,
    accept: impl Fn(&str, &ElementEntry) -> bool,
    emit: impl FnMut(ModelKind, KeyRef<'_>, Option<&str>, &ElementEntry),
) {
    visit_model_live_blocks_inner::<true, true>(shard, tally, None, accept, emit);
}

/// [`visit_model_live_blocks`] over the named objects only: each arm looks its kind's objects up by
/// key instead of iterating its whole map. The arm list, the dedup and the `accept` filter are the
/// same ones, so this emits exactly what the whole walk emits for those objects.
#[track_caller]
pub(super) fn visit_model_live_blocks_of(
    shard: &ShardState,
    objects: &[crate::engine::state::ReleasedObject],
    tally: ModelWalkTally,
    accept: impl Fn(&str, &ElementEntry) -> bool,
    emit: impl FnMut(ModelKind, KeyRef<'_>, Option<&str>, &ElementEntry),
) {
    visit_model_live_blocks_inner::<true, true>(shard, tally, Some(objects), accept, emit);
}

/// Either a whole map's rows or the named objects' rows, as one iterator type.
enum ScopedRows<A, B> {
    All(A),
    Named(B),
}

impl<T, A: Iterator<Item = T>, B: Iterator<Item = T>> Iterator for ScopedRows<A, B> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        match self {
            Self::All(rows) => rows.next(),
            Self::Named(rows) => rows.next(),
        }
    }
}

/// The rows one arm visits: all of `all`, or, when the walk is scoped, the rows `get` finds for
/// the scope's objects of `kind`.
fn scoped_rows<'m, V: 'm>(
    only: Option<&'m [crate::engine::state::ReleasedObject]>,
    kind: ModelKind,
    all: impl Iterator<Item = (&'m ModelKey, &'m V)> + 'm,
    get: impl Fn(&str) -> Option<(&'m ModelKey, &'m V)> + 'm,
) -> impl Iterator<Item = (&'m ModelKey, &'m V)> + 'm {
    match only {
        None => ScopedRows::All(all),
        Some(objects) => ScopedRows::Named(
            objects
                .iter()
                .filter(move |(stored, _)| stored.as_str() == kind.as_str())
                .filter_map(move |(_, key)| get(key)),
        ),
    }
}

/// [`scoped_rows`] over one keyed table.
fn table_rows<'m, V: 'm>(
    only: Option<&'m [crate::engine::state::ReleasedObject]>,
    table: &'m BTreeMap<ModelKey, V>,
    kind: ModelKind,
) -> impl Iterator<Item = (&'m ModelKey, &'m V)> + 'm {
    scoped_rows(only, kind, table.iter(), move |key| table.get_key_value(key))
}

#[cfg(test)]
thread_local! {
    /// How many model-map addresses the last walk on this thread offered to `accept`.
    pub(super) static LAST_MODEL_WALK_VISITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// TEST PLANT: a released bucket reloads by walking the whole shard, as it did before it kept
    /// the list of its objects.
    pub(super) static RELOAD_WALKS_THE_SHARD_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Retention needs only the first container page outside the excluded slab.
/// Canonical entry producers must keep using `visit_model_live_blocks` and its address dedup.
#[track_caller]
pub(super) fn visit_model_retention_blocks(
    shard: &ShardState,
    excluded_slab: u64,
    mut emit: impl FnMut(ModelKind, KeyRef<'_>, &ElementEntry),
) {
    visit_model_live_blocks_inner::<false, true>(
        shard,
        ModelWalkTally::WholeShardEntries,
        None,
        |_, address| address.block_slab_id() != excluded_slab,
        |kind, key, _, address| emit(kind, key, address),
    );
}

pub(super) fn visit_wal_model_live_blocks(
    shard: &ShardState,
    mut emit: impl FnMut(ModelKind, KeyRef<'_>, &ElementEntry),
) {
    let visited = shard.strings().visit_wal_string_slots(|key, address| {
        emit(ModelKind::String, KeyRef::Shared(key), address);
    });
    MODEL_MAP_ADDRESSES_VISITED.fetch_add(visited, std::sync::atomic::Ordering::Relaxed);
    visit_model_live_blocks_inner::<true, false>(
        shard,
        ModelWalkTally::WholeShardEntries,
        None,
        |_, address| crate::wal_record::is_wal_resident(address.block_slab_id()),
        |kind, key, _, address| emit(kind, key, address),
    );
}

pub(super) fn model_rows_have_wal_address(shard: &ShardState) -> bool {
    if shard.strings().has_wal_address() {
        return true;
    }
    let mut found = false;
    visit_model_live_blocks_inner::<false, false>(
        shard,
        ModelWalkTally::WholeShardEntries,
        None,
        |_, address| crate::wal_record::is_wal_resident(address.block_slab_id()),
        |_, _, _, _| found = true,
    );
    found
}

#[track_caller]
fn visit_model_live_blocks_inner<const DEDUP_BLOCKS: bool, const INCLUDE_STRINGS: bool>(
    shard: &ShardState,
    tally: ModelWalkTally,
    only: Option<&[crate::engine::state::ReleasedObject]>,
    accept: impl Fn(&str, &ElementEntry) -> bool,
    mut emit: impl FnMut(ModelKind, KeyRef<'_>, Option<&str>, &ElementEntry),
) {
    #[cfg(test)]
    let _walk_timer = WalkTimer::start();
    // THE ARM LIST. Nested so that `visit_model_live_blocks` is the only thing in the tree that
    // can reach it, and so the count wraps all fifteen arms at once instead of being repeated
    // in each -- an arm added below is charged without being told to be.
    //
    // The kind is a `ModelKind`, not a string literal: see `model_kind_registry` above for why
    // an arm that could name its own kind is an arm the reporting registry can fall behind.
    /// ONE ENTRY PER DISTINCT BLOCK, CARRYING NO ELEMENT NAME -- the whole of the collapse, written
    /// once for every kind that takes it.
    ///
    /// # THE DEDUP IS LOAD-BEARING FOR CORRECTNESS, NOT ONLY FOR THE COUNT
    ///
    /// The entries emitted here carry no element name, and `state::block_index_handle` -- the key
    /// `block_index` is still keyed by -- HASHES the element name along with the object key and five
    /// address terms. Two entries of one object that agreed on every one of those AND carried
    /// `None` would hash to one handle, and the second `insert` would displace the first: a handle
    /// collision does not fail, it returns a DIFFERENT block. That is the recorded 39-of-40 element
    /// loss, and it is why this is not merely a count fix.
    ///
    /// What makes it unreachable is exactly this set: at most one entry per distinct
    /// `(slab, offset, length)` means no two emitted entries share an address, so no two can share
    /// a handle. Deduping on that NARROW triple while the handle hashes the WIDER tuple (`block_id`
    /// and `generation` as well) is conservative in the safe direction -- two entries that survive
    /// a narrow dedup necessarily differ in the wide one too, so this set can only ever emit FEWER
    /// entries than the handle is able to tell apart, never more. There is a matching note at
    /// `block_index_handle` saying it still hashes a field this path files as `None`.
    ///
    /// # WHY IT IS ONE FUNCTION AND NOT ONE BLOCK PER ARM
    ///
    /// Three copies of a dedup is how two of them come to agree and the third does not, and the
    /// third would not fail loudly: it would lose elements only for objects whose elements share a
    /// page, which is the case this whole series is about. The set arm spelled this inline until
    /// now and calls this instead, so there is exactly ONE dedup in the projection and a kind
    /// added later cannot be given a subtly different one.
    /// AND THIS HELPER LENDS TOO. Its key was `&str`, so the four kinds that reach their blocks
    /// through it -- hash, zset, list, set -- handed over characters even though every one of them
    /// iterates a `ModelKey`-keyed map and had a handle in hand.
    ///
    /// It was the third of the three arms that could not lend, and the only one of those three
    /// whose callers ALL have a handle: the composed key does not exist to be borrowed and the
    /// generic arm cannot produce one, but these four simply were never asked. Deferring this as
    /// "every caller would need a handle, and two provably do not" was true of the walk's arms in
    /// general and NOT of this helper's callers -- checking beat the inference.
    fn emit_one_entry_a_block<'addr, const DEDUP_BLOCKS: bool>(
        kind: ModelKind,
        key: &ModelKey,
        addresses: impl Iterator<Item = &'addr ElementEntry>,
        accept: &impl Fn(&str, &ElementEntry) -> bool,
        emit: &mut impl FnMut(ModelKind, KeyRef<'_>, Option<&str>, &ElementEntry),
    ) {
        if !DEDUP_BLOCKS {
            for address in addresses {
                if accept(key, address) {
                    emit(kind, KeyRef::Shared(key), None, address);
                    break;
                }
            }
            return;
        }
        // THE SET WAITS FOR A SECOND BLOCK, because most keys never have one.
        //
        // Measured per arm: this helper's dedup cost the hashes arm 1.01 allocations per entry,
        // against 0.01 for the strings arm which has nothing nested
        // (`which_arm_the_last_allocation_per_entry_belongs_to`). A `BTreeSet` does not allocate
        // when it is created -- the first `insert` does -- so a key with ONE block was paying a
        // node for a dedup that cannot matter: there is nothing to be a duplicate of.
        //
        // So the first block is held inline and the set is built only when a SECOND distinct block
        // turns up. A one-block key allocates nothing; a multi-block key pays what it paid before,
        // plus one comparison against the first block.
        //
        // The dedup key stays the block triple, NOT the whole `ElementEntry`: two entries can name
        // one block and differ in their element, which is the whole reason this helper exists.
        let mut first_block: Option<(u64, u64, u64)> = None;
        let mut emitted_blocks: Option<std::collections::BTreeSet<(u64, u64, u64)>> = None;
        for address in addresses {
            // ACCEPT FIRST, AND THE ORDER IS LOAD-BEARING. The original read
            // `accept(..) && emitted_blocks.insert(..)`, which short-circuits: a REJECTED address
            // never marked its block as seen. Computing the dedup first would mark it, and then a
            // later accepted address naming that block would be dropped -- a faster walk that
            // loses entries. So the gate stays ahead of the state.
            if !accept(key, address) {
                continue;
            }
            let block = (
                address.block_slab_id(),
                address.offset(),
                address.length(),
            );
            let is_new = match (&first_block, &mut emitted_blocks) {
                // Second and later blocks, once the set exists.
                (_, Some(seen)) => seen.insert(block),
                // A repeat of the only block seen so far: nothing to allocate.
                (Some(held), None) if *held == block => false,
                // The second DISTINCT block: the set is worth building now, and it starts holding
                // both so the dedup is complete from here on.
                (Some(held), None) => {
                    let mut seen = std::collections::BTreeSet::new();
                    seen.insert(*held);
                    let fresh = seen.insert(block);
                    emitted_blocks = Some(seen);
                    fresh
                }
                // The first block of this key.
                (None, None) => {
                    first_block = Some(block);
                    true
                }
            };
            if is_new {
                // THIS NOTE WAS STALE AND CONTRADICTED THE LINE UNDER IT, and it was mine.
                //
                // It read: "`emit_one_entry_a_block` takes its key as `&str`, so this shared helper
                // has no handle to lend either [..] changing ITS parameter is a separate question
                // from the walk's: every caller of it would have to have a handle, and the composed
                // and generic arms do not."
                //
                // Written while the parameter WAS `&str`, and left behind when it became
                // `&ModelKey` one change later -- so it sat directly above a `KeyRef::Shared`
                // saying no handle was available. The deferral it recorded was also wrong on its
                // own terms: it generalised from the walk's arms to this helper's callers, and all
                // four of those (hash, zset, list, set) iterate a `ModelKey`-keyed map. Checking
                // beat the inference; the signature changed with zero call-site edits.
                emit(kind, KeyRef::Shared(key), None, address);
            }
        }
    }

    fn arms<const DEDUP_BLOCKS: bool, const INCLUDE_STRINGS: bool>(
        shard: &ShardState,
        only: Option<&[crate::engine::state::ReleasedObject]>,
        accept: impl Fn(&str, &ElementEntry) -> bool,
        mut emit: impl FnMut(ModelKind, KeyRef<'_>, Option<&str>, &ElementEntry),
    ) {
        // EVERY ARM READS ITS ROWS THROUGH `scoped_rows`: the whole map, or, for a walk scoped to
        // named objects, those objects' rows looked up by key. The arm bodies are the same either
        // way, so a scoped walk cannot come to disagree with the whole walk about what a row emits.
        if INCLUDE_STRINGS {
            let strings = shard.strings();
            for (key, slot) in scoped_rows(only, ModelKind::String, strings.iter(), |key| strings.get_key_value(key)) {
                let address = slot.address();
                if accept(key, &address) {
                    emit(ModelKind::String, KeyRef::Shared(key), None, &address);
                }
            }
        }
        // WHICH KINDS FILE A BLOCK-NAMED ENTRY, ASKED ONCE FOR THE WHOLE WALK.
        //
        // `index_entry_names_a_block` is the single authority and every filing predicate in the
        // engine reads it, so the projection cannot come to disagree with
        // `upsert_bucket_index_block_inner` or `fold_delta_block_items` about what an entry is
        // filed under. That is four env reads per SHARD walk rather than one; asking per kind is
        // what keeps the kind list in ONE place instead of restating it here as well.
        //
        // HASH AND ZSET ARE ASKED TOO, AND TODAY THEY BOTH ANSWER FALSE. They are spelled as
        // questions rather than left out so that widening the predicate is the only edit their
        // collapse needs in this function -- see `index_entry_names_a_block` for the measured
        // reason each is held out, neither of which is about this walk.
        let hash_names_a_block = index_entry_names_a_block(ModelKind::Hash.as_str());
        let zset_names_a_block = index_entry_names_a_block(ModelKind::Zset.as_str());
        let list_names_a_block = index_entry_names_a_block(ModelKind::List.as_str());
        let hashes = &shard.bucket_index.hashes;
        for (key, fields) in scoped_rows(only, ModelKind::Hash, hashes.into_iter(), |key| hashes.get_key_value(key)) {
            if hash_names_a_block {
                emit_one_entry_a_block::<DEDUP_BLOCKS>(ModelKind::Hash, key, fields.values(), &accept, &mut emit);
            } else {
                for (field, address) in fields.iter() {
                    if accept(key, address) {
                        emit(
                            ModelKind::Hash,
                            KeyRef::Shared(key),
                            Some(&field[..]),
                            address,
                        );
                    }
                }
            }
        }
        let zsets = &shard.bucket_index.zsets;
        for (key, members) in scoped_rows(only, ModelKind::Zset, zsets.into_iter(), |key| zsets.get_key_value(key)) {
            if zset_names_a_block {
                // THIS IS THE BRANCH THAT RUNS, and the note here used to say the opposite.
                //
                // It read: "UNREACHED TODAY: `index_entry_names_a_block` answers false for zset,
                // because a zset element name carries the SCORE and dropping it deletes data. Kept so
                // the arm exists the moment the score moves off the element name."
                //
                // The score DID move off the element name -- see the note in the `else` arm below and
                // `zset_element_name` -- and `index_entry_names_a_block` was updated to answer true for
                // zset along with the other three container kinds. The comment was not. So it named
                // the live branch unreachable and, by implication, the dead one live.
                //
                // Which way round this sits is not cosmetic: every container kind now converges on
                // the BLOCK, so no live arm of this walk emits an element name at all, and the
                // `Some(element_name)` branches below are unreachable today. A reader costing out the
                // element name's allocations would be pricing code that never executes -- which is
                // exactly the mistake this note caused.
                //
                // AND THE CLAIM IS ENFORCED, not just asserted here:
                // `the_shared_predicate_names_every_container_kind_and_nothing_else` pins all four
                // container kinds as block-named in both directions, so if that ever changes the
                // `else` arms become live and this note stops being true -- with a failing test
                // rather than a silent inversion.
                //
                // That test's own doc records the predicate going through exactly this cleanup
                // once before: "the old name itself asserted the false claim, which is why it
                // could not stay". This comment is a survivor of that pass.
                emit_one_entry_a_block::<DEDUP_BLOCKS>(
                    ModelKind::Zset,
                    key,
                    members.values().map(|(_biased, address)| address),
                    &accept,
                    &mut emit,
                );
            } else {
                for (member, (_biased, address)) in members.iter() {
                    if accept(key, address) {
                        // THE SCORE NO LONGER RIDES THIS STRING -- see `zset_element_name`, the
                        // write path's own renderer, which this mirrors rather than calls (this
                        // walk is over `(member, (biased, address))` pairs already in hand, not a
                        // single member at a time). `_biased` stays bound and unused rather than
                        // dropped from the pattern, so a future reader finds the score sitting
                        // right beside the render that no longer spells it.
                        let element_name =
                            crate::engine::execute_on_shard::zset_element_name(member);
                        emit(ModelKind::Zset, KeyRef::Shared(key), Some(element_name.as_str()), address);
                    }
                }
            }
        }
        let lists = &shard.bucket_index.lists;
        for (key, elements) in scoped_rows(only, ModelKind::List, lists.into_iter(), |key| lists.get_key_value(key)) {
            if list_names_a_block {
                // AND THE GATED ARM DROPS A `format!` PER ELEMENT. The ungated arm below renders
                // a biased sequence word to sixteen hex digits, once per element on every walk,
                // for a name the collapsed entry does not carry -- so the allocation goes with it
                // rather than being built and then discarded.
                emit_one_entry_a_block::<DEDUP_BLOCKS>(ModelKind::List, key, elements.values(), &accept, &mut emit);
            } else {
                for (seq, address) in elements.iter() {
                    if accept(key, address) {
                        let element_name = format!("{:016x}", (*seq as u64).wrapping_sub(i64::MIN as u64));
                        emit(ModelKind::List, KeyRef::Shared(key), Some(element_name.as_str()), address);
                    }
                }
            }
        }
        // THE SET ARM, AND THE ONE PLACE THIS PROJECTION DECIDES WHAT NAMES A BLOCK.
        //
        // The index is a DERIVED PROJECTION of the model maps, and this is where the derivation
        // happens: whatever shape it emits is the shape the index takes, because
        // `rebuild_bucket_first_index` re-derives the whole thing from here -- twice inside one
        // compaction sweep. So changing how a container is FILED anywhere else is undone before the
        // sweep returns, and changing it HERE is the whole change.
        //
        // UNDER THE GATE THE BLOCK ID IS THE IDENTITY. A set's element name is
        // `set_element_name(member)`,
        // and it exists only because the entry is per-element: something has to tell two entries of
        // one object apart. One entry per BLOCK needs no such name -- the block already carries each
        // element's key in its payload, written there by `container_blocks` precisely so a block is
        // interpretable without the entry that names it -- so the entry is emitted with no
        // element name at all.
        //
        // WHY THE MEMBERS DO NOT GO MISSING, which is the question this shape raises and #2098
        // answered: the reconcile's live filter keys on `(slab, offset, length)` and carries NO
        // element name, so it asks whether an element's BLOCK is one the index names, not whether the
        // element is NAMED by an entry. One entry naming the folded block therefore keeps every
        // member of that block live. The model map is already the authority for existence; this
        // stops the index pretending to be the name-holder.
        //
        // BOTH ARMS WALK THE SAME ITERATION, over the same map with the same `accept`, so they
        // cannot come to disagree about WHICH blocks are live -- only about how many entries name
        // each one. And the ungated arm is left byte-identical, including its allocation
        // behaviour: this walk is deliberately careful not to build a `String` for a block the
        // caller will discard, so the gated arm's bookkeeping is created only when it is used.
        let set_names_a_block = index_entry_names_a_block(ModelKind::Set.as_str());
        let sets = &shard.bucket_index.sets;
        for (key, members) in scoped_rows(only, ModelKind::Set, sets.into_iter(), |key| sets.get_key_value(key)) {
            if set_names_a_block {
                // The dedup, and the note explaining why it is correctness and not bookkeeping,
                // both live on `emit_one_entry_a_block` now -- shared with the zset and list arms.
                emit_one_entry_a_block::<DEDUP_BLOCKS>(ModelKind::Set, key, members.values(), &accept, &mut emit);
            } else {
                for (member, address) in members.iter() {
                    if accept(key, address) {
                        let element_name =
                            crate::engine::execute_on_shard::set_element_name(member);
                        emit(ModelKind::Set, KeyRef::Shared(key), Some(element_name.as_str()), address);
                    }
                }
            }
        }
        visit_timestamped_series(table_rows(only,shard.features(), ModelKind::Feature), ModelKind::Feature, &accept, &mut emit);
        for (key, record) in table_rows(only, shard.control_state_blocks(), ModelKind::ControlState) {
            let address = record.address();
            if accept(key, &address) {
                emit(ModelKind::ControlState, KeyRef::Shared(key), None, &address);
            }
        }
        let nodes = shard.context_nodes();
        for (key, address) in scoped_rows(only, ModelKind::ContextNode, nodes.iter(), |key| nodes.get_key_value(key)) {
            if accept(key, address) {
                emit(ModelKind::ContextNode, KeyRef::Shared(key), None, address);
            }
        }
        visit_timestamped_series(
            table_rows(only,shard.context_events(), ModelKind::ContextEvent),
            ModelKind::ContextEvent,
            &accept,
            &mut emit,
        );
        visit_timestamped_series(
            table_rows(only,shard.context_indexes(), ModelKind::ContextIndex),
            ModelKind::ContextIndex,
            &accept,
            &mut emit,
        );
        visit_timestamped_series(
            table_rows(only,shard.context_audits(), ModelKind::ContextAudit),
            ModelKind::ContextAudit,
            &accept,
            &mut emit,
        );
        // Entities live grouped by node in memory but persist one entry per entity, under the same
        // `ctx:entity:{tenant}:{node}:{entity_hash}` key as before the fold -- the collection key
        // plus the BTree key reproduce it exactly. Keeping the on-disk key per entity is what makes
        // this change format-compatible in both directions.
        // ONE BUFFER FOR THE WHOLE ARM, NOT ONE STRING PER ENTITY.
        //
        // This arm costs more per entry than any other, and it was measured rather than assumed:
        // 3.01 allocations per entry against 1.00 for the arms that lend a handle
        // (`what_the_composed_entity_key_costs_the_walk`). The two extra are the `format!` that
        // builds the composed key and the `Arc` the consumer mints from it, because a composed key
        // exists nowhere to be borrowed.
        //
        // The `format!` is the half that needs no design change. Writing into a buffer hoisted out
        // of both loops stops allocating once it has grown to the longest key, where a fresh
        // `format!` allocated for every entity. The other half -- the minted `Arc` -- needs the
        // composed key to be interned, which is a footprint decision rather than a refactor and is
        // deliberately not taken here.
        let mut composed = String::new();
        // A SCOPED WALK NAMES AN ENTITY BY ITS COMPOSED KEY, so the collection is the part before
        // the last `:`. Each named collection is visited once; `accept` still filters its entities
        // to the bucket, exactly as the whole walk does.
        let entities = shard.context_entities();
        let named_collections: Option<BTreeSet<&str>> = only.map(|objects| {
            objects
                .iter()
                .filter(|(stored, _)| stored.as_str() == ModelKind::ContextEntity.as_str())
                .filter_map(|(_, key)| key.rsplit_once(':').map(|(collection, _)| collection))
                .collect()
        });
        let entity_rows = match &named_collections {
            None => ScopedRows::All(entities.iter()),
            Some(named) => ScopedRows::Named(named.iter().filter_map(|collection| entities.get_key_value(*collection))),
        };
        for (collection_key, series) in entity_rows {
            for (entity_hash, address) in series.points() {
                // COMPOSED BEFORE ACCEPT, and only on this arm. The block is filed under this
                // composed key, so it is the string a bucket filter has to hash; see the note on
                // this function for what that costs.
                composed.clear();
                {
                    use std::fmt::Write as _;
                    // Writing into a `String` cannot fail; the result is consumed so a later
                    // change to the format cannot silently start dropping the key.
                    let _ = write!(composed, "{collection_key}:{entity_hash}");
                }
                if accept(composed.as_str(), address) {
                    // COMPOSED, so there is no handle in existence to lend.
                    emit(ModelKind::ContextEntity, KeyRef::Borrowed(composed.as_str()), None, address);
                }
            }
        }
        visit_timestamped_series(
            table_rows(only,shard.context_children(), ModelKind::ContextChild),
            ModelKind::ContextChild,
            &accept,
            &mut emit,
        );
        visit_timestamped_series(
            table_rows(only,shard.context_summaries(), ModelKind::ContextSummary),
            ModelKind::ContextSummary,
            &accept,
            &mut emit,
        );
        visit_timestamped_series(
            table_rows(only,shard.context_compressions(), ModelKind::ContextCompression),
            ModelKind::ContextCompression,
            &accept,
            &mut emit,
        );
    }

    // WHAT THE WALK LOOKED AT, as opposed to what it kept. Canonical walks test every live
    // address; retention container walks stop after the first accepted address. The
    // three tallies below track what came out. Counted in a local cell and charged once, so the
    // walk pays one atomic rather than one per address.
    let visited = std::cell::Cell::new(0u64);
    let counting_accept = |object_key: &str, address: &ElementEntry| {
        visited.set(visited.get().saturating_add(1));
        accept(object_key, address)
    };
    let mut emitted = 0usize;
    arms::<DEDUP_BLOCKS, INCLUDE_STRINGS>(
        shard,
        only,
        counting_accept,
        |kind, object_key, element_name, address| {
            emitted += 1;
            emit(kind, object_key, element_name, address);
        },
    );
    MODEL_MAP_ADDRESSES_VISITED.fetch_add(visited.get(), std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    LAST_MODEL_WALK_VISITS.with(|last| last.set(visited.get()));
    #[cfg(test)]
    if matches!(&tally, ModelWalkTally::WholeShardEntries) {
        super::recovery_sweep_compact::compaction_view_rebuild_tests::note_enumeration(
            visited.get(), emitted as u64,
        );
    }
    match tally {
        ModelWalkTally::WholeShardEntries => note_live_block_scan(emitted),
        ModelWalkTally::BucketScopedEntries => {
            BUCKET_SCOPED_MODEL_ENTRIES
                .fetch_add(emitted as u64, std::sync::atomic::Ordering::Relaxed);
        }
        ModelWalkTally::PromotionCheckBlocks => {
            PROMOTE_MODEL_MAP_BLOCKS
                .fetch_add(emitted as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// One timestamped-series map's arm of [`visit_model_live_blocks`].
///
/// `unique_timestamped_kv_block_addresses` builds a set and a sorted `Vec` for the series, so it
/// is reached only once the series is known to hold at least one accepted address. Asking that
/// first costs a field read per point and no allocation, and the answer it gates on is exactly the
/// answer the caller would otherwise reach after allocating.
/// AND THIS ARM LENDS TOO, ONCE THE GENERIC STOPS BEING WIDER THAN ITS USE.
///
/// The key parameter was `K: Borrow<str>`, which is why this arm could not lend: a `Borrow` bound
/// yields `&str` and nothing more, so the handle was unreachable even where the caller held one.
///
/// Every one of the seven callers passes a `HashMap<ModelKey, _>` -- `features`, the event series
/// through `context_events()`, and the five context maps. The bound admitted key types nothing
/// actually uses, and that admission cost an allocation per entry on the whole-shard walk. Narrowed
/// to the one key type in use, the arm can hand over the handle it has.
///
/// This leaves exactly ONE arm that cannot lend, and it cannot for a reason no signature can fix:
/// `context_entities` COMPOSES its key from the collection key and the entity hash, so the key it
/// emits exists nowhere to be borrowed from.
fn visit_timestamped_series<'m, S>(
    rows: impl Iterator<Item = (&'m ModelKey, &'m S)>,
    kind: ModelKind,
    accept: &impl Fn(&str, &ElementEntry) -> bool,
    emit: &mut impl FnMut(ModelKind, KeyRef<'_>, Option<&str>, &ElementEntry),
) where
    S: super::timestamped_series::TimestampedSeries + 'm,
{
    for (handle, series) in rows {
        let key: &str = handle;
        if !series.addresses().any(|address| accept(key, address)) {
            continue;
        }
        for address in unique_timestamped_kv_block_addresses(series) {
            if accept(key, &address) {
                emit(kind, KeyRef::Shared(handle), None, &address);
            }
        }
    }
}

#[track_caller]
pub(super) fn collect_model_live_block_entries(shard: &ShardState) -> Vec<LiveBlockEntry> {
    collect_model_live_block_entries_with_retained::<false>(shard)
}

fn collect_model_live_block_entries_with_retained<const RETAINED: bool>(shard: &ShardState) -> Vec<LiveBlockEntry> {
    let mut entries = Vec::new();
    visit_model_live_blocks(
        shard,
        ModelWalkTally::WholeShardEntries,
        |_, _| true,
        |kind, object_key, element_name, address| {
            let mut entry = live_block_entry(
                // THE HANDLE, LENT RATHER THAN REBUILT. This was `object_key.to_string()`, which
                // the constructor then turned into an `Arc` -- two allocations of characters the
                // map already held.
                object_key.to_handle(),
                kind.as_str(),
                element_name.map(str::to_string),
                address.clone(),
            );
            if RETAINED { restore_retained_inline_page_state(shard, &mut entry); }
            entries.push(entry);
        },
    );
    entries
}

/// The live model-map blocks routing to ONE bucket.
///
/// What [`reload_released_bucket`] needs, and all it ever needed: it walked the whole shard into
/// owned entries and then dropped every one that did not route here. The walk is still the whole
/// shard -- see [`visit_model_live_blocks`] for why nothing can answer this from an index -- but
/// what it MATERIALIZES is this bucket's blocks.
pub(super) fn collect_model_live_block_entries_in_bucket(
    shard: &ShardState,
    routing_bucket: u32,
) -> Vec<LiveBlockEntry> {
    let mut entries = Vec::new();
    // THE SHARD'S OWN RANGE, so that "routes to this bucket" means the same thing here as it does
    // at the site that FILED the block. This used to read the bucket off the address; the address
    // does not carry one, and the range a store is loaded on is the range it was built on -- a
    // disagreeing stamp is refused before the decode, so this is the same number the writer
    // stamped rather than a second opinion about it.
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    visit_model_live_blocks(
        shard,
        ModelWalkTally::BucketScopedEntries,
        |object_key, _| {
            block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket)
                == routing_bucket
        },
        |kind, object_key, element_name, address| {
            let mut entry = live_block_entry_filed(
                // Lent, not rebuilt -- see `collect_model_live_block_entries`.
                object_key.to_handle(),
                kind.as_str(),
                element_name.map(str::to_string),
                address.clone(),
                routing_bucket,
            );
            restore_retained_inline_page_state(shard, &mut entry);
            entries.push(entry);
        },
    );
    entries
}

/// The live model-map blocks routing to ONE released bucket, from the rows of the objects the
/// release recorded for it. Same filter and same entries as
/// [`collect_model_live_block_entries_in_bucket`], at the cost of those objects.
pub(super) fn collect_model_live_block_entries_of(
    shard: &ShardState,
    routing_bucket: u32,
    objects: &[crate::engine::state::ReleasedObject],
) -> Vec<LiveBlockEntry> {
    let mut entries = Vec::new();
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    visit_model_live_blocks_of(
        shard,
        objects,
        ModelWalkTally::BucketScopedEntries,
        |object_key, _| {
            block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket)
                == routing_bucket
        },
        |kind, object_key, element_name, address| {
            let mut entry = live_block_entry_filed(
                object_key.to_handle(),
                kind.as_str(),
                element_name.map(str::to_string),
                address.clone(),
                routing_bucket,
            );
            restore_retained_inline_page_state(shard, &mut entry);
            entries.push(entry);
        },
    );
    entries
}

pub(super) fn restore_retained_inline_page_state(shard: &ShardState, entry: &mut LiveBlockEntry) {
    let kind = entry.kind.as_str();
    if !keeps_state_across_release(kind) { return; }
    let (start, end) = shard.routing_range();
    let bucket = entry.filed_bucket().unwrap_or_else(|| block_routing_bucket(&entry.object_key, start, end));
    if !shard.bucket_index.released_buckets.contains(&bucket) { return; }
    if kind == "string" {
        if let Some(slot) = shard.strings().get(entry.object_key.as_ref()) {
            (entry.dirty, entry.deleted) = slot.record.retained_page_state();
        }
        return;
    }
    // A CONTAINER BLOCK: its state, if it had any worth keeping, is in the bucket's kept list,
    // matched by kind, key and address. Not there means it was clean and live when released.
    let address = released_block_address(&entry.address);
    if let Some((_, _, _, dirty, deleted)) = shard.bucket_index.released_block_states.get(&bucket)
        .and_then(|kept| kept.iter().find(|(model_id, key, at, _, _)| {
            *model_id == kind && key.as_ref() == entry.object_key.as_ref() && *at == address
        }))
    {
        (entry.dirty, entry.deleted) = (*dirty, *deleted);
    }
}

pub(super) fn clear_retained_inline_page_dirty_state(shard: &mut ShardState, buckets: &[u32]) {
    let wanted = buckets.iter().copied()
        .filter(|bucket| shard.bucket_index.released_buckets.contains(bucket)).collect::<BTreeSet<_>>();
    if wanted.is_empty() { return; }
    let owners = shard.bucket_index.bucket_owners.get();
    let complete = owners.is_some_and(|owners| wanted.iter().all(|bucket| owners.owners_of(*bucket).is_some()));
    let keys = if complete {
        wanted.iter().flat_map(|bucket| owners.unwrap().owners_of(*bucket).unwrap().iter())
            .filter(|(kind, _)| kind.as_str() == "string")
            .map(|(_, key)| Arc::clone(key)).collect::<Vec<_>>()
    } else {
        let (start, end) = shard.routing_range();
        shard.strings().keys().filter(|key| wanted.contains(&block_routing_bucket(key, start, end)))
            .cloned().collect::<Vec<_>>()
    };
    for key in keys {
        if let Some(slot) = shard.string_row_mut(key.as_ref()) {
            let (_, deleted) = slot.record.retained_page_state();
            slot.record.retain_page_state(false, deleted);
        }
    }
    // The container blocks' kept state too: the dump captured them, so they reload clean. A kept
    // entry that is now neither dirty nor deleted carries nothing and goes.
    for bucket in &wanted {
        if let Some(kept) = shard.bucket_index.released_block_states.get_mut(bucket) {
            for state in kept.iter_mut() {
                state.3 = false;
            }
            kept.retain(|state| state.4);
            if kept.is_empty() {
                shard.bucket_index.released_block_states.remove(bucket);
            }
        }
    }
}

/// Whether each wanted bucket's resident blocks are exactly what a reload would rebuild.
///
/// The check `release_bucket_blocks` used to run once per batch under the write lock. It walks the
/// model maps, so it belongs to verification, not to the eviction hot path.
pub(super) fn verify_release_matches_model_maps(
    shard: &ShardState,
    buckets: &[u32],
) -> bool {
    let wanted: BTreeSet<u32> = buckets.iter().copied().collect();
    let wanted_list: Vec<u32> = wanted.iter().copied().collect();
    let keys = crate::engine::state::BlockKeysByPosition::from_homes_for_owned_buckets(
        &shard.bucket_index.objects,
        &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
        shard.bucket_index.bucket_owners.get(),
        &wanted_list,
    );
    BUCKET_RELEASE_MODEL_DERIVATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let derived = derive_released_block_identities(shard, &wanted);
    wanted.iter().all(|routing_bucket| {
        let Some(bucket) = shard.bucket_index.bucket_map.get(routing_bucket) else {
            return true;
        };
        let names = crate::engine::state::block_identities_in(bucket, &keys);
        let resident: BTreeSet<ReleasedBlockIdentity> = bucket
            .block_index
            .iter()
            .filter_map(|(handle, block)| {
                names.get(handle).map(|beside| {
                    released_block_identity(block.model_id().as_str(), beside, None, &block.address)
                })
            })
            .collect();
        derived.get(routing_bucket) == Some(&resident)
    })
}

/// What a reload would rebuild for each of the WANTED buckets, and nothing else.
///
/// The set [`release_bucket_blocks`] compares each candidate's resident blocks against. Two
/// directions are being asked at once, and only one of them is answerable per victim:
///
///   * resident is contained in derived -- every resident block is still live in the model maps at
///     the same address. A per-victim question: look each resident block up in its own map.
///   * derived is contained in resident -- no live model-map block routes to this bucket without
///     being resident in it. NOT a per-victim question. The maps are keyed by object key; the
///     routing bucket is a field of the address; `object_block_lookup` is derived from the very
///     block index being checked and so answers with it rather than about it. Finding a block that
///     routes here and is absent from the block index means looking at blocks the block index does
///     not name, and the only place they are is the maps.
///
/// So the walk stays. What goes is materializing the store to do it: `accept` runs on the address,
/// before any key, element name or entry is built, and only a wanted block is ever turned into an
/// identity.
fn derive_released_block_identities(
    shard: &ShardState,
    wanted: &BTreeSet<u32>,
) -> BTreeMap<u32, BTreeSet<ReleasedBlockIdentity>> {
    let mut derived: BTreeMap<u32, BTreeSet<ReleasedBlockIdentity>> = BTreeMap::new();
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    visit_model_live_blocks(
        shard,
        ModelWalkTally::BucketScopedEntries,
        |object_key, _| {
            wanted.contains(&block_routing_bucket(
                object_key,
                start_routing_bucket,
                end_routing_bucket,
            ))
        },
        |kind, object_key, element_name, address| {
            let routing_bucket = block_routing_bucket(
                object_key.as_str(),
                start_routing_bucket,
                end_routing_bucket,
            );
            derived
                .entry(routing_bucket)
                .or_default()
                .insert(released_block_identity_owned(
                    kind.as_str().to_string(),
                    // An OWNED identity by construction -- this one wants characters, and saying
                    // so is the point of the enum: an arm that keeps a String asks for one.
                    object_key.as_str().to_string(),
                    element_name.map(str::to_string),
                    address,
                ));
        },
    );
    derived
}

/// SIX TERMS, NOT SEVEN. The routing bucket left the address, and with it this key's copy of it.
///
/// It was never discriminating here: this key dedupes the addresses of ONE object key inside one
/// publish, and every address of one key routes to one bucket. A term equal across every element of
/// the set it partitions cannot split it.
pub(super) fn block_physical_identity_key(
    address: &ElementEntry,
) -> (u64, u64, u64, Option<u64>, Option<u64>) {
    (
        address.block_slab_id(),
        address.offset(),
        address.length(),
        address.block_id(),
        // The object id was a term here and is not one any more: an address does not carry one, and
        // this key dedupes the addresses of ONE object key inside one publish, so a term equal
        // across every member of the set it partitions could not split it either way.
        address.generation(),
    )
}

/// PROOF THAT A BLOCK HAS BEEN FILED IN THE BUCKET INDEX, which stages its WAL outcome.
///
/// The field is private to this module, so this value cannot be constructed anywhere else. A caller
/// that needs one has to call [`upsert_bucket_index_block_filed`], and a caller that deletes that
/// call no longer has the value -- which is how a recorded container makes "record, then mutate"
/// an ordering the COMPILER holds rather than one a function body is trusted to keep.
#[must_use = "a filed block whose witness is dropped recorded something nothing will apply"]
pub(super) struct BlockFiled(());

impl BlockFiled {
    /// The ONE other way to obtain this, for the one record that is a staged outcome and no bucket
    /// entry. Takes the other witness BY VALUE, so it is a conversion rather than a constructor --
    /// there is still no way to make one without having emitted something.
    pub(super) fn from_staged_outcome(_staged: super::block_in_wal::OutcomeStaged) -> Self {
        BlockFiled(())
    }
}

/// PROOF THAT AN OBJECT HAS BEEN MARKED DELETED in the bucket index. Same rule as above.
/// CLONE, DELIBERATELY, because ONE object deletion authorises a drop in EVERY recorded container.
/// `delete_record_exact` marks once and hands a clone to each kind; minting per kind would file a
/// second record of one deletion. Cloning attests the same single mark, not a second one.
#[must_use = "a recorded object deletion whose witness is dropped is a record with no mutation"]
#[derive(Clone)]
pub(super) struct ObjectDeletionFiled(());

/// Whether an index entry for this kind takes its identity from the BLOCK rather than the ELEMENT.
///
/// True for `set`, `list`, `hash` and `zset`. Those four file one entry per block, and the entry
/// holds an address and nothing else: `BlockIndex` has no field for an element name, so there is no
/// other position for an entry to be in. The element's name lives where the data lives -- the
/// resident map for the live element, the bucket's tombstone rows for a removed one -- and a rewrite
/// in place is superseded through the address the element's resident map held, which the filer is
/// handed as a `ReplacedBlock`.
///
/// False for `string`, `control_state` and `context_node`, which hold one block per object and
/// converge on the object key: a string rewritten three times leaves one live entry over one block
/// because of it, and a predicate keyed on the block address alone would leave entries over dead
/// blocks.
///
/// WRITTEN ONCE AND READ BY EVERY SITE THAT NEEDS IT. `upsert_bucket_index_block_inner`,
/// `fold_delta_block_items`, `visit_model_live_blocks` and `recorded_map::install_element` all read
/// this function, so they agree by construction and not by being talked into it.
///
/// There is no gate to hold off any more and no kind is waiting to be added. How the four kinds came
/// to be here, and what each attempt before it measured, is in the history of this function, not in
/// a comment that has to be kept true.
pub(super) fn index_entry_names_a_block(kind: &str) -> bool {
    // NO GATE. Every container kind files one entry a block, unconditionally: the entry has no field
    // for an element name, so there is no other position to be in. What this function still decides
    // is which KINDS converge on the BLOCK rather than on the object -- a real distinction, because
    // `string`, `control_state` and `context_node` hold one block per object and converge on the
    // object key instead.
    // Spelled against `ModelKind::as_str` rather than against string literals so a kind renamed in
    // the registry cannot leave this list silently matching nothing.
    kind == ModelKind::Set.as_str()
        || kind == ModelKind::List.as_str()
        || kind == ModelKind::Hash.as_str()
        || kind == ModelKind::Zset.as_str()
}

/// Blocks a write vacates, included only when no surviving element uses them.
///
/// # WHY A TYPE AND NOT AN `Option<ElementEntry>`
///
/// The filer already takes the address the write LANDS AT, so a bare
/// `Option<ElementEntry>` beside it makes a transposition compile -- and a transposition here is
/// silent in the worst direction: the supersede would converge on the block being vacated and leave
/// the entry over the block just written, which reads as a container that dropped the element it
/// had just accepted.
///
/// # EMPTY IS THE ORDINARY CASE
///
/// A first write replaces no block. A rewrite that lands back on its own block is superseded through
/// the landing address and needs nothing extra. A rewrite off a block a SIBLING element is still on
/// replaces nothing either -- that block is still live, and its entry is what keeps the sibling
/// reachable. Scalar installs ask `RecordedMap::block_an_element_vacates`; packed installs
/// exclude blocks held by any untouched field before filing the replacement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) enum ReplacedBlock {
    #[default]
    None,
    Appended,
    One(super::LiveBlockKey),
    Many(HashSet<super::LiveBlockKey>),
}

impl ReplacedBlock {
    pub(super) fn of(block: Option<ElementEntry>) -> Self {
        block.map_or(Self::None, |block| Self::One(super::live_block_key(&block)))
    }

    pub(super) fn from_keys(keys: impl Iterator<Item = super::LiveBlockKey>) -> Self {
        let mut held = Self::None;
        for key in keys {
            match &mut held {
                Self::None | Self::Appended => held = Self::One(key),
                Self::One(first) if *first == key => {},
                Self::One(first) => held = Self::Many(HashSet::from([*first, key])),
                Self::Many(keys) => { keys.insert(key); },
            }
        }
        held
    }

    pub(super) fn remove(&mut self, key: super::LiveBlockKey) {
        match self {
            Self::None | Self::Appended => {},
            Self::One(held) if *held == key => *self = Self::None,
            Self::One(_) => {},
            Self::Many(keys) => {
                keys.remove(&key);
                if keys.len() <= 1 {
                    *self = keys.iter().next().copied().map_or(Self::None, Self::One);
                }
            }
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::None | Self::Appended => true,
            Self::One(_) => false,
            Self::Many(keys) => keys.is_empty(),
        }
    }

    pub(super) fn visit(&self, mut visit: impl FnMut(super::LiveBlockKey)) {
        match self {
            Self::None | Self::Appended => {},
            Self::One(key) => visit(*key),
            Self::Many(keys) => keys.iter().copied().for_each(visit),
        }
    }

    /// NO PAGE REPLACED, SPELLED RATHER THAN DEFAULTED. A filer that cannot know -- a projection
    /// rebuilding an object's live set from scratch, a tombstone, a whole-object restate -- says so
    /// at its call site instead of leaving a reader to infer it from an absent argument.
    pub(super) fn none() -> Self {
        Self::None
    }

    /// Physical keys contain slab, offset and length, matching the entry's identity.
    fn contains(&self, key: super::LiveBlockKey) -> bool {
        match self {
            Self::None | Self::Appended => false,
            Self::One(held) => *held == key,
            Self::Many(held) => held.contains(&key),
        }
    }
}

pub(super) fn sweep_packed_hash_tombstones(
    shard: &mut ShardState,
    routing_bucket: u32,
    object_key: &str,
    contains_field: impl Fn(&str) -> bool,
) {
    let kind = stored_model_kind("hash");
    let swept: HashSet<_> = shard.bucket_index.bucket_map.get(&routing_bucket)
        .into_iter()
        .flat_map(|bucket| bucket.tombstone_elements.iter())
        .filter(|row| row.object_key.as_ref() == object_key && row.model_id == kind
            && contains_field(row.element_name.as_ref()))
        .map(|row| row.block)
        .collect();
    if swept.is_empty() {
        return;
    }
    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
        bucket.block_index.retain(
            &mut shard.bucket_index.block_slab_live,
            crate::engine::state::StaleCause::Swept,
            |_, block| !(block.deleted()
                && swept.contains(&crate::engine::state::tombstone_block_key(&block.address))),
        );
        classify_bucket_layout_in_place(&mut bucket);
    }
    shard.buckets_pending_flag_refresh.insert(routing_bucket);
}

/// [`upsert_bucket_index_block`], carrying one extra byte string onto the WAL outcome it stages.
///
/// `value` rides `WalOutcomeItem.value` -- the same optional slot the `"bucket"` arm already
/// produces-and-replays in production -- and is `None` for every kind except a zset, whose score
/// no longer has anywhere else to go on the wire now that `element_name` does not spell it. See
/// `RecordedKind::outcome_value`, which is the only producer of a `Some` here.
pub(super) fn upsert_bucket_index_block_filed(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    value: Option<Vec<u8>>,
    replaces: ReplacedBlock,
) -> BlockFiled {
    upsert_bucket_index_block_with_value(
        shard, shard_id, kind, object_key, element_name, address, dirty, true, value, replaces,
    );
    BlockFiled(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn upsert_bucket_index_block_filed_at_bucket(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    object_id: u64,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    value: Option<Vec<u8>>,
    replaces: ReplacedBlock,
) -> BlockFiled {
    upsert_bucket_index_block_with_value_at_bucket_and_object_id(
        shard,
        shard_id,
        routing_bucket,
        object_id,
        kind,
        object_key,
        element_name,
        address,
        dirty,
        true,
        value,
        replaces,
    );
    BlockFiled(())
}

/// [`super::mark_bucket_index_object_deleted`], returning its witness and the flag it answered.
pub(super) fn mark_bucket_index_object_deleted_filed(
    shard: &mut ShardState,
    object_key: &str,
    identities: Option<&mut super::maintenance_log::DeletionIdentityBatch>,
) -> (bool, ObjectDeletionFiled) {
    let marked = match identities {
        Some(batch) => super::mark_bucket_index_object_deleted_with_identity_batch(
            shard, object_key, Some(batch),
        ),
        None => super::mark_bucket_index_object_deleted(shard, object_key),
    };
    (marked, ObjectDeletionFiled(()))
}

pub(super) fn upsert_bucket_index_block(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
) {
    upsert_bucket_index_block_with(shard, shard_id, kind, object_key, element_name, address, dirty, true)
}

/// File the entry that keeps a removal's TOMBSTONE BLOCK reachable.
///
/// # WHY NOT [`upsert_bucket_index_block`]
///
/// Three of the things that function does are wrong for a tombstone, and each would be a defect
/// rather than an inefficiency:
///
///   * it STAGES AN OUTCOME. `mark_bucket_index_block_deleted_recording` has already staged one for
///     this removal, carrying this very address; a second would replay as a block installed twice.
///   * it CLEARS `deleted_object_index` for the object. A removal is not a re-add -- that line
///     exists because writing a member back must clear the tombstone the removal filed -- so a
///     tombstone block clearing it would undo the object deletion the removal just recorded.
///   * it DROPS the object's existing entry for this element name first. There is none left; the
///     `retain` in the caller took it, which is the whole reason this runs afterwards.
///
/// # AND IT DOES NOT ENTER `object_block_lookup`
///
/// `insert_object_block_lookup` returns early on a deleted block and always has, so calling it would
/// be a no-op -- it is called anyway, deliberately, so that the skip lives in the one function that
/// owns the lookup's rules rather than being a condition this site remembers. What follows from the
/// skip is the load-bearing part: the fast per-object reader `bucket_index_element_name_block_addresses`
/// resolves THROUGH that lookup, so a tombstone entry is invisible to it and every index answer is
/// unchanged. A derivation therefore has to walk `block_index` itself, which is what
/// `container_membership` does and what makes its walk O(blocks) rather than O(elements of one
/// object).
/// `routing_bucket` IS THE ONE THE REMOVED ENTRY WAS FILED IN, handed in by the caller that took it.
/// It must not be recomputed here: `block_routing_bucket(key, 0, u32::MAX)` -- the form the removal's
/// WAL outcome uses -- is a DIFFERENT number from the shard's own range, and filing the tombstone
/// under it put the entry in a bucket holding nothing else for the object. That made the bucket
/// all-tombstone (so a twelve-member set reported as a deleted object) and made its filed bucket
/// disagree with the one its key routes to (so a compaction round refused with
/// `block_compaction_owner_mismatch` on any container that had had a removal). Both were driven.
/// Drop an object's LIVE block entries for one kind, leaving its tombstones where they are.
///
/// # WHY LIVE ONLY
///
/// The counterpart of [`insert_container_tombstone_entry`], turning on the same distinction: a LIVE
/// entry claims this object has a block with members on it, and a TOMBSTONE records that a named
/// element was removed. When an object's last element goes the first claim becomes false and the
/// second stays true -- the tombstone is what makes the removal win a fold by append position, so
/// taking it along would undo the removal it records.
///
/// # WHY IT IS NEEDED AT ALL
///
/// EXISTENCE HAS TWO SOURCES. `record_exists_exact` ORs the resident map together with the bucket
/// index, so an object is enumerable while EITHER names it. A gated removal drops the member from
/// the resident map and deliberately keeps the live block entry, because the block still holds the
/// object's other members -- false for the last one. Without this, the key stays answerable through
/// the index with nothing in it, which `redis::tests::redis_core_api_extensions_use_engine_and_state`
/// catches through KEYS, SCAN, DBSIZE, EXISTS and TYPE rather than through the index.
///
/// The lookup holds LIVE refs only -- `insert_object_block_lookup` returns early on a deleted block
/// -- so dropping the object's refs there is the same narrowing by construction.
///
/// # AND IT FILES THE OBJECT TOMBSTONE, WHICH IS THE OTHER HALF OF THE SAME FACT
///
/// `deleted_object_index` is where the shard records that an OBJECT is gone, and
/// `object_manager::runtime_report` -- a public report -- asks it per block. Under one entry a block
/// nothing was filing it for a container, and the hole was not in this function but in
/// `mark_bucket_index_block_deleted_recording`: its `retain` matched the element's name against the
/// entry's, which a block-named entry cannot satisfy, so for a container `removed` stayed false, the
/// `if bucket_removed` arm that extends `deleted_object_index` never ran, and a key whose LAST
/// element was removed never read as a deleted object. MEASURED: `a_keys_last_element_still_files_
/// its_object_id` reported `0 live, 2 tombstone entries` with the id not filed.
///
/// IT IS FILED HERE AND NOT THERE BECAUSE THIS IS WHERE THE LAST-ELEMENT QUESTION IS ALREADY
/// ANSWERED, and answered by the AUTHORITY: the caller reaches this function only under
/// `K::resident(shard).get(object_key).is_none()`, the resident map's own post-removal verdict.
/// The removal path could only predict that condition from the index, which is the derived view --
/// and the two halves of "this object is gone" then sit in one place rather than being talked into
/// agreeing.
///
/// FILED IN EVERY BUCKET THAT HOLDS A BLOCK OF THE OBJECT, live or tombstone, which is the set the
/// report reads it against: it asks `deleted_object_index.contains(block.object_id())` for each block
/// in that block's OWN bucket, so an id filed anywhere else answers nothing. Detected inside the
/// `retain` rather than by a second walk -- `retain` visits every block of the bucket already, the
/// tombstones it keeps included.
///
/// NOT CLEARED HERE, AND IT DOES NOT HAVE TO BE: a re-add goes through
/// `upsert_bucket_index_block_inner`, which removes the id from `deleted_object_index` when it
/// files a live block for it.
pub(super) fn drop_live_object_entries(shard: &mut ShardState, kind: &str, object_key: &str) {
    let model_id = stored_model_kind(kind);
    // READ BEFORE THE INDEX IS BORROWED, and `None` only for a state that never entered the engine
    // -- the same condition under which `runtime_report` returns an empty report, so there is
    // nothing for an id to be filed against either.
    let object_id = shard
        .shard_id()
        .map(|shard_id| crate::engine::hashing::stable_block_object_id(shard_id, kind, object_key));
    // THIS OBJECT'S BLOCKS, NAMED BY THE LOOKUP, instead of every block of every bucket compared
    // against the key. The old predicate retained a deleted block of the object and removed the
    // live ones, and the lookup names exactly the live ones -- so the set it hands back IS the set
    // that predicate removed.
    let targets: Vec<(u32, u64)> = shard.bucket_index.object_block_refs(model_id.as_str(), object_key)
        .map(|refs| {
            refs.iter()
                .map(|block_ref| (block_ref.routing_bucket, block_ref.block_ref_key))
                .collect()
        })
        .unwrap_or_default();
    // AND THE BUCKETS HOLDING ONLY A TOMBSTONE OF IT, which no ref can name. The old walk set
    // `holds_a_page_of_the_object` from deleted blocks as well as live ones, and filed the object's
    // id in that bucket's tombstone list for either -- so a bucket whose only block of the object
    // was already deleted still got the id. The rows are what state that now.
    let tombstoned: Vec<u32> = shard
        .bucket_index
        .bucket_map
        .iter()
        .filter(|(_, bucket)| {
            bucket
                .tombstone_elements
                .iter()
                .any(|row| row.model_id == model_id && &*row.object_key == object_key)
        })
        .map(|(routing_bucket, _)| *routing_bucket)
        .collect();
    let mut touched: Vec<u32> = Vec::new();
    {
        let CoreIndex {
            bucket_map,
            block_slab_live: live,
            ..
        } = &mut shard.bucket_index;
        for (routing_bucket, handle) in targets {
            let Some(mut bucket) = bucket_map.get_mut(&routing_bucket) else {
                continue;
            };
            let before = bucket.block_index.len();
            bucket.block_index.remove(
                &handle,
                &mut *live,
                crate::engine::state::StaleCause::Removed,
            );
            if bucket.block_index.len() != before {
                touched.push(routing_bucket);
                classify_bucket_layout_in_place(&mut bucket);
            }
            if let Some(object_id) = object_id {
                bucket.deleted_object_index.insert(object_id);
            }
        }
        if let Some(object_id) = object_id {
            for routing_bucket in tombstoned {
                if let Some(mut bucket) = bucket_map.get_mut(&routing_bucket) {
                    bucket.deleted_object_index.insert(object_id);
                }
            }
        }
    }
    if !touched.is_empty() {
        let _ = shard
            .bucket_index
            .remove_object_from_block_lookup(model_id.as_str(), object_key);
    }
}

/// Retire only the vacated data block; deletion markers and sibling blocks stay filed.
pub(super) fn drop_vacated_live_block(
    shard: &mut ShardState,
    kind: &str,
    object_key: &str,
    address: &ElementEntry,
) {
    let target = super::live_block_key(address);
    // THE BLOCK IS NAMED BY ITS HANDLE, NOT FOUND BY A WALK. A block's handle is derived from its
    // object key and its address, and every block of an object is filed in the one bucket its key
    // routes to, so the ref this retires is computed from the vacated address in O(log n). The walk
    // below asked every ref of the object whether its block sat at that address, which made every
    // removal from a collection cost a pair of lookups per element it held (the term that grew a
    // removal from 1.7 ms at 10,000 members to 16.7 ms at 100,000). `retire_object_blocks` names
    // its block the same way. The walk remains for the case where the computed ref is not the one
    // filed (a block that moved buckets, or whose address differs in a field the handle hashes), so
    // a miss costs what it always did and the answer is unchanged.
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
    let direct_handle = crate::engine::state::block_index_handle(
        object_key,
        &BlockIndex::new(stored_model_kind(kind), address.clone(), false, false),
    );
    let direct = crate::engine::state::BlockLookupRef {
        routing_bucket,
        block_ref_key: direct_handle,
    };
    let direct_is_filed = shard
        .bucket_index
        .bucket_map
        .get(&routing_bucket)
        .and_then(|bucket| bucket.block_index.get(&direct_handle))
        .is_some_and(|block| !block.deleted() && super::live_block_key(&block.address) == target)
        && shard
            .bucket_index
            .object_block_refs(kind, object_key)
            .is_some_and(|refs| refs.contains(&direct));
    let targets: Vec<_> = if direct_is_filed {
        vec![direct]
    } else {
        #[cfg(test)]
        VACATED_BLOCK_WALKS.with(|walks| walks.set(walks.get() + 1));
        shard.bucket_index.object_block_refs(kind, object_key).into_iter()
        .flat_map(|refs| refs.iter())
        .filter(|block_ref| shard.bucket_index.bucket_map.get(&block_ref.routing_bucket)
            .and_then(|bucket| bucket.block_index.get(&block_ref.block_ref_key))
            .is_some_and(|block| !block.deleted() && super::live_block_key(&block.address) == target))
        .cloned().collect()
    };
    for block_ref in targets {
        let removed = if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&block_ref.routing_bucket) {
            let removed = bucket.block_index.remove(&block_ref.block_ref_key,
                &mut shard.bucket_index.block_slab_live, crate::engine::state::StaleCause::Removed);
            if let Some(removed) = &removed {
                bucket.set_dirty(true);
                bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
                classify_bucket_layout_after_block_removal(&mut bucket, removed);
            }
            removed.is_some()
        } else { false };
        if removed {
            shard.bucket_index.remove_object_block_lookup_ref(kind, object_key, None, &block_ref);
            shard.buckets_pending_flag_refresh.insert(block_ref.routing_bucket);
        }
    }
}

pub(super) fn insert_container_tombstone_entry(
    shard: &mut ShardState,
    kind: &str,
    object_key: &str,
    element_name: Option<&str>,
    address: ElementEntry,
    routing_bucket: u32,
) {
    // THE ADDRESS NO LONGER CARRIES AN IDENTITY TO STAMP. This stood here as
    // `address.set_object_id(Some(stable_block_object_id(shard_id, kind, object_key)))`, so that
    // `object_id()` on the entry could read straight through to the field. The entry derives it
    // now, from `model_id` and `object_key` -- which on this path are `kind` and `object_key`, the
    // same two terms that fed the stamp -- so the value is unchanged by construction and the shard
    // is no longer needed here to produce it.
    // A TOMBSTONE MUST NAME AN ELEMENT, AND THAT IS A REFUSAL IN EVERY BUILD NOW.
    //
    // Its row is the only thing that will state which object its block belonged to once the entry
    // carries no identity: a deleted block is never in the object lookup, so the row beside it is
    // the whole of its identity.
    //
    // WHY A `debug_assert!` ALONE IS THE WRONG SHAPE FOR THIS ONE. The encoder now REFUSES to
    // write a block whose stored key would name no object, and that refusal is a release-build
    // behaviour. Leaving the invariant it depends on to a debug-only predicate is a guard that
    // cannot fire where it matters -- the same shape as the `names_no_position()` hatch this leg
    // already closed, and as the deleted class the old key check could not reach. The failure it
    // would leave is a dump refusing for a reason nothing at the point of cause recorded.
    //
    // SO THE TWO BUILDS FAIL DIFFERENTLY AND BOTH FAIL EARLIER THAN THE DUMP. A debug build still
    // panics here, where the stack is the diagnosis. A release build DECLINES: it files no block
    // and no row, leaving the index exactly as it found it.
    //
    // AND DECLINING LOSES NOTHING, which is what makes this a tightening rather than a product
    // change. The block it would have filed is already discarded by its only consumer -- the
    // refile in `rebuild_unserialized_model_maps_from_bucket_index` hits `let Some(element) =
    // element else { continue }` on exactly this case, under a note saying a tombstone naming no
    // element cannot be refiled and is dropped rather than filed under a guessed identity. What
    // changes is that it is not written in the first place.
    //
    // MEASURED NOT TO ARISE: 272 tests across the nine removal-shaped filters, never once reached
    // with `None`, with the detector proved live by inverting it -- 22 hits under
    // `container_tombstone` when it asked for the opposite. So the refusal costs nothing anyone is
    // doing, and anything it catches is a defect.
    debug_assert!(
        element_name.is_some(),
        "a tombstone entry with no element to name leaves a deleted block nothing beside it can \
         identify, so no rebuild can refile it and no dump can compose a key for it"
    );
    let Some(named_element) = element_name else {
        return;
    };
    let block = BlockIndex::new(
        stored_model_kind(kind),
        // NO ELEMENT NAME SLOT AT ALL NOW, where this used to spell `element_name: None` under a note
        // about the entry carrying no name on any path. The entry has no field for a name, so the
        // claim is held by the type instead of by this assignment. The element's name is still
        // recorded for a tombstone, in the BUCKET's `tombstone_elements` below, which is the one
        // structure only a removal pays for.
        address.clone(),
        true,
        true,
    );
    let mut bucket = shard
        .bucket_index
        .bucket_map
        .entry(routing_bucket)
        .or_insert_with(|| BucketNode {
            routing_bucket,
            flags: BucketFlags::default()
                .with(BucketFlags::META_LOADED, true)
                .with(BucketFlags::IN_MEMORY, true),
            ..BucketNode::default()
        });
    bucket.set_dirty(true);
    // THE BUCKET IS NOT EMPTY ANY MORE. The caller ran `set_deleted(block_index.is_empty())` before
    // this entry existed, so a bucket whose last live entry was the one just removed is marked
    // deleted while it is about to hold a block. A deleted bucket is not dumped, and the tombstone
    // would not survive a reload -- which is the one place it has to survive.
    bucket.set_deleted(false);
    bucket.set_in_memory(true);
    bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
    let block_ref_key = bucket
        .insert_block(object_key, block.clone(), &mut shard.bucket_index.block_slab_live);
    // THE ELEMENT'S NAME, FILED IN THE SAME CALL AS THE ENTRY AND AFTER IT.
    //
    // This is the one producer of a tombstone entry, which is what makes "a deleted entry with no
    // row" unreachable rather than merely unlikely -- the direction the reconcile in
    // `classify_bucket_layout_in_place` cannot repair. AFTER `insert_block`, because that reconcile
    // derives the rows from the deleted entries and would drop a row filed before its entry
    // existed.
    //
    // THE ELEMENT IS NAMED UNCONDITIONALLY NOW, because a call that could not name one has
    // already returned above. This was `if let Some(element_name) = element_name`, under a note saying a
    // removal with no element name files no row and that this was honest rather than lossy. It was --
    // but what it left behind was a BLOCK with no row, which is the half that cannot be served.
    // THE HANDLE, READ BEFORE THE `&mut` BORROW BELOW. This is the one caller of
    // `record_tombstone_element` that genuinely starts from a `&str`: the two rebuild callers pass
    // a block entry's own `Arc<str>` and hand it straight through. Measured before this existed,
    // the row held the key at a different address from the index while the object was still alive.
    //
    // Own kind first, then any kind, then allocate -- the same order the block upsert and the
    // address sync use, and for the same reason: the scan is bounded by the KIND count, which is a
    // constant head for the shard.
    //
    // The `unwrap_or_else` arm is reachable and correct. A tombstone can be the last thing left
    // naming an object, and then this row IS the identity -- which is what the note above says
    // about a deleted block never being in the object lookup.
    drop(bucket);
    let shared_object_key = shard
        .bucket_index
        .shared_object_key(kind, object_key)
        .or_else(|| {
            shard
                .bucket_index
                .any_shared_object_key(object_key)
        })
        .unwrap_or_else(|| Arc::from(object_key));
    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
        bucket.record_tombstone_element(
            &shared_object_key,
            stored_model_kind(kind),
            named_element,
            &address,
        );
    }
    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
        classify_bucket_layout_in_place(&mut bucket);
    }
    // THIS CALL COULD NOT DO ANYTHING, AND MINTING ITS ARGUMENT COST AN ALLOCATION.
    //
    // It used to read:
    //
    //     .insert_object_block_lookup(routing_bucket, block_ref_key, &Arc::from(object_key), &block)
    //
    // `page` is built `deleted: true` a few lines up, and the first statement of
    // `insert_object_block_lookup` is `if block.deleted { return; }` -- for the reason given on it,
    // that a deleted block is never in the object lookup. So the only possible outcome was to
    // return, while the `Arc::from(object_key)` handed to it was allocated and immediately
    // dropped: one allocation and one free per tombstoned container element.
    //
    // Measured rather than read off the source: `what_the_tombstone_path_files_and_what_it_
    // allocates` deletes one field of a two-field hash and finds the object's filed ref count
    // unchanged at 2 across the delete, which is the early return being taken.
    //
    // The assert keeps the reasoning attached to the fact it depends on. If this block ever stops
    // being a deleted one, the filing above was removed deliberately and has to come back.
    debug_assert!(
        block.deleted(),
        "a tombstone block is no longer `deleted`, so the object-lookup filing removed here is needed again: a non-deleted block DOES belong in the lookup"
    );
    shard.buckets_pending_flag_refresh.insert(routing_bucket);
}

/// The same, with a say over whether an outcome is staged for the record.
///
/// A block write produces an outcome, and this is where that outcome is produced -- so a caller
/// that WRITES a block wants `stage: true`, which is every existing caller.
///
/// Maintenance is different: the context write has already staged its own outcome, under its own
/// kind. Registering the block it produced must not put a SECOND outcome in the log, because replay
/// would then install the same block twice under two kinds. `stage: false` says "file this block in
/// the index; the record already knows about it".
#[allow(clippy::too_many_arguments)]
thread_local! {
    /// Blocks THIS THREAD filed into a bucket index through `upsert_bucket_index_block_with`. Per
    /// thread, so a probe counts its own writes and not a neighbouring test's.
    static BLOCK_UPSERTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Test switch: take the whole-object sync for a hash delete, as it did before the narrow one.
    #[cfg(test)]
    pub(super) static WHOLE_OBJECT_HASH_DELETE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// How many blocks this thread has filed through `upsert_bucket_index_block_with`.
pub fn bucket_block_upserts() -> u64 {
    BLOCK_UPSERTS.with(std::cell::Cell::get)
}

/// A HASH DELETE FILES NOTHING, AND THE ANSWER IT GIVES DOES NOT DEPEND ON WHAT THE HASH HOLDS.
///
/// The delete has already marked its field's block deleted in the index. What the whole-object sync
/// did afterwards was walk every field the hash still held, ask whether each was filed -- through a
/// lookup that resolves no named element, so the answer was always no -- and file every one again,
/// each filing shifting the object's block vector: 534 KB per delete at 200 fields and 47 MB at
/// 3,200, 88x between the two.
///
/// This used to answer "does the hash still hold a field", the question the whole-object sync
/// answered, and fall back to that sync when the hash was empty. The question is dead: a `false`
/// takes the rebuild only for a command that does not update the bucket index directly, and
/// `command_updates_bucket_index_directly` names `HashDelete`; and the fallback sync on an empty
/// hash files nothing. A plant that answered `true` for an emptied hash was not caught by the
/// equivalence guard for that reason, and no history separates the two answers.
pub(super) fn hash_delete_maintained() -> bool {
    #[cfg(test)]
    if WHOLE_OBJECT_HASH_DELETE.with(std::cell::Cell::get) {
        return false;
    }
    true
}

pub(super) fn upsert_bucket_index_block_with(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
) {
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
    upsert_bucket_index_block_with_routing(
        shard,
        shard_id,
        routing_bucket,
        kind,
        object_key,
        element_name,
        address,
        dirty,
        stage,
    );
}

#[allow(clippy::too_many_arguments)]
pub(super) fn upsert_bucket_index_block_with_routing(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
) {
    let object_id = stable_block_object_id(shard_id, kind, object_key);
    upsert_bucket_index_block_with_routing_and_object_id(
        shard,
        shard_id,
        routing_bucket,
        object_id,
        kind,
        object_key,
        element_name,
        address,
        dirty,
        stage,
    );
}

#[allow(clippy::too_many_arguments)]
fn upsert_bucket_index_block_with_routing_and_object_id(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    object_id: u64,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
) {
    BLOCK_UPSERTS.with(|cell| cell.set(cell.get().saturating_add(1)));
    upsert_bucket_index_block_with_value_at_bucket_and_object_id(
        shard,
        shard_id,
        routing_bucket,
        object_id,
        kind,
        object_key,
        element_name,
        address,
        dirty,
        stage,
        None,
        // No block was replaced. Element writers that do replace one use the filed helper and
        // carry the previous address explicitly.
        ReplacedBlock::none(),
    );
}

/// [`upsert_bucket_index_block_with`], carrying one extra byte string onto the staged outcome.
///
/// Split out rather than adding the parameter to that function directly: `upsert_bucket_index_block_with`
/// has callers of its own that have nothing to do with a zset score, and every one of them would
/// otherwise have had to grow a trailing `None` for a value they do not produce.
#[allow(clippy::too_many_arguments)]
pub(super) fn upsert_bucket_index_block_with_value(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
    value: Option<Vec<u8>>,
    replaces: ReplacedBlock,
) {
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
    upsert_bucket_index_block_with_value_at_bucket(
        shard,
        shard_id,
        routing_bucket,
        kind,
        object_key,
        element_name,
        address,
        dirty,
        stage,
        value,
        replaces,
    );
}

#[allow(clippy::too_many_arguments)]
pub(super) fn upsert_bucket_index_block_with_value_at_bucket(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
    value: Option<Vec<u8>>,
    replaces: ReplacedBlock,
) {
    let object_id = stable_block_object_id(shard_id, kind, object_key);
    upsert_bucket_index_block_with_value_at_bucket_and_object_id(
        shard,
        shard_id,
        routing_bucket,
        object_id,
        kind,
        object_key,
        element_name,
        address,
        dirty,
        stage,
        value,
        replaces,
    );
}

#[allow(clippy::too_many_arguments)]
fn upsert_bucket_index_block_with_value_at_bucket_and_object_id(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    object_id: u64,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
    value: Option<Vec<u8>>,
    replaces: ReplacedBlock,
) {
    // Every single-block writer reaches the bucket index through here, so the charge sits here and
    // not at the arms. A new command arm that files a block is counted because this function counts
    // it; the outcome staged in the middle re-tags itself, so the two do not overlap.
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::BucketIndex, || {
        upsert_bucket_index_block_inner(
            shard,
            shard_id,
            routing_bucket,
            object_id,
            kind,
            object_key,
            element_name,
            address,
            dirty,
            stage,
            value,
            replaces,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn upsert_bucket_index_block_inner(
    shard: &mut ShardState,
    shard_id: ShardId,
    routing_bucket: u32,
    object_id: u64,
    kind: &str,
    object_key: &str,
    element_name: Option<String>,
    address: ElementEntry,
    dirty: bool,
    stage: bool,
    value: Option<Vec<u8>>,
    replaces: ReplacedBlock,
) {
    // THE SHARD'S OWN RANGE, carried on the shard. This site PLACES: `routing_bucket` below is
    // the KEY this block is filed under, not a filter over an answer already decided. Under the
    // whole range an unrouted block went into a bucket a `0..1023` shard does not hold -- filed
    // where nothing scoped to the shard will look for it. An unstamped state still answers the
    // whole range, which is what this line passed unconditionally before.
    // THERE IS ONE NAME HERE: THE ELEMENT'S. An entry is not filed under a name -- it is filed under
    // its block -- so nothing below has a second `Option<&str>` to take for it. This used to split
    // the parameter into the element's name and a "filed" name that was `None` for a container, and
    // gave them two types because a transposition compiled and resurrected a removed member. The
    // second one is gone because it was always `None`: every caller that passes a name files a
    // set, list, hash or zset, which `index_entry_names_a_block` answers for, and every caller
    // that files a `string` or a `control_state` passes `None` -- the eleven production sites, the
    // two replay paths and the six test sites were each read with their arguments.
    let names_a_block = index_entry_names_a_block(kind);
    debug_assert!(
        names_a_block || element_name.is_none(),
        "{kind} files an entry under its object, so a name for one of its elements has nowhere to go"
    );
    // Filing a block into a RELEASED bucket would leave the node holding one block and claiming to
    // be resident, with the rest of its blocks still only in the model maps -- neither released
    // nor whole. Load it back first; a no-op for every bucket that was never released.
    reload_released_bucket(shard, shard_id, routing_bucket);
    // This IS the outcome: an object, its identity, and where its block ended up. Put it aside
    // for the record, so replay has the option of installing it instead of re-running the
    // command that produced it.
    if stage {
        // The item is BUILT here and staged there, and both halves belong to the record rather
        // than to the index -- so the class covers the construction too. Without this the three
        // owned strings an outcome carries would be charged to the bucket index, which is the
        // shape of mis-attribution that makes an index look like it is growing when a log is.
        crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::StagedOutcome, || {
            super::block_in_wal::stage_outcome(crate::wal::WalOutcomeItem {
                kind: kind.into(),
                object_key: object_key.to_string(),
                // THE ELEMENT, NOT WHAT ITS ENTRY WAS FILED UNDER, and this is the one place
                // where that distinction costs something if it is got wrong in the other
                // direction. This element name is the only record of WHICH element a replayed block
                // holds: recovery decodes it to put the member back into the model map. Filing the
                // block name here made the outcome un-installable and recovery fell back to
                // re-executing commands -- 4 of 9 outcomes installed -- which
                // `part4::a_cold_reload_rebuilds_the_shard_from_what_the_writes_recorded` floors
                // on, because the end state looks the same whichever path ran.
                //
                // The fold applies `index_entry_names_a_block` itself when it files the ENTRY, so
                // the two routes still agree on the entry while the outcome stays a full record of
                // the write.
                element_name: element_name.as_deref().map(str::to_string),
                object_id,
                routing_bucket,
                address: Some(address.clone()),
                // CARRIES THE SCORE FOR A ZSET, AND NOTHING FOR EVERY OTHER KIND. `None` at
                // every call site except `install_element`'s own filing call, which is the one
                // place `RecordedKind::outcome_value` runs -- see `upsert_bucket_index_block_filed`.
                value,
                ttl: None,
                deleted: false,
                meta: false,
            });
        });
    }
    // One allocation of this object's identity, shared by the block entry, the lookup, and every
    // OTHER block already filed under the same object. Taken before the `&mut` borrows below.
    //
    // Only the first block of an object allocates. A container key's hundredth field now points at
    // the copy its first field made, where before each of the hundred made its own.
    let shared_object_key = shard
        .bucket_index
        .shared_object_key(kind, object_key)
        // AND THEN ANY OTHER KIND, BEFORE GIVING UP AND ALLOCATING.
        //
        // `shared_object_key` looks inside ONE kind's inner map, so the first block of each kind
        // answered `None` here and allocated the key text again. Measured: a key written as a
        // string, a feature, a counter, a hash, a set, a zset and a list was filed under seven
        // kinds and held in SEVEN allocations, while the twenty model maps that adopt from this
        // index all converged on one of them -- `how_many_allocations_the_block_index_itself_holds`.
        //
        // The scan costs nothing on the path that used to succeed: it runs only where the old code
        // was about to allocate, and it is bounded by the KIND count rather than the object count,
        // which is a constant head for the whole shard.
        .or_else(|| {
            shard
                .bucket_index
                .any_shared_object_key(object_key)
        })
        .unwrap_or_else(|| Arc::from(object_key));
    let entry = LiveBlockEntry {
        object_key: shared_object_key,
        kind: stored_model_kind(kind),
        // An entry is filed under its block, so it carries no element name.
        element_name: None,
        log_backed: address.block_id().is_none(),
        address,
        // A BLOCK FILED INTO AN OBJECT THAT IS ALREADY MARKED DIRTY IS FILED DIRTY. The mark of a
        // repeat write skips the walk over the object's blocks (see
        // `mark_object_dirty_at_bucket_with_policy`), which holds only if no block of a marked
        // object is clean; this is the door every single-block writer files through.
        dirty: dirty || shard.dirty_objects.contains(object_key),
        deleted: false,
        // Where this upsert is about to file it, computed ten lines up.
        filed_routing_bucket: routing_bucket,
        filing_is_known: true,
    };
    // Buckets whose blocks this upsert disturbs. Collected while the bucket borrows are live and
    // recorded once they end, so the per-write refresh can skip the rest of the shard.
    let mut touched_buckets: Vec<u32> = Vec::new();
    let lookup_enabled = !shard.bucket_index.names_no_object_blocks();
    // CONVERGE ON THE BLOCK WHEN THE BLOCK IS THE IDENTITY, AND ON THE SLOT WHEN THE ELEMENT IS.
    //
    // The slot-wide removal is right while an entry's identity is its element: a new filing for
    // that element supersedes the previous one and nothing else shares the slot. Under one entry a
    // block every entry of an object shares ONE slot keyed `None`, so dropping the slot to file one
    // block takes every other block of the object with it. MEASURED: on a five-member set folded onto
    // one block and then written to once, that left the listing serving ONE member -- the one just
    // written -- and orphaned four. `write_after_fold` holds the shape.
    //
    // So under the gate this selects the refs that name the SAME PHYSICAL BLOCK and removes those
    // singly, which is the uniqueness the gate establishes: the gated producer emits at most one
    // entry per distinct block, so no two of its entries share an address.
    //
    // AND THE BLOCK THE WRITE IS LEAVING, WHICH THE LANDING ADDRESS CANNOT NAME. A rewrite in place
    // is written to a NEW address, so keyed on the landing block alone this converges on nothing and
    // the element's previous entry survives as a live entry over a dead block -- measured as a gated
    // hash serving one element more than was written, and as a zset rescore leaving two live
    // entries for one member. `ReplacedBlock` is the caller's answer to which block that is, and it
    // is empty unless the write really is a rewrite that leaves its old block empty.
    let here = super::live_block_key(&entry.address);
    // FILTERED WHERE THE REFS LIVE, INSTEAD OF COPIED AND THEN FILTERED.
    //
    // This took the object's whole ref slot with `to_vec` and filtered the copy. MEASURED on a
    // 3,200-member set: 51,928 bytes in ONE allocation per add -- 3,250 refs at sixteen bytes --
    // of the 60,162 an add moved, while the segment that consumed the copy allocated 0.0, because
    // the filter keeps at most the one or two refs naming the same physical block.
    //
    // IT IS EVERY CONTAINER KIND. A container entry carries `element_name: None`, so
    // `names_the_only_slot` is satisfied and `block_refs_for` returns the object's WHOLE slot; and
    // `index_entry_names_a_block` is true for set, list, hash and zset, so all four reach the
    // filtering arm and all four paid the copy.
    //
    // WHY THE COPY WAS THERE, and why it is not needed: a copy ends the immutable loan on the
    // lookup before the removals below take it mutably. But the filter's own predicate reads
    // `bucket_map` IMMUTABLY, so the slice and the map can be held together -- two immutable
    // borrows of one struct are fine -- and only the refs that survive are cloned. The removals
    // then run after both loans end, exactly as before. Same defect and same remedy as the dirty
    // mark in #2239.
    let superseded: Option<Vec<crate::engine::state::BlockLookupRef>> = if names_a_block {
        let mine = if matches!(replaces, ReplacedBlock::Appended) {
            // The caller just appended this frame and no prior frame became vacant.
            Some(Vec::new())
        } else if lookup_enabled {
            shard
                .bucket_index
                .block_refs_for(entry.kind.as_str(), &entry.object_key, None)
                .map(|block_refs| {
                    block_refs
                        .iter()
                        .filter(|block_ref| {
                            #[cfg(test)]
                            note_set_write_scan(false);
                            shard
                                .bucket_index
                                .bucket_map
                                .get(&block_ref.routing_bucket)
                                .and_then(|bucket| {
                                    bucket.block_index.get(&block_ref.block_ref_key)
                                })
                                .is_some_and(|block| {
                                    let key = super::live_block_key(&block.address);
                                    key == here || (!block.deleted() && replaces.contains(key))
                                })
                        })
                        .cloned()
                        .collect::<Vec<_>>()
                })
        } else {
            None
        };
        match mine {
            Some(mine) => {
                for block_ref in &mine {
                    shard.bucket_index.remove_object_block_lookup_ref(entry.kind.as_str(),
                        &entry.object_key,
                        None,
                        block_ref,
                    );
                }
                Some(mine)
            }
            None => {
                shard.bucket_index.remove_object_block_lookup_entry(entry.kind.as_str(),
                    &entry.object_key,
                    None,
                );
                None
            }
        }
    } else {
        // THE SLOT-WIDE REMOVAL STILL NEEDS EVERY REF, so this arm keeps the copy. A kind whose
        // entry identity is its ELEMENT supersedes the whole slot, and the loop below removes each
        // of those blocks -- so the list is read, not discarded, and copying it is the price of
        // handing it to a loop that mutates the index it came from.
        let all = if lookup_enabled {
            shard
                .bucket_index
                .block_refs_for(entry.kind.as_str(), &entry.object_key, None)
                .map(|refs| refs.iter().cloned().collect::<Vec<_>>())
        } else {
            None
        };
        shard.bucket_index.remove_object_block_lookup_entry(entry.kind.as_str(),
            &entry.object_key,
            None,
        );
        all
    };
    if let Some(block_refs) = superseded.filter(|refs| !refs.is_empty()) {
        // WHICH BUCKETS THIS OBJECT STILL HAS A BLOCK IN, asked ONCE, from its own slot.
        //
        // What the loop below needs, per block it removes, is whether the object is still
        // represented in that bucket -- the condition for dropping it from `object_index`. That
        // was answered by building `BlockKeysByPosition::from_lookup` over the WHOLE SHARD'S
        // lookup (two HashMaps, keyed `(u32,u64)` and `u64`), then `block_identities_in` over the
        // bucket (a third), then scanning the bucket's entire `block_index` -- per removed block.
        //
        // Callgrind on 200 hash inserts: `from_lookup` 52.97% inclusive, `block_identities_in`
        // 34.54%, and ~58% of all instructions in SipHash. The cost was O(ALL BLOCKS IN THE SHARD)
        // per write, which is why one insert grew from 5.87 ms at 100 fields to 182.65 ms at 800.
        //
        // The object's own slot already answers it. Every `remove_object_block_lookup_ref` above
        // has run, so the slot is final here, and the lookup never holds a deleted block -- so a
        // ref naming a bucket means a LIVE block in that bucket, which is exactly the question.
        //
        // The buckets are collected rather than assumed to be one: a block routes by object key,
        // but the shard's routing RANGE can change, so blocks filed under an older range can sit
        // in a bucket this key would not derive today. That is why the loop reads
        // `block_ref.routing_bucket` per ref, and why this answers per bucket too.
        let buckets_still_holding: Vec<u32> = if lookup_enabled {
            shard
                .bucket_index
                .block_refs_for(entry.kind.as_str(), &entry.object_key, None)
                .map(|refs| {
                    affected_bucket_survivors::find_by(
                        &block_refs,
                        |at| at.routing_bucket,
                        |bucket| refs.has_routing_bucket(bucket),
                    )
                })
                .unwrap_or_default()
        } else {
            // Without the lookup there is no slot to ask, so keep the old question rather than
            // answering a different one: a bucket is reported as still holding the object, and
            // `object_index` keeps the entry. Reconcile is what corrects that case already.
            block_refs.iter().map(|block_ref| block_ref.routing_bucket).collect()
        };
        for block_ref in block_refs {
            let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&block_ref.routing_bucket) else {
                continue;
            };
            touched_buckets.push(block_ref.routing_bucket);
            // THE OBJECT IS THIS UPSERT'S OWN, which is what the supersede predicate
            // established: a block is superseded only when it matches this entry's (object key,
            // kind, element name), so the identity already carried by this upsert is also the
            // identity the removed block contributed.
            let removed = bucket
                .block_index
                .remove(
                    &block_ref.block_ref_key,
                    &mut shard.bucket_index.block_slab_live,
                    crate::engine::state::StaleCause::Overwrite,
                );
            if let Some(removed) = &removed {
                // AND WHETHER ANY SURVIVOR STILL CARRIES IT IS A QUESTION ABOUT THIS OBJECT,
                // answered from its slot above rather than by naming every block in the bucket.
                if !buckets_still_holding.contains(&block_ref.routing_bucket) {
                    bucket.object_index.remove(&object_id);
                }
                classify_bucket_layout_after_block_removal(&mut bucket, removed);
            }
        }
    }
    // AND THE SECOND ARM IS GONE, WHICH RETIRES THE THIRD OF THE THREE SUPERSEDE CASES.
    //
    // It ran `else if !lookup_enabled` -- a whole-shard retain comparing every block's identity
    // against this write's, for the shard that had blocks and no lookup. The decode fills the
    // lookup now and the write path files every block it adds, so `lookup_enabled` is true wherever
    // a block exists to supersede: the arm could only fire on an index this engine cannot produce.
    //
    // WHAT IT DECIDED, AND WHERE THAT DECISION LIVES NOW. Its predicate was the block-key
    // disjunction -- the landing block for a kind that converges on the block, the VACATED block for
    // a rewrite in place, and (kind, object key) alone for a kind that converges on the object --
    // and the first branch above makes the same decision from the lookup's refs, which is the
    // direction that does not need the entry to name its object. The tombstone sweep below was
    // already unconditional and is untouched.
    // AND THE TOMBSTONE FOR THIS ELEMENT, WHICH NEITHER BRANCH ABOVE CAN REACH.
    //
    // UNCONDITIONAL, AND THE CONDITIONAL VERSIONS WERE BOTH WRONG. A re-add must clear the tombstone
    // its element left, and that is what bounds the cost of retaining one at ONE ENTRY PER DISTINCT
    // ELEMENT REMOVED rather than one per removal. There are THREE cases above, not two:
    //
    //   * lookup established AND it names a live ref for this element name -> the first branch removes
    //     that ref, and a tombstone is never IN the lookup (`insert_object_block_lookup` returns early
    //     on a deleted block), so the tombstone survives it;
    //   * lookup NOT established -> the second branch's `retain` matches on the element name and does
    //     take the tombstone with it;
    //   * LOOKUP ESTABLISHED AND IT NAMES NOTHING for this element name -- which is EXACTLY the re-add
    //     case, because the removal dropped the live ref -- so `direct_block_refs` is `None`, the
    //     `else if !lookup_enabled` guard is false, and NEITHER BRANCH RUNS AT ALL.
    //
    // The third case is the one that was leaking, and putting the sweep inside the first branch did
    // not fix it: I tried that and the guard stayed red, which is what showed there was a third case
    // rather than two. So it runs unconditionally, where its own predicate is the only condition.
    //
    // Swept in the TARGET bucket only: a tombstone is filed in the bucket its live entry was removed
    // from, and that is the bucket this write routes to.
    //
    // THE ELEMENT'S NAME COMES FROM THE BUCKET'S TOMBSTONE ROWS, NOT FROM THE ENTRY.
    //
    // This used to read `block.element_name == element` over the bucket's blocks. That worked only while
    // a tombstone entry named its element, and a tombstone entry does not: the name is a per-element
    // fact filed beside the entries, where only a removal pays for it. Asking the rows is also
    // STRICTLY NARROWER than the old scan -- it names one block -- where the old predicate silently
    // widened to every tombstone of the object the moment the filed name went to `None`, which is
    // the resurrection `a_re_add_after_a_removal_does_not_bring_the_removed_member_back` holds.
    //
    // There is no second name in scope to read here: an entry is filed under its block, so the sweep
    // can only key on the element's own name.
    //
    // ASKED BEFORE IT IS DONE, because this runs on EVERY block write. `BlockIndexMap::retain` walks
    // the bucket and then `shrink`s it, which can reallocate, and paying that per write for a
    // tombstone that is almost never there would be a new cost on the hot path. A find over the
    // rows is bounded by the removals this bucket has seen, against the two whole-bucket block scans
    // the branches above already do, so the common case is cheaper than the scan it replaces.
    let sweep: Option<(u64, u64, u64)> = element_name.as_deref().and_then(|element| {
        shard
            .bucket_index
            .bucket_map
            .get(&routing_bucket)
            .and_then(|bucket| {
                bucket.tombstone_element_block(&entry.object_key, entry.kind, element)
            })
    });
    if let Some(tombstoned_block) = sweep {
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
            bucket
                .block_index
                .retain(
                    &mut shard.bucket_index.block_slab_live,
                    crate::engine::state::StaleCause::Swept,
                    |_, block| {
                    // THE ONE BLOCK THE ROW NAMED, and the deleted flag beside it so a live entry
                    // that happens to sit at that address is never taken: a block is reachable
                    // again once its bytes are reused.
                    !(block.deleted()
                        && crate::engine::state::tombstone_block_key(&block.address)
                            == tombstoned_block)
                });
            touched_buckets.push(routing_bucket);
            classify_bucket_layout_in_place(&mut bucket);
        }
    }
    let mut block_ref_key: u64 = 0;
    // The address carries no object id to be given: the entry derives one from its own terms, so
    // there is no second copy to keep in step.
    let address = entry.address;
    // THE IDENTITY, BOUND BEFORE THE BLOCK TAKES IT, so the handle and the lookup can both be given
    // it once the block has none to read.
    let filed_object_key = Arc::clone(&entry.object_key);
    let block_index = BlockIndex::new(entry.kind, address, entry.dirty, entry.deleted);
    {
        let mut bucket = shard
            .bucket_index
            .bucket_map
            .entry(routing_bucket)
            .or_insert_with(|| BucketNode {
                routing_bucket,
                flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
                ..BucketNode::default()
            });
        let next_flag = bucket.dirty() | dirty;
        bucket.set_dirty(next_flag);
        bucket.set_deleted(false);
        if dirty {
            bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
        }
        bucket.set_in_memory(true);
        bucket.object_index.insert(object_id);
        // A RE-ADD CLEARS THE TOMBSTONE, and this was the one door that did not.
        //
        // Every per-element removal -- `ZSetRemove`, `SetRemove`, `ListPop`, `HashDelete` -- goes
        // through `mark_bucket_index_block_deleted`, which drops the block and files the object id
        // in `deleted_object_index`. Writing the member back files a LIVE block here. Leave the id
        // behind and `object_manager::runtime_report` asks `deleted_object_index.contains` beside
        // that live block, calls the object deleted, and counts its block as a deleted block ref
        // instead of a hot one -- which leaves the shard through the public report as
        // `tombstone_object_count` on a store whose only block is live.
        //
        // The whole-object restate path has always cleared it, one line after the same
        // `object_index.insert` (`sync_bucket_index_object_blocks_with_mode`). The asymmetry was
        // the whole defect; this is the same line, on the per-element door.
        bucket.deleted_object_index.remove(&object_id);
        // The handle the map assigns is what the lookup records, so the two cannot disagree.
        let blocks_before_insert = bucket.block_index.len();
        block_ref_key = bucket.insert_block(
            &filed_object_key,
            block_index.clone(),
            &mut shard.bucket_index.block_slab_live,
        );
        if matches!(replaces, ReplacedBlock::Appended)
            && bucket.block_index.len() > blocks_before_insert
        {
            // This frame is fresh. Any deleted block swept above was already reconciled there.
            classify_bucket_layout_preserving_tombstones(&mut bucket);
        } else {
            classify_bucket_layout_in_place(&mut bucket);
        }
        touched_buckets.push(routing_bucket);
    }
    shard
        .bucket_index
        .insert_object_block_lookup(
            routing_bucket,
            block_ref_key,
            &filed_object_key,
            &block_index,
        );
    // THE HANDLE EXISTS NOW, WHICH IT DID NOT WHEN THIS OBJECT WAS MARKED DIRTY.
    // `mark_object_dirty` asks the lookup for a shared key BEFORE the first block is filed,
    // so the first write to an object always takes the allocating arm. Adopting here, once the
    // lookup holds the handle, turns that second copy of the characters into a refcount bump.
    shard.dirty_objects.adopt_shared_key(&filed_object_key);
    shard.buckets_pending_flag_refresh.extend(touched_buckets);
}

#[cfg(test)]
thread_local! {
    /// Test switch: file a series write by restating the whole live set, as every write that
    /// replaced or trimmed a point did before [`file_series_blocks_after_write`]. The differential
    /// test replays one sequence with this on and off and compares what was stored.
    pub(super) static RESTATE_SERIES_BLOCKS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// File what a series write did to the object's blocks: publish the blocks it wrote and retire
/// the ones it left with no point.
///
/// `vacated` is every address a dropped, replaced or trimmed point held. A restating publish
/// drops all of the object's blocks and files the live ones back -- the object's whole block
/// count, per write, for a write that changed one. This asks the series which of the vacated
/// blocks nobody maps to ([`addresses_no_point_names`]) and removes exactly those, by the handle
/// their identity hashes to. A write that vacated nothing publishes only the new blocks, as a
/// pure append always has.
///
/// WHAT IT FALLS BACK TO. A retired block that is not where its identity says it is filed leaves
/// the index in a state this cannot narrow, so the whole live set is restated -- the old path, for
/// the case the index and the series already disagree.
#[derive(Default)]
struct SeriesGenerationEdits {
    first: Option<(u32, u64)>,
    spill: BTreeMap<u32, u64>,
}

impl SeriesGenerationEdits {
    fn record(&mut self, routing_bucket: u32, generation: u64) {
        match self.first {
            None => self.first = Some((routing_bucket, generation)),
            Some((first_bucket, prior)) if first_bucket == routing_bucket => {
                self.first = Some((first_bucket, prior.max(generation)));
            }
            Some(_) => {
                self.spill.entry(routing_bucket)
                    .and_modify(|prior| *prior = (*prior).max(generation))
                    .or_insert(generation);
            }
        }
    }

    fn for_each(self, mut visit: impl FnMut(u32, u64)) {
        let Self { mut first, spill } = self;
        for (routing_bucket, generation) in spill {
            if let Some((first_bucket, prior)) = first {
                if first_bucket < routing_bucket {
                    first = None;
                    visit(first_bucket, prior);
                }
            }
            visit(routing_bucket, generation);
        }
        if let Some((routing_bucket, generation)) = first {
            visit(routing_bucket, generation);
        }
    }

    fn finish(self, shard: &mut ShardState) {
        self.for_each(|routing_bucket, prior| {
            if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
                bucket.dirty_generation = bucket.dirty_generation.max(prior).saturating_add(1);
            }
        });
    }
}

enum FilingGeneration<'a> {
    Immediate,
    Series(&'a mut SeriesGenerationEdits),
}

impl FilingGeneration<'_> {
    fn changed(&mut self, routing_bucket: u32, bucket: &mut BucketNode, advance: bool) {
        match self {
            Self::Immediate => {
                if advance {
                    bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
                }
            }
            Self::Series(changed) => {
                changed.record(routing_bucket, bucket.dirty_generation);
            }
        }
    }

    fn reload(&mut self, shard: &mut ShardState, shard_id: ShardId, routing_bucket: u32) {
        let prior = match self {
            Self::Immediate => None,
            Self::Series(_) => shard.bucket_index.bucket_map.get(&routing_bucket)
                .map(|bucket| bucket.dirty_generation),
        };
        if reload_released_bucket(shard, shard_id, routing_bucket) {
            if let (Self::Series(changed), Some(prior)) = (self, prior) {
                changed.record(routing_bucket, prior);
            }
        }
    }
}

pub(super) fn file_series_blocks_after_write(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    published: Vec<ElementEntry>,
    vacated: Vec<ElementEntry>,
    dirty: bool,
) {
    // The caller holds the canonical owner exclusively until this complete edit returns.
    // Internal filing cannot publish/capture an intermediate generation. Empty edits allocate
    // no entries; the first bucket stays inline, including repeated touches. Only a second
    // distinct bucket uses spill storage; partial retirement and fallback share this collector.
    if dirty && kind == "feature" {
        super::control_rollup::feature_forget(shard, object_key);
    }
    let mut changed = SeriesGenerationEdits::default();
    file_series_blocks_after_write_inner(
        shard, shard_id, kind, object_key, published, vacated, dirty,
        &mut FilingGeneration::Series(&mut changed),
    );
    changed.finish(shard);
}

fn file_series_blocks_after_write_inner(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    published: Vec<ElementEntry>,
    vacated: Vec<ElementEntry>,
    dirty: bool,
    generation: &mut FilingGeneration<'_>,
) {
    if vacated.is_empty() {
        sync_bucket_index_object_blocks_with_generation(
            shard, shard_id, kind, object_key, published, dirty, false, generation,
        );
        return;
    }
    #[cfg(test)]
    let restate = RESTATE_SERIES_BLOCKS.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let restate = false;
    let retired = {
        let series = shard.objects_of_kind(stored_model_kind(kind)).get(object_key);
        match series {
            Some(series) => super::addresses_no_point_names(series, vacated),
            None => vacated,
        }
    };
    // A removed point can leave its shared block live. That is a real membership edit
    // even when no block needs filing/retirement; the restating path must not acquire
    // an extra epoch merely for refiling that same block. Never mint an empty owner.
    if published.is_empty() && retired.is_empty() {
        let (start, end) = shard.routing_range();
        let routing_bucket = block_routing_bucket(object_key, start, end);
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
            generation.changed(routing_bucket, &mut bucket, false);
        }
    }
    if !restate {
        sync_bucket_index_object_blocks_with_generation(
            shard, shard_id, kind, object_key, published, dirty, false, generation,
        );
        if retire_object_blocks_with_generation(shard, shard_id, kind, object_key, &retired, dirty, generation) {
            return;
        }
    }
    let live_addresses = shard
        .objects_of_kind(stored_model_kind(kind))
        .get(object_key)
        .map(|series| series.addresses().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    sync_bucket_index_object_blocks_with_generation(
        shard, shard_id, kind, object_key, live_addresses, dirty, true, generation,
    );
}

/// Remove the named blocks of one object from the bucket index, and from the object's block refs.
///
/// Returns false, having removed nothing it was not asked to, when a block is not filed where its
/// identity says: the caller restates the live set then.
pub(super) fn retire_object_blocks(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    retired: &[ElementEntry],
    dirty: bool,
) -> bool {
    retire_object_blocks_with_generation(
        shard, shard_id, kind, object_key, retired, dirty, &mut FilingGeneration::Immediate,
    )
}

fn retire_object_blocks_with_generation(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    retired: &[ElementEntry],
    dirty: bool,
    generation: &mut FilingGeneration<'_>,
) -> bool {
    if retired.is_empty() {
        return true;
    }
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let routing_bucket = block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket);
    if !shard.bucket_index.released_buckets.is_empty() {
        generation.reload(shard, shard_id, routing_bucket);
    }
    let entry_kind = stored_model_kind(kind);
    let mut all_found = true;
    for address in retired {
        let handle = crate::engine::state::block_index_handle(
            object_key,
            &BlockIndex::new(entry_kind, address.clone(), false, false),
        );
        let removed = {
            let CoreIndex {
                bucket_map,
                block_slab_live,
                ..
            } = &mut shard.bucket_index;
            match bucket_map.get_mut(&routing_bucket) {
                None => None,
                Some(mut bucket) => {
                    let removed = bucket.block_index.remove(
                        &handle,
                        block_slab_live,
                        crate::engine::state::StaleCause::Overwrite,
                    );
                    if let Some(removed) = &removed {
                        let next_flag = bucket.dirty() | dirty;
                        bucket.set_dirty(next_flag);
                        let next_flag = bucket.block_index.is_empty() && !shard.blockless_owners.contains_key(&routing_bucket);
                        bucket.set_deleted(next_flag);
                        generation.changed(routing_bucket, &mut bucket, dirty);
                        classify_bucket_layout_after_block_removal(&mut bucket, removed);
                    }
                    removed
                }
            }
        };
        if removed.is_none() {
            all_found = false;
            continue;
        }
        shard.bucket_index.remove_object_block_lookup_ref(
            kind,
            object_key,
            None,
            &crate::engine::state::BlockLookupRef {
                routing_bucket,
                block_ref_key: handle,
            },
        );
    }
    shard.buckets_pending_flag_refresh.insert(routing_bucket);
    all_found
}

pub(super) fn sync_bucket_index_object_blocks(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    addresses: Vec<ElementEntry>,
    dirty: bool,
) {
    sync_bucket_index_object_blocks_with_mode(shard, shard_id, kind, object_key, addresses, dirty, true)
}

/// Publish blocks for an object into the bucket index.
///
/// `replace_existing` is the whole cost of this function. With it true the object's blocks are
/// dropped and rebuilt from `addresses`, which is the only way to express "the live set is
/// exactly this" -- and it costs the object's whole block count on every call, however few blocks
/// the write actually touched.
///
/// A pure APPEND does not need that. Nothing was removed, and the blocks already filed are still
/// correct, so publishing only the new addresses leaves the index in the same state for a
/// fraction of the work. Callers may pass false ONLY when both hold:
///
///   * nothing was evicted (a trim that dropped points must re-state the live set), and
///   * no appended key REPLACED an existing one (a replacement must drop the superseded block,
///     or the object would carry two entries for one key).
///
/// Both are decidable at the call site: `BTreeMap::insert` reports the value it displaced, and
/// the trim reports whether it removed anything.
pub(super) fn sync_bucket_index_object_blocks_with_mode(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    addresses: Vec<ElementEntry>,
    dirty: bool,
    replace_existing: bool,
) {
    sync_bucket_index_object_blocks_with_generation(
        shard, shard_id, kind, object_key, addresses, dirty, replace_existing,
        &mut FilingGeneration::Immediate,
    );
}

fn sync_bucket_index_object_blocks_with_generation(
    shard: &mut ShardState,
    shard_id: ShardId,
    kind: &str,
    object_key: &str,
    addresses: Vec<ElementEntry>,
    dirty: bool,
    replace_existing: bool,
    generation: &mut FilingGeneration<'_>,
) {
    // THE FEATURE NUMERIC VIEW DIES HERE, AND IT IS HERE BECAUSE THIS IS THE CHOKE POINT.
    //
    // `feature_values` is a derived numeric view of a feature series, folded once and then served
    // by the rollup ladder. Its own staleness test compares the view's LENGTH against the series'
    // length, and nothing on the write path invalidated it, so a length test was standing in for
    // "did the contents change". It cannot see two changes that matter:
    //
    //   * an append that REPLACES the value at an instant already present -- same length;
    //   * an append of P points to a series AT ITS BOUND, which trims P -- same length, and
    //     **that is the steady state of every bounded series**, which is what a bound is for.
    //
    // So a long sequence at its bound served the sum it held the first time it was ever queried,
    // for as long as it stayed at its bound. A wrong answer, not a slow one.
    //
    // WHY THE INVALIDATION IS HERE RATHER THAN IN THE FOUR WRITE ARMS. Every feature write arm --
    // append, append-with-policy, replace-range, sequence-add -- finishes by publishing its blocks
    // through this function, as does the apply path that replays them. Four call sites is four
    // chances for the fifth arm to forget, and a forgotten one is a wrong answer served quickly,
    // which is the defect being removed. One site that every writer must pass cannot be forgotten.
    //
    // THE COST IS A REBUILD PER WRITTEN KEY, AND IT IS THE RIGHT TRADE ONLY BECAUSE IT IS EXACT.
    // Dropping the view costs the next aggregate query on that key a fold of the retained series,
    // which is what the ungated path pays anyway; the ladder still wins on repeated queries with
    // no write between them. Keeping the win on write-then-query means MAINTAINING the view from
    // the values the write already holds, which is the sibling counter path's design and a
    // separate change -- it has to be right at every arm, and this does not.
    if dirty && kind == "feature" {
        super::control_rollup::feature_forget(shard, object_key);
    }
    let mut touched_buckets = BTreeSet::new();
    let mut removed_any = false;
    // Read before the first `&mut` borrow of the index below, and for the same reason as the
    // upsert: this site PLACES. What it REMOVES is decided by `object_block_refs` and by the
    // bucket map itself -- where the blocks actually are -- so narrowing this cannot drop one.
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
    let mut placement_routing_bucket = None;
    let mut placement_object_id = None;
    // Same reason as `upsert_bucket_index_block_with`: publish into a released bucket and the node
    // is left half-resident. Reload every bucket these addresses land in first.
    if !shard.bucket_index.released_buckets.is_empty() {
        // One bucket, not a set gathered from the addresses: every address published here belongs
        // to ONE object key, so they all land in the key's bucket. The set was a set of one.
        let landing = [*placement_routing_bucket.get_or_insert_with(|| {
            block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket)
        })];
        for routing_bucket in landing {
            generation.reload(shard, shard_id, routing_bucket);
        }
    }
    // TWO QUESTIONS WERE BEING ANSWERED BY ONE FLAG, AND ONLY ONE OF THEM SURVIVES.
    //
    // `lookup_needs_establishing` decided THREE unrelated things: which buckets this call visits,
    // whether it files the blocks it places, and whether to rebuild the whole shard's lookup at the
    // end. That is the same defect as the single `Option` in `refresh_one_bucket_runtime_flags` --
    // one parameter standing for a source and a decision at once -- and it would be a poor trade
    // to leave it standing in the commit that removes its last consumer.
    //
    // WHAT IS LEFT IS THE TARGETING QUESTION, AND IT KEEPS THE OLD CONDITION under its own name:
    // can the lookup be trusted to say which buckets hold this object's blocks? When it cannot,
    // every bucket is visited, which is what it always did. The filing question is answered
    // unconditionally below, because this call holds the identity of every block it places.
    //
    // THE REF TOTAL IS PART OF THE CONDITION AND IS ALREADY DEAD AS A DISJUNCT. Only a rebuild
    // could lift it from `None`, and no construction route leaves it there: `impl Default for
    // CoreIndex` starts it at `Some(0)` and the decoder assigns `Some(0)` before it files. It is
    // kept in the expression because the claim belongs where the condition is read, not because
    // it can still be true.
    let lookup_can_target = !(shard.bucket_index.names_no_object_blocks()
        || shard.bucket_index.object_element_name_block_refs.is_none());
    // WHETHER this call dropped any block of this object, so the lookup can be corrected for it
    // instead of being rebuilt from every block in the shard.
    //
    // A `bool` RATHER THAN A SET OF ELEMENT NAMES. This was `BTreeSet<Option<Arc<str>>>`, and
    // the only value ever inserted was `None` -- which the comment at the insert site already
    // said outright: the set recorded "WHETHER anything was dropped for this object rather than
    // how many names were". A set holding at most one `None` drives at most one un-filing call,
    // and so does this flag, so the behaviour is identical while the type stops claiming a
    // per-element-name index the lookup has never been able to express -- see `names_the_only_slot`,
    // which answers `false` for every named element name by design.
    let mut dropped_a_block_of_this_object = false;
    // THE ID THIS CALL SUPERSEDES IS NO LONGER COLLECTED HERE, because a delta over it was the
    // wrong shape: the membership a removal can change is not limited to what the removal caused.
    // See [`repair_object_index_against_its_blocks`].
    // TARGETING, THE ONE QUESTION THE FLAG STILL ANSWERS. A lookup that cannot be trusted
    // cannot narrow the walk, so the walk is every bucket -- exactly as before.
    // AN ADDITIVE PUBLISH NEVER READS THIS SET, so it is not built. The sweep below opens with
    // `if !replace_existing { break; }` -- it supersedes nothing, so there is nothing to drop --
    // and the set it would have swept costs the object's ENTIRE ref list to build: every ref
    // iterated to collect its routing bucket, for a set that collapses to one element because
    // every block of an object lands in its key's bucket. This function says exactly that at its
    // other bucket-deriving site: "every address published here belongs to ONE object key, so
    // they all land in the key's bucket. The set was a set of one."
    //
    // No bytes -- one element is one node -- but O(the object's blocks) of work on every append,
    // which is the same shape as the ref-list copy that
    // `push_object_dirty_onto_its_existing_blocks` used to make, on the same write path.
    let target_buckets = if !replace_existing {
        BTreeSet::new()
    } else if !lookup_can_target {
        shard
            .bucket_index
            .bucket_map
            .keys()
            .copied()
            .collect::<BTreeSet<_>>()
    } else {
        shard
            .bucket_index
            .object_block_refs(kind, object_key)
            .map(|block_refs| {
                block_refs
                    .iter()
                    .map(|block_ref| block_ref.routing_bucket)
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default()
    };
    // The additive case is now expressed by the set being EMPTY rather than by leaving on the
    // first iteration, so the condition lives where the cost does. An additive publish reaches
    // this loop with nothing to iterate; nothing already filed is disturbed, exactly as before.
    for routing_bucket in target_buckets {
        let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
            continue;
        };
        // NAMED BEFORE THE MUTATION, for the reason at `state::block_identities_in`.
        //
        // THIS BUCKET'S BLOCKS ARE ALL IT NAMES. The projection below reads `(routing_bucket,
        // handle)` for the blocks of ONE bucket, and an inversion restricted to that bucket holds
        // exactly those positions, so the names are the same. Built over the whole shard it grew
        // two hash maps to the shard's block count on every restating write and dropped them: at
        // 2,000 context nodes one event write allocated about 606 KB for it.
        let names = crate::engine::state::block_identities_in(
            &bucket,
            &crate::engine::state::BlockKeysByPosition::from_homes_for_bucket(
                &shard.bucket_index.objects,
                &shard.bucket_index.object_block_lookup,
            &shard.bucket_index.hashes,
            &shard.bucket_index.sets,
            &shard.bucket_index.zsets,
            &shard.bucket_index.lists,
                routing_bucket,
            ),
        );
        let before = bucket.block_index.len();
        bucket.block_index.retain(
            &mut shard.bucket_index.block_slab_live,
            crate::engine::state::StaleCause::Overwrite,
            |handle, block| {
            // `object_key` IS THIS FUNCTION'S ARGUMENT, so the comparison is against the same
            // characters it always was -- read from beside the block rather than off it.
            let matches_object = block.model_id().as_str() == kind
                && names.get(handle).is_some_and(|beside| &**beside == object_key);
            if matches_object {
                // WHAT THIS RECORDS IS "SOMETHING WENT", NOT "WHICH NAME WENT".
                //
                // The predecessor collected `block.element_name` so the un-filing below could run
                // once per distinct name dropped. Every entry's element name was `None` before that
                // field was removed, so the collection already held either nothing or the single
                // value `None`, and the un-filing already ran at most once per bucket sweep. This
                // flag is that same fact with the element-name-shaped container retired.
                dropped_a_block_of_this_object = true;
            }
            !matches_object
        });
        if bucket.block_index.len() != before {
            removed_any = true;
            touched_buckets.insert(routing_bucket);
            let next_flag = bucket.dirty() | dirty;
            bucket.set_dirty(next_flag);
            let next_flag = bucket.block_index.is_empty() && !shard.blockless_owners.contains_key(&routing_bucket);
            bucket.set_deleted(next_flag);
            generation.changed(routing_bucket, &mut bucket, dirty);
            let next_flag = !bucket.block_index.is_empty();
            bucket.set_in_memory(next_flag);
            // THE REPAIR AT THE REMOVAL SITE. A delta over the id this call superseded stood
            // here and was wrong; `repair_object_index_against_its_blocks` carries the measurement
            // that says so. The pass is over this bucket's own blocks, which this loop is already
            // walking, and it asks for no whole-shard inversion.
            repair_object_index_against_its_blocks(shard_id, &mut bucket, &names);
            classify_bucket_layout_in_place(&mut bucket);
        }
    }

    // UN-FILED WITHOUT ASKING WHETHER THE LOOKUP CAN BE TARGETED. Only this object's own entries
    // were dropped above, so only they need correcting -- and correcting an entry the lookup does
    // not hold is a no-op, which is why this needs no targeting condition once the filing below
    // has none. Filing and un-filing are one obligation: a call that files what it places must
    // un-file what it drops.
    if dropped_a_block_of_this_object {
        // `None` IS THE ACCEPTED CASE HERE, NOT A REFUSED ONE -- which is the whole reason this
        // call cannot simply be deleted as element-name-shaped dead work. The predecessor passed
        // `element_name.as_deref()` over a collection holding only `None`, and
        // `names_the_only_slot(None)` is TRUE, so the un-filing ran then and runs now. Reading
        // that guard on its own suggests the opposite; the value the caller passes is what
        // decides, and dropping this would leave the lookup naming blocks just removed.
        shard.bucket_index.remove_object_block_lookup_entry(kind, object_key, None);
    }

    let mut unique_addresses = BTreeMap::<
        (u64, u64, u64, Option<u64>, Option<u64>),
        ElementEntry,
    >::new();
    for address in addresses {
        unique_addresses.insert(block_physical_identity_key(&address), address);
    }

    // Hoisted: neither changes across iterations, and each cost a String plus an Arc that copies
    // it -- four allocations per address published, for two values. Cloning an Arc is a refcount
    // bump.
    //
    // AND BORROWED FROM THE INDEX BEFORE IT IS MINTED. Hoisting took this from one allocation per
    // address to one per call; asking the index first takes the common case to NONE. This site is
    // why `how_many_allocations_the_block_index_itself_holds` measured two allocations rather than
    // one after the upsert path started borrowing: six kinds shared and `string` did not, because
    // it arrives through here and this line minted unconditionally.
    //
    // Own kind first, which is the cheap lookup and the common case, then any other kind, which
    // is bounded by the KIND count and not by the object count.
    let object_key_arc: Arc<str> = shard
        .bucket_index
        .shared_object_key(kind, object_key)
        .or_else(|| {
            shard
                .bucket_index
                .any_shared_object_key(object_key)
        })
        .unwrap_or_else(|| Arc::from(object_key));
    let entry_kind = stored_model_kind(kind);
    for address in unique_addresses.into_values() {
        let routing_bucket = *placement_routing_bucket.get_or_insert_with(|| {
            block_routing_bucket(object_key, start_routing_bucket, end_routing_bucket)
        });
        let object_id = *placement_object_id
            .get_or_insert_with(|| stable_block_object_id(shard_id, kind, object_key));
        let entry = LiveBlockEntry {
            object_key: Arc::clone(&object_key_arc),
            kind: entry_kind,
            element_name: None,
            log_backed: address.block_id().is_none(),
            address,
            // Filed dirty into an object that is already marked dirty, as `upsert_bucket_index_block_inner`
            // does: a repeat mark skips the walk over the object's blocks.
            dirty: dirty || shard.dirty_objects.contains(object_key),
            deleted: false,
            // Where this publish is about to file it, computed five lines up.
            filed_routing_bucket: routing_bucket,
            filing_is_known: true,
        };
        let mut bucket = shard
            .bucket_index
            .bucket_map
            .entry(routing_bucket)
            .or_insert_with(|| BucketNode {
                routing_bucket,
                flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
                ..BucketNode::default()
            });
        let next_flag = bucket.dirty() | dirty;
        bucket.set_dirty(next_flag);
        bucket.set_deleted(false);
        let advance = dirty || touched_buckets.insert(routing_bucket);
        // The edit collector observes every filed address, independently of the
        // legacy cleanup set's short-circuit and the external caller's epoch rule.
        generation.changed(routing_bucket, &mut bucket, advance);
        bucket.set_meta_loaded(true);
        bucket.set_loading(false);
        bucket.set_in_memory(true);
        bucket.object_index.insert(object_id);
        bucket.deleted_object_index.remove(&object_id);
        let mut block_ref_key: u64 = 0;
        // THE IDENTITY, BOUND BEFORE THE BLOCK TAKES IT, so the handle and the lookup can both
        // be given it once the block has none.
        let filed_object_key = Arc::clone(&entry.object_key);
        let block = BlockIndex::new(entry.kind, {
                let mut address = entry.address;
                    address
            }, entry.dirty, entry.deleted);
        // The map assigns the handle; the lookup records the same one.
        let block_ref_key = bucket.insert_block(
            &filed_object_key,
            block.clone(),
            &mut shard.bucket_index.block_slab_live,
        );
        // `object_index` was just given this object id above, so the set is already correct and only
        // the label needs re-deriving. `update_bucket_layout` would rebuild the set by walking every
        // block in the bucket -- once per address published, which is what made a write cost the
        // whole object rather than the part of it being written.
        classify_bucket_layout_in_place(&mut bucket);
        drop(bucket);
        // The bucket borrow has to end before the lookup, which borrows the index itself.
        // FILED AS IT IS PLACED, WHICH IS THE WHOLE OF THIS CHANGE.
        //
        // This was skipped whenever the lookup was being established, and a whole-shard rebuild at
        // the end of the call filed it instead. The identity is right here -- `filed_object_key`,
        // bound before the block took it -- so the rebuild was recovering, by walking every block
        // in the shard, what this line already knows.
        {
            shard
                .bucket_index
                .insert_object_block_lookup(
                    routing_bucket,
                    block_ref_key,
                    &filed_object_key,
                    &block,
                );
        }
    }

    // Drop buckets this call emptied -- BY NAME, not by walking the map.
    //
    // This was `bucket_map.retain(..)`, which is O(buckets) and ran on every write because
    // `dirty` is true for one. At the default routing-slot range every key gets its own slot, so
    // the map holds one bucket per record and the walk is O(corpus) per command: measured at
    // 94.2% of the datanode's self time under a message-ingest profile, and an 8-hour run
    // degraded from 7 ms to 105 ms per message as `corpus^0.96` -- linear per write, quadratic
    // overall.
    //
    // Only a bucket whose `block_index` actually shrank above can have newly become empty, and
    // that set is `touched_buckets`. Buckets the publish loop inserted into gained a block, and
    // buckets this call never opened are unchanged. So the same buckets are removed, without
    // reading the ones that cannot have changed.
    if removed_any {
        for routing_bucket in &touched_buckets {
            let now_empty = shard
                .bucket_index
                .bucket_map
                .get(routing_bucket)
                .is_some_and(|bucket| {
                    bucket.block_index.is_empty() && bucket.object_index.is_empty()
                });
            if now_empty {
                shard.bucket_index.bucket_map.remove(routing_bucket);
            }
        }
    }
    // THE WHOLE-SHARD REBUILD THAT STOOD HERE IS GONE, AND THE PATH FILES AS IT PLACES.
    //
    // # IT WAS NOT A RARE WINDOW, WHICH IS WHY DELETING IT NEEDED THE FILING FIRST
    //
    // `lookup_needs_establishing` was taken on 32 of the 33 tests that enter this function,
    // measured by replacing this branch with a panic and running it over exactly the named set an
    // entry-side denominator produced. It is NOT the decode-then-rebuild window: the decoder files
    // as it decodes and `Default` starts the ref total established, so what is left is
    // `is_empty()` -- a FRESH INDEX ON ITS FIRST WRITE. The common case, not an exotic one.
    //
    // So this could not be deleted on an unreachability claim. What makes it unnecessary is that
    // the blocks this call places are now filed by this call.
    //
    // # AND THE AGREEMENT IS CHECKED WHERE THE REBUILD USED TO RUN
    //
    // Scoped to the case the rebuild existed for -- a lookup that could not be trusted to target
    // -- so an established index pays nothing for it. It compares the lookup against every live
    // block in the shard, which is the postcondition the rebuild used to deliver by construction.
    // The debug verification that stood here is spent with its scaffold -- see `engine_storage_state.rs`.
    let _ = lookup_can_target;
}

/// The label a bucket wears, from how many objects it holds and how many blocks are resident.
///
/// EMPTY IS ABOUT OBJECTS, NOT BLOCKS. A bucket with no resident blocks is not thereby empty: a
/// RELEASED bucket is exactly that shape -- `release_bucket_blocks` clears `block_index` and
/// deliberately keeps `object_index`, which is the only thing distinguishing a released bucket
/// from one that genuinely holds nothing -- and a bucket whose blocks live only in the model maps
/// is still holding every object it held before.
///
/// A zero block count used to answer `Empty` for two or more objects while answering
/// `SingleObject` for exactly one, so the two halves of the same question disagreed: one
/// released bucket reported what it held and the next reported nothing. `Empty` is also the
/// derive default, so the mislabel also made a populated bucket read as one nothing had ever
/// classified. The block count now only chooses BETWEEN the non-empty labels, and the object
/// count alone decides whether the bucket is empty at all.
pub(super) fn classify_bucket_layout(object_count: usize, block_ref_count: usize) -> BucketLayoutState {
    match (object_count, block_ref_count) {
        (0, _) => BucketLayoutState::Empty,
        (1, 0) => BucketLayoutState::SingleObject,
        (1, 1) => BucketLayoutState::SingleBlockObject,
        (1, _) => BucketLayoutState::MultiBlockObject,
        _ => BucketLayoutState::MultiObject,
    }
}

pub(super) fn bucket_layout_name(layout: BucketLayoutState) -> &'static str {
    match layout {
        BucketLayoutState::Empty => "empty",
        BucketLayoutState::SingleObject => "single_object",
        BucketLayoutState::SingleBlockObject => "single_block_object",
        BucketLayoutState::MultiBlockObject => "multi_block_object",
        BucketLayoutState::MultiObject => "multi_object",
    }
}

/// Re-derive only the layout label, taking `object_index` as already correct.
///
/// `update_bucket_layout` rebuilds that set by scanning every block in the bucket. On the write
/// path the scan is redundant: an insert has just added its object id and a removal has just
/// dropped one, so the scan re-derives what is already stored -- and being the last pass without
/// a short-circuit, it is the whole of what makes a write cost more as the store grows.
///
/// `bucket_object_index_already_matches_a_from_scratch_recompute` holds that invariant across
/// inserts, superseding overwrites, expiries and deletes. Reconstruct paths, which build
/// `bucket_map` from block entries where nothing maintained the set, keep the full rebuild.
pub(super) fn classify_bucket_layout_in_place(bucket: &mut BucketNode) {
    // Reconcile when a mutation can orphan a marker. Live-only additions/removals use the
    // narrower layout update below: they cannot invalidate an already-reconciled deleted row.
    bucket.reconcile_tombstone_elements();
    #[cfg(test)]
    TOMBSTONE_LAYOUT_PASSES.with(|count| count.set(count.get() + 1));
    classify_bucket_layout_preserving_tombstones(bucket);
}

// Only for mutations that leave every existing tombstone's deleted block present.
fn classify_bucket_layout_preserving_tombstones(bucket: &mut BucketNode) {
    bucket.layout = classify_bucket_layout(bucket.object_index.object_count(), bucket.block_index.len());
}

pub(super) fn classify_bucket_layout_after_block_removal(bucket: &mut BucketNode, removed: &BlockIndex) {
    if removed.deleted() {
        classify_bucket_layout_in_place(bucket);
    } else {
        // Removing a live block cannot orphan a row that names a deleted block.
        classify_bucket_layout_preserving_tombstones(bucket);
    }
}

#[cfg(test)]
thread_local! {
    static TOMBSTONE_LAYOUT_PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "live_block_layout_tests.rs"]
mod live_block_layout_tests;

/// Blocks visited by `update_bucket_layout`, attributed to the CALL SITE that asked for it.
///
/// The visit counter lives inside the function, so it reports how much work was done and not who
/// caused it -- and with ten callers that is the difference between a fix and a guess. Two guesses
/// were spent on the wrong site before this existed: the per-insert rebuild (fixing it moved the
/// counter by exactly zero) and narrowing the rebuild's bucket range (the range is only a hashing
/// input; the function walks the whole shard regardless).
///
/// Only written under `#[cfg(test)]` -- it takes a lock, and `update_bucket_layout` is on a write
/// path.
pub mod layout_by_caller {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    pub(super) static LAYOUT_BY_CALLER: Mutex<Option<BTreeMap<String, u64>>> = Mutex::new(None);

    #[cfg(test)]
    pub(super) fn note(caller: &std::panic::Location<'static>, blocks: usize) {
        let mut guard = LAYOUT_BY_CALLER.lock().expect("layout caller tally poisoned");
        *guard
            .get_or_insert_with(BTreeMap::new)
            .entry(format!("{}:{}", caller.file(), caller.line()))
            .or_insert(0) += blocks as u64;
    }

    pub fn reset() {
        *LAYOUT_BY_CALLER.lock().expect("layout caller tally poisoned") = Some(BTreeMap::new());
    }

    /// Call sites and the blocks each has caused to be visited, largest first.
    pub fn snapshot() -> Vec<(String, u64)> {
        let guard = LAYOUT_BY_CALLER.lock().expect("layout caller tally poisoned");
        let mut rows: Vec<(String, u64)> = guard
            .as_ref()
            .map(|map| map.iter().map(|(k, v)| (k.clone(), *v)).collect())
            .unwrap_or_default();
        rows.sort_by(|a, b| b.1.cmp(&a.1));
        rows
    }
}

// `Location::caller()` in a function that is not `#[track_caller]` returns the location of the
// `caller()` call itself, so the by-caller breakdown below reported this one line for all ten
// callers -- it looked like attribution and was not. Applied only under `cfg(test)`, because the
// attribute adds a hidden location argument at every call site and this is a write path.
#[cfg_attr(test, track_caller)]
/// Rebuild one bucket's live-object set from the identity held BESIDE each block, then classify.
///
/// THE SHARD IS A PARAMETER BECAUSE THE SET IS DERIVED PER BLOCK. A block's object id is
/// `stable_block_object_id(shard, kind, key)`, so this cannot be done without a shard and must not
/// be done with a guessed one -- a zero derives a well-formed id belonging to a different shard.
///
/// AND THE KEY IS NO LONGER TAKEN FROM THE BLOCK. The entry is losing the only copy it held, so the
/// walk asks the structure beside a live block instead: `object_block_lookup`, inverted by the
/// `(routing_bucket, handle)` the block is filed under. [`BlockKeysByPosition`] is that inversion,
/// and it is HOISTED BY THE CALLER rather than built here -- building it is O(block refs), which is
/// the order of a whole-shard pass and not of one bucket. Every caller that reaches this function
/// is making such a pass. A caller holding one bucket on a targeted path must not build one; the
/// two doors below are what it reaches instead.
///
/// # WHEN `object_index` IS PRUNED, WHICH IS THE WHOLE OF WHAT THIS CHANGE MOVES
///
/// EXACTLY WHEN EVERY LIVE BLOCK IN THE BUCKET HAS AN IDENTITY BESIDE IT, and otherwise not at all.
/// A derived set that is missing blocks is not a smaller answer to the same question, it is a WRONG
/// one: [`reconcile_object_index_with_live_blocks`] reads the absence of an id as "no live block
/// names this object" and would drop an id whose object is still live. So a bucket holding even one
/// unnamed live block reclassifies from the set the mutation sites already maintain, and prunes
/// nothing.
///
/// THAT STATE HAS EXACTLY ONE CAUSE and it is named rather than tolerated: the window between a
/// decode and the rebuild that fills the lookup, in which no block has anything beside it. The
/// refusal below asserts that, which is the difference between a skip with a reason and a skip that
/// hides the one case this move would break.
///
/// AND THE PRUNING A REMOVAL OWES IS NOT TAKEN HERE ANY MORE. The three sites that drop an object's
/// blocks call [`repair_object_index_against_its_blocks`] instead, which reconciles the ONE bucket
/// they are holding against its own live blocks and asks for no inversion. It was briefly a delta
/// over the ids a removal had dropped; that was wrong, and the measurement that says so is on it.
///
/// A caller that genuinely has no shard uses [`classify_bucket_layout_in_place`] instead, which
/// takes `object_index` as already correct. That function is also what the write path uses to skip
/// this rescan, so the two reasons for not rebuilding -- cannot, and need not -- share one
/// implementation; a second name for the identical body was briefly added here and removed again.
///
/// # THE MEASUREMENT THAT REFUSED AN EARLIER ATTEMPT, AND WHY IT DOES NOT PRICE THIS ONE
///
/// An earlier version asked the bucket for the ids it ALREADY held rather than deriving them, on
/// the reasoning that the function had no shard. That kept every id for as long as any block in the
/// bucket was live, so an object whose last block was deleted was never dropped BY ANYTHING:
/// `object_index` grew monotonically, the count fed to `classify_bucket_layout` was wrong, and the
/// collect grew with the corpus. Measured on the allocation probe, `SetAdd` went from 5,784 ->
/// 5,785 bytes (1.00x flat) across a sixteen-fold corpus to 5,723 -> 9,631 (1.68x). A width pin
/// could not have found that and neither could a compile; the scaling control did.
///
/// WHAT THAT FIGURE PRICED WAS THE ABSENT PRUNING, NOT THE ABSENT DERIVE, which is why it is not a
/// measurement of this change. Here the pruning is MOVED rather than dropped: a removal prunes the
/// object it removed, and a pass that can name every live block reconciles the whole set. There is
/// no site at which an id outlives its last live block, so the monotonic growth that figure
/// measured has no mechanism here. The scaling control is still the only thing that can confirm
/// that, and it is what has to be re-read before this paragraph is believed a second time.
pub(super) fn update_bucket_layout(
    shard_id: ShardId,
    bucket: &mut BucketNode,
    keys: &crate::engine::state::BlockKeysByPosition<'_>,
) {
    note_site(&bucket_visit_sites::LAYOUT, bucket.block_index.len());
    // Tests only: this takes a lock, and `update_bucket_layout` is on a write path. It exists
    // because the visit counter lives INSIDE this function and so reports how much work happened
    // without saying who asked for it -- with ten callers, that was the difference between a fix
    // and a guess.
    #[cfg(test)]
    layout_by_caller::note(std::panic::Location::caller(), bucket.block_index.len());
    // Read out before the walk: the inversion is keyed by position, and a position is
    // `(routing_bucket, handle)` -- the bucket half is a property of the node, not of the block.
    let routing_bucket = bucket.routing_bucket;
    let mut live_blocks_with_no_identity = 0usize;
    let live_object_ids: BTreeSet<u64> = bucket
        .block_index
        .iter()
        .filter(|(_, block)| !block.deleted())
        .filter_map(|(handle, _)| {
            let named = keys.live_identity(routing_bucket, *handle);
            if named.is_none() {
                // COUNTED, NOT SHRUGGED AT. The count is what decides below whether this set is
                // an answer at all, so a missing source cannot be absorbed into a smaller one.
                live_blocks_with_no_identity += 1;
            }
            named
        })
        .map(|(model_id, object_key)| {
            crate::engine::hashing::stable_block_object_id(shard_id, model_id, object_key)
        })
        .collect();
    if live_blocks_with_no_identity == 0 {
        // THE TIE BACK TO THE ENTRY'S OWN COPY, FOR AS LONG AS THE ENTRY STILL HOLDS ONE.
        //
        // This is the scaffold that makes the whole suite a check on the MOVE rather than on the
        // compile: every call through here compares the set derived from beside the blocks against
        // the set derived from the blocks themselves. IT HAS GONE WITH THE FIELD, exactly as the
        // sentence above it said it would: there is nothing left to compare, because the blocks
        // hold no identity of their own to derive a second set from.
        //
        // WHAT IT CAUGHT, so the next reader knows what is no longer caught: a caller whose
        // hoisted inversion does not cover the bucket it is handed. That now shows up as a block
        // the inversion cannot name, which `block_identities_in` omits -- so the failure mode moved
        // from a set disagreement to a short set, and the guard that would see it is a count on
        // the caller's side rather than an equality here.
        reconcile_object_index_with_live_blocks(bucket, &live_object_ids);
    } else {
        debug_assert!(
            keys.names_no_position(),
            "bucket {routing_bucket} holds {live_blocks_with_no_identity} live block(s) with no \
             identity beside them while the inversion DOES name positions, so this is not the \
             decode-then-rebuild window and the object list is being left alone for the wrong \
             reason"
        );
    }
    // AND THE TOMBSTONE ROWS, BY THE SAME RULE AS THE OBJECT LIST ABOVE: derived back from
    // the blocks, here, rather than at each mutation site.
    bucket.reconcile_tombstone_elements();
    bucket.layout = classify_bucket_layout(bucket.object_index.object_count(), bucket.block_index.len());
}

/// The same step for a caller that ALREADY KNOWS its bucket's live object ids.
///
/// A RECONSTRUCT THAT FILES ITS OWN BLOCKS HAS THE IDENTITY IN HAND, and has no inversion to ask:
/// `rebuild_bucket_first_index` reads every entry out of the model maps, where the key lives, and
/// derives the id before it builds the block. Sending it through the derive above would invert a
/// whole shard's lookup to recover what the caller is already carrying -- and would recover
/// nothing, because a reconstruct's lookup is not built until it has finished.
///
/// ONE BODY WITH THE DERIVE ABOVE, so the three arms of the reconcile and the tombstone-row
/// reconciliation beside them cannot come to mean different things on the two paths.
pub(super) fn update_bucket_layout_with_live_objects(
    bucket: &mut BucketNode,
    live_object_ids: &BTreeSet<u64>,
) {
    note_site(&bucket_visit_sites::LAYOUT, bucket.block_index.len());
    #[cfg(test)]
    layout_by_caller::note(std::panic::Location::caller(), bucket.block_index.len());
    reconcile_object_index_with_live_blocks(bucket, live_object_ids);
    bucket.reconcile_tombstone_elements();
    bucket.layout = classify_bucket_layout(bucket.object_index.object_count(), bucket.block_index.len());
}

/// WHAT A REMOVAL OWES THE OBJECT LIST: A REPAIR OF THE BUCKET IT HOLDS, NOT A DELTA.
///
/// # THE DELTA THAT STOOD HERE WAS WRONG, AND ITS OWN SCAFFOLD IS WHAT SAID SO
///
/// It removed exactly the ids whose blocks the call had dropped, on the argument that no other
/// object's blocks had changed so no other id's membership could have. That argument is sound about
/// THIS CALL and it is not the whole claim: `reconcile_object_index_with_live_blocks` removed every
/// held id that no live block named -- a REPAIR -- so drift that existed before the call was
/// silently fixed by it, and a delta cannot fix what it did not cause.
///
/// MEASURED, by the assertion that shipped beside the delta rather than by reasoning:
/// `dirty_bucket_count_matches_the_unshortened_scan` and
/// `dirty_objects_versus_the_blocks_own_dirty_flags` both drive a `StringSet` and then a
/// `CommonDelete`, and both reddened with the bucket and both id sets -- bucket 50 holding
/// `{9978707636403695476, 11659942300020297180}` where its live blocks named only the second, and
/// bucket 7 the same shape. The drift is real and it has a source: a delete that empties a bucket
/// keeps the deleted object's id deliberately (see `engine.rs`'s resident delete path, where that
/// is how a tombstone comes to be reported at all), the bucket is later re-populated, and the write
/// path reclassifies in place without reconciling -- so the stale id sits there until something
/// repairs the set.
///
/// # AND THE REPAIR IS NOT THE PASS THAT WAS REMOVED
///
/// Worth stating because the two are easy to confuse. `update_bucket_layout` only ever walked the
/// bucket it was GIVEN; what was expensive at a removal site was never that walk but the O(block
/// refs) inversion the derive needs once the identity leaves the entry. So reconciling this
/// bucket's set against this bucket's own live blocks costs one pass over blocks the caller is
/// already walking, reproduces the previous semantics exactly, and asks for no inversion.
///
/// EXACTLY THE PREVIOUS SEMANTICS, line for line: the old call was derive, reconcile, reconcile the
/// tombstone rows, classify. This is the first two, and [`classify_bucket_layout_in_place`] beside
/// it at every call site is the last two -- including the visit counters, so nothing reading them
/// sees a site stop reporting.
///
/// THE EARLY RETURN ON AN EMPTIED BUCKET IS KEPT, inside the reconcile where it already lives. That
/// arm is what makes the deliberate retention above work, and a repair that cleared it would drop
/// the tombstone the object manager is meant to report.
///
/// # WHAT THIS STILL READS, AND WHAT THAT COSTS THE NEXT STEP
///
/// `block.object_key`, once per live block. The three sites it serves therefore keep three of the
/// identity reads this leg is removing, and they are the removal step's problem rather than this
/// one's: a removal site needs an identity for its OWN bucket's live blocks, which is a narrower
/// question than the whole-shard inversion and is not answered here.
#[cfg_attr(test, track_caller)]
/// THE IDENTITIES ARRIVE AS A PARAMETER, because the blocks cannot be asked any more.
///
/// It read each live block's object key off the entry. Its three callers all hold the per-bucket
/// projection already -- two of them built it for their own `retain` -- so this takes it rather
/// than inverting a whole shard's lookup to recover what the caller is already carrying.
///
/// A BLOCK THE PROJECTION DOES NOT NAME CONTRIBUTES NO ID, which is the conservative direction: the
/// reconcile then does not claim an object this bucket cannot be shown to hold.
pub(super) fn repair_object_index_against_its_blocks(
    shard_id: ShardId,
    bucket: &mut BucketNode,
    names: &std::collections::HashMap<u64, Arc<str>>,
) {
    note_site(&bucket_visit_sites::LAYOUT, bucket.block_index.len());
    #[cfg(test)]
    layout_by_caller::note(std::panic::Location::caller(), bucket.block_index.len());
    let live_object_ids: BTreeSet<u64> = bucket
        .block_index
        .iter()
        .filter(|(_, block)| !block.deleted())
        .filter_map(|(handle, block)| {
            names.get(handle).map(|beside| block.object_id(shard_id, beside))
        })
        .collect();
    reconcile_object_index_with_live_blocks(bucket, &live_object_ids);
    // THE RECONCILE'S POSTCONDITION, ASSERTED -- AND IT IS NOT A RESTATEMENT OF THE LINE ABOVE.
    //
    // What it checks is that `ObjectIndex` actually REALIZES the set the reconcile asked for. That
    // type is a slot array whose positions are durable, `insert` hands out slots and `remove`
    // leaves holes, and this branch keeps a record of what a mis-indexed slot costs -- so "the
    // reconcile was called" and "the bucket now names these objects" are two claims and this is
    // the second.
    //
    // SCOPED TO A BUCKET THAT STILL HOLDS BLOCKS, which is the reconcile's own early return and the
    // one state in which the set is deliberately NOT equal to the live blocks.
    #[cfg(debug_assertions)]
    if !bucket.block_index.is_empty() {
        let held_now: BTreeSet<u64> = bucket.object_index.iter().copied().collect();
        debug_assert_eq!(
            held_now, live_object_ids,
            "bucket {}: after the repair the object list says {:?} where its own live blocks name \
             {:?}",
            bucket.routing_bucket, held_now, live_object_ids
        );
    }
}

/// THE BLOCKS AND THE OBJECT LIST ARE RECONCILED, NOT ONE REPLACED BY THE OTHER.
///
/// This was `bucket.object_index = live_object_ids.into()` -- a whole-array assignment from a
/// `BTreeSet`, so every call re-handed every slot in ASCENDING ID ORDER. Nothing could store a slot
/// while that stood.
///
/// ELEVEN PRODUCTION CALLERS, AND NOT THE ONE THAT WOULD BE GUESSED. The plain write path is NOT
/// among them: it classifies the layout in place and skips this rescan deliberately. What does
/// reach it is the LOAD path (`persistence.rs`), the release and reload paths, the two delete
/// paths, the reconstruct paths and the flag-refresh sweep. A load renumbering every slot in a
/// bucket is the fatal one for anything that stored a slot, and it is also the quietest, which is
/// why a test driving a write and finding nothing proves nothing here.
///
/// WHAT IT DOES NOW, and the three cases are kept apart because they mean different things:
///
///   * NOTHING LIVE -> the list is cleared, exactly as before. A bucket whose blocks are all
///     tombstones names no object.
///   * THE LIST IS EMPTY AND BLOCKS NAME OBJECTS -> a RECONSTRUCT. This is the load, recovery and
///     reconstruct path, where the list was never maintained and must be derived; slots are handed
///     out by `insert` because no slot existed for anything to be naming. Counted separately, so a
///     reconstruct cannot be read as a divergence or a divergence as a reconstruct.
///   * OTHERWISE -> a RECONCILE. An id the blocks name that the list lacks is inserted; an id the
///     list holds that no live block names is removed. Every id in both keeps the slot it is in,
///     which is the property the whole step rests on.
///
/// IT COUNTS AND DOES NOT ERROR, deliberately. A disagreeing row is accepted silently today, and a
/// refusal here would turn a reporting hole into a load failure on stores that are already in this
/// state. The counters are the fix for the silence; see [`object_index_divergence`].
///
/// THE MEMBERSHIP TEST IS AGAINST A COLLECTED VECTOR AND NOT `ObjectIndex::contains`, because
/// `contains` charges the probe counter that `the_join_a_name_reader_would_pay` reads. Asking it
/// here would bill a maintenance scan to the read path's measurement.
fn reconcile_object_index_with_live_blocks(bucket: &mut BucketNode, live: &BTreeSet<u64>) {
    object_index_divergence::note_rebuild();

    if live.is_empty() {
        if !bucket.block_index.is_empty() {
            bucket.object_index.clear();
        }
        return;
    }

    if bucket.object_index.is_empty() {
        object_index_divergence::note_reconstruct();
        for id in live {
            bucket.object_index.insert(*id);
        }
        return;
    }

    let mut held: Vec<u64> = bucket.object_index.iter().copied().collect();
    held.sort_unstable();
    for id in live {
        if held.binary_search(id).is_err() {
            object_index_divergence::note_block_named_an_object_the_list_lacked(*id);
            bucket.object_index.insert(*id);
        }
    }
    for id in &held {
        if !live.contains(id) {
            object_index_divergence::note_list_held_an_object_no_block_names(*id);
            bucket.object_index.remove(id);
        }
    }
}

/// WHAT THE MAINTENANCE SCAN HAS SEEN OF THE TWO SOURCES IT USED TO OVERWRITE ONE WITH.
///
/// The scan that rebuilt the object list from the blocks is the evidence for the list being correct,
/// and it destroyed that evidence by assignment: a list that disagreed was silently replaced, so
/// `8,679 rebuilds, 0 divergences` was a statement about a comparison nobody made. These counters
/// are what make the same claim checkable.
///
/// A ZERO HERE IS NOT A PROOF, and the shape of this module is copied from `hash_read_divergence`
/// for that reason: a counter that has never moved cannot be distinguished from one that is not
/// wired up. `the_divergence_counter_moves_on_a_planted_disagreement` is the positive control, and
/// it exists before any zero is reported.
///
/// Process-wide and monotonic for the life of the process, with no reset on the production surface,
/// so two reads subtract into what happened in between.
pub(super) mod object_index_divergence {
    use std::sync::atomic::{AtomicU64, Ordering};

    static REBUILDS: AtomicU64 = AtomicU64::new(0);
    static RECONSTRUCTS: AtomicU64 = AtomicU64::new(0);
    static BLOCKS_NAMED_AN_OBJECT_THE_LIST_LACKED: AtomicU64 = AtomicU64::new(0);
    static LIST_HELD_AN_OBJECT_NO_BLOCK_NAMES: AtomicU64 = AtomicU64::new(0);
    static DIVERGENCES_LOGGED: AtomicU64 = AtomicU64::new(0);
    static LAST: std::sync::Mutex<Option<(&'static str, u64)>> = std::sync::Mutex::new(None);

    /// Log every one of the first this many, so a divergence that happens once is still named.
    const LOG_BURST: u64 = 8;
    /// After the burst, log one in this many.
    const LOG_EVERY: u64 = 1_024;

    /// THE DENOMINATOR: one bucket whose blocks were scanned and compared against its list.
    pub(crate) fn note_rebuild() {
        REBUILDS.fetch_add(1, Ordering::Relaxed);
    }

    /// A list that held nothing and was derived from the blocks. Not a divergence: there was no
    /// stored answer to disagree with.
    pub(crate) fn note_reconstruct() {
        RECONSTRUCTS.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn note_block_named_an_object_the_list_lacked(object_id: u64) {
        let seen = BLOCKS_NAMED_AN_OBJECT_THE_LIST_LACKED.fetch_add(1, Ordering::Relaxed) + 1;
        record("a live block named an object its bucket list did not hold", object_id, seen);
    }

    pub(crate) fn note_list_held_an_object_no_block_names(object_id: u64) {
        let seen = LIST_HELD_AN_OBJECT_NO_BLOCK_NAMES.fetch_add(1, Ordering::Relaxed) + 1;
        record("a bucket list held an object no live block names", object_id, seen);
    }

    fn record(what: &'static str, object_id: u64, seen: u64) {
        if let Ok(mut last) = LAST.lock() {
            *last = Some((what, object_id));
        }
        if seen <= LOG_BURST || seen % LOG_EVERY == 0 {
            DIVERGENCES_LOGGED.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(object_id, divergences = seen, "{what}");
        }
    }

    /// Every figure together, so a count cannot be taken without its denominator.
    pub(crate) fn snapshot() -> ObjectIndexDivergenceCounts {
        ObjectIndexDivergenceCounts {
            rebuilds: REBUILDS.load(Ordering::Relaxed),
            reconstructs: RECONSTRUCTS.load(Ordering::Relaxed),
            blocks_named_an_object_the_list_lacked: BLOCKS_NAMED_AN_OBJECT_THE_LIST_LACKED
                .load(Ordering::Relaxed),
            list_held_an_object_no_block_names: LIST_HELD_AN_OBJECT_NO_BLOCK_NAMES
                .load(Ordering::Relaxed),
            divergences_logged: DIVERGENCES_LOGGED.load(Ordering::Relaxed),
            last: LAST.lock().ok().and_then(|last| *last),
        }
    }

    /// The counters as one value. Not a report type: that lives on the engine surface.
    pub(crate) struct ObjectIndexDivergenceCounts {
        pub rebuilds: u64,
        pub reconstructs: u64,
        pub blocks_named_an_object_the_list_lacked: u64,
        pub list_held_an_object_no_block_names: u64,
        pub divergences_logged: u64,
        pub last: Option<(&'static str, u64)>,
    }
}

/// Note that a bucket's derived runtime flags may be stale.
///
/// Called where the routing bucket is already in hand. Recording it is cheap; the alternative --
/// deriving it from the object key later -- is not sound, because a stored address may carry an
/// explicit routing bucket that disagrees with `block_routing_bucket`.
pub(super) fn note_bucket_flags_stale(shard: &mut ShardState, routing_bucket: u32) {
    shard.buckets_pending_flag_refresh.insert(routing_bucket);
}

/// WHETHER THIS REFRESH RECOMPUTES A BUCKET'S TTL MINIMUM, which is a separate question from
/// whether it rebuilds the object index and must not be folded into that flag.
///
/// The two agree at every call site today and they are still two parameters, because one flag
/// deciding two variables is a recorded harm in this tree: the arm's LABEL described intent while
/// the code did something else, and a wrong figure was published off it. A reader of
/// `LeaveStale` can tell what it decides without tracing a caller, which is the whole point of it
/// not being a bare `bool` beside another bare `bool`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum BucketTtlRollup {
    /// The minimum remaining TTL across verified live positions in a bucket without tombstones.
    KnownMinimum(Option<u64>),
    /// Recompute the minimum from the shard's expiry map. One map lookup per block in the bucket.
    Recompute,
    /// Leave the field exactly as it stands, accepting that it may be out of date.
    ///
    /// NOT a cheaper way to get the same answer -- it is a different answer, and the staleness is
    /// the price. See [`refresh_one_bucket_runtime_flags`] for what bounds it.
    LeaveStale,
}

/// Recompute one bucket's derived flags. The whole body of the sweep, for a single bucket.
///
/// `object_index_rebuild` decides whether the live-object set is recomputed by scanning every
/// block, or taken as already correct and only re-classified.
///
/// The mutation sites maintain that set themselves -- a block insert adds its object id, a removal
/// drops the id once no live block carries it -- so on the write path the scan finds exactly what
/// is already stored and is pure overhead. It is also the LAST guaranteed full pass in bucket
/// maintenance (`deleted` and `dirty` both short-circuit; the TTL pass is skipped when nothing
/// expires), so it is the whole of what still scales with the corpus.
///
/// The load, recovery and reconstruct paths are a different matter: they rebuild `bucket_map`
/// from block entries, where the set has NOT been maintained and must be derived. Those keep the
/// scan. `bucket_object_index_already_matches_a_from_scratch_recompute` is the evidence for
/// dropping it everywhere else.
#[cfg_attr(test, track_caller)]
fn refresh_one_bucket_runtime_flags(
    // `None` for a state that carries no shard id. The object-index rebuild below needs one to
    // derive a block's object with, and there is no id that is safe to guess, so an unstamped state
    // RECLASSIFIES what it already holds rather than rebuilding against a different shard's terms.
    // In production a served state is always stamped -- `install_shard_state` is the only place
    // `set_shard_id` is called -- so the rebuild always runs where it matters.
    shard_id: Option<ShardId>,
    bucket: &mut BucketNode,
    has_live_blockless_owner: bool,
    now: u64,
    // KEPT IN THE SIGNATURE DELIBERATELY, AND NO LONGER READ HERE. The dirty rollup below is
    // `any(block.dirty)` now. The parameter stays because removing it would touch every caller for
    // no behavioural reason, and because the next reader should see that this function was handed
    // the set and chose not to consult it rather than never having had access to it.
    dirty_objects: &DirtyObjectIndex,
    expires_at_ms: &BTreeMap<Arc<str>, u64>,
    // THE IDENTITIES, AND SEPARATELY THE DECISION TO REBUILD. ONE PARAMETER WAS CARRYING BOTH
    // AND THAT WAS WRONG IN A WAY A TEST CAUGHT.
    //
    // It was a single `Option<&BlockKeysByPosition>`, where `Some` meant both "here is the source"
    // and "rebuild the object index". That was sound while the identities had exactly one consumer.
    // The TTL rollup is a second consumer and it does NOT want the rebuild's answer to its
    // question: `refresh_bucket_runtime_flags_after_reconstruct` asks for a TTL recompute while
    // deliberately skipping the object-index rescan, so it passed `None` and the rollup lost its
    // source. Driven by `the_write_path_leaves_the_bucket_ttl_alone`, whose control asserts the
    // sweep still computes a minimum.
    //
    // SO: `identities` is the SOURCE, present whenever any consumer here needs one, and
    // `rebuild_object_index` is the DECISION. The objection the single `Option` was built to
    // answer -- that a `bool` can ask for a rebuild with nothing to rebuild from -- is answered by
    // asserting the implication instead of by conflating the two.
    identities: Option<&crate::engine::state::BlockKeysByPosition<'_>>,
    rebuild_object_index: bool,
    // SEPARATE FROM `object_index_rebuild` ON PURPOSE -- see [`BucketTtlRollup`]. The two
    // agree at every call site today and they answer different questions.
    ttl_rollup: BucketTtlRollup,
) {
    bucket.set_meta_loaded(true);
    bucket.set_loading(false);
    bucket.set_in_memory(!bucket.block_index.is_empty());
    // `all` and `any` stop at the first block that decides the answer, so neither is a reliable
    // full pass; during ingest the dirty check in particular answers on block one.
    //
    // COUNTED, AND COUNTED AS ITERATIONS. These two folds are the per-write cost of this function
    // and nothing was counting them: `bucket_visit_sites::REFRESH_FLAGS` is charged further down,
    // inside the TTL arm and inside its non-empty branch, so it reads zero on the write path and on
    // any store without an expiry. `inspect` charges what the fold stepped over, which is the only
    // honest figure given the short-circuit the comment above describes.
    let mut fold_visits = 0u64;
    let deleted = !has_live_blockless_owner
        && if bucket.block_index.is_empty() {
            bucket.deleted()
        } else {
            bucket.block_index.values().inspect(|_| fold_visits += 1).all(|block| block.deleted())
        };
    bucket.set_deleted(deleted);
    // ASKED OF THE INDEX, NOT FOLDED OVER THE BLOCKS. The dirty-object index already records which
    // routing bucket each dirty object belongs to -- it is recorded there at mark time, beside the
    // bucket that was just computed for the key -- so this is one ordered-map lookup where it was
    // a pass over the bucket's blocks. The parameter was already threaded to this function and
    // ignored; `DirtyObjectIndex::has_bucket` carries the argument for why the answer is the same
    // or safer.
    //
    // AND IT COMBINES WITH `|`, WHICH IS WHAT MAKES THE SUBSTITUTION SOUND HERE RATHER THAN
    // GENERALLY. A bucket already marked dirty stays dirty, so the only way this can differ from
    // the fold is by reporting dirt the fold would have missed -- an object with no live block, or a
    // block not yet filed. Both of those refuse a release and keep data resident. The sibling fold
    // in `clear_published_object_dirty_state` ASSIGNS instead, and is deliberately left as a fold:
    // `insert_container_tombstone_entry` files a block `dirty: true` and sets the bucket flag
    // directly without a mark, so a tombstone's dirt need not be in the index, and an assignment is
    // where that would cost something.
    let bucket_holds_dirty_object = dirty_objects.has_bucket(bucket.routing_bucket);
    bucket.set_dirty(bucket.dirty() | bucket_holds_dirty_object);
    bucket_visit_sites::FLAG_FOLDS.fetch_add(fold_visits, std::sync::atomic::Ordering::Relaxed);
    // THE TTL MINIMUM IS A REPORTED STATISTIC, AND THE WRITE PATH NO LONGER COMPUTES IT.
    //
    // WHAT READS IT. Every reader of `BucketNode::ttl_ms` is a report or the serializer --
    // `object_manager.rs` sets and folds a report field, `storage_reporting.rs` sets a report flag
    // bit and packs it into a report blob, `bucket_store.rs` counts it and sets a report field.
    // Real expiry runs off `expires_at_ms` and its bucket-grouped mirror `expiry_by_bucket`
    // instead. No expiry, eviction or serving decision consults a bucket's TTL, and this function
    // is the only place the field is CONSTRUCTED.
    //
    // SO THE STALENESS IS THE PRICE AND IT IS BOUNDED, which is the claim a later reader needs and
    // would not otherwise find. `flush_shard_index` runs the FULL sweep immediately before it
    // serializes, so THE PERSISTED VALUE IS NEVER STALE -- it is recomputed right before being
    // written. What can lag is the IN-MEMORY value the reports read, and it lags by at most one
    // index flush. A load recomputes it too.
    //
    // AND WHY THE DISCRIMINATOR IS NOT "pending versus all". The write path is not always the
    // targeted path: `refresh_pending_bucket_runtime_flags` hands its work to the full sweep once
    // the touched set reaches half the buckets, and at the routing range production runs a batch
    // touches essentially all of them. Gating on the traversal would therefore have left the cost
    // exactly where it was on the configuration that matters. The question is whether this is a
    // WRITE-path refresh, which is what [`BucketTtlRollup`] names.
    debug_assert!(
        !rebuild_object_index || identities.is_some(),
        "the object index was asked to be rebuilt with no identities to rebuild it from, so the \
         rebuild would have had to invent its own source"
    );
    match ttl_rollup {
        BucketTtlRollup::KnownMinimum(minimum) => {
            bucket.ttl_ms = BucketTtl::from_ms(minimum);
        }
        BucketTtlRollup::LeaveStale => {}
        BucketTtlRollup::Recompute => {
            // When nothing in the shard has an expiry the whole pass is dead work -- the minimum
            // over an empty selection is None, which is exactly what the field already holds. A
            // store that never sets a TTL is the common case for bulk ingest.
            if expires_at_ms.is_empty() {
                bucket.ttl_ms = BucketTtl::ABSENT;
            } else {
                note_site(&bucket_visit_sites::REFRESH_FLAGS, bucket.block_index.len());
                // THE ROLLUP NEEDS A SOURCE FOR EACH BLOCK'S OBJECT, SO IT IS TIED TO THE
                // IDENTITIES RATHER THAN TO A FLAG.
                //
                // `expires_at_ms` is keyed by OBJECT KEY, so this selection asked each block which
                // object it belonged to. With the key beside the block, a refresh handed no
                // inversion has nothing to select on -- and leaving the field stale is the only
                // honest answer, which is exactly what the one caller that passes `None` already
                // asks for by name.
                debug_assert!(
                    identities.is_some(),
                    "a TTL recompute was asked for with no identities to select on; the sweep \
                     builds the inversion whenever the rollup is `Recompute`, so this \
                     combination has no caller"
                );
                match identities {
                    Some(keys) => {
                        // COMPUTED THEN ASSIGNED, so the selection's borrow of the bucket ends
                        // before the field is written.
                        let soonest = bucket
                            .block_index
                            .iter()
                            .filter_map(|(handle, block)| {
                                let beside = keys.identity_of(bucket, *handle, block)?;
                                expires_at_ms.get(&**beside.object_key).copied()
                            })
                            .map(|expires_at| expires_at.saturating_sub(now))
                            .min();
                        bucket.ttl_ms = BucketTtl::from_ms(soonest);
                    }
                    None => {
                        // THE FIELD IS LEFT STALE, and the assertion above is what says this
                        // combination has no caller. There is nothing to select on, so writing
                        // `ABSENT` here would clear a TTL this pass could not read rather than
                        // report one it could not compute.
                    }
                }
            }
        }
    }
    match (rebuild_object_index.then_some(identities).flatten(), shard_id) {
        (Some(keys), Some(shard_id)) => update_bucket_layout(shard_id, bucket, keys),
        _ => classify_bucket_layout_in_place(bucket),
    }
}

/// Refresh EVERY bucket in the shard. `O(total blocks)`.
///
/// Correct everywhere and the right thing after a load, a recovery or a reconstruct, where the
/// set of changed buckets is not known. On the per-write path use
/// [`refresh_pending_bucket_runtime_flags`] instead -- this sweep on every write is what made
/// ingestion quadratic in the corpus.
#[cfg_attr(test, track_caller)]
pub(super) fn refresh_bucket_runtime_flags(shard: &mut ShardState) {
    // NOT the write path: this is the load, recovery and flush sweep, and the flush one is why
    // the persisted TTL is never stale.
    refresh_all_bucket_runtime_flags(shard, true, BucketTtlRollup::Recompute);
}

/// The sweep, for a caller that has just rebuilt the bucket index from the block entries.
///
/// [`rebuild_bucket_first_index`] recomputes every bucket's object index and layout by scanning
/// that bucket's block index. Running the full sweep with the rebuild still switched on immediately
/// afterwards scans exactly the same blocks a second time, from the same source, with nothing in
/// between that could change the answer. The two showed up in the per-add attribution as a pair of
/// counters that were equal at every corpus size -- 45 300 each over 150 adds, 180 600 each over
/// 300, 721 200 each over 600 -- which is what the same scan run twice looks like.
///
/// The flags themselves (dirty, deleted, in_memory, ttl) are still refreshed; only the redundant
/// object-index rescan is skipped.
#[cfg_attr(test, track_caller)]
pub(super) fn refresh_bucket_runtime_flags_after_reconstruct(shard: &mut ShardState) {
    // RECOMPUTE, and the doc above says why: only the redundant object-index rescan is skipped
    // here. This is not a write-path refresh, so the TTL is still owed.
    refresh_all_bucket_runtime_flags(shard, false, BucketTtlRollup::Recompute);
}

/// The sweep, with the object-index rebuild made optional. See
/// [`refresh_one_bucket_runtime_flags`] for when it can be skipped.
#[cfg_attr(test, track_caller)]
fn refresh_all_bucket_runtime_flags(
    shard: &mut ShardState,
    rebuild_object_index: bool,
    ttl_rollup: BucketTtlRollup,
) {
    let now = now_ms();
    // Resolved ONCE, outside the loop: it is a property of the shard, not of a bucket.
    let shard_id = shard.shard_id();
    // THE INVERSION IS HOISTED, AND THE TWO BORROWS ARE SPLIT BY NAMING THE FIELDS. The derive
    // reads the object lookup while this loop holds the bucket map mutably, and both are fields of
    // one index -- so the split has to be written where the places are named, rather than inside a
    // method that would borrow the whole index. Built ONCE above a whole-shard pass, which is the
    // order that pass already pays; built per bucket it would be that order per bucket.
    //
    let index = &mut shard.bucket_index;
    static EMPTY_EXPIRY: BTreeMap<crate::engine::state::ModelKey, u64> = BTreeMap::new();
    let expiry = crate::engine::state::u64s_ref(
        &shard.side_tables,
        crate::engine::state::SideTable::Expiry,
    )
    .unwrap_or(&EMPTY_EXPIRY);
    let keys = if rebuild_object_index {
        Some(crate::engine::state::BlockKeysByPosition::from_homes_by_position(
            &index.objects,
            &index.object_block_lookup,
            &index.hashes,
            &index.sets,
            &index.zsets,
            &index.lists,
        ))
    } else if matches!(ttl_rollup, BucketTtlRollup::Recompute) && !expiry.is_empty() {
        Some(crate::engine::state::BlockKeysByPosition::from_homes_for_keys_by_position(
            &index.objects,
            &index.object_block_lookup,
            &index.hashes,
            &index.sets,
            &index.zsets,
            &index.lists,
            expiry.keys().map(|key| &**key),
        ))
    } else {
        None
    };
    // In the TTL-only sweep, visit just the filed positions of expiring keys. Deleted blocks
    // are named by tombstone rows, so buckets carrying such rows keep the per-block rollup.
    let live_expiry_minima = keys.as_ref().filter(|_| !rebuild_object_index).map(|keys| {
        let mut minima = BTreeMap::<u32, u64>::new();
        let mut checked = 0;
        for (routing_bucket, handle, key) in keys.filed_positions() {
            let Some(bucket) = index.bucket_map.get(&routing_bucket) else {
                continue;
            };
            if bucket.routing_bucket != routing_bucket || !bucket.tombstone_elements.is_empty() {
                continue;
            }
            checked += 1;
            if bucket.block_index.get(&handle).is_some_and(|block| !block.deleted()) {
                if let Some(&expires_at) = expiry.get(key) {
                    minima.entry(routing_bucket)
                        .and_modify(|minimum| *minimum = (*minimum).min(expires_at))
                        .or_insert(expires_at);
                }
            }
        }
        note_site(&bucket_visit_sites::REFRESH_FLAGS, checked);
        minima
    });
    for (&routing_bucket, bucket) in index.bucket_map.iter_mut() {
        let bucket_rollup = if let Some(minima) = &live_expiry_minima {
            if routing_bucket == bucket.routing_bucket && bucket.tombstone_elements.is_empty() {
                BucketTtlRollup::KnownMinimum(
                    minima.get(&routing_bucket).map(|expiry| expiry.saturating_sub(now)),
                )
            } else {
                ttl_rollup
            }
        } else {
            ttl_rollup
        };
        let has_live_blockless_owner = shard.blockless_owners.contains_key(&bucket.routing_bucket);
        refresh_one_bucket_runtime_flags(
            shard_id,
            bucket,
            has_live_blockless_owner,
            now,
            &shard.dirty_objects,
            expiry,
            keys.as_ref(),
            rebuild_object_index,
            bucket_rollup,
        );
    }
    // The sweep covered everything, so nothing is left outstanding.
    shard.buckets_pending_flag_refresh.clear();
}

/// Refresh only the buckets recorded as touched, and clear the record.
///
/// Equivalent to the full sweep for the buckets that changed; an untouched bucket's flags are a
/// function of its own blocks plus the two shard-wide maps, and both of those are noted against the
/// buckets they affect. `bucket_runtime_flags_match_full_sweep` in the engine tests checks that
/// equivalence against a real workload rather than leaving it as an argument.
///
/// WHAT THAT TEST DOES NOT COVER, SAID HERE BECAUSE THIS PROSE IS WHAT STOPS A READER LOOKING. It
/// compares dirtiness as a BOOLEAN -- `bucket.dirty()` either side -- so it sees THAT a bucket is
/// dirty and never WHY. It is therefore insensitive to how the dirtiness arrives, which was not
/// wrong when it was written and is not wrong now: it was never the guard for the mechanism. The
/// mechanism is asserted in `marking_an_object_dirty_reaches_its_blocks`, and the TTL half it also
/// compares only by presence is asserted in `the_write_path_leaves_the_bucket_ttl_alone`.
#[cfg_attr(test, track_caller)]
pub(super) fn refresh_pending_bucket_runtime_flags(shard: &mut ShardState) {
    // The expiry table as a field, for the reason the sibling sweep above gives: a door
    // borrows the whole shard and cannot coexist with the mutable bucket walk below.
    static EMPTY_EXPIRY_TARGETED: std::collections::BTreeMap<
        crate::engine::state::ModelKey,
        u64,
    > = std::collections::BTreeMap::new();
    let expiry = crate::engine::state::u64s_ref(
        &shard.side_tables,
        crate::engine::state::SideTable::Expiry,
    )
    .unwrap_or(&EMPTY_EXPIRY_TARGETED);
    if shard.buckets_pending_flag_refresh.is_empty() {
        return;
    }
    // Refreshing bucket-by-bucket costs a map lookup each, where the full sweep is one ordered
    // pass. That only pays while the touched set is a small share of the shard's buckets.
    //
    // It is not always small. With a wide routing range every key lands in its own bucket, so a
    // batch touches a few hundred of millions and the targeted path wins outright. With a narrow
    // range -- `TS_SHARD_END_ROUTING_SLOT=1023`, the setting that cuts resident memory 45% and is
    // the one to run in production -- there are only 1024 buckets and a 500-command batch hashes
    // across essentially all of them. The targeted path then visits exactly the same blocks as the
    // sweep and adds a lookup per bucket on top: measured 1.6-2.2x SLOWER over 200k and 400k
    // records, in four runs out of four.
    //
    // So choose. Measured at default slots the targeted path is 1.3-2.7x faster; at 1023 slots
    // this guard hands the work back to the sweep, which is where it belongs.
    let bucket_count = shard.bucket_index.bucket_map.len();
    if shard.buckets_pending_flag_refresh.len().saturating_mul(2) >= bucket_count {
        // Still the write path, so the object-index scan stays off; only the traversal changes.
        // STILL THE WRITE PATH even though the traversal is the sweep -- which is exactly why
        // the TTL decision rides its own parameter rather than the traversal.
        refresh_all_bucket_runtime_flags(shard, false, BucketTtlRollup::LeaveStale);
        return;
    }
    let now = now_ms();
    let shard_id = shard.shard_id();
    let pending = std::mem::take(&mut shard.buckets_pending_flag_refresh);
    for routing_bucket in pending {
        let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) else {
            continue;
        };
        refresh_one_bucket_runtime_flags(
            shard_id,
            &mut bucket,
            shard.blockless_owners.contains_key(&routing_bucket),
            now,
            &shard.dirty_objects,
            expiry,
            // The targeted path is the write path, so the object-index rebuild stays off, the
            // TTL is left stale by name, and there is no source to hand over. See
            // `refresh_all_bucket_runtime_flags`.
            None,
            false,
            BucketTtlRollup::LeaveStale,
        );
    }
}

pub(super) fn object_still_has_hot_block(shard: &ShardState, object_key: &str) -> bool {
    shard
        .string_address(object_key)
        .map(|address| crate::wal_record::is_wal_resident(address.block_slab_id()))
        .unwrap_or(false)
        || shard
            .bucket_index.hashes
            .get(object_key)
            .map(|fields| {
                fields
                    .values()
                    .any(|address| crate::wal_record::is_wal_resident(address.block_slab_id()))
            })
            .unwrap_or(false)
}

pub(super) fn clear_published_object_dirty_state(shard: &mut ShardState, object_key: &str) {
    if object_still_has_hot_block(shard, object_key) {
        return;
    }
    if shard.string_address(object_key).is_some() {
        let (start, end) = shard.routing_range();
        let bucket = block_routing_bucket(object_key, start, end);
        if let Some(shard_id) = shard.shard_id() {
            reload_released_bucket(shard, shard_id, bucket);
        }
    }
    // Clearing a dirty bit needs no shard; re-deriving the object index does. Resolved here so the
    // loop below can rebuild when the state is stamped and reclassify when it is not.
    let shard_id = shard.shard_id();
    shard.dirty_objects.remove(object_key);
    // THIS OBJECT'S BLOCKS, NAMED BEFORE THE INDEX IS BORROWED MUTABLY.
    //
    // EVERY KIND, because this takes an object key and no kind -- the same loop
    // `record_exists_exact` makes over the closed set of stored kinds. The old walk compared the
    // key alone and so matched a block of any kind.
    //
    // AND THE TOMBSTONED BLOCKS BY THEIR TRIPLE, because the lookup names only live ones and the
    // old walk cleared the flag on a deleted block too. A tombstone is filed `dirty: true`, and
    // the `any(block.dirty)` below reads every block in the bucket, so leaving one set would hold
    // the bucket dirty on a published object.
    let mut live_targets: Vec<(u32, u64)> = Vec::new();
    for kind in super::storage_model_kinds() {
        if let Some(refs) = shard.bucket_index.object_block_refs(kind, object_key) {
            live_targets.extend(
                refs.iter()
                    .map(|block_ref| (block_ref.routing_bucket, block_ref.block_ref_key)),
            );
        }
    }
    let tombstoned: Vec<(u32, (u64, u64, u64))> = shard
        .bucket_index
        .bucket_map
        .iter()
        .flat_map(|(routing_bucket, bucket)| {
            bucket
                .tombstone_elements
                .iter()
                .filter(|row| &*row.object_key == object_key)
                .map(move |row| (*routing_bucket, row.block))
        })
        .collect();
    let mut touched_buckets: BTreeSet<u32> = BTreeSet::new();
    for (routing_bucket, handle) in live_targets {
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
            if let Some(block) = bucket.block_index.get_mut(&handle) {
                block.set_dirty(false);
                touched_buckets.insert(routing_bucket);
            }
        }
    }
    for (routing_bucket, triple) in tombstoned {
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
            for block in bucket.block_index.blocks_mut_unaccounted() {
                if block.deleted() && crate::engine::state::tombstone_block_key(&block.address) == triple
                {
                    block.set_dirty(false);
                    touched_buckets.insert(routing_bucket);
                }
            }
        }
    }
    // THE INVERSION IS HOISTED, AND THE TWO BORROWS ARE SPLIT BY NAMING THE FIELDS. The derive
    // reads the object lookup while this loop holds the bucket map mutably, and both are fields of
    // one index -- so the split has to be written where the places are named, rather than inside a
    // method that would borrow the whole index. Built ONCE above a whole-shard pass, which is the
    // order that pass already pays; built per bucket it would be that order per bucket.
    let index = &mut shard.bucket_index;
    let keys = crate::engine::state::BlockKeysByPosition::from_homes(
        &index.objects,
        &index.object_block_lookup,
        &index.hashes,
        &index.sets,
        &index.zsets,
        &index.lists,
    );
    for routing_bucket in touched_buckets {
        let Some(mut bucket) = index.bucket_map.get_mut(&routing_bucket) else {
            continue;
        };
        {
            note_site(&bucket_visit_sites::CLEAR_DIRTY, bucket.block_index.len());
            let any_block_dirty = bucket
                .block_index
                .values()
                // `any(block.dirty)` alone; the keys were just dropped from the dirty set and
                // this object's blocks were just cleared, so the two halves agree by construction.
                .any(|block| block.dirty());
            // A BUCKET THAT STILL HOLDS A DIRTY OBJECT STAYS DIRTY, WHATEVER ITS BLOCKS SAY. A repeat
            // mark of an already-marked object does not walk that object's blocks, so the dirty index
            // is what keeps its bucket dirty; this assignment used to read the blocks alone.
            bucket.set_dirty(any_block_dirty || shard.dirty_objects.has_bucket(routing_bucket));
            match shard_id {
                Some(shard_id) => update_bucket_layout(shard_id, &mut bucket, &keys),
                None => classify_bucket_layout_in_place(&mut bucket),
            }
        }
    }
}

#[cfg(test)]
thread_local! { static FIRST_INDEX_REBUILDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
pub(super) fn first_index_rebuilds_for_test() -> u64 {
    FIRST_INDEX_REBUILDS.with(std::cell::Cell::get)
}

pub(super) fn rebuild_bucket_first_index(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) {
    rebuild_bucket_first_index_with_layout::<true>(
        shard_id, shard, start_routing_bucket, end_routing_bucket,
        update_bucket_layout_with_live_objects,
    );
}

fn rebuild_bucket_first_index_with_layout<const BATCHED: bool>(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    finalize: impl FnMut(&mut BucketNode, &BTreeSet<u64>),
) {
    rebuild_bucket_first_index_from_prepared::<BATCHED>(
        shard_id, shard, start_routing_bucket, end_routing_bucket, finalize, None,
    );
}

fn rebuild_bucket_first_index_from_prepared<const BATCHED: bool>(
    shard_id: ShardId,
    shard: &mut ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
    mut finalize: impl FnMut(&mut BucketNode, &BTreeSet<u64>),
    prepared: Option<PreparedRebuildPages>,
) {
    let (prepared_entries, known_clean) = match prepared {
        Some(prepared) => (Some(prepared.entries), prepared.known_clean),
        None => (None, HashSet::new()),
    };
    #[cfg(test)]
    FIRST_INDEX_REBUILDS.with(|count| count.set(count.get().saturating_add(1)));
    // Model-derived blocks cannot reconstruct pending owner receipts or whole-object
    // deletions. Carry only those fields in the existing owner capture pass, never
    // old BlockIndex entries or their addresses. Rebuild is not durable completion.
    let prior_owners: BTreeMap<u32, (bool, bool, u64, u64, u64, DeletedObjectIndex)> = shard
        .bucket_index
        .bucket_map
        .iter()
        .map(|(routing_bucket, bucket)| (*routing_bucket, (
            bucket.dirty() || shard.dirty_objects.has_bucket(*routing_bucket),
            bucket.deleted(), bucket.dirty_generation,
            bucket.first_dirty_wal_sequence, bucket.first_dirty_index_log_sequence,
            bucket.deleted_object_index.clone(),
        )))
        .collect();
    // AND THE TOMBSTONE ENTRIES, FOR THE SAME REASON ONE STEP DOWN.
    //
    // The paragraph above is the precedent and it states the rule exactly: a delete takes the object
    // out of the model maps, so a rebuild that reads those maps cannot re-derive it, and a
    // reconstruct-based reload would silently drop what the deserialize path keeps. That was written
    // about a deleted OBJECT's id. A per-element removal now keeps an ENTRY -- pointing at the block
    // that records the removal, so a membership derived from the blocks does not resurrect the element
    // -- and it is invisible to `collect_model_live_block_entries` for precisely the same reason.
    //
    // WITHOUT THIS, A COMPACTION ROUND ERASED EVERY REMOVAL FROM THE BLOCKS. This function runs first
    // in the round and `rebuild_bucket_block_ownership` runs after it; both rebuild from the model
    // maps, and the tombstone count went to zero at this one. Driven by
    // `a_removal_retains_one_entry_and_nothing_yet_collects_it`, whose denominator is
    // `tombstones_refiled_count` so that "nothing was dropped" cannot be confused with "nothing was
    // rebuilt".
    //
    // The bucket each was FILED IN travels with it rather than being recomputed from the key: the
    // removal recorded that bucket because the outcome's `block_routing_bucket(key, 0, u32::MAX)` is a
    // different number from the shard's own range, and filing a tombstone under the wrong one made a
    // bucket all-tombstone and made ownership validation refuse the round.
    // AND THE ELEMENT ROW BESIDE EACH, for the reason stated on the other rebuild: an entry that
    // survives without its row is a tombstone nothing can identify.
    let prior_tombstone_entries = collect_rebuild_tombstones::<BATCHED>(shard);
    // THE LIVE OBJECT IDS THIS RECONSTRUCT FILES, ACCUMULATED PER BUCKET AS IT GOES.
    //
    // A reconstruct has no lookup to invert -- it builds one at the END, out of what it filed --
    // and it needs none: it reads every entry out of the model maps, where the key lives, and
    // derives the id for its own `object_index` insert a few lines below. Recording the same ids
    // here means the layout step is HANDED the set instead of re-deriving it from the blocks, which
    // is the only thing it ever read the blocks for.
    let mut live_object_ids_by_bucket: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
    let no_live_objects: BTreeSet<u64> = BTreeSet::new();
    // THE DERIVED HALF ONLY. Its object map stays empty and `install_reconstructed` asserts
    // that: the rows are carried from the index this one replaces, never rebuilt here.
    let mut bucket_index = CoreIndex::default();
    // WHAT THIS RECONSTRUCT PLACES, in the same shape and for the same reason as the refile in
    // `rebuild_bucket_block_ownership`. The index starts empty here, so the filing below is the
    // whole of what the lookup should hold.
    let mut filed_blocks: Vec<(u32, u64, Arc<str>, BlockIndex)> = Vec::new();
    for entry in prepared_entries.unwrap_or_else(|| collect_model_live_block_entries(shard)) {
        let routing_bucket =
            block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket);
        let object_id = expected_live_block_object_id(shard_id, &entry);
        // A DELETED ENTRY CONTRIBUTES NOTHING LIVE, which is the same filter the derive applied.
        if !entry.deleted {
            live_object_ids_by_bucket
                .entry(routing_bucket)
                .or_default()
                .insert(object_id);
        }
        let mut bucket = bucket_index
            .bucket_map
            .entry(routing_bucket)
            .or_insert_with(|| BucketNode {
                routing_bucket,
                flags: BucketFlags::default().with(BucketFlags::META_LOADED, true).with(BucketFlags::IN_MEMORY, true),
                ..BucketNode::default()
            });
        let owner_dirty = shard.dirty_objects.contains(entry.object_key.as_ref());
        let was_clean = known_clean.contains(&(entry.kind, Arc::clone(&entry.object_key), entry.address.clone()));
        let block_dirty = entry.dirty || (owner_dirty && !was_clean);
        let next_flag = bucket.dirty() | block_dirty | owner_dirty;
        bucket.set_dirty(next_flag);
        if block_dirty {
            bucket.dirty_generation = bucket.dirty_generation.saturating_add(1);
        }
        let next_flag = bucket.in_memory() | true;
        bucket.set_in_memory(next_flag);
        bucket.object_index.insert(object_id);
        let object_key = Arc::clone(&entry.object_key);
        let handle = bucket.insert_block(
            &object_key,
            BlockIndex::new(entry.kind, entry.address, block_dirty, entry.deleted),
            &mut bucket_index.block_slab_live,
        );
        // THE BLOCK IS TAKEN BACK OUT BY ITS HANDLE rather than cloned on the way in, so the
        // entry the lookup records is the entry the map HOLDS. A block whose handle collided
        // with an earlier one is not in the map twice and must not be in the lookup twice
        // either; that is the decoder's rule, read off the same reasoning.
        if let Some(placed) = bucket.block_index.get(&handle) {
            filed_blocks.push((routing_bucket, handle, object_key, placed.clone()));
        }
        if !BATCHED { finalize(
            &mut bucket,
            live_object_ids_by_bucket
                .get(&routing_bucket)
                .unwrap_or(&no_live_objects),
        ); }
    }
    // Finalize live buckets before restoring deleted-object ids, preserving the original phase
    // ordering without reconciling each growing block prefix.
    if BATCHED {
        for (routing_bucket, mut bucket) in bucket_index.bucket_map.iter_mut() {
            finalize(&mut bucket, live_object_ids_by_bucket.get(routing_bucket).unwrap_or(&no_live_objects));
        }
    }
    // Re-attach the tombstone ENTRIES captured above, skipping any whose element the rebuild has just
    // filed as LIVE. A re-add clears its tombstone through the upsert's retain, and a rebuild has to
    // reach the same state or it would restate a removal the store has already undone -- the mirror
    // image of the defect this exists to prevent, and the direction nothing else here would catch.
    let mut refiled = 0usize;
    let mut rebuilt_rows = BTreeMap::<u32, Vec<TombstoneElement>>::new();
    for (routing_bucket, tombstone, element) in prior_tombstone_entries {
        let Some(element) = element else {
            // A TOMBSTONE NAMING NO ELEMENT CANNOT BE REFILED, and this is where that becomes
            // visible rather than theoretical. The handle a block is filed under is hashed from its
            // identity; a deleted block is not in the object lookup, so its row is the only thing
            // beside it that states one -- and a tombstone with no row states nothing. It is
            // dropped rather than filed under a guessed identity.
            //
            // MEASURED NOT TO HAPPEN, over 272 tests in the nine removal-shaped filters: the one
            // producer, `insert_container_tombstone_entry`, was never once reached with no element
            // to name. The detector was proved live by inverting it -- 22 hits under
            // `container_tombstone` when it asked for the opposite -- so the zero is a measurement
            // and not a sweep that matched nothing. `insert_container_tombstone_entry` now refuses
            // one in a debug build, which is what keeps this branch unreachable rather than rare.
            continue;
        };

        // IS THE ELEMENT LIVE AGAIN -- ASKED OF THE RESIDENT MAP, NOT OF THE LIVE ENTRIES. Same
        // correction as `rebuild_bucket_block_ownership`, and for the same reason: a live entry no
        // longer names its element, so comparing names against the entries made this test dead.
        // `shard` is still borrowed immutably here -- the rebuild is being assembled into the local
        // `bucket_index` -- which is exactly the map the live entries above were derived from.
        let live_again = resident_holds_element_name(
            shard,
            tombstone.model_id(),
            &element.object_key,
            &element.element_name,
        );
        if live_again {
            continue;
        }
        let mut bucket = bucket_index
            .bucket_map
            .entry(routing_bucket)
            .or_insert_with(|| BucketNode {
                routing_bucket,
                flags: BucketFlags::default().with(BucketFlags::META_LOADED, true),
                ..BucketNode::default()
            });
        bucket.set_dirty(true);
        let address = tombstone.address.clone();
        let model_id = tombstone.model_id();
        bucket.insert_block(
            &element.object_key,
            tombstone,
            &mut bucket_index.block_slab_live,
        );
        if BATCHED {
            let mut element = element;
            element.model_id = model_id;
            element.block = crate::engine::state::tombstone_block_key(&address);
            rebuilt_rows.entry(routing_bucket).or_default().push(element);
        } else {
            bucket.record_tombstone_element(
                &element.object_key,
                model_id,
                &element.element_name,
                &address,
            );
        }
        refiled += 1;
        // THE SHARD COMES FROM THE CALLER. `rebuild_bucket_first_index` takes `shard_id`, and this
        // is a RECONSTRUCT path -- `object_index` is being rebuilt from block entries, where no
        // mutation site maintained it -- so this is one of the sites that must keep the full
        // rescan rather than reclassify what it already holds.
        // A TOMBSTONE CONTRIBUTES NOTHING LIVE, so the set is the one accumulated above for this
        // bucket -- and for a bucket that holds only refiled tombstones it is empty, which is the
        // clear arm of the reconcile firing exactly where it used to.
        if !BATCHED { finalize(
            &mut bucket,
            live_object_ids_by_bucket
                .get(&routing_bucket)
                .unwrap_or(&no_live_objects),
        ); }
    }
    if BATCHED {
        for (routing_bucket, rows) in rebuilt_rows {
            let mut bucket = bucket_index.bucket_map.get_mut(&routing_bucket).expect("refiled bucket exists");
            bucket.rebuild_tombstone_elements(rows);
            finalize(&mut bucket, live_object_ids_by_bucket.get(&routing_bucket).unwrap_or(&no_live_objects));
        }
    }
    note_tombstones_refiled(refiled);
    // FILED FROM WHAT THIS RECONSTRUCT PLACED, where a whole-shard rebuild used to re-derive it.
    //
    // After the tombstone pass rather than before it, which costs nothing and leaves the two loops
    // in the order they already had: a tombstone is never in this structure --
    // `insert_object_block_lookup` returns early on a deleted block -- so nothing the second loop
    // files could belong here anyway.
    file_rebuilt_block_refs(&mut bucket_index, &mut filed_blocks);
    for (routing_bucket, (dirty, deleted, generation, wal_claim, index_claim, deleted_ids)) in prior_owners {
        let live_ids = live_object_ids_by_bucket.get(&routing_bucket);
        let deleted_ids: DeletedObjectIndex = deleted_ids.into_iter()
            .filter(|id| !live_ids.is_some_and(|live| live.contains(id))).collect();
        let pending = dirty || deleted || wal_claim != 0 || index_claim != 0 || !deleted_ids.is_empty();
        if !pending && !bucket_index.bucket_map.contains_key(&routing_bucket) {
            continue;
        }
        let mut bucket = bucket_index.bucket_map.entry(routing_bucket).or_insert_with(|| BucketNode {
            routing_bucket,
            flags: BucketFlags::default().with(BucketFlags::META_LOADED, true),
            ..BucketNode::default()
        });
        bucket.dirty_generation = bucket.dirty_generation.max(generation);
        bucket.first_dirty_wal_sequence = wal_claim;
        bucket.first_dirty_index_log_sequence = index_claim;
        let remains_dirty = bucket.dirty() || dirty;
        bucket.set_dirty(remains_dirty);
        bucket.object_index.extend(deleted_ids.iter().copied());
        bucket.deleted_object_index.extend(deleted_ids);
        if bucket.block_index.is_empty() {
            bucket.set_deleted(deleted && !shard.blockless_owners.contains_key(&routing_bucket));
        } else if shard.blockless_owners.contains_key(&routing_bucket) {
            bucket.set_deleted(false);
        }
    }
    // The same removal as in `rebuild_bucket_block_ownership`, and the verification that stood in
    // its place is spent with its scaffold: it read the blocks' own copies of the identity, which
    // the entry no longer holds. `engine_storage_state.rs` carries the reasoning and names what the obligation
    // moved to.
    // NOT `shard.bucket_index = bucket_index`. The object map is DURABLE and lives on this
    // struct now, so a wholesale assignment discards every object in the shard -- measured as a
    // `SET` then `EXPIRE` leaving `strings` empty. The installer carries the rows across and
    // re-homes this reconstruct's own filings into them.
    // THROUGH THE SHARD-LEVEL DOOR, because the install's own two sweeps cannot reach a
    // `RecordedMap` row and a reconstruct would otherwise leave row refs naming blocks the new
    // index does not hold. See `state::install_reconstructed_into_shard`.
    let _ = crate::engine::state::install_reconstructed_into_shard(shard, bucket_index);
    // The local index charged every block it filed, and it arrived empty, so the tally travelled
    // here with it and is already right. Same reason as `rebuild_bucket_block_ownership`: a walk to
    // confirm it is the walk being removed.
    shard.bucket_index.block_slab_live.mark_ready();
}

#[cfg(test)]
#[path = "tests/bucket_rebuild_finalize.rs"]
mod bucket_rebuild_finalize_tests;

/// Merge a block-derived timestamped-series view against the pre-existing (deserialized /
/// in-memory) model map, which is AUTHORITATIVE for membership. reconcile re-reads packed
/// blocks, but a block physically holds timestamps that may have been evicted (feature
/// max_size trim) from the model map, and a block read can transiently fail. So:
///  - a key present in the persisted map keeps EXACTLY its persisted timestamps (no
///    resurrection of evicted points, no loss on a failed block read), refreshing each
///    address from the block-derived view when available;
///  - a key absent from the persisted map is rebuilt from the block (the legitimate
///    rebuild-from-bucket-index case, e.g. a bucket_index entry with no model-map counterpart).
/// This is why `promote` never clears the model maps: they remain the membership source.
///
/// # IT REFRESHES THE MAP IT HAS RATHER THAN BUILDING A NEW ONE
///
/// This took the persisted map by reference, took the derived view by value and RETURNED a third
/// map, so every caller wrote `let persisted = mem::take(&mut shard.x); shard.x = reconcile(..)`.
/// That signature was not the cost; what the signature forced was:
///
///   * a fresh `BTreeMap` collected per key present in BOTH, because the merge was expressed as
///     building a new series rather than refreshing addresses in the one already there -- and on a
///     normal reload the blocks exist for every key, so that is the arm EVERY key takes;
///   * a deep `clone` of every series present in the PERSISTED map only;
///   * and a fresh outer map to hold them.
///
/// In other words it rebuilt the whole series map in order to refresh addresses inside it, on the
/// path every shard load takes. Refreshing in place allocates none of that: the addresses are
/// overwritten through `iter_mut`, and the persisted-only loop disappears entirely because a key
/// nothing touches needs no clone to survive. `what_a_reconcile_allocates_rebuilding_against_refreshing_in_place`
/// measures both forms over one input and requires this one to allocate NOTHING in the covered case.
///
/// THE ANSWER IS UNCHANGED, and that is asserted rather than asserted-to-be-obvious: the same
/// fixture builds both shapes over all-covered, half-covered and none-covered inputs and requires
/// the resulting maps to be equal, plus a check that a covered address really did change so the
/// agreement cannot be two forms agreeing on having done nothing.
/// `pub(super)` only so `reconcile_allocation` can price THE SHIPPED FUNCTION rather than a
/// transcription of it. The arm that no longer exists in the tree has to be transcribed there;
/// this one does not, and a fixture that copied it could drift from it silently.
pub(super) fn reconcile_timestamped_series_membership_in_place<K, S>(
    target: &mut BTreeMap<K, S>,
    block_derived: impl IntoIterator<Item = (K, S)>,
) where
    K: Ord,
    S: super::timestamped_series::TimestampedSeries,
{
    reconcile_timestamped_series_membership_with_current(target, block_derived, |_, _| false);
}

fn reconcile_timestamped_series_membership_with_current<K, S>(
    target: &mut BTreeMap<K, S>,
    block_derived: impl IntoIterator<Item = (K, S)>,
    keep_current: impl Fn(&K, &ElementEntry) -> bool,
) where
    K: Ord,
    S: super::timestamped_series::TimestampedSeries,
{
    for (key, block_series) in block_derived {
        match target.get_mut(&key) {
            // PRESENT IN BOTH: the persisted series keeps exactly its own timestamps -- no
            // resurrection of evicted points, no loss on a failed block read -- and each address is
            // refreshed from the derived view where that view has one. An overwrite, not a build.
            Some(series) => {
                for (timestamp_ms, address) in series.points_mut() {
                    if keep_current(&key, address) {
                        continue;
                    }
                    if let Some(fresh) = block_series.get(timestamp_ms) {
                        *address = fresh.clone();
                    }
                }
            }
            // ABSENT FROM THE PERSISTED MAP: rebuilt from the block, which is the legitimate
            // rebuild-from-bucket-index case. Moved in, not copied.
            None => {
                target.insert(key, block_series);
            }
        }
    }
    // A key the derived view does not carry needs no clause at all now. It is already in `target`
    // and nothing above removes it, which is what the final loop used to achieve by cloning every
    // such series into a new map.
}

/// The derived view, with every element the DURABLE map holds and it does not AND WHOSE BLOCK IS
/// STILL THERE.
///
/// One rule for the three kinds whose element identity is spelled into a element name. The derived
/// view wins where both have an element -- it reflects the delta fold, which the persisted map does
/// not, because `apply_key_states` folds `features` and the control-state maps and not these three.
/// The persisted map keeps anything the derived view could not produce, which is what makes skipping
/// an unreadable name safe: the element stays, it just does not come back through the name.
///
/// Per ELEMENT rather than per KEY. A per-key rule -- which is what the `control_state` arm uses, for
/// a reason that holds there and not here -- would drop every element the fold added to a key the
/// persisted map already had.
///
/// # AND THE PERSISTED MAP IS ONLY AS NEW AS THE SNAPSHOT IT CAME OUT OF
///
/// `set_index_serde` and its siblings persist these maps as part of the BASE INDEX, written at
/// compaction or unload. The bucket index this function's derived view is built from is newer than
/// that: the bucket-dump fold has already replayed the dumped suffix over it by the time the
/// reconcile runs (`load_index_base` folds at one statement and reconciles at the next), and
/// `fold_delta_block_items` makes the delta authoritative for every key it covers -- "every existing
/// live block entry for a covered key is removed first ... then the delta's live items are inserted".
///
/// So a member removed after the last base-index write is GONE from the block index and PRESENT in
/// the persisted map, and this function used to hand it back. #2017 drove exactly that: resident map
/// 2 members, live block index 1. It is the reason a set listing could not be served from
/// `shard.bucket_index.sets`.
///
/// THE QUESTION ASKED IS #2005's, AND IT IS ASKED OF THE OTHER INPUT NOW. #2005 fixed a resurrection
/// on this same function from the CARRY side -- `fold_carried_container_elements` applies the delta
/// records' carried elements once, after the block index settles, keeping only those whose block is
/// still at the carried address. That fix was complete for the carry and never looked at the
/// persisted map, which is a different input reaching the same merge: one is built during the load,
/// the other is read off disk and is simply older. Both answer `live_block_key` against the finished
/// index now.
///
/// WHY THIS KEEPS #1989's ELEMENT AND DROPS #2017's, which is what makes it the right question
/// rather than a narrowing of the function's job. #1989's case is a block whose element name cannot be
/// decoded: the derived view cannot NAME the element while its block sits in the index, so the block is
/// live at the persisted address and the element is kept -- the merge still does the job it was added
/// for. #2017's case is a block that is not in the index at all, so nothing is live at that address
/// and the element is dropped. The rule holds for a key the delta covered and one it did not: an
/// untouched key's blocks are still exactly where the base index put them.
///
/// A PERSISTED KEY WITH NO SURVIVING ELEMENT NOW GETS NO ENTRY AT ALL. This used to run
/// `derived.entry(key).or_default()` before looking at a single element, so a persisted key whose
/// every block had gone -- and a persisted key holding an empty map -- installed an EMPTY inner map
/// under a live key. `record_exists_exact` reads `contains_key` on these maps, so that was a key
/// EXISTS answered 1 for and every listing answered empty for, arriving by reload rather than by
/// `SetRemove`. The entry is created only where an element survives.
pub(super) fn fill_absent_elements<K, M>(
    mut derived: std::collections::HashMap<K, M>,
    persisted: std::collections::HashMap<K, M>,
    live: &std::collections::HashSet<super::LiveBlockKey>,
    resurrections_refused: &mut usize,
) -> std::collections::HashMap<K, M>
where
    K: std::hash::Hash + Eq + Clone,
    M: super::ElementMap
        + IntoIterator<
            Item = (
                <M as super::ElementMap>::Element,
                <M as super::ElementMap>::Value,
            ),
        >,
    <M as super::ElementMap>::Value: super::CarriedValue,
{
    for (key, elements) in persisted {
        for (element, value) in elements {
            if !live.contains(&super::live_block_key(value.carried_address())) {
                *resurrections_refused += 1;
                continue;
            }
            // `insert_element_if_absent` and NOT `insert_element`: the derived value wins where it
            // exists. The two merges over `ElementMap` want opposite things from a collision -- see
            // the trait -- and this is the one that must not let the older durable map overwrite a
            // newer derived address.
            derived
                .entry(key.clone())
                .or_default()
                .insert_element_if_absent(element, value);
        }
    }
    derived
}

pub(super) fn reconcile_secondary_views_from_bucket_index(
    block_store: &BlockStore,
    shard: &mut ShardState,
) {
    reconcile_secondary_views(block_store, shard, None);
}

pub(super) fn reconcile_secondary_views(
    block_store: &BlockStore,
    shard: &mut ShardState,
    checkpoint_wal: Option<(&crate::wal::LocalWriteAheadLogStore, ShardId)>,
) {
    if shard.bucket_index.bucket_map.is_empty() {
        return;
    }

    let entries = collect_bucket_index_live_block_entries(shard)
        .into_iter()
        .filter(|entry| !entry.deleted)
        .collect::<Vec<_>>();

    // THE BLOCKS THE FINISHED INDEX STILL HOLDS, by address, for the three merges below. This is the
    // question `fold_carried_container_elements` asks of the fold's carried elements, asked of the
    // merge's other input -- the persisted map, which is the older of the two.
    //
    // BUILT FROM `entries`, AND THAT IS THE WHOLE CARE IN IT, not a convenience. The obvious source
    // is a walk of `shard.bucket_index.bucket_map`, and it is WRONG: a RELEASED bucket's blocks are
    // absent from `bucket_map` ON PURPOSE while the elements are still live, and
    // `collect_bucket_index_live_block_entries` supplements exactly those back in from the model
    // maps -- "what this returns is what the bucket index WOULD say if nothing were released".
    // Filtering against the raw `bucket_map` would therefore DROP every container element in a
    // released bucket, on any of the five reconcile sites a release can be followed by. Taking the
    // set from the same `entries` the derived view is built from means the filter and its subject
    // read one population, so the filter can only ever remove what the derived view also lacks.
    let live_blocks_by_address: std::collections::HashSet<super::LiveBlockKey> = entries
        .iter()
        .map(|entry| super::live_block_key(&entry.address))
        .collect();

    // A packed log page can retain an overwritten timestamp for its other live points.
    // Its synthetic address generation is not write order. Keep the captured point's
    // address only when this same Feature key still files that resident page.
    let mut live_feature_log_pages = HashMap::<
        std::sync::Arc<str>, std::collections::HashSet<ElementEntry>,
    >::new();
    for entry in &entries {
        if entry.kind.as_str() == "feature"
            && entry.address.block_slab_id() == super::HOT_BLOCK_SLAB_ID
        {
            live_feature_log_pages.entry(Arc::clone(&entry.object_key))
                .or_default().insert(entry.address.clone());
        }
    }

    if entries.is_empty() {
        return;
    }

    // A REBUILD FILLS NO CACHE. The blocks read below rebuild the views and are dropped; a
    // later client read that wants one reads it, and only that read fills the block cache.
    // THE KEY A BLOCK IS WARMED UNDER MUST BE THE KEY THE READ PATH BUILDS, and the read path now
    // derives the bucket from the object key over the shard's range. Deriving it the same way here
    // is what keeps a warmed block findable; taking the bucket from where the block is FILED would
    // differ for a block filed under a stale range, and the miss would be silent -- a cold read
    // that still answers, which no test can see as a failure.
    let (start_routing_bucket, end_routing_bucket) = shard.routing_range();

    let mut saw_strings = false;
    // No `saw_sets` / `saw_lists` / `saw_zsets`: those three merges are unconditional now. See the
    // note at the merges for why the flags were not a protection for these arms -- each was set
    // before its own decode, so it only ever said "the index mentions this kind".
    let mut saw_features = false;
    let mut saw_control_state = false;
    let mut saw_context_events = false;
    let mut saw_context_indexes = false;
    let mut saw_context_audits = false;
    let mut saw_context_entities = false;
    let mut saw_context_children = false;
    let mut saw_context_summaries = false;
    let mut saw_context_compressions = false;

    let mut strings = HashMap::new();
    let mut hashes = HashMap::<super::state::ModelKey, super::hash_field_map::HashFieldMap>::new();
    let mut sets = HashMap::<super::state::ModelKey, BTreeMap<Vec<u8>, ElementEntry>>::new();
    let mut lists = HashMap::<super::state::ModelKey, BTreeMap<i64, ElementEntry>>::new();
    let mut zsets = HashMap::<super::state::ModelKey, BTreeMap<Vec<u8>, (u64, ElementEntry)>>::new();
    // SLOTS NOW, as the four context kinds' accumulators already are: the reconcile
    // takes one type parameter for both sides and the target is the consolidated map's
    // inner table.
    let mut features =
        HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    let mut control_state = HashMap::<super::state::ModelKey, BTreeMap<u64, i64>>::new();
    let mut control_state_blocks = HashMap::new();
    // The dedup ledger entries the series blocks carry, (composite key, expiry).
    let mut control_state_dedup = Vec::<(super::state::ModelKey, u64)>::new();
    // SLOTS, as every other context kind's accumulator is now.
    let mut context_events = HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    let mut context_event_timeline = HashMap::<std::sync::Arc<str>, BTreeMap<u64, u64>>::new();
    // THE ACCUMULATOR MATCHES THE FIELD, as `features` and `context_events` above already do:
    // both helpers this map is handed to -- `insert_timestamped_secondary_view` and
    // `reconcile_timestamped_series_membership_in_place` -- are generic over the series type, so
    // this builds the array directly instead of building a B-tree to convert and throw away.
    // SLOTS, as every other context kind's accumulator is now.
    let mut context_indexes = HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    // The accumulator matches the field, as `features`, `context_events` and `context_indexes`
    // above already do: both helpers this is handed to are generic over the series type, so it
    // builds the array directly rather than a B-tree to convert and throw away.
    // THE ACCUMULATOR IS SLOTS NOW, as `context_children` above already is: the
    // reconcile takes ONE type parameter for both sides and the target is the
    // consolidated map's inner table. `ObjectSlot` implements `TimestampedSeriesWrite`,
    // so `insert_timestamped_secondary_view` fills it unchanged.
    let mut context_audits =
        HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    // SLOTS. The ordered key this one carries is an ENTITY HASH, not an instant -- see the
    // `context_entities` door -- but the pair is the same shape a slot stores.
    let mut context_entities = HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    // The accumulator matches the field, as `features`, `context_events` and `context_indexes`
    // above already do: both helpers this is handed to are generic over the series type, so it
    // builds the array directly rather than a B-tree to convert and throw away.
    // THE ACCUMULATOR IS SLOTS NOW, because the reconcile below takes ONE type parameter for
    // both sides and the target is the consolidated map's inner table. `ObjectSlot` implements
    // `TimestampedSeriesWrite`, so `insert_timestamped_secondary_view` fills it unchanged.
    let mut context_children =
        HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    // The accumulator matches the field, as `features`, `context_events` and `context_indexes`
    // above already do: both helpers this is handed to are generic over the series type, so it
    // builds the array directly rather than a B-tree to convert and throw away.
    // THE ACCUMULATOR IS SLOTS NOW, as `context_children` above already is: the
    // reconcile takes ONE type parameter for both sides and the target is the
    // consolidated map's inner table. `ObjectSlot` implements `TimestampedSeriesWrite`,
    // so `insert_timestamped_secondary_view` fills it unchanged.
    let mut context_summaries =
        HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();
    // The accumulator matches the field, as `features`, `context_events` and `context_indexes`
    // above already do: both helpers this is handed to are generic over the series type, so it
    // builds the array directly rather than a B-tree to convert and throw away.
    // THE ACCUMULATOR IS SLOTS NOW, as `context_children` above already is: the
    // reconcile takes ONE type parameter for both sides and the target is the
    // consolidated map's inner table. `ObjectSlot` implements `TimestampedSeriesWrite`,
    // so `insert_timestamped_secondary_view` fills it unchanged.
    let mut context_compressions =
        HashMap::<std::sync::Arc<str>, super::object_record::ObjectSlot>::new();

    let read_checkpoint_wal = |entry: &LiveBlockEntry| {
        let (store, shard_id) = checkpoint_wal?;
        if !crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
            return None;
        }
        let object = expected_live_block_object_id(shard_id, entry);
        let element = entry.element_name.as_deref();
        let placements = &shard.wal_resident_blocks;
        let placement = placements.get(&super::block_in_wal::wal_resident_address_key(
            object, super::live_block_key(&entry.address),
        )).or_else(|| placements.get(&super::block_in_wal::wal_resident_key(object, element)))
            .or_else(|| placements.get(&super::block_in_wal::wal_resident_key(object, None)))?;
        super::block_in_wal::read_block_from_checkpoint_record(
            store, shard_id, placement.log_id, placement.sequence, None, object, element,
            &entry.address,
        )
    };

    for entry in entries {
        match entry.kind.as_str() {
            "string" => {
                saw_strings = true;
                strings.insert(
                    Arc::clone(&entry.object_key),
                    super::state::ReconstructedStringRow {
                        filed_bucket: entry.filed_bucket(),
                        address: entry.address,
                    },
                );
            }
            // THE FOUR CONTAINER KINDS DERIVE NOTHING NOW, AND THE REASON IS STRUCTURAL.
            //
            // Each of these was its own arm reading the element out of `entry.element_name`: a hash
            // field name verbatim, a set member as `hex::decode`, a zset member the same, a list
            // position as sixteen hex digits of a biased sequence word. An index entry has no
            // element name -- it names a BLOCK -- so there is no longer an input to decode. This is
            // not "the name could not be read this time", which is what the four arms counted and
            // printed; it is "an entry cannot carry an element name at all".
            //
            // SO THE DERIVED VIEW FOR THESE KINDS IS EMPTY, AND THE DURABLE MAPS ARE THE SOLE
            // SOURCE. All four of `shard.bucket_index.hashes`, `shard.bucket_index.sets`, `shard.bucket_index.zsets` and `shard.bucket_index.lists`
            // carry `#[serde(default)]`, so all four are written and read back; the version stamp
            // refuses an index written before the collapse, so there is no older index whose names
            // would have been the only copy. This is what the `durable_outranks_derived` arms are
            // about, and why they are RESTATED rather than deleted: the divergence they plant --
            // an index naming an element the durable map does not hold -- can no longer be
            // represented, which is a stronger claim than measuring it absent.
            //
            // WHAT IS DELETED WITH THE ARMS, so it is not mistaken for a behaviour change:
            //
            //   * `unreadable_names`, incremented only by these four arms. With no entry able to
            //     name an element it would have counted EVERY live container block and printed a
            //     line on every load of every populated store, reporting a structural fact as an
            //     anomaly.
            //   * `derived_scores`, incremented only by the zset arm, where a member the durable
            //     map did not hold took a placeholder score. No member is derived here at all now,
            //     so no placeholder is ever minted -- the zset score has exactly one source, which
            //     is the direction that counter was tracking.
            //   * `outranked_scores`, which was ALREADY always zero and said so in its own
            //     message. It goes with the message it was printed in rather than being left as a
            //     term that cannot be nonzero.
            //
            // AND THE RECONCILE FOR ALL FOUR STAYS, which is the part a reader must not take as
            // dead with the derivation. `reconcile_from_durable` is `fill_absent_elements(derived,
            // persisted, live, refused)`: the persisted map is deserialized BEFORE it and the call
            // FILTERS that map against the live block set as well as merging the derived view in.
            // With an empty derived view the merge contributes nothing and the filter still drops a
            // persisted element whose block the finished index does not hold -- so removing the call
            // would leave MORE in the resident map, not less. The note above the four calls already
            // records that running them with an empty derived view is the safe direction.
            "hash" | "set" | "zset" | "list" => {}
            "feature" => {
                saw_features = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut features,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            "sequence" => {
                saw_features = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut features,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            "control_state" => {
                saw_control_state = true;
                if let Ok(bytes) = block_store.read(&entry.address) {
                    // An unreadable block is COUNTED: this used to be an `if let Ok` that left the
                    // series absent without a word. It is still left absent, because a zero series
                    // would be a plausible wrong answer.
                    match decode_control_state_block(&bytes) {
                        Ok((series, dedup)) => {
                            // The key's dedup ledger entries ride in its block: restore them with
                            // the series, in the composite spelling the write path uses.
                            for (uuid, expires_at) in dedup {
                                control_state_dedup.push((
                                    std::sync::Arc::from(format!("{}\u{1}{uuid}", entry.object_key).as_str()),
                                    expires_at,
                                ));
                            }
                            control_state
                                .insert(std::sync::Arc::from(&entry.object_key[..]), series);
                        }
                        Err(reason) => note_unreadable_control_state_block(&entry.object_key, &reason),
                    }
                }
                control_state_blocks.insert(entry.object_key.as_ref().into(), entry.address);
            }
            "context_event" => {
                saw_context_events = true;
                insert_context_event_views(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut context_events,
                    &mut context_event_timeline,
                    entry.object_key.clone(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            "context_index" => {
                saw_context_indexes = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut context_indexes,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            "context_audit" => {
                saw_context_audits = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut context_audits,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            "context_entity" => {
                saw_context_entities = true;
                if let Some((collection_key, entity_hash)) =
                    split_context_entity_key(&entry.object_key)
                {
                    // A SLOT, AND `set` RATHER THAN `insert`. The accumulator holds slots now;
                    // the ordered key is the ENTITY HASH for this kind, which is why the variable
                    // keeps that name through the write.
                    context_entities
                        .entry(std::sync::Arc::from(&collection_key[..]))
                        .or_default()
                        .set(entity_hash, entry.address);
                }
            }
            "context_child" => {
                saw_context_children = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut context_children,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            // "context_embedding" entries from pre-retirement indexes fall through to the
            // ignore arm below: the rows they addressed have no readers left.
            "context_summary" => {
                saw_context_summaries = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut context_summaries,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            "context_compression" => {
                saw_context_compressions = true;
                insert_timestamped_secondary_view(
                    block_store,
                    read_checkpoint_wal(&entry),
                    &mut context_compressions,
                    entry.object_key.to_string(),
                    entry.address,
                    Some(block_routing_bucket(
                        &entry.object_key,
                        start_routing_bucket,
                        end_routing_bucket,
                    )),
                );
            }
            _ => {}
        }
    }

    if saw_strings {
        // AN OVERWRITE, NOT A BUILD -- which is the rule this function already states two
        // paragraphs below for the three element-name-named kinds, and which `strings` now owes too.
        //
        // This ASSIGNED a table of fresh `ObjectSlot::default()` rows, one per derived key. That
        // cost nothing while a row WAS an address: a default slot carrying the derived address was
        // the whole of the old row. The row carries this object's BLOCK REFS now, so rebuilding it
        // left every string block named by nothing -- measured as
        // `address_footprint::the_warm_block_is_found_under_the_key_the_other_side_wrote` tripping
        // `update_bucket_layout`'s "a live block with no identity beside it while the inversion DOES
        // name positions". Same class as the wholesale `shard.bucket_index = ...` that
        // `CoreIndex::install_reconstructed` replaced: a durable thing moved into a structure
        // something rebuilds.
        //
        // THE DERIVED VIEW IS STILL THE AUTHORITY ON WHICH KEYS EXIST, which the assignment made it
        // by construction and this has to make explicit: a key the view does not carry is dropped,
        // exactly as before. What is kept is the ROW's own state for a key it does carry.
        shard.install_reconstructed_string_addresses(strings);
    }
    // MERGED, NOT ASSIGNED, for the three kinds whose element identity is spelled into an element name
    // name. These three used to read `shard.zsets = zsets;` and so on, which throws a DURABLE map
    // away in favour of a view rebuilt by parsing those names: a store written with one score came
    // back with another when only the name was changed, and the persisted map -- which
    // `zset_index_serde` writes as (member, (score, address)) -- had no say.
    //
    // NOT the per-key rule the `control_state` arm below uses, and the difference matters.
    // `control_state` keeps the persisted series wholesale for every key it has, because its block is
    // a copy of the series. These three cannot: `apply_key_states` folds `features` and the
    // control-state maps out of the delta log and NOT `sets`, `zsets` or `lists`, so the derived view
    // is the only path by which a folded element reaches them. Taking the durable map wholesale per
    // key would drop exactly those.
    //
    // So the rule is per ELEMENT: the derived view decides which elements exist and which block backs
    // each, because it reflects the fold; the durable map supplies what the name merely re-spells,
    // and keeps any element the derived view could not produce.
    let mut resurrections_refused = 0usize;
    // UNCONDITIONAL, WHERE THESE THREE USED TO BE GATED ON `saw_lists` / `saw_zsets` / `saw_sets`,
    // and that is part of the change rather than tidying.
    //
    // Each flag is set at the TOP of its arm, BEFORE the element name decode. `saw_hashes` -- which
    // #2016 moved INSIDE its match, for a reason that applied to an arm with no durable map behind
    // it -- is GONE entirely now that the hash arm merges like the others, so that contrast is
    // history rather than a live difference. So `saw_sets == false` does not mean "no set entry
    // decoded"; it means the settled
    // block index holds NO SET BLOCK AT ALL. Skipping the merge there left the deserialized persisted
    // map standing WHOLE, unfiltered: a store whose every set block was removed after its last base
    // index write reloaded with a full resident map and an empty block index, which is the
    // over-complete state again by the one route the merge never saw.
    //
    // Running the merge with an empty derived view is safe here for the reason the filter is safe at
    // all: it drops only a persisted element whose address matches no live block in the finished
    // index. That trusts the index exactly as far as this function already trusts it two arms up,
    // where `shard.strings = strings` and `shard.bucket_index.hashes = hashes` assign the derived view WHOLESALE.
    {
        shard.bucket_index.lists.reconcile_from_durable(
            lists,
            &live_blocks_by_address,
            &mut resurrections_refused,
        );
    }
    {
        shard.bucket_index.zsets.reconcile_from_durable(
            zsets,
            &live_blocks_by_address,
            &mut resurrections_refused,
        );
    }
    {
        shard.bucket_index.sets.reconcile_from_durable(
            sets,
            &live_blocks_by_address,
            &mut resurrections_refused,
        );
    }
    // THE FOURTH KIND, AND THE REASON IT WAS THE ODD ONE OUT IS GONE. `hashes` is durable now
    // (`engine_storage_state.rs` carries `#[serde(default)]`, not `skip_serializing`), so there is a persisted map
    // to outrank a name this code could not read -- which is the whole consolation the other three
    // arms had and this one did not. The `saw_hashes` gate went with it: that flag existed ONLY to
    // stop a wholesale assignment of a derived-empty map over a live one, and a merge cannot do
    // that. Leaving the flag would have reproduced, for `hashes`, exactly the hole the note above
    // describes for the other three -- a skipped merge leaves the deserialized persisted map
    // standing WHOLE and unfiltered.
    {
        shard.bucket_index.hashes.reconcile_from_durable(
            hashes,
            &live_blocks_by_address,
            &mut resurrections_refused,
        );
    }
    if resurrections_refused > 0 {
        // Said out loud, because a refusal here is the merge declining to serve something the
        // durable map still lists. The same sentence `fold_carried_container_elements` prints for
        // the other input to this merge.
        eprintln!(
            "reconcile: {resurrections_refused} persisted container element(s) named a block the \
             finished index does not hold and were not restored, over {} live block(s)",
            live_blocks_by_address.len()
        );
    }
    let (block_read_failures, block_decode_failures) = view_rebuild_block_failure_counts();
    if block_read_failures > 0 || block_decode_failures > 0 {
        // SAID OUT LOUD, like the line below it. These were the quietest of the lot: an
        // `.unwrap_or_default()` inside a helper, with no counter and no message, on the only copy
        // two kinds have.
        eprintln!(
            "reconcile: {block_read_failures} block(s) could not be read and {block_decode_failures} \
             could not be decoded while rebuilding the timestamped views; neither contributed an \
             empty series"
        );
    }
    // THE THREE-COUNTER MESSAGE THAT STOOD HERE IS GONE, AND NOT BECAUSE IT WAS NOISY.
    //
    // It printed `unreadable_names`, `outranked_scores` and `derived_scores`. None of the three can
    // now be nonzero: the first two were incremented only by the four container arms, which derive
    // nothing any more, and `outranked_scores` was ALREADY always zero and said so in its own text.
    // A message whose condition cannot be true is not a quiet message, it is a claim that nothing
    // can check -- and leaving it would have read as coverage of a decode that no longer happens.
    // The reason the decode no longer happens is written at the combined container arm above.
    if saw_features {
        reconcile_timestamped_series_membership_with_current(
            shard.features_mut(), features, |key, address| {
                live_feature_log_pages.get(key).is_some_and(|pages| {
                    pages.contains(address)
                })
            },
        );
        // The feature numeric view + rollup are derived from the feature series; drop them so
        // they rebuild lazily from the series reconcile just materialized.
        super::control_rollup::feature_clear_all(shard);
    }
    if saw_control_state {
        // The serialized i64 series is authoritative (the block is a copy of it): keep the
        // persisted series where present and use the block-derived series only for keys the
        // persisted map does not have, so a transient block-read failure never drops a durable
        // control-state key.
        // THROUGH THE DOOR, AND DEREFERENCED ON THE LEFT. `take` wants the `&mut HashMap` the
        // door already returns, not a `&mut` to it, and an assignment target needs the write door
        // with a `*` -- E0615 reports an assignment target exactly like a read, so the door pass
        // gave this site the read accessor.
        let persisted = std::mem::take(shard.control_state_mut());
        let mut merged = control_state;
        merged.extend(persisted);
        *shard.control_state_mut() = merged;
        // The ledger entries the blocks carried. An entry already held stays unless the block's is
        // later: the longer lapse wins, so a restore never shortens a dedup window.
        for (composite, expires_at) in control_state_dedup {
            let held = shard.control_state_uuid_mut().entry(composite).or_insert(expires_at);
            *held = (*held).max(expires_at);
        }
        // CONVERTED AT THE BOUNDARY, so the walk that built this map keeps producing bare
        // addresses and no reconcile site moves. Each address becomes a record whose other slots
        // are default -- which is correct here: a reconcile re-derives addresses from the bucket
        // index and has no deadline or dirty state to carry, and the dirty flags are cleared on
        // load anyway.
        shard.set_all_control_state_blocks(
            control_state_blocks
                .into_iter()
                .map(|(key, address)| {
                    let mut record = super::object_record::ObjectRecord::default();
                    record.set_address(&address);
                    (key, record.into())
                })
                .collect(),
        );
        // The rollup ladder is a derived view of control_state; drop it so it rebuilds
        // lazily from the series reconcile just materialized.
        super::control_rollup::clear_all(shard);
    }
    if saw_context_events {
        // THE GENERIC RECONCILE, HANDED THE ARRAY MAP DIRECTLY. Under a live mirror this had to
        // be wrapped in a bulk mutator that re-mirrors on exit, and between entry and exit the two
        // copies disagree where a concurrent reader can see it. One live map, no window.
        reconcile_timestamped_series_membership_in_place(
            shard.context_events_mut(),
            context_events,
        );
        // The time index is derived state: rebuild it wholesale from what the blocks actually
        // carried rather than reconciling it, so it can never reference an event id that
        // membership reconciliation just dropped from the primary map.
        // TAKEN OUT AND PUT BACK, because the membership this filters on is now read through a
        // method on the shard rather than a field of it, and a method borrows the whole shard. The
        // field-splitting borrow this replaces was only ever available because both sides were
        // fields; the move is what keeps the filter reading the authoritative map.
        let mut timeline = context_event_timeline;
        timeline.retain(|object_key, index| {
            match shard.context_events().get(object_key) {
                None => false,
                Some(series) => {
                    index.retain(|_, event_id_hash| series.get(*event_id_hash).is_some());
                    !index.is_empty()
                }
            }
        });
        shard.context_event_timeline = timeline;
    }
    if saw_context_indexes {
        reconcile_timestamped_series_membership_in_place(
            shard.context_indexes_mut(),
            context_indexes,
        );
    }
    if saw_context_audits {
        reconcile_timestamped_series_membership_in_place(
            shard.context_audits_mut(),
            context_audits,
        );
    }
    if saw_context_entities {
        // THE LEFT-HAND SIDE OF AN ASSIGNMENT NEEDS THE WRITE DOOR, DEREFERENCED.
        // E0615 reported this site the same way it reports a read, because an
        // assignment target does "take the value of" the field -- so the door pass
        // gave it the read accessor and rustc rejected the left-hand side.
        *shard.context_entities_mut() = context_entities.into_iter().collect();
    }
    if saw_context_children {
        reconcile_timestamped_series_membership_in_place(
            shard.context_children_mut(),
            context_children,
        );
    }
    if saw_context_summaries {
        reconcile_timestamped_series_membership_in_place(
            shard.context_summaries_mut(),
            context_summaries,
        );
    }
    if saw_context_compressions {
        reconcile_timestamped_series_membership_in_place(
            shard.context_compressions_mut(),
            context_compressions,
        );
    }

    // THE SHARD THE STATE IS SERVED UNDER, resolved before the mutable borrow below. A state that
    // entered the engine carries it, and a restart's load names it before calling here. It is never
    // a guess: if it is absent the layout is reclassified from the set the mutation sites already
    // maintain rather than rebuilt against an invented shard.
    let shard_id = shard.shard_id();
    // THE INVERSION IS HOISTED, AND THE TWO BORROWS ARE SPLIT BY NAMING THE FIELDS. The derive
    // reads the object lookup while this loop holds the bucket map mutably, and both are fields of
    // one index -- so the split has to be written where the places are named, rather than inside a
    // method that would borrow the whole index. Built ONCE above a whole-shard pass, which is the
    // order that pass already pays; built per bucket it would be that order per bucket.
    let index = &mut shard.bucket_index;
    let keys = crate::engine::state::BlockKeysByPosition::from_homes(
        &index.objects,
        &index.object_block_lookup,
        &index.hashes,
        &index.sets,
        &index.zsets,
        &index.lists,
    );
    for bucket in index.bucket_map.values_mut() {
        match shard_id {
            Some(shard_id) => update_bucket_layout(shard_id, bucket, &keys),
            None => classify_bucket_layout_in_place(bucket),
        }
    }

}

/// Blocks a load-path view rebuild could not READ, and blocks it read and could not DECODE.
///
/// TWO COUNTERS AND NOT ONE, because the `.unwrap_or_default()` these replace made THREE different
/// outcomes into the same empty series: a read that failed, a payload in the pre-packed format, and a
/// payload that is packed and corrupt. The middle one is a legitimate thing to find in an old store;
/// the other two are faults. A single counter over all three cannot be floored at zero on a corpus
/// that contains the middle one, so it would have to be floored at "whatever it was", which is not a
/// claim about anything.
pub static VIEW_REBUILD_BLOCK_READ_FAILURES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub static VIEW_REBUILD_BLOCK_DECODE_FAILURES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many blocks a view rebuild could not read, and how many it could not decode, in this process.
pub fn view_rebuild_block_failure_counts() -> (u64, u64) {
    (
        VIEW_REBUILD_BLOCK_READ_FAILURES.load(std::sync::atomic::Ordering::Relaxed),
        VIEW_REBUILD_BLOCK_DECODE_FAILURES.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Forget both counts, so a test measures its own load.
pub fn reset_view_rebuild_block_failure_counts() {
    VIEW_REBUILD_BLOCK_READ_FAILURES.store(0, std::sync::atomic::Ordering::Relaxed);
    VIEW_REBUILD_BLOCK_DECODE_FAILURES.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// `block_store.read`, with the failure COUNTED instead of flattened into an empty series.
///
/// NO TEST SEAM, DELIBERATELY, and the reason is a mutation result rather than a matter of style. A seam
/// was written here first, modelled on `fail_compaction_block_read_after_for_test`. A mutant that
/// deleted the counter from the REAL `Err(_)` arm then SURVIVED, because every fixture failed its
/// reads through the seam and nothing exercised the arm that runs in production. A torn block is
/// producible on demand -- truncate the slab files the store was written into -- so the seam was
/// buying a `cfg(test)` hook to cover a path it is not on. The guards tear the files instead.
fn read_block_for_view_rebuild(block_store: &BlockStore, address: &ElementEntry) -> Option<Vec<u8>> {
    match block_store.read(address) {
        Ok(bytes) => Some(bytes),
        Err(_) => {
            VIEW_REBUILD_BLOCK_READ_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            None
        }
    }
}

pub(super) trait TimestampedSeriesTarget<K, S> {
    fn series_for_key(&mut self, key: K) -> &mut S;
}

impl<K: std::hash::Hash + Eq, S: Default> TimestampedSeriesTarget<K, S> for HashMap<K, S> {
    fn series_for_key(&mut self, key: K) -> &mut S {
        self.entry(key).or_default()
    }
}

impl<K: Ord, S: Default> TimestampedSeriesTarget<K, S> for BTreeMap<K, S> {
    fn series_for_key(&mut self, key: K) -> &mut S {
        self.entry(key).or_default()
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn insert_timestamped_secondary_view<K, S>(
    block_store: &BlockStore,
    checkpoint_bytes: Option<Vec<u8>>,
    target: &mut impl TimestampedSeriesTarget<K, S>,
    object_key: String,
    address: ElementEntry,
    routing_bucket: Option<u32>,
)
where
    K: std::borrow::Borrow<str> + for<'a> From<&'a str>,
    S: super::timestamped_series::TimestampedSeriesWrite,
{
    // THROUGH THE SEAM, AND A FAILURE IS COUNTED RATHER THAN DEFAULTED TO AN EMPTY SERIES.
    //
    // This was `block_store.read(&address).ok()` feeding an `.unwrap_or_default()` thirty lines
    // below, so a block that could not be read contributed NO timestamps and the key still got an
    // entry -- an empty series under a live key, which is #2017's over-complete shape arriving by
    // reload instead of by removal.
    //
    // WHY IT IS LOSS HERE AND DEGRADATION ELSEWHERE, which is the reason this arm is the one that
    // had to change. `reconcile_timestamped_series_membership_in_place` keeps a persisted series the derived
    // view could not produce, and says so: "a transient read failure never drops a durable series".
    // That consolation is real for `features`, whose map IS serialized. It does not exist for
    // `context_events` or `context_indexes`: both are `skip_serializing` on `ShardState`
    // (`engine_storage_state.rs`), so the persisted map is EMPTY by construction and this derived view is the only
    // copy. A swallowed read there does not degrade an answer, it removes the events.
    let bytes = checkpoint_bytes.or_else(|| read_block_for_view_rebuild(block_store, &address));
    // THREE OUTCOMES, THREE ANSWERS, where there used to be one empty vector for all of them.
    let Some(bytes) = bytes else {
        // Counted inside the read. No entry is created: a key whose block could not be read is left
        // for the merge to supply from the durable map, which is exactly what the merge is for, and
        // an empty entry would tell `record_exists_exact` the key is here with nothing in it.
        return;
    };
    let timestamps = match decode_feature_block_strict(&bytes) {
        PackedFeatureBlockDecode::Packed(points) => points
            .into_iter()
            .map(|point| point.timestamp_ms)
            .collect::<Vec<_>>(),
        // A block from before the packed format. Not a fault and not counted as one -- it simply
        // names no timestamps, so it contributes none.
        PackedFeatureBlockDecode::Legacy => Vec::new(),
        PackedFeatureBlockDecode::Corrupt(_) => {
            VIEW_REBUILD_BLOCK_DECODE_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
    };
    if timestamps.is_empty() {
        // THE ENTRY IS CREATED ONLY WHERE A POINT SURVIVES, which is `fill_absent_elements`'s rule
        // after #2016 and holds here for the same reason: `target.entry(..).or_default()` ran before
        // a single point was looked at, so a block naming nothing installed an empty inner map under
        // a live key.
        return;
    }
    let series = target.series_for_key(K::from(object_key.as_str()));
    for timestamp_ms in timestamps {
        // A timestamp can physically live in MORE THAN ONE block: overwriting a timestamped point
        // with a new value writes a NEW block (higher, monotonic page_id/generation) while the OLD
        // block still physically contains that timestamp (kept live by its other points, so its
        // bucket-index entry is not removed). Reconstruction visits blocks in slab/offset order --
        // NOT write order -- so an unconditional insert let a STALE older block clobber the newer
        // one for a shared timestamp, and the value silently reverted to the old block's bytes on
        // reload. Keep the NEWEST block (highest address generation) per timestamp.
        // GET THEN SET, because `entry` is a `BTreeMap`-ism and this no longer names one. The
        // newest-block-wins rule is unchanged: absent, or at least as new, wins.
        let newest = match series.get(timestamp_ms) {
            None => true,
            Some(held) => address.generation().unwrap_or(0) >= held.generation().unwrap_or(0),
        };
        if newest {
            series.set(timestamp_ms, address.clone());
        }
    }
}

/// Rebuild the event primary map AND its time index from a physical block.
///
/// Events are keyed by event id hash, which -- unlike a timestamp -- is not recoverable from the
/// packed point header. It lives inside the encoded ContextEvent, so this decodes each point's
/// value rather than reading only its timestamp. The alternative, keying recovered events by
/// timeline key, would rebuild a map the read path can no longer address and silently strand
/// every event after a block-recovery load.
///
/// Newest-block-wins is preserved for the same reason it exists in the timestamped view: one
/// logical record can physically live in several blocks, and reconstruction visits blocks in
/// slab/offset order, not write order.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
pub(super) fn insert_context_event_views<K, S>(
    block_store: &BlockStore,
    checkpoint_bytes: Option<Vec<u8>>,
    // GENERIC OVER THE SERIES AND THE KEY, which is a change of mind from this branch's first
    // spelling and recorded as one rather than quietly reversed. That spelling named the array
    // map concretely and rested on two claims: that one caller means there is no second
    // representation for a bound to abstract over, and that the generation-aware upsert below
    // needed the B-tree `Entry` API. The second is false -- the upsert is written against `get`
    // and `set`, which the read and write traits both name -- and once it is written that way
    // the first stops deciding anything: `OwnedTimestampedSeries` implements
    // `TimestampedSeriesWrite`, so the bound costs this caller nothing and the next tenant
    // arrives without editing this signature.
    events: &mut HashMap<K, S>,
    timeline: &mut HashMap<K, BTreeMap<u64, u64>>,
    object_key: K,
    address: ElementEntry,
    routing_bucket: Option<u32>,
) where
    K: std::hash::Hash + Eq + std::borrow::Borrow<str> + Clone,
    S: super::timestamped_series::TimestampedSeriesWrite,
{
    // Through the same seam, counted the same way, and for the sharper reason: `context_events`
    // and `context_event_timeline` are rebuilt here and the primary map is `skip_serializing`, so
    // there is no durable copy behind this derived one.
    let bytes = checkpoint_bytes.or_else(|| read_block_for_view_rebuild(block_store, &address));
    let Some(bytes) = bytes else {
        return;
    };
    let points = match decode_feature_block_strict(&bytes) {
        PackedFeatureBlockDecode::Packed(points) => points,
        PackedFeatureBlockDecode::Legacy => Vec::new(),
        PackedFeatureBlockDecode::Corrupt(_) => {
            VIEW_REBUILD_BLOCK_DECODE_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
    };
    if points.is_empty() {
        return;
    }
    // THE KEY ARRIVES ONCE AND IS USED TWICE. This minted a second key with
    // `K::from` beside the owned one moved into the time index, so the
    // characters of every rebuilt event key existed twice. The caller hands in
    // the handle the block entry already holds; the clone is a refcount bump.
    let series = events.entry(object_key.clone()).or_default();
    let index = timeline.entry(object_key).or_default();
    for point in points {
        let Some(event) = super::context::context_from_bytes::<ContextEvent>(&point.value) else {
            continue;
        };
        index.insert(point.timestamp_ms, event.event_id_hash);
        // GET THEN SET, for the same reason as the timestamped view above: `entry` names a
        // `BTreeMap` and this no longer does. Newest-block-wins is unchanged, and a tie still
        // overwrites exactly as the occupied arm did.
        let newest = match series.get(event.event_id_hash) {
            None => true,
            Some(held) => address.generation().unwrap_or(0) >= held.generation().unwrap_or(0),
        };
        if newest {
            series.set(event.event_id_hash, address.clone());
        }
    }
}

pub(super) fn expected_live_block_object_id(shard_id: ShardId, entry: &LiveBlockEntry) -> u64 {
    stable_block_object_id(
        shard_id,
        entry.kind.as_str(),
        &entry.object_key,
    )
}

pub(super) fn validate_bucket_ownership_index(
    shard_id: ShardId,
    shard: &ShardState,
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> StorageBlockOwnershipValidation {
    validate_bucket_ownership_index_from_entries(
        shard_id,
        shard,
        &collect_live_block_entries(shard),
        start_routing_bucket,
        end_routing_bucket,
    )
}

#[cfg(test)]
thread_local! {
    static OWNERSHIP_INDEX_BLOCK_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "ownership_validation_lookup_tests.rs"]
mod ownership_validation_lookup_tests;

/// The same validation against live-block entries the caller ALREADY has.
///
/// `collect_live_block_entries` materializes every live block in the shard, and callers that need
/// several derived reports were each walking for their own copy. Taking a slice lets one walk
/// serve all of them. The wrapper above keeps the old signature for callers with nothing to share.
pub(super) fn validate_bucket_ownership_index_from_entries(
    shard_id: ShardId,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    start_routing_bucket: u32,
    end_routing_bucket: u32,
) -> StorageBlockOwnershipValidation {
    let mut validation = StorageBlockOwnershipValidation::default();
    let expected_buckets = entries
        .iter()
        .map(|entry| block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket))
        .collect::<BTreeSet<_>>();
    // Index each relevant bucket once rather than scanning its blocks for every entry.
    // Keep exactly the fields checked below; generation and deletion were not presence filters.
    let mut indexed_blocks = Vec::new();
    for routing_bucket in expected_buckets {
        if let Some(bucket) = shard.bucket_index.bucket_map.get(&routing_bucket) {
            indexed_blocks.extend(bucket.block_index.values().map(|block| {
                #[cfg(test)]
                OWNERSHIP_INDEX_BLOCK_VISITS.with(|visits| visits.set(visits.get() + 1));
                (
                    routing_bucket,
                    block.model_id(),
                    block.address.block_slab_id(),
                    block.address.offset(),
                    block.address.length(),
                    block.address.block_id(),
                )
            }));
        }
    }
    indexed_blocks.sort_unstable();
    indexed_blocks.dedup();
    for entry in entries {
        let expected_object_id = expected_live_block_object_id(shard_id, entry);
        let expected_routing_bucket =
            block_routing_bucket(&entry.object_key, start_routing_bucket, end_routing_bucket);
        let expected_block_id = entry.address.block_id();
        // THE OBJECT HALF OF THIS COMPARISON IS GONE, AND DELETING IT IS THE POINT. It compared
        // the id an address CARRIED against the id the terms DERIVE. An address carries none now,
        // so both sides would come from `expected_live_block_object_id` and the test could only
        // ever compare a value with itself -- a check that cannot fail, which reads exactly like a
        // check that passes. The filing comparison below is unaffected: `filed_bucket()` is the key
        // of the map the walk was iterating, so it remains two independent answers.
        // WHERE THE BLOCK IS, against where its KEY routes -- two independent answers, which is what
        // this report has to compare. It used to read the bucket off the ADDRESS, and an address's
        // bucket was written by the same expression `expected_routing_bucket` is: the comparison
        // was between a value and a copy of itself, and only an address carrying NONE could make it
        // fire. `filed_bucket()` is the key of the map the walk was iterating, so a block filed in a
        // bucket its key does not route to -- a stale range, a hand-moved entry -- fails here.
        let bucket_mismatch = entry
            .filed_bucket()
            .is_some_and(|actual| actual != expected_routing_bucket);
        if entry.filed_bucket().is_none() {
            validation.missing_owner_block_refs =
                validation.missing_owner_block_refs.saturating_add(1);
        }
        let bucket_block_present = shard
            .bucket_index
            .bucket_map
            .get(&expected_routing_bucket)
            .is_some_and(|bucket| {
                bucket.object_index.contains(&expected_object_id)
                    && indexed_blocks
                        .binary_search(&(
                            expected_routing_bucket,
                            entry.kind,
                            entry.address.block_slab_id(),
                            entry.address.offset(),
                            entry.address.length(),
                            expected_block_id,
                        ))
                        .is_ok()
            });
        if !bucket_block_present {
            validation.missing_owner_block_refs =
                validation.missing_owner_block_refs.saturating_add(1);
        }
        if bucket_mismatch {
            validation
                .mismatches
                .push(StorageRecoveryBlockOwnerMismatch {
                    object_key: entry.object_key.to_string(),
                    block_slab_id: entry.address.block_slab_id(),
                    offset: entry.address.offset(),
                    expected_object_id,
                    // An address carries no object id to disagree, so a row here is always a
                    // FILING mismatch. Reported absent rather than echoing `expected_object_id`,
                    // which would read as agreement that was never tested.
                    actual_object_id: None,
                    expected_routing_bucket,
                    actual_routing_bucket: entry.filed_bucket(),
                });
        }
    }
    validation
}


/// What the live-block walk reports for a RELEASED bucket, including the FILING.
///
/// WHY THIS EXISTS. mx#1949 gave `LiveBlockEntry` a `filed_bucket()` so five readers could stop
/// guessing a block's bucket out of its key, and mutated the two lines that set it on the
/// released-bucket supplement. That mutant SURVIVED, and mx#1949 reported it as unkillable by
/// construction: the supplement admits a block only when `address.routing_bucket()` is `Some`, so
/// every reader's `address.routing_bucket().or(entry.filed_bucket())` short-circuits before the
/// filing is ever consulted.
///
/// The first half of that is right and is asserted below -- no reader of the five can see this
/// field on this path, so the supplement's filing is PRODUCTION-INERT. The second half does not
/// follow. `filed_bucket()` is the walk's own answer to "which bucket is this block in", and
/// `collect_bucket_index_live_block_entries` states its contract in place: what it returns is
/// what the bucket index WOULD say if nothing were released. A released bucket's block reporting
/// no filing breaks that contract at the walk's own output, whether or not a reader looks --
/// and the next reader added, or an existing one that stops finding an explicit bucket on the
/// address, reads bucket 0 instead of the bucket the block is in.
///
/// So the mutant is killable, by comparing the walk's answer against the SAME walk before the
/// release rather than against a reader downstream of it.
#[cfg(test)]
mod released_supplement_guards {
    use super::release_refusal_guards::releasable_bucket;
    use super::{collect_live_block_entries, release_bucket_blocks};
    use crate::engine::state::ShardState;
    use std::collections::BTreeMap;

    /// The walk's answer, keyed by block. Element by element, never a count: a count is equal on
    /// a walk that returns the right number of blocks with the wrong answers on all of them.
    fn filings(shard: &ShardState) -> BTreeMap<String, Option<u32>> {
        collect_live_block_entries(shard)
            .iter()
            .map(|entry| (entry.object_key.to_string(), entry.filed_bucket()))
            .collect()
    }

    /// THE CONTROL, and it fires on the plant and on nothing else.
    ///
    /// `filings` has to be able to report `None`, or the equality in the test below holds
    /// because the comparison cannot express a difference. The model-map arm of the same walk --
    /// taken when `bucket_map` is empty -- genuinely does not know a filing and answers `None`
    /// for every block, which is the plant. The bucket-index arm on the same blocks answers
    /// `Some`, which is what says the `None`s are the arm and not the fixture.
    #[test]
    fn the_filing_comparison_can_report_a_missing_filing() {
        let mut shard = ShardState::default();
        let control_key = releasable_bucket(&mut shard, 7, "control-key");

        let from_the_index = filings(&shard);
        assert_eq!(
            from_the_index.get(&control_key),
            Some(&Some(7)),
            "the bucket-index arm must report a filing, or the plant below proves nothing",
        );

        // The plant: empty the bucket index so the walk takes its model-map arm, which has no
        // index to read a filing out of.
        shard.bucket_index.bucket_map.clear();
        let from_the_model_maps = filings(&shard);
        assert_eq!(
            from_the_model_maps.len(),
            1,
            "the model-map arm produced {} blocks; if it produces none this control measures \
             nothing",
            from_the_model_maps.len(),
        );
        assert_eq!(
            from_the_model_maps.get(&control_key),
            Some(&None),
            "the comparison used below cannot express a missing filing, so its equality is \
             satisfied by a walk that reports nothing at all",
        );
    }

    /// A RELEASED bucket's blocks report the bucket they are filed in, exactly as before the
    /// release.
    ///
    /// The assertion is SET EQUALITY against the walk's own answer taken before the release --
    /// not a count, and not "every filing is non-empty". Doing too little here is silent: a block
    /// whose filing has been dropped is still returned, still live, still the right block, and
    /// reads as a block that simply has no bucket.
    #[test]
    fn a_released_buckets_blocks_still_report_the_bucket_they_are_filed_in() {
        let mut shard = ShardState::default();
        let released_key = releasable_bucket(&mut shard, 7, "released-key");
        let resident_key = releasable_bucket(&mut shard, 9, "resident-key");
        assert_ne!(
            released_key, resident_key,
            "the two fixture keys must differ, or one block overwrote the other",
        );

        let before = filings(&shard);
        assert_eq!(
            before,
            BTreeMap::from([
                (released_key.clone(), Some(7u32)),
                (resident_key.clone(), Some(9u32)),
            ]),
            "the fixture does not start in the state this test compares against",
        );

        let outcome = release_bucket_blocks(&mut shard, &[7]);

        // THE DENOMINATOR. Every assertion below is about the supplement, and the supplement
        // runs only for a bucket that was actually released.
        assert_eq!(outcome.released_buckets, vec![7], "{outcome:?}");
        assert!(
            shard.bucket_index.released_buckets.contains(&7),
            "nothing was released, so the supplement walk never runs: {outcome:?}",
        );
        assert!(
            shard
                .bucket_index
                .bucket_map
                .get(&7)
                .expect("node kept")
                .block_index
                .is_empty(),
            "bucket 7 still holds its blocks in the index, so they come from the index arm and \
             not from the supplement this test is about",
        );

        let after = filings(&shard);
        assert_eq!(
            after, before,
            "the walk's answer changed across a release. Its contract is that what it returns \
             is what the bucket index WOULD say if nothing were released -- the filing included",
        );
        // Named separately, so a failure says which half moved rather than printing two maps.
        assert_eq!(
            after.get(&released_key),
            Some(&Some(7)),
            "the block of the RELEASED bucket lost the bucket it is filed in",
        );
        assert_eq!(
            after.get(&resident_key),
            Some(&Some(9)),
            "the block of the bucket that was NOT released moved, which is a different defect",
        );
    }

    /// AND THE SUPPLEMENT'S FILING IS NOW WHAT EVERY READER GETS -- it was production-inert, and
    /// that is exactly what changed.
    ///
    /// mx#1949's five readers spelled `address.routing_bucket().or(entry.filed_bucket())`, and the
    /// supplement admitted a block only when the address carried a bucket -- so the left side always
    /// answered, the right side was never evaluated, and a mutant that broke the supplement's filing
    /// survived by construction.
    ///
    /// AN ADDRESS CARRIES NO BUCKET. The five readers are `entry.filed_bucket()` with a whole-range
    /// hash as the last resort, so the supplement's filing is the ONLY thing standing between a
    /// released bucket's block and a bucket the shard does not hold. What was inert is load-bearing,
    /// and this test is inverted to say so: it asserts the reader's own expression answers the
    /// SUPPLEMENT'S filing and not the fallback.
    #[test]
    fn every_reader_now_gets_the_supplements_filing_because_nothing_answers_before_it() {
        let mut shard = ShardState::default();
        let _inert_key = releasable_bucket(&mut shard, 7, "inert-key");
        let outcome = release_bucket_blocks(&mut shard, &[7]);
        assert_eq!(outcome.released_buckets, vec![7], "{outcome:?}");

        let entries = collect_live_block_entries(&shard);
        assert_eq!(entries.len(), 1, "the supplement returned {} blocks", entries.len());
        for entry in &entries {
            assert_eq!(
                entry.filed_bucket(),
                Some(7),
                "a supplemented block that reports no filing sends every one of the five readers to \
                 `bucket_for_object(key, 0, u32::MAX)`, which on a shard loaded on a narrow range \
                 names a bucket it does not hold. This walk is the only answer now.",
            );
            // The reader's own expression, spelled out. There is no left side any more, which is
            // the statement: the fallback below is reached only when the walk does not know.
            assert_ne!(
                entry.filed_bucket(),
                None,
                "the five readers' whole-keyspace fallback is reachable on the supplement path",
            );
        }
    }
}

/// Guards for the preconditions [`release_bucket_blocks`] refuses on.
///
/// WHY THESE EXIST. The refusal outcome was produced and never checked. Across the whole crate
/// `bucket_index_release_refused` occurred exactly once outside its own definition and
/// assignment -- as a format argument inside another assertion's failure message -- so every
/// precondition in this function could be deleted with the suite still green. Four were: the
/// dirty-bucket term, the dirty-block term, the addressable-kind term and the model-map
/// agreement term.
///
/// HOW THEY ARE BUILT. Every guard starts from `releasable_bucket`, which satisfies EVERY
/// precondition and is released -- asserted by `a_bucket_that_satisfies_every_precondition_is_released`,
/// which is this module's denominator. A guard then breaks exactly ONE term and asserts both
/// halves: that the release did NOT happen, and that the refusal is attributed to ITS term and
/// to no other. Asserting only "a refusal happened" would pass when the wrong term fired, which
/// is how eleven conditions came to share one unassertable number.
#[cfg(test)]
mod release_refusal_guards {
    use super::{
        release_bucket_blocks, released_model_kind_is_addressable, BucketReleaseRefusals,
    };
    use crate::block_store::ElementEntry;
    use crate::engine::state::{BlockIndex, BlockIndexMap, BucketFlags, BucketNode, ObjectIndex, ShardState};
    use std::sync::Arc;

    const OBJECT_ID: u64 = 22;

    /// THE RANGE THE FIXTURE STAMPS, AND WHY IT IS NARROW.
    ///
    /// A block's bucket is `block_routing_bucket(object_key, start, end)`. The guards here choose the
    /// BUCKET -- they assert on it by number -- so the KEY is what has to be chosen to match, and a
    /// search for one terminates in about `end + 1` tries. Over the whole keyspace that is four
    /// billion. 128 buckets is enough for every bucket id these guards name.
    const RELEASE_RANGE_END: u32 = 127;

    /// A key that routes to `routing_bucket` on [`RELEASE_RANGE_END`], found by trying suffixes.
    ///
    /// WHY THE FIXTURE HAS TO DO THIS. `release_bucket_blocks` refuses a bucket holding a block whose
    /// key does not route to it (`BlockRoutingMismatch`), and it has to: a release is reversible only
    /// because `reload_released_bucket` re-derives that bucket's blocks from the model maps by the SAME
    /// expression, so a block filed where its key does not route would simply be lost by the reload.
    /// The fixture used to stamp the bucket onto the block's address, which is how it could name a
    /// bucket and a key independently; an address carries no bucket now.
    fn key_routing_to(prefix: &str, routing_bucket: u32) -> String {
        assert!(
            routing_bucket <= RELEASE_RANGE_END,
            "bucket {routing_bucket} is outside the fixture's own range 0..{RELEASE_RANGE_END}, so \
             no key can route to it and the search below would spin"
        );
        for suffix in 0..100_000u32 {
            let key = format!("{prefix}-{suffix}");
            if crate::engine::hashing::block_routing_bucket(&key, 0, RELEASE_RANGE_END)
                == routing_bucket
            {
                return key;
            }
        }
        panic!("no key with prefix {prefix} routes to bucket {routing_bucket} in 100,000 tries");
    }

    /// THE BLOCK ORDINAL IS ZERO, AND THAT IS WHAT MAKES THIS FIXTURE BUILDABLE.
    ///
    /// It was 11, and no object in this store can carry that. The ordinal names WHICH BLOCK of an
    /// object an address is, so a single-block object -- which every `string` is -- has block zero
    /// by construction. `ObjectRecord::from_object_rows` refuses a nonzero one by name as
    /// `NonZeroBlockOrdinalDoesNotFitInline`, and the measurement behind that refusal found
    /// ordinal 0 on 400 of 400 live string addresses, the largest seen being 0.
    ///
    /// # WHY THE ELEVEN COST NINE GUARDS, AND WHY NOT ONE OF THEM SAID SO
    ///
    /// The string map holds an `ObjectSlot` rather than a bare address. The inline arm of its
    /// record keeps the ordinal's PRESENCE -- the one bit it spends as `BLOCK_IN_LOG` -- and not
    /// its VALUE, so `set_string_address` was handed 11 and `string_address` gave back 0. The
    /// bucket index still holds a whole `ElementEntry`, and kept the 11.
    ///
    /// `release_bucket_blocks`' map-agreement term reads the same block out of both of those and
    /// compares the two identities. Six of their eight fields matched; the last two -- the ordinal
    /// and the generation derived from it -- read `Some(11)` resident against `Some(0)` derived.
    /// So every release in this module and in three others was refused as `ModelMapDisagreement`:
    /// nine guards red at once, each naming a term it was not about, over one datum the store
    /// cannot hold.
    ///
    /// `Some(0)` RATHER THAN `None`, because this fixture's block is slab-resident and an ABSENT
    /// ordinal is exactly what log-residence means -- see `ElementEntry::log_resident`. Both
    /// round-trip the row faithfully; only this one leaves both presence bits set, which is the
    /// shape a releasable block actually has.
    fn address(routing_bucket: u32, length: u64) -> ElementEntry {
        ElementEntry::from_parts(
            3,
            128,
            length,
            Some(0),
            Some(OBJECT_ID),
        )
    }

    /// FILE ONE STRING ROW, AND ASSERT THE MAP KEPT WHAT IT WAS HANDED.
    ///
    /// Every fixture here files ONE address into TWO places -- the string map and the bucket index
    /// -- and the map-agreement term then compares what each of them gives back. The bucket index
    /// returns the `ElementEntry` it was given; this side returns one rebuilt from a row that
    /// keeps part of an address and derives the rest. So the two can agree only while the row is
    /// faithful, and a fixture that files an address the row narrows does not fail where it filed
    /// it. It fails nine layers up, in four modules, on a term none of those guards is about.
    ///
    /// That is not hypothetical; it is what this door was added for. So the row is read back and
    /// compared on the spot, and the next narrowing of it fails at the line that narrows it, with
    /// a message that names the row rather than the release.
    fn file_string_row(shard: &mut ShardState, key: &str, held: &ElementEntry) {
        shard.set_string_address(std::sync::Arc::from(key), held);
        assert_eq!(
            shard.string_address(key).as_ref(),
            Some(held),
            "the string map did not hand back the address this fixture filed under {key}: a row \
             that narrows an address makes every release here refuse with ModelMapDisagreement \
             rather than on the term it is written to pin",
        );
    }

    fn block(key: &str, model_id: &str, element_name: Option<&str>, address: ElementEntry) -> BlockIndex {
        BlockIndex::new(
            super::stored_model_kind(model_id),
            address,
            false,
            false,
        )
    }

    /// THE HANDLE THESE FIXTURES FILE THEIR ONE BLOCK UNDER.
    ///
    /// [`node`] builds `BlockIndexMap::One` directly rather than going through `insert_block`,
    /// because which ARM the block sits in is part of what these guards are about. So the handle is
    /// this region's own literal rather than `block_index_handle`'s -- and the object lookup has
    /// to be filed at the SAME position or the two halves name different places. It is a named
    /// constant precisely so that cannot drift: there is one place to read it from.
    const FIXTURE_HANDLE: u64 = 1;

    fn node(routing_bucket: u32, held: BlockIndex) -> BucketNode {
        BucketNode {
            routing_bucket,
            flags: BucketFlags::default().with(BucketFlags::DIRTY, false).with(BucketFlags::DELETED, false).with(BucketFlags::META_LOADED, true).with(BucketFlags::LOADING, false).with(BucketFlags::IN_MEMORY, true),
            object_index: ObjectIndex::One(OBJECT_ID),
            // The single-block arm, which holds its entry behind a POINTER rather than inline.
            block_index: BlockIndexMap::One(FIXTURE_HANDLE, Box::new(held)),
            ..BucketNode::default()
        }
    }

    /// PLACE A BLOCK IN A BUCKET AND FILE IT IN THE OBJECT LOOKUP -- ONE DOOR, BECAUSE THEY ARE ONE
    /// OBLIGATION.
    ///
    /// # WHY THIS EXISTS, AND IT IS A FIFTEEN-TEST RED
    ///
    /// Every fixture in this region used to poke `bucket_map.insert` directly and stop there. That
    /// left a block the shard's OBJECT LOOKUP does not name -- and while the entry carried its own
    /// copy of the identity it cost nothing, because every reader read the key off the block.
    ///
    /// THE READERS READ IT FROM BESIDE THE BLOCK NOW. `release_bucket_blocks` takes
    /// `block_identities_in` over the bucket and refuses a block it cannot name with
    /// `LookupNotLocal` BEFORE it reaches any per-block term; `collect_bucket_index_live_block_
    /// entries` and the released supplement do the same. So fifteen guards across four modules
    /// were refusing or miscounting for a reason that had nothing to do with the term each was
    /// written to pin: six refusal guards, three supplement guards, three walk-scale arms and
    /// three scan-coverage arms, every one of them reporting `lookup_not_local` where it asserted
    /// something else.
    ///
    /// IT IS THE FIXTURES THAT WERE WRONG AND NOT THE READERS. The write path files both halves --
    /// that is the obligation `fold_delta_block_items` carries a note about -- so a fixture that
    /// files one is building a state this engine cannot produce, and a guard over it is a guard
    /// over nothing.
    ///
    /// AND ONE DOOR RATHER THAN A FILING CALL BESIDE EACH `insert`, for the reason the whole
    /// campaign keeps re-finding: two obligations spelled at six call sites are six chances to
    /// spell one. A fixture added here from now on gets both or neither.
    fn install_block(shard: &mut ShardState, routing_bucket: u32, key: &str, block: BlockIndex) {
        shard
            .bucket_index
            .bucket_map
            .insert(routing_bucket, node(routing_bucket, block.clone()));
        file_block(shard, routing_bucket, key, &block);
    }

    /// File an ALREADY-PLACED block's position in the object lookup.
    ///
    /// Separate from [`install_block`] for the one fixture that MOVES a node after building it: the
    /// move has to carry the filing with it, or the block stops being named and the guard refuses
    /// on the wrong term.
    fn file_block(shard: &mut ShardState, routing_bucket: u32, key: &str, block: &BlockIndex) {
        let object_key: Arc<str> = Arc::from(key);
        shard.bucket_index.insert_object_block_lookup(
            routing_bucket,
            FIXTURE_HANDLE,
            &object_key,
            block,
        );
    }

    /// One bucket that satisfies every precondition: resident, not loading, clean, undeleted,
    /// holding one clean, undeleted, correctly routed `string` block that the model maps derive
    /// exactly. Anything a guard changes is a change from THIS.
    ///
    /// RETURNS THE KEY IT USED, which the caller names by prefix rather than in full: the key has to
    /// route to `routing_bucket` and only a search can produce one. See [`key_routing_to`].
    pub(super) fn releasable_bucket(
        shard: &mut ShardState,
        routing_bucket: u32,
        key_prefix: &str,
    ) -> String {
        // The shard must carry the range the key was chosen on, or `release_bucket_blocks` derives
        // the block's bucket over the whole keyspace and refuses every fixture here.
        shard.set_routing_range(0, RELEASE_RANGE_END);
        let key = key_routing_to(key_prefix, routing_bucket);
        let held = address(routing_bucket, 64);
        file_string_row(shard, &key, &held);
        install_block(shard, routing_bucket, &key, block(&key, "string", None, held));
        key
    }

    /// A releasable bucket for a key that is GIVEN, with the bucket DERIVED and returned.
    ///
    /// The scale fixtures want N distinct buckets and do not care which; searching for a key per
    /// chosen bucket would cost a coupon-collector's sweep over thousands of them. So they give the
    /// key and take the bucket -- and they take it over the WHOLE keyspace, where four thousand keys
    /// land in four thousand distinct buckets almost surely, which is what those fixtures assert.
    ///
    /// The refusal guards cannot use this: they name a bucket by number and assert on it, so for them
    /// the key is what has to be chosen. See [`key_routing_to`].
    pub(super) fn releasable_bucket_for_key(shard: &mut ShardState, key: &str) -> u32 {
        shard.set_routing_range(0, u32::MAX);
        let routing_bucket = crate::engine::hashing::block_routing_bucket(key, 0, u32::MAX);
        let held = address(routing_bucket, 64);
        file_string_row(shard, key, &held);
        install_block(shard, routing_bucket, key, block(key, "string", None, held));
        routing_bucket
    }

    fn releasable_shard(routing_bucket: u32, key_prefix: &str) -> (ShardState, String) {
        let mut shard = ShardState::default();
        let key = releasable_bucket(&mut shard, routing_bucket, key_prefix);
        (shard, key)
    }

    /// The same bucket, whose one block carries an unwritten change. The model maps still derive
    /// it -- `dirty` is not part of a block's identity -- so the map-agreement term is satisfied
    /// and the dirty-block term is the only one left to refuse on.
    fn bucket_holding_a_dirty_block(
        shard: &mut ShardState,
        routing_bucket: u32,
        key_prefix: &str,
    ) -> String {
        shard.set_routing_range(0, RELEASE_RANGE_END);
        let key = key_routing_to(key_prefix, routing_bucket);
        let held = address(routing_bucket, 64);
        file_string_row(shard, &key, &held);
        let dirty = {
            let mut dirty = block(&key, "string", None, held);
            dirty.set_dirty(true);
            dirty
        };
        install_block(shard, routing_bucket, &key, dirty);
        key
    }

    /// THE AGREEMENT THE MAP-AGREEMENT TERM RESTS ON, PINNED AT ONE CALL.
    ///
    /// `release_bucket_blocks` refuses a release when the model maps would not rebuild what is
    /// resident. For a `string` the model map is an `ObjectSlot`, and this module files its row
    /// and its bucket-index block out of ONE `ElementEntry` -- so that term can be satisfied only
    /// while the row hands the whole address back.
    ///
    /// Asserted here standing alone, because the symptom is useless as a diagnosis: nine guards
    /// across four modules went red on exactly this and every one of them reported
    /// `model_map_disagreement`, which is true of the symptom and silent about the cause.
    ///
    /// TWO CLAUSES, AND THE ORDER IS LOAD-BEARING, so each can be planted on its own. An address
    /// with a nonzero ordinal fails BOTH -- the row cannot hold it, so the equality would fire too
    /// and report the row where the fault is the datum. Asking about the datum FIRST means each
    /// plant is named by the clause it broke: the ordinal put back to 11 fires the first, and a
    /// `set_address` that stops recording the generation fires the second.
    #[test]
    fn the_string_row_hands_back_the_whole_address_the_fixture_filed() {
        let mut shard = ShardState::default();
        let held = address(7, 64);

        shard.set_string_address("whole-address-key".into(), &held);

        assert_eq!(
            held.block_id(),
            Some(0),
            "this module's block ordinal must be the zero a single-block object has by \
             construction: `ObjectRecord::from_object_rows` refuses a nonzero one by name as \
             NonZeroBlockOrdinalDoesNotFitInline, and the write-back door drops its value",
        );
        assert_eq!(
            shard.string_address("whole-address-key"),
            Some(held.clone()),
            "the string row narrowed the address it was given, so no release in this module can \
             satisfy the map-agreement term",
        );
    }

    /// THE DENOMINATOR. Without this every guard below could pass because the fixture never
    /// released anything, which is the shape that makes a refusal guard worthless.
    #[test]
    fn a_bucket_that_satisfies_every_precondition_is_released() {
        let (mut shard, _key) = releasable_shard(7, "denominator-key");
        let outcome = release_bucket_blocks(&mut shard, &[7]);

        assert_eq!(outcome.released_buckets, vec![7], "{outcome:?}");
        assert_eq!(outcome.released_blocks, 1, "{outcome:?}");
        assert_eq!(outcome.refused_buckets, 0, "{outcome:?}");
        assert_eq!(outcome.refusals, BucketReleaseRefusals::default(), "{outcome:?}");

        // What release is FOR, and what makes a released bucket ineligible for re-selection.
        let bucket = shard.bucket_index.bucket_map.get(&7).expect("node kept");
        assert!(bucket.block_index.is_empty(), "the block index was not cleared");
        assert!(!bucket.in_memory(), "a released bucket must not read as resident");
        assert_eq!(
            bucket.object_index.object_count(),
            1,
            "object_index is what keeps a released bucket countable and must survive",
        );
        assert!(shard.bucket_index.released_buckets.contains(&7));
    }

    /// TERM: `bucket.dirty`. A dirty bucket still pins the log, and releasing it while
    /// `eviction_dump_before_evict` is false leaves undumped writes with nothing to rebuild
    /// them from.
    #[test]
    fn a_dirty_bucket_is_refused_and_the_refusal_names_the_dirty_bucket_term() {
        let (mut shard, _key) = releasable_shard(7, "dirty-bucket-key");
        shard
            .bucket_index
            .bucket_map
            .get_mut(&7)
            .expect("fixture bucket")
            .set_dirty(true);

        let outcome = release_bucket_blocks(&mut shard, &[7]);

        assert!(outcome.released_buckets.is_empty(), "a dirty bucket was released: {outcome:?}");
        assert_eq!(outcome.released_blocks, 0, "{outcome:?}");
        assert_eq!(outcome.refused_buckets, 1, "{outcome:?}");
        assert_eq!(
            outcome.refusals,
            BucketReleaseRefusals { bucket_dirty: 1, ..BucketReleaseRefusals::default() },
            "the refusal was not attributed to the dirty-bucket term",
        );
        assert!(
            shard.bucket_index.bucket_map.get(&7).expect("node kept").in_memory(),
            "a refused bucket must stay resident and re-selectable",
        );
    }

    /// TERM: `!block.dirty`. The model maps carry no per-block dirty bit, so a release that had
    /// to restore one could not.
    #[test]
    fn a_dirty_block_is_refused_and_the_refusal_names_the_dirty_block_term() {
        let mut shard = ShardState::default();
        let _key = bucket_holding_a_dirty_block(&mut shard, 7, "dirty-block-key");

        let outcome = release_bucket_blocks(&mut shard, &[7]);

        assert!(
            outcome.released_buckets.is_empty(),
            "a bucket holding a dirty block was released: {outcome:?}",
        );
        assert_eq!(outcome.released_blocks, 0, "{outcome:?}");
        assert_eq!(outcome.refused_buckets, 1, "{outcome:?}");
        assert_eq!(
            outcome.refusals,
            BucketReleaseRefusals { block_dirty: 1, ..BucketReleaseRefusals::default() },
            "the refusal was not attributed to the dirty-block term",
        );
    }

    /// TERM: `released_model_kind_is_addressable`. A `feature` block stands for an unaddressable
    /// kind since `hash`, `set`, `zset` and `list` became releasable. What follows was written about the hash and still states why
    /// a kind read whole without a point lookup is held out.
    ///
    /// A `hash` block is derivable by the model walk
    /// -- so the map-agreement term is SATISFIED here, and the kind term is the only thing left
    /// to refuse on. A hash is still refused, but the REASON narrowed: `hashes` is durable now, so
    /// precondition 1 (its map must survive serialization) no longer excludes it. Precondition 2
    /// does: a hash is read WHOLE through `bucket_index_element_name_block_addresses` and
    /// `model_map_block_address` offers no point lookup for it, so a released hash bucket would
    /// answer `HashGetAll` and the length with nothing.
    #[test]
    fn an_unaddressable_kind_is_refused_and_the_refusal_names_the_kind_term() {
        let mut shard = ShardState::default();
        shard.set_routing_range(0, RELEASE_RANGE_END);
        let key = key_routing_to("hash-kind-key", 7);
        let held = address(7, 64);
        shard
            .bucket_index.hashes
            .insert_element_for_test(&key, std::sync::Arc::from("field"), held.clone());
        install_block(&mut shard, 7, &key, block(&key, "feature", Some("field"), held));

        let outcome = release_bucket_blocks(&mut shard, &[7]);

        assert!(
            outcome.released_buckets.is_empty(),
            "a bucket holding an unaddressable kind was released: {outcome:?}",
        );
        assert_eq!(outcome.released_blocks, 0, "{outcome:?}");
        assert_eq!(outcome.refused_buckets, 1, "{outcome:?}");
        assert_eq!(
            outcome.refusals,
            BucketReleaseRefusals {
                block_kind_not_addressable: 1,
                ..BucketReleaseRefusals::default()
            },
            "the refusal was not attributed to the kind term -- if this says \
             model_map_disagreement instead, the fixture stopped being derivable and the guard \
             would pass for the wrong reason",
        );
    }

    /// TERM: the block's KEY must route to the bucket holding it.
    ///
    /// THE TERM THAT REPLACED A COMPARISON WITH ITSELF, and the one guard this change owes. It used to
    /// read `block.address.routing_bucket() != Some(routing_bucket)` -- the block's own copy of its
    /// bucket against the bucket holding it, written by the same expression that filed it, so only an
    /// address carrying NONE could make it fire. It now compares where the block IS against where its
    /// KEY routes, which are two independent answers.
    ///
    /// AND IT IS LOAD-BEARING, not decorative: a release is reversible only because
    /// `reload_released_bucket` re-derives the bucket's blocks from the model maps by that same
    /// expression. A block filed where its key does not route would simply not be re-derived, so the
    /// release would lose it -- which is why the refusal has to fire and why this is the guard that
    /// says so.
    ///
    /// THE FIXTURE MOVES THE BLOCK, not the address: there is no address field left to tamper with.
    #[test]
    fn a_block_whose_key_does_not_route_here_is_refused_and_the_refusal_names_the_routing_term() {
        let mut shard = ShardState::default();
        let key = releasable_bucket(&mut shard, 7, "misfiled-key");

        // DENOMINATOR: the fixture starts releasable, which is what makes the move below the only
        // difference. `a_bucket_that_satisfies_every_precondition_is_released` is this module's
        // denominator for that, and this is the same fixture.
        assert_eq!(
            7,
            crate::engine::hashing::block_routing_bucket(&key, 0, RELEASE_RANGE_END),
            "the fixture's key must route to bucket 7 before it is moved, or the refusal below is \
             about the fixture and not about the move",
        );

        // THE MOVE: file the very same node under a bucket the key does not route to.
        let node = shard
            .bucket_index
            .bucket_map
            .remove(&7)
            .expect("the fixture bucket");
        let elsewhere = (0..=RELEASE_RANGE_END)
            .find(|candidate| {
                *candidate != crate::engine::hashing::block_routing_bucket(&key, 0, RELEASE_RANGE_END)
            })
            .expect("some bucket is not the key's");
        // THE MOVE CARRIES THE FILING WITH IT, or this guard refuses on the wrong term.
        //
        // The lookup is keyed BY POSITION -- `block_identities_in` asks
        // `live_identity(node.routing_bucket, handle)` -- so a node moved to another bucket while
        // its lookup ref still names the old one is a block the reader cannot name, and it refuses
        // with `LookupNotLocal` before the routing term is ever reached. That is a DIFFERENT
        // defect from the one this guard is about: this one is a block whose KEY does not route to
        // the bucket it SITS in, both halves agreeing about where it sits.
        let moved = node
            .block_index
            .get(&FIXTURE_HANDLE)
            .expect("the fixture's one block")
            .clone();
        shard.bucket_index.object_block_lookup.remove("string", &key);
        shard.bucket_index.bucket_map.insert(
            elsewhere,
            BucketNode { routing_bucket: elsewhere, ..node },
        );
        file_block(&mut shard, elsewhere, &key, &moved);

        let outcome = release_bucket_blocks(&mut shard, &[elsewhere]);

        assert!(
            outcome.released_buckets.is_empty(),
            "a bucket holding a block whose key routes elsewhere was released: {outcome:?}",
        );
        assert_eq!(outcome.released_blocks, 0, "{outcome:?}");
        assert_eq!(outcome.refused_buckets, 1, "{outcome:?}");
        assert_eq!(
            outcome.refusals,
            BucketReleaseRefusals {
                block_routing_mismatch: 1,
                ..BucketReleaseRefusals::default()
            },
            "the refusal was not attributed to the routing term -- if it says \
             model_map_disagreement instead, the move broke the map agreement too and the guard \
             would pass for the wrong reason",
        );
    }

    /// The allow-list itself, on a NUMBER. Widening it to every kind -- which is what deleting
    /// the term amounts to -- changes 6 to 8. It was 2 until the four container kinds joined.
    #[test]
    fn exactly_six_of_the_probed_model_kinds_are_releasable() {
        let probes = [
            "string",
            "context_node",
            "hash",
            "set",
            "zset",
            "list",
            "feature",
            "context_event",
        ];
        let admitted = probes
            .iter()
            .filter(|kind| released_model_kind_is_addressable(kind))
            .count();
        assert_eq!(
            admitted,
            6,
            "expected 6 releasable kinds of {} probed, got {}: {:?}",
            probes.len(),
            admitted,
            probes
                .iter()
                .filter(|kind| released_model_kind_is_addressable(kind))
                .collect::<Vec<_>>(),
        );
        assert!(released_model_kind_is_addressable("string"));
        assert!(released_model_kind_is_addressable("context_node"));
        assert!(released_model_kind_is_addressable("hash"));
        assert!(released_model_kind_is_addressable("set"));
        assert!(released_model_kind_is_addressable("zset"));
        assert!(released_model_kind_is_addressable("list"));
        assert!(!released_model_kind_is_addressable("feature"));
    }

    /// The resident set is compared with what the model maps derive at VERIFY time, not per
    /// release. Here the map holds the same block at a different length: the verify function says
    /// so, and a release does not walk the store to find out -- the release path never derives.
    #[test]
    fn a_model_map_disagreement_is_found_by_verify_and_the_release_does_not_walk() {
        let (mut shard, key) = releasable_shard(7, "disagreement-key");
        assert!(
            super::verify_release_matches_model_maps(&shard, &[7]),
            "the fixture must agree with the maps before the disagreement is planted",
        );
        shard.set_string_address(std::sync::Arc::from(key.as_str()), &address(7, 4_096));
        assert!(
            !super::verify_release_matches_model_maps(&shard, &[7]),
            "verify did not see a block whose map entry has a different length",
        );

        super::reset_bucket_release_model_derivations();
        let before = super::bucket_release_model_derivations();
        let outcome = release_bucket_blocks(&mut shard, &[7]);

        assert_eq!(
            super::bucket_release_model_derivations(),
            before,
            "the release walked the model maps; the walk belongs to verify: {outcome:?}",
        );
        assert_eq!(outcome.refusals.model_map_disagreement, 0, "{outcome:?}");
    }

    /// All four in ONE batch beside a releasable bucket. This is the guard that the four terms
    /// are distinguishable from each other rather than four names for whichever fired first,
    /// and it pins the totals: 5 candidates in, 1 released, 4 refused, 4 attributed.
    #[test]
    fn four_refusal_terms_and_one_release_are_counted_separately_in_one_batch() {
        let mut shard = ShardState::default();
        let _releasable = releasable_bucket(&mut shard, 1, "batch-releasable");
        let _dirty_bucket = releasable_bucket(&mut shard, 2, "batch-dirty-bucket");
        let _dirty_block = bucket_holding_a_dirty_block(&mut shard, 3, "batch-dirty-block");
        let disagreement_key = releasable_bucket(&mut shard, 5, "batch-disagreement");

        shard.bucket_index.bucket_map.get_mut(&2).expect("fixture").set_dirty(true);
        let kind_key = key_routing_to("batch-kind", 4);
        let held = address(4, 64);
        shard
            .bucket_index.hashes
            .insert_element_for_test(&kind_key, std::sync::Arc::from("field"), held.clone());
        install_block(&mut shard, 4, &kind_key, block(&kind_key, "feature", Some("field"), held));
        shard.set_string_address(std::sync::Arc::from(disagreement_key.as_str()), &address(5, 4_096));

        let candidates = [1u32, 2, 3, 4, 5];
        let outcome = release_bucket_blocks(&mut shard, &candidates);

        assert_eq!(
            outcome.released_buckets,
            vec![1, 5],
            "expected the releasable bucket and the map-disagreeing one (verify's term, not              release's) of {} candidates: {outcome:?}",
            candidates.len(),
        );
        assert_eq!(outcome.released_blocks, 2, "{outcome:?}");
        assert_eq!(
            outcome.refused_buckets,
            3,
            "expected 3 refusals of {} candidates: {outcome:?}",
            candidates.len(),
        );
        assert_eq!(
            outcome.refusals,
            BucketReleaseRefusals {
                bucket_dirty: 1,
                block_dirty: 1,
                block_kind_not_addressable: 1,
                ..BucketReleaseRefusals::default()
            },
            "the three refusals were not attributed one to each term",
        );
        assert_eq!(
            outcome.refusals.total(),
            outcome.refused_buckets,
            "the breakdown and the total disagree, so one of them is not counting refusals",
        );
    }
}


/// What releasing four buckets MATERIALIZES as the store grows.
///
/// Counted, not timed, and counted without the counting allocator: `BUCKET_SCOPED_MODEL_ENTRIES`
/// is a number the release path publishes about itself, so these guards run on the ordinary gate
/// rather than only under `alloc-probe`. That separation is the point. The eviction round's
/// allocation table in `storage_lifecycle_methods` MEASURES this cost; it asserts its own
/// apparatus and a vacuity floor, and it passes whether the release walks the store or not. These
/// two assert the behaviour.
///
/// The fixture is the refusal guards' own `releasable_bucket`, so every candidate here really is
/// released -- a store of refusals would derive the same entries and release nothing, and the
/// control below fails on exactly that.
#[cfg(test)]
mod release_walk_scale {
    use super::release_refusal_guards::releasable_bucket_for_key;
    use super::{
        bucket_scoped_model_entries, release_bucket_blocks, reload_released_bucket,
        reset_bucket_scoped_model_entries,
    };
    use crate::engine::state::ShardState;

    /// `buckets` releasable buckets, one live `string` block each, and THE BUCKETS THEY LANDED IN.
    ///
    /// The bucket is derived from the key rather than chosen, because a block filed where its key does
    /// not route is a bucket a release REFUSES -- see `releasable_bucket_for_key`. The caller takes its
    /// victims from the returned list rather than assuming they are numbered from one.
    fn shard_with(buckets: u32) -> (ShardState, Vec<u32>) {
        let mut shard = ShardState::default();
        let mut landed = Vec::with_capacity(buckets as usize);
        let mut index = 1u32;
        while index <= buckets {
            landed.push(releasable_bucket_for_key(
                &mut shard,
                &format!("walk-scale-key-{index}"),
            ));
            index += 1;
        }
        // DENOMINATOR: the keys really did land in distinct buckets. Over the whole keyspace a
        // collision is a one-in-two-million accident at this size, and if one ever happens the
        // per-bucket claims below would be measuring a bucket holding two blocks.
        let distinct: std::collections::BTreeSet<u32> = landed.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            landed.len(),
            "{} of {} keys collided into a shared bucket, so the fixture no longer holds one block \
             per bucket",
            landed.len() - distinct.len(),
            landed.len(),
        );
        (shard, landed)
    }

    #[test]
    fn a_release_batch_builds_at_most_one_identity_projection() {
        for count in [64, 512] {
            for victims in [1, 4, 16] {
                let (mut shard, landed) = shard_with(count);
                let candidates = &landed[..victims];
                let (outcome, builds) =
                    crate::engine::state::measure_block_identity_builds_for_test(|| {
                        release_bucket_blocks(&mut shard, candidates)
                    });
                assert_eq!(outcome.refused_buckets, 0, "{outcome:?}");
                assert_eq!(outcome.released_blocks, victims);
                assert_eq!(outcome.released_buckets.len(), victims);
                assert!(builds <= 1, "records={count} victims={victims} builds={builds}");
                println!("records={count} victims={victims} identity_builds={builds}");
                for &bucket in candidates {
                    assert!(reload_released_bucket(&mut shard, 1, bucket));
                    assert_eq!(shard.bucket_index.bucket_map.get(&bucket).unwrap().block_index.len(), 1);
                }
                assert_eq!(shard.strings().len(), count as usize);
            }
        }
    }

    #[test]
    fn a_dirty_release_batch_builds_no_identity_projection() {
        let (mut shard, landed) = shard_with(64);
        let candidates = &landed[..16];
        for bucket in candidates {
            shard.bucket_index.bucket_map.get_mut(bucket).unwrap().set_dirty(true);
        }
        let (outcome, builds) =
            crate::engine::state::measure_block_identity_builds_for_test(|| {
                release_bucket_blocks(&mut shard, candidates)
            });
        assert_eq!(outcome.refused_buckets, candidates.len());
        assert_eq!(outcome.released_blocks, 0);
        assert_eq!(builds, 0);
    }

    /// What one release of the SAME four victims costs out of a store of `buckets`.
    ///
    /// Returns `(entries materialized, live blocks in the store, blocks released, buckets
    /// released)`. The live-block count is the denominator: it is what the walk used to
    /// materialize, and a fixture whose two sizes did not differ in it would make the claim below
    /// a comparison of a store with itself.
    fn release_four_of(buckets: u32) -> (u64, u64, usize, usize, usize) {
        let (mut shard, landed) = shard_with(buckets);
        let live_blocks = shard.strings().len();
        let candidates = [landed[0], landed[1], landed[2], landed[3]];

        // THE CONTROL ARM FIRST: the verify-time comparison is the one place that still walks the
        // model maps, so it is what proves the counter can see a walk on this fixture.
        reset_bucket_scoped_model_entries();
        assert!(super::verify_release_matches_model_maps(&shard, &candidates));
        let verified = bucket_scoped_model_entries();

        reset_bucket_scoped_model_entries();
        let outcome = release_bucket_blocks(&mut shard, &candidates);
        let materialized = bucket_scoped_model_entries();

        assert_eq!(
            outcome.refused_buckets, 0,
            "a refused candidate makes this a different measurement: {outcome:?}",
        );
        (
            materialized,
            verified,
            live_blocks,
            outcome.released_blocks,
            outcome.released_buckets.len(),
        )
    }

    /// THE CONTROL, and it runs as its own test so a failure here cannot stop the claim below
    /// being made.
    ///
    /// The derivation must materialize the four victims' blocks. A counter wired to nothing, and a
    /// derivation that built nothing at all, both read zero at every store size -- and zero
    /// satisfies "does not grow with the store" perfectly while measuring nothing.
    #[test]
    fn the_verify_walk_materializes_the_four_victims_blocks_and_the_release_materializes_none() {
        let (materialized, verified, live_blocks, released_blocks, released_buckets) =
            release_four_of(64);

        assert_eq!(
            released_buckets, 4,
            "the four victims must have been released, or there was nothing to compare",
        );
        assert_eq!(released_blocks, 4, "one block per victim");
        assert!(
            live_blocks > released_blocks,
            "the store must hold more than the victims; {live_blocks} live against              {released_blocks} released",
        );
        assert_eq!(
            verified, 4,
            "the verify walk must materialize the four victims' blocks (the control that the              counter can see a walk); it materialized {verified} out of {live_blocks}",
        );
        assert_eq!(materialized, 0, "the release itself must walk nothing");
    }

    /// THE CLAIM: releasing four buckets costs the four buckets, not the store.
    ///
    /// EXACT EQUALITY across an eight-fold store, not "sublinear" and not "fewer than the store".
    /// The defect this replaces materialized one entry per live block in the shard and then threw
    /// all but the victims' away, so a bound like "under the live-block count" would have passed on
    /// a walk that had merely got cheaper per entry.
    ///
    /// The whole-shard WALK remains, and remains necessary: `derive_released_block_identities`
    /// says why. What is asserted here is what it materializes.
    #[test]
    fn releasing_four_buckets_walks_nothing_however_large_the_store() {
        const SMALL: u32 = 500;
        const LARGE: u32 = 4_000;

        let (small, small_verified, small_live, small_blocks, small_buckets) =
            release_four_of(SMALL);
        let (large, large_verified, large_live, large_blocks, large_buckets) =
            release_four_of(LARGE);

        assert!(
            large_live > small_live,
            "the two stores must differ in live blocks, got {small_live} and {large_live}",
        );
        assert_eq!((small_buckets, large_buckets), (4, 4));
        assert_eq!((small_blocks, large_blocks), (4, 4));
        // The control: the verify walk sees exactly the four victims' blocks at both sizes, so a
        // counter that read zero because it was not wired would fail here, not pass below.
        assert_eq!((small_verified, large_verified), (4, 4));
        assert_eq!(
            (small, large),
            (0, 0),
            "releasing four buckets materialized {small} entries out of {small_live} live blocks              and {large} out of {large_live}; the release must walk nothing",
        );
    }

    /// The same claim for the other half of the pair.
    ///
    /// `reload_released_bucket` used to walk the whole shard into owned entries for ONE bucket --
    /// a batch reload over N released buckets would have paid the store N times. The control is
    /// inside the assertion: a reload that installed nothing would materialize nothing, and the
    /// released-block count it is compared against is 1.
    #[test]
    fn reloading_one_bucket_materializes_only_that_buckets_blocks() {
        const SMALL: u32 = 500;
        const LARGE: u32 = 4_000;

        fn reload_one_of(buckets: u32) -> (u64, usize) {
            let (mut shard, landed) = shard_with(buckets);
            let victim = landed[0];
            let live_blocks = shard.strings().len();
            let outcome = release_bucket_blocks(&mut shard, &[victim]);
            assert_eq!(outcome.released_buckets, vec![victim], "{outcome:?}");

            reset_bucket_scoped_model_entries();
            let reloaded = reload_released_bucket(&mut shard, 1, victim);
            let materialized = bucket_scoped_model_entries();

            assert!(reloaded, "the bucket must have been reloaded, or nothing was walked for");
            assert_eq!(
                shard
                    .bucket_index
                    .bucket_map
                    .get(&victim)
                    .map(|bucket| bucket.block_index.len()),
                Some(1),
                "the reload must have installed the block it released",
            );
            (materialized, live_blocks)
        }

        let (small, small_live) = reload_one_of(SMALL);
        let (large, large_live) = reload_one_of(LARGE);

        assert!(
            large_live > small_live,
            "the two stores must differ in live blocks, got {small_live} and {large_live}",
        );
        assert_eq!(
            small, 1,
            "reloading one bucket materialized {small} entries out of {small_live} live blocks",
        );
        assert_eq!(
            small, large,
            "reloading one bucket materialized {small} entries out of {small_live} live blocks and \
             {large} out of {large_live}; a reload must cost the bucket, not the store",
        );
    }
}


#[cfg(test)]
mod maintenance_tombstone_walk_tests {
    use super::*;
    use crate::engine::state::{BlockIndex, BucketNode, TombstoneElement};

    #[test]
    fn report_walk_preserves_first_deleted_identity_across_buckets() {
        for count in [0usize, 1, 128, 2048] {
            let mut shard = ShardState::default();
            for bucket_id in [23, 42] {
                let mut bucket = BucketNode {
                    routing_bucket: bucket_id,
                    ..BucketNode::default()
                };
                let mut rows = Vec::new();
                for index in 0..count {
                    let key: Arc<str> = Arc::from(format!("deleted-{bucket_id}-{index}"));
                    // Equal physical addresses in different buckets must not share identities.
                    let address = ElementEntry::from_parts(7, index as u64 * 64, 64, None, None);
                    rows.push(TombstoneElement {
                        object_key: key.clone(),
                        model_id: StoredModelKind::Set,
                        element_name: Arc::from("member"),
                        block: live_block_key(&address),
                    });
                    bucket.block_index.insert_released(
                        &key,
                        BlockIndex::new(StoredModelKind::Set, address.clone(), false, true),
                    );
                    rows.push(TombstoneElement {
                        object_key: Arc::from("later-duplicate"),
                        model_id: StoredModelKind::Set,
                        element_name: Arc::from(format!("duplicate-{index}")),
                        block: live_block_key(&address),
                    });
                }
                bucket.rebuild_tombstone_elements(rows);
                shard.bucket_index.bucket_map.insert(bucket_id, bucket);
            }
            let entries = collect_bucket_index_live_block_entries(&shard);
            assert_eq!(entries.len(), count * 2);
            for entry in entries {
                assert!(entry.deleted);
                let bucket_id = entry.filed_bucket().unwrap();
                let bucket = shard.bucket_index.bucket_map.get(&bucket_id).unwrap();
                let scalar = bucket.tombstone_element_at(&entry.address).unwrap();
                assert_eq!(entry.object_key, scalar.object_key);
                assert_eq!(entry.object_key.as_ref(), format!(
                    "deleted-{bucket_id}-{}", entry.address.offset() / 64
                ));
            }
        }
    }

    #[test]
    fn report_walk_still_names_live_blocks_filed_in_the_wrong_bucket() {
        let mut shard = ShardState::default();
        let mut bucket = BucketNode { routing_bucket: 23, ..BucketNode::default() };
        let address = ElementEntry::from_parts(7, 0, 64, None, None);
        let handle = bucket.block_index.insert_released(
            "misfiled", BlockIndex::new(StoredModelKind::Set, address, false, false),
        );
        shard.bucket_index.object_block_lookup.file(
            &Arc::from("set"), &Arc::from("misfiled"),
            crate::engine::state::BlockLookupRef { routing_bucket: 42, block_ref_key: handle },
        );
        shard.bucket_index.bucket_map.insert(23, bucket);
        let entries = collect_bucket_index_live_block_entries(&shard);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].object_key.as_ref(), "misfiled");
        assert_eq!(entries[0].filed_bucket(), Some(23));
        assert!(!entries[0].deleted);
    }
}

/// Which live-block walks the scan counter can see.
///
/// [`LIVE_BLOCK_SCAN_ENTRIES`] is charged where the ENTRIES ARE BUILT, not where a wrapper
/// happens to be called, so a walk that materializes the shard is visible however it was
/// reached. These guards name each way in and assert it is charged; before the counting moved
/// down, the wrapper was the only charged route and every direct call to the two walks read
/// zero.
///
/// Process-wide counters: each guard resets immediately before the call it measures, and the
/// suite is read single-threaded -- the same contract as [`bucket_scoped_model_entries`].
#[cfg(test)]
mod live_block_scan_coverage {
    use super::release_refusal_guards::releasable_bucket_for_key;
    use super::{
        collect_bucket_index_live_block_entries, collect_live_block_entries,
        collect_model_live_block_entries, live_block_scan_entries, release_bucket_blocks,
        reset_live_block_scan_entries,
    };
    use crate::engine::state::ShardState;

    const BUCKETS: u32 = 64;

    /// `BUCKETS` buckets, one live `string` block each, and THE BUCKETS THEY LANDED IN.
    ///
    /// Derived rather than chosen, for the reason `releasable_bucket_for_key` gives: a block filed
    /// where its key does not route is a bucket a release refuses.
    fn shard_with(buckets: u32) -> (ShardState, Vec<u32>) {
        let mut shard = ShardState::default();
        let mut landed = Vec::with_capacity(buckets as usize);
        let mut index = 1u32;
        while index <= buckets {
            landed.push(releasable_bucket_for_key(
                &mut shard,
                &format!("scan-coverage-key-{index}"),
            ));
            index += 1;
        }
        let distinct: std::collections::BTreeSet<u32> = landed.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            landed.len(),
            "the fixture's keys collided into a shared bucket, so it no longer holds one block per \
             bucket",
        );
        (shard, landed)
    }

    /// THE FIXTURE'S OWN DENOMINATOR, as its own test so a failure here cannot stop the claims
    /// below being made. A shard whose blocks all sat in one bucket could not tell a whole-shard
    /// walk from a bucket-scoped one.
    #[test]
    fn the_fixture_spreads_its_blocks_over_many_buckets() {
        let (shard, _landed) = shard_with(BUCKETS);

        assert_eq!(
            shard.strings().len(),
            BUCKETS as usize,
            "one live block per bucket",
        );
        assert_eq!(
            shard.bucket_index.bucket_map.len(),
            BUCKETS as usize,
            "the blocks must occupy more than one bucket, or a bucket-scoped walk and a \
             whole-shard walk would materialize the same thing",
        );
        assert!(BUCKETS > 1, "a single-bucket fixture cannot express the defect");
    }

    /// A whole-shard model-map walk reached DIRECTLY, as five production callers reach it.
    #[test]
    fn a_direct_whole_shard_model_walk_is_counted() {
        let (shard, _landed) = shard_with(BUCKETS);

        reset_live_block_scan_entries();
        let entries = collect_model_live_block_entries(&shard);
        let counted = live_block_scan_entries();

        assert_eq!(
            entries.len(),
            BUCKETS as usize,
            "the walk must materialize the whole store, or there is nothing to charge for",
        );
        assert_eq!(
            counted,
            entries.len() as u64,
            "a direct whole-shard model walk materialized {} entries and the counter saw \
             {counted}",
            entries.len(),
        );
    }

    /// A bucket-index walk reached DIRECTLY, as three production callers reach it.
    #[test]
    fn a_direct_bucket_index_walk_is_counted() {
        let (shard, _landed) = shard_with(BUCKETS);

        reset_live_block_scan_entries();
        let entries = collect_bucket_index_live_block_entries(&shard);
        let counted = live_block_scan_entries();

        assert_eq!(
            entries.len(),
            BUCKETS as usize,
            "the walk must materialize every indexed block, or there is nothing to charge for",
        );
        assert_eq!(
            counted,
            entries.len() as u64,
            "a direct bucket-index walk materialized {} entries and the counter saw {counted}",
            entries.len(),
        );
    }

    /// The supplement a released bucket forces, on the WRAPPER's own path.
    ///
    /// `collect_bucket_index_live_block_entries` walks the whole shard a SECOND time whenever any
    /// bucket is released, to supplement the blocks the emptied index no longer names. Charging
    /// the wrapper's return value could not see that second walk: it reports the blocks returned,
    /// while the walk built the indexed blocks AND the whole shard. The two diverge by one block
    /// per block in the store, so the miss grows with the store rather than being a fixed offset.
    #[test]
    fn the_released_bucket_supplement_is_counted() {
        let (mut shard, landed) = shard_with(BUCKETS);
        let victim = landed[0];
        let outcome = release_bucket_blocks(&mut shard, &[victim]);
        assert_eq!(outcome.released_buckets, vec![victim], "{outcome:?}");

        let live_blocks = shard.strings().len();
        let indexed_blocks = shard
            .bucket_index
            .bucket_map
            .values()
            .map(|bucket| bucket.block_index.len())
            .sum::<usize>();

        // DENOMINATOR: the release must have emptied exactly one bucket's index, or the second
        // walk below never runs and this guard measures nothing.
        assert_eq!(live_blocks, BUCKETS as usize, "the model maps keep every block");
        assert_eq!(
            indexed_blocks,
            live_blocks - 1,
            "exactly one bucket's index must have been emptied by the release",
        );
        assert_eq!(
            shard.bucket_index.released_buckets.len(),
            1,
            "a released bucket is what triggers the supplement walk",
        );

        reset_live_block_scan_entries();
        let entries = collect_live_block_entries(&shard);
        let counted = live_block_scan_entries();

        assert_eq!(
            entries.len(),
            live_blocks,
            "the supplement must put the released block back into the answer",
        );
        assert_eq!(
            counted,
            (indexed_blocks + live_blocks) as u64,
            "with one bucket released the wrapper materialized {indexed_blocks} indexed blocks \
             and then the whole {live_blocks}-block shard again, and the counter saw {counted}",
        );
    }

    /// HOW MUCH the old charge missed, as a number that grows with the store.
    ///
    /// Charging the wrapper's RETURN value cost exactly the supplement walk: with one bucket
    /// released the walk materializes `2n - 1` entries for a store of `n` live blocks and returns
    /// `n` of them, so what a return-value charge could not see was `n - 1` -- 499 entries at 500
    /// blocks and 3,999 at 4,000. Not a fixed offset to be lived with: it is the store.
    #[test]
    fn what_a_return_value_charge_could_not_see_grows_with_the_store() {
        fn charged_and_returned(buckets: u32) -> (u64, usize) {
            let (mut shard, landed) = shard_with(buckets);
            let victim = landed[0];
            let outcome = release_bucket_blocks(&mut shard, &[victim]);
            assert_eq!(outcome.released_buckets, vec![victim], "{outcome:?}");

            reset_live_block_scan_entries();
            let entries = collect_live_block_entries(&shard);
            (live_block_scan_entries(), entries.len())
        }

        const SMALL: u32 = 500;
        const LARGE: u32 = 4_000;
        let (small_charged, small_returned) = charged_and_returned(SMALL);
        let (large_charged, large_returned) = charged_and_returned(LARGE);

        // VACUITY FLOOR on the measured denominator, not on the constants.
        assert!(
            large_returned > small_returned,
            "the two stores must differ in blocks returned, got {small_returned} and \
             {large_returned}",
        );
        assert!(
            small_charged > 0 && large_charged > 0,
            "a walk charged nothing at either size measured nothing",
        );

        assert_eq!(
            small_charged,
            (2 * small_returned - 1) as u64,
            "at {small_returned} live blocks the walk materializes the indexed blocks and the \
             whole shard; it charged {small_charged}",
        );
        assert_eq!(
            large_charged,
            (2 * large_returned - 1) as u64,
            "at {large_returned} live blocks the walk materializes the indexed blocks and the \
             whole shard; it charged {large_charged}",
        );

        let small_unseen = small_charged - small_returned as u64;
        let large_unseen = large_charged - large_returned as u64;
        assert!(
            large_unseen > small_unseen * 4,
            "what a return-value charge misses must grow with the store, not sit at a fixed \
             offset: {small_unseen} unseen at {small_returned} blocks and {large_unseen} at \
             {large_returned}",
        );
    }
}

/// THE MODEL-KIND REGISTRY AGAINST THE WALK THAT IS ITS AUTHORITY.
///
/// The registry is derived from one declaration and the walk's `emit` takes a `ModelKind`, so the
/// direction "an arm names a kind the registry does not have" is a type error and needs no test.
/// What a compiler cannot see is the other direction and the report codes, and that is all this
/// module is:
///
///   1. every variant the registry declares is actually EMITTED by a walk over a shard holding
///      one block in each map -- set equality by name, with the count floored on
///      `ModelKind::ALL.len()` so a derivation that produced fewer would fail rather than pass
///      vacuously;
///   2. `zset` and `list`, the two kinds that used to fall through to 0, now pack as their own
///      codes, driven through `storage_physical_index_report` rather than asserted against the
///      table;
///   3. an unrecognised model id REFUSES and names itself, with a retired spelling as the
///      control that the refusal is not simply "anything unusual panics";
///   4. no code is 0 and no two collide, live and retired together.
#[cfg(test)]
pub(super) mod model_kind_registry_guards {
    use super::{
        collect_model_live_block_entries, model_report_code, ModelKind,
        RETIRED_MODEL_REPORT_CODES,
    };
    use crate::block_store::ElementEntry;
    use crate::engine::state::ShardState;
    use std::collections::{BTreeMap, BTreeSet};

    /// BLOCK ORDINAL ZERO, which is the only one a single-block object can hold.
    ///
    /// The ordinal names WHICH block of an object an address is, and every kind this fixture files
    /// holds one block, so zero is not a convenience here -- it is the only value the store can
    /// keep. `ObjectRecord::from_object_rows` refuses a nonzero one by name
    /// (`NonZeroBlockOrdinalDoesNotFitInline`) and `set_string_address` silently coerces it, which
    /// is how this fixture carried an 11 that the string map turned into a 0 without anything
    /// failing. The read-back in `shard_holding_one_block_of_every_kind` is what now says so.
    fn address(_routing_bucket: u32) -> ElementEntry {
        ElementEntry::from_parts(3, 128, 64, Some(0), Some(22))
    }

    /// ONE BLOCK IN EVERY MAP THE WALK READS.
    ///
    /// Written map by map rather than through commands on purpose: a command path that stopped
    /// filing one of these kinds would make the completeness check below pass by holding fewer
    /// kinds, which is the failure it exists to catch. Every field here is a field of
    /// `ShardState` that an arm of `visit_model_live_blocks` reads.
    pub(in crate::engine) fn shard_holding_one_block_of_every_kind() -> ShardState {
        let mut shard = ShardState::default();
        let at = address(7);
        shard.set_string_address("s".into(), &at.clone());
        // READ BACK WHAT WAS FILED, for the reason `file_string_row` gives in
        // `release_refusal_guards`: a string row keeps a block ordinal's PRESENCE and drops its
        // VALUE, so a fixture that files a nonzero ordinal here holds one address in the bucket
        // index and a different one in the string map. This fixture only ever asserted that the
        // walk REACHES every map, so a narrowed address was invisible to it -- and the same datum
        // in the sibling module surfaced as nine `model_map_disagreement` failures.
        assert_eq!(
            shard.string_address("s").as_ref(),
            Some(&at),
            "the string map did not hand back the address this fixture filed: the row narrowed it, so every kind below is being compared against an address the store does not hold",
        );
        shard
            .bucket_index.hashes
            .insert_elements_for_test("h", [("f".to_string(), at.clone())].into_iter().collect());
        shard
            .bucket_index.zsets
            .insert_elements_for_test("z", BTreeMap::from([(vec![1u8], (9u64, at.clone()))]));
        shard
            .bucket_index.lists
            .insert_elements_for_test("l", BTreeMap::from([(0i64, at.clone())]));
        shard
            .bucket_index.sets
            .insert_elements_for_test("t", BTreeMap::from([(vec![2u8], at.clone())]));
        shard
            .features_mut()
            .insert("f".into(), BTreeMap::from([(1u64, at.clone())]).into());
        shard.insert_control_state_block("c".into(), {
            // Through `set_address`, like production. Building a record by hand here would make
            // the fixture the one place the narrow door is bypassed.
            let mut record = super::object_record::ObjectRecord::default();
            record.set_address(&at);
            record.into()
        });
        shard.context_nodes_mut().insert("ctx:node:t:n".into(), at.clone());
        shard.set_context_event_series("ctx:event:t:n", BTreeMap::from([(1u64, at.clone())]));
        shard
            .context_indexes_mut()
            .insert("ctx:index:t:n".into(), BTreeMap::from([(1u64, at.clone())]).into());
        shard
            .context_audits_mut()
            .insert("ctx:audit:t:n".into(), BTreeMap::from([(1u64, at.clone())]).into());
        shard
            .context_entities_mut()
            .insert("ctx:entity:t:n".into(), BTreeMap::from([(1u64, at.clone())]).into());
        shard
            .context_children_mut()
            .insert("ctx:child:t:n".into(), BTreeMap::from([(1u64, at.clone())]).into());
        shard
            .context_summaries_mut()
            .insert("ctx:summary:t:n".into(), BTreeMap::from([(1u64, at.clone())]).into());
        shard
            .context_compressions_mut()
            .insert("ctx:compression:t:n".into(), BTreeMap::from([(1u64, at)]).into());
        shard
    }

    /// EVERY DECLARED KIND IS EMITTED, and the comparison is a set of NAMES.
    ///
    /// A count would be satisfied by fifteen blocks of one kind. The floor is separate from the
    /// equality and states the denominator: a registry that had silently shrunk would make the
    /// equality trivially true against a walk that had shrunk with it, and
    /// `ModelKind::ALL.len() >= 15` in the declaration is the other half of that.
    #[test]
    fn the_walk_emits_every_model_kind_the_registry_declares() {
        let shard = shard_holding_one_block_of_every_kind();
        let entries = collect_model_live_block_entries(&shard);

        let mut per_kind: BTreeMap<String, usize> = BTreeMap::new();
        for entry in &entries {
            *per_kind.entry(entry.kind.to_string()).or_default() += 1;
        }
        println!("\n=== what the walk emitted, per kind ===");
        println!("  {:<24} {:>6}", "kind", "blocks");
        for (kind, count) in &per_kind {
            println!("  {kind:<24} {count:>6}");
        }
        println!("  {:<24} {:>6}", "TOTAL", entries.len());
        println!("  declared kinds: {}", ModelKind::ALL.len());

        let emitted: BTreeSet<String> = per_kind.keys().cloned().collect();
        let declared: BTreeSet<String> = ModelKind::ALL
            .iter()
            .map(|kind| kind.as_str().to_string())
            .collect();

        assert_eq!(
            declared.len(),
            ModelKind::ALL.len(),
            "two variants of `ModelKind` share a stored spelling, so the registry cannot map a \
             stored name back to one kind: {declared:?}",
        );
        assert!(
            emitted.len() >= ModelKind::ALL.len(),
            "the walk emitted {} distinct kinds over a shard holding one block in every map, and \
             the registry declares {}; with fewer the equality below can hold while both sides \
             have shrunk",
            emitted.len(),
            ModelKind::ALL.len(),
        );
        assert_eq!(
            declared, emitted,
            "the registry and the walk name different kinds. Declared but not emitted: {:?}. \
             Emitted but not declared: {:?}. The second is impossible while `emit` takes a \
             `ModelKind`; the first is a variant no arm reaches, which gives the reporting path a \
             code for a kind that cannot occur.",
            declared.difference(&emitted).collect::<Vec<_>>(),
            emitted.difference(&declared).collect::<Vec<_>>(),
        );
    }

    /// THE TWO RETIRED SPELLINGS ARE RETIRED, and the walk is what says so.
    ///
    /// If either ever became live again this would fail, which is the point: a retired row whose
    /// kind is emitted is a kind whose code is reachable from two lists.
    #[test]
    fn the_retired_model_spellings_are_not_emitted_by_any_arm() {
        let shard = shard_holding_one_block_of_every_kind();
        let emitted: BTreeSet<String> = collect_model_live_block_entries(&shard)
            .iter()
            .map(|entry| entry.kind.to_string())
            .collect();

        println!("\n=== retired spellings ===");
        println!("  {:<24} {:>5}  emitted?", "name", "code");
        for (name, code) in RETIRED_MODEL_REPORT_CODES {
            println!("  {name:<24} {code:>5}  {}", emitted.contains(*name));
            assert!(
                !emitted.contains(*name),
                "`{name}` is declared retired and an arm emits it; it belongs under `live`",
            );
            assert!(
                ModelKind::from_stored_name(name).is_none(),
                "`{name}` is declared retired and is also a live variant",
            );
            assert_eq!(
                model_report_code(name), *code,
                "a retired spelling must still report the code it had, or a report over an older \
                 index renames the kind it finds",
            );
        }
        assert_eq!(5, model_report_code("sequence"));
        assert_eq!(15, model_report_code("context_embedding"));
    }

    /// NO CODE IS 0 AND NO TWO COLLIDE -- the runtime mirror of the declaration's const asserts,
    /// printed, because a const assert that fires says nothing about which two rows collided.
    #[test]
    fn no_two_model_report_codes_collide_and_none_is_the_empty_bucket_code() {
        let mut by_code: BTreeMap<u8, Vec<String>> = BTreeMap::new();
        for kind in ModelKind::ALL {
            by_code
                .entry(kind.report_code())
                .or_default()
                .push(format!("{} (live)", kind.as_str()));
        }
        for (name, code) in RETIRED_MODEL_REPORT_CODES {
            by_code
                .entry(*code)
                .or_default()
                .push(format!("{name} (retired)"));
        }
        println!("\n=== the packed model byte, code by code ===");
        println!("  {:>5}  {}", "code", "kinds");
        for (code, names) in &by_code {
            println!("  {code:>5}  {}", names.join(", "));
        }
        let rows = ModelKind::ALL.len() + RETIRED_MODEL_REPORT_CODES.len();
        assert_eq!(
            rows,
            by_code.len(),
            "{rows} declared rows share {} codes, so at least two kinds pack as one byte",
            by_code.len(),
        );
        assert!(
            !by_code.contains_key(&0),
            "a kind packs as 0, which is the byte a bucket holding no block writes",
        );
    }

    /// AN UNRECOGNISED MODEL ID REFUSES, AND THE REFUSAL NAMES IT.
    ///
    /// The old arm returned 0 -- the same byte as an empty bucket -- so a store the engine did
    /// not understand reported as a store with nothing in it.
    #[test]
    #[should_panic(expected = "no packed report code for model id \"not_a_model_kind\"")]
    fn an_unrecognised_model_id_refuses_rather_than_reporting_the_empty_bucket_code() {
        model_report_code("not_a_model_kind");
    }

    /// THE LIVE DEFECT, DRIVEN THROUGH THE REPORT RATHER THAN AGAINST THE TABLE.
    ///
    /// `zset` and `list` blocks reached `native_packed_block_index_bytes` and came out with byte 1
    /// set to 0 -- the value an unrecognised kind got. This walks the shard into the physical
    /// index report the way the reporting path does and reads the byte back out of the published
    /// hex, so it fails if the registry is right and the packing stops using it.
    #[test]
    fn a_zset_and_a_list_block_pack_as_their_own_kind_and_not_as_the_empty_code() {
        let shard = shard_holding_one_block_of_every_kind();
        let report = crate::engine::storage_reporting::storage_physical_index_report(
            1,
            &shard,
            Vec::new(),
        );

        let mut packed: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for bucket in &report.bucket_nodes {
            for block in &bucket.block_indexes {
                let bytes = hex::decode(&block.native_packed_block_index_hex)
                    .expect("the report publishes hex");
                packed
                    .entry(block.model_id.clone())
                    .or_default()
                    .push(bytes[1]);
            }
        }
        println!("\n=== the packed model byte, per kind, off the report ===");
        println!("  {:<24} {:>6}  {}", "model_id", "blocks", "byte 1");
        for (model_id, codes) in &packed {
            println!("  {model_id:<24} {:>6}  {codes:?}", codes.len());
        }

        assert_eq!(
            packed.len(),
            ModelKind::ALL.len(),
            "the report published {} kinds where the registry declares {}; a report that does \
             not carry both of the kinds under test cannot show their byte",
            packed.len(),
            ModelKind::ALL.len(),
        );
        for name in ["zset", "list"] {
            let codes = packed
                .get(name)
                .unwrap_or_else(|| panic!("the report carries no `{name}` block"));
            let expected = ModelKind::from_stored_name(name)
                .expect("both are live kinds")
                .report_code();
            assert!(
                codes.iter().all(|code| *code == expected),
                "a `{name}` block packs as {codes:?}, not {expected}; 0 is the byte an empty \
                 bucket writes and is what this kind used to get",
            );
        }
        // The denominator: no block in the whole report packs as the empty-bucket byte.
        let zeroes: Vec<&String> = packed
            .iter()
            .filter(|(_, codes)| codes.iter().any(|code| *code == 0))
            .map(|(name, _)| name)
            .collect();
        assert!(
            zeroes.is_empty(),
            "these kinds still pack as 0, which is the byte that means the bucket names no block: \
             {zeroes:?}",
        );
    }

    /// THE CONTROL ON THAT REFUSAL: the names that must NOT panic.
    ///
    /// Without this the guard above is satisfied by a `model_report_code` that panics on
    /// everything, which would refuse every live kind as well.
    #[test]
    fn every_live_and_retired_spelling_answers_without_refusing() {
        println!("\n=== live kinds ===");
        for kind in ModelKind::ALL {
            let code = model_report_code(kind.as_str());
            println!("  {:<24} {:>3}", kind.as_str(), code);
            assert_eq!(
                code,
                kind.report_code(),
                "`{}` reports a different code through the stored-name lookup than off the \
                 variant, so the two halves of the derivation disagree",
                kind.as_str(),
            );
        }
        for (name, code) in RETIRED_MODEL_REPORT_CODES {
            assert_eq!(model_report_code(name), *code);
        }
    }
}


#[cfg(test)]
#[test]
fn detached_bucket_index_drops_off_owner_and_preserves_physical_gc_liveness() {
    use crate::{Command, CommandResponse, ExecuteRequest, TemporalEngine};
    use std::sync::mpsc;
    use std::time::Duration;

    let _physical = crate::engine::value_once_in_test(false);
    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    engine.load_shard(1);
    engine.load_shard(2);
    let key = "detached-physical-index";
    assert!(engine.execute(ExecuteRequest {
        shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![7; 128] },
    }).status.ok);
    let bucket = engine.routing_bucket_for_key(1, key);
    let slab = engine.shards.with_state(1, |state| {
        let state = state.unwrap();
        let address = state.strings().get(key).expect("serving address");
        assert!(!crate::wal_record::is_wal_resident(address.block_slab_id()));
        address.block_slab_id()
    });

    BEFORE_RETIRED_BUCKET_DROP.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(|_| panic!("dirty release detached the index")));
    });
    assert_eq!(engine.release_bucket_index_blocks(1, vec![bucket]), (0, 0, 1));
    assert!(BEFORE_RETIRED_BUCKET_DROP.with(|slot| slot.borrow_mut().take().is_some()));
    engine.create_bucket_dump_manifest(1, [bucket]).expect("durable bucket image");
    engine.shards.with_state_mut(1, |state| {
        clear_published_object_dirty_state(state.unwrap(), key);
    });

    let peer = engine.clone();
    BEFORE_RETIRED_BUCKET_DROP.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move |indexes| {
            assert_eq!(indexes, 1);
            let (send, receive) = mpsc::channel();
            let worker = std::thread::spawn(move || {
                peer.shards.with_state(1, |state| {
                    let state = state.unwrap();
                    assert!(state.bucket_index.released_buckets.contains(&bucket));
                    let node = state.bucket_index.bucket_map.get(&bucket).unwrap();
                    assert!(!node.in_memory() && node.block_index.is_empty());
                });
                let gc = peer.storage_block_gc_dependency_plan(1, [slab], [], [], None, None, 0);
                assert!(gc.live_block_slab_ids.contains(&slab));
                assert!(gc.blocked_block_slab_ids.contains(&slab));
                assert!(!gc.reclaimable_block_slab_ids.contains(&slab));
                assert!(peer.execute(ExecuteRequest {
                    shard_id: 2, command: Command::StringSet { key: "detach-peer".into(), value: vec![3; 64] },
                }).status.ok);
                send.send(()).unwrap();
            });
            receive.recv_timeout(Duration::from_secs(10)).expect("bucket drop retained the owner");
            worker.join().unwrap();
        }));
    });
    assert_eq!(engine.release_bucket_index_blocks(1, vec![bucket]), (1, 1, 0));
    assert!(BEFORE_RETIRED_BUCKET_DROP.with(|slot| slot.borrow().is_none()));
    engine.cache.invalidate_shard(1).unwrap();
    assert_eq!(engine.execute(ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: key.into() },
    }).response, CommandResponse::Bytes { value: Some(vec![7; 128]) });
    assert!(engine.reload_released_bucket_index_blocks(1, bucket));
    assert!(engine.live_block_slab_ids(1).contains(&slab));
}

#[cfg(test)]
mod series_generation_tracker_tests {
    use super::*;

    #[test]
    fn inline_tracker_retains_max_spills_by_distinct_bucket_and_finishes_survivors() {
        let mut edits = SeriesGenerationEdits::default();
        assert!(edits.first.is_none());
        assert!(edits.spill.is_empty());
        edits.record(9, 4);
        edits.record(9, 2);
        edits.record(9, 7);
        assert_eq!(edits.first, Some((9, 7)));
        assert!(edits.spill.is_empty(), "repeated first-bucket edits must stay inline");
        edits.record(3, 11);
        edits.record(3, 1);
        edits.record(3, 14);
        edits.record(17, 2);
        edits.record(9, 6);
        assert_eq!(edits.first, Some((9, 7)));
        assert_eq!(edits.spill.len(), 2);
        assert_eq!(edits.spill.get(&3), Some(&14));
        assert!(!edits.spill.contains_key(&9));

        let mut shard = ShardState::default();
        for (id, generation, wal, index) in [(9, 20, 5, 7), (3, 10, 11, 13)] {
            shard.bucket_index.bucket_map.entry(id).or_insert_with(|| BucketNode {
                routing_bucket: id, dirty_generation: generation,
                first_dirty_wal_sequence: wal, first_dirty_index_log_sequence: index,
                ..BucketNode::default()
            });
        }
        edits.finish(&mut shard);
        assert_eq!(shard.bucket_index.bucket_map.get(&9).unwrap().dirty_generation, 21);
        assert_eq!(shard.bucket_index.bucket_map.get(&3).unwrap().dirty_generation, 15);
        assert!(!shard.bucket_index.bucket_map.contains_key(&17), "do not recreate an absent bucket");
        let node = shard.bucket_index.bucket_map.get(&3).unwrap();
        assert_eq!((node.first_dirty_wal_sequence, node.first_dirty_index_log_sequence), (11, 13));
        drop(node);

        // A partial removal/recreated-node fallback keeps the pre-edit maximum, not its new default.
        let mut fallback = SeriesGenerationEdits::default();
        fallback.record(9, 21);
        shard.bucket_index.bucket_map.remove(&9);
        shard.bucket_index.bucket_map.entry(9).or_insert_with(|| BucketNode {
            routing_bucket: 9, dirty_generation: 1, ..BucketNode::default()
        });
        fallback.record(9, 1);
        fallback.record(3, 100);
        shard.bucket_index.bucket_map.remove(&3);
        fallback.finish(&mut shard);
        assert_eq!(shard.bucket_index.bucket_map.get(&9).unwrap().dirty_generation, 22);
        assert!(!shard.bucket_index.bucket_map.contains_key(&3));
        assert_eq!(shard.bucket_index.bucket_map.len(), 1);

        // First observed bucket can be anywhere in the order; no canonical landing assumption.
        for ids in [[9, 3, 17], [3, 17, 9], [17, 9, 3]] {
            let mut order = SeriesGenerationEdits::default();
            for id in ids { order.record(id, u64::from(id)); }
            let mut observed = Vec::new();
            order.for_each(|id, generation| observed.push((id, generation)));
            assert_eq!(observed, vec![(3, 3), (9, 9), (17, 17)]);
        }
    }

    #[cfg(feature = "alloc-probe")]
    #[test]
    fn only_a_second_distinct_bucket_allocates_tracker_storage() {
        use crate::alloc_probe::Probe;
        use std::hint::black_box;

        let warm = Probe::start();
        warm.stop();
        let canary = Probe::start();
        let live = black_box(Box::new(black_box(23_u64)));
        let positive = canary.stop();
        assert!(positive.allocs > 0, "the real allocation counter must observe the control");
        drop(live);

        let single = Probe::start();
        let mut edits = SeriesGenerationEdits::default();
        for generation in 0..256 {
            edits.record(black_box(9), black_box(generation));
        }
        black_box(&edits);
        let single_counts = single.stop();
        assert_eq!(single_counts.allocs, 0, "tracker-only first/repeated bucket allocated");
        assert_eq!(edits.first, Some((9, 255)));
        assert!(edits.spill.is_empty());

        let spill = Probe::start();
        edits.record(black_box(3), black_box(700));
        black_box(&edits);
        let spill_counts = spill.stop();
        assert!(spill_counts.allocs > 0, "a second distinct bucket must exercise real spill storage");
        assert_eq!(edits.spill.len(), 1);

        let repeats = Probe::start();
        for generation in 0..128 {
            edits.record(black_box(9), black_box(generation));
            edits.record(black_box(3), black_box(generation));
        }
        black_box(&edits);
        let repeated_counts = repeats.stop();
        assert_eq!(repeated_counts.allocs, 0, "existing inline/spill buckets must update in place");
        assert_eq!(edits.first, Some((9, 255)));
        assert_eq!(edits.spill.get(&3), Some(&700));
        // These intervals cover only the tracker, not engine writes, refiling or the whole command.
    }
}

#[cfg(test)]
#[test]
fn eviction_drops_detached_index_after_releasing_its_owner() {
    use crate::{Command, CommandResponse, ExecuteRequest, TemporalEngine};
    use std::sync::mpsc;
    use std::time::Duration;

    let root = tempfile::tempdir().unwrap();
    let engine = TemporalEngine::with_local_dirs(
        1 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
    );
    engine.load_shard(1);
    let key = "eviction-detached-index";
    assert!(engine.execute(ExecuteRequest {
        shard_id: 1, command: Command::StringSet { key: key.into(), value: vec![7; 128] },
    }).status.ok);
    let bucket = engine.routing_bucket_for_key(1, key);
    let peer = engine.clone();
    BEFORE_RETIRED_BUCKET_DROP.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(move |indexes| {
            assert_eq!(indexes, 1);
            let (send, receive) = mpsc::channel();
            let worker = std::thread::spawn(move || {
                peer.shards.with_state_mut(1, |state| {
                    let state = state.unwrap();
                    assert!(state.bucket_index.released_buckets.contains(&bucket));
                    assert!(state.bucket_index.bucket_map.get(&bucket).unwrap().block_index.is_empty());
                });
                send.send(()).unwrap();
            });
            receive.recv_timeout(Duration::from_secs(10)).expect("eviction held the owner during index drop");
            worker.join().unwrap();
        }));
    });
    let report = engine.apply_storage_eviction(1, 0, 1, true);
    assert_eq!(report.bucket_index_buckets_released, 1);
    assert_eq!(report.bucket_index_blocks_released, 1);
    assert!(report.dump_manifest_ids.is_empty());
    assert!(BEFORE_RETIRED_BUCKET_DROP.with(|slot| slot.borrow().is_none()));
    engine.cache.invalidate_shard(1).unwrap();
    assert_eq!(engine.execute(ExecuteRequest {
        shard_id: 1, command: Command::StringGet { key: key.into() },
    }).response, CommandResponse::Bytes { value: Some(vec![7; 128]) });
}

#[cfg(test)]
#[test]
/// A dirty bucket whose blocks are not inline string blocks is released only once a current durable
/// dump covers it. A CONTEXT NODE is used because it is a kind a released bucket can be rebuilt from
/// (`released_model_kind_is_addressable`) and is not an inline string block, which is released
/// without a dump; a hash, which this test used before, is not releasable at all.
fn dirty_context_node_eviction_releases_only_after_a_current_durable_dump() {
    use crate::{Command, ExecuteRequest, TemporalEngine};
    use std::sync::mpsc;
    use std::time::Duration;

    enum Case { Productive, FailedDump, Redirtied }
    const TENANT: u64 = 7;
    const NODE: u64 = 4_242;
    let _physical = crate::engine::value_once_in_test(false);
    for case in [Case::Productive, Case::FailedDump, Case::Redirtied] {
        let root = tempfile::tempdir().unwrap();
        let open = || TemporalEngine::with_local_dirs(
            1 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        let engine = open();
        engine.load_shard(1);
        let key = crate::engine::context::context_node_key(TENANT, NODE);
        let set = move |engine: &TemporalEngine, summary: &str| {
            let node = serde_json::from_value(serde_json::json!({
                "node_hash": NODE, "canonical_name": "node", "l0": summary
            })).expect("node");
            assert!(engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::ContextUpsertNode { tenant_hash: TENANT, node: Box::new(node) },
            }).status.ok);
        };
        set(&engine, "the first summary");
        let bucket = engine.routing_bucket_for_key(1, &key);
        engine.shards.with_state(1, |state| {
            let state = state.unwrap();
            let node = state.bucket_index.bucket_map.get(&bucket).unwrap();
            assert!(node.dirty() && node.in_memory());
            assert!(!node.block_index.is_empty() && !releasable_while_dirty(node));
        });

        let manifest_dir = super::bucket_dump_io::bucket_dump_manifest_dir(&engine.index_dir, 1);
        let saved_dir = manifest_dir.with_extension("fixture-saved");
        let mut saved = false;
        match case {
            Case::Productive => {
                let peer = engine.clone();
                BEFORE_RETIRED_BUCKET_DROP.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move |indexes| {
                        assert_eq!(indexes, 1);
                        let (send, receive) = mpsc::channel();
                        let writer = std::thread::spawn(move || {
                            peer.shards.with_state_mut(1, |state| {
                                let state = state.unwrap();
                                let node = state.bucket_index.bucket_map.get(&bucket).unwrap();
                                assert!(state.bucket_index.released_buckets.contains(&bucket));
                                assert!(!node.dirty() && node.block_index.is_empty());
                            });
                            send.send(()).unwrap();
                        });
                        receive.recv_timeout(Duration::from_secs(10)).expect("retry held the owner during disposal");
                        writer.join().unwrap();
                    }));
                });
            }
            Case::FailedDump => {
                std::fs::create_dir_all(manifest_dir.parent().unwrap()).unwrap();
                if manifest_dir.exists() {
                    std::fs::rename(&manifest_dir, &saved_dir).unwrap();
                    saved = true;
                }
                std::fs::write(&manifest_dir, b"manifest directory collision").unwrap();
            }
            Case::Redirtied => {
                let writer = engine.clone();
                super::bucket_dump_manifest_methods::BEFORE_DUMP_DIRTY_COMPLETION.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || set(&writer, "the second summary")));
                });
            }
        }
        let report = engine.apply_storage_eviction(1, 0, 1, true);
        if matches!(case, Case::FailedDump) {
            std::fs::remove_file(&manifest_dir).unwrap();
            if saved {
                std::fs::rename(&saved_dir, &manifest_dir).unwrap();
            }
        }
        assert_eq!(report.selected_victims.len(), 1);
        assert_eq!(report.selected_victims[0].routing_bucket, bucket);
        let productive = matches!(case, Case::Productive);
        assert_eq!(report.bucket_index_buckets_released, usize::from(productive));
        assert_eq!(report.bucket_index_release_refused, usize::from(!productive));
        if productive {
            assert!(report.bucket_index_blocks_released > 0);
            assert!(BEFORE_RETIRED_BUCKET_DROP.with(|slot| slot.borrow_mut().take().is_none()));
        } else {
            assert_eq!(report.bucket_index_blocks_released, 0);
            engine.shards.with_state(1, |state| {
                let state = state.unwrap();
                let node = state.bucket_index.bucket_map.get(&bucket).unwrap();
                assert!(node.dirty() && node.in_memory() && !node.block_index.is_empty());
                assert!(!state.bucket_index.released_buckets.contains(&bucket));
            });
        }
        if matches!(case, Case::FailedDump) {
            assert!(report.dump_manifest_ids.is_empty());
        } else {
            assert_eq!(report.dump_manifest_ids.len(), 1);
            let path = super::bucket_dump_io::bucket_dump_manifest_path(
                &engine.index_dir, 1, &report.dump_manifest_ids[0],
            );
            assert!(path.is_file());
        }
        assert!(super::bucket_dump_manifest_methods::BEFORE_DUMP_DIRTY_COMPLETION.with(|slot| {
            slot.borrow_mut().take().is_none()
        }));
        let expected = if matches!(case, Case::Redirtied) { "the second summary" } else { "the first summary" };
        let assert_value = |engine: &TemporalEngine| {
            let read = engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::ContextGetNode { tenant_hash: TENANT, node_hash: NODE },
            });
            assert!(read.status.ok, "{:?}", read.status);
            assert!(format!("{:?}", read.response).contains(expected), "{:?}", read.response);
        };
        engine.cache.invalidate_shard(1).unwrap();
        assert_value(&engine);
        drop(engine);
        let reopened = open();
        reopened.load_shard(1);
        assert_value(&reopened);
    }
}
