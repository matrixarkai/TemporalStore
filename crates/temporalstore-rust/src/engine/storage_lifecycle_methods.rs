// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Storage lifecycle / WAL-reclaim / eviction methods for TemporalEngine, split from engine.rs.
use super::*;

/// Victim buckets one release hold of an eviction batch takes at most. The shipped batch is 10, so
/// a shipped batch is one hold; a batch with no limit takes one hold per this many victims.
pub(crate) const EVICTION_RELEASE_BUCKETS_PER_HOLD: usize = 16;

#[cfg(test)]
thread_local! {
    /// Eviction batches whose strict release pass (the one that keeps no inline values) ran. It
    /// runs inside the batch's one release write window, never under a guard of its own.
    pub(super) static EVICTION_RELEASE_RETRY_LOCKS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    /// Release write windows an eviction batch opened. One per batch that released anything.
    pub(super) static EVICTION_RELEASE_WINDOWS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    /// Sampled victim selections that ran under the shard READ guard.
    pub(super) static EVICTION_SELECTION_READ_GUARDS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    /// Sampled victim selections that found a shard WRITE guard held on this thread. Must stay 0.
    pub(super) static EVICTION_SELECTION_UNDER_WRITE_GUARD: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "eviction_release_window_tests.rs"]
mod eviction_release_window_tests;

/// AN EVICTION BATCH'S VICTIMS, AND WHAT ITS DUMP DECISION NEEDS ABOUT EACH, read under ONE guard.
///
/// The dump runs before the release and outside every shard guard, so whether a victim is dumped
/// is decided from what the selection guard saw rather than from what a release pass did. That is
/// safe for the same reason the release is: the dump's own clear compares `dirty_generation` under
/// its write hold, and the release re-checks `dirty()` under its guard, so a bucket written after
/// this read is refused as dirty whatever was decided here.
#[derive(Debug, Default)]
pub(super) struct EvictionSelection {
    pub(super) victims: Vec<StorageEvictionVictim>,
    /// Victims whose bucket NODE was dirty. A bucket can be dirty while every block it holds is
    /// clean -- a durable write leaves its blocks clean and the bucket dirty until a dump captures
    /// it -- and the release refuses a dirty bucket, so this is the term that decides a dump.
    pub(super) dirty_nodes: BTreeSet<u32>,
    /// Victims the inline release pass may release while dirty: every block a live string, hash,
    /// set, sorted-set or list block, whose state the release keeps (the predicate
    /// `detach_bucket_blocks` itself uses, reused rather than restated). They need no dump: like
    /// an evicted slot, a released dirty bucket keeps its log claim and is dumped later.
    pub(super) inline_only: BTreeSet<u32>,
}

impl EvictionSelection {
    /// Read the dump facts for `victims` off `shard`, inside whatever guard the caller holds.
    fn with_dump_facts(shard: &ShardState, victims: Vec<StorageEvictionVictim>) -> Self {
        let mut dirty_nodes = BTreeSet::new();
        let mut inline_only = BTreeSet::new();
        for victim in &victims {
            let Some(node) = shard.bucket_index.bucket_map.get(&victim.routing_bucket) else {
                continue;
            };
            if node.dirty() {
                dirty_nodes.insert(victim.routing_bucket);
            }
            if storage_bucket_internals::releasable_while_dirty(node) {
                inline_only.insert(victim.routing_bucket);
            }
        }
        Self { victims, dirty_nodes, inline_only }
    }
}

#[cfg(test)]
#[path = "lifecycle_report_work_tests.rs"]
mod lifecycle_report_work_tests;

#[cfg(test)]
#[path = "reclaim_manifest_tests.rs"]
mod reclaim_manifest_tests;

#[cfg(test)]
#[path = "eviction_retry_gate_tests.rs"]
mod eviction_retry_gate_tests;

#[cfg(test)]
#[derive(Debug)]
pub(super) struct DirtyPlanCapture {
    pub(super) shard_id: ShardId,
    pub(super) node_count: usize,
    pub(super) logical_object_count: usize,
    pub(super) claim_ids: Vec<u32>,
    pub(super) flagged_ids: Vec<u32>,
    pub(super) cached_ids: Vec<u32>,
    pub(super) logical_ids: Vec<u32>,
    pub(super) summary_ids: Option<Vec<u32>>,
    pub(super) claim_summary_intersection_ids: Option<Vec<u32>>,
    pub(super) ranked_ids: Option<Vec<u32>>,
}

#[cfg(test)]
thread_local! {
    static DIRTY_PLAN_CAPTURES: std::cell::RefCell<Option<Vec<DirtyPlanCapture>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn with_dirty_plan_captures<R>(run: impl FnOnce() -> R) -> (R, Vec<DirtyPlanCapture>) {
    struct Restore(Option<Vec<DirtyPlanCapture>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            // Restore even on unwind; drop any discarded capture outside the TLS borrow.
            let discarded = DIRTY_PLAN_CAPTURES.with(|slot| slot.replace(self.0.take()));
            drop(discarded);
        }
    }
    let previous = DIRTY_PLAN_CAPTURES.with(|slot| slot.replace(Some(Vec::new())));
    let restore = Restore(previous);
    let result = run();
    let captures = DIRTY_PLAN_CAPTURES.with(|slot| slot.borrow_mut().take())
        .expect("the scoped planner capture is enabled");
    drop(restore);
    (result, captures)
}

#[cfg(test)]
#[path = "eviction_owner_recency_tests.rs"]
mod eviction_owner_recency_tests;

/// How many dirty-object keys the dump drain has looked at, across every call.
///
/// The drain's cost is not visible from outside -- it is a closure inside a `retain` -- and
/// deriving it as |dirty objects| x |buckets| is arithmetic about the code rather than a
/// measurement of it. This counts what actually happens, which is the only version that keeps
/// being true after someone changes the loop.
pub(crate) static DIRTY_DRAIN_VISITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    /// The same count for the calling thread only. The drain runs on the thread that asked for the
    /// dump, so a test reads its own dump here; the process-wide count above also moves with every
    /// other test's dump and is reset by none of them.
    pub(crate) static DIRTY_DRAIN_VISITS_ON_THIS_THREAD: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Bucket-recency entries COPIED on the way into an eviction round, across every call.
///
/// The round used to clone the whole `bucket_recency` map before looking at which selection path
/// was going to run, and only the EXHAUSTIVE path ever read it. Under the shipped default -- the
/// sampled path -- every round copied one entry per bucket the shard had ever touched and dropped
/// the copy unread. That is a cost that tracks the store sitting in front of a selection path
/// whose whole purpose is to cost the batch instead.
///
/// COUNTED, not timed, and counted in ENTRIES rather than bytes: the question is whether the
/// round touches a per-bucket structure at all, and an entry count answers that identically on an
/// idle box and a loaded one. Process-wide, so a reader must reset it immediately before the call
/// it is measuring, and the suite it is read in runs single-threaded.
/// Buckets the sampled selector LOOKED AT, summed over every pass in this process.
///
/// WHY A COUNTER AND NOT A REPORT FIELD. This is the number the sampler's whole bound is stated
/// in -- a pass walks at most `samples * batch_limit * scan_turns` buckets -- and nothing on the
/// shipped report carried it, so the one clause that makes a steady-state pass CHEAP had no
/// engine-side guard: a selector handed a constant clock instead of a real one sees no candidate
/// as cold, walks its whole ceiling on every pass for ever, and is indistinguishable from a
/// correct one by every other number a round publishes. `the_second_pass_stops_at_its_minimum_\
/// scan_once_the_first_has_stamped_its_clock` is what reads it.
///
/// PROCESS-WIDE, like the counter below it, so a test that reads it has to run serially. CI runs
/// this suite with `--test-threads=1`.
pub(crate) static EVICTION_SAMPLER_BUCKETS_SCANNED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Read the counter above. The module is private to `engine`, so the only way a fixture outside
/// it can see this number is through a re-exported accessor -- the same shape
/// `storage_plan_build_counts` already uses.
pub fn eviction_sampler_buckets_scanned() -> u64 {
    EVICTION_SAMPLER_BUCKETS_SCANNED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Zero it, so a fixture can bracket ONE round rather than read a process total it did not cause.
pub fn reset_eviction_sampler_buckets_scanned() {
    EVICTION_SAMPLER_BUCKETS_SCANNED.store(0, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) static EVICTION_RECENCY_ENTRIES_CLONED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// WAL records a `delete_drop` eviction round appends WHILE HOLDING the shard-table write guard.
///
/// The round's index flush was already moved out of the guard -- a stamped clone carries the
/// state out and the encode and both file writes happen unlocked. The per-key WAL tombstones were
/// not, and the comment beside them says so. This counts them, because the shape has been
/// mis-read twice in this engine by argument and settled twice by a counter.
///
/// Incremented at the append itself, which is lexically inside the `shards.write()` block and
/// before the `drop(shards)` below it, so a record counted here was appended under the guard by
/// construction rather than by reading. Process-wide: a reader resets it immediately before the
/// round it is measuring, and the suite it is read in runs single-threaded.
pub(crate) static EVICTION_DELETE_DROP_WAL_APPENDS_UNDER_GUARD: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Where a `delete_drop` round's time under the shard-table write guard actually goes, split by
/// phase, in nanoseconds.
///
/// The append counter above establishes that the tombstone loop runs once per dropped key. It
/// does NOT establish that the loop is worth moving: lifting a phase that is 3% of the hold buys
/// 3%, and the cost of moving it is an ordering argument about `applied_wal_sequence` that nobody
/// has written down. These rows are what makes that question answerable instead of arguable.
///
/// Read as FRACTIONS of one round's own hold, never as absolute times. A fraction is a ratio of
/// two clocks taken microseconds apart on the same thread, so it survives a loaded box in a way
/// an absolute figure does not -- which is why the probe that reads these PRINTS them and asserts
/// only on counts.
///
/// `total` is taken by its OWN clock spanning the whole guarded region -- from the write guard
/// being acquired to it being dropped -- rather than by summing the rows. So `total` minus the
/// rows is an independent residual and not an identity: work that drifts out of every phase lands
/// in it, where a self-summing table would still balance.
pub(crate) struct DeleteDropGuardNanos {
    /// The whole hold, by its own clock.
    pub total: std::sync::atomic::AtomicU64,
    /// `collect_live_block_entries` + the victim-bucket filter: O(shard).
    pub collect: std::sync::atomic::AtomicU64,
    /// Preparing deletion groups and applying their logged exact-record removals.
    pub delete: std::sync::atomic::AtomicU64,
    /// `invalidate_record_all`, once per key. Takes `&MultiLayerCache` and a key and touches
    /// NOTHING on the shard -- so what it costs is charged to a guard it does not need.
    pub invalidate: std::sync::atomic::AtomicU64,
    /// Bounded deletion WAL batches and mirror hand-off, excluding in-memory apply time.
    pub wal_append: std::sync::atomic::AtomicU64,
    /// Reading the sequence the round anchors `applied_wal_sequence` to: once per round.
    pub anchor: std::sync::atomic::AtomicU64,
    /// `shard.clone()`, the stamped snapshot the unlocked index flush is handed: once per round.
    pub snapshot: std::sync::atomic::AtomicU64,
}

impl DeleteDropGuardNanos {
    const fn zeroed() -> Self {
        Self {
            total: std::sync::atomic::AtomicU64::new(0),
            collect: std::sync::atomic::AtomicU64::new(0),
            delete: std::sync::atomic::AtomicU64::new(0),
            invalidate: std::sync::atomic::AtomicU64::new(0),
            wal_append: std::sync::atomic::AtomicU64::new(0),
            anchor: std::sync::atomic::AtomicU64::new(0),
            snapshot: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Process-wide, so a reader resets immediately before the round it is measuring, and the
    /// suite it is read in runs single-threaded.
    pub(crate) fn reset(&self) {
        for cell in self.cells() {
            cell.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn cells(&self) -> [&std::sync::atomic::AtomicU64; 7] {
        [
            &self.total,
            &self.collect,
            &self.delete,
            &self.invalidate,
            &self.wal_append,
            &self.anchor,
            &self.snapshot,
        ]
    }

    /// `(total, collect, delete, invalidate, wal_append, anchor, snapshot)` in nanoseconds.
    pub(crate) fn read(&self) -> (u64, u64, u64, u64, u64, u64, u64) {
        let [total, collect, delete, invalidate, wal_append, anchor, snapshot] = self
            .cells()
            .map(|cell| cell.load(std::sync::atomic::Ordering::Relaxed));
        (
            total, collect, delete, invalidate, wal_append, anchor, snapshot,
        )
    }

    /// The hold this round did not attribute to any phase above. Saturating, so an ordering
    /// surprise reads as zero rather than as an enormous number.
    pub(crate) fn unattributed(&self) -> u64 {
        let (total, collect, delete, invalidate, wal_append, anchor, snapshot) = self.read();
        total
            .saturating_sub(collect)
            .saturating_sub(delete)
            .saturating_sub(invalidate)
            .saturating_sub(wal_append)
            .saturating_sub(anchor)
            .saturating_sub(snapshot)
    }

    fn add_since(&self, cell: &std::sync::atomic::AtomicU64, since: std::time::Instant) {
        cell.fetch_add(
            since.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

pub(crate) static DELETE_DROP_GUARD_NANOS: DeleteDropGuardNanos = DeleteDropGuardNanos::zeroed();

/// How many O(shard) plans one round builds, counted rather than timed.
///
/// A round builds these in several stages and each walks the shard. Whether that is duplicated
/// work is a question about COUNTS, and a count is immune to whatever else is running on the box
/// -- timing it beside another build would measure the machine, not the loop.
pub(crate) static LIFECYCLE_PLAN_BUILDS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// The same, for the WAL reclaim plan. Separate because the two have different costs and a
/// single total would hide which one a change moved.
pub(crate) static WAL_RECLAIM_PLAN_BUILDS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    static CALLING_THREAD_WAL_RECLAIM_PLAN_BUILDS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn calling_thread_wal_reclaim_plan_builds() -> u64 {
    CALLING_THREAD_WAL_RECLAIM_PLAN_BUILDS.with(std::cell::Cell::get)
}

/// The slab half of a lifecycle plan: see [`TemporalEngine::storage_slab_pressure`].
#[derive(Debug, Clone, Default)]
pub(crate) struct StorageSlabPressure {
    pub(crate) live_block_slab_ids: Vec<u64>,
    pub(crate) stale_block_slab_ids: Vec<u64>,
    /// Ranked, quarantined slabs included, writer slabs flagged: exactly the plan's field.
    pub(crate) reclaim_candidates: Vec<StorageReclaimCandidate>,
    pub(crate) delayed_destroy_reports: Vec<crate::block_store::BlockStoreDelayedDestroySlabReport>,
}

impl StorageSlabPressure {
    /// What quarantine holds, in the plan's terms: its `reclaimable_physical_bytes`.
    pub(crate) fn delayed_destroy_bytes(&self) -> u64 {
        self.delayed_destroy_reports.iter().map(|report| report.physical_bytes).sum()
    }
}

// HOW MANY LIFECYCLE PLANS AND SLAB-PRESSURE READS THE CALLING THREAD MADE, for the guards that a
// maintenance tick builds no plan it does not need. Per thread, because tests run in parallel.
#[cfg(test)]
thread_local! {
    pub(crate) static CALLING_THREAD_LIFECYCLE_PLAN_BUILDS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    static SLAB_PRESSURE_BUILDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn calling_thread_lifecycle_plan_builds() -> u64 {
    CALLING_THREAD_LIFECYCLE_PLAN_BUILDS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn calling_thread_slab_pressure_builds() -> u64 {
    SLAB_PRESSURE_BUILDS.with(std::cell::Cell::get)
}

/// The reason a periodic index collection round gives when neither the recorded dumped frontier
/// nor the dirty buckets' claims can name its floor, and it declines rather than walk the shard.
pub(crate) const INDEX_GC_FLOOR_NOT_KNOWN: &str =
    "index-log floor not known this round (no recorded dump frontier and an unnamed claim)";

// THE PLANT for `a_gate_round_with_no_named_floor_builds_no_whole_plan`: restores the whole-plan
// fallback the periodic index gate used to take, so the guard can be shown to fail by name.
#[cfg(test)]
thread_local! {
    pub(crate) static PLANT_INDEX_GATE_FALLS_BACK_TO_THE_WHOLE_PLAN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

// PLANT for the live-item trigger: weigh the share as the bytes below the retain floor again, the
// way the gate did before it counted live items. Process-wide rather than per thread, because the
// periodic loop that must go red under it may run the round on a thread the test does not own.
#[cfg(test)]
pub(crate) static PLANT_INDEX_GATE_WEIGHS_BYTES_BELOW_THE_FLOOR: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

// WHICH SOURCE A RECLAIM PLAN'S FRONTIER CAME FROM, on the calling thread: the frontier the last
// dump recorded, or a pass over the dirty buckets' claims. Per thread, because a test reads the
// plans its own engine built while other tests run in parallel.
#[cfg(test)]
thread_local! {
    static DUMPED_FRONTIER_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static CLAIMS_FRONTIER_PASSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The plant for the truncation bound: truncate by the base image as the file reads now.
    pub(super) static TRUNCATE_BY_THE_CURRENT_BASE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The plant for the capture cap: the dumped index frontier is not capped at the capture.
    pub(super) static UNCAPPED_INDEX_FRONTIER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(crate) fn calling_thread_dumped_frontier_reads() -> u64 {
    DUMPED_FRONTIER_READS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn calling_thread_claims_frontier_passes() -> u64 {
    CLAIMS_FRONTIER_PASSES.with(std::cell::Cell::get)
}

#[cfg(test)]
thread_local! {
    static PERIODIC_INDEX_GC_BYTES_THRESHOLD_OVERRIDE: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
    static PERIODIC_INDEX_GC_TRIGGER_OVERRIDE: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
    static LIFECYCLE_CLEANUP_REPORT_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The live-share trigger the periodic index collection runs at: the shipped default. A guard
/// whose fixture writes each item once -- a wholly live log the collection rightly skips -- sets
/// it through [`with_periodic_index_gc_trigger_for_test`] to reach the work past the gate.
fn periodic_index_gc_trigger_basis_points() -> u64 {
    #[cfg(test)]
    if let Some(trigger) = PERIODIC_INDEX_GC_TRIGGER_OVERRIDE.with(std::cell::Cell::get) {
        return trigger;
    }
    crate::engine::reports::DEFAULT_INDEX_GC_USAGE_RATIO_TRIGGER_BASIS_POINTS
}

/// Run `work` with the periodic collection's live-share trigger set to `basis_points`, on this
/// thread. 10,000 admits any non-empty log.
#[cfg(test)]
pub(crate) fn with_periodic_index_gc_trigger_for_test<T>(basis_points: u64, work: impl FnOnce() -> T) -> T {
    let previous = PERIODIC_INDEX_GC_TRIGGER_OVERRIDE.with(|cell| cell.replace(Some(basis_points)));
    let result = work();
    PERIODIC_INDEX_GC_TRIGGER_OVERRIDE.with(|cell| cell.set(previous));
    result
}

/// The byte threshold the periodic index collection runs at: the shipped default. A guard that
/// needs the collection past its cheap exit on a small fixture sets it through
/// [`with_periodic_index_gc_bytes_threshold_for_test`] instead of writing a megabyte of log.
fn periodic_index_gc_bytes_threshold() -> u64 {
    #[cfg(test)]
    if let Some(bytes) = PERIODIC_INDEX_GC_BYTES_THRESHOLD_OVERRIDE.with(std::cell::Cell::get) {
        return bytes;
    }
    crate::engine::reports::DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD
}

/// The share of an index log's `bytes` that are still LIVE -- not below the retain floor -- in
/// basis points, rounded down. An empty log counts as wholly live (10,000): it has nothing to give
/// back.
///
/// The OLD trigger's measure, kept for the plant that restores it and for diagnostics; the
/// collection now weighs live items (`crate::index_log::live_share`).
#[cfg(test)]
pub(crate) fn live_share_basis_points(removable: u64, bytes: u64) -> u64 {
    if bytes == 0 {
        return 10_000;
    }
    (((bytes - removable.min(bytes)) as u128 * 10_000) / bytes as u128) as u64
}

/// Whether the collection's usage trigger admits a log: its live share must be AT MOST
/// `trigger_basis_points`. Decided exactly, by cross-multiplication rather than from a rounded
/// share, so a log exactly at the trigger is admitted and one a byte over it is not. An empty log
/// is wholly live, so only a trigger of 10,000 admits it. Test-only, as above.
#[cfg(test)]
pub(crate) fn live_share_at_most(removable: u64, bytes: u64, trigger_basis_points: u64) -> bool {
    if bytes == 0 {
        return trigger_basis_points >= 10_000;
    }
    let live = (bytes - removable.min(bytes)) as u128;
    live * 10_000 <= trigger_basis_points as u128 * bytes as u128
}

/// Run `work` with the periodic collection's byte threshold set to `bytes`, on this thread.
#[cfg(test)]
pub(crate) fn with_periodic_index_gc_bytes_threshold_for_test<T>(bytes: u64, work: impl FnOnce() -> T) -> T {
    let previous = PERIODIC_INDEX_GC_BYTES_THRESHOLD_OVERRIDE.with(|cell| cell.replace(Some(bytes)));
    let result = work();
    PERIODIC_INDEX_GC_BYTES_THRESHOLD_OVERRIDE.with(|cell| cell.set(previous));
    result
}

/// Both counters, for a probe measuring one round.
pub fn storage_plan_build_counts() -> (u64, u64) {
    (
        LIFECYCLE_PLAN_BUILDS.load(std::sync::atomic::Ordering::Relaxed),
        WAL_RECLAIM_PLAN_BUILDS.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Zero both, so a probe measures a round rather than a process.
pub fn reset_storage_plan_build_counts() {
    LIFECYCLE_PLAN_BUILDS.store(0, std::sync::atomic::Ordering::Relaxed);
    WAL_RECLAIM_PLAN_BUILDS.store(0, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(test)]
thread_local! {
    static DUMP_RANK_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Whether the last plan on this thread was a round's plan that had dirty objects and still
    /// skipped the whole-shard listing, which is the case the round's change is about.
    pub(crate) static ROUND_PLAN_SKIPPED_SUMMARIES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn oldest_dirty_buckets(
    summaries: &[BucketStorageSummary],
    claims: &BTreeMap<u32, (u64, u64)>,
) -> Vec<u32> {
    rank_dirty_buckets(summaries.iter().map(|summary| {
        (summary.routing_bucket, summary.last_dump_sequence)
    }), claims)
}

fn oldest_dirty_bucket_claims(
    claims: &BTreeMap<u32, (u64, u64)>,
    manifest: Option<&BucketDumpManifest>,
) -> Vec<u32> {
    let covered = manifest.map(|manifest| {
        manifest.bucket_ids.iter().copied().collect::<BTreeSet<_>>()
    }).unwrap_or_default();
    let sequence = manifest.map_or(0, |manifest| manifest.index_log_sequence);
    let mut ranked = Vec::with_capacity(claims.len());
    for (&bucket, &(wal, _)) in claims {
        #[cfg(test)]
        DUMP_RANK_LOOKUPS.with(|count| count.set(count.get() + 1));
        // (claim, bucket), the dirty set's own order with claim 0 moved last. The newest dump's
        // coverage is no longer a tiebreaker: a round that captures only the first buckets of
        // that order has to rank them the way the order does, or it would select differently
        // from a plan that captured every claim.
        let _ = (&covered, sequence);
        ranked.push((if wal == 0 { u64::MAX } else { wal }, 0, bucket));
    }
    sorted_dirty_bucket_ids(ranked)
}

fn rank_dirty_buckets(
    candidates: impl Iterator<Item = (u32, u64)>,
    claims: &BTreeMap<u32, (u64, u64)>,
) -> Vec<u32> {
    let mut ranked = Vec::with_capacity(candidates.size_hint().0.min(claims.len()));
    for (bucket, last_dump_sequence) in candidates {
        #[cfg(test)]
        DUMP_RANK_LOOKUPS.with(|count| count.set(count.get() + 1));
        if let Some(&(wal, _)) = claims.get(&bucket) {
            // (claim, bucket), as `oldest_dirty_bucket_claims` ranks: see the note there.
            let _ = last_dump_sequence;
            let oldest = if wal == 0 { u64::MAX } else { wal };
            ranked.push((oldest, 0, bucket));
        }
    }
    sorted_dirty_bucket_ids(ranked)
}

/// Cut a ranked dump selection to the per-round cap, keeping one slot for a bucket with no log
/// claim.
///
/// The ranking puts claimed buckets first, oldest claim first, and buckets with no log claim (claim
/// 0: re-filed by the periodic value move, or a replayed owner whose claim is unknown) after all of
/// them. A plain cut therefore never reaches an unclaimed bucket while at least `cap` claimed ones
/// are dirty, which under steady writes is always, and a dirty bucket holds the log's reclaim
/// frontier. With a cap of two or more and both kinds waiting, the last slot goes to the first
/// unclaimed bucket, so neither kind can starve the other: claimed buckets still take `cap - 1`
/// slots, and when either kind is short the other fills every slot, as the plain cut did. A cap of
/// one stays a plain cut.
fn cap_keeping_an_unclaimed_slot(
    selected: &mut Vec<u32>,
    cap: usize,
    claims: &BTreeMap<u32, (u64, u64)>,
) {
    let unclaimed = |bucket: &u32| claims.get(bucket).is_some_and(|&(wal, _)| wal == 0);
    #[cfg(test)]
    let reserve = cap >= 2 && std::env::var_os("TS_PLANT_NO_UNCLAIMED_SLOT").is_none();
    #[cfg(not(test))]
    let reserve = cap >= 2;
    if reserve && selected.len() > cap && !selected[..cap].iter().any(unclaimed) {
        if let Some(position) = selected[cap..].iter().position(unclaimed) {
            selected[cap - 1] = selected[cap + position];
        }
    }
    selected.truncate(cap);
}

fn sorted_dirty_bucket_ids(mut ranked: Vec<(u64, u64, u32)>) -> Vec<u32> {
    // Bucket ID is the final key, so equal ranks have identical output IDs. No stable sort
    // or repeated claim lookup is needed inside the comparator.
    ranked.sort_unstable();
    // Borrow here so the result does not inherit a tuple-sized allocation through Vec reuse.
    ranked.iter().map(|&(_, _, bucket)| bucket).collect()
}

/// Whether the dump gate holds a dump back: both thresholds agree there is not enough undumped log
/// yet. Each threshold can only RELEASE a dump, never hold it alone, because requiring both to be
/// crossed would let one suppress a dump the other had already earned.
///
/// ZERO MEANS DIFFERENT THINGS. Bytes at 0 never fires (the byte arm says wait). Records at 0 fails
/// the `> 0` guard, so the record arm says go: a dump every round, which callers that want exactly
/// that pass on purpose, and why the record arm is switched off with `u64::MAX` and not with 0.
///
/// This is the one definition: the plan decides with it whether to select buckets, and the index
/// stage decides with it whether the round has any dump to make, so the two cannot disagree.
#[cfg(test)]
thread_local! {
    /// PLANT: count the dump gate's undumped work the old way -- the bytes AFTER the oldest claim's
    /// record and the records since the manifest's stamp only -- so a test can show its guard
    /// turns red without the fix.
    static PLANT_EXCLUSIVE_CLAIM_COUNT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn planted_exclusive_claim_count() -> bool {
    PLANT_EXCLUSIVE_CLAIM_COUNT.with(std::cell::Cell::get)
}

/// Plant the old exclusive count on this thread for the life of the guard.
#[cfg(test)]
pub(crate) struct PlantExclusiveClaimCount;

#[cfg(test)]
impl PlantExclusiveClaimCount {
    pub(crate) fn on() -> Self {
        PLANT_EXCLUSIVE_CLAIM_COUNT.with(|cell| cell.set(true));
        Self
    }
}

#[cfg(test)]
impl Drop for PlantExclusiveClaimCount {
    fn drop(&mut self) {
        PLANT_EXCLUSIVE_CLAIM_COUNT.with(|cell| cell.set(false));
    }
}

pub(crate) fn dump_gate_delays(
    min_undumped_wal_records: u64,
    min_undumped_wal_bytes: u64,
    undumped_wal_records: u64,
    undumped_wal_bytes: u64,
) -> bool {
    let records_say_wait =
        min_undumped_wal_records > 0 && undumped_wal_records < min_undumped_wal_records;
    let bytes_say_wait =
        min_undumped_wal_bytes == 0 || undumped_wal_bytes < min_undumped_wal_bytes;
    records_say_wait && bytes_say_wait
}

#[cfg(test)]
#[path = "planning_order_tests.rs"]
mod planning_order_tests;

#[cfg(test)]
#[path = "planning_live_slab_tests.rs"]
mod planning_live_slab_tests;

impl TemporalEngine {
    fn planning_live_block_slab_ids(
        &self,
        shard_id: ShardId,
        physical_slabs: Option<&[u64]>,
        detailed_report: bool,
    ) -> Vec<u64> {
        if !detailed_report {
            if let Some(physical_slabs) = physical_slabs {
                let covered = self.shards.with_state(shard_id, |shard| {
                    if let Some(shard) = shard
                        .filter(|shard| shard.bucket_index.block_slab_live.is_ready())
                    {
                        let mut live = shard.bucket_index.block_slab_live.live_slab_ids()
                            .collect::<BTreeSet<_>>();
                        if let Some(pinned) = self.unpublished_compaction_slabs
                            .read().expect("unpublished compaction lock poisoned").get(&shard_id)
                        {
                            live.extend(pinned.iter().copied());
                        }
                        // A positive tally may postpone collection, never authorize deletion.
                        // Any physical slab it omits requires the authoritative address walk.
                        if physical_slabs.iter().all(|id| live.contains(id)) {
                            return Some(live.into_iter().collect());
                        }
                    }
                    None
                });
                if let Some(live) = covered {
                    return live;
                }
            }
        }
        self.live_block_slab_ids(shard_id)
    }

    pub fn storage_lifecycle_plan(&self, request: StorageLifecycleRequest) -> StorageLifecyclePlan {
        self.storage_lifecycle_plan_with_report_details(request, true)
    }

    /// The detailed plan a maintenance ROUND acts on, without listing the shard's live blocks to
    /// report them.
    ///
    /// [`Self::storage_lifecycle_plan`] lists every live block of the shard under one read of it
    /// (`bucket_storage_summaries`) whenever any object is dirty, and the round used it only for
    /// report figures: per-bucket bytes, block refs and the bucket count. The dump selection does
    /// not need it -- every dirty bucket's node is in its own claims, so the claims rank the same
    /// buckets in the same order -- and that read held every writer of the shard for as long as the
    /// listing took. This plan leaves `bucket_summaries` as `None`, which every reader already
    /// treats as NOT MEASURED, exactly as on a round with no dirty bucket. The one exception keeps
    /// the selection exact: a dirty-set bucket whose node is not marked dirty cannot be ranked from
    /// its claim alone, and then the listing is taken as before.
    pub(crate) fn storage_lifecycle_plan_for_round(
        &self,
        request: StorageLifecycleRequest,
    ) -> StorageLifecyclePlan {
        self.storage_lifecycle_plan_and_pressure_with_inventory(request, true, true, false).0
    }

    pub(crate) fn storage_lifecycle_plan_with_report_details(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
    ) -> StorageLifecyclePlan {
        self.storage_lifecycle_plan_with_inventory(request, detailed_report, detailed_report)
    }

    /// THE SLAB HALF OF A LIFECYCLE PLAN, AND NOTHING ELSE: which slabs no live block names, which
    /// slabs carry dead space (ranked, with the quarantined ones), and what quarantine holds.
    ///
    /// The plan takes its slab fields from here, and so does the maintenance loop's pressure
    /// snapshot, which needs these figures for the block-collection and compaction gates and none
    /// of the rest: no dirty claims, no dump selection, no manifest listing. One computation, so a
    /// gate and the plan a gated stage then reads cannot disagree about a slab.
    ///
    /// `detailed_report` picks the per-slab reports the cycle endpoint shows; `authoritative_inventory`
    /// is the live-slab inventory rule the plan has always passed through.
    pub(crate) fn storage_slab_pressure(
        &self,
        shard_id: ShardId,
        detailed_report: bool,
        authoritative_inventory: bool,
    ) -> StorageSlabPressure {
        #[cfg(test)]
        SLAB_PRESSURE_BUILDS.with(|builds| builds.set(builds.get() + 1));
        let physical_slab_ids = self.block_store.slab_ids();
        let live_block_slab_ids = self.planning_live_block_slab_ids(
            shard_id, physical_slab_ids.as_deref().ok(), authoritative_inventory,
        );
        let live_block_slab_set = live_block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let stale_block_slab_ids = physical_slab_ids.unwrap_or_default()
            .into_iter()
            .filter(|id| !live_block_slab_set.contains(id))
            .collect::<Vec<_>>();
        let stale_block_slab_set = stale_block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let mut reclaim_candidates = if detailed_report {
            storage_reclaim_candidates_from_slab_reports(
                &self.storage_reclaim_slab_reports(shard_id),
                &stale_block_slab_set,
            )
        } else {
            self.storage_reclaim_candidates_for_execution(shard_id, &stale_block_slab_set)
        };
        let delayed_destroy_reports = self
            .block_store
            .delayed_destroy_slab_reports()
            .unwrap_or_default();
        reclaim_candidates.extend(delayed_destroy_reports.iter().map(|report| {
            StorageReclaimCandidate {
                block_slab_id: report.block_slab_id,
                physical_bytes: report.physical_bytes,
                live_physical_bytes: 0,
                stale_physical_bytes: report.physical_bytes,
                reclaim_score: report.physical_bytes.saturating_mul(2),
                reason: "delayed_destroy".to_string(),
                ..StorageReclaimCandidate::default()
            }
        }));
        reclaim_candidates.sort_by(|left, right| {
            right
                .reclaim_score
                .cmp(&left.reclaim_score)
                .then_with(|| right.stale_physical_bytes.cmp(&left.stale_physical_bytes))
                .then_with(|| left.block_slab_id.cmp(&right.block_slab_id))
        });
        // A slab a writer is still filling is not sealed: compaction picks only sealed slabs.
        for candidate in &mut reclaim_candidates {
            candidate.writer_slab = self.block_store.is_writer_slab(candidate.block_slab_id);
        }
        StorageSlabPressure {
            live_block_slab_ids,
            stale_block_slab_ids,
            reclaim_candidates,
            delayed_destroy_reports,
        }
    }

    pub(crate) fn storage_lifecycle_pressure_plan(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
    ) -> (StorageLifecyclePlan, u64) {
        // The pressure signal and dump decision use the same captured dirty claims.
        self.storage_lifecycle_plan_and_pressure_with_inventory(request, detailed_report, detailed_report, true)
    }

    fn storage_lifecycle_plan_with_inventory(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
        authoritative_inventory: bool,
    ) -> StorageLifecyclePlan {
        self.storage_lifecycle_plan_and_pressure_with_inventory(request, detailed_report, authoritative_inventory, true).0
    }

    fn storage_lifecycle_plan_and_pressure_with_inventory(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
        authoritative_inventory: bool,
        // Whether a detailed plan lists the shard's live blocks for its report figures. Only
        // `storage_lifecycle_plan_for_round` passes false.
        with_bucket_summaries: bool,
    ) -> (StorageLifecyclePlan, u64) {
        self.storage_lifecycle_plan_and_pressure_projection(
            request, detailed_report, authoritative_inventory, with_bucket_summaries, true,
        )
    }

    /// Only Index preparation consumes this projection. The dirty/TTL/model,
    /// amplification, cap and authoritative relocation decisions are identical
    /// to a full plan. Cleanup reasons cannot alter its selected bucket set.
    fn index_gc_dump_selection_is_empty(&self, request: StorageLifecycleRequest) -> bool {
        self.storage_lifecycle_plan_and_pressure_projection(request, false, true, true, false)
            .0.selected_dump_buckets.is_empty()
    }

    fn storage_lifecycle_plan_and_pressure_projection(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
        authoritative_inventory: bool,
        with_bucket_summaries: bool,
        cleanup_reporting: bool,
    ) -> (StorageLifecyclePlan, u64) {
        LIFECYCLE_PLAN_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        CALLING_THREAD_LIFECYCLE_PLAN_BUILDS.with(|builds| builds.set(builds.get() + 1));
        // DO NOT WALK THE SHARD TO FIND OUT THERE IS NOTHING TO DO.
        //
        // `bucket_storage_summaries` materialises every live block in the shard. This call sat at
        // the top of the plan unconditionally, so a settled shard that nobody had written to paid
        // a whole-shard walk on every maintenance round, for ever.
        //
        // It used to be load-bearing: dump selection read `dirty_object_count` off the summaries.
        // #1709 ended that. `dirty_object_count` is now populated from exactly ONE place --
        // `shard.dirty_objects.bucket_counts()`, the last loop in `bucket_storage_summaries` --
        // and every other loop in that function leaves it at its `Default` of 0. So
        //
        //     "some summary has dirty_object_count > 0"   IFF   "the dirty index is non-empty"
        //
        // exactly, and the right-hand side is a `BTreeMap::is_empty` that touches no blocks. When
        // the index is empty the filter below selects nothing, `dirty_buckets` is empty, and the
        // walk's only remaining product is the report field -- which is why it survived, and why
        // that field is now an `Option` rather than a vector that reads as a measured zero.
        //
        // The walk is NOT deleted, and the full dump forced by item amplification below still
        // takes it itself (`get_or_insert_with` at its site), so skipping here cannot starve it.
        // The relocation refresh no longer needs it: it reads its buckets off the manifests.
        //
        // WHICH BUCKETS ARE DIRTY is read off their own nodes in the same lock acquisition, and the
        // filter below asks that instead of `dirty_object_count > 0`. See `dirty_bucket_nodes`: the
        // node's flag and the object-keyed set are two independent records of the same fact, so a
        // dirty-BUCKET question can be asked of the bucket. The short-circuit above is unchanged
        // and still gates on the SET, because it is the thing that decides whether the summaries
        // were materialised at all -- with no summaries the filter selects nothing either way.
        // THE ITEM COUNTS COME OUT OF THE SAME LOCK ACQUISITION as the dirty state. Taking a
        // second read lock to answer one ratio would be two acquisitions for one decision.
        #[cfg(test)]
        let capture_dirty_inputs = DIRTY_PLAN_CAPTURES.with(|slot| slot.borrow().is_some());
        #[cfg(test)]
        let mut dirty_capture = None;
        #[cfg(test)]
        let mut dirty_capture_index = None;
        // A ROUND THAT RANKS FROM THE CLAIMS AND DUMPS AT MOST A CAP takes only the claims the cap
        // can reach: see `capped_dirty_bucket_claims`. Every other plan takes every claim.
        let capped_per_kind = (!(detailed_report && with_bucket_summaries)
            && request.selected_dump_buckets.is_empty()
            && request.max_dump_buckets_per_round > 0
            && request.item_amplification_full_dump_ppm == 0)
            .then_some(request.max_dump_buckets_per_round);
        // The dirty-input captures compare the claims with every other record of the dirty set,
        // so a plan they observe takes the whole set.
        #[cfg(test)]
        let capped_per_kind = capped_per_kind.filter(|_| !capture_dirty_inputs);
        let (shard_has_dirty_objects, dirty_claims, durable_items, live_items, claims_are_summarized, dirty_bucket_count) = self.shards.with_state(request.shard_id, |shard| {
            shard
            .map(|shard| {
                let (claims, all_marked_dirty, dirty_bucket_count) = match capped_per_kind {
                    Some(per_kind) => {
                        let (claims, count, marked) =
                            crate::engine::storage_reporting::capped_dirty_bucket_claims(shard, per_kind);
                        if marked {
                            (claims, true, count)
                        } else {
                            // Stale membership in what was captured: the full capture is the
                            // answer, and the plan lists the shard to rank it.
                            let (claims, all_marked_dirty) =
                                crate::engine::storage_reporting::dirty_bucket_claims_with_summary_state(shard);
                            let count = claims.len();
                            (claims, all_marked_dirty, count)
                        }
                    }
                    None => {
                        let (claims, all_marked_dirty) =
                            crate::engine::storage_reporting::dirty_bucket_claims_with_summary_state(shard);
                        let count = claims.len();
                        (claims, all_marked_dirty, count)
                    }
                };
                #[cfg(test)]
                if capture_dirty_inputs {
                    // All four memberships belong to this SAME owner read. The existing claim
                    // builder has already initialized the dirty cache; no authority is changed.
                    let nodes = &shard.bucket_index.bucket_map;
                    dirty_capture = Some(DirtyPlanCapture {
                        shard_id: request.shard_id,
                        node_count: nodes.len(),
                        logical_object_count: shard.dirty_objects.len(),
                        claim_ids: claims.keys().copied().collect(),
                        flagged_ids: nodes.iter().filter_map(|(&id, node)| node.dirty().then_some(id)).collect(),
                        cached_ids: nodes.dirty_buckets().iter().copied().collect(),
                        logical_ids: shard.dirty_objects.bucket_ids().collect(),
                        summary_ids: None,
                        claim_summary_intersection_ids: None,
                        ranked_ids: None,
                    });
                }
                let claims_are_summarized = (detailed_report && with_bucket_summaries) || all_marked_dirty;
                (
                    !shard.dirty_objects.is_empty(),
                    claims,
                    shard.durable_items(),
                    shard.live_item_count(),
                    claims_are_summarized,
                    dirty_bucket_count,
                )
            })
            .unwrap_or_default()
        });
        #[cfg(test)]
        if let Some(capture) = dirty_capture {
            // Grow the collector after with_state has released the owner guard. Formatting
            // and set comparisons are also left to the fixture, outside every owner read.
            dirty_capture_index = Some(DIRTY_PLAN_CAPTURES.with(|slot| {
                let mut slot = slot.borrow_mut();
                let captures = slot.as_mut().expect("scoped capture remains enabled");
                let index = captures.len();
                captures.push(capture);
                index
            }));
        }
        // THE CAP, WHICH IS OFF UNLESS A CALLER ASKS FOR IT.
        //
        // Guarded on the threshold itself and on a non-zero denominator: a shard with no live
        // objects has no meaningful ratio, and `0 >= 0 * 2` would otherwise force a full dump
        // of an empty shard on every round.
        let item_amplification_ppm = if live_items == 0 {
            0
        } else {
            durable_items.saturating_mul(1_000_000) / live_items
        };
        let full_dump_forced_by_item_amplification = request.item_amplification_full_dump_ppm
            > 0
            && live_items > 0
            && item_amplification_ppm >= request.item_amplification_full_dump_ppm;
        // THE SELECTION NEEDS THE DIRTY BUCKETS' CLAIMS, NOT A LISTING OF THE SHARD.
        //
        // The ranking keeps only buckets that hold a dirty claim and orders them by the oldest
        // undumped write, then by whether the newest dump covers them. `oldest_dirty_bucket_claims`
        // asks exactly that of the claims and the newest manifest's bucket list, so a plan ranks from
        // what the one read above already holds. The listing could only NARROW the candidates: a
        // claimed bucket with no summary row (unmarked, holding no live block) was left out when the
        // summaries were the candidates. From the claims it is kept, with claim 0, so it sorts last:
        // at worst a bucket is dumped for nothing, never a dirty one left undumped. The listing is a read of every ref holder in the shard under one hold: 82 ms at
        // 100k keys and 184 ms at 300k in a quiet round.
        //
        // So the shard is listed only for a detailed plan that asks for its summaries, because
        // that report carries them. A round's plan (`storage_lifecycle_plan_for_round`) and an
        // execution plan take no listing.
        // STALE MEMBERSHIP STILL LISTS. A claim set whose nodes are not all marked dirty is not an
        // authority on the dirty set, so the plan takes the summaries whatever kind it is, as it
        // did before the claims became the ranking's source.
        let mut bucket_summaries: Option<Vec<BucketStorageSummary>> = (shard_has_dirty_objects
            && ((detailed_report && with_bucket_summaries) || !claims_are_summarized))
            .then(|| self.bucket_storage_summaries(request.shard_id));
        // Set by any plan that saw a dirty shard and took no listing of it: a round's plan, an
        // execution plan, and a detailed plan that did not ask for summaries. Only ever SET, never
        // cleared here: a round plans more than once, and a later plan on a shard the round has
        // already cleaned must not erase what the first one did. The caller resets it; whether any
        // plan listed is what the listing counter answers.
        #[cfg(test)]
        if shard_has_dirty_objects && bucket_summaries.is_none() {
            ROUND_PLAN_SKIPPED_SUMMARIES.with(|skipped| skipped.set(true));
        }
        // Select the least-recently-dumped (most overdue) dirty buckets first, matching the
        // WAL-reclaim routine's oldest-first-dirty ordering (dirty buckets are consumed
        // in non-decreasing first-dirty-log-id order).
        // bucket_summaries arrives in ascending routing_bucket order (a BTreeMap), so truncating to
        // max_dump_buckets_per_round always dropped the same high-id buckets -- a bucket dirtied
        // once could be starved forever by low-id buckets re-dirtied every round, never
        // checkpointed and pinning the WAL reclaim floor. Ordering by last_dump_sequence
        // ascending makes an overdue bucket rise to the top and guarantees every dirty bucket is
        // eventually selected; routing_bucket is a stable tiebreaker.
        //
        // WHICH `last_dump_sequence` THIS IS. There is now only one, and that is a change: there
        // used to be two with the same name and different values. The sort below reads
        // `BucketStorageSummary::last_dump_sequence`, written by `merge_last_dump_sequence` from
        // the NEWEST manifest's `index_log_sequence` -- the same value for every bucket that
        // manifest names, and 0 for every bucket it does not. So what this key separates is
        // "covered by the newest dump" from "not covered by it", not "dumped recently" from
        // "dumped long ago".
        //
        // The bucket NODE used to carry its own `last_dump_sequence`, written from
        // `manifest.wal_sequence` by `clear_dumped_bucket_dirty_state`, and it never reached this
        // sort -- it was read into two reports and nothing else, so it was a watermark of the
        // whole shard's newest dump wearing a per-bucket costume, at eight bytes per routing
        // bucket. It is gone, and both reports take the figure from the manifest.
        // `the_summary_last_dump_sequence_comes_from_the_manifest_not_from_the_node` pins that the
        // summary's figure is the manifest's, which is now the only place it can come from.
        //
        // Left as it is rather than repointed at the node: this is a TIEBREAKER behind
        // `first_dirty_rank` below, which is the key that decides the order for every bucket that
        // can name its oldest undumped write.
        // Execution plans may leave these unmeasured and rank the checked claims below.
        let dirty_bucket_source: &[BucketStorageSummary] = bucket_summaries.as_deref().unwrap_or(&[]);
        // THE BUCKET'S OWN FLAG DECIDES WHETHER IT IS DUMPED. The error this can make is the SAFE
        // one: a bucket reading dirty that holds nothing is a bucket dumped for no reason, where
        // the opposite -- a dirty bucket read as clean -- is undumped state no round would pick up.
        // Oldest undumped write first: the bucket that has held the log longest is dumped first.
        //
        // `last_dump_sequence` answers "is this bucket in the newest dump manifest" (see the note
        // above it), which is a proxy for "most overdue" and not the same question. What holds
        // the log is the bucket's OLDEST UNDUMPED WRITE, and `first_dirty_wal_sequence` is that
        // -- so ordering by it dumps the bucket pinning the log's floor first, and no bucket can
        // be starved indefinitely while older ones keep being re-dirtied.
        //
        // Read from the bucket node rather than added to `BucketStorageSummary`: a summary is
        // stored in the dump manifest and compared field-by-field when a manifest is validated,
        // so a new field there is a durability contract, not a report field.
        //
        // 0 means no claim recorded, which sorts LAST: a bucket we cannot place in the log is not
        // evidence of being old, and the ones we can place are the ones whose dump moves the
        // floor.
        //
        // Read off the dirty claims the plan already took under its one lock acquisition. This was
        // a second lock and a `HashMap` over every bucket, consulted only for the dirty summaries
        // selected above -- which are exactly the buckets `dirty_claims` names.
        let latest_bucket_dump_manifest =
            latest_bucket_dump_manifest_shared_at(&self.index_dir, request.shard_id);
        // RANKED FROM THE CLAIMS WHENEVER THE SHARD WAS NOT LISTED, dirty objects or not. A bucket
        // node can be dirty while no object is: the periodic value move re-files a bucket without
        // dirtying an object. Gating the ranking on dirty objects left such a bucket out of every
        // plan, so no dump could select it, and a dirty bucket refuses the log reclaim
        // (`slot_generation_without_durable_dump`) until a dump covers it.
        #[cfg(test)]
        let rank_without_dirty_objects = std::env::var_os("TS_PLANT_RANK_ONLY_WITH_DIRTY_OBJECTS").is_none();
        #[cfg(not(test))]
        let rank_without_dirty_objects = true;
        let dirty_buckets = if bucket_summaries.is_none() && (rank_without_dirty_objects || shard_has_dirty_objects) {
            oldest_dirty_bucket_claims(&dirty_claims, latest_bucket_dump_manifest.as_deref())
        } else {
            oldest_dirty_buckets(dirty_bucket_source, &dirty_claims)
        };
        #[cfg(test)]
        if let Some(index) = dirty_capture_index {
            // These are the actual later ranking candidates, not re-routed logical keys.
            // None preserves the distinction between unmeasured S and measured empty S.
            let summary_ids = bucket_summaries.as_ref().map(|_| {
                dirty_bucket_source.iter().map(|summary| summary.routing_bucket).collect::<Vec<_>>()
            });
            let intersection = summary_ids.as_ref().map(|ids| {
                ids.iter().filter_map(|bucket| dirty_claims.get(bucket).map(|_| *bucket)).collect::<Vec<_>>()
            });
            DIRTY_PLAN_CAPTURES.with(|slot| {
                let mut slot = slot.borrow_mut();
                let capture = &mut slot.as_mut().expect("scoped capture remains enabled")[index];
                capture.summary_ids = summary_ids;
                capture.claim_summary_intersection_ids = intersection;
                capture.ranked_ids = Some(dirty_buckets.clone());
            });
        }
        let latest_dump_wal_sequence = latest_bucket_dump_manifest
            .as_ref()
            .map(|manifest| manifest.wal_sequence)
            .unwrap_or_default();
        // THE CACHED TAIL, AND NOTHING ELSE. This plan is built several times a round and needs only
        // the last sequence. `stats_without_rescan` takes the log mutex the appenders take, writes
        // the pending batch under it, and lists every log piece to total their bytes; the writer's
        // own map answers the one question without any of that. Only before an append or a scan
        // has filled the map does the plan pay `stats_without_rescan`, which scans once and fills it.
        let current_wal_sequence = self
            .wal_store
            .known_last_sequence(request.shard_id)
            .unwrap_or_else(|| self.wal_store.stats_without_rescan(request.shard_id).last_sequence);
        // FROM THE OLDEST PLACED CLAIM, NOT ONLY FROM THE MANIFEST'S STAMP. A capped dump stamps the
        // shard's current WAL sequence although it wrote only the buckets it selected, so right
        // after one this read 0 while buckets it left were still dirty -- and with the byte arm
        // also reading 0, `dump_gate_delays` held the last of them for good. A dirty bucket with a
        // placed claim owes every record from that claim on, its own included. The larger of the
        // two figures is taken, so this is never below what the stamp alone said; with no claim
        // placed (only claim-0 buckets dirty) it is the stamp, as before.
        let undumped_since_stamp = current_wal_sequence.saturating_sub(latest_dump_wal_sequence);
        let undumped_since_claim = dirty_claims
            .values()
            .map(|(wal_claim, _)| *wal_claim)
            .filter(|wal_claim| *wal_claim > 0)
            .min()
            .map(|oldest| current_wal_sequence.saturating_sub(oldest).saturating_add(1))
            .unwrap_or(0);
        #[cfg(test)]
        let undumped_since_claim = if planted_exclusive_claim_count() { 0 } else { undumped_since_claim };
        let undumped_wal_records = undumped_since_stamp.max(undumped_since_claim);
        let explicit_buckets = !request.selected_dump_buckets.is_empty();
        // Durable bytes that are UNDUMPED, not the log's size. `persistent_bytes` is the whole
        // log across every segment, so a log that is large but fully dumped cleared this
        // threshold on every round: a shard that had written one record since its last dump
        // earned another whole-index serialize, which is the cost this cadence exists to avoid.
        let undumped_wal_bytes =
            self.undumped_wal_bytes_from_claims(request.shard_id, &dirty_claims);
        // Reported, not compared. See `StorageLifecyclePlan::undumped_wal_objects`.
        let undumped_wal_objects = self.wal_store.undumped_objects_since_dump(request.shard_id);
        // Each threshold can only RELEASE the dump, never hold it: a delay needs both to agree
        // there is not enough yet. Requiring both to be CROSSED instead would let the byte
        // threshold suppress a dump the record count had already earned, which is the opposite
        // of bounding the log.
        //
        // ON A DEFAULT DEPLOYMENT ONLY THE BYTE ARM CAN SPEAK. `min_undumped_wal_records` ships at
        // `WAL_DUMP_RECORD_TRIGGER_OFF` (`u64::MAX`), which `undumped_wal_records` -- a difference
        // between two sequence numbers -- cannot reach, so `records_say_wait` is permanently true
        // and `bytes_say_wait` decides alone. That is deliberate: at the 1,000 records it used to
        // ship, a shard under ordinary traffic crossed the record arm continuously and every round
        // took a dump, so the byte threshold never got a turn.
        //
        // What zero means for each threshold is on `dump_gate_delays`.
        let dump_delayed = !explicit_buckets
            && dump_gate_delays(
                request.min_undumped_wal_records,
                request.min_undumped_wal_bytes,
                undumped_wal_records,
                undumped_wal_bytes,
            );
        let mut selected_dump_buckets = if explicit_buckets {
            request.selected_dump_buckets.clone()
        } else if full_dump_forced_by_item_amplification {
            // EVERY BUCKET, NOT THE DIRTY ONES, and that is the whole point of a FULL dump:
            // the superseded records this is trying to retire are spread across buckets that
            // are not dirty now, so a dirty-only dump leaves the ratio where it was. The walk
            // is taken here rather than assumed -- the short-circuit above skips it when
            // nothing is dirty, which is exactly the state this branch can be reached in.
            bucket_summaries
                .get_or_insert_with(|| self.bucket_storage_summaries(request.shard_id))
                .iter()
                .map(|summary| summary.routing_bucket)
                .collect()
        } else if dump_delayed {
            Vec::new()
        } else {
            dirty_buckets.clone()
        };
        // AND THE PER-ROUND CAP DOES NOT APPLY TO IT. Truncating a full dump would leave the
        // ratio above the threshold, so the next round would force another one, and the cap
        // would be a permanent full-dump loop that never actually resets the figure.
        if !full_dump_forced_by_item_amplification
            && request.max_dump_buckets_per_round > 0
            && selected_dump_buckets.len() > request.max_dump_buckets_per_round
        {
            cap_keeping_an_unclaimed_slot(
                &mut selected_dump_buckets, request.max_dump_buckets_per_round, &dirty_claims,
            );
        }
        // THE SLAB HALF OF THE PLAN, from the one helper the maintenance loop's pressure snapshot also
        // calls, so the two cannot disagree about a slab.
        let StorageSlabPressure {
            live_block_slab_ids,
            stale_block_slab_ids,
            reclaim_candidates,
            delayed_destroy_reports,
        } = self.storage_slab_pressure(request.shard_id, detailed_report, authoritative_inventory);
        let stale_block_slab_set = stale_block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        // REFRESH A DUMP THAT STILL NAMES A SLAB COMPACTION HAS EMPTIED.
        //
        // `run_gc_inner` and `storage_block_gc_dependency_plan` both hold back every slab a bucket
        // dump manifest names, and they are right to: installing that dump READS those blocks, so
        // destroying the slab makes the dump uninstallable and a lagging replica unservable.
        // #1565 stopped such a slab freezing the retain FLOOR; it deliberately did not make the
        // slab deletable, and said so.
        //
        // What that leaves is a dead slab standing for ever on an IDLE shard. Compaction copies
        // the live blocks onto a fresh slab, and the newest manifest goes on naming the slab it
        // emptied -- because a manifest is only ever replaced by a DUMP, a dump is selected from
        // DIRTY buckets, and an idle shard has none. Measured on a settled shard that nobody is
        // writing to, in EVERY settled round, at 8,000 records and again at 80,000:
        // slabs 2, stale 1, reclaim_candidates 1, relocatable 0.
        //
        // So ask for the dump rather than keeping the slab. It re-exports the index compaction
        // has already persisted, the replacement manifest names only slabs that are live, the
        // superseded one stops adding coverage and is pruned, and the vacated slab is collected
        // on the next round. Nothing is destroyed while a manifest still needs it: the order is
        // dump, prune, then collect, each in its own round.
        //
        // TERMINATION: each refresh covers its buckets in a newer manifest, so the set below only
        // shrinks -- provided every bucket in it is one a dump can cover; the counter
        // `relocation_dump_rounds_without_progress` says when one is not.
        // THE BUCKETS A DUMP MUST STILL REFRESH BEFORE A VACATED SLAB IS RELEASED, from every durable
        // manifest that names one (`relocation_dump_selection`), added after the dirty buckets and
        // within the round's cap, with at least one slot whenever the set is not empty. A capped
        // slice a round: the next round's set is what is still uncovered, so the vacated slab is
        // released once newer manifests cover every bucket of the manifests naming it.
        //
        // An unreadable listing asks for no refresh: nothing is released by not dumping, and the
        // collector refuses its round on the same error.
        //
        // A QUIET ROUND PAYS NOTHING: with no stale slab there is nothing to release, and the
        // manifests are not listed.
        let relocation_buckets = if explicit_buckets
            || full_dump_forced_by_item_amplification
            || stale_block_slab_set.is_empty()
        {
            BTreeSet::new()
        } else {
            match list_bucket_dump_manifests_shared_at(&self.index_dir, request.shard_id) {
                Ok(manifests) => {
                    // A shard `infos` does not know falls back to the whole range: that DISABLES the
                    // range guard rather than filtering every bucket out, the safe direction -- a
                    // refresh too many costs a dump, a refresh too few pins a slab.
                    let (start, end) = self
                        .infos
                        .read()
                        .expect("info lock poisoned")
                        .get(&request.shard_id)
                        .map(|info| (info.start_routing_bucket, info.end_routing_bucket))
                        .unwrap_or((0, u32::MAX));
                    let needed = relocation_dump_selection::relocation_dump_buckets(
                        &manifests, &stale_block_slab_set, start..=end,
                    );
                    relocation_dump_selection::note_relocation_set(
                        request.shard_id,
                        relocation_dump_selection::newest_manifest_id(&manifests),
                        needed.len(),
                    );
                    needed
                }
                Err(_) => BTreeSet::new(),
            }
        };
        let dump_refreshes_a_vacated_slab = relocation_dump_selection::add_relocation_buckets(
            &mut selected_dump_buckets,
            &relocation_buckets,
            request.max_dump_buckets_per_round,
            &BTreeSet::new(),
        );
        let mut reasons = Vec::new();
        // A distinct reason, not "dirty_slot_dump": an operator reading the plan needs to see that
        // this dump is the collector's precondition rather than a write being checkpointed. It is
        // also how the dump writer knows to write a WHOLE image: a delta settles no relocation.
        if dump_refreshes_a_vacated_slab {
            reasons.push("slot_dump_refresh_after_relocation".to_string());
        }
        if selected_dump_buckets.iter().any(|bucket| !relocation_buckets.contains(bucket)) {
            reasons.push("dirty_slot_dump".to_string());
        } else if !dump_refreshes_a_vacated_slab && dump_delayed && !dirty_buckets.is_empty() {
            reasons.push("dirty_slot_dump_delayed".to_string());
        }
        if !stale_block_slab_ids.is_empty() {
            reasons.push("stale_block_segment_gc".to_string());
        }
        if !reclaim_candidates.is_empty() {
            reasons.push("ranked_reclaim_candidates".to_string());
        }
        if request.purge_delayed_destroy && !delayed_destroy_reports.is_empty() {
            reasons.push("delayed_destroy_purge".to_string());
        }
        // THE DEPENDENCY PLAN IS BUILT FOR A REPORT, SO ONLY A REPORT PAYS FOR IT.
        //
        // Its one product here is the `block_gc_dependency_blocked` reason, and nothing reads that
        // reason: the collector builds its own dependency plan when it runs. A round that asked for
        // no detailed report (the maintenance loop's) still built it whenever one stale slab stood
        // waiting, which on a settled shard is every round, and it walks the shard's live blocks
        // for their slab ids: 1.4 ms at 100,000 keys inside a 3.8 ms plan.
        if detailed_report && !reclaim_candidates.is_empty() {
            let block_gc_dependency_plan = self.storage_block_gc_dependency_plan(
                request.shard_id,
                reclaim_candidates
                    .iter()
                    .map(|candidate| candidate.block_slab_id),
                request.block_gc_shared_store_cursors.clone(),
                request.block_gc_raft_snapshot_refs.clone(),
                request.block_gc_checkpoint_floor_slab_id,
                request.block_gc_raft_install_floor_slab_id,
                request.block_gc_delayed_destroy_grace_ms,
            );
            if !block_gc_dependency_plan.candidate_block_slab_ids.is_empty()
                && !block_gc_dependency_plan.safe_to_reclaim
            {
                reasons.push("block_gc_dependency_blocked".to_string());
            }
        }
        // Full public/cycle plans retain these reasons. The private Index
        // selection query consumes only selected_dump_buckets: do not walk all
        // historical manifests or install markers merely to discard the report.
        // Actual prefix adoption still checks install markers independently.
        if cleanup_reporting {
            #[cfg(test)]
            LIFECYCLE_CLEANUP_REPORT_READS.with(|count| count.set(count.get() + 1));
            let manifest_prune_plan = self.bucket_dump_manifest_prune_plan_with_retention_refs(
                request.shard_id,
                request.follower_replay_cursors.clone(),
                request.block_gc_raft_snapshot_refs.clone(),
            );
            if !manifest_prune_plan.prunable_manifest_ids.is_empty()
                || !manifest_prune_plan.prunable_marker_manifest_ids.is_empty()
            {
                reasons.push("slot_dump_manifest_prune".to_string());
            }
            #[cfg(test)]
            LIFECYCLE_CLEANUP_REPORT_READS.with(|count| count.set(count.get() + 1));
            if !self
                .interrupted_bucket_dump_installs(request.shard_id)
                .is_empty()
            {
                reasons.push("slot_dump_install_roll_forward_check".to_string());
            }
        }
        let selected_unclaimed_dump_buckets = selected_dump_buckets
            .iter()
            .filter(|bucket| dirty_claims.get(bucket).is_some_and(|&(wal, _)| wal == 0))
            .count();
        (StorageLifecyclePlan {
            full_dump_forced_by_item_amplification,
            shard_id: request.shard_id,
            dirty_buckets,
            dirty_bucket_count,
            selected_unclaimed_dump_buckets,
            selected_dump_buckets,
            undumped_wal_records,
            undumped_wal_objects,
            dump_delayed,
            bucket_summaries,
            live_block_slab_ids,
            stale_block_slab_ids,
            reclaim_candidates,
            delayed_destroy_block_slab_ids: delayed_destroy_reports
                .iter()
                .map(|report| report.block_slab_id)
                .collect(),
            reclaimable_physical_bytes: delayed_destroy_reports
                .iter()
                .map(|report| report.physical_bytes)
                .sum(),
            reasons,
        }, undumped_wal_bytes)
    }

    pub fn storage_block_gc_dependency_plan(
        &self,
        shard_id: ShardId,
        candidate_block_slab_ids: impl IntoIterator<Item = u64>,
        shared_store_cursors: impl IntoIterator<Item = StorageBlockGcReplayCursor>,
        raft_snapshot_refs: impl IntoIterator<Item = BucketDumpRaftSnapshotRef>,
        checkpoint_snapshot_floor: Option<u64>,
        raft_snapshot_install_floor: Option<u64>,
        delayed_destroy_grace_ms: u64,
    ) -> StorageBlockGcDependencyPlan {
        let mut candidate_block_slab_ids = candidate_block_slab_ids
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        candidate_block_slab_ids.sort_unstable();
        let candidate_set = candidate_block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        let live_block_slab_ids = self.live_block_slab_ids(shard_id);
        let live_set = live_block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        // No dump manifest holds a slab: a load installs none, so nothing reads the slabs one names.
        let manifest_block_slab_ids: Vec<u64> = Vec::new();
        // Registered readers are merged here, in the one place every caller's plan is built, so
        // the cycle, the loop's collection and the purge all honour them without each being told.
        let mut shared_store_cursors = shared_store_cursors.into_iter().collect::<Vec<_>>();
        shared_store_cursors.extend(self.registered_replay_cursors(shard_id));
        let raft_snapshot_refs = raft_snapshot_refs.into_iter().collect::<Vec<_>>();
        let delayed_destroy_reports = self
            .block_store
            .delayed_destroy_slab_reports()
            .unwrap_or_default();
        let delayed_destroy_modified = delayed_destroy_reports
            .iter()
            .map(|report| (report.block_slab_id, report.modified_unix_ms))
            .collect::<BTreeMap<_, _>>();
        let now = now_ms();
        let mut dependency_blocks = Vec::new();
        for block_slab_id in &candidate_block_slab_ids {
            if live_set.contains(block_slab_id) {
                dependency_blocks.push(StorageBlockGcDependencyBlock {
                    block_slab_id: *block_slab_id,
                    dependency: "live_block_ref".to_string(),
                    owner_id: format!("shard:{shard_id}"),
                    reason: "indexed live block references still point at this block segment"
                        .to_string(),
                    ..StorageBlockGcDependencyBlock::default()
                });
            }
            for cursor in shared_store_cursors
                .iter()
                .filter(|cursor| cursor.shard_id == shard_id)
            {
                if *block_slab_id >= cursor.retain_from_block_slab_id {
                    dependency_blocks.push(StorageBlockGcDependencyBlock {
                        block_slab_id: *block_slab_id,
                        dependency: "shared_store_replay_cursor".to_string(),
                        owner_id: cursor.cursor_id.clone(),
                        retain_from_block_slab_id: Some(cursor.retain_from_block_slab_id),
                        reason: if cursor.reason.is_empty() {
                            "shared-store replay cursor has not advanced past this block segment"
                                .to_string()
                        } else {
                            cursor.reason.clone()
                        },
                        ..StorageBlockGcDependencyBlock::default()
                    });
                }
            }
            for snapshot in raft_snapshot_refs
                .iter()
                .filter(|snapshot| snapshot.shard_id == shard_id)
            {
                if *block_slab_id >= snapshot.index_log_sequence {
                    dependency_blocks.push(StorageBlockGcDependencyBlock {
                        block_slab_id: *block_slab_id,
                        dependency: "raft_snapshot_ref".to_string(),
                        owner_id: snapshot.snapshot_id.clone(),
                        retain_from_block_slab_id: Some(snapshot.index_log_sequence),
                        reason: "Raft snapshot reference has not released this block segment floor"
                            .to_string(),
                        ..StorageBlockGcDependencyBlock::default()
                    });
                }
            }
            if checkpoint_snapshot_floor
                .map(|floor| *block_slab_id >= floor)
                .unwrap_or(false)
            {
                dependency_blocks.push(StorageBlockGcDependencyBlock {
                    block_slab_id: *block_slab_id,
                    dependency: "checkpoint_snapshot_floor".to_string(),
                    owner_id: format!("checkpoint:{shard_id}"),
                    retain_from_block_slab_id: checkpoint_snapshot_floor,
                    reason: "checkpoint/snapshot floor still retains this block segment".to_string(),
                    ..StorageBlockGcDependencyBlock::default()
                });
            }
            if raft_snapshot_install_floor
                .map(|floor| *block_slab_id >= floor)
                .unwrap_or(false)
            {
                dependency_blocks.push(StorageBlockGcDependencyBlock {
                    block_slab_id: *block_slab_id,
                    dependency: "raft_snapshot_install_floor".to_string(),
                    owner_id: format!("raft-install:{shard_id}"),
                    retain_from_block_slab_id: raft_snapshot_install_floor,
                    reason: "Raft snapshot install floor still retains this block segment"
                        .to_string(),
                    ..StorageBlockGcDependencyBlock::default()
                });
            }
            if delayed_destroy_grace_ms > 0 {
                if let Some(modified_unix_ms) = delayed_destroy_modified
                    .get(block_slab_id)
                    .and_then(|modified| *modified)
                {
                    let retain_until = modified_unix_ms.saturating_add(delayed_destroy_grace_ms);
                    if now < retain_until {
                        dependency_blocks.push(StorageBlockGcDependencyBlock {
                            block_slab_id: *block_slab_id,
                            dependency: "delayed_destroy_grace_period".to_string(),
                            owner_id: format!("delayed-destroy:{block_slab_id}"),
                            retain_until_unix_ms: Some(retain_until),
                            reason:
                                "delayed-destroy grace period has not elapsed for this block segment"
                                    .to_string(),
                            ..StorageBlockGcDependencyBlock::default()
                        });
                    }
                }
            }
        }
        let blocked_block_slab_ids = dependency_blocks
            .iter()
            .map(|block| block.block_slab_id)
            .collect::<BTreeSet<_>>();
        let dependency_count = |dependency: &str| {
            dependency_blocks
                .iter()
                .filter(|block| block.dependency == dependency)
                .count()
        };
        let live_ref_block_count = dependency_count("live_block_ref");
        let bucket_dump_manifest_block_count = dependency_count("slot_dump_manifest");
        let shared_store_cursor_block_count = dependency_count("shared_store_replay_cursor");
        let raft_snapshot_ref_block_count = dependency_count("raft_snapshot_ref");
        let checkpoint_snapshot_floor_block_count = dependency_count("checkpoint_snapshot_floor");
        let raft_snapshot_install_floor_block_count =
            dependency_count("raft_snapshot_install_floor");
        let delayed_destroy_grace_block_count = dependency_count("delayed_destroy_grace_period");
        let reclaimable_block_slab_ids = candidate_block_slab_ids
            .iter()
            .copied()
            .filter(|id| !blocked_block_slab_ids.contains(id))
            .collect::<Vec<_>>();
        let blocked_block_slab_ids = blocked_block_slab_ids.into_iter().collect::<Vec<_>>();
        let mut blocker_reasons = dependency_blocks
            .iter()
            .map(|block| block.dependency.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if candidate_set.is_empty() {
            blocker_reasons.clear();
        }
        StorageBlockGcDependencyPlan {
            shard_id,
            safe_to_reclaim: !candidate_set.is_empty() && dependency_blocks.is_empty(),
            candidate_block_slab_ids,
            reclaimable_block_slab_ids,
            blocked_block_slab_ids,
            live_block_slab_ids,
            manifest_block_slab_ids,
            shared_store_cursor_count: shared_store_cursors
                .iter()
                .filter(|cursor| cursor.shard_id == shard_id)
                .count(),
            checkpoint_snapshot_floor,
            raft_snapshot_install_floor,
            delayed_destroy_grace_ms,
            live_ref_block_count,
            bucket_dump_manifest_block_count,
            shared_store_cursor_block_count,
            raft_snapshot_ref_block_count,
            checkpoint_snapshot_floor_block_count,
            raft_snapshot_install_floor_block_count,
            delayed_destroy_grace_block_count,
            dependency_blocks,
            blocker_reasons,
        }
    }

    /// Clear the dirty state of buckets just captured by `manifest` (a dumped
    /// bucket has its dirty flag cleared), so the storage cycle does not
    /// re-select and re-dump them every round. A bucket re-dirtied since the manifest
    /// snapshot (its current derived generation no longer equals the captured one) is
    /// left dirty, so reclaim never advances past an undumped write. The bucket's
    /// generation is held at the captured (derived) value and its live blocks are
    /// untouched, so bucket_dump_summary_matches_current_generation keeps matching and
    /// WAL/index reclaim gating is unchanged.
    pub(super) fn clear_dumped_bucket_dirty_state(
        &self,
        shard_id: ShardId,
        manifest: &BucketDumpManifest,
    ) {
        self.shards.with_state_mut_capped(shard_id, "dump_clear_dirty", |shard, _visited| {
            let Some(shard) = shard else {
                return;
            };
            self.clear_dumped_bucket_dirty_state_for_owner(shard, manifest);
        });
    }

    pub(super) fn clear_dumped_bucket_dirty_state_for_owner(
        &self,
        shard: &mut ShardState,
        manifest: &BucketDumpManifest,
    ) {
        self.clear_dumped_bucket_dirty_state_for_owner_except(shard, manifest, &BTreeSet::new());
    }

    pub(super) fn clear_dumped_bucket_dirty_state_for_owner_except(
        &self,
        shard: &mut ShardState,
        manifest: &BucketDumpManifest,
        preserved_empty_owners: &BTreeSet<u32>,
    ) {
            let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
            // Per-bucket derived generation the manifest captured (base + dirty count) --
            // exactly what the reclaim fingerprint compares.
            let captured: std::collections::HashMap<u32, u64> = manifest
                .bucket_summaries
                .iter()
                .map(|summary| (summary.routing_bucket, summary.dirty_generation))
                .collect();
            // Current derived generation BEFORE mutation: detects writes that landed after
            // the dump snapshot (those buckets must stay dirty for the next dump).
            //
            // DO NOT HOIST THIS INTO A SHARED SNAPSHOT. `who_walks_the_shard` shows
            // `bucket_storage_summaries` entered THREE times in one `apply_storage_lifecycle` -- here,
            // in `storage_lifecycle_plan`, and in `create_bucket_dump_manifest` -- and three identical
            // whole-shard walks in one operation look exactly like something to share. Two of them
            // can be. This one cannot, and the reason is the line above rather than anything about
            // locking.
            //
            // This walk exists to be FRESH. It is compared against the generation the manifest
            // CAPTURED, and a bucket whose generation has moved since is skipped so it stays dirty for
            // the next dump. Feed it a snapshot taken when the plan ran and both sides become equal by
            // construction: a bucket written to between the dump and this clear compares equal, is
            // cleared, stops being dirty, is never dumped, and reclaim is then free to advance past the
            // records it still needed. That is silent data loss, discovered on a later restart.
            //
            // The test that would catch it is not obvious either: any fixture that does not write
            // CONCURRENTLY with a dump will pass a hoisted version happily.
            //
            // STILL READ NOW, AND NO LONGER BY WALKING THE SHARD. The loop below consults this only for
            // the buckets the manifest names, so only those are asked: a dirty node answers from its own
            // generation and its dirty-object count, and anything else takes the walk -- see
            // `dirty_generations_of`. Freshness is unchanged: it is read under this same write lock,
            // after the dump, which is the property the paragraph above is about.
            let current: std::collections::HashMap<u32, u64> = crate::engine::storage_reporting::dirty_generations_of(
                shard,
                &manifest.bucket_ids,
                start_routing_bucket,
                end_routing_bucket,
            );
            // Buckets this dump actually clears. Collected first so the dirty set is walked ONCE.
            //
            // The retain used to sit inside this loop, so every qualifying bucket walked every dirty
            // object and re-hashed its key to recompute a routing bucket -- a bucket the caller
            // already knew, and one that `mark_object_dirty` had computed on the line above the
            // insert and thrown away. The work was |dirty objects| x |buckets|, to remove at most
            // |dirty objects| entries: measured at 4 040 000 closure calls to clear 4 000 objects
            // across 1 010 buckets, a 1010x amplification.
            //
            // Nothing in the per-bucket body depends on the dirty set having been cleared, and
            // `current` was captured before any mutation, so hoisting the walk out is the same answer
            // in one pass.
            let mut cleared_buckets: Vec<u32> = Vec::new();
            for bucket_id in manifest.bucket_ids.iter().copied() {
                if preserved_empty_owners.contains(&bucket_id) {
                    continue;
                }
                let Some(&captured_generation) = captured.get(&bucket_id) else {
                    continue;
                };
                if current.get(&bucket_id).copied().unwrap_or_default() != captured_generation {
                    continue;
                }
                cleared_buckets.push(bucket_id);
                if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&bucket_id) {
                    // Hold the generation at the captured (derived) value so the reclaim
                    // fingerprint still matches once the dirty objects are cleared.
                    bucket.dirty_generation = bucket.dirty_generation.max(captured_generation);
                    // THE DUMPED-LOG SEQUENCE IS NOT RECORDED HERE ANY MORE, and the comment that was
                    // here said why it did not need to be: "informational; not part of the
                    // fingerprint". A per-bucket `last_dump_sequence` was written from
                    // `manifest.wal_sequence` at this one site, preserved across rebuild, and read
                    // into two reports -- never into a branch, a sort key or a comparison. The
                    // manifest that named this bucket is the thing that knows the figure, and the
                    // report reads it from there (`merge_last_dump_sequence`) exactly as
                    // `BucketStorageSummary` always did.
                    bucket.set_dirty(false);
                    // The dump captured everything this bucket had, so it holds no claim over the
                    // log until it is written to again.
                    bucket.first_dirty_wal_sequence = 0;
                    bucket.first_dirty_index_log_sequence = 0;
                    for block in bucket.block_index.blocks_mut_unaccounted() {
                        block.set_dirty(false);
                    }
                }
            }
            if !cleared_buckets.is_empty() {
                storage_bucket_internals::clear_retained_inline_page_dirty_state(shard, &cleared_buckets);
                // STRAIGHT TO THE CLEARED BUCKETS' KEYS.
                //
                // The retain this replaces walked the WHOLE dirty set and re-hashed every key to
                // recompute a routing bucket, whether or not that key belonged to a bucket this dump
                // cleared. A round that dumps a slice of the shard -- which is what
                // `max_dump_buckets_per_round` asks for -- paid for the whole set to drop a slice of
                // it. The dirty index is keyed by bucket, so the keys to drop are addressable and
                // the rest are not touched.
                //
                // The counter still measures what the drain LOOKS AT, which is now exactly what it
                // removes: it visits the cleared buckets' key sets and nothing else.
                let dropped = shard.dirty_objects.drain_buckets(&cleared_buckets);
                DIRTY_DRAIN_VISITS.fetch_add(dropped as u64, std::sync::atomic::Ordering::Relaxed);
                #[cfg(test)]
                DIRTY_DRAIN_VISITS_ON_THIS_THREAD.with(|count| count.set(count.get() + dropped as u64));
            }
            // THE DUMP RECORDS WHERE IT LEFT THE LOGS, once, here -- after the clear, under the
            // same write hold -- and the index collection reads it instead of recomputing it from
            // every dirty bucket's claim on every round. See `ShardState::dumped_log_frontier` for
            // why a value recorded now stays safe until the next dump.
            //
            // THE INDEX SIDE STOPS AT THE CAPTURE. What a load starts from is the image this dump
            // captured, and an index-log record appended after the capture -- a relocation a
            // compaction wrote between the capture and this clear -- is not in it. With no bucket
            // left dirty the claims put no bound on the index side, which would then be the log's
            // tail NOW, and the collection could drop that relocation. The manifest's
            // `index_log_sequence` is read before the capture, so every record at or below it is in
            // the image.
            #[cfg(test)]
            let capture_index_cap = if UNCAPPED_INDEX_FRONTIER.with(std::cell::Cell::get) {
                u64::MAX
            } else {
                manifest.index_log_sequence
            };
            #[cfg(not(test))]
            let capture_index_cap = manifest.index_log_sequence;
            shard.dumped_log_frontier = self.dumped_log_frontier_of(shard).map(|mut frontier| {
                frontier.index_log_sequence = frontier.index_log_sequence.min(capture_index_cap);
                frontier
            });
    }

    /// The frontier a dump records: the dirty buckets' first-dirty claims, exactly as
    /// [`Self::storage_wal_reclaim_plan_from_claims`] reads them, with "no dirty bucket" resolved to
    /// the logs' last sequences NOW rather than at the reader.
    ///
    /// RESOLVED HERE, NOT LATER. "No bucket is dirty" is true at this moment only; a reader that
    /// took the logs' last sequence at its own time would include records written since, by buckets
    /// that are dirty now. `None` wherever the claims cannot answer -- an unknown claim, no bucket
    /// nodes, a state with no shard id -- which leaves the collection on the claims and the walk.
    fn dumped_log_frontier_of(&self, shard: &ShardState) -> Option<DumpedLogFrontier> {
        let shard_id = shard.shard_id()?;
        let bucket_nodes = shard.bucket_index.bucket_map.len();
        if bucket_nodes == 0 {
            return None;
        }
        let claims = crate::engine::storage_reporting::dirty_bucket_claims(shard);
        let mut wal_sequence = u64::MAX;
        let mut index_log_sequence = u64::MAX;
        for &(wal_claim, index_log_claim) in claims.values() {
            if wal_claim <= 1 || (index_log_claim == 0 && index_claim_zero_is_unknown()) {
                return None;
            }
            wal_sequence = wal_sequence.min(wal_claim - 1);
            // AN INDEX CLAIM OF 0 IS NOT AN UNKNOWN CLAIM. It is stamped by the first index-log record a
            // write appends for the bucket since its last dump, so 0 means none was: a value-once write
            // appends none. Such a bucket holds the WAL from its WAL claim and nothing in the index log
            // on its own account; the index side then rests on the other claims or the tail, which the
            // caller caps at the dump's capture (the relocation and meta records no claim names).
            if index_log_claim > 0 {
                index_log_sequence = index_log_sequence.min(index_log_claim - 1);
            }
        }
        if wal_sequence == u64::MAX {
            wal_sequence = self.write_ahead_log_store().stats_without_rescan(shard_id).last_sequence;
        }
        if index_log_sequence == u64::MAX {
            index_log_sequence = self.index_log_store.stats_without_rescan(shard_id).last_sequence;
        }
        Some(DumpedLogFrontier {
            wal_sequence,
            index_log_sequence,
            dirty_buckets: claims.len(),
            bucket_nodes,
        })
    }

    /// THE RECLAIM PLAN FROM THE FRONTIER THE LAST DUMP RECORDED: no claim is read and no block is
    /// listed. `None` when no dump has recorded one since the shard was loaded, and the caller takes
    /// [`Self::storage_wal_reclaim_plan_from_claims`].
    ///
    /// Only the frontiers come from the recording. The reader cursors, the recovery anchor and the
    /// safety verdict are applied now by `finish_wal_reclaim_plan`, as for the other two plans.
    pub(crate) fn storage_wal_reclaim_plan_from_dumped_frontier(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    ) -> Option<StorageWalReclaimPlan> {
        self.storage_wal_reclaim_plan_from_dumped_frontier_with_index_tail(
            shard_id, follower_replay_cursors, raft_snapshot_refs,
            || self.index_log_store.stats_without_rescan(shard_id).last_sequence,
        )
    }

    fn storage_wal_reclaim_plan_from_dumped_frontier_with_index_tail(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
        current_index_sequence: impl FnOnce() -> u64,
    ) -> Option<StorageWalReclaimPlan> {
        let recorded = self
            .shards
            .with_state(shard_id, |shard| shard.and_then(|shard| shard.dumped_log_frontier))?;
        #[cfg(test)]
        DUMPED_FRONTIER_READS.with(|reads| reads.set(reads.get() + 1));
        let current_wal_sequence = self
            .write_ahead_log_store()
            .stats_without_rescan(shard_id)
            .last_sequence;
        let current_index_log_sequence = current_index_sequence();
        let manifests =
            list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id).unwrap_or_default();
        Some(self.finish_wal_reclaim_plan(
            shard_id,
            current_wal_sequence,
            current_index_log_sequence,
            recorded.wal_sequence,
            recorded.index_log_sequence,
            &manifests,
            follower_replay_cursors,
            raft_snapshot_refs,
            Vec::new(),
            Vec::new(),
            recorded.dirty_buckets,
            recorded.bucket_nodes.saturating_sub(recorded.dirty_buckets),
            recorded.dirty_buckets,
            BTreeSet::new(),
        ))
    }

    pub fn apply_storage_lifecycle(
        &self,
        request: StorageLifecycleRequest,
    ) -> StorageLifecycleReport {
        self.apply_storage_lifecycle_with_report_details(request, true)
    }

    // Internal maintenance consumes execution facts, not the diagnostic ownership/sample views.
    pub(crate) fn apply_storage_lifecycle_with_report_details(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
    ) -> StorageLifecycleReport {
        let plan_started = std::time::Instant::now();
        let plan = self.storage_lifecycle_plan_with_report_details(request.clone(), detailed_report);
        let plan_us = plan_started.elapsed().as_micros() as u64;
        let capture_started = std::time::Instant::now();
        let dump_manifest = if plan.selected_dump_buckets.is_empty() {
            None
        } else {
            match self
                .create_bucket_dump_manifest_and_clear(request.shard_id, plan.selected_dump_buckets.clone(), true)
            {
                Ok(manifest) => Some(manifest),
                // A DUMP THAT FAILED IN ITS IO ENDS THE PROCESS. `slot_dump_failed` is the code every
                // IO step of a dump returns -- the block and log durability barriers, the image and
                // record writes, the image read-back -- and a store that cannot make a dump durable
                // is not one to keep acknowledging writes on. So the failure is logged with its
                // whole context and the process aborts at this point, as a failed slot dump does.
                // A dump that REFUSED (any other code: a capture that is not yet coverable, a
                // concurrent change) is not a failure, and the next round retries it below.
                Err(status) if status.code == "slot_dump_failed" => {
                    let context = format!(
                        "storage dump failed in its IO; aborting: shard {} buckets {:?} code {} error {}",
                        request.shard_id, plan.selected_dump_buckets, status.code, status.message,
                    );
                    tracing::error!(
                        shard_id = request.shard_id,
                        buckets = ?plan.selected_dump_buckets,
                        code = %status.code,
                        error = %status.message,
                        "storage dump failed in its IO; aborting",
                    );
                    eprintln!("{context}");
                    std::process::abort();
                }
                Err(status) => {
                    // A refusal: the buckets stay dirty and the next round retries. Counted and
                    // said, so it is not silent.
                    self.dump_failures
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::warn!(
                        shard_id = request.shard_id,
                        error = %status.message,
                        "storage dump failed; buckets stay dirty and the next round retries",
                    );
                    None
                }
            }
        };
        let capture_us = capture_started.elapsed().as_micros() as u64;
        let after_started = std::time::Instant::now();
        // A LIFECYCLE STEP DROPS NO RESIDENT VALUE. Resident values leave the engine cache when the
        // dump writes their blocks, never by a whole-shard drop.
        let (cache_entries_removed, cache_disk_bytes_removed) = (0usize, 0u64);
        let cache_warmup = if request.warm_cache {
            self.storage_cache_warmup_report(request.shard_id, plan.selected_dump_buckets.clone())
        } else {
            StorageCacheWarmupReport {
                shard_id: request.shard_id,
                selected_buckets: plan.selected_dump_buckets.clone(),
                ..StorageCacheWarmupReport::default()
            }
        };
        let cache_warmup_block_refs = cache_warmup.warmed_block_refs;
        let purge_report = self.purge_storage_delayed_destroy(&request);
        let manifest_prune_plan = self.bucket_dump_manifest_prune_plan_with_follower_cursors(
            request.shard_id,
            request.follower_replay_cursors.clone(),
        );
        // Roll forward interrupted installs BEFORE pruning: prune removes obsolete
        // install markers, which would otherwise drop an interrupted install before it
        // can be recovered (leaving install_roll_forward_reports empty even though an
        // interrupted install was present).
        let install_roll_forward_reports = if request.roll_forward_bucket_dump_installs {
            self.roll_forward_bucket_dump_installs(request.shard_id)
        } else {
            self.bucket_dump_install_roll_forward_reports(request.shard_id)
        };
        let manifest_prune_report = request.prune_bucket_dump_manifests.then(|| {
            self.apply_bucket_dump_manifest_prune_with_retention_refs(
                request.shard_id,
                request.follower_replay_cursors.clone(),
                request.block_gc_raft_snapshot_refs.clone(),
            )
        });
        // ONE listing of the live blocks for the object lifecycle and the four report samples below,
        // taken only for a detailed report. They were two listings under two reads of the shard,
        // taken a few statements apart.
        let build_report = |shard: Option<&ShardState>| {
            let listing = shard.map(|shard| (shard, collect_live_block_entries(shard)));
            let object_lifecycle = match &listing {
                Some((shard, entries)) => {
                    self.storage_object_lifecycle_snapshot_from_entries(request.shard_id, shard, entries)
                }
                None => StorageObjectLifecycleReport::default(),
            };
            let mut report = StorageLifecycleReport {
                shard_id: request.shard_id,
                public_storage_contract: Default::default(),
                public_storage_feature_shapes: Default::default(),
                effective_storage_tuning: effective_storage_tuning_from_env(),
                storage_lifecycle_metrics: default_storage_lifecycle_metrics(),
                storage_write_contract: default_storage_write_contract_empty(),
                storage_read_contract: default_storage_read_contract_empty(),
                storage_cold_scan_contract: default_storage_cold_scan_contract_empty(),
                storage_manager_contract: default_storage_manager_contract_empty(),
                storage_index_contract: default_storage_index_contract_empty(),
                storage_cache_contract: default_storage_cache_contract_empty(),
                storage_reclaim_contract: default_storage_reclaim_contract_empty(),
                storage_safety_snapshot: Default::default(),
                storage_watermark_snapshot: Default::default(),
                storage_gc_snapshot: Default::default(),
                storage_index_snapshot: Default::default(),
                storage_topology_snapshot: Default::default(),
                storage_write_sequence: default_storage_write_sequence(),
                storage_read_sequence: default_storage_read_sequence(),
                storage_cold_scan_sequence: default_storage_cold_scan_sequence(),
                storage_lifecycle_phases: default_storage_lifecycle_phases(),
                storage_cache_layers: default_storage_cache_layers(),
                storage_cache_semantics: default_storage_cache_semantics(),
                storage_reclaim_semantics: default_storage_reclaim_semantics(),
                storage_reclaim_scope: Default::default(),
                plan,
                dump_manifest,
                cache_entries_removed,
                cache_disk_bytes_removed,
                cache_warmup_block_refs,
                cache_warmup,
                delayed_destroy_purged_slabs: purge_report.purged_block_slab_ids,
                delayed_destroy_purged_bytes: purge_report.purged_physical_bytes,
                delayed_destroy_restored_slabs: purge_report.restored_block_slab_ids,
                delayed_destroy_restored_bytes: purge_report.restored_physical_bytes,
                manifest_prune_plan,
                manifest_prune_report,
                install_roll_forward_reports,
                object_lifecycle,
            };
            report.refresh_public_lifecycle_metrics();
            if !detailed_report {
                return report;
            }
            if let Some((shard, sampling_entries)) = &listing {
                // ONE walk for all four sampling snapshots.
                //
                // Each of these built its own `collect_live_block_entries` -- a fresh Vec of every live
                // block in the shard -- and then sorted all of it to take EIGHT samples. Four walks and
                // four full sorts, for about thirty-two sample rows. `who_walks_the_shard` measured
                // them at 1.0x the shard apiece, 4.0x of `apply_storage_lifecycle`'s 10.0x.
                //
                // Safe here in the way #1586 was and the dirty-state walk in #1607 was NOT: the read
                // lock above covers all four, `&ShardState` is unchanged throughout, and these produce
                // report SAMPLES rather than a decision. A shared snapshot cannot change what the
                // system does; it only makes the four samples describe one moment instead of four.
                report.storage_index_snapshot = storage_index_snapshot_with_samples_from_entries(
                    request.shard_id,
                    sampling_entries,
                    report.storage_index_snapshot,
                );
                report.storage_watermark_snapshot =
                    storage_watermark_snapshot_with_samples_from_entries(
                        request.shard_id,
                        shard,
                        sampling_entries,
                        report.storage_watermark_snapshot,
                    );
                report.storage_gc_snapshot = storage_gc_snapshot_with_samples_from_entries(
                    request.shard_id,
                    shard,
                    sampling_entries,
                    report.storage_gc_snapshot,
                );
                report.storage_topology_snapshot = storage_topology_snapshot_with_samples_from_entries(
                    request.shard_id,
                    shard,
                    sampling_entries,
                    report.storage_topology_snapshot,
                );
            }
            report
        };
        let mut report = if detailed_report {
            self.shards.with_state(request.shard_id, build_report)
        } else {
            build_report(None)
        };
        // Where this step's time went, for a caller that charges it to its own stage: the plan, the
        // dump's capture and write, and everything after (warm-up, purge, prune plan, the report).
        let after_us = after_started.elapsed().as_micros() as u64;
        report.storage_lifecycle_metrics.insert("timing_plan_us".to_string(), plan_us);
        report.storage_lifecycle_metrics.insert("timing_dump_us".to_string(), capture_us);
        for (phase, us) in super::bucket_dump_manifest_methods::take_last_dump_phases() {
            *report.storage_lifecycle_metrics.entry(format!("timing_dump_phase_{phase}_us")).or_default() += us;
        }
        report.storage_lifecycle_metrics.insert("timing_after_dump_us".to_string(), after_us);
        report
    }

    pub(crate) fn purge_storage_delayed_destroy(
        &self,
        request: &StorageLifecycleRequest,
    ) -> crate::block_store::BlockStorePurgeDelayedDestroyReport {
        self.try_purge_storage_delayed_destroy(request).unwrap_or_else(|error| {
            tracing::warn!(shard_id = request.shard_id, ?error, "purge deferred");
            Default::default()
        })
    }

    pub(crate) fn try_purge_storage_delayed_destroy(
        &self,
        request: &StorageLifecycleRequest,
    ) -> Result<crate::block_store::BlockStorePurgeDelayedDestroyReport, Status> {
        if !request.purge_delayed_destroy {
            return Ok(Default::default());
        }
        // Nothing can be purged or restored without a quarantine entry. A concurrent
        // quarantine is left for the next round, never deleted without the checks below.
        match self.block_store.has_delayed_destroy_slabs() {
            Ok(false) => return Ok(crate::block_store::BlockStorePurgeDelayedDestroyReport {
                max_slabs_per_round: crate::block_store::DELAYED_DESTROY_MAX_SLABS_PER_ROUND,
                ..Default::default()
            }),
            Ok(true) => (),
            Err(error) => {
                return Err(Status::error("page_gc_quarantine_unavailable", error.to_string()));
            }
        }
        // THE INDEX IS COMMITTED BEFORE THE PURGE DESTROYS ANYTHING. A move's re-point can still be
        // queued, or written but not synced, when the slab it moved off is purged; lost with the
        // machine after the unlink, the reloaded index would name a slab that is gone. Every loaded
        // shard, since the purge is store-wide. A failed commit destroys nothing this round.
        #[cfg(test)]
        let skip_commit = std::env::var_os("TS_PLANT_PURGE_SKIPS_INDEX_COMMIT").is_some();
        #[cfg(not(test))]
        let skip_commit = false;
        if !skip_commit {
            for shard in self.loaded_shard_ids() {
                self.index_log_store.commit_queued(shard).map_err(|error| {
                    Status::error("index_commit_before_purge_failed", error.to_string())
                })?;
            }
        }
        let min_age_ms = crate::block_store::effective_delayed_destroy_age_ms(
            request.block_gc_delayed_destroy_grace_ms,
        );
        // A young quarantine can use the tally only with an explicitly non-destructive round:
        // its grace may expire while manifests and retention owners are being checked.
        let approximate_live_set = if self
            .block_store
            .quarantine_is_too_young_to_purge(min_age_ms)
        {
            self.live_block_slab_ids_all_shards_from_tally()
        } else {
            None
        };
        let restore_only = approximate_live_set.is_some();
        // A quarantine that can age out is checked by slab: the tally names which quarantined slabs
        // it calls dead, and only those are looked for in bucket slices. A referenced one stays
        // live, so the store-level check restores it instead of destroying it.
        let mut live_block_slab_ids = match approximate_live_set {
            Some(approximate) => approximate,
            None => {
                let quarantined = self.block_store.delayed_destroy_slab_ids().ok();
                let confirmed = quarantined.and_then(|quarantined| {
                    self.live_block_slab_ids_confirming_within(
                        ConfirmPurpose::Purge,
                        SLAB_CONFIRM_BUCKETS_PER_ROUND,
                        |tally| {
                            quarantined
                                .iter()
                                .copied()
                                .filter(|block_slab_id| !tally.contains(block_slab_id))
                                .collect()
                        },
                    )
                });
                match confirmed {
                    // A pass still in flight would name every quarantined candidate live, and a
                    // live name in the purge RESTORES a slab: that would undo the collector's
                    // quarantine every unfinished round. So the purge waits for the pass instead.
                    Some(confirmed) if confirmed.pending => {
                        return Ok(crate::block_store::BlockStorePurgeDelayedDestroyReport {
                            max_slabs_per_round: crate::block_store::DELAYED_DESTROY_MAX_SLABS_PER_ROUND,
                            ..Default::default()
                        });
                    }
                    Some(confirmed) => confirmed.live,
                    None => self.live_block_slab_ids_all_shards(),
                }
            }
        };
        let mut selected = request
            .purge_delayed_destroy_slab_ids
            .as_ref()
            .map(|ids| ids.iter().copied().collect::<BTreeSet<_>>());
        // Direct lifecycle calls must honor the same retention owners as scheduled cycles.
        let has_retention_owners = !request.block_gc_shared_store_cursors.is_empty()
            || self.has_registered_replay_readers(request.shard_id)
            || !request.block_gc_raft_snapshot_refs.is_empty()
            || request.block_gc_checkpoint_floor_slab_id.is_some()
            || request.block_gc_raft_install_floor_slab_id.is_some();
        // A round that was not narrowed to named slabs and had no retention owner widening its live
        // set has checked the whole quarantine against the live set below.
        let checks_whole_quarantine = !has_retention_owners && selected.is_none();
        if has_retention_owners {
            let candidates = match self.block_store.delayed_destroy_slab_ids() {
                Ok(ids) => ids,
                Err(error) => return Err(Status::error("page_gc_quarantine_unavailable", error.to_string())),
            };
            let dependencies = self.storage_block_gc_dependency_plan(
                request.shard_id,
                candidates,
                request.block_gc_shared_store_cursors.clone(),
                request.block_gc_raft_snapshot_refs.clone(),
                request.block_gc_checkpoint_floor_slab_id,
                request.block_gc_raft_install_floor_slab_id,
                0,
            );
            // A slab a retention owner names while it sits in quarantine is pulled back, not just
            // kept: quarantine renamed it out of the store, so it is unreadable for as long as it
            // stays. Adding the blocked slabs to the live set is what asks the store-level check to
            // restore them, at any age.
            live_block_slab_ids.extend(dependencies.blocked_block_slab_ids.iter().copied());
            // Live slabs are restored, never deleted, by the final store-level check.
            let allowed = dependencies.reclaimable_block_slab_ids.into_iter()
                .chain(live_block_slab_ids.iter().copied()).collect::<BTreeSet<_>>();
            selected = Some(match selected {
                Some(selected) => selected.intersection(&allowed).copied().collect(),
                None => allowed,
            });
        }
        let report = if restore_only {
            self.block_store.restore_delayed_destroy_slabs_selected(
                min_age_ms,
                live_block_slab_ids,
                selected,
            )
        } else {
            self.block_store.purge_delayed_destroy_slabs_selected(
                min_age_ms,
                live_block_slab_ids,
                selected,
            )
        }
        .map_err(|error| Status::error("page_gc_purge_failed", error.to_string()))?;
        // A round that stopped on its budget saw only part of the quarantine, and a slab it could not
        // restore is still named by the live set: neither has checked everything.
        if checks_whole_quarantine
            && !report.budget_exhausted
            && report.restore_blocked_block_slab_ids.is_empty()
        {
            self.block_store
                .note_quarantine_checked(report.quarantine_arrivals_seen);
        }
        Ok(report)
    }

    /// Whether a periodic purge of the quarantine, made with `grace_ms` and no retention owner, would
    /// do nothing: no slab can have aged out and every slab in it has been checked against the live
    /// set since it arrived. Answered from memory, for a caller that would otherwise build a plan to
    /// find out. The caller rules out retention owners; this knows only the store.
    pub(crate) fn quarantine_waits_for_age(&self, grace_ms: u64) -> bool {
        self.block_store
            .quarantine_waits_for_age(crate::block_store::effective_delayed_destroy_age_ms(grace_ms))
    }

    /// As [`Self::quarantine_waits_for_age`], for one shard's own slice of the quarantine: true when
    /// the store-wide answer is, or when the shard's last complete purge checked every slab of its
    /// slice and none can have aged out. A shard's purge names only its own slice, so it never
    /// advances the store-wide check; without this a shard read as busy whenever any slab of any
    /// shard sat in quarantine.
    pub(crate) fn owned_quarantine_waits_for_age(&self, shard_id: ShardId, grace_ms: u64) -> bool {
        // Planted: a shard never answers from its own record
        // (`an_idle_shard_with_nothing_of_its_own_set_aside_builds_no_round` must fail).
        #[cfg(test)]
        if std::env::var_os("TS_PLANT_OWNED_QUARANTINE_NEVER_WAITS").is_some() {
            return self.quarantine_waits_for_age(grace_ms);
        }
        let min_age_ms = crate::block_store::effective_delayed_destroy_age_ms(grace_ms);
        self.block_store.quarantine_waits_for_age(min_age_ms)
            || self.block_store.owned_quarantine_waits_for_age(shard_id, min_age_ms)
    }

    /// Undumped log bytes, measured from the OLDEST UNDUMPED WRITE rather than from the last dump.
    ///
    /// The WAL's own counter is zeroed by any dump manifest, including one capped at a few hundred
    /// buckets while thousands stay dirty. Gated on that figure, a capped dump re-armed the byte
    /// threshold in full and the rest of the dirty set waited another whole threshold of log. Here
    /// the figure is the log above the lowest first-dirty claim any bucket still holds, which a
    /// capped dump moves only as far as it actually dumped. A dirty bucket with no claim, or a
    /// claim older than the byte marks reach, falls back to the counter, which is the larger
    /// answer on a fresh process and so errs toward dumping.
    pub fn undumped_wal_bytes_above_oldest_dirty(&self, shard_id: ShardId) -> u64 {
        let claims = self.shards.with_state(shard_id, |shard| {
            shard
            .map(crate::engine::storage_reporting::dirty_bucket_claims)
            .unwrap_or_default()
        });
        self.undumped_wal_bytes_from_claims(shard_id, &claims)
    }

    /// [`Self::undumped_wal_bytes_above_oldest_dirty`] for a caller that already holds the claims.
    pub(super) fn undumped_wal_bytes_from_claims(
        &self,
        shard_id: ShardId,
        claims: &BTreeMap<u32, (u64, u64)>,
    ) -> u64 {
        let counter = self.wal_store.undumped_len_since_dump(shard_id);
        if claims.is_empty() {
            return counter;
        }
        // A claim of 0 is "no claim recorded": that bucket cannot be placed in the log, so the
        // figure from the buckets that CAN be placed is a lower bound. The counter is a lower bound
        // too (a capped dump zeroes it), so the larger of the two is the tighter one and is never
        // below what the counter alone said.
        let placed_oldest = claims
            .values()
            .map(|(wal_claim, _)| *wal_claim)
            .filter(|wal_claim| *wal_claim > 0)
            .min();
        // FROM the oldest claim, that record included: a claim names the first undumped record,
        // not the last dumped one. See `appended_len_from_sequence`.
        let from_claims = placed_oldest.and_then(|oldest| {
            #[cfg(test)]
            if planted_exclusive_claim_count() {
                return self.wal_store.appended_len_since_sequence(shard_id, oldest);
            }
            self.wal_store.appended_len_from_sequence(shard_id, oldest)
        });
        match from_claims {
            Some(bytes) if claims.values().all(|(wal_claim, _)| *wal_claim > 0) => bytes,
            Some(bytes) => bytes.max(counter),
            None => counter,
        }
    }

    /// What can move the front of this shard's log: the WAL sequence the completed dumps have made
    /// durable, and the lowest sequence a live value is still registered against. Both without the
    /// shard's lock: the first is the index log's cached meta record, which every completing dump
    /// writes (and which survives a restart), the second the registration records. A stage asks this
    /// on every tick, so it must not wait on a writer.
    pub(crate) fn log_front_inputs(&self, shard_id: ShardId) -> (Option<u64>, Option<u64>) {
        let frontier = self
            .index_log_store
            .dumped_wal_sequence(shard_id)
            .ok()
            .flatten()
            .map(|(wal_sequence, _)| wal_sequence);
        (frontier, self.write_ahead_log_store().lowest_registered_sequence(shard_id))
    }

    /// The frontier the last completed dump recorded in memory since this shard was loaded, under
    /// the shard's read lock. `None` on a shard that has not dumped since its load.
    pub(crate) fn recorded_dump_frontier(&self, shard_id: ShardId) -> Option<u64> {
        self.shards.with_state(shard_id, |shard| {
            shard.and_then(|shard| shard.dumped_log_frontier.as_ref().map(|frontier| frontier.wal_sequence))
        })
    }

    /// THE LOG SEQUENCE THE SHARD'S DUMPS HAVE MADE DURABLE, and the one place it is read.
    ///
    /// The frontier every completing dump persists in the index log's meta record
    /// (`IndexLogStore::dumped_wal_sequence`, cached and refreshed on each write), so it is current
    /// on a running shard, survives a restart, and is read without the shard's lock: a stage asks
    /// for it on every tick. A dump writes no manifest file, so a manifest is not consulted.
    pub(crate) fn storage_dump_wal_sequence(&self, shard_id: ShardId) -> Option<u64> {
        // Planted: only the in-memory frontier, so a restarted shard reads `None` until it dumps
        // (`the_durable_dump_sequence_survives_a_restart_with_no_new_dump` must fail).
        #[cfg(test)]
        if std::env::var_os("TS_PLANT_DUMP_SEQUENCE_IGNORES_INDEX_LOG").is_some() {
            return self.recorded_dump_frontier(shard_id);
        }
        self.log_front_inputs(shard_id).0
    }

    /// A dirty generation absent from every dump cannot release its first or unknown log claim.
    /// This only declines a periodic attempt; a possible reclaim still needs the full plan.
    pub(crate) fn periodic_wal_reclaim_is_pinned(&self, shard_id: ShardId) -> bool {
        let mut pins = self.shards.with_state(shard_id, |shard| {
            let Some(shard) = shard else {
                return BTreeSet::new();
            };
            let buckets = &shard.bucket_index.bucket_map;
            buckets.dirty_buckets().iter().filter_map(|id| {
                crate::engine::state::count_bucket_node_scan_visits(1);
                let node = buckets.get(id)?;
                (node.dirty() && (node.first_dirty_wal_sequence <= 1
                    || (node.first_dirty_index_log_sequence == 0 && index_claim_zero_is_unknown())))
                    .then_some(*id)
            }).collect::<BTreeSet<_>>()
        });
        if pins.is_empty() {
            return false;
        }
        // A frontier the last dump recorded bounds every bucket whose claim is unknown, and the round
        // takes its plan from that frontier or the claims (`storage_wal_reclaim_plan_for_round`), so
        // none of them pins the attempt.
        if self.shards.with_state(shard_id, |shard| shard.is_some_and(|shard| shard.dumped_log_frontier.is_some()))
            || matches!(self.index_log_store.dumped_wal_sequence(shard_id), Ok(Some(_)))
        {
            return false;
        }
        let Ok(manifests) = list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id) else {
            return false;
        };
        // Summary membership is necessary for a generation match. Treat even an invalid or
        // mismatched summary as possible coverage here, leaving its validation to the full plan.
        for manifest in &manifests {
            for summary in &manifest.bucket_summaries {
                pins.remove(&summary.routing_bucket);
            }
            if pins.is_empty() {
                return false;
            }
        }
        !pins.is_empty()
    }

    /// THE RECLAIM PLAN A MAINTENANCE ROUND TAKES: from the frontier the last dump recorded, else from
    /// the dirty buckets' claims (bounded by the frontier recorded in the index log), else the whole
    /// plan. The first two list no block and read no dump manifest; each is never above the whole
    /// plan's frontier except where the recorded frontier bounds a bucket whose claim is unknown (see
    /// [`Self::storage_wal_reclaim_plan_from_claims`]). Counted as a plan build whichever answers, so
    /// "a reclaim plan was built this round" keeps meaning what it meant.
    pub(crate) fn storage_wal_reclaim_plan_for_round(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: Vec<BucketDumpFollowerReplayCursor>,
        raft_snapshot_refs: Vec<BucketDumpRaftSnapshotRef>,
    ) -> StorageWalReclaimPlan {
        let answered = self
            .storage_wal_reclaim_plan_from_dumped_frontier(shard_id, &follower_replay_cursors, &raft_snapshot_refs)
            .or_else(|| {
                self.storage_wal_reclaim_plan_from_claims(shard_id, &follower_replay_cursors, &raft_snapshot_refs)
            });
        match answered {
            Some(plan) => {
                WAL_RECLAIM_PLAN_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                #[cfg(test)]
                CALLING_THREAD_WAL_RECLAIM_PLAN_BUILDS.with(|plans| plans.set(plans.get() + 1));
                plan
            }
            None => self.storage_wal_reclaim_plan(shard_id, follower_replay_cursors, raft_snapshot_refs),
        }
    }

    /// The round's plan from the recorded dumped frontier ALONE, or `None` when no frontier is
    /// recorded -- never the claims plan or the whole plan. For a stage that truncates up to what a
    /// dump made durable and must not pay for a plan to learn it. Counted as a plan build when it
    /// answers, as [`Self::storage_wal_reclaim_plan_for_round`] counts one.
    pub(crate) fn storage_wal_reclaim_plan_from_recorded_frontier_only(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    ) -> Option<StorageWalReclaimPlan> {
        let plan = self.storage_wal_reclaim_plan_from_dumped_frontier(
            shard_id,
            follower_replay_cursors,
            raft_snapshot_refs,
        )?;
        WAL_RECLAIM_PLAN_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        CALLING_THREAD_WAL_RECLAIM_PLAN_BUILDS.with(|plans| plans.set(plans.get() + 1));
        Some(plan)
    }

    /// THE BOUND ON WAL TRUNCATION: the dumped log id. Every record at or below it is reflected in
    /// the base image the last dump made durable, and that image names no log record at or below it,
    /// so a load from whatever survives a crash replays and reads only records above it. Recorded
    /// by the dump in the shard's index log (`LocalIndexLogStore::set_dumped_wal_sequence`).
    ///
    /// With no frontier recorded -- a shard no completing dump has reached -- the base image's
    /// anchor as the file reads now. That is the bound the plan applied before a frontier existed,
    /// minus the dump manifests, which a load no longer installs.
    /// The index-log sequence of the oldest bucket dump record the current base does not hold.
    /// Reads the base's anchor only when a record is noted.
    pub(super) fn first_bucket_dump_record_above_base(&self, shard_id: ShardId) -> Option<u64> {
        #[cfg(test)]
        if COLLECT_BUCKET_RECORDS_ABOVE_THE_BASE.with(std::cell::Cell::get) {
            return None;
        }
        if !self.index_log_store.has_bucket_dumps_noted(shard_id) {
            return None;
        }
        let base_anchor = base_checkpoint_anchor::read(&self.index_path(shard_id));
        self.index_log_store.first_bucket_dump_above(shard_id, base_anchor)
    }

    pub(super) fn wal_truncation_bound(&self, shard_id: ShardId) -> u64 {
        #[cfg(test)]
        if TRUNCATE_BY_THE_CURRENT_BASE.with(std::cell::Cell::get) {
            return base_checkpoint_anchor::read(&self.index_path(shard_id));
        }
        match self.index_log_store.dumped_wal_sequence(shard_id) {
            Ok(Some((wal_sequence, _))) => wal_sequence,
            Ok(None) => base_checkpoint_anchor::read(&self.index_path(shard_id)),
            Err(_) => 0,
        }
    }

    pub fn storage_wal_reclaim_plan(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: impl IntoIterator<Item = BucketDumpFollowerReplayCursor>,
        raft_snapshot_refs: impl IntoIterator<Item = BucketDumpRaftSnapshotRef>,
    ) -> StorageWalReclaimPlan {
        self.storage_wal_reclaim_plan_in(
            shard_id,
            follower_replay_cursors,
            raft_snapshot_refs,
            ReclaimPlanScope::DirtyBuckets,
        )
    }

    /// The plan, over the dirty buckets or (in a test, to compare the two) over every bucket.
    pub(super) fn storage_wal_reclaim_plan_in(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: impl IntoIterator<Item = BucketDumpFollowerReplayCursor>,
        raft_snapshot_refs: impl IntoIterator<Item = BucketDumpRaftSnapshotRef>,
        scope: ReclaimPlanScope,
    ) -> StorageWalReclaimPlan {
        WAL_RECLAIM_PLAN_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        CALLING_THREAD_WAL_RECLAIM_PLAN_BUILDS.with(|plans| plans.set(plans.get() + 1));
        let follower_replay_cursors = follower_replay_cursors.into_iter().collect::<Vec<_>>();
        let raft_snapshot_refs = raft_snapshot_refs.into_iter().collect::<Vec<_>>();
        // Both tails from the sequence each log's appenders keep, not by reading the active piece
        // of each back: the plan is built several times a round.
        let current_wal_sequence = self
            .write_ahead_log_store()
            .stats_without_rescan(shard_id)
            .last_sequence;
        let current_index_log_sequence = self
            .index_log_store
            .stats_without_rescan(shard_id)
            .last_sequence;
        // The index-log side of a bucket whose write appended no index record: see
        // `index_floor_without_index_claim`.
        let recorded_index_frontier = self
            .index_log_store
            .dumped_wal_sequence(shard_id)
            .ok()
            .flatten()
            .map(|(_, index_log)| index_log);
        // The summaries and the live shard's digests come off ONE listing of the live blocks. They
        // were two calls that each listed every block of the shard, in two lock acquisitions.
        // THE FLOORS COME ONLY FROM DIRTY BUCKETS. A clean bucket contributes no floor in either arm
        // below; it is only counted as covered. So the summaries and digests are built for the dirty
        // buckets alone, from their own block lists, under one read of the shard together with
        // their claims -- the copy under the guard is O(dirty), where the whole-shard listing it
        // replaces was O(shard). `ReclaimPlanScope::EveryBucket` is the old computation, kept to
        // be compared against in a test.
        //
        // What a bucket claims over the two logs when no manifest covers it: a dirty bucket with
        // no durable dump manifest is captured nowhere, so the claims say where its oldest undumped
        // write sits and it holds the logs from there instead of from the beginning.
        // Dirty buckets the bounded listing could not pin down; see `dirty_bucket_plan_inputs`.
        let mut moved_while_listed = Vec::new();
        let mut late_claims = BTreeMap::<u32, (u64, u64)>::new();
        let (bucket_summaries, current_bucket_fingerprints, dirty_claims, bucket_node_count) = match scope {
            ReclaimPlanScope::DirtyBuckets => {
                let inputs = self.dirty_bucket_plan_inputs(shard_id);
                moved_while_listed = inputs.moved;
                late_claims = inputs.late_claims;
                (inputs.summaries, inputs.digests, inputs.claims, inputs.bucket_node_count)
            }
            ReclaimPlanScope::EveryBucket => {
                let (summaries, digests) = self.bucket_storage_summaries_with_digests(shard_id, true);
                let claims = self.shards.with_state(shard_id, |shard| {
                    shard
                    .map(crate::engine::storage_reporting::dirty_bucket_claims)
                    .unwrap_or_default()
                });
                let count = summaries.len();
                (summaries, digests, claims, count)
            }
        };
        // Buckets the plan did not look at because they hold no undumped write.
        let clean_bucket_count = bucket_node_count.saturating_sub(bucket_summaries.len());
        let manifests =
            list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id).unwrap_or_default();
        // A bucket that moved while it was listed has no listing to match a manifest with, so it
        // is counted as having no durable dump: that refuses the round rather than guessing.
        let mut missing_bucket_generations = moved_while_listed;
        let mut retained_manifest_ids = BTreeSet::<String>::new();
        let mut durable_wal_frontier = u64::MAX;
        let mut durable_index_log_frontier = u64::MAX;
        let mut covered_bucket_count = 0usize;

        // Decode each manifest's index ONCE, not once per bucket.
        //
        // This sat inside the loop below, so every bucket re-deserialized every manifest's
        // WHOLE shard index out of JSON and rebuilt the generation fingerprints for every
        // bucket in it -- identical work, repeated once per bucket. The manifests are read
        // before the loop and do not change while the plan is computed, so one pass produces
        // the same answer every visit would have.
        //
        // The cost was quadratic in the corpus: a real (non-dry-run) WAL reclaim took 6.5s at
        // 1k records, 23s at 2k and 100s at 4k -- x4 per doubling -- and a 40k shard did not
        // finish in ten minutes with a core pegged at 100%. Reclaim is the only thing that
        // removes WAL and index-log bytes, so a shard large enough to need it was a shard on
        // which it could not run.
        // Fingerprint a manifest only when a bucket actually reaches it.
        //
        // This was an EAGER pass over every retained manifest, and each entry is a full
        // shard-sized walk: `bucket_generation_fingerprints_by_bucket` calls
        // `collect_live_block_entries`. So the plan paid one whole-shard walk PER RETAINED
        // MANIFEST, every round, before knowing whether any bucket would consult them --
        // measured by `which_stages_walk_every_live_block` as the bulk of reclaim_wal's 16x.
        //
        // The search below is newest-first and short-circuits, and most buckets match the
        // newest manifest, so nearly all of those walks were computed and thrown away.
        //
        // `None` = not computed yet. `Some(None)` = computed, and its index would not decode
        // (which matched nothing before and matches nothing now). `Some(Some(map))` = computed.
        // The memo lives for THIS call only, so there is no cross-round staleness question: a
        // manifest's index bytes cannot change while one plan is being built.
        //
        // AND KEPT BETWEEN CALLS. What a manifest's index image says about each bucket is a function
        // of the image, and a manifest is never rewritten, so the digests below are looked up in
        // `manifest_digests_memoised` and the image is decoded once per manifest rather than once
        // per manifest per call. The per-call vector stays: it spares the lookup (a scan of the
        // memo) for the second and later buckets that reach the same manifest.
        let mut manifest_fingerprints: Vec<
            Option<Option<std::sync::Arc<BTreeMap<u32, BucketFingerprintDigest>>>>,
        > = (0..manifests.len()).map(|_| None).collect();

        // Index each manifest's bucket summaries BY ROUTING BUCKET, once.
        //
        // The loop below asked `manifest.bucket_summaries.iter().any(..)` per bucket, so a shard
        // with N buckets and a manifest carrying N of them ran N*N comparisons -- and
        // `bucket_dump_summary_matches_current_generation` CLONES AND SORTS both slab vectors on
        // every call. At 32,000 buckets that is about a billion of them: measured, reclaim_wal
        // was 21,448 ms of a 23,310 ms round, on a loop whose period is 30 s.
        //
        // Equivalent by construction: the predicate's FIRST condition is
        // `manifest_summary.routing_bucket == current_summary.routing_bucket`, so only summaries
        // sharing a routing bucket could ever match. Duplicates under one bucket are kept in a
        // vector and still tried with `any`, so a manifest carrying two summaries for one bucket
        // behaves as it did.
        let manifest_summaries_by_bucket = manifests
            .iter()
            .map(|manifest| {
                let mut by_bucket =
                    std::collections::HashMap::<u32, Vec<&BucketStorageSummary>>::new();
                for manifest_summary in &manifest.bucket_summaries {
                    by_bucket
                        .entry(manifest_summary.routing_bucket)
                        .or_default()
                        .push(manifest_summary);
                }
                by_bucket
            })
            .collect::<Vec<_>>();

        for summary in &bucket_summaries {
            // Same search as before -- newest manifest first, first match wins -- written as a
            // loop rather than `find` so the fingerprint memo above can be filled on demand.
            //
            // The CHEAP test now comes first. A manifest carrying no summary for this bucket
            // could never match (the predicate's first condition is that the routing buckets are
            // equal), so asking that before fingerprinting skips the walk entirely for every
            // manifest that does not cover this bucket.
            let mut matching_manifest = None;
            for (manifest_index, manifest) in manifests.iter().enumerate().rev() {
                let Some(candidates) =
                    manifest_summaries_by_bucket[manifest_index].get(&summary.routing_bucket)
                else {
                    continue;
                };
                if manifest_fingerprints[manifest_index].is_none() {
                    manifest_fingerprints[manifest_index] = Some(
                        crate::engine::bucket_dump_io::manifest_digests_memoised(
                            shard_id,
                            manifest,
                            || {
                                installable_image(manifest)
                                    .ok()
                                    .and_then(|image| crate::engine::decode_index_bytes(image).ok())
                                    // A MANIFEST WHOSE IMAGE NAMES ANOTHER STRUCT VERSION FINGERPRINTS
                                    // NOTHING, exactly as an undecodable one -- the decode refuses it, so
                                    // it is the same `None`. Not counted: this is a plan, and it installs
                                    // nothing.
                                    //
                                    // THE SAFE DIRECTION IS "NO MATCH". A manifest that matches a bucket's
                                    // current generation is a manifest the plan believes has that
                                    // bucket's records durably dumped, and the log beneath them
                                    // becomes reclaimable. Fingerprints derived from an image whose
                                    // fields may mean something else could match a bucket no dump
                                    // actually covers, and the reclaim that follows is not
                                    // recoverable. Declining to match costs a dump that is kept
                                    // longer than it had to be.
                                    .map(|manifest_state| {
                                        // The retention check consumes this same immutable image.
                                        // Share its floor before dropping the validated decode.
                                        let _ = bucket_dump_io::manifest_wal_floor_memoised(
                                            manifest, || self.retained_dump_wal_floor(manifest, &manifest_state),
                                        );
                                        // The shard this plan is FOR. A decoded manifest state
                                        // carries no stamp of its own -- only `install_shard_state`
                                        // sets one -- so asking IT for a shard yields None and
                                        // fingerprints nothing.
                                        crate::engine::storage_reporting::bucket_generation_digests_for_coverage(
                                            shard_id, &manifest_state, &manifest.bucket_ids,
                                        )
                                    })
                            },
                        ),
                    );
                }
                // A manifest whose index will not decode matched nothing before and matches
                // nothing now.
                let Some(manifest_bucket_fingerprints) = manifest_fingerprints[manifest_index]
                    .as_ref()
                    .expect("fingerprint memo filled above")
                    .as_ref()
                else {
                    continue;
                };
                if candidates.iter().any(|manifest_summary| {
                    bucket_dump_summary_matches_current_generation(
                        manifest_summary,
                        summary,
                        manifest_bucket_fingerprints,
                        &current_bucket_fingerprints,
                    )
                }) {
                    matching_manifest = Some(manifest);
                    break;
                }
            }
            let Some(manifest) = matching_manifest else {
                // No manifest covers this bucket. It is still allowed to hold the logs only from
                // its own oldest undumped write, PROVIDED it can name that point in both logs.
                //
                // `retain_from_* = frontier + 1`, so a bucket needing everything from `F` onward
                // contributes `F - 1`: records at or below that are reclaimable, `F` and above
                // are kept.
                //
                // BOTH claims are required. They count in different sequences -- one in the
                // write-ahead log, one in the index log -- and a bucket that can place itself in
                // one but not the other has said nothing about the second. A zero in either means
                // NO CLAIM RECORDED, and the only safe reading of "unknown" is the old one:
                // block, and retain everything. Treating unknown as "nothing to retain" is the
                // direction that loses committed records.
                //
                // A CLEAN bucket is the exception, and getting it wrong is what stopped the
                // reclaim entirely. `dirty_object_count == 0` means the bucket holds no undumped
                // write at all, so there is nothing for the log to retain on its behalf and no
                // claim for it to name -- `first_dirty_wal_sequence` is cleared to 0 in the same
                // breath as `dirty = false`, on a DURABLE dump manifest (see
                // `apply_storage_lifecycle`), and a bucket loaded from disk is durable by
                // construction. Reading that 0 as "cannot name its claim" put every clean bucket
                // into `missing_bucket_generations`, which blocks the whole plan.
                //
                // This is the shape #1516 removed from the manifest branch above -- a bucket that
                // needs NOTHING deciding what the log may drop -- surviving in this branch, where
                // it does not merely pin the floor but refuses outright. On an idle shard every
                // bucket ends up here, so the plan reported
                // `slot_generation_without_durable_dump` for all of them and the log could never
                // be reclaimed again: measured on 8,000 records over twelve rounds, 0 of 10,666
                // records freed and `persistent_bytes` flat at 1,344,852 for ever.
                //
                // Counted as covered and contributing no floor, exactly as the manifest branch
                // treats a clean bucket it does have a manifest for.
                //
                // ASKED OF THE BUCKET'S OWN FLAG. "Holds no undumped write" is a fact the bucket
                // records, and the error direction that matters here is a node reading dirty where
                // the set holds nothing -- that bucket skips this arm, names no claim, and blocks
                // the plan. `whether_the_reclaim_checks_can_read_the_bucket_node` measures that
                // direction EMPTY at every state a dump cycle passes through, including nine
                // partial-dump rounds, which is the case a full dump cannot produce because
                // `clear_dumped_bucket_dirty_state` walks `manifest.bucket_ids` and nothing else.
                let Some(&(wal_claim, index_log_claim)) = dirty_claims.get(&summary.routing_bucket)
                else {
                    covered_bucket_count = covered_bucket_count.saturating_add(1);
                    continue;
                };
                if wal_claim > 0 && index_log_claim > 0 {
                    durable_wal_frontier =
                        durable_wal_frontier.min(wal_claim.saturating_sub(1));
                    durable_index_log_frontier =
                        durable_index_log_frontier.min(index_log_claim.saturating_sub(1));
                    covered_bucket_count = covered_bucket_count.saturating_add(1);
                } else if let Some(index_floor) =
                    index_floor_without_index_claim(wal_claim, index_log_claim, recorded_index_frontier)
                {
                    durable_wal_frontier = durable_wal_frontier.min(wal_claim - 1);
                    durable_index_log_frontier = durable_index_log_frontier.min(index_floor);
                    covered_bucket_count = covered_bucket_count.saturating_add(1);
                } else {
                    missing_bucket_generations.push(summary.routing_bucket);
                }
                continue;
            };
            retained_manifest_ids.insert(manifest.manifest_id.clone());
            covered_bucket_count = covered_bucket_count.saturating_add(1);
            // EXPERIMENT: a bucket that is CLEAN has no undumped write, so it needs nothing
            // retained on its behalf and must not hold the floor.
            //
            // Asked of the bucket's own flag, the same record the covered arm above reads, so the
            // two arms of this plan cannot disagree about which buckets are dirty.
            if dirty_claims.contains_key(&summary.routing_bucket) {
                durable_wal_frontier = durable_wal_frontier.min(manifest.wal_sequence);
                durable_index_log_frontier =
                    durable_index_log_frontier.min(manifest.index_log_sequence);
            }
        }

        // A bucket that became dirty while the listing was taken holds its own writes: the floors
        // stay below its claim. A claim of 0 is no claim recorded, which a dump has not covered.
        for (routing_bucket, &(wal_claim, index_log_claim)) in &late_claims {
            if wal_claim > 0 && index_log_claim > 0 {
                durable_wal_frontier = durable_wal_frontier.min(wal_claim.saturating_sub(1));
                durable_index_log_frontier = durable_index_log_frontier.min(index_log_claim.saturating_sub(1));
            } else if let Some(index_floor) =
                index_floor_without_index_claim(wal_claim, index_log_claim, recorded_index_frontier)
            {
                durable_wal_frontier = durable_wal_frontier.min(wal_claim - 1);
                durable_index_log_frontier = durable_index_log_frontier.min(index_floor);
            } else {
                missing_bucket_generations.push(*routing_bucket);
                crate::engine::PLAN_LATE_UNCLAIMED_REFUSALS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let mut blocker_reasons = Vec::new();
        if bucket_node_count == 0 && bucket_summaries.is_empty() {
            blocker_reasons.push("no_slot_generations_to_anchor_reclaim".to_string());
            durable_wal_frontier = 0;
            durable_index_log_frontier = 0;
        }
        if !missing_bucket_generations.is_empty() {
            blocker_reasons.push("slot_generation_without_durable_dump".to_string());
        }

        self.finish_wal_reclaim_plan(
            shard_id,
            current_wal_sequence,
            current_index_log_sequence,
            durable_wal_frontier,
            durable_index_log_frontier,
            &manifests,
            &follower_replay_cursors,
            &raft_snapshot_refs,
            missing_bucket_generations,
            blocker_reasons,
            covered_bucket_count,
            clean_bucket_count,
            bucket_summaries.len(),
            retained_manifest_ids,
        )
    }

    /// THE PART OF THE RECLAIM PLAN AFTER THE FRONTIERS ARE KNOWN: the recovery anchor on the WAL
    /// frontier, the reader-cursor clamp, the safety verdict and the plan itself. Shared by the
    /// whole plan, which derives the frontiers from the dirty buckets' listings and their manifests,
    /// and by [`Self::storage_wal_reclaim_plan_from_claims`], which derives them from the dirty
    /// buckets' first-dirty claims -- so the two can differ only in the frontiers they hand in.
    #[allow(clippy::too_many_arguments)]
    fn finish_wal_reclaim_plan(
        &self,
        shard_id: ShardId,
        current_wal_sequence: u64,
        current_index_log_sequence: u64,
        mut durable_wal_frontier: u64,
        mut durable_index_log_frontier: u64,
        manifests: &[std::sync::Arc<BucketDumpManifest>],
        follower_replay_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
        missing_bucket_generations: Vec<u32>,
        mut blocker_reasons: Vec<String>,
        covered_bucket_count: usize,
        clean_bucket_count: usize,
        bucket_summaries_len: usize,
        retained_manifest_ids: BTreeSet<String>,
    ) -> StorageWalReclaimPlan {
        if durable_wal_frontier == u64::MAX {
            durable_wal_frontier = current_wal_sequence;
        }
        // A clean bucket can still have a later expiry tombstone in the WAL. The default
        // loader does not fold index-log deltas, so only its actual load base can release it.
        if durable_wal_frontier > 0 {
            durable_wal_frontier = durable_wal_frontier.min(self.wal_truncation_bound(shard_id));
        }
        let _ = manifests;
        if durable_index_log_frontier == u64::MAX {
            durable_index_log_frontier = current_index_log_sequence;
        }
        let mut follower_cursor_block_count = 0usize;
        for cursor in follower_replay_cursors
            .iter()
            .filter(|cursor| cursor.shard_id == shard_id)
        {
            if cursor.wal_sequence < durable_wal_frontier
                || cursor.index_log_sequence < durable_index_log_frontier
            {
                follower_cursor_block_count = follower_cursor_block_count.saturating_add(1);
                blocker_reasons.push(format!(
                    "follower_cursor_retains_logs:{}",
                    cursor.follower_id
                ));
            }
        }

        let mut raft_snapshot_block_count = 0usize;
        for snapshot in raft_snapshot_refs
            .iter()
            .filter(|snapshot| snapshot.shard_id == shard_id)
        {
            if snapshot.wal_sequence < durable_wal_frontier
                || snapshot.index_log_sequence < durable_index_log_frontier
            {
                raft_snapshot_block_count = raft_snapshot_block_count.saturating_add(1);
                blocker_reasons.push(format!(
                    "raft_snapshot_retains_logs:{}",
                    snapshot.snapshot_id
                ));
            }
        }
        // Two different questions were being answered by one boolean.
        //
        // WHETHER the frontier can be trusted: every live generation needs a durable dump behind
        // it, or the lowest manifest sequence does not describe what is actually on disk. These
        // stay absolute -- there is no safe partial answer to a frontier that is wrong.
        //
        // AN INDEX-LOG FRONTIER OF 0 IS A RECORDED VALUE, NOT A MISSING ONE. A frontier nothing
        // recorded is still `u64::MAX` above and has become the current sequence, so it never
        // arrives here as 0. A 0 says the covering dump needed no index-log record -- what a
        // value-once dump records while relocation, catalog or meta records (which stamp no bucket
        // claim) sit in the index log. Its retain point, 1, keeps every index record, so only the
        // WAL side trims, bounded by its own recorded frontier. Refusing on it kept every WAL
        // piece of a value-once shard for as long as that one unclaimed index record existed.
        let index_frontier_zero_refuses = index_frontier_zero_is_unknown()
            && current_index_log_sequence > 0
            && durable_index_log_frontier == 0;
        let generations_complete = missing_bucket_generations.is_empty()
            && covered_bucket_count.saturating_add(clean_bucket_count) == bucket_summaries_len + clean_bucket_count;
        let generations_durable =
            generations_complete && durable_wal_frontier > 0 && !index_frontier_zero_refuses;
        // A refusal names its reason. These three used to refuse with an empty list.
        if !generations_durable && blocker_reasons.is_empty() {
            let reason = if !generations_complete {
                "uncovered_bucket_generations"
            } else if durable_wal_frontier == 0 {
                "wal_frontier_unrecorded"
            } else {
                "index_log_frontier_unrecorded"
            };
            blocker_reasons.push(reason.to_string());
        }

        // HOW FAR it may be followed: a retention cursor marks what some reader has still to
        // consume. Everything at or below the SLOWEST cursor is behind every reader and can go
        // whether or not that cursor ever advances. Refusing at the cursor instead of clamping to
        // it meant one lagging follower pinned the entire log for as long as it lagged, and the
        // log grew without bound underneath it.
        //
        // The floor is a minimum over followers AND snapshot refs together: they are separate
        // lists but the same question, and taking them apart would let one advance past the other
        // and drop a log the slower one still needs.
        let cursor_wal_floor = follower_replay_cursors
            .iter()
            .filter(|cursor| cursor.shard_id == shard_id)
            .map(|cursor| cursor.wal_sequence)
            .chain(
                raft_snapshot_refs
                    .iter()
                    .filter(|snapshot| snapshot.shard_id == shard_id)
                    .map(|snapshot| snapshot.wal_sequence),
            )
            .min();
        let cursor_index_log_floor = follower_replay_cursors
            .iter()
            .filter(|cursor| cursor.shard_id == shard_id)
            .map(|cursor| cursor.index_log_sequence)
            .chain(
                raft_snapshot_refs
                    .iter()
                    .filter(|snapshot| snapshot.shard_id == shard_id)
                    .map(|snapshot| snapshot.index_log_sequence),
            )
            .min();

        // Never above the durable frontier, and never above the slowest cursor. With no cursors at
        // all the frontier stands unchanged, which is what it did before.
        let effective_wal_frontier = cursor_wal_floor
            .map_or(durable_wal_frontier, |floor| durable_wal_frontier.min(floor));
        let effective_index_log_frontier = cursor_index_log_floor.map_or(
            durable_index_log_frontier,
            |floor| durable_index_log_frontier.min(floor),
        );
        // AND NEVER PAST A BUCKET DUMP RECORD ABOVE THE BASE. The load folds those records onto the
        // base, so they are recovery state until a base at or above their dumped WAL sequence is
        // written; collecting one would lose the keys it holds on the next reload.
        let effective_index_log_frontier = match self.first_bucket_dump_record_above_base(shard_id) {
            Some(first) => effective_index_log_frontier.min(first.saturating_sub(1)),
            None => effective_index_log_frontier,
        };

        // A clamp to zero reclaims nothing, which is the right answer for a cursor that has never
        // advanced -- the win here is exactly the span a reader has already consumed, and for a
        // permanently stuck follower that span is empty.
        // An index-log floor of 0 -- recorded, or a reader that has consumed none of the index
        // log -- retains every index record (retain point 1) and holds the WAL side to nothing.
        let safe_to_reclaim = generations_durable
            && effective_wal_frontier > 0
            && !(index_frontier_zero_is_unknown()
                && current_index_log_sequence > 0
                && effective_index_log_frontier == 0);
        let retain_from_wal_sequence = if safe_to_reclaim {
            effective_wal_frontier.saturating_add(1)
        } else {
            0
        };
        let retain_from_index_log_sequence = if safe_to_reclaim && current_index_log_sequence > 0 {
            effective_index_log_frontier.saturating_add(1)
        } else {
            0
        };

        StorageWalReclaimPlan {
            shard_id,
            safe_to_reclaim,
            durable_bucket_generation_frontier_wal_sequence: durable_wal_frontier,
            durable_bucket_generation_frontier_index_log_sequence: durable_index_log_frontier,
            retain_from_wal_sequence,
            retain_from_index_log_sequence,
            current_wal_sequence,
            current_index_log_sequence,
            covered_bucket_count: covered_bucket_count.saturating_add(clean_bucket_count),
            uncovered_bucket_count: missing_bucket_generations.len(),
            follower_cursor_block_count,
            raft_snapshot_block_count,
            missing_bucket_generations,
            retained_manifest_ids: retained_manifest_ids.into_iter().collect(),
            blocker_reasons,
        }
    }

    /// THE RECLAIM PLAN FROM THE DIRTY BUCKETS' OWN CLAIMS, without listing a block or a manifest's
    /// digests. `None` means "the claims cannot answer", and the caller takes the whole plan.
    ///
    /// THE FRONTIER IS NEVER ABOVE THE WHOLE PLAN'S. For a dirty bucket the whole plan takes either a
    /// manifest that matches the bucket's CURRENT generation -- written after the bucket's first undumped
    /// write, so its sequence is at least that write's claim -- or, with none matching, `claim - 1`.
    /// Taking `claim - 1` for every dirty bucket is therefore the same floor or a lower one, which keeps
    /// more of the log, never less. Clean buckets contribute nothing in either plan. The one place this
    /// plan answers where the whole plan refuses is a bucket with an unknown claim, bounded below by the
    /// recorded dumped frontier; see the comment at that branch for why every record it owes is above it.
    ///
    /// A CLAIM OF 0 IS UNKNOWN, NEVER "NOTHING TO RETAIN". A bucket replayed after a restart carries a
    /// WAL claim and no index claim, a write that appended nothing (bulk ingest, a disabled log) stamps
    /// none, and a bucket dirtied only through batch outcomes may have none. Any such bucket -- or a WAL
    /// claim of 1 or less, which `periodic_wal_reclaim_is_pinned` reads as unknown -- is bounded by
    /// the dumped frontier recorded in the index log, and with none recorded sends the round to the
    /// whole plan, which knows how to block on it.
    ///
    /// The claims are set only while 0, right after the append that dirties the bucket and under the
    /// same shard write hold, and are zeroed only by a successful dump clear or a fresh load from an
    /// image. One `append_delta` writes one index-log record, so an index claim is the sequence of the
    /// bucket's first record since its last clear.
    pub(crate) fn storage_wal_reclaim_plan_from_claims(
        &self,
        shard_id: ShardId,
        follower_replay_cursors: &[BucketDumpFollowerReplayCursor],
        raft_snapshot_refs: &[BucketDumpRaftSnapshotRef],
    ) -> Option<StorageWalReclaimPlan> {
        let current_wal_sequence = self
            .write_ahead_log_store()
            .stats_without_rescan(shard_id)
            .last_sequence;
        let current_index_log_sequence = self
            .index_log_store
            .stats_without_rescan(shard_id)
            .last_sequence;
        let (claims, bucket_node_count) = self.shards.with_state(shard_id, |shard| {
            shard.map(|shard| {
                (
                    crate::engine::storage_reporting::dirty_bucket_claims(shard),
                    shard.bucket_index.bucket_map.len(),
                )
            })
        })?;
        #[cfg(test)]
        CLAIMS_FRONTIER_PASSES.with(|passes| passes.set(passes.get() + 1));
        // No bucket at all is the whole plan's own refusal case (`no_slot_generations_to_anchor_reclaim`).
        if bucket_node_count == 0 {
            return None;
        }
        let mut durable_wal_frontier = u64::MAX;
        let mut durable_index_log_frontier = u64::MAX;
        let mut unknown_claims = false;
        // A bucket whose writes appended no index record: its WAL claim stands, and only its index
        // side needs the recorded frontier.
        let mut unclaimed_index_side = false;
        for &(wal_claim, index_log_claim) in claims.values() {
            if wal_claim <= 1 || (index_log_claim == 0 && index_claim_zero_is_unknown()) {
                unknown_claims = true;
                continue;
            }
            durable_wal_frontier = durable_wal_frontier.min(wal_claim - 1);
            if index_log_claim > 0 {
                durable_index_log_frontier = durable_index_log_frontier.min(index_log_claim - 1);
            } else {
                unclaimed_index_side = true;
            }
        }
        // A BUCKET THAT CANNOT NAME ITS CLAIM IS BOUNDED BY THE DUMPED FRONTIER THE INDEX LOG HOLDS.
        //
        // A dump records a frontier only when every bucket still dirty can name both claims, and a
        // claim, once named, stays named until a dump clears it. So a bucket that cannot name one
        // now first wrote after the last dump that recorded a frontier, which puts every record it
        // owes above that frontier, in both logs. The same holds across a restart: the recorded
        // frontier is at or below the anchor of the dump it followed, and the load replays from at
        // least that anchor. With no frontier recorded the claims cannot answer, as before.
        if unknown_claims {
            let (wal, index_log) = self.index_log_store.dumped_wal_sequence(shard_id).ok().flatten()?;
            durable_wal_frontier = durable_wal_frontier.min(wal);
            durable_index_log_frontier = durable_index_log_frontier.min(index_log);
        } else if unclaimed_index_side {
            let (_, index_log) = self.index_log_store.dumped_wal_sequence(shard_id).ok().flatten()?;
            durable_index_log_frontier = durable_index_log_frontier.min(index_log);
        }
        let manifests =
            list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id).unwrap_or_default();
        let dirty = claims.len();
        Some(self.finish_wal_reclaim_plan(
            shard_id,
            current_wal_sequence,
            current_index_log_sequence,
            durable_wal_frontier,
            durable_index_log_frontier,
            &manifests,
            follower_replay_cursors,
            raft_snapshot_refs,
            Vec::new(),
            Vec::new(),
            dirty,
            bucket_node_count.saturating_sub(dirty),
            dirty,
            BTreeSet::new(),
        ))
    }

    /// Compute and install the block-retention floor, immediately before a truncation.
    ///
    /// The floor is a side entry in the log store that the truncation reads, so a caller that
    /// truncates without refreshing it truncates against whatever was stored last, which can be
    /// nothing: every record goes while live registrations still point into the log. Every path that
    /// removes WAL records calls this first, and an image that cannot be read refuses the truncation.
    ///
    /// The floor is the lowest of: the live registrations, what each retained dump manifest names,
    /// and what the persisted served index names. An image counts only when a served block in it
    /// still names a WAL-resident address; placement metadata that outlived its frames does not.
    pub(crate) fn refresh_wal_retention_floor(&self, shard_id: ShardId) -> Result<(), ()> {
        let revision = self.wal_store.manifest_floor_revision(shard_id);
        let persisted = self.persisted_images_wal_floor(shard_id)?;
        let registered =
            super::block_in_wal::min_registered_sequence(&self.block_store, shard_id, &self.wal_store);
        self.wal_store.replace_manifest_floor_if_current(
            shard_id,
            revision,
            registered.into_iter().chain(persisted).min(),
        )
    }

    fn retained_dump_wal_floor(
        &self,
        manifest: &BucketDumpManifest,
        snapshot: &ShardState,
    ) -> Result<Option<u64>, ()> {
        if manifest.version < 4 && manifest.wal_frames.is_empty() {
            return Ok(wal_floor_of_index_image(snapshot));
        }
        let entries = super::storage_bucket_internals::collect_live_block_entries(snapshot);
        let proof = self
            .verify_committed_dump_wal(manifest, snapshot, &entries)
            .map_err(|_| ())?
            .ok_or(())?;
        Ok(proof.floor())
    }

    /// The lowest WAL sequence any PERSISTED image still needs, or `None` when none needs the log.
    ///
    /// Every retained dump manifest's embedded index and the persisted served index are what a
    /// restart can load, and each names WAL-resident blocks by placement. `Err` means an image could
    /// not be read, which a caller truncating the log must treat as "keep everything".
    pub(super) fn persisted_images_wal_floor(&self, shard_id: ShardId) -> Result<Option<u64>, ()> {
        let manifests =
            list_bucket_dump_manifests_shared_at(&self.index_dir, shard_id).map_err(|_| ())?;
        let mut floor: Option<u64> = None;
        for manifest in &manifests {
            let image = bucket_dump_io::manifest_wal_floor_memoised(manifest, || {
                let snapshot = decode_index_bytes(installable_image(manifest).map_err(|_| ())?)
                    .map_err(|_| ())?;
                self.retained_dump_wal_floor(manifest, &snapshot)
            })?;
            if let Some(sequence) = image {
                floor = Some(floor.map_or(sequence, |old: u64| old.min(sequence)));
            }
        }
        let base = base_checkpoint_anchor::checked_wal_floor(&self.index_path(shard_id))?;
        if let Some(sequence) = base {
            floor = Some(floor.map_or(sequence, |old: u64| old.min(sequence)));
        }
        Ok(floor)
    }

    pub fn apply_storage_wal_reclaim(
        &self,
        plan: StorageWalReclaimPlan,
    ) -> StorageWalReclaimReport {
        self.apply_storage_wal_reclaim_in(plan, false)
    }

    /// [`Self::apply_storage_wal_reclaim`] that only unlinks whole sealed log pieces below the
    /// floor and never rewrites the active piece. For the periodic block-reclaim stage.
    pub(crate) fn apply_storage_wal_reclaim_whole_sealed_pieces(
        &self,
        plan: StorageWalReclaimPlan,
    ) -> StorageWalReclaimReport {
        self.apply_storage_wal_reclaim_in(plan, true)
    }

    fn apply_storage_wal_reclaim_in(
        &self,
        plan: StorageWalReclaimPlan,
        whole_sealed_pieces_only: bool,
    ) -> StorageWalReclaimReport {
        if !plan.safe_to_reclaim {
            return StorageWalReclaimReport {
                plan,
                applied: false,
                ..StorageWalReclaimReport::default()
            };
        }
        let shard_id = plan.shard_id;
        let mut pending = Some(plan);
        self.checkpoint_publications.with_wal_reclaim_publication(shard_id, || {
            self.apply_storage_wal_reclaim_under_publication(
                pending.take().expect("reclaim plan consumed once"),
                whole_sealed_pieces_only,
            )
        }).unwrap_or_else(|| {
            let mut plan = pending.expect("closed publication did not consume the plan");
            plan.safe_to_reclaim = false;
            plan.blocker_reasons.push("reclaim_publication_unavailable".into());
            StorageWalReclaimReport { plan, applied: false, ..StorageWalReclaimReport::default() }
        })
    }

    fn apply_storage_wal_reclaim_under_publication(
        &self, mut plan: StorageWalReclaimPlan, whole_sealed_pieces_only: bool,
    ) -> StorageWalReclaimReport {
        let revision = self.wal_store.manifest_floor_revision(plan.shard_id);
        let manifests = match list_bucket_dump_manifests_shared_at(&self.index_dir, plan.shard_id) {
            Ok(manifests) => manifests,
            Err(_) => {
                plan.blocker_reasons.push("retained_dump_listing_unreadable".into());
                return StorageWalReclaimReport {
                    plan, applied: false, ..StorageWalReclaimReport::default()
                };
            },
        };
        let mut manifest_floor = None;
        for manifest in &manifests {
            let floor = bucket_dump_io::manifest_wal_floor_memoised(manifest, || {
                let snapshot = decode_index_bytes(installable_image(manifest).map_err(|_| ())?)
                    .map_err(|_| ())?;
                self.retained_dump_wal_floor(manifest, &snapshot)
            });
            match floor {
                Ok(Some(sequence)) => manifest_floor = Some(manifest_floor.map_or(sequence, |old: u64| old.min(sequence))),
                Ok(None) => {},
                Err(()) => {
                    plan.blocker_reasons.push(format!("retained_dump_index_unreadable:{}", manifest.manifest_id));
                    return StorageWalReclaimReport {
                        plan, applied: false, ..StorageWalReclaimReport::default()
                    };
                },
            }
        }
        // THE PERSISTED SERVED INDEX NAMES PLACEMENTS TOO. A restart loads it when no newer dump
        // manifest exists, and the loop rewrites it on its own cadence, so a value that lives only in
        // a WAL record and is named by that image has to keep the record, exactly as one named by a
        // retained manifest does. The floor used to read the manifests and the live registrations
        // only: a placement superseded after the image was written was held by neither, the record
        // was freed, and the next load refused with `wal_resident_block_missing`.
        //
        // The same reading a load makes -- the file as it is, no delta folded -- and the same answer
        // a manifest gives. An image that is ABSENT names nothing. One that exists but cannot be
        // read or will not decode is not "names nothing": the base image is what a load starts
        // from, and without it the log is the only copy, so the reclaim stops, as it does for a
        // retained manifest it cannot read.
        let Ok((_, base_floor)) =
            base_checkpoint_anchor::checked_recovery_bounds(&self.index_path(plan.shard_id))
        else {
            plan.safe_to_reclaim = false;
            plan.blocker_reasons.push("served_index_unreadable".into());
            return StorageWalReclaimReport { plan, applied: false, ..StorageWalReclaimReport::default() };
        };
        // THE DUMPED LOG ID BOUNDS THE TRUNCATION, re-read under the publication: the plan may have
        // been built before a dump moved it. A load no longer installs a dump manifest, so a
        // manifest's anchor is no longer a place recovery can start from.
        let replay_anchor = self.wal_truncation_bound(plan.shard_id);
        if replay_anchor < plan.durable_bucket_generation_frontier_wal_sequence {
            plan.safe_to_reclaim = false;
            plan.blocker_reasons.push("reclaim_replay_anchor_changed".into());
            return StorageWalReclaimReport { plan, applied: false, ..StorageWalReclaimReport::default() };
        }
        let durable_index = crate::wal::DurableIndexAnchor::proven_durable_through(
            plan.shard_id,
            plan.durable_bucket_generation_frontier_wal_sequence,
        );
        if let Some(sequence) = base_floor {
            manifest_floor = Some(manifest_floor.map_or(sequence, |old: u64| old.min(sequence)));
        }
        let registered_floor = super::block_in_wal::min_registered_sequence(
            &self.block_store,
            plan.shard_id,
            &self.wal_store,
        );
        let retention_floor = registered_floor.into_iter().chain(manifest_floor).min();
        if self
            .wal_store
            .replace_manifest_floor_if_current(plan.shard_id, revision, retention_floor)
            .is_err()
        {
            plan.safe_to_reclaim = false;
            plan.blocker_reasons.push("reclaim_manifest_floor_changed".into());
            return StorageWalReclaimReport {
                plan,
                applied: false,
                ..StorageWalReclaimReport::default()
            };
        }
        #[cfg(test)]
        planning_order_tests::before_wal_reclaim_truncate();
        let store = self.write_ahead_log_store();
        let wal_gc = if whole_sealed_pieces_only {
            store.gc_whole_sealed_pieces_before_sequence(
                plan.shard_id, plan.retain_from_wal_sequence, &durable_index,
            )
        } else {
            store.gc_before_sequence(plan.shard_id, plan.retain_from_wal_sequence, &durable_index)
        }
        .ok();
        // Whole sealed pieces with no live value, below the floor taken WITHOUT the registered-value
        // term: the dump frontier, the durable index and the retained manifests still bound it,
        // and a piece that a value is registered against stops the walk.
        if wal_gc.is_some() {
            let durable_ceiling = if durable_index.shard_id() == plan.shard_id {
                durable_index.through_sequence().saturating_add(1)
            } else {
                0
            };
            let piece_frontier = plan
                .retain_from_wal_sequence
                .min(durable_ceiling)
                .min(manifest_floor.unwrap_or(u64::MAX));
            if let Err(error) = store.drop_sealed_pieces_with_no_live_value(plan.shard_id, piece_frontier) {
                tracing::warn!(shard_id = plan.shard_id, error = %error, "dropping sealed log pieces with no live value failed");
            }
        }
        StorageWalReclaimReport {
            applied: wal_gc.is_some(),
            wal_records_removed: wal_gc
                .as_ref()
                .map(|report| report.records_removed)
                .unwrap_or_default(),
            wal_bytes_before: wal_gc
                .as_ref()
                .map(|report| report.bytes_before)
                .unwrap_or_default(),
            wal_bytes_after: wal_gc
                .as_ref()
                .map(|report| report.bytes_after)
                .unwrap_or_default(),
            index_log_records_removed: 0,
            // `bytes_written` is a counter the store keeps; neither read needs the tail.
            index_log_bytes_before: self
                .index_log_store
                .stats_without_rescan(plan.shard_id)
                .bytes_written,
            index_log_bytes_after: self
                .index_log_store
                .stats_without_rescan(plan.shard_id)
                .bytes_written,
            // Whole segments dropped by this pass. The gc report has measured them all along;
            // stopping here meant a pass that unlinked 64 files and freed 28 MB reported
            // `wal_records_removed: 0` and byte counts covering only the active segment.
            wal_segments_dropped: wal_gc
                .as_ref()
                .map(|report| report.dropped_segments)
                .unwrap_or_default(),
            wal_segment_bytes_dropped: wal_gc
                .as_ref()
                .map(|report| report.dropped_segment_bytes)
                .unwrap_or_default(),
            plan,
        }
    }

    /// Reclaim the index log on the same terms the background cycle uses.
    ///
    /// [`Self::storage_index_gc_report`] is engine-internal and takes a cycle request for its
    /// thresholds, which is why the periodic scheduler could not reach it: the index log was
    /// truncated only by the cycle endpoint, an explicit `/gc` request, or the embedded proxy's
    /// own reclaim thread. This is the entry that closes that, and it takes the CYCLE's defaults
    /// rather than inventing a second policy -- including
    /// `index_gc_commit_dirty_buckets_before_truncation`, which defaults TRUE and is the safe
    /// order: an index-log record names where a block's bytes live, so dropping one the durable
    /// state does not yet reflect loses the LOCATION of data that is still on disk, which reads
    /// as missing rather than as corruption.
    ///
    /// The plan is recomputed from `request` AFTER the caller's dump has run, which is the order
    /// that makes the safety check meaningful: if that dump cleared the dirty set, the plan now
    /// selects nothing and truncation is safe on its own terms. A stale plan would ask about
    /// buckets that have already been committed.
    pub fn apply_periodic_index_gc(
        &self,
        request: StorageLifecycleRequest,
        lifecycle_report: Option<&StorageLifecycleReport>,
        max_entries_per_round: usize,
    ) -> StorageIndexGcReport {
        self.apply_periodic_index_gc_timed(request, lifecycle_report, max_entries_per_round).0
    }

    /// [`Self::apply_periodic_index_gc`], also returning how long each of its three phases took,
    /// so the periodic stage can say which one a long round spent its time in.
    pub fn apply_periodic_index_gc_timed(
        &self,
        request: StorageLifecycleRequest,
        lifecycle_report: Option<&StorageLifecycleReport>,
        max_entries_per_round: usize,
    ) -> (StorageIndexGcReport, PeriodicIndexGcTiming) {
        let shard_id = request.shard_id;
        // The cursors the CALLER supplied, not an empty pair.
        //
        // This read `Vec::new(), Vec::new()` while holding a request that carries both lists, so a
        // caller that knew about a reader had it silently dropped for the index-log decision --
        // and only for that decision, since the prune below this does honour the same request's
        // cursors. One request, two answers, disagreeing about who is still reading.
        //
        // `retain_from_index_log_sequence` off this plan is what `storage_index_gc_report` hands
        // to `gc_before_sequence_limited`, so the dropped clamp was the difference between keeping
        // an index-log prefix and unlinking it.
        //
        // Cloned before `request` moves into the plan below. `page_gc_raft_snapshot_refs` is where
        // the cycle puts its `raft_snapshot_refs` when it builds this request
        // (`storage_manager_cycle.rs`), so it is the same list under the name this struct uses.
        let follower_replay_cursors = request.follower_replay_cursors.clone();
        let raft_snapshot_refs = request.block_gc_raft_snapshot_refs.clone();
        // Collection reads dump selection, not the plan's block-summary report. Keep the
        // post-dump decision fresh without reconstructing report-only block identities.
        // Retain authoritative slab selection: a positive tally may defer a refresh dump,
        // but this guard must still see any dump the detailed planner would require.
        //
        // BUILT ONLY WHEN THE COLLECTION ASKS FOR IT. The plan answers one question here -- did it
        // select a dump -- and the collection asks it only past its cheap exits (index GC off, a
        // log under the byte threshold) and only when this round's own dump manifest has not
        // already answered it. Most rounds take a cheap exit, and they built a whole plan to read
        // nothing from it.
        //
        // THE RECLAIM PLAN TOO. It walks the shard's live blocks, and a round that takes a cheap
        // exit read only one field off it: the floor its skip report carried, which nothing decides
        // on. That round now builds neither plan and reports the floor as not computed.
        let started = std::time::Instant::now();
        let wal_plan_time = std::cell::Cell::new(std::time::Duration::ZERO);
        let plan_time = std::cell::Cell::new(std::time::Duration::ZERO);
        let report = self.storage_index_gc_report_inner(
            || {
                let wal_plan_started = std::time::Instant::now();
                // From the frontier the last dump recorded, which reads no claim at all; else from the
                // dirty buckets' claims when they can answer, which lists no block and keeps the round
                // independent of the shard's size; else THIS ROUND DECLINES.
                //
                // NO WHOLE-PLAN FALLBACK. This gate is asked every round, and the whole reclaim plan
                // walks the shard's live blocks. The claims plan answers `None` only for a shard with
                // no bucket nodes, or with a claim it cannot name and no dumped frontier ever recorded
                // -- a shard no dump has completed on. In both the whole plan has nothing it could
                // free from the index log either: no generation to anchor a floor, or nothing dumped
                // below one. So declining costs no collection, and the gate stays a read of counters
                // and recorded values. The next dump records a frontier and the round after it runs.
                // Explicit collection and the cycle endpoint still build the whole plan.
                let wal_plan = self
                    .storage_wal_reclaim_plan_from_dumped_frontier_with_index_tail(
                        shard_id,
                        &follower_replay_cursors,
                        &raft_snapshot_refs,
                        // Observation only: both retirement frontiers still come from
                        // the captured dump record. Do not write queued Index payloads
                        // merely to report their already assigned tail.
                        || self.index_log_store.last_sequence_unflushed(shard_id),
                    )
                    .or_else(|| {
                        self.storage_wal_reclaim_plan_from_claims(
                            shard_id,
                            &follower_replay_cursors,
                            &raft_snapshot_refs,
                        )
                    });
                #[cfg(test)]
                let wal_plan = if PLANT_INDEX_GATE_FALLS_BACK_TO_THE_WHOLE_PLAN.with(std::cell::Cell::get) {
                    wal_plan.or_else(|| {
                        Some(self.storage_wal_reclaim_plan(
                            shard_id,
                            follower_replay_cursors,
                            raft_snapshot_refs,
                        ))
                    })
                } else {
                    wal_plan
                };
                wal_plan_time.set(wal_plan_started.elapsed());
                wal_plan.map(std::borrow::Cow::Owned)
            },
            || {
                let plan_started = std::time::Instant::now();
                let selects_nothing = self.index_gc_dump_selection_is_empty(request);
                plan_time.set(plan_started.elapsed());
                selects_nothing
            },
            lifecycle_report,
            &StorageManagerCycleRequest {
                shard_id,
                index_gc_max_entries_per_round: max_entries_per_round,
                index_gc_index_log_bytes_threshold: periodic_index_gc_bytes_threshold(),
                index_gc_usage_ratio_trigger_basis_points: periodic_index_gc_trigger_basis_points(),
                ..StorageManagerCycleRequest::default()
            },
            true,
        );
        // A plan that was not built reads zero, and its time is not charged to the collection.
        let lifecycle_plan = plan_time.get();
        let wal_plan = wal_plan_time.get();
        let timing = PeriodicIndexGcTiming {
            lifecycle_plan,
            wal_plan,
            collect: started.elapsed().saturating_sub(lifecycle_plan).saturating_sub(wal_plan),
        };
        (report, timing)
    }

    pub(super) fn storage_index_gc_report(
        &self,
        plan: &StorageLifecyclePlan,
        wal_plan: &StorageWalReclaimPlan,
        lifecycle_report: Option<&StorageLifecycleReport>,
        request: &StorageManagerCycleRequest,
    ) -> StorageIndexGcReport {
        self.storage_index_gc_report_inner(
            || Some(std::borrow::Cow::Borrowed(wal_plan)),
            || plan.selected_dump_buckets.is_empty(),
            lifecycle_report,
            request,
            false,
        )
    }

    /// `wal_plan_of` and `plan_selects_no_dump` are each asked at most once, and only by a round
    /// that got past the cheap exits; the second only when the round's own dump manifest did not
    /// already settle the question.
    fn storage_index_gc_report_inner<'w>(
        &self,
        wal_plan_of: impl FnOnce() -> Option<std::borrow::Cow<'w, StorageWalReclaimPlan>>,
        plan_selects_no_dump: impl FnOnce() -> bool,
        lifecycle_report: Option<&StorageLifecycleReport>,
        request: &StorageManagerCycleRequest,
        periodic: bool,
    ) -> StorageIndexGcReport {
        // THE CHEAP QUESTIONS FIRST.
        //
        // Everything below this point measures the index log, and this report is built on EVERY
        // maintenance round -- every 30 s on the periodic loop -- whether or not the collector can
        // possibly run. With the shipped defaults (`enable_index_gc: true`, a 1 MiB byte
        // threshold) a shard whose index log is under that threshold paid for those measurements
        // every round purely to establish that it was never eligible.
        // `what_the_index_gc_gate_costs` measures that round.
        //
        // The measurement below is no longer a whole-log scan (see `gate_summary`), but this test
        // is still worth keeping in front of it: it is one `read_dir` and a `stat` per piece, and
        // it skips even that piece walk on a log too small to collect.
        //
        // WHY THE CHEAP BYTE TEST IS SOUND, which is the part worth checking rather than
        // assuming. The threshold is compared further down against the REMOVABLE bytes, which
        // are a part of the log and so can never exceed its length. `log_len_bytes` sums the
        // on-disk length of every piece, and `bytes_before` below is that same sum taken by
        // `gate_summary`. A log shorter than the threshold therefore cannot hold that many
        // removable bytes, and this test declines exactly the logs the later one would.
        // Do NOT reintroduce a second way of measuring this log.
        //
        // ONLY TWO CONDITIONS SKIP, deliberately. `dry_run` does NOT: a dry run exists to report
        // what a real round WOULD do, so it still pays for the numbers it was asked for. Nor does
        // an unsafe WAL/index frontier: those counts are the diagnosis for why the frontier is
        // stuck. The two below are the cases where nobody is asking for a number -- the feature is
        // off, or the log is too small to be worth collecting.
        let quick_bytes = if periodic {
            self.index_log_store.log_len_bytes_unflushed(request.shard_id)
        } else {
            self.index_log_store.log_len_bytes(request.shard_id)
        };
        let quick_threshold_missed = request.index_gc_index_log_bytes_threshold != 0
            && quick_bytes < request.index_gc_index_log_bytes_threshold;
        let quick_skip_reason = if !request.enable_index_gc {
            "index GC disabled"
        } else if quick_threshold_missed {
            "index-log byte threshold not reached"
        } else {
            ""
        };
        let skip = |reason: &str| StorageIndexGcReport {
            shard_id: request.shard_id,
            enabled: request.enable_index_gc,
            bytes_threshold: request.index_gc_index_log_bytes_threshold,
            usage_ratio_trigger_basis_points: request.index_gc_usage_ratio_trigger_basis_points,
            max_entries_per_round: request.index_gc_max_entries_per_round,
            // Not computed: the reclaim plan that names it is built only past this exit.
            retain_from_index_log_sequence: None,
            bytes_before: quick_bytes,
            bytes_after: quick_bytes,
            threshold_triggered: !quick_threshold_missed,
            skipped_reason: reason.to_string(),
            ..StorageIndexGcReport::default()
        };
        if !quick_skip_reason.is_empty() {
            return skip(quick_skip_reason);
        }
        // PAST THE CHEAP EXITS, so the floor is needed: take (or borrow) the reclaim plan once.
        // `None` is a floor nobody can name without walking the shard, and this round declines
        // rather than walk it (see `apply_periodic_index_gc_timed`).
        let Some(wal_plan) = wal_plan_of() else {
            return skip(INDEX_GC_FLOOR_NOT_KNOWN);
        };
        let wal_plan: &StorageWalReclaimPlan = &wal_plan;

        // THE RATIO, WITHOUT READING THE LOG.
        //
        // This used to be `scan(0, u64::MAX, u64::MAX)` -- the whole log into a vector -- followed
        // by a decode of every record to count the ones below the floor. #1634 made reclaim itself
        // cost what it REMOVES by unlinking whole pieces and deciding from their names, and left
        // this behind: the round still decoded every record to decide whether to call it, so the
        // cost moved from the collector to the gate and the round stayed O(log size).
        //
        // `gate_summary` asks the same question of the same pieces. A sealed piece's name carries
        // `start` and `end`, sequences have no holes, so it holds `end - start` records and
        // `min(end, floor) - start` of them are removable -- the identical arithmetic
        // `drop_covered_index_segments` reports its removals with, which is why the gate and the
        // collector cannot now disagree about a piece. Only the piece being WRITTEN is opened, and
        // it is at most the rolling threshold.
        //
        // `bytes_before` is now the log's on-disk length rather than the sum of the record frames
        // the scan handed back. Those are the same number for an intact log -- the file IS the
        // concatenation of the frames -- and the on-disk length is already what
        // `IndexLogGcReport::bytes_before` reports, so the two halves of a round's report now
        // measure the log the same way instead of two ways that happen to agree.
        let gate = if periodic {
            use crate::index_log::PressureStep;
            let Some(publication) = self.checkpoint_publications.current_catalog_prefix(request.shard_id)
            else { return skip("Index pressure has no publication lifetime"); };
            match self.index_log_store.periodic_pressure_step(publication.authority,
                wal_plan.retain_from_index_log_sequence, request.index_gc_max_entries_per_round) {
                Ok(PressureStep::Ready(summary)) => summary,
                Ok(PressureStep::Pending { physical_frames }) => {
                    let mut report = skip("Index pressure preparation pending");
                    report.index_preparation_frames = physical_frames;
                    return report;
                }
                Ok(PressureStep::Failed { physical_frames, error }) => {
                    tracing::warn!(shard_id = request.shard_id, %error, "Index pressure preparation failed");
                    let mut report = skip("Index pressure preparation failed");
                    report.index_preparation_frames = physical_frames;
                    return report;
                }
                Ok(PressureStep::Busy) => return skip("Index pressure preparation busy"),
                Ok(PressureStep::Stale { physical_frames }) => {
                    let mut report = skip("Index pressure preparation stale");
                    report.index_preparation_frames = physical_frames;
                    return report;
                }
                Ok(PressureStep::Blocked) => return skip("Index pressure preparation blocked"),
                Err(error) => {
                    tracing::warn!(shard_id = request.shard_id, %error, "Index pressure preparation failed");
                    return skip("Index pressure preparation failed");
                }
            }
        } else {
            self.index_log_store
                .gate_summary(request.shard_id, wal_plan.retain_from_index_log_sequence)
        };
        let records_before = gate.records;
        let bytes_before = gate.bytes;
        let removable_bytes_before = gate.removable_bytes;
        let removable_records_before_budget = gate.removable_records;
        // THE TRIGGER WEIGHS LIVE ITEMS, NOT THE BYTES BELOW THE FLOOR.
        //
        // Live bytes are the shard's live index items at the average size an item has taken in the
        // log; garbage is the rest of the log. The round collects when the live share is at most
        // the trigger AND the garbage reaches the byte threshold.
        //
        // This was the share of the log's bytes below the retain floor. A dump writes its own
        // records ABOVE the floor, so a log whose every key was written and then dumped once --
        // half of it superseded -- read about 82% live, and with no second dump to supersede the
        // first it never collected. The floor still bounds what a round may REMOVE; this decides
        // only whether a round runs.
        //
        // One pass over the shard's buckets for the live count, and only here: past the byte
        // exit and the floor exit, so a log under the threshold pays nothing for it.
        let live_items = self.shards.with_state(request.shard_id, |shard| {
            shard.map(|shard| shard.index_live_item_count()).unwrap_or(0)
        });
        let share = crate::index_log::live_share(
            self.index_log_store.appended_item_totals(request.shard_id),
            live_items,
            bytes_before,
            request.index_gc_usage_ratio_trigger_basis_points,
            request.index_gc_index_log_bytes_threshold,
        );
        let (usage_ratio_basis_points, threshold_triggered, usage_ratio_triggered) =
            (share.live_basis_points, share.bytes_triggered, share.share_triggered);
        #[cfg(test)]
        let (usage_ratio_basis_points, threshold_triggered, usage_ratio_triggered) =
            if PLANT_INDEX_GATE_WEIGHS_BYTES_BELOW_THE_FLOOR.load(std::sync::atomic::Ordering::SeqCst) {
                (
                    live_share_basis_points(removable_bytes_before, bytes_before),
                    request.index_gc_index_log_bytes_threshold == 0
                        || removable_bytes_before >= request.index_gc_index_log_bytes_threshold,
                    live_share_at_most(
                        removable_bytes_before,
                        bytes_before,
                        request.index_gc_usage_ratio_trigger_basis_points,
                    ),
                )
            } else {
                (usage_ratio_basis_points, threshold_triggered, usage_ratio_triggered)
            };
        // THE GATE DECIDES FIRST. The byte threshold and the live share are read off maintained
        // totals; a round they decline is over before anything else is asked. The commit check
        // behind them may build a whole lifecycle plan, so on a log over the floor that the gate
        // declines -- the steady state of a busy shard -- it built one every round to report a
        // reason it then did not use. Its cheap half (this round's dump committed buckets) is still
        // read first.
        let triggered = threshold_triggered && usage_ratio_triggered;
        let dirty_buckets_committed_before_truncate = lifecycle_report
            .and_then(|report| report.dump_manifest.as_ref())
            .map(|manifest| !manifest.bucket_ids.is_empty())
            .unwrap_or(false)
            || (triggered && plan_selects_no_dump());
        let safe_to_truncate = wal_plan.safe_to_reclaim
            && removable_records_before_budget > 0
            && (!request.index_gc_commit_dirty_buckets_before_truncation
                || dirty_buckets_committed_before_truncate);
        let should_apply = request.enable_index_gc
            && !request.dry_run
            && safe_to_truncate
            && threshold_triggered
            && usage_ratio_triggered;
        use crate::index_log::CatalogPrefixStep;
        let bounded = (should_apply && periodic)
            .then(|| self.start_periodic_index_prefix(wal_plan, request.index_gc_max_entries_per_round));
        let mut bounded_applied = false;
        let mut bounded_reason = None;
        let mut active_validation_frames = 0;
        let gc = match bounded {
            Some(Ok(Some(CatalogPrefixStep::Active(step)))) => {
                use crate::index_log::ActiveValidationStep as Step;
                match step {
                    Step::Pending { physical_frames } => {
                        active_validation_frames = physical_frames;
                        bounded_reason = Some("active Index validation pending");
                        None
                    }
                    Step::Complete { physical_frames, report } => {
                        active_validation_frames = physical_frames;
                        bounded_applied = true;
                        Some(report)
                    }
                    Step::Busy => { bounded_reason = Some("active Index validation busy"); None }
                    Step::Stale | Step::Blocked => {
                        bounded_reason = Some("active Index validation has no current retirement proof"); None
                    }
                }
            }
            Some(Ok(Some(CatalogPrefixStep::Removed(report)))) => {
                bounded_applied = true;
                Some(report)
            }
            Some(Ok(Some(CatalogPrefixStep::Pending))) => {
                bounded_reason = Some("covered sealed prefix continuation pending");
                None
            }
            Some(Ok(Some(CatalogPrefixStep::Pinned))) => {
                bounded_reason = Some("covered sealed prefix retained for a follower or snapshot");
                None
            }
            Some(Ok(Some(CatalogPrefixStep::Blocked | CatalogPrefixStep::Stale
                | CatalogPrefixStep::NeedsRelocationProof))) => {
                bounded_reason = Some("covered sealed prefix has no current retirement proof");
                None
            }
            Some(Err(error)) => {
                tracing::warn!(shard_id = request.shard_id, %error, "periodic Index prefix failed");
                None
            }
            None | Some(Ok(None | Some(CatalogPrefixStep::Ineligible))) if should_apply => {
                if periodic {
                    bounded_reason = Some("active Index validation awaits a complete base publication");
                    None
                } else {
                    self.index_log_store.gc_before_sequence_limited(
                        request.shard_id,
                        wal_plan.retain_from_index_log_sequence,
                        request.index_gc_max_entries_per_round,
                    ).ok()
                }
            }
            _ => None,
        };
        let bytes_after = gc
            .as_ref()
            .map(|report| report.bytes_after)
            .unwrap_or(bytes_before);
        let records_after = gc
            .as_ref()
            .map(|report| if bounded_applied {
                records_before.saturating_sub(report.records_removed)
            } else {
                report.records_after
            })
            .unwrap_or(records_before);
        let skipped_reason = if !request.enable_index_gc {
            "index GC disabled"
        } else if request.dry_run {
            "dry_run"
        } else if !wal_plan.safe_to_reclaim {
            "durable WAL/index frontier not safe"
        } else if removable_records_before_budget == 0 {
            "no reclaimable index-log entries"
        } else if !threshold_triggered {
            "index-log byte threshold not reached"
        } else if !usage_ratio_triggered {
            "index-log live share above the usage trigger"
        } else if request.index_gc_commit_dirty_buckets_before_truncation
            && !dirty_buckets_committed_before_truncate
        {
            "dirty slots not committed before truncation"
        } else if let Some(reason) = bounded_reason {
            reason
        } else if gc.is_none() {
            "index-log truncation failed"
        } else {
            ""
        }
        .to_string();
        StorageIndexGcReport {
            index_preparation_frames: 0,
            active_validation_frames,
            shard_id: request.shard_id,
            enabled: request.enable_index_gc,
            applied: gc
                .as_ref()
                .map(|report| report.records_removed > 0)
                .unwrap_or(false),
            dirty_buckets_committed_before_truncate,
            bytes_threshold: request.index_gc_index_log_bytes_threshold,
            usage_ratio_trigger_basis_points: request.index_gc_usage_ratio_trigger_basis_points,
            usage_ratio_basis_points,
            max_entries_per_round: request.index_gc_max_entries_per_round,
            retain_from_index_log_sequence: Some(wal_plan.retain_from_index_log_sequence),
            records_before,
            records_after,
            records_removed: gc
                .as_ref()
                .map(|report| report.records_removed)
                .unwrap_or_default(),
            removable_records_before_budget,
            budget_exhausted: gc
                .as_ref()
                .map(|report| report.budget_exhausted)
                .unwrap_or(false),
            bytes_before,
            removable_bytes_before,
            bytes_after,
            threshold_triggered,
            usage_ratio_triggered,
            safe_to_truncate,
            skipped_reason,
        }
    }

    pub(crate) fn periodic_index_pressure_pending(&self, shard: ShardId) -> bool {
        self.checkpoint_publications.current_catalog_prefix(shard)
            .is_some_and(|publication| publication.authority.pressure_pending())
    }

    /// Pick victims with a bounded sampled scan instead of enumerating every bucket.
    ///
    /// Reads recency and eligibility straight off the bucket index -- the same signals the full
    /// scan derives, but without materializing every live block -- and computes byte totals only
    /// for the buckets actually chosen, which is at most `batch_limit` of them.
    ///
    /// UNDER A READ GUARD. The sampler's cursor and pool are this shard incarnation's own, held on
    /// its registry owner behind their own mutex, so selection mutates nothing the shard guard
    /// protects. The sampler mutex is taken FIRST and the read guard second; the same guard also
    /// reads what the round's dump decision needs about each victim (see [`EvictionSelection`]).
    pub(super) fn sampled_eviction_victims(
        &self,
        shard_id: ShardId,
        batch_limit: usize,
        cache_by_bucket: &BTreeMap<u32, crate::StorageCacheBucketSummary>,
    ) -> EvictionSelection {
        use super::eviction_sampler::{select_victims, BucketSample, BucketSource, ScanResult};

        /// Bucket-index-backed source. Scanning ranges over the ordered map from the cursor, so
        /// a pass touches only the window it is budgeted for.
        struct IndexSource<'a> {
            buckets: &'a super::state::BucketMap,
            recency: &'a std::collections::HashMap<u32, u64>,
        }

        impl<'a> IndexSource<'a> {
            fn sample(&self, routing_bucket: u32, bucket: &super::state::BucketNode) -> BucketSample {
                BucketSample {
                    routing_bucket,
                    // Evicting a bucket only frees something if it is resident and still holds
                    // live objects, which is the same eligibility the full scan applies via its
                    // weight filter.
                    eligible: bucket.in_memory()
                        && !bucket.deleted()
                        && !bucket.object_index.is_empty(),
                    last_used_ms: self.recency.get(&routing_bucket).copied().unwrap_or(0),
                }
            }
        }

        impl<'a> BucketSource for IndexSource<'a> {
            fn bucket_count(&self) -> usize {
                self.buckets.len()
            }

            fn scan(
                &self,
                cursor: Option<u32>,
                budget: usize,
                visit: &mut dyn FnMut(&BucketSample) -> bool,
            ) -> ScanResult {
                if self.buckets.is_empty() || budget == 0 {
                    return ScanResult::default();
                }
                let mut scanned = 0usize;
                let mut wrapped = false;
                let mut next_cursor = None;
                let mut keep_going = true;

                let start = cursor.unwrap_or(0);
                // Two ranges rather than one, so the scan wraps past the end of the bucket space
                // back to the beginning without materializing the map.
                for pass in 0..2 {
                    let iter: Box<dyn Iterator<Item = (&u32, &super::state::BucketNode)>> =
                        if pass == 0 {
                            Box::new(self.buckets.range(start..))
                        } else {
                            wrapped = true;
                            Box::new(self.buckets.range(..start))
                        };
                    for (routing_bucket, bucket) in iter {
                        if scanned >= budget || !keep_going || scanned >= self.buckets.len() {
                            next_cursor = Some(*routing_bucket);
                            break;
                        }
                        let sample = self.sample(*routing_bucket, bucket);
                        scanned += 1;
                        keep_going = visit(&sample);
                        next_cursor = Some(routing_bucket.saturating_add(1));
                    }
                    if scanned >= budget || !keep_going || scanned >= self.buckets.len() {
                        break;
                    }
                }

                ScanResult {
                    scanned,
                    // Covering the whole store restarts from the top next pass.
                    next_cursor: if scanned >= self.buckets.len() {
                        None
                    } else {
                        next_cursor
                    },
                    wrapped,
                }
            }

            fn lookup(&self, routing_bucket: u32) -> Option<BucketSample> {
                self.buckets
                    .get(&routing_bucket)
                    .map(|bucket| self.sample(routing_bucket, bucket))
            }
        }

        let config = super::evict_sampler_config();
        // Read BEFORE the guard, because it is a clock and not shard state. The sampler compares
        // it with the recency stamps `bucket_recency` carries, which are taken from the same
        // `now_ms()` on the write and read paths, so the two are the same scale by construction.
        let now = now_ms();
        let Some(owner) = self.shards.handle(shard_id) else {
            return EvictionSelection::default();
        };
        // LOCK ORDER: the sampler mutex FIRST, then the shard READ guard, and the sampler is never
        // taken under a shard write guard. Both belong to the same incarnation because both are
        // reached through the one `owner` handle: a reload between the lookup and the guard reads
        // `None` below instead of selecting from a replacement with a retired sampler.
        let mut sampler = owner.lock_evict_sampler();
        let selection = self.shards.with_handle_state(&owner, |shard| {
            let Some(shard) = shard else {
                return EvictionSelection::default();
            };
            #[cfg(test)]
            {
                EVICTION_SELECTION_READ_GUARDS.with(|count| count.set(count.get() + 1));
                if super::shard_write_guard::held() {
                    EVICTION_SELECTION_UNDER_WRITE_GUARD.with(|count| count.set(count.get() + 1));
                }
            }
            let selected = {
                let source = IndexSource {
                    buckets: &shard.bucket_index.bucket_map,
                    recency: &shard.bucket_recency,
                };
                // THE CLOCK IS AN ARGUMENT, not a call inside the sampler. The sampler decides
                // whether a candidate has been used since the previous pass, which is a comparison
                // against a stamp this engine produced; passing the stamp in is what lets the
                // module's own fixtures state a recency history instead of racing a wall clock.
                let outcome = select_victims(&mut *sampler, config, batch_limit, source, now);
                // CHARGED HERE, which is the only place the pass's own count exists: the outcome is
                // consumed for its victims and nothing else survives this scope.
                EVICTION_SAMPLER_BUCKETS_SCANNED
                    .fetch_add(outcome.scanned as u64, std::sync::atomic::Ordering::Relaxed);
                outcome.victims
            };

            // Byte totals for the chosen buckets only. Bounded by batch_limit, not by store size.
            let victims: Vec<StorageEvictionVictim> = selected
                .into_iter()
                .filter_map(|routing_bucket| {
                    let bucket = shard.bucket_index.bucket_map.get(&routing_bucket)?;
                    let mut logical_bytes = 0u64;
                    let mut physical_bytes = 0u64;
                    let mut dirty_object_count = 0u64;
                    for block in bucket.block_index.values() {
                        if block.deleted() {
                            continue;
                        }
                        logical_bytes = logical_bytes.saturating_add(block.address.length());
                        physical_bytes = physical_bytes.saturating_add(block.address.length());
                        if block.dirty() {
                            dirty_object_count = dirty_object_count.saturating_add(1);
                        }
                    }
                    let cache = cache_by_bucket.get(&routing_bucket);
                    let cache_memory_bytes = cache.map(|cache| cache.memory_bytes).unwrap_or_default();
                    let cache_disk_bytes = cache.map(|cache| cache.disk_bytes).unwrap_or_default();
                    Some(StorageEvictionVictim {
                        routing_bucket,
                        object_count: bucket.object_index.object_count() as u64,
                        logical_bytes,
                        physical_bytes,
                        cache_memory_bytes,
                        cache_disk_bytes,
                        dirty_object_count,
                        weight: cache_memory_bytes
                            .saturating_mul(4)
                            .saturating_add(cache_disk_bytes.saturating_mul(2))
                            .saturating_add(physical_bytes)
                            .saturating_add(dirty_object_count.saturating_mul(1024)),
                        last_touched_ms: shard
                            .bucket_recency
                            .get(&routing_bucket)
                            .copied()
                            .unwrap_or(0),
                    })
                })
                .collect();
            EvictionSelection::with_dump_facts(shard, victims)
        });
        drop(sampler);
        selection
    }

    /// Dump and release a shard's resident block lists when THAT SHARD'S OWN index exceeds a bound.
    ///
    /// # WHY THIS EXISTS BESIDE `apply_storage_eviction`, AND WHAT MOVED
    ///
    /// It exists because that gate could not express a per-shard bound. Its signal was four
    /// PROCESS-WIDE cache terms -- memory, disk, writeback bytes and writeback depth, all off
    /// `MultiLayerCache::stats()` -- plus one per-shard index term, so a ten-key shard's gate read
    /// 1,745,200 B of which 1,744,000 B was an eight-thousand-key shard's cache
    /// (`the_evict_gates_cache_terms_are_process_wide_not_per_shard`). This call was the narrowing,
    /// reached only from `run_storage_manager_cycle`.
    ///
    /// THAT PREMISE IS RETIRED: `apply_storage_eviction`'s own gate now reads
    /// `bucket_index_resident_bytes(shard_id)` and nothing else, so the wide stage is a per-shard
    /// bound too and `the_evict_gate_reads_only_this_shards_own_bytes` is the gate on it. The two
    /// gates read the SAME quantity.
    ///
    /// WHAT THIS STILL ADDS, and it is only this: a separate knob and a distinct `mode` string,
    /// gated on itself rather than on `enable_evict`, for the on-demand cycle.
    ///
    /// # IT DOES NOT DECIDE TWICE
    ///
    /// Once the per-shard bound is exceeded the handoff passes `memory_pressure_threshold = 0`, so
    /// the inner gate cannot refuse what this shard's own bytes already accepted. Passing the bound
    /// through would make the same comparison twice and report the second one.
    ///
    /// A limit of 0 means DISABLED and returns without walking anything, so this is free to call on
    /// a deployment that has not set a bound.
    pub fn apply_index_resident_bound(
        &self,
        shard_id: ShardId,
        index_resident_limit_bytes: u64,
        batch_limit: usize,
    ) -> StorageEvictionReport {
        if index_resident_limit_bytes == 0 {
            return StorageEvictionReport {
                shard_id,
                mode: "index_resident_bound".to_string(),
                memory_pressure_threshold: index_resident_limit_bytes,
                batch_limit,
                skipped_reason: "index_resident_bound_disabled".to_string(),
                ..StorageEvictionReport::default()
            };
        }
        let resident_before = self.bucket_index_resident_bytes(shard_id);
        if resident_before <= index_resident_limit_bytes {
            return StorageEvictionReport {
                shard_id,
                mode: "index_resident_bound".to_string(),
                pressure_before: resident_before,
                pressure_after: resident_before,
                bucket_index_bytes_before: resident_before,
                bucket_index_bytes_after: resident_before,
                memory_pressure_threshold: index_resident_limit_bytes,
                batch_limit,
                skipped_reason: "index_resident_below_bound".to_string(),
                ..StorageEvictionReport::default()
            };
        }
        let mut report = self.apply_storage_eviction(shard_id, 0, batch_limit, true, false);
        report.mode = "index_resident_bound".to_string();
        report.pressure_before = resident_before;
        report.pressure_after = self.bucket_index_resident_bytes(shard_id);
        report.memory_pressure_threshold = index_resident_limit_bytes;
        report
    }

    /// Drop this shard's cached blocks and nothing else.
    ///
    /// The cache holds copies: every block it serves is also in the shard's resident index or its
    /// slab, and every write is in the write-ahead log whether or not its bucket has been dumped.
    /// Invalidating it therefore needs no dump first and no lifecycle plan, which walks the shard
    /// to say what it would dump. Returns (memory entries removed, disk bytes removed).
    pub fn invalidate_shard_cache(&self, shard_id: ShardId) -> (usize, u64) {
        self.cache
            .invalidate_shard(shard_id)
            .map(|report| (report.memory_entries_removed, report.disk_bytes_removed))
            .unwrap_or_default()
    }

    /// Capture live string addresses under the shard lock, then resolve sizes
    /// and keep a bounded set of the least recently used keys.
    pub(crate) fn plan_cache_reclamation(
        &self,
        shard_id: ShardId,
        limit: usize,
    ) -> Option<(u64, Vec<(String, u64)>)> {
        let observed_at = now_ms();
        if limit != 0 {
            self.fold_fast_read_recency_for_shard(shard_id);
        }
        let records = self.shards.with_state(shard_id, |shard| {
            let shard = shard?;
            let (start, end) = shard.routing_range();
            let expiry = shard.expires_at_ms();
            let records = shard
                .strings()
                .iter()
                .filter(|(key, _)| {
                    expiry.get(key.as_ref()).is_none_or(|deadline| *deadline > observed_at)
                })
                .map(|(key, slot)| {
                    let bucket = super::block_routing_bucket(key, start, end);
                    let recency = shard.bucket_recency.get(&bucket).copied().unwrap_or_default();
                    (key.clone(), slot.address(), bucket, recency)
                })
                .collect::<Vec<_>>();
            Some(records)
        })?;
        let mut bytes = 0_u64;
        let mut coldest = std::collections::BinaryHeap::new();
        for (key, address, bucket, recency) in records {
            let length = if address.block_slab_id() == super::HOT_BLOCK_SLAB_ID {
                address.length()
            } else if let Some(length) = self.block_store.local_block_payload_length(&address) {
                length
            } else {
                super::read_string_length(
                    &self.cache.for_shard(shard_id), &self.block_store, shard_id, &address, &key, bucket,
                )? as u64
            };
            bytes = bytes.checked_add(length)?;
            if limit != 0 && length != 0 {
                let candidate = (recency, key, length);
                if coldest.len() < limit {
                    coldest.push(candidate);
                } else if let Some(mut newest) = coldest.peek_mut() {
                    if candidate < *newest {
                        *newest = candidate;
                    }
                }
            }
        }
        let victims = coldest
            .into_sorted_vec()
            .into_iter()
            .map(|(_, key, length)| (key.to_string(), length))
            .collect();
        Some((bytes, victims))
    }

    pub fn apply_storage_eviction(
        &self,
        shard_id: ShardId,
        memory_pressure_threshold: u64,
        batch_limit: usize,
        dump_before_evict: bool,
        delete_drop: bool,
    ) -> StorageEvictionReport {
        // THE SIGNAL, AND IT IS THIS SHARD'S. One term, `bucket_index_resident_bytes(shard_id)`,
        // and that is the whole input.
        //
        // WHAT IT USED TO BE AND WHY THAT COULD NOT BE GATED ON. The input was four cache terms --
        // memory, disk, writeback bytes, writeback depth, all off `MultiLayerCache::stats()`, which
        // folds every cache partition and takes no shard argument -- plus this one per-shard index
        // term. So a shard's gate read mostly OTHER shards' bytes. Measured on two shards, one
        // holding 8,000 keys and one holding ten, with the cache warmed from the big shard only:
        // the ten-key shard's gate read 1,745,200 B of which 1,744,000 B -- 99.93% -- was the other
        // shard's cache, against 1,200 B of its own index. A threshold low enough to fire on a fat
        // index therefore also fired on an idle shard sharing the process, and one high enough to
        // spare the idle shard had its trigger point set by shards it was not deciding about.
        // `the_evict_gates_cache_terms_are_process_wide_not_per_shard` is where that is measured;
        // `the_evict_gate_reads_only_this_shards_own_bytes` is the gate on the narrowing.
        //
        // WHY THE INDEX TERM IS THE RIGHT ONE TO KEEP, rather than the cheapest to keep: it is the
        // only term the release below can actually reduce. A gate whose input the actuator cannot
        // move is a klaxon, not a gate -- `cooldown` (`pressure_after >= pressure_before`) is
        // derived from this number and feeds the loop's `made_progress`, so with the cache terms in
        // it a round could read "no progress" because an unrelated shard's cache grew while this
        // shard's index fell.
        //
        // AND THE PER-SHARD CACHE BYTES ARE NOT AVAILABLE TO PUT HERE INSTEAD. `matrixcache` keeps
        // `memory_bytes` per cache partition; its only per-shard view is `entries_for_shard`, whose
        // cost is precisely what `the_declining_gate_pays_no_cache_listing` exists to keep out of a
        // declining round. So the choice is this term or a contaminated one, not this term or a
        // narrower cache term.
        //
        // NO `cache.stats()` CALL HERE AT ALL NOW, which it had even before it stopped taking the
        // whole inspection report: the aggregate counters are not gate input any more, so the
        // declining round does not read them. The cache summaries are still built AFTER the gate
        // opens, where they are actually used.
        let bucket_index_bytes_before = self.bucket_index_resident_bytes(shard_id);
        let pressure_before = bucket_index_bytes_before;
        if memory_pressure_threshold != 0 && pressure_before <= memory_pressure_threshold {
            return StorageEvictionReport {
                shard_id,
                mode: if delete_drop {
                    "delete_drop"
                } else {
                    "evict_cache"
                }
                .to_string(),
                pressure_before,
                pressure_after: pressure_before,
                bucket_index_bytes_before,
                bucket_index_bytes_after: bucket_index_bytes_before,
                memory_pressure_threshold,
                batch_limit,
                dump_before_evict,
                skipped_reason: "memory_pressure_below_threshold".to_string(),
                ..StorageEvictionReport::default()
            };
        }
        // Recency does not contribute to resident index bytes. A declined gate need not fold it;
        // an admitted round must fold this owner before ranking, without waiting on peer owners.
        self.fold_fast_read_recency_for_shard(shard_id);
        // SELECT, under a READ guard (the sampled arm's one guard reads the dump facts too).
        let EvictionSelection { victims, dirty_nodes, inline_only } = if self
            .evict_sampled_lru
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            // Index eviction leaves the independently budgeted page cache resident. Only
            // explicit deletion needs cache-removal estimates after residency/recency sampling.
            let mut selection = self.sampled_eviction_victims(shard_id, batch_limit, &BTreeMap::new());
            let cache_by_bucket = if delete_drop {
                let buckets = selection.victims.iter().map(|victim| victim.routing_bucket).collect();
                self.storage_cache_summaries_for_buckets(shard_id, &buckets)
            } else {
                BTreeMap::new()
            };
            for victim in &mut selection.victims {
                if let Some(cache) = cache_by_bucket.get(&victim.routing_bucket) {
                    victim.cache_memory_bytes = cache.memory_bytes;
                    victim.cache_disk_bytes = cache.disk_bytes;
                }
                victim.weight = victim.cache_memory_bytes.saturating_mul(4)
                    .saturating_add(victim.cache_disk_bytes.saturating_mul(2))
                    .saturating_add(victim.physical_bytes)
                    .saturating_add(victim.dirty_object_count.saturating_mul(1024));
            }
            selection
        } else {
            let cache_by_bucket = self.storage_cache_inspection_report(shard_id)
                .bucket_summaries.into_iter()
                .map(|summary| (summary.routing_bucket, summary)).collect::<BTreeMap<_, _>>();
            // BUILT IN THE ARM THAT READS IT. This clone used to be taken before the branch, and
            // the sampled arm never touched it: a whole-store copy on the way into the one
            // selection path written to avoid whole-store work. `EVICTION_RECENCY_ENTRIES_CLONED`
            // is what says which arm pays it.
            let recency_by_bucket = self.shards.with_state(shard_id, |shard| {
                let recency = shard
                    .map(|shard| shard.bucket_recency.clone())
                    .unwrap_or_default();
                EVICTION_RECENCY_ENTRIES_CLONED.fetch_add(
                    recency.len() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                recency
            });
            // THE SAME QUANTITY THE SAMPLED ARM USES, read in the same borrow as the recency above
            // rather than taken from the summary.
            //
            // The summary's `dirty_object_count` counts distinct OBJECTS from the object-keyed
            // dirty index; the sampled arm counts BLOCKS whose own `dirty` bit is set. They are not
            // the same number once an object spans more than one block, and both were being written
            // into the same field of the same struct and multiplied by 1024 into the same weight.
            // Measured on a fixture with one six-block object: the sampled arm ranked that bucket at
            // 7,176 and this arm at 2,056 -- 3.5x apart in a sort key, decided only by
            // `evict_sampled_lru`. Twelve single-block buckets in the same fixture agreed exactly,
            // which is why a fixture without a multi-block object cannot see this.
            //
            // Blocks is the right quantity here and not merely the shipped one: the weight is a
            // byte estimate added to `physical_bytes`, so it should track the bytes a dump would
            // write, which blocks do and distinct objects do not.
            // `the_two_eviction_arms_must_agree_on_what_the_dirty_count_means` is the gate.
            let dirty_blocks_by_bucket: std::collections::HashMap<u32, u64> = self.shards.with_state(shard_id, |shard| {
                shard
                    .map(|shard| {
                        shard
                            .bucket_index
                            .bucket_map
                            .iter()
                            .map(|(routing_bucket, bucket)| {
                                let dirty = bucket
                                    .block_index
                                    .values()
                                    .filter(|block| !block.deleted() && block.dirty())
                                    .count() as u64;
                                (*routing_bucket, dirty)
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            });
            let mut victims = self
                .bucket_storage_summaries(shard_id)
                .into_iter()
                .map(|summary| {
                    let cache = cache_by_bucket.get(&summary.routing_bucket);
                    let cache_memory_bytes =
                        cache.map(|cache| cache.memory_bytes).unwrap_or_default();
                    let cache_disk_bytes = cache.map(|cache| cache.disk_bytes).unwrap_or_default();
                    // Absent means the bucket holds no node, which holds no dirty block either, so
                    // zero is the answer and not a fallback.
                    let dirty_blocks = dirty_blocks_by_bucket
                        .get(&summary.routing_bucket)
                        .copied()
                        .unwrap_or(0);
                    StorageEvictionVictim {
                        routing_bucket: summary.routing_bucket,
                        object_count: summary.object_count,
                        logical_bytes: summary.logical_bytes,
                        physical_bytes: summary.physical_bytes,
                        cache_memory_bytes,
                        cache_disk_bytes,
                        dirty_object_count: dirty_blocks,
                        weight: cache_memory_bytes
                            .saturating_mul(4)
                            .saturating_add(cache_disk_bytes.saturating_mul(2))
                            .saturating_add(summary.physical_bytes)
                            .saturating_add(dirty_blocks.saturating_mul(1024)),
                        last_touched_ms: recency_by_bucket
                            .get(&summary.routing_bucket)
                            .copied()
                            .unwrap_or(0),
                    }
                })
                .filter(|victim| victim.weight > 0)
                .collect::<Vec<_>>();
            // The LRU policy sorts candidates by last-used time, then evicts
            // least-recently-used buckets first. Never-touched buckets (last_touched_ms ==
            // 0) are coldest and go first; ties fall back to the heavier bucket, then the
            // lower routing_bucket for determinism.
            victims.sort_by(|left, right| {
                left.last_touched_ms
                    .cmp(&right.last_touched_ms)
                    .then_with(|| right.weight.cmp(&left.weight))
                    .then_with(|| left.routing_bucket.cmp(&right.routing_bucket))
            });
            if batch_limit > 0 && victims.len() > batch_limit {
                victims.truncate(batch_limit);
            }
            // The sampled arm reads these facts inside its one selection guard; this arm's
            // selection is spread over several reads already, so it takes one more, a READ.
            if victims.is_empty() {
                EvictionSelection::default()
            } else {
                self.shards.with_state(shard_id, |shard| match shard {
                    Some(shard) => EvictionSelection::with_dump_facts(shard, victims),
                    None => EvictionSelection { victims, ..EvictionSelection::default() },
                })
            }
        };
        // DUMP, outside every shard guard (the dump takes its own). A victim is dumped when it is
        // dirty and the inline pass below would not release it anyway.
        //
        // A VICTIM IS DUMPED WHEN ITS BUCKET IS DIRTY, NOT ONLY WHEN ONE OF ITS BLOCKS IS. The
        // release refuses a dirty BUCKET (`BucketDirty`), and a bucket can be dirty while every
        // block it holds is clean -- a durable write leaves its blocks clean and the bucket dirty
        // until a dump captures it. Asking the blocks alone skipped exactly those victims: no dump
        // ran, the bucket stayed dirty, and the release that follows refused it, so the round
        // released nothing however many times it ran. The node's flag is the term the release
        // reads, so it is the term that decides the dump.
        //
        // AN INLINE-ONLY VICTIM IS NOT DUMPED: the inline pass releases it dirty, keeping its values
        // resident. That holds only when the inline pass runs, so a `delete_drop` round, which runs
        // no release, still dumps every dirty victim.
        let mut dump_manifest_ids = Vec::new();
        let mut dumped = false;
        if dump_before_evict {
            let dirty_buckets = victims
                .iter()
                .filter(|victim| {
                    (victim.dirty_object_count > 0 || dirty_nodes.contains(&victim.routing_bucket))
                        && (delete_drop || !inline_only.contains(&victim.routing_bucket))
                })
                .map(|victim| victim.routing_bucket)
                .collect::<Vec<_>>();
            if !dirty_buckets.is_empty() {
                if let Ok(manifest) = self.create_bucket_dump_manifest_and_clear(shard_id, dirty_buckets, false) {
                    dump_manifest_ids.push(manifest.manifest_id.clone());
                    dumped = true;
                }
            }
        }
        let mut cache_entries_removed = 0usize;
        let mut cache_disk_bytes_removed = 0u64;
        if delete_drop {
            let victim_buckets = victims.iter().map(|victim| victim.routing_bucket).collect::<Vec<_>>();
            if let Ok(report) = self.cache.invalidate_slots(shard_id, &victim_buckets) {
                cache_entries_removed = report.memory_entries_removed;
                cache_disk_bytes_removed = report.disk_bytes_removed;
            }
        }
        // RELEASE, in ONE shard write window. Release derived index state, not cached block
        // values. The cache owns its own capacity policy; retaining a block does not prevent the
        // bucket from becoming cold. Destructive deletion instead invalidates cached blocks above
        // and removes the records below.
        let mut release = storage_bucket_internals::BucketReleaseOutcome::default();
        if !delete_drop && !victims.is_empty() {
            let all_candidates = victims.iter().map(|victim| victim.routing_bucket).collect::<Vec<_>>();
            let mut retired = storage_bucket_internals::RetiredBucketIndexes::with_capacity(all_candidates.len());
            // ONE COUNTED, CAPPED HOLD PER `EVICTION_RELEASE_BUCKETS_PER_HOLD` CANDIDATES. At the
            // shipped batch of 10 that is one hold, as before; an unbounded batch (a limit of 0)
            // takes several instead of one hold over every victim.
            for candidates in all_candidates.chunks(EVICTION_RELEASE_BUCKETS_PER_HOLD) {
            let chunk = self.shards.with_state_mut_capped(shard_id, "evict_release", |shard, visited| {
                let mut release = storage_bucket_internals::BucketReleaseOutcome::default();
                let Some(shard) = shard else {
                    return release;
                };
                visited.add(candidates.len() as u64);
                #[cfg(test)]
                EVICTION_RELEASE_WINDOWS.with(|count| count.set(count.get() + 1));
                // The inline pass first. Its outcome is the round's answer unless the strict pass
                // below runs.
                release = storage_bucket_internals::detach_bucket_blocks(
                    shard, &candidates, true, &mut retired,
                );
                // THE STRICT PASS RUNS ONLY WHEN IT COULD RELEASE SOMETHING, in this same window.
                // It is the one that keeps no inline values: every term it tests is the inline
                // pass's term or a stricter one, except the model-map agreement that only the
                // inline pass checks. So a victim the inline pass refused can pass now only if a
                // dump cleared it or the inline pass refused it for model-map disagreement.
                // Anything else would be refused again after a walk of every candidate; a change
                // made after this window is picked up by the next round.
                if release.released_buckets.len() < candidates.len()
                    && (dumped || release.refusals.model_map_disagreement > 0)
                {
                    let released_inline =
                        release.released_buckets.iter().copied().collect::<BTreeSet<_>>();
                    let remaining_candidates = candidates
                        .iter()
                        .copied()
                        .filter(|bucket| !released_inline.contains(bucket))
                        .collect::<Vec<_>>();
                    #[cfg(test)]
                    EVICTION_RELEASE_RETRY_LOCKS.with(|count| count.set(count.get() + 1));
                    let remaining = storage_bucket_internals::detach_bucket_blocks(
                        shard, &remaining_candidates, false, &mut retired,
                    );
                    release.released_buckets.extend(remaining.released_buckets);
                    release.released_buckets.sort_unstable();
                    release.released_blocks += remaining.released_blocks;
                    release.refused_buckets = remaining.refused_buckets;
                    release.refusals = remaining.refusals;
                }
                release
            });
            release.released_buckets.extend(chunk.released_buckets);
            release.released_blocks += chunk.released_blocks;
            release.refused_buckets += chunk.refused_buckets;
            release.refusals.add(&chunk.refusals);
            }
            release.released_buckets.sort_unstable();
            // The detached block lists are dropped AFTER the windows, never under the guard.
            drop(retired);
        }
        let mut dropped_object_count = 0usize;
        let mut deletion_log_failed = false;
        // NO MEMORY-PRESSURE STAGE REACHES THIS BRANCH ANY MORE, and that is a property of the
        // callers rather than of a default. Both stage entry points -- the periodic loop
        // (`data_node/runtime_storage.rs`) and the on-demand cycle (`storage_manager_cycle.rs`) --
        // now pass `delete_drop` as a literal `false`, and the `eviction_delete_drop` option that
        // used to be threaded through is retired from both the options and the cycle request.
        //
        // WHY, in one sentence: what follows is a LOGICAL DELETE, not the drop of a resident copy.
        // It removes the model-map entry that is the only thing pointing at a record's payload
        // block, and then writes a `CommonDelete` tombstone per key and anchors
        // `applied_wal_sequence` past them so replay agrees. Measured on 600 acknowledged keys with
        // the dump on -- this arm's most favourable setting -- 18 records were deleted, those keys
        // read MISSING cold, and they were still missing after a reload on a fresh engine over the
        // same directories.
        //
        // AND IT BOUGHT NOTHING ON THE GATE'S OWN QUANTITY. `pressure_before` and `pressure_after`
        // here are both `bucket_index_resident_bytes`, and on one matched corpus the releasing round
        // and this one each took it from 70,672 to 70,080 B -- the same 592 B. Whatever else this
        // branch frees is invisible to the signal that would have invoked it, so it could not even
        // close the gate it was reached through. `data_node::tests::evict_dump_drop` holds both
        // measurements and the guard that fails if a route is wired back.
        //
        // LEFT STANDING, NOT DELETED, because it is a logical-delete primitive with its own
        // tombstone and index-checkpoint discipline and its own fixtures, and a caller that wants a
        // deletion should keep getting one. What it must never again be is the actuator for memory
        // pressure.
        if delete_drop && !victims.is_empty() {
            let victim_buckets = victims
                .iter()
                .map(|victim| victim.routing_bucket)
                .collect::<BTreeSet<_>>();
            // Encoding the served index and writing it out are the expensive part of this
            // flush -- measured at 42 ms of encode alone for a 2,000-key shard, plus two file
            // writes -- and all of it used to happen while this write lock was held, so every
            // read and write on the shard queued behind it. The lock is only needed for the
            // mutations; a stamped CLONE (9 ms) carries the exact state out, and the encode and
            // the writes happen after the guard is dropped.
            let mut pending_index_flush = None;
            let guard_held = self.shards.with_state_mut(shard_id, |shard| {
                // THE HOLD, by its own clock. Started after the guard is in hand and read after it is
                // dropped, so it spans exactly the interval a serving read would queue behind -- and
                // it is a SEPARATE clock from the phase rows below, which is what makes the residual
                // between them mean something.
                let guard_held = std::time::Instant::now();
                if let Some(shard) = shard {
                    let phase = std::time::Instant::now();
                    let object_keys = collect_live_block_entries(shard)
                        .into_iter()
                        .filter_map(|entry| {
                            let bucket = entry
                                .filed_bucket()
                                .unwrap_or_else(|| bucket_for_object(&entry.object_key, 0, u32::MAX));
                            victim_buckets.contains(&bucket).then_some(entry.object_key)
                        })
                        .collect::<BTreeSet<_>>();
                    DELETE_DROP_GUARD_NANOS.add_since(&DELETE_DROP_GUARD_NANOS.collect, phase);
                    // Capture exact deletion groups here; apply them after their WAL frame lands.
                    // Both preparation and apply are charged to the deletion phase, separately
                    // from the cache pass, which does not mutate shard state.
                    let mut deleted_keys = Vec::new();
                    let mut deletions = Vec::new();
                    for key in object_keys {
                        let phase = std::time::Instant::now();
                        let removed = super::maintenance_log::MaintenanceDeletion::capture(shard, &key);
                        DELETE_DROP_GUARD_NANOS.add_since(&DELETE_DROP_GUARD_NANOS.delete, phase);
                        if let Some(deletion) = removed {
                            deletions.push(deletion);
                            dropped_object_count = dropped_object_count.saturating_add(1);
                            deleted_keys.push(key);
                        }
                    }
                    // ONE PASS OVER THE CACHE FOR THE WHOLE ROUND, and STILL INSIDE THIS GUARD.
                    //
                    // This used to be `invalidate_record_all` per dropped key, and each of those
                    // made two `MultiLayerCache::invalidate_record` calls, each of which chains the
                    // key sets of all three cache tiers and filters -- so the loop above walked the
                    // whole cache twice per key. #1907 measured that at 15,996,000 cache-entry visits
                    // for one 4,000-key round on a warm store, inside this guard.
                    //
                    // The swept namespaces do not vary by key, so the walk does not have to be
                    // repeated: `invalidate_records_all_batched` lists the shard's cache once and
                    // tests each entry against this round's dropped-key set. It drops exactly the
                    // same entries -- `one_batched_pass_walks_the_cache_once_instead_of_twice_per_\
                    // dropped_key` proves that as a set equality against the per-key arm on a matched
                    // fixture.
                    //
                    // NOT DEFERRED PAST THE GUARD. #1907 priced that and refused it: `cached_response`
                    // is cache-first and a record `CacheKey` carries no generation, sequence or
                    // version stamp, so a reader in the window is answered with a value the shard has
                    // already deleted -- 8 of 533 reads, measured. The pass moved; the guard did not.
                    if dropped_object_count > 0 {
                        // A delete_drop eviction is a LOGICAL delete, so it must follow the same
                        // durability discipline as the expiry sweep (recovery_sweep_compact.rs), which
                        // is the codebase's other logged deletion. Emitting no WAL tombstone here left
                        // the deletion (a) invisible to followers (never replicated), and (b) under
                        // MATRIXARK_BULK_INGEST -- where persist_index_bytes is a no-op -- neither
                        // persisted NOR recoverable from the WAL, so the key resurrected on reload when
                        // replay reapplied the earlier SET. Emit bounded exact-record tombstone
                        // batches (buffered/unfsynced, matching the expiry sweep) and anchor
                        // applied_wal_sequence past them so replay observes the deletion instead of the
                        // stale write. (eviction never deletes -- it only dumps and drops from cache -- so
                        // there is no analog; this aligns the Rust-only delete_drop path with the
                        // engine's own tombstone discipline.)
                        if !replaying_wal() {
                            let phase = std::time::Instant::now();
                            // ONE mirror lookup for the whole run -- same reasoning as the expiry
                            // sweep, and this loop is inside the shard-table write guard too.
                            let result = self.append_maintenance_deletions(shard_id, shard, deletions, || {
                                EVICTION_DELETE_DROP_WAL_APPENDS_UNDER_GUARD
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            });
                            dropped_object_count = result.removed_keys;
                            DELETE_DROP_GUARD_NANOS.delete.fetch_add(result.apply_ns,
                                std::sync::atomic::Ordering::Relaxed);
                            DELETE_DROP_GUARD_NANOS.wal_append.fetch_add(
                                (phase.elapsed().as_nanos() as u64).saturating_sub(result.apply_ns),
                                std::sync::atomic::Ordering::Relaxed);
                            if let Some(err) = result.error {
                                tracing::error!(shard_id, error = %err.message,
                                    "delete eviction could not record its complete mutation set");
                                deletion_log_failed = true;
                            }
                            let phase = std::time::Instant::now();
                            // The receipts, not the current log tail, identify what this
                            // guarded state includes.
                            DELETE_DROP_GUARD_NANOS.add_since(&DELETE_DROP_GUARD_NANOS.anchor, phase);
                        } else {
                            let phase = std::time::Instant::now();
                            dropped_object_count = 0;
                            for deletion in deletions {
                                let mut removed = false;
                                for record in deletion.records() { removed |= delete_record_exact(shard, record); }
                                dropped_object_count += usize::from(removed);
                            }
                            DELETE_DROP_GUARD_NANOS.add_since(&DELETE_DROP_GUARD_NANOS.delete, phase);
                        }
                        // Stamp here so the clone carries the current on-disk shape, then hand
                        // the snapshot out; the encode and both writes happen below, unlocked.
                        shard.index_format_version = super::SHARD_INDEX_FORMAT_VERSION;
                        // THE CHECKPOINT IS DUE PER DELETED KEY, NOT PER ROUND.
                        //
                        // Re-encoding the whole served index costs about 76 bytes per RESIDENT key --
                        // 609,692 encoded bytes to drop 2 objects at 8,000 keys, measured by
                        // `what_one_eviction_round_writes_grows_with_the_store_not_the_round` -- so a
                        // flush per round charges the whole store to whatever the round happened to
                        // drop. `index_flush_countdown` spends this round's deletions against the
                        // engine's interval and only encodes when they run it out, which bounds the
                        // index bytes ONE deletion can be charged instead of bounding nothing.
                        //
                        // SAFE BECAUSE THE DELETIONS ARE ALREADY DURABLE BY REPLAY, which is the same
                        // ground the write path's deferred index sync stands on and the same sentence
                        // the compaction flush beside this one states: "An expiry sweep and a
                        // delete_drop eviction both write a WAL tombstone per key before they flush,
                        // so a flush that lands late, lands stale, or never lands is re-derived by
                        // replay." The exact-record tombstones went in above, under this guard, and
                        // `applied_wal_sequence` is anchored past them, so a skipped checkpoint costs
                        // a longer replayed WAL suffix and nothing else.
                        //
                        // THE COUNTDOWN IS SPENT WHETHER OR NOT THE ROUND IS DUE, and reloaded only on
                        // a flush, so the rounds between two checkpoints sum to the interval rather
                        // than resetting whenever a round happens to be small.
                        shard.index_flush_countdown = shard
                            .index_flush_countdown
                            .saturating_sub(dropped_object_count as u64);
                        if shard.index_flush_countdown == 0 && shard.checkpoint_wal_sequence().is_some() {
                            shard.index_flush_countdown = self.logged_deletion_index_flush_interval();
                            let phase = std::time::Instant::now();
                            // THE CLONE ONLY EXISTS FOR THE ENCODE. It is here so the encode and both
                            // writes can happen after the guard drops, so a round that is not going
                            // to encode has nothing to clone -- which is most of the saving on a
                            // large shard, not an incidental extra.
                            let publication = self.checkpoint_publications.capture(shard_id);
                            pending_index_flush = Some((shard.clone(), publication));
                            DELETE_DROP_GUARD_NANOS
                                .add_since(&DELETE_DROP_GUARD_NANOS.snapshot, phase);
                        }
                    }
                }
                guard_held
            });
            DELETE_DROP_GUARD_NANOS.add_since(&DELETE_DROP_GUARD_NANOS.total, guard_held);
            // Accepted batches can still be in memory, including a prefix before
            // a later append failed. Dispatch after releasing the owner guard.
            self.wal_store.request_background_flush(shard_id);
            // `None` when this round's deletions did not run the countdown out -- see the
            // countdown above. The index-log anchor goes with the index and not without it: an
            // anchor record carries the digest and length of the index file it names, so there is
            // nothing for it to name on a round that wrote no index.
            if let Some((snapshot, publication)) = pending_index_flush {
                let index_bytes = super::serialize_index(&snapshot);
                let _ = self.persist_captured_index_bytes(shard_id, &index_bytes, &publication);
            }
        }
        // THE SAME TERM AS THE BEFORE READING, which is what makes the pair subtractable. With the
        // process-wide cache terms in both, `pressure_after - pressure_before` was partly another
        // shard's cache moving under us, and `cooldown` below is exactly that comparison.
        let bucket_index_bytes_after = self.bucket_index_resident_bytes(shard_id);
        let pressure_after = bucket_index_bytes_after;
        StorageEvictionReport {
            shard_id,
            mode: if delete_drop {
                "delete_drop"
            } else {
                "evict_cache"
            }
            .to_string(),
            pressure_before,
            pressure_after,
            memory_pressure_threshold,
            pressure_gate_open: true,
            batch_limit,
            dump_before_evict,
            dump_manifest_ids,
            selected_victims: victims,
            cache_entries_removed,
            cache_disk_bytes_removed,
            dropped_object_count,
            bucket_index_buckets_released: release.released_buckets.len(),
            bucket_index_blocks_released: release.released_blocks,
            bucket_index_release_refused: release.refused_buckets,
            bucket_index_bytes_before,
            bucket_index_bytes_after,
            cooldown: pressure_after >= pressure_before,
            skipped_reason: if deletion_log_failed { "maintenance_log_append_failed".to_string() }
                else { String::new() },
        }
    }
}

#[cfg(test)]
mod index_dump_selection_controls {
    use super::*;
    use crate::index_log::{ActiveValidationStep, CatalogPrefixStep, IndexLogGcReport};
    use crate::engine::reports::BucketDumpInstallMarker;

    struct Settings {
        bytes: Option<u64>,
        trigger: Option<u64>,
    }
    impl Settings {
        fn new() -> Self {
            crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
            LIFECYCLE_CLEANUP_REPORT_READS.with(|count| count.set(0));
            Self {
                bytes: PERIODIC_INDEX_GC_BYTES_THRESHOLD_OVERRIDE.with(std::cell::Cell::get),
                trigger: PERIODIC_INDEX_GC_TRIGGER_OVERRIDE.with(std::cell::Cell::get),
            }
        }
    }
    impl Drop for Settings {
        fn drop(&mut self) {
            crate::index_log::set_index_log_segment_bytes_for_test(None);
            LIFECYCLE_CLEANUP_REPORT_READS.with(|count| count.set(0));
            PERIODIC_INDEX_GC_BYTES_THRESHOLD_OVERRIDE.with(|value| value.set(self.bytes));
            PERIODIC_INDEX_GC_TRIGGER_OVERRIDE.with(|value| value.set(self.trigger));
            crate::index_log::BEFORE_ACTIVE_SCAN.with(|slot| { slot.borrow_mut().take(); });
        }
    }

    fn seed(root: &std::path::Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(1 << 22, root.join("cache"), root.join("blocks"), root.join("indexes"));
        engine.wal_store.disable_background_flush_for_test();
        engine.seed_active_validation_shard_for_test(1);
        engine.flush_shard_index(1);
        engine
    }

    fn request(cap: usize) -> StorageLifecycleRequest {
        StorageLifecycleRequest { shard_id: 1, max_dump_buckets_per_round: cap, ..Default::default() }
    }

    fn reads() -> u64 { LIFECYCLE_CLEANUP_REPORT_READS.with(|count| count.replace(0)) }

    fn compare_selection(engine: &TemporalEngine, request: StorageLifecycleRequest) -> StorageLifecyclePlan {
        reads();
        let full = engine.storage_lifecycle_plan_with_inventory(request.clone(), false, true);
        assert_eq!(reads(), 2, "positive control: the ordinary plan must enter both real cleanup-report readers");
        let mut expected = full.clone();
        expected.reasons.retain(|reason| !matches!(reason.as_str(),
            "slot_dump_manifest_prune" | "slot_dump_install_roll_forward_check"));
        let projected = engine.storage_lifecycle_plan_and_pressure_projection(request.clone(), false, true, true, false).0;
        assert_eq!(reads(), 0);
        assert_eq!(projected, expected, "all selection, slab, cap, claim and non-cleanup fields remain real and identical");
        assert_eq!(engine.index_gc_dump_selection_is_empty(request), full.selected_dump_buckets.is_empty());
        assert_eq!(reads(), 0);
        full
    }

    fn periodic(engine: &TemporalEngine) -> StorageIndexGcReport {
        // Existing per-thread test controls admit a small real log. No retirement
        // floor, successful checkpoint or published root is fabricated here.
        with_periodic_index_gc_bytes_threshold_for_test(0, || {
            with_periodic_index_gc_trigger_for_test(10_000, || {
                engine.apply_periodic_index_gc_timed(request(2), None, 1).0
            })
        })
    }

    fn finish(engine: &TemporalEngine) -> IndexLogGcReport {
        for _ in 0..1024 {
            match engine.resume_periodic_index_prefix(1, 8, &[], &[]).unwrap().unwrap() {
                CatalogPrefixStep::Active(ActiveValidationStep::Pending { physical_frames }) => assert!(physical_frames <= 8),
                CatalogPrefixStep::Active(ActiveValidationStep::Complete { physical_frames, report }) => {
                    assert!(physical_frames <= 8);
                    return report;
                }
                other => panic!("actual prefix must remain resumable: {:?}", std::mem::discriminant(&other)),
            }
        }
        panic!("real captured prefix did not finish");
    }

    fn check_seed(engine: &TemporalEngine) {
        engine.cache().invalidate_shard(1).unwrap();
        for i in 0..32 {
            let response = engine.execute(ExecuteRequest { shard_id: 1,
                command: Command::StringGet { key: format!("active-{i}") } });
            assert!(response.status.ok, "{response:?}");
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![i as u8; 96]) });
        }
    }

    fn reopen(root: &std::path::Path) {
        let engine = TemporalEngine::with_local_dirs(1 << 22, root.join("fresh-cache"), root.join("blocks"), root.join("indexes"));
        engine.load_shard(1);
        check_seed(&engine);
    }

    #[test]
    fn periodic_recorded_planning_keeps_queued_bytes_and_the_real_flush_failure_for_retry() {
        let _settings = Settings::new();
        let _group = crate::index_log::group_write_in_test(false);
        let _flusher = crate::index_log::flusher_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        let log = engine.index_log_store();
        let before = engine.storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[]).unwrap();
        assert!(before.safe_to_reclaim, "{before:?}");
        let path = log.active_validation_path_for_test(1);
        let bytes = std::fs::read(&path).unwrap();
        assert!(!bytes.is_empty());
        let mark = log.active_validation_mark_for_test(1);
        let _group = crate::index_log::group_write_in_test(true);
        let accepted = log.refresh_meta(1).unwrap();
        assert!(accepted > before.current_index_log_sequence);
        assert_eq!(log.queued_records_for_test(1), 1);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        crate::index_log::fail_next_pending_index_write_for_test();

        let report = periodic(&engine);
        assert_eq!(report.skipped_reason, "active Index validation pending", "{report:?}");
        assert_eq!(report.active_validation_frames, 1);
        assert_eq!(log.queued_records_for_test(1), 1);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        assert!(log.commit_queued(1).is_err(), "the actual write fault must remain unconsumed by planning");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        log.commit_queued(1).unwrap();
        assert_eq!(log.queued_records_for_test(1), 0);
        assert!(std::fs::metadata(&path).unwrap().len() > bytes.len() as u64);
        let complete = finish(&engine);
        assert!(complete.records_removed > 0, "{complete:?}");
        check_seed(&engine);
        drop(log); drop(engine);
        reopen(root.path());
    }

    #[test]
    fn a_recorded_plan_keeps_dirty_models_and_reader_limits_without_flushing_the_index_tail() {
        let _settings = Settings::new();
        let _group = crate::index_log::group_write_in_test(false);
        let _flusher = crate::index_log::flusher_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        {
            let _placement = crate::engine::value_once_in_test(false);
            for command in [
                Command::HashSet { key: "plan-hash".into(), field: "field".into(), value: vec![7; 128] },
                Command::StringSetEx { key: "plan-ttl".into(), value: vec![8; 128], ttl_ms: 600_000 },
                Command::FeatureAppend { key: "plan-feature".into(),
                    points: vec![crate::types::FeaturePoint { timestamp_ms: 1000, value: vec![9; 128] }] },
            ] {
                assert!(engine.execute_durable(ExecuteRequest { shard_id: 1, command }).status.ok);
            }
        }
        assert!(engine.shards.with_state(1, |shard|
            !crate::engine::storage_reporting::dirty_bucket_claims(shard.unwrap()).is_empty()));
        let recorded = engine.shards.with_state(1, |shard| shard.unwrap().dumped_log_frontier).unwrap();
        let followers = [BucketDumpFollowerReplayCursor {
            shard_id: 1, wal_sequence: recorded.wal_sequence.saturating_sub(1),
            index_log_sequence: recorded.index_log_sequence.saturating_sub(1), ..Default::default()
        }];
        let snapshots = [BucketDumpRaftSnapshotRef {
            shard_id: 1, wal_sequence: recorded.wal_sequence,
            index_log_sequence: recorded.index_log_sequence, ..Default::default()
        }];
        let log = engine.index_log_store();
        let path = log.active_validation_path_for_test(1);
        let bytes = std::fs::read(&path).unwrap();
        let _group = crate::index_log::group_write_in_test(true);
        let accepted = log.refresh_meta(1).unwrap();
        assert_eq!(log.queued_records_for_test(1), 1);
        let projected = engine.storage_wal_reclaim_plan_from_dumped_frontier_with_index_tail(
            1, &followers, &snapshots, || log.last_sequence_unflushed(1),
        ).unwrap();
        assert_eq!(projected.current_index_log_sequence, accepted);
        assert_eq!(projected.durable_bucket_generation_frontier_index_log_sequence, recorded.index_log_sequence);
        assert!(projected.durable_bucket_generation_frontier_index_log_sequence < accepted);
        assert_eq!(log.queued_records_for_test(1), 1);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        let legacy = engine.storage_wal_reclaim_plan_from_dumped_frontier(1, &followers, &snapshots).unwrap();
        assert_eq!(serde_json::to_value(&projected).unwrap(), serde_json::to_value(&legacy).unwrap());
        assert_eq!(log.queued_records_for_test(1), 0, "the explicit API must retain its real flush");
        assert!(std::fs::metadata(&path).unwrap().len() > bytes.len() as u64);
        assert!(projected.retain_from_index_log_sequence <= followers[0].index_log_sequence.saturating_add(1));
        assert!(projected.follower_cursor_block_count > 0);
        check_seed(&engine);
        drop(log); drop(engine);
        reopen(root.path());
    }

    #[test]
    fn a_missing_recorded_frontier_never_turns_a_queued_tail_into_dump_authority() {
        let _settings = Settings::new();
        let _group = crate::index_log::group_write_in_test(true);
        let _flusher = crate::index_log::flusher_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(1 << 22,
            root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"));
        engine.wal_store.disable_background_flush_for_test();
        engine.load_shard(1);
        assert!(engine.shards.with_state(1, |shard| shard.unwrap().dumped_log_frontier).is_none());
        let log = engine.index_log_store();
        let accepted = log.refresh_meta(1).unwrap();
        assert!(accepted > 0);
        assert!(log.queued_records_for_test(1) > 0);
        let queued = log.queued_records_for_test(1);
        assert!(engine.storage_wal_reclaim_plan_from_dumped_frontier_with_index_tail(
            1, &[], &[], || panic!("a missing dump must decline before observing any assigned tail"),
        ).is_none());
        assert_eq!(log.queued_records_for_test(1), queued);
        assert!(!engine.periodic_index_prefix_pending(1));
        assert_eq!(log.active_validation_files_for_test(), 0);
        log.commit_queued(1).unwrap();
    }

    #[test]
    fn index_selection_keeps_dirty_ttl_model_and_cap_decisions_without_cleanup_reports() {
        let _settings = Settings::new();
        let _group = crate::index_log::group_write_in_test(false);
        let _flusher = crate::index_log::flusher_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        let clean = compare_selection(&engine, request(2));
        assert!(clean.selected_dump_buckets.is_empty());
        {
            let _placement = crate::engine::value_once_in_test(false);
            for i in 0..16 {
                assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                    command: Command::StringSetEx { key: format!("selection-ttl-{i}"), value: vec![i as u8; 128], ttl_ms: 600_000 } }).status.ok);
                assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                    command: Command::HashSet { key: format!("selection-hash-{i}"), field: "field".into(), value: vec![i as u8; 128] } }).status.ok);
                assert!(engine.execute_durable(ExecuteRequest { shard_id: 1,
                    command: Command::FeatureAppend { key: format!("selection-feature-{i}"),
                        points: vec![crate::types::FeaturePoint { timestamp_ms: 1000 + i, value: vec![i as u8; 128] }] } }).status.ok);
            }
        }
        let capped = compare_selection(&engine, request(2));
        assert!(capped.dirty_bucket_count > 2, "the cap comparison must be nonvacuous");
        assert_eq!(capped.selected_dump_buckets.len(), 2);
        let uncapped = compare_selection(&engine, request(0));
        assert!(uncapped.selected_dump_buckets.len() > 2);
        let explicit = StorageLifecycleRequest {
            shard_id: 1, selected_dump_buckets: vec![uncapped.selected_dump_buckets[0]], ..Default::default()
        };
        assert_eq!(compare_selection(&engine, explicit).selected_dump_buckets.len(), 1);
        check_seed(&engine);
    }

    #[test]
    fn actual_periodic_index_retires_a_real_prefix_without_building_cleanup_reports() {
        let _settings = Settings::new();
        let _group = crate::index_log::group_write_in_test(false);
        let _flusher = crate::index_log::flusher_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        let log = engine.index_log_store();
        compare_selection(&engine, request(2));
        let mark = log.active_validation_mark_for_test(1);
        let report = periodic(&engine);
        assert!(report.threshold_triggered && report.usage_ratio_triggered && report.safe_to_truncate, "{report:?}");
        assert_eq!(report.active_validation_frames, 1);
        assert_eq!(report.skipped_reason, "active Index validation pending");
        assert_eq!(reads(), 0, "actual default periodic call must use selection, not a full cleanup report");
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        assert!(engine.periodic_index_prefix_pending(1));
        let complete = finish(&engine);
        assert!(complete.records_removed > 0, "real productive retirement is required: {complete:?}");
        assert!(!engine.periodic_index_prefix_pending(1));
        assert_eq!(log.active_validation_files_for_test(), 0);
        check_seed(&engine);
        drop(log); drop(engine);
        reopen(root.path());
    }

    #[test]
    fn skipping_install_reporting_cannot_bypass_the_real_prefix_adoption_fence() {
        let _settings = Settings::new();
        let _group = crate::index_log::group_write_in_test(false);
        let _flusher = crate::index_log::flusher_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = seed(root.path());
        // Export actual current data, then publish a new actual base. This export
        // is not itself treated as a durable recovery root.
        let manifest = engine.create_bucket_dump_manifest(1, []).unwrap();
        engine.flush_shard_index(1);
        let mut marker = BucketDumpInstallMarker { shard_id: 1, manifest_id: manifest.manifest_id.clone(),
            phase: "prepare".into(), wal_sequence: manifest.wal_sequence,
            index_log_sequence: manifest.index_log_sequence, created_unix_ms: now_ms() };
        super::super::bucket_dump_io::write_bucket_dump_install_marker(&engine.index_dir, &marker).unwrap();
        assert_eq!(super::super::bucket_dump_io::interrupted_bucket_dump_installs_at(&engine.index_dir, 1).unwrap().len(), 1);
        let full = compare_selection(&engine, request(2));
        assert!(full.reasons.iter().any(|reason| reason == "slot_dump_install_roll_forward_check"));
        let log = engine.index_log_store();
        let mark = log.active_validation_mark_for_test(1);
        let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = Arc::clone(&entered);
        crate::index_log::BEFORE_ACTIVE_SCAN.with(|slot| *slot.borrow_mut() = Some(Box::new(move || {
            observed.store(true, std::sync::atomic::Ordering::SeqCst);
        })));
        let report = periodic(&engine);
        assert!(entered.load(std::sync::atomic::Ordering::SeqCst), "the attempt must actually reach the active validator");
        assert!(!report.applied, "an interrupted install cannot be hidden by skipping its report: {report:?}");
        assert_eq!(reads(), 0);
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        assert_eq!(log.active_validation_files_for_test(), 0);
        check_seed(&engine);
        // Commit the same typed marker through its real durable producer, then
        // republish the actual base. No floor or success bit is patched by hand.
        marker.phase = "commit".into();
        super::super::bucket_dump_io::write_bucket_dump_install_marker(&engine.index_dir, &marker).unwrap();
        assert!(super::super::bucket_dump_io::interrupted_bucket_dump_installs_at(&engine.index_dir, 1).unwrap().is_empty());
        engine.flush_shard_index(1);
        let retry = periodic(&engine);
        assert_eq!(retry.skipped_reason, "active Index validation pending", "{retry:?}");
        let complete = finish(&engine);
        assert!(complete.records_removed > 0);
        check_seed(&engine);
        drop(log); drop(engine);
        reopen(root.path());
    }
}

#[cfg(test)]
mod eviction_round_scale {
    use super::EVICTION_RECENCY_ENTRIES_CLONED;
    use crate::engine::collect_live_block_entries;
    use crate::engine::TemporalEngine;
    use crate::{Command, CommandResponse, ExecuteRequest};
    use std::sync::atomic::Ordering;

    fn fixture_command(engine: &TemporalEngine, command: Command) -> CommandResponse {
        let result = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(result.status.ok, "fixture command failed: {:?}", result.status);
        result.response
    }

    fn engine_with(objects: usize) -> (tempfile::TempDir, TemporalEngine) {
        engine_with_background_flush(objects, true)
    }

    fn engine_with_background_flush(
        objects: usize,
        background_flush: bool,
    ) -> (tempfile::TempDir, TemporalEngine) {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        if !background_flush {
            engine.wal_store.disable_background_flush_for_test();
        }
        engine.load_shard(1);
        for index in 0..objects {
            fixture_command(&engine, Command::StringSet {
                key: format!("evict-scale-key-{index}"),
                value: vec![b'v'; 64],
            });
        }
        (dir, engine)
    }

    /// THE CONTROL, and it runs first as its own test so a failure here cannot stop the claim
    /// below from being made. The exhaustive arm READS the recency map, so it must still copy it:
    /// a counter that reads zero everywhere would satisfy the claim below while measuring nothing.
    ///
    /// The counter is process-wide and this reads a delta around one call, which is why the gate
    /// runs `--test-threads=1`.
    #[test]
    fn the_exhaustive_eviction_arm_still_copies_the_recency_map() {
        let (_dir, engine) = engine_with(400);
        engine.use_full_scan_eviction_for_test();

        EVICTION_RECENCY_ENTRIES_CLONED.store(0, Ordering::Relaxed);
        // Threshold 0 so the pressure gate admits and selection actually runs.
        let report = engine.apply_storage_eviction(1, 0, 4, false, false);
        let copied = EVICTION_RECENCY_ENTRIES_CLONED.load(Ordering::Relaxed);

        assert!(
            report.pressure_gate_open,
            "the round must have got past the pressure gate, or nothing was measured"
        );
        assert!(
            copied > 0,
            "the arm that reads the recency map must still copy it; copied {copied} entries"
        );
    }

    /// A sampled round must not copy the recency map at all.
    ///
    /// The sampler reads recency straight off the shard inside its own bounded scan. The copy the
    /// round used to take before choosing an arm was read only by the exhaustive arm, so under the
    /// shipped default it was one entry per bucket, every round, dropped unread.
    ///
    /// ZERO is asserted rather than "fewer", because there is no reason for this arm to touch a
    /// per-bucket structure at all, and a bound like "less than the bucket count" would pass on a
    /// copy that had merely got smaller.
    #[test]
    fn a_sampled_eviction_round_copies_no_recency_entries() {
        let (_dir, engine) = engine_with(400);
        engine.use_sampled_eviction_for_test();

        EVICTION_RECENCY_ENTRIES_CLONED.store(0, Ordering::Relaxed);
        let report = engine.apply_storage_eviction(1, 0, 4, false, false);
        let copied = EVICTION_RECENCY_ENTRIES_CLONED.load(Ordering::Relaxed);

        assert!(
            report.pressure_gate_open,
            "the round must have got past the pressure gate, or nothing was measured"
        );
        assert!(
            !report.selected_victims.is_empty(),
            "the round must have selected victims, or it did no choosing to measure"
        );
        assert_eq!(
            copied, 0,
            "a sampled round copied {copied} recency entries; the sampler exists so that choosing \
             costs the batch rather than the store"
        );
    }

    /// WHAT ONE EVICTION ROUND COSTS AS THE STORE GROWS, if eviction were turned on.
    ///
    /// Eviction ships ON, but this wide arm is not the one a shipped round takes: the default
    /// pairs the flag with a 64 MiB `index_resident_limit_bytes`, which is the higher bar, so a
    /// shard under that bound reaches `apply_index_resident_bound` and declines. What this
    /// measures is therefore the cost once a shard is OVER the bound, or once an operator has
    /// lowered it below the threshold. It measures allocation CALLS and BYTES across one round at two
    /// corpus sizes and prints the ratio beside the corpus ratio, so a cost that tracks the store
    /// and a cost that does not are told apart by a number rather than by reading the code.
    ///
    /// Allocations rather than a clock: this box sits between load 4 and 30 for hours, and a wall
    /// time taken on it says more about the box than about the round.
    ///
    /// Only compiled with `alloc-probe`: without the counting allocator every count reads zero,
    /// and a ratio of zeroes would print a reassuring 1.00x while measuring nothing. The canary
    /// asserts the allocator is installed before any number is believed.
    #[cfg(feature = "alloc-probe")]
    #[test]
    fn what_a_sampled_eviction_round_costs_as_the_store_grows() {
        let canary = crate::alloc_probe::Probe::start();
        let sink: Vec<u8> = Vec::with_capacity(8192);
        assert!(
            canary.stop().allocs > 0,
            "counting allocator not installed despite the feature being on"
        );
        drop(sink);

        fn round_cost(
            objects: usize,
        ) -> (u64, u64, u64, u64, usize, usize, u64, u64, u64, u64) {
            let (_dir, engine) = engine_with(objects);
            engine.use_sampled_eviction_for_test();
            let buckets = engine.bucket_storage_summaries(1).len();

            // A round that is BELOW the threshold and returns early. This is the ordinary shape
            // of a loop that is running and finding nothing to do.
            let idle = crate::alloc_probe::Probe::start();
            let skipped = engine.apply_storage_eviction(1, u64::MAX, 4, false, false);
            let idle = idle.stop();
            assert!(
                !skipped.skipped_reason.is_empty(),
                "the idle arm must actually have been skipped"
            );

            crate::engine::reset_live_block_scan_entries();
            let probe = crate::alloc_probe::Probe::start();
            let report = engine.apply_storage_eviction(1, 0, 4, false, false);
            let counts = probe.stop();
            let scanned = crate::engine::live_block_scan_entries();
            assert!(
                report.pressure_gate_open,
                "the working arm must have got past the pressure gate"
            );

            // ATTRIBUTION. Each phase probed on its own, and a RESIDUAL row so the table has to
            // add up: a phase that is linear and not named here shows as a growing residual
            // rather than as nothing.
            let inspect = crate::alloc_probe::Probe::start();
            let cache_report = engine.storage_cache_inspection_report(1);
            let inspect = inspect.stop().allocs;

            let resident = crate::alloc_probe::Probe::start();
            let _ = engine.bucket_index_resident_bytes(1);
            let resident = resident.stop().allocs;

            let map_build = crate::alloc_probe::Probe::start();
            let cache_by_bucket = cache_report
                .bucket_summaries
                .iter()
                .map(|summary| (summary.routing_bucket, summary.clone()))
                .collect::<std::collections::BTreeMap<_, _>>();
            let map_build = map_build.stop().allocs;

            let select = crate::alloc_probe::Probe::start();
            let picked = engine.sampled_eviction_victims(1, 4, &cache_by_bucket);
            let select = select.stop().allocs;
            assert!(
                !picked.victims.is_empty(),
                "the selection phase must still pick victims when probed on its own"
            );

            (
                counts.allocs,
                counts.alloc_bytes,
                idle.allocs,
                scanned,
                buckets,
                report.selected_victims.len(),
                inspect,
                resident,
                map_build,
                select,
            )
        }

        // The two ACTUATOR phases, on a fresh store each time so neither has already run.
        // The release's own outcome comes back with the cost, and the two sizes are asserted to
        // agree on it below: an actuator that released four buckets and one that refused four
        // both cost something, and a table that did not say which would report the second as
        // progress.
        fn actuator_cost(
            objects: usize,
        ) -> (
            u64,
            u64,
            usize,
            usize,
            usize,
            crate::engine::storage_bucket_internals::BucketReleaseRefusals,
        ) {
            let (_dir, engine) = engine_with(objects);
            engine.use_sampled_eviction_for_test();
            let cache_report = engine.storage_cache_inspection_report(1);
            let cache_by_bucket = cache_report
                .bucket_summaries
                .iter()
                .map(|summary| (summary.routing_bucket, summary.clone()))
                .collect::<std::collections::BTreeMap<_, _>>();
            let victims = engine.sampled_eviction_victims(1, 4, &cache_by_bucket).victims;
            let candidates = victims
                .iter()
                .map(|victim| victim.routing_bucket)
                .collect::<Vec<_>>();
            assert!(!candidates.is_empty(), "nothing to actuate on");

            let invalidate = crate::alloc_probe::Probe::start();
            for routing_bucket in &candidates {
                let _ = engine.cache.invalidate_slot(1, *routing_bucket);
            }
            let invalidate = invalidate.stop().allocs;

            let mut outcome = None;
            let release = crate::alloc_probe::Probe::start();
            {
                engine.shards.with_state_mut(1, |shard| {
                    if let Some(shard) = shard {
                        outcome = Some(crate::engine::storage_bucket_internals::release_bucket_blocks(
                            shard,
                            &candidates,
                        ));
                    }
                });
            }
            let release = release.stop().allocs;
            let outcome = outcome.expect("the shard must be present to release anything");
            assert_eq!(
                outcome.released_buckets.len() + outcome.refused_buckets,
                candidates.len(),
                "every candidate must have been acted on, or the probe timed a release that \
                 returned early: {outcome:?}",
            );
            (
                invalidate,
                release,
                candidates.len(),
                outcome.released_buckets.len(),
                outcome.refused_buckets,
                outcome.refusals.clone(),
            )
        }

        const SMALL: usize = 500;
        const LARGE: usize = 4000;
        let (
            small_allocs,
            small_bytes,
            small_idle,
            small_scanned,
            small_buckets,
            small_victims,
            small_inspect,
            small_resident,
            small_map,
            small_select,
        ) = round_cost(SMALL);
        let (
            large_allocs,
            large_bytes,
            large_idle,
            large_scanned,
            large_buckets,
            large_victims,
            large_inspect,
            large_resident,
            large_map,
            large_select,
        ) = round_cost(LARGE);
        let (
            small_invalidate,
            small_release,
            small_candidates,
            small_released,
            small_refused,
            small_refusals,
        ) = actuator_cost(SMALL);
        let (
            large_invalidate,
            large_release,
            large_candidates,
            large_released,
            large_refused,
            large_refusals,
        ) = actuator_cost(LARGE);
        assert_eq!(
            small_candidates, large_candidates,
            "both actuator probes must act on the same number of victims"
        );
        // WHICH TERM, named rather than inferred. Eleven terms share `refused_buckets`, so a
        // table saying only that four candidates were refused says nothing about why.
        println!("  release outcome, {SMALL} objects: {small_refusals:?}");
        println!("  release outcome, {LARGE} objects: {large_refusals:?}");
        assert_eq!(
            small_refusals, large_refusals,
            "the two release probes refused on different terms, so their costs are not comparable",
        );
        assert_eq!(
            (small_released, small_refused),
            (large_released, large_refused),
            "the two release probes did different things -- {small_released} released and \
             {small_refused} refused at {SMALL} objects against {large_released} and \
             {large_refused} at {LARGE} -- so their costs are not comparable",
        );
        let small_named = small_inspect
            + small_resident
            + small_map
            + small_select
            + small_invalidate
            + small_release;
        let large_named = large_inspect
            + large_resident
            + large_map
            + large_select
            + large_invalidate
            + large_release;
        let small_residual = small_allocs as i64 - small_named as i64;
        let large_residual = large_allocs as i64 - large_named as i64;

        let ratio = |small: u64, large: u64| {
            if small == 0 {
                0.0
            } else {
                large as f64 / small as f64
            }
        };
        println!(
            "\n  ONE SAMPLED EVICTION ROUND, at two corpus sizes (eviction ships ON but BOUNDED at \
             64 MiB of resident index; this is what a round over that bound costs)\n\
             \n                                {SMALL:>10} objects {LARGE:>10} objects      ratio\n\
               buckets                     {small_buckets:>10} {large_buckets:>18}   {:>8.2}x\n\
               victims chosen              {small_victims:>10} {large_victims:>18}\n\
               live-block entries scanned   {small_scanned:>10} {large_scanned:>18}   {:>8.2}x\n\
               allocations, working round  {small_allocs:>10} {large_allocs:>18}   {:>8.2}x\n\
               alloc bytes, working round  {small_bytes:>10} {large_bytes:>18}   {:>8.2}x\n\
               allocations, IDLE round     {small_idle:>10} {large_idle:>18}   {:>8.2}x\n\
             \n  where the working round's allocations go\n\
               cache inspection report     {small_inspect:>10} {large_inspect:>18}   {:>8.2}x\n\
               bucket index resident bytes {small_resident:>10} {large_resident:>18}   {:>8.2}x\n\
               cache_by_bucket map build   {small_map:>10} {large_map:>18}   {:>8.2}x\n\
               sampled victim selection    {small_select:>10} {large_select:>18}   {:>8.2}x\n\
               cache invalidate, 4 victims {small_invalidate:>10} {large_invalidate:>18}   {:>8.2}x\n\
               bucket release, 4 victims   {small_release:>10} {large_release:>18}   {:>8.2}x\n\
               (of {small_candidates} candidates: {small_released} released, {small_refused} refused, at both sizes)\n\
               RESIDUAL (unattributed)     {small_residual:>10} {large_residual:>18}\n",
            ratio(small_buckets as u64, large_buckets as u64),
            ratio(small_scanned, large_scanned),
            ratio(small_allocs, large_allocs),
            ratio(small_bytes, large_bytes),
            ratio(small_idle, large_idle),
            ratio(small_inspect, large_inspect),
            ratio(small_resident, large_resident),
            ratio(small_map, large_map),
            ratio(small_select, large_select),
            ratio(small_invalidate, large_invalidate),
            ratio(small_release, large_release),
        );

        // VACUITY FLOOR. Two corpus sizes that produced the same number of buckets would make
        // every ratio above a comparison of a store with itself.
        assert!(
            large_buckets > small_buckets,
            "the two corpora must differ in bucket count, got {small_buckets} and {large_buckets}"
        );
        assert!(
            small_allocs > 0 && large_allocs > 0,
            "a round that allocates nothing at either size means the probe measured nothing"
        );
    }

    /// WHAT A `delete_drop` ROUND APPENDS TO THE WAL WHILE HOLDING THE SHARD WRITE GUARD.
    ///
    /// Counted, not argued, and not inferred from the shape of the loop: this engine has had two
    /// "N under a guard" findings settled by a counter after being mis-read by argument, and the
    /// comment beside the loop acknowledging the hold is not a measurement of how many.
    ///
    /// `delete_drop` is OFF by default in both places it can be set. It is not unreachable: both
    /// are `#[serde(default)]` fields on deserialized structs -- `StorageManagerRequest`
    /// (`engine/engine_reports.rs`), which the on-demand cycle takes from a caller, and the data node's
    /// own options (`data_node.rs`), which a deployment configures. Either can turn it on with no
    /// code change, so what it costs when on is worth a number.
    ///
    /// `batch_limit` 0 is "no limit", documented as such on the request and read that way by both
    /// selection arms since it was corrected. A round at that setting takes every bucket, so the
    /// loop runs once per key in the shard -- which is what makes this a term that tracks the
    /// store rather than the batch.
    ///
    /// NOT FIXED, AND NOW WITH A REASON RATHER THAN AN ABSENCE OF ONE. The open question was
    /// whether the appends could move out of the guard, which needs an ordering argument about
    /// `applied_wal_sequence`. The argument does not hold, and this is where it is written down.
    ///
    /// WHAT THE SEQUENCE GUARANTEES. Replay keeps records whose `sequence` is strictly above the
    /// durable anchor and then SORTS them by sequence (`engine/engine_lifecycle.rs`), so a key's final
    /// state is decided by the highest-sequence record naming it. WHERE IT IS ASSIGNED: inside
    /// `append_with_sync_inner`, under the log's own mutex, at the moment the bytes are written --
    /// `seq = last_sequence + 1`. There is no way to take a sequence now and write its bytes
    /// later: `append_for_group_commit` reserves a sequence and writes the bytes in the SAME
    /// critical section, deferring only the fsync. WHERE IT BECOMES DURABLE: later than either --
    /// these tombstones append with `sync` false, so the bytes are in the page cache and the
    /// deletion becomes durable when a subsequent barrier reaches them, or when the index
    /// snapshot written below lands carrying an anchor above them.
    ///
    /// WHAT AN INTERLEAVED RE-WRITE DOES. Today it cannot interleave. `delete_record` and this
    /// append are in one `shards.write()` section, and an ordinary write takes that same guard to
    /// apply AND to append -- the engine states the invariant where it moved the fsync out and
    /// deliberately left the byte-append in ("WAL sequence order still equals in-memory apply
    /// order because the reservation + byte-append stay under this same lock", `engine.rs`). So a
    /// re-write of a dropped key is wholly before the drop (its SET sorts below the tombstone;
    /// the key stays deleted, which is right) or wholly after (its SET sorts above; the key comes
    /// back with the new value, which is also right).
    ///
    /// Move the appends out and that stops being true. The in-memory delete happens under the
    /// guard, the guard drops, a writer takes it and re-writes the key at sequence S_w, and the
    /// deferred tombstone then appends at S_d > S_w. Replay sorts and applies the SET and then the
    /// DELETE: a write that was acked after the drop is silently gone. Assigning the tombstone a
    /// lower sequence under the guard does not rescue it -- a sequence is assigned at the
    /// byte-append, and the log recovers its next sequence by scanning the file
    /// (`last_wal_sequence_at`) and clamps reclaim to keep the highest-sequence record, both of
    /// which read the file as monotonic in sequence.
    ///
    /// So the append IS the ordering, and the one order-independent thing (the fsync) is already
    /// out -- these records take none. Bounded result batches now share one append and sequence
    /// among several deleted records, without moving sequence assignment outside this guard.
    ///
    /// And the loop is not where the hold mostly goes:
    /// `where_a_delete_drop_rounds_shard_guard_hold_actually_goes` splits it, and the largest
    /// single term is `invalidate_record_all`, which takes `&MultiLayerCache` and a key and
    /// touches no shard state at all.
    #[test]
    fn what_a_delete_drop_round_appends_to_the_wal_under_the_shard_write_guard() {
        use super::EVICTION_DELETE_DROP_WAL_APPENDS_UNDER_GUARD as APPENDS;

        /// `(appends under the guard, objects written, keys the round dropped)`
        fn round(objects: usize) -> (u64, usize, usize) {
            let (_dir, engine) = engine_with(objects);
            engine.use_sampled_eviction_for_test();
            APPENDS.store(0, Ordering::Relaxed);
            // threshold 0 so the gate admits; batch_limit 0 is "no limit", so every bucket is a
            // victim and the drop loop covers the shard.
            let report = engine.apply_storage_eviction(1, 0, 0, false, true);
            let appends = APPENDS.load(Ordering::Relaxed);
            assert!(
                report.pressure_gate_open,
                "the round must have got past the pressure gate, or nothing was measured"
            );
            (appends, objects, report.dropped_object_count)
        }

        const SMALL: usize = 500;
        const LARGE: usize = 4000;
        let (small_appends, small_objects, small_dropped) = round(SMALL);
        let (large_appends, large_objects, large_dropped) = round(LARGE);
        let ratio = if small_appends == 0 {
            0.0
        } else {
            large_appends as f64 / small_appends as f64
        };
        println!(
            "\n  A delete_drop EVICTION ROUND, WAL records appended INSIDE the shard write guard\n\
             \n                                {SMALL:>10} objects {LARGE:>10} objects      ratio\n\
               objects written             {small_objects:>10} {large_objects:>18}\n\
               keys the round dropped      {small_dropped:>10} {large_dropped:>18}\n\
               WAL appends UNDER the guard {small_appends:>10} {large_appends:>18}   {ratio:>8.2}x\n",
        );

        // VACUITY FLOOR, on the measured denominator: a round that dropped nothing appends
        // nothing, and nothing over nothing is a flat that means the probe never ran.
        assert!(
            small_dropped > 0 && large_dropped > 0,
            "the round must have dropped keys at both sizes to have appended anything; \
             dropped {small_dropped} and {large_dropped}",
        );
        assert!(
            large_dropped > small_dropped,
            "the two corpora must differ in dropped keys, got {small_dropped} and {large_dropped}",
        );
        // This fixture has one record per key and keys far below the byte target.
        // The count is the exact number of bounded result batches, not just nonzero.
        assert_eq!(
            small_appends, small_dropped.div_ceil(crate::engine::maintenance_log::MAX_DELETION_ITEMS) as u64,
            "a delete_drop round appended {small_appends} WAL records under the guard for \
             {small_dropped} dropped keys",
        );
        assert_eq!(
            large_appends, large_dropped.div_ceil(crate::engine::maintenance_log::MAX_DELETION_ITEMS) as u64,
            "a delete_drop round appended {large_appends} WAL records under the guard for \
             {large_dropped} dropped keys",
        );
    }

    /// WHERE THE HOLD ACTUALLY GOES -- the in-order account of one `delete_drop` round.
    ///
    /// The probe above says the tombstone loop runs once per dropped key. That number on its own
    /// argues for nothing: a loop that is 3% of the hold is worth 3%, and moving it costs an
    /// ordering argument about `applied_wal_sequence` that is not free to make. This splits the
    /// hold so the question can be settled before it is argued.
    ///
    /// WHAT IS ASSERTED AND WHAT IS ONLY PRINTED. The nanosecond rows are PRINTED. They are a
    /// ratio of two clocks taken on one thread, which is the only form in which a timing on this
    /// box means anything, and an assertion on them would be an assertion about the box's load.
    /// What is ASSERTED is accepted sequence/encoded-byte growth plus the WAL's own `syncs`,
    /// `append_full_scans` and `stats_full_scans`, read either side of the WHOLE call. Physical
    /// writes and bytes are printed separately: a retained buffer need not drain during a round.
    ///
    /// IS THE PATH REACHED? Measured, not read. The note beside the probe above argues from two
    /// `#[serde(default)]` fields that `delete_drop` is configurable; that is an argument about
    /// what COULD happen. A counter at the `apply_storage_eviction` entry point, run over the
    /// whole `--lib` suite single-threaded, says what DOES: 88 eviction rounds, 7 of them with
    /// `delete_drop` true. Not zero, so the cost below is paid by something that runs.
    ///
    /// THE RESIDUAL IS INDEPENDENT. `wal_writes` is the accepted sequence delta, read from the
    /// real writer from OUTSIDE `apply_storage_eviction`, so `wal_writes - appends` is records
    /// this round accepted in the log
    /// through some path the tombstone counter does not see. It is asserted EQUAL ACROSS THE TWO
    /// CORPUS SIZES rather than against a constant: equal means fixed per-round overhead, and a
    /// residual that grew with the corpus would be a per-key path in no row, which is exactly the
    /// drift a constant would have hidden.
    #[test]
    fn where_a_delete_drop_rounds_shard_guard_hold_actually_goes() {
        use super::DELETE_DROP_GUARD_NANOS as NANOS;
        use super::EVICTION_DELETE_DROP_WAL_APPENDS_UNDER_GUARD as APPENDS;

        #[derive(Debug)]
        struct Round {
            dropped: usize,
            appends: u64,
            wal_writes: u64,
            wal_bytes: u64,
            physical_writes: u64,
            physical_bytes: u64,
            wal_syncs: u64,
            append_scans: u64,
            stats_scans: u64,
            hold_ns: u64,
            collect_ns: u64,
            delete_ns: u64,
            invalidate_ns: u64,
            wal_ns: u64,
            anchor_ns: u64,
            snapshot_ns: u64,
            unattributed_ns: u64,
        }

        impl Round {
            /// Records this round appended that the tombstone counter did not see.
            fn wal_residual(&self) -> u64 {
                self.wal_writes.checked_sub(self.appends)
                    .expect("accepted sequence growth must cover the counted append receipts")
            }
            fn pct(&self, part: u64) -> f64 {
                if self.hold_ns == 0 {
                    0.0
                } else {
                    part as f64 * 100.0 / self.hold_ns as f64
                }
            }
        }

        fn round(objects: usize) -> Round {
            // The store's sync counter includes periodic barriers. Measure the
            // eviction call with only this fixture's background worker disabled.
            let (_dir, engine) = engine_with_background_flush(objects, false);
            engine.use_sampled_eviction_for_test();
            APPENDS.store(0, Ordering::Relaxed);
            NANOS.reset();
            // OUTER counters, taken from the WAL's own primitive either side of the whole call.
            // `raw_stats` is the non-scanning read, so taking it does not itself move
            // `stats_full_scans` -- a probe whose apparatus perturbed the quantity it reads would
            // be measuring itself.
            let before = engine.wal_store.raw_stats(1);
            let accepted_before = engine.wal_store.accepted_append_totals_for_test(1).unwrap();
            assert!(accepted_before.0 > 0 && accepted_before.1 > 0);
            let report = engine.apply_storage_eviction(1, 0, 0, false, true);
            let accepted_after = engine.wal_store.accepted_append_totals_for_test(1).unwrap();
            let after = engine.wal_store.raw_stats(1);
            assert!(
                report.pressure_gate_open,
                "the round must have got past the pressure gate, or nothing was measured"
            );
            let (hold_ns, collect_ns, delete_ns, invalidate_ns, wal_ns, anchor_ns, snapshot_ns) =
                NANOS.read();
            Round {
                dropped: report.dropped_object_count,
                appends: APPENDS.load(Ordering::Relaxed),
                wal_writes: accepted_after.0.checked_sub(accepted_before.0).unwrap(),
                wal_bytes: accepted_after.1.checked_sub(accepted_before.1).unwrap(),
                physical_writes: after.writes.checked_sub(before.writes).unwrap(),
                physical_bytes: after.bytes_written.checked_sub(before.bytes_written).unwrap(),
                wal_syncs: after.syncs.saturating_sub(before.syncs),
                append_scans: after
                    .append_full_scans
                    .saturating_sub(before.append_full_scans),
                stats_scans: after.stats_full_scans.saturating_sub(before.stats_full_scans),
                hold_ns,
                collect_ns,
                delete_ns,
                invalidate_ns,
                wal_ns,
                anchor_ns,
                snapshot_ns,
                unattributed_ns: NANOS.unattributed(),
            }
        }

        const SMALL: usize = 500;
        const LARGE: usize = 4000;
        let small = round(SMALL);
        let large = round(LARGE);

        let ratio = |s: u64, l: u64| if s == 0 { 0.0 } else { l as f64 / s as f64 };
        let per_key = |value: u64, dropped: usize| {
            if dropped == 0 {
                0.0
            } else {
                value as f64 / dropped as f64
            }
        };
        println!(
            "\n  ONE delete_drop ROUND, IN ORDER -- counts either side of the whole call, and the\n  \
               shard-table write guard's hold split by phase\n\
             \n                                    {SMALL:>10} objects {LARGE:>10} objects      ratio\n\
               keys the round dropped          {:>10} {:>18}   {:>8.2}x\n\
               WAL appends UNDER the guard     {:>10} {:>18}   {:>8.2}x\n\
               WAL records accepted (OUTER)    {:>10} {:>18}   {:>8.2}x\n\
               .. residual, outer minus rows   {:>10} {:>18}\n\
               WAL encoded bytes accepted      {:>10} {:>18}   {:>8.2}x\n\
               .. bytes per dropped key        {:>10.1} {:>18.1}\n\
               physical writes drained         {:>10} {:>18}\n\
               physical bytes drained          {:>10} {:>18}\n\
               fsync / fdatasync barriers      {:>10} {:>18}\n\
               append-path full log rescans    {:>10} {:>18}\n\
               stats() full log rescans        {:>10} {:>18}\n\
             \n  THE HOLD, SPLIT (printed, not asserted -- a time on this box is a fact about the box)\n\
             \n                                    {SMALL:>10} objects {LARGE:>10} objects\n\
               guard held, total us            {:>10.0} {:>18.0}\n\
               collect live block entries      {:>9.1}% {:>17.1}%\n\
               delete_record (NEEDS the guard) {:>9.1}% {:>17.1}%\n\
               record-cache sweep (removed)    {:>9.1}% {:>17.1}%\n\
               WAL tombstone loop              {:>9.1}% {:>17.1}%\n\
               anchor applied_wal_sequence     {:>9.1}% {:>17.1}%\n\
               shard.clone() snapshot          {:>9.1}% {:>17.1}%\n\
               unattributed (independent)      {:>9.1}% {:>17.1}%\n",
            small.dropped,
            large.dropped,
            ratio(small.dropped as u64, large.dropped as u64),
            small.appends,
            large.appends,
            ratio(small.appends, large.appends),
            small.wal_writes,
            large.wal_writes,
            ratio(small.wal_writes, large.wal_writes),
            small.wal_residual(),
            large.wal_residual(),
            small.wal_bytes,
            large.wal_bytes,
            ratio(small.wal_bytes, large.wal_bytes),
            per_key(small.wal_bytes, small.dropped),
            per_key(large.wal_bytes, large.dropped),
            small.physical_writes,
            large.physical_writes,
            small.physical_bytes,
            large.physical_bytes,
            small.wal_syncs,
            large.wal_syncs,
            small.append_scans,
            large.append_scans,
            small.stats_scans,
            large.stats_scans,
            small.hold_ns as f64 / 1000.0,
            large.hold_ns as f64 / 1000.0,
            small.pct(small.collect_ns),
            large.pct(large.collect_ns),
            small.pct(small.delete_ns),
            large.pct(large.delete_ns),
            small.pct(small.invalidate_ns),
            large.pct(large.invalidate_ns),
            small.pct(small.wal_ns),
            large.pct(large.wal_ns),
            small.pct(small.anchor_ns),
            large.pct(large.anchor_ns),
            small.pct(small.snapshot_ns),
            large.pct(large.snapshot_ns),
            small.pct(small.unattributed_ns),
            large.pct(large.unattributed_ns),
        );

        // VACUITY FLOOR, on the measured denominator. A round that dropped nothing appended
        // nothing and held the guard for a branch it did not take.
        assert!(
            small.dropped > 0 && large.dropped > 0,
            "the round must have dropped keys at both sizes; dropped {} and {}",
            small.dropped,
            large.dropped,
        );
        assert!(
            large.dropped > small.dropped,
            "the two corpora must differ in dropped keys, got {} and {}",
            small.dropped,
            large.dropped,
        );
        assert!(
            small.hold_ns > 0 && large.hold_ns > 0,
            "a hold of zero at either size means the phase clocks never ran: {small:?} {large:?}",
        );

        // THE APPARATUS HAS TO ACCOUNT FOR THE HOLD IT SPLITS. Each row is a sub-interval of the
        // hold measured on the same thread, so the rows summing to nearly all of it is a
        // STRUCTURAL fact, not a timing one: the box's load stretches the rows and the total
        // together and cancels out of the ratio. Ten percent is twenty times the half-percent
        // measured, and a row that stopped accumulating would take its whole share into the
        // residual -- which is how a split table quietly stops splitting anything.
        for (label, round) in [("500", &small), ("4000", &large)] {
            assert!(
                round.unattributed_ns.saturating_mul(10) <= round.hold_ns,
                "the phase rows must account for the hold they split; at {label} objects \
                 {} ns of {} ns landed in no row",
                round.unattributed_ns,
                round.hold_ns,
            );
        }

        // THE INDEPENDENT RESIDUAL, asserted ACROSS THE SIZES rather than against a constant.
        // Equal at both sizes means the records this round appends beyond the tombstone loop are
        // fixed per-round overhead. Unequal means a per-key WAL path exists that the tombstone
        // counter does not see -- which is precisely the drift an assertion against a constant
        // would have let through.
        assert_eq!(
            small.wal_residual(),
            large.wal_residual(),
            "WAL records this round appended outside the counted tombstone loop must be fixed \
             per-round overhead, not per-key: {} at {SMALL} objects and {} at {LARGE}",
            small.wal_residual(),
            large.wal_residual(),
        );

        // The tombstones are appended with sync=false, so the round takes NO durable barrier of
        // its own. Stated as an equality at both sizes: "few" would also pass on a barrier per
        // key, which is the shape this is here to rule out.
        assert_eq!(
            (small.wal_syncs, large.wal_syncs),
            (0, 0),
            "a delete_drop round's tombstones are unsynced by construction, so the round must \
             take no fsync of its own",
        );

        // BYTES PER DROPPED KEY, identical at both sizes. The record is one key's tombstone and
        // nothing that tracks the store, so the per-key figure is the whole of what the WAL grows
        // by -- and a per-key figure that moved between the sizes would say the record carries
        // something it should not.
        assert!(small.wal_bytes > 0 && large.wal_bytes > 0,
            "both actual rounds must accept nonempty encoded records");
        let small_bytes_per_key = per_key(small.wal_bytes, small.dropped);
        let large_bytes_per_key = per_key(large.wal_bytes, large.dropped);
        assert!(
            (small_bytes_per_key - large_bytes_per_key).abs() < 1.0,
            "a tombstone's size must not track the store: {small_bytes_per_key:.1} B/key at \
             {SMALL} objects and {large_bytes_per_key:.1} B/key at {LARGE}",
        );

        // THE ANCHOR TAKES NO FULL-LOG RESCAN UNDER THE GUARD. It used to: the round anchored
        // through `stats()`, which walks every sealed piece and then rescans the active log
        // end-to-end, and it did that inside this write guard after its own appends. Under flat
        // append the anchor now reads the O(1) cached sequence, exactly as the write path does.
        //
        // Asserted at BOTH sizes, because the cost it replaced was a fixed one -- about 6 ms a
        // round here -- and a bound of "few" would pass on a scan that came back.
        assert_eq!(
            (small.stats_scans, large.stats_scans),
            (0, 0),
            "the round must anchor without a full-log rescan under the guard",
        );
    }

    /// Successful append receipts remain authoritative when flat append is disabled.
    /// The round must keep the exact applied boundary without a separate tail scan.
    #[test]
    fn without_flat_append_the_delete_drop_anchor_still_takes_the_exact_sequence() {
        let (_dir, engine) = engine_with(200);
        engine.use_sampled_eviction_for_test();
        engine.wal_store.rescan_on_every_append_for_test();

        let before = engine.wal_store.raw_stats(1);
        let report = engine.apply_storage_eviction(1, 0, 0, false, true);
        let after = engine.wal_store.raw_stats(1);
        let stats_scans = after.stats_full_scans.saturating_sub(before.stats_full_scans);

        assert!(
            report.pressure_gate_open && report.dropped_object_count > 0,
            "the control must have dropped keys, or it constrains nothing: {report:?}",
        );
        assert_eq!(
            stats_scans, 0,
            "the round must anchor from its append receipts without a tail scan; \
             took {stats_scans} scans for {} dropped keys",
            report.dropped_object_count,
        );
        // And the anchor must actually name this round's own tombstones, in either arm. A
        // narrowing that reads a cheaper number is only equivalent if it is the SAME number.
        let anchored = engine.shards.with_state(1, |shard| {
            shard.and_then(|shard| shard.checkpoint_wal_sequence())
        })
            .expect("the round must have anchored");
        assert_eq!(
            anchored,
            engine.wal_store.stats(1).last_sequence,
            "the anchor must equal the log's own last sequence",
        );
    }

    /// THE SECOND COPY. `delete_drop` is not the only logged deletion: the expiry sweep in
    /// `recovery_sweep_compact.rs` writes the same per-key `CommonDelete` tombstones under the
    /// same write guard and anchored through the same scanning `stats()` read. A guard that
    /// covered only the round above would leave the sweep holding the cost it was written to
    /// remove, which is how one of two live copies keeps a defect.
    #[test]
    fn the_expiry_sweeps_anchor_takes_no_full_log_rescan_either() {
        let (_dir, engine) = engine_with(400);
        // Expire everything, so the sweep has keys to tombstone.
        for index in 0..400 {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::CommonExpire {
                    key: format!("evict-scale-key-{index}"),
                    ttl_ms: 1,
                },
            });
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        // The SWEEP itself, not the storage-manager cycle that wraps it. A cycle runs eight other
        // stages that each read `stats()` for their own reasons, and measuring the sweep through
        // one would put this claim's denominator in other stages' hands.
        let before = engine.wal_store.raw_stats(1);
        let report = engine
            .sweep_expired_records(1)
            .expect("the sweep must run on a loaded shard");
        let after = engine.wal_store.raw_stats(1);
        let stats_scans = after.stats_full_scans.saturating_sub(before.stats_full_scans);
        let expired = report.expired_records_removed;

        println!(
            "\n  THE EXPIRY SWEEP, the other logged deletion\n    \
               keys the sweep expired        {expired:>8}\n    \
               stats() full log rescans      {stats_scans:>8}\n",
        );

        // VACUITY FLOOR. A sweep that expired nothing takes no anchor at all, and a zero scan
        // count would then mean the probe never reached the code it is about.
        assert!(
            expired > 0,
            "the sweep must have expired keys to have anchored anything: {report:?}",
        );
        assert_eq!(
            stats_scans, 0,
            "the expiry sweep must anchor without a full-log rescan under the guard; took \
             {stats_scans} scans for {expired} expired keys",
        );
    }

    /// Even without flat append, successful append receipts establish the exact applied
    /// sequence. A separate tail scan would add work and could cover unapplied records.
    #[test]
    fn without_flat_append_the_expiry_sweeps_anchor_still_takes_the_exact_sequence() {
        let (_dir, engine) = engine_with(200);
        for index in 0..200 {
            engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::CommonExpire {
                    key: format!("evict-scale-key-{index}"),
                    ttl_ms: 1,
                },
            });
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        engine.wal_store.rescan_on_every_append_for_test();

        let before = engine.wal_store.raw_stats(1);
        let report = engine
            .sweep_expired_records(1)
            .expect("the sweep must run on a loaded shard");
        let after = engine.wal_store.raw_stats(1);
        let stats_scans = after.stats_full_scans.saturating_sub(before.stats_full_scans);

        assert!(
            report.expired_records_removed > 0,
            "the control must have expired keys, or it constrains nothing: {report:?}",
        );
        assert_eq!(
            stats_scans, 0,
            "the sweep must anchor from its append receipts without a tail scan; \
             took {stats_scans} scans for {} expired keys",
            report.expired_records_removed,
        );
        let anchored = engine.shards.with_state(1, |shard| {
            shard.and_then(|shard| shard.checkpoint_wal_sequence())
        })
            .expect("the sweep must have anchored");
        assert_eq!(
            anchored,
            engine.wal_store.stats(1).last_sequence,
            "the anchor must equal the log's own last sequence",
        );
    }

}


/// Which buckets a reclaim plan looks at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReclaimPlanScope {
    /// Only the buckets that hold an undumped write, which are the only ones that set a floor.
    DirtyBuckets,
    /// Every bucket: the computation the plan used to make, kept so a test can compare the two.
    EveryBucket,
}

/// The lowest WAL sequence an index image still needs, or `None` when it needs none.
///
/// An image names a WAL-resident block by a placement, and a block whose only durable copy is a log
/// record needs that record until a newer image stops naming it. A resident block with no placement
/// cannot prove a narrower floor, so it reads as 0.
pub(super) fn wal_floor_of_index_image(snapshot: &ShardState) -> Option<u64> {
    let floor = snapshot
        .wal_resident_blocks
        .values()
        .map(|placement| placement.sequence)
        .min();
    let mut visited = 0;
    let indexed_wal = snapshot
        .bucket_index
        .bucket_map
        .values()
        .any(|bucket| {
            let mut portable_rows = None;
            bucket.block_index.values().any(|block| {
                visited += 1;
                let slab = block.address.block_slab_id();
                if !crate::wal_record::is_wal_resident(slab) {
                    return false;
                }
                if !block.deleted() || slab != super::HOT_BLOCK_SLAB_ID {
                    return true;
                }
                // A legacy deletion without a unique, valid description may still name
                // a frame that recovery needs. Build the lookup only for WAL tombstones.
                let rows = portable_rows.get_or_insert_with(|| {
                    let mut rows = std::collections::BTreeMap::new();
                    for row in bucket.tombstone_elements.iter()
                        .filter(|row| row.block.0 == super::HOT_BLOCK_SLAB_ID)
                    {
                        rows.entry(row.block).and_modify(|entry| *entry = None).or_insert(Some(row));
                    }
                    rows
                });
                let address = super::live_block_key(&block.address);
                !rows.get(&address).copied().flatten().is_some_and(|row| {
                    super::dump_wal_dependencies::verify_hot_tombstone(
                        snapshot, row, block.model_id().as_str(), &block.address,
                    )
                })
            })
        });
    storage_bucket_internals::note_bucket_block_visits(visited);
    let needs_wal = indexed_wal || {
        // The only question is whether ANY model block is log-resident, so the walk is asked for
        // exactly those. It used to accept every block and test residency in the emit, which made
        // an image with no log-resident block pay (and be charged for) a full second listing of
        // its blocks on top of the one a dump manifest already takes. The filter runs before the
        // walk's own per-block dedup, and the answer is the same: a block the dedup merges shares
        // a slab and so shares residency.
        let mut model_wal = false;
        storage_bucket_internals::visit_model_live_blocks(
            snapshot, storage_bucket_internals::ModelWalkTally::WholeShardEntries,
            |_, address| crate::wal_record::is_wal_resident(address.block_slab_id()),
            |_, _, _, _| {
                model_wal = true;
            },
        );
        model_wal
    };
    // Placement metadata can outlive its frames. A legacy frame without a placement, however,
    // cannot prove a narrower retention floor.
    if needs_wal { Some(floor.unwrap_or(0)) } else { None }
}

#[cfg(test)]
mod unclaimed_slot_tests {
    use super::cap_keeping_an_unclaimed_slot;
    use std::collections::BTreeMap;

    /// Claimed buckets 1..=10 at claims 100.., unclaimed buckets 50..=52 at claim 0, ranked as the
    /// plan ranks them: claimed oldest first, then unclaimed.
    fn ranked() -> (Vec<u32>, BTreeMap<u32, (u64, u64)>) {
        let mut claims = BTreeMap::new();
        let mut order = Vec::new();
        for bucket in 1..=10u32 {
            claims.insert(bucket, (100 + bucket as u64, 7));
            order.push(bucket);
        }
        for bucket in 50..=52u32 {
            claims.insert(bucket, (0, 0));
            order.push(bucket);
        }
        (order, claims)
    }

    /// With more claimed buckets than the cap, the cut keeps `cap - 1` of the oldest claimed and
    /// one unclaimed. The planted switch `TS_PLANT_NO_UNCLAIMED_SLOT` restores the plain cut and must
    /// turn this red.
    #[test]
    fn an_unclaimed_bucket_keeps_one_slot_under_a_full_claimed_backlog() {
        let (mut selected, claims) = ranked();
        cap_keeping_an_unclaimed_slot(&mut selected, 4, &claims);
        assert_eq!(selected, vec![1, 2, 3, 50], "the cut starved the unclaimed buckets");
    }

    /// The other direction: with fewer claimed buckets than the cap, unclaimed ones fill the rest, and
    /// a flood of unclaimed buckets never displaces the claimed ones from the front.
    #[test]
    fn neither_kind_starves_the_other_and_short_sides_fill_every_slot() {
        let (_, claims) = ranked();
        let mut few_claimed = vec![1, 2, 50, 51, 52];
        cap_keeping_an_unclaimed_slot(&mut few_claimed, 4, &claims);
        assert_eq!(few_claimed, vec![1, 2, 50, 51]);
        let mut only_unclaimed = vec![50, 51, 52];
        cap_keeping_an_unclaimed_slot(&mut only_unclaimed, 2, &claims);
        assert_eq!(only_unclaimed, vec![50, 51]);
        let mut only_claimed: Vec<u32> = (1..=10).collect();
        cap_keeping_an_unclaimed_slot(&mut only_claimed, 4, &claims);
        assert_eq!(only_claimed, vec![1, 2, 3, 4]);
        // A cap of one stays the plain cut: the oldest claim.
        let (mut one, _) = ranked();
        cap_keeping_an_unclaimed_slot(&mut one, 1, &claims);
        assert_eq!(one, vec![1]);
    }
}

#[cfg(test)]
mod capped_capture_tests {
    use crate::engine::TemporalEngine;
    use crate::engine::reports::StorageLifecycleRequest;
    use crate::{Command, ExecuteRequest};

    const LAST_BUCKET: u32 = 63;
    const CAP: usize = 4;

    fn open(dir: &std::path::Path) -> TemporalEngine {
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024, dir.join("cache"), dir.join("blocks"), dir.join("indexes"),
        );
        let response = engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "capped-capture".to_string(),
            shard_uri: "local://capped-capture/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: LAST_BUCKET,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        assert!(response.status.ok, "load shard 1: {:?}", response.status);
        engine
    }

    fn write(engine: &TemporalEngine, prefix: &str, count: usize) {
        for item in 0..count {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("{prefix}-{item:04}"), value: vec![9; 64] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
    }

    /// Dirty buckets of both kinds: writes leave every bucket dirty at a real claim, then every
    /// other dirty bucket forgets its claim, as a replayed owner whose claim is unknown does.
    ///
    /// Made by hand rather than by a move: a write into a bucket at claim 0 gives it a claim, so a
    /// fixture that moves and then writes ends with every bucket claimed.
    fn both_kinds(dir: &std::path::Path) -> TemporalEngine {
        let engine = open(dir);
        write(&engine, "first", 500);
        engine.shards.with_state_mut(1, |state| {
            let shard = state.unwrap();
            let dirty: Vec<u32> = shard.bucket_index.bucket_map.dirty_buckets_by_claim()
                .iter().map(|(_, bucket)| *bucket).collect();
            for bucket in dirty.iter().step_by(2) {
                if let Some(mut node) = shard.bucket_index.bucket_map.get_mut(bucket) {
                    node.first_dirty_wal_sequence = 0;
                }
            }
        });
        engine
    }

    fn unclaimed_and_claimed(engine: &TemporalEngine) -> (usize, usize) {
        engine.shards.with_state(1, |state| {
            let ordered = state.unwrap().bucket_index.bucket_map.dirty_buckets_by_claim();
            let unclaimed = ordered.iter().filter(|(claim, _)| *claim == 0).count();
            (unclaimed, ordered.len() - unclaimed)
        })
    }

    /// The capped capture names the same oldest claim, the same "some bucket has no claim", and
    /// the same dirty count as the capture of every claim, and is a subset of it. The planted
    /// switch `TS_PLANT_CAPTURE_FIRST_N_ONLY` takes the first entries of the whole order, which are
    /// all unclaimed here, and must turn this red.
    #[test]
    fn a_capped_capture_names_the_same_oldest_claim_as_the_full_one() {
        let dir = tempfile::tempdir().unwrap();
        let engine = both_kinds(dir.path());
        let (unclaimed, claimed) = unclaimed_and_claimed(&engine);
        // NON-VACUITY: both kinds, each more than the cap.
        assert!(unclaimed > CAP && claimed > CAP, "unclaimed {unclaimed} claimed {claimed}, cap {CAP}");
        engine.shards.with_state(1, |state| {
            let shard = state.unwrap();
            let (full, _) = crate::engine::storage_reporting::dirty_bucket_claims_with_summary_state(shard);
            let (capped, count, marked) = crate::engine::storage_reporting::capped_dirty_bucket_claims(shard, CAP);
            assert!(marked, "a consistent dirty set reported stale membership");
            let oldest = |claims: &std::collections::BTreeMap<u32, (u64, u64)>| {
                claims.values().map(|(wal, _)| *wal).filter(|wal| *wal > 0).min()
            };
            let any_unclaimed = |claims: &std::collections::BTreeMap<u32, (u64, u64)>| {
                claims.values().any(|(wal, _)| *wal == 0)
            };
            assert_eq!(count, full.len(), "the dirty count");
            assert!(oldest(&full).is_some());
            assert_eq!(oldest(&capped), oldest(&full), "the oldest claim");
            assert_eq!(any_unclaimed(&capped), any_unclaimed(&full));
            assert!(capped.len() <= 2 * CAP, "captured {}", capped.len());
            for (bucket, claim) in &capped {
                assert_eq!(full.get(bucket), Some(claim), "bucket {bucket}");
            }
        });
    }

    /// A round's plan at a cap with both kinds over it selects `CAP - 1` claimed buckets, oldest
    /// first, and one unclaimed bucket, reports the true dirty count, and counts the unclaimed
    /// pick. The planted switch `TS_PLANT_NO_UNCLAIMED_SLOT` drops the reserved slot and must turn
    /// this red.
    #[test]
    fn a_capped_round_keeps_one_slot_for_an_unclaimed_bucket() {
        let dir = tempfile::tempdir().unwrap();
        let engine = both_kinds(dir.path());
        let (unclaimed, claimed) = unclaimed_and_claimed(&engine);
        assert!(unclaimed > CAP && claimed > CAP, "unclaimed {unclaimed} claimed {claimed}, cap {CAP}");
        let plan = engine.storage_lifecycle_plan_for_round(StorageLifecycleRequest {
            shard_id: 1,
            max_dump_buckets_per_round: CAP,
            min_undumped_wal_records: 0,
            min_undumped_wal_bytes: 0,
            ..StorageLifecycleRequest::default()
        });
        assert_eq!(plan.dirty_bucket_count, unclaimed + claimed, "the plan's dirty count");
        assert_eq!(plan.selected_dump_buckets.len(), CAP, "{:?}", plan.selected_dump_buckets);
        assert_eq!(plan.selected_unclaimed_dump_buckets, 1,
            "a full claimed backlog starved the unclaimed buckets: {:?}", plan.selected_dump_buckets);
        let oldest_claimed: Vec<u32> = engine.shards.with_state(1, |state| {
            state.unwrap().bucket_index.bucket_map.dirty_buckets_by_claim().iter()
                .filter(|(claim, _)| *claim > 0).take(CAP - 1).map(|(_, bucket)| *bucket).collect()
        });
        assert_eq!(&plan.selected_dump_buckets[..CAP - 1], &oldest_claimed[..], "claimed, oldest first");
    }
}

#[cfg(test)]
thread_local! {
    /// PLANT: a dirty bucket's index-log claim of 0 reads as UNKNOWN again, the shape this replaced.
    /// `the_wal_trims_past_a_fill_while_value_once_buckets_stay_dirty` must fail with it on.
    pub(crate) static INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Whether a dirty bucket's index-log claim of 0 is UNKNOWN. It is not: the claim is stamped by the
/// first index-log record a write appends for the bucket since its last dump, so 0 means no write
/// appended one -- a value-once write appends none. Read as unknown, every bucket a value-once write
/// dirtied refused the reclaim, and under steady writes some always was, so the log never trimmed.
#[cfg(test)]
thread_local! {
    /// PLANT: a recorded index-log frontier of 0 reads as unrecorded again and refuses the round,
    /// the shape this replaced. `a_closed_slab_gate_retires_rolled_wal_after_follower_release`
    /// requires the refusal, its named reason, and nothing removed with it on.
    pub(crate) static INDEX_FRONTIER_ZERO_IS_UNKNOWN_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

fn index_frontier_zero_is_unknown() -> bool {
    #[cfg(test)]
    if INDEX_FRONTIER_ZERO_IS_UNKNOWN_FOR_PLANT.with(std::cell::Cell::get) {
        return true;
    }
    false
}

fn index_claim_zero_is_unknown() -> bool {
    #[cfg(test)]
    if INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT.with(std::cell::Cell::get) {
        return true;
    }
    false
}

/// The index-log floor of a dirty bucket that holds a WAL claim and no index claim: the index part
/// of the frontier the last dump recorded, which that dump capped at its capture. Records no claim
/// names -- relocations, catalog and meta -- sit above it unless the image the dump persisted
/// already reflects them. `None` keeps the bucket unknown, as before: no WAL claim, or no frontier
/// recorded yet.
fn index_floor_without_index_claim(
    wal_claim: u64,
    index_log_claim: u64,
    recorded_index_frontier: Option<u64>,
) -> Option<u64> {
    if wal_claim > 1 && index_log_claim == 0 && !index_claim_zero_is_unknown() {
        recorded_index_frontier
    } else {
        None
    }
}

#[cfg(test)]
thread_local! {
    /// Plant: the reclaim plan ignores the bucket dump records above the base.
    pub(crate) static COLLECT_BUCKET_RECORDS_ABOVE_THE_BASE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
mod a_dump_that_fails_in_its_io_aborts_tests {
    //! A DUMP THAT FAILS IN ITS IO ENDS THE PROCESS, AFTER SAYING WHY.
    //!
    //! The test runs itself as a child process with the dump's IO failure injected
    //! (`TS_FAULT_DUMP_IO_FAILS`), and requires the child to die by abort with the failure's
    //! context on stderr. CONTROL: the same child without the fault completes and dumps.
    use crate::engine::reports::StorageLifecycleRequest;
    use crate::engine::{Command, ExecuteRequest, TemporalEngine};

    const CHILD: &str = "TS_TEST_DUMP_IO_ABORT_CHILD";

    fn child() {
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..16 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("abort-{index:03}"), value: vec![b'a'; 64] },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        let report = engine.apply_storage_lifecycle(StorageLifecycleRequest {
            shard_id: 1,
            max_dump_buckets_per_round: 0,
            min_undumped_wal_records: 0,
            min_undumped_wal_bytes: 0,
            ..StorageLifecycleRequest::default()
        });
        eprintln!("CHILD COMPLETED dumped={}", report.dump_manifest.is_some());
    }

    fn run_child(fault: bool) -> std::process::Output {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args(["a_dump_that_fails_in_its_io_aborts_the_process", "--test-threads=1", "--nocapture"])
            .env(CHILD, "1");
        if fault {
            command.env("TS_FAULT_DUMP_IO_FAILS", "1");
        } else {
            command.env_remove("TS_FAULT_DUMP_IO_FAILS");
        }
        command.output().unwrap()
    }

    #[test]
    fn a_dump_that_fails_in_its_io_aborts_the_process() {
        if std::env::var_os(CHILD).is_some() {
            child();
            return;
        }
        let failed = run_child(true);
        let stderr = String::from_utf8_lossy(&failed.stderr);
        assert!(!failed.status.success(), "the child survived a dump IO failure: {stderr}");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(failed.status.signal(), Some(6), "the child did not die by abort: {stderr}");
        }
        assert!(
            stderr.contains("storage dump failed in its IO; aborting: shard 1"),
            "the abort did not log its context: {stderr}"
        );
        assert!(!stderr.contains("CHILD COMPLETED"), "the child ran past the failed dump: {stderr}");

        // CONTROL: without the fault the same child completes and dumps.
        let clean = run_child(false);
        let stderr = String::from_utf8_lossy(&clean.stderr);
        assert!(clean.status.success(), "the child failed without the fault: {stderr}");
        assert!(stderr.contains("CHILD COMPLETED dumped=true"), "the control did not dump: {stderr}");
    }
}
