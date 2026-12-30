// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Compaction as a bounded stage: a step per tick instead of a whole pass per due time.
//!
//! A step does its share of one sliced pass (`engine/compaction_slices.rs`) and returns. The pass
//! itself lives in the engine, one slot per shard, so the cursor this stage keeps is only the set of
//! slabs the pass was started to drain: the stage chooses it once, from the plan, and every later
//! step resumes the same pass without planning again.
//!
//! WHAT A STEP COSTS. A slice costs the keys it moves, and a step runs slices until its budget is
//! spent: [`COMPACTION_ITEMS_PER_STEP`] keys or [`COMPACTION_STEP_TIME`], whichever ends first, and
//! the budget is checked between slices and never inside one, so a step overruns by at most one
//! slice. The first step of a pass also pays the pass's setup, and the last pays its finish; both
//! still read the whole shard. They are bounded by the shard, not by the budget, and a measurement
//! of this stage reports them apart from the slices.

use super::round_budget::{BoundedStage, StageBudget, StageContext, StageProgress, StageStep};
use super::*;
use std::collections::BTreeSet;
use std::time::Duration;

/// Keys one step may move: the cap a round of this stage has always had.
pub(crate) const COMPACTION_ITEMS_PER_STEP: u64 = 200;

/// Time one step may take, checked between slices.
pub(crate) const COMPACTION_STEP_TIME: Duration = Duration::from_millis(10);

/// Where a pass is: the slabs it drains once it has started, nothing before.
#[derive(Default)]
pub(crate) struct CompactionCursor {
    drain_block_slab_ids: Option<BTreeSet<u64>>,
    /// Where the per-object merge scan stands; the default starts from the first bucket.
    pub(crate) merge_scan: crate::engine::MergeScanCursor,
    /// Candidates a step found but did not reach before its time ran out. The next step merges
    /// these before it scans again. A stale one is harmless: a merge swaps an element only where it
    /// still names the block the merge read.
    pub(crate) pending_merges: Vec<crate::engine::MergeCandidate>,
}

/// The time one tick's merges may take; at least one candidate is merged per step.
fn merge_step_time() -> Duration {
    #[cfg(test)]
    if let Some(time) = MERGE_STEP_TIME_FOR_TEST.with(std::cell::Cell::get) {
        return time;
    }
    COMPACTION_STEP_TIME
}

#[cfg(test)]
thread_local! {
    pub(super) static FAIL_NEXT_MERGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A test's step time, in place of [`COMPACTION_STEP_TIME`].
    pub(crate) static MERGE_STEP_TIME_FOR_TEST: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
    /// PLANT: a step merges every candidate it has, whatever its time. The budget test must go red.
    pub(crate) static MERGE_STEP_IGNORES_ITS_TIME_FOR_PLANT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
#[path = "merge_step_budget_tests.rs"]
mod merge_step_budget_tests;

#[cfg(test)]
#[path = "compaction_idle_walk_tests.rs"]
mod compaction_idle_walk_tests;

impl CompactionCursor {
    /// Whether a pass is underway: its drain set is chosen and the next step resumes it.
    pub(crate) fn in_pass(&self) -> bool {
        self.drain_block_slab_ids.is_some()
    }
}

/// Whether the shard's slab pressure calls for the block collector. Compaction no longer reads it: it
/// gates on [`compaction_space_utility_due`].
pub(super) fn stale_block_pressure(
    pressure: &StorageManagerPressureSnapshot,
    options: &StorageManagerOptions,
) -> bool {
    pressure.stale_block_slab_count >= options.stale_block_slab_pressure.max(1)
        || pressure.reclaim_candidate_count >= options.stale_block_slab_pressure.max(1)
        || pressure.reclaimable_physical_bytes >= options.reclaimable_physical_bytes_pressure.max(1)
}

/// Whether compaction is due: the store's space utility -- live bytes over the bytes of every sealed
/// slab -- strictly below `compaction_space_utility_threshold_basis_points`. ONE home for the
/// formula: it is `BlockStore::reclaim_gate`, which reads the live tally the index keeps per slab, so
/// it costs one pass over the slab catalog and no shard walk. An unknown tally is due.
pub(crate) fn compaction_space_utility_due(
    runtime: &DataNodeRuntime,
    options: &StorageManagerOptions,
) -> bool {
    runtime
        .inner
        .engine
        .block_store()
        .reclaim_gate(options.compaction_space_utility_threshold_basis_points)
        .due
}

pub(crate) struct CompactionStage<'a> {
    pub(crate) runtime: &'a DataNodeRuntime,
    /// Keys a slice moves. The budget is spent in these.
    pub(crate) round_size: usize,
}

impl<'a> CompactionStage<'a> {
    pub(crate) fn new(runtime: &'a DataNodeRuntime) -> Self {
        Self {
            runtime,
            round_size: crate::engine::COMPACTION_ROUND_BUCKETS,
        }
    }

    fn idle() -> StageStep {
        StageStep {
            progress: StageProgress::Idle,
            work_done: 0,
            status: Status::ok(),
        }
    }

    /// The slabs to drain, or `None` when this shard needs no pass: compaction is off, the node
    /// follows the shard, the store's space utility is not below the threshold, or no object holds a
    /// block on a slab that is being emptied. The same four questions the whole round asks, in the
    /// same order.
    fn drain_set(&self, shard: ShardId, options: &StorageManagerOptions) -> Option<BTreeSet<u64>> {
        if !options.enable_block_compaction
            || self.runtime.shard_leadership(shard).is_known_not_leading()
            || !compaction_space_utility_due(self.runtime, options)
        {
            return None;
        }
        // THE PRODUCTION-MODE SNAPSHOT, not the detailed one. `storage_manager_pressure_snapshot` is
        // the detailed form: on a dirty shard its plan lists every live block to build the bucket
        // summaries only a report reads, and this gate reads none of them. Asked every time a pass is
        // considered, that was one whole-shard listing per quiet round (1.09 s of a 1.11 s quiet round at
        // 300k keys, 0.2 s at 100k), so a quiet round grew with the corpus. The slab fields the gate
        // reads (`stale_block_slab_count`, `reclaim_candidate_count`, `reclaimable_physical_bytes`
        // and the candidates themselves) are the same in both forms.
        //
        // AND NOW NOT EVEN THAT SNAPSHOT: the candidates are the slab half of the plan, which
        // `storage_slab_pressure` computes on its own -- the same call the plan makes for them, so
        // the same candidates -- without the dirty claims, dump selection or manifest listing the
        // rest of the plan costs.
        // NOTHING RELOCATABLE IS ANSWERED FROM MEMORY. The gate above stays due on a shard whose sealed
        // slabs hold dead space with nothing live to move, and the slab plan below then lists the slab
        // root and the trash directory on every tick to learn the same zero. The live tally and the slab
        // catalog name each sealed slab's live refs and bytes without touching a directory: when no row has
        // a live block and dead space to give back, the shard has nothing to drain. A `None` (the tally is
        // not derived) leaves the question to the plan, as before. A sealed slab the tally shows with no
        // live ref counts as having nothing to relocate: for this choice alone, and if the tally is
        // stale the cost is a compaction missed this round, never a lost block. That answer never
        // authorizes calling a slab stale or destroying it; those keep their own evidence.
        if let Some(rows) = self.runtime.inner.engine.sealed_slab_live_rows_for_drain(shard) {
            if !rows.iter().any(|row| row.is_relocatable()) {
                return None;
            }
        }
        let slab = self.runtime.inner.engine.storage_slab_pressure(shard, false, false);
        if crate::engine::compaction_relocatable_block_refs(&slab.reclaim_candidates) == 0 {
            return None;
        }
        Some(crate::engine::compaction_drain_block_slab_ids(&slab.reclaim_candidates))
    }
}

impl BoundedStage for CompactionStage<'_> {
    type Cursor = CompactionCursor;
    const NAME: &'static str = "compact_pages";

    fn step(
        &self,
        shard: ShardId,
        cursor: &mut CompactionCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> StageStep {
        if budget.exhausted() {
            return StageStep { progress: StageProgress::More, work_done: 0, status: Status::ok() };
        }
        if cursor.drain_block_slab_ids.is_none() {
            // A pass the engine still holds from a step whose cursor was lost resumes under the
            // slabs it began with, so the set chosen here only matters for a pass that starts now.
            match self.drain_set(shard, context.options) {
                Some(drain) => cursor.drain_block_slab_ids = Some(drain),
                None => return Self::idle(),
            }
        }
        let drain = cursor
            .drain_block_slab_ids
            .as_ref()
            .expect("the drain set was just chosen");
        let mut work_done = 0_u64;
        loop {
            let slice = self.round_size.min(budget.work_left().min(usize::MAX as u64) as usize);
            match self
                .runtime
                .inner
                .engine
                .compact_shard_blocks_slice(shard, drain, slice)
            {
                Ok(crate::engine::SliceProgress::Done) => {
                    *cursor = CompactionCursor::default();
                    return StageStep {
                        progress: StageProgress::Done,
                        work_done,
                        status: Status::ok(),
                    };
                }
                Ok(crate::engine::SliceProgress::More) => {
                    work_done += slice as u64;
                    budget.spend(slice as u64);
                    if budget.exhausted() {
                        return StageStep {
                            progress: StageProgress::More,
                            work_done,
                            status: Status::ok(),
                        };
                    }
                }
                Err(status) => {
                    // The failed pass has published what it moved and kept its anchor; the next
                    // pass starts from a fresh plan.
                    *cursor = CompactionCursor::default();
                    return StageStep {
                        progress: StageProgress::Done,
                        work_done,
                        status,
                    };
                }
            }
        }
    }
}

impl DataNodeRuntime {
    /// THE COMPACTION SLOT OF A TICK: ONE STEP OF THE PER-OBJECT MERGE SCAN. Slabs are emptied by
    /// slab collection (`BlockGcStage::run`); this stage looks at objects. Gated only on
    /// `enable_block_compaction` and on this node not knowing itself a follower: every call looks at
    /// the next [`crate::engine::MERGE_SCAN_OBJECTS_PER_STEP`] objects from its cursor, reading the
    /// index under the read guard with no block read, and asks the size-tiered hint which blocks of
    /// each container object with more than one block to merge. Every candidate the scan found is then merged
    /// (`merge_object_blocks`): its chosen blocks' elements are re-batched onto the writer's slab and
    /// the index swapped where they are unchanged. A call that finds none is idle and still timed.
    pub(crate) fn run_compaction_step(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        state: &mut round_budget::ShardRoundState,
        period: Duration,
    ) -> StorageManagerLoopReport {
        let started = std::time::Instant::now();
        let enabled = options.enable_block_compaction
            && !self.shard_leadership(shard_id).is_known_not_leading();
        // WHAT AN EARLIER STEP LEFT IS MERGED FIRST; the scan moves on only once it is done.
        let mut candidates = if !enabled {
            Vec::new()
        } else if !state.cursors.compaction.pending_merges.is_empty() {
            std::mem::take(&mut state.cursors.compaction.pending_merges)
        } else {
            self.inner
                .engine
                .merge_scan_step(
                    shard_id,
                    &mut state.cursors.compaction.merge_scan,
                    crate::engine::MERGE_SCAN_OBJECTS_PER_STEP,
                )
                .candidates
        };
        let (merged, reached, status) =
            self.merge_candidates_until(shard_id, &candidates, Some(started + merge_step_time()));
        // The scan already advanced past this batch. Only retry untouched
        // candidates here. A later scan will reconsider the failed object.
        let had_candidates = !candidates.is_empty();
        if reached < candidates.len() {
            let roots = self.inner.engine.maintenance_roots();
            if !roots.lost_owner() && !roots.layout_fenced() {
                candidates.drain(..reached);
                state.cursors.compaction.pending_merges = candidates;
            }
        }
        let progress = if !state.cursors.compaction.pending_merges.is_empty() {
            StageProgress::More
        } else if merged > 0 {
            StageProgress::Done
        } else {
            StageProgress::Idle
        };
        let step = StageStep { progress, work_done: merged as u64, status };
        {
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            if merged > 0 {
                stats.storage_manager_compact_runs += 1;
                stats.compaction_runs += merged as u64;
            }
            // THE SCRAPE'S PER-STAGE TIMING IS FED FROM A ROUND'S SPANS, AND A TICK STEP RETURNS
            // NONE. Without this a tick-mode server ran compaction and exported no series for it,
            // so its busy time and longest step were invisible. One entry per step, an IDLE one
            // included: a step that only asks the gate is still time the slot spent, and counting
            // it is what makes the series comparable with a compactor timed on every tick. The run
            // counters above still count only steps that did work.
            let step_us = started.elapsed().as_micros() as u64;
            Self::record_stage_elapsed(&mut stats, <CompactionStage<'_> as BoundedStage>::NAME, step_us);
        }
        let now = std::time::Instant::now();
        match step.progress {
            StageProgress::More => state.resume_next_tick(round_budget::HeavySlot::Compaction, now),
            _ => state.finished(round_budget::HeavySlot::Compaction, now, period),
        }
        self.note_round_overrun(started.elapsed(), period);
        let (executed_stages, skipped_stages) = if merged > 0 {
            (vec!["compact_pages".to_string()], Vec::new())
        } else if !step.status.ok {
            (Vec::new(), vec!["compact_pages_failed".to_string()])
        } else if !enabled {
            (Vec::new(), vec!["compact_pages_disabled".to_string()])
        } else if had_candidates {
            // Candidates found but none merged: another pass held the shard this tick.
            (Vec::new(), vec!["compact_pages_merge_pending".to_string()])
        } else {
            (Vec::new(), vec!["compact_pages_idle".to_string()])
        };
        StorageManagerLoopReport {
            shard_id,
            pressure: StorageManagerPressureSnapshot::default(),
            executed_stages,
            skipped_stages,
            pressure_decisions: Vec::new(),
            lifecycle_plan: StorageLifecyclePlan::default(),
            lifecycle_report: None,
            expired_records_removed: 0,
            metrics_reap: None,
            compaction_report: None,
            gc_report: None,
            eviction: None,
            status: step.status,
            stage_spans: Vec::new(),
            duration_us: started.elapsed().as_micros() as u64,
            wal_reclaim_round: StorageManagerWalReclaimRound::default(),
            page_log_reclaim: None,
        }
    }

    /// Merge every candidate a scan found, in order; returns how many merged and the first failure.
    /// A candidate another pass held the shard for is left for a later scan to find again.
    pub(crate) fn merge_candidates(
        &self,
        shard_id: ShardId,
        candidates: &[crate::engine::MergeCandidate],
    ) -> (usize, Status) {
        let (merged, _, status) = self.merge_candidates_until(shard_id, candidates, None);
        (merged, status)
    }

    /// Merge candidates in order until `deadline` has passed, always at least one. Returns how many
    /// merged, how many were reached (merged or declined), and the first failure.
    pub(crate) fn merge_candidates_until(
        &self,
        shard_id: ShardId,
        candidates: &[crate::engine::MergeCandidate],
        deadline: Option<std::time::Instant>,
    ) -> (usize, usize, Status) {
        #[cfg(test)]
        let deadline = deadline.filter(|_| !MERGE_STEP_IGNORES_ITS_TIME_FOR_PLANT.with(std::cell::Cell::get));
        let mut merged = 0;
        for (reached, candidate) in candidates.iter().enumerate() {
            if reached > 0 && deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
                return (merged, reached, Status::ok());
            }
            #[cfg(test)]
            if FAIL_NEXT_MERGE.with(|flag| flag.replace(false)) {
                return (merged, reached + 1, Status::error("merge_read_failed", "injected read failure"));
            }
            match self.inner.engine.merge_object_blocks(shard_id, candidate) {
                Ok(true) => merged += 1,
                Ok(false) => {}
                Err(status) => return (merged, reached + 1, status),
            }
        }
        (merged, candidates.len(), Status::ok())
    }
}
