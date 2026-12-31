// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Storage-manager cycle + merged-dump policy report for TemporalEngine, split from engine.rs.
//!
//! CROSS-SHARD RECLAIM, always on. Block-slab reclaim retains any slab referenced by ANY shard
//! loaded into this engine, not only the shard whose cycle is running: one engine shares a single
//! page_store across all its shards with a global slab cursor, so a slab can hold committed blocks
//! from multiple shards, and driving GC off a single shard's live set deletes another shard's live
//! blocks (silent data loss). `TS_CROSS_SHARD_RECLAIM_GUARD` used to be able to restore the legacy
//! per-shard live set; nothing selected that position, and it was unsafe under multi-shard hosting
//! by construction. For a single loaded shard the union equals that shard's live set, so
//! single-shard behavior was byte-identical either way.

use super::*;
use crate::engine::reports::{configured_eviction_memory_limit, StageWalkCharges};

#[cfg(test)]
thread_local! {
    static OWNER_STAGE_OBSERVER: std::cell::RefCell<
        Option<Box<dyn FnMut(&TemporalEngine, ShardId, &'static str)>>
    > = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_owner_stage_observer<R>(
    observer: impl FnMut(&TemporalEngine, ShardId, &'static str) + 'static,
    run: impl FnOnce() -> R,
) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            OWNER_STAGE_OBSERVER.with(|slot| { slot.borrow_mut().take(); });
        }
    }
    OWNER_STAGE_OBSERVER.with(|slot| {
        assert!(slot.borrow().is_none(), "owner stage observers must not nest");
        *slot.borrow_mut() = Some(Box::new(observer));
    });
    let _reset = Reset;
    run()
}

#[cfg(test)]
fn observe_owner_stage(engine: &TemporalEngine, shard: ShardId, boundary: &'static str) {
    OWNER_STAGE_OBSERVER.with(|slot| {
        if let Some(observer) = slot.borrow_mut().as_mut() {
            observer(engine, shard, boundary);
        }
    });
}

/// One stage's measured span: how long its WORK took, and how much of the store that work walked.
///
/// WHY THE SPANS ARE CLOSED AT THE WORK AND NOT AT THE ROW. The stage rows are not built in the
/// order the stages RUN. `expire`, `reclaim_page`, `evict` and `index_gc` all do their work before
/// `reclaim_wal`'s row is pushed, so a clock that simply restarted at every push charged all four
/// of them to `reclaim_wal` -- which then reported `skipped: true` beside the largest cost in the
/// round, while the four stages that had actually done the work reported nothing.
///
/// Measured before this existed, on a store of 8,000 records taking a proportional round:
/// `reclaim_wal` 503 ms and 39,360 live-block entries with `applied: false`, against `expire` 0 ms
/// / 0 entries having removed 128 records, and `reclaim_page`, `evict` and `index_gc` at 0 ms and
/// 0 entries each. This is the same defect mx#1435 fixed for `prepare` by giving the plan its own
/// row -- `prepare` was reporting 328 ms at 32,000 records for pre-allocating one slab -- and it
/// was still live for four more stages, which is why the round's own breakdown could not be used
/// to decide which stage to bound.
///
/// Dump publication and physical log retirement close separate spans at their own boundaries.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct StageSpan {
    duration_ms: u64,
    /// The same interval in microseconds. `duration_ms` truncates, so a stage that
    /// finishes inside a millisecond reports 0 there and the round cannot name it.
    duration_us: u64,
    walk: StageWalkCharges,
}

impl StageSpan {
    /// Close the span running since `clock` was last restarted, and start the next one.
    ///
    /// Read-and-restart in one call for both the clock and the walk accumulators, so no interval
    /// is charged twice and none is dropped between two stages.
    fn close(clock: &mut std::time::Instant) -> Self {
        let elapsed = clock.elapsed();
        let duration_ms = elapsed.as_millis() as u64;
        let duration_us = elapsed.as_micros() as u64;
        *clock = std::time::Instant::now();
        Self {
            duration_ms,
            duration_us,
            walk: crate::engine::take_stage_walk_charges(),
        }
    }

}

/// How many live blocks one maintenance round checks for readability.
///
/// The round used to check every one. A bound makes the cost of the check independent of the
/// store's size, and 512 is chosen the way the other round bounds were: large enough that a
/// small store is still fully checked every round, small enough that a large one pays a fixed
/// price. At the measured ~18 microseconds per block read that is about 9 ms.
pub(super) const RECOVERY_READABLE_PROBE_PER_ROUND: usize = 512;

#[cfg(test)]
thread_local! {
    /// PLANT: the explicit cycle moves every log-resident string into a block before its dump.
    /// `an_explicit_cycle_planted_to_move_strings_moves_them` requires the move with it on.
    pub(crate) static CYCLE_MOVES_STRINGS_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

impl TemporalEngine {
    pub fn run_storage_manager_cycle(
        &self,
        request: StorageManagerCycleRequest,
    ) -> StorageManagerCycleReport {
        let cycle_started_unix_ms = now_ms();
        // The same instant, on the clock that cannot be adjusted. The pair is deliberate: one
        // says when, the other says how long.
        let cycle_started_at = std::time::Instant::now();
        // Each stage is timed from the end of the previous one, so the durations tile the cycle
        // instead of overlapping it. Read and restart in the same expression, exactly once per
        // stage, where that stage's report is built.
        //
        // Deliberately not a closure. A `move` closure capturing only an `Instant` captures a Copy
        // type, which makes the closure itself Copy -- the restart then applies to a copy and every
        // stage reports the time since the CYCLE began instead of since the previous stage. That
        // was the first version here, and the totals gave it away: eight stages summing to eight
        // times the wall clock of the call that produced them.
        let mut stage_clock = std::time::Instant::now();
        // The stage accumulators start this round at zero for the same reason `stage_clock` is
        // taken here: `plan` is charged from the top of the round, and whatever ran before the
        // round is not the round's cost.
        crate::engine::reset_stage_walk_charges();
        // Short-circuit while the shard is RECOVERING (WAL replay in progress). The cycle
        // mutates shard state (eviction / block + WAL reclaim / compaction); a GC or compaction
        // round interleaved with an in-flight replay would observe a half-reconstructed bucket
        // index and could mis-reclaim a block that is still live -> silent durable loss. The
        // synchronous POST /load path calls load_shard_with directly (it never registers in
        // running_shards), so `recovering` is the reliable, path-independent guard: it is set
        // for the whole replay window by both the async and the synchronous load. A recovering
        // shard yields an inert (no-op) report; the next cycle after recovery runs normally.
        if self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&request.shard_id)
            .map(|info| info.recovering)
            .unwrap_or(false)
        {
            return StorageManagerCycleReport {
                shard_id: request.shard_id,
                dry_run: request.dry_run,
                completed: false,
                errors: vec![format!(
                    "storage manager cycle skipped for shard {}: recovery (WAL replay) is in progress; GC/compaction must not interleave with replay",
                    request.shard_id
                )],
                ..StorageManagerCycleReport::default()
            };
        }
        let roots = self.maintenance_roots();
        let fenced = || roots.lost_owner() || roots.layout_fenced();
        if fenced() {
            return StorageManagerCycleReport {
                shard_id: request.shard_id,
                dry_run: request.dry_run,
                errors: vec!["maintenance_root_fenced".into()],
                ..Default::default()
            };
        }
        let native_stage_order = [
            "prepare",
            "reclaim_wal",
            "expire",
            "evict",
            "reclaim_page",
            "index_gc",
            "compact",
            "reap_metrics",
        ]
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
        let plan_request = StorageLifecycleRequest {
            item_amplification_full_dump_ppm: 0,
            shard_id: request.shard_id,
            selected_dump_buckets: request.selected_dump_buckets.clone(),
            max_dump_buckets_per_round: request.max_dump_buckets_per_round,
            max_dump_objects_per_round: request.max_dump_objects_per_round,
            min_undumped_wal_records: if request.enable_wal_reclaim {
                request.min_undumped_wal_records
            } else {
                u64::MAX
            },
            // Unreachable when reclaim is off, exactly as the record threshold is. A byte
            // threshold left live here would release a dump the operator switched off -- the
            // two thresholds are alternatives for WHEN to dump, not for WHETHER to.
            min_undumped_wal_bytes: if request.enable_wal_reclaim {
                request.min_undumped_wal_bytes
            } else {
                u64::MAX
            },
            purge_delayed_destroy: request.enable_block_reclaim,
            purge_delayed_destroy_slab_ids: None,
            prune_bucket_dump_manifests: request.enable_index_gc,
            roll_forward_bucket_dump_installs: request.enable_index_gc,
            follower_replay_cursors: request.follower_replay_cursors.clone(),
            block_gc_shared_store_cursors: request.block_gc_shared_store_cursors.clone(),
            block_gc_raft_snapshot_refs: request.raft_snapshot_refs.clone(),
            block_gc_checkpoint_floor_slab_id: request.block_gc_checkpoint_floor_slab_id,
            block_gc_raft_install_floor_slab_id: request.block_gc_raft_install_floor_slab_id,
            block_gc_delayed_destroy_grace_ms: request.block_gc_delayed_destroy_grace_ms,
            warm_cache: request.warm_cache,
        };
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "before_initial_plan");
        let plan = self.storage_lifecycle_plan_for_round(plan_request.clone());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_initial_plan");
        let block_gc_dependency_plan = self.storage_block_gc_dependency_plan(
            request.shard_id,
            plan.reclaim_candidates
                .iter()
                .map(|candidate| candidate.block_slab_id),
            request.block_gc_shared_store_cursors.clone(),
            request.raft_snapshot_refs.clone(),
            request.block_gc_checkpoint_floor_slab_id,
            request.block_gc_raft_install_floor_slab_id,
            request.block_gc_delayed_destroy_grace_ms,
        );
        // THE ONE PLACE "did not look" COLLAPSES TO A ZERO IN THIS FUNCTION.
        //
        // `plan.bucket_summaries` is `None` on a round that did not walk the shard's live blocks,
        // which is nearly every round: the round's plan (`storage_lifecycle_plan_for_round`) does
        // not list the shard to report it, dirty or not. That is NOT "the shard holds nothing": a
        // store with millions of live blocks reports `None`. The stage figures below are derived
        // from it and therefore read 0 on such a round.
        //
        // What keeps that 0 honest is that the plan travels WITH them:
        // `StorageManagerCycleReport.plan.bucket_summaries` is the same `Option`, so a reader of
        // any of these byte or count figures can tell an unmeasured 0 from a measured one without
        // a second source. `live_block_summaries_measured` below is that test, named once.
        let bucket_summaries = plan.bucket_summaries.as_deref();
        let live_block_summaries_measured = bucket_summaries.is_some();
        let bucket_logical_bytes = bucket_summaries
            .map(|summaries| {
                summaries
                    .iter()
                    .map(|summary| summary.logical_bytes)
                    .sum::<u64>()
            })
            .unwrap_or(0);
        let bucket_physical_bytes = bucket_summaries
            .map(|summaries| {
                summaries
                    .iter()
                    .map(|summary| summary.physical_bytes)
                    .sum::<u64>()
            })
            .unwrap_or(0);
        let bucket_block_ref_count = bucket_summaries
            .map(|summaries| {
                summaries
                    .iter()
                    .map(|summary| summary.block_ref_count)
                    .sum::<u64>()
            })
            .unwrap_or(0);
        let bucket_count = bucket_summaries.map(|summaries| summaries.len()).unwrap_or(0);
        let reclaim_live_bytes = plan
            .reclaim_candidates
            .iter()
            .map(|candidate| candidate.live_physical_bytes)
            .sum::<u64>();
        let reclaim_stale_bytes = plan
            .reclaim_candidates
            .iter()
            .map(|candidate| candidate.stale_physical_bytes)
            .sum::<u64>();
        let reclaim_candidate_count = plan.reclaim_candidates.len();
        let reclaim_skipped_count = plan
            .stale_block_slab_ids
            .len()
            .saturating_sub(reclaim_candidate_count);
        let log_pressure = self.storage_log_pressure_report(request.shard_id);
        // THE STATS, NOT A LISTING. `storage_cache_inspection_report` materialises a `Vec`
        // holding one entry per cached record for the shard and folds it into a per-bucket
        // `BTreeMap`, then fills its `stats` field from `self.cache.stats()` -- so a caller that
        // reads only `.stats` pays for the listing and throws it away. Every use of this
        // snapshot below is `.stats`, so the value here is bit-identical and the listing was
        // pure cost. It is O(cache occupancy) with a filesystem `metadata()` per entry the disk
        // index does not hold, which is why an idle fixture with an EMPTY cache cannot show it:
        // measured at 0 listed entries on the stage-clock fixture and 4,000 on a warm shard.
        let cache_pressure_stats = self.cache.stats();
        let block_slab_total_bytes = reclaim_live_bytes.saturating_add(reclaim_stale_bytes);
        let block_slab_stale_density_basis_points = if block_slab_total_bytes == 0 {
            0
        } else {
            reclaim_stale_bytes.saturating_mul(10_000) / block_slab_total_bytes
        };
        let delayed_destroy_slab_count = plan.delayed_destroy_block_slab_ids.len();
        let delayed_destroy_bytes = plan
            .reclaim_candidates
            .iter()
            .filter(|candidate| candidate.reason == "delayed_destroy")
            .map(|candidate| candidate.physical_bytes)
            .sum::<u64>();
        let (expired_bucket_object_scan_debt, compaction_utility) =
            self.shards.handle(request.shard_id).map(|handle| {
                let counts = super::compaction::slab_block_counts_by_slab(&self.block_store);
                self.shards.with_handle_state(&handle, |shard| match shard {
                    Some(shard) => (
                        shard.expires_at_ms().len(),
                        super::compaction::compaction_utility_report_from_counts(
                            shard, &collect_live_block_entries(shard), &counts,
                        ),
                    ),
                    None => (0, ShardCompactionUtilityReport::default()),
                })
            }).unwrap_or_default();
        let compaction_debt_model_count = compaction_utility
            .model_policies
            .iter()
            .filter(|policy| {
                policy.stale_block_estimate > 0
                    || policy.stale_density_basis_points > 0
                    || policy.delete_marker_density_basis_points > 0
            })
            .count()
            .max(usize::from(block_slab_stale_density_basis_points > 0));
        let compaction_debt_score = compaction_utility
            .model_policies
            .iter()
            .map(|policy| {
                policy
                    .stale_block_estimate
                    .saturating_add(policy.stale_density_basis_points)
                    .saturating_add(policy.delete_marker_density_basis_points)
            })
            .sum::<u64>()
            .saturating_add(compaction_utility.stale_block_estimate)
            .saturating_add(reclaim_stale_bytes)
            .saturating_add(block_slab_stale_density_basis_points);
        let retention_prune_plan = self.bucket_dump_manifest_prune_plan_with_retention_refs(
            request.shard_id,
            request.follower_replay_cursors.clone(),
            request.raft_snapshot_refs.clone(),
        );
        let manifest_retention_blockers = retention_prune_plan
            .follower_blocks
            .len()
            .saturating_add(retention_prune_plan.raft_snapshot_blocks.len());
        let memory_cache_pressure_score = cache_pressure_stats
            .memory_bytes
            .saturating_add(cache_pressure_stats.pinned_bytes)
            .saturating_add(cache_pressure_stats.async_writeback_queue_bytes)
            .saturating_add(cache_pressure_stats.async_writeback_queue_depth);
        // The bucket index, which no memory term above can see. Kept out of
        // `memory_cache_pressure_score` on purpose -- see the field doc on
        // `StorageManagerPressureSignals::bucket_index_resident_bytes`: that score is re-derived
        // after the warm, by subtracting itself out of the total, and anything folded into it
        // would be subtracted away with it.
        let bucket_index_resident_bytes = self.bucket_index_resident_bytes(request.shard_id);
        // The dirty COUNT, not the ranked list: a capped plan ranks only what its cap can reach.
        let total_pressure_score = plan
            .dirty_bucket_count
            .saturating_add(expired_bucket_object_scan_debt)
            .saturating_add(delayed_destroy_slab_count)
            .saturating_add(compaction_debt_model_count) as u64
            + plan.undumped_wal_records
            + log_pressure.wal_bytes
            + log_pressure.index_log_bytes
            + reclaim_stale_bytes
            + cache_pressure_stats.disk_bytes
            + memory_cache_pressure_score
            + bucket_index_resident_bytes
            + delayed_destroy_bytes
            + manifest_retention_blockers as u64
            + compaction_debt_score;
        let mut pressure_signals = StorageManagerPressureSignals {
            live_block_summaries_measured,
            dirty_bucket_count: plan.dirty_bucket_count,
            undumped_wal_records: plan.undumped_wal_records,
            wal_bytes: log_pressure.wal_bytes,
            index_log_bytes: log_pressure.index_log_bytes,
            stale_block_bytes: reclaim_stale_bytes,
            live_block_bytes: reclaim_live_bytes,
            block_slab_stale_density_basis_points,
            memory_cache_bytes: cache_pressure_stats.memory_bytes,
            disk_cache_bytes: cache_pressure_stats.disk_bytes,
            bucket_index_resident_bytes,
            memory_cache_pressure_score,
            expired_bucket_object_scan_debt,
            delayed_destroy_slab_count,
            delayed_destroy_bytes,
            follower_cursor_retention_blockers: retention_prune_plan.follower_blocks.len(),
            raft_snapshot_retention_blockers: retention_prune_plan.raft_snapshot_blocks.len(),
            compaction_debt_model_count,
            compaction_debt_score,
            total_pressure_score,
        };
        let plan_span = StageSpan::close(&mut stage_clock);
        let mut stages = Vec::new();
        let mut stage_boundary_order = Vec::with_capacity(native_stage_order.len());
        let mut errors = Vec::new();
        // Keep the completed prefix on an ownership change. The stage rows
        // for the middle of the cycle are assembled only after Index GC.
        macro_rules! check_cycle {
            ($($field:ident),*) => {{
                let lost = fenced();
                if lost || (roots.has_served_recipient() && !errors.is_empty()) {
                    if lost { errors.push("maintenance_root_fenced".into()); }
                    let elapsed = cycle_started_at.elapsed();
                    return StorageManagerCycleReport {
                        shard_id: request.shard_id,
                        duration_us: elapsed.as_micros() as u64,
                        duration_ms: elapsed.as_millis() as u64,
                        dry_run: request.dry_run,
                        native_stage_order, stage_boundary_order, stages, plan,
                        pressure_snapshot: pressure_signals.clone(), pressure_signals,
                        block_gc_dependency_plan, errors,
                        $($field,)*
                        ..Default::default()
                    };
                }
            }};
        }
        check_cycle!();
        // Everything above gets its own stage, for the reason mx#1435 gave for the dump-load
        // policy report: `stage_clock` runs from the previous stage's push, and this is the FIRST
        // stage boundary in the round. So `storage_lifecycle_plan` (which surveys the shard),
        // `storage_block_gc_dependency_plan` and the pressure-snapshot arithmetic were all being
        // charged to `prepare` -- which pre-allocates the next slab and surveys nothing, yet
        // reported 328 ms at 32,000 records.
        stages.push(StorageManagerStageReport {
            duration_ms: plan_span.duration_ms,
            duration_us: plan_span.duration_us,
            walk: plan_span.walk,
            stage: "plan".to_string(),
            enabled: true,
            applied: true,
            skipped: false,
            reason: "lifecycle plan, block-GC dependency plan and the pressure snapshot"
                .to_string(),
            ..StorageManagerStageReport::default()
        });
        // PREPARE ROLLS THE NEXT DATA SLAB, which is the only thing this stage has to do that
        // nothing else in the round does.
        //
        // Rolling is not cheap: it fsyncs the outgoing slab, scans the slab directory to pick
        // the next id, creates and fsyncs the new file, fsyncs the parent directory and
        // persists the slab manifest. Left to `append`, all of that lands on one unlucky client
        // write as a latency outlier unrelated to the size of the write that triggered it.
        //
        // TWO ROUND DRIVERS, AND ONLY ONE OF THEM DID THIS. `run_storage_manager_once` has
        // pre-allocated here since the stage was written; this one -- the driver the data-node
        // worker and the embedded proxy both run -- reported `applied: true` for a stage whose
        // body was a report and nothing else. A deployment driven by this cycle therefore paid
        // the inline roll on the write path on every slab boundary, which is the exact cost the
        // stage exists to move off it.
        //
        // Local append can retry a failed roll. A shared failure stops
        // the cycle before another stage can publish through these roots.
        // A no-op while the active slab is under target, so the ordinary round pays one lock
        // and one comparison.
        let mut prepared_block_slab_id = None;
        let mut prepare_failed = false;
        if request.enable_prepare && !request.dry_run {
            let slab_target_bytes = if request.prepare_slab_target_bytes == 0 {
                crate::storage_config::effective_block_slab_target_bytes()
            } else {
                request.prepare_slab_target_bytes
            };
            match self
                .block_store()
                .prepare_next_slab_for_shard(request.shard_id, slab_target_bytes)
            {
                Ok(Some(roll)) => prepared_block_slab_id = Some(roll.new_block_slab_id),
                Ok(None) => {}
                Err(error) => {
                    prepare_failed = true;
                    errors.push(format!("prepare: {error}"));
                }
            }
        }
        if request.enable_prepare && !request.dry_run && !prepare_failed
            && roots.has_served_recipient() && !fenced()
        {
            if let Err(error) = self.refresh_prepare_meta(request.shard_id) {
                prepare_failed = true;
                errors.push(format!("prepare_index_meta_failed: {error}"));
            }
        }
        let prepare_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("prepare".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_prepare");
        stages.push(StorageManagerStageReport {
            duration_ms: prepare_span.duration_ms,
            duration_us: prepare_span.duration_us,
            walk: prepare_span.walk,
            stage: "prepare".to_string(),
            enabled: request.enable_prepare,
            applied: request.enable_prepare && !request.dry_run
                && !(prepare_failed && roots.has_served_recipient()),
            skipped: !request.enable_prepare,
            reason: if prepare_failed && roots.has_served_recipient() {
                "shared preparation failed".to_string()
            } else if prepare_failed {
                "slab preparation failed, continuing with inline roll fallback".to_string()
            } else if request.enable_prepare {
                "prepared storage lifecycle pressure view and index/block-store metadata".to_string()
            } else {
                "prepare disabled".to_string()
            },
            selected_block_slab_ids: plan.live_block_slab_ids.clone(),
            prepared_block_slab_id,
            pressure_signal:
                "dirty_slots+wal_bytes+index_log_bytes+stale_density+cache_pressure+expire_debt+delayed_destroy+retention_blockers+model_compaction_debt"
                    .to_string(),
            pressure_score: pressure_signals.total_pressure_score,
            pressure_threshold: 1,
            pressure_triggered: pressure_signals.total_pressure_score > 0,
            candidate_count: reclaim_candidate_count,
            skipped_count: reclaim_skipped_count,
            before_bytes: bucket_physical_bytes,
            after_bytes: bucket_physical_bytes,
            live_bytes: reclaim_live_bytes,
            stale_bytes: reclaim_stale_bytes,
            dirty_bucket_count: plan.dirty_bucket_count,
            undumped_wal_records: plan.undumped_wal_records,
            metrics_bucket_count: bucket_count,
            metrics_block_ref_count: bucket_block_ref_count,
            ..StorageManagerStageReport::default()
        });

        check_cycle!();
        // Relocate at most one bounded slice of the sealed WAL piece whose live
        // value pins the completed dump's frontier. Capture the new addresses in
        // the dump below; the existing durable frontier still governs deletion.
        let wal_resident_blocks_materialised = if request.enable_wal_reclaim
            && request.enable_block_reclaim
            && request.enable_block_compaction
            && !request.dry_run
        {
            let shard = request.shard_id;
            let (durable, oldest) = self.log_front_inputs(shard);
            let claims = self.recorded_dump_frontier(shard);
            oldest
                .filter(|oldest| *oldest > durable.unwrap_or(0))
                .zip(claims)
                .and_then(|(oldest, claims)| {
                    self.write_ahead_log_store()
                        .sealed_wal_piece_containing(shard, oldest)
                        .filter(|piece| piece.last_sequence <= claims)
                })
                .map_or(0, |piece| {
                    let (moved, _, _, status) = self.scan_wal_piece_strings(
                        shard, piece.first_sequence, piece.last_sequence, 500, 1024 * 1024,
                    );
                    if !status.ok {
                        errors.push(format!("wal_move: {}: {}", status.code, status.message));
                    }
                    moved
                })
        } else {
            0
        };
        #[cfg(test)]
        let wal_resident_blocks_materialised =
            if CYCLE_MOVES_STRINGS_FOR_PLANT.with(std::cell::Cell::get)
                && request.enable_wal_reclaim
                && !request.dry_run
            {
                wal_resident_blocks_materialised + self.materialize_oldest_resident_blocks(request.shard_id, 0)
            } else {
                wal_resident_blocks_materialised
            };
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_materialize_before_lifecycle");
        check_cycle!();
        let mut lifecycle_report = if request.dry_run {
            None
        } else {
            let mut lifecycle_request = plan_request.clone();
            lifecycle_request.purge_delayed_destroy = false;
            lifecycle_request.prune_bucket_dump_manifests = false;
            lifecycle_request.roll_forward_bucket_dump_installs = false;
            if roots.has_served_recipient() {
                match self.apply_storage_wal_stage_lifecycle(lifecycle_request, true) {
                    Ok(report) => {
                        if !report.plan.selected_dump_buckets.is_empty() && report.dump_manifest.is_none() {
                            errors.push("reclaim_wal: selected dump was refused".into());
                        }
                        Some(report)
                    }
                    Err(status) => {
                        errors.push(format!("reclaim_wal: {}: {}", status.code, status.message));
                        None
                    }
                }
            } else {
                Some(self.apply_storage_lifecycle(lifecycle_request))
            }
        };
        // Dump and warmup are charged to WAL reclaim; later cleanup stays in its own stage.
        let reclaim_wal_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("reclaim_wal".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_reclaim_wal");
        check_cycle!(lifecycle_report);
        let mut expiry_report = None;
        if request.enable_expire && !request.dry_run {
            match self.sweep_expired_records_for_maintenance(ShardExpirySweepRequest {
                shard_id: request.shard_id,
                max_hot_buckets_per_round: request.max_expire_hot_buckets_per_round,
                max_cold_buckets_per_round: request.max_expire_cold_buckets_per_round,
                load_cold_buckets: request.load_cold_buckets_for_expire,
            }) {
                Ok(report) => expiry_report = Some(report),
                Err(err) => errors.push(format!("expire: {}", err.message)),
            }
        }

        let expire_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("expire".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_expire");
        check_cycle!(lifecycle_report, expiry_report);

        // apply_storage_lifecycle's warm phase brings freshly-dumped blocks into DRAM.
        // The pressure snapshot above was captured during prepare (pre-warm), so
        // re-measure memory residency here so the emitted snapshot reflects the warmed
        // cache. Only the memory fields are refreshed; disk_cache_bytes stays at its
        // prepare value (warmed blocks also write through to SSD, and downstream
        // reclamation assertions compare against that pre-warm disk figure).
        if !request.dry_run {
            // Same reading as the pressure snapshot above: this only ever took `.stats`.
            let warmed_cache = self.cache.stats();
            let warmed_memory_pressure = warmed_cache
                .memory_bytes
                .saturating_add(warmed_cache.pinned_bytes)
                .saturating_add(warmed_cache.async_writeback_queue_bytes)
                .saturating_add(warmed_cache.async_writeback_queue_depth);
            pressure_signals.total_pressure_score = pressure_signals
                .total_pressure_score
                .saturating_sub(pressure_signals.memory_cache_pressure_score)
                .saturating_add(warmed_memory_pressure);
            pressure_signals.memory_cache_bytes = warmed_cache.memory_bytes;
            pressure_signals.memory_cache_pressure_score = warmed_memory_pressure;
        }
        let eviction_limit = configured_eviction_memory_limit(
            request.eviction_memory_pressure_threshold, request.index_resident_limit_bytes,
        );
        let index_bound_is_the_gate = request.index_resident_limit_bytes > 0
            && (request.eviction_memory_pressure_threshold == 0
                || request.index_resident_limit_bytes < request.eviction_memory_pressure_threshold);
        let eviction_report = if request.enable_evict {
            let resident_bytes = pressure_signals.bucket_index_resident_bytes;
            Some(if eviction_limit.is_none() || request.dry_run || request.eviction_batch_limit == 0 {
                StorageEvictionReport {
                    shard_id: request.shard_id,
                    // ONE MODE, because there is one arm. The dry run used to echo the request's
                    // flag and name `delete_drop`, which is now a mode this stage cannot reach --
                    // a dry run that predicts an arm the real round will not take is worse than no
                    // prediction.
                    mode: if !request.dry_run && eviction_limit.is_some() && index_bound_is_the_gate {
                        "index_resident_bound"
                    } else {
                        "evict_cache"
                    }.to_string(),
                    pressure_before: resident_bytes,
                    pressure_after: resident_bytes,
                    bucket_index_bytes_before: resident_bytes,
                    bucket_index_bytes_after: resident_bytes,
                    memory_pressure_threshold: eviction_limit.unwrap_or(0),
                    pressure_gate_open: !request.dry_run
                        && eviction_limit.is_some_and(|limit| resident_bytes > limit),
                    batch_limit: request.eviction_batch_limit,
                    dump_before_evict: request.eviction_dump_before_evict,
                    cooldown: !request.dry_run
                        && eviction_limit.is_some_and(|limit| resident_bytes > limit),
                    skipped_reason: if eviction_limit.is_none() {
                        "no_memory_limit"
                    } else if request.dry_run {
                        "dry_run"
                    } else if resident_bytes <= eviction_limit.unwrap() {
                        if index_bound_is_the_gate { "index_resident_below_bound" } else { "memory_pressure_below_threshold" }
                    } else {
                        "eviction_batch_limit"
                    }.to_string(),
                    ..StorageEvictionReport::default()
                }
            } else if index_bound_is_the_gate {
                self.apply_index_resident_bound(
                    request.shard_id,
                    request.index_resident_limit_bytes,
                    request.eviction_batch_limit,
                )
            } else {
                self.apply_storage_eviction(
                    request.shard_id,
                    request.eviction_memory_pressure_threshold,
                    request.eviction_batch_limit,
                    request.eviction_dump_before_evict,
                )
            })
        } else {
            None
        };
        // The warm re-measure above feeds this stage's own pressure gate, so it is charged here
        // rather than to the dump that warmed the cache.
        let evict_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("evict".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_evict");
        check_cycle!(lifecycle_report, expiry_report, eviction_report);
        let page_log_plan_built = request.enable_block_reclaim
            && self.storage_dump_wal_sequence(request.shard_id).unwrap_or(0) > 0;
        let mut wal_reclaim_plan = if page_log_plan_built {
            self.storage_wal_reclaim_plan_for_round(
                request.shard_id,
                request.follower_replay_cursors.clone(),
                request.raft_snapshot_refs.clone(),
            )
        } else {
            StorageWalReclaimPlan {
                shard_id: request.shard_id,
                blocker_reasons: vec!["page_collection_has_no_published_log_work".to_string()],
                ..Default::default()
            }
        };
        check_cycle!(lifecycle_report, expiry_report, eviction_report);
        if !request.dry_run && roots.has_served_recipient()
            && page_log_plan_built && wal_reclaim_plan.safe_to_reclaim
        {
            if let Err(error) = self.index_log_store().commit_queued(request.shard_id) {
                errors.push(format!("index_commit_before_wal_trim_failed: {error}"));
            }
            check_cycle!(lifecycle_report, expiry_report, eviction_report);
        }
        let wal_reclaim_report = if request.enable_block_reclaim || request.enable_wal_reclaim {
            Some(if request.dry_run || !page_log_plan_built {
                StorageWalReclaimReport {
                    plan: wal_reclaim_plan.clone(),
                    applied: false,
                    ..StorageWalReclaimReport::default()
                }
            } else {
                self.apply_storage_wal_reclaim(wal_reclaim_plan.clone())
            })
        } else {
            None
        };
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report);
        let page_log_work = wal_reclaim_report.as_ref()
            .is_some_and(|report| report.wal_records_removed > 0 || report.wal_segments_dropped > 0);
        // ONE PINNED SLAB NO LONGER SUPPRESSES THE REST.
        //
        // The dependency plan already works out, per slab, which candidates are pinned and which
        // are free, and `reclaimable_block_slab_ids` has always named the free subset. Both
        // reclaim stages then threw that away and consulted `safe_to_reclaim` -- a single
        // store-wide boolean that is false whenever ANY candidate is blocked. A shard with one
        // slab behind a lagging follower's replay cursor collected nothing at all, for as long
        // as that follower stayed behind, however many other slabs were free.
        //
        // Gating per slab instead requires the purge below to take a LIST, and the two changes
        // only make sense together: a purge that ran because some slab was free, but still swept
        // the whole trash directory, would destroy exactly the quarantined slabs the plan had
        // blocked. That is a loss path, not an inefficiency, which is why the collector's
        // selection and the purge's selection move in the same commit.
        // HAND THE COLLECTOR THE TALLY BEFORE IT PLANS.
        //
        // Without a publish the block store falls back to its older `used_bytes` figure, which
        // sums the file sizes of the NEIGHBOURING slabs that are not collectable -- a quantity
        // that is zero for every candidate by construction and would be wrong rather than zero if
        // it ever were not. Published, `used_bytes` is the live block bytes on the slab itself.
        //
        // Free when the store's kept per-slab table is complete: the shards forward every change
        // to it on their own mutation path. Only an incomplete table falls back to the walk.
        self.refresh_block_slab_live_bytes();
        let reclaimable_block_slab_ids = block_gc_dependency_plan
            .reclaimable_block_slab_ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        if request.enable_block_reclaim
            && !request.dry_run
            && !plan.reclaim_candidates.is_empty()
            && !reclaimable_block_slab_ids.is_empty()
        {
            let retain_from_block_slab_id = plan
                .reclaim_candidates
                .iter()
                .map(|candidate| candidate.block_slab_id)
                .max()
                .unwrap_or_default()
                .saturating_add(1);
            // Retain slabs live in ANY shard sharing this engine's page_store, not just the
            // shard being cycled (see the module header): otherwise a slab whose blocks belong to
            // another shard is absent from this shard's live set and gets deleted.
            // The tally names the slabs below the floor it calls dead; only those are looked for,
            // in bucket slices. The whole walk is the fallback when the tally cannot be confirmed.
            let reclaim_live_refs = self
                .live_block_slab_ids_confirming_within(
                    ConfirmPurpose::Collect,
                    SLAB_CONFIRM_BUCKETS_PER_ROUND,
                    |tally| {
                    reclaimable_block_slab_ids
                        .iter()
                        .copied()
                        .filter(|block_slab_id| {
                            *block_slab_id < retain_from_block_slab_id && !tally.contains(block_slab_id)
                        })
                        .collect()
                    },
                )
                .map(|confirmed| confirmed.live)
                .unwrap_or_else(|| self.live_block_slab_ids_all_shards());
            match self.block_store.gc_slabs_before_with_live_refs_policy_limited(
                retain_from_block_slab_id,
                reclaim_live_refs,
                // garbage-ratio victim selection: collect the highest-garbage slabs first,
                // keeping slabs below the garbage floor. Floor 0 (the default) collects every
                // eligible slab as before.
                // THE WHOLE POLICY, not the garbage-floor constructor. That constructor writes
                // `max_destroy_slabs: 0` and `max_destroy_physical_bytes: 0`, and 0 in those two
                // fields means NO BOUND -- so while it was the only policy the scheduled cycle
                // built, a production round destroyed every eligible slab and the
                // `skipped_by_budget_*` figures it reports could never be anything but 0.
                BlockStoreGcPolicy {
                    max_scan_slabs: 0,
                    scan_after_slab_id: None,
                    max_destroy_slabs: request.block_gc_max_destroy_slabs_per_round,
                    max_destroy_physical_bytes: request
                        .block_gc_max_destroy_physical_bytes_per_round,
                    max_utility_score: None,
                    min_age_ms: None,
                    min_slab_garbage_basis_points: Some(
                        request.block_gc_min_slab_garbage_basis_points,
                    ),
                },
                true,
                Some(reclaimable_block_slab_ids.clone()),
            ) {
                Ok(report) => {
                    // The removed slabs' cache entries are not looked for: no index entry
                    // addresses those slabs any more, so the entries are unreachable and age out
                    // by eviction (see `run_gc_inner`). Finding them was a scan of the whole cache
                    // per slab. A WAL-resident sentinel id has no file and is never collected; its
                    // block is carried in its write's log record, which a read falls back to, so
                    // the guard below only ever drops a resident copy.
                    for block_slab_id in report
                        .removed_block_slab_ids
                        .iter()
                        .chain(report.delayed_destroy_block_slab_ids.iter())
                        .filter(|id| crate::wal_record::is_wal_resident(**id))
                    {
                        debug_assert!(!crate::wal_record::is_wal_resident(*block_slab_id), "collection removed WAL-resident slab {block_slab_id}");
                        let _ = self
                            .cache
                            .invalidate_page_segment(request.shard_id, *block_slab_id);
                    }
                    //
                    // THE RECORDED STALE RANGES FOR THOSE SLABS GO, THOUGH. The prune that
                    // bounds the record by the collector's own progress rather than only by its
                    // cap: a slab that has been removed, or quarantined for destruction, is no
                    // longer carrying bytes PENDING a discard -- it is carrying bytes the collector
                    // has taken, which `reclaimable_physical_bytes` already reports. Leaving the
                    // ranges here would count the same garbage in two fields of one report and
                    // would keep `compaction_recommended` true over slabs that no longer exist.
                    let _ = self.discard_recorded_stale_ranges(
                        report
                            .removed_block_slab_ids
                            .iter()
                            .chain(report.delayed_destroy_block_slab_ids.iter())
                            .copied()
                            .collect::<Vec<_>>(),
                    );
                }
                Err(err) => errors.push(format!("reclaim_page: {err}")),
            }
        }

        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report);
        if let Some(report) = lifecycle_report.as_mut() {
            let mut lifecycle_request = plan_request.clone();
            lifecycle_request.purge_delayed_destroy = lifecycle_request.purge_delayed_destroy
                && !reclaimable_block_slab_ids.is_empty();
            lifecycle_request.purge_delayed_destroy_slab_ids =
                Some(reclaimable_block_slab_ids.iter().copied().collect());
            let purge = if roots.has_served_recipient() {
                self.try_purge_storage_delayed_destroy(&lifecycle_request).unwrap_or_else(|status| {
                    errors.push(format!("purge: {}: {}", status.code, status.message));
                    Default::default()
                })
            } else {
                self.purge_storage_delayed_destroy(&lifecycle_request)
            };
            report.delayed_destroy_purged_slabs = purge.purged_block_slab_ids;
            report.delayed_destroy_purged_bytes = purge.purged_physical_bytes;
            report.delayed_destroy_restored_slabs = purge.restored_block_slab_ids;
            report.delayed_destroy_restored_bytes = purge.restored_physical_bytes;
            report.refresh_public_lifecycle_metrics();
        }
        self.refresh_block_slab_live_bytes();
        let reclaim_block_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("reclaim_page".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_reclaim_page");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report);
        if request.enable_index_gc && !page_log_plan_built {
            wal_reclaim_plan = self.storage_wal_reclaim_plan_for_round(
                request.shard_id,
                request.follower_replay_cursors.clone(),
                request.raft_snapshot_refs.clone(),
            );
        }
        if request.enable_index_gc && !request.dry_run {
            if let Some(report) = lifecycle_report.as_mut() {
                report.manifest_prune_plan = self.bucket_dump_manifest_prune_plan_with_follower_cursors(
                    request.shard_id,
                    request.follower_replay_cursors.clone(),
                );
                report.install_roll_forward_reports =
                    self.roll_forward_bucket_dump_installs(request.shard_id);
                report.manifest_prune_report = Some(
                    self.apply_bucket_dump_manifest_prune_with_follower_cursors(
                        request.shard_id,
                        request.follower_replay_cursors.clone(),
                    ),
                );
                if let Some(error) = report.manifest_prune_report.as_ref()
                    .and_then(|prune| prune.error.as_ref())
                {
                    errors.push(format!("index_gc: {}: {}", error.code, error.message));
                }
                report.refresh_public_lifecycle_metrics();
            }
        }
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_install_prune_before_catalog");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report);
        if request.enable_index_gc && !request.dry_run {
            self.maybe_dump_index_catalog(request.shard_id);
        }
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_catalog_before_index_gc_report");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report);
        let index_gc_report = Some(self.storage_index_gc_report(
            &plan,
            &wal_reclaim_plan,
            lifecycle_report.as_ref(),
            &request,
        ));

        let index_gc_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("index_gc".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_index_gc");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report, index_gc_report);
        stages.push(StorageManagerStageReport {
            duration_ms: reclaim_wal_span.duration_ms,
            duration_us: reclaim_wal_span.duration_us,
            walk: reclaim_wal_span.walk,
            stage: "reclaim_wal".to_string(),
            wal_resident_blocks_materialised,
            enabled: request.enable_wal_reclaim,
            applied: request.enable_wal_reclaim && !request.dry_run
                && (wal_resident_blocks_materialised > 0 || lifecycle_report.as_ref()
                    .and_then(|report| report.dump_manifest.as_ref()).is_some()),
            skipped: !request.enable_wal_reclaim
                || plan.dump_delayed,
            reason: if !request.enable_wal_reclaim {
                "dirty slot dump disabled".to_string()
            } else if plan.dump_delayed {
                "dirty slot dump delayed until the configured undumped log threshold is reached"
                    .to_string()
            } else {
                "published dirty slot dumps; physical log retirement is deferred to page collection".to_string()
            },
            selected_buckets: plan.selected_dump_buckets.clone(),
            pressure_signal:
                "dirty_slots+undumped_wal_bytes"
                    .to_string(),
            pressure_score: pressure_signals
                .undumped_wal_records
                .saturating_add(pressure_signals.wal_bytes)
                .saturating_add(pressure_signals.index_log_bytes),
            pressure_threshold: request.min_undumped_wal_records,
            pressure_triggered: request.enable_wal_reclaim
                && !plan.dump_delayed,
            candidate_count: plan.dirty_bucket_count,
            skipped_count: plan
                .dirty_bucket_count
                .saturating_sub(plan.selected_dump_buckets.len()),
            before_bytes: bucket_logical_bytes,
            after_bytes: bucket_logical_bytes,
            live_bytes: bucket_logical_bytes,
            dirty_bucket_count: plan.dirty_bucket_count,
            undumped_wal_records: plan.undumped_wal_records,
            dumped_bucket_count: lifecycle_report
                .as_ref()
                .and_then(|report| report.dump_manifest.as_ref())
                .map(|manifest| manifest.bucket_ids.len())
                .unwrap_or_default(),
            ..StorageManagerStageReport::default()
        });

        stages.push(StorageManagerStageReport {
            duration_ms: expire_span.duration_ms,
            duration_us: expire_span.duration_us,
            walk: expire_span.walk,
            stage: "expire".to_string(),
            enabled: request.enable_expire,
            applied: request.enable_expire && !request.dry_run,
            skipped: !request.enable_expire,
            reason: if request.enable_expire {
                "swept expired logical records and persisted index updates".to_string()
            } else {
                "expire disabled".to_string()
            },
            pressure_signal: "expired_hot_slots+cold_slots+scan_cursors+load_on_expire_debt"
                .to_string(),
            pressure_score: expiry_report
                .as_ref()
                .map(|report| report.expired_records_removed as u64)
                .unwrap_or(pressure_signals.expired_bucket_object_scan_debt as u64),
            pressure_threshold: 1,
            pressure_triggered: pressure_signals.expired_bucket_object_scan_debt > 0
                || expiry_report
                    .as_ref()
                    .map(|report| report.expired_records_removed > 0)
                    .unwrap_or(false),
            before_bytes: bucket_logical_bytes,
            after_bytes: bucket_logical_bytes,
            expired_records_removed: expiry_report
                .as_ref()
                .map(|report| report.expired_records_removed)
                .unwrap_or_default(),
            candidate_count: expiry_report
                .as_ref()
                .map(|report| report.scanned_records)
                .unwrap_or(pressure_signals.expired_bucket_object_scan_debt),
            skipped_count: expiry_report
                .as_ref()
                .map(|report| report.skipped_records)
                .unwrap_or_default(),
            ..StorageManagerStageReport::default()
        });

        stages.push(StorageManagerStageReport {
            duration_ms: evict_span.duration_ms,
            duration_us: evict_span.duration_us,
            walk: evict_span.walk,
            stage: "evict".to_string(),
            enabled: request.enable_evict,
            applied: eviction_report
                .as_ref()
                .map(|report| {
                    report.cache_entries_removed > 0
                        || report.cache_disk_bytes_removed > 0
                        || report.dropped_object_count > 0
                        || report.bucket_index_buckets_released > 0
                })
                .unwrap_or(false),
            skipped: !request.enable_evict
                || eviction_report
                    .as_ref()
                    .map(|report| !report.pressure_gate_open)
                    .unwrap_or(true),
            reason: if !request.enable_evict {
                "evict disabled".to_string()
            } else if eviction_report
                .as_ref()
                .map(|report| !report.pressure_gate_open)
                .unwrap_or(false)
            {
                eviction_report.as_ref().map(|report| report.skipped_reason.clone()).unwrap_or_default()
            } else if eviction_report
                .as_ref()
                .map(|report| report.cooldown)
                .unwrap_or(false)
            {
                "eviction entered cooldown because pressure did not decrease".to_string()
            } else {
                "evicted weighted slot/object victims under memory/cache pressure".to_string()
            },
            pressure_signal:
                "weighted_slot_object_eviction+memory_pressure_gate+bucket_index_resident+batch_limit"
                    .to_string(),
            // The index term belongs HERE and only here among the stages: evict is the one stage
            // that can release it.
            pressure_score: pressure_signals
                .memory_cache_pressure_score
                .saturating_add(pressure_signals.disk_cache_bytes)
                .saturating_add(pressure_signals.bucket_index_resident_bytes)
                .saturating_add(
                    eviction_report
                        .as_ref()
                        .map(|report| {
                            report.cache_entries_removed as u64 + report.cache_disk_bytes_removed
                        })
                        .unwrap_or_default(),
                ),
            pressure_threshold: eviction_limit.unwrap_or(0),
            pressure_triggered: eviction_report.as_ref().is_some_and(|report| report.pressure_gate_open),
            before_bytes: eviction_report
                .as_ref()
                .map(|report| report.pressure_before)
                .unwrap_or_default(),
            after_bytes: eviction_report
                .as_ref()
                .map(|report| report.pressure_after)
                .unwrap_or_default(),
            cache_entries_removed: eviction_report
                .as_ref()
                .map(|report| report.cache_entries_removed)
                .unwrap_or_default(),
            cache_disk_bytes_removed: eviction_report
                .as_ref()
                .map(|report| report.cache_disk_bytes_removed)
                .unwrap_or_default(),
            selected_buckets: eviction_report
                .as_ref()
                .map(|report| {
                    report
                        .selected_victims
                        .iter()
                        .map(|victim| victim.routing_bucket)
                        .collect()
                })
                .unwrap_or_default(),
            candidate_count: eviction_report
                .as_ref()
                .map(|report| report.selected_victims.len())
                .unwrap_or_default(),
            eviction_pressure_before: eviction_report
                .as_ref()
                .map(|report| report.pressure_before)
                .unwrap_or_default(),
            eviction_pressure_after: eviction_report
                .as_ref()
                .map(|report| report.pressure_after)
                .unwrap_or_default(),
            eviction_cooldown: eviction_report
                .as_ref()
                .map(|report| report.cooldown)
                .unwrap_or(false),
            eviction_buckets_released: eviction_report
                .as_ref()
                .map(|report| report.bucket_index_buckets_released)
                .unwrap_or_default(),
            eviction_blocks_released: eviction_report
                .as_ref()
                .map(|report| report.bucket_index_blocks_released)
                .unwrap_or_default(),
            eviction_release_refused: eviction_report
                .as_ref()
                .map(|report| report.bucket_index_release_refused)
                .unwrap_or_default(),
            dropped_object_count: eviction_report
                .as_ref()
                .map(|report| report.dropped_object_count)
                .unwrap_or_default(),
            ..StorageManagerStageReport::default()
        });

        stages.push(StorageManagerStageReport {
            duration_ms: reclaim_block_span.duration_ms,
            duration_us: reclaim_block_span.duration_us,
            walk: reclaim_block_span.walk,
            stage: "reclaim_page".to_string(),
            enabled: request.enable_block_reclaim,
            applied: request.enable_block_reclaim
                && !request.dry_run
                && (page_log_work || lifecycle_report
                    .as_ref()
                    .map(|report| !report.delayed_destroy_purged_slabs.is_empty())
                    .unwrap_or(false)),
            skipped: !request.enable_block_reclaim
                || (!page_log_work && (plan.reclaim_candidates.is_empty()
                    || reclaimable_block_slab_ids.is_empty())),
            reason: if !request.enable_block_reclaim {
                "block reclaim disabled".to_string()
            } else if page_log_work {
                "retired published log segments under the durable dump and retention frontiers".to_string()
            } else if plan.reclaim_candidates.is_empty() {
                "no stale or delayed-destroy block segments are reclaimable".to_string()
            } else if reclaimable_block_slab_ids.is_empty() {
                format!(
                    "block GC refused because retained dependencies remain: {}",
                    block_gc_dependency_plan.blocker_reasons.join(",")
                )
            } else {
                "reclaimed delayed-destroy block segments selected by stale-byte pressure"
                    .to_string()
            },
            pressure_signal:
                "published_log_frontier+stale_block_bytes+delayed_destroy_backlog+stale_density+dependency_retention"
                    .to_string(),
            pressure_score: pressure_signals
                .stale_block_bytes
                .saturating_add(pressure_signals.delayed_destroy_bytes)
                .saturating_add(pressure_signals.block_slab_stale_density_basis_points),
            pressure_threshold: 1,
            pressure_triggered: request.enable_block_reclaim
                && (page_log_work || (!plan.reclaim_candidates.is_empty()
                    && !reclaimable_block_slab_ids.is_empty())),
            candidate_count: reclaim_candidate_count,
            skipped_count: reclaim_skipped_count
                .saturating_add(block_gc_dependency_plan.blocked_block_slab_ids.len()),
            before_bytes: reclaim_live_bytes + reclaim_stale_bytes,
            after_bytes: reclaim_live_bytes,
            live_bytes: reclaim_live_bytes,
            stale_bytes: reclaim_stale_bytes,
            selected_block_slab_ids: block_gc_dependency_plan.reclaimable_block_slab_ids.clone(),
            wal_records_removed: wal_reclaim_report.as_ref()
                .map(|report| report.wal_records_removed).unwrap_or_default(),
            retain_from_wal_sequence: wal_reclaim_report.as_ref()
                .map(|report| report.plan.retain_from_wal_sequence).unwrap_or_default(),
            retention_blockers: wal_reclaim_report.as_ref()
                .map(|report| report.plan.follower_cursor_block_count + report.plan.raft_snapshot_block_count)
                .unwrap_or_default(),
            block_slabs_reclaimed: lifecycle_report
                .as_ref()
                .map(|report| report.delayed_destroy_purged_slabs.len())
                .unwrap_or_default(),
            block_bytes_reclaimed: lifecycle_report
                .as_ref()
                .map(|report| report.delayed_destroy_purged_bytes)
                .unwrap_or_default(),
            ..StorageManagerStageReport::default()
        });

        stages.push(StorageManagerStageReport {
            duration_ms: index_gc_span.duration_ms,
            duration_us: index_gc_span.duration_us,
            walk: index_gc_span.walk,
            stage: "index_gc".to_string(),
            enabled: request.enable_index_gc,
            applied: request.enable_index_gc
                && !request.dry_run
                && (lifecycle_report
                    .as_ref()
                    .and_then(|report| report.manifest_prune_report.as_ref())
                    .map(|report| {
                        !report.removed_manifest_ids.is_empty() || report.removed_marker_files > 0
                    })
                    .unwrap_or(false)
                    || index_gc_report
                        .as_ref()
                        .map(|report| report.applied)
                        .unwrap_or(false)),
            skipped: !request.enable_index_gc,
            reason: if let Some(error) = lifecycle_report.as_ref()
                .and_then(|report| report.manifest_prune_report.as_ref())
                .and_then(|prune| prune.error.as_ref())
            {
                format!("manifest prune failed: {}: {}", error.code, error.message)
            } else if request.enable_index_gc {
                "pruned obsolete manifests, rolled forward safe install markers, and applied thresholded index-log GC"
                    .to_string()
            } else {
                "index GC disabled".to_string()
            },
            pressure_signal: "obsolete_manifests+install_markers+index_log_bytes+usage_ratio+max_entries"
                .to_string(),
            pressure_score: lifecycle_report
                .as_ref()
                .map(|report| {
                    report
                        .manifest_prune_report
                        .as_ref()
                        .map(|prune| prune.removed_manifest_ids.len() + prune.removed_marker_files)
                        .unwrap_or_default()
                        + report.install_roll_forward_reports.len()
                })
                .unwrap_or_default() as u64
                + pressure_signals.follower_cursor_retention_blockers as u64
                + pressure_signals.raft_snapshot_retention_blockers as u64
                + index_gc_report
                    .as_ref()
                    .map(|report| {
                        report
                            .bytes_before
                            .saturating_add(report.usage_ratio_basis_points)
                    })
                    .unwrap_or_default(),
            pressure_threshold: index_gc_report
                .as_ref()
                .map(|report| {
                    report
                        .bytes_threshold
                        .max(report.usage_ratio_trigger_basis_points)
                })
                .unwrap_or(1),
            pressure_triggered: request.enable_index_gc
                && (lifecycle_report
                    .as_ref()
                    .map(|report| {
                        report.manifest_prune_report.is_some()
                            || !report.install_roll_forward_reports.is_empty()
                    })
                    .unwrap_or(false)
                    || index_gc_report
                        .as_ref()
                        .map(|report| report.threshold_triggered || report.usage_ratio_triggered)
                        .unwrap_or(false)),
            candidate_count: lifecycle_report
                .as_ref()
                .map(|report| {
                    report
                        .manifest_prune_report
                        .as_ref()
                        .map(|prune| prune.removed_manifest_ids.len() + prune.removed_marker_files)
                        .unwrap_or_default()
                        + report.install_roll_forward_reports.len()
                })
                .unwrap_or_default()
                + index_gc_report
                    .as_ref()
                    .map(|report| report.removable_records_before_budget)
                    .unwrap_or_default(),
            skipped_count: lifecycle_report
                .as_ref()
                .map(|report| report.manifest_prune_plan.blocked_manifest_ids.len())
                .unwrap_or_default()
                + index_gc_report
                    .as_ref()
                    .map(|report| {
                        report
                            .removable_records_before_budget
                            .saturating_sub(report.records_removed)
                    })
                    .unwrap_or_default(),
            before_bytes: index_gc_report
                .as_ref()
                .map(|report| report.bytes_before)
                .unwrap_or_default(),
            after_bytes: index_gc_report
                .as_ref()
                .map(|report| report.bytes_after)
                .unwrap_or_default(),
            manifest_pruned_count: lifecycle_report
                .as_ref()
                .and_then(|report| report.manifest_prune_report.as_ref())
                .map(|report| report.removed_manifest_ids.len() + report.removed_marker_files)
                .unwrap_or_default(),
            install_roll_forward_count: lifecycle_report
                .as_ref()
                .map(|report| report.install_roll_forward_reports.len())
                .unwrap_or_default(),
            index_log_records_removed: index_gc_report
                .as_ref()
                .map(|report| report.records_removed)
                .unwrap_or_default(),
            // From the plan the report was built from, which this cycle always builds: the report
            // leaves the floor out when it takes a cheap exit, and this row never did.
            retain_from_index_log_sequence: index_gc_report
                .as_ref()
                .map(|_| wal_reclaim_plan.retain_from_index_log_sequence)
                .unwrap_or_default(),
            retention_blockers: if request.enable_index_gc {
                wal_reclaim_plan.follower_cursor_block_count + wal_reclaim_plan.raft_snapshot_block_count
            } else {
                0
            },
            ..StorageManagerStageReport::default()
        });

        // Use the same victims as the periodic scheduler. Multiple fully live slabs, or
        // collector-only slabs, do not justify copying otherwise unchanged live blocks.
        let drain_block_slab_ids = compaction_drain_block_slab_ids(&plan.reclaim_candidates);
        let should_compact = request.enable_block_compaction
            && !request.dry_run
            && !drain_block_slab_ids.is_empty();
        let compaction_report = if should_compact {
            match self.compact_shard_blocks_sliced_reported(request.shard_id, Some(drain_block_slab_ids.clone())) {
                Ok(report) => Some(report),
                Err(err) => {
                    errors.push(format!("compact: {}", err.message));
                    None
                }
            }
        } else {
            None
        };
        let compact_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("compact".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_compact");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report, index_gc_report, compaction_report);
        stages.push(StorageManagerStageReport {
            duration_ms: compact_span.duration_ms,
            duration_us: compact_span.duration_us,
            walk: compact_span.walk,
            stage: "compact".to_string(),
            enabled: request.enable_block_compaction,
            applied: compaction_report.is_some(),
            skipped: !request.enable_block_compaction
                || request.dry_run
                || drain_block_slab_ids.is_empty(),
            reason: if !request.enable_block_compaction {
                "block compaction disabled".to_string()
            } else if request.dry_run {
                "dry run reports compaction pressure without rewriting blocks".to_string()
            } else if drain_block_slab_ids.is_empty() {
                "compaction skipped because no live blocks occupy drain slabs"
                    .to_string()
            } else {
                "relocated live model blocks from selected drain slabs".to_string()
            },
            pressure_signal: "model_layout_compaction_debt+stale_segment_density".to_string(),
            pressure_score: pressure_signals
                .compaction_debt_score
                .saturating_add(pressure_signals.block_slab_stale_density_basis_points),
            pressure_threshold: 1,
            pressure_triggered: should_compact,
            candidate_count: drain_block_slab_ids.len(),
            skipped_count: reclaim_candidate_count.saturating_sub(drain_block_slab_ids.len()),
            before_bytes: bucket_physical_bytes,
            after_bytes: compaction_report
                .as_ref()
                .map(|_| bucket_logical_bytes)
                .unwrap_or(bucket_physical_bytes),
            live_bytes: bucket_logical_bytes,
            stale_bytes: reclaim_stale_bytes,
            selected_block_slab_ids: drain_block_slab_ids.iter().copied().collect(),
            compacted_block_slab_id: compaction_report
                .as_ref()
                .map(|report| report.compacted_block_slab_id),
            rewritten_block_refs: compaction_report
                .as_ref()
                .map(|report| report.rewritten_block_refs)
                .unwrap_or_default(),
            ..StorageManagerStageReport::default()
        });

        let reap_metrics_span = StageSpan::close(&mut stage_clock);
        stage_boundary_order.push("reap_metrics".to_string());
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "after_reap_metrics");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report, index_gc_report, compaction_report);
        stages.push(StorageManagerStageReport {
            duration_ms: reap_metrics_span.duration_ms,
            duration_us: reap_metrics_span.duration_us,
            walk: reap_metrics_span.walk,
            stage: "reap_metrics".to_string(),
            enabled: true,
            applied: !request.dry_run,
            // An unmeasured round says so HERE, in the stage an operator reads for these
            // numbers, rather than leaving them to be read as a shard that emptied itself.
            reason: if live_block_summaries_measured {
                "reported slot/block/cache pressure metrics for the completed cycle".to_string()
            } else {
                "the round did not walk the live blocks: the slot and block counts on this stage \
are NOT MEASURED and read 0, they are not a measurement of zero"
                    .to_string()
            },
            skipped: !live_block_summaries_measured,
            pressure_signal: "slot_block_cache_metrics".to_string(),
            pressure_score: bucket_count as u64 + bucket_block_ref_count,
            pressure_threshold: 1,
            pressure_triggered: bucket_summaries
                .map(|summaries| !summaries.is_empty())
                .unwrap_or(false),
            before_bytes: bucket_physical_bytes,
            after_bytes: bucket_physical_bytes,
            live_bytes: bucket_logical_bytes,
            stale_bytes: reclaim_stale_bytes,
            metrics_bucket_count: bucket_count,
            metrics_block_ref_count: bucket_block_ref_count,
            ..StorageManagerStageReport::default()
        });
        let phase_executor =
            StorageManagerPhaseExecutor::new(cycle_started_unix_ms, cycle_started_at);
        let (round_duration_ms, round_duration_us) = phase_executor.annotate_reports(
            &mut stages,
            &errors,
            pressure_signals.follower_cursor_retention_blockers
                + pressure_signals.raft_snapshot_retention_blockers,
        );

        let production_parity_slice = errors.is_empty()
            && stage_boundary_order == native_stage_order
            && native_stage_order
                .iter()
                .all(|stage| stages.iter().any(|report| &report.stage == stage))
            && stages.iter().all(|stage| stage.enabled);
        #[cfg(test)]
        observe_owner_stage(self, request.shard_id, "before_return");
        check_cycle!(lifecycle_report, expiry_report, eviction_report, wal_reclaim_report, index_gc_report, compaction_report);
        StorageManagerCycleReport {
            shard_id: request.shard_id,
            duration_ms: round_duration_ms,
            duration_us: round_duration_us,
            dry_run: request.dry_run,
            native_stage_order,
            stage_boundary_order,
            completed: errors.is_empty(),
            production_parity_slice,
            pressure_snapshot: pressure_signals.clone(),
            pressure_signals,
            stages,
            plan,
            lifecycle_report,
            expiry_report,
            compaction_report,
            wal_reclaim_report,
            index_gc_report,
            eviction_report,
            block_gc_dependency_plan,
            errors,
        }
    }
}

#[cfg(test)]
mod shared_cycle_tests {
    use super::*;
    use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};

    struct Mount(SharedRoots);

    impl Drop for Mount {
        fn drop(&mut self) {
            stop_shared_roots(&self.0);
        }
    }

    fn mounted(base: &std::path::Path) -> (Mount, TemporalEngine) {
        let roots = SharedRoots::under(&base.join("indexes"), &base.join("blocks"));
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "cycle/").unwrap();
        let mount = Mount(roots);
        let engine = TemporalEngine::with_local_dirs(
            64 << 20, base.join("cache"), base.join("blocks"), base.join("indexes"),
        );
        engine.load_shard(1);
        (mount, engine)
    }

    #[test]
    fn matrixobject_cycle_prepare_shares_the_owner_clock_and_skips_dry_runs() {
        let dir = tempfile::tempdir().unwrap();
        let (_mount, engine) = mounted(dir.path());
        let _flusher = crate::index_log::flusher_in_test(false);
        let log = engine.index_log_store();
        let cycle = |enabled, dry_run| engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: 1, dry_run, enable_prepare: enabled,
            enable_wal_reclaim: false, enable_block_reclaim: false, enable_block_compaction: false,
            enable_evict: false, enable_expire: false, enable_index_gc: false,
            ..Default::default()
        });
        let base = log.last_sequence_unflushed(1);
        assert!(cycle(true, true).completed);
        assert!(cycle(false, false).completed);
        assert_eq!(log.last_sequence_unflushed(1), base);
        engine.block_store().prepare_next_slab_for_shard(
            1, crate::storage_config::effective_block_slab_target_bytes(),
        ).unwrap();
        let base = log.last_sequence_unflushed(1);
        let owner = engine.shards.handle(1).unwrap();
        let held = owner.try_prepare_refresh().unwrap();
        assert!(cycle(true, false).completed);
        assert_eq!(log.last_sequence_unflushed(1), base);
        drop(held);
        let before = std::time::Instant::now();
        assert!(cycle(true, false).completed);
        assert_eq!(log.last_sequence_unflushed(1), base + 1);
        let stamp = engine.refresh_prepare_meta_at(1, before).unwrap().unwrap();
        assert!(stamp >= before);
        assert_eq!(log.last_sequence_unflushed(1), base + 1);
    }

    #[test]
    fn matrixobject_cycle_stops_at_each_observed_fence() {
        for (boundary, count) in [
            ("after_prepare", 1),
            ("after_materialize_before_lifecycle", 1),
            ("after_reclaim_wal", 2),
            ("after_expire", 3),
            ("after_evict", 4),
            ("after_reclaim_page", 5),
            ("after_install_prune_before_catalog", 5),
            ("after_catalog_before_index_gc_report", 5),
            ("after_index_gc", 6),
            ("after_compact", 7),
            ("after_reap_metrics", 8),
            ("before_return", 8),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (_mount, engine) = mounted(dir.path());
            let run = || engine.run_storage_manager_cycle(StorageManagerCycleRequest {
                shard_id: 1, ..Default::default()
            });
            let report = with_owner_stage_observer(move |engine, _, name| {
                if name == boundary { engine.maintenance_roots().fence_layout_for_test(1); }
            }, run);
            assert!(!report.completed && !report.production_parity_slice);
            assert_eq!(report.errors, ["maintenance_root_fenced"], "{boundary}");
            assert_eq!(report.stage_boundary_order, report.native_stage_order[..count], "{boundary}");
            let refused = run();
            assert_eq!(refused.errors, ["maintenance_root_fenced"]);
            assert!(refused.stages.is_empty() && refused.stage_boundary_order.is_empty());
        }
    }

    #[test]
    fn matrixobject_cycle_keeps_dump_timings_when_cleanup_refreshes_gauges() {
        let dir = tempfile::tempdir().unwrap();
        let (_mount, engine) = mounted(dir.path());
        let write = engine.execute(crate::types::ExecuteRequest {
            shard_id: 1,
            command: crate::types::Command::StringSet {
                key: "measured".to_owned(),
                value: vec![7; 64],
            },
        });
        assert!(write.status.ok);
        let cycle = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: 1,
            min_undumped_wal_records: 1,
            enable_wal_reclaim: true,
            enable_block_reclaim: true,
            enable_index_gc: true,
            ..Default::default()
        });
        assert!(cycle.completed, "{:?}", cycle.errors);
        let mut report = cycle.lifecycle_report.unwrap();
        assert!(report.dump_manifest.is_some());
        for key in ["timing_plan_us", "timing_dump_us", "timing_after_dump_us",
                    "timing_dump_phase_wal_dependency_proof_us"] {
            assert!(report.storage_lifecycle_metrics.contains_key(key), "{key}");
        }
        report.storage_lifecycle_metrics.insert("timing_dump_us".into(), 123);
        report.storage_lifecycle_metrics.insert("physical_reclaimed_bytes".into(), u64::MAX);
        report.refresh_public_lifecycle_metrics();
        assert_eq!(report.storage_lifecycle_metrics["timing_dump_us"], 123);
        assert_eq!(report.storage_lifecycle_metrics["physical_reclaimed_bytes"],
                   report.delayed_destroy_purged_bytes);
    }

    #[test]
    fn matrixobject_cycle_retries_index_commit_before_retiring_wal() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) { crate::wal::set_wal_segment_bytes_for_test(None); }
        }
        let _reset = Reset;
        let _flusher = crate::index_log::flusher_in_test(false);
        crate::wal::set_wal_segment_bytes_for_test(Some(1024));
        let dir = tempfile::tempdir().unwrap();
        let (_mount, engine) = mounted(dir.path());
        for _ in 0..4 {
            for item in 0..128 {
                let response = engine.execute(crate::types::ExecuteRequest {
                    shard_id: 1,
                    command: crate::types::Command::StringSet {
                        key: format!("cycle-{item:07}"), value: vec![7; 64],
                    },
                });
                assert!(response.status.ok);
            }
        }
        let wal = engine.write_ahead_log_store();
        wal.flush(1).unwrap();
        let run = |publish| engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: 1, enable_prepare: false, enable_evict: false, enable_expire: false,
            enable_wal_reclaim: publish, enable_block_reclaim: !publish,
            enable_block_compaction: false, enable_index_gc: false,
            max_dump_buckets_per_round: 0, min_undumped_wal_records: 1,
            ..Default::default()
        });
        let dump = run(true);
        assert!(dump.completed && dump.lifecycle_report.unwrap().dump_manifest.is_some());
        let before = wal.sealed_wal_pieces(1);
        assert!(before.len() >= 3);
        let log = engine.index_log_store();
        log.commit_queued(1).unwrap();
        let _queue = crate::index_log::group_write_in_test(true);
        let failed = with_owner_stage_observer(|engine, shard, name| {
            if name == "after_evict" {
                let log = engine.index_log_store();
                log.refresh_meta(shard).unwrap();
                assert!(log.queued_records_for_test(shard) > 0);
                crate::index_log::fail_next_pending_index_write_for_test();
            }
        }, || run(false));
        assert!(!failed.completed && failed.wal_reclaim_report.is_none());
        assert!(failed.errors.iter().any(|e| e.starts_with("index_commit_before_wal_trim_failed")));
        assert_eq!(wal.sealed_wal_pieces(1), before);
        assert!(log.retry_frames_for_test(1) > 0);
        let retry = run(false);
        assert!(retry.completed, "{:?}", retry.errors);
        assert_eq!(log.retry_frames_for_test(1), 0);
        assert!(retry.wal_reclaim_report.unwrap().applied);
        assert!(wal.sealed_wal_pieces(1).len() < before.len());
    }
}
