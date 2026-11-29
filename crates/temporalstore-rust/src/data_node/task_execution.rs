// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Compaction/GC task execution, extracted from data_node.rs.

use super::*;

pub(super) fn run_compaction_inner(
    inner: &DataNodeRuntimeInner,
    request: CompactionRequest,
) -> CompactionResponse {
    run_compaction_inner_draining(inner, request, None)
}

/// The same task, optionally restricted to the slabs the caller wants emptied.
///
/// `None` relocates every live block, which is what a queued compaction task and the operator
/// RPC mean. `Some` is what the periodic maintenance round issues: it already knows which
/// slabs carry dead space that objects still hold blocks on, and those are the only slabs a
/// relocation can recover anything for.
pub(super) fn run_compaction_inner_draining(
    inner: &DataNodeRuntimeInner,
    request: CompactionRequest,
    drain_block_slab_ids: Option<BTreeSet<u64>>,
) -> CompactionResponse {
    let compaction = match drain_block_slab_ids {
        Some(drain_block_slab_ids) => inner
            .engine
            .compact_shard_blocks_draining(request.shard_id, drain_block_slab_ids),
        None => inner.engine.compact_shard_blocks(request.shard_id),
    };
    let (
        status,
        compacted_objects,
        relocated_bytes,
        rewritten_object_blocks,
        delete_marked_object_ids_before,
        delete_marked_object_ids_after,
        model_layouts,
        previous_block_slab_id,
        compacted_block_slab_id,
        stale_block_slab_ids,
        before,
        after,
    ) = match compaction {
        Ok(report) => (
            Status::ok(),
            report.rewritten_block_refs,
            report.relocated_bytes,
            report.rewritten_object_blocks,
            report.delete_marked_object_ids_before,
            report.delete_marked_object_ids_after,
            report.model_layouts,
            report.previous_block_slab_id,
            report.compacted_block_slab_id,
            report.stale_block_slab_ids,
            report.before,
            report.after,
        ),
        Err(status) => (
            status,
            0,
            0,
            0,
            0,
            0,
            Vec::new(),
            0,
            0,
            Vec::new(),
            ShardCompactionUtilityReport::default(),
            ShardCompactionUtilityReport::default(),
        ),
    };
    inner
        .stats
        .lock()
        .expect("runtime stats lock poisoned")
        .compaction_runs += 1;
    CompactionResponse {
        status,
        shard_id: request.shard_id,
        compacted_objects,
        relocated_bytes,
        rewritten_object_blocks,
        delete_marked_object_ids_before,
        delete_marked_object_ids_after,
        model_layouts,
        previous_block_slab_id,
        compacted_block_slab_id,
        stale_block_slab_ids,
        before,
        after,
    }
}

pub(super) fn run_compaction_background_draining(
    inner: &DataNodeRuntimeInner,
    shard_id: ShardId,
    drain_block_slab_ids: BTreeSet<u64>,
) -> Status {
    // ALWAYS THE SLICED PASS. The whole round held the shard write guard from validation to the
    // published index, so every writer waited for the entire stage (measured 1.8 s on a quiet round
    // at 100k keys). The sliced pass answers a drain with nothing on it from the per-slab tally
    // without a walk, takes the guard once per slice, and walks the buckets after a cursor.
    let result = inner.engine.compact_shard_blocks_draining_sliced(
        shard_id,
        drain_block_slab_ids,
        crate::engine::COMPACTION_ROUND_BUCKETS,
    );
    inner.stats.lock().expect("runtime stats lock poisoned").compaction_runs += 1;
    match result {
        Ok(()) => Status::ok(),
        Err(status) => status,
    }
}

thread_local! {
    /// Lifecycle plans built at the end of a collection on THIS thread, and heap trims it asked
    /// for. Per thread for the same reason as the walk count below.
    static GC_LIFECYCLE_PLANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static GC_HEAP_TRIMS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn gc_lifecycle_plans() -> u64 {
    GC_LIFECYCLE_PLANS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn gc_heap_trims() -> u64 {
    GC_HEAP_TRIMS.with(std::cell::Cell::get)
}

thread_local! {
    /// How many times collection on THIS thread fell back to walking every shard's index for its
    /// live slab set. Per thread because the guard reads it around a call made on its own thread,
    /// and a process-wide count would also move for every other test running beside it.
    static GC_LIVE_SET_WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// How many shards' indexes those walks visited. A walk confined to the owners of the
    /// collectable slabs visits fewer shards than are loaded; a walk of every shard visits all.
    static GC_SHARDS_WALKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// Makes the bucket-slice confirmation step aside, as it does for a tally that is not ready
    /// or a shard with released buckets, so a guard can reach the walk behind it.
    static SKIP_SLICED_CONFIRM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Shard indexes visited so far on this thread. For the guard.
#[cfg(test)]
pub(super) fn gc_shards_walked() -> u64 {
    GC_SHARDS_WALKED.with(std::cell::Cell::get)
}

/// Runs `round` with the bucket-slice confirmation stepping aside. For the guard.
#[cfg(test)]
pub(super) fn with_sliced_confirm_skipped<T>(round: impl FnOnce() -> T) -> T {
    SKIP_SLICED_CONFIRM.with(|skip| skip.set(true));
    let result = round();
    SKIP_SLICED_CONFIRM.with(|skip| skip.set(false));
    result
}

/// Walks made so far on this thread. For the guard.
#[cfg(test)]
pub(super) fn gc_live_set_walks() -> u64 {
    GC_LIVE_SET_WALKS.with(std::cell::Cell::get)
}

/// The slab ids collection has to keep, built the cheap way when the cheap way can be trusted.
///
/// WHAT IS ASKED OF THE TALLY IS NARROW. Collection only ever removes a slab below the retain
/// point that is neither live nor the one appends are landing in. If every such slab is accounted
/// for by the maintained per-slab tally, the retained manifests or the unpublished compaction
/// set, there is nothing for the walk to find, and the answer is the union of those, which costs
/// a map read instead of a pass over every index entry of every shard.
///
/// THE TALLY IS ONLY EVER BELIEVED IN THE SAFE DIRECTION. If it overstates what is live, a slab
/// stays a round longer. If it understates -- a counting bug, a door that forgot a charge -- the
/// slab it forgot reads as collectable, the candidate test below sees it, and the authoritative
/// walk runs and confirms it before anything is destroyed. So a wrong tally can cost a walk or a
/// skipped round and cannot cost a live slab; the walk stays the only thing that may say a slab
/// is dead.
fn live_block_slab_ids_for_collection(
    inner: &DataNodeRuntimeInner,
    retain_from_block_slab_id: u64,
    manifest_block_slab_ids: &std::collections::BTreeSet<u64>,
) -> Vec<u64> {
    if let Some(from_tally) = inner.engine.live_block_slab_ids_from_tally() {
        if let Ok(on_disk) = inner.engine.block_store().slab_ids() {
            let active = inner.engine.block_store().active_block_slab_ids();
            let tally_live: std::collections::BTreeSet<u64> = from_tally.into_iter().collect();
            let anything_collectable = on_disk.iter().any(|block_slab_id| {
                *block_slab_id < retain_from_block_slab_id
                    && !active.contains(block_slab_id)
                    && !tally_live.contains(block_slab_id)
                    && !manifest_block_slab_ids.contains(block_slab_id)
            });
            if !anything_collectable {
                return tally_live.into_iter().collect();
            }
            // Something is collectable on the tally's word: confirm just those slabs in bucket
            // slices instead of walking every map of every shard under one guard.
            #[cfg(test)]
            let skip_sliced = SKIP_SLICED_CONFIRM.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let skip_sliced = false;
            let confirmed = if skip_sliced { None } else { inner.engine.live_block_slab_ids_confirming_within(
                crate::engine::ConfirmPurpose::Collect,
                crate::engine::SLAB_CONFIRM_BUCKETS_PER_ROUND,
                |tally| {
                on_disk
                    .iter()
                    .copied()
                    .filter(|block_slab_id| {
                        *block_slab_id < retain_from_block_slab_id
                            && !active.contains(block_slab_id)
                            && !tally.contains(block_slab_id)
                            && !manifest_block_slab_ids.contains(block_slab_id)
                    })
                    .collect()
            }) };
            // A pass still in flight keeps every candidate live: nothing is collected on a
            // confirmation that has not visited every bucket.
            if let Some(confirmed) = confirmed {
                return confirmed.live;
            }
            // The confirmation stepped aside. Before walking every shard, try walking only the
            // shards that own the collectable slabs.
            let candidates: std::collections::BTreeSet<u64> = on_disk
                .iter()
                .copied()
                .filter(|block_slab_id| {
                    *block_slab_id < retain_from_block_slab_id
                        && !active.contains(block_slab_id)
                        && !tally_live.contains(block_slab_id)
                        && !manifest_block_slab_ids.contains(block_slab_id)
                })
                .collect();
            if let Some(live) = live_block_slab_ids_from_owner_walks(inner, &candidates, tally_live) {
                return live;
            }
        }
    }
    GC_LIVE_SET_WALKS.with(|walks| walks.set(walks.get() + 1));
    GC_SHARDS_WALKED.with(|walked| {
        walked.set(walked.get() + inner.engine.loaded_shard_ids().len() as u64)
    });
    inner.engine.live_block_slab_ids_all_shards()
}

/// The live set when every collectable slab has an owning shard: walk only those owners.
///
/// A shard appends only into slabs its own writer opened, and the owner is recorded in the slab
/// itself and restored with it, so a block in a slab owned by shard X is referenced by shard X's
/// index and by no other. Whether such a slab is live is therefore a question about X alone, and
/// the authoritative walk can be confined to X instead of every loaded shard -- under X's lock
/// only, so writers to the other shards are not stalled behind it.
///
/// Everything that is not a candidate is kept on the tally's word, the safe direction: an
/// overstated tally delays a removal, it cannot cause one. A candidate is dead only if its
/// owner's walk does not name it. Returns `None`, and the caller walks every shard as before,
/// when any candidate has no owner (a slab from the shared legacy writer, which any shard may
/// have written into) or its owner is not loaded here.
fn live_block_slab_ids_from_owner_walks(
    inner: &DataNodeRuntimeInner,
    candidates: &std::collections::BTreeSet<u64>,
    tally_live: std::collections::BTreeSet<u64>,
) -> Option<Vec<u64>> {
    let descriptors = inner.engine.block_store().checkpoint_slab_descriptors(candidates);
    let loaded: std::collections::BTreeSet<u64> =
        inner.engine.loaded_shard_ids().into_iter().collect();
    let mut owners = std::collections::BTreeSet::new();
    for block_slab_id in candidates {
        let owner = descriptors.get(block_slab_id)?.owner_shard_id?;
        if !loaded.contains(&owner) {
            return None;
        }
        owners.insert(owner);
    }
    GC_LIVE_SET_WALKS.with(|walks| walks.set(walks.get() + 1));
    GC_SHARDS_WALKED.with(|walked| walked.set(walked.get() + owners.len() as u64));
    let mut live = tally_live;
    for owner in &owners {
        live.extend(inner.engine.live_block_slab_ids(*owner));
    }
    #[cfg(test)]
    {
        // The differential: on every owner-confined round under test, the walk of every shard must
        // name no candidate the owners' walks did not. A miss here is a block in a slab owned by
        // one shard referenced by another, which is exactly what would make confinement unsafe.
        let everywhere: std::collections::BTreeSet<u64> =
            inner.engine.live_block_slab_ids_all_shards().into_iter().collect();
        for block_slab_id in candidates {
            assert_eq!(
                live.contains(block_slab_id),
                everywhere.contains(block_slab_id),
                "slab {block_slab_id}: the owners' walk and the walk of every shard disagree"
            );
        }
    }
    Some(live.into_iter().collect())
}

/// Charge `started.elapsed()` to a named sub-phase of block collection. The rows land in the same
/// per-stage timing table the loop's own stages use, as `reclaim_page.<phase>`, so the stage report
/// and the metrics endpoint show where a collection round spends its time. Rounds executed counts
/// the rounds the phase ran in; max is the longest single run.
pub(super) fn record_gc_phase(inner: &DataNodeRuntimeInner, phase: &str, started: std::time::Instant) {
    let us = started.elapsed().as_micros() as u64;
    let mut stats = inner.stats.lock().expect("runtime stats lock poisoned");
    let timing = stats
        .storage_manager_stage_timing
        .entry(format!("reclaim_page.{phase}"))
        .or_default();
    timing.rounds_executed += 1;
    timing.total_us = timing.total_us.saturating_add(us);
    timing.max_us = timing.max_us.max(us);
}

pub(super) fn run_gc_inner(inner: &DataNodeRuntimeInner, request: GcRequest) -> GcResponse {
    // REFUSE WHILE THE SHARD IS RECOVERING (WAL replay still to run, or running).
    //
    // This is the guard the storage-manager cycle has always had, on the reclaim that actually
    // ships. Both callers of this function can reach a recovering shard:
    //
    //   1. the periodic loop -- run_storage_manager_once, driven by the storage-manager
    //      scheduler, which iterates loaded_shard_ids(). That reads the shards map, and
    //      load_shard_with inserts into the shards map BEFORE it replays the WAL, precisely so
    //      a concurrent writer can observe the shard and be refused. loaded_shard_ids() does not
    //      consult the recovery flag, so a recovering shard is picked up like any other.
    //   2. the operator reclaim RPC -- an operator can call it at any moment, including during
    //      a restart, and nothing between the route and this function looks at recovery.
    //
    // What goes wrong, measured on this tree rather than reasoned about: the LOG is the sharper
    // exposure, not the slabs. This function also reclaims the write-ahead log, and a shard that
    // has never dumped gets an unproven durable anchor whose through_sequence is u64::MAX, so
    // nothing clamps the ask. Taken during the recovery window that deletes the records replay
    // has not applied yet -- 31 of 32 in the characterization test below -- and replay then
    // aborts on the hole it made, which unwinds load_shard_with and refuses the shard outright.
    // The log has no quarantine of any kind.
    //
    // The slabs are exposed the same way and more mildly: the live set comes from
    // live_block_slab_ids_all_shards(), derived from the in-memory index, so during the window a
    // slab whose referents are still waiting in the log reads as DEAD. The periodic loop asks
    // for delayed destroy and the purge re-checks liveness, so that path can be restored from
    // quarantine -- but the operator RPC leaves delayed destroy off and unlinks there and then.
    //
    // Refused rather than silently skipped: the caller asked for a reclaim and did not get one,
    // and a reclaim that reports ok while doing nothing is how a maintenance loop goes quiet
    // without anyone noticing. The window is bounded by replay, so the next round runs normally.
    if inner.engine.shard_is_recovering(request.shard_id) {
        return GcResponse {
            status: Status::error(
                "shard_recovering",
                format!(
                    "gc refused for shard {}: recovery (WAL replay) is in progress; reclaim must not interleave with replay",
                    request.shard_id
                ),
            ),
            shard_id: request.shard_id,
            collected_objects: 0,
            cache_entries_removed: 0,
            cache_disk_bytes_removed: 0,
            wal_records_removed: 0,
            index_log_records_removed: 0,
            block_slabs_removed: 0,
            block_slabs_removed_physical_bytes: 0,
            block_slabs_retained_physical_bytes: 0,
            block_slabs_retained_live: 0,
            block_slabs_retained_live_physical_bytes: 0,
            gc_durable_index_backed: false,
            wal_gc_clamped_by_durable_index: false,
            index_log_gc_clamped_by_durable_index: false,
            // No plan: building one reads the same half-reconstructed index this is refusing
            // to act on, so a plan here would be a measurement of the partial state.
            block_gc_scan_examined_slabs: 0,
            block_gc_scan_last_block_slab_id: None,
            block_gc_scan_complete: true,
            lifecycle_plan: None,
        };
    }
    let mut block_gc_scan_examined_slabs = 0usize;
    let mut block_gc_scan_last_block_slab_id = None;
    let mut block_gc_scan_complete = true;
    // GC must NOT touch the dirty-scheduling tracker. GC (block/index reclaim) never
    // clears dirty buckets -- a bucket leaves the dirty set only via a completed
    // dump/replay that clears its dirty flag. Clearing it here (at task start, before
    // any GC work and regardless of whether GC then fails) dropped the re-dump scheduling
    // state, so schedule_dirty_shard_dumps would stop scheduling those still-undumped objects.
    let collected_objects = 0;
    let mut status = Status::ok();
    let mut cache_entries_removed = 0;
    let mut cache_disk_bytes_removed = 0;
    let mut wal_records_removed = 0;
    let mut gc_durable_index_backed = false;
    let mut wal_gc_clamped_by_durable_index = false;
    let mut index_log_gc_clamped_by_durable_index = false;
    let mut index_log_records_removed = 0;
    let mut block_slabs_removed = 0;
    let mut block_slabs_removed_physical_bytes = 0;
    let mut block_slabs_retained_physical_bytes = 0;
    let mut block_slabs_retained_live = 0;
    let mut block_slabs_retained_live_physical_bytes = 0;
    // Dropping the whole shard's cache has to happen BEFORE the collection when it happens at
    // all: it cannot know what will be reclaimed, so it takes everything. Scoping it to what was
    // actually reclaimed means doing it after, which is why this is a branch here and a second
    // block below rather than a narrower call in the same place.
    if !request.block_gc_invalidate_removed_slabs_only {
        let phase_started = std::time::Instant::now();
        let invalidated = inner.engine.cache().invalidate_shard(request.shard_id);
        record_gc_phase(inner, "cache_invalidate", phase_started);
        match invalidated {
            Ok(report) => {
                cache_entries_removed = report.memory_entries_removed;
                cache_disk_bytes_removed = report.disk_bytes_removed;
            }
            Err(err) => {
                status = Status::error("cache_gc_failed", &err.to_string());
            }
        }
    }
    // Both reclaims below delete durable log records on an operator's say-so, and until now
    // neither checked that anything durable could replace what it was about to drop. The
    // served index is rewritten per write but its barrier is deferred, so a crash shortly after
    // a generous /gc could lose the index update while the records backing it were already
    // gone. One plan answers both -- resolved once, and only when something is actually asked
    // for, since it deserializes every retained manifest.
    let reclaim_plan_started = std::time::Instant::now();
    let reclaim_plan = (request.retain_wal_from_sequence.is_some()
        || request.retain_index_log_from_sequence.is_some())
    .then(|| {
        inner
            .engine
            .storage_wal_reclaim_plan(request.shard_id, Vec::new(), Vec::new())
    });
    if let Some(plan) = reclaim_plan.as_ref() {
        record_gc_phase(inner, "wal_reclaim_plan", reclaim_plan_started);
        gc_durable_index_backed = plan.safe_to_reclaim;
    }
    if let Some(retain_from_sequence) = request.retain_wal_from_sequence {
        if status.ok {
            // Without a validated replay frontier, keep all positive WAL
            // sequences. The GC report exposes the clamp to the caller.
            let durable_index = match reclaim_plan.as_ref() {
                Some(plan) if plan.safe_to_reclaim => {
                    crate::wal::DurableIndexAnchor::proven_durable_through(
                        request.shard_id,
                        plan.durable_bucket_generation_frontier_wal_sequence,
                    )
                }
                _ => crate::wal::DurableIndexAnchor::proven_durable_through(request.shard_id, 0),
            };
            // The retention floor is refreshed HERE, where the truncation happens. It is an entry
            // the log store reads, and nothing else guarantees it is current on this path: left as
            // it was last stored (often nothing), a retain point at the log's tail removed every
            // record while live registrations still pointed into it.
            let wal_gc_started = std::time::Instant::now();
            if inner.engine.refresh_wal_retention_floor(request.shard_id).is_err() {
                status = Status::error(
                    "wal_gc_refused",
                    "a persisted index image could not be read, so no record is safe to remove",
                );
            }
            let wal_gc_result = if status.ok {
                inner.engine.write_ahead_log_store().gc_before_sequence(
                    request.shard_id,
                    retain_from_sequence,
                    &durable_index,
                )
            } else {
                Ok(crate::wal::WriteAheadLogGcReport::default())
            };
            record_gc_phase(inner, "wal_gc", wal_gc_started);
            match wal_gc_result {
                Ok(report) => {
                    wal_records_removed = report.records_removed;
                    wal_gc_clamped_by_durable_index = report.clamped_by_durable_index;
                }
                Err(err) => {
                    status = Status::error("wal_gc_failed", &err.to_string());
                }
            }
        }
    }
    if status.ok {
        if let Some(retain_from_sequence) = request.retain_index_log_from_sequence {
            // The same exposure as the WAL half, on the log that holds the ADDRESSES. An
            // index-log record names where a block's bytes live; dropping one the durable state
            // does not yet reflect loses the LOCATION of data that is still sitting on disk,
            // which reads as missing rather than as corruption. Bound it by the plan's
            // index-log frontier where the plan proves one, on the same terms as above.
            let ceiling = match reclaim_plan.as_ref() {
                Some(plan) if plan.safe_to_reclaim => plan.retain_from_index_log_sequence,
                _ => 0,
            };
            index_log_gc_clamped_by_durable_index = retain_from_sequence > ceiling;
            let index_log_gc_started = std::time::Instant::now();
            let index_log_gc_result = inner
                .engine
                .index_log_store()
                .gc_before_sequence(request.shard_id, retain_from_sequence.min(ceiling));
            record_gc_phase(inner, "index_log_gc", index_log_gc_started);
            match index_log_gc_result {
                Ok(report) => index_log_records_removed = report.records_removed,
                Err(err) => {
                    status = Status::error("index_log_gc_failed", &err.to_string());
                }
            }
        }
    }
    if status.ok {
        if let Some(retain_from_block_slab_id) = request.retain_block_slabs_from_id {
            // One engine shares a single block_store across every shard it hosts, so a slab can
            // hold blocks from multiple shards. Retain slabs live in ANY loaded shard, not just
            // this request's shard; a per-shard live set would delete another shard's live blocks.
            // The retained manifests first, because both ways of building the live set need them.
            let phase_started = std::time::Instant::now();
            let manifest_block_slab_ids: std::collections::BTreeSet<u64> = inner
                .engine
                .bucket_dump_manifest_block_slab_ids(request.shard_id);
            record_gc_phase(inner, "manifests", phase_started);
            let phase_started = std::time::Instant::now();
            let mut live_block_slab_ids = live_block_slab_ids_for_collection(
                inner,
                retain_from_block_slab_id,
                &manifest_block_slab_ids,
            );
            record_gc_phase(inner, "live_set", phase_started);
            // Retain any block slab still referenced by a durable bucket-dump manifest. The
            // operator /gc RPC must not delete a slab a retained manifest needs: a lagging
            // follower's replay or a snapshot-install reads it, and deleting it makes the
            // manifest uninstallable (replica data loss). The gated storage-manager cycle
            // already blocks this via storage_block_gc_dependency_plan; mirror that manifest
            // guard here so the operator path cannot bypass it.
            live_block_slab_ids.extend(manifest_block_slab_ids.iter().copied());
            // Quarantine or unlink, nothing else: `delayed_destroy` is the last argument below
            // and changes only what happens to a slab once it has been selected.
            //
            // THE POLICY ENTRY FOR BOTH, where this used to call the two that take no policy at
            // all. This function is what the PERIODIC loop reaches, and the loop is where the
            // three bounds on `GcRequest` come from; sending them anywhere else would have left
            // them unread. An all-zero policy -- the decode default, so every operator reclaim
            // RPC -- selects every candidate it is offered, and the candidates are the slabs the
            // policy-free entries would have removed, so that path is unchanged rather than
            // merely similar: see the field docs on `GcRequest`.
            //
            // What it does cost at every setting is a second pass over the slab directory, since
            // the plan stats each file before the removal walk does. Against a stage that ran
            // once per shard per round and could destroy the whole store, that is the right side
            // of the trade -- and the plan is only ever able to NARROW what the walk removes,
            // because `gc_slabs_before_with_live_refs_selected` re-checks liveness, currency and
            // the live-bytes tally itself immediately before each irreversible step.
            let gc_policy = crate::block_store::BlockStoreGcPolicy {
                max_scan_slabs: request.block_gc_max_scan_slabs_per_round,
                scan_after_slab_id: request.block_gc_scan_after_slab_id,
                max_destroy_slabs: request.block_gc_max_destroy_slabs_per_round,
                max_destroy_physical_bytes: request.block_gc_max_destroy_physical_bytes_per_round,
                max_utility_score: None,
                min_age_ms: None,
                min_slab_garbage_basis_points: Some(
                    request.block_gc_min_slab_garbage_basis_points,
                ),
            };
            // THE SAME DEPENDENCY PLAN THE CYCLE CONSULTS, not a second reading of the owners.
            // With none set it is skipped (it walks the shard), and the live set above is the
            // whole answer, as it always was.
            let names_retention_owner = !request.block_gc_shared_store_cursors.is_empty()
                || inner.engine.has_registered_replay_readers(request.shard_id)
                || !request.block_gc_raft_snapshot_refs.is_empty()
                || request.block_gc_checkpoint_floor_slab_id.is_some()
                || request.block_gc_raft_install_floor_slab_id.is_some();
            let phase_started = std::time::Instant::now();
            let reclaimable_block_slab_ids = if names_retention_owner {
                inner
                    .engine
                    .block_store()
                    .gc_utility_candidates_window(
                        retain_from_block_slab_id,
                        live_block_slab_ids.iter().copied(),
                        request.block_gc_scan_after_slab_id,
                        request.block_gc_max_scan_slabs_per_round,
                    )
                    .map(|window| {
                        let candidates = window.candidates;
                        inner
                            .engine
                            .storage_block_gc_dependency_plan(
                                request.shard_id,
                                candidates.iter().map(|candidate| candidate.block_slab_id),
                                request.block_gc_shared_store_cursors.clone(),
                                request.block_gc_raft_snapshot_refs.clone(),
                                request.block_gc_checkpoint_floor_slab_id,
                                request.block_gc_raft_install_floor_slab_id,
                                0,
                            )
                            .reclaimable_block_slab_ids
                            .into_iter()
                            .collect::<std::collections::BTreeSet<_>>()
                    })
                    .map(Some)
            } else {
                Ok(None)
            };
            record_gc_phase(inner, "dependency_plan", phase_started);
            let phase_started = std::time::Instant::now();
            let gc_result = reclaimable_block_slab_ids.and_then(|allowed| {
                inner
                    .engine
                    .block_store()
                    .gc_slabs_before_with_live_refs_policy_limited(
                        retain_from_block_slab_id,
                        live_block_slab_ids,
                        gc_policy,
                        request.block_gc_delayed_destroy,
                        allowed,
                    )
            });
            record_gc_phase(inner, "store_gc", phase_started);
            match gc_result {
                Ok(report) => {
                    // A REMOVED SLAB'S CACHE ENTRIES ARE LEFT TO AGE OUT. A slab is removed only
                    // once no index entry addresses it, and a block's cache key is its address
                    // (slab, offset, length), so nothing can read those entries again; slab ids
                    // only grow, so no later slab can share their key. Finding them meant scanning
                    // every key of every cache shard under that shard's write lock, once per
                    // removed slab: 10.7 s of an 11.0 s collection round at 300k keys, to drop
                    // entries no reader could reach. Eviction reclaims them like any cold entry.
                    //
                    // The one exception is a WAL-resident sentinel id: a block at such an address
                    // has no slab file, so its cache entry can be the only home of an acked write,
                    // and dropping it must go through the eviction spill. Collection never names
                    // one (only files are collected), so this is a guard, not a path.
                    if request.block_gc_invalidate_removed_slabs_only {
                        for block_slab_id in report
                            .removed_block_slab_ids
                            .iter()
                            .filter(|id| crate::wal_record::is_wal_resident(**id))
                        {
                            debug_assert!(!crate::wal_record::is_wal_resident(*block_slab_id), "collection removed WAL-resident slab {block_slab_id}");
                            match inner
                                .engine
                                .cache()
                                .invalidate_page_segment(request.shard_id, *block_slab_id)
                            {
                                Ok(cache_report) => {
                                    cache_entries_removed = cache_entries_removed
                                        .saturating_add(cache_report.memory_entries_removed);
                                    cache_disk_bytes_removed = cache_disk_bytes_removed
                                        .saturating_add(cache_report.disk_bytes_removed);
                                }
                                Err(err) => {
                                    status = Status::error("cache_gc_failed", &err.to_string());
                                }
                            }
                        }
                    }
                    block_slabs_removed = report.removed_block_slab_ids.len();
                    block_slabs_removed_physical_bytes = report.removed_physical_bytes;
                    block_slabs_retained_physical_bytes = report.retained_physical_bytes;
                    block_slabs_retained_live = report.retained_live_block_slab_ids.len();
                    block_slabs_retained_live_physical_bytes =
                        report.retained_live_physical_bytes;
                    block_gc_scan_examined_slabs = report.scan_examined_slabs;
                    block_gc_scan_last_block_slab_id = report.scan_last_block_slab_id;
                    block_gc_scan_complete = report.scan_complete;
                }
                Err(err) => {
                    status = Status::error("block_store_gc_failed", &err.to_string());
                }
            }
        }
    }
    let lifecycle_plan = request.include_lifecycle_plan.then(|| {
        GC_LIFECYCLE_PLANS.with(|plans| plans.set(plans.get() + 1));
        inner
            .engine
            .storage_lifecycle_plan(StorageLifecycleRequest {
                item_amplification_full_dump_ppm: 0,
                shard_id: request.shard_id,
                selected_dump_buckets: Vec::new(),
                max_dump_buckets_per_round: 0,
                min_undumped_wal_records: 0,
                min_undumped_wal_bytes: 0,
                purge_delayed_destroy: false,
                purge_delayed_destroy_slab_ids: None,
                prune_bucket_dump_manifests: false,
                roll_forward_bucket_dump_installs: false,
                follower_replay_cursors: Vec::new(),
                block_gc_shared_store_cursors: Vec::new(),
                block_gc_raft_snapshot_refs: Vec::new(),
                block_gc_checkpoint_floor_slab_id: None,
                block_gc_raft_install_floor_slab_id: None,
                block_gc_delayed_destroy_grace_ms: 0,
                invalidate_cache: false,
                warm_cache: false,
            })
    });
    inner
        .stats
        .lock()
        .expect("runtime stats lock poisoned")
        .gc_runs += 1;
    // Hand back what this just released. `free` returns memory to the allocator, not to the kernel:
    // measured here, dropping 46 MB returned 2.3% of it, and one trim returned 95% of the rest. GC
    // is where a lot is released at once and nothing is waiting on the result.
    //
    // ONLY WHEN THE ROUND RELEASED SOMETHING. A trim walks the allocator's free lists, and a round
    // that removed nothing has nothing new to hand back: it used to trim after every run, idle
    // ones included, which is a cost paid on the loop thread for no memory.
    if block_slabs_removed > 0
        || cache_entries_removed > 0
        || cache_disk_bytes_removed > 0
        || wal_records_removed > 0
        || index_log_records_removed > 0
    {
        GC_HEAP_TRIMS.with(|trims| trims.set(trims.get() + 1));
        let trim_started = std::time::Instant::now();
        let _ = crate::memory_trim::release_free_heap_to_os();
        record_gc_phase(inner, "heap_trim", trim_started);
    }
    GcResponse {
        status,
        shard_id: request.shard_id,
        collected_objects,
        cache_entries_removed,
        cache_disk_bytes_removed,
        wal_records_removed,
        index_log_records_removed,
        block_slabs_removed,
        block_slabs_removed_physical_bytes,
        block_slabs_retained_physical_bytes,
        block_slabs_retained_live,
        block_slabs_retained_live_physical_bytes,
        gc_durable_index_backed,
        wal_gc_clamped_by_durable_index,
        index_log_gc_clamped_by_durable_index,
        block_gc_scan_examined_slabs,
        block_gc_scan_last_block_slab_id,
        block_gc_scan_complete,
        lifecycle_plan,
    }
}

#[cfg(test)]
mod reclaim_frontier_tests {
    use super::*;

    #[test]
    fn operator_reclaim_without_a_durable_frontier_keeps_both_logs() {
        let _placement = crate::engine::value_once_in_test(true);
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::engine::TemporalEngine::with_local_dirs(
            1 << 20,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for number in 0..16 {
            let response = engine.execute(crate::types::ExecuteRequest {
                shard_id: 1,
                command: crate::types::Command::StringSet {
                    key: format!("uncheckpointed-{number}"),
                    value: vec![number as u8; 96],
                },
            });
            assert!(response.status.ok);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        assert_eq!(engine.registration_count_for_test(1), 16);
        assert_eq!(engine.materialize_synthetic_blocks(1), 16);
        engine.block_store().sync_durable().unwrap();
        assert_eq!(engine.synthetic_address_count_for_test(1), 0);
        // Seed real Index stream records without publishing a base checkpoint.
        // WAL-only foreground placement does not need an Index delta for each value.
        for timestamp_ms in 1..=2 {
            let sequence = engine.index_log_store().append_delta(
                1, Vec::new(), Vec::new(), None,
                Some(crate::index_log::MetaItem {
                    timestamp_ms,
                    ..crate::index_log::MetaItem::default()
                }), false, true,
            ).unwrap();
            assert!(sequence > 0);
        }
        let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        assert!(!plan.safe_to_reclaim);
        assert!(plan.current_index_log_sequence > 1);
        assert_eq!(engine.registration_count_for_test(1), 0);
        let before = engine.write_ahead_log_store().scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(before.len() > 1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        let request = GcRequest {
            shard_id: 1,
            retain_wal_from_sequence: Some(u64::MAX),
            retain_index_log_from_sequence: Some(u64::MAX),
            retain_block_slabs_from_id: None,
            block_gc_delayed_destroy: false,
            block_gc_invalidate_removed_slabs_only: true,
            block_gc_max_destroy_slabs_per_round: 0,
            block_gc_max_destroy_physical_bytes_per_round: 0,
            block_gc_min_slab_garbage_basis_points: 0,
            block_gc_shared_store_cursors: Vec::new(),
            block_gc_raft_snapshot_refs: Vec::new(),
            block_gc_checkpoint_floor_slab_id: None,
            block_gc_raft_install_floor_slab_id: None,
            block_gc_max_scan_slabs_per_round: 0,
            block_gc_scan_after_slab_id: None,
            include_lifecycle_plan: false,
        };
        let response = run_gc_inner(&runtime.inner, request.clone());
        assert!(response.status.ok);
        assert!(!response.gc_durable_index_backed);
        assert!(response.wal_gc_clamped_by_durable_index);
        assert!(response.index_log_gc_clamped_by_durable_index);
        assert_eq!(response.wal_records_removed, 0);
        assert_eq!(response.index_log_records_removed, 0);
        assert_eq!(runtime.inner.engine.write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX).unwrap(), before);

        let manifest = runtime.inner.engine.create_bucket_dump_manifest(1, Vec::new())
            .expect("a real durable Dump must authorize productive reclaim");
        assert!(manifest.wal_sequence > 0);
        let plan = runtime.inner.engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
        assert!(plan.safe_to_reclaim, "{plan:?}");
        let response = run_gc_inner(&runtime.inner, request);
        assert!(response.status.ok, "{:?}", response.status);
        assert!(response.gc_durable_index_backed);
        assert!(response.wal_records_removed > 0);
        let after = runtime.inner.engine.write_ahead_log_store()
            .scan(1, 0, u64::MAX, u64::MAX).unwrap();
        assert!(after.len() < before.len());
        assert_eq!(before.len() - after.len(), response.wal_records_removed);

        let check_values = |engine: &crate::engine::TemporalEngine| {
            engine.cache().invalidate_shard(1).unwrap();
            for number in 0..16 {
                let response = engine.execute(crate::types::ExecuteRequest {
                    shard_id: 1,
                    command: crate::types::Command::StringGet {
                        key: format!("uncheckpointed-{number}"),
                    },
                });
                assert!(response.status.ok);
                assert!(matches!(response.response,
                    crate::types::CommandResponse::Bytes { value: Some(bytes) }
                        if bytes == vec![number as u8; 96]));
            }
        };
        check_values(&runtime.inner.engine);
        drop(runtime);
        let reopened = crate::engine::TemporalEngine::with_local_dirs(
            1 << 20,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        reopened.load_shard(1);
        check_values(&reopened);
    }
}
