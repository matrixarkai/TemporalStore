// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! DataNodeRuntime storage-manager scheduling/lifecycle methods, extracted from data_node.rs.

#[cfg(test)]
#[path = "scalar_pressure_tests.rs"]
mod scalar_pressure_tests;

use super::round_budget::{
    options_for_slot, BoundedStage, HeavySlot, BlockGcCursor, IndexGcCursor, ReclaimVictim, ShardRoundState, StageBudget,
    StageContext, StageProgress, StageStep, WalDumpCursor,
};
use super::*;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
thread_local! {
    static LAST_INDEX_COLLECTION_RESULT: std::cell::RefCell<Option<crate::engine::reports::StorageIndexGcReport>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn take_index_collection_result_for_test() -> Option<crate::engine::reports::StorageIndexGcReport> {
    LAST_INDEX_COLLECTION_RESULT.with(|result| result.borrow_mut().take())
}

/// Every input the loop's WAL-reclaim stage reads cheaply before it decides whether a reclaim
/// could do anything.
///
/// A shard nobody writes to asks the stage the same question every round and gets the same
/// answer, and answering it builds the reclaim plan, which walks every live block in the shard.
/// When the last round that asked found nothing to reclaim, this is what the next round compares
/// against: if none of it has moved, the answer cannot have either.
///
/// A WRITE moves `wal_last_sequence`. A truncate of the write-ahead log moves
/// `wal_persistent_bytes`. A dump clears dirty buckets, which moves `dirty_buckets` and
/// `undumped_wal_records`. Moving a block out of the log moves `resident_blocks`, which lowers the
/// retention floor without touching any sequence. A change to the cursors or snapshot references
/// the caller passes moves `retention_inputs`.
///
/// THE INDEX LOG'S LENGTH IS NOT PART OF THE KEY. It was, and a compaction step that moves blocks
/// appends one small index record per round, so on a shard that is draining stale slabs the key
/// moved every round and the stage built the reclaim plan, which walks every live block, every
/// round: the log grew by 53 bytes a round and the stage paid five whole-shard walks for it.
/// Nothing that decides whether the write-ahead log is reclaimable lives in the index log's tail:
/// the floors come from the write-ahead log, the retained dumps and the resident blocks, and the
/// index log is truncated by its own stage.
///
/// `quiet_minute` is the backstop for any input this key does not see: a remembered answer
/// is good for at most one minute (until the wall clock's minute changes), then the stage asks
/// again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct QuietWalReclaimKey {
    dump_wal_sequence: u64,
    wal_last_sequence: u64,
    wal_persistent_bytes: u64,
    resident_blocks: usize,
    // Moving a registration can release the oldest piece at the same count.
    lowest_registered: Option<u64>,
    dirty_buckets: usize,
    undumped_wal_records: u64,
    retention_inputs: u64,
    quiet_minute: u64,
}

/// How long a remembered "nothing to reclaim" stays good, in seconds.
pub(super) const QUIET_WAL_RECLAIM_MAX_AGE_SECS: u64 = 60;

impl QuietWalReclaimKey {
    /// The key from its inputs. Kept apart from the reads so a test can move one input at a time.
    pub(super) fn from_inputs(
        dump_wal_sequence: u64,
        wal_last_sequence: u64,
        wal_persistent_bytes: u64,
        resident_blocks: usize,
        lowest_registered: Option<u64>,
        dirty_buckets: usize,
        undumped_wal_records: u64,
        retention_inputs: u64,
        now_unix_secs: u64,
    ) -> Self {
        Self {
            dump_wal_sequence,
            wal_last_sequence,
            wal_persistent_bytes,
            resident_blocks,
            lowest_registered,
            dirty_buckets,
            undumped_wal_records,
            retention_inputs,
            quiet_minute: now_unix_secs / QUIET_WAL_RECLAIM_MAX_AGE_SECS,
        }
    }
}

fn record_purge_work(
    report: &mut Option<StorageLifecycleReport>,
    plan: &StorageLifecyclePlan,
    purge: crate::block_store::BlockStorePurgeDelayedDestroyReport,
    detailed_report: bool,
) {
    if !detailed_report
        || (purge.purged_block_slab_ids.is_empty() && purge.restored_block_slab_ids.is_empty())
    {
        return;
    }
    // Use the plan already computed for this round; reporting must not run maintenance again.
    let report = report.get_or_insert_with(|| StorageLifecycleReport {
        shard_id: plan.shard_id,
        plan: plan.clone(),
        ..StorageLifecycleReport::default()
    });
    report.delayed_destroy_purged_slabs.extend(purge.purged_block_slab_ids);
    report.delayed_destroy_purged_bytes = report.delayed_destroy_purged_bytes
        .saturating_add(purge.purged_physical_bytes);
    report.delayed_destroy_restored_slabs.extend(purge.restored_block_slab_ids);
    report.delayed_destroy_restored_bytes = report.delayed_destroy_restored_bytes
        .saturating_add(purge.restored_physical_bytes);
    report.refresh_public_lifecycle_metrics();
}

/// The figures a pressure snapshot publishes that used to come only from a lifecycle plan. A
/// detailed snapshot takes them from its plan; the maintenance loop's takes them from the shard's
/// gauges and the slab half of the plan (`storage_slab_pressure`).
struct PressureFigures {
    dirty_bucket_count: usize,
    selected_dirty_bucket_count: usize,
    undumped_wal_records: u64,
    undumped_wal_bytes: u64,
    stale_block_slab_count: usize,
    reclaim_candidate_count: usize,
    delayed_destroy_slab_count: usize,
    reclaimable_physical_bytes: u64,
    /// `Some(len)` only when a detailed plan listed the bucket summaries.
    bucket_summaries: Option<usize>,
}

/// The slab facts a round's stages act on: the block-collection floor reads the stale slabs and
/// compaction reads the ranked candidates. The same vectors the plan holds, so a stage reads them
/// here without the round building a plan.
pub(super) struct RoundSlabs {
    pub(super) stale_block_slab_ids: Vec<u64>,
}

/// THE ROUND'S LIFECYCLE PLAN, BUILT ONCE AND ONLY WHEN A STAGE PAST ITS GATE ASKS.
///
/// A detailed round starts with it built (its caller reads the plan in the report). A maintenance
/// loop round starts without it: every stage gates on counters, and only the block-collection
/// stage's relocation refresh needs the plan's dump selection, which it asks for only once a stale
/// slab exists. A round with nothing to collect therefore builds no plan at all.
struct RoundPlan {
    plan: Option<StorageLifecyclePlan>,
    request: StorageLifecycleRequest,
    detailed_report: bool,
}

impl RoundPlan {
    fn get(&mut self, engine: &crate::engine::TemporalEngine) -> &StorageLifecyclePlan {
        let (request, detailed) = (&self.request, self.detailed_report);
        self.plan.get_or_insert_with(|| {
            engine.storage_lifecycle_pressure_plan(request.clone(), detailed).0
        })
    }

    /// The plan for the round report: the one a stage built, else an empty one -- the report has
    /// always carried whatever plan the round acted on, and a round that acted on none has none.
    fn into_report(self) -> StorageLifecyclePlan {
        self.plan.unwrap_or_default()
    }
}

// THE PLANT for `an_idle_tick_builds_no_lifecycle_plan`: the loop round's snapshot builds the
// whole plan again, as it did on every tick. The guard must fail by name with this set.
#[cfg(test)]
thread_local! {
    pub(crate) static PLANT_ROUND_SNAPSHOT_BUILDS_THE_PLAN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}


/// How often the tick republishes the per-slab live tally the slab gate reads.
pub(crate) const SLAB_TALLY_PUBLISH_INTERVAL: Duration = Duration::from_secs(1);

/// Whether a slot's run moved anything: a dump for the write-ahead-log slot, a freed bucket or a
/// dropped object for the memory slot. A run that did not progress is not reported as having run;
/// the slot is asked again on the next tick.
fn slot_made_progress(slot: HeavySlot, report: &StorageManagerLoopReport) -> bool {
    match slot {
        HeavySlot::WalReclaim => report.wal_reclaim_round.dumped,
        HeavySlot::Memory => report.eviction.as_ref().is_some_and(|eviction| {
            eviction.bucket_index_buckets_released > 0 || eviction.dropped_object_count > 0
        }),
        // A step that found nothing to relocate (the gate was due but no candidate had live
        // blocks to move) is not reported as having run.
        HeavySlot::Compaction => report.executed_stages.iter().any(|stage| stage == "compact_pages"),
        // A slab-collection round that collected, destroyed or retired nothing is not reported.
        HeavySlot::PageGc => {
            report.gc_report.as_ref().is_some_and(|gc| gc.block_slabs_removed > 0)
                || report
                    .lifecycle_report
                    .as_ref()
                    .is_some_and(|lifecycle| !lifecycle.delayed_destroy_purged_slabs.is_empty())
                || report.page_log_reclaim.as_ref().is_some_and(|log| {
                    log.wal_segments_dropped > 0 || log.wal_records_removed > 0 || log.wal_bytes_after < log.wal_bytes_before
                })
        }
        HeavySlot::IndexGc => true,
    }
}

/// How the tick decides whether a heavy slot runs (see `slot_gate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotGate {
    /// Every input is a counter: run exactly when this says there is work.
    Counter(bool),
    /// Some input is not a counter yet: run when the slot's period is due.
    Period,
}

type OwnerLoops<T> = std::collections::HashMap<
    ShardId,
    (crate::engine::MaintenanceOwner, Arc<AtomicBool>, T),
>;

/// A fenced loop stays parked until its owner changes. Checking the owner
/// also catches unload and reload between two consecutive supervisor polls.
fn reconcile_owner_loops<T>(
    engine: &TemporalEngine,
    loops: &mut OwnerLoops<T>,
    retired: &mut Vec<T>,
    mut start: impl FnMut(ShardId, crate::engine::MaintenanceOwner, Arc<AtomicBool>) -> T,
) {
    let stale = loops.iter().filter_map(|(&shard, (owner, _, _))| {
        (!owner.is_current(engine)).then_some(shard)
    }).collect::<Vec<_>>();
    for shard in stale {
        if let Some((_, stop, worker)) = loops.remove(&shard) {
            stop.store(true, Ordering::Release);
            retired.push(worker);
        }
    }
    for shard in engine.loaded_shard_ids() {
        if let std::collections::hash_map::Entry::Vacant(slot) = loops.entry(shard) {
            let Some(owner) = engine.maintenance_owner(shard) else { continue };
            let stop = Arc::new(AtomicBool::new(false));
            let worker = start(shard, owner.clone(), Arc::clone(&stop));
            slot.insert((owner, stop, worker));
        }
    }
}

// A slow retiring worker must neither stall peer supervision nor outlive
// the scheduler when the shared storage runtime is being shut down.
fn join_retired_loops(retired: &mut Vec<thread::JoinHandle<()>>, shutdown: bool) {
    for i in (0..retired.len()).rev() {
        if shutdown || retired[i].is_finished() {
            let _ = retired.swap_remove(i).join();
        }
    }
}

#[cfg(test)]
#[test]
fn a_retired_shard_worker_stays_joinable_across_fast_reload() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    let mut loops = OwnerLoops::new();
    let mut retired = Vec::new();
    let (release, wait) = std::sync::mpsc::channel();
    let (finished, completion) = std::sync::mpsc::channel();
    let mut gate = Some((wait, finished));
    reconcile_owner_loops(&engine, &mut loops, &mut retired, |_, _, stop| {
        let (gate, finished) = gate.take().unwrap();
        thread::spawn(move || {
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
            finished.send(stop.load(Ordering::Relaxed)).unwrap();
        })
    });
    let old = loops[&1].2.thread().id();
    engine.unload_shard(1);
    engine.load_shard(1);
    reconcile_owner_loops(&engine, &mut loops, &mut retired, |_, _, _| thread::spawn(|| {}));
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].thread().id(), old);
    assert_ne!(loops[&1].2.thread().id(), old);
    join_retired_loops(&mut retired, false);
    assert_eq!(retired.len(), 1);
    release.send(()).unwrap();
    join_retired_loops(&mut retired, true);
    assert!(retired.is_empty());
    assert!(completion.try_recv().unwrap());
    loops.remove(&1).unwrap().2.join().unwrap();
}

#[cfg(test)]
#[test]
fn a_fast_reload_replaces_a_parked_loop_without_restarting_its_peer() {
    let engine = TemporalEngine::default();
    engine.load_shard(1);
    engine.load_shard(2);
    let mut loops = OwnerLoops::new();
    let poll = |loops: &mut OwnerLoops<()>| reconcile_owner_loops(&engine, loops, &mut Vec::new(), |_, _, _| ());
    poll(&mut loops);
    let old = loops[&1].0.clone();
    let parked = Arc::clone(&loops[&1].1);
    let peer = Arc::clone(&loops[&2].1);
    parked.store(true, Ordering::Relaxed);
    poll(&mut loops);
    assert!(Arc::ptr_eq(&parked, &loops[&1].1));
    engine.unload_shard(1);
    engine.load_shard(1);
    assert!(!old.is_current(&engine));
    poll(&mut loops);
    assert!(loops[&1].0.is_current(&engine));
    assert!(!Arc::ptr_eq(&parked, &loops[&1].1));
    assert!(!loops[&1].1.load(Ordering::Relaxed));
    assert!(Arc::ptr_eq(&peer, &loops[&2].1));
    assert!(!peer.load(Ordering::Relaxed));
    let replacement = Arc::clone(&loops[&1].1);
    engine.unload_shard(1);
    poll(&mut loops);
    assert!(replacement.load(Ordering::Relaxed));
    assert!(!loops.contains_key(&1));
}

// A wakeup is only a hint. A pending token or a spurious return must
// never accelerate a round, even when the previous round overran.
fn wait_for_storage_tick(stop: &AtomicBool, interval: Duration) -> bool {
    let start = std::time::Instant::now();
    loop {
        if stop.load(Ordering::Acquire) {
            return false;
        }
        let remaining = interval.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return !stop.load(Ordering::Acquire);
        }
        thread::park_timeout(remaining);
    }
}

#[cfg(test)]
#[test]
fn storage_tick_wakes_on_stop_but_ignores_an_unrelated_token() {
    let tick = Duration::from_millis(30);
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let (ready, started) = std::sync::mpsc::channel();
    let (ended, done) = std::sync::mpsc::channel();
    let worker = thread::spawn(move || {
        thread::current().unpark();
        let before = std::time::Instant::now();
        assert!(wait_for_storage_tick(&flag, tick));
        assert!(before.elapsed() >= tick);
        ready.send(()).unwrap();
        run_tick_loop(&flag, Duration::from_secs(60), || panic!("tick after stop"));
        ended.send(()).unwrap();
    });
    let scheduler = StorageLifecycleScheduler { stop, handle: Some(worker) };
    let bound = Duration::from_secs(5);
    started.recv_timeout(bound).unwrap();
    let join = thread::spawn(move || scheduler.stop());
    done.recv_timeout(bound).unwrap();
    join.join().unwrap();
}

/// The tick loop's pacing: sleep one `tick`, then run one tick, until stopped. The delay is taken
/// AFTER each tick ends, so the next tick starts at least one `tick` after the last one finished.
/// A tick that overran is followed by a full sleep, never by a tick back to back (and never by a
/// run of catch-up ticks).
fn run_tick_loop(stop: &std::sync::atomic::AtomicBool, tick: Duration, mut tick_once: impl FnMut()) {
    while wait_for_storage_tick(stop, tick) {
        tick_once();
    }
}

#[cfg(test)]
mod tick_loop_pacing_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::time::Instant;

    /// ONE SLOW TICK IS FOLLOWED BY A FULL SLEEP, NOT BY A TICK BACK TO BACK. The first tick takes
    /// 200 ms against a 30 ms tick; the next must start at least 30 ms after the first ENDED.
    /// Pacing from the tick's start would find the 30 ms long spent and start the next tick at
    /// once. Planted fault: sleeping only `tick - elapsed` (fixed rate) starts the second tick
    /// within a millisecond of the first's end and turns this red.
    #[test]
    fn a_slow_tick_is_followed_by_a_full_tick_of_sleep() {
        let tick = Duration::from_millis(30);
        let stop = AtomicBool::new(false);
        let mut spans: Vec<(Instant, Instant)> = Vec::new();
        run_tick_loop(&stop, tick, || {
            let started = Instant::now();
            if spans.is_empty() {
                std::thread::sleep(Duration::from_millis(200));
            }
            spans.push((started, Instant::now()));
            if spans.len() == 3 {
                stop.store(true, Ordering::Relaxed);
            }
        });
        assert_eq!(spans.len(), 3, "the loop must stop after the third tick");
        assert!(
            spans[0].1 - spans[0].0 >= Duration::from_millis(200),
            "CONTROL: the first tick must be the slow one"
        );
        for pair in spans.windows(2) {
            let gap = pair[1].0 - pair[0].1;
            assert!(
                gap >= tick,
                "a tick started {gap:?} after the previous one ended; the loop must sleep a full {tick:?}"
            );
        }
    }
}

#[cfg(test)]
mod purge_report_tests {
    use super::*;

    #[test]
    fn compact_scheduler_reporting_does_not_build_a_lifecycle_report() {
        let mut report = None;
        record_purge_work(
            &mut report,
            &StorageLifecyclePlan::default(),
            crate::block_store::BlockStorePurgeDelayedDestroyReport {
                purged_block_slab_ids: vec![1], purged_physical_bytes: 128,
                ..Default::default()
            },
            false,
        );
        assert!(report.is_none());
    }
}

#[cfg(test)]
thread_local! {
    static PRESSURE_CAPTURE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(super) fn with_pressure_capture_hook_for_test<R>(
    hook: impl FnOnce() + 'static, action: impl FnOnce() -> R,
) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            let pending = PRESSURE_CAPTURE_HOOK.with(|slot| slot.borrow_mut().take());
            drop(pending);
        }
    }
    PRESSURE_CAPTURE_HOOK.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(Box::new(hook));
    });
    let _reset = Reset;
    action()
}

impl DataNodeRuntime {
    fn quiet_wal_reclaim_key(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        dirty_buckets: usize,
        undumped_wal_records: u64,
    ) -> QuietWalReclaimKey {
        use std::hash::{Hash, Hasher};
        // `stats` answers the last sequence with a scan of the active piece; the cached variant
        // scans once per shard per process and is already trusted for the per-write index anchor.
        let wal = self
            .inner
            .engine
            .write_ahead_log_store()
            .stats_without_rescan(shard_id);
        let retention_inputs = if options.follower_replay_cursors.is_empty()
            && options.raft_snapshot_refs.is_empty()
        {
            0
        } else {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            options.follower_replay_cursors.hash(&mut hasher);
            options.raft_snapshot_refs.hash(&mut hasher);
            hasher.finish()
        };
        let (dumped, lowest_registered) = self.inner.engine.log_front_inputs(shard_id);
        QuietWalReclaimKey::from_inputs(
            dumped.unwrap_or(0),
            wal.last_sequence,
            wal.persistent_bytes,
            self.inner.engine.wal_resident_block_count(shard_id),
            lowest_registered,
            dirty_buckets,
            undumped_wal_records,
            retention_inputs,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_secs())
                .unwrap_or(0),
        )
    }
}

#[cfg(test)]
thread_local! {
    static ITEM_AMPLIFICATION_PPM_OVERRIDE_FOR_TEST: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}

/// Test-only: override `item_amplification_full_dump_ppm_override`'s result for this thread,
/// bypassing the process-wide, once-cached env var read -- the same reason
/// `set_index_log_segment_bytes_for_test` exists next to `index_log_segment_bytes`.
#[cfg(test)]
pub(crate) fn set_item_amplification_full_dump_ppm_for_test(threshold: Option<u64>) {
    ITEM_AMPLIFICATION_PPM_OVERRIDE_FOR_TEST.with(|value| value.set(threshold));
}

impl DataNodeRuntime {
    /// `TS_ITEM_AMPLIFICATION_FULL_DUMP_PPM`: the item-space-amplification ratio, in parts per
    /// million, past which an ordinary round forces a full dump of every bucket instead of only
    /// the dirty ones (see `full_dump_forced_by_item_amplification`). Unset or unparsable reads
    /// as 0, which keeps this off exactly as every caller already shipped it -- this only gives
    /// an operator a way to turn it on without a code change, not a new default.
    pub(crate) fn item_amplification_full_dump_ppm_override() -> u64 {
        #[cfg(test)]
        if let Some(threshold) = ITEM_AMPLIFICATION_PPM_OVERRIDE_FOR_TEST.with(|value| value.get()) {
            return threshold;
        }
        static PPM: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
        crate::env_flag::startup_value(&PPM, || {
            std::env::var("TS_ITEM_AMPLIFICATION_FULL_DUMP_PPM")
                .ok()
                .and_then(|value| value.trim().parse().ok())
        })
        .unwrap_or(0)
    }

    /// THE LOG STAGE'S DUMP, ONE IMPLEMENTATION for the round's `reclaim_wal` block and for
    /// [`WalDumpStage`]: the dump through the lifecycle apply (its plan, capture and write), the
    /// clear, and the stage's counters and phase rows. The caller has already decided the stage is
    /// due.
    ///
    /// IT MOVES NO STRING. A log-resident string stays in the log through the dump; the slab
    /// collection stage's log-piece victim relocates the live values of the oldest piece into slabs
    /// (`relocate_wal_piece_values_bounded`), and the next dump captures their new addresses. The
    /// container elements a dump writes into blocks are the dump's own work, inside its capture.
    fn wal_stage_dump(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        gate_pressure: bool,
        detailed_report: bool,
        surface_stream_abort: bool,
    ) -> Result<(StorageManagerWalReclaimRound, StorageLifecycleReport), Status> {
        #[cfg(test)]
        WAL_STAGE_DUMP_CALLS.with(|calls| calls.set(calls.get() + 1));
        let mut wal_reclaim_round = StorageManagerWalReclaimRound::default();
        // The engine that serves this shard's writes: a consensus-backed shard has its own.
        let engine = self.inner.storage_engine(shard_id);
        let dump_started = std::time::Instant::now();
        // PLANT: the dump moves the oldest log-resident strings into blocks first, the step this
        // stage no longer takes. `a_log_dump_moves_no_string_and_relocation_frees_the_log` must fail.
        #[cfg(test)]
        if WAL_STAGE_MOVES_STRINGS_FOR_PLANT.with(std::cell::Cell::get) {
            wal_reclaim_round.moved_blocks = engine.materialize_periodic_resident_blocks(
                shard_id, options.max_dump_buckets_per_round,
            );
        }
        let dump_call_started = std::time::Instant::now();
        // AT MOST THE CAP, OLDEST CLAIM FIRST. A round dumps no more dirty buckets than
        // `max_dump_buckets_per_round` (200 shipped), the ones whose first-dirty log claim is
        // oldest, and the next round takes the next. A dump writes only the buckets it selects, so
        // the cap bounds a round's cost instead of multiplying it. The planted switch
        // `TS_PLANT_WAL_STAGE_TAKES_EVERY_DIRTY_BUCKET` takes every dirty bucket at the shipped cap,
        // as this stage once did while a dump still rewrote the whole index image.
        #[cfg(test)]
        let takes_every_bucket = options.max_dump_buckets_per_round
            == crate::engine::reports::DEFAULT_MAX_DUMP_BUCKETS_PER_ROUND
            && std::env::var_os("TS_PLANT_WAL_STAGE_TAKES_EVERY_DIRTY_BUCKET").is_some();
        #[cfg(not(test))]
        let takes_every_bucket = false;
        let dump_cap = if takes_every_bucket { 0 } else { options.max_dump_buckets_per_round };
        let request = StorageLifecycleRequest {
            item_amplification_full_dump_ppm: Self::item_amplification_full_dump_ppm_override(),
            shard_id,
            selected_dump_buckets: Vec::new(),
            max_dump_buckets_per_round: dump_cap,
            max_dump_objects_per_round: options.max_dump_objects_per_round,
            // Thresholds of zero when the gate was shut, which the plan's own gate
            // (`dump_gate_delays`) reads
            // as "never wait".
            min_undumped_wal_records: if gate_pressure { options.min_undumped_wal_records } else { 0 },
            min_undumped_wal_bytes: if gate_pressure { options.min_undumped_wal_bytes } else { 0 },
            purge_delayed_destroy: false,
            purge_delayed_destroy_slab_ids: None,
            prune_bucket_dump_manifests: false,
            roll_forward_bucket_dump_installs: false,
            follower_replay_cursors: options.follower_replay_cursors.clone(),
            block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
            block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
            block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
            block_gc_raft_install_floor_slab_id: options.block_gc_raft_install_floor_slab_id,
            block_gc_delayed_destroy_grace_ms: 0,
            warm_cache: false,
        };
        let report = if surface_stream_abort {
            engine.apply_storage_wal_stage_lifecycle(request, detailed_report)
        } else {
            Ok(engine.apply_storage_lifecycle_with_report_details(request, detailed_report))
        };
        let response = report.map(|report| self.finish_storage_lifecycle_response(report, false));
        record_wal_stage_phase(&self.inner, "dump", dump_call_started);
        let response = response?;
        // Inside the dump call: its plan, its capture and write, and the rest of the step.
        for (phase, key) in [
            ("dump.plan", "timing_plan_us"),
            ("dump.capture", "timing_dump_us"),
            ("dump.after", "timing_after_dump_us"),
        ] {
            if let Some(us) = response.report.storage_lifecycle_metrics.get(key).copied() {
                record_wal_stage_phase_us(&self.inner, phase, us);
            }
        }
        // And inside the dump's capture: one entry per phase of the dump itself.
        for (key, us) in &response.report.storage_lifecycle_metrics {
            if let Some(phase) = key.strip_prefix("timing_dump_phase_").and_then(|rest| rest.strip_suffix("_us")) {
                record_wal_stage_phase_us(&self.inner, &format!("dump.capture.{phase}"), *us);
            }
        }
        let after_dump_started = std::time::Instant::now();
        if let Some(manifest) = response.report.dump_manifest.as_ref() {
            let mut stats = self
                .inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned");
            stats.dump_runs += 1;
            stats.storage_manager_reclaim_wal_runs += 1;
            let unclaimed = response.report.plan.selected_unclaimed_dump_buckets as u64;
            stats.storage_manager_dump_unclaimed_buckets =
                stats.storage_manager_dump_unclaimed_buckets.saturating_add(unclaimed);
            stats.storage_manager_dump_unclaimed_buckets_last_round = unclaimed;
            let dump_us = dump_started.elapsed().as_micros() as u64;
            stats.storage_manager_dump_buckets = stats
                .storage_manager_dump_buckets
                .saturating_add(manifest.bucket_ids.len() as u64);
            stats.storage_manager_dump_logical_bytes = stats
                .storage_manager_dump_logical_bytes
                .saturating_add(manifest.logical_bytes);
            stats.storage_manager_dump_us_total =
                stats.storage_manager_dump_us_total.saturating_add(dump_us);
            stats.storage_manager_dump_us_max = stats.storage_manager_dump_us_max.max(dump_us);
        }
        wal_reclaim_round.dumped = response.report.dump_manifest.is_some();
        record_wal_stage_phase(&self.inner, "clear", after_dump_started);
        Ok((wal_reclaim_round, response.report))
    }

    fn reclaim_page_log(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        pressure: &StorageManagerPressureSnapshot,
        roots: &crate::served_storage::MaintenanceRoots,
        mut page_commit: Option<crate::index_log::BlockIndexCommit>,
        allowance: usize,
    ) -> Result<Option<crate::engine::reports::StorageWalReclaimReport>, Status> {
        if self.inner.engine.storage_dump_wal_sequence(shard_id).unwrap_or(0) == 0 {
            return Ok(None);
        }
        let key = self.quiet_wal_reclaim_key(
            shard_id, options, pressure.dirty_bucket_count, pressure.undumped_wal_records,
        );
        let readers = self.inner.engine.has_registered_replay_readers(shard_id);
        {
            let mut memo = self.inner.quiet_wal_reclaim.lock().expect("quiet wal reclaim lock poisoned");
            if readers {
                memo.remove(&shard_id);
            } else if memo.get(&shard_id).is_some_and(|(held, _)| held == &key) {
                return Ok(None);
            }
        }
        if self.inner.engine.periodic_wal_reclaim_is_pinned(shard_id) {
            return Ok(None);
        }
        // THE BOUND IS THE FRONTIER THE LAST DUMP RECORDED, AND NOTHING ELSE. This stage truncates
        // the log in whole sealed pieces from the front, up to what a dump has made durable; it
        // plans nothing. When no frontier is recorded yet (a load, before the first dump completes)
        // it truncates nothing this round rather than build a plan: the claims plan and the full
        // plan, which reads every retained dump manifest and fingerprints the dirty buckets against
        // them, took up to 25 s a round here and belong to the reclaim_wal stage.
        // `a_slab_round_with_no_recorded_frontier_builds_no_log_plan` holds this; the planted switch
        // `TS_PLANT_SLAB_STAGE_WAL_PLAN_FALLS_BACK` restores the fallback and must turn it red.
        let plan_started = std::time::Instant::now();
        #[cfg(test)]
        let falls_back = std::env::var_os("TS_PLANT_SLAB_STAGE_WAL_PLAN_FALLS_BACK").is_some();
        #[cfg(not(test))]
        let falls_back = false;
        let plan = if falls_back {
            Some(self.inner.engine.storage_wal_reclaim_plan_for_round(
                shard_id, options.follower_replay_cursors.clone(), options.raft_snapshot_refs.clone(),
            ))
        } else {
            self.inner.engine.storage_wal_reclaim_plan_from_recorded_frontier_only(
                shard_id, &options.follower_replay_cursors, &options.raft_snapshot_refs,
            )
        };
        super::task_execution::record_gc_phase(&self.inner, "wal_reclaim_plan", plan_started);
        let Some(plan) = plan else {
            return Ok(None);
        };
        // WHOLE SEALED PIECES ONLY. The block-reclaim stage runs every round, and the full pass rewrites
        // the active piece every time (scan, copy the survivors, fsync, rename): that rewrite was
        // the stage's longest round. Explicit reclaim and the dump paths keep the full pass.
        // A quiet or blocked plan never flushes the queue. Before a real
        // shared trim, persist any queued re-points even on a WAL-only round.
        if plan.safe_to_reclaim && roots.has_served_recipient() {
            let log = self.inner.engine.index_log_store();
            let committed = if page_commit.is_some() {
                log.commit_page_index(shard_id, &mut page_commit).map(|_| ())
            } else {
                log.commit_queued(shard_id)
            };
            committed.map_err(|error| Status::error("index_commit_before_wal_trim_failed", error.to_string()))?;
            if roots.lost_owner() || roots.layout_fenced() {
                return Err(Status::error("wal_trim_fenced", "shared root changed before WAL trim"));
            }
        }
        let apply_started = std::time::Instant::now();
        let report = if allowance == usize::MAX {
            self.inner.engine.apply_storage_wal_reclaim_whole_sealed_pieces(plan)
        } else {
            self.inner.engine.apply_periodic_wal_cut(plan, allowance)
        };
        super::task_execution::record_gc_phase(&self.inner, "wal_reclaim_apply", apply_started);
        let unchanged = report.wal_records_removed == 0 && report.wal_segments_dropped == 0;
        let mut memo = self.inner.quiet_wal_reclaim.lock().expect("quiet wal reclaim lock poisoned");
        // Failed collection must retry. Reader release must also cause a fresh decision.
        if !readers && (!report.plan.safe_to_reclaim || (report.applied && unchanged)) {
            memo.insert(shard_id, (key, report.plan.safe_to_reclaim));
        } else {
            memo.remove(&shard_id);
        }
        Ok(Some(report))
    }
}

#[cfg(test)]
mod quiet_wal_reclaim_key_tests {
    use super::*;
    const NOW: u64 = 1_800_000_000;

    fn base() -> QuietWalReclaimKey {
        QuietWalReclaimKey::from_inputs(9, 10, 4096, 3, None, 0, 0, 0, NOW)
    }

    #[test]
    fn each_input_the_key_keeps_moves_it_and_nothing_else_does() {
        assert_eq!(base(), base());
        let moved = [
            ("dump_wal_sequence", QuietWalReclaimKey::from_inputs(10, 10, 4096, 3, None, 0, 0, 0, NOW)),
            ("wal_last_sequence", QuietWalReclaimKey::from_inputs(9, 11, 4096, 3, None, 0, 0, 0, NOW)),
            ("wal_persistent_bytes", QuietWalReclaimKey::from_inputs(9, 10, 8192, 3, None, 0, 0, 0, NOW)),
            ("lowest_registered", QuietWalReclaimKey::from_inputs(9, 10, 4096, 3, Some(7), 0, 0, 0, NOW)),
            ("resident_blocks", QuietWalReclaimKey::from_inputs(9, 10, 4096, 2, None, 0, 0, 0, NOW)),
            ("dirty_buckets", QuietWalReclaimKey::from_inputs(9, 10, 4096, 3, None, 1, 0, 0, NOW)),
            ("undumped_wal_records", QuietWalReclaimKey::from_inputs(9, 10, 4096, 3, None, 0, 1, 0, NOW)),
            ("retention_inputs", QuietWalReclaimKey::from_inputs(9, 10, 4096, 3, None, 0, 0, 7, NOW)),
        ];
        for (name, key) in moved {
            assert_ne!(base(), key, "{name} must move the key");
        }
    }

    #[test]
    fn matrixobject_quiet_key_tracks_same_count_owner_moves_and_retention_changes() {
        use crate::engine::reports::{BucketDumpFollowerReplayCursor, BucketDumpRaftSnapshotRef};
        use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
        struct Reset(std::path::PathBuf);
        impl Drop for Reset {
            fn drop(&mut self) { stop_serving_root(&self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let indexes = dir.path().join("indexes");
        let root = indexes.join("wals");
        let _reset = Reset(root.clone());
        serve_root_from_object_store_batched(&root, crate::served_storage::tests::matrixobject(), "quiet-key/").unwrap();
        let engine = crate::engine::TemporalEngine::with_local_dirs(
            16 << 20, dir.path().join("cache"), dir.path().join("blocks"), indexes,
        );
        engine.load_shard(1);
        let wal = engine.write_ahead_log_store();
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(), DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let mut options = StorageManagerOptions::default();
        let key = |options: &StorageManagerOptions| {
            let mut key = runtime.quiet_wal_reclaim_key(1, options, 0, 0);
            key.quiet_minute = 0;
            key
        };
        wal.replace_block_location(7, 1, 8, 1, 16, None);
        let first = key(&options);
        assert_eq!(first.lowest_registered, Some(8));
        wal.replace_block_location(7, 1, 13, 1, 16, Some((&wal, 8, 1, 16)));
        let moved = key(&options);
        assert_eq!(moved, QuietWalReclaimKey { lowest_registered: Some(13), ..first.clone() });
        assert_ne!(first, moved);
        assert_eq!(moved.retention_inputs, 0);
        options.follower_replay_cursors.push(BucketDumpFollowerReplayCursor {
            follower_id: "owner".into(), shard_id: 1, wal_sequence: 3, index_log_sequence: 5,
        });
        let reader = key(&options);
        assert_ne!(reader, moved);
        options.follower_replay_cursors[0].wal_sequence += 1;
        assert_ne!(key(&options), reader);
        options.follower_replay_cursors.clear();
        assert_eq!(key(&options), moved);
        options.raft_snapshot_refs.push(BucketDumpRaftSnapshotRef {
            snapshot_id: "snap".into(), shard_id: 1, last_included_index: 3,
            last_included_term: 4, wal_sequence: 5, index_log_sequence: 6,
        });
        let raft = key(&options);
        assert_ne!(raft, moved);
        options.raft_snapshot_refs[0].last_included_term += 1;
        assert_ne!(key(&options), raft);
        options.raft_snapshot_refs.clear();
        assert_eq!(key(&options), moved);
        wal.remove_block_location(7, 1, 13, 1, 16);
        assert_eq!(key(&options).lowest_registered, None);
    }

    #[test]
    fn a_remembered_answer_is_good_for_a_minute_and_no_longer() {
        let start = (NOW / QUIET_WAL_RECLAIM_MAX_AGE_SECS) * QUIET_WAL_RECLAIM_MAX_AGE_SECS;
        let at = |secs: u64| QuietWalReclaimKey::from_inputs(9, 10, 4096, 3, None, 0, 0, 0, start + secs);
        assert_eq!(at(0), at(QUIET_WAL_RECLAIM_MAX_AGE_SECS - 1));
        assert_ne!(at(0), at(QUIET_WAL_RECLAIM_MAX_AGE_SECS));
    }
}

/// The four terms of the storage-eviction loop's continue-decision, named so the count and the
/// vacuity of individual terms can be asserted instead of described in prose.
///
/// Two of the four are constants at the shipped default threshold of 0; see the comment at the
/// loop in `run_storage_manager_round_inner` for which and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EvictionLoopTerms {
    /// `apply_storage_eviction` did not take its `pressure_before <= threshold` early return.
    pub(crate) pressure_gate_open: bool,
    /// The per-call victim count budget has room left.
    pub(crate) more_budget: bool,
    /// Usage exceeds the configured limit, or this is an explicit forced batch (threshold zero).
    pub(crate) still_over: bool,
    /// The last batch found victims. A batch that found some but freed nothing does not stop
    /// the stage: the next batch is sampled afresh, and the count budget bounds the rounds.
    pub(crate) made_progress: bool,
}

/// The terms that can be `false` at `threshold`, i.e. the ones that can actually stop the loop.
///
/// At a threshold of 0 the two threshold-derived terms are constants -- no `u64` is below 0, so
/// `apply_storage_eviction` cannot take its early return and `pressure_after >= 0` cannot be
/// false -- and only the budget and the progress checks remain. This is the DENOMINATOR for the
/// guard: 2 of 4 live at the shipped default, 4 of 4 once an operator raises the threshold.
pub(crate) fn eviction_loop_live_stopping_conditions(threshold: u64) -> &'static [&'static str] {
    if threshold == 0 {
        &["more_budget", "made_progress"]
    } else {
        &[
            "pressure_gate_open",
            "more_budget",
            "still_over",
            "made_progress",
        ]
    }
}

/// How many ROUNDS the evict stage may take, derived from the victim-count budget.
///
/// A round that is doing its job takes at least one victim, so after `count_limit` rounds the
/// victim budget is spent anyway and this bound has changed nothing. It exists for the round
/// that takes NONE -- see `eviction_loop_terms_for_batch`.
pub(crate) fn eviction_loop_round_limit(count_limit: usize) -> usize {
    count_limit
}

/// The four terms, computed FROM a batch report -- the wiring, as opposed to the predicate.
///
/// WHY THIS IS A FUNCTION. The predicate had unit tests, and they construct `EvictionLoopTerms`
/// directly: nothing exercised the step that turns a report into terms, and that step is where
/// the loop could fail to terminate. Forcing `made_progress` true there spins the stage for ever
/// -- 27 of 29 tests in the area still passed, two ran unbounded, and libtest has no per-test
/// timeout, so the run was CANCELLED rather than failed. A cancelled run names no test.
///
/// WHY `more_budget` COUNTS ROUNDS AS WELL AS VICTIMS. `taken` is `victims.len()`, and victims
/// only grow when a batch returns some. A batch that returns NONE leaves `taken` exactly where
/// it was, so at the shipped budget of 100 the term `count_limit > taken` never goes false
/// however many times the loop goes round: the budget bounds WORK TAKEN, not WORK ATTEMPTED.
/// With `still_over` and `pressure_gate_open` both vacuous at the shipped threshold of 0, that
/// left `made_progress` as the entire termination argument -- one term, untested at this
/// boundary. The round bound makes the budget bound iterations too, so the worst a broken
/// progress term can now do is run `count_limit` rounds and stop, which a test can assert on.
pub(crate) fn eviction_loop_terms_for_batch(
    report: &crate::engine::reports::StorageEvictionReport,
    threshold: u64,
    count_limit: usize,
    taken: usize,
    rounds: usize,
) -> EvictionLoopTerms {
    EvictionLoopTerms {
        pressure_gate_open: report.pressure_gate_open,
        more_budget: count_limit > taken && rounds < eviction_loop_round_limit(count_limit),
        still_over: threshold == 0 || report.pressure_after > threshold,
        // A fenced recipient stops selection even if victims were found.
        // With valid ownership, while usage is over the limit the stage
        // keeps taking batches until the count budget is spent or the sampler returns no victim.
        // A batch that found victims and freed nothing (`cooldown`) is not a stop: the next batch
        // samples other buckets, and `more_budget` charges every batch, so the stage still ends.
        made_progress: !report.selected_victims.is_empty() && report.skipped_reason != "eviction_stream_fenced",
    }
}

/// What the evict STAGE did, accumulated across its batches.
///
/// The stage reports what the STAGE did, not what its last batch did. Returning the final report
/// alone would describe the batch that stopped the loop -- usually the unproductive one that
/// tripped `cooldown` -- and hide every victim the earlier batches took, which is the shape of
/// misreporting #1453-#1455 fixed elsewhere.
pub(crate) struct EvictionStageTally {
    pub(crate) victims: Vec<crate::engine::reports::StorageEvictionVictim>,
    pub(crate) dump_manifest_ids: Vec<String>,
    pub(crate) cache_entries_removed: usize,
    pub(crate) cache_disk_bytes_removed: u64,
    pub(crate) dropped_object_count: usize,
    pub(crate) bucket_index_buckets_released: usize,
    pub(crate) bucket_index_blocks_released: usize,
    pub(crate) bucket_index_release_refused: usize,
    pub(crate) first_bucket_index_bytes_before: u64,
    pub(crate) first_batch_limit: usize,
    pub(crate) pressure_gate_open: bool,
    pub(crate) dump_before_evict: bool,
    /// Batches taken AFTER the first. Bounded by `eviction_loop_round_limit`, and the number a
    /// termination guard asserts on.
    pub(crate) rounds: usize,
    pub(crate) first_pressure_before: u64,
    // The stage owns both vectors above after the progress check.
    // The last batch supplies the remaining fields of the report.
    pub(crate) last: crate::engine::reports::StorageEvictionReport,
}

impl DataNodeRuntime {
    /// THE EVICT STAGE, ONE CALL. Expire then evict is the memory stage; this is its second half,
    /// callable on its own so a caller that runs the memory stage every tick does not have to go
    /// through the whole round (which builds the pressure snapshot and its plan first). `None` when
    /// evict is switched off. With no memory limit it returns `no_memory_limit` before it reads
    /// anything; below the limit it reads the cached resident total once and returns.
    pub(crate) fn evict_step(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
    ) -> Option<crate::engine::reports::StorageEvictionReport> {
        if !options.enable_evict {
            return None;
        }
        let configured_limit = crate::engine::reports::configured_eviction_memory_limit(
            options.eviction_memory_pressure_threshold, options.index_resident_limit_bytes,
        );
        let index_bound_is_the_gate = options.index_resident_limit_bytes > 0
            && (options.eviction_memory_pressure_threshold == 0
                || options.index_resident_limit_bytes < options.eviction_memory_pressure_threshold);
        let engine = self.inner.storage_engine(shard_id);
        // NO LIMIT, NO MEASUREMENT. With neither limit set the stage returns before it reads
        // anything, so an idle call takes no shard guard; the report's byte fields stay 0.
        let Some(stage_threshold) = configured_limit else {
            return Some(crate::engine::reports::StorageEvictionReport {
                shard_id,
                mode: "evict_cache".to_string(),
                batch_limit: options.eviction_batch_limit,
                dump_before_evict: options.eviction_dump_before_evict,
                skipped_reason: "no_memory_limit".to_string(),
                ..Default::default()
            });
        };
        if options.eviction_count_limit == 0 || options.eviction_batch_limit == 0 {
            let resident = engine.bucket_index_resident_bytes(shard_id);
            let gate_open = resident > stage_threshold;
            return Some(crate::engine::reports::StorageEvictionReport {
                shard_id,
                mode: if index_bound_is_the_gate { "index_resident_bound" } else { "evict_cache" }.to_string(),
                pressure_before: resident,
                pressure_after: resident,
                bucket_index_bytes_before: resident,
                bucket_index_bytes_after: resident,
                memory_pressure_threshold: stage_threshold,
                pressure_gate_open: gate_open,
                batch_limit: options.eviction_batch_limit,
                dump_before_evict: options.eviction_dump_before_evict,
                cooldown: gate_open,
                skipped_reason: if gate_open && options.eviction_count_limit == 0 {
                    "eviction_count_limit"
                } else if gate_open {
                    "eviction_batch_limit"
                } else if index_bound_is_the_gate {
                    "index_resident_below_bound"
                } else {
                    "memory_pressure_below_threshold"
                }.to_string(),
                ..Default::default()
            });
        }
        // ONE batch function for both arms, so the repeat path cannot call a different gate
        // from the first one. It did not, and could not, when there was only one gate; with
        // two it is the obvious way to get a stage that opens on one and loops on the other.
        let batch = |budget: usize| {
            if index_bound_is_the_gate {
                engine.apply_index_resident_bound(
                    shard_id,
                    options.index_resident_limit_bytes,
                    budget,
                )
            } else {
                engine.apply_storage_eviction(
                    shard_id,
                    options.eviction_memory_pressure_threshold,
                    budget,
                    options.eviction_dump_before_evict,
                )
            }
        };
        // The bar `still_over` is read against has to be the one the gate used, or the stage
        // keeps taking batches against a number nobody set. At the bound this term stops being
        // vacuous for the first time: a non-zero bar can actually be reached.
        let bounded_batch = |remaining_budget: usize| {
            let limit = options.eviction_batch_limit.min(remaining_budget);
            batch(limit)
        };
        let first = bounded_batch(options.eviction_count_limit);
        Some(run_eviction_stage(
            stage_threshold,
            options.eviction_count_limit,
            first,
            bounded_batch,
        )
        .into_stage_report())
    }

    /// THE EVICT STAGE, WHOLE: `evict_step`, then the cache-class budget reclaim, in one call and
    /// under the one `enable_evict` switch. There is no separate budget stage: the round reports
    /// one `evict` stage, times it as one, and its pressure decision carries the budget signal.
    /// What the budget deletes is added to the eviction report's dropped-object count. Returns the
    /// report and the budget signal, if the shard has a budget.
    pub(crate) fn evict_with_cache_budget(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
    ) -> (
        Option<crate::engine::reports::StorageEvictionReport>,
        Option<StorageManagerPressureSignal>,
    ) {
        let mut eviction = self.evict_step(shard_id, options);
        // WHAT THE STAGE DID, counted where both the whole round and the tick reach it, so the loop's
        // /metrics can say how many buckets were released and what the resident index was after.
        if let Some(report) = eviction.as_ref() {
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            stats.storage_manager_evict_buckets_released = stats
                .storage_manager_evict_buckets_released
                .saturating_add(report.bucket_index_buckets_released as u64);
            stats.storage_manager_evict_blocks_released = stats
                .storage_manager_evict_blocks_released
                .saturating_add(report.bucket_index_blocks_released as u64);
            stats.storage_manager_evict_release_refused = stats
                .storage_manager_evict_release_refused
                .saturating_add(report.bucket_index_release_refused as u64);
            stats.storage_manager_evict_objects = stats
                .storage_manager_evict_objects
                .saturating_add(report.selected_victims.len() as u64);
            stats.storage_manager_evict_limit_bytes_last = report.memory_pressure_threshold;
            stats.storage_manager_evict_dropped_objects = stats
                .storage_manager_evict_dropped_objects
                .saturating_add(report.dropped_object_count as u64);
            if report.pressure_gate_open || report.bucket_index_bytes_after > 0 {
                stats.storage_manager_evict_resident_bytes_last = report.bucket_index_bytes_after;
            }
        }
        #[cfg(test)]
        if CACHE_BUDGET_SKIPPED_IN_EVICT_FOR_TEST.with(|planted| planted.get()) {
            return (eviction, None);
        }
        if eviction.as_ref().is_some_and(|report| report.skipped_reason == "eviction_stream_fenced") {
            return (eviction, None);
        }
        let signal = self.cache_budget_step(shard_id, options, &mut eviction);
        (eviction, signal)
    }

    /// The cache-class budget reclaim, the second half of the evict stage (see
    /// [`Self::evict_with_cache_budget`]). Runs only when evict is switched on.
    fn cache_budget_step(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        eviction: &mut Option<crate::engine::reports::StorageEvictionReport>,
    ) -> Option<StorageManagerPressureSignal> {
        let limit = options.eviction_batch_limit.min(options.eviction_count_limit);
        if !options.enable_evict || limit == 0 {
            return None;
        }
        let cache_reclaim = self.inner.reclaim_cache_budget(shard_id, limit);
        cache_reclaim.map(|(budget, bytes, reclaimed)| {
            if reclaimed != 0 {
                let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
                stats.storage_manager_evict_dropped_objects = stats
                    .storage_manager_evict_dropped_objects
                    .saturating_add(reclaimed as u64);
            }
            if let Some(report) = eviction.as_mut().filter(|_| reclaimed != 0) {
                report.dropped_object_count = report.dropped_object_count.saturating_add(reclaimed);
                report.skipped_reason.clear();
            }
            StorageManagerPressureSignal {
                name: "cache_live_payload_bytes".to_string(),
                observed: bytes,
                threshold: budget.bytes,
                over_threshold: bytes > budget.bytes,
            }
        })
    }
}

#[cfg(test)]
thread_local! {
    /// TEST PLANT: the evict stage skips its cache-budget half on this thread.
    pub(crate) static CACHE_BUDGET_SKIPPED_IN_EVICT_FOR_TEST: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

impl EvictionStageTally {
    /// The stage's report: counts accumulated, `pressure_before` from the FIRST batch and
    /// `pressure_after` from the last.
    pub(crate) fn into_stage_report(self) -> crate::engine::reports::StorageEvictionReport {
        let first_pressure_before = self.first_pressure_before;
        let skipped_reason = if self.pressure_gate_open && self.last.skipped_reason != "eviction_stream_fenced" {
            String::new()
        } else {
            self.last.skipped_reason
        };
        crate::engine::reports::StorageEvictionReport {
            pressure_before: first_pressure_before,
            selected_victims: self.victims,
            dump_manifest_ids: self.dump_manifest_ids,
            cache_entries_removed: self.cache_entries_removed,
            cache_disk_bytes_removed: self.cache_disk_bytes_removed,
            dropped_object_count: self.dropped_object_count,
            bucket_index_buckets_released: self.bucket_index_buckets_released,
            bucket_index_blocks_released: self.bucket_index_blocks_released,
            bucket_index_release_refused: self.bucket_index_release_refused,
            bucket_index_bytes_before: self.first_bucket_index_bytes_before,
            batch_limit: self.first_batch_limit,
            pressure_gate_open: self.pressure_gate_open,
            dump_before_evict: self.dump_before_evict,
            skipped_reason,
            // `cooldown` means the STAGE freed nothing, not that its last batch did.
            cooldown: self.last.pressure_after >= first_pressure_before,
            ..self.last
        }
    }
}

/// Take batches until the pressure is back under the threshold, the budget is spent, or a batch
/// stops helping. `next_batch` is handed the remaining selection budget and returns the next batch.
///
/// The loop lives here, apart from the engine, so that a test can drive it with a batch sequence
/// of its own and assert how many ROUNDS it ran. Driving the real control rather than a copy of
/// it is the point: a test that re-implemented the decision would agree with itself whatever the
/// stage did.
pub(crate) fn run_eviction_stage<F>(
    threshold: u64,
    count_limit: usize,
    first: crate::engine::reports::StorageEvictionReport,
    mut next_batch: F,
) -> EvictionStageTally
where
    F: FnMut(usize) -> crate::engine::reports::StorageEvictionReport,
{
    let mut tally = EvictionStageTally {
        victims: Vec::new(),
        dump_manifest_ids: Vec::new(),
        cache_entries_removed: first.cache_entries_removed,
        cache_disk_bytes_removed: first.cache_disk_bytes_removed,
        dropped_object_count: first.dropped_object_count,
        bucket_index_buckets_released: first.bucket_index_buckets_released,
        bucket_index_blocks_released: first.bucket_index_blocks_released,
        bucket_index_release_refused: first.bucket_index_release_refused,
        first_bucket_index_bytes_before: first.bucket_index_bytes_before,
        first_batch_limit: first.batch_limit,
        pressure_gate_open: first.pressure_gate_open,
        dump_before_evict: first.dump_before_evict,
        rounds: 0,
        first_pressure_before: first.pressure_before,
        last: first,
    };
    let round_limit = eviction_loop_round_limit(count_limit);
    // Selection work is charged by the requested batch, not by the number of eligible victims.
    // Keep a minimum charge for callers using the low-level zero (unbounded) batch convention.
    let mut charged = tally.last.batch_limit.max(1).min(count_limit);
    loop {
        let terms =
            eviction_loop_terms_for_batch(&tally.last, threshold, count_limit, charged, tally.rounds);
        // Evaluate progress against this batch before moving its selections.
        // Reuse the first buffers and move later manifest strings intact.
        if tally.rounds == 0 {
            tally.victims = std::mem::take(&mut tally.last.selected_victims);
            tally.dump_manifest_ids = std::mem::take(&mut tally.last.dump_manifest_ids);
        } else {
            tally.victims.append(&mut tally.last.selected_victims);
            tally.dump_manifest_ids.append(&mut tally.last.dump_manifest_ids);
        }
        debug_assert!(
            terms.stops_only_on_live_conditions(threshold),
            "eviction loop stopped on a condition that cannot fire at threshold {threshold}: {terms:?}",
        );
        if !terms.should_continue() {
            break;
        }
        debug_assert!(
            tally.rounds < round_limit,
            "the eviction loop ran {} rounds against a limit of {round_limit}",
            tally.rounds,
        );
        let remaining = count_limit.saturating_sub(charged);
        let report = next_batch(remaining);
        charged = charged.saturating_add(report.batch_limit.max(1).min(remaining));
        tally.rounds = tally.rounds.saturating_add(1);
        tally.cache_entries_removed = tally
            .cache_entries_removed
            .saturating_add(report.cache_entries_removed);
        tally.cache_disk_bytes_removed = tally
            .cache_disk_bytes_removed
            .saturating_add(report.cache_disk_bytes_removed);
        tally.dropped_object_count = tally
            .dropped_object_count
            .saturating_add(report.dropped_object_count);
        tally.bucket_index_buckets_released = tally.bucket_index_buckets_released
            .saturating_add(report.bucket_index_buckets_released);
        tally.bucket_index_blocks_released = tally.bucket_index_blocks_released
            .saturating_add(report.bucket_index_blocks_released);
        tally.bucket_index_release_refused = tally.bucket_index_release_refused
            .saturating_add(report.bucket_index_release_refused);
        tally.pressure_gate_open |= report.pressure_gate_open;
        tally.dump_before_evict |= report.dump_before_evict;
        tally.last = report;
    }
    tally
}

impl EvictionLoopTerms {
    /// Take another batch only if every term holds.
    pub(crate) fn should_continue(self) -> bool {
        self.pressure_gate_open && self.more_budget && self.still_over && self.made_progress
    }

    /// True unless the loop is stopping ONLY because of a term that cannot fire at `threshold`.
    ///
    /// A stated precondition that is printed but not enforced is not one, so this is checked at
    /// the loop rather than left to the comment. At a threshold of 0 a stop must be attributable
    /// to `more_budget` or `made_progress`; a stop attributable only to `still_over` or
    /// `pressure_gate_open` means someone has made a vacuous term load-bearing.
    pub(crate) fn stops_only_on_live_conditions(self, threshold: u64) -> bool {
        if self.should_continue() {
            return true;
        }
        let live = eviction_loop_live_stopping_conditions(threshold);
        live.iter().any(|name| match *name {
            "pressure_gate_open" => !self.pressure_gate_open,
            "more_budget" => !self.more_budget,
            "still_over" => !self.still_over,
            "made_progress" => !self.made_progress,
            other => unreachable!("unknown eviction stopping condition {other}"),
        })
    }
}

/// Stage-by-stage clock for `run_storage_manager_once`. One `Instant` read per stage; the span's
/// microseconds and its walk charge are both taken at the same boundary, so the rows tile the
/// round. A row is closed AFTER the stage's branch chain, which is where its work ends: a stage's
/// own gate probe (the reclaim_wal reclaimability check, the reclaim_index trigger) is charged to
/// that stage and not to the one before it.
struct LoopSpans {
    started: std::time::Instant,
    next_start_us: u64,
    rows: Vec<StorageManagerLoopStageSpan>,
    io: super::stage_io_probe::StageIoProbe,
    /// The allocation counters as of the previous stage boundary, so each row is charged a
    /// delta and not a running total.
    ///
    /// Folded to `(0, 0)` when nothing is counting, exactly as `restore_phase_probe` does, so
    /// the arithmetic here stays one shape; whether anything counted is carried on the row
    /// instead. Without the `alloc-probe` feature `counted_now` IS the literal `None`, so a
    /// shipped build pays no atomic, no procfs read and no branch at a stage boundary.
    previous_alloc: (u64, u64),
    allocations_were_counted: bool,
}

impl LoopSpans {
    fn start() -> Self {
        crate::engine::reset_stage_walk_charges();
        let io = super::stage_io_probe::StageIoProbe::from_environment();
        let now = std::time::Instant::now();
        let counted = crate::alloc_probe::counted_now();
        Self {
            started: now,
            next_start_us: 0,
            rows: Vec::new(),
            io,
            previous_alloc: counted.unwrap_or((0, 0)),
            allocations_were_counted: counted.is_some(),
        }
    }

    /// A stage ran when its name is the last thing pushed on `executed`; stages push exactly once
    /// and in order, so no earlier entry can be mistaken for it.
    fn close(&mut self, stage: &str, executed: &[String]) {
        self.close_with_clock(stage, executed, std::time::Instant::now);
    }

    fn close_with_clock(
        &mut self,
        stage: &str,
        executed: &[String],
        now: impl FnOnce() -> std::time::Instant,
    ) {
        self.io.mark();
        // Both adjacent rows share this boundary. Quantize the absolute
        // offsets before subtracting so rounding cannot leave a gap.
        let end_offset_us = now().duration_since(self.started).as_micros() as u64;
        let start_offset_us = std::mem::replace(&mut self.next_start_us, end_offset_us);
        // Charge this stage what the allocator counted since the previous boundary. The
        // counters are process-global, so a stage running while another thread allocates is
        // charged that thread's work too. Attribution requires an isolated process, not merely
        // a single maintenance thread for this shard.
        let alloc_now = crate::alloc_probe::counted_now().unwrap_or((0, 0));
        let previous_alloc = std::mem::replace(&mut self.previous_alloc, alloc_now);
        self.rows.push(StorageManagerLoopStageSpan {
            stage: stage.to_string(),
            executed: executed.last().map(String::as_str) == Some(stage),
            start_offset_us,
            duration_us: end_offset_us - start_offset_us,
            walk: crate::engine::take_stage_walk_charges(),
            alloc_calls: alloc_now.0.saturating_sub(previous_alloc.0),
            alloc_bytes: alloc_now.1.saturating_sub(previous_alloc.1),
            allocations_were_counted: self.allocations_were_counted,
        });
    }
}
#[cfg(test)]
mod loop_span_boundary_tests {
    use super::LoopSpans;
    use std::time::Duration;

    #[test]
    fn stage_rows_tile_one_clock_even_with_fractional_boundaries() {
        let mut spans = LoopSpans::start();
        let origin = spans.started;
        let mut reads = 0;
        for (stage, boundary_ns) in [
            ("reclaim_page", 539_999),
            ("reclaim_index", 560_001),
            ("compact_pages", 560_900),
            ("reap_metrics", 561_001),
        ] {
            spans.close_with_clock(stage, &[], || {
                reads += 1;
                origin + Duration::from_nanos(boundary_ns)
            });
        }
        assert_eq!(reads, 4);
        let rows: Vec<_> = spans.rows.iter()
            .map(|row| (row.start_offset_us, row.duration_us)).collect();
        assert_eq!(rows, [(0, 539), (539, 21), (560, 0), (560, 1)]);
        assert_eq!(rows.iter().map(|(_, duration)| duration).sum::<u64>(), 561);
    }
}

impl DataNodeRuntime {
    pub fn storage_lifecycle_plan(&self, request: StorageLifecycleRequest) -> StorageLifecyclePlan {
        self.inner.engine.storage_lifecycle_plan(request)
    }

    pub fn storage_manager_pressure_snapshot(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
    ) -> (StorageManagerPressureSnapshot, StorageLifecyclePlan) {
        self.storage_manager_pressure_snapshot_with_report_details(shard_id, options, true)
    }

/// Charge a named sub-phase of the pressure snapshot, as `pressure_snapshot.<phase>`.
///
/// The rows land in the same per-stage timing table the loop's own stages use, so the stage
/// report, the metrics endpoint and the probe's per-round percentiles can use the completed
/// counts without observing a partial round.
///
/// Called only inside the existing completed-round stats transaction. Warm entries do not
/// allocate, and a reader cannot observe these phases ahead of the round counter.
fn record_pressure_phases(
    stats: &mut super::MutableRuntimeStats,
    phases: &[(&str, u64)],
) {
    for &(phase, us) in phases {
        Self::record_stage_elapsed(stats, phase, us);
    }
}

    // The stats lock is shared across shard loops. Allocate a name only
    // when the stage is first observed, including for idle samples.
    pub(super) fn record_stage_elapsed(
        stats: &mut super::MutableRuntimeStats,
        stage: &str,
        us: u64,
    ) {
        let rows = &mut stats.storage_manager_stage_timing;
        let timing = match rows.get_mut(stage) {
            Some(row) => row,
            None => rows.entry(stage.to_owned()).or_default(),
        };
        timing.rounds_executed = timing.rounds_executed.saturating_add(1);
        timing.total_us = timing.total_us.saturating_add(us);
        timing.max_us = timing.max_us.max(us);
    }

    pub(super) fn storage_manager_pressure_snapshot_with_report_details(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        detailed_report: bool,
    ) -> (StorageManagerPressureSnapshot, StorageLifecyclePlan) {
        let (snapshot, plan, _, _) = self.storage_manager_pressure_snapshot_with_phase_details(
            shard_id, options, detailed_report, true,
        );
        (snapshot, plan.expect("a snapshot asked to build its plan returns it"))
    }

    /// THE PLAN REQUEST A PRESSURE SNAPSHOT ASKS, in one place: the snapshot's own plan and the
    /// round's memoised plan (`RoundPlan`) must be the same plan.
    fn pressure_plan_request(shard_id: ShardId, options: &StorageManagerOptions) -> StorageLifecycleRequest {
        StorageLifecycleRequest {
            item_amplification_full_dump_ppm: Self::item_amplification_full_dump_ppm_override(),
            shard_id,
            selected_dump_buckets: Vec::new(),
            max_dump_buckets_per_round: options.max_dump_buckets_per_round,
            max_dump_objects_per_round: options.max_dump_objects_per_round,
            min_undumped_wal_records: options.min_undumped_wal_records,
            min_undumped_wal_bytes: options.min_undumped_wal_bytes,
            purge_delayed_destroy: options.enable_block_gc,
            purge_delayed_destroy_slab_ids: None,
            prune_bucket_dump_manifests: options.enable_index_gc,
            roll_forward_bucket_dump_installs: options.enable_index_gc,
            follower_replay_cursors: options.follower_replay_cursors.clone(),
            block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
            block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
            block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
            block_gc_raft_install_floor_slab_id: options.block_gc_raft_install_floor_slab_id,
            // The grace the apply holds, so the plan's purgeable figure is not an upper bound
            // the purge never reaches.
            block_gc_delayed_destroy_grace_ms:
                crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
            warm_cache: false,
        }
    }

    /// `build_plan` false is the MAINTENANCE LOOP's snapshot: counters and the slab half only.
    ///
    /// Every stage is called every tick and gates itself from counters, so the round's opening
    /// snapshot reads the shard's gauges (dirty buckets, undumped log records and bytes) and the slab
    /// figures the block-collection and compaction gates need (`storage_slab_pressure`). It builds
    /// no lifecycle plan: no dirty-claims capture, no dump selection, no manifest listing. A stage
    /// that needs the plan builds it through `RoundPlan`, once per round, past its own gate.
    /// `build_plan` true (every other caller, and a detailed round) builds the plan as before.
    fn storage_manager_pressure_snapshot_with_phase_details(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        detailed_report: bool,
        build_plan: bool,
    ) -> (
        StorageManagerPressureSnapshot,
        Option<StorageLifecyclePlan>,
        RoundSlabs,
        [(&'static str, u64); 5],
    ) {
        #[cfg(test)]
        PRESSURE_SNAPSHOT_BUILDS.with(|builds| builds.set(builds.get() + 1));
        let phase_started = std::time::Instant::now();
        #[cfg(test)]
        let build_plan = build_plan || PLANT_ROUND_SNAPSHOT_BUILDS_THE_PLAN.with(std::cell::Cell::get);
        let (plan, figures, slabs) = if build_plan {
            let (plan, undumped_wal_bytes) = self
                .inner
                .engine
                .storage_lifecycle_pressure_plan(Self::pressure_plan_request(shard_id, options), detailed_report);
            let figures = PressureFigures {
                dirty_bucket_count: plan.dirty_bucket_count,
                selected_dirty_bucket_count: plan.selected_dump_buckets.len(),
                undumped_wal_records: plan.undumped_wal_records,
                undumped_wal_bytes,
                stale_block_slab_count: plan.stale_block_slab_ids.len(),
                reclaim_candidate_count: plan.reclaim_candidates.len(),
                delayed_destroy_slab_count: plan.delayed_destroy_block_slab_ids.len(),
                reclaimable_physical_bytes: plan.reclaimable_physical_bytes,
                bucket_summaries: plan.bucket_summaries.as_ref().map(|summaries| summaries.len()),
            };
            let slabs = RoundSlabs {
                stale_block_slab_ids: plan.stale_block_slab_ids.clone(),
            };
            (Some(plan), figures, slabs)
        } else {
            let engine = &self.inner.engine;
            // THE CATALOG AND THE SHARD'S LIVE TALLY, NO FILE OPENED. The slab half of a tick used
            // to list the slab and trash directories and `stat` every slab, though every figure it
            // reads is kept in memory. The file census answers only while the tally is underived.
            let slab = engine.storage_slab_figures_in_memory(shard_id).unwrap_or_else(|| {
                crate::engine::SlabFigures::from_pressure(&engine.storage_slab_pressure(shard_id, false, false))
            });
            let dirty_bucket_count = engine.dirty_bucket_count(shard_id) as usize;
            // The buckets a dump could take this round: the dirty ones, capped as the plan caps
            // them. The plan's own figure also reads its dump gate; this one is for the report and
            // the score only, and gates nothing.
            let selected_dirty_bucket_count = match options.max_dump_buckets_per_round {
                0 => dirty_bucket_count,
                cap => dirty_bucket_count.min(cap),
            };
            let figures = PressureFigures {
                dirty_bucket_count,
                selected_dirty_bucket_count,
                undumped_wal_records: engine.undumped_wal_records(shard_id),
                undumped_wal_bytes: engine.undumped_wal_bytes(shard_id),
                stale_block_slab_count: slab.stale_block_slab_ids.len(),
                reclaim_candidate_count: slab.reclaim_candidate_count,
                delayed_destroy_slab_count: slab.delayed_destroy_slab_count,
                reclaimable_physical_bytes: slab.delayed_destroy_bytes,
                bucket_summaries: None,
            };
            let slabs = RoundSlabs {
                stale_block_slab_ids: slab.stale_block_slab_ids,
            };
            (None, figures, slabs)
        };
        let plan_us = phase_started.elapsed().as_micros() as u64;
        let phase_started = std::time::Instant::now();
        let cache = self.inner.engine.cache().pressure_snapshot();
        let cache_us = phase_started.elapsed().as_micros() as u64;
        let phase_started = std::time::Instant::now();
        // THE NUMBER THAT WAS MISSING. Every memory term below was a cache term, so a shard whose
        // bucket index is large and whose cache is small -- the exact shape eviction exists for --
        // read as carrying no memory and was never asked to give any back.
        //
        // The moving figure (nodes + per-block entries), not the node-only floor, because the
        // per-block entries are what a release frees: the pressure this reports falls when the
        // evict stage acts on it, which is what makes it a gate and not a klaxon.
        let bucket_index_resident_bytes = self.inner.engine.bucket_index_resident_bytes(shard_id);
        let resident_bytes_us = phase_started.elapsed().as_micros() as u64;
        // Mirrors `apply_storage_eviction`'s own gate term for term, so the reported signal and
        // the real decision cannot drift apart. ONE TERM, because that gate now reads one term:
        // this shard's resident index. The four cache terms it used to carry came from
        // `MultiLayerCache::stats()`, which is not filtered by shard, so what this field published
        // as "the shard's eviction pressure" was mostly other shards' cache -- 99.93% of it on a
        // ten-key shard beside an eight-thousand-key one, measured in
        // `the_evict_gates_cache_terms_are_process_wide_not_per_shard`.
        let eviction_memory_pressure_bytes = bucket_index_resident_bytes;
        // THE NODE MEMORY SCORE KEEPS THE WIDE COMPOSITION, and is now a different number from the
        // evict gate's input rather than an alias of it. It is published for an operator watching
        // the node and gates no stage. The two were one field only because the gate used to read
        // the wide number.
        let memory_cache_pressure_score = cache
            .memory_bytes
            .saturating_add(cache.disk_bytes)
            .saturating_add(cache.async_writeback_queue_bytes)
            .saturating_add(cache.async_writeback_queue_depth)
            .saturating_add(bucket_index_resident_bytes);
        let phase_started = std::time::Instant::now();
        let log_pressure = self.inner.engine.storage_log_pressure_report(shard_id);
        let log_pressure_us = phase_started.elapsed().as_micros() as u64;
        // TIMED SEPARATELY BECAUSE IT IS AN ACQUISITION, not work. A stage that is slow
        // because it waited for a lock and one that is slow because it computed something
        // are different defects with different fixes, and a single stage total cannot tell
        // them apart.
        let phase_started = std::time::Instant::now();
        let queue = self
            .inner
            .queue
            .lock()
            .expect("runtime queue lock poisoned");
        let queue_lock_us = phase_started.elapsed().as_micros() as u64;
        let background_queue_depth = queue.background_queued_total;
        let foreground_queue_depth = queue.queued_total.saturating_sub(queue.background_queued_total);
        drop(queue);
        #[cfg(test)]
        {
            let hook = PRESSURE_CAPTURE_HOOK.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
        (
            StorageManagerPressureSnapshot {
                shard_id,
                dirty_bucket_count: figures.dirty_bucket_count,
                selected_dirty_bucket_count: figures.selected_dirty_bucket_count,
                undumped_wal_records: figures.undumped_wal_records,
                // BYTES, as the field says. This was the record count copied into a field named for
                // bytes, which is what the byte gate would have read had anything read it.
                wal_bytes: figures.undumped_wal_bytes,
                index_log_bytes: log_pressure.index_log_bytes,
                stale_block_slab_count: figures.stale_block_slab_count,
                reclaim_candidate_count: figures.reclaim_candidate_count,
                reclaimable_physical_bytes: figures.reclaimable_physical_bytes,
                block_slab_stale_density_basis_points: 0,
                cache_memory_bytes: cache.memory_bytes,
                cache_disk_bytes: cache.disk_bytes,
                bucket_index_resident_bytes,
                eviction_memory_pressure_bytes,
                memory_cache_pressure_score,
                live_block_summaries_measured: figures.bucket_summaries.is_some(),
                // 0 when the round did not walk. The flag above is what says which 0 this is.
                expired_bucket_object_scan_debt: figures.bucket_summaries.unwrap_or(0),
                delayed_destroy_slab_count: figures.delayed_destroy_slab_count,
                delayed_destroy_bytes: figures.reclaimable_physical_bytes,
                follower_cursor_retention_blockers: 0,
                raft_snapshot_retention_blockers: 0,
                compaction_debt_model_count: usize::from(figures.stale_block_slab_count > 0),
                compaction_debt_score: figures.reclaimable_physical_bytes,
                // The dirty COUNT, not the ranked list: a capped plan ranks only what its cap reaches.
                total_pressure_score: figures
                    .dirty_bucket_count
                    .saturating_add(figures.selected_dirty_bucket_count)
                    as u64
                    + figures.undumped_wal_records
                    + log_pressure.index_log_bytes
                    + figures.reclaimable_physical_bytes
                    + cache.memory_bytes
                    + cache.disk_bytes
                    + bucket_index_resident_bytes,
                background_queue_depth,
                foreground_queue_depth,
            },
            plan,
            slabs,
            [
                ("pressure_snapshot.plan", plan_us),
                ("pressure_snapshot.cache", cache_us),
                ("pressure_snapshot.resident_bytes", resident_bytes_us),
                ("pressure_snapshot.log_pressure", log_pressure_us),
                ("pressure_snapshot.queue_lock", queue_lock_us),
            ],
        )
    }

    #[cfg(test)]
    pub(crate) fn run_wal_reclaim_slot_for_test(
        &self, shard_id: ShardId, options: &StorageManagerOptions,
    ) -> StorageManagerLoopReport {
        self.run_storage_manager_once_with_report_details(
            shard_id, options_for_slot(options, HeavySlot::WalReclaim), false,
        )
    }

    pub fn run_storage_manager_once(
        &self,
        shard_id: ShardId,
        options: StorageManagerOptions,
    ) -> StorageManagerLoopReport {
        self.run_storage_manager_once_with_report_details(shard_id, options, true)
    }

    pub(crate) fn run_storage_manager_once_with_report_details(
        &self,
        shard_id: ShardId,
        options: StorageManagerOptions,
        detailed_report: bool,
    ) -> StorageManagerLoopReport {
        self.run_storage_manager_round(shard_id, options, detailed_report, true, true, usize::MAX).0
    }

    fn run_storage_manager_round(
        &self,
        shard_id: ShardId,
        options: StorageManagerOptions,
        detailed_report: bool,
        scan_page_slabs: bool,
        record_whole_round: bool,
        page_allowance: usize,
    ) -> (StorageManagerLoopReport, StageProgress) {
        // A SHARD STILL REPLAYING ITS LOG GETS NO ROUND. The all-shards scheduler visits every
        // key of `shards`, and a shard is inserted there BEFORE its replay and flagged
        // `recovering` until the replay ends. The plan, the dump, compaction and the index-log
        // truncation below all read a half-reconstructed index in that window: a dump would
        // persist it, compaction would relocate against it, and a block the replay has not yet
        // re-filed looks dead. The cycle path and the block GC already decline such a shard;
        // this loop did not, and the stages it runs are the ones that change the most.
        // Declined, not failed: the next round after recovery runs normally.
        let roots = self.inner.engine.maintenance_roots();
        let decline = if self.inner.engine.shard_is_recovering(shard_id) {
            Some(("shard_recovering", Status::ok()))
        } else {
            if roots.lost_owner() {
                Some(("maintenance_owner_lost", Status::error("maintenance_owner_lost", "shared storage ownership changed")))
            } else if roots.layout_fenced() {
                Some(("maintenance_layout_fenced", Status::error("maintenance_layout_fenced", "shared storage requires remount")))
            } else {
                None
            }
        };
        if let Some((reason, status)) = decline {
            {
                let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
                stats.storage_manager_stage_skips += 1;
                *stats
                    .storage_manager_stage_skip_reasons
                    .entry(reason.to_string())
                    .or_insert(0) += 1;
            }
            return (StorageManagerLoopReport {
                shard_id,
                pressure: StorageManagerPressureSnapshot::default(),
                executed_stages: Vec::new(),
                skipped_stages: vec![reason.to_string()],
                pressure_decisions: Vec::new(),
                lifecycle_plan: StorageLifecyclePlan::default(),
                lifecycle_report: None,
                expired_records_removed: 0,
                metrics_reap: None,
                compaction_report: None,
                gc_report: None,
                eviction: None,
                status,
                stage_spans: Vec::new(),
                duration_us: 0,
                wal_reclaim_round: StorageManagerWalReclaimRound::default(),
                page_log_reclaim: None,
            }, StageProgress::Idle);
        }
        // The stage walk counters are read-and-cleared at each stage boundary, so the first span
        // must not inherit whatever ran before this round.
        let mut spans = LoopSpans::start();
        // A DETAILED round builds its plan here, for its report. A loop round reads counters and
        // the slab half only; the plan is built later, once, by a stage past its gate, or never.
        let (pressure, built_plan, round_slabs, pressure_phases) = self.storage_manager_pressure_snapshot_with_phase_details(
            shard_id, &options, detailed_report, detailed_report,
        );
        let mut lifecycle_plan = RoundPlan {
            plan: built_plan,
            request: Self::pressure_plan_request(shard_id, &options),
            detailed_report,
        };
        {
            // The backlog the loop just read, kept where a scrape can see it.
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            stats.storage_manager_loop_wal_bytes = pressure.wal_bytes;
            stats.storage_manager_loop_undumped_wal_records = pressure.undumped_wal_records;
            stats.storage_manager_loop_dirty_buckets = pressure.dirty_bucket_count as u64;
            stats.storage_manager_loop_index_log_bytes = pressure.index_log_bytes;
        }
        spans.close("pressure_snapshot", &["pressure_snapshot".to_string()]);
        let mut executed_stages = Vec::new();
        let mut skipped_stages = Vec::new();
        let mut pressure_decisions = Vec::new();
        let mut lifecycle_report = None;
        // Whether a stage removed a dump manifest this round, which re-opens the quiet
        // reclaim_wal memo below.
        let round_pruned_manifests = false;
        let mut block_purge_report = None;
        let mut page_commit = None;
        let mut compaction_report = None;
        let mut gc_report = None;
        let mut expired_records_removed = 0;
        let mut status = Status::ok();
        let mut wal_reclaim_round = StorageManagerWalReclaimRound::default();

        // Keep the completed prefix in the caller's report. A partial round
        // must not advance the completed-round counter or reap later metrics.
        macro_rules! boundary {
            ($eviction:expr, $page:expr, $failed:expr) => {{
                let lost = roots.lost_owner();
                if lost || roots.layout_fenced() || $failed {
                    if status.ok {
                        status = if lost {
                            Status::error("maintenance_owner_lost", "ownership changed during maintenance")
                        } else {
                            Status::error("maintenance_layout_fenced", "shared storage requires remount")
                        };
                    }
                    skipped_stages.push(status.code.to_string());
                    let plan = lifecycle_plan.into_report();
                    if let Some(purge) = block_purge_report {
                        record_purge_work(&mut lifecycle_report, &plan, purge, detailed_report);
                    }
                    return (StorageManagerLoopReport {
                        shard_id, pressure, executed_stages, skipped_stages, pressure_decisions,
                        lifecycle_plan: plan,
                        lifecycle_report: if detailed_report { lifecycle_report } else { None },
                        expired_records_removed, metrics_reap: None, compaction_report, gc_report,
                        eviction: $eviction, status, stage_spans: spans.rows,
                        duration_us: spans.started.elapsed().as_micros() as u64,
                        wal_reclaim_round, page_log_reclaim: $page,
                    }, StageProgress::Idle);
                }
            }};
        }
        boundary!(None, None, false);

        if options.enable_prepare {
            executed_stages.push("prepare".to_string());
            // Pre-allocate the next data slab so a client append never has to roll inline.
            //
            // Rolling costs several fsyncs plus a slab-directory scan (see
            // BlockStore::prepare_next_slab). Left to the write path it lands on one
            // unlucky write as a latency outlier unrelated to that write's size. Doing it
            // here -- the stage that already exists and is already named "prepare" -- is what
            // this design does with PrepareNewZone in the same position of
            // its background cycle.
            //
            // Local rounds can rely on the inline roll fallback. A shared
            // publication failure ends the round before any later stage.
            let prepared = self.inner.engine.block_store().prepare_next_slab_for_shard(
                shard_id,
                crate::storage_config::effective_block_slab_target_bytes(),
            );
            #[cfg(test)]
            let prepared = if wal_dump_stage_tests::FAIL_ROUND_PREPARE.with(|flag| flag.take()) {
                Err(std::io::Error::other("planted prepare failure").into())
            } else {
                prepared
            };
            let mut failed = prepared.is_err();
            if !failed && roots.has_served_recipient() && !roots.lost_owner() && !roots.layout_fenced() {
                if let Err(error) = self.inner.engine.refresh_prepare_meta(shard_id) {
                    failed = true;
                    status = Status::error("prepare_index_meta_failed", error.to_string());
                }
            }
            match prepared {
                Ok(Some(roll)) => {
                    tracing::debug!(
                        previous_block_slab_id = roll.previous_block_slab_id,
                        new_block_slab_id = roll.new_block_slab_id,
                        "storage manager pre-allocated the next data slab"
                    );
                }
                Ok(None) => {}
                Err(error) => {
                    if roots.has_served_recipient() || self.inner.shared_wal_sink.get().is_some() {
                        status = Status::error("maintenance_prepare_failed", error.to_string());
                    }
                    tracing::warn!(
                        %error,
                        "storage manager could not pre-allocate the next data slab; the next append will roll inline"
                    );
                }
            }
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            stats.storage_manager_prepare_runs += 1;
            stats.storage_manager_prepare_failures += u64::from(failed);
        } else {
            skipped_stages.push("prepare_disabled".to_string());
        }
        spans.close("prepare", &executed_stages);
        pressure_decisions.push(storage_manager_pressure_decision(
            "prepare",
            options.enable_prepare,
            true,
            options.enable_prepare,
            vec![
                storage_manager_pressure_signal(
                    "stale_page_segment_count",
                    pressure.stale_block_slab_count as u64,
                    options.stale_block_slab_pressure.max(1) as u64,
                ),
                storage_manager_pressure_signal(
                    "background_queue_depth",
                    pressure.background_queue_depth as u64,
                    1,
                ),
            ],
            vec!["continuous_prepare_plan_refresh".to_string()],
            (!options.enable_prepare).then(|| "prepare_disabled".to_string()),
        ));

        boundary!(None, None, !status.ok);
        // THE LOG BYTES ARE A TRIGGER OF THEIR OWN, and on a default deployment the only one.
        // Until the undumped log reaches the byte gate nothing here needs to look at a dirty bucket.
        // This stage used to run its dump, two plans and a reclaim on every round that found one
        // dirty bucket, because a dirty-bucket-count trigger shipped at 1 (since removed: the dump
        // gate is the log alone).
        //
        // THE GATE READS THE SHARD'S GAUGES, NOT THE ROUND'S PLAN. The dirty count and the oldest
        // claim are published on every write and the log keeps its byte marks, so the undumped
        // bytes and records come from plain loads and one mark lookup. Deciding from the round's
        // lifecycle plan made the stage's idle answer cost a plan; this one costs two loads, and
        // the stage decides for itself whatever the round computed. The gauges fall back to the
        // claims only for a dirty bucket that has no claim, so they never read low.
        // `the_gauges_answer_the_undumped_figures_as_the_claims_do` holds them equal to the plan's.
        let (undumped_wal_bytes, undumped_wal_records) = if undumped_gate_reads_the_plan() {
            (pressure.wal_bytes, pressure.undumped_wal_records)
        } else {
            (
                self.inner.engine.undumped_wal_bytes(shard_id),
                self.inner.engine.undumped_wal_records(shard_id),
            )
        };
        let wal_bytes_pressure = options.min_undumped_wal_bytes > 0
            && undumped_wal_bytes >= options.min_undumped_wal_bytes;
        let gate_pressure = undumped_wal_records >= options.min_undumped_wal_records.max(1)
            || wal_bytes_pressure;
        // PLANT: the gate opens on any shard, clean or not, as a gate that read the log length
        // instead of the log above the recorded frontier would. `a_fully_dumped_shard_does_not_reopen_the_wal_reclaim_stage`
        // must fail.
        #[cfg(test)]
        let gate_pressure = gate_pressure || std::env::var_os("TS_PLANT_CLEAN_SHARD_OPENS_THE_WAL_STAGE").is_some();
        // THE DUMP OPENS FOR BYTES OF UNDUMPED LOG AND FOR NOTHING ELSE. Every dirty bucket carries
        // the claim of the log record that dirtied it (writes, deletes, expiry, a value moved out of
        // the log and a replay all give one), so the undumped bytes above are the whole of what a
        // dump waits for and no bucket needs a gate of its own. The index log's size does not open
        // it: how large that log is says nothing about how much of it is garbage, and the index
        // stage collects by what the log holds that is live.
        let dump_pressure = gate_pressure;
        self.inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned")
            .storage_manager_retention_owners_configured =
            options.retention_owner_input_count() as u64;
        let stale_block_pressure =
            super::compaction_stage::stale_block_pressure(&pressure, &options);

        // This stage publishes dumps. Physical log retirement belongs to slab collection.
        if options.enable_wal_reclaim && dump_pressure {
            match self.wal_stage_dump(shard_id, &options, gate_pressure, detailed_report, true) {
                Ok((round, report)) => {
                    wal_reclaim_round = round;
                    lifecycle_report = Some(report);
                }
                Err(error) => status = error,
            }
            executed_stages.push("reclaim_wal".to_string());
        } else if !options.enable_wal_reclaim {
            skipped_stages.push("reclaim_wal_disabled".to_string());
        } else {
            skipped_stages.push("reclaim_wal_no_pressure".to_string());
        }
        spans.close("reclaim_wal", &executed_stages);
        pressure_decisions.push(storage_manager_pressure_decision(
            "reclaim_wal",
            options.enable_wal_reclaim,
            dump_pressure,
            options.enable_wal_reclaim && dump_pressure,
            vec![
                storage_manager_pressure_signal(
                    "undumped_wal_records",
                    pressure.undumped_wal_records,
                    options.min_undumped_wal_records.max(1),
                ),
            ],
            storage_manager_trigger_reasons(&[
                (
                    pressure.undumped_wal_records >= options.min_undumped_wal_records.max(1),
                    "undumped_wal_pressure",
                ),
            ]),
            storage_manager_skip_reason(
                options.enable_wal_reclaim,
                dump_pressure,
                "reclaim_wal",
            ),
        ));

        boundary!(None, None, !status.ok);
        if options.enable_expire {
            let (removed, expiry_error) = self.sweep_expired_records_with_budget(
                shard_id,
                options.max_expire_hot_buckets_per_round,
                options.max_expire_cold_buckets_per_round,
                options.expire_round_budget_micros,
            );
            expired_records_removed = removed;
            if let Some(error) = expiry_error {
                status = error;
            }
            self.inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned")
                .storage_manager_expire_runs += 1;
            executed_stages.push("expire".to_string());
        } else {
            skipped_stages.push("expire_disabled".to_string());
        }
        spans.close("expire", &executed_stages);
        boundary!(None, None, !status.ok);
        pressure_decisions.push(storage_manager_pressure_decision(
            "expire",
            options.enable_expire,
            expired_records_removed > 0,
            options.enable_expire,
            vec![storage_manager_pressure_signal(
                "expired_records_removed",
                expired_records_removed as u64,
                1,
            )],
            if expired_records_removed > 0 {
                vec!["expired_records_present".to_string()]
            } else {
                vec!["continuous_expiry_sweep".to_string()]
            },
            (!options.enable_expire).then(|| "expire_disabled".to_string()),
        ));

        // Evict, when the operator has asked for it -- beside expire, and before the stages
        // that rewrite blocks.
        //
        // Expire drops what has died of old age and evict drops what is merely cold; they are two
        // halves of relieving memory, and the design runs them together at this point in the
        // round. This stage ran LAST, after the metrics reap, which put it after every stage that
        // rewrites blocks: it decided what to drop from a state compaction had just churned, and
        // the memory it frees arrived too late to spare those stages any work. It has no data
        // dependency on any of them -- it reads options and engine state only -- so the position
        // was incidental.
        //
        // Expire then evict is the whole of the round's memory relief; no other stage drops cached
        // blocks. This is the stage that can actually free a bucket -- and dump it first, so freeing
        // does not strand the log.
        // Keep taking batches until the pressure is back under the threshold, the count budget
        // is spent, or a batch stops helping.
        //
        // The stage used to take ONE batch and return, however far the pressure still was from the
        // threshold -- 16 victims freeing about 4,800 bytes against a 1,775,000-byte overage, so
        // roughly 370 rounds. The design being followed loops instead and stops on a per-call
        // count budget.
        //
        // FOUR terms decide whether the loop takes another batch, and at the shipped default
        // threshold of 0 only TWO of them can ever be false. Counting them as "three stopping
        // conditions, all three needed" -- which is what this comment used to say -- reads the
        // guard as stronger than it is, so the terms are named in `EvictionLoopTerms` and the
        // count is asserted rather than described.
        //
        // Both limits measure resident index bytes. Zero disables a limit; either configured
        // limit can open the stage, and the enable flag controls both eviction routes.
        boundary!(None, None, false);
        let configured_limit = crate::engine::reports::configured_eviction_memory_limit(
            options.eviction_memory_pressure_threshold, options.index_resident_limit_bytes,
        );
        let index_bound_is_the_gate = options.index_resident_limit_bytes > 0
            && (options.eviction_memory_pressure_threshold == 0
                || options.index_resident_limit_bytes < options.eviction_memory_pressure_threshold);
        let (eviction, cache_budget_signal) = self.evict_with_cache_budget(shard_id, &options);
        if eviction.is_some() {
            executed_stages.push("evict".to_string());
            self.inner
                .stats
                .lock()
                .expect("data node stats lock poisoned")
                .storage_manager_evict_runs += 1;
        } else {
            skipped_stages.push("evict_disabled".to_string());
        }
        spans.close("evict", &executed_stages);
        let cache_budget_over = cache_budget_signal
            .as_ref()
            .is_some_and(|signal| signal.over_threshold);
        let mut evict_signals = configured_limit.zip(eviction.as_ref()).map(|(limit, report)| vec![
                storage_manager_pressure_signal(
                    "eviction_memory_pressure_bytes",
                    report.pressure_before, limit,
                ),
                storage_manager_pressure_signal(
                    "bucket_index_resident_bytes",
                    report.bucket_index_bytes_before, limit,
                ),
                storage_manager_pressure_signal(
                    "index_resident_limit_bytes",
                    report.bucket_index_bytes_before, limit,
                ),
            ]).unwrap_or_default();
        evict_signals.extend(cache_budget_signal);
        let mut evict_reasons = vec![if index_bound_is_the_gate {
            "index_resident_bound_set".to_string()
        } else {
            "operator_enabled_eviction".to_string()
        }];
        if cache_budget_over {
            evict_reasons.push("cache_budget_exceeded".to_string());
        }
        pressure_decisions.push(storage_manager_pressure_decision(
            "evict",
            eviction.is_some(),
            eviction.as_ref().is_some_and(|report| report.pressure_gate_open) || cache_budget_over,
            eviction.is_some(),
            evict_signals,
            evict_reasons,
            if eviction.is_none() {
                Some("evict_disabled".to_string())
            } else {
                eviction.as_ref().filter(|report| !report.skipped_reason.is_empty())
                    .map(|report| report.skipped_reason.clone())
            },
        ));




        // SLABS ARE EMPTIED HERE, IN SLAB COLLECTION, AS THE TICK EMPTIES THEM: one slab per round,
        // the shard's sealed slab with the lowest kept live fraction, and only when the shard's sealed
        // slabs together are below the space-utility threshold (`pick_reclaim_victim`, the one
        // picker). Its live blocks move to the slab the writer is filling, through the sliced
        // draining pass, before the relocation dump and collection run. Off for a node known to
        // follow the shard, and whenever relocation or collection is switched off.
        boundary!(eviction, None, false);
        let relocate_leadership = self.shard_leadership(shard_id);
        let relocate_leading = !relocate_leadership.is_known_not_leading();
        let relocate_enabled = options.enable_block_gc && options.enable_block_compaction;
        let relocate_pick = (relocate_enabled && relocate_leading).then(|| {
            self.inner.engine.block_store().pick_reclaim_victim(
                shard_id,
                options.compaction_space_utility_threshold_basis_points,
            )
        });
        let relocate_due = relocate_pick.as_ref().is_some_and(|pick| pick.gate.due);
        let relocate_victim = relocate_pick.as_ref().and_then(|pick| pick.victim);
        if let Some(victim) = relocate_victim {
            let relocate_started = std::time::Instant::now();
            let drain = std::collections::BTreeSet::from([victim]);
            if detailed_report {
                let response = run_compaction_inner_draining(
                    &self.inner,
                    CompactionRequest { shard_id },
                    Some(drain),
                );
                if !response.status.ok {
                    status = response.status.clone();
                }
                compaction_report = Some(response);
            } else {
                let relocate_status =
                    task_execution::run_compaction_background_draining(&self.inner, shard_id, drain);
                if !relocate_status.ok {
                    status = relocate_status;
                }
            }
            super::task_execution::record_gc_phase(&self.inner, "relocate", relocate_started);
            self.inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned")
                .storage_manager_compact_runs += 1;
            executed_stages.push("reclaim_page_relocate".to_string());
        }
        let relocate_skip = if relocate_victim.is_some() {
            None
        } else if !relocate_enabled {
            Some("reclaim_page_relocate_disabled".to_string())
        } else if !relocate_leading {
            Some(format!("reclaim_page_relocate_not_leading (role={})", relocate_leadership.as_str()))
        } else if !relocate_due {
            Some("reclaim_page_relocate_no_pressure".to_string())
        } else {
            Some("reclaim_page_relocate_nothing_to_relocate".to_string())
        };
        if let Some(skip) = &relocate_skip {
            // The bare stage label, without the role detail the decision carries.
            skipped_stages.push(skip.split(' ').next().unwrap_or(skip).to_string());
        }
        pressure_decisions.push(storage_manager_pressure_decision(
            "reclaim_page_relocate",
            relocate_enabled && relocate_leading,
            relocate_due,
            relocate_victim.is_some(),
            vec![
                storage_manager_pressure_signal("victim_picked", u64::from(relocate_victim.is_some()), 1),
                storage_manager_pressure_signal(
                    "leadership_permits_compaction",
                    u64::from(relocate_leading),
                    1,
                ),
                storage_manager_pressure_signal(
                    "stale_page_segment_count",
                    pressure.stale_block_slab_count as u64,
                    options.stale_block_slab_pressure.max(1) as u64,
                ),
                storage_manager_pressure_signal(
                    "reclaim_candidate_count",
                    pressure.reclaim_candidate_count as u64,
                    options.stale_block_slab_pressure.max(1) as u64,
                ),
                storage_manager_pressure_signal(
                    "reclaimable_physical_bytes",
                    pressure.reclaimable_physical_bytes,
                    options.reclaimable_physical_bytes_pressure.max(1),
                ),
            ],
            storage_manager_trigger_reasons(&[(relocate_due, "space_utility_below_threshold")]),
            relocate_skip,
        ));

        // THE STALE SLAB FIRST, THEN THE PLAN. The plan gives the relocation-refresh reason only when
        // a slab no live block names exists (`relocation_dump_selection` reads the stale set), so
        // the counter is an exact gate and a round with no stale slab builds no plan to learn that.
        boundary!(eviction, None, false);
        let relocation_plan = (options.enable_block_gc
            && scan_page_slabs
            && pressure.stale_block_slab_count > 0)
            .then(|| lifecycle_plan.get(&self.inner.engine))
            .filter(|plan| plan.reasons.iter().any(|reason| reason == "slot_dump_refresh_after_relocation"));
        if let Some(relocation_plan) = relocation_plan {
            // Publish relocated addresses before deciding which old segments can be retired.
            let relocation_dump_started = std::time::Instant::now();
            let report = self.inner.engine.apply_planned_page_relocation_lifecycle(
                StorageLifecycleRequest {
                    shard_id,
                    selected_dump_buckets: relocation_plan.selected_dump_buckets.clone(),
                    // BOUNDED BY THE PLAN: the selection is the dirty buckets plus a capped slice of
                    // the buckets the relocation still needs refreshed (`relocation_dump_selection`),
                    // and the next round takes the rest. The history below is why it was not.
                    //
                    // DELIBERATELY UNBOUNDED, and it is NOT the struct default showing through.
                    //
                    // This dump is 92.7% of a `reclaim_page` round -- 39,202 ms of 42,312 ms at
                    // 100,000 keys with a 4 MiB seal target -- so capping it to the 200 buckets
                    // `reclaim_wal`'s dump uses is the obvious move, and it works: the stage drops
                    // to 3,259 ms and the round from 42,551 ms to 8,289 ms, a 92% cut.
                    //
                    // IT IS LEFT UNCAPPED BECAUSE THE CHANGE CANNOT BE VALIDATED, which is a
                    // weaker claim than "it loses blocks" and is the one the evidence supports.
                    //
                    // The concern is real but reasoned, not measured: this pass publishes
                    // relocated addresses BEFORE the segments holding them retire, and
                    // retirement does not wait for a later round, so a round that publishes only
                    // a slice could strand the rest. The cap's usual safety argument -- a bucket
                    // keeps the sequences of its own oldest undumped write, so the next round
                    // takes the remainder -- is what makes it safe in `reclaim_wal` and does not
                    // transfer here for that reason.
                    //
                    // The guards that would settle it are RED ON main, so they discriminate
                    // nothing: `a_direct_round_relocates_every_live_block_not_only_the_blocks_on_holed_slabs`,
                    // `operator_cycles_relocate_only_live_blocks_on_drain_slabs`,
                    // `bucket_dump_manifest_validation_rejects_checksum_and_missing_slabs`,
                    // `unchanged_range_and_rejected_reload_do_not_wait_for_owner_or_revoke_authority`
                    // and `set_shared_frames_survive_removal_and_same_ordinal_relocation` all
                    // fail on a detached clean origin/main with none of this present. They were
                    // first assumed to be evidence against the cap; running the same five with
                    // the cap reverted, and then on clean main, showed they fail either way.
                    //
                    // So: fix those guards, then re-run the cap. Bounding this probably also
                    // wants retirement gated on the relocation being COMPLETE rather than on a
                    // bucket budget. Until the guards work, the stall is the safe trade.
                    prune_bucket_dump_manifests: true,
                    roll_forward_bucket_dump_installs: true,
                    follower_replay_cursors: options.follower_replay_cursors.clone(),
                    block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
                    block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
                    block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
                    block_gc_raft_install_floor_slab_id: options.block_gc_raft_install_floor_slab_id,
                    ..StorageLifecycleRequest::default()
                }, detailed_report, relocation_plan,
            );
            let response = self.finish_storage_lifecycle_response(report, true);
            if !response.status.ok {
                status = response.status.clone();
            }
            lifecycle_report = Some(response.report);
            self.inner.quiet_wal_reclaim.lock().expect("quiet wal reclaim lock poisoned")
                .remove(&shard_id);
            super::task_execution::record_gc_phase(
                &self.inner, "relocation_dump", relocation_dump_started,
            );
        }
        boundary!(eviction, None, false);
        // THE PURGE RUNS BEFORE COLLECTION: slabs set aside long enough ago are destroyed first,
        // then this round sets new ones aside.
        // THE PURGE BELONGS TO THIS STAGE, and to no other: it destroys slabs this stage set aside.
        //
        // A QUARANTINED SLAB IS WORK ONLY WHEN IT CAN BE ACTED ON. The plan lists every slab in
        // quarantine, but the purge destroys none before the grace has passed and restores one only
        // when the live set names it; a store that has already checked the quarantine against the
        // live set, with nothing old enough, is asked nothing the purge would answer differently, so
        // the call (and the walk behind it) is skipped. Under steady overwrite load a quarantine is
        // never empty, so reading "any slab" as work would walk the shard every round. A retention
        // owner can name a quarantined slab with no new arrival, so with one configured the purge
        // always runs, and when a slab CAN mature the restore check still reads the walked live set.
        if options.enable_block_gc {
            let quarantine_waits = options.block_gc_shared_store_cursors.is_empty()
                && !self.inner.engine.has_registered_replay_readers(shard_id)
                && options.raft_snapshot_refs.is_empty()
                && options.block_gc_checkpoint_floor_slab_id.is_none()
                && options.block_gc_raft_install_floor_slab_id.is_none();
            // Planted: the purge is not narrowed to this shard's quarantine
            // (`a_purge_destroys_only_its_own_shards_quarantined_slabs` must fail).
            #[cfg(test)]
            let store_wide = std::env::var_os("TS_PLANT_PURGE_IS_STORE_WIDE").is_some();
            #[cfg(not(test))]
            let store_wide = false;
            // THIS SHARD'S OWN SLICE DECIDES. Its purge names only its own slice, so it never checks
            // the whole quarantine and the store-wide answer stays "unchecked" once any slab of any
            // shard is set aside; asked alone, it had every shard purge on every round.
            let quarantine_waits = quarantine_waits
                && if store_wide {
                    self.inner.engine.quarantine_waits_for_age(
                        crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
                    )
                } else {
                    self.inner.engine.owned_quarantine_waits_for_age(
                        shard_id,
                        crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
                    )
                };
            let retention_free = options.block_gc_shared_store_cursors.is_empty()
                && !self.inner.engine.has_registered_replay_readers(shard_id)
                && options.raft_snapshot_refs.is_empty()
                && options.block_gc_checkpoint_floor_slab_id.is_none()
                && options.block_gc_raft_install_floor_slab_id.is_none();
            let owned_quarantine = self.inner.engine.block_store().quarantined_slab_ids_for_owner(shard_id);
            if !quarantine_waits && !store_wide && owned_quarantine.is_empty() && retention_free {
                // Nothing of this shard's is set aside: record it, so the next idle call answers
                // from memory until a slab of its slice arrives.
                self.inner.engine.block_store().note_owned_quarantine_checked(shard_id, &[]);
            }
            if !quarantine_waits && (store_wide || !owned_quarantine.is_empty()) {
                let listed_before = owned_quarantine.clone();
                let owned_quarantine = (!store_wide).then_some(owned_quarantine);
                let purge_started = std::time::Instant::now();
                let purge = self
                    .inner
                    .engine
                    .purge_with_index_commit(&StorageLifecycleRequest {
                        shard_id,
                        purge_delayed_destroy: true,
                        // THIS SHARD'S QUARANTINE ONLY: the slabs it owns and the unowned ones. A
                        // slab another shard owns, or one whose owner has not loaded yet, is that
                        // shard's to purge.
                        purge_delayed_destroy_slab_ids: owned_quarantine.clone(),
                        follower_replay_cursors: options.follower_replay_cursors.clone(),
                        block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
                        block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
                        block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
                        block_gc_raft_install_floor_slab_id: options
                            .block_gc_raft_install_floor_slab_id,
                        block_gc_delayed_destroy_grace_ms:
                            crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
                        ..StorageLifecycleRequest::default()
                    }, roots.has_served_recipient().then_some(&mut page_commit));
                super::task_execution::record_gc_phase(&self.inner, "purge", purge_started);
                let purge = match purge {
                    Ok(purge) => {
                        // A complete purge of this shard's slice checked every slab it listed.
                        // One that stopped on its budget, or left a slab it could not restore,
                        // did not, and neither did one a retention owner widened.
                        if !store_wide
                            && retention_free
                            && !purge.budget_exhausted
                            && purge.restore_blocked_block_slab_ids.is_empty()
                        {
                            self.inner
                                .engine
                                .block_store()
                                .note_owned_quarantine_checked(shard_id, &listed_before);
                        }
                        purge
                    }
                    Err(error) => {
                        tracing::warn!(shard_id, ?error, "purge deferred");
                        if roots.has_served_recipient() {
                            status = error;
                            boundary!(eviction, None, true);
                        }
                        Default::default()
                    }
                };
                block_purge_report = Some(purge);
            }
        }
        boundary!(eviction, None, false);
        let page_log_reclaim = if options.enable_block_gc {
            // TIMED AS ITS OWN ROW. A round that only reclaims the log runs no collection and
            // writes no other `reclaim_page.<phase>` row, so its whole duration used to appear as
            // `reclaim_page` with nothing beneath it, read as page work it never was.
            let log_started = std::time::Instant::now();
            let reclaimed = match self.reclaim_page_log(
                shard_id, &options, &pressure, &roots, page_commit, page_allowance,
            ) {
                Ok(report) => report,
                Err(error) => {
                    status = error;
                    None
                }
            };
            if reclaimed.is_some() {
                super::task_execution::record_gc_phase(&self.inner, "wal_reclaim", log_started);
            }
            reclaimed
        } else {
            None
        };
        boundary!(eviction, page_log_reclaim, !status.ok && roots.has_served_recipient());
        let retired = page_log_reclaim.as_ref().map_or(0, |cut| cut.wal_segments_dropped);
        let scan_left = page_allowance.saturating_sub(retired);
        if options.enable_block_gc && scan_page_slabs && stale_block_pressure && scan_left != 0 {
            // THE HIGHEST STALE SLAB, plus one. The predicate downstream is
            // `block_slab_id < retain_from_block_slab_id` (`block_store_gc.rs`), so a floor of
            // `min + 1` would admit exactly one slab however many are collectable, and no per-round
            // bound on this stage could be told from its own absence. The storage-manager cycle takes
            // `max` over its candidates too.
            //
            // RAISING THE FLOOR ONLY WIDENS WHAT IS OFFERED, never what is destroyed:
            // `gc_slabs_before_with_live_refs_selected` re-checks `!is_current`, `!is_live` and the
            // published live-bytes tally immediately before each irreversible step, so a live or
            // current slab below the floor is refused. No dump manifest pins a slab any more: a load
            // installs none, so nothing recovers from the slabs one names.
            let retain_block_slabs_from_id = round_slabs
                .stale_block_slab_ids
                .iter()
                .max()
                .map(|slab_id| slab_id.saturating_add(1));
            let response = run_gc_inner(
                &self.inner,
                GcRequest {
                    shard_id,
                    // Log retirement was handled above with the caller's retention inputs.
                    retain_wal_from_sequence: None,
                    retain_index_log_from_sequence: None,
                    retain_block_slabs_from_id,
                    // Quarantine rather than unlink, as the cycle has always done. This stage
                    // deleted a slab outright, so if the retain floor above was ever computed too
                    // generously there was nothing left to recover from. This stage also purges
                    // what it sets aside, after the grace period.
                    block_gc_delayed_destroy: true,
                    // This stage ran every round block pressure held, and each run emptied the
                    // shard's cache outright -- memory, pmem and disk tiers alike -- however few
                    // slabs it went on to reclaim. Invalidate what was reclaimed instead.
                    block_gc_invalidate_removed_slabs_only: true,
                    block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
                    block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
                    block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
                    block_gc_raft_install_floor_slab_id: options.block_gc_raft_install_floor_slab_id,
                    // THE THREE BOUNDS THIS STAGE RAN WITHOUT. They existed on the cycle request
                    // and reached `BlockStoreGcPolicy` from there; this request had no field for
                    // them, so the stage called the policy-free reclaim entries and destroyed
                    // every eligible slab on every round, at every setting an operator could
                    // choose. `the_block_gc_budget_reaches_the_periodic_loop` measures a round
                    // bounded at one slab taking one of several collectable ones.
                    block_gc_max_destroy_slabs_per_round: options
                        .block_gc_max_destroy_slabs_per_round,
                    block_gc_max_destroy_physical_bytes_per_round: options
                        .block_gc_max_destroy_physical_bytes_per_round,
                    block_gc_min_slab_garbage_basis_points: options
                        .block_gc_min_slab_garbage_basis_points,
                    block_gc_max_scan_slabs_per_round: match options.block_gc_scan_window {
                        Some(window) if window.max_slabs != 0 => window.max_slabs.min(scan_left),
                        _ if page_allowance != usize::MAX => scan_left,
                        _ => 0,
                    },
                    block_gc_scan_after_slab_id: options
                        .block_gc_scan_window
                        .and_then(|window| window.after_block_slab_id),
                    include_lifecycle_plan: false,
                },
            );
            if !response.status.ok {
                status = response.status.clone();
            }
            gc_report = Some(response);
            self.inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned")
                .storage_manager_reclaim_block_runs += 1;
            executed_stages.push("reclaim_page".to_string());
        } else if !options.enable_block_gc {
            skipped_stages.push("reclaim_page_disabled".to_string());
        } else {
            skipped_stages.push("reclaim_page_no_pressure".to_string());
        }
        let purged_or_restored = block_purge_report.as_ref().is_some_and(|purge| purge.processed_block_slabs > 0);
        let retired_wal = page_log_reclaim.as_ref().is_some_and(|reclaim| {
            reclaim.wal_records_removed > 0 || reclaim.wal_segments_dropped > 0
        });
        // Keep check and deferral evidence in the phase reports. An empty
        // cleanup check is not a completed collection round.
        if (purged_or_restored || retired_wal)
            && !executed_stages.iter().any(|stage| stage == "reclaim_page")
        {
            executed_stages.push("reclaim_page".to_string());
            skipped_stages.retain(|stage| stage != "reclaim_page_no_pressure");
            self.inner.stats.lock().expect("runtime stats lock poisoned")
                .storage_manager_reclaim_block_runs += 1;
        }
        let block_gc_work = (scan_page_slabs && stale_block_pressure) || block_purge_report.is_some()
            || page_log_reclaim.is_some();
        spans.close("reclaim_page", &executed_stages);
        pressure_decisions.push(storage_manager_pressure_decision(
            "reclaim_page",
            options.enable_block_gc,
            block_gc_work,
            options.enable_block_gc && block_gc_work,
            vec![
                storage_manager_pressure_signal(
                    "published_log_check", u64::from(page_log_reclaim.is_some()), 1,
                ),
                storage_manager_pressure_signal(
                    "quarantine_check_due",
                    u64::from(block_purge_report.is_some()),
                    1,
                ),
                storage_manager_pressure_signal(
                    "stale_page_segment_count",
                    pressure.stale_block_slab_count as u64,
                    options.stale_block_slab_pressure.max(1) as u64,
                ),
                storage_manager_pressure_signal(
                    "reclaim_candidate_count",
                    pressure.reclaim_candidate_count as u64,
                    options.stale_block_slab_pressure.max(1) as u64,
                ),
                storage_manager_pressure_signal(
                    "reclaimable_physical_bytes",
                    pressure.reclaimable_physical_bytes,
                    options.reclaimable_physical_bytes_pressure.max(1),
                ),
            ],
            storage_manager_trigger_reasons(&[
                (page_log_reclaim.is_some(), "published_log_check"),
                (block_purge_report.is_some(), "quarantine_check_due"),
                (
                    pressure.stale_block_slab_count >= options.stale_block_slab_pressure.max(1),
                    "stale_page_segment_pressure",
                ),
                (
                    pressure.reclaim_candidate_count >= options.stale_block_slab_pressure.max(1),
                    "reclaim_candidate_pressure",
                ),
                (
                    pressure.reclaimable_physical_bytes
                        >= options.reclaimable_physical_bytes_pressure.max(1),
                    "reclaimable_physical_bytes_pressure",
                ),
            ]),
            storage_manager_skip_reason(
                options.enable_block_gc,
                block_gc_work,
                "reclaim_page",
            ),
        ));

        // THE STAGE'S OWN GATE, AND ITS ONLY INPUT: the index log's length against the 1 MiB floor
        // its collection needs before anything can be collected. The written length, maintained on
        // append (no walk, no `stat`), and the writers' queue is left alone -- see below. A floor
        // of 0 collects every round.
        //
        // It used to read the round's lifecycle plan for manifest-prune and install roll-forward
        // reasons. Both moved to the reclaim_wal stage, which runs them right after its dump, so
        // that input decided nothing this stage does any more.
        boundary!(eviction, page_log_reclaim, false);
        let index_admitted = options.enable_index_gc && options.index_gc_max_entries_per_round != 0;
        let index_log_floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
        let index_log_bytes = if index_admitted {
            self.inner.engine.index_log_store().log_len_bytes_unflushed(shard_id)
        } else {
            0
        };
        let index_gc_pressure = index_admitted
            && (index_log_floor == 0 || index_log_bytes >= index_log_floor);
        // The first round obtains authority through the normal lifecycle and
        // GC gates. An admitted continuation can finish that immutable cut
        // before another lifecycle dump.
        let resumed_index_prefix = if index_admitted {
            match self.inner.engine.resume_periodic_index_prefix(
                shard_id,
                options.index_gc_max_entries_per_round,
                &options.follower_replay_cursors,
                &options.raft_snapshot_refs,
            ) {
                Ok(None) => false,
                Ok(Some(step)) => {
                    if let crate::index_log::CatalogPrefixStep::Removed(report) = step {
                        tracing::debug!(
                            shard_id,
                            index_log_records_removed = report.records_removed,
                            index_log_bytes_removed = report.dropped_segment_bytes,
                            "storage manager resumed a covered index prefix"
                        );
                    }
                    true
                }
                Err(error) => {
                    tracing::warn!(shard_id, %error, "periodic Index prefix failed");
                    if status.ok {
                        status = Status::error("index_gc_failed", error.to_string());
                    }
                    // Unlink may have happened before a failed barrier.
                    true
                }
            }
        } else {
            false
        };
        // THE CHEAP QUESTIONS FIRST, answered from what this round already holds.
        //
        // This stage dumps the dirty set, prunes manifests, rolls installs forward, purges delayed
        // destroys, and then asks whether the index log is large enough to collect -- and it asked
        // that LAST, after two plans that each walk every live block. On a shard where none of those
        // has any work, every round paid O(keys) to establish that nothing needed doing.
        //
        // The shard has no work for this stage exactly when: nothing is dirty and nothing is
        // undumped (so the dump takes nothing), no manifest-prune or install-roll-forward reason
        // stands (so the prune does nothing), no slab is waiting to be destroyed, and the index log
        // is shorter than the byte floor the collector declines below (so the collector declines).
        // The floor is read from the same default the collector itself uses, so the two cannot drift.
        //
        // Counted as a run of the stage, like the WAL stage's answer from memory: the stage list is
        // how an operator reads whether maintenance is alive.
        //
        // The plan this reads was taken at the top of the round. An earlier stage that retires a slab
        // in this same round is therefore seen one round later, which is a delay of one period and
        // not a missed purge: the next round's plan lists it.
        //
        // NO DUMP TO MAKE whenever the index log is below its floor: this stage dumps only for its
        // own log (see the dump request below), so a dirty shard or an open write-ahead-log gate is
        // the reclaim_wal stage's work, not this one's. A log below the floor rules out the forced
        // dump, which needs at least the floor.
        //
        // Both floor reads below take the WRITTEN length and leave the writers' queue alone. A
        // flushed read would encode and write every queued record under the stream lock just to
        // decide whether this stage has work, so an idle round did the writers' batch I/O. Queued
        // records are bounded by the queue's capacity and counted once the queue is written (when it
        // fills, at the next durable append, or when the collector or a dump reads the log), so the
        // forced dump is late by at most one queue. The collector and the dump keep the flushed read.
        let index_gc_idle_apart_from_quarantine =
            !resumed_index_prefix && options.enable_index_gc && !index_gc_pressure;
        // The quarantine is the block stage's: this stage no longer purges, so a waiting slab is not its work.
        let index_gc_has_no_work = index_gc_idle_apart_from_quarantine;
        boundary!(eviction, page_log_reclaim, false);
        if resumed_index_prefix || index_gc_has_no_work {
            // The prefix continuation and idle fast path both bypass the lifecycle plan.
            #[cfg(test)]
            if !detailed_report {
                INDEX_STAGE_PLANLESS_ROUNDS.with(|cell| cell.set(cell.get() + 1));
            }
            self.inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned")
                .storage_manager_index_gc_runs += 1;
            executed_stages.push("reclaim_index".to_string());
        } else if options.enable_index_gc {
            // THIS STAGE NEVER DUMPS.
            //
            // Every dump goes through the reclaim_wal stage, which caps it per round: the WAL's
            // byte gate, a dirty bucket with no log claim, and the index log over
            // max(1 MiB, last image) all open that stage's dump. This stage collects the index
            // log, prunes manifests and rolls installs forward. It used to force an uncapped dump
            // of the whole dirty set when its own log outgrew that floor, and before that it also
            // dumped on the WAL's gate, which in a long run (e18a) made it win every round:
            // reclaim_wal ran 0 rounds while this one ran 79, some for minutes.
            //
            // The record arm at `u64::MAX` and the byte arm at 0 both say wait (see
            // `dump_gate_delays`), so the plan selects no bucket and no dump is written. The
            // commit-before-truncate check then reads an empty selection and the collector's
            // safety rests on the durable frontier (`wal_plan`), as it does on every round that
            // the reclaim_wal stage has already dumped.
            let index_gc_request = StorageLifecycleRequest {
                item_amplification_full_dump_ppm: 0,
                shard_id,
                selected_dump_buckets: Vec::new(),
                max_dump_buckets_per_round: 0,
                max_dump_objects_per_round: 0,
                min_undumped_wal_records: u64::MAX,
                min_undumped_wal_bytes: 0,
                purge_delayed_destroy: false,
                purge_delayed_destroy_slab_ids: None,
                prune_bucket_dump_manifests: true,
                roll_forward_bucket_dump_installs: true,
                // THE SITE THAT MATTERS MOST OF THE FOUR, because this is the one that PRUNES.
                // Two of the others only ever cost a clamp on the reclaim floor: the pressure
                // snapshot builds a PLAN and applies nothing, and the `reclaim_wal` stage applies
                // with `prune_bucket_dump_manifests: false`. Here it costs a dump: with no cursor
                // to anchor, `bucket_dump_manifest_prune_plan_at` retains only what local coverage
                // needs and the older manifests go. A reader that was relying on one to restore
                // from -- `POST /server/storage/dumps/install` is how a node is rebuilt from a
                // dump -- loses the thing it would have restored from, and unlike a reclaimed log
                // record nothing regenerates it.
                follower_replay_cursors: options.follower_replay_cursors.clone(),
                block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
                block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
                block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
                block_gc_raft_install_floor_slab_id: options.block_gc_raft_install_floor_slab_id,
                // A DAY, NOT THE STORE'S ONE-HOUR FLOOR. This was 0, which the purge raises to
                // `DELAYED_DESTROY_MIN_AGE_MS` (one hour), so a quarantined slab was destroyed an
                // hour after it was set aside. The cycle request already defaulted to this
                // constant; only the periodic loop, the path a server actually runs, did not.
                block_gc_delayed_destroy_grace_ms:
                    crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
                warm_cache: false,
            };
            let lifecycle_started = std::time::Instant::now();
            // A LOOP ROUND BUILDS NO LIFECYCLE PLAN HERE, AND DOES NO MANIFEST WORK.
            //
            // With no dump to make, the lifecycle apply here only rolled interrupted installs
            // forward and pruned manifests, inside a whole-shard plan and report that nothing on a
            // loop round reads. Both now run in the reclaim_wal stage right after its dump (the
            // only event that makes a manifest prunable), taking the compaction pass lock with
            // `try_lock` and skipping a busy round. So a loop round's index stage goes straight to
            // the collection. A detailed round (`run_storage_manager_once`, the cycle endpoint)
            // still applies the lifecycle, because its caller asked for the report.
            if !detailed_report {
                // The same `reclaim_index.<phase>` rows the detailed path writes. A loop round's
                // `lifecycle_apply` does nothing now and stays only so the row set is the same.
                record_index_stage_phase(&self.inner, "lifecycle_apply", lifecycle_started.elapsed());
                // The collector reads the round's report for the commit-before-truncate check: the
                // reclaim_wal stage's dump, if it wrote one this round, is what committed buckets.
                let (index_gc, index_gc_timing) = self.inner.engine.apply_periodic_index_gc_timed(
                    index_gc_request,
                    lifecycle_report.as_ref(),
                    options.index_gc_max_entries_per_round,
                );
                record_index_stage_phase(&self.inner, "gc_plan", index_gc_timing.lifecycle_plan);
                record_index_stage_phase(&self.inner, "wal_plan", index_gc_timing.wal_plan);
                record_index_stage_phase(&self.inner, "collect", index_gc_timing.collect);
                #[cfg(test)]
                LAST_INDEX_COLLECTION_RESULT.with(|result| *result.borrow_mut() = Some(index_gc.clone()));
                if status.ok {
                    status = index_collection_status(&index_gc.skipped_reason);
                }
                if index_gc.applied {
                    tracing::debug!(
                        shard_id,
                        index_log_records_removed = index_gc.records_removed,
                        "storage manager reclaimed index-log records"
                    );
                }
                #[cfg(test)]
                INDEX_STAGE_PLANLESS_ROUNDS.with(|cell| cell.set(cell.get() + 1));
            } else {
            let response = self.apply_storage_lifecycle_with_report_details(
                index_gc_request.clone(), detailed_report,
            );
            record_index_stage_phase(&self.inner, "lifecycle_apply", lifecycle_started.elapsed());
            debug_assert!(
                response.report.dump_manifest.is_none(),
                "the reclaim_index stage asked for no dump and wrote one"
            );
            // Pruning manifests and rolling forward installs make the index log RECLAIMABLE.
            // Neither frees a byte of it: `storage_index_gc_report` is what truncates, and until
            // now nothing on this loop reached it -- so a server started as shipped grew its index
            // log for ever, exactly as it grew its write-ahead log before #1470.
            //
            // The same request this stage just applied, so the plan the safety check reads is the
            // one this stage's dump produced; and this stage's OWN report, so a dump that
            // committed dirty buckets is visible to
            // `index_gc_commit_dirty_buckets_before_truncation`.
            let (index_gc, index_gc_timing) = self
                .inner
                .engine
                .apply_periodic_index_gc_timed(
                    index_gc_request,
                    Some(&response.report),
                    options.index_gc_max_entries_per_round,
                );
            // WHERE A LONG ROUND WENT. The stage's one row cannot say whether its time was the
            // lifecycle apply above (plan, manifest prune, install roll-forward, and a dump only when
            // the index log forced one), the two plans the collector builds before it decides, or
            // the bounded collection itself. These rows can, as `reclaim_index.<phase>`.
            record_index_stage_phase(&self.inner, "gc_plan", index_gc_timing.lifecycle_plan);
            record_index_stage_phase(&self.inner, "wal_plan", index_gc_timing.wal_plan);
            record_index_stage_phase(&self.inner, "collect", index_gc_timing.collect);
            #[cfg(test)]
            LAST_INDEX_COLLECTION_RESULT.with(|result| *result.borrow_mut() = Some(index_gc.clone()));
            if status.ok {
                status = index_collection_status(&index_gc.skipped_reason);
            }
            if index_gc.applied {
                tracing::debug!(
                    shard_id,
                    index_log_records_removed = index_gc.records_removed,
                    "storage manager reclaimed index-log records"
                );
            }
            // A round's report names the manifest the round wrote, whichever stage wrote it: this
            // stage no longer dumps below its gate, so its own report would otherwise erase the
            // manifest the WAL stage just produced.
            let mut stage_report = response.report;
            if stage_report.dump_manifest.is_none() {
                if let Some(earlier) = lifecycle_report
                    .as_mut()
                    .and_then(|earlier| earlier.dump_manifest.take())
                {
                    stage_report.dump_manifest = Some(earlier);
                }
            }
            lifecycle_report = Some(stage_report);
            }
            self.inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned")
                .storage_manager_index_gc_runs += 1;
            executed_stages.push("reclaim_index".to_string());
        } else {
            skipped_stages.push("reclaim_index_disabled".to_string());
        }
        spans.close("reclaim_index", &executed_stages);
        pressure_decisions.push(storage_manager_pressure_decision(
            "reclaim_index",
            options.enable_index_gc,
            index_gc_pressure,
            options.enable_index_gc,
            vec![storage_manager_pressure_signal("index_log_bytes", index_log_bytes, index_log_floor)],
            if index_gc_pressure {
                vec!["index_log_over_floor".to_string()]
            } else {
                vec!["continuous_index_gc_safety_check".to_string()]
            },
            (!options.enable_index_gc).then(|| "reclaim_index_disabled".to_string()),
        ));

        // COMPACTION IS THE PER-OBJECT MERGE SCAN, as on the tick: gated only on its switch and on the
        // node not following, it looks at the next objects of the index for container objects whose
        // blocks the size-tiered hint would merge. A whole round resumes where the shard's last round
        // left off, as the tick does, instead of starting over at the first bucket. No block is read
        // here. Emptying slabs is slab collection's, above.
        boundary!(eviction, page_log_reclaim, false);
        let compaction_leadership = self.shard_leadership(shard_id);
        let compaction_leading = !compaction_leadership.is_known_not_leading();
        let found = if options.enable_block_compaction && compaction_leading {
            let mut cursor = self
                .inner
                .merge_scan_cursors
                .lock()
                .expect("merge scan cursor lock poisoned")
                .get(&shard_id)
                .cloned()
                .unwrap_or_default();
            let scan = self.inner.engine.merge_scan_step(
                shard_id,
                &mut cursor,
                crate::engine::MERGE_SCAN_OBJECTS_PER_STEP,
            );
            self.inner
                .merge_scan_cursors
                .lock()
                .expect("merge scan cursor lock poisoned")
                .insert(shard_id, cursor);
            scan.candidates
        } else {
            Vec::new()
        };
        let merge_candidates = found.len();
        let (merged, merge_status) = self.merge_candidates(shard_id, &found);
        if !merge_status.ok {
            status = merge_status;
        }
        if merged > 0 {
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            stats.storage_manager_compact_runs += 1;
            stats.compaction_runs += merged as u64;
        }
        let compaction_skip = if !options.enable_block_compaction {
            "compact_pages_disabled"
        } else if !compaction_leading {
            "compact_pages_not_leading"
        } else if merged > 0 {
            "compact_pages"
        } else if merge_candidates > 0 {
            "compact_pages_merge_pending"
        } else {
            "compact_pages_idle"
        };
        if merged > 0 {
            executed_stages.push(compaction_skip.to_string());
        } else {
            skipped_stages.push(compaction_skip.to_string());
        }
        spans.close("compact_pages", &executed_stages);
        pressure_decisions.push(storage_manager_pressure_decision(
            "compact_pages",
            options.enable_block_compaction && compaction_leading,
            merge_candidates > 0,
            merged > 0,
            vec![
                storage_manager_pressure_signal("merge_candidates", merge_candidates as u64, 1),
                storage_manager_pressure_signal("objects_merged", merged as u64, 1),
                storage_manager_pressure_signal(
                    "leadership_permits_compaction",
                    u64::from(compaction_leading),
                    1,
                ),
            ],
            storage_manager_trigger_reasons(&[(merge_candidates > 0, "merge_candidates")]),
            (merged == 0).then(|| {
                if compaction_skip == "compact_pages_not_leading" {
                    format!("compact_pages_not_leading (role={})", compaction_leadership.as_str())
                } else {
                    compaction_skip.to_string()
                }
            }),
        ));


        // Gather what the stage has always claimed to gather. Deliberately a snapshot and not
        // a reset: `durability_metrics` documents its counters as process-wide and monotonic,
        // and tests reset them to isolate a measurement window -- a background cycle clearing
        // them would pull the floor out from under anyone diffing two points in time.
        // The per-bucket gauges are a BOUNDED, resumable slice: the cursor says where the last round
        // stopped, so the cost of a round is the buckets it reads and not the size of the shard.
        boundary!(eviction, page_log_reclaim, false);
        let metrics_reap = options
            .enable_metrics_reap
            .then(|| self.metrics_reap_step(shard_id, &options));
        if metrics_reap.is_some() {
            executed_stages.push("reap_metrics".to_string());
        } else {
            skipped_stages.push("reap_metrics_disabled".to_string());
        }
        spans.close("reap_metrics", &executed_stages);
        pressure_decisions.push(storage_manager_pressure_decision(
            "reap_metrics",
            options.enable_metrics_reap,
            true,
            options.enable_metrics_reap,
            vec![
                storage_manager_pressure_signal(
                    "foreground_queue_depth",
                    pressure.foreground_queue_depth as u64,
                    1,
                ),
                storage_manager_pressure_signal(
                    "background_queue_depth",
                    pressure.background_queue_depth as u64,
                    1,
                ),
            ],
            vec!["continuous_metrics_reap".to_string()],
            (!options.enable_metrics_reap).then(|| "reap_metrics_disabled".to_string()),
        ));


        if round_pruned_manifests
            || lifecycle_report.as_ref()
                .and_then(|report| report.manifest_prune_report.as_ref())
                .is_some_and(|report| !report.removed_manifest_ids.is_empty())
        {
            self.inner.quiet_wal_reclaim.lock().expect("quiet wal reclaim lock poisoned")
                .remove(&shard_id);
        }
        // Later index work may replace its lifecycle report. Attach physical purge work last.
        let cleanup_progress = if block_purge_report.as_ref().is_some_and(|purge| purge.budget_exhausted) {
            StageProgress::More
        } else if purged_or_restored || retired_wal {
            StageProgress::Done
        } else {
            StageProgress::Idle
        };
        // Every stage has asked what it needed of the plan by now; the report carries what was built.
        let lifecycle_plan = lifecycle_plan.into_report();
        if let Some(purge) = block_purge_report {
            record_purge_work(&mut lifecycle_report, &lifecycle_plan, purge, detailed_report);
        }
        let completed_round = {
            // Recorded beside the round counter, so every caller gets it: the per-shard
            // scheduler, the all-shards scheduler, and the cycle endpoint.
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            // A round here is a run of the storage manager, and has to be counted as one.
            //
            // The queued path counts both (`worker.rs`, storage_manager_runs then
            // storage_manager_loops). This one counted only the round, and
            // `storage_manager_runs` is the field the scrape exports as
            // temporalstore_data_node_runtime_jobs_total{kind="storage_manager"} -- while
            // `storage_manager_loops` is exported nowhere. A server started as shipped drives
            // maintenance from THIS path and never the queued one, so the only exported sign
            // that maintenance runs at all sat at zero while it ran every thirty seconds, and
            // an operator reading it could not tell a working loop from a stopped one.
            stats.storage_manager_runs += 1;
            stats.storage_manager_loops += 1;
            stats.storage_manager_last_shard_id = Some(shard_id);
            // What this round declined to do and whether it failed, kept on the runtime: the
            // all-shards scheduler throws the report away, and before this the only trace of a
            // failed or skipped stage on a shipped server was a log line.
            stats.storage_manager_stage_skips += skipped_stages.len() as u64;
            for reason in &skipped_stages {
                *stats
                    .storage_manager_stage_skip_reasons
                    .entry(reason.clone())
                    .or_insert(0) += 1;
            }
            if !status.ok {
                stats.storage_manager_failed_rounds += 1;
            }
            if record_whole_round {
                let round_us = spans.started.elapsed().as_micros() as u64;
                stats.storage_manager_round_us_total =
                    stats.storage_manager_round_us_total.saturating_add(round_us);
                stats.storage_manager_round_us_max = stats.storage_manager_round_us_max.max(round_us);
                stats.storage_manager_round_runs += 1;
            }
            Self::record_pressure_phases(&mut stats, &pressure_phases);
            for row in spans.rows.iter().filter(|row| row.executed) {
                let stage = if record_whole_round {
                    row.stage.clone()
                } else {
                    format!("reclaim_page.round.{}", row.stage)
                };
                let timing = stats
                    .storage_manager_stage_timing
                    .entry(stage)
                    .or_default();
                timing.rounds_executed += 1;
                timing.total_us = timing.total_us.saturating_add(row.duration_us);
                timing.max_us = timing.max_us.max(row.duration_us);
                timing.alloc_calls = timing.alloc_calls.saturating_add(row.alloc_calls);
                timing.alloc_bytes = timing.alloc_bytes.saturating_add(row.alloc_bytes);
                timing.allocations_were_counted = row.allocations_were_counted;
            }
            stats.storage_manager_loops.saturating_sub(1)
        };
        spans.io.emit(completed_round, shard_id, &spans.rows);

        // Compact execution reports above carry the dump manifest needed by index-GC fences.
        // Never expose their uncollected diagnostic fields as a complete lifecycle report.
        if !detailed_report {
            lifecycle_report = None;
        }
        let duration_us = spans.started.elapsed().as_micros() as u64;
        (StorageManagerLoopReport {
            shard_id,
            pressure,
            executed_stages,
            skipped_stages,
            pressure_decisions,
            lifecycle_plan,
            lifecycle_report,
            expired_records_removed,
            metrics_reap,
            compaction_report,
            gc_report,
            eviction,
            status,
            stage_spans: spans.rows,
            duration_us,
            wal_reclaim_round,
            page_log_reclaim,
        }, cleanup_progress)
    }

    /// Run a maintenance cycle for EVERY loaded shard, forever, on an interval.
    ///
    /// The per-shard scheduler below needs to be told which shard it serves, so a server that
    /// does not know its shards up front could not start one -- which is why nothing started
    /// one. This asks the engine each tick instead, so a shard loaded later is picked up without
    /// restarting anything and a shard unloaded in between is simply not visited.
    ///
    /// A cycle that fails is not fatal to the loop. The failure is already recorded in the
    /// report the cycle returns and in the runtime's stats; stopping the loop over one bad round
    /// would turn a transient error into a store that never reclaims again, which is the state
    /// this exists to end.
    ///
    /// THE DATA SERVER NO LONGER STARTS THIS LOOP. It starts
    /// [`Self::start_storage_manager_tick_scheduler_for_all_shards`], which calls every stage on
    /// every tick. This one runs a whole round per interval and stays as the harness that tests and
    /// the scheduler probe use to run whole rounds on a timer.
    pub fn start_storage_manager_scheduler_for_all_shards(
        &self,
        interval: Duration,
        options: StorageManagerOptions,
    ) -> StorageLifecycleScheduler {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let scheduler_stop = Arc::clone(&stop);
        let sleep_interval = interval.max(Duration::from_millis(1));
        let handle = thread::spawn(move || {
            while wait_for_storage_tick(&scheduler_stop, sleep_interval) {
                for shard_id in runtime.inner.engine.loaded_shard_ids() {
                    if scheduler_stop.load(Ordering::Relaxed) {
                        break;
                    }
                    runtime.with_shard_runner_slot(shard_id, || {
                        let started = std::time::Instant::now();
                        runtime.run_storage_manager_once_with_report_details(shard_id, options.clone(), false);
                        runtime.note_round_overrun(started.elapsed(), sleep_interval);
                    });
                }
            }
        });
        StorageLifecycleScheduler {
            stop,
            handle: Some(handle),
        }
    }

    /// ONE MAINTENANCE ACTOR PER SHARD. Runs `round` while holding the shard's slot in the
    /// per-shard runner: the slot a worker holds while it runs a queued cycle, dump, compaction,
    /// GC, load, unload or execute of that shard. So a scheduled round never overlaps another
    /// round or a queued task of the same shard, and a task queued meanwhile waits for the round.
    /// Returns `None` and runs nothing when the slot is held; the next tick asks again. The slot
    /// is given back, and the workers woken, when `round` returns or unwinds.
    pub(crate) fn with_shard_runner_slot<T>(
        &self,
        shard_id: ShardId,
        round: impl FnOnce() -> T,
    ) -> Option<T> {
        let claimed = self
            .inner
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .try_claim_shard(shard_id);
        if !claimed {
            return None;
        }
        struct GiveBack<'a> {
            inner: &'a DataNodeRuntimeInner,
            shard_id: ShardId,
        }
        impl Drop for GiveBack<'_> {
            fn drop(&mut self) {
                self.inner
                    .queue
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .finish_shard(self.shard_id);
                self.inner.queue_signal.notify_all();
            }
        }
        let _give_back = GiveBack { inner: &self.inner, shard_id };
        Some(round())
    }

    /// The loop as short ticks, ONE LOOP PER LOADED SHARD. Every `tick` a shard's loop does its
    /// cheap work, then every heavy slot that has work, in stage order: a slot runs when its counter
    /// says it has work now, when its last step said `More`, or (a slot with an input that is not
    /// yet a counter) when its `period` comes round. Bounded stages run one capped step per tick, so
    /// a request waits behind steps, not behind whole stages.
    ///
    /// Each shard has its own loop thread, as each partition has its own loop: a long round on one
    /// shard delays only that shard's next tick, never another shard's. A supervisor, on the same
    /// `tick`, starts a loop for every newly loaded shard and stops the loop of a shard that is no
    /// longer loaded. Every round still runs inside the shard's runner slot, so a shard's loop and
    /// a queued task of that shard never overlap.
    pub fn start_storage_manager_tick_scheduler_for_all_shards(
        &self,
        tick: Duration,
        period: Duration,
        options: StorageManagerOptions,
    ) -> StorageLifecycleScheduler {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let scheduler_stop = Arc::clone(&stop);
        let tick = tick.max(Duration::from_millis(1));
        let handle = thread::spawn(move || {
            let mut loops = std::collections::HashMap::new();
            let mut retired = Vec::new();
            let mut supervise = |loops: &mut OwnerLoops<thread::JoinHandle<()>>| {
                join_retired_loops(&mut retired, false);
                let previous = retired.len();
                reconcile_owner_loops(&runtime.inner.engine, loops, &mut retired, |shard_id, owner, loop_stop| {
                    let runtime = runtime.clone();
                    let options = options.clone();
                    thread::spawn(move || {
                        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
                        run_tick_loop(&loop_stop, tick, || {
                            runtime.with_shard_runner_slot(shard_id, || {
                                // A reload can finish while this loop is waiting for the slot.
                                if loop_stop.load(Ordering::Relaxed) || !owner.is_current(&runtime.inner.engine) {
                                    loop_stop.store(true, Ordering::Relaxed);
                                    return;
                                }
                                runtime.run_storage_manager_tick_until(
                                    shard_id, &options, &mut state, period, &loop_stop,
                                );
                            });
                        });
                    })
                });
                for worker in &retired[previous..] {
                    worker.thread().unpark();
                }
            };
            supervise(&mut loops);
            run_tick_loop(&scheduler_stop, tick, || supervise(&mut loops));
            for (_, shard_stop, worker) in loops.values() {
                shard_stop.store(true, Ordering::Release);
                worker.thread().unpark();
            }
            for (_, (_, _, handle)) in loops.drain() {
                let _ = handle.join();
            }
            join_retired_loops(&mut retired, true);
        });
        StorageLifecycleScheduler {
            stop,
            handle: Some(handle),
        }
    }

    /// One tick for one shard: every stage, in the round's order (prepare, the write-ahead log,
    /// expire then evict, slabs, index, compaction, the metrics reap), each deciding inside its own
    /// call whether it has work. Returns the report of each heavy slot that ran a step.
    ///
    /// A shard still replaying its log gets nothing. Every call is timed under its stage name, an
    /// idle one included; the run counters count only calls that did work.
    pub(crate) fn run_storage_manager_tick(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        state: &mut ShardRoundState,
        period: Duration,
    ) -> Vec<(HeavySlot, StorageManagerLoopReport)> {
        self.run_storage_manager_tick_until(shard_id, options, state, period, &AtomicBool::new(false))
    }

    /// [`Self::run_storage_manager_tick`], ending the tick at the next stage boundary once `stop`
    /// is set: a stopping loop finishes the stage it is in and starts no other. A failed prepare
    /// also ends the tick, after it is counted and timed: the stages after it would work against a
    /// shard whose next slab could not be made.
    pub(crate) fn run_storage_manager_tick_until(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        state: &mut ShardRoundState,
        period: Duration,
        stop: &AtomicBool,
    ) -> Vec<(HeavySlot, StorageManagerLoopReport)> {
        #[cfg(test)]
        tick_probe::note(shard_id);
        if self.inner.engine.shard_is_recovering(shard_id) {
            return Vec::new();
        }
        let roots = self.inner.engine.maintenance_roots();
        // A tick already admitted by the scheduler finishes Prepare on
        // normal shutdown. A displaced recipient cannot start even Prepare.
        let recipient_fenced = || {
            let lost = roots.lost_owner();
            let fenced = lost || roots.layout_fenced();
            if fenced && !stop.swap(true, Ordering::Relaxed) {
                tracing::warn!(shard_id, lost, "shared maintenance requires a fresh mount");
            }
            fenced
        };
        let stopping = || stop.load(Ordering::Relaxed) || recipient_fenced();
        if recipient_fenced() || (!options.enable_prepare && stop.load(Ordering::Relaxed)) {
            return Vec::new();
        }
        let fenced = self.inner.engine.block_store().shard_log_is_fenced(shard_id);
        #[cfg(test)]
        let fenced = fenced || tick_probe::is_fenced(shard_id);
        if fenced {
            if !stop.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    shard_id,
                    "the shard's log is fenced by another writer; its storage loop stops until the shard is reloaded"
                );
            }
            return Vec::new();
        }
        // EVERY STAGE IS CALLED ON EVERY TICK, IN THE ROUND'S ORDER: prepare, the write-ahead log,
        // memory (expire, then evict), slabs, index, compaction, the metrics reap. Each call is
        // timed under its stage name, an idle one included, and written under one stats lock at
        // the end of the tick.
        let tick_started = std::time::Instant::now();
        let mut timed: Vec<(&'static str, u64)> = Vec::new();
        let prepare_started = std::time::Instant::now();
        if options.enable_prepare {
            let prepared = super::stage_lock_measurements::measure(shard_id, "prepare.allocate", || {
                self.inner.engine.block_store().prepare_next_slab_for_shard(
                    shard_id,
                    crate::storage_config::effective_block_slab_target_bytes(),
                )
            });
            // Propagate a takeover before the optional meta write. Account
            // for the allocation attempt even when it raced with shutdown.
            recipient_fenced();
            #[cfg(test)]
            let prepared = if tick_probe::prepare_fails(shard_id) {
                Err(std::io::Error::other("planted prepare failure").into())
            } else {
                prepared
            };
            let mut failed = prepared.is_err();
            if let Err(error) = prepared {
                tracing::warn!(
                    %error,
                    "storage manager could not pre-allocate the next data slab; \
                     the next append will roll inline, and this tick ends here"
                );
            }
            if !failed && !stop.load(Ordering::Relaxed) {
                match super::stage_lock_measurements::measure(shard_id, "prepare.index_meta", || {
                    self.inner.engine.refresh_prepare_meta(shard_id)
                }) {
                    Ok(Some(at)) => state.last_index_meta_refresh = Some(at),
                    Ok(None) => {}
                    Err(error) => {
                        failed = true;
                        tracing::warn!(shard_id, %error, "the storage manager could not refresh the index meta");
                    }
                }
            }
            {
                let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
                stats.storage_manager_prepare_runs += 1;
                stats.storage_manager_prepare_failures += u64::from(failed);
                if failed {
                    // Keep the attempt in the stage series. A failed Prepare
                    // never reaches the loop count or latency sample.
                    Self::record_stage_elapsed(&mut stats, "prepare", prepare_started.elapsed().as_micros() as u64);
                    drop(stats);
                    stopping();
                    return Vec::new();
                }
            }
            timed.push(("prepare", prepare_started.elapsed().as_micros() as u64));
            if stopping() {
                self.record_tick_timings(tick_started, timed);
                return Vec::new();
            }
        }
        // THE SLAB TALLY THE SLAB-COLLECTION AND COMPACTION GATES READ is checked at most once a
        // second. When every loaded shard forwards its tally to the store's kept table, the gates
        // already read current figures and this takes no shard guard; only a shard whose tally is
        // not derived yet makes it fall back to the all-shard publish, which takes every shard's
        // read guard. Without the fallback a gate that read a stale tally as closed would never see
        // it open. A publish is counted only when the walk actually ran.
        let tally_due = state
            .last_slab_tally_publish
            .is_none_or(|at| at.elapsed() >= SLAB_TALLY_PUBLISH_INTERVAL);
        if tally_due && (options.enable_block_gc || options.enable_block_compaction) {
            let started = std::time::Instant::now();
            let kept_table_used = super::stage_lock_measurements::measure(shard_id, "slab_tally_refresh", || {
                self.inner.engine.refresh_block_slab_live_bytes()
            });
            #[cfg(test)]
            tick_probe::stage_delay(shard_id, "slab_tally_refresh");
            let took_us = started.elapsed().as_micros() as u64;
            timed.push(("slab_tally_refresh", took_us));
            state.last_slab_tally_publish = Some(std::time::Instant::now());
            let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
            stats.storage_manager_slab_tally_publishes += u64::from(!kept_table_used);
            stats.storage_manager_slab_tally_publish_us_total =
                stats.storage_manager_slab_tally_publish_us_total.saturating_add(took_us);
            stats.storage_manager_slab_tally_publish_us_max =
                stats.storage_manager_slab_tally_publish_us_max.max(took_us);
        }
        let mut ran = Vec::new();
        for slot in HeavySlot::ALL {
            // A STOPPING LOOP STARTS NO FURTHER STAGE: the check sits at every stage boundary.
            if stopping() {
                self.record_tick_timings(tick_started, timed);
                return ran;
            }
            // MEMORY RECLAIM IS EXPIRE, THEN EVICT, AFTER THE WRITE-AHEAD LOG: expiry is the first
            // half of the memory stage, one bounded sweep on every tick.
            //
            // The two halves are also timed as ONE figure, the memory stage's own latency, from
            // before expire to after evict, on every tick where either is switched on.
            let memory_started = (slot == HeavySlot::Memory
                && (options.enable_expire || options.enable_evict))
                .then(std::time::Instant::now);
            if slot == HeavySlot::Memory && options.enable_expire {
                let started = std::time::Instant::now();
                let (removed, expiry) = super::stage_lock_measurements::measure(shard_id, "expire", || self
                    .inner
                    .engine
                    .sweep_expired_records_counted(crate::engine::reports::ShardExpirySweepRequest {
                        shard_id,
                        max_hot_buckets_per_round: options.max_expire_hot_buckets_per_round,
                        max_cold_buckets_per_round: options.max_expire_cold_buckets_per_round,
                        load_cold_buckets: true,
                    }));
                {
                    let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
                    stats.storage_manager_expire_runs += 1;
                    stats.expired_records_removed += removed as u64;
                }
                timed.push(("expire", started.elapsed().as_micros() as u64));
                let stopped = stopping();
                let failed = expiry.is_err();
                if let Err(error) = expiry {
                    let mut report = reclaim_step_report(shard_id, error, started, false);
                    report.executed_stages.push("expire".to_string());
                    report.skipped_stages.clear();
                    report.expired_records_removed = removed;
                    ran.push((slot, report));
                }
                if stopped || failed {
                    self.record_tick_timings(tick_started, timed);
                    return ran;
                }
            }
            let report = if stage_enabled(options, slot.stage_name()) == Some(true) {
                super::stage_lock_measurements::measure(shard_id, slot.stage_name(), || {
                    self.tick_heavy_stage(shard_id, options, state, period, slot, &mut timed)
                })
            } else {
                self.tick_heavy_stage(shard_id, options, state, period, slot, &mut timed)
            };
            if let Some(started) = memory_started {
                // Expire then evict, the cache budget included: the whole call is the figure.
                let us = started.elapsed().as_micros() as u64;
                let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
                stats.storage_manager_reclaim_memory_runs += 1;
                stats.storage_manager_reclaim_memory_us_total =
                    stats.storage_manager_reclaim_memory_us_total.saturating_add(us);
                stats.storage_manager_reclaim_memory_us_max =
                    stats.storage_manager_reclaim_memory_us_max.max(us);
            }
            if let Some(report) = report {
                if slot == HeavySlot::WalReclaim && TemporalEngine::is_dump_stream_aborted(&report.status) {
                    stop.store(true, Ordering::Relaxed);
                    tracing::warn!(shard_id, error = %report.status.message,
                        "storage manager stopped after losing a Dump stream");
                }
                ran.push((slot, report));
            }
        }
        // THE METRICS REAP IS THE LAST STAGE OF EVERY TICK: it reads only counters and one bounded
        // slice of buckets. Its report rides on the last slot that ran; on a tick where none ran it
        // still advances its cursor.
        if !stopping() && options.enable_metrics_reap {
            let started = std::time::Instant::now();
            let reap = super::stage_lock_measurements::measure(shard_id, "reap_metrics", || {
                #[cfg(test)]
                tick_probe::stage_delay(shard_id, "reap_metrics");
                self.metrics_reap_step(shard_id, options)
            });
            // THE REAP PUBLISHES WHAT IT READ, ON EVERY TICK. The backlog gauges a scrape exports
            // were set only by a round that ran, so on a quiet shard they stood still while the log
            // grew. Set here from the reap's own counter reads, they move on every tick, as the
            // round's metrics reap sets its gauges every round.
            let dirty = self.inner.engine.dirty_bucket_count(shard_id) as u64;
            {
                let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
                stats.storage_manager_loop_wal_bytes = reap.wal_bytes;
                stats.storage_manager_loop_undumped_wal_records = reap.undumped_wal_records;
                stats.storage_manager_loop_dirty_buckets = dirty;
                stats.storage_manager_loop_index_log_bytes = reap.index_log_bytes;
            }
            timed.push(("reap_metrics", started.elapsed().as_micros() as u64));
            if let Some((_, report)) = ran.last_mut() {
                report.metrics_reap = Some(reap);
            }
        }
        self.record_tick_timings(tick_started, timed);
        ran
    }

    /// Write one tick's stage timings, one round per entry, under a single stats lock.
    fn record_tick_timings(&self, tick_started: std::time::Instant, timed: Vec<(&'static str, u64)>) {
        // THE WHOLE TICK IS ONE FIGURE OF ITS OWN, on every tick, an idle one included: from the
        // start of the tick to here, the same clock the stage rows below tile. It is the loop's
        // round time (`storage_manager_round_us_*`), so a tick and a whole round are one series.
        let tick_us = tick_started.elapsed().as_micros() as u64;
        let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
        stats.storage_manager_round_runs += 1;
        stats.storage_manager_round_us_total = stats.storage_manager_round_us_total.saturating_add(tick_us);
        stats.storage_manager_round_us_max = stats.storage_manager_round_us_max.max(tick_us);
        // THE SLOWEST TICK NAMES ITS OWNER: the longest timed piece of that tick, so a tail in the
        // whole-tick series is attributed to a row instead of guessed from stage means. What no row
        // timed is kept beside it, so a tick the rows do not tile shows as a number.
        if tick_us > stats.storage_manager_slowest_tick_us {
            let timed_us: u64 = timed.iter().map(|(_, us)| *us).sum();
            let owner = timed.iter().max_by_key(|(_, us)| *us);
            stats.storage_manager_slowest_tick_us = tick_us;
            stats.storage_manager_slowest_tick_owner.clear();
            if let Some((stage, _)) = owner {
                stats.storage_manager_slowest_tick_owner.push_str(stage);
            }
            stats.storage_manager_slowest_tick_owner_us = owner.map_or(0, |(_, us)| *us);
            stats.storage_manager_slowest_tick_unattributed_us = tick_us.saturating_sub(timed_us);
        }
        for (stage, us) in timed {
            // These steps publish their own rows. Keep their elapsed times
            // above for attribution without charging a second sample.
            if matches!(stage, "reclaim_page" | "compact_pages") {
                continue;
            }
            Self::record_stage_elapsed(&mut stats, stage, us);
        }
    }

    #[cfg(test)]
    pub(crate) fn run_pending_merge_tick_for_test(
        &self, shard: ShardId, candidate: crate::engine::MergeCandidate, recoverable: bool,
    ) -> (StorageManagerLoopReport, bool) {
        let mut options = options_for_slot(&StorageManagerOptions::default(), HeavySlot::Compaction);
        options.enable_block_compaction = true;
        options.enable_metrics_reap = true;
        let period = Duration::from_secs(1);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        let stop = AtomicBool::new(false);
        let mut other = candidate.clone();
        other.object_key = "unrelated".into();
        if recoverable {
            assert!(!candidate.blocks.is_empty());
            let entries = candidate.blocks.as_ptr();
            state.cursors.compaction.pending_merges = vec![other, candidate];
            let batch = state.cursors.compaction.pending_merges.as_ptr();
            super::compaction_stage::FAIL_NEXT_MERGE.with(|flag| flag.set(true));
            let first = self.run_storage_manager_tick_until(shard, &options, &mut state, period, &stop);
            let report = &first.iter().find(|(slot, _)| *slot == HeavySlot::Compaction).unwrap().1;
            assert_eq!(report.status.code, "merge_read_failed");
            assert_eq!(report.skipped_stages, ["compact_pages_failed"]);
            assert!(!stop.load(Ordering::Relaxed));
            let pending = &state.cursors.compaction.pending_merges;
            assert_eq!(pending.len(), 1);
            assert_eq!(pending.as_ptr(), batch);
            assert_eq!(pending[0].blocks.as_ptr(), entries);
            assert_eq!(&*state.cursors.compaction.pending_merges[0].object_key, "catalog");
        } else {
            state.cursors.compaction.pending_merges = vec![candidate, other];
        }
        let mut reports = self.run_storage_manager_tick_until(shard, &options, &mut state, period, &stop);
        assert_eq!(reports.len(), 1, "missing merge outcome: {reports:?}");
        let (slot, report) = reports.pop().unwrap();
        assert_eq!(slot, HeavySlot::Compaction);
        assert!(state.cursors.compaction.pending_merges.is_empty());
        (report, stop.load(Ordering::Relaxed))
    }

    /// One heavy stage's call on this tick. The stage asks its own gate first: a slot with no work
    /// returns at once and its call is timed as an idle round of its stage (into `timed`); a slot
    /// with work runs one step, which records its own timing, and returns its report. A slot runs
    /// when its counter says it has work now, when a pass it started is underway, or (an input
    /// that is not yet a counter) when its period comes round.
    fn tick_heavy_stage(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        state: &mut ShardRoundState,
        period: Duration,
        slot: HeavySlot,
        timed: &mut Vec<(&'static str, u64)>,
    ) -> Option<StorageManagerLoopReport> {
        // THE LOG DUMP IS CALLED ON EVERY TICK, WITH NO SLOT GATE IN FRONT OF IT. The stage decides
        // inside its own call, from counters alone: the undumped bytes against the dump gate, a
        // dirty bucket that names no claim, the index log over its forced-dump floor. An idle call
        // builds no snapshot and no plan; a due call dumps. Every call is timed under the stage's
        // name (the step records only its phase rows), and it counts as having run when it was due.
        // There is no backoff: a stage asked every tick answers from its own gate every tick.
        if slot == HeavySlot::WalReclaim {
            if !options.enable_wal_reclaim {
                return None;
            }
            let started = std::time::Instant::now();
            let stage = WalDumpStage { runtime: self };
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let context = StageContext { options, plan: None };
            let (step, report) = stage.run(shard_id, &mut state.cursors.wal, &mut budget, &context);
            self.note_round_overrun(started.elapsed(), period);
            timed.push(("reclaim_wal", started.elapsed().as_micros() as u64));
            return (step.progress != StageProgress::Idle).then_some(report);
        }
        // EVICT IS CALLED ON EVERY TICK, WITH NO SLOT GATE IN FRONT OF IT, the cache budget
        // included as its second half. It builds no round: with no memory limit evict returns
        // before it reads anything, and below the limit it reads the cached resident total once.
        // The call is timed as one `evict` entry, an idle one included. The slot counts as having run when
        // eviction's pressure gate was open, as it did when a counter gated it; there is no backoff,
        // since an over-limit shard evicts on every tick until it is under.
        if slot == HeavySlot::Memory {
            if !options.enable_evict {
                return None;
            }
            let started = std::time::Instant::now();
            let (eviction, _) = self.evict_with_cache_budget(shard_id, options);
            if eviction.is_some() {
                self.inner
                    .stats
                    .lock()
                    .expect("runtime stats lock poisoned")
                    .storage_manager_evict_runs += 1;
            }
            timed.push(("evict", started.elapsed().as_micros() as u64));
            // It ran when eviction's gate was open, or when the cache budget deleted records (added
            // to the eviction's dropped-object count) with the gate closed.
            let ran = eviction
                .as_ref()
                .is_some_and(|report| report.pressure_gate_open || report.dropped_object_count > 0);
            if !ran {
                return None;
            }
            let mut report = reclaim_step_report(shard_id, Status::ok(), started, true);
            report.executed_stages = vec!["evict".to_string()];
            report.eviction = eviction;
            return Some(report);
        }
        // SLAB COLLECTION IS CALLED ON EVERY TICK, WITH NO SLOT GATE IN FRONT OF IT. The stage
        // decides inside its own call: an idle call answers from memory (the store gate, the
        // quarantine age, the recorded log front) and builds no round, a slab being emptied takes
        // one bounded step, and a due collection builds its round. The call is timed under the
        // stage's name unless it built a round, which times itself; it is reported as having run
        // when it collected, destroyed or retired something, or a bounded
        // move or extent cleanup made progress without building a round.
        if slot == HeavySlot::PageGc {
            if !options.enable_block_gc {
                return None;
            }
            let started = std::time::Instant::now();
            let stage = BlockGcStage { runtime: self };
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let context = StageContext { options, plan: None };
            let (step, report) = stage.run(shard_id, &mut state.cursors.page, &mut budget, &context);
            self.note_round_overrun(started.elapsed(), period);
            timed.push(("reclaim_page", started.elapsed().as_micros() as u64));
            // A standalone step has no slab or WAL collection report. Do
            // not count an idle probe or a scan of retained slabs as a removal.
            let advanced = step.progress == StageProgress::More && step.work_done > 0
                && report.gc_report.is_none() && report.page_log_reclaim.is_none();
            return (!report.status.ok || advanced || slot_made_progress(slot, &report)).then_some(report);
        }
        // INDEX-LOG COLLECTION IS CALLED ON EVERY TICK, WITH NO SLOT GATE IN FRONT OF IT. The stage
        // decides inside its own call, from counters first: a covered prefix continues, a log under
        // the floor is idle, a log over the floor whose last attempt collected nothing is idle while
        // the dump frontier stands, and otherwise it collects within its entry budget. No path builds
        // a pressure snapshot or a plan. Every call is timed under the stage's name; the stage
        // records only its phase rows. It counts as having run unless it answered idle.
        if slot == HeavySlot::IndexGc {
            if !options.enable_index_gc {
                return None;
            }
            let started = std::time::Instant::now();
            let stage = IndexGcStage { runtime: self };
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let context = StageContext { options, plan: None };
            let (step, report) = stage.run(shard_id, &mut state.cursors.index, &mut budget, &context);
            self.note_round_overrun(started.elapsed(), period);
            timed.push(("reclaim_index", started.elapsed().as_micros() as u64));
            return (step.progress != StageProgress::Idle).then_some(report);
        }
        // COMPACTION IS CALLED ON EVERY TICK, WITH NO SLOT GATE IN FRONT OF IT. Its step is the
        // per-object merge scan, gated only on being switched on and this node not following: it
        // reads the next routing buckets of the index, no snapshot and no block read, and a step that
        // finds nothing to merge is idle. Include this call in tick attribution.
        if slot == HeavySlot::Compaction {
            if !options.enable_block_compaction {
                return None;
            }
            let started = std::time::Instant::now();
            let report = self.run_storage_manager_slot_step(shard_id, options, state, period, slot);
            timed.push(("compact_pages", started.elapsed().as_micros() as u64));
            // A failed first merge has no completed objects, but the caller
            // still needs its error and the timing of the attempt.
            return (!report.status.ok || slot_made_progress(slot, &report)).then_some(report);
        }
        {
            let now = std::time::Instant::now();
            let gate = match slot {
                // A compaction pass underway resumes on every tick until it is done; a new pass
                // starts on the tick its gate opens.
                HeavySlot::Compaction if state.cursors.compaction.in_pass() => SlotGate::Counter(true),
                _ => self.slot_gate(shard_id, options, slot),
            };
            let run = match gate {
                // A slot whose every input is a counter runs exactly when the counter says so: no
                // period, as every stage in the design runs each round behind its own threshold.
                SlotGate::Counter(has_work) => has_work,
                // A slot with an input that is not yet a counter keeps its period (and its `More`).
                SlotGate::Period => state.is_due(slot, now),
            };
            if !run {
                // AN IDLE STAGE IS STILL A ROUND OF ITS SERIES. Asking the gate is the time the
                // stage spent this tick, as a stage invoked on every tick spends it checking its
                // own threshold and returning; without this a quiet shard exported no row at all,
                // and a scrape could not tell an idle stage from one that never ran. Only a stage
                // that is switched on counts. The run counters still count only work.
                if stage_enabled(options, slot.stage_name()) == Some(true) {
                    timed.push((slot.stage_name(), now.elapsed().as_micros() as u64));
                }
                return None;
            }
            let report = self.run_storage_manager_slot_step(shard_id, options, state, period, slot);
            Some(report)
        }
    }

    /// How a slot decides whether it runs this tick, read without a plan, a pressure snapshot or
    /// a shard guard.
    ///
    /// MEMORY is counter-gated when its inputs are all counters: eviction compares the bucket
    /// index's resident bytes (an atomic the write path publishes) with `index_resident_limit_bytes`,
    /// and does nothing at all with no limit configured, which is the shipped default (the same
    /// early return as an eviction with no memory limit). It runs on EVERY tick the gauge is over
    /// the limit, each run capped at `eviction_count_limit` buckets (100). It falls back to its
    /// period when an input is not a counter yet: the wide pressure arm
    /// (`eviction_memory_pressure_threshold`), or a cache budget the control plane has assigned
    /// this shard (reclaimed by the evict stage, which runs in this slot).
    ///
    /// The write-ahead-log slot keeps its period until a capped dump costs only the buckets it
    /// captures (re-running it on a counter would chain whole-image dumps). The index slot keeps
    /// its period until its forced dump has moved into the write-ahead-log slot's capped dump. Page
    /// collection and compaction keep theirs until their own caps land.
    pub(crate) fn slot_gate(&self, shard_id: ShardId, options: &StorageManagerOptions, slot: HeavySlot) -> SlotGate {
        match slot {
            HeavySlot::Memory => {
                let wide_arm = options.enable_evict && options.eviction_memory_pressure_threshold > 0;
                if wide_arm || (options.enable_evict && self.inner.has_cache_budget(shard_id)) {
                    return SlotGate::Period;
                }
                SlotGate::Counter(
                    options.enable_evict
                        && options.index_resident_limit_bytes > 0
                        && self.inner.engine.bucket_index_resident_bytes_gauge(shard_id)
                            > options.index_resident_limit_bytes,
                )
            }
            HeavySlot::WalReclaim => self.wal_slot_gate(shard_id, options),
            // COMPACTION, every tick, each step capped at 200 objects and 2,048 blocks. A new pass
            // starts when compaction is due: the store's space utility under its threshold
            // (`compaction_space_utility_due`, the slab table's live tally; its own mutex, never the
            // shard guard).
            HeavySlot::Compaction => SlotGate::Counter(self.compaction_slot_gate(shard_id, options)),
            // KEPT ON THEIR PERIOD until their counters land: slab collection until its log
            // truncation drops only whole sealed pieces (its in-stage truncation stalled writers for
            // seconds), index collection until its forced dump and its prune / roll-forward reasons
            // stop needing the lifecycle plan.
            HeavySlot::PageGc => SlotGate::Counter(self.slab_collection_slot_gate(shard_id, options)),
            HeavySlot::IndexGc => SlotGate::Counter(self.index_slot_gate(shard_id, options)),
        }
    }

    /// THE WRITE-AHEAD-LOG SLOT'S GATE, FROM COUNTERS: the stage's own `dump_pressure` test,
    /// answered without the pressure snapshot. The undumped log starts at the shard's oldest dirty
    /// claim (an atomic the write path publishes); its bytes are what the log appended above that
    /// sequence (the log writer's byte marks, read under the log writer's mutex, not the shard
    /// guard); its records run from the claim to the last sequence. No dirty bucket means nothing
    /// is undumped. When the log's byte marks do not reach the claim (a log opened over an older
    /// tail), the counters cannot answer and the slot keeps its period.
    pub(crate) fn wal_slot_gate(&self, shard_id: ShardId, options: &StorageManagerOptions) -> SlotGate {
        if !options.enable_wal_reclaim {
            return SlotGate::Counter(false);
        }
        let Some((records, bytes)) = self.undumped_wal_from_counters(shard_id) else {
            return SlotGate::Period;
        };
        let wal_bytes_pressure =
            options.min_undumped_wal_bytes > 0 && bytes >= options.min_undumped_wal_bytes;
        SlotGate::Counter(records >= options.min_undumped_wal_records.max(1) || wal_bytes_pressure)
    }

    /// Whether slab collection has work, from three reads that take no shard guard:
    ///
    ///   * the slab gate (the published live fraction over noncurrent slabs under the threshold),
    ///     for new slab collection;
    ///   * a quarantined slab whose grace has passed, for delayed destruction (a listing of the
    ///     quarantine directory);
    ///   * the oldest sealed log piece wholly below the newest dump's log sequence, for log
    ///     retirement (the log's piece listing and one record head, by the rule the retirement pass
    ///     itself applies). The dump's sequence bounds the pass's retain point from above, so a
    ///     piece it does not cover the pass would not drop either.
    pub(crate) fn slab_collection_slot_gate(&self, shard_id: ShardId, options: &StorageManagerOptions) -> bool {
        self.slab_live_fraction_gate(options) || self.slab_listing_inputs(shard_id, options)
    }

    /// The live-fraction half of the slab-collection gate: the published live fraction over noncurrent slabs.
    pub(crate) fn slab_live_fraction_gate(&self, options: &StorageManagerOptions) -> bool {
        options.enable_block_gc
            && self
                .inner
                .engine
                .block_store()
                .reclaim_gate(crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS)
                .due
    }

    /// The listing half of the slab-collection gate: a quarantined slab past its grace, or the oldest sealed
    /// log piece below the newest dump. Directory listings, so the tick asks at most once a second.
    pub(crate) fn slab_listing_inputs(&self, shard_id: ShardId, options: &StorageManagerOptions) -> bool {
        if !options.enable_block_gc {
            return false;
        }
        self.inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned")
            .storage_manager_slab_listing_reads += 1;
        let engine = &self.inner.engine;
        let store = engine.block_store();
        let grace_ms = crate::block_store::effective_delayed_destroy_age_ms(
            crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
        );
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as u64)
            .unwrap_or(0);
        let quarantine_due = store.delayed_destroy_slab_reports().is_ok_and(|reports| {
            reports.iter().any(|report| {
                report
                    .modified_unix_ms
                    .is_none_or(|at| now_ms.saturating_sub(at) >= grace_ms)
            })
        });
        if quarantine_due {
            return true;
        }
        let wal = engine.write_ahead_log_store();
        let (trim, oldest) = engine.log_front_inputs(shard_id);
        if trim.is_some_and(|limit| wal.oldest_sealed_piece_is_covered(shard_id, limit.saturating_add(1))) {
            return true;
        }
        oldest.zip(engine.wal_piece_relocation_frontier(shard_id))
            .is_some_and(|(sequence, limit)| {
                sequence <= limit && wal.sealed_wal_piece_containing(shard_id, sequence)
                    .is_some_and(|piece| piece.last_sequence <= limit)
            })
    }

    /// Whether index collection has work, without the shard guard: a published periodic prefix
    /// cut waiting to be resumed, or the written index log at or over the collector's byte floor
    /// (the collector declines below it: no log shorter than the floor can hold that much garbage).
    /// The usage ratio is the collector's own second test; a round it declines on that test makes
    /// no progress and is asked again on the next tick.
    pub(crate) fn index_slot_gate(&self, shard_id: ShardId, options: &StorageManagerOptions) -> bool {
        if !options.enable_index_gc {
            return false;
        }
        let engine = &self.inner.engine;
        if engine.periodic_index_prefix_pending(shard_id) {
            return true;
        }
        let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
        floor != 0 && engine.index_log_store().log_len_bytes_unflushed(shard_id) >= floor
    }

    /// Whether compaction should start a pass: enabled, this node leads the shard (or nobody knows it
    /// does not), and compaction is due. The same questions, in the same order, as the stage's own
    /// drain set asks before it builds one.
    pub(crate) fn compaction_slot_gate(&self, shard_id: ShardId, options: &StorageManagerOptions) -> bool {
        options.enable_block_compaction
            && !self.shard_leadership(shard_id).is_known_not_leading()
            && super::compaction_stage::compaction_space_utility_due(self, options)
    }

    /// The shard's undumped log as `(records, bytes)`, from counters only: the oldest dirty claim
    /// (an atomic the write path publishes) and the log writer's byte marks above it. `(0, 0)` when
    /// no bucket is dirty; `None` when the byte marks do not reach the claim, which only the
    /// claims-based plan can answer.
    pub(crate) fn undumped_wal_from_counters(&self, shard_id: ShardId) -> Option<(u64, u64)> {
        let engine = &self.inner.engine;
        let Some(claim) = engine.oldest_dirty_claim(shard_id) else {
            // A missing gauge on a dirty shard leaves the periodic check due.
            return (engine.dirty_bucket_count(shard_id) == 0).then_some((0, 0));
        };
        let wal = engine.write_ahead_log_store();
        // FROM the claim, its own record included, as the engine's figure counts it (#3660): a claim
        // names the first undumped record, not the last dumped one.
        let bytes = wal.appended_len_from_sequence(shard_id, claim)?;
        let records = crate::engine::TemporalEngine::records_from_claim(last_log_sequence(&wal, shard_id), claim);
        Some((records, bytes))
    }

    /// One step of one heavy slot, and its next due time.
    fn run_storage_manager_slot_step(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
        state: &mut ShardRoundState,
        period: Duration,
        slot: HeavySlot,
    ) -> StorageManagerLoopReport {
        if slot == HeavySlot::Compaction {
            // SLABS ARE EMPTIED BY THE SLAB-COLLECTION STAGE (`BlockGcStage::run`), one at a time.
            // This slot moves no block off a slab: it runs the per-object merge scan, gated only on
            // the compaction flag (`run_compaction_step`).
            return self.run_compaction_step(shard_id, options, state, period);
        }
        let started = std::time::Instant::now();
        let mut resume = false;
        let report = if slot == HeavySlot::PageGc {
            let stage = BlockGcStage { runtime: self };
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let context = StageContext { options, plan: None };
            let (step, report) =
                stage.run(shard_id, &mut state.cursors.page, &mut budget, &context);
            resume = step.progress == StageProgress::More;
            report
        } else {
            let report = self.run_storage_manager_once_with_report_details(
                shard_id,
                options_for_slot(options, slot),
                false,
            );
            self.uncount_slot_masked_skips(options, slot, &report);
            report
        };
        self.note_round_overrun(started.elapsed(), period);
        if resume {
            state.resume_next_tick(slot, std::time::Instant::now());
        } else {
            state.finished(slot, std::time::Instant::now(), period);
        }
        report
    }

    /// A SLOT'S ROUND IS NOT A ROUND THAT TURNED THE OTHER STAGES OFF. The slot runs the whole-round
    /// function with every other slot's stages switched off (`options_for_slot`), and that function
    /// counts each as a `<stage>_disabled` skip in the exported counters. Those skips are the tick's
    /// scheduling, not a stage the deployment disabled: a server read them as the write-ahead-log
    /// stage being skipped every time another slot ran. Take them back out; a stage the base
    /// options really switch off is still counted.
    fn uncount_slot_masked_skips(
        &self,
        base: &StorageManagerOptions,
        slot: HeavySlot,
        report: &StorageManagerLoopReport,
    ) {
        let masked = options_for_slot(base, slot);
        let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
        for reason in &report.skipped_stages {
            let Some(stage) = reason.strip_suffix("_disabled") else {
                continue;
            };
            if stage_enabled(base, stage) != Some(true) || stage_enabled(&masked, stage) != Some(false) {
                continue;
            }
            stats.storage_manager_stage_skips = stats.storage_manager_stage_skips.saturating_sub(1);
            if let Some(count) = stats.storage_manager_stage_skip_reasons.get_mut(reason) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    stats.storage_manager_stage_skip_reasons.remove(reason);
                }
            }
        }
    }

    /// One metrics reap: the shard's gauges and one bounded, resumable slice of per-bucket gauges.
    ///
    /// Every figure is read from a counter the write path keeps: no lifecycle plan, no pressure
    /// snapshot, no walk of the shard. That is what lets the tick loop run it on every tick, after
    /// the heavy slot, instead of once per period inside the memory slot. The per-bucket slice is
    /// at most `reap_metrics_max_buckets_per_round` buckets from the cursor where the last reap
    /// stopped.
    ///
    /// The durability counters are a snapshot, not a reset: `durability_metrics` documents them as
    /// process-wide and monotonic, and tests reset them to isolate a window, so a background reap
    /// clearing them would pull the floor out from under anyone diffing two points in time.
    pub(crate) fn metrics_reap_step(
        &self,
        shard_id: ShardId,
        options: &StorageManagerOptions,
    ) -> StorageMetricsReapReport {
        let engine = &self.inner.engine;
        let bucket_sweep = if options.reap_metrics_max_buckets_per_round > 0 {
            engine.bucket_gauge_sweep_for_maintenance(
                shard_id,
                options.reap_metrics_max_buckets_per_round,
            )
        } else {
            Default::default()
        };
        // The site names are `&'static str`, so the report borrows them: a tick copies no string.
        let (durability_barriers, durability_barriers_total) = crate::durability_metrics::reap();
        let wal_store = engine.write_ahead_log_store();
        let claim = engine.oldest_dirty_claim(shard_id);
        let (wal, wal_bytes) = wal_store.reap_stats(shard_id, claim);
        let undumped_wal_records = claim.map_or(0, |first|
            crate::engine::TemporalEngine::records_from_claim(wal.last_sequence, first));
        StorageMetricsReapReport {
            durability_barriers_total,
            durability_barriers,
            // From the cache the append path keeps. `stats` answers the last sequence by
            // scanning the active piece.
            wal,
            undumped_wal_records,
            wal_bytes,
            index_log_bytes: engine.index_log_store().log_len_bytes_unflushed(shard_id),
            cache_memory_bytes: engine.cache().pressure_snapshot().memory_bytes,
            bucket_index_resident_bytes: engine.bucket_index_resident_bytes_gauge(shard_id),
            bucket_gauges: bucket_sweep.gauges,
            bucket_sweep_next_after: bucket_sweep.next_after,
            buckets_total: bucket_sweep.buckets_total,
        }
    }

    /// A round that outlasts the interval means the loop never idles: the next round starts the
    /// moment the sleep after it ends, and the period is `round + interval`, not `interval`.
    /// Counted so that state is a number an operator can read.
    pub(crate) fn note_round_overrun(&self, took: Duration, interval: Duration) {
        if took > interval {
            self.inner
                .stats
                .lock()
                .expect("runtime stats lock poisoned")
                .storage_manager_overrun_rounds += 1;
        }
    }

    /// Run a whole round for ONE shard on an interval. Like
    /// [`Self::start_storage_manager_scheduler_for_all_shards`], the data server does not start it;
    /// it is a harness for tests.
    pub fn start_storage_manager_scheduler(
        &self,
        interval: Duration,
        shard_id: ShardId,
        options: StorageManagerOptions,
    ) -> StorageLifecycleScheduler {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let scheduler_stop = Arc::clone(&stop);
        let sleep_interval = interval.max(Duration::from_millis(1));
        let handle = thread::spawn(move || {
            while wait_for_storage_tick(&scheduler_stop, sleep_interval) {
                runtime.with_shard_runner_slot(shard_id, || {
                    let started = std::time::Instant::now();
                    runtime.run_storage_manager_once_with_report_details(shard_id, options.clone(), false);
                    runtime.note_round_overrun(started.elapsed(), sleep_interval);
                });
            }
        });
        StorageLifecycleScheduler {
            stop,
            handle: Some(handle),
        }
    }

    pub fn storage_production_readiness_report(
        &self,
        shard_id: ShardId,
    ) -> StorageProductionReadinessReport {
        self.inner
            .engine
            .storage_production_readiness_report(shard_id)
    }

    pub fn storage_production_readiness_report_with_policy(
        &self,
        shard_id: ShardId,
        policy: StorageProductionReadinessPolicy,
    ) -> StorageProductionReadinessReport {
        self.inner
            .engine
            .storage_production_readiness_report_with_policy(shard_id, policy)
    }

    pub fn apply_storage_lifecycle(
        &self,
        request: StorageLifecycleRequest,
    ) -> StorageLifecycleResponse {
        self.apply_storage_lifecycle_with_report_details(request, true)
    }

    fn apply_storage_lifecycle_with_report_details(
        &self,
        request: StorageLifecycleRequest,
        detailed_report: bool,
    ) -> StorageLifecycleResponse {
        let report = self.inner.engine.apply_storage_lifecycle_with_report_details(request, detailed_report);
        self.finish_storage_lifecycle_response(report, false)
    }

    fn finish_storage_lifecycle_response(
        &self, report: StorageLifecycleReport, page_relocation: bool,
    ) -> StorageLifecycleResponse {
        let mut stats = self.inner.stats.lock().expect("runtime stats lock poisoned");
        stats.storage_lifecycle_runs += 1;
        if page_relocation {
            let metrics = &report.storage_lifecycle_metrics;
            if let Some(export_us) = metrics.get("timing_relocation_export_us").copied() {
                let mut note = |name: String, us: u64| {
                    let phase = stats.storage_manager_stage_timing.entry(name).or_default();
                    phase.rounds_executed += 1;
                    phase.total_us = phase.total_us.saturating_add(us);
                    phase.max_us = phase.max_us.max(us);
                };
                if let Some(dump_us) = metrics.get("timing_dump_us").copied() {
                    note("reclaim_page.relocation_dump_capture".into(), dump_us);
                }
                note("reclaim_page.relocation_export".into(), export_us);
                for (key, us) in metrics {
                    if let Some(phase) = key.strip_prefix("timing_relocation_export_phase_")
                        .and_then(|rest| rest.strip_suffix("_us")) {
                        note(format!("reclaim_page.relocation_export.{phase}"), *us);
                    }
                }
            }
        }
        drop(stats);
        StorageLifecycleResponse {
            status: Status::ok(),
            report,
        }
    }

    pub fn start_storage_lifecycle_scheduler(
        &self,
        interval: Duration,
        request: StorageLifecycleRequest,
    ) -> StorageLifecycleScheduler {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let scheduler_stop = Arc::clone(&stop);
        let sleep_interval = interval.max(Duration::from_millis(1));
        let handle = thread::spawn(move || {
            while wait_for_storage_tick(&scheduler_stop, sleep_interval) {
                runtime.with_shard_runner_slot(request.shard_id, || {
                    runtime.apply_storage_lifecycle_with_report_details(request.clone(), false)
                });
            }
        });
        StorageLifecycleScheduler {
            stop,
            handle: Some(handle),
        }
    }

    pub fn start_storage_manager_cycle_scheduler(
        &self,
        interval: Duration,
        request: StorageManagerCycleRequest,
        controller: RequestController,
    ) -> StorageManagerScheduler {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let scheduler_stop = Arc::clone(&stop);
        let sleep_interval = interval.max(Duration::from_millis(1));
        let handle = thread::spawn(move || {
            while !scheduler_stop.load(Ordering::Relaxed) {
                thread::sleep(sleep_interval);
                if scheduler_stop.load(Ordering::Relaxed) {
                    break;
                }
                let should_submit = !runtime
                    .inner
                    .queue
                    .lock()
                    .expect("runtime queue lock poisoned")
                    .has_pending_storage_manager(request.shard_id);
                if should_submit {
                    runtime.submit_storage_manager_cycle(request.clone(), controller);
                }
            }
        });
        StorageManagerScheduler {
            stop,
            handle: Some(handle),
        }
    }

    pub fn start_storage_manager_runtime(
        &self,
        options: StorageManagerRuntimeOptions,
    ) -> StorageManagerRuntime {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let paused = Arc::new(AtomicBool::new(false));
        let report = Arc::new(Mutex::new(storage_manager_runtime_initial_report(&options)));
        let thread_stop = Arc::clone(&stop);
        let thread_paused = Arc::clone(&paused);
        let thread_report = Arc::clone(&report);
        let handle = thread::spawn(move || {
            let mut round = 0u64;
            let mut current_backoff_ms = options.initial_backoff_ms;
            // Cycles whose completion outlived the short wait below. Their reports are collected
            // on a later tick instead of being thrown away -- see the comment at the wait.
            //
            // A LIST, not a single slot. With one slot the report was lost every time: the
            // top-of-tick poll saw the cycle still running, the cycle finished later in that same
            // tick, `has_pending` then went false so a new cycle was submitted, and submitting
            // overwrote the slot before anything polled the finished job again. Every cycle was
            // abandoned exactly one tick before it completed, so `last_completed_cycle` stayed
            // None forever and every derived figure -- bytes reclaimed, pressure after, WAL and
            // index-log floors -- stayed at zero while the manager was doing real work.
            //
            // Bounded by `has_pending_storage_manager`, which allows only one cycle in flight per
            // shard, so this holds a couple of entries at most; the cap is a backstop, not a
            // budget.
            let mut uncollected_cycle_jobs: Vec<u64> = Vec::new();
            const MAX_UNCOLLECTED_CYCLE_JOBS: usize = 64;
            loop {
                let delay_ms =
                    storage_manager_runtime_delay_ms(&options, round, current_backoff_ms);
                {
                    let mut report = thread_report
                        .lock()
                        .expect("storage manager runtime report lock poisoned");
                    report.last_delay_ms = delay_ms;
                    report.current_backoff_ms = current_backoff_ms;
                }
                if sleep_until_storage_manager_runtime_round(&thread_stop, delay_ms) {
                    break;
                }
                if thread_stop.load(Ordering::Relaxed) {
                    break;
                }
                round = round.saturating_add(1);
                if thread_paused.load(Ordering::Relaxed) {
                    let mut report = thread_report
                        .lock()
                        .expect("storage manager runtime report lock poisoned");
                    report.rounds_skipped_paused = report.rounds_skipped_paused.saturating_add(1);
                    report.paused = true;
                    continue;
                }
                {
                    let mut report = thread_report
                        .lock()
                        .expect("storage manager runtime report lock poisoned");
                    report.paused = false;
                    report.rounds_attempted = report.rounds_attempted.saturating_add(1);
                }
                // Collect a cycle that finished after we stopped waiting for it. Without this
                // the runtime report only ever reflected cycles that completed inside the very
                // short budget below -- which are precisely the cycles that found nothing to
                // do. Any cycle that actually dumped buckets or reclaimed WAL outlived the
                // budget and had its report dropped, so the reported dirty-bucket count,
                // selected buckets and reclaim floors sat at zero while the manager was busy.
                if !uncollected_cycle_jobs.is_empty() {
                    let mut still_running = Vec::with_capacity(uncollected_cycle_jobs.len());
                    for job_id in std::mem::take(&mut uncollected_cycle_jobs) {
                        match runtime.job_status(job_id) {
                            Some(status) if status.finished_at_ms.is_some() => {
                                // Finished: collect the report if it carried one, and stop
                                // tracking either way so a job that finished without a usable
                                // output cannot pin a slot forever.
                                if let Some(DataNodeTaskOutput::StorageManager(response)) =
                                    status.output
                                {
                                    let mut report = thread_report
                                        .lock()
                                        .expect("storage manager runtime report lock poisoned");
                                    apply_storage_manager_cycle_to_runtime_report(
                                        &mut report,
                                        response.report,
                                    );
                                }
                            }
                            Some(_) => still_running.push(job_id),
                            // Gone from the jobs map (pruned): nothing left to collect.
                            None => {}
                        }
                    }
                    uncollected_cycle_jobs = still_running;
                }
                let should_submit = !runtime
                    .inner
                    .queue
                    .lock()
                    .expect("runtime queue lock poisoned")
                    .has_pending_storage_manager(options.request.shard_id);
                if !should_submit {
                    let mut report = thread_report
                        .lock()
                        .expect("storage manager runtime report lock poisoned");
                    report.rounds_skipped_pending = report.rounds_skipped_pending.saturating_add(1);
                    continue;
                }
                // Same question, the other periodic driver. This one does not call
                // `run_storage_manager_once`; it posts a cycle to the worker, and the engine
                // that runs it has no way to ask about leadership. Masking the request here is
                // the only place in this path that can see both. An on-demand cycle posted by
                // an operator is untouched -- that is an instruction, not a background round.
                let mut cycle_request = options.request.clone();
                if runtime
                    .shard_leadership(cycle_request.shard_id)
                    .is_known_not_leading()
                {
                    cycle_request.enable_block_compaction = false;
                }
                let submitted =
                    runtime.submit_storage_manager_cycle(cycle_request, options.controller);
                let mut report = thread_report
                    .lock()
                    .expect("storage manager runtime report lock poisoned");
                report.last_job_id = Some(submitted.job_id);
                report.last_status = Some(submitted.status.clone());
                if submitted.status.ok {
                    report.rounds_submitted = report.rounds_submitted.saturating_add(1);
                    current_backoff_ms = options.initial_backoff_ms;
                } else {
                    report.submit_failures = report.submit_failures.saturating_add(1);
                    current_backoff_ms = storage_manager_runtime_next_backoff_ms(
                        current_backoff_ms,
                        options.initial_backoff_ms,
                        options.max_backoff_ms,
                    );
                }
                drop(report);
                if submitted.status.ok {
                    let wait_budget_ms = options
                        .controller
                        .timeout_ms
                        .max(50)
                        .min(delay_ms.saturating_mul(10).max(50));
                    // The budget is deliberately tied to the loop interval, not to
                    // `controller.timeout_ms`, so pause/stop stay responsive. That means a
                    // working cycle routinely finishes AFTER we stop waiting -- remember it and
                    // collect it at the top of a later tick rather than losing its report.
                    if let Some(cycle) = wait_for_storage_manager_cycle_completion(
                        &runtime,
                        submitted.job_id,
                        wait_budget_ms,
                    ) {
                        let mut report = thread_report
                            .lock()
                            .expect("storage manager runtime report lock poisoned");
                        apply_storage_manager_cycle_to_runtime_report(&mut report, cycle);
                    } else {
                        if uncollected_cycle_jobs.len() >= MAX_UNCOLLECTED_CYCLE_JOBS {
                            uncollected_cycle_jobs.remove(0);
                        }
                        uncollected_cycle_jobs.push(submitted.job_id);
                    }
                }
            }
            let mut report = thread_report
                .lock()
                .expect("storage manager runtime report lock poisoned");
            report.running = false;
            report.stopped = true;
        });
        StorageManagerRuntime {
            stop,
            paused,
            report,
            handle: Some(handle),
        }
    }

    /// Sweep every loaded shard with a per-round bound.
    ///
    /// `hot_limit` / `cold_limit` of 0 disable that residency class. A round takes at most that many
    /// due keys from the front of the deadline-ordered view, so there is nothing to resume: what
    /// is due is always the front, and a key not reached this round is still there next round.
    pub fn sweep_expired_records_bounded(
        &self,
        shard_id: ShardId,
        hot_limit: usize,
        cold_limit: usize,
    ) -> usize {
        self.sweep_expired_records_with_budget(shard_id, hot_limit, cold_limit, 0).0
    }

    fn sweep_expired_records_with_budget(
        &self,
        shard_id: ShardId,
        hot_limit: usize,
        cold_limit: usize,
        budget_micros: u64,
    ) -> (usize, Option<Status>) {
        // THIS SHARD ONLY. The storage manager runs one round per shard, and this used to sweep
        // every loaded shard from each of them: with S shards a tick took S sweeps of the whole
        // table, each under the shard-table write guard, and the removals of the other shards
        // were counted in this shard's report.
        //
        // SLICES, BOUNDED IN TIME. One slice takes at most `hot_limit` hot and `cold_limit` cold
        // keys; zero disables that class. A round repeats while the last slice removed something and the time budget
        // has not elapsed, so it keeps up with deadlines that pass faster than one slice removes
        // and still stops: each slice takes and releases the shard write guard on its own, so a
        // reader or writer waits for one slice and not for the round. A budget of 0 takes one
        // slice. The first slice always runs, and a running slice is not interrupted.
        let started = std::time::Instant::now();
        let budget = std::time::Duration::from_micros(budget_micros);
        let mut removed = 0usize;
        let failure = loop {
            let (slice, result) = self
                .inner
                .engine
                .sweep_expired_records_counted(
                    crate::engine::reports::ShardExpirySweepRequest {
                        shard_id,
                        max_hot_buckets_per_round: hot_limit,
                        max_cold_buckets_per_round: cold_limit,
                        load_cold_buckets: true,
                    },
                );
            removed = removed.saturating_add(slice);
            if let Err(error) = result {
                break Some(error);
            }
            if slice == 0 || budget.is_zero() || started.elapsed() >= budget {
                break None;
            }
        };
        let mut stats = self
            .inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned");
        stats.expiry_sweeps += 1;
        stats.expired_records_removed += removed as u64;
        (removed, failure)
    }

    /// Test-only: sweeps every loaded shard, unbounded. The loop's expire stage sweeps its own
    /// shard through `sweep_expired_records_bounded`.
    pub fn sweep_expired_records(&self) -> usize {
        let reports = self.inner.engine.sweep_all_expired_records();
        let removed = reports
            .iter()
            .map(|report| report.expired_records_removed)
            .sum::<usize>();
        let mut stats = self
            .inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned");
        stats.expiry_sweeps += 1;
        stats.expired_records_removed += removed as u64;
        removed
    }

    /// Test-only: a second driver that sweeps every loaded shard on its own timer. Nothing in the
    /// server starts it; the storage manager's expire stage is the driver.
    pub fn start_expiry_sweep_scheduler(&self, interval: Duration) -> ExpirySweepScheduler {
        let runtime = self.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let scheduler_stop = Arc::clone(&stop);
        let sleep_interval = interval.max(Duration::from_millis(1));
        let handle = thread::spawn(move || {
            while !scheduler_stop.load(Ordering::Relaxed) {
                thread::sleep(sleep_interval);
                if scheduler_stop.load(Ordering::Relaxed) {
                    break;
                }
                runtime.sweep_expired_records();
            }
        });
        ExpirySweepScheduler {
            stop,
            handle: Some(handle),
        }
    }
}

/// Whether the index stage must dump now, whatever the byte gate says: the index log has grown to
/// the larger of the collector's floor and the last dump's image.
///
/// The invariant is that a dump costs about one image of bytes, so waiting until the log is as long
/// as the image keeps the bytes written per index-log byte at or below one. A fixed floor alone
/// would force a dump per floor's worth of log however large the image had grown, which makes bytes
/// written per operation grow with the key count. Below the floor the collector declines anyway, so
/// the floor is the lower bound and the image the scaling term.
/// PLANT: `TS_PLANT_UNDUMPED_GATE_READS_THE_PLAN` makes the log stage's dump gate read the round's
/// plan again instead of the shard's gauges. The gate's decisions must not change with it.
fn undumped_gate_reads_the_plan() -> bool {
    #[cfg(test)]
    if std::env::var_os("TS_PLANT_UNDUMPED_GATE_READS_THE_PLAN").is_some() {
        return true;
    }
    false
}

/// Charge one phase of the reclaim_index stage to the round timing table as
/// `reclaim_index.<phase>`, the same table and shape `reclaim_page.<phase>` uses: rounds the phase
/// ran in, total time, and the longest single run.
fn record_index_stage_phase(
    inner: &DataNodeRuntimeInner,
    phase: &str,
    elapsed: std::time::Duration,
) {
    let us = elapsed.as_micros() as u64;
    let mut stats = inner.stats.lock().expect("runtime stats lock poisoned");
    let timing = stats
        .storage_manager_stage_timing
        .entry(format!("reclaim_index.{phase}"))
        .or_default();
    timing.rounds_executed += 1;
    timing.total_us = timing.total_us.saturating_add(us);
    timing.max_us = timing.max_us.max(us);
}

#[cfg(test)]
thread_local! {
    /// Loop rounds (non-detailed) whose reclaim_index stage rolled installs forward, pruned and
    /// collected without applying the lifecycle, so a test can tell which branch ran.
    static INDEX_STAGE_PLANLESS_ROUNDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[path = "maintenance_report_tests.rs"]
mod maintenance_report_tests;

#[cfg(all(test, unix))]
mod periodic_index_prefix_tests {
    use super::*;
    use crate::engine::reports::DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD;
    use crate::types::{Command, CommandResponse, ExecuteRequest};
    use std::sync::mpsc;

    fn put(engine: &TemporalEngine, shard_id: u64, key: &str, value: &[u8]) {
        let response = engine.execute(ExecuteRequest {
            shard_id,
            command: Command::StringSet { key: key.into(), value: value.to_vec() },
        });
        assert!(response.status.ok, "{response:?}");
    }

    #[test]
    fn failed_index_collection_does_not_cache_an_idle_frontier() {
        for frontier in [None, Some((17, 23))] {
            let failure = index_collection_status("index-log truncation failed");
            assert_eq!(failure.code, "index_gc_failed");
            assert!(!failure.ok);
            assert_eq!(idle_index_frontier(frontier, false, false, &failure), None);
            let idle = index_collection_status("no reclaimable index-log entries");
            assert!(idle.ok);
            assert_eq!(idle_index_frontier(frontier, false, false, &idle), Some(frontier));
            assert_eq!(idle_index_frontier(frontier, true, false, &idle), None);
            assert_eq!(idle_index_frontier(frontier, false, true, &idle), None);
        }
    }

    #[test]
    fn default_index_round_resumes_pinned_manifest_cut_and_allows_peer_writer() {
        crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(true));
        struct FullRecordReset;
        impl Drop for FullRecordReset {
            fn drop(&mut self) {
                crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(false));
            }
        }
        let _full_records = FullRecordReset;
        struct ResetRoll;
        impl Drop for ResetRoll {
            fn drop(&mut self) {
                crate::index_log::set_index_log_segment_bytes_for_test(None);
            }
        }
        let _roll = ResetRoll;
        let _placement = crate::engine::value_once_in_test(false);
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        let root = tempfile::tempdir().unwrap();
        let open = |cache: &str| {
            let engine = TemporalEngine::with_local_dirs(
                2 << 20, root.path().join(cache), root.path().join("blocks"), root.path().join("index"),
            );
            engine.load_shard(1);
            engine.load_shard(2);
            engine
        };
        let engine = open("cache");
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions {
                worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2,
            },
        );
        // Exercise the actual shipped byte gate with ordinary String deltas.
        let mut noise = 0x7265_636c_6169_6d01u64;
        let key = (0..16_384).map(|_| {
            noise ^= noise << 13;
            noise ^= noise >> 7;
            noise ^= noise << 17;
            char::from(b'!' + (noise % 91) as u8)
        }).collect::<String>();
        for version in 0..205u16 {
            put(&engine, 1, &key, &version.to_be_bytes());
        }
        let log = engine.index_log_store();
        let first_piece_records = log.record_count(1).unwrap();
        let first_piece_bytes = log.log_len_bytes(1);
        assert!(first_piece_records > 200 && first_piece_records <= 400);
        assert_eq!(log.piece_count(1), 1);
        // Roll the first piece through an actual append, then fill a second.
        crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
        put(&engine, 1, &key, &205u16.to_be_bytes());
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        for version in 206..410u16 {
            put(&engine, 1, &key, &version.to_be_bytes());
        }
        let prefix_records = log.record_count(1).unwrap();
        let prefix_bytes = log.log_len_bytes(1);
        let second_piece_records = prefix_records - first_piece_records;
        assert!(prefix_bytes > first_piece_bytes);
        let prefix_last = log.stats_without_rescan(1).last_sequence;
        assert!(second_piece_records > 200 && second_piece_records <= 400);
        assert!(prefix_bytes >= DEFAULT_INDEX_GC_INDEX_LOG_BYTES_THRESHOLD);
        assert_eq!(log.piece_count(1), 2);
        crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
        put(&engine, 1, "retained", b"late");
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        assert_eq!(log.piece_count(1), 3);
        let options = StorageManagerOptions {
            // Only the WAL stage publishes a bucket cut. Ask it to publish
            // on the initial tick, then isolate the index continuation.
            enable_prepare: false, enable_wal_reclaim: true,
            min_undumped_wal_records: 1, min_undumped_wal_bytes: 0,
            enable_expire: false, enable_block_gc: false, enable_block_compaction: false,
            enable_evict: false, enable_metrics_reap: false,
            ..Default::default()
        };
        assert!(options.enable_index_gc);
        assert_eq!(options.index_gc_max_entries_per_round, 200);
        crate::index_log::take_prefix_work_for_test();
        let first = runtime.run_storage_manager_once_with_report_details(1, options.clone(), false);
        let options = StorageManagerOptions { enable_wal_reclaim: false, ..options };
        assert!(first.status.ok, "{first:?}");
        let admitted = take_index_collection_result_for_test().expect("index stage admitted");
        assert_eq!(admitted.active_validation_frames, 200, "{admitted:?}");
        assert_eq!(admitted.records_removed, 0);
        assert!(engine.periodic_index_prefix_pending(1));
        let initial_wal = engine.storage_dump_wal_sequence(1).expect("published Index frontier");
        assert!(initial_wal > 0);
        assert!(engine.list_bucket_dump_manifests(1).is_empty());
        let counts_before = log.record_count(1).unwrap();
        assert!(counts_before > prefix_records);
        assert!(log.read_delta_records(1, 0).unwrap().iter().any(|row| row.sequence <= prefix_last));

        // A newly lower follower and then a snapshot each retain the paused prefix.
        let mut held = options.clone();
        held.follower_replay_cursors.push(BucketDumpFollowerReplayCursor {
            shard_id: 1, follower_id: "slow-reader".into(), ..Default::default()
        });
        let follower = runtime.run_storage_manager_once_with_report_details(1, held.clone(), false);
        assert!(follower.status.ok);
        assert!(follower.lifecycle_report.as_ref().and_then(|report| report.dump_manifest.as_ref()).is_none());
        assert_eq!(log.record_count(1).unwrap(), counts_before);
        assert_eq!(crate::index_log::take_prefix_work_for_test().frames, 0);
        held.follower_replay_cursors.clear();
        held.raft_snapshot_refs.push(crate::engine::reports::BucketDumpRaftSnapshotRef {
            shard_id: 1, snapshot_id: "slow-snapshot".into(), ..Default::default()
        });
        let snapshot = runtime.run_storage_manager_once_with_report_details(1, held, false);
        assert!(snapshot.status.ok);
        assert!(snapshot.lifecycle_report.as_ref().and_then(|report| report.dump_manifest.as_ref()).is_none());
        assert_eq!(log.record_count(1).unwrap(), counts_before);
        assert_eq!(crate::index_log::take_prefix_work_for_test().frames, 0);

        // A lower cut can invalidate a saved cursor. Publish a fresh cut after
        // release and require a productive, bounded admission before parking it.
        if !engine.periodic_index_prefix_pending(1) {
            engine.create_bucket_dump_manifest_and_clear(1, [], true).unwrap();
            let fresh = runtime.run_storage_manager_once_with_report_details(1, options.clone(), false);
            assert!(fresh.status.ok);
            assert_eq!(take_index_collection_result_for_test().unwrap().active_validation_frames, 200);
        }
        let published_wal = engine.storage_dump_wal_sequence(1).unwrap();
        assert!(published_wal >= initial_wal);
        // Pause real scanner decode with no Index writer held. A peer can
        // complete an ordinary write before the productive resume returns.
        let (parked_tx, parked_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        let running = runtime.clone();
        let resumed_options = options.clone();
        let collector = std::thread::spawn(move || {
            crate::index_log::BEFORE_ACTIVE_SCAN.with(|slot| {
                slot.replace(Some(Box::new(move || {
                    parked_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                })));
            });
            let response = running.run_storage_manager_once_with_report_details(1, resumed_options, false);
            (response, crate::index_log::take_prefix_work_for_test())
        });
        parked_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let writer_engine = engine.clone();
        let (done_tx, done_rx) = mpsc::sync_channel(1);
        let writer = std::thread::spawn(move || {
            let _placement = crate::engine::value_once_in_test(false);
            crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
            let started = std::time::Instant::now();
            put(&writer_engine, 1, "during-index-scan", b"same writer");
            let same_ns = started.elapsed().as_nanos();
            let started = std::time::Instant::now();
            put(&writer_engine, 2, "peer", b"progress");
            done_tx.send((same_ns, started.elapsed().as_nanos())).unwrap();
        });
        let writer_progress = done_rx.recv_timeout(Duration::from_secs(5));
        let frames = || {
            let mut by_sequence = std::collections::BTreeMap::new();
            for (_, raw) in log.scan(1, 0, u64::MAX, u64::MAX).unwrap() {
                let payload = crate::log_framing::decode_line(&raw).unwrap();
                let head: crate::index_log::IndexRecordHead =
                    crate::index_log::decode_index_payload(payload).unwrap();
                assert_eq!(head.shard_id, 1);
                assert!(by_sequence.last_key_value().is_none_or(|(&seq, _)| seq < head.sequence));
                by_sequence.insert(head.sequence, raw);
            }
            by_sequence
        };
        // A foreground write may also append catalog metadata. Capture what
        // actually reached the log while validation is parked.
        let before = frames();
        release_tx.send(()).unwrap();
        let (continued, removed_first) = collector.join().unwrap();
        writer.join().unwrap();
        let writer_progress = writer_progress.expect("both writers finish while decode is parked");
        assert!(continued.status.ok);
        assert!(continued.lifecycle_report.as_ref().and_then(|report| report.dump_manifest.as_ref()).is_none());
        assert_eq!(engine.storage_dump_wal_sequence(1), Some(published_wal));
        assert_eq!(removed_first.frames, 0, "active validation must not use the legacy scanner");
        // Each sealed file needs a validation pass and a survivor pass. Observe
        // both removals and compare every retained frame with the pre-cut bytes.
        let mut scanned_total = 0;
        let first_last = *before.keys().nth(first_piece_records - 1).unwrap();
        assert_eq!(before.range(..=prefix_last).count(), prefix_records);
        let mut after = frames();
        for _ in 0..(2 * (first_piece_records.div_ceil(200) + second_piece_records.div_ceil(200)) + 2) {
            let mut scanned = 0;
            let step = engine.resume_periodic_index_prefix_metered(1, 200, &[], &[], &mut scanned).unwrap();
            assert!(step.is_some(), "validation lost the prefix before both rewrites");
            assert!(scanned <= 200);
            scanned_total += scanned;
            after = frames();
            if after.range((first_last + 1)..=prefix_last).count() < second_piece_records { break; }
        }
        // The survivor writer keeps boundary and catalog carriers. Check the
        // obsolete interior of each piece and the exact bytes of all survivors.
        assert!(scanned_total >= prefix_records);
        assert!(after.range(..=first_last).count() < first_piece_records);
        assert!(after.range((first_last + 1)..=prefix_last).count() < second_piece_records);
        for (seq, raw) in &after {
            assert_eq!(before.get(seq), Some(raw), "changed survivor {seq}");
        }
        assert!(before.range((prefix_last + 1)..).eq(after.range((prefix_last + 1)..)));
        assert!(engine.list_bucket_dump_manifests(1).is_empty());
        assert_eq!(engine.storage_dump_wal_sequence(1), Some(published_wal));
        eprintln!("parked writer completion ns {writer_progress:?}");
        drop(log);
        drop(runtime);
        drop(engine);

        let reopened = open("restart-cache");
        for (shard_id, key, expected) in [
            (1, key.as_str(), 409u16.to_be_bytes().to_vec()),
            (1, "retained", b"late".to_vec()),
            (1, "during-index-scan", b"same writer".to_vec()),
            (2, "peer", b"progress".to_vec()),
        ] {
            let read = reopened.execute(ExecuteRequest {
                shard_id, command: Command::StringGet { key: key.into() },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(expected) });
        }
    }
}

#[cfg(test)]
mod eviction_loop_terms_tests {
    use super::{eviction_loop_live_stopping_conditions, EvictionLoopTerms};
    use crate::data_node::StorageManagerOptions;

    fn all_true() -> EvictionLoopTerms {
        EvictionLoopTerms {
            pressure_gate_open: true,
            more_budget: true,
            still_over: true,
            made_progress: true,
        }
    }

    #[test]
    fn a_fenced_eviction_with_victims_keeps_the_reason_and_stops_batching() {
        let first = crate::engine::reports::StorageEvictionReport {
            selected_victims: vec![Default::default()],
            batch_limit: 1,
            pressure_gate_open: true,
            pressure_before: 100,
            pressure_after: 90,
            skipped_reason: "eviction_stream_fenced".into(),
            ..Default::default()
        };
        let report = super::run_eviction_stage(1, 100, first, |_| {
            panic!("another batch was admitted after a fence")
        }).into_stage_report();
        assert_eq!(report.selected_victims.len(), 1);
        assert_eq!(report.skipped_reason, "eviction_stream_fenced");
    }

    #[test]
    fn the_batch_loop_stops_exactly_at_its_configured_limit() {
        let report = crate::engine::reports::StorageEvictionReport {
            pressure_gate_open: true,
            pressure_after: 64,
            ..Default::default()
        };
        let terms = super::eviction_loop_terms_for_batch(&report, 64, 100, 1, 1);
        assert!(!terms.still_over);
        assert!(!terms.should_continue());
        assert!(super::eviction_loop_terms_for_batch(&report, 63, 100, 1, 1).still_over);
    }

    #[test]
    fn the_shipped_configuration_enables_eviction_under_the_default_bound() {
        let options = StorageManagerOptions::default();
        assert!(options.enable_evict);
        assert_eq!(options.eviction_memory_pressure_threshold, 0);
        assert_eq!(options.index_resident_limit_bytes, 1_073_741_824);
        assert_eq!(crate::engine::reports::configured_eviction_memory_limit(
            options.eviction_memory_pressure_threshold, options.index_resident_limit_bytes,
        ), Some(1_073_741_824));
    }

    /// The denominator: 2 of the 4 terms can stop the loop at the shipped default, 4 of 4 above
    /// it. Printing the count is the point -- a guard that says "the conditions are checked"
    /// without saying how many are live is the shape this replaces.
    #[test]
    fn live_stopping_condition_count_is_two_of_four_at_the_shipped_default() {
        let at_zero = eviction_loop_live_stopping_conditions(0);
        let above_zero = eviction_loop_live_stopping_conditions(1);
        assert_eq!(
            at_zero.len(),
            2,
            "expected 2 of 4 live stopping conditions at threshold 0, got {at_zero:?}",
        );
        assert_eq!(
            above_zero.len(),
            4,
            "expected 4 of 4 live stopping conditions above 0, got {above_zero:?}",
        );
        assert!(!at_zero.contains(&"still_over"));
        assert!(!at_zero.contains(&"pressure_gate_open"));
        assert!(above_zero.contains(&"still_over"));
        assert!(above_zero.contains(&"pressure_gate_open"));
    }

    /// `still_over` is `pressure_after >= threshold` on two `u64`s. At a threshold of 0 there is
    /// no value of `pressure_after` -- including `u64::MAX` and 0 itself -- that makes it false.
    #[test]
    fn still_over_cannot_be_false_at_threshold_zero() {
        let threshold_zero: u64 = 0;
        let mut false_cases = 0usize;
        let probes = [0u64, 1, 4_800, 1_775_000, u64::MAX];
        for pressure_after in probes {
            if !(pressure_after >= threshold_zero) {
                false_cases += 1;
            }
        }
        assert_eq!(
            false_cases, 0,
            "still_over fired at threshold 0 -- the documented vacuity is wrong",
        );
        // POSITIVE CONTROL over the same probe set: above 0 the comparison is a real test, so
        // the probes are proving something rather than passing because the loop body never ran.
        let threshold_raised: u64 = 1_775_000;
        let mut raised_false_cases = 0usize;
        for pressure_after in probes {
            if !(pressure_after >= threshold_raised) {
                raised_false_cases += 1;
            }
        }
        assert_eq!(
            raised_false_cases, 3,
            "expected 3 of {} probes below a raised threshold",
            probes.len(),
        );
    }

    /// The loop must not be able to terminate on a vacuous term at the shipped default. With the
    /// two live terms satisfied, the decision is `continue` no matter what the two vacuous terms
    /// would have said had they been reachable.
    #[test]
    fn at_threshold_zero_the_loop_stops_only_on_budget_or_progress() {
        let terms = all_true();
        assert!(terms.should_continue());
        assert!(terms.stops_only_on_live_conditions(0));

        let out_of_budget = EvictionLoopTerms {
            more_budget: false,
            ..all_true()
        };
        assert!(!out_of_budget.should_continue());
        assert!(
            out_of_budget.stops_only_on_live_conditions(0),
            "the budget is a live stopping condition at every threshold",
        );

        let no_progress = EvictionLoopTerms {
            made_progress: false,
            ..all_true()
        };
        assert!(!no_progress.should_continue());
        assert!(
            no_progress.stops_only_on_live_conditions(0),
            "progress is a live stopping condition at every threshold",
        );

        // The guard itself: a stop attributable ONLY to a term that cannot fire at 0.
        let leaned_on_still_over = EvictionLoopTerms {
            still_over: false,
            ..all_true()
        };
        assert!(!leaned_on_still_over.should_continue());
        assert!(
            !leaned_on_still_over.stops_only_on_live_conditions(0),
            "a loop that stops only because still_over went false at threshold 0 is relying on a \
             condition that cannot fire there",
        );

        let leaned_on_gate = EvictionLoopTerms {
            pressure_gate_open: false,
            ..all_true()
        };
        assert!(
            !leaned_on_gate.stops_only_on_live_conditions(0),
            "pressure_gate_open cannot be false at threshold 0",
        );

        // ... and above 0 both become legitimate stops. Same inputs, different threshold: this is
        // what makes the assertion above about the threshold and not about the struct.
        assert!(leaned_on_still_over.stops_only_on_live_conditions(1));
        assert!(leaned_on_gate.stops_only_on_live_conditions(1));
    }

    /// Every term is load-bearing in `should_continue`: dropping any one of the four flips the
    /// decision for at least one input. Keeps a future edit from quietly deleting a term.
    #[test]
    fn each_of_the_four_terms_can_stop_the_loop() {
        let mut stopped_by = 0usize;
        assert!(!EvictionLoopTerms {
            pressure_gate_open: false,
            ..all_true()
        }
        .should_continue());
        stopped_by += 1;
        assert!(!EvictionLoopTerms {
            more_budget: false,
            ..all_true()
        }
        .should_continue());
        stopped_by += 1;
        assert!(!EvictionLoopTerms {
            still_over: false,
            ..all_true()
        }
        .should_continue());
        stopped_by += 1;
        assert!(!EvictionLoopTerms {
            made_progress: false,
            ..all_true()
        }
        .should_continue());
        stopped_by += 1;
        assert_eq!(
            stopped_by, 4,
            "all four terms must be able to stop the loop once the threshold is raised",
        );
    }
}


/// Guards that the evict stage's batch loop TERMINATES, and in how many rounds.
///
/// WHY THESE EXIST. Forcing `made_progress` true at the point the terms are computed from a
/// batch report made this loop run for ever. 27 of 29 tests in the area still passed; two ran
/// unbounded. libtest has no per-test timeout, so nothing FAILED -- the run was cancelled, which
/// reads as infrastructure trouble rather than a defect, and names no test. The test written to
/// cover the loop's stopping conditions passed too: it catches "stopped too early" and never
/// "never stops".
///
/// The predicate `EvictionLoopTerms` had unit tests already. They construct the struct directly,
/// so the step that turns a report INTO terms -- where the spin lives -- was not reached by any
/// of them. These guards drive the real loop through the real wiring and assert the round count.
#[cfg(test)]
mod eviction_loop_termination_guards {
    use super::{eviction_loop_round_limit, eviction_loop_terms_for_batch, run_eviction_stage};
    use crate::engine::reports::{StorageEvictionReport, StorageEvictionVictim};

    /// The shipped victim budget, which is also the round limit derived from it.
    const BUDGET: usize = crate::data_node::DEFAULT_EVICTION_COUNT_LIMIT;

    #[test]
    fn eviction_moves_batch_storage_after_testing_progress() {
        let mut first = batch(1);
        first.selected_victims[0].routing_bucket = 17;
        first.selected_victims.reserve(2);
        first.dump_manifest_ids = vec![String::from("first")];
        first.dump_manifest_ids.reserve(2);
        let victims = first.selected_victims.as_ptr();
        let manifests = first.dump_manifest_ids.as_ptr();
        let first_id = first.dump_manifest_ids[0].as_ptr();
        let mut second = batch(1);
        second.selected_victims[0].routing_bucket = 42;
        second.dump_manifest_ids = vec![String::from("second")];
        let second_id = second.dump_manifest_ids[0].as_ptr();
        let mut next = [second, batch(0)].into_iter();
        let mut budgets = Vec::new();
        let tally = run_eviction_stage(0, 4, first, |remaining| {
            budgets.push(remaining);
            next.next().expect("advanced after an empty batch")
        });
        assert_eq!(budgets, [3, 2]);
        assert_eq!(tally.rounds, 2);
        let report = tally.into_stage_report();
        assert_eq!(report.selected_victims.as_ptr(), victims);
        assert_eq!(report.dump_manifest_ids.as_ptr(), manifests);
        assert_eq!(report.dump_manifest_ids[0].as_ptr(), first_id);
        assert_eq!(report.dump_manifest_ids[1].as_ptr(), second_id);
        assert_eq!(report.dump_manifest_ids, ["first", "second"]);
        assert_eq!(report.selected_victims.iter().map(|v| v.routing_bucket).collect::<Vec<_>>(), [17, 42]);
    }

    #[test]
    fn the_terminal_batch_keeps_all_resident_release_work() {
        for gate_closed in [false, true] {
            let first = StorageEvictionReport {
                pressure_before: 1100, pressure_after: 700,
                bucket_index_bytes_before: 1000, bucket_index_bytes_after: 700,
                bucket_index_buckets_released: 2, bucket_index_blocks_released: 4,
                bucket_index_release_refused: 1, batch_limit: 10, dump_before_evict: true,
                ..batch(2)
            };
            let mut calls = 0;
            let stage = run_eviction_stage(400, 100, first, |_| {
                calls += 1;
                match calls {
                    1 => StorageEvictionReport {
                        pressure_before: 700, pressure_after: 500,
                        bucket_index_bytes_before: 700, bucket_index_bytes_after: 500,
                        bucket_index_buckets_released: 3, bucket_index_blocks_released: 7,
                        bucket_index_release_refused: 2, batch_limit: 5, ..batch(3)
                    },
                    2 => StorageEvictionReport {
                        pressure_before: if gate_closed { 301 } else { 500 },
                        pressure_after: if gate_closed { 301 } else { 500 },
                        bucket_index_bytes_before: if gate_closed { 300 } else { 500 },
                        bucket_index_bytes_after: if gate_closed { 300 } else { 500 },
                        pressure_gate_open: !gate_closed,
                        cooldown: !gate_closed,
                        skipped_reason: if gate_closed { "memory_pressure_below_threshold" } else { "" }.into(),
                        batch_limit: 5, ..Default::default()
                    },
                    _ => panic!("the terminal batch must stop the stage"),
                }
            }).into_stage_report();
            assert_eq!(calls, 2);
            assert_eq!(stage.selected_victims.len(), 5);
            assert_eq!(stage.bucket_index_buckets_released, 5);
            assert_eq!(stage.bucket_index_blocks_released, 11);
            assert_eq!(stage.bucket_index_release_refused, 3);
            assert_eq!(stage.bucket_index_bytes_before, 1000);
            assert_eq!(stage.bucket_index_bytes_after, if gate_closed { 300 } else { 500 });
            assert_eq!(stage.pressure_before, 1100);
            assert_eq!(stage.pressure_after, if gate_closed { 301 } else { 500 });
            assert_eq!(stage.batch_limit, 10);
            assert!(stage.pressure_gate_open);
            assert!(stage.dump_before_evict);
            assert!(!stage.cooldown);
            assert!(stage.skipped_reason.is_empty());
        }
    }

    #[test]
    fn accumulated_resident_release_counts_saturate() {
        let first = StorageEvictionReport {
            bucket_index_buckets_released: usize::MAX,
            bucket_index_blocks_released: usize::MAX,
            bucket_index_release_refused: usize::MAX,
            ..batch(1)
        };
        let stage = run_eviction_stage(0, 2, first, |_| StorageEvictionReport {
            bucket_index_buckets_released: 1,
            bucket_index_blocks_released: 1,
            bucket_index_release_refused: 1,
            ..batch(1)
        }).into_stage_report();
        assert_eq!(stage.bucket_index_buckets_released, usize::MAX);
        assert_eq!(stage.bucket_index_blocks_released, usize::MAX);
        assert_eq!(stage.bucket_index_release_refused, usize::MAX);
    }

    /// A batch that took `victims` victims, was not in cooldown, and did not take the pressure
    /// gate's early return -- i.e. every term except `made_progress` says continue.
    fn batch(victims: usize) -> StorageEvictionReport {
        StorageEvictionReport {
            batch_limit: victims.max(1),
            pressure_gate_open: true,
            cooldown: false,
            selected_victims: vec![StorageEvictionVictim::default(); victims],
            ..StorageEvictionReport::default()
        }
    }

    /// THE TERMINATION GUARD. A batch that finds nobody must stop the stage, in a stated number
    /// of rounds. Forcing `made_progress` true is what this exists to catch: before the round
    /// bound that mutation spun here instead of failing, and an unbounded test is a cancelled CI
    /// run with no named failure. Now the same mutation stops at the round limit and this fails
    /// on the number.
    #[test]
    fn a_batch_that_takes_no_victims_stops_the_stage_without_another_round() {
        let mut calls = 0usize;
        let tally = run_eviction_stage(0, BUDGET, batch(0), |_remaining| {
            calls += 1;
            batch(0)
        });
        assert_eq!(
            tally.rounds, 0,
            "expected 0 further rounds after a batch that found nobody, ran {}",
            tally.rounds,
        );
        assert_eq!(calls, 0, "the stage took {calls} more batches after finding nobody");
        assert!(tally.victims.is_empty(), "{} victims from empty batches", tally.victims.len());
    }

    /// A batch that found victims but freed nothing does NOT stop the stage: the next batch is
    /// sampled afresh. Every batch in cooldown still ends the stage on the count budget.
    #[test]
    fn a_batch_in_cooldown_does_not_stop_the_stage() {
        let mut calls = 0usize;
        let seed = StorageEvictionReport { cooldown: true, ..batch(1) };
        let tally = run_eviction_stage(0, BUDGET, seed, |_remaining| {
            calls += 1;
            batch(1)
        });
        assert_eq!(calls, BUDGET - 1, "the stage stopped after a cooldown batch");
        assert_eq!(tally.victims.len(), BUDGET);

        let mut calls = 0usize;
        let always_cool = StorageEvictionReport { cooldown: true, ..batch(1) };
        let tally = run_eviction_stage(0, BUDGET, always_cool.clone(), |_remaining| {
            calls += 1;
            always_cool.clone()
        });
        assert_eq!(calls, BUDGET - 1, "a stage of cooldown batches must end on its count budget");
        assert_eq!(tally.rounds, BUDGET - 1);
    }

    /// The productive case, on a number: a stage whose every batch takes one victim spends the
    /// budget exactly and stops. This is the denominator for the two guards above -- without it
    /// they would pass on a loop that never ran a round at all.
    #[test]
    fn the_stage_spends_its_victim_budget_and_then_stops() {
        let mut calls = 0usize;
        let tally = run_eviction_stage(0, BUDGET, batch(1), |_remaining| {
            calls += 1;
            batch(1)
        });
        assert_eq!(
            tally.victims.len(),
            BUDGET,
            "expected the stage to take exactly its budget of {BUDGET} victims",
        );
        assert_eq!(
            tally.rounds,
            BUDGET - 1,
            "expected {} rounds after the seed batch, ran {}",
            BUDGET - 1,
            tally.rounds,
        );
        assert_eq!(calls, BUDGET - 1, "batches taken and rounds counted disagree");
    }

    #[test]
    fn sparse_selection_spends_the_requested_batch_budget() {
        for (budget, requested, expected_remaining) in [
            (100, 10, vec![90, 80, 70, 60, 50, 40, 30, 20, 10]),
            (25, 10, vec![15, 5]),
            (10, 10, vec![]),
            (0, 10, vec![]),
            (usize::MAX, usize::MAX, vec![]),
        ] {
            let mut remaining_budgets = Vec::new();
            let first = StorageEvictionReport { batch_limit: requested, ..batch(1) };
            let tally = run_eviction_stage(0, budget, first, |remaining| {
                remaining_budgets.push(remaining);
                StorageEvictionReport { batch_limit: requested.min(remaining), ..batch(1) }
            });
            assert_eq!(remaining_budgets, expected_remaining, "budget={budget}");
            assert_eq!(tally.rounds, expected_remaining.len());
            assert_eq!(tally.victims.len(), expected_remaining.len() + 1);
        }
    }

    /// The ROUND half of `more_budget`, asserted where the victim half cannot reach it: `taken`
    /// has not moved, so `count_limit > taken` is still true and only the round count can stop
    /// the loop. This is the term that turns a spin into a bounded run.
    #[test]
    fn the_round_bound_stops_a_loop_whose_victim_budget_never_advances() {
        let productive = batch(1);

        let below = eviction_loop_terms_for_batch(&productive, 0, BUDGET, 0, BUDGET - 1);
        assert!(
            below.more_budget,
            "round {} of {BUDGET} must still have budget",
            BUDGET - 1,
        );
        assert!(below.should_continue());

        let at_limit = eviction_loop_terms_for_batch(&productive, 0, BUDGET, 0, BUDGET);
        assert!(
            !at_limit.more_budget,
            "round {BUDGET} of {BUDGET} still had budget with 0 victims taken -- the budget \
             bounds victims only, which is what let the stage spin",
        );
        assert!(!at_limit.should_continue());
        assert_eq!(
            eviction_loop_round_limit(BUDGET),
            BUDGET,
            "the round limit is derived from the victim budget",
        );
    }

    /// THE WIRING. Exactly one of three batch shapes stops the stage: the batch that found nobody.
    /// The predicate's own unit tests construct `EvictionLoopTerms` directly and so cannot see
    /// this step at all.
    #[test]
    fn exactly_one_of_three_batch_shapes_stops_the_stage() {
        let probes: [(&str, StorageEvictionReport, bool); 3] = [
            ("took a victim", batch(1), true),
            ("found nobody", batch(0), false),
            (
                "in cooldown",
                StorageEvictionReport { cooldown: true, ..batch(1) },
                true,
            ),
        ];
        let progressed = probes
            .iter()
            .filter(|(_, report, _)| {
                eviction_loop_terms_for_batch(report, 0, BUDGET, 0, 0).made_progress
            })
            .count();
        assert_eq!(
            progressed,
            2,
            "expected exactly 2 of {} batch shapes to read as progress, got {progressed}",
            probes.len(),
        );
        for (name, report, expected) in &probes {
            assert_eq!(
                eviction_loop_terms_for_batch(report, 0, BUDGET, 0, 0).made_progress,
                *expected,
                "batch shape {name} read the wrong way",
            );
        }
    }

    /// The accumulation the stage report is built from, so a bounded loop cannot buy termination
    /// by losing what the earlier batches did.
    #[test]
    fn the_stage_report_accumulates_every_batch_not_only_the_last() {
        let mut calls = 0usize;
        let seed = StorageEvictionReport {
            pressure_before: 1_775_000,
            cache_entries_removed: 3,
            ..batch(1)
        };
        let tally = run_eviction_stage(0, 4, seed, |_remaining| {
            calls += 1;
            StorageEvictionReport { cache_entries_removed: 2, ..batch(1) }
        });
        assert_eq!(tally.rounds, 3, "expected 3 rounds against a budget of 4");
        let report = tally.into_stage_report();
        assert_eq!(report.selected_victims.len(), 4, "the stage lost victims");
        assert_eq!(
            report.cache_entries_removed, 9,
            "expected 3 + 3 * 2 cache entries across the stage",
        );
        assert_eq!(
            report.pressure_before, 1_775_000,
            "pressure_before must come from the FIRST batch",
        );
    }
}


/// The longest a bounded page-GC step is meant to run. The window of candidates a round examines is
/// the real bound; this is the time budget the driver hands the step.
const PAGE_GC_STEP_TIME: Duration = Duration::from_millis(10);

/// Block collection as a bounded, resumable stage: each step examines a window of candidate slabs
/// starting behind the cursor, and reports whether more remain.
pub(crate) struct BlockGcStage<'a> {
    runtime: &'a DataNodeRuntime,
}

impl BlockGcStage<'_> {
    /// One bounded step, with the loop report the legacy tick also returns.
    pub(crate) fn run(
        &self,
        shard: ShardId,
        cursor: &mut BlockGcCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> (StageStep, StorageManagerLoopReport) {
        let started = std::time::Instant::now();
        let result = self.run_inner(shard, cursor, budget, context);
        let us = started.elapsed().as_micros() as u64;
        {
            let mut stats = self.runtime.inner.stats.lock().expect("runtime stats lock poisoned");
            DataNodeRuntime::record_stage_elapsed(&mut stats, "reclaim_page", us);
        }
        result
    }

    fn run_inner(
        &self,
        shard: ShardId,
        cursor: &mut BlockGcCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> (StageStep, StorageManagerLoopReport) {
        let started = std::time::Instant::now();
        if budget.exhausted() {
            return (
                StageStep { progress: StageProgress::More, work_done: 0, status: Status::ok() },
                reclaim_step_report(shard, Status::ok(), started, false),
            );
        }
        let move_limit = budget.work_left().min(RECLAIM_STEP_MAX_SLOTS as u64) as usize;
        let engine = &self.runtime.inner.engine;
        // SLABS ARE EMPTIED HERE, ONE AT A TIME. A slab being emptied takes one bounded step of its
        // move per call, and nothing else runs until the move completes; with none in progress the
        // call collects and purges, then picks the next slab. The move is off for a node that does
        // not lead the shard, and whenever relocation or collection is switched off.
        let relocation_on = context.options.enable_block_gc
            && context.options.enable_block_compaction
            && !self.runtime.shard_leadership(shard).is_known_not_leading();
        // Planted: the stage moves nothing, so no slab is picked or emptied
        // (`slab_collection_empties_one_slab_at_a_time_and_then_collects_it` must fail).
        #[cfg(test)]
        let relocation_on = relocation_on && std::env::var_os("TS_PLANT_RECLAIM_MOVES_NOTHING").is_none();
        if context.options.enable_block_gc && engine.write_ahead_log_store().piece_cleanup_pending(shard) {
            let wal = engine.write_ahead_log_store();
            cursor.log_front_seen = None;
            let mut requests = 0u64;
            let result = wal.retry_piece_cleanup(shard, || {
                if budget.exhausted() { return false; }
                budget.spend(1);
                requests += 1;
                true
            });
            let status = match result {
                Ok(_) => Status::ok(),
                Err(error) => Status::error("wal_extent_cleanup_pending", error.to_string()),
            };
            let worked = requests > 0;
            return (
                StageStep { progress: StageProgress::More, work_done: requests, status: status.clone() },
                reclaim_step_report(shard, status, started, worked),
            );
        }
        if let Some(ReclaimVictim::LogPiece { first_sequence, last_sequence }) = cursor.victim {
            // A LOG PIECE'S LIVE VALUES MOVE INTO SLABS, with the dump's mover: each value is
            // written as a block outside the shard lock and re-pointed under it, which retires its
            // registration. The piece then holds nothing a reader needs, and the front of the log
            // drops it once the dump frontier covers the re-points.
            cursor.victim = None;
            if relocation_on {
                let move_started = std::time::Instant::now();
                // One bounded step per call, like a slab's: the same value and byte caps, and the
                // piece stays the victim until it holds no log-resident value.
                let (moved, examined, complete, status) = engine.scan_wal_piece_strings(
                    shard,
                    first_sequence,
                    last_sequence,
                    move_limit,
                    RECLAIM_STEP_MAX_BYTES,
                );
                super::task_execution::record_gc_phase(&self.runtime.inner, "relocate_log", move_started);
                if !complete {
                    cursor.victim = Some(ReclaimVictim::LogPiece { first_sequence, last_sequence });
                }
                budget.spend(examined as u64);
                return (
                    StageStep { progress: StageProgress::More, work_done: moved as u64, status: status.clone() },
                    reclaim_step_report(shard, status, started, moved > 0),
                );
            }
        }
        if let Some(ReclaimVictim::Slab(victim)) = cursor.victim {
            if !relocation_on {
                cursor.victim = None;
                cursor.relocate = crate::engine::RelocateCursor::default();
            } else {
                let move_started = std::time::Instant::now();
                let step = engine.relocate_slab_step(
                    shard,
                    victim,
                    &mut cursor.relocate,
                    move_limit,
                    RECLAIM_STEP_MAX_BYTES,
                );
                super::task_execution::record_gc_phase(&self.runtime.inner, "relocate", move_started);
                match step {
                    Ok(step) => {
                        let examined = step.examined_slots as u64;
                        budget.spend(examined);
                        if step.complete {
                            cursor.victim = None;
                            cursor.relocate = crate::engine::RelocateCursor::default();
                            cursor.collect_after_move = true;
                        }
                        // Publication finishes this slice. The next call runs
                        // collection with a fresh budget and retention checks.
                        return (
                            StageStep {
                                progress: StageProgress::More,
                                work_done: examined,
                                status: Status::ok(),
                            },
                            reclaim_step_report(shard, Status::ok(), started, examined != 0),
                        );
                    }
                    Err(status) => {
                        // The failed step published what it moved; the next pick starts afresh.
                        cursor.victim = None;
                        cursor.relocate = crate::engine::RelocateCursor::default();
                        return (
                            StageStep { progress: StageProgress::Done, work_done: 0, status: status.clone() },
                            reclaim_step_report(shard, status, started, true),
                        );
                    }
                }
            }
        }
        let mut options = options_for_slot(context.options, HeavySlot::PageGc);
        // The work budget can only shrink the window, and never to nothing: a step that examines
        // no candidate could not make progress.
        let window = match context.options.block_gc_max_scan_slabs_per_round {
            0 => 0,
            cap => cap.min(budget.work_left().min(usize::MAX as u64) as usize).max(1),
        };
        options.block_gc_scan_window = Some(super::BlockGcScanWindow {
            after_block_slab_id: cursor.after_slab_id,
            max_slabs: window,
        });
        // A round that starts a fresh pass asks the gate first: refresh the per-slab tally, then ask
        // whether the live fraction over noncurrent slabs is under the threshold. Both are O(slabs)
        // with no file opened. A pass already underway finishes; an unpublished tally reads as due.
        let mut scan_page_slabs = true;
        if options.enable_block_gc && cursor.after_slab_id.is_none() {
            // TIMED AS ITS OWN ROW. A round the gate declines runs no collection and is charged to no
            // other row, so without this a stage that is asked every tick and always declines leaves
            // no trace in the per-stage timing table. The row says how often the gate was asked and
            // what asking cost; its absence next to a `reclaim_page` row says nothing was collected.
            let gate_started = std::time::Instant::now();
            engine.refresh_block_slab_live_bytes();
            // THIS SHARD'S SLABS DECIDE (and the unowned ones, which no shard owns): another
            // shard's dead space is that shard's to collect, on its own tick.
            let gate = engine.block_store().shard_reclaim_gate(
                shard,
                crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS,
            );
            // A completed move leaves collection due on the following call.
            // Nothing sealed is nothing to collect, whether or not the tally is ready yet: an
            // unready tally reads as due, and on a store with no sealed slab that made every
            // idle call build a round.
            scan_page_slabs = (gate.due && gate.logical_bytes > 0) || cursor.collect_after_move;
            super::task_execution::record_gc_phase(&self.runtime.inner, "gate", gate_started);
        }
        // AN IDLE CALL BUILDS NO ROUND. With the gate closed and no collection window open, the
        // round would only purge the quarantine and truncate the front of the log. The purge has
        // nothing to do while the quarantine waits on age, and the front of the log moves only when
        // the recorded dump frontier or the lowest registered value moves; with no retention input
        // configured, both are read from memory here. So the call answers from counters and
        // returns, as a stage called on every tick must: no pressure snapshot, no plan, no listing.
        let log_front = engine.log_front_inputs(shard);
        // A manifest or persisted base can release a log floor without
        // changing either front input. Bound idle reuse even when the
        // inner memo is never consulted. Unrelated slab scans must not
        // postpone the deadline, and an idle tick needs no memo lock.
        let mut recheck = false;
        if options.enable_block_gc && log_front.0.is_some() {
            recheck = cursor.log_recheck_at.is_some_and(|at| started >= at);
            if recheck {
                self.runtime.inner.quiet_wal_reclaim.lock().expect("quiet wal reclaim lock poisoned")
                    .remove(&shard);
            }
            if recheck || cursor.log_recheck_at.is_none() {
                cursor.log_recheck_at = Some(started + Duration::from_secs(QUIET_WAL_RECLAIM_MAX_AGE_SECS));
            }
        }
        // Something other than the dump frontier holds the front of the log: a follower or replay
        // reader, a snapshot reference, a checkpoint floor. Its release moves no figure the idle
        // check compares, so a round taken while it held proves nothing about the round after.
        let held = !context.options.follower_replay_cursors.is_empty()
            || !context.options.raft_snapshot_refs.is_empty()
            || !context.options.block_gc_shared_store_cursors.is_empty()
            || context.options.block_gc_checkpoint_floor_slab_id.is_some()
            || context.options.block_gc_raft_install_floor_slab_id.is_some()
            || engine.has_registered_replay_readers(shard);
        if options.enable_block_gc && !scan_page_slabs && cursor.after_slab_id.is_none() {
            let retention_inputs = held;
            // Planted: every idle call builds the round again
            // (`an_idle_slab_collection_call_takes_no_pressure_snapshot` must fail).
            #[cfg(test)]
            let retention_inputs = retention_inputs || std::env::var_os("TS_PLANT_IDLE_RECLAIM_BUILDS_ROUND").is_some();
            if !retention_inputs && !recheck
                // A changing registration alone cannot release a sealed
                // piece before any dump has covered its claims.
                // Keep the prior observation to retry after the first dump.
                && (cursor.log_front_seen == Some(log_front)
                    || (matches!(cursor.log_front_seen, Some((None, _)))
                        && log_front.0.is_none()
                        && cursor.sealed_pieces.is_empty()
                        && engine.served_before_first_dump(shard)))
                && (engine.owned_quarantine_waits_for_age(
                    shard,
                    crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
                )
                    // A shard with no quarantined slab in its slice has nothing to purge: no
                    // record is needed, and it answers before its first round.
                    || !engine.block_store().has_quarantined_slab_for_owner(shard))
            {
                let mut progress = StageProgress::Idle;
                if relocation_on && cursor.victim.is_none() {
                    if let Some(victim) = self.pick_victim(shard, cursor, context) {
                        cursor.victim = Some(victim);
                        cursor.relocate = crate::engine::RelocateCursor::default();
                        progress = StageProgress::More;
                    }
                }
                return (
                    StageStep { progress, work_done: 0, status: Status::ok() },
                    reclaim_step_report(shard, Status::ok(), started, false),
                );
            }
        }
        // The picker gate applies only to new slab collection. Eligible log
        // retirement and delayed destruction keep their own retention checks.
        // This step owns its stage rows; the enclosing tick owns the whole-round series.
        let allowance = budget.work_left().min(usize::MAX as u64) as usize;
        let (report, cleanup_progress) = self.runtime
            .run_storage_manager_round(shard, options, false, scan_page_slabs, false, allowance);
        // The round runs with every other stage masked off for this slot; those maskings are not
        // skips of the stages they name, so take them back out of the skip counts.
        self.runtime.uncount_slot_masked_skips(context.options, HeavySlot::PageGc, &report);
        if !report.status.ok {
            // Keep the scan at its last successful boundary. A failed barrier
            // cannot authorize a new inventory read or victim selection.
            cursor.log_front_seen = None;
            cursor.sealed_pieces.clear();
            let retired = report.page_log_reclaim.as_ref()
                .map_or(0, |cut| cut.wal_segments_dropped as u64);
            let examined = report.gc_report.as_ref()
                .map_or(0, |gc| gc.block_gc_scan_examined_slabs as u64);
            let work_done = retired.saturating_add(examined);
            budget.spend(work_done);
            return (
                StageStep {
                    progress: StageProgress::More,
                    work_done,
                    status: report.status.clone(),
                },
                report,
            );
        }
        // THE FRONT AS THE ROUND LEFT IT. The round itself can move it (its truncation takes the
        // registrations below the frontier with the pieces), and recording the figure read before
        // the round made the very next call see a move and build a round of its own.
        let log_front = engine.log_front_inputs(shard);
        // A failed round asks again on the next call, whatever the log front says.
        // A capped cut can leave the same frontier with more pieces to retire.
        // A failed cut must retry even when no subsequent write moves it.
        let unfinished = report.page_log_reclaim.as_ref().is_some_and(|trim| {
            (trim.plan.safe_to_reclaim && !trim.applied)
                || engine.write_ahead_log_store().periodic_cut_needs_followup(shard, trim.wal_segments_dropped)
        });
        if !unfinished && (cursor.log_front_seen != Some(log_front) || cursor.sealed_pieces.is_empty()) {
            // The front moved (or nothing is known yet): list the sealed pieces at or below the
            // DURABLE dump frontier again. The only listing this stage keeps, and only on a moved
            // front. Durable, not since-load: a restarted shard weighs and picks the pieces its
            // earlier dumps covered from its first round, before it dumps again.
            let frontier = log_front.0;
            // Planted: the listing reads only a frontier recorded since load, so a restarted shard
            // lists no piece until it dumps
            // (`a_restarted_shard_picks_a_mostly_dead_log_piece_before_it_dumps_again` must fail).
            #[cfg(test)]
            let frontier = if std::env::var_os("TS_PLANT_PIECES_BELOW_THE_SINCE_LOAD_FRONTIER").is_some() {
                engine.recorded_dump_frontier(shard)
            } else {
                frontier
            };
            // The durable trim frontier can be pinned by the very value this stage
            // must relocate. Also consider the sealed piece containing that oldest value
            // after a completing dump has covered the piece's claims. Relocation does
            // not delete the piece or change the durable trim frontier.
            let bootstrap = log_front.1.and_then(|oldest| {
                #[cfg(test)]
                if std::env::var_os("TS_PLANT_PIECES_BELOW_THE_SINCE_LOAD_FRONTIER").is_some() {
                    return None;
                }
                engine.wal_piece_relocation_frontier(shard).map(|claims| (oldest, claims))
            });
            // A pinned value can only belong to a piece starting at or before
            // that value. Keep the full end-of-piece coverage check below.
            let last_start = frontier.unwrap_or(0).max(
                bootstrap.filter(|(oldest, claims)| oldest <= claims)
                    .map_or(0, |(oldest, _)| oldest),
            );
            cursor.sealed_pieces = engine
                .write_ahead_log_store()
                .sealed_wal_pieces_starting_through(shard, last_start)
                .into_iter()
                .filter(|piece| {
                    frontier.is_some_and(|limit| piece.last_sequence <= limit)
                        || bootstrap.is_some_and(|(oldest, claims)| {
                            piece.first_sequence <= oldest
                                && oldest <= piece.last_sequence
                                && piece.last_sequence <= claims
                        })
                })
                .collect();
        }
        // THE FRONT IS RECORDED ONLY WHEN THE ROUND'S TRIM WAS FREE TO RUN. A round that ran while a
        // retention input held the log, or whose trim the plan refused, trimmed nothing it could
        // have; recording the front then let every later call take the idle path on a quiet store,
        // and the pieces stayed until the next dump. A failed round asks again too.
        let refused = report
            .page_log_reclaim
            .as_ref()
            .is_some_and(|trim| !trim.plan.safe_to_reclaim || !trim.plan.blocker_reasons.is_empty());
        let free = report.status.ok && !held && !refused && !unfinished;
        // Planted: the front is recorded after every round that ended ok
        // (`a_quiet_store_trims_the_log_on_the_call_after_a_follower_releases_it` must fail).
        #[cfg(test)]
        let free = free
            || (report.status.ok && std::env::var_os("TS_PLANT_LOG_FRONT_RECORDED_UNCONDITIONALLY").is_some());
        cursor.log_front_seen = free.then_some(log_front);
        let retired = report.page_log_reclaim.as_ref().map_or(0, |cut| cut.wal_segments_dropped as u64);
        budget.spend(retired);
        if retired != 0 && retired >= allowance as u64 && report.gc_report.is_none() {
            // No slab window was examined. Preserve an in-progress scan.
            cursor.log_front_seen = None;
            cursor.sealed_pieces.clear();
            return (
                StageStep { progress: StageProgress::More, work_done: retired, status: report.status.clone() },
                report,
            );
        }
        let (mut progress, work_done, status) = match report.gc_report.as_ref() {
            None => {
                cursor.after_slab_id = None;
                (cleanup_progress, retired, report.status.clone())
            }
            Some(gc) => {
                let examined = gc.block_gc_scan_examined_slabs as u64;
                budget.spend(examined);
                let more = !gc.block_gc_scan_complete && gc.block_gc_scan_last_block_slab_id.is_some();
                cursor.after_slab_id = if more { gc.block_gc_scan_last_block_slab_id } else { None };
                (
                    if more { StageProgress::More } else { StageProgress::Done },
                    examined.saturating_add(retired),
                    gc.status.clone(),
                )
            }
        };
        if report.status.ok && !unfinished && context.options.enable_block_gc {
            cursor.collect_after_move = false;
        }
        if unfinished {
            cursor.sealed_pieces.clear();
            return (StageStep { progress: StageProgress::More, work_done, status }, report);
        }
        // THE NEXT SLAB TO EMPTY is picked only after collection and the purge, and only once the
        // collection scan is not mid-window: the shard's sealed slab with the lowest kept live
        // fraction, when the shard's sealed slabs together are below the utility threshold. Read
        // from the catalog and the kept tally alone. Its first step runs on the next call.
        if relocation_on && cursor.victim.is_none() && cursor.after_slab_id.is_none() {
            let pick_started = std::time::Instant::now();
            let picked = self.pick_victim(shard, cursor, context);
            super::task_execution::record_gc_phase(&self.runtime.inner, "pick", pick_started);
            if let Some(victim) = picked {
                cursor.victim = Some(victim);
                cursor.relocate = crate::engine::RelocateCursor::default();
                progress = StageProgress::More;
            }
        }
        (StageStep { progress, work_done, status }, report)
    }

    /// THE NEXT THING TO EMPTY, under one gate over the shard's sealed slabs and its sealed log
    /// pieces at or below the recorded dump frontier: (live slab bytes + live log bytes) over
    /// (sealed slab bytes + sealed piece bytes), against the utility threshold. When it is due, the
    /// victim is the lowest-utility sealed slab, unless the first piece holds a live
    /// value has a strictly lower utility. Pieces with no live value are the log front's to drop,
    /// not a move's. Every input is in memory: the slab catalog and kept tally, the cached piece
    /// list, and the registration records.
    fn pick_victim(
        &self,
        shard: ShardId,
        cursor: &BlockGcCursor,
        context: &StageContext<'_>,
    ) -> Option<ReclaimVictim> {
        let engine = &self.runtime.inner.engine;
        let threshold = context.options.compaction_space_utility_threshold_basis_points;
        let (slabs, slab_utility) = engine.block_store().pick_reclaim_with_utility(shard, threshold);
        let ranges: Vec<(u64, u64)> = cursor
            .sealed_pieces
            .iter()
            .map(|piece| (piece.first_sequence, piece.last_sequence))
            .collect();
        let live = engine.write_ahead_log_store().registered_in_ranges(shard, &ranges);
        let mut log_total = 0_u64;
        let mut log_live = 0_u64;
        let mut front = None;
        // Planted: the log is left out of the pick, so no piece is ever a victim
        // (`a_mostly_dead_log_piece_is_picked_and_its_live_values_move_into_slabs` must fail).
        #[cfg(test)]
        let ignore_log = std::env::var_os("TS_PLANT_PICK_IGNORES_LOG").is_some();
        #[cfg(not(test))]
        let ignore_log = false;
        for (index, (piece, (values, bytes))) in cursor.sealed_pieces.iter().zip(&live).enumerate() {
            let used = (*bytes).min(piece.bytes);
            log_total = log_total.saturating_add(piece.bytes);
            log_live = log_live.saturating_add(used);
            // All pieces contribute to the gate. Only the front can move.
            // If it is dead, trim it before relocating any later piece.
            if !ignore_log && index == 0 && *values > 0 && piece.bytes > 0 {
                let utility = used as f64 / piece.bytes as f64;
                front = Some((
                    ReclaimVictim::LogPiece {
                        first_sequence: piece.first_sequence,
                        last_sequence: piece.last_sequence,
                    },
                    utility,
                ));
            }
        }
        let gate = crate::block_store::evaluate_reclaim_gate(
            slabs.gate.live_bytes.saturating_add(log_live),
            slabs.gate.logical_bytes.saturating_add(log_total),
            slabs.gate.ready,
            threshold,
        );
        if !gate.due {
            return None;
        }
        if let Some((piece, utility)) = front {
            if slab_utility.is_none_or(|best| utility < best) {
                return Some(piece);
            }
        }
        slabs.lowest.map(|(id, _)| ReclaimVictim::Slab(id))
    }
}

/// At most this many routing buckets examined per call while a slab is being emptied.
pub(crate) const RECLAIM_STEP_MAX_SLOTS: usize = 500;
/// And at most this many bytes moved per call, checked after each bucket.
pub(crate) const RECLAIM_STEP_MAX_BYTES: u64 = 1024 * 1024;

/// The loop report of a call that built no round: one that stepped a slab's move, or one that answered idle.
fn reclaim_step_report(
    shard_id: ShardId,
    status: Status,
    started: std::time::Instant,
    worked: bool,
) -> StorageManagerLoopReport {
    let (executed_stages, skipped_stages) = if worked {
        (vec!["reclaim_page".to_string()], Vec::new())
    } else {
        (Vec::new(), vec!["reclaim_page_idle".to_string()])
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
        status,
        stage_spans: Vec::new(),
        duration_us: started.elapsed().as_micros() as u64,
        wal_reclaim_round: StorageManagerWalReclaimRound::default(),
        page_log_reclaim: None,
    }
}

impl BoundedStage for BlockGcStage<'_> {
    type Cursor = BlockGcCursor;
    const NAME: &'static str = "reclaim_page";

    fn step(
        &self,
        shard: ShardId,
        cursor: &mut BlockGcCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> StageStep {
        self.run(shard, cursor, budget, context).0
    }
}

/// The request the index-log collection runs with: no dump, no prune, no roll-forward (those are
/// the reclaim_wal stage's), and the caller's retention owners, so the floor honours every reader.
fn periodic_index_gc_request(shard_id: ShardId, options: &StorageManagerOptions) -> StorageLifecycleRequest {
    StorageLifecycleRequest {
        item_amplification_full_dump_ppm: 0,
        shard_id,
        selected_dump_buckets: Vec::new(),
        max_dump_buckets_per_round: 0,
        max_dump_objects_per_round: 0,
        min_undumped_wal_records: u64::MAX,
        min_undumped_wal_bytes: 0,
        purge_delayed_destroy: false,
        purge_delayed_destroy_slab_ids: None,
        prune_bucket_dump_manifests: false,
        roll_forward_bucket_dump_installs: false,
        follower_replay_cursors: options.follower_replay_cursors.clone(),
        block_gc_shared_store_cursors: options.block_gc_shared_store_cursors.clone(),
        block_gc_raft_snapshot_refs: options.raft_snapshot_refs.clone(),
        block_gc_checkpoint_floor_slab_id: options.block_gc_checkpoint_floor_slab_id,
        block_gc_raft_install_floor_slab_id: options.block_gc_raft_install_floor_slab_id,
        block_gc_delayed_destroy_grace_ms:
            crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
        warm_cache: false,
    }
}

// Collection attempts the index stage made past its gate and its memo, on this thread.
#[cfg(test)]
thread_local! {
    pub(crate) static INDEX_STAGE_COLLECTION_ATTEMPTS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// PLANT: the stage forgets its memo, so a log over the floor with nothing to collect builds
    /// its floor on every call (`an_index_stage_with_nothing_to_collect_waits_for_the_frontier`
    /// must fail).
    pub(crate) static INDEX_STAGE_MEMO_FORGOTTEN_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Index-log collection as a stage called on every tick, with no slot gate and no round in front
/// of it. The call decides for itself, from counters first:
///
/// 1. a covered prefix a collection already admitted continues, one bounded step;
/// 2. a log under the collection floor (1 MiB) is idle -- one lock, two maintained totals, no
///    walk, no `stat`, no plan;
/// 3. a log over the floor whose last attempt collected nothing is idle while the recorded dump
///    frontier stands, since only a dump moves the floor the collection truncates below;
/// 4. otherwise it collects, at most the per-round entry budget.
///
/// It builds no pressure snapshot and no lifecycle plan on any path.
pub(crate) struct IndexGcStage<'a> {
    pub(crate) runtime: &'a DataNodeRuntime,
}

fn index_collection_status(reason: &str) -> Status {
    match reason {
        "index-log truncation failed" => Status::error("index_gc_failed", reason.to_owned()),
        "Index pressure preparation failed" | "Index pressure preparation blocked" => {
            Status::error("index_pressure_failed", reason.to_owned())
        }
        _ => Status::ok(),
    }
}

fn idle_index_frontier(
    frontier: Option<(u64, u64)>,
    applied: bool,
    pending: bool,
    status: &Status,
) -> Option<Option<(u64, u64)>> {
    (status.ok && !applied && !pending).then_some(frontier)
}

impl IndexGcStage<'_> {
    pub(crate) fn run(
        &self,
        shard: ShardId,
        cursor: &mut IndexGcCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> (StageStep, StorageManagerLoopReport) {
        let started = std::time::Instant::now();
        let options = context.options;
        // The index log of the engine that takes this shard's writes is the one that grows.
        let engine = self.runtime.inner.storage_engine(shard);
        let idle = || {
            (
                StageStep { progress: StageProgress::Idle, work_done: 0, status: Status::ok() },
                index_step_report(shard, Status::ok(), started, false),
            )
        };
        if !options.enable_index_gc || options.index_gc_max_entries_per_round == 0 {
            return idle();
        }
        if budget.exhausted() {
            return (
                StageStep { progress: StageProgress::More, work_done: 0, status: Status::ok() },
                index_step_report(shard, Status::ok(), started, false),
            );
        }
        let entry_limit = options.index_gc_max_entries_per_round.min(
            budget.work_left().min(usize::MAX as u64) as usize,
        );
        let mut scanned = 0;
        match engine.resume_periodic_index_prefix_metered(
            shard,
            entry_limit,
            &options.follower_replay_cursors,
            &options.raft_snapshot_refs,
            &mut scanned,
        ) {
            Ok(Some(step)) => {
                let pending = step.is_pending();
                let frames = scanned.max(step.physical_frames());
                let active = matches!(&step, crate::index_log::CatalogPrefixStep::Active(_));
                let removed = matches!(step, crate::index_log::CatalogPrefixStep::Removed(_)
                    | crate::index_log::CatalogPrefixStep::Active(crate::index_log::ActiveValidationStep::Complete { .. }));
                budget.spend(if active { frames as u64 } else { frames.max(1) as u64 });
                cursor.frontier_seen = None;
                self.count_run();
                return (
                    StageStep {
                        progress: if pending { StageProgress::More } else { StageProgress::Done },
                        work_done: (frames as u64).max(u64::from(!active && (pending || removed))),
                        status: Status::ok(),
                    },
                    index_step_report(shard, Status::ok(), started, true),
                );
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(shard_id = shard, %error, "resuming a covered index prefix failed");
                cursor.frontier_seen = None;
                budget.spend(entry_limit as u64);
                let status = Status::error("index_gc_failed", error.to_string());
                return (
                    StageStep { progress: StageProgress::Done, work_done: scanned as u64, status: status.clone() },
                    index_step_report(shard, status, started, true),
                );
            }
        }
        let pressure_pending = engine.periodic_index_pressure_pending(shard);
        let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
        if !pressure_pending && floor != 0 && engine.index_log_store().log_len_bytes_unflushed(shard) < floor {
            return idle();
        }
        // THE SAME GARBAGE-RATIO GATE THE SIBLING BLOCK-RECLAIM STAGE ALREADY HAS, now reachable
        // from the tick path too (#4637): a log over the byte floor but still mostly live can be
        // left alone, matching `block_store_gc.rs`'s `garbage_allowed` check for block reclaim.
        // OFF BY DEFAULT (the field's own `0`), so this is purely additive: every shard that
        // never sets the new field collects exactly as it did before this gate existed.
        if !pressure_pending && options.index_gc_usage_ratio_trigger_basis_points != 0 {
            let log_bytes = engine.index_log_store().log_len_bytes_unflushed(shard);
            let live_items = engine.index_shard_live_item_count(shard);
            let share = crate::index_log::live_share(
                engine.index_log_store().appended_item_totals(shard),
                live_items,
                log_bytes,
                options.index_gc_usage_ratio_trigger_basis_points,
                floor,
            );
            if !share.share_triggered {
                return idle();
            }
        }
        let frontier = engine.index_log_store().dumped_wal_sequence(shard).ok().flatten();
        let publication = engine.index_gc_image_marker(shard);
        #[cfg(test)]
        let memo_forgotten = INDEX_STAGE_MEMO_FORGOTTEN_FOR_PLANT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let memo_forgotten = false;
        if !memo_forgotten && !pressure_pending
            && cursor.frontier_seen == Some(frontier)
            && cursor.publication_seen == Some(publication) {
            return idle();
        }
        #[cfg(test)]
        INDEX_STAGE_COLLECTION_ATTEMPTS.with(|cell| cell.set(cell.get() + 1));
        let (gc, timing) = engine.apply_periodic_index_gc_timed(
            periodic_index_gc_request(shard, options),
            None,
            entry_limit,
        );
        record_index_stage_phase(&self.runtime.inner, "gc_plan", timing.lifecycle_plan);
        record_index_stage_phase(&self.runtime.inner, "wal_plan", timing.wal_plan);
        record_index_stage_phase(&self.runtime.inner, "collect", timing.collect);
        self.count_run();
        let pending = matches!(gc.skipped_reason.as_str(), "covered sealed prefix continuation pending"
            | "active Index validation pending" | "active Index validation busy"
            | "Index pressure preparation pending" | "Index pressure preparation busy"
            | "Index pressure preparation stale");
        // A failed barrier can succeed without a new dump or publication.
        let status = index_collection_status(&gc.skipped_reason);
        cursor.frontier_seen = idle_index_frontier(frontier, gc.applied, pending, &status);
        cursor.publication_seen = Some(engine.index_gc_image_marker(shard));
        let work = if gc.index_preparation_frames != 0 {
            gc.index_preparation_frames as u64
        } else if gc.active_validation_frames != 0 {
            gc.active_validation_frames as u64
        } else { gc.records_removed as u64 };
        budget.spend(work);
        (
            StageStep {
                progress: if pending { StageProgress::More } else { StageProgress::Done },
                work_done: work,
                status: status.clone(),
            },
            index_step_report(shard, status, started, true),
        )
    }

    fn count_run(&self) {
        self.runtime
            .inner
            .stats
            .lock()
            .expect("runtime stats lock poisoned")
            .storage_manager_index_gc_runs += 1;
    }
}

impl BoundedStage for IndexGcStage<'_> {
    type Cursor = IndexGcCursor;
    const NAME: &'static str = "reclaim_index";

    fn step(
        &self,
        shard: ShardId,
        cursor: &mut IndexGcCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> StageStep {
        self.run(shard, cursor, budget, context).0
    }
}

/// The loop report of an index-stage call: it builds no round, so this carries only what ran.
fn index_step_report(
    shard_id: ShardId,
    status: Status,
    started: std::time::Instant,
    worked: bool,
) -> StorageManagerLoopReport {
    let mut report = reclaim_step_report(shard_id, status, started, false);
    if worked {
        report.executed_stages = vec!["reclaim_index".to_string()];
        report.skipped_stages = Vec::new();
    } else {
        report.skipped_stages = vec!["reclaim_index_idle".to_string()];
    }
    report
}

#[cfg(test)]
thread_local! {
    /// Pressure snapshots built on this thread (each one builds a lifecycle plan).
    pub(crate) static PRESSURE_SNAPSHOT_BUILDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Log-stage dumps started on this thread (each one builds the dump's lifecycle plan).
    pub(crate) static WAL_STAGE_DUMP_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// PLANT: the log-dump stage asks the round's pressure snapshot before its gate, the shape the
    /// stage replaced. `an_idle_log_dump_tick_builds_no_snapshot_and_no_plan` must fail with it on.
    pub(crate) static WAL_DUMP_STAGE_ASKS_THE_ROUND_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// PLANT: the log stage's dump moves the oldest log-resident strings into blocks first.
    /// `a_log_dump_planted_to_move_strings_moves_them` requires the move with it on.
    pub(crate) static WAL_STAGE_MOVES_STRINGS_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// THE LOG-DUMP STAGE, CALLED ON EVERY TICK AND IDLE FROM COUNTERS ALONE.
///
/// It answers "is a dump due" the way the dump gate of the log has to be answered: from the
/// undumped log above the oldest dirty claim (the shard's published dirty count and oldest claim and
/// the log's byte marks), a dirty bucket that names no claim, and the index log over its forced-dump
/// floor -- no pressure snapshot, no lifecycle plan, no shard walk. Only a due stage dumps, through
/// the same [`DataNodeRuntime::wal_stage_dump`] the round uses, so the two cannot drift.
///
/// Dirty buckets are selected in first-claim order within the per-call limit.
pub(crate) struct WalDumpStage<'a> {
    pub(crate) runtime: &'a DataNodeRuntime,
}

impl WalDumpStage<'_> {
    pub(crate) fn run(
        &self,
        shard: ShardId,
        cursor: &mut WalDumpCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> (StageStep, StorageManagerLoopReport) {
        let started = std::time::Instant::now();
        let options = context.options;
        let runtime = self.runtime;
        let idle = || {
            (
                StageStep { progress: StageProgress::Idle, work_done: 0, status: Status::ok() },
                wal_dump_step_report(shard, started, Status::ok(), StorageManagerWalReclaimRound::default(), None),
            )
        };
        if !options.enable_wal_reclaim {
            return idle();
        }
        if budget.exhausted() {
            return (
                StageStep { progress: StageProgress::More, work_done: 0, status: Status::ok() },
                wal_dump_step_report(shard, started, Status::ok(), StorageManagerWalReclaimRound::default(), None),
            );
        }
        #[cfg(test)]
        if WAL_DUMP_STAGE_ASKS_THE_ROUND_FOR_PLANT.with(std::cell::Cell::get) {
            let _ = runtime.storage_manager_pressure_snapshot_with_report_details(shard, options, false);
        }
        let engine = runtime.inner.storage_engine(shard);
        let gate_pressure = if engine.dirty_bucket_count(shard) == 0 {
            false
        } else if options.min_undumped_wal_records == super::WAL_DUMP_RECORD_TRIGGER_OFF
            && options.min_undumped_wal_bytes > 0
            && engine.oldest_dirty_claim(shard).is_some()
            && engine.write_ahead_log_store().served_growth_below(shard, options.min_undumped_wal_bytes)
        {
            // A writer carrying a remote append need not delay this idle tick.
            false
        } else {
            let bytes = engine.undumped_wal_bytes(shard);
            let records = engine.undumped_wal_records(shard);
            let byte_gate = options.min_undumped_wal_bytes > 0 && bytes >= options.min_undumped_wal_bytes;
            records >= options.min_undumped_wal_records.max(1) || byte_gate
        };
        if !gate_pressure {
            return idle();
        }
        // Zero in the configuration means unlimited. A finite caller budget
        // still bounds that choice, without cloning retention data on idle ticks.
        let limited;
        let options = if budget.work_left() < usize::MAX as u64
            && (options.max_dump_buckets_per_round == 0
                || budget.work_left() < options.max_dump_buckets_per_round as u64)
        {
            limited = StorageManagerOptions {
                max_dump_buckets_per_round: budget.work_left() as usize,
                ..options.clone()
            };
            &limited
        } else {
            options
        };
        let (round, report) = match runtime.wal_stage_dump(shard, options, gate_pressure, false, true) {
            Ok((round, report)) => (round, report),
            Err(status) => {
                let report = wal_dump_step_report(
                    shard, started, status.clone(), StorageManagerWalReclaimRound::default(), None,
                );
                return (StageStep { progress: StageProgress::Done, work_done: 0, status }, report);
            }
        };
        let buckets = report.dump_manifest.as_ref().map_or(0, |manifest| manifest.bucket_ids.len() as u64);
        budget.spend(buckets);
        (
            StageStep { progress: StageProgress::Done, work_done: buckets, status: Status::ok() },
            wal_dump_step_report(shard, started, Status::ok(), round, Some(report)),
        )
    }
}

impl BoundedStage for WalDumpStage<'_> {
    type Cursor = WalDumpCursor;
    const NAME: &'static str = "reclaim_wal";

    fn step(
        &self,
        shard: ShardId,
        cursor: &mut WalDumpCursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> StageStep {
        self.run(shard, cursor, budget, context).0
    }
}

/// The loop report of a log-dump stage call: it builds no round, so it carries only what ran.
fn wal_dump_step_report(
    shard_id: ShardId,
    started: std::time::Instant,
    status: Status,
    round: StorageManagerWalReclaimRound,
    lifecycle: Option<StorageLifecycleReport>,
) -> StorageManagerLoopReport {
    let worked = lifecycle.is_some() || !status.ok;
    let mut report = reclaim_step_report(shard_id, status, started, false);
    if worked {
        report.executed_stages = vec!["reclaim_wal".to_string()];
        report.skipped_stages = Vec::new();
    } else {
        report.skipped_stages = vec!["reclaim_wal_idle".to_string()];
    }
    report.wal_reclaim_round = round;
    report.lifecycle_report = lifecycle;
    report
}

#[cfg(test)]
mod wal_dump_stage_tests {
    use super::*;

    const SHARD: u64 = 1;
    #[test]
    fn matrixobject_gc_reads_one_successor_past_the_piece_cut() {
        use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
        use crate::wal::{PIECE_HEADER_PROBES, WAL_SEGMENT_LISTINGS, WAL_SEGMENT_LISTING_ENTRIES};
        struct Reset(std::path::PathBuf);
        impl Drop for Reset {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
                stop_serving_root(&self.0);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("indexes/wals");
        let _reset = Reset(root.clone());
        serve_root_from_object_store_batched(
            &root, crate::served_storage::tests::matrixobject(), "piece-cut/",
        ).unwrap();
        crate::wal::set_wal_segment_bytes_for_test(Some(4096));
        let (engine, _runtime) = runtime_over(dir.path());
        let wal = engine.write_ahead_log_store();
        let mut written = 0;
        for target in [160, 480] {
            for item in written..target {
                write(&engine, item);
            }
            written = target;
            wal.flush(SHARD).unwrap();
            WAL_SEGMENT_LISTINGS.with(|count| count.set(0));
            let all = wal.sealed_wal_pieces(SHARD);
            WAL_SEGMENT_LISTINGS.with(|count| assert_eq!(count.get(), 1, "roll must refresh names"));
            assert!(all.len() >= 3, "insufficient sealed pieces: {all:?}");
            let expected = wal.stats(SHARD);
            for _ in 0..2 {
                let gauge = wal.stats_without_rescan(SHARD);
                assert_eq!(gauge.persistent_bytes, expected.persistent_bytes);
                assert_eq!(gauge.last_sequence, expected.last_sequence);
                assert_eq!(gauge.last_flushed_sequence, expected.last_flushed_sequence);
            }
            WAL_SEGMENT_LISTINGS.with(|count| count.set(0));
            assert!(wal.sealed_wal_pieces_starting_through(SHARD, 0).is_empty());
            WAL_SEGMENT_LISTINGS.with(|count| assert_eq!(count.get(), 0));
            PIECE_HEADER_PROBES.with(|count| count.set(0));
            WAL_SEGMENT_LISTING_ENTRIES.with(|seen| seen.set(0));
            let first = wal.sealed_wal_pieces_starting_through(SHARD, all[0].first_sequence);
            assert_eq!(first, &all[..1]);
            WAL_SEGMENT_LISTING_ENTRIES.with(|seen| assert_eq!(seen.replace(0), 2));
            PIECE_HEADER_PROBES.with(|count| assert_eq!(count.get(), 2));
            let second = wal.sealed_wal_pieces_starting_through(SHARD, all[1].last_sequence);
            assert_eq!(second, &all[..2]);
            WAL_SEGMENT_LISTING_ENTRIES.with(|seen| assert_eq!(seen.get(), 3));
            WAL_SEGMENT_LISTINGS.with(|count| assert_eq!(count.get(), 0, "unchanged names were listed again"));
        }
    }


    fn runtime_over(root: &std::path::Path) -> (TemporalEngine, DataNodeRuntime) {
        let engine = TemporalEngine::with_local_dirs(64 << 20,
            root.join("cache"), root.join("blocks"), root.join("indexes"));
        engine.load_shard(SHARD);
        let runtime = DataNodeRuntime::new_without_workers_with_options(engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4,
                max_background_queue_depth: 2 });
        (engine, runtime)
    }

    #[test]
    fn page_move_waits_for_the_first_piece_even_with_live_values_behind_it() {
        let dir = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(dir.path());
        let wal = engine.write_ahead_log_store();
        let stage = BlockGcStage { runtime: &runtime };
        let options = StorageManagerOptions {
            compaction_space_utility_threshold_basis_points: 5000,
            ..Default::default()
        };
        let context = StageContext { options: &options, plan: None };
        let mut cursor = BlockGcCursor::default();
        for first in [1, 11] {
            cursor.sealed_pieces.push(crate::wal::SealedWalPiece {
                base: first, first_sequence: first, last_sequence: first + 9, bytes: 100,
            });
        }
        wal.replace_block_location(12, SHARD, 20, 1, 1, None);
        assert_eq!(stage.pick_victim(SHARD, &cursor, &context), None);
        wal.replace_block_location(12, SHARD, 10, 1, 9, None);
        assert_eq!(stage.pick_victim(SHARD, &cursor, &context),
            Some(ReclaimVictim::LogPiece { first_sequence: 1, last_sequence: 10 }));
        wal.remove_block_location(12, SHARD, 10, 1, 9);
        assert_eq!(stage.pick_victim(SHARD, &cursor, &context), None);
        cursor.sealed_pieces.remove(0);
        assert_eq!(stage.pick_victim(SHARD, &cursor, &context),
            Some(ReclaimVictim::LogPiece { first_sequence: 11, last_sequence: 20 }));
        wal.remove_block_location(12, SHARD, 20, 1, 1);
    }

    fn write(engine: &TemporalEngine, item: usize) {
        assert!(engine.execute(crate::types::ExecuteRequest { shard_id: SHARD,
            command: crate::types::Command::StringSet {
                key: format!("wal-dump-stage-{item:07}"), value: vec![b'w'; 64],
            },
        }).status.ok);
    }

    #[test]
    fn remount_at_the_same_path_stops_the_old_engine_before_prepare() {
        use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) { stop_serving_root(&self.0); }
        }
        for path in ["indexes/wals", "indexes/indexlogs", "blocks"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join(path);
            let backend = crate::served_storage::tests::matrixobject();
            let _cleanup = Cleanup(root.clone());
            serve_root_from_object_store_batched(&root, backend.clone(), "same/").unwrap();
            let (engine, runtime) = runtime_over(dir.path());
            let before = engine.maintenance_roots();
            assert!(!before.lost_owner());
            serve_root_from_object_store_batched(&root, backend, "same/").unwrap();
            assert!(before.lost_owner());
            assert!(engine.maintenance_roots().lost_owner());
            let period = Duration::from_secs(1);
            let mut state = ShardRoundState::new(std::time::Instant::now(), period);
            let stop = AtomicBool::new(false);
            let options = StorageManagerOptions { enable_prepare: true, ..Default::default() };
            assert!(runtime.run_storage_manager_tick_until(
                SHARD, &options, &mut state, period, &stop,
            ).is_empty());
            assert!(stop.load(Ordering::Relaxed));
            assert_eq!(runtime.inner.stats.lock().unwrap().storage_manager_prepare_runs, 0);
            drop(runtime);
            drop(engine);
            let (new_engine, next) = runtime_over(dir.path());
            assert!(!new_engine.maintenance_roots().lost_owner());
            next.run_storage_manager_tick(SHARD, &options, &mut state, period);
            assert_eq!(next.inner.stats.lock().unwrap().storage_manager_prepare_runs, 1);
            assert!(state.last_index_meta_refresh.is_some());
        }
    }

    #[test]
    fn lost_matrixobject_root_stops_maintenance_before_prepare() {
        use crate::served_storage::{
            create_dir_all, serve_root_from_object_store_batched, stop_serving_root,
            ServedRootOwnershipLost,
        };
        struct Cleanup(std::path::PathBuf, std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                stop_serving_root(&self.0);
                stop_serving_root(&self.1);
            }
        }
        for (index, path, uncertain) in ["indexes/wals", "indexes/indexlogs", "blocks"]
            .into_iter().enumerate()
            .flat_map(|(index, path)| [false, true].map(|uncertain| (index, path, uncertain)))
        {
            let dir = tempfile::tempdir().unwrap();
            let old = dir.path().join("old");
            let root = old.join(path);
            let next = dir.path().join("next");
            let backend = crate::served_storage::tests::matrixobject();
            let _cleanup = Cleanup(root.clone(), next.clone());
            serve_root_from_object_store_batched(&root, backend.clone(), "takeover/").unwrap();
            let (engine, runtime) = runtime_over(&old);
            let captured = engine.maintenance_roots();
            assert!(!captured.lost_owner());
            if uncertain {
                captured.fence_layout_for_test(index);
                assert!(!captured.lost_owner());
                assert!(captured.layout_fenced());
            } else {
                serve_root_from_object_store_batched(&next, backend, "takeover/").unwrap();
                let error = create_dir_all(root.join("refused")).unwrap_err();
                assert!(error.get_ref().is_some_and(|e| e.is::<ServedRootOwnershipLost>()));
                assert!(captured.lost_owner(), "{path}");
            }
            let period = Duration::from_secs(1);
            let mut state = ShardRoundState::new(std::time::Instant::now() - period * 2, period);
            let stop = AtomicBool::new(false);
            let options = StorageManagerOptions {
                enable_prepare: true,
                enable_metrics_reap: true,
                ..StorageManagerOptions::default()
            };
            assert!(runtime.run_storage_manager_tick_until(
                SHARD, &options, &mut state, period, &stop,
            ).is_empty());
            assert!(stop.load(Ordering::Relaxed), "{path}");
            let report = runtime.run_storage_manager_once(SHARD, options);
            let expected = if uncertain { "maintenance_layout_fenced" } else { "maintenance_owner_lost" };
            assert!(!report.status.ok);
            assert_eq!(report.status.code, expected);
            assert_eq!(report.skipped_stages, vec![expected.to_string()]);
            assert!(report.executed_stages.is_empty());
            assert!(report.metrics_reap.is_none());
            let stats = runtime.inner.stats.lock().unwrap();
            assert_eq!(stats.storage_manager_prepare_runs, 0);
            assert!(!stats.storage_manager_stage_timing.contains_key("reap_metrics"));
        }
    }

    thread_local! {
        pub(super) static FAIL_ROUND_PREPARE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[test]
    fn matrixobject_expiry_failure_preserves_applied_frames_and_stops_the_round() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) {
                TemporalEngine::fail_expiry_append_after_for_test(None);
                stop_shared_roots(&self.0);
            }
        }
        for tick in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
            serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "expiry-error/").unwrap();
            let _mount = Mounted(roots);
            let (engine, runtime) = runtime_over(dir.path());
            let commands = (0..257).map(|id| crate::types::Command::StringSetEx {
                key: format!("expiry-failure-{id}"), value: vec![3; 16], ttl_ms: 1,
            }).collect();
            assert!(engine.batch_execute(crate::types::BatchExecuteRequest { shard_id: SHARD, commands }).status.ok);
            engine.write_ahead_log_store().flush(SHARD).unwrap();
            std::thread::sleep(Duration::from_millis(10));
            let options = StorageManagerOptions {
                enable_prepare: false, enable_wal_reclaim: false, enable_expire: true,
                max_expire_hot_buckets_per_round: 512, max_expire_cold_buckets_per_round: 0,
                enable_metrics_reap: true, enable_evict: true, ..Default::default()
            };
            let period = Duration::from_secs(1);
            let mut state = ShardRoundState::new(std::time::Instant::now(), period);
            let stop = AtomicBool::new(false);
            TemporalEngine::fail_expiry_append_after_for_test(Some(1));
            let report = if tick {
                let mut ran = runtime.run_storage_manager_tick_until(SHARD, &options, &mut state, period, &stop);
                let (slot, report) = ran.pop().expect("expiry failure must reach the caller");
                assert_eq!(slot, HeavySlot::Memory);
                assert!(!stop.load(Ordering::Relaxed));
                report
            } else {
                runtime.run_storage_manager_once(SHARD, options.clone())
            };
            assert_eq!(report.status.code, "maintenance_log_append_failed");
            assert_eq!(report.expired_records_removed, 256);
            assert_eq!(report.executed_stages.last().map(String::as_str), Some("expire"));
            assert!(report.metrics_reap.is_none() && report.eviction.is_none());
            assert_eq!(runtime.stats().expired_records_removed, 256);
            assert_eq!(engine.expiry_sweep_failures(), 1);
            if tick {
                let ran = runtime.run_storage_manager_tick_until(SHARD, &options, &mut state, period, &stop);
                assert!(ran.iter().all(|(_, report)| report.status.ok));
                assert!(!stop.load(Ordering::Relaxed));
            } else {
                let retry = runtime.run_storage_manager_once(SHARD, options);
                assert!(retry.status.ok);
                assert_eq!(retry.expired_records_removed, 1);
            }
            assert_eq!(runtime.stats().expired_records_removed, 257);
            assert_eq!(engine.expiry_sweep_failures(), 1);
        }
    }

    #[test]
    fn matrixobject_shutdown_finishes_admitted_prepare_unless_the_mount_changed() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) { stop_shared_roots(&self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
        let backend = crate::served_storage::tests::matrixobject();
        serve_shared_roots(&roots, backend.clone(), "stop/").unwrap();
        let mounted = Mounted(roots);
        let (_engine, runtime) = runtime_over(dir.path());
        let period = Duration::from_secs(30);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        let stop = AtomicBool::new(true);
        let mut options = StorageManagerOptions::default();
        let tick = |state: &mut ShardRoundState, options: &StorageManagerOptions| {
            assert!(runtime.run_storage_manager_tick_until(SHARD, options, state, period, &stop).is_empty());
            assert!(state.last_slab_tally_publish.is_none());
            assert!(state.last_index_meta_refresh.is_none());
        };
        options.enable_prepare = false;
        tick(&mut state, &options);
        assert_eq!(runtime.inner.stats.lock().unwrap().storage_manager_round_runs, 0);
        options.enable_prepare = true;
        tick(&mut state, &options);
        {
            let stats = runtime.inner.stats.lock().unwrap();
            assert_eq!(stats.storage_manager_prepare_runs, 1);
            assert_eq!(stats.storage_manager_stage_timing.len(), 1);
            assert_eq!(stats.storage_manager_stage_timing["prepare"].rounds_executed, 1);
            assert_eq!(stats.storage_manager_round_runs, 1);
        }
        stop_shared_roots(&mounted.0);
        serve_shared_roots(&mounted.0, backend, "stop/").unwrap();
        tick(&mut state, &options);
        let stats = runtime.inner.stats.lock().unwrap();
        assert_eq!(stats.storage_manager_prepare_runs, 1);
        assert_eq!(stats.storage_manager_round_runs, 1);
    }

    #[test]
    fn matrixobject_failed_prepare_times_only_the_attempt_and_retry_counts_once() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) {
                tick_probe::FAIL_NEXT_PREPARE.with(|flag| flag.set(None));
                stop_shared_roots(&self.0);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "tick-retry/").unwrap();
        let _mounted = Mounted(roots);
        let (_engine, runtime) = runtime_over(dir.path());
        let options = StorageManagerOptions::default();
        let period = Duration::from_secs(30);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        tick_probe::FAIL_NEXT_PREPARE.with(|flag| flag.set(Some(SHARD)));
        runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
        {
            let stats = runtime.inner.stats.lock().unwrap();
            assert_eq!(stats.storage_manager_prepare_runs, 1);
            assert_eq!(stats.storage_manager_prepare_failures, 1);
            assert_eq!(stats.storage_manager_stage_timing.len(), 1);
            assert_eq!(stats.storage_manager_stage_timing["prepare"].rounds_executed, 1);
            assert_eq!(stats.storage_manager_round_runs, 0);
            assert_eq!(stats.storage_manager_round_us_total, 0);
            assert_eq!(stats.storage_manager_round_us_max, 0);
            assert_eq!(stats.storage_manager_slowest_tick_us, 0);
        }
        runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
        let stats = runtime.inner.stats.lock().unwrap();
        assert_eq!(stats.storage_manager_prepare_runs, 2);
        assert_eq!(stats.storage_manager_prepare_failures, 1);
        assert_eq!(stats.storage_manager_stage_timing["prepare"].rounds_executed, 2);
        assert_eq!(stats.storage_manager_stage_timing["reap_metrics"].rounds_executed, 1);
        assert_eq!(stats.storage_manager_round_runs, 1);
        assert_eq!(stats.storage_manager_round_us_total, stats.storage_manager_round_us_max);
    }

    #[test]
    fn matrixobject_round_ends_at_failed_prepare_or_displaced_page_commit() {
        use crate::served_storage::{create_dir_all, serve_root_from_object_store_batched,
            stop_serving_root, ServedRootOwnershipLost};
        struct Mounted(std::path::PathBuf, std::path::PathBuf);
        impl Drop for Mounted {
            fn drop(&mut self) {
                FAIL_ROUND_PREPARE.with(|flag| flag.set(false));
                stop_serving_root(&self.0);
                stop_serving_root(&self.1);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let old = dir.path().join("blocks");
        let next = dir.path().join("next");
        let _mounted = Mounted(old.clone(), next.clone());
        let backend = crate::served_storage::tests::matrixobject();
        serve_root_from_object_store_batched(&old, backend.clone(), "round/").unwrap();
        let (engine, runtime) = runtime_over(dir.path());
        let _physical = crate::engine::value_once_in_test(false);
        write(&engine, 0);
        engine.block_store().append_block_of_object_for_shard(
            SHARD, b"page recipient", None, None, 0,
        ).unwrap();
        let options = StorageManagerOptions {
            enable_prepare: true, enable_wal_reclaim: true, min_undumped_wal_records: 1,
            enable_expire: true, enable_metrics_reap: true, ..StorageManagerOptions::default()
        };
        let index = engine.index_log_store();
        let before = index.dumped_wal_sequence(SHARD).unwrap();
        let dirty = engine.dirty_bucket_count(SHARD);
        assert!(dirty > 0);
        FAIL_ROUND_PREPARE.with(|flag| flag.set(true));
        let failed = runtime.run_storage_manager_once(SHARD, options.clone());
        assert_eq!(failed.status.code, "maintenance_prepare_failed");
        assert_eq!(failed.executed_stages, ["prepare"]);
        assert_eq!(runtime.inner.stats.lock().unwrap().storage_manager_round_runs, 0);
        assert!(failed.metrics_reap.is_none());
        assert_eq!(index.dumped_wal_sequence(SHARD).unwrap(), before);
        assert_eq!(engine.dirty_bucket_count(SHARD), dirty);
        let reached = std::rc::Rc::new(std::cell::Cell::new(false));
        let marker = reached.clone();
        let report = engine.block_store().with_during_next_sync_for_test(move || {
            serve_root_from_object_store_batched(&next, backend, "round/").unwrap();
            let err = create_dir_all(old.join("refused")).unwrap_err();
            assert!(err.get_ref().is_some_and(|e| e.is::<ServedRootOwnershipLost>()));
            marker.set(true);
        }, || runtime.run_storage_manager_once(SHARD, options));
        assert!(reached.get());
        assert!(TemporalEngine::is_dump_stream_aborted(&report.status));
        assert_eq!(report.executed_stages, ["prepare", "reclaim_wal"]);
        assert!(report.metrics_reap.is_none());
        assert!(report.lifecycle_report.is_none());
        assert_eq!(index.dumped_wal_sequence(SHARD).unwrap(), before);
        assert_eq!(engine.dirty_bucket_count(SHARD), dirty);
    }

    #[test]
    fn matrixobject_page_round_commits_queued_index_before_wal_only_trim() {
        check_page_commit_retry(false);
    }

    #[test]
    fn matrixobject_failed_page_barrier_keeps_the_scan_cursor_for_retry() {
        check_page_commit_retry(true);
    }

    fn check_page_commit_retry(through_step: bool) {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Reset(SharedRoots);
        impl Drop for Reset {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
                stop_shared_roots(&self.0);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "trim/").unwrap();
        let _reset = Reset(roots);
        let _flusher = crate::index_log::flusher_in_test(false);
        crate::wal::set_wal_segment_bytes_for_test(Some(1024));
        let (engine, runtime) = runtime_over(dir.path());
        for _ in 0..4 {
            for item in 0..128 { write(&engine, item); }
        }
        let wal = engine.write_ahead_log_store();
        wal.flush(SHARD).unwrap();
        let options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 1,
            max_dump_buckets_per_round: 0, enable_block_gc: true, ..Default::default()
        };
        let dump = runtime.run_storage_manager_once_with_report_details(
            SHARD, options_for_slot(&options, HeavySlot::WalReclaim), false,
        );
        assert!(dump.status.ok && dump.wal_reclaim_round.dumped);
        let before = wal.sealed_wal_pieces(SHARD);
        assert!(before.len() >= 3);
        let log = engine.index_log_store();
        log.commit_queued(SHARD).unwrap();
        let _queued = crate::index_log::group_write_in_test(true);
        log.refresh_meta(SHARD).unwrap();
        assert_eq!(log.queued_records_for_test(SHARD), 1);
        let page = || runtime.run_storage_manager_once_with_report_details(
            SHARD, options_for_slot(&options, HeavySlot::PageGc), false,
        );
        let mut cursor = BlockGcCursor { after_slab_id: Some(17), ..Default::default() };
        let mut budget = StageBudget::new(Duration::from_secs(10), 1);
        let masked = options_for_slot(&options, HeavySlot::PageGc);
        let context = StageContext { options: &masked, plan: None };
        crate::index_log::fail_next_pending_index_write_for_test();
        let failed = if through_step {
            let (step, failed) = BlockGcStage { runtime: &runtime }.run(
                SHARD, &mut cursor, &mut budget, &context,
            );
            assert_eq!(step.status.code, "index_commit_before_wal_trim_failed");
            assert_eq!(step.progress, StageProgress::More);
            assert_eq!(step.work_done, 0);
            assert_eq!(budget.work_left(), 1);
            assert_eq!(cursor.after_slab_id, Some(17));
            assert!(cursor.victim.is_none());
            assert!(cursor.log_front_seen.is_none());
            assert!(cursor.sealed_pieces.is_empty());
            failed
        } else {
            page()
        };
        assert_eq!(failed.status.code, "index_commit_before_wal_trim_failed");
        assert!(failed.page_log_reclaim.is_none());
        assert!(failed.gc_report.is_none());
        assert_eq!(wal.sealed_wal_pieces(SHARD), before);
        assert_eq!(log.queued_records_for_test(SHARD), 0);
        assert_eq!(log.retry_frames_for_test(SHARD), 1);
        let mut budget = StageBudget::new(Duration::from_secs(10), 1);
        let (step, retry) = BlockGcStage { runtime: &runtime }.run(
            SHARD, &mut cursor, &mut budget, &context,
        );
        assert!(retry.status.ok);
        assert_eq!(retry.page_log_reclaim.unwrap().wal_segments_dropped, 1);
        assert!(retry.gc_report.is_none());
        assert_eq!(step.progress, StageProgress::More);
        assert_eq!(step.work_done, 1);
        assert_eq!(budget.work_left(), 0);
        assert_eq!(cursor.after_slab_id, Some(17));
        assert_eq!(wal.sealed_wal_pieces(SHARD), before[1..]);
        assert_eq!(log.retry_frames_for_test(SHARD), 0);
        assert_eq!(log.queued_records_for_test(SHARD), 0);
    }

    #[test]
    fn productive_dump_stream_takeover_stops_the_tick_before_later_stages() {
        use crate::served_storage::{create_dir_all, serve_root_from_object_store_batched,
            stop_serving_root, ServedRootOwnershipLost};
        use std::path::PathBuf;

        struct StopRoots(Vec<PathBuf>);
        impl Drop for StopRoots {
            fn drop(&mut self) {
                for root in &self.0 {
                    stop_serving_root(root);
                }
            }
        }

        let root = tempfile::tempdir().unwrap();
        let old_blocks = root.path().join("old/blocks");
        let successor = root.path().join("new/blocks");
        let peer_blocks = root.path().join("peer/blocks");
        let backend = crate::served_storage::tests::matrixobject();
        let _cleanup = StopRoots(vec![old_blocks.clone(), successor.clone(), peer_blocks.clone()]);
        serve_root_from_object_store_batched(&old_blocks, backend.clone(), "selected/").unwrap();
        serve_root_from_object_store_batched(&peer_blocks, backend.clone(), "peer/").unwrap();
        let (engine, runtime) = runtime_over(&root.path().join("old"));
        let (peer_engine, peer_runtime) = runtime_over(&root.path().join("peer"));
        let _physical = crate::engine::value_once_in_test(false);
        for owner in [&engine, &peer_engine] {
            write(owner, 0);
            assert!(owner.dirty_bucket_count(SHARD) > 0);
            owner.block_store().append_block_of_object_for_shard(
                SHARD, b"page recipient", None, None, 0,
            ).unwrap();
        }
        let index = engine.index_log_store();
        let before = index.dumped_wal_sequence(SHARD).unwrap();
        let options = StorageManagerOptions {
            enable_prepare: false,
            enable_wal_reclaim: true,
            min_undumped_wal_records: 1,
            enable_expire: true,
            enable_metrics_reap: true,
            ..StorageManagerOptions::default()
        };
        let stop = AtomicBool::new(false);
        let period = Duration::from_secs(1);
        let overdue = std::time::Instant::now() - period * 2;
        let mut state = ShardRoundState::new(overdue, period);
        let parked = std::rc::Rc::new(std::cell::Cell::new(false));
        let reached = parked.clone();
        let reports = engine.block_store().with_during_next_sync_for_test(move || {
            serve_root_from_object_store_batched(&successor, backend, "selected/").unwrap();
            let first = create_dir_all(old_blocks.join("refused")).unwrap_err();
            assert!(first.get_ref().is_some_and(|cause| cause.is::<ServedRootOwnershipLost>()));
            reached.set(true);
        }, || {
            runtime.run_storage_manager_tick_until(
                SHARD, &options, &mut state, period, &stop,
            )
        });
        assert!(parked.get(), "the real Page barrier was not reached");
        assert!(stop.load(Ordering::Relaxed));
        let [(HeavySlot::WalReclaim, report)] = reports.as_slice() else {
            panic!("the lost writer must stop the remaining stages: {reports:?}");
        };
        assert!(TemporalEngine::is_dump_stream_aborted(&report.status));
        assert!(report.lifecycle_report.is_none());
        assert_eq!(index.dumped_wal_sequence(SHARD).unwrap(), before);
        {
            let stats = runtime.inner.stats.lock().unwrap();
            assert!(!stats.storage_manager_stage_timing.contains_key("expire"));
            assert!(!stats.storage_manager_stage_timing.contains_key("reap_metrics"));
        }
        let mut peer_state = ShardRoundState::new(overdue, period);
        let peer = peer_runtime.run_storage_manager_tick(
            SHARD, &options, &mut peer_state, period,
        );
        assert!(peer.iter().any(|(slot, report)| *slot == HeavySlot::WalReclaim && report.wal_reclaim_round.dumped));
    }

    #[test]
    fn idle_tick_updates_warm_rows_and_keeps_inclusive_stage_samples() {
        let dir = tempfile::tempdir().unwrap();
        let (_engine, runtime) = runtime_over(dir.path());
        for us in [0, 9, 2] {
            {
                let mut stats = runtime.inner.stats.lock().unwrap();
                DataNodeRuntime::record_stage_elapsed(&mut stats, "reclaim_page", us);
                DataNodeRuntime::record_stage_elapsed(&mut stats, "compact_pages", us);
            }
            runtime.record_tick_timings(std::time::Instant::now(), vec![
                ("prepare", us), ("reclaim_page", 100), ("compact_pages", 101),
            ]);
        }
        let mut stats = runtime.inner.stats.lock().unwrap();
        for name in ["prepare", "reclaim_page", "compact_pages"] {
            let row = &stats.storage_manager_stage_timing[name];
            assert_eq!((row.rounds_executed, row.total_us, row.max_us), (3, 11, 9));
        }
        let row = stats.storage_manager_stage_timing.get_mut("prepare").unwrap();
        row.rounds_executed = u64::MAX;
        row.total_us = u64::MAX - 1;
        DataNodeRuntime::record_stage_elapsed(&mut stats, "prepare", 12);
        let row = &stats.storage_manager_stage_timing["prepare"];
        assert_eq!((row.rounds_executed, row.total_us, row.max_us), (u64::MAX, u64::MAX, 12));
    }

    #[test]
    fn compaction_owns_its_tick_time_without_a_second_sample() {
        let dir = tempfile::tempdir().unwrap();
        let (_engine, runtime) = runtime_over(dir.path());
        let options = StorageManagerOptions::default();
        let period = Duration::from_secs(1);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        let mut timed = Vec::new();
        let _ = runtime.tick_heavy_stage(
            SHARD, &options, &mut state, period, HeavySlot::Compaction, &mut timed,
        );
        assert_eq!(timed.len(), 1);
        assert_eq!(timed[0].0, "compact_pages");
        let started = std::time::Instant::now() - Duration::from_millis(1);
        runtime.record_tick_timings(started, timed);
        let stats = runtime.stats();
        assert_eq!(stats.storage_manager_slowest_tick_owner, "compact_pages");
        assert_eq!(stats.storage_manager_stage_timing["compact_pages"].rounds_executed, 1);
    }

    #[test]
    fn matrixobject_dump_bound_skips_only_a_known_subthreshold_claim() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        use crate::types::{Command, CommandResponse, ExecuteRequest};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) {
                stop_shared_roots(&self.0);
            }
        }
        let backend = crate::served_storage::tests::matrixobject();
        let mount = |root: &std::path::Path| {
            let roots = SharedRoots::under(&root.join("indexes"), &root.join("blocks"));
            serve_shared_roots(&roots, backend.clone(), "maintenance/").unwrap();
            Mounted(roots)
        };
        let dir = tempfile::tempdir().unwrap();
        let _mounted = mount(dir.path());
        let (engine, runtime) = runtime_over(dir.path());
        for item in 0..32 {
            write(&engine, item);
        }
        let bytes = engine.undumped_wal_bytes(SHARD);
        assert!(bytes > 0);
        let wal = engine.write_ahead_log_store();
        assert!(wal.served_growth_below(SHARD, bytes + 1));
        assert!(!wal.served_growth_below(SHARD, bytes));
        let mut cursor = WalDumpCursor::default();
        let mut options = StorageManagerOptions {
            min_undumped_wal_bytes: bytes + 1,
            ..Default::default()
        };
        let before = crate::wal::stats_without_rescan_calls_for_test();
        for _ in 0..3 {
            let (step, report) = call(&runtime, &mut cursor, &options);
            assert!(step == StageProgress::Idle && !report.wal_reclaim_round.dumped);
        }
        assert_eq!(crate::wal::stats_without_rescan_calls_for_test(), before);
        options.min_undumped_wal_bytes = bytes;
        let (_, exact) = call(&runtime, &mut cursor, &options);
        assert!(exact.status.ok && exact.wal_reclaim_round.dumped, "{exact:?}");
        write(&engine, 32);
        options.min_undumped_wal_bytes = u64::MAX;
        options.min_undumped_wal_records = 1;
        let (_, record) = call(&runtime, &mut cursor, &options);
        assert!(record.status.ok && record.wal_reclaim_round.dumped, "{record:?}");
    }

    #[test]
    fn matrixobject_tick_preserves_dump_and_dirty_tail_on_a_fresh_disk() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        use crate::types::{Command, CommandResponse, ExecuteRequest};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) {
                stop_shared_roots(&self.0);
            }
        }
        let backend = crate::served_storage::tests::matrixobject();
        let mount = |root: &std::path::Path| {
            let roots = SharedRoots::under(&root.join("indexes"), &root.join("blocks"));
            serve_shared_roots(&roots, backend.clone(), "maintenance/").unwrap();
            Mounted(roots)
        };
        let _physical = crate::engine::value_once_in_test(false);
        {
            let dir = tempfile::tempdir().unwrap();
            let _mounted = mount(dir.path());
            let (engine, runtime) = runtime_over(dir.path());
            for item in 0..32 {
                write(&engine, item);
            }
            let options = StorageManagerOptions {
                min_undumped_wal_records: 1,
                min_undumped_wal_bytes: 1,
                reap_metrics_max_buckets_per_round: 1,
                ..StorageManagerOptions::default()
            };
            let period = Duration::from_secs(30);
            let mut state = ShardRoundState::new(std::time::Instant::now(), period);
            let reports = runtime.run_storage_manager_tick(SHARD, &options, &mut state, period);
            assert!(reports.iter().any(|(slot, r)| {
                *slot == HeavySlot::WalReclaim && r.wal_reclaim_round.dumped
            }));
            let stats = runtime.stats();
            for stage in ["prepare", "reclaim_wal", "expire", "evict", "reclaim_page",
                "reclaim_index", "compact_pages", "reap_metrics"] {
                assert_eq!(stats.storage_manager_stage_timing[stage].rounds_executed, 1, "{stage}");
            }
            assert!(runtime.metrics_reap_step(SHARD, &options).bucket_gauges.len() <= 1);
            let zero = StorageManagerOptions { reap_metrics_max_buckets_per_round: 0, ..options };
            assert!(runtime.metrics_reap_step(SHARD, &zero).bucket_gauges.is_empty());
            for item in 32..48 {
                write(&engine, item);
            }
            assert!(engine.dirty_bucket_count(SHARD) > 0);
            engine.write_ahead_log_store().flush(SHARD).unwrap();
        }
        let fresh = tempfile::tempdir().unwrap();
        let _mounted = mount(fresh.path());
        let (engine, _runtime) = runtime_over(fresh.path());
        for item in 0..48 {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringGet { key: format!("wal-dump-stage-{item:07}") },
            });
            assert!(response.status.ok, "{item}: {:?}", response.status);
            assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![b'w'; 64]) });
        }
    }

    /// A server that routes a shard's commands to its own engine, as a consensus group does.
    #[derive(Debug)]
    struct OwnEngine(TemporalEngine);

    impl crate::data_node::ShardLeadershipSource for OwnEngine {
        fn shard_leadership(&self, _: u64) -> crate::data_node::ShardLeadership {
            crate::data_node::ShardLeadership::Leading
        }

        fn shard_storage_engine(&self, _: u64) -> Option<TemporalEngine> {
            Some(self.0.clone())
        }
    }

    #[test]
    fn the_log_stage_dumps_the_engine_that_takes_the_writes() {
        let front_dir = tempfile::tempdir().unwrap();
        let group_dir = tempfile::tempdir().unwrap();
        let (front, runtime) = runtime_over(front_dir.path());
        let (group, _unused) = runtime_over(group_dir.path());
        runtime.set_shard_leadership_source(std::sync::Arc::new(OwnEngine(group.clone())));
        for item in 0..32 {
            write(&group, item);
        }
        assert!(group.dirty_bucket_count(SHARD) > 0);
        assert_eq!(front.dirty_bucket_count(SHARD), 0);
        let options = StorageManagerOptions {
            min_undumped_wal_records: 1,
            max_dump_buckets_per_round: 0,
            ..StorageManagerOptions::default()
        };

        let (_, report) = call(&runtime, &mut WalDumpCursor::default(), &options);

        assert!(report.status.ok && report.wal_reclaim_round.dumped, "{report:?}");
        assert_eq!(group.dirty_bucket_count(SHARD), 0, "the writes stayed undumped");
        assert!(group.storage_dump_wal_sequence(SHARD).unwrap_or(0) > 0);
        assert_eq!(front.storage_dump_wal_sequence(SHARD).unwrap_or(0), 0);
    }

    fn call(runtime: &DataNodeRuntime, cursor: &mut WalDumpCursor, options: &StorageManagerOptions)
        -> (StageProgress, StorageManagerLoopReport)
    {
        let mut budget = StageBudget::new(Duration::from_millis(10), u64::MAX);
        let context = StageContext { options, plan: None };
        let (step, report) = WalDumpStage { runtime }.run(SHARD, cursor, &mut budget, &context);
        (step.progress, report)
    }

    #[test]
    fn exhausted_maintenance_preserves_cursors_and_a_small_refill_bounds_dump() {
        use crate::data_node::compaction_stage::CompactionStage;
        let dir = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(dir.path());
        for item in 0..64 {
            write(&engine, item);
        }
        let dirty = engine.dirty_bucket_count(SHARD);
        assert!(dirty > 1);
        let options = StorageManagerOptions {
            min_undumped_wal_records: 1,
            max_dump_buckets_per_round: 0,
            ..StorageManagerOptions::default()
        };
        let context = StageContext { options: &options, plan: None };
        let mut page = BlockGcCursor { after_slab_id: Some(17), ..Default::default() };
        let mut index = IndexGcCursor { frontier_seen: Some(None), ..Default::default() };
        let mut wal = WalDumpCursor::default();
        let before = dumps();
        for mut budget in [
            StageBudget::new(Duration::ZERO, 10),
            StageBudget::new(Duration::from_secs(1), 0),
        ] {
            let results = [
                WalDumpStage { runtime: &runtime }.step(SHARD, &mut wal, &mut budget, &context),
                BlockGcStage { runtime: &runtime }.step(SHARD, &mut page, &mut budget, &context),
                IndexGcStage { runtime: &runtime }.step(SHARD, &mut index, &mut budget, &context),
                CompactionStage::new(&runtime).step(SHARD, &mut Default::default(), &mut budget, &context),
            ];
            for result in results {
                assert_eq!(result.progress, StageProgress::More);
                assert_eq!(result.work_done, 0);
                assert!(result.status.ok);
            }
            assert_eq!(page.after_slab_id, Some(17));
            assert_eq!(index.frontier_seen, Some(None));
            assert_eq!(engine.dirty_bucket_count(SHARD), dirty);
            assert_eq!(dumps(), before);
        }
        let mut budget = StageBudget::new(Duration::from_secs(1), 1);
        let step = WalDumpStage { runtime: &runtime }.step(SHARD, &mut wal, &mut budget, &context);
        assert!(step.status.ok, "{:?}", step.status);
        assert_eq!(step.work_done, 1);
        assert_eq!(budget.work_left(), 0);
        assert_eq!(dumps(), before + 1);
    }

    fn snapshots() -> u64 {
        PRESSURE_SNAPSHOT_BUILDS.with(std::cell::Cell::get)
    }

    fn dumps() -> u64 {
        WAL_STAGE_DUMP_CALLS.with(std::cell::Cell::get)
    }

    fn idle_ticks_build_nothing(plant: bool) -> (u64, u64) {
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(root.path());
        for item in 0..32 {
            write(&engine, item);
        }
        // NON-VACUITY: the shard is dirty, so only the byte gate keeps the stage idle.
        assert!(engine.dirty_bucket_count(SHARD) > 0, "CONTROL: the writes dirtied no bucket");
        let options = StorageManagerOptions::default();
        assert!(engine.undumped_wal_bytes(SHARD) < options.min_undumped_wal_bytes,
            "CONTROL: the fixture is over the shipped byte gate");
        let mut cursor = WalDumpCursor::default();
        WAL_DUMP_STAGE_ASKS_THE_ROUND_FOR_PLANT.with(|cell| cell.set(plant));
        let (snapshots_before, dumps_before) = (snapshots(), dumps());
        for tick in 0..3 {
            let (progress, report) = call(&runtime, &mut cursor, &options);
            assert_eq!(progress, StageProgress::Idle, "tick {tick} was not idle");
            assert!(report.skipped_stages.iter().any(|stage| stage == "reclaim_wal_idle"));
        }
        WAL_DUMP_STAGE_ASKS_THE_ROUND_FOR_PLANT.with(|cell| cell.set(false));
        (snapshots() - snapshots_before, dumps() - dumps_before)
    }

    /// AN IDLE TICK BUILDS NOTHING: a dirty shard under the byte gate answers idle three times
    /// without a pressure snapshot or a dump's plan.
    #[test]
    fn an_idle_log_dump_tick_builds_no_snapshot_and_no_plan() {
        let (snapshots, dumps) = idle_ticks_build_nothing(false);
        assert_eq!(snapshots, 0, "an idle tick built {snapshots} pressure snapshot(s)");
        assert_eq!(dumps, 0, "an idle tick started {dumps} dump(s)");
    }

    /// Every model after a log-stage dump, a relocation of the fill's log pieces, a second dump, a
    /// trim and a reopen. Returns (strings the first dump moved, the trim floor after the first dump,
    /// the trim floor after the relocation and the second dump, reads that differ after the reopen).
    fn every_model_after_a_dump_a_relocation_and_a_trim(plant: bool) -> (usize, u64, u64, usize) {
        use crate::types::{Command, ExecuteRequest};
        let _value_once = crate::engine::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let run = |engine: &TemporalEngine, command: Command| {
            let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
            assert!(response.status.ok, "{:?}", response.status);
            format!("{:?}", response.response)
        };
        let reads = || {
            let mut reads: Vec<Command> = (0..48usize)
                .map(|item| Command::StringGet { key: format!("model-string-{item:03}") })
                .collect();
            reads.push(Command::HashGetAll { key: "model-hash".into() });
            reads.push(Command::SetMembers { key: "model-set".into() });
            reads.push(Command::ZSetRange { key: "model-zset".into(), start: 0, stop: -1, rev: false });
            reads.push(Command::ListRange { key: "model-list".into(), start: 0, stop: -1 });
            reads.push(Command::SequenceQuery {
                key: "model-series".into(), start_ms: 0, end_ms: u64::MAX, count: 1_000, filters: Vec::new(),
            });
            reads
        };
        let (moved, floor_after_dump, floor_after_relocation, expected) = {
            let (engine, runtime) = runtime_over(root.path());
            for item in 0..48usize {
                run(&engine, Command::StringSet { key: format!("model-string-{item:03}"), value: vec![item as u8; 64] });
                run(&engine, Command::HashSet { key: "model-hash".into(), field: format!("f{item:03}"), value: vec![item as u8; 24] });
                run(&engine, Command::SetAdd { key: "model-set".into(), member: format!("m{item:03}").into_bytes() });
                run(&engine, Command::ZSetAdd { key: "model-zset".into(), member: format!("z{item:03}").into_bytes(), score: item as f64 });
                run(&engine, Command::ListPush { key: "model-list".into(), member: format!("l{item:03}").into_bytes(), left: false });
                run(&engine, Command::SequenceAdd {
                    key: "model-series".into(),
                    rows: vec![crate::types::SequenceFeatureRow {
                        timestamp_ms: 1_000 + item as u64, gid: item as u64, action_type: 1, duration: 2, author_id: 3,
                    }],
                });
            }
            let fill_end = engine.write_ahead_log_store().stats_without_rescan(SHARD).last_sequence;
            let expected: Vec<String> = reads().into_iter().map(|read| run(&engine, read)).collect();
            // NON-VACUITY: the fill's strings are in the log for a dump to move or leave.
            assert!(engine.wal_resident_block_count(SHARD) > 0, "CONTROL: no string was log-resident");
            let options = StorageManagerOptions {
                enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
                max_dump_buckets_per_round: 0, ..Default::default()
            };
            WAL_STAGE_MOVES_STRINGS_FOR_PLANT.with(|cell| cell.set(plant));
            let first = runtime.run_wal_reclaim_slot_for_test(SHARD, &options);
            WAL_STAGE_MOVES_STRINGS_FOR_PLANT.with(|cell| cell.set(false));
            assert!(first.status.ok && first.wal_reclaim_round.dumped, "{first:?}");
            let moved = first.wal_reclaim_round.moved_blocks;
            let resident = engine.wal_resident_block_count(SHARD);
            assert_eq!(resident == 0, plant, "resident strings after first dump: {resident}");
            let floor_after_dump =
                engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new()).retain_from_wal_sequence;
            // THE LOG FREES BY PIECE RELOCATION: the collector's piece step over the fill's
            // sequences, then a dump that captures the new addresses, then the trim.
            engine.relocate_wal_piece_values(SHARD, 1, fill_end);
            assert_eq!(engine.wal_resident_block_count(SHARD), 0, "CONTROL: a fill string stayed in the log");
            let second = runtime.run_wal_reclaim_slot_for_test(SHARD, &options);
            // The planted mover already published every string in the first
            // dump. With no relocation left, a second dump would be spurious.
            assert!(second.status.ok, "{second:?}");
            assert_eq!(second.wal_reclaim_round.dumped, !plant, "{second:?}");
            let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
            let floor_after_relocation = plan.retain_from_wal_sequence;
            if plant {
                assert_eq!(floor_after_relocation, floor_after_dump);
            }
            let trimmed = engine.apply_storage_wal_reclaim(plan);
            assert!(trimmed.wal_records_removed > 0, "DENOMINATOR: the trim removed nothing: {trimmed:?}");
            (moved, floor_after_dump, floor_after_relocation, expected)
        };
        // EVERY KEY, AFTER A REOPEN: each read answers as it did before the dump.
        let (reopened, _runtime) = runtime_over(root.path());
        let differ = reads()
            .into_iter()
            .zip(&expected)
            .filter(|(read, want)| run(&reopened, read.clone()) != **want)
            .count();
        (moved, floor_after_dump, floor_after_relocation, differ)
    }

    /// THE LOG DUMP MOVES NO STRING, AND LOG-PIECE RELOCATION IS WHAT FREES THE LOG. A log-stage
    /// dump leaves the fill's strings in the log, so the trim floor stays at the oldest of them;
    /// relocating the fill's pieces and dumping again moves the floor past the fill, the trim then
    /// removes records, and after a reopen every string, hash field, set and sorted-set member,
    /// list item and counter row reads back as it did. PLANT: `WAL_STAGE_MOVES_STRINGS_FOR_PLANT`
    /// restores the dump's string move; `a_log_dump_planted_to_move_strings_moves_them` requires it.
    #[test]
    fn a_log_dump_moves_no_string_and_relocation_frees_the_log() {
        let (moved, floor_after_dump, floor_after_relocation, differ) =
            every_model_after_a_dump_a_relocation_and_a_trim(false);
        eprintln!("moved={moved} floor_after_dump={floor_after_dump}             floor_after_relocation={floor_after_relocation} differ={differ}");
        assert_eq!(moved, 0, "the log-stage dump moved {moved} string(s) out of the log");
        assert!(floor_after_relocation > floor_after_dump,
            "relocation did not move the trim floor: {floor_after_dump} then {floor_after_relocation}");
        assert_eq!(differ, 0, "{differ} read(s) changed after the dump, relocation, trim and reopen");
    }

    #[test]
    fn a_log_dump_planted_to_move_strings_moves_them() {
        let (moved, _, _, differ) = every_model_after_a_dump_a_relocation_and_a_trim(true);
        assert!(moved > 0, "PLANT: the dump was planted to move strings and moved none");
        assert_eq!(differ, 0, "the planted run changed {differ} read(s)");
    }

    /// A quiet store: old strings and hash fields in the log, everything dumped, no writes, then
    /// `ticks` rounds of the log-dump slot at the shipped options. Returns (log-resident blocks
    /// before the first dump, after it, dumps the ticks started).
    fn quiet_store_ticks(plant: bool, ticks: usize, options: StorageManagerOptions) -> (usize, usize, u64) {
        let _value_once = crate::engine::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(root.path());
        // Containers written on the log-carried path keep their elements in the log until a dump
        // moves them, so the first dump below runs the container mover.
        let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
        assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
        for item in 0..2_000 {
            write(&engine, item);
        }
        for item in 0..64usize {
            for field in 0..4usize {
                assert!(engine.execute(crate::types::ExecuteRequest { shard_id: SHARD,
                    command: crate::types::Command::HashSet {
                        key: format!("quiet-hash-{item:03}"), field: format!("f{field}"), value: vec![b'h'; 24],
                    },
                }).status.ok);
            }
        }
        let before_dump = engine.wal_resident_block_count(SHARD);
        // One dump through the byte gate opened, so the ticks start from a clean dirty set.
        let forced = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let first = runtime.run_wal_reclaim_slot_for_test(SHARD, &forced);
        assert!(first.status.ok && first.wal_reclaim_round.dumped, "{first:?}");
        let resident = engine.wal_resident_block_count(SHARD);
        // A move after capture leaves real address changes for the next
        // round. Move again only if that round actually dumped.
        let after_capture = || {
            if plant {
                assert!(engine.materialize_periodic_resident_blocks(SHARD, 32) > 0);
            }
        };
        after_capture();
        let before = dumps();
        for _ in 0..ticks {
            let report = runtime.run_wal_reclaim_slot_for_test(SHARD, &options);
            assert!(report.status.ok, "{report:?}");
            if report.wal_reclaim_round.dumped {
                after_capture();
            }
        }
        (before_dump, resident, dumps() - before)
    }

    /// A QUIET STORE DOES NOT DUMP. With old strings and hash fields in the log and no write, the
    /// shipped gate has nothing to answer: eight rounds start no dump. The shape this replaced
    /// moved strings inside every dump, the move left buckets dirty after capture, and that
    /// opened the next round's dump, so the stage dumped back to back with no writes at all. The
    /// first dump moves the hash fields, and the container mover marks their keys dirty before
    /// that dump's capture, so the same dump clears them and they cannot open the next one.
    /// PLANT: move after capture under a one-byte gate in `a_quiet_store_planted_to_move_strings_keeps_dumping`.
    #[test]
    fn a_quiet_store_with_old_strings_in_the_log_does_not_dump() {
        let (before_dump, resident, dumps) = quiet_store_ticks(false, 8, StorageManagerOptions::default());
        eprintln!("before_dump={before_dump} after_dump={resident} dumps={dumps}");
        // NON-VACUITY: the first dump ran the container mover, and the old strings stayed.
        assert!(resident < before_dump, "CONTROL: the first dump moved no hash field ({before_dump} then {resident})");
        assert_eq!(before_dump, 2_256);
        assert_eq!(resident, 2_000);
        assert_eq!(dumps, 0, "a quiet store started {dumps} dump(s) in 8 rounds");
    }

    #[test]
    fn a_quiet_store_planted_to_move_strings_keeps_dumping() {
        let options = StorageManagerOptions { min_undumped_wal_bytes: 1, ..Default::default() };
        let (_, _, clean) = quiet_store_ticks(false, 8, options.clone());
        assert_eq!(clean, 0);
        let (_, _, dumps) = quiet_store_ticks(true, 8, options);
        assert!(dumps >= 2, "PLANT: the move after capture started only {dumps} dump(s) in 8 rounds");
    }

    /// Strings written, then the explicit storage-manager cycle. Returns (strings the cycle reported
    /// moving, log-resident strings before, log-resident strings after).
    fn strings_through_the_explicit_cycle(plant: bool) -> (usize, usize, usize) {
        let _value_once = crate::engine::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let (engine, _runtime) = runtime_over(root.path());
        for item in 0..32 {
            write(&engine, item);
        }
        let before = engine.wal_resident_block_count(SHARD);
        // NON-VACUITY: the strings are in the log for the cycle to move or leave.
        assert!(before > 0, "CONTROL: no string was log-resident");
        crate::engine::CYCLE_MOVES_STRINGS_FOR_PLANT.with(|cell| cell.set(plant));
        let report = engine.run_storage_manager_cycle(StorageManagerCycleRequest {
            shard_id: SHARD, enable_wal_reclaim: true, max_dump_buckets_per_round: 0, ..Default::default()
        });
        crate::engine::CYCLE_MOVES_STRINGS_FOR_PLANT.with(|cell| cell.set(false));
        let moved = report.stages.iter()
            .find(|stage| stage.stage == "reclaim_wal")
            .map_or(0, |stage| stage.wal_resident_blocks_materialised);
        (moved, before, engine.wal_resident_block_count(SHARD))
    }

    /// THE EXPLICIT CYCLE MOVES NO STRING: every string written stays log-resident through it.
    #[test]
    fn an_explicit_cycle_moves_no_string_out_of_the_log() {
        let (moved, before, after) = strings_through_the_explicit_cycle(false);
        assert_eq!(moved, 0, "the explicit cycle moved {moved} string(s)");
        assert_eq!(after, before, "log-resident strings went from {before} to {after} through the cycle");
    }

    #[test]
    fn an_explicit_cycle_planted_to_move_strings_moves_them() {
        let (moved, before, after) = strings_through_the_explicit_cycle(true);
        assert!(moved > 0 && after < before, "PLANT: moved {moved}, resident {before} -> {after}");
    }

    /// Strings written one by one. Returns (log-resident strings after the writes, keys that do not
    /// read back after a reopen).
    fn strings_through_the_write_path(plant: bool) -> (usize, usize) {
        let _value_once = crate::engine::value_once_in_test(true);
        let root = tempfile::tempdir().unwrap();
        let resident = {
            let (engine, _runtime) = runtime_over(root.path());
            crate::engine::WRITE_PATH_MOVES_STRINGS_FOR_PLANT.with(|cell| cell.set(plant));
            for item in 0..64 {
                write(&engine, item);
            }
            crate::engine::WRITE_PATH_MOVES_STRINGS_FOR_PLANT.with(|cell| cell.set(false));
            engine.wal_resident_block_count(SHARD)
        };
        let (reopened, _runtime) = runtime_over(root.path());
        let lost = (0..64usize).filter(|item| {
            reopened.execute(crate::types::ExecuteRequest { shard_id: SHARD,
                command: crate::types::Command::StringGet { key: format!("wal-dump-stage-{item:07}") },
            }).response != crate::types::CommandResponse::Bytes { value: Some(vec![b'w'; 64]) }
        }).count();
        (resident, lost)
    }

    /// A WRITE MOVES NO STRING OUT OF THE LOG: all 64 stay log-resident, each holding only its
    /// location, and every one reads back after a reopen.
    #[test]
    fn a_string_write_moves_no_string_out_of_the_log() {
        let (resident, lost) = strings_through_the_write_path(false);
        assert_eq!(resident, 64, "{resident} of 64 strings stayed log-resident");
        assert_eq!(lost, 0, "{lost} key(s) did not read back after a reopen");
    }

    #[test]
    fn a_string_write_planted_to_sweep_moves_strings_out() {
        let (resident, lost) = strings_through_the_write_path(true);
        assert!(resident < 64, "PLANT: the planted sweep left all {resident} strings in the log");
        assert_eq!(lost, 0, "the planted run lost {lost} key(s)");
    }

    /// PLANT: asking the round's snapshot before the gate is the shape the stage replaced, and the
    /// first test's assertion must see it.
    #[test]
    fn a_log_dump_stage_that_asks_the_round_builds_a_snapshot_every_idle_tick() {
        let (snapshots, _) = idle_ticks_build_nothing(true);
        assert_eq!(snapshots, 3, "PLANT: the stage asked the round and built {snapshots} snapshot(s)");
    }

    /// A DUE TICK DUMPS, THEN THE STAGE IS IDLE AGAIN: over a one-byte gate the stage dumps through
    /// the shared dump, clears the dirty set, and the next tick answers idle with nothing built.
    #[test]
    fn a_due_log_dump_tick_dumps_and_the_next_is_idle() {
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(root.path());
        for item in 0..32 {
            write(&engine, item);
        }
        let options = StorageManagerOptions { min_undumped_wal_bytes: 1, ..StorageManagerOptions::default() };
        let mut cursor = WalDumpCursor::default();
        let before = snapshots();
        let (progress, report) = call(&runtime, &mut cursor, &options);
        assert_eq!(progress, StageProgress::Done);
        assert!(report.wal_reclaim_round.dumped, "the due tick did not dump: {:?}", report.wal_reclaim_round);
        assert!(report.executed_stages.iter().any(|stage| stage == "reclaim_wal"));
        assert_eq!(engine.dirty_bucket_count(SHARD), 0, "the dump left buckets dirty");
        let (progress, _) = call(&runtime, &mut cursor, &options);
        assert_eq!(progress, StageProgress::Idle, "the tick after the dump was not idle");
        assert_eq!(snapshots() - before, 0, "the stage built a pressure snapshot");
    }
}

#[cfg(test)]
mod index_gc_stage_tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn actual_periodic_pressure_resumes_before_a_planted_idle_memo_with_physical_work() {
        use std::io::{BufReader, Read};
        const MAX_REFRESH_RECORDS: usize = 32_768;
        const MAX_SETUP_BYTES: u64 = 8 * 1024 * 1024;
        const MAX_INPUT_FRAMES: usize = 65_536;
        const FRAME_BUDGET: usize = 3;
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) { crate::index_log::set_index_log_segment_bytes_for_test(None); }
        }
        let _reset = Reset;
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        let _group = crate::index_log::group_write_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::seed_active_validation_for_test(root.path());
        engine.flush_shard_index(1);
        {
            let _placement = crate::engine::value_once_in_test(false);
            for i in 0..1100 {
                let key = format!("pressure-stage-{i}-{}", "x".repeat(1024));
                let response = engine.execute(crate::types::ExecuteRequest { shard_id: 1,
                    command: crate::types::Command::StringSet { key, value: vec![7; 128] } });
                assert!(response.status.ok, "{response:?}");
            }
        }
        let log = engine.index_log_store();
        log.commit_queued(1).unwrap();
        let frontier_before_refresh = log.dumped_wal_sequence(1).unwrap();
        assert!(frontier_before_refresh.is_some());
        let threshold = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
        let mut refresh_records = 0usize;
        // Default command records carry no items. Build actual pressure through
        // the same metadata refresh used by prepare, without changing either mode or gate.
        while log.log_len_bytes_unflushed(1) < threshold {
            assert!(refresh_records < MAX_REFRESH_RECORDS,
                "bounded metadata setup appended {refresh_records} records but has {} bytes below {threshold}",
                log.log_len_bytes_unflushed(1));
            for _ in refresh_records..(refresh_records + 32).min(MAX_REFRESH_RECORDS) {
                assert!(log.refresh_meta(1).unwrap() > 0);
            }
            refresh_records = (refresh_records + 32).min(MAX_REFRESH_RECORDS);
            log.commit_queued(1).unwrap();
            assert!(log.log_len_bytes_unflushed(1) <= MAX_SETUP_BYTES,
                "metadata setup exceeded its encoded-byte admission cap");
        }
        assert!(refresh_records > 0, "the default compact writes must need real metadata pressure");
        assert_eq!(log.dumped_wal_sequence(1).unwrap(), frontier_before_refresh,
            "metadata refresh must not publish a new dumped frontier");
        eprintln!("periodic pressure fixture: refresh_records={refresh_records} encoded_bytes={} threshold={threshold}",
            log.log_len_bytes_unflushed(1));
        assert!(!engine.periodic_index_prefix_pending(1), "this control must enter pressure, not resume retirement");
        assert!(log.log_len_bytes_unflushed(1)
            >= StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold,
            "the actual runtime byte gate must be reached without a threshold override");
        assert!(log.validation_sealed_paths_for_test(1).is_empty(),
            "the no-roll control must census exactly one active source");
        let input_bytes = log.log_len_bytes_unflushed(1);
        assert!(input_bytes <= MAX_SETUP_BYTES);
        let input_frames = {
            let input = std::fs::File::open(log.active_validation_path_for_test(1)).unwrap();
            let end = input.metadata().unwrap().len();
            assert_eq!(end, input_bytes);
            let mut reader = BufReader::new(input.take(end));
            let mut consumed = 0_u64;
            let mut frames = 0_usize;
            while consumed < end {
                let (bytes, _) = crate::log_framing::read_frame(&mut reader).unwrap()
                    .expect("the committed fixed extent must contain a complete physical frame");
                assert!(bytes > 0);
                consumed = consumed.checked_add(u64::try_from(bytes).unwrap())
                    .filter(|&offset| offset <= end).expect("frame exceeds captured extent");
                frames = frames.checked_add(1).unwrap();
                assert!(frames <= MAX_INPUT_FRAMES, "pressure input exceeded its physical-frame cap");
            }
            assert_eq!(consumed, end);
            assert!(crate::log_framing::read_frame(&mut reader).unwrap().is_none());
            assert_eq!(reader.get_ref().get_ref().metadata().unwrap().len(), end);
            frames
        }; // The fixture FD closes before the real pressure cursor opens its own.
        assert!(input_frames > FRAME_BUDGET);
        // Pressure scans every physical frame once. Its final Pending stores Ready;
        // one further invocation consumes that scalar summary, not a second scan.
        let round_limit = input_frames.div_ceil(FRAME_BUDGET).checked_add(1).unwrap();
        assert!(round_limit <= MAX_INPUT_FRAMES.div_ceil(FRAME_BUDGET) + 1);
        eprintln!("periodic pressure census: frames={input_frames} bytes={input_bytes} round_limit={round_limit}");
        log.forget_pressure_cache_for_test(1);
        let mark = log.active_validation_mark_for_test(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 });
        let options = StorageManagerOptions { enable_index_gc: true, index_gc_max_entries_per_round: FRAME_BUDGET, ..Default::default() };
        let context = StageContext { options: &options, plan: None };
        let mut cursor = IndexGcCursor::default();
        let paused = StorageManagerOptions {
            enable_index_gc: true, index_gc_max_entries_per_round: 0, ..Default::default()
        };
        let mut allowance = StageBudget::new(Duration::from_secs(1), 9);
        let pause = StageContext { options: &paused, plan: None };
        let step = IndexGcStage { runtime: &runtime }.run(1, &mut cursor, &mut allowance, &pause).0;
        assert!(step.status.ok);
        assert_eq!(step.progress, StageProgress::Idle);
        assert_eq!(step.work_done, 0);
        assert_eq!(allowance.work_left(), 9);
        assert!(cursor.frontier_seen.is_none() && cursor.publication_seen.is_none());
        assert!(!engine.periodic_index_pressure_pending(1));
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        let mut total = 0;
        let mut completed = false;
        for round in 0..round_limit {
            if round != 0 {
                // An incorrect memo must not hide a saved physical pressure cursor.
                cursor.frontier_seen = Some(log.dumped_wal_sequence(1).ok().flatten());
                cursor.publication_seen = Some(engine.index_gc_image_marker(1));
            }
            let mut budget = StageBudget::new(Duration::from_secs(1), u64::MAX);
            let step = IndexGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context).0;
            assert!(step.status.ok, "{:?}", step.status);
            assert!(step.work_done <= 3);
            if engine.periodic_index_pressure_pending(1) {
                assert!(!engine.periodic_index_prefix_pending(1),
                    "pressure accounting must not include a survivor-prefix continuation");
                assert_eq!(step.progress, StageProgress::More);
                assert!(step.work_done > 0);
                assert_eq!(cursor.frontier_seen, None);
                assert_eq!(log.active_validation_mark_for_test(1), mark);
                total += step.work_done;
            } else {
                assert!(round > 0 && total > 3, "the fixture must actually cross tick boundaries");
                completed = true;
                break;
            }
        }
        assert!(completed);
        assert_eq!(total, u64::try_from(input_frames).unwrap(),
            "the real pressure continuation must charge the entire physical census exactly once");
        let wal = engine.write_ahead_log_store();
        wal.commit_barrier(1, wal.stats(1).last_sequence).unwrap();
        drop(wal); drop(runtime); drop(log); drop(engine);
        let fresh = TemporalEngine::with_local_dirs(1 << 20, root.path().join("pressure-cache"),
            root.path().join("blocks"), root.path().join("indexes"));
        fresh.load_shard(1);
        for i in 0..32 {
            assert_eq!(fresh.execute(crate::types::ExecuteRequest { shard_id: 1,
                command: crate::types::Command::StringGet { key: format!("active-{i}") } }).response,
                crate::CommandResponse::Bytes { value: Some(vec![i as u8; 96]) });
        }
        for i in 0..1100 {
            let key = format!("pressure-stage-{i}-{}", "x".repeat(1024));
            assert_eq!(fresh.execute(crate::types::ExecuteRequest { shard_id: 1,
                command: crate::types::Command::StringGet { key } }).response,
                crate::CommandResponse::Bytes { value: Some(vec![7; 128]) });
        }
    }

    #[cfg(unix)]
    #[test]
    fn multi_piece_survivors_report_more_between_files_before_the_idle_memo() {
        exercise_multi_piece_survivors(false);
    }

    #[cfg(unix)]
    #[test]
    fn matrixobject_multi_piece_survivors_resume_with_small_budgets_and_reopen_on_an_empty_node() {
        exercise_multi_piece_survivors(true);
    }

    #[cfg(unix)]
    fn exercise_multi_piece_survivors(shared: bool) {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Mount(SharedRoots);
        impl Drop for Mount {
            fn drop(&mut self) { stop_shared_roots(&self.0); }
        }
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) { crate::index_log::set_index_log_segment_bytes_for_test(None); }
        }
        let _reset = Reset;
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        let root = tempfile::tempdir().unwrap();
        let backend = shared.then(crate::served_storage::tests::matrixobject);
        let mount = |base: &std::path::Path| backend.as_ref().map(|store| {
            let roots = SharedRoots::under(&base.join("indexes"), &base.join("blocks"));
            serve_shared_roots(&roots, store.clone(), "multi-piece/").unwrap();
            Mount(roots)
        });
        let writer = mount(root.path());
        let engine = TemporalEngine::seed_active_validation_for_test(root.path());
        let log = engine.index_log_store();
        for piece in 0..3u8 {
            crate::index_log::set_index_log_segment_bytes_for_test(Some(1));
            log.refresh_meta(1).unwrap();
            log.commit_queued(1).unwrap();
            crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
            let _placement = crate::engine::value_once_in_test(false);
            for item in 0..6u8 {
                assert!(engine.execute(crate::types::ExecuteRequest { shard_id: 1,
                    command: crate::types::Command::StringSet { key: format!("stage-piece-{piece}-{item}"),
                        value: vec![piece * 6 + item; 128] } }).status.ok);
            }
        }
        engine.publish_active_validation_base_for_test(1).unwrap();
        engine.flush_shard_index(1);
        assert!(log.validation_sealed_paths_for_test(1).len() >= 3);
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        assert!(matches!(engine.start_periodic_index_prefix_for_test(&plan, 1).unwrap().unwrap(),
            crate::index_log::CatalogPrefixStep::Active(crate::index_log::ActiveValidationStep::Pending { physical_frames: 1 })));
        let runtime = DataNodeRuntime::new_without_workers_with_options(engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 });
        let options = StorageManagerOptions { enable_index_gc: true, index_gc_max_entries_per_round: 3, ..Default::default() };
        let context = StageContext { options: &options, plan: None };
        let mut cursor = IndexGcCursor::default();
        cursor.frontier_seen = Some(log.dumped_wal_sequence(1).ok().flatten());
        let mut boundaries = 0;
        let mut complete = false;
        for tick in 0..4096 {
            let allowance = if shared { 1 + tick % 3 } else { u64::MAX };
            let mut budget = StageBudget::new(Duration::from_secs(1), allowance);
            let step = IndexGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context).0;
            assert!(step.status.ok && step.work_done <= allowance.min(3));
            assert_eq!(allowance - budget.work_left(), step.work_done);
            if step.progress == StageProgress::Done { complete = true; break; }
            assert_eq!(step.progress, StageProgress::More);
            assert_eq!(cursor.frontier_seen, None);
            assert!(engine.periodic_index_prefix_pending(1));
            if engine.index_survivor_between_for_test(1).is_some() {
                boundaries += 1;
                assert_eq!(log.active_validation_files_for_test(), 0);
                assert_eq!(log.active_rewrite_bytes_for_test(), 0);
            }
        }
        assert!(complete && boundaries >= 2, "the actual stage must cross real piece boundaries");
        assert!(!engine.periodic_index_prefix_pending(1));
        drop(runtime); drop(log); drop(engine);
        drop(writer);
        let next = tempfile::tempdir().unwrap();
        let base = if shared { next.path() } else { root.path() };
        let _reader = mount(base);
        let fresh = TemporalEngine::with_local_dirs(1 << 20,
            base.join("session-stage-cache"), base.join("blocks"), base.join("indexes"));
        fresh.load_shard(1);
        for piece in 0..3u8 {
            for item in 0..6u8 {
                assert_eq!(fresh.execute(crate::types::ExecuteRequest { shard_id: 1,
                    command: crate::types::Command::StringGet { key: format!("stage-piece-{piece}-{item}") } }).response,
                    crate::CommandResponse::Bytes { value: Some(vec![piece * 6 + item; 128]) });
            }
        }
        for i in 0..32 {
            assert_eq!(fresh.execute(crate::types::ExecuteRequest { shard_id: 1,
                command: crate::types::Command::StringGet { key: format!("active-{i}") } }).response,
                crate::CommandResponse::Bytes { value: Some(vec![i as u8; 96]) });
        }
    }

    #[cfg(unix)]
    #[test]
    fn active_validation_resumes_before_idle_memo_and_reports_physical_more_work() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) { crate::index_log::set_index_log_segment_bytes_for_test(None); }
        }
        let _reset = Reset;
        crate::index_log::set_index_log_segment_bytes_for_test(Some(0));
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::seed_active_validation_for_test(root.path());
        let log = engine.index_log_store();
        let plan = engine.storage_wal_reclaim_plan(1, [], []);
        assert!(plan.safe_to_reclaim, "{plan:?}");
        let mark = log.active_validation_mark_for_test(1);
        assert!(matches!(engine.start_periodic_index_prefix_for_test(&plan, 1).unwrap().unwrap(),
            crate::index_log::CatalogPrefixStep::Active(crate::index_log::ActiveValidationStep::Pending { physical_frames: 1 })));
        let runtime = DataNodeRuntime::new_without_workers_with_options(engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 });
        let options = StorageManagerOptions { enable_index_gc: true, index_gc_max_entries_per_round: 2, ..Default::default() };
        let mut cursor = IndexGcCursor::default();
        cursor.frontier_seen = Some(log.dumped_wal_sequence(1).ok().flatten());
        let context = StageContext { options: &options, plan: None };
        let mut budget = StageBudget::new(Duration::from_secs(1), u64::MAX);
        let first = IndexGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context).0;
        assert_eq!(first.progress, StageProgress::More);
        assert_eq!(first.work_done, 2);
        assert!(first.status.ok);
        assert_eq!(cursor.frontier_seen, None);
        assert_eq!(log.active_validation_mark_for_test(1), mark);
        let mut complete = false;
        for _ in 0..128 {
            let mut budget = StageBudget::new(Duration::from_secs(1), u64::MAX);
            let step = IndexGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context).0;
            assert!(step.status.ok && step.work_done <= 2);
            if step.progress == StageProgress::Done { complete = true; break; }
            assert_eq!(step.progress, StageProgress::More);
            assert_eq!(log.active_validation_mark_for_test(1), mark);
        }
        assert!(complete);
        assert!(log.active_validation_mark_for_test(1) > mark);
        assert_eq!(log.active_validation_files_for_test(), 0);
        drop(runtime); drop(log); drop(engine);
        let fresh = TemporalEngine::with_local_dirs(1 << 20,
            root.path().join("fresh-cache"), root.path().join("blocks"), root.path().join("indexes"));
        fresh.load_shard(1);
        for i in 0..32 {
            let response = fresh.execute(crate::types::ExecuteRequest {
                shard_id: 1, command: crate::types::Command::StringGet { key: format!("active-{i}") },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, crate::CommandResponse::Bytes { value: Some(vec![i as u8; 96]) });
        }
    }

    const SHARD: u64 = 1;

    fn runtime_over(root: &std::path::Path) -> (TemporalEngine, DataNodeRuntime) {
        let engine = TemporalEngine::with_local_dirs(64 << 20,
            root.join("cache"), root.join("blocks"), root.join("indexes"));
        engine.load_shard(SHARD);
        let runtime = DataNodeRuntime::new_without_workers_with_options(engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4,
                max_background_queue_depth: 2 });
        (engine, runtime)
    }

    fn write(engine: &TemporalEngine, item: usize) {
        assert!(engine.execute(crate::types::ExecuteRequest { shard_id: SHARD,
            command: crate::types::Command::StringSet {
                key: format!("index-stage-{item:07}"), value: vec![b'i'; 64],
            },
        }).status.ok);
    }

    fn call(runtime: &DataNodeRuntime, cursor: &mut IndexGcCursor, options: &StorageManagerOptions) -> StageProgress {
        let mut budget = StageBudget::new(Duration::from_millis(10), u64::MAX);
        let context = StageContext { options, plan: None };
        IndexGcStage { runtime }.run(SHARD, cursor, &mut budget, &context).0.progress
    }

    fn attempts() -> u64 {
        INDEX_STAGE_COLLECTION_ATTEMPTS.with(std::cell::Cell::get)
    }

    /// AN IDLE CALL BUILDS NOTHING: under the floor, three calls are three idle answers, with no
    /// collection attempt and no maintenance round counted.
    #[test]
    fn an_index_stage_under_its_floor_answers_idle_and_builds_nothing() {
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(root.path());
        for item in 0..32 {
            write(&engine, item);
        }
        let options = StorageManagerOptions::default();
        let rounds_before = runtime.stats().storage_manager_runs;
        let attempts_before = attempts();
        let mut cursor = IndexGcCursor::default();
        for _ in 0..3 {
            assert_eq!(call(&runtime, &mut cursor, &options), StageProgress::Idle);
        }
        assert_eq!(attempts(), attempts_before, "no collection was attempted");
        assert_eq!(runtime.stats().storage_manager_runs, rounds_before, "no round was built");
    }

    fn over_the_floor(engine: &TemporalEngine) {
        let floor = StorageManagerCycleRequest::default().index_gc_index_log_bytes_threshold;
        let mut item = 0;
        while engine.index_log_store().log_len_bytes_unflushed(SHARD) < floor {
            write(engine, item);
            item += 1;
            assert!(item < 400_000, "PRECONDITION: the index log grows with writes");
        }
    }

    /// A server that routes a shard's commands to its own engine, as a consensus group does.
    #[derive(Debug)]
    struct OwnEngine(TemporalEngine);

    impl crate::data_node::ShardLeadershipSource for OwnEngine {
        fn shard_leadership(&self, _: u64) -> crate::data_node::ShardLeadership {
            crate::data_node::ShardLeadership::Leading
        }

        fn shard_storage_engine(&self, _: u64) -> Option<TemporalEngine> {
            Some(self.0.clone())
        }
    }

    #[test]
    fn the_index_stage_collects_the_engine_that_takes_the_writes() {
        let _value_once = crate::engine::value_once_in_test(false);
        let front_dir = tempfile::tempdir().unwrap();
        let group_dir = tempfile::tempdir().unwrap();
        let (_front, runtime) = runtime_over(front_dir.path());
        let (group, _unused) = runtime_over(group_dir.path());
        runtime.set_shard_leadership_source(std::sync::Arc::new(OwnEngine(group.clone())));
        // Only the group's index log is over the floor; the node's own engine has no writes.
        over_the_floor(&group);
        let before = attempts();

        call(&runtime, &mut IndexGcCursor::default(), &StorageManagerOptions::default());

        assert_eq!(attempts(), before + 1, "the stage did not look at the log that grew");
    }

    /// OVER THE FLOOR WITH NOTHING TO COLLECT, THE STAGE WAITS FOR THE FRONTIER. The first call
    /// attempts and collects nothing (no dump has recorded a frontier); the next calls answer
    /// idle without attempting; once a dump records a frontier, the stage attempts again.
    #[test]
    fn an_index_stage_with_nothing_to_collect_waits_for_the_frontier() {
        let _value_once = crate::engine::value_once_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(root.path());
        over_the_floor(&engine);
        let options = StorageManagerOptions::default();
        let mut cursor = IndexGcCursor::default();
        let before = attempts();
        call(&runtime, &mut cursor, &options);
        assert_eq!(attempts(), before + 1, "the first call over the floor attempts");
        assert!(cursor.frontier_seen.is_some(), "PRECONDITION: it collected nothing: {cursor:?}");
        for _ in 0..3 {
            assert_eq!(call(&runtime, &mut cursor, &options), StageProgress::Idle);
        }
        assert_eq!(attempts(), before + 1, "no attempt while the frontier stands");
        // A dump records a frontier.
        runtime.run_storage_manager_once(SHARD, StorageManagerOptions {
            min_undumped_wal_records: 1,
            ..StorageManagerOptions::default()
        });
        assert_ne!(
            Some(engine.index_log_store().dumped_wal_sequence(SHARD).ok().flatten()),
            cursor.frontier_seen,
            "PRECONDITION: the dump moved the recorded frontier"
        );
        call(&runtime, &mut cursor, &options);
        assert_eq!(attempts(), before + 2, "a moved frontier opens a new attempt");
    }

    /// PLANT for the guard above: a stage that forgets its memo attempts on every call.
    #[test]
    fn an_index_stage_that_forgets_its_memo_attempts_every_call() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                INDEX_STAGE_MEMO_FORGOTTEN_FOR_PLANT.with(|cell| cell.set(false));
            }
        }
        let _reset = Reset;
        INDEX_STAGE_MEMO_FORGOTTEN_FOR_PLANT.with(|cell| cell.set(true));
        let _value_once = crate::engine::value_once_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = runtime_over(root.path());
        over_the_floor(&engine);
        let options = StorageManagerOptions::default();
        let mut cursor = IndexGcCursor::default();
        let before = attempts();
        for _ in 0..4 {
            call(&runtime, &mut cursor, &options);
        }
        assert_eq!(attempts(), before + 4);
    }
}

#[cfg(test)]
mod maintenance_expiry_budget_routes {
    use super::*;

    fn fixture(root: &std::path::Path) -> (TemporalEngine, DataNodeRuntime) {
        let engine = TemporalEngine::with_local_dirs(1 << 20,
            root.join("cache"), root.join("blocks"), root.join("indexes"));
        engine.load_shard(1);
        for index in 0..8 {
            assert!(engine.execute(crate::types::ExecuteRequest { shard_id: 1,
                command: crate::types::Command::StringSetEx {
                    key: format!("budget-due-{index}"), value: vec![index; 16], ttl_ms: 1,
                },
            }).status.ok);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let runtime = DataNodeRuntime::new_without_workers_with_options(engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4,
                max_background_queue_depth: 2 });
        (engine, runtime)
    }

    fn options() -> StorageManagerOptions {
        StorageManagerOptions {
            enable_prepare: false, enable_wal_reclaim: false,
            enable_expire: true, enable_block_gc: false, enable_block_compaction: false,
            enable_index_gc: false, enable_metrics_reap: false, enable_evict: false,
            max_expire_hot_buckets_per_round: 0, max_expire_cold_buckets_per_round: 0,
            ..Default::default()
        }
    }

    #[test]
    fn full_maintenance_round_preserves_due_records_at_zero_expiry_budgets() {
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = fixture(root.path());
        let writes = engine.write_ahead_log_store().stats(1).writes;
        let report = runtime.run_storage_manager_once(1, options());
        assert!(report.status.ok, "{report:?}");
        assert_eq!(report.expired_records_removed, 0);
        assert_eq!(runtime.stats().storage_manager_expire_runs, 1);
        assert_eq!(engine.write_ahead_log_store().stats(1).writes, writes);
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 8);
    }

    #[test]
    fn periodic_eviction_omissions_match_typed_and_cycle_defaults() {
        let typed = StorageManagerOptions::default();
        let mut wire = serde_json::to_value(&typed).unwrap();
        for field in [
            "enable_evict", "eviction_dump_before_evict", "index_resident_limit_bytes",
            "eviction_batch_limit", "eviction_count_limit",
        ] {
            assert!(wire.as_object_mut().unwrap().remove(field).is_some());
        }
        let periodic: StorageManagerOptions = serde_json::from_value(wire.clone()).unwrap();
        let cycle: crate::engine::reports::StorageManagerCycleRequest =
            serde_json::from_value(serde_json::json!({ "shard_id": 1 })).unwrap();
        for settings in [&typed, &periodic] {
            assert!(settings.enable_evict && settings.eviction_dump_before_evict);
            assert_eq!(settings.index_resident_limit_bytes, 1 << 30);
            assert_eq!((settings.eviction_batch_limit, settings.eviction_count_limit), (10, 100));
            assert_eq!(settings.enable_evict, cycle.enable_evict);
            assert_eq!(settings.eviction_dump_before_evict, cycle.eviction_dump_before_evict);
            assert_eq!(settings.index_resident_limit_bytes, cycle.index_resident_limit_bytes);
        }
        wire["enable_evict"] = false.into();
        wire["eviction_dump_before_evict"] = false.into();
        wire["index_resident_limit_bytes"] = 0.into();
        wire["eviction_batch_limit"] = 0.into();
        wire["eviction_count_limit"] = 0.into();
        let explicit: StorageManagerOptions = serde_json::from_value(wire).unwrap();
        assert!(!explicit.enable_evict && !explicit.eviction_dump_before_evict);
        assert_eq!(explicit.index_resident_limit_bytes, 0);
        assert_eq!((explicit.eviction_batch_limit, explicit.eviction_count_limit), (0, 0));
    }

    #[test]
    fn matrixobject_expiry_tick_distinguishes_omitted_limits_from_explicit_zero() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) { stop_shared_roots(&self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "expiry-defaults/").unwrap();
        let _mounted = Mounted(roots);
        let (engine, runtime) = fixture(dir.path());
        let mut config = serde_json::to_value(options()).unwrap();
        let decode = |value: &serde_json::Value| -> StorageManagerOptions {
            serde_json::from_value(value.clone()).unwrap()
        };
        let zero = decode(&config);
        let period = Duration::from_secs(30);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        let wal = engine.write_ahead_log_store();
        let before = wal.cached_last_sequence(1);
        assert!(runtime.run_storage_manager_tick(1, &zero, &mut state, period).is_empty());
        assert_eq!(runtime.stats().expired_records_removed, 0);
        assert_eq!(wal.cached_last_sequence(1), before);

        config.as_object_mut().unwrap().remove("max_expire_cold_buckets_per_round");
        let cold = decode(&config);
        assert_eq!((cold.max_expire_hot_buckets_per_round, cold.max_expire_cold_buckets_per_round), (0, 5));
        config.as_object_mut().unwrap().remove("max_expire_hot_buckets_per_round");
        let bounded = decode(&config);
        let defaults = StorageManagerOptions::default();
        assert_eq!((bounded.max_expire_hot_buckets_per_round, bounded.max_expire_cold_buckets_per_round), (100, 5));
        assert_eq!(bounded.max_expire_hot_buckets_per_round, defaults.max_expire_hot_buckets_per_round);
        assert_eq!(bounded.max_expire_cold_buckets_per_round, defaults.max_expire_cold_buckets_per_round);
        assert!(runtime.run_storage_manager_tick(1, &bounded, &mut state, period).is_empty());
        assert_eq!(runtime.stats().expired_records_removed, 8);
        assert!(wal.cached_last_sequence(1) > before);
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 0);
    }

    #[test]
    fn matrixobject_memory_steps_respect_caps_and_reopen_after_expiration() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        use crate::types::{Command, CommandResponse, ExecuteRequest};
        struct Mounted(SharedRoots);
        impl Drop for Mounted {
            fn drop(&mut self) {
                stop_shared_roots(&self.0);
            }
        }
        let store = crate::served_storage::tests::matrixobject();
        let mount = |root: &std::path::Path| {
            let roots = SharedRoots::under(&root.join("indexes"), &root.join("blocks"));
            serve_shared_roots(&roots, store.clone(), "memory-steps/").unwrap();
            Mounted(roots)
        };
        let _physical = crate::engine::value_once_in_test(false);
        {
            let dir = tempfile::tempdir().unwrap();
            let _mounted = mount(dir.path());
            let (engine, runtime) = fixture(dir.path());
            assert_eq!(runtime.sweep_expired_records_bounded(1, 0, 0), 0);
            let wal = engine.write_ahead_log_store();
            let before = wal.cached_last_sequence(1);
            for _ in 0..4 {
                assert_eq!(runtime.sweep_expired_records_bounded(1, 2, 0), 2);
            }
            assert_eq!(runtime.sweep_expired_records_bounded(1, 2, 2), 0);
            let cut = wal.cached_last_sequence(1);
            assert!(cut > before);
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while wal.durable_sequence_for_test(1) < cut && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(wal.durable_sequence_for_test(1) >= cut);
            for item in 0..32 {
                assert!(engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("kept-{item}"), value: vec![item; 96],
                    },
                }).status.ok);
            }
            let mut limits = StorageManagerOptions {
                index_resident_limit_bytes: 1,
                eviction_count_limit: 0,
                eviction_batch_limit: 8,
                ..Default::default()
            };
            let mut wire = serde_json::to_value(&limits).unwrap();
            wire["enable_evict"] = false.into();
            let disabled: StorageManagerOptions = serde_json::from_value(wire.clone()).unwrap();
            assert!(runtime.evict_step(1, &disabled).is_none());
            wire.as_object_mut().unwrap().remove("enable_evict");
            wire.as_object_mut().unwrap().remove("eviction_dump_before_evict");
            limits = serde_json::from_value(wire).unwrap();
            assert!(limits.eviction_dump_before_evict);
            let idle = runtime.evict_step(1, &limits).unwrap();
            assert!(idle.pressure_gate_open);
            assert_eq!(idle.skipped_reason, "eviction_count_limit");
            assert!(idle.selected_victims.is_empty());
            limits.eviction_count_limit = 2;
            limits.eviction_batch_limit = 0;
            assert_eq!(runtime.evict_step(1, &limits).unwrap().skipped_reason, "eviction_batch_limit");
            limits.eviction_batch_limit = 8;
            let bounded = runtime.evict_step(1, &limits).unwrap();
            assert!((1..=2).contains(&bounded.selected_victims.len()), "{bounded:?}");
            engine.write_ahead_log_store().flush(1).unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let _mounted = mount(dir.path());
        let engine = TemporalEngine::with_local_dirs(
            1 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 0);
        for item in 0..32 {
            let read = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("kept-{item}") },
            });
            assert!(read.status.ok);
            assert_eq!(read.response, CommandResponse::Bytes { value: Some(vec![item; 96]) });
        }
    }

    #[test]
    fn cheap_maintenance_tick_preserves_due_records_at_zero_expiry_budgets() {
        let root = tempfile::tempdir().unwrap();
        let (engine, runtime) = fixture(root.path());
        let writes = engine.write_ahead_log_store().stats(1).writes;
        let period = Duration::from_secs(3600);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        assert!(runtime.run_storage_manager_tick(1, &options(), &mut state, period).is_empty());
        assert_eq!(runtime.stats().storage_manager_expire_runs, 1);
        assert_eq!(runtime.stats().expired_records_removed, 0);
        assert_eq!(engine.write_ahead_log_store().stats(1).writes, writes);
        assert_eq!(engine.sweep_expired_records(1).unwrap().expired_records_removed, 8);
    }

    /// THE MEMORY STAGE IS TIMED AS ONE FIGURE, apart from the tiled rows. One tick with expire on
    /// records one reclaim_memory run and still one `expire` row; with expire and evict both off
    /// it records none. The figure is not a row of the stage timing, so a sum of the rows does
    /// not count it twice.
    #[test]
    fn a_tick_times_expire_and_evict_as_one_reclaim_memory_figure() {
        let root = tempfile::tempdir().unwrap();
        let (_engine, runtime) = fixture(root.path());
        let period = Duration::from_secs(3600);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        runtime.run_storage_manager_tick(1, &options(), &mut state, period);
        let stats = runtime.stats();
        assert_eq!(stats.storage_manager_reclaim_memory_runs, 1);
        assert!(stats.storage_manager_reclaim_memory_us_max <= stats.storage_manager_reclaim_memory_us_total);
        assert_eq!(stats.storage_manager_stage_timing.get("expire").map(|row| row.rounds_executed), Some(1));
        assert!(!stats.storage_manager_stage_timing.contains_key("reclaim_memory"));

        let off = StorageManagerOptions { enable_expire: false, enable_evict: false, ..options() };
        runtime.run_storage_manager_tick(1, &off, &mut state, period);
        assert_eq!(
            runtime.stats().storage_manager_reclaim_memory_runs, 1,
            "a tick with expire and evict both off timed the memory stage",
        );
    }
}

#[cfg(test)]
mod page_gate_is_timed {
    use super::*;

    #[test]
    fn matrixobject_page_gate_rechecks_a_moved_registration_after_the_first_dump() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        use crate::types::{Command, ExecuteRequest};
        struct Mount(SharedRoots);
        impl Drop for Mount {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
                stop_shared_roots(&self.0);
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let blocks = dir.path().join("blocks");
        let indexes = dir.path().join("indexes");
        let roots = SharedRoots::under(&indexes, &blocks);
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "page-gate/").unwrap();
        let _mounted = Mount(roots);
        let engine = TemporalEngine::with_local_dirs(64 << 20, dir.path().join("cache"), blocks, indexes);
        engine.load_shard(1);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let wal = engine.write_ahead_log_store();
        let write = |generation| {
            let result = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: "moving".into(), value: vec![generation; 128] },
            });
            assert!(result.status.ok);
            wal.flush(1).unwrap();
        };
        let snapshots = || runtime.stats().storage_manager_stage_timing
            .get("reclaim_page.round.pressure_snapshot").map_or(0, |row| row.rounds_executed);
        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let call = |cursor: &mut BlockGcCursor| {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let (step, report) = BlockGcStage { runtime: &runtime }.run(1, cursor, &mut budget, &context);
            assert!(report.status.ok, "{report:?}");
            step.progress
        };
        let mut cursor = BlockGcCursor::default();
        write(1);
        engine.publish_block_slab_live_bytes();
        call(&mut cursor);
        assert_eq!(cursor.log_front_seen, Some((None, Some(1))));
        let first = snapshots();
        assert!(first > 0);
        for version in 2..=4 {
            write(version);
            assert_eq!(engine.log_front_inputs(1), (None, Some(u64::from(version))));
            assert_eq!(call(&mut cursor), StageProgress::Idle);
            assert_eq!(snapshots(), first);
        }
        crate::wal::set_wal_segment_bytes_for_test(Some(1));
        write(5);
        assert!(!wal.sealed_wal_pieces(1).is_empty());
        assert!(engine.served_before_first_dump(1));
        assert_eq!(call(&mut cursor), StageProgress::Idle);
        assert_eq!(snapshots(), first);
        let options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let report = runtime.run_wal_reclaim_slot_for_test(1, &options);
        assert!(report.status.ok && report.wal_reclaim_round.dumped, "{report:?}");
        assert!(!engine.served_before_first_dump(1));
        let after_dump = snapshots();
        call(&mut cursor);
        assert!(snapshots() > after_dump);
        assert_eq!(wal.scan_decoded(1, 0, u64::MAX, u64::MAX).unwrap().0.last().unwrap().1.sequence, 5);
    }

    #[test]
    fn a_closed_slab_gate_still_purges_mature_quarantine() {
        use crate::types::{Command, CommandResponse, ExecuteRequest};

        let _physical = crate::engine::value_once_in_test(false);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024, root.path().join("cache"),
            root.path().join("blocks"), root.path().join("indexes"),
        );
        engine.load_shard(1);
        let store = engine.block_store();
        let victim = store.append_block_of_object_for_shard(1, &[17; 128], None, None, 0)
            .unwrap().block_slab_id();
        let roll = store.roll_slab_for_shard(1).unwrap();
        assert_eq!(roll.previous_block_slab_id, victim);
        let quarantined = store.gc_slabs_before_with_live_refs_policy_limited(
            roll.new_block_slab_id, Vec::<u64>::new(),
            crate::block_store::BlockStoreGcPolicy::max_slabs(1), true,
            Some(std::collections::BTreeSet::from([victim])),
        ).unwrap();
        assert_eq!(quarantined.delayed_destroy_block_slab_ids, vec![victim]);

        // Give the utility gate a real sealed serving slab. Quarantine can
        // retain a descriptor in the denominator until final destruction.
        let mut seed = 0x3d6f_819bu32;
        let value: Vec<u8> = (0..4096).map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        }).collect();
        let written = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "live".into(), value: value.clone() },
        });
        assert!(written.status.ok, "{:?}", written.status);
        let survivor = store.roll_slab_for_shard(1).unwrap().previous_block_slab_id;
        assert_ne!(survivor, victim);
        assert!(engine.live_block_slab_ids(1).contains(&survivor));
        assert!(!store.active_block_slab_ids().contains(&survivor));
        engine.publish_block_slab_live_bytes();
        let gate = store.reclaim_gate(crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS);
        assert!(gate.ready && gate.logical_bytes > 0 && gate.live_bytes > 0 && !gate.due, "{gate:?}");

        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let step = |enabled| {
            let options = StorageManagerOptions { enable_block_gc: enabled, ..Default::default() };
            let context = StageContext { options: &options, plan: None };
            let (step, report) = BlockGcStage { runtime: &runtime }.run(
                1, &mut BlockGcCursor::default(), &mut StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX),
                &context,
            );
            assert!(report.status.ok, "{report:?}");
            assert!(report.gc_report.is_none(), "the physical picker must remain closed");
            (step, report)
        };
        let _ = step(true);
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![victim], "grace must hold");
        assert_eq!(store.backdate_delayed_destroy_stamps_for_test(
            crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS.saturating_add(60_000),
        ).unwrap(), 1);
        let _ = step(false);
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![victim], "explicit disable must hold");
        let (result, report) = step(true);
        assert!(matches!(result.progress, StageProgress::Done));
        assert!(report.executed_stages.iter().any(|name| name == "reclaim_page"));
        assert!(store.delayed_destroy_slab_ids().unwrap().is_empty());
        assert!(!store.slab_ids().unwrap().contains(&victim));
        assert!(store.slab_ids().unwrap().contains(&survivor));
        engine.cache().invalidate_shard(1).unwrap();
        let read = engine.execute(ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "live".into() },
        });
        assert!(read.status.ok, "{:?}", read.status);
        assert_eq!(read.response, CommandResponse::Bytes { value: Some(value) });
    }


    #[test]
    fn a_slab_round_with_no_recorded_frontier_builds_no_log_plan() {
        use crate::types::{Command, ExecuteRequest};
        let root = tempfile::tempdir().unwrap();
        let open = || {
            let engine = TemporalEngine::with_local_dirs(
                64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
            );
            engine.load_shard(1);
            engine
        };
        let write = |engine: &TemporalEngine, version: u8| {
            for index in 0..64u8 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet { key: format!("noplan-{index:04}"), value: vec![version; 64] },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
        };
        // A dump is on record, so the stage reaches its log step at all.
        let engine = open();
        write(&engine, 1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let dump_options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let dump = runtime.run_storage_manager_once_with_report_details(
            1, options_for_slot(&dump_options, HeavySlot::WalReclaim), false,
        );
        assert!(dump.status.ok && dump.wal_reclaim_round.dumped, "{dump:?}");
        drop(runtime);
        drop(engine);

        // Reopened: the dump is durable, but no frontier is recorded since this load, and the new
        // writes leave dirty buckets whose claims a fallback plan would read.
        let engine = open();
        // A dump writes no manifest file now, so "a dump is on record" is the dump above having
        // completed before the reopen; what this arm is about is that the reopened shard has no
        // frontier recorded since its load.
        assert!(
            engine.recorded_dump_frontier(1).is_none(),
            "CONTROL: the reopened shard already has a recorded frontier, so this arm is not about its absence"
        );
        write(&engine, 2);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let options = StorageManagerOptions { enable_block_gc: true, ..Default::default() };
        let context = StageContext { options: &options, plan: None };
        let plans_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
        let (_, report) = BlockGcStage { runtime: &runtime }.run(
            1, &mut BlockGcCursor::default(), &mut StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX),
            &context,
        );
        assert!(report.status.ok, "{report:?}");
        assert_eq!(
            crate::engine::calling_thread_wal_reclaim_plan_builds() - plans_before,
            0,
            "the slab stage built a log plan with no recorded frontier",
        );
        assert!(report.page_log_reclaim.is_none(), "the slab stage truncated the log with no recorded frontier");
    }

    #[test]
    fn a_closed_slab_gate_retires_rolled_wal_after_follower_release() {
        check_follower_release(false);
        if std::env::var_os("TS_TEST_PAGE_GATE_WAL_REOPEN").is_none() {
            check_follower_release(true);
        }
    }

    fn check_follower_release(relocate: bool) {
        use crate::engine::reports::BucketDumpFollowerReplayCursor;
        use crate::types::{Command, CommandResponse, ExecuteRequest};

        const CHILD_ROOT: &str = "TS_TEST_PAGE_GATE_WAL_REOPEN";
        let check_values = |engine: &TemporalEngine| {
            for index in 0..64u8 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1, command: Command::StringGet { key: format!("owner-{index:04}") },
                });
                assert!(response.status.ok, "{:?}", response.status);
                assert_eq!(response.response, CommandResponse::Bytes { value: Some(vec![index + 1; 64]) });
            }
        };
        let open = |root: &std::path::Path, cache: &str| {
            let engine = TemporalEngine::with_local_dirs(
                64 * 1024 * 1024, root.join(cache), root.join("blocks"), root.join("indexes"),
            );
            engine.load_shard(1);
            engine
        };
        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let engine = open(std::path::Path::new(&root), "child-cache");
            check_values(&engine);
            eprintln!("verified 64 Page GC WAL survivor values after reopen");
            return;
        }

        struct RestoreWalRoll;
        impl Drop for RestoreWalRoll {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
            }
        }
        let _roll = RestoreWalRoll;
        crate::wal::set_wal_segment_bytes_for_test(Some(1024));
        let root = tempfile::tempdir().unwrap();
        let engine = open(root.path(), "seed-cache");
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        let write = |index: u8, value: u8| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("owner-{index:04}"),
                    value: vec![value; 64],
                },
            });
            assert!(response.status.ok, "{:?}", response.status);
        };
        for index in 0..64u8 {
            write(index, 0);
        }
        // Sequence 65 pins the first retained piece. Leave obsolete records
        // behind it so even a roll exactly at 64 produces a sparse victim.
        write(0, 1);
        if relocate {
            for index in 1..64u8 {
                write(index, 255);
            }
            engine.write_ahead_log_store().flush(1).unwrap();
        }
        for index in 1..64u8 {
            write(index, index + 1);
        }
        let wal = engine.write_ahead_log_store();
        wal.flush(1).unwrap();
        let info = wal.info(1).unwrap();
        let pieces = crate::wal::wal_piece_extents_for_test(info.path.parent().unwrap(), 1);
        assert!(pieces.iter().filter(|(_, named, _, _)| named.is_some()).count() >= 2);

        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let dump_options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let dump = runtime.run_storage_manager_once_with_report_details(
            1, options_for_slot(&dump_options, HeavySlot::WalReclaim), false,
        );
        assert!(dump.status.ok && dump.wal_reclaim_round.dumped, "{dump:?}");
        // The latest version of each string still needs its log record.
        assert_eq!(engine.wal_resident_block_count(1), 64);
        assert_eq!(engine.storage_dump_wal_sequence(1), Some(64));
        assert!(pieces.iter().all(|(path, _, _, _)| path.is_file()));

        engine.publish_block_slab_live_bytes();
        let gate = engine.block_store().reclaim_gate(crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS);
        assert!(gate.ready && !gate.due, "{gate:?}");
        let step = |options: &StorageManagerOptions| {
            let context = StageContext { options, plan: None };
            let mut cursor = BlockGcCursor::default();
            let (step, report) = BlockGcStage { runtime: &runtime }.run(
                1, &mut cursor, &mut StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX),
                &context,
            );
            assert!(report.status.ok, "{report:?}");
            assert!(report.gc_report.is_none(), "WAL cleanup must not open the slab picker");
            (step, report, cursor)
        };
        // Isolate the completed trim. The relocation picker can otherwise
        // request another step for a surviving piece after the cut.
        let mut options = StorageManagerOptions { enable_block_gc: true, enable_block_compaction: relocate, ..Default::default() };
        options.follower_replay_cursors.push(BucketDumpFollowerReplayCursor {
            shard_id: 1, follower_id: "page-gate-reader".into(), ..Default::default()
        });
        let (_, held, _) = step(&options);
        let held = held.page_log_reclaim.unwrap();
        assert!(held.plan.follower_cursor_block_count > 0);
        assert_eq!(held.wal_records_removed, 0);
        assert_eq!(held.wal_segments_dropped, 0);
        assert!(pieces.iter().all(|(path, _, _, _)| path.is_file()));

        options.follower_replay_cursors.clear();
        // PLANT: the dump recorded an index-log frontier of 0 while one unclaimed index record
        // exists. Read as unrecorded, the round refuses, names why, and removes nothing; read as
        // the value it is, the same round below trims the rolled WAL.
        crate::engine::INDEX_FRONTIER_ZERO_IS_UNKNOWN_FOR_PLANT.with(|plant| plant.set(true));
        let (_, planted, _) = step(&options);
        crate::engine::INDEX_FRONTIER_ZERO_IS_UNKNOWN_FOR_PLANT.with(|plant| plant.set(false));
        let planted = planted.page_log_reclaim.unwrap();
        assert!(!planted.plan.safe_to_reclaim && planted.wal_segments_dropped == 0, "{planted:?}");
        assert_eq!(planted.plan.durable_bucket_generation_frontier_index_log_sequence, 0, "{planted:?}");
        assert!(
            planted.plan.blocker_reasons.iter().any(|reason| reason == "index_log_frontier_unrecorded"),
            "{planted:?}",
        );
        assert!(pieces.iter().all(|(path, _, _, _)| path.is_file()));
        // The injected refusal was cached under the same physical inputs.
        // Discard only that artificial result before testing the real plan.
        let cached = runtime.inner.quiet_wal_reclaim.lock().unwrap().remove(&1);
        assert!(matches!(cached, Some((_, false))));
        let plans_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
        let (progress, released, cursor) = step(&options);
        assert_eq!(
            crate::engine::calling_thread_wal_reclaim_plan_builds() - plans_before,
            1,
            "the bounded page step must build exactly one WAL reclaim plan",
        );
        let reclaimed = released.page_log_reclaim.unwrap();
        assert!(reclaimed.applied && reclaimed.wal_segments_dropped > 0, "{reclaimed:?}");
        assert_eq!(progress.work_done, reclaimed.wal_segments_dropped as u64);
        if relocate {
            let piece = cursor.sealed_pieces.first().expect("a retained piece covers the oldest value");
            let range = (piece.first_sequence, piece.last_sequence);
            assert!(range.0 <= 65 && range.1 >= 65);
            let live = wal.registered_in_ranges(1, &[range]);
            assert_eq!(live[0].0, 1, "{piece:?}");
            assert!(live[0].1 > 0 && live[0].1 * 10_000 < piece.bytes * options.compaction_space_utility_threshold_basis_points);
            assert!(matches!(progress.progress, StageProgress::More), "{cursor:?}");
            assert_eq!(cursor.victim, Some(ReclaimVictim::LogPiece {
                first_sequence: range.0, last_sequence: range.1,
            }));
        } else {
            assert_eq!(progress.progress, StageProgress::Done);
            assert!(cursor.victim.is_none());
        }
        assert!(pieces.iter().any(|(path, named, _, _)| named.is_some() && !path.exists()));
        drop(wal);
        drop(runtime);
        drop(engine);

        let (_, module) = module_path!().split_once("::").unwrap();
        let selector = format!("{module}::a_closed_slab_gate_retires_rolled_wal_after_follower_release");
        let stdout_path = root.path().join("child-stdout.log");
        let stderr_path = root.path().join("child-stderr.log");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &selector, "--nocapture"])
            .env(CHILD_ROOT, root.path())
            .stdin(std::process::Stdio::null())
            .stdout(std::fs::File::create(&stdout_path).unwrap())
            .stderr(std::fs::File::create(&stderr_path).unwrap())
            .spawn().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        let result = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Ok(status),
                Ok(None) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(None) => break Err("child reopen timed out".to_string()),
                Err(error) => break Err(format!("child reopen wait failed: {error}")),
            }
        };
        if result.is_err() {
            let _ = child.kill();
            child.wait().expect("reap the child after a failed reopen wait");
        }
        let stdout = std::fs::read_to_string(stdout_path).unwrap();
        let stderr = std::fs::read_to_string(stderr_path).unwrap();
        assert!(result.as_ref().is_ok_and(|status| status.success())
            && stderr.contains("verified 64 Page GC WAL survivor values after reopen"),
            "reopen result={result:?} stdout={stdout} stderr={stderr}");
    }



    /// A tick page step on a store with nothing to collect must still be visible: the gate that
    /// declined it is charged to `reclaim_page.gate`, one round per fresh pass, and the stage total
    /// advances even though there is no collection report. Planted fault: drop the
    /// `record_gc_phase` call and the row is absent.
    #[test]
    fn a_declined_page_step_reports_its_gate() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        assert!(
            runtime.stats().storage_manager_stage_timing.keys().all(|name| !name.starts_with("reclaim_page")),
            "a page row existed before any step ran"
        );
        let options = StorageManagerOptions::default();
        for round in 1..=3u64 {
            let mut cursor = BlockGcCursor::default();
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let context = StageContext { options: &options, plan: None };
            let (_, report) = BlockGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context);
            assert!(report.gc_report.is_none(), "the gate was expected to decline: {report:?}");
            let timing = runtime.stats().storage_manager_stage_timing;
            let gate = timing.get("reclaim_page.gate").expect("a declined step reports its gate");
            assert_eq!(gate.rounds_executed, round);
            assert!(gate.max_us <= gate.total_us, "{gate:?}");
            assert_eq!(timing["reclaim_page"].rounds_executed, round);
            assert_eq!(timing["reclaim_page.round.pressure_snapshot"].rounds_executed, round);
            assert!(report.page_log_reclaim.is_none());
        }
    }

    /// A QUIET STORE TRIMS THE LOG ON THE CALL AFTER A FOLLOWER RELEASES IT. One cursor is kept
    /// across every call, as the tick keeps it. A round taken while a follower cursor holds the log
    /// trims nothing; the follower then releases, and nothing else moves (no write, no dump). The
    /// very next call must build a round and drop the rolled pieces the dump covers, not answer
    /// idle from a log front it recorded while the log was held. Planted fault
    /// `TS_PLANT_LOG_FRONT_RECORDED_UNCONDITIONALLY`: the front is recorded after the held round,
    /// the next call goes idle, and nothing is dropped.
    #[test]
    fn a_quiet_store_trims_the_log_on_the_call_after_a_follower_releases_it() {
        use crate::engine::reports::BucketDumpFollowerReplayCursor;
        use crate::types::{Command, ExecuteRequest};

        struct RestoreWalRoll;
        impl Drop for RestoreWalRoll {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
            }
        }
        let _roll = RestoreWalRoll;
        crate::wal::set_wal_segment_bytes_for_test(Some(1024));
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        for version in 0..2u8 {
            for index in 0..64u8 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("release-{index:04}"),
                        value: vec![version.wrapping_add(index); 64],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
        }
        let wal = engine.write_ahead_log_store();
        wal.flush(1).unwrap();
        let info = wal.info(1).unwrap();
        let pieces = crate::wal::wal_piece_extents_for_test(info.path.parent().unwrap(), 1);
        assert!(pieces.iter().filter(|(_, named, _, _)| named.is_some()).count() >= 2, "CONTROL: no rolled piece");

        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let dump_options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let dump = runtime.run_storage_manager_once_with_report_details(
            1, options_for_slot(&dump_options, HeavySlot::WalReclaim), false,
        );
        assert!(dump.status.ok && dump.wal_reclaim_round.dumped, "CONTROL: the dump did not complete: {dump:?}");
        engine.publish_block_slab_live_bytes();

        // ONE cursor for every call.
        let mut cursor = BlockGcCursor::default();
        let mut call = |options: &StorageManagerOptions| {
            let context = StageContext { options, plan: None };
            let (_, report) = BlockGcStage { runtime: &runtime }.run(
                1, &mut cursor, &mut StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX), &context,
            );
            assert!(report.status.ok, "{report:?}");
            report
        };
        let mut options = StorageManagerOptions { enable_block_gc: true, ..Default::default() };
        options.follower_replay_cursors.push(BucketDumpFollowerReplayCursor {
            shard_id: 1, follower_id: "release-reader".into(), ..Default::default()
        });
        let held = call(&options).page_log_reclaim.expect("CONTROL: the held round ran no trim");
        assert!(held.plan.follower_cursor_block_count > 0, "CONTROL: the follower did not hold the log: {held:?}");
        assert_eq!(held.wal_segments_dropped, 0, "CONTROL: a held round dropped pieces");
        assert!(pieces.iter().all(|(path, _, _, _)| path.is_file()), "CONTROL: a piece went while held");

        options.follower_replay_cursors.clear();
        let released = call(&options);
        let trim = released
            .page_log_reclaim
            .expect("the call after the release answered idle and trimmed nothing");
        assert!(trim.wal_segments_dropped > 0, "the call after the release dropped no piece: {trim:?}");
        assert!(
            pieces.iter().any(|(path, named, _, _)| named.is_some() && !path.is_file()),
            "every rolled piece is still on disk after the release"
        );
    }

    #[test]
    fn matrixobject_finishing_slab_move_charges_the_last_slot_before_collection() {
        use crate::served_roots::{serve_shared_roots, stop_shared_roots, SharedRoots};
        struct Reset(SharedRoots);
        impl Drop for Reset {
            fn drop(&mut self) { stop_shared_roots(&self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let roots = SharedRoots::under(&dir.path().join("indexes"), &dir.path().join("blocks"));
        serve_shared_roots(&roots, crate::served_storage::tests::matrixobject(), "finish/").unwrap();
        let _reset = Reset(roots);
        let engine = TemporalEngine::with_local_dirs(
            64 << 20, dir.path().join("cache"), dir.path().join("blocks"), dir.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
        }).ok);
        let write = |item, value| {
            assert!(engine.execute(crate::types::ExecuteRequest {
                shard_id: 1,
                command: crate::types::Command::StringSet {
                    key: format!("finish-{item}"), value: vec![value; 96],
                },
            }).status.ok);
        };
        for item in 0..32 { write(item, 1); }
        let slab = engine.block_store().roll_slab_for_shard(1).unwrap().previous_block_slab_id;
        for item in 8..32 { write(item, 2); }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let stage = BlockGcStage { runtime: &runtime };
        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let mut cursor = BlockGcCursor {
            victim: Some(ReclaimVictim::Slab(slab)), ..Default::default()
        };
        for _ in 0..512 {
            let mut budget = StageBudget::new(Duration::from_secs(10), 1);
            let (step, report) = stage.run(1, &mut cursor, &mut budget, &context);
            assert!(report.status.ok && step.status.ok);
            assert_eq!(step.work_done, 1);
            assert_eq!(budget.work_left(), 0);
            assert_eq!(step.progress, StageProgress::More);
            assert!(report.gc_report.is_none() && report.page_log_reclaim.is_none());
            if cursor.victim.is_none() { break; }
        }
        assert!(cursor.victim.is_none() && cursor.collect_after_move);
        assert!(engine.block_store().slab_ids().unwrap().contains(&slab));
        let mut zero = StageBudget::new(Duration::from_secs(10), 0);
        assert_eq!(stage.run(1, &mut cursor, &mut zero, &context).0.work_done, 0);
        assert!(cursor.collect_after_move);
        let mut refill = StageBudget::new(Duration::from_secs(10), u64::MAX);
        let (_, report) = stage.run(1, &mut cursor, &mut refill, &context);
        assert!(report.status.ok && !cursor.collect_after_move);
        engine.cache().invalidate_shard(1).unwrap();
        for item in 0..32 {
            let get = engine.execute(crate::types::ExecuteRequest {
                shard_id: 1, command: crate::types::Command::StringGet { key: format!("finish-{item}") },
            });
            assert_eq!(get.response, crate::types::CommandResponse::Bytes {
                value: Some(vec![if item < 8 { 1 } else { 2 }; 96]),
            });
        }
    }

    #[test]
    fn matrixobject_quiet_page_ticks_resume_capped_cuts_after_delete_failure() {
        use crate::types::{Command, ExecuteRequest};
        use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root, FAIL_PIECE_DELETE};
        struct Reset(std::path::PathBuf);
        impl Drop for Reset {
            fn drop(&mut self) {
                FAIL_PIECE_DELETE.with(|flag| flag.set(false));
                crate::wal::set_wal_segment_bytes_for_test(None);
                crate::wal::set_wal_reclaim_max_segments_for_test(None);
                stop_serving_root(&self.0);
            }
        }
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("indexes/wals");
        let _reset = Reset(path.clone());
        serve_root_from_object_store_batched(&path, crate::served_storage::tests::matrixobject(), "ticks/").unwrap();
        crate::wal::set_wal_segment_bytes_for_test(Some(1024));
        crate::wal::set_wal_reclaim_max_segments_for_test(Some(1));
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
        }).ok);
        for version in 0..2u8 {
            for index in 0..64u8 {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("release-{index:04}"),
                        value: vec![version.wrapping_add(index); 64],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
            }
        }
        let wal = engine.write_ahead_log_store();
        wal.flush(1).unwrap();
        let before = wal.sealed_wal_pieces(1).len();
        assert!(before >= 5);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let dump_options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let dump = runtime.run_storage_manager_once_with_report_details(
            1, options_for_slot(&dump_options, HeavySlot::WalReclaim), false,
        );
        assert!(dump.status.ok && dump.wal_reclaim_round.dumped, "CONTROL: the dump did not complete: {dump:?}");
        engine.publish_block_slab_live_bytes();
        let mut cursor = BlockGcCursor::default();
        let options = StorageManagerOptions {
            enable_block_gc: true, enable_block_compaction: false, ..Default::default()
        };
        // Install both idle decisions without changing any WAL input.
        // Only the monotonic deadline can reopen this cut.
        let front = engine.log_front_inputs(1);
        assert!(front.0.is_some());
        cursor.log_front_seen = Some(front);
        let expired = std::time::Instant::now();
        cursor.log_recheck_at = Some(expired);
        let (pressure, _) = runtime.storage_manager_pressure_snapshot_with_report_details(1, &options, false);
        let stale = runtime.quiet_wal_reclaim_key(
            1, &options, pressure.dirty_bucket_count, pressure.undumped_wal_records,
        );
        runtime.inner.quiet_wal_reclaim.lock().unwrap().insert(1, (stale.clone(), true));
        let mut step = |units| {
            let context = StageContext { options: &options, plan: None };
            BlockGcStage { runtime: &runtime }.run(
                1, &mut cursor, &mut StageBudget::new(Duration::from_secs(10), units), &context,
            )
        };
        let (empty, no_cut) = step(0);
        assert_eq!(empty.progress, StageProgress::More);
        assert_eq!(empty.work_done, 0);
        assert!(no_cut.page_log_reclaim.is_none());
        assert_eq!(runtime.inner.quiet_wal_reclaim.lock().unwrap().get(&1), Some(&(stale, true)));
        assert_eq!(engine.log_front_inputs(1), front);
        assert_eq!(wal.sealed_wal_pieces(1).len(), before);
        assert!(!wal.piece_cleanup_pending(1));
        FAIL_PIECE_DELETE.with(|flag| flag.set(true));
        let (_, report) = step(u64::MAX);
        assert!(slot_made_progress(HeavySlot::PageGc, &report));
        assert!(!runtime.inner.quiet_wal_reclaim.lock().unwrap().contains_key(&1));
        let cut = report.page_log_reclaim.unwrap();
        assert_eq!(cut.wal_segments_dropped, 1);
        assert!(!cut.applied);
        assert!(wal.piece_cleanup_pending(1));
        let (failed, report) = step(1);
        assert_eq!(report.status.code, "wal_extent_cleanup_pending");
        assert_eq!(failed.work_done, 1);
        assert_eq!(report.executed_stages, ["reclaim_page"]);
        let period = Duration::from_secs(1);
        let mut state = ShardRoundState::new(std::time::Instant::now(), period);
        let masked = options_for_slot(&options, HeavySlot::PageGc);
        let mut tick = || {
            let mut reports = runtime.run_storage_manager_tick(1, &masked, &mut state, period);
            assert_eq!(reports.len(), 1, "missing cleanup outcome: {reports:?}");
            let (slot, report) = reports.pop().unwrap();
            assert_eq!(slot, HeavySlot::PageGc);
            assert_eq!(report.executed_stages, ["reclaim_page"]);
            assert!(report.page_log_reclaim.is_none());
            assert!(report.gc_report.is_none());
            report
        };
        assert_eq!(tick().status.code, "wal_extent_cleanup_pending");
        assert!(wal.piece_cleanup_pending(1));
        FAIL_PIECE_DELETE.with(|flag| flag.set(false));
        let (idle, _) = step(0);
        assert_eq!(idle.work_done, 0);
        assert!(wal.piece_cleanup_pending(1));
        assert!(tick().status.ok);
        assert!(!wal.piece_cleanup_pending(1));
        assert_eq!(wal.sealed_wal_pieces(1).len(), before - 1);
        FAIL_PIECE_DELETE.with(|flag| flag.set(true));
        let cut = step(u64::MAX).1.page_log_reclaim.unwrap();
        assert_eq!(cut.wal_segments_dropped, 1);
        assert!(!cut.applied);
        assert!(wal.piece_cleanup_pending(1));
        FAIL_PIECE_DELETE.with(|flag| flag.set(false));
        let (resumed, report) = step(1);
        assert!(report.status.ok);
        assert_eq!(resumed.work_done, 1);
        assert!(!wal.piece_cleanup_pending(1));
        for _ in 0..2 {
            let trim = step(u64::MAX).1.page_log_reclaim.expect("quiet tick skipped the unfinished cut");
            assert!(trim.applied);
            assert_eq!(trim.wal_segments_dropped, 1);
        }
        assert_eq!(wal.sealed_wal_pieces(1).len(), before - 4);
        assert!(cursor.log_recheck_at.unwrap() >= expired + Duration::from_secs(QUIET_WAL_RECLAIM_MAX_AGE_SECS));
    }

    /// THE DURABLE DUMP SEQUENCE SURVIVES A RESTART WITH NO NEW DUMP. A completed dump records its
    /// frontier in memory and persists it in the index log's meta record. After a reopen, before any
    /// dump, the in-memory frontier is gone (CONTROL) and the durable sequence must still read the
    /// persisted value, as every caller that gates on it expects. Planted fault
    /// `TS_PLANT_DUMP_SEQUENCE_IGNORES_INDEX_LOG`: only the in-memory frontier is read, and a
    /// restarted shard reads `None`.
    #[test]
    fn the_durable_dump_sequence_survives_a_restart_with_no_new_dump() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            let engine = TemporalEngine::with_local_dirs(
                16 * 1024 * 1024,
                dir.path().join("cache"),
                dir.path().join("blocks"),
                dir.path().join("indexes"),
            );
            let response = engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                table_name: "durable-dump".to_string(),
                shard_uri: "local://durable-dump/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 63,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            });
            assert!(response.status.ok, "load shard 1: {:?}", response.status);
            engine
        };
        let engine = open();
        for item in 0..64 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("durable-{item:03}"), value: vec![b'd'; 64] },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine.clone(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let dump_options = StorageManagerOptions {
            enable_wal_reclaim: true, min_undumped_wal_records: 0, min_undumped_wal_bytes: 0,
            max_dump_buckets_per_round: 0, ..Default::default()
        };
        let dump = runtime.run_storage_manager_once_with_report_details(
            1, options_for_slot(&dump_options, HeavySlot::WalReclaim), false,
        );
        assert!(dump.status.ok && dump.wal_reclaim_round.dumped, "CONTROL: the dump did not complete: {dump:?}");
        engine.flush_shard_index(1);
        let before = engine.storage_dump_wal_sequence(1);
        assert!(before.unwrap_or(0) > 0, "CONTROL: the completed dump left no durable sequence");
        drop(runtime);
        drop(engine);

        let engine = open();
        assert!(engine.recorded_dump_frontier(1).is_none(), "CONTROL: the reopened shard already holds a frontier in memory");
        assert_eq!(
            engine.storage_dump_wal_sequence(1),
            before,
            "a restarted shard lost the durable dump sequence before its first dump"
        );
    }

    /// A RESTARTED SHARD PICKS A MOSTLY DEAD LOG PIECE BEFORE IT DUMPS AGAIN. A dump leaves strings
    /// in the log; after a fill, a dump, a rewrite of nine keys in ten and a second dump, the oldest
    /// piece is mostly dead but still holds live strings (CONTROL). The shard is reopened with no
    /// new dump: nothing is recorded in memory since the load (CONTROL), but the durable frontier
    /// covers the piece. Driven call by call, the stage must list the pieces below the durable
    /// frontier, pick that piece and empty it, and every key must read its latest value, then and
    /// after a dump and a second reopen. Planted fault `TS_PLANT_PIECES_BELOW_THE_SINCE_LOAD_FRONTIER`:
    /// the listing reads only the since-load frontier, nothing is listed, and the piece is never
    /// picked.
    #[test]
    fn a_restarted_shard_picks_a_mostly_dead_log_piece_before_it_dumps_again() {
        struct SegmentSize;
        impl Drop for SegmentSize {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
            }
        }
        let _on = crate::engine::value_once_in_test(true);
        let _size = SegmentSize;
        crate::wal::set_wal_segment_bytes_for_test(Some(8 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            let engine = TemporalEngine::with_local_dirs(
                16 * 1024 * 1024,
                dir.path().join("cache"),
                dir.path().join("blocks"),
                dir.path().join("indexes"),
            );
            let response = engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                table_name: "restart-pick".to_string(),
                shard_uri: "local://restart-pick/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 63,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            });
            assert!(response.status.ok, "load shard 1: {:?}", response.status);
            engine
        };
        const KEYS: usize = 300;
        let value = |item: usize, generation: usize| format!("v{generation}-{item:05}-{}", "x".repeat(96)).into_bytes();
        let latest = |item: usize| value(item, usize::from(item % 10 != 0));
        let read_all = |engine: &TemporalEngine, when: &str| {
            for item in 0..KEYS {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringGet { key: format!("restartpick-{item:05}") },
                });
                assert_eq!(
                    response.response,
                    CommandResponse::Bytes { value: Some(latest(item)) },
                    "key {item} reads the wrong value {when}"
                );
            }
        };
        let dump = |runtime: &DataNodeRuntime| {
            // Run the dump slot alone so page collection cannot relocate
            // the victim before the restart we are exercising.
            let options = StorageManagerOptions {
                enable_wal_reclaim: true,
                min_undumped_wal_records: 0,
                min_undumped_wal_bytes: 0,
                max_dump_buckets_per_round: 0,
                ..StorageManagerOptions::default()
            };
            let report = runtime.run_wal_reclaim_slot_for_test(1, &options);
            assert!(report.status.ok && report.wal_reclaim_round.dumped, "{report:?}");
            runtime.inner.engine.flush_shard_index(1);
        };
        {
            let runtime = DataNodeRuntime::new_without_workers_with_options(
                open(),
                DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
            );
            let engine = &runtime.inner.engine;
            for generation in 0..2 {
                for item in (0..KEYS).filter(|item| generation == 0 || item % 10 != 0) {
                    let response = engine.execute(ExecuteRequest {
                        shard_id: 1,
                        command: Command::StringSet { key: format!("restartpick-{item:05}"), value: value(item, generation) },
                    });
                    assert!(response.status.ok, "write {item}: {:?}", response.status);
                }
                engine.write_ahead_log_store().flush(1).unwrap();
                dump(&runtime);
            }
        }

        let runtime = DataNodeRuntime::new_without_workers_with_options(
            open(),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
        );
        let engine = &runtime.inner.engine;
        assert!(engine.recorded_dump_frontier(1).is_none(), "CONTROL: the reopened shard already recorded a frontier");
        let oldest = engine.write_ahead_log_store().sealed_wal_piece_live(1)[0];
        assert!(oldest.values > 0, "CONTROL: the oldest piece holds no live string after the reopen: {oldest:?}");
        let durable = engine.wal_piece_relocation_frontier(1).unwrap_or(0);
        assert!(runtime.slab_listing_inputs(1, &StorageManagerOptions::default()));
        assert!(
            oldest.piece.last_sequence <= durable,
            "CONTROL: the durable frontier {durable} does not cover the oldest piece {oldest:?}"
        );

        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let stage = BlockGcStage { runtime: &runtime };
        let mut cursor = BlockGcCursor::default();
        let wanted = ReclaimVictim::LogPiece {
            first_sequence: oldest.piece.first_sequence,
            last_sequence: oldest.piece.last_sequence,
        };
        let mut picked = false;
        for _ in 0..50 {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let (_, report) = stage.run(1, &mut cursor, &mut budget, &context);
            assert!(report.status.ok, "{report:?}");
            picked |= cursor.victim == Some(wanted);
            if picked && cursor.victim.is_none() {
                break;
            }
        }
        assert!(
            picked,
            "the restarted shard never picked the mostly dead piece {wanted:?}; pieces it listed: {:?}",
            cursor.sealed_pieces
        );
        let after = engine.write_ahead_log_store().sealed_wal_piece_live(1);
        if let Some(same) = after.iter().find(|live| live.piece == oldest.piece) {
            assert_eq!((same.values, same.bytes), (0, 0), "strings are still registered against the piece: {same:?}");
        }
        read_all(engine, "after the move");
        dump(&runtime);
        drop(runtime);
        let reopened = open();
        read_all(&reopened, "after the move, a dump and a second reopen");
    }

    /// A SLAB-COLLECTION CALL COUNTS NO RELOCATION SKIP FOR A MASKED ROUND. The stage decides
    /// relocation from its own options and moves slabs in its own steps; the round it also calls
    /// runs with compaction switched off for this slot, and the skip that round reports for its
    /// relocation arm is a masking, not a skip. With defaults on, no `reclaim_page_relocate_disabled`
    /// reason may be counted. CONTROL: the first call builds a round (the snapshot row counts it).
    /// Planted fault `TS_PLANT_RELOCATE_SKIP_COUNTED`: the masked skip is counted again.
    #[test]
    fn a_slab_collection_call_counts_no_relocation_skip_for_a_masked_round() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let mut cursor = BlockGcCursor::default();
        let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
        let (_, report) = BlockGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context);
        assert!(report.status.ok, "{report:?}");
        let stats = runtime.stats();
        assert!(
            stats.storage_manager_stage_timing.get("reclaim_page.round.pressure_snapshot").map_or(0, |row| row.rounds_executed) >= 1,
            "CONTROL: the call built no round, so no masked round ran and this proves nothing"
        );
        assert!(
            !stats.storage_manager_stage_skip_reasons.contains_key("reclaim_page_relocate_disabled"),
            "a masked round's relocation skip was counted: {:?}",
            stats.storage_manager_stage_skip_reasons
        );
    }

    /// AN IDLE SLAB-COLLECTION CALL TAKES NO PRESSURE SNAPSHOT. The stage is called on every tick,
    /// so a call with nothing to do must answer from counters. The first call on a fresh cursor
    /// builds one round (CONTROL: the snapshot row counts it); the calls after it, with the gate
    /// closed, the quarantine waiting and the log front unmoved, build none. Planted fault
    /// `TS_PLANT_IDLE_RECLAIM_BUILDS_ROUND`: every call builds the round, and the count grows.
    #[test]
    fn an_idle_slab_collection_call_takes_no_pressure_snapshot() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let snapshots = |runtime: &DataNodeRuntime| {
            runtime
                .stats()
                .storage_manager_stage_timing
                .get("reclaim_page.round.pressure_snapshot")
                .map_or(0, |row| row.rounds_executed)
        };
        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let mut cursor = BlockGcCursor::default();
        let call = |cursor: &mut BlockGcCursor| {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            BlockGcStage { runtime: &runtime }.run(1, cursor, &mut budget, &context)
        };
        let (_, first) = call(&mut cursor);
        assert!(first.status.ok, "{first:?}");
        let after_first = snapshots(&runtime);
        assert!(after_first >= 1, "CONTROL: the first call built no round, so this proves nothing");
        for round in 0..5 {
            let (step, report) = call(&mut cursor);
            assert!(report.status.ok, "{report:?}");
            assert_eq!(step.progress, StageProgress::Idle, "idle call {round} was not idle");
            assert_eq!(
                snapshots(&runtime),
                after_first,
                "idle call {round} built a round: it took a pressure snapshot"
            );
        }
    }

    #[test]
    fn slab_collection_skips_idle_shard_when_quarantine_age_is_unknown() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        let mut cursor = BlockGcCursor {
            log_front_seen: Some(engine.log_front_inputs(1)),
            ..BlockGcCursor::default()
        };
        assert!(!engine.quarantine_waits_for_age(
            crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS,
        ));
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
        let (step, report) =
            BlockGcStage { runtime: &runtime }.run(1, &mut cursor, &mut budget, &context);

        assert!(report.status.ok, "{report:?}");
        assert_eq!(step.progress, StageProgress::Idle);
        assert!(!runtime.stats().storage_manager_stage_timing.contains_key("reclaim_page.round.pressure_snapshot"));
    }

    /// A FULLY LIVE COMPRESSED SLAB READS FULLY LIVE. The live tally counts each live block at the
    /// length it occupies in the slab (compressed), so the slab's total must be stored bytes too.
    /// Against the uncompressed total, a slab of records that compress well read as a fraction live
    /// and held the gate due on a store with nothing to collect. Here every key is live, the slab is
    /// sealed, and compression saved bytes (CONTROL): the slab's utility must read 9,900 basis points
    /// or more and the gate must not be due. Planted fault `TS_PLANT_GATE_USES_LOGICAL_BYTES` puts
    /// the uncompressed total back and the test fails.
    #[test]
    fn a_fully_live_compressed_slab_reads_fully_live() {
        use crate::types::{Command, ExecuteRequest};
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
            })
            .ok);
        for item in 0..32usize {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("compressible-{item:03}"),
                    value: format!("{item:04}-{}", "compressible ".repeat(300)).into_bytes(),
                },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        }
        let sealed = engine.block_store().roll_slab_for_shard(1).unwrap().previous_block_slab_id;
        let saved = engine.block_store().stats().compression_bytes_saved;
        assert!(saved > 0, "CONTROL: nothing was compressed, so this proves nothing");
        engine.publish_block_slab_live_bytes();
        let threshold = crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS;
        let pick = engine.block_store().pick_reclaim_victim(1, threshold);
        let lowest = pick.lowest.expect("the sealed slab is weighed");
        assert_eq!(lowest.0, sealed, "the sealed slab is the one weighed: {pick:?}");
        assert!(
            lowest.1 >= 9_900,
            "a fully live slab (compression saved {saved} bytes) reads {} basis points live: {pick:?}",
            lowest.1
        );
        assert!(!pick.gate.due, "a fully live store has nothing to collect, yet the gate is due: {:?}", pick.gate);
    }

    /// ONE SHARD'S DEAD SPACE DOES NOT MAKE ANOTHER SHARD'S TICK BUILD A ROUND. Each shard gates
    /// slab collection on its own sealed slabs. Shard 1 leaves a sealed slab that is all dead space
    /// (CONTROL: its own gate is due, and so is the store-wide one); shard 2 owns no slab. After its
    /// warm-up, shard 2's calls must take no pressure snapshot. Planted fault
    /// `TS_PLANT_SLAB_GATE_IS_STORE_WIDE`: the store-wide gate answers for shard 2, and its calls
    /// build rounds.
    #[test]
    fn one_shards_dead_space_does_not_make_another_shards_tick_build_a_round() {
        use crate::types::{Command, ExecuteRequest};
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        for shard in [1, 2] {
            engine.load_shard(shard);
            assert!(engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: shard,
                    config: crate::control::Config { version: 2, async_storage: false, ..Default::default() },
                })
                .ok);
        }
        let write = |engine: &TemporalEngine, generation: u8| {
            for item in 0..32usize {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("dead-{item:03}"),
                        value: vec![(item as u8).wrapping_add(generation); 96],
                    },
                });
                assert!(response.status.ok, "write {item}: {:?}", response.status);
            }
        };
        // Three generations over three sealed slabs: the first two are dead, the last is live, so
        // the shard's sealed slabs are a third live. Two generations sat exactly at the 0.5 gate,
        // which is not due.
        write(&engine, 0);
        let dead = engine.block_store().roll_slab_for_shard(1).unwrap().previous_block_slab_id;
        write(&engine, 1);
        engine.block_store().roll_slab_for_shard(1).unwrap();
        write(&engine, 2);
        engine.block_store().roll_slab_for_shard(1).unwrap();
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let engine = runtime.engine();
        engine.refresh_block_slab_live_bytes();
        let threshold = crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS;
        let shard_1 = engine.block_store().pick_reclaim_victim(1, threshold);
        assert!(
            shard_1.gate.due && shard_1.gate.logical_bytes > 0,
            "CONTROL: shard 1 has no dead space of its own (dead slab {dead}): {shard_1:?}"
        );
        assert!(
            engine.block_store().reclaim_gate(threshold).due,
            "CONTROL: the store-wide gate is not due, so this proves nothing"
        );
        let snapshots = |runtime: &DataNodeRuntime| {
            runtime
                .stats()
                .storage_manager_stage_timing
                .get("reclaim_page.round.pressure_snapshot")
                .map_or(0, |row| row.rounds_executed)
        };
        let options = StorageManagerOptions { enable_block_gc: true, ..StorageManagerOptions::default() };
        let context = StageContext { options: &options, plan: None };
        let mut cursor = BlockGcCursor::default();
        let call = |cursor: &mut BlockGcCursor| {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            BlockGcStage { runtime: &runtime }.run(2, cursor, &mut budget, &context)
        };
        for _ in 0..2 {
            let (_, report) = call(&mut cursor);
            assert!(report.status.ok, "{report:?}");
        }
        let warm = snapshots(&runtime);
        for round in 0..5 {
            let gate = engine.block_store().shard_reclaim_gate(2, threshold);
            let (_, report) = call(&mut cursor);
            assert!(report.status.ok, "{report:?}");
            assert_eq!(
                snapshots(&runtime),
                warm,
                "shard 2's call {round} built a round over shard 1's dead space; shard 2's gate: {gate:?}"
            );
        }
    }

    /// AN IDLE SHARD WITH NOTHING OF ITS OWN SET ASIDE BUILDS NO ROUND. Each shard purges only its
    /// own slice of the quarantine, so no purge checks the whole of it and the store-wide "nothing
    /// to do" answer stays false while any shard has a slab set aside. Shard 1 sets a slab aside
    /// (young, so nothing can be destroyed); shard 2 owns nothing in quarantine. After its first
    /// round records that, shard 2's idle calls must take no pressure snapshot. CONTROL: the
    /// store-wide answer is false, so without the per-shard record every call would build a round.
    /// Planted fault `TS_PLANT_OWNED_QUARANTINE_NEVER_WAITS`: a shard asks only the store-wide
    /// question, and its idle calls build rounds again.
    #[test]
    fn an_idle_shard_with_nothing_of_its_own_set_aside_builds_no_round() {
        use crate::types::{Command, ExecuteRequest};
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            64 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        for shard in [1, 2] {
            engine.load_shard(shard);
            assert!(engine
                .set_config(crate::control::SetConfigRequest {
                    shard_id: shard,
                    config: crate::control::Config { version: 1000, async_storage: false, ..Default::default() },
                })
                .ok);
        }
        let write = |engine: &TemporalEngine, generation: u8| {
            for item in 0..32usize {
                let response = engine.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::StringSet {
                        key: format!("own-{item:03}"),
                        value: vec![(item as u8).wrapping_add(generation); 96],
                    },
                });
                assert!(response.status.ok, "write {item}: {:?}", response.status);
            }
        };
        write(&engine, 0);
        let dead = engine.block_store().roll_slab_for_shard(1).unwrap().previous_block_slab_id;
        write(&engine, 1);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 4, max_background_queue_depth: 2 },
        );
        let engine = runtime.engine();
        engine.publish_block_slab_live_bytes();
        let options = StorageManagerOptions { enable_block_gc: true, ..StorageManagerOptions::default() };
        for _ in 0..4 {
            runtime.run_storage_manager_once(1, options.clone());
            if engine.block_store().delayed_destroy_slab_ids().unwrap().contains(&dead) {
                break;
            }
        }
        assert!(
            engine.block_store().delayed_destroy_slab_ids().unwrap().contains(&dead),
            "CONTROL: shard 1's dead slab {dead} was never set aside"
        );
        assert!(
            !engine.quarantine_waits_for_age(crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS),
            "CONTROL: the store-wide answer already says the quarantine waits, so this proves nothing"
        );
        let snapshots = |runtime: &DataNodeRuntime| {
            runtime
                .stats()
                .storage_manager_stage_timing
                .get("reclaim_page.round.pressure_snapshot")
                .map_or(0, |row| row.rounds_executed)
        };
        let context = StageContext { options: &options, plan: None };
        let mut cursor = BlockGcCursor::default();
        let call = |cursor: &mut BlockGcCursor| {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            BlockGcStage { runtime: &runtime }.run(2, cursor, &mut budget, &context)
        };
        // Two warm-up calls: the first records shard 2's empty slice, the second its log front.
        for _ in 0..2 {
            let (_, report) = call(&mut cursor);
            assert!(report.status.ok, "{report:?}");
        }
        let warm = snapshots(&runtime);
        assert!(warm >= 1, "CONTROL: shard 2's first call built no round, so this proves nothing");
        // Which idle condition does not hold, named, so a red run says why.
        let why = |cursor: &BlockGcCursor| {
            let grace = crate::engine::reports::DEFAULT_BLOCK_GC_DELAYED_DESTROY_GRACE_MS;
            let gate = engine
                .block_store()
                .reclaim_gate(crate::block_store::DEFAULT_RECLAIM_UTILITY_THRESHOLD_BASIS_POINTS);
            format!(
                "own slice waits={} store-wide waits={} gate due={} front seen={:?} front now={:?} \
                 window open={} quarantine={:?}",
                engine.owned_quarantine_waits_for_age(2, grace),
                engine.quarantine_waits_for_age(grace),
                gate.due,
                cursor.log_front_seen,
                engine.log_front_inputs(2),
                cursor.after_slab_id.is_some(),
                engine.block_store().delayed_destroy_slab_ids().unwrap(),
            )
        };
        for round in 0..5 {
            let before = why(&cursor);
            let (_, report) = call(&mut cursor);
            assert!(report.status.ok, "{report:?}");
            assert_eq!(
                snapshots(&runtime),
                warm,
                "shard 2's idle call {round} built a round while only shard 1 had a slab set aside; \
                 before the call: {before}"
            );
        }
        assert!(
            engine.block_store().delayed_destroy_slab_ids().unwrap().contains(&dead),
            "shard 2's calls destroyed shard 1's young slab {dead}"
        );
        // The shard that HAS the young slab set aside is not idle by the "nothing of its own" clause,
        // so only its own record of a complete purge keeps its calls from building rounds. Its first
        // calls purge and record; after that no call may build a round while the slab is young.
        let mut cursor_one = BlockGcCursor::default();
        let call_one = |cursor: &mut BlockGcCursor| {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            BlockGcStage { runtime: &runtime }.run(1, cursor, &mut budget, &context)
        };
        for _ in 0..3 {
            let (_, report) = call_one(&mut cursor_one);
            assert!(report.status.ok, "{report:?}");
        }
        let warm_one = snapshots(&runtime);
        for round in 0..5 {
            let (_, report) = call_one(&mut cursor_one);
            assert!(report.status.ok, "{report:?}");
            assert_eq!(
                snapshots(&runtime),
                warm_one,
                "shard 1's call {round} built a round while its only slab set aside was young and \
                 its own purge had already checked it"
            );
        }
    }

    /// A MOSTLY DEAD LOG PIECE IS PICKED, AND ITS LIVE VALUES MOVE INTO SLABS. Values written once
    /// live in the log; when most of them are overwritten, the oldest sealed piece is mostly dead
    /// space. With no sealed slab to weigh against it, the gate over slabs and log is due and the
    /// stage picks that piece; the next call moves its live values into slabs, after which no value
    /// is registered against it and every key still reads its latest value. Planted fault
    /// `TS_PLANT_PICK_IGNORES_LOG`: the pick leaves the log out, picks nothing, and the test fails.
    #[test]
    fn a_mostly_dead_log_piece_is_picked_and_its_live_values_move_into_slabs() {
        struct SegmentSize;
        impl Drop for SegmentSize {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
            }
        }
        let _on = crate::engine::value_once_in_test(true);
        let _size = SegmentSize;
        crate::wal::set_wal_segment_bytes_for_test(Some(8 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        let response = engine.load_shard_with(crate::control::LoadShardRequest {
            shard_id: 1,
            table_name: "log-victim".to_string(),
            shard_uri: "local://log-victim/1".to_string(),
            start_routing_bucket: 0,
            end_routing_bucket: 63,
            readonly: false,
            load_version: 1,
            local_node_id: Some(1),
        });
        assert!(response.status.ok, "load shard 1: {:?}", response.status);
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
        );
        let engine = &runtime.inner.engine;
        const KEYS: usize = 300;
        let value = |item: usize, generation: usize| format!("v{generation}-{item:05}-{}", "x".repeat(96)).into_bytes();
        let write = |item: usize, generation: usize| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("logvictim-{item:05}"), value: value(item, generation) },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        };
        for item in 0..KEYS {
            write(item, 0);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        let first_pieces = engine.write_ahead_log_store().sealed_wal_pieces(1);
        assert!(first_pieces.len() >= 2, "CONTROL: the fill sealed {} pieces", first_pieces.len());
        // Nine keys in ten are written again, so the first fill's pieces are mostly dead.
        for item in (0..KEYS).filter(|item| item % 10 != 0) {
            write(item, 1);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        let oldest = engine.write_ahead_log_store().sealed_wal_piece_live(1)[0];
        assert!(oldest.values > 0, "CONTROL: the oldest piece kept no live value: {oldest:?}");

        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let stage = BlockGcStage { runtime: &runtime };
        // The pieces of the first fill, as the stage's round would have listed them below a frontier.
        let mut cursor = BlockGcCursor { sealed_pieces: first_pieces, ..BlockGcCursor::default() };
        let picked = stage.pick_victim(1, &cursor, &context);
        assert_eq!(
            picked,
            Some(ReclaimVictim::LogPiece {
                first_sequence: oldest.piece.first_sequence,
                last_sequence: oldest.piece.last_sequence,
            }),
            "the mostly dead oldest piece was not picked"
        );
        cursor.victim = picked;
        let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
        let (step, report) = stage.run(1, &mut cursor, &mut budget, &context);
        assert!(report.status.ok, "{report:?}");
        assert_eq!(step.work_done, oldest.values, "the move did not take every live value of the piece");
        assert_eq!(cursor.victim, None, "the piece stayed the victim after its move");
        let after = engine.write_ahead_log_store().sealed_wal_piece_live(1);
        let same = after.iter().find(|live| live.piece == oldest.piece).expect("the piece is still listed");
        assert_eq!((same.values, same.bytes), (0, 0), "values are still registered against the piece: {same:?}");
        for item in 0..KEYS {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("logvictim-{item:05}") },
            });
            let generation = usize::from(item % 10 != 0);
            assert_eq!(
                response.response,
                CommandResponse::Bytes { value: Some(value(item, generation)) },
                "key {item} reads the wrong value after the move"
            );
        }
    }

    /// A STRING A DUMP LEFT IN THE LOG IS MOVED OUT BY THIS STAGE, AND EVERY KEY REOPENS. A dump
    /// leaves log-resident strings where they are, so once their pieces fall below the recorded
    /// frontier this stage is the only way out of the log for them. After a fill, a dump, a rewrite
    /// of nine keys in ten and a second dump, the oldest piece is mostly dead but still holds live
    /// strings (CONTROL: a dump that moved them would leave it empty). Driven call by call with its
    /// own cursor, the stage must list the pieces below the frontier in a round, pick that piece,
    /// and empty it; after a further dump and a reopen every key reads its latest value.
    #[test]
    fn a_string_a_dump_left_in_the_log_is_moved_by_this_stage_and_every_key_reopens() {
        struct SegmentSize;
        impl Drop for SegmentSize {
            fn drop(&mut self) {
                crate::wal::set_wal_segment_bytes_for_test(None);
            }
        }
        let _on = crate::engine::value_once_in_test(true);
        let _size = SegmentSize;
        crate::wal::set_wal_segment_bytes_for_test(Some(8 * 1024));
        let dir = tempfile::tempdir().unwrap();
        let open = |dir: &std::path::Path| {
            let engine = TemporalEngine::with_local_dirs(
                16 * 1024 * 1024,
                dir.join("cache"),
                dir.join("blocks"),
                dir.join("indexes"),
            );
            let response = engine.load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                table_name: "dump-left".to_string(),
                shard_uri: "local://dump-left/1".to_string(),
                start_routing_bucket: 0,
                end_routing_bucket: 63,
                readonly: false,
                load_version: 1,
                local_node_id: Some(1),
            });
            assert!(response.status.ok, "load shard 1: {:?}", response.status);
            engine
        };
        const KEYS: usize = 300;
        let value = |item: usize, generation: usize| format!("v{generation}-{item:05}-{}", "x".repeat(96)).into_bytes();
        let latest = |item: usize| value(item, usize::from(item % 10 != 0));
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            open(dir.path()),
            DataNodeRuntimeOptions { worker_threads: 0, max_queue_depth: 64, max_background_queue_depth: 8 },
        );
        let engine = &runtime.inner.engine;
        let write = |item: usize, generation: usize| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key: format!("dumpleft-{item:05}"), value: value(item, generation) },
            });
            assert!(response.status.ok, "write {item}: {:?}", response.status);
        };
        let dump = || {
            let options = StorageManagerOptions {
                min_undumped_wal_bytes: 1,
                max_dump_buckets_per_round: 64,
                ..StorageManagerOptions::default()
            };
            for _ in 0..3 {
                runtime.run_storage_manager_once(1, options.clone());
                engine.flush_shard_index(1);
            }
        };
        for item in 0..KEYS {
            write(item, 0);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        dump();
        for item in (0..KEYS).filter(|item| item % 10 != 0) {
            write(item, 1);
        }
        engine.write_ahead_log_store().flush(1).unwrap();
        dump();
        let oldest = engine.write_ahead_log_store().sealed_wal_piece_live(1)[0];
        assert!(
            oldest.values > 0,
            "CONTROL: the oldest piece holds no live string after the dumps, so a dump moved them: {oldest:?}"
        );

        let options = StorageManagerOptions::default();
        let context = StageContext { options: &options, plan: None };
        let stage = BlockGcStage { runtime: &runtime };
        let mut cursor = BlockGcCursor::default();
        let wanted = ReclaimVictim::LogPiece {
            first_sequence: oldest.piece.first_sequence,
            last_sequence: oldest.piece.last_sequence,
        };
        let mut picked = false;
        for _ in 0..50 {
            let mut budget = StageBudget::new(PAGE_GC_STEP_TIME, u64::MAX);
            let (_, report) = stage.run(1, &mut cursor, &mut budget, &context);
            assert!(report.status.ok, "{report:?}");
            picked |= cursor.victim == Some(wanted);
            if picked && cursor.victim.is_none() {
                break;
            }
        }
        assert!(picked, "the stage never picked the mostly dead piece {wanted:?}; pieces it listed: {:?}", cursor.sealed_pieces);
        let after = engine.write_ahead_log_store().sealed_wal_piece_live(1);
        if let Some(same) = after.iter().find(|live| live.piece == oldest.piece) {
            assert_eq!((same.values, same.bytes), (0, 0), "strings are still registered against the piece: {same:?}");
        }
        dump();
        drop(runtime);
        let reopened = open(dir.path());
        for item in 0..KEYS {
            let response = reopened.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("dumpleft-{item:05}") },
            });
            assert_eq!(
                response.response,
                CommandResponse::Bytes { value: Some(latest(item)) },
                "key {item} reads the wrong value after the move and a reopen"
            );
        }
    }
}

/// The log's last sequence as an idle gate reads it: the writer's recorded figure, which costs a
/// map lookup. `stats_without_rescan` answers the same number but also lists every log segment and
/// reads each one's length, filesystem work an idle tick paid on every shard just to learn one
/// integer. It is the fallback only before the writer has recorded a sequence.
fn last_log_sequence(wal: &crate::wal::LocalWriteAheadLogStore, shard_id: ShardId) -> u64 {
    wal.known_last_sequence(shard_id).unwrap_or_else(|| wal.stats_without_rescan(shard_id).last_sequence)
}

/// The option that switches `stage` on, for every stage a round reports as `<stage>_disabled`.
fn stage_enabled(options: &StorageManagerOptions, stage: &str) -> Option<bool> {
    Some(match stage {
        "prepare" => options.enable_prepare,
        "reclaim_wal" => options.enable_wal_reclaim,
        "expire" => options.enable_expire,
        "evict" => options.enable_evict,
        "reclaim_page" => options.enable_block_gc,
        "reclaim_index" => options.enable_index_gc,
        "compact_pages" => options.enable_block_compaction,
        // Relocation of slabs runs inside slab collection and needs both of its switches.
        "reclaim_page_relocate" => {
            // Planted: the stage name is unknown again, so the masked round's relocate skip is
            // counted (`a_slab_collection_call_counts_no_relocation_skip_for_a_masked_round` must fail).
            #[cfg(test)]
            if std::env::var_os("TS_PLANT_RELOCATE_SKIP_COUNTED").is_some() {
                return None;
            }
            options.enable_block_gc && options.enable_block_compaction
        }
        "reap_metrics" => options.enable_metrics_reap,
        _ => return None,
    })
}


/// Charge `started.elapsed()` to a named phase of the reclaim_wal stage, as `reclaim_wal.<phase>` in
/// the same per-stage timing table the stages use: `move` (the periodic value move), `dump` (the
/// dump call), `clear` (clearing the dumped buckets and the dump counters) and `manifests` (the
/// prune and roll-forward). Whatever the stage's own row holds beyond their sum is its gate.
fn record_wal_stage_phase(inner: &DataNodeRuntimeInner, phase: &str, started: std::time::Instant) {
    record_wal_stage_phase_us(inner, phase, started.elapsed().as_micros() as u64);
}

/// [`record_wal_stage_phase`] for a time measured elsewhere.
fn record_wal_stage_phase_us(inner: &DataNodeRuntimeInner, phase: &str, us: u64) {
    let mut stats = inner.stats.lock().expect("runtime stats lock poisoned");
    let timing = stats
        .storage_manager_stage_timing
        .entry(format!("reclaim_wal.{phase}"))
        .or_default();
    timing.rounds_executed += 1;
    timing.total_us = timing.total_us.saturating_add(us);
    timing.max_us = timing.max_us.max(us);
}

/// Test hooks for the per-shard tick loops: how many ticks each shard has started, and an optional
/// delay one shard's ticks take, so a test can show a slow shard does not hold another back.
#[cfg(test)]
pub(crate) mod tick_probe {
    use super::ShardId;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::time::Duration;

    static TICKS: Mutex<Option<HashMap<ShardId, u64>>> = Mutex::new(None);
    static SLOW: Mutex<Option<(ShardId, Duration)>> = Mutex::new(None);

    pub(crate) fn note(shard_id: ShardId) {
        if let Some(ticks) = TICKS.lock().unwrap().as_mut() {
            *ticks.entry(shard_id).or_insert(0) += 1;
        }
        let slow = *SLOW.lock().unwrap();
        if let Some((slow_shard, delay)) = slow {
            if slow_shard == shard_id {
                std::thread::sleep(delay);
            }
        }
    }

    /// Start counting, with `slow` (if any) delaying that shard's every tick.
    pub(crate) fn start(slow: Option<(ShardId, Duration)>) {
        *TICKS.lock().unwrap() = Some(HashMap::new());
        *SLOW.lock().unwrap() = slow;
    }

    pub(crate) fn ticks(shard_id: ShardId) -> u64 {
        TICKS.lock().unwrap().as_ref().and_then(|ticks| ticks.get(&shard_id).copied()).unwrap_or(0)
    }

    /// A delay a test plants inside one named step of one shard's tick, so the step really takes
    /// the time and the tick's own clocks have to report it.
    static STAGE_DELAY: Mutex<Option<(ShardId, &'static str, Duration)>> = Mutex::new(None);

    pub(crate) fn plant_stage_delay(plant: Option<(ShardId, &'static str, Duration)>) {
        *STAGE_DELAY.lock().unwrap() = plant;
    }

    pub(crate) fn stage_delay(shard_id: ShardId, stage: &str) {
        let plant = *STAGE_DELAY.lock().unwrap();
        if let Some((planted_shard, planted_stage, delay)) = plant {
            if planted_shard == shard_id && planted_stage == stage {
                std::thread::sleep(delay);
            }
        }
    }

    /// The shard a test plants as fenced, if any: its tick behaves as if its log were fenced.
    static FENCED: Mutex<Option<ShardId>> = Mutex::new(None);

    pub(crate) fn fence(shard_id: Option<ShardId>) {
        *FENCED.lock().unwrap() = shard_id;
    }

    pub(crate) fn is_fenced(shard_id: ShardId) -> bool {
        *FENCED.lock().unwrap() == Some(shard_id)
    }

    pub(crate) fn stop() {
        *TICKS.lock().unwrap() = None;
        *SLOW.lock().unwrap() = None;
        *FENCED.lock().unwrap() = None;
    }

    /// The shard whose prepare a test makes fail, if any. Keyed by shard, so a test that sets it
    /// for its own shard id leaves every other test's shards alone.
    static FAIL_PREPARE: Mutex<Option<ShardId>> = Mutex::new(None);

    pub(crate) fn fail_prepare(shard_id: Option<ShardId>) {
        *FAIL_PREPARE.lock().unwrap() = shard_id;
    }

    thread_local! {
        pub(crate) static FAIL_NEXT_PREPARE: std::cell::Cell<Option<ShardId>> = const { std::cell::Cell::new(None) };
    }

    pub(crate) fn prepare_fails(shard_id: ShardId) -> bool {
        FAIL_NEXT_PREPARE.with(|next| next.get() == Some(shard_id) && next.take().is_some())
            || *FAIL_PREPARE.lock().unwrap() == Some(shard_id)
    }
}
