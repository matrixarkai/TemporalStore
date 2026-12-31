// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Shard-local state access with opt-in per-call-site hold measurements.
//! Registry membership is independent of each owner's read/write lock.

use super::*;

use std::cell::Cell;
use std::panic::Location;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

/// Sites kept in the table. A call site beyond this is counted in `sites_dropped`, not recorded.
pub const MAX_SITES: usize = 256;

static PROBE: AtomicBool = AtomicBool::new(false);
static SITES_DROPPED: AtomicU64 = AtomicU64::new(0);
static TABLE: Mutex<Vec<SiteStats>> = Mutex::new(Vec::new());

thread_local! {
    /// Entries the most recent `with_*` accessor hold on THIS thread reported. For tests.
    static LAST_HOLD_ENTRIES: Cell<u64> = const { Cell::new(0) };
    /// Shard-table guards THIS thread holds right now (read or write).
    static DEPTH: Cell<u32> = const { Cell::new(0) };
    /// Block-store mutex acquisitions by the instrumented store readers made while a shard-table
    /// guard was held on this thread. For the lock-order guard.
    static STORE_READS_UNDER_GUARD: Cell<u64> = const { Cell::new(0) };
}

/// Called by the block store's scalar readers (`stats`, `slab_summary`) as they take the store
/// mutex. Counts the call when a shard-table guard is held on this thread: the nesting
/// (shard lock, then store mutex) that makes a scrape stall every writer behind a disk-adjacent lock.
pub fn note_store_read() {
    if DEPTH.with(|d| d.get()) > 0 {
        STORE_READS_UNDER_GUARD.with(|c| c.set(c.get() + 1));
    }
}

/// Store-mutex reads made under a shard-table guard on this thread since the last reset.
pub fn store_reads_under_guard() -> u64 {
    STORE_READS_UNDER_GUARD.with(|c| c.get())
}

pub fn reset_store_reads_under_guard() {
    STORE_READS_UNDER_GUARD.with(|c| c.set(0));
}

fn enter() {
    DEPTH.with(|d| d.set(d.get() + 1));
}

fn leave() {
    DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
}

/// Turn the per-call-site hold histogram on or off. Off by default.
pub fn set_hold_probe(on: bool) {
    PROBE.store(on, Ordering::Relaxed);
}

/// Whether the hold probe is recording.
pub fn hold_probe_on() -> bool {
    PROBE.load(Ordering::Relaxed)
}

/// Entries the last `with_shard` / `with_all_shards_read` hold on this thread said it visited.
pub fn last_hold_entries() -> u64 {
    LAST_HOLD_ENTRIES.with(|cell| cell.get())
}

/// Forget every recorded hold.
pub fn reset_holds() {
    TABLE.lock().unwrap_or_else(PoisonError::into_inner).clear();
    SITES_DROPPED.store(0, Ordering::Relaxed);
}

/// A call site that took the lock, and what its holds looked like.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardLockHold {
    pub file: &'static str,
    pub line: u32,
    pub write: bool,
    pub count: u64,
    pub total_ns: u64,
    pub max_ns: u64,
    /// Upper bound of the power-of-two bucket the median / 99th percentile hold fell in.
    pub p50_ns: u64,
    pub p99_ns: u64,
    pub entries_total: u64,
    pub entries_max: u64,
}

/// Every recorded site, longest max hold first, and how many sites did not fit the table.
pub fn hold_report() -> (Vec<ShardLockHold>, u64) {
    let table = TABLE.lock().unwrap_or_else(PoisonError::into_inner);
    let mut report: Vec<ShardLockHold> = table
        .iter()
        .map(|site| ShardLockHold {
            file: site.file,
            line: site.line,
            write: site.write,
            count: site.count,
            total_ns: site.total_ns,
            max_ns: site.max_ns,
            p50_ns: site.percentile_ns(50),
            p99_ns: site.percentile_ns(99),
            entries_total: site.entries_total,
            entries_max: site.entries_max,
        })
        .collect();
    report.sort_by(|a, b| b.max_ns.cmp(&a.max_ns));
    (report, SITES_DROPPED.load(Ordering::Relaxed))
}

/// The hold report as JSON: whether the probe is on, how many sites did not fit the table, and one
/// entry per call site (longest max hold first). Pure over its arguments so a test can pin the shape.
pub fn render_hold_report(probe_on: bool, report: &[ShardLockHold], dropped: u64) -> String {
    let sites: Vec<serde_json::Value> = report
        .iter()
        .map(|site| {
            serde_json::json!({
                "file": site.file,
                "line": site.line,
                "kind": if site.write { "write" } else { "read" },
                "count": site.count,
                "total_ns": site.total_ns,
                "max_ns": site.max_ns,
                "p50_ns": site.p50_ns,
                "p99_ns": site.p99_ns,
                "entries_total": site.entries_total,
                "entries_max": site.entries_max,
            })
        })
        .collect();
    serde_json::json!({ "probe_on": probe_on, "dropped_sites": dropped, "sites": sites }).to_string()
}

/// [`render_hold_report`] of the live table.
pub fn hold_report_json() -> String {
    let (report, dropped) = hold_report();
    render_hold_report(hold_probe_on(), &report, dropped)
}

struct SiteStats {
    file: &'static str,
    line: u32,
    write: bool,
    count: u64,
    total_ns: u64,
    max_ns: u64,
    entries_total: u64,
    entries_max: u64,
    /// `buckets[i]` counts holds with `2^(i-1) <= ns < 2^i` (bucket 0 is exactly 0 ns).
    buckets: [u64; 65],
}

impl SiteStats {
    fn percentile_ns(&self, percent: u64) -> u64 {
        let target = (self.count.saturating_mul(percent) + 99) / 100;
        let mut seen = 0u64;
        for (index, count) in self.buckets.iter().enumerate() {
            seen += count;
            if seen >= target.max(1) {
                return if index == 0 { 0 } else if index >= 64 { u64::MAX } else { 1u64 << index };
            }
        }
        self.max_ns
    }
}

fn record_ns(site: &'static Location<'static>, write: bool, ns: u64, entries: Option<u64>) {
    let mut table = TABLE.lock().unwrap_or_else(PoisonError::into_inner);
    let index = match table
        .iter()
        .position(|s| s.line == site.line() && s.write == write && s.file == site.file())
    {
        Some(index) => index,
        None => {
            if table.len() >= MAX_SITES {
                SITES_DROPPED.fetch_add(1, Ordering::Relaxed);
                return;
            }
            table.push(SiteStats {
                file: site.file(),
                line: site.line(),
                write,
                count: 0,
                total_ns: 0,
                max_ns: 0,
                entries_total: 0,
                entries_max: 0,
                buckets: [0; 65],
            });
            table.len() - 1
        }
    };
    let stats = &mut table[index];
    stats.count += 1;
    stats.total_ns = stats.total_ns.saturating_add(ns);
    stats.max_ns = stats.max_ns.max(ns);
    stats.buckets[(64 - ns.leading_zeros()) as usize] += 1;
    if let Some(entries) = entries {
        stats.entries_total = stats.entries_total.saturating_add(entries);
        stats.entries_max = stats.entries_max.max(entries);
    }
}

/// One capped maintenance step: how many write holds it took and the most entries any one of them
/// visited, while the hold probe was on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CappedStepHolds {
    pub step: &'static str,
    pub holds: u64,
    pub entries_max: u64,
}

static CAPPED_STEPS: Mutex<Vec<CappedStepHolds>> = Mutex::new(Vec::new());

fn note_capped_step(step: &'static str, entries: u64) {
    let mut table = CAPPED_STEPS.lock().unwrap_or_else(PoisonError::into_inner);
    match table.iter_mut().find(|row| row.step == step) {
        Some(row) => {
            row.holds += 1;
            row.entries_max = row.entries_max.max(entries);
        }
        None => table.push(CappedStepHolds { step, holds: 1, entries_max: entries }),
    }
}

/// Every capped maintenance step seen since the last reset, with its largest hold in entries.
pub fn capped_step_report() -> Vec<CappedStepHolds> {
    CAPPED_STEPS.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

pub fn reset_capped_steps() {
    CAPPED_STEPS.lock().unwrap_or_else(PoisonError::into_inner).clear();
}

/// How many entries one guarded closure touched. The closure adds; the accessor records.
#[derive(Debug, Default)]
pub struct EntriesVisited(Cell<u64>);

impl EntriesVisited {
    pub fn add(&self, entries: u64) {
        self.0.set(self.0.get().saturating_add(entries));
    }

    pub fn get(&self) -> u64 {
        self.0.get()
    }
}

pub use super::shard_state_registry::diagnostics::{
    measure_shard_locks, measure_shard_locks_if_unmeasured,
    ShardLockDiagnostics, ShardLockSite, ShardLockTimes,
};
pub(crate) use super::shard_state_registry::diagnostics::{DiagnosticMutex, DiagnosticMutexGuard};
use super::shard_state_registry::{ShardStateHandle, ShardStateRegistry};

pub(super) type ShardHandle = ShardStateHandle<ShardState>;

pub(super) struct ShardsLock {
    owners: ShardStateRegistry<ShardState>,
    gauges: super::shard_table::ShardTable<std::sync::Arc<ShardGauges>>,
    /// The block store's per-slab live table. Every state this registry holds has its live tally
    /// attached to it; a state that leaves takes its contribution with it when it drops.
    slab_live: std::sync::OnceLock<std::sync::Arc<crate::block_store::SlabLiveStats>>,
    // STAGE A: the per-shard lane pool. See shard_lane_pool.rs. Built only on the first
    // `lane_submit` call, and ONLY when routing is enabled -- `ShardLanePool::default()` spawns
    // `TS_SHARD_LANES` (4) OS threads per instance, and `ShardsLock::new` is on the path of
    // every engine test fixture, so an eager pool here meant every such fixture paid for 4
    // threads it would never use with the switch off (the default). A cluster of unrelated,
    // timing-sensitive test failures (deadline/dump-timing tests) on this branch's own CI run,
    // with routing never turned on, traced back to exactly this.
    lane_pool: std::sync::OnceLock<super::shard_lane_pool::ShardLanePool>,
}

/// WHAT A SHARD'S MAINTENANCE READS, PUBLISHED AS ATOMICS SO IT IS READ WITHOUT THE SHARD GUARD.
///
/// Each figure is one the shard already keeps up to date on write -- the dirty set's size, the
/// resident-bytes total, the front of the dirty order -- so publishing is a copy, not a walk. Every
/// write path stores them just before its guard is released, so a reader that loads them never
/// takes the guard and never waits for a writer.
#[derive(Debug, Default)]
pub(crate) struct ShardGauges {
    /// Scheduling hint only. Never used to authorize trimming.
    pub(crate) relocation_coverage: std::sync::atomic::AtomicU64,
    /// Dirty bucket nodes.
    pub(crate) dirty_buckets: std::sync::atomic::AtomicU64,
    /// Resident bytes of the bucket index: nodes plus their block lists.
    pub(crate) bucket_index_resident_bytes: std::sync::atomic::AtomicU64,
    /// The oldest claim (first dirty WAL sequence) of any dirty bucket; 0 when none is dirty.
    pub(crate) oldest_dirty_claim: std::sync::atomic::AtomicU64,
}

impl ShardGauges {
    fn publish(&self, state: &ShardState) {
        use std::sync::atomic::Ordering::Relaxed;
        if let Some(frontier) = state.dumped_log_frontier {
            self.relocation_coverage.store(frontier.wal_sequence, Relaxed);
        }
        let buckets = &state.bucket_index.bucket_map;
        self.dirty_buckets.store(buckets.dirty_buckets().len() as u64, Relaxed);
        self.bucket_index_resident_bytes
            .store(super::storage_bucket_internals::bucket_index_resident_bytes(state), Relaxed);
        self.oldest_dirty_claim
            .store(buckets.oldest_dirty_claim().map_or(0, |(claim, _bucket)| claim), Relaxed);
    }
}

struct OwnerObservation {
    site: &'static Location<'static>,
    write: bool,
    enabled: bool,
    acquired: Cell<Option<Instant>>,
    released: Cell<Option<Instant>>,
    entries: Cell<Option<u64>>,
}

impl OwnerObservation {
    fn new(site: &'static Location<'static>, write: bool) -> Self {
        Self {
            site, write, enabled: hold_probe_on(),
            acquired: Cell::new(None), released: Cell::new(None), entries: Cell::new(None),
        }
    }

    fn enter(&self) -> ActiveOwner<'_> {
        enter();
        if self.write {
            super::shard_write_guard::entered();
        } else {
            super::shard_write_guard::entered_read();
        }
        if self.enabled {
            self.acquired.set(Some(Instant::now()));
        }
        ActiveOwner(self)
    }

    fn note_entries(&self, entries: u64) {
        LAST_HOLD_ENTRIES.with(|cell| cell.set(entries));
        self.entries.set(Some(entries));
    }
}

struct ActiveOwner<'a>(&'a OwnerObservation);

impl Drop for ActiveOwner<'_> {
    fn drop(&mut self) {
        if self.0.enabled {
            self.0.released.set(Some(Instant::now()));
        }
        if self.0.write {
            super::shard_write_guard::left();
        } else {
            super::shard_write_guard::left_read();
        }
        leave();
    }
}

impl Drop for OwnerObservation {
    fn drop(&mut self) {
        if let (Some(begin), Some(end)) = (self.acquired.get(), self.released.get()) {
            let ns = end.duration_since(begin).as_nanos().min(u64::MAX as u128) as u64;
            // This observer outlives the registry call, including its local guard.
            record_ns(self.site, self.write, ns, self.entries.get());
        }
    }
}

impl ShardsLock {
    pub(crate) fn new(map: HashMap<ShardId, ShardState>) -> Self {
        let lock = Self {
            owners: ShardStateRegistry::default(),
            gauges: Default::default(),
            slab_live: std::sync::OnceLock::new(),
            lane_pool: std::sync::OnceLock::new(),
        };
        for (id, state) in map {
            lock.publish(id, &state);
            lock.owners.replace(id, state);
        }
        lock
    }

    /// Connect the registry to the block store's per-slab live table. Once; a second call with a
    /// different table is ignored. States already held are attached and counted here.
    pub(crate) fn set_slab_live(&self, stats: std::sync::Arc<crate::block_store::SlabLiveStats>) {
        if self.slab_live.set(std::sync::Arc::clone(&stats)).is_err() {
            return;
        }
        let shard_ids = self.owners.shard_ids();
        stats.note_loaded(shard_ids.len() as i64);
        for shard_id in shard_ids {
            self.owners.with_shard_mut(shard_id, |mut state| {
                if let Some(state) = state.as_deref_mut() {
                    state.bucket_index.block_slab_live.attach(&stats);
                }
            });
        }
    }

    pub(crate) fn slab_live(&self) -> Option<&std::sync::Arc<crate::block_store::SlabLiveStats>> {
        self.slab_live.get()
    }

    /// Re-attach after a write that may have replaced the tally or the whole state. Free when it
    /// is still attached.
    fn attach_slab_live(&self, state: &mut ShardState) {
        if let Some(stats) = self.slab_live.get() {
            state.bucket_index.block_slab_live.attach(stats);
        }
    }

    /// The shard's gauges, created on first use. Kept across a reload of the shard: the next
    /// write publishes the new state's figures.
    pub(crate) fn gauges(&self, shard_id: ShardId) -> std::sync::Arc<ShardGauges> {
        if let Some(gauges) = self.gauges.get(shard_id) {
            return gauges;
        }
        self.gauges.update(|all| std::sync::Arc::clone(all.entry(shard_id).or_default()))
    }

    pub(crate) fn published_gauges(&self, shard_id: ShardId) -> Option<std::sync::Arc<ShardGauges>> {
        self.gauges.get(shard_id)
    }

    #[cfg(test)]
    pub(crate) fn gauge_handle_count_for_test(&self) -> usize {
        self.gauges.read().unwrap().len()
    }

    #[cfg(test)]
    pub(crate) fn hold_gauge_directory_for_test(&self) -> std::sync::MutexGuard<'_, ()> {
        self.gauges.hold_writer_for_test()
    }

    fn publish(&self, shard_id: ShardId, state: &ShardState) {
        self.gauges(shard_id).publish(state);
    }

    pub(crate) fn handle(&self, shard_id: ShardId) -> Option<ShardHandle> {
        self.owners.handle(shard_id)
    }

    pub(crate) fn shard_ids(&self) -> Vec<ShardId> {
        self.owners.shard_ids()
    }

    pub(crate) fn install(&self, shard_id: ShardId, state: ShardState) -> Option<ShardState> {
        self.publish(shard_id, &state);
        self.owners.replace(shard_id, state)
    }

    /// Before [`Self::install`]: attach the incoming state's live tally to the store's per-slab
    /// table, and count the shard as loaded when the registry does not hold it yet. Installs are
    /// made by the engine's one install site, which calls this first.
    pub(crate) fn prepare_slab_live(&self, shard_id: ShardId, state: &mut ShardState) {
        // Reset on every install, before replay can advance the applied sequence.
        let gauges = self.gauges(shard_id);
        gauges.relocation_coverage.store(
            state.checkpoint_wal_sequence().unwrap_or(0),
            std::sync::atomic::Ordering::Relaxed,
        );
        if let Some(stats) = self.slab_live.get() {
            state.bucket_index.block_slab_live.attach(stats);
            if self.owners.handle(shard_id).is_none() {
                stats.note_loaded(1);
            }
        }
    }

    pub(crate) fn retire_if_current(&self, handle: &ShardHandle) -> Option<ShardState> {
        let retired = self.owners.retire_if_current(handle);
        if retired.is_some() {
            if let Some(stats) = self.slab_live.get() {
                stats.note_loaded(-1);
            }
        }
        retired
    }

    #[track_caller]
    pub(crate) fn with_handle_state<R>(
        &self,
        handle: &ShardHandle,
        read: impl FnOnce(Option<&ShardState>) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), false);
        handle.with_read(|state| {
            let _held = state.is_some().then(|| observation.enter());
            read(state)
        })
    }

    #[track_caller]
    pub(crate) fn with_handle_shard<R>(
        &self,
        handle: &ShardHandle,
        read: impl FnOnce(Option<&ShardState>, &EntriesVisited) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), false);
        handle.with_read(|state| {
            let _held = state.is_some().then(|| observation.enter());
            let visited = EntriesVisited::default();
            let result = read(state, &visited);
            observation.note_entries(visited.get());
            result
        })
    }

    #[track_caller]
    pub(crate) fn with_handle_state_mut<R>(
        &self,
        handle: &ShardHandle,
        write: impl FnOnce(Option<&mut ShardState>) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), true);
        handle.with_write(|mut state| {
            let _held = state.is_some().then(|| observation.enter());
            let result = write(state.as_deref_mut());
            if let Some(state) = state.as_deref_mut() {
                self.attach_slab_live(state);
            }
            if let Some(state) = state {
                self.publish(handle.shard_id(), state);
            }
            result
        })
    }

    #[track_caller]
    pub(crate) fn with_state<R>(
        &self,
        shard_id: ShardId,
        read: impl FnOnce(Option<&ShardState>) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), false);
        self.owners.with_shard(shard_id, |state| {
            let _held = state.is_some().then(|| observation.enter());
            read(state)
        })
    }

    // STAGE A: see shard_lane_pool.rs. Runs work on shard_id's lane, blocking for the
    // result; a call already running on that lane (a reentrant self.execute(..) for the
    // same shard) runs inline instead of re-entering the queue.
    pub(super) fn lane_submit<R: Send + 'static>(
        &self, shard_id: ShardId, work: impl FnOnce() -> R + Send + 'static,
    ) -> R {
        self.lane_pool.get_or_init(super::shard_lane_pool::ShardLanePool::default).submit(shard_id, work)
    }

    #[cfg(test)]
    pub(super) fn lane_pool_was_built(&self) -> bool {
        self.lane_pool.get().is_some()
    }

    #[track_caller]
    pub(crate) fn with_state_mut<R>(
        &self,
        shard_id: ShardId,
        write: impl FnOnce(Option<&mut ShardState>) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), true);
        self.owners.with_shard_mut(shard_id, |mut state| {
            let _held = state.is_some().then(|| observation.enter());
            let result = write(state.as_deref_mut());
            if let Some(state) = state.as_deref_mut() {
                self.attach_slab_live(state);
            }
            if let Some(state) = state {
                self.publish(shard_id, state);
            }
            result
        })
    }

    /// A maintenance step's WRITE hold whose work is bounded by a count cap. The step reports the
    /// entries it visited; while the hold probe is on, the largest per hold is kept under the step's
    /// name (`capped_step_report`), so a test can assert that it does not grow with the store.
    #[track_caller]
    pub(crate) fn with_state_mut_capped<R>(
        &self,
        shard_id: ShardId,
        step: &'static str,
        write: impl FnOnce(Option<&mut ShardState>, &EntriesVisited) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), true);
        // RELEASED FAIRLY: a maintenance step takes one counted hold after another, and a writer
        // already waiting for the shard gets it before the step's next hold.
        self.owners.with_shard_mut_fair(shard_id, |state| {
            let present = state.is_some();
            let _held = present.then(|| observation.enter());
            // A capped maintenance hold must do no durability IO; the probe counts any it does.
            #[cfg(test)]
            let _marked = crate::snapshot_probe::ShardGuardMark::enter();
            let visited = EntriesVisited::default();
            let result = write(state, &visited);
            observation.note_entries(visited.get());
            if present && hold_probe_on() {
                note_capped_step(step, visited.get());
            }
            result
        })
    }

    #[track_caller]
    pub(crate) fn with_all_states<R>(
        &self,
        read: impl FnOnce(&BTreeMap<ShardId, &ShardState>) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), false);
        self.owners.with_all_shards_read(|states| {
            let _held = observation.enter();
            read(states)
        })
    }

    #[track_caller]
    pub(crate) fn with_all_states_mut<R>(
        &self,
        write: impl FnOnce(&mut BTreeMap<ShardId, &mut ShardState>) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), true);
        self.owners.with_all_shards_mut(|states| {
            let _held = observation.enter();
            let result = write(&mut *states);
            for state in states.values_mut() {
                self.attach_slab_live(state);
            }
            for (shard_id, state) in states.iter() {
                self.publish(*shard_id, state);
            }
            result
        })
    }

    #[track_caller]
    pub(crate) fn with_shard<R>(
        &self,
        shard_id: ShardId,
        read: impl FnOnce(Option<&ShardState>, &EntriesVisited) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), false);
        self.owners.with_shard(shard_id, |state| {
            let _held = state.is_some().then(|| observation.enter());
            let visited = EntriesVisited::default();
            let result = read(state, &visited);
            observation.note_entries(visited.get());
            result
        })
    }

    #[track_caller]
    pub(crate) fn with_all_shards_read<R>(
        &self,
        read: impl FnOnce(&BTreeMap<ShardId, &ShardState>, &EntriesVisited) -> R,
    ) -> R {
        let observation = OwnerObservation::new(Location::caller(), false);
        self.owners.with_all_shards_read(|states| {
            let _held = observation.enter();
            let visited = EntriesVisited::default();
            let result = read(states, &visited);
            observation.note_entries(visited.get());
            result
        })
    }
}

impl Drop for ShardsLock {
    /// The states this registry holds drop with it and detach themselves; the count of loaded
    /// shards it added to the table has to leave too, or a store reopened by a new engine would
    /// wait forever for shards nobody holds.
    fn drop(&mut self) {
        if let Some(stats) = self.slab_live.get() {
            stats.note_loaded(-(self.owners.shard_ids().len() as i64));
        }
    }
}

impl Default for ShardsLock {
    fn default() -> Self {
        Self::new(HashMap::new())
    }
}

impl std::fmt::Debug for ShardsLock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ShardsLock").field("ownership", &"per-shard").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod lane_pool_construction_tests {
    use super::*;

    /// A fresh `ShardsLock` -- the shape of every engine test fixture -- must not spawn the lane
    /// pool's worker threads until something actually calls `lane_submit`. `ShardLanePool::default()`
    /// spawns `TS_SHARD_LANES` OS threads; with routing off (the default), `execute_with_storage_override`
    /// never calls `lane_submit` at all, so a `ShardsLock` that never runs a command should never
    /// build one either. Planted fault: constructing `lane_pool` eagerly (`Default::default()` on
    /// the field, as Stage A originally did) turns this red, because `lane_pool_was_built` only
    /// checks `OnceLock::get()`, which an eager field would always report built.
    #[test]
    fn a_fresh_shards_lock_never_builds_its_lane_pool_on_its_own() {
        let lock = ShardsLock::default();
        assert!(!lock.lane_pool_was_built(), "constructing the registry must not spawn lane threads");
    }

    /// Once something actually submits work through a lane, the pool from then on reports built
    /// -- `lane_submit` itself is the only thing that may trigger construction.
    #[test]
    fn the_lane_pool_is_built_exactly_once_a_submit_actually_happens() {
        let lock = ShardsLock::default();
        assert!(!lock.lane_pool_was_built());
        let result = lock.lane_submit(1, || 7);
        assert_eq!(result, 7);
        assert!(lock.lane_pool_was_built(), "a real submit must have built the pool");
    }
}
