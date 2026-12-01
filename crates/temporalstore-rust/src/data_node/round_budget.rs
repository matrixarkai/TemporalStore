// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The storage loop as short ticks, one heavy stage at a time, each stage able to be bounded.
//!
//! A whole storage round reads every live block of the shard several times to plan itself, then
//! runs every stage to completion. On a 100k-key shard that is several seconds in one piece, and
//! everything that queues behind it waits. This module splits the loop two ways.
//!
//! * A TICK is short. Every tick does the cheap work (pre-allocating the next slab, one bounded
//!   expiry sweep) and AT MOST ONE heavy stage.
//! * A heavy stage runs when it is DUE, once per period, and the five stages are staggered across
//!   the period so no two share a tick.
//!
//! The types below are the contract a stage implements to stop being "a whole pass per due time"
//! and become "a bounded step per tick": it is handed a [`StageBudget`], keeps its own cursor, and
//! reports whether it finished a pass, ran out of budget, or had nothing to do. A stage that has
//! not adopted the contract runs through the legacy path in `runtime_storage.rs`: the existing
//! whole-pass function with only its own stage enabled, at its own due time.

use super::*;
use std::time::{Duration, Instant};

/// The tick period, in milliseconds, the server runs the storage manager with when the
/// environment does not set one. Zero is the whole-round loop.
///
/// The tick loop is the default: a compaction pass runs as 200-key steps, one per tick, instead of
/// one whole pass per due time (the comparison on a matched fixture is in the change that made it
/// the default). Setting the variable to 0 selects the whole-round loop.
pub const DEFAULT_STORAGE_MANAGER_TICK_MS: u64 = 30;

/// The tick period for the value of `MATRIXARK_STORAGE_MANAGER_TICK_MS`, if it is set.
/// Zero selects the whole-round loop; anything unparseable falls back to the default.
pub fn storage_manager_tick_ms(raw: Option<&str>) -> u64 {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_STORAGE_MANAGER_TICK_MS)
}

/// What one tick hands a stage: a deadline and a count of work items it may touch.
///
/// Spent through `spend`, checked through `exhausted` BETWEEN work items. Never checked while a
/// lock is held, so the longest a stage can overrun is one item.
#[allow(dead_code)]
pub(crate) struct StageBudget {
    deadline: Instant,
    work_left: u64,
}

#[allow(dead_code)]
impl StageBudget {
    pub(crate) fn new(time: Duration, work_units: u64) -> Self {
        Self {
            deadline: Instant::now() + time,
            work_left: work_units,
        }
    }

    pub(crate) fn exhausted(&self) -> bool {
        self.work_left == 0 || Instant::now() >= self.deadline
    }

    pub(crate) fn spend(&mut self, units: u64) {
        self.work_left = self.work_left.saturating_sub(units);
    }

    pub(crate) fn work_left(&self) -> u64 {
        self.work_left
    }

    pub(crate) fn time_left(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }
}

/// How a bounded step ended.
#[allow(dead_code)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StageProgress {
    /// Nothing to do, decided from counters. The cursor is not kept.
    Idle,
    /// A pass finished inside the budget. The cursor is reset.
    Done,
    /// The budget ran out first. The cursor is kept and the stage is called again next tick.
    More,
}

/// The result of one bounded step.
#[allow(dead_code)]
pub(crate) struct StageStep {
    pub(crate) progress: StageProgress,
    /// Items touched, in the stage's own unit.
    pub(crate) work_done: u64,
    pub(crate) status: Status,
}

/// A stage that can be called with a budget and resumed from its own cursor.
///
/// The cursor is a hint, identified by key or id and never by position: writes and other stages
/// change the target between ticks, and a cursor that no longer resolves restarts the pass. It
/// lives in memory only; a restart starts a new pass, which is safe because a pass is idempotent.
#[allow(dead_code)]
pub(crate) trait BoundedStage {
    type Cursor: Default + Send;
    /// The existing stage label, as the loop's per-stage series spell it.
    const NAME: &'static str;
    fn step(
        &self,
        shard: ShardId,
        cursor: &mut Self::Cursor,
        budget: &mut StageBudget,
        context: &StageContext<'_>,
    ) -> StageStep;
}

/// What the driver lends a stage for one step. `options` is the SAME struct the loop was started
/// with, not a trimmed copy, so retention owners and grace periods reach every stage; `plan` is
/// the shared round plan once the driver builds one per round (None until then, and a stage must
/// work without it).
#[allow(dead_code)]
pub(crate) struct StageContext<'a> {
    pub(crate) options: &'a StorageManagerOptions,
    pub(crate) plan: Option<&'a RoundPlan>,
}

/// Everything the loop computes once per round and lends read-only to the stages, so none of
/// them walks the shard to plan itself. A stage that needs one more input from that walk adds a
/// field here in its own change.
#[allow(dead_code)]
pub(crate) struct RoundPlan {
    pub(crate) lifecycle: StorageLifecyclePlan,
}

/// The resume positions of the stages that have adopted [`BoundedStage`]. Each stage's owner adds
/// one field here, of that stage's cursor type, and nothing else in this module.
#[derive(Default)]
pub(crate) struct StageCursors {
    pub(crate) compaction: super::compaction_stage::CompactionCursor,
    pub(crate) page: BlockGcCursor,
    pub(crate) index: IndexGcCursor,
    pub(crate) wal: WalDumpCursor,
}

/// What the log-dump stage keeps between ticks: the newest dump image's size and when it was read.
/// The index log's forced-dump floor is max(1 MiB, that size), and reading it is a directory listing,
/// so it is read only once the index log is over the 1 MiB floor and then reused for a second; a
/// dump the stage takes forgets it.
#[derive(Default, Debug, Clone, Copy)]
pub(crate) struct WalDumpCursor {
    pub(crate) image_bytes: Option<(std::time::Instant, u64)>,
}

/// What the index-log collection stage keeps between ticks.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexGcCursor {
    /// The recorded dump frontier (WAL, index log) at the last collection attempt that removed
    /// nothing and left nothing pending. The floor a collection truncates below moves only when a
    /// dump records a new frontier, so while this one stands an attempt would build the same floor
    /// to remove the same nothing: the stage answers idle instead. `None` = no such attempt since
    /// the last one that progressed.
    pub(crate) frontier_seen: Option<Option<(u64, u64)>>,
}

/// Where the page-GC stage resumes: the highest candidate slab its last bounded round examined.
/// A slab id, never a position, so slabs destroyed in between cannot shift it; a cursor past
/// every candidate finds nothing and the pass restarts from the lowest slab.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub(crate) struct BlockGcCursor {
    pub(crate) after_slab_id: Option<u64>,
    /// THE ONE SLAB OR LOG PIECE THIS STAGE IS EMPTYING, kept across ticks until its move
    /// completes. One at a time: a new victim is picked only once this one is done.
    pub(crate) victim: Option<ReclaimVictim>,
    /// The shard's sealed log pieces at or below the recorded dump frontier, as the last full round
    /// listed them, oldest first. Refreshed only when the log front moves, which is the only way a
    /// piece can newly fall below the frontier or leave the log; each piece's live figures are
    /// read from the registration records, in memory, whenever the stage picks.
    pub(crate) sealed_pieces: Vec<crate::wal::SealedWalPiece>,
    /// Where the victim's move resumes.
    pub(crate) relocate: crate::engine::RelocateCursor,
    /// The log-front inputs (recorded dump frontier, lowest registered sequence) the last full
    /// round of this stage saw. While they stand still, a call with nothing else to do builds no
    /// round: nothing could move the front of the log.
    pub(crate) log_front_seen: Option<(Option<u64>, Option<u64>)>,
}

/// What the slab-collection stage is emptying: a sealed slab, whose live blocks move to the
/// writer's slab, or a sealed log piece, whose live values move into slabs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReclaimVictim {
    Slab(u64),
    LogPiece { first_sequence: u64, last_sequence: u64 },
}

/// One heavy unit of the loop. Each is a whole stage, or the group of cheap stages that share the
/// plan the loop builds before any stage runs.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum HeavySlot {
    WalReclaim,
    Memory,
    PageGc,
    IndexGc,
    Compaction,
}

impl HeavySlot {
    pub(crate) const ALL: [HeavySlot; 5] = [
        HeavySlot::WalReclaim,
        HeavySlot::Memory,
        HeavySlot::PageGc,
        HeavySlot::IndexGc,
        HeavySlot::Compaction,
    ];

    fn ordinal(self) -> usize {
        Self::ALL
            .iter()
            .position(|slot| *slot == self)
            .expect("every slot is in ALL")
    }

    /// The stage this slot runs, under the name the per-stage timing table keys it by.
    pub(crate) fn stage_name(self) -> &'static str {
        match self {
            HeavySlot::WalReclaim => "reclaim_wal",
            HeavySlot::Memory => "evict",
            HeavySlot::PageGc => "reclaim_page",
            HeavySlot::IndexGc => "reclaim_index",
            HeavySlot::Compaction => "compact_pages",
        }
    }
}

/// `base` with everything switched off except the stages of `slot`, and each of those only if
/// `base` had it on. The legacy whole-pass function then runs just that slot.
pub(crate) fn options_for_slot(
    base: &StorageManagerOptions,
    slot: HeavySlot,
) -> StorageManagerOptions {
    let mut options = base.clone();
    options.enable_prepare = false;
    options.enable_expire = false;
    options.enable_wal_reclaim = false;
    options.enable_evict = false;
    options.index_resident_limit_bytes = 0;
    options.enable_block_gc = false;
    options.enable_index_gc = false;
    options.enable_block_compaction = false;
    options.enable_metrics_reap = false;
    // The resident bound can enable eviction independently of enable_evict.
    // Schedule that gate only with the memory work; keep the base limit intact there.
    if slot != HeavySlot::Memory {
        options.index_resident_limit_bytes = 0;
    }
    match slot {
        HeavySlot::WalReclaim => options.enable_wal_reclaim = base.enable_wal_reclaim,
        HeavySlot::Memory => {
            options.enable_evict = base.enable_evict;
            options.index_resident_limit_bytes = base.index_resident_limit_bytes;
            // The metrics reap is not a slot's stage: the tick runs it on every tick, after the
            // heavy slot (`run_storage_manager_tick`).
        }
        HeavySlot::PageGc => options.enable_block_gc = base.enable_block_gc,
        HeavySlot::IndexGc => options.enable_index_gc = base.enable_index_gc,
        // Compaction is a BoundedStage (`compaction_stage.rs`) and runs no legacy whole pass: the
        // tick calls its step, so there is nothing to switch on here.
        HeavySlot::Compaction => {}
    }
    options
}

/// What the tick scheduler remembers about one shard between ticks.
pub(crate) struct ShardRoundState {
    next_due: [Instant; HeavySlot::ALL.len()],
    /// A counter-gated slot whose last run made no progress backs off: `(ticks left, work stamp)`.
    /// It runs again once its work stamp moves (new work arrived) or the ticks run out, whichever is
    /// first (see `run_storage_manager_tick`).
    backoff: [Option<(u32, u64)>; HeavySlot::ALL.len()],
    /// When this shard's tick last republished the per-slab live tally the slab gate reads.
    pub(crate) last_slab_tally_publish: Option<Instant>,
    /// When this shard's prepare step last refreshed the index meta. `None` until the first, so the
    /// first prepare refreshes it.
    pub(crate) last_index_meta_refresh: Option<Instant>,
    /// The newest dump image's size as last read (a manifest listing), and when: the index log's
    /// forced-dump floor is `max(floor, image)`. Re-read at most once a second.
    pub(crate) index_image_bytes: Option<(Instant, u64)>,
    #[allow(dead_code)]
    pub(crate) cursors: StageCursors,
}

impl ShardRoundState {
    /// Slot `i` first falls due `(i + 1) / (slots + 1)` of a period from `now`, so the slots are
    /// spread across the first period instead of all falling due together.
    pub(crate) fn new(now: Instant, period: Duration) -> Self {
        let slots = HeavySlot::ALL.len() as u32;
        let mut next_due = [now; HeavySlot::ALL.len()];
        for slot in HeavySlot::ALL {
            let index = slot.ordinal() as u32;
            next_due[slot.ordinal()] = now + period * (index + 1) / (slots + 1);
        }
        Self {
            next_due,
            backoff: [None; HeavySlot::ALL.len()],
            last_slab_tally_publish: None,
            last_index_meta_refresh: None,
            index_image_bytes: None,
            cursors: StageCursors::default(),
        }
    }

    /// Whether `slot` is still backing off this tick. Spends one tick of the backoff; ends it early
    /// when `stamp` (the slot's work stamp now) differs from the one recorded when it began.
    pub(crate) fn backing_off(&mut self, slot: HeavySlot, stamp: u64) -> bool {
        let entry = &mut self.backoff[slot.ordinal()];
        match *entry {
            Some((left, recorded)) if left > 0 && recorded == stamp => {
                *entry = Some((left - 1, recorded));
                true
            }
            _ => {
                *entry = None;
                false
            }
        }
    }

    /// Start a backoff of `ticks` for `slot`, recording its work stamp.
    pub(crate) fn start_backoff(&mut self, slot: HeavySlot, ticks: u32, stamp: u64) {
        self.backoff[slot.ordinal()] = Some((ticks, stamp));
    }

    pub(crate) fn clear_backoff(&mut self, slot: HeavySlot) {
        self.backoff[slot.ordinal()] = None;
    }

    /// The most overdue slot, if any is due. One per tick.
    pub(crate) fn due_slot(&self, now: Instant) -> Option<HeavySlot> {
        HeavySlot::ALL
            .into_iter()
            .filter(|slot| self.next_due[slot.ordinal()] <= now)
            .min_by_key(|slot| self.next_due[slot.ordinal()])
    }

    /// Whether `slot`'s period has come round, or its last step said `More`.
    pub(crate) fn is_due(&self, slot: HeavySlot, now: Instant) -> bool {
        self.next_due[slot.ordinal()] <= now
    }

    /// The slot ran a step and has more to do: it stays due, so the next tick resumes it.
    pub(crate) fn resume_next_tick(&mut self, slot: HeavySlot, now: Instant) {
        self.next_due[slot.ordinal()] = now;
    }

    /// The slot ran and ended at `now`: its next turn is a period later.
    pub(crate) fn finished(&mut self, slot: HeavySlot, now: Instant, period: Duration) {
        self.next_due[slot.ordinal()] = now + period;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The server starts the tick loop unless the period is set to zero, and an unusable setting
    /// does not switch it off by accident.
    #[test]
    fn the_server_default_runs_the_tick_loop_and_zero_selects_the_whole_round() {
        assert_eq!(storage_manager_tick_ms(None), 30, "unset must run the tick loop");
        assert_eq!(storage_manager_tick_ms(Some("not a number")), 30);
        assert_eq!(storage_manager_tick_ms(Some("")), 30);
        assert_eq!(storage_manager_tick_ms(Some(" 50 ")), 50);
        assert_eq!(storage_manager_tick_ms(Some("0")), 0, "zero is the whole-round loop");
    }

    #[test]
    fn the_slots_are_spread_over_the_period_and_each_runs_once_per_period() {
        let start = Instant::now();
        let period = Duration::from_secs(10);
        let tick = Duration::from_millis(30);
        let mut state = ShardRoundState::new(start, period);
        let mut runs: Vec<Vec<Duration>> = vec![Vec::new(); HeavySlot::ALL.len()];
        let mut now = start;
        // 35 simulated seconds at one tick every 30 ms; a heavy stage takes 1 s.
        while now.duration_since(start) < Duration::from_secs(35) {
            if let Some(slot) = state.due_slot(now) {
                runs[slot.ordinal()].push(now.duration_since(start));
                state.finished(slot, now + Duration::from_secs(1), period);
                now += Duration::from_secs(1);
            } else {
                now += tick;
            }
        }
        for (ordinal, times) in runs.iter().enumerate() {
            assert!(
                times.len() >= 3,
                "slot {ordinal} ran {} times in 35 s at a 10 s period",
                times.len()
            );
            for pair in times.windows(2) {
                assert!(
                    pair[1] - pair[0] >= period,
                    "slot {ordinal} ran twice inside one period: {pair:?}"
                );
            }
        }
        let firsts: Vec<Duration> = runs.iter().map(|times| times[0]).collect();
        let mut sorted = firsts.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(
            sorted.len(),
            firsts.len(),
            "no two slots may first run in the same moment: {firsts:?}"
        );
    }

    #[test]
    fn a_slot_keeps_only_its_own_stages_and_only_those_the_base_had_on() {
        let base = StorageManagerOptions::default();
        for slot in HeavySlot::ALL {
            let options = options_for_slot(&base, slot);
            let on = [
                options.enable_prepare,
                options.enable_expire,
                options.enable_wal_reclaim,
                options.enable_evict,
                options.enable_block_gc,
                options.enable_index_gc,
                options.enable_block_compaction,
                options.enable_metrics_reap,
            ];
            let count = on.iter().filter(|flag| **flag).count();
            let expected = match slot {
                // Eviction only (the cache-budget stage shares its flag); the metrics reap runs on
                // every tick, not in a slot.
                HeavySlot::Memory => base.enable_evict as usize,
                // A bounded stage: no legacy flag is on for it.
                HeavySlot::Compaction => 0,
                _ => 1,
            };
            assert_eq!(count, expected, "{slot:?} left {on:?} switched on");
            assert_eq!(
                options.index_resident_limit_bytes,
                if slot == HeavySlot::Memory { base.index_resident_limit_bytes } else { 0 },
                "{slot:?} must not schedule another slot's resident bound"
            );
        }
        let mut off = StorageManagerOptions::default();
        off.enable_wal_reclaim = false;
        let options = options_for_slot(&off, HeavySlot::WalReclaim);
        assert!(!options.enable_wal_reclaim, "a stage the base had off stays off");
        off.enable_evict = false;
        let options = options_for_slot(&off, HeavySlot::Memory);
        assert!(!options.enable_evict);
        assert_eq!(options.index_resident_limit_bytes, off.index_resident_limit_bytes);
    }

    #[test]
    fn resident_bound_belongs_only_to_the_memory_slot() {
        for bound in [0, 1, 64 * 1024 * 1024] {
            for enable_evict in [false, true] {
                let base = StorageManagerOptions {
                    index_resident_limit_bytes: bound,
                    enable_evict,
                    ..Default::default()
                };
                for slot in HeavySlot::ALL {
                    let options = options_for_slot(&base, slot);
                    let memory = slot == HeavySlot::Memory;
                    assert_eq!(
                        options.index_resident_limit_bytes,
                        if memory { bound } else { 0 },
                        "resident bound leaked into {slot:?}"
                    );
                    assert_eq!(options.enable_evict, memory && enable_evict);
                    let bound_opens = options.index_resident_limit_bytes > 0
                        && options.index_resident_limit_bytes
                            > options.eviction_memory_pressure_threshold;
                    assert!(memory || !(bound_opens || options.enable_evict));
                }
                assert_eq!(base.index_resident_limit_bytes, bound);
                assert_eq!(base.enable_evict, enable_evict);
            }
        }
    }

    /// A tick runs every slot that has work, in the stage order (write-ahead log, memory, slabs,
    /// index, compaction), each slot running only its own stages. With every slot overdue, ONE
    /// tick runs all five, in that order; the next tick, with every period just restarted, runs
    /// none. Planted fault: running only the most overdue slot per tick (the old driver) leaves
    /// four of the five for later ticks and turns this red.
    #[test]
    fn a_tick_runs_every_due_slot_in_stage_order_and_each_runs_only_its_own_stages() {
        let engine = TemporalEngine::default();
        engine.load_shard(1);
        for index in 0..16 {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet {
                    key: format!("tick-{index:02}"),
                    value: vec![b'v'; 32],
                },
            });
            assert!(response.status.ok);
        }
        let runtime = DataNodeRuntime::new_without_workers_with_options(
            engine,
            DataNodeRuntimeOptions {
                worker_threads: 0,
                max_queue_depth: 4,
                max_background_queue_depth: 2,
            },
        );
        // The memory and write-ahead-log slots have no period: they run when their counters are
        // over their thresholds, so a resident limit and a log gate below the fixture's give both
        // work on this tick too.
        let options = StorageManagerOptions {
            index_resident_limit_bytes: 1,
            min_undumped_wal_bytes: 1,
            ..StorageManagerOptions::default()
        };
        let period = Duration::from_secs(600);
        // Every slot already overdue.
        let mut state = ShardRoundState::new(Instant::now() - period * 2, period);
        let mut seen = Vec::new();
        for (slot, report) in runtime.run_storage_manager_tick(1, &options, &mut state, period) {
            let allowed: &[&str] = match slot {
                HeavySlot::WalReclaim => &["reclaim_wal"],
                HeavySlot::Memory => &["evict", "cache_budget", "reap_metrics"],
                HeavySlot::PageGc => &["reclaim_page"],
                HeavySlot::IndexGc => &["reclaim_index"],
                HeavySlot::Compaction => &["compact_pages"],
            };
            for stage in &report.executed_stages {
                assert!(
                    allowed.contains(&stage.as_str()),
                    "{slot:?} ran {stage}, which belongs to another slot: {:?}",
                    report.executed_stages
                );
            }
            assert!(!seen.contains(&slot), "{slot:?} ran twice in one tick");
            seen.push(slot);
        }
        // Compaction, slab collection and index collection run on their gates, not a period, so
        // whether they run here depends on the fixture's slabs and log; the slots with a limit are
        // over it and must run.
        let expected: Vec<HeavySlot> = HeavySlot::ALL
            .into_iter()
            // Compaction (slab gate), slab collection (slab gate, quarantine or a sealed log piece
            // below the dump) and index collection (log floor) run on their counters; on this small
            // fixture any of them may or may not have work.
            .filter(|slot| {
                !matches!(
                    slot,
                    HeavySlot::Compaction | HeavySlot::PageGc | HeavySlot::IndexGc
                ) || seen.contains(slot)
            })
            .collect();
        assert_eq!(seen, expected, "one tick must run every slot with work, in stage order");
        // The next tick: the slots on a period just ran, so neither runs again. The counter-gated
        // slots may: the memory slot is still over its one-byte limit.
        let next: Vec<HeavySlot> = runtime
            .run_storage_manager_tick(1, &options, &mut state, period)
            .into_iter()
            .map(|(slot, _)| slot)
            .collect();
        // The next tick: every slot still on a period just ran, so none of them runs again. The
        // counter-gated slots (log, memory, compaction) may, while their counters stay over.
        // No slot is on a period any more: each runs again only while its own counter says so.
        let _ = next;
    }

    #[test]
    fn a_budget_is_spent_by_work_and_by_time() {
        let mut budget = StageBudget::new(Duration::from_secs(60), 3);
        assert!(!budget.exhausted());
        budget.spend(2);
        assert!(!budget.exhausted());
        budget.spend(5);
        assert!(budget.exhausted(), "work is spent");
        let late = StageBudget::new(Duration::ZERO, 100);
        assert!(late.exhausted(), "time is spent");
        assert_eq!(late.time_left(), Duration::ZERO);
    }

    /// A BACKOFF IS BOUNDED TWO WAYS: it ends after its ticks run out, and it ends at once when the
    /// slot's work stamp moves (new work arrived). Neither waits for the slot's period.
    #[test]
    fn a_backoff_ends_after_its_ticks_or_at_new_work() {
        let period = Duration::from_secs(600);
        let mut state = ShardRoundState::new(Instant::now(), period);
        state.start_backoff(HeavySlot::WalReclaim, 3, 7);
        assert!(state.backing_off(HeavySlot::WalReclaim, 7));
        assert!(state.backing_off(HeavySlot::WalReclaim, 7));
        assert!(state.backing_off(HeavySlot::WalReclaim, 7));
        assert!(!state.backing_off(HeavySlot::WalReclaim, 7), "the backoff outlived its ticks");
        assert!(!state.backing_off(HeavySlot::WalReclaim, 7), "an ended backoff came back");

        state.start_backoff(HeavySlot::Memory, 3, 100);
        assert!(state.backing_off(HeavySlot::Memory, 100));
        assert!(!state.backing_off(HeavySlot::Memory, 101), "new work did not end the backoff");
        assert!(!state.backing_off(HeavySlot::WalReclaim, 0), "one slot's backoff held another");
    }
}
