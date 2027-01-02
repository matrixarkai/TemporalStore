// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use crate::engine::timestamped_series::TimestampedSeriesWrite as _;
use super::*;
// FOR THE SLOT'S SERIES SURFACE: `ObjectSlot` implements these, and the names it keeps
// (`len`, `get`, `is_empty`) already matched the call sites -- only the trait was out of
// scope here. Anonymous, because only the methods are wanted.
use crate::engine::timestamped_series::TimestampedSeries as _;

#[cfg(test)]
thread_local! {
    /// Planted: the dump writes no control-state series block, so a key no block ever named is not
    /// anchored in the bucket index and the dump carries nothing for it.
    pub(crate) static DUMP_SKIPS_CONTROL_STATE_SERIES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Planted: the dump writes the series block into the log, as a write under the async config
    /// does, so the block has no placement and the dump refuses.
    pub(crate) static DUMP_WRITES_SERIES_INTO_THE_LOG: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) struct ResidentStringCapture {
    handle: super::shard_state_registry::ShardStateHandle<ShardState>,
    pub(super) addresses: Vec<(std::sync::Arc<str>, crate::block_store::ElementEntry, u64)>,
    pub(super) start: u32,
    pub(super) end: u32,
}

/// What a re-point frees in the resident store: the log-resident address the value had (its
/// ticket offset and length on the log sentinel) and the routing slot it was filed under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReleasedResident {
    pub(crate) offset: u64,
    pub(crate) len: u64,
    pub(crate) slot: u32,
}

// A pre-existing unknown debt cannot be narrowed to the record being replayed.
fn replay_unknown_owner_claims<'a>(
    shard: &ShardState,
    keys: impl Iterator<Item = &'a str>,
    range: (u32, u32),
) -> std::collections::BTreeSet<u32> {
    keys.filter_map(|key| {
        let id = block_routing_bucket(key, range.0, range.1);
        let logical = shard.dirty_objects.has_bucket(id);
        let unknown = shard.bucket_index.bucket_map.get(&id)
            .map(|bucket| (bucket.dirty() || logical) && bucket.first_dirty_wal_sequence == 0)
            .unwrap_or(logical);
        unknown.then_some(id)
    }).collect()
}

#[cfg(test)]
thread_local! {
    /// PLANT: a value moved out of the log re-files its bucket with no claim again, the shape the
    /// claim on the source record replaced.
    pub(crate) static MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// PLANT: a bucket that already holds a claim keeps it when a value is moved out of the log, even
    /// when that claim is newer than the record the value came from -- the shape this replaced.
    pub(crate) static MOVED_CLAIM_KEEPS_A_LATER_ONE_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// PLANT: the dump's container move re-files its buckets with no claim again, the shape this
    /// replaced. Inert unless a test sets it.
    pub(crate) static CONTAINER_MOVE_CLAIMS_NOTHING_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

fn moved_claim_left_unknown() -> bool {
    #[cfg(test)]
    if MOVED_CLAIM_LEFT_UNKNOWN_FOR_PLANT.with(std::cell::Cell::get) {
        return true;
    }
    false
}

fn moved_claim_keeps_a_later_one() -> bool {
    #[cfg(test)]
    if MOVED_CLAIM_KEEPS_A_LATER_ONE_FOR_PLANT.with(std::cell::Cell::get) {
        return true;
    }
    false
}

fn note_replayed_owner_claims<'a>(
    shard: &mut ShardState,
    keys: impl Iterator<Item = &'a str>,
    range: (u32, u32),
    unknown: &std::collections::BTreeSet<u32>,
    sequence: u64,
    pages_already_marked: bool,
) {
    for key in keys {
        let id = block_routing_bucket(key, range.0, range.1);
        if pages_already_marked {
            // Installing a set member already marked its page. Record the owner
            // claim without propagating it back onto checkpointed siblings.
            super::storage_bucket_internals::mark_replayed_page_owner(shard, key, id);
        } else {
            super::storage_bucket_internals::mark_object_dirty_at_bucket(shard, key, id);
        }
        if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&id) {
            if bucket.first_dirty_wal_sequence == 0 && !unknown.contains(&id) {
                bucket.first_dirty_wal_sequence = sequence;
            }
        }
    }
    // WAL records carry no IndexLog receipt. Do not turn a WAL sequence into one.
}

impl Default for TemporalEngine {
    fn default() -> Self {
        Self::with_cache_and_block_store(MultiLayerCache::default(), BlockStore::default())
    }
}

/// THE TWO THINGS THE APPLY PATH DOES TO A TIMESTAMPED SERIES, each dispatched by kind.
///
/// These replace a single function that handed out `&mut HashMap<String, BTreeMap<u64, _>>` for
/// six kinds. That shape was one place, which is what its note said it was for -- but it was one
/// place that named a CONTAINER, so the six could not be narrowed one at a time: the tree recorded
/// exactly that in `the_bucket_index_holds_one_block_out_of_line_and_the_series_maps_hold_none`,
/// where it was a compile-time proof rather than a remark.
///
/// Dispatching the OPERATION instead keeps the single place and removes the coupling. Each arm
/// names its own map, so a kind whose series changes representation changes its own arm and no
/// other, and no caller can be handed a series whose shape it does not know -- there is no series
/// handed out at all.
fn remove_timestamped_series(
    shard: &mut super::state::ShardState,
    kind: &str,
    object_key: &str,
) -> bool {
    match kind {
        "feature" => {
            // The ring of a key that is gone is gone with it (see `delete_record_exact`).
            shard.forget_retry_ring(object_key);
            shard.forget_sample_tails(object_key);
            shard.features_mut().remove(object_key).is_some()
        }
        "context_index" => shard.context_indexes_mut().remove(object_key).is_some(),
        "context_audit" => shard.context_audits_mut().remove(object_key).is_some(),
        "context_child" => shard.context_children_mut().remove(object_key).is_some(),
        "context_summary" => shard.context_summaries_mut().remove(object_key).is_some(),
        "context_compression" => shard.context_compressions_mut().remove(object_key).is_some(),
        // NOT A TIMESTAMPED KIND. Distinguished from "the key was not there" by the caller, which
        // treats an unknown kind as a refusal to apply and an absent key as nothing to do.
        _ => return false,
    };
    true
}

/// Set or clear one point of one object's series, answering with the addresses that SURVIVE.
///
/// `None` means the kind is not a timestamped series kind. An empty `Vec` means it is, and the
/// object has no points left -- which the shared operation has already taken the key out of the
/// map for.
/// The instants of one timestamped series at or below a boundary, by kind.
///
/// Mirrors `apply_timestamped_point`'s dispatch deliberately: the two must cover the same kinds,
/// and sitting next to it is what makes a missing arm visible.
fn timestamped_instants_through(
    shard: &super::state::ShardState,
    kind: &str,
    object_key: &str,
    through: u64,
) -> Option<Vec<u64>> {
    use super::timestamped_series::instants_through as instants;
    Some(match kind {
        "feature" => instants(shard.features(), object_key, through),
        "context_index" => instants(shard.context_indexes(), object_key, through),
        "context_audit" => instants(shard.context_audits(), object_key, through),
        "context_child" => instants(shard.context_children(), object_key, through),
        "context_summary" => instants(shard.context_summaries(), object_key, through),
        "context_compression" => instants(shard.context_compressions(), object_key, through),
        _ => return None,
    })
}

fn apply_timestamped_point(
    shard_id: ShardId,
    shard: &mut super::state::ShardState,
    kind: &str,
    object_key: &str,
    at: u64,
    address: Option<crate::block_store::ElementEntry>,
) -> Option<Vec<crate::block_store::ElementEntry>> {
    use super::timestamped_series::set_point_for_owned_key as apply;
    // A point deletion can remove the row that owns the bucket references.
    // Retire its blocks while the row can still identify them. A range trim
    // also comes through here, one instant at a time.
    if address.is_none() {
        use super::timestamped_series::TimestampedSeries;
        let rows = match kind {
            "feature" => shard.features(),
            "context_index" => shard.context_indexes(),
            "context_audit" => shard.context_audits(),
            "context_child" => shard.context_children(),
            "context_summary" => shard.context_summaries(),
            "context_compression" => shard.context_compressions(),
            _ => return None,
        };
        if rows.get(object_key).is_some_and(|row| {
            TimestampedSeries::len(row) == 1 && TimestampedSeries::get(row, at).is_some()
        }) {
            super::sync_bucket_index_object_blocks(
                shard, shard_id, kind, object_key, Vec::new(), true,
            );
        }
    }
    Some(match kind {
        "feature" => apply(shard.features_mut(), object_key, at, address),
        "context_index" => apply(shard.context_indexes_mut(), object_key, at, address),
        "context_audit" => apply(shard.context_audits_mut(), object_key, at, address),
        "context_child" => apply(shard.context_children_mut(), object_key, at, address),
        "context_summary" => apply(shard.context_summaries_mut(), object_key, at, address),
        "context_compression" => apply(shard.context_compressions_mut(), object_key, at, address),
        _ => return None,
    })
}

fn insert_timestamped_point_if_absent(
    shard: &mut super::state::ShardState,
    kind: &str,
    object_key: &str,
    at: u64,
    address: &crate::block_store::ElementEntry,
) -> Option<bool> {
    use super::timestamped_series::insert_point_if_absent as insert;
    Some(match kind {
        "feature" => insert(shard.features_mut(), object_key, at, address),
        "context_index" => insert(shard.context_indexes_mut(), object_key, at, address),
        "context_audit" => insert(shard.context_audits_mut(), object_key, at, address),
        "context_child" => insert(shard.context_children_mut(), object_key, at, address),
        "context_summary" => insert(shard.context_summaries_mut(), object_key, at, address),
        "context_compression" => insert(shard.context_compressions_mut(), object_key, at, address),
        _ => return None,
    })
}

#[cfg(test)]
#[path = "timestamped_replay_append_tests.rs"]
mod timestamped_replay_append_tests;

#[cfg(test)]
thread_local! {
    /// Runs inside the log-resident value move, once per key, after the value's block copy is
    /// written and before its new address is published (and the log registration retired). The
    /// key is the one being moved. A test pauses here so readers land in the window where a value
    /// changes address from the log to a block; without the pause that window is microseconds.
    pub(crate) static BEFORE_RESIDENT_MOVE_PUBLISH: std::cell::RefCell<Option<Box<dyn FnMut(&str)>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) static LAST_REPLAY_WATERMARK: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Was the serving gate SHUT at the moment WAL replay began? Recorded per replay.
///
/// `recovering` is set by two production sites -- `load_shard_with` on the load path, and
/// `install_bucket_dump_manifest` when a dump lands on an already-loaded shard -- and it is read
/// by `execute`, by the stream-batch apply, by the storage-manager cycle and by the reclaim RPC.
/// Nothing asserted that EITHER site actually shuts it. Every test that exercises the gate
/// publishes the info row itself through `test_publish_recovering_shard`, which is a fixture that
/// sets the flag by hand, so the claim under test was supplied by the test: both production sites
/// were changed to publish `recovering: false` and the whole suite stayed green.
///
/// Recorded at the one point both paths funnel through, so a guard can say "the gate was shut
/// while the real replay ran" about the code that ships rather than about a fixture. A read
/// arriving in that window is answered from an index that describes the shard as it was at the
/// checkpoint, and a write arriving in it interleaves with replay and regresses the anchor.
#[cfg(test)]
pub(crate) static REPLAY_ENTERED_WITH_SERVING_GATE_SHUT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// WHAT EACH PHASE OF A RESTORE COST, recorded where `load_shard_with` moves between them.
///
/// A restore is four jobs in a row -- read the durable checkpoint, publish the shard, replay the
/// WAL tail, fold that tail back into the index -- and from outside it is one call that either
/// answers `Ok` or does not. Nothing said which of the four an expensive restart spent its
/// syscalls in, so nothing could say where to look when a shard takes too long to come back.
///
/// Two quantities are recorded at each boundary:
///
///   * allocations and elapsed nanoseconds, in process, from the counting allocator and the
///     monotonic clock. Neither costs a syscall, so the probe does not perturb the syscall count
///     it sits beside.
///   * a MARKER: one `statx` of a path that does not exist and never will, naming the phase that
///     just ended. `strace -c` reports one total for a process and offers no way to attribute it
///     to a phase; an ordered trace SPLIT at these markers gives per-phase sections whose counts
///     sum to that total by construction, which is the only attribution with a residual of zero.
///
/// Test-only, and inert until `begin()` arms it -- the ordinary suite loads shards constantly and
/// pays one relaxed atomic load per boundary for this.
#[cfg(test)]
pub(crate) mod restore_phase_probe {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// What one phase of one restore cost.
    #[derive(Clone, Debug, Default)]
    pub(crate) struct PhaseCost {
        pub(crate) phase: String,
        pub(crate) allocs: u64,
        pub(crate) alloc_bytes: u64,
        pub(crate) nanos: u64,
    }

    /// Records the walk decoded, and of those, the ones dropped because the checkpoint
    /// already covers them. Counted where the walk hands each record over -- BEFORE the
    /// sequence test branches, so neither arm can be the one that misses the increment.
    pub(crate) static RECORDS_DECODED: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    pub(crate) static RECORDS_BEHIND_CHECKPOINT: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);

    /// One record came off the walk. `behind` is whether the checkpoint already covers it.
    pub(crate) fn record_decoded(behind: bool) {
        if !ARMED.load(Ordering::Relaxed) {
            return;
        }
        RECORDS_DECODED.fetch_add(1, Ordering::Relaxed);
        if behind {
            RECORDS_BEHIND_CHECKPOINT.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct ProbeState {
        at: std::time::Instant,
        allocs: u64,
        alloc_bytes: u64,
        phases: Vec<PhaseCost>,
        /// Write syscalls counted while the engine write lock was held over the index fold,
        /// and after it was released. See `lock_held_begin`.
        writes_under_engine_lock: u64,
        writes_after_engine_lock: u64,
        lock_entry_writes: u64,
        lock_exit_writes: u64,
    }

    thread_local! {
        static STATE: RefCell<Option<ProbeState>> = const { RefCell::new(None) };
    }

    /// Armed process-wide so the cheap path is a relaxed load rather than a thread-local access.
    /// A restore runs on the thread that called it, so the state itself stays thread-local and two
    /// concurrent loads cannot mix their phases.
    static ARMED: AtomicBool = AtomicBool::new(false);

    /// Where the allocation numbers come from, and what a zero from here means.
    ///
    /// `counted_now` answers `None` when the counting allocator is not installed, which is every
    /// build without `alloc-probe`. That is folded to zero here so the phase arithmetic stays one
    /// shape, and the FACT is carried out separately on `RestoreCost::allocations_were_counted`
    /// -- so a zero in a phase row can always be told apart from a build that was not counting.
    /// The tests that read these numbers assert that flag before reading them.
    fn allocs_now() -> (u64, u64) {
        crate::alloc_probe::counted_now().unwrap_or((0, 0))
    }

    /// Write syscalls this process has issued, from `/proc/self/io`.
    ///
    /// `syscw` and not `wchar`: the question this answers is how many times the durable write
    /// path was ENTERED under a lock, which a byte count cannot distinguish from one large write.
    /// Reading this file costs a read syscall and no write syscall, so sampling it does not move
    /// the number being sampled.
    fn write_syscalls_now() -> u64 {
        let Ok(text) = std::fs::read_to_string("/proc/self/io") else {
            return 0;
        };
        for line in text.lines() {
            if let Some(value) = line.strip_prefix("syscw:") {
                return value.trim().parse().unwrap_or(0);
            }
        }
        0
    }

    /// One `statx` naming a path that cannot exist, so an external trace can be cut here.
    ///
    /// The path is absolute and rooted at a name no store directory uses, so the call resolves
    /// to ENOENT in one syscall without touching anything the restore is reading.
    fn marker(phase: &str) {
        let _ = std::fs::symlink_metadata(format!("/ts-restore-phase-marker/{phase}"));
    }

    /// Arm the probe and open the first phase. Idempotent per thread.
    pub(crate) fn begin() {
        let (allocs, alloc_bytes) = allocs_now();
        STATE.with(|cell| {
            *cell.borrow_mut() = Some(ProbeState {
                at: std::time::Instant::now(),
                allocs,
                alloc_bytes,
                phases: Vec::new(),
                writes_under_engine_lock: 0,
                writes_after_engine_lock: 0,
                lock_entry_writes: 0,
                lock_exit_writes: 0,
            });
        });
        RECORDS_DECODED.store(0, Ordering::Relaxed);
        RECORDS_BEHIND_CHECKPOINT.store(0, Ordering::Relaxed);
        ARMED.store(true, Ordering::Relaxed);
        marker("restore_begin");
    }

    /// Close the phase that just ran and open the next.
    ///
    /// The marker is emitted AFTER the in-process sample, so the syscalls a trace attributes to a
    /// phase are exactly the ones the allocation and time deltas cover.
    pub(crate) fn mark(phase: &str) {
        if !ARMED.load(Ordering::Relaxed) {
            return;
        }
        let (allocs, alloc_bytes) = allocs_now();
        let now = std::time::Instant::now();
        let mut emit = false;
        STATE.with(|cell| {
            let mut slot = cell.borrow_mut();
            let Some(state) = slot.as_mut() else {
                return;
            };
            state.phases.push(PhaseCost {
                phase: phase.to_string(),
                allocs: allocs.saturating_sub(state.allocs),
                alloc_bytes: alloc_bytes.saturating_sub(state.alloc_bytes),
                nanos: now.duration_since(state.at).as_nanos() as u64,
            });
            state.at = now;
            state.allocs = allocs;
            state.alloc_bytes = alloc_bytes;
            emit = true;
        });
        if emit {
            marker(phase);
        }
    }

    /// The engine write lock has just been taken over the post-replay index fold.
    ///
    /// The fold rebuilds the bucket index and SERIALISES the whole shard under this lock, and the
    /// durable write of those bytes happens after it is released. Whether that is still true is
    /// not visible from the call site -- the lock is a block scope and the persist is the next
    /// statement -- so it is counted here instead of argued about.
    pub(crate) fn lock_held_begin() {
        if !ARMED.load(Ordering::Relaxed) {
            return;
        }
        let writes = write_syscalls_now();
        STATE.with(|cell| {
            if let Some(state) = cell.borrow_mut().as_mut() {
                state.lock_entry_writes = writes;
            }
        });
    }

    /// The engine write lock has just been released.
    pub(crate) fn lock_held_end() {
        if !ARMED.load(Ordering::Relaxed) {
            return;
        }
        let writes = write_syscalls_now();
        STATE.with(|cell| {
            if let Some(state) = cell.borrow_mut().as_mut() {
                state.writes_under_engine_lock = writes.saturating_sub(state.lock_entry_writes);
                state.lock_exit_writes = writes;
            }
        });
    }

    /// The durable write that follows the fold has finished.
    pub(crate) fn after_engine_lock() {
        if !ARMED.load(Ordering::Relaxed) {
            return;
        }
        let writes = write_syscalls_now();
        STATE.with(|cell| {
            if let Some(state) = cell.borrow_mut().as_mut() {
                state.writes_after_engine_lock = writes.saturating_sub(state.lock_exit_writes);
            }
        });
    }

    /// What the restore cost, phase by phase, and the two halves of the lock span.
    pub(crate) fn finish() -> RestoreCost {
        marker("restore_end");
        ARMED.store(false, Ordering::Relaxed);
        STATE.with(|cell| {
            let taken = cell.borrow_mut().take();
            match taken {
                Some(state) => RestoreCost {
                    allocations_were_counted: crate::alloc_probe::counted_now().is_some(),
                    phases: state.phases,
                    writes_under_engine_lock: state.writes_under_engine_lock,
                    writes_after_engine_lock: state.writes_after_engine_lock,
                    records_decoded: RECORDS_DECODED.load(Ordering::Relaxed),
                    records_behind_checkpoint: RECORDS_BEHIND_CHECKPOINT
                        .load(Ordering::Relaxed),
                },
                None => RestoreCost::default(),
            }
        })
    }

    #[derive(Clone, Debug, Default)]
    pub(crate) struct RestoreCost {
        /// Whether the counting allocator was installed for this restore. False means every
        /// `allocs` and `alloc_bytes` below is a placeholder, not a measurement.
        pub(crate) allocations_were_counted: bool,
        pub(crate) phases: Vec<PhaseCost>,
        pub(crate) writes_under_engine_lock: u64,
        pub(crate) writes_after_engine_lock: u64,
        /// Records the windowed walk decoded during this restore.
        pub(crate) records_decoded: u64,
        /// Of those, the ones the durable checkpoint already covers, decoded and then dropped.
        pub(crate) records_behind_checkpoint: u64,
    }

    impl RestoreCost {
        pub(crate) fn allocs(&self) -> u64 {
            self.phases.iter().map(|phase| phase.allocs).sum()
        }

        pub(crate) fn alloc_bytes(&self) -> u64 {
            self.phases.iter().map(|phase| phase.alloc_bytes).sum()
        }

        pub(crate) fn nanos(&self) -> u64 {
            self.phases.iter().map(|phase| phase.nanos).sum()
        }

        pub(crate) fn phase(&self, name: &str) -> PhaseCost {
            self.phases
                .iter()
                .find(|phase| phase.phase == name)
                .cloned()
                .unwrap_or_default()
        }
    }
}

/// Counts of the times a replay had to fall back to the recorded outcome's own element name,
/// because the block could not be asked.
///
/// A DETECTOR ON A FALLBACK, WHICH IS THE ONE SHAPE WORTH COUNTING. The block is meant to be the
/// authority; every one of these is a write whose block cannot name its own element, so the count is
/// the size of the class that still depends on the outcome carrying the name. It is also what says
/// whether a test exercised the fallback at all -- a fallback nothing reaches is a fallback nothing
/// has checked.
static OUTCOME_NAME_FROM_BLOCK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static OUTCOME_NAME_FROM_ELEMENT_NAME: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static OUTCOME_NAME_DISAGREED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// (from the block, from the outcome's own copy, refused for disagreeing).
pub fn outcome_element_name_sources() -> (u64, u64, u64) {
    (
        OUTCOME_NAME_FROM_BLOCK.load(std::sync::atomic::Ordering::Relaxed),
        OUTCOME_NAME_FROM_ELEMENT_NAME.load(std::sync::atomic::Ordering::Relaxed),
        OUTCOME_NAME_DISAGREED.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Reset the three, so a test measures its own replays and not another test's.
pub fn reset_outcome_element_name_sources() {
    OUTCOME_NAME_FROM_BLOCK.store(0, std::sync::atomic::Ordering::Relaxed);
    OUTCOME_NAME_FROM_ELEMENT_NAME.store(0, std::sync::atomic::Ordering::Relaxed);
    OUTCOME_NAME_DISAGREED.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// What the block an outcome names could say about its own elements.
///
/// `Unreadable` carries WHY, because the reason is what the refusal message has to print and what
/// the next reader of a failed load needs. An `Option` here lost it once already.
enum OutcomeBlockElements {
    /// The frame named these elements, with each one's removed flag.
    Named(Vec<(String, bool)>),
    /// The block could not be asked, for this reason.
    Unreadable(&'static str),
}

impl OutcomeBlockElements {
    fn why(&self) -> &'static str {
        match self {
            OutcomeBlockElements::Named(_) => "names its elements",
            OutcomeBlockElements::Unreadable(why) => why,
        }
    }

    /// THE PRECEDENCE, IN ONE PLACE: the block first, the outcome's own copy as the fallback, and a
    /// refusal only when neither can name the element or when both can and they DISAGREE.
    ///
    /// # WHY THE BLOCK WINS WHERE IT CAN ANSWER
    ///
    /// It is the durable statement of what the block holds, and it is the thing a later derivation
    /// will read. Where it answers, nothing else is needed.
    ///
    /// # WHY THE OUTCOME'S COPY IS A FALLBACK AND NOT DEAD
    ///
    /// Because there are reachable writes whose block cannot name its element -- `--bins`'
    /// `matrixark_publish_visibility_can_target_only_written_keys` is one, and the first version of
    /// this code refused its load rather than reading a name that was sitting in the record. A
    /// fallback is not a guess: the outcome's copy is what the write itself recorded about the
    /// element it was about.
    ///
    /// # AND A DISAGREEMENT IS LOUD, WHICH IS THE CLAUSE THAT EARNS ITS KEEP
    ///
    /// If the block names elements and the outcome's element name is not among them, then the block in
    /// hand is not the block this outcome is about -- which is the `object_id` pairing defect
    /// recorded in `the_shared_install_pairs_carried_blocks_by_object_and_element_name`
    /// arriving with evidence. Installing the block's names would file this element's address under
    /// another element's name; installing the element name's would file another block's bytes under
    /// this one. Both are corruption, so neither is chosen and the load is refused.
    ///
    /// `want_removed` selects the half the caller is about: an insert installs the LIVE items, a
    /// removal drops the ones the frame marks gone. The disagreement check looks at ALL of them,
    /// because the element names its element whichever state the block records it in.
    fn element_names(
        &self,
        item: &crate::wal::WalOutcomeItem,
        want_removed: bool,
    ) -> Option<Vec<String>> {
        match self {
            OutcomeBlockElements::Named(named) => {
                if let Some(element_name) = item.element_name.as_deref() {
                    if !named.iter().any(|(name, _)| name == element_name) {
                        OUTCOME_NAME_DISAGREED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return None;
                    }
                }
                let wanted: Vec<String> = named
                    .iter()
                    .filter(|(_, removed)| *removed == want_removed)
                    .map(|(name, _)| name.clone())
                    .collect();
                if wanted.is_empty() {
                    return None;
                }
                OUTCOME_NAME_FROM_BLOCK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Some(wanted)
            }
            OutcomeBlockElements::Unreadable(_) => {
                let element_name = item.element_name.clone()?;
                OUTCOME_NAME_FROM_ELEMENT_NAME.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Some(vec![element_name])
            }
        }
    }
}

impl TemporalEngine {
    pub fn new(cache: MultiLayerCache) -> Self {
        Self::with_cache_and_block_store(cache, BlockStore::default())
    }

    /// Open an isolated engine for state restored by a consensus log or snapshot.
    pub fn with_scratch_replica_storage(
        block_store_options: BlockStoreOptions,
        open_cache: impl FnOnce(&std::path::Path) -> Result<MultiLayerCache, String>,
    ) -> Result<Self, String> {
        let scratch = crate::scratch::owned_scratch_dir("raft-replica");
        let cache = open_cache(&scratch.path().join("cache"))?;
        let mut engine = Self::with_cache_block_store_and_index_dir(
            cache,
            BlockStore::with_index_dir(scratch.path().join("blocks"), block_store_options, &scratch.path().join("indexes")),
            scratch.path().join("indexes"),
        );
        engine.index_scratch = Some(scratch);
        Ok(engine)
    }

    pub fn with_cache_and_block_store(cache: MultiLayerCache, block_store: BlockStore) -> Self {
        let scratch = crate::scratch::owned_scratch_dir("indexes");
        let mut engine =
            Self::with_engine_cache_block_store_and_index_dir(EngineCache::shared(cache), block_store, scratch.path(), true);
        engine.index_scratch = Some(scratch);
        engine
    }

    /// One cache shared by every shard: `cache` itself.
    pub fn with_cache_block_store_and_index_dir(
        cache: MultiLayerCache,
        block_store: BlockStore,
        index_dir: impl Into<PathBuf>,
    ) -> Self {
        Self::with_engine_cache_block_store_and_index_dir(EngineCache::shared(cache), block_store, index_dir, false)
    }

    /// ONE CACHE PER LOADED SHARD, each built by `factory` when its shard loads and dropped when it
    /// closes, so a command locks only its own shard's cache. The budgets `factory` was given are
    /// divided among the loaded shards. See [`EngineCache`].
    pub fn with_cache_factory(
        factory: CacheFactory,
        block_store: BlockStore,
        index_dir: impl Into<PathBuf>,
    ) -> Result<Self, String> {
        Ok(Self::with_engine_cache_block_store_and_index_dir(EngineCache::per_shard(factory)?, block_store, index_dir, false))
    }

    fn with_engine_cache_block_store_and_index_dir(
        cache: EngineCache,
        block_store: BlockStore,
        index_dir: impl Into<PathBuf>,
        scratch_index: bool,
    ) -> Self {
        let index_dir = index_dir.into();
        let wal_store = LocalWriteAheadLogStore::new(index_dir.join("wals"));
        let index_log_store = block_store.index_log_for_engine((!scratch_index).then(|| index_dir.join("indexlogs")));
        {
            let log = index_log_store.clone();
            block_store.set_slab_meta_sink(move |shard_id, slabs| {
                log.set_slabs(shard_id, slabs).map(|_| ()).map_err(|error| format!("{error:?}"))
            });
        }
        let engine = Self {
            maintenance_origins: crate::served_storage::MaintenanceRoots::capture([
                wal_store.maintenance_root(),
                index_log_store.maintenance_root(),
                block_store.maintenance_root(),
            ]).origins(),
            shards: Arc::default(),
            checkpoint_publications: Arc::default(),
            dump_block_sync_in_flight: Arc::default(),
            index_bound_dump_shards: Arc::default(),
            #[cfg(test)]
            force_bound_dump_writes: Arc::default(),
            retention_registry: Arc::default(),
            cache,
            block_store,
            wal_store,
            index_log_store,
            index_dir,
            ingestion_writer: Arc::default(),
            index_scratch: None,
            configs: Arc::default(),
            infos: Arc::default(),
            admissions: Arc::default(),
            context_embedding_indexes: Arc::default(),
            promote_scans: Arc::default(),
            replay_installs: Arc::default(),
            dump_failures: Arc::default(),
            expiry_sweep_failures: Arc::default(),
            maintenance_mirror: Arc::default(),
            quotas: Arc::new(RwLock::new(crate::engine::quota::QuotaTable::default())),
            quota_limited_shards: Arc::default(),
            sync_value_once_at_build: super::sync_value_once_enabled(),
            compaction_rounds: Arc::default(),
            compaction_passes: Arc::default(),
            slab_confirm_passes: Arc::default(),
            scrape_bucket_summaries: Arc::default(),
            unpublished_compaction_slabs: Arc::default(),
            recovery_probe_cursors: Arc::default(),
            concurrent_commit: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            expiry_index_flush_under_lock: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            warm_cache_under_shard_guard: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            expiry_index_flush_whole: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            expiry_index_delta_forced: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            // Sampled by default. The exhaustive alternative calls `bucket_storage_summaries`,
            // which reads EVERY live block in the shard to rank every bucket, and then keeps at
            // most `eviction_batch_limit` of them -- so the cost of choosing grew with the store
            // while the work done stayed fixed. The sampler walks a bounded window from a cursor
            // (`samples * batch_limit * scan_turns`) and resumes where it stopped, so a store
            // twice the size costs the same to choose from.
            //
            // The sampled path was written, tested and measured, and the only thing that ever
            // turned it on was a #[cfg(test)] helper.
            evict_sampled_lru: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            eager_cache_warm: Arc::new(std::sync::atomic::AtomicBool::new(
                crate::engine::eager_cache_warm_on_load(),
            )),
            raft_apply_coalesce: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            logged_deletion_index_flush_interval: Arc::new(std::sync::atomic::AtomicU64::new(
                crate::engine::logged_deletion_index_flush_interval_from_env(),
            )),
            visibility_publish_index_flush_interval: Arc::new(
                std::sync::atomic::AtomicU64::new(
                    crate::engine::visibility_publish_index_flush_interval_from_env(),
                ),
            ),
        };
        // Every shard state this engine installs keeps the store's per-slab live table current
        // from its own mutation path.
        engine.shards.set_slab_live(engine.block_store.slab_live_stats());
        engine
    }

    /// Warm this engine's block cache in the BACKGROUND rather than during `load_shard`, so a
    /// restart publishes serving state before the promotion pass finishes.
    ///
    /// A caller that holds the engine says this to the engine. The proxy used to say it to the
    /// process, by setting `MATRIXARK_EAGER_CACHE_WARM_ON_LOAD` and never putting it back.
    pub fn warm_cache_in_background_on_load(&self) {
        self.eager_cache_warm
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether `load_shard` warms the cache as part of the load.
    pub(crate) fn eager_cache_warm(&self) -> bool {
        self.eager_cache_warm
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Take the durable WAL barrier UNDER the `shards` write lock, for a test measuring what
    /// the other side of the lock costs. Scoped to this engine.
    #[cfg(test)]
    /// Pick eviction victims by a sampled scan. The default, kept so a test can say it means
    /// the sampled path rather than relying on what the default happens to be.
    #[cfg(test)]
    pub(crate) fn use_sampled_eviction_for_test(&self) {
        self.evict_sampled_lru
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Rank every bucket by reading every live block, instead of sampling a window.
    ///
    /// No longer the default. Kept because the measurement that justifies the default needs
    /// something to measure against: a test that cannot produce the exhaustive scan cannot show
    /// that the sampled one is cheaper.
    #[cfg(test)]
    pub(crate) fn use_full_scan_eviction_for_test(&self) {
        self.evict_sampled_lru
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn commit_under_lock_for_test(&self) {
        self.concurrent_commit
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Flush the expiry sweep's served-index checkpoint while the shard-table write guard is
    /// still held, the way it was done before the flush was moved out. Scoped to this engine.
    ///
    /// Kept because the measurement that justifies the shorter hold needs something to measure
    /// against: a test that cannot produce the in-lock flush cannot show that it is gone.
    #[cfg(test)]
    pub(crate) fn flush_expiry_index_under_lock_for_test(&self) {
        self.expiry_index_flush_under_lock
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Read the warm-up's blocks while the shard-table read guard is still held, the way it was
    /// done before the reads were moved out. Scoped to this engine.
    ///
    /// Kept for the same reason: a guard asserting zero reads under the lock is vacuous unless
    /// an arm in the same process, on the same fixture, can still produce a non-zero one.
    #[cfg(test)]
    pub(crate) fn warm_cache_under_shard_guard_for_test(&self) {
        self.warm_cache_under_shard_guard
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many logically deleted keys this engine lets a shard accumulate before its next
    /// served-index checkpoint re-encodes the whole base index.
    ///
    /// THE ONE READER OF THE SETTING. A test that sets the interval reads it back through this
    /// same accessor and asserts what it got, because a knob a round consults by a different name
    /// than the test sets leaves the arm silently not running.
    pub(crate) fn logged_deletion_index_flush_interval(&self) -> u64 {
        self.logged_deletion_index_flush_interval
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Set this engine's logged-deletion checkpoint interval. Scoped to this engine.
    ///
    /// `1` is the per-round flush this interval replaced, kept reachable for the same reason the
    /// whole-index expiry checkpoint below is: a claim that a cost is gone is only falsifiable
    /// against an engine that still pays it, measured in the same process on the same fixture.
    #[cfg(test)]
    pub(crate) fn set_logged_deletion_index_flush_interval_for_test(&self, keys: u64) {
        self.logged_deletion_index_flush_interval
            .store(keys.max(1), std::sync::atomic::Ordering::Relaxed);
    }

    /// How many published keys this engine lets a shard accumulate before its next served-index
    /// checkpoint re-encodes the whole base index.
    ///
    /// THE ONE READER OF THE SETTING. A test that sets the interval reads it back through this
    /// same accessor and asserts what it got, because a knob a publish consults by a different
    /// name than the test sets leaves the arm silently not running.
    pub(crate) fn visibility_publish_index_flush_interval(&self) -> u64 {
        self.visibility_publish_index_flush_interval
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Set this engine's visibility-publish checkpoint interval. Scoped to this engine.
    ///
    /// `1` is the per-publish encode this interval replaced, kept reachable for the same reason
    /// the logged-deletion arm above is: a claim that a cost is gone is only falsifiable against
    /// an engine that still pays it, measured in the same process on the same fixture.
    #[cfg(test)]
    pub(crate) fn set_visibility_publish_index_flush_interval_for_test(&self, keys: u64) {
        self.visibility_publish_index_flush_interval
            .store(keys.max(1), std::sync::atomic::Ordering::Relaxed);
    }

    /// Make the expiry sweep checkpoint the WHOLE served index, the way it did before the
    /// checkpoint became a delta of what the round removed. Scoped to this engine.
    ///
    /// Kept for the same reason the in-lock flush is kept: a claim about a cost that is gone
    /// needs an arm that still pays it. `an_expiry_round_persists_what_changed` runs both in one
    /// process against the same fixture, so the flat bytes it asserts are measured against a
    /// number that still grows with the shard rather than against nothing.
    /// Make this engine's expiry rounds write their index-log delta. See `expiry_index_delta_forced`.
    #[cfg(test)]
    pub(crate) fn write_expiry_index_delta_for_test(&self) {
        self.expiry_index_delta_forced
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn flush_whole_expiry_index_for_test(&self) {
        self.expiry_index_flush_whole
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Apply a committed raft batch one entry at a time, each with its own barrier, for a test
    /// measuring what coalescing saves. Scoped to this engine.
    #[cfg(test)]
    pub(crate) fn apply_raft_batch_per_entry_for_test(&self) {
        self.raft_apply_coalesce
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// The RAW BLOCK an element's index entry names, before any element is selected out of it.
    ///
    /// The one hook a guard needs to assert that a write actually FRAMED its block. Without it the
    /// end-to-end test is vacuous in the one direction that matters: an unframed block reads back
    /// correctly -- that is the whole compatibility design -- so a write path that quietly stopped
    /// framing would pass every value comparison in the suite and be found only by a later stage
    /// that could no longer rebuild an element from its block.
    ///
    /// Goes through `read_block_frame_bytes` and not `read_block_bytes`, deliberately: the latter
    /// is the door that selects, and asking it would hand back the element's value with the frame
    /// already gone.
    #[cfg(test)]
    pub(crate) fn container_block_frame_for_test(
        &self,
        shard_id: ShardId,
        model_id: &str,
        object_key: &str,
        element_name: Option<&str>,
    ) -> Option<Vec<u8>> {
        self.shards.with_state(shard_id, |state| {
            let shard = state?;
            let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
            // A NAMED ELEMENT'S ADDRESS COMES FROM THE RESIDENT MAP.
            //
            // This asked `bucket_index_block_address`, which requires
            // `block.element_name.as_deref() == element_name` on every branch. An entry carries no element
            // name, so for a container element that resolved NOTHING and this door answered `None` for
            // elements that were present and served:
            // `container_block_element_key::every_container_kind_reads_back_the_value_it_wrote_through_a_
            // framed_page` failed at "no stored block for hash hash-key element_name field-0000".
            //
            // The resident map is keyed BY the element and is where the production readers that used to
            // resolve this way now go, so this door follows them rather than keeping a resolution the
            // engine no longer has. The index is still asked as a FALLBACK, because it is the door for
            // a kind that has no resident element map -- and because a caller naming an element name for
            // such a kind should get the same answer it always did.
            let address = match element_name {
                Some(element_name) => {
                    super::state::resident_element_name_address(shard, model_id, object_key, element_name)
                        .cloned()
                        .or_else(|| {
                            super::bucket_store::bucket_index_block_address(
                                shard,
                                model_id,
                                object_key,
                                Some(element_name),
                            )
                        })?
                }
                None => super::bucket_store::bucket_index_block_address(
                    shard, model_id, object_key, None,
                )?,
            };
            let routing_bucket = super::hashing::block_routing_bucket(
                object_key,
                start_routing_bucket,
                end_routing_bucket,
            );
            super::read_block_frame_bytes(
                &self.cache.for_shard(shard_id),
                &self.block_store,
                shard_id,
                &address,
                // The same three terms `bucket_index_block_address` was just asked, above.
                BlockIdentity::of(shard_id, model_id, object_key, element_name),
                Some(routing_bucket),
            )
        })
    }

    /// Install a hash field whose block carries NO element frame, the way every block written before
    /// `container_blocks` existed does.
    ///
    /// The one thing a compatibility test needs and cannot otherwise have: bytes in a slab with no
    /// magic in front of them, named by a block index entry and by the resident map, so the product's
    /// own read path resolves them. Everything here is what `Command::HashSet` does, minus the frame
    /// -- the same object id expression, the same routing bucket, the same two registrations -- so
    /// what it installs is the old shape rather than an approximation of it.
    ///
    /// Returns whether the block was written, so a fixture cannot pass by having installed nothing.
    #[cfg(test)]
    pub(crate) fn install_unframed_hash_block_for_test(
        &self,
        shard_id: ShardId,
        object_key: &str,
        field: &str,
        value: &[u8],
    ) -> bool {
        self.shards.with_state_mut(shard_id, |state| {
            let Some(shard) = state else {
                return false;
            };
            let (start_routing_bucket, end_routing_bucket) = shard.routing_range();
            // The OBJECT's id, not the element's -- #2019 made that the only shape. The element is
            // named by the element name argument below, as it is on the real write path.
            let object_id = super::stable_block_object_id(shard_id, "hash", object_key);
            let routing_bucket = super::hashing::block_routing_bucket(
                object_key,
                start_routing_bucket,
                end_routing_bucket,
            );
            let Ok(address) = super::append_value(
                &self.cache.for_shard(shard_id),
                &self.block_store,
                shard_id,
                value,
                Some(object_id),
                Some(field),
                Some(routing_bucket),
                false,
            ) else {
                return false;
            };
            super::recorded_map::install_element::<super::recorded_map::HashKind>(
                shard,
                shard_id,
                object_key,
                Some(field.to_string()),
                std::sync::Arc::from(&field[..]),
                address.clone(),
                true,
                address,
            );
            true
        })
    }

    /// How many recorded outcomes recovery has installed (see `replay_installs`).
    pub(crate) fn replay_installs_for_test(&self) -> u64 {
        self.replay_installs
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Expiry sweeps that returned an error (see `expiry_sweep_failures`).
    pub fn expiry_sweep_failures(&self) -> u64 {
        self.expiry_sweep_failures
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Dumps that failed and were retried by a later round (see `dump_failures`).
    pub fn storage_dump_failures(&self) -> u64 {
        self.dump_failures
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Total per-execute promote reconcile scans this engine has run (see `promote_scans`).
    pub fn promote_scan_count(&self) -> u64 {
        self.promote_scans.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn cache(&self) -> EngineCache {
        self.cache.clone()
    }

    pub fn block_store(&self) -> BlockStore {
        self.block_store.clone()
    }

    #[deprecated(
        since = "0.1.0",
        note = "use block_store; block naming remains only for legacy compatibility"
    )]
    pub fn page_store(&self) -> BlockStore {
        self.block_store()
    }

    pub fn write_ahead_log_store(&self) -> LocalWriteAheadLogStore {
        self.wal_store.clone()
    }

    #[deprecated(
        since = "0.1.0",
        note = "use write_ahead_log_store; wal naming remains only for legacy compatibility"
    )]
    pub fn wal_store(&self) -> LocalWriteAheadLogStore {
        self.write_ahead_log_store()
    }

    /// Each loaded owner has one clock across all maintenance callers.
    /// Contention skips a duplicate refresh without waiting for Index I/O.
    pub(crate) fn refresh_prepare_meta(
        &self,
        shard_id: ShardId,
    ) -> Result<Option<std::time::Instant>, crate::index_log::IndexLogError> {
        self.refresh_prepare_meta_at(shard_id, std::time::Instant::now())
    }

    pub(crate) fn refresh_prepare_meta_at(
        &self,
        shard_id: ShardId,
        now: std::time::Instant,
    ) -> Result<Option<std::time::Instant>, crate::index_log::IndexLogError> {
        let Some(owner) = self.shards.handle(shard_id) else { return Ok(None) };
        let Some(mut last) = owner.try_prepare_refresh() else { return Ok(None) };
        if last.is_none_or(|at| now.saturating_duration_since(at).as_millis() > 1_000) {
            self.index_log_store.refresh_meta(shard_id)?;
            *last = Some(now);
        }
        Ok(*last)
    }

    #[cfg(test)]
    pub(crate) fn expire_prepare_refresh_for_test(&self, shard_id: ShardId) {
        let owner = self.shards.handle(shard_id).unwrap();
        *owner.try_prepare_refresh().unwrap() = None;
    }

    pub fn index_log_store(&self) -> LocalIndexLogStore {
        self.index_log_store.clone()
    }

    pub(crate) fn ingestion_dir(&self) -> PathBuf {
        crate::ingestion::ingestion_dir(&self.index_dir)
    }

    pub fn with_local_dirs(
        memory_capacity_bytes: usize,
        cache_dir: impl Into<PathBuf>,
        block_store_dir: impl Into<PathBuf>,
        index_dir: impl Into<PathBuf>,
    ) -> Self {
        Self::with_local_dirs_and_block_store_options(
            memory_capacity_bytes,
            cache_dir,
            block_store_dir,
            index_dir,
            BlockStoreOptions::default(),
        )
    }

    pub fn with_local_dirs_and_block_store_options(
        memory_capacity_bytes: usize,
        cache_dir: impl Into<PathBuf>,
        block_store_dir: impl Into<PathBuf>,
        index_dir: impl Into<PathBuf>,
        block_store_options: BlockStoreOptions,
    ) -> Self {
        Self::with_local_dirs_block_store_options_and_disk_cache(
            memory_capacity_bytes,
            cache_dir,
            block_store_dir,
            index_dir,
            block_store_options,
            true,
        )
    }

    /// As above, but `disk_cache_tier == false` builds a MEMORY-ONLY cache.
    ///
    /// The tiering policy's disk capacities default to 512 MB of pmem and 16 GB of SSD, so a
    /// node that never wanted a disk tier still preallocates for one. Zeroing both leaves the
    /// memory tier untouched and stops the disk tier existing at all -- which is what takes the
    /// embedded key-value store out of the process, since it is only there to back that tier.
    pub fn with_local_dirs_block_store_options_and_disk_cache(
        memory_capacity_bytes: usize,
        cache_dir: impl Into<PathBuf>,
        block_store_dir: impl Into<PathBuf>,
        index_dir: impl Into<PathBuf>,
        block_store_options: BlockStoreOptions,
        disk_cache_tier: bool,
    ) -> Self {
        let cache = if disk_cache_tier {
            MultiLayerCache::new(memory_capacity_bytes, cache_dir)
        } else {
            MultiLayerCache::with_tiering_policy(
                cache_dir,
                matrixcache::CacheTieringPolicy {
                    memory_capacity_bytes,
                    pmem_capacity_bytes: 0,
                    ssd_capacity_bytes: 0,
                    ..Default::default()
                },
                matrixcache::CacheBlockOptions::default(),
            )
        };
        let index_dir = index_dir.into();
        Self::with_cache_block_store_and_index_dir(
            cache,
            BlockStore::with_index_dir(block_store_dir, block_store_options, &index_dir),
            index_dir,
        )
    }

    /// Load a shard on the WHOLE KEYSPACE, which is NO LONGER THE PRODUCTION DEFAULT.
    ///
    /// `startup_load_shard_request` -- the one path a deployment loads a shard through -- defaults
    /// `end_routing_bucket` to [`crate::DEFAULT_END_ROUTING_BUCKET`]. This convenience keeps the
    /// whole keyspace, and the divergence is DELIBERATE rather than an oversight:
    ///
    ///   * several hundred tests call this, and the range decides which arm of `BlockIndexMap`
    ///     every one of them exercises. Moving it would change the shape under all of them at once,
    ///     which is a different change from moving the shipped default; and
    ///   * a fixture that wants the production shape should say so, because at the whole keyspace
    ///     EVERY KEY LANDS ALONE IN ITS OWN BUCKET BY CONSTRUCTION -- the modulus is 4.29 billion.
    ///     #1959 measured "almost every bucket holds exactly one block" off a fixture on this
    ///     function and read it as a property of the workload.
    ///
    /// SO IF YOU ARE MEASURING ANYTHING PER BUCKET, DO NOT USE THIS. Call `load_shard_with` and
    /// name the range. `the_convenience_load_is_deliberately_not_the_production_default` holds the
    /// divergence as an assertion so it cannot drift into an accident.
    pub fn load_shard(&self, shard_id: ShardId) {
        let request = LoadShardRequest {
            shard_id,
            load_version: 0,
            local_node_id: None,
            shard_uri: String::new(),
            start_routing_bucket: 0,
            end_routing_bucket: u32::MAX,
            readonly: false,
            table_name: String::new(),
        };
        let _ = self.load_shard_with(request);
    }

    pub fn load_shard_with(&self, request: LoadShardRequest) -> LoadShardResponse {
        self.load_shard_with_shared_tail(request, || Ok(()))
    }

    pub(crate) fn load_shard_with_shared_tail(
        &self,
        request: LoadShardRequest,
        replay_tail: impl FnOnce() -> Result<(), Status>,
    ) -> LoadShardResponse {
        self.load_shard_with_shared_install(request, || Ok(()), |()| replay_tail())
    }

    pub(crate) fn load_shard_with_shared_install<T>(
        &self,
        request: LoadShardRequest,
        install: impl FnOnce() -> Result<T, Status>,
        replay_tail: impl FnOnce(T) -> Result<(), Status>,
    ) -> LoadShardResponse {
        let slot = self.pass_slot(request.shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        // NO TRIM UNTIL THE FLOOR IS COMPUTED. The load re-registers log-resident values as it
        // replays, and until a refresh computes the floor from them a trim would read "no floor"
        // as unconstrained. Every trim path refreshes first, which makes the floor known again.
        self.wal_store.mark_block_retention_floor_unknown(request.shard_id);
        self.load_shard_with_shared_tail_reserved(request, install, replay_tail)
    }

    fn load_shard_with_shared_tail_reserved<T>(
        &self, request: LoadShardRequest,
        install: impl FnOnce() -> Result<T, Status>,
        replay_tail: impl FnOnce(T) -> Result<(), Status>,
    ) -> LoadShardResponse {
        if self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&request.shard_id)
            .map(|info| info.loaded)
            .unwrap_or(false)
        {
            return LoadShardResponse {
                status: Status::error("already_exists", "shard already exists"),
            };
        }

        let cut = match install() {
            Ok(cut) => cut,
            Err(status) => return LoadShardResponse { status },
        };
        // THE ROUTING RANGE IS SETTLED HERE, BEFORE ANY DECODE, and it is the one place it can be.
        //
        // A block's bucket is the key's hash modulo the RANGE WIDTH, so a store written on one range
        // holds its blocks under buckets another range never computes -- and nothing re-files them,
        // because the write path stamps an explicit bucket onto every address. Measured: 2,000 of
        // 2,000 blocks of a store written on the whole keyspace come back filed ABOVE the end of a
        // shard reopened on `0..1023`, every record still readable and every block outside the
        // dump's bucket selection, eviction's victim sampling, the reclaim floor and the release
        // pass. After the decode those blocks are already in the wrong buckets in memory, which is
        // why this runs first and why a mismatch is a REFUSAL rather than a warning.
        //
        // See `engine/routing_range_stamp.rs` for the three cases and why the pre-stamp store is
        // honoured rather than refused.
        let mut request = request;
        match crate::engine::routing_range_stamp::decide_routing_range(
            &self.index_dir,
            request.shard_id,
            request.start_routing_bucket,
            request.end_routing_bucket,
        ) {
            crate::engine::routing_range_stamp::RoutingRangeDecision::Refuse {
                code,
                message,
            } => {
                return LoadShardResponse {
                    status: Status::error(code, message),
                };
            }
            crate::engine::routing_range_stamp::RoutingRangeDecision::Load {
                start_routing_bucket,
                end_routing_bucket,
                write_stamp,
                index_bound,
            } => {
                self.remember_index_bound_dump_stamp(request.shard_id, index_bound);
                // NO OVERRIDE ARM. A load either runs on the range it asked for or was refused
                // above, so there is no range the caller has to be told it did not choose. The
                // warning this replaces said a pre-stamp store "can only have been built on the
                // whole keyspace", which was true of the default and false of the configuration.
                request.start_routing_bucket = start_routing_bucket;
                request.end_routing_bucket = end_routing_bucket;
                if write_stamp {
                    if let Err(error) = crate::engine::routing_range_stamp::write_routing_range_stamp(
                        &self.index_dir,
                        request.shard_id,
                        crate::engine::routing_range_stamp::RoutingRangeStamp {
                            start_routing_bucket,
                            end_routing_bucket,
                        },
                    ) {
                        // A stamp that cannot be written is not fatal to THIS load -- the range in
                        // hand is the right one -- but the NEXT load would read no stamp, see
                        // on-disk state, and honour the whole keyspace instead. Loud, because that
                        // is a silent re-ranging one restart away.
                        tracing::error!(
                            shard_id = request.shard_id,
                            start_routing_bucket,
                            end_routing_bucket,
                            %error,
                            "could not record this shard's routing range; a later load will not \
                             know the range this store was built on"
                        );
                    }
                }
            }
        }
        let request = request;

        #[cfg(test)]
        restore_phase_probe::begin();
        // Payload-backed views can only read their pages after this catalog is adopted.
        // Prepare it from the same validated fold, before reconstructing the detached state.
        let prepare_catalog = |catalog: Option<&crate::index_log::MetaItem>,
                               offsets: &std::collections::BTreeMap<u64, u64>| {
            let slabs = catalog.map(|meta| meta.slabs.as_slice()).unwrap_or(&[]);
            self.block_store.adopt_shard_slabs_with_index_cuts(request.shard_id, slabs, offsets).map(|_| ()).map_err(|error| {
                Status::error("slab_catalog_refused", format!(
                    "shard {} cannot adopt the slabs its meta lists: {error}", request.shard_id,
                ))
            })
        };
        // Only the selected durable image sets the replay frontier. Ordinary unsynced
        // deltas cannot advance it; the same scan recovers relocations and slab metadata.
        let (loaded, replay_watermark, _catalog, _wal_proof) = match self
            .load_durable_index_with_prepared_catalog(
                request.shard_id, self.eager_cache_warm(), prepare_catalog,
            )
        {
            Ok(loaded) => loaded,
            Err(status) => return LoadShardResponse { status },
        };
        // What this load decided to SKIP. A recovery that loses a write loses it by choosing a
        // watermark, and that choice is invisible from outside: the shard loads clean, no error
        // is returned, and the value is simply absent afterwards. Recorded so a failing test can
        // say which watermark it was rather than leaving it to be guessed at.
        #[cfg(test)]
        restore_phase_probe::mark("manifest_and_base_index");
        #[cfg(test)]
        LAST_REPLAY_WATERMARK.store(replay_watermark, std::sync::atomic::Ordering::SeqCst);
        let fresh_source = loaded.is_none()
            && replay_watermark == 0
            && !routing_range_stamp::store_has_on_disk_state(&self.index_dir, request.shard_id)
            && self.wal_store.stats_without_rescan(request.shard_id).last_sequence == 0
            && self.index_log_store.stats(request.shard_id).last_sequence == 0;
        let mut state = loaded.unwrap_or_default();
        if fresh_source {
            state.source_owner_range = Some((request.start_routing_bucket, request.end_routing_bucket));
        }
        if let Err(error) = try_promote_model_maps_to_bucket_index_authority(
            request.shard_id,
            &mut state,
            request.start_routing_bucket,
            request.end_routing_bucket,
        ) {
            return LoadShardResponse { status: error.into_status() };
        }
        // A promote that found the index already in agreement returns without rebuilding, so it
        // is not on its own a seed. This is: every shard entering the engine gets its maintained
        // per-slab live tally derived once, here, before anything can read it.
        crate::engine::storage_bucket_internals::seed_block_slab_live(&mut state);
        // Publish the info row WITH recovering:true BEFORE inserting into `shards`. A
        // concurrent execute() acquires the shard state guard first, so if it observes the shard
        // present it is guaranteed (happens-before via the shards lock) to also observe
        // recovering:true and reject the write. Inserting into `shards` first would open a
        // window where the shard is visible but the info row is absent -> the gate defaults
        // to false -> a concurrent write interleaves with replay (the double-apply this gate
        // exists to prevent).
        let initial_config = crate::control::Config::for_table(&request.table_name);
        self.infos.write().expect("info lock poisoned").insert(
            request.shard_id,
            ShardInfo {
                shard_id: request.shard_id,
                loaded: true,
                table_name: request.table_name,
                shard_uri: request.shard_uri,
                start_routing_bucket: request.start_routing_bucket,
                end_routing_bucket: request.end_routing_bucket,
                readonly: request.readonly,
                load_version: request.load_version,
                local_node_id: request.local_node_id,
                membership_version: 0,
                replica_membership_version: 0,
                membership_valid: true,
                replica_node_ids: Vec::new(),
                leader_node_id: None,
                // Serving is gated off until replay below completes.
                recovering: true,
            },
        );
        self.install_shard_state(request.shard_id, state);
        self.configs.update(|configs| {
            configs.entry(request.shard_id).or_insert_with(|| Arc::new(initial_config));
        });
        // Config is not carried in the served-index checkpoint, so restore the last durably-logged
        // config before replay REGARDLESS of barrier mode. This covers the no-replay path (a clean
        // dump with nothing to tail-replay) and post-restart client writes; the replay loop below
        // overrides it with the WAL-sequence-ordered config while re-driving historical records,
        // then restores the latest again. Without this, a reload defaults `Config` and silently
        // resets feature_max_size + the representation-changing extend gate flags.
        if let Some(entry) = self.config_log_entries(request.shard_id).into_iter().last() {
            self.configs.insert(request.shard_id, Arc::new(entry.config));
        }
        self.admissions
            .write()
            .expect("admission lock poisoned")
            .entry(AdmissionScope::Shard(request.shard_id))
            .or_default();
        // Replay any WAL records not yet reflected in the loaded index, rebuilding
        // in-memory state the way startup load replays the wal. Without
        // this an async_storage write (WAL entry recorded, block/index deferred to the
        // dump) is silently lost on restart if the crash beats the dump.
        // Hand the resolver the log ids the index has been carrying. Without this a block whose
        // only durable copy is a WAL record stays unreadable by address after a reload -- the
        // served index points at a synthetic address and the resolver's table starts empty.
        let rehydrated = self.rehydrate_wal_resident_blocks(request.shard_id);
        #[cfg(test)]
        restore_phase_probe::mark("publish_and_seed");
        let restore_result = rehydrated
            .and_then(|_| self.replay_wal_into_shard(request.shard_id, replay_watermark));
        if restore_result.is_ok() {
            // The log above the replay point is undumped, whatever process wrote it.
            self.wal_store
                .seed_undumped_from_sequence(request.shard_id, replay_watermark);
        }
        let restore_result = restore_result.and_then(|_| replay_tail(cut));
        if let Err(status) = restore_result {
            // ReplayWal returns DataLoss on a WAL hole and aborts Load. Unwind the
            // partially-loaded shard and refuse the load rather than serve truncated
            // state -- a not-loaded shard is recoverable/re-routable; silent truncation
            // is not.
            self.retire_loaded_shard_reserved(request.shard_id, || {});
            return LoadShardResponse { status };
        }
        // Replay succeeded and the shard is consistent: open it for serving. While
        // `recovering` was set, client commands were rejected with a retryable status so no
        // write could interleave with replay and regress the WAL anchor.
        if let Some(info) = self
            .infos
            .write()
            .expect("info lock poisoned")
            .get_mut(&request.shard_id)
        {
            info.recovering = false;
        }
        // Disk->memory promotion on a normal restart is folded directly into
        // load_index()/reconcile above (gated by this engine's `eager_cache_warm`): the blocks
        // reconcile reads to rebuild the secondary views are promoted into the cache
        // tier in the same pass, so we avoid a second warm pass re-reading every block
        // under the mutex-serialized block store. No-op on a fresh/empty shard.
        #[cfg(test)]
        restore_phase_probe::mark("open_for_serving");
        LoadShardResponse {
            status: Status::ok(),
        }
    }

    /// Replay WAL records with sequence greater than `watermark`, re-driving each
    /// through execute (which rebuilds the bucket index + model maps) WITHOUT
    /// re-appending to the WAL or re-persisting the index per record, then anchor and
    /// persist the reconstructed index once. Matches the WAL replay path,
    /// including its strict sequence-continuity check.
    /// A deterministic rendering of the state outcomes are supposed to reproduce.
    ///
    /// Deliberately not the serialized index: that carries bookkeeping -- the applied watermark,
    /// the log-resident block map -- which legitimately differs between a shard that ran the
    /// commands and one that installed their results. Comparing the maps themselves says
    /// whether the DATA matches, and a mismatch prints as a readable diff rather than as two
    /// blobs of unequal bytes.
    /// The live block entries the bucket index holds, rendered deterministically.
    ///
    /// The typed maps are not the whole shard. The bucket index is durable state that the read
    /// path consults, so a rebuild that gets the maps right and this wrong is still wrong -- and
    /// comparing only the maps would never say so.
    ///
    /// Volatile bookkeeping is deliberately left out: dirty flags, dirty generations and dump
    /// sequences describe what still needs writing out, not what the shard holds, and they
    /// legitimately differ between a shard built by commands and one rebuilt from records.
    pub(super) fn bucket_index_shape_for_test(&self, shard_id: ShardId) -> String {
        self.shards.with_state(shard_id, |state| {
            let Some(shard) = state else {
                return String::from("<no shard>");
            };
            let mut out = String::new();
            let identities = shard.bucket_index.block_identities();
            for (routing_bucket, bucket) in &shard.bucket_index.bucket_map {
                for (block_ref_key, block) in &bucket.block_index {
                    // A block whose neighbours do not name an object prints an empty key and a zero
                    // id, which is what this shape has to say about a block nothing names.
                    let beside = identities.identity_of(bucket, *block_ref_key, block);
                    let object_key = beside
                        .as_ref()
                        .map_or("", |beside| beside.object_key.as_ref());
                    let object_id = beside
                        .as_ref()
                        .map_or(0, |beside| block.object_id(shard_id, beside.object_key));
                    out.push_str(&format!(
                        "bucket={routing_bucket} ref={block_ref_key} kind={} key={} object_id={} slab={} off={} len={} deleted={} log_backed={}
",
                        block.model_id(),
                        object_key,
                        object_id,
                        block.address.block_slab_id(),
                        block.address.offset(),
                        block.address.length(),
                        block.deleted(),
                        block.log_backed(),
                    ));
                }
            }
            out
        })
    }

    pub(super) fn index_shape_for_test(&self, shard_id: ShardId) -> String {
        self.shards.with_state(shard_id, |state| {
            let Some(shard) = state else {
                return String::from("<no shard>");
            };
            let mut out = String::new();
            let mut strings: Vec<_> = shard.strings().iter().collect();
            strings.sort_by(|left, right| left.0.cmp(right.0));
            for (key, address) in strings {
                out.push_str(&format!(
                    "string {key} slab={} off={} len={}\n",
                    address.block_slab_id(), address.offset(), address.length()
                ));
            }
            for (key, deadline) in shard.expires_at_ms() {
                out.push_str(&format!("expires {key} at={deadline}\n"));
            }
            let mut seen: Vec<_> = shard.seen.iter().collect();
            seen.sort_by(|left, right| left.0.cmp(right.0));
            for (key, set) in seen {
                let mut members: Vec<_> = set.by_member.iter().collect();
                members.sort();
                for (member, at) in members {
                    out.push_str(&format!("seen {key} member={member:?} at={at}\n"));
                }
            }
            // Every timestamped series renders the same way, so a kind that stops being installed
            // shows up as a missing line rather than as a map nobody compares.
            let mut entities: Vec<_> = shard.context_entities().iter().collect();
            entities.sort_by(|left, right| left.0.cmp(right.0));
            for (key, members) in entities {
                // `points()` on the slot, and the hash by VALUE: this kind's ordered key is an entity
                // hash rather than an instant, which is why the loop variable keeps its name.
                for (entity_hash, address) in members.points() {
                    out.push_str(&format!(
                        "context_entity {key} id={entity_hash} slab={} off={} len={}
",
                        address.block_slab_id(), address.offset(), address.length()
                    ));
                }
            }
            let mut counter_blocks: Vec<_> = shard.control_state_blocks().iter().collect();
            counter_blocks.sort_by(|left, right| left.0.cmp(right.0));
            for (key, record) in counter_blocks {
                let address = record.address();
                out.push_str(&format!(
                    "control_state_page {key} slab={} off={} len={}
",
                    address.block_slab_id(), address.offset(), address.length()
                ));
            }
            let mut counters: Vec<_> = shard.control_state().iter().collect();
            counters.sort_by(|left, right| left.0.cmp(right.0));
            for (key, series) in counters {
                for (bucket_key, total) in series {
                    // The START this bucket names, not its packed key.
                    let bucket_ms = super::product_model::control_state_bucket_start_ms(*bucket_key);
                    out.push_str(&format!("control_counter {key} at={bucket_ms} total={total}
"));
                }
            }
            let mut selections: Vec<_> = shard.control_state_selection.iter().collect();
            selections.sort_by(|left, right| left.0.cmp(right.0));
            for (key, selected) in selections {
                out.push_str(&format!(
                    "control_selection {key} at={} value={:?}
",
                    selected.occur_time_ms, selected.value
                ));
            }
            let mut changes: Vec<_> = shard.control_state_changes.iter().collect();
            changes.sort_by(|left, right| left.0.cmp(right.0));
            for (key, buckets) in changes {
                for (bucket_key, bucket) in buckets {
                    let bucket_ms = super::product_model::control_state_bucket_start_ms(*bucket_key);
                    // THE REPRESENTATION IS NAMED, because `members=` on a sketched bucket would read
                    // as an exact count and it is an estimate. A dump that silently rounds is worse
                    // than one that says which kind of number it is holding.
                    let kind = match bucket {
                        crate::engine::hll::DistinctBucket::Exact(_) => "members",
                        crate::engine::hll::DistinctBucket::Sketch(_) => "sketched",
                    };
                    out.push_str(&format!(
                        "control_change {key} at={bucket_ms} {kind}={}
",
                        bucket.distinct_hint()
                    ));
                }
            }
            let mut event_keys: Vec<_> = shard.context_events().iter().collect();
            event_keys.sort_by(|left, right| left.0.cmp(right.0));
            for (key, entries) in event_keys {
                for (event_id_hash, address) in entries.points() {
                    out.push_str(&format!(
                        "context_event {key} id={event_id_hash} slab={} off={} len={}
",
                        address.block_slab_id(), address.offset(), address.length()
                    ));
                }
            }
            // The time index is what every windowed read goes through, so a primary map that is
            // right and a timeline that is empty must not compare equal.
            let mut timeline_keys: Vec<_> = shard.context_event_timeline.iter().collect();
            timeline_keys.sort_by(|left, right| left.0.cmp(right.0));
            for (key, entries) in timeline_keys {
                for (timeline_key, event_id_hash) in entries {
                    out.push_str(&format!(
                        "context_timeline {key} at={timeline_key} id={event_id_hash}
"
                    ));
                }
            }
            // CALLED PER MAP RATHER THAN ITERATED OVER AN ARRAY, because the maps no longer agree on
            // one key type: the context kinds are keyed by `ModelKey` so they can share one allocation
            // with the block index, while `features` keeps its `String` key -- that map holds 40 keys at
            // a 40,040-key corpus, so converting it would buy nothing and touch 87 call sites. An array
            // literal forces one type on every element; a generic call does not.
            append_series_shape(&mut out, "feature", shard.features());
            append_series_shape(&mut out, "context_index", shard.context_indexes());
            append_series_shape(&mut out, "context_audit", shard.context_audits());
            append_series_shape(&mut out, "context_child", shard.context_children());
            append_series_shape(&mut out, "context_summary", shard.context_summaries());
            append_series_shape(&mut out, "context_compression", shard.context_compressions());
            let mut hashes: Vec<_> = shard.bucket_index.hashes.iter().collect();
            hashes.sort_by(|left, right| left.0.cmp(right.0));
            for (key, fields) in hashes {
                // NO SORT, and no `Vec` to sort. The field map keeps its entries in field order, so
                // this is already the order the sort produced: the output is byte-identical.
                //
                // The sort was here because the container was a hashed TABLE whose iteration order was
                // arbitrary, so a deterministic shape had to impose one. The `sets` loop immediately
                // below has never needed a sort for the same reason in reverse -- its inner container is
                // ordered -- and this walk now matches it.
                //
                // WHAT THIS IS NOT: a production saving. `index_shape_for_test` is a test-only shape
                // helper, and it is the ONLY reader of `shard.bucket_index.hashes` that sorted the fields on every
                // call. So "an ordered container removes a per-call sort" is true here and nowhere on a
                // serving path, which is worth writing down rather than leaving to be inferred from the
                // fact that a sort was removed.
                for (field, address) in fields.iter() {
                    out.push_str(&format!(
                        "hash {key}.{field} slab={} off={}\n",
                        address.block_slab_id(), address.offset()
                    ));
                }
            }
            let mut sets: Vec<_> = shard.bucket_index.sets.iter().collect();
            sets.sort_by(|left, right| left.0.cmp(right.0));
            for (key, members) in sets {
                for (member, address) in members {
                    out.push_str(&format!(
                        "set {key} member={member:?} slab={} off={}\n",
                        address.block_slab_id(), address.offset()
                    ));
                }
            }
            let mut lists: Vec<_> = shard.bucket_index.lists.iter().collect();
            lists.sort_by(|left, right| left.0.cmp(right.0));
            for (key, elements) in lists {
                for (sequence, address) in elements {
                    out.push_str(&format!(
                        "list {key}[{sequence}] slab={} off={}\n",
                        address.block_slab_id(), address.offset()
                    ));
                }
            }
            let mut zsets: Vec<_> = shard.bucket_index.zsets.iter().collect();
            zsets.sort_by(|left, right| left.0.cmp(right.0));
            for (key, members) in zsets {
                for (member, (score, address)) in members {
                    out.push_str(&format!(
                        "zset {key} member={member:?} score={score} slab={} off={}\n",
                        address.block_slab_id(), address.offset()
                    ));
                }
            }
            let mut buckets: Vec<_> = shard.buckets.iter().collect();
            buckets.sort_by(|left, right| left.0.cmp(right.0));
            for (key, (tokens, refilled)) in buckets {
                out.push_str(&format!("bucket {key} tokens={tokens} at={refilled}\n"));
            }
            out
        })
    }

    /// Install one recorded outcome, without running the command that produced it.
    ///
    /// Returns false when the outcome names something this does not know how to install yet, so
    /// a caller can fall back rather than silently skipping state. Kinds are being brought over
    /// one at a time, each gated on an equivalence test, because an apply that quietly drops a
    /// kind rebuilds a shard that is subtly wrong -- which is worse than one that refuses.
    /// Install everything a shared-log entry recorded, or refuse the lot.
    ///
    /// Partial application is the failure this exists to prevent: a successor that installs four
    /// of five items serves a shard that looks whole and is not. Refusing sends the caller back to
    /// re-executing, which is worse but honest.
    pub(crate) fn local_file_restore_frontier(
        &self,
        shard_id: ShardId,
        source: &str,
    ) -> Result<Option<u64>, Status> {
        let Some(snapshot) = self.load_index_base_only(shard_id, false) else { return Ok(None) };
        match snapshot.file_restore_frontier {
            Some((stored, index)) if stored == source => Ok(Some(index)),
            Some(_) => Err(Status::error(
                "shared_wal_source_mismatch", "local restored image belongs to another shared WAL source",
            )),
            None => Ok(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn before_checked_replay_rebuild_for_test(
        hook: impl FnOnce(&TemporalEngine, ShardId) + 'static,
    ) {
        BEFORE_CHECKED_REPLAY_REBUILD.with(|slot| {
            assert!(slot.borrow_mut().replace(Box::new(hook)).is_none());
        });
    }

    #[cfg(test)]
    pub(crate) fn before_checked_file_restore_for_test(
        hook: impl FnOnce(&TemporalEngine, ShardId) + 'static,
    ) {
        BEFORE_CHECKED_FILE_RESTORE.with(|slot| {
            assert!(slot.borrow_mut().replace(Box::new(hook)).is_none());
        });
    }

    pub(crate) fn commit_file_restore_image(
        &self,
        shard_id: ShardId,
        source: &str,
        remote_index: u64,
    ) -> Result<(), Status> {
        #[cfg(test)]
        if let Some(hook) = BEFORE_CHECKED_FILE_RESTORE.with(|slot| slot.borrow_mut().take()) {
            hook(self, shard_id);
        }
        let (start, end) = self.shard_routing_range(shard_id);
        self.shards.with_state_mut(shard_id, |state| {
            let shard = state.ok_or_else(|| {
                Status::error("shared_wal_commit_failed", "shared restore shard is absent")
            })?;
            if try_promote_model_maps_to_bucket_index_authority(shard_id, shard, start, end)
                .map_err(|error| error.into_status())? {
                reconcile_secondary_views_from_bucket_index(&self.block_store, shard);
            }
            try_rebuild_bucket_first_index(shard_id, shard, start, end)
                .map_err(|error| error.into_status())?;
            // The block barrier and the captured publication below make this
            // complete restored generation local. No client can add a dirty
            // prefix while this shard is recovering.
            if shard.applied_wal_sequence.unwrap_or(0) == 0
                && shard.captured_relocation_sequence == 0
            {
                let buckets = shard.bucket_index.bucket_map.iter()
                    .map(|(&bucket, _)| bucket).collect::<Vec<_>>();
                let generations = super::storage_reporting::dirty_generations_of(
                    shard, &buckets, start, end,
                );
                for &id in &buckets {
                    if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&id) {
                        if let Some(&generation) = generations.get(&id) {
                            bucket.dirty_generation = bucket.dirty_generation.max(generation);
                        }
                        bucket.set_dirty(false);
                        bucket.first_dirty_wal_sequence = 0;
                        bucket.first_dirty_index_log_sequence = 0;
                        for block in bucket.block_index.blocks_mut_unaccounted() {
                            block.set_dirty(false);
                        }
                    }
                }
                super::storage_bucket_internals::clear_retained_inline_page_dirty_state(shard, &buckets);
                shard.dirty_objects.drain_buckets(&buckets);
                shard.mark_items_dumped();
            }
            refresh_bucket_runtime_flags(shard);
            Ok::<(), Status>(())
        })?;
        let (mut snapshot, publication) = self.capture_shard_checkpoint(shard_id).ok_or_else(|| {
            Status::error("shared_wal_commit_failed", "shared restore has no complete local image")
        })?;
        let has_synthetic = std::cell::Cell::new(false);
        visit_live_block_entries(&snapshot, |entry| {
            if crate::wal_record::is_wal_resident(entry.address.block_slab_id()) {
                has_synthetic.set(true);
            }
        });
        if has_synthetic.get() {
            return Err(Status::error(
                "shared_wal_commit_failed", "shared restore image depends on unavailable local WAL",
            ));
        }
        self.block_store.sync_durable()
            .map_err(|err| Status::error("shared_wal_commit_failed", err.to_string()))?;
        snapshot.file_restore_frontier = Some((source.to_owned(), remote_index));
        let bytes = serialize_index(&snapshot);
        let superseded = || Status::error(
            "shared_wal_commit_superseded", "shared restore checkpoint was superseded",
        );
        let published = self.checkpoint_publications.publish(&publication, || {
            fs::create_dir_all(&self.index_dir)?;
            atomic_write_bytes(&self.index_path(shard_id), &bytes)
        }).map_err(|err| Status::error("shared_wal_commit_failed", err.to_string()))?;
        if published.is_none() {
            return Err(superseded());
        }
        self.shards.with_state_mut(shard_id, |state| {
            if !self.checkpoint_publications.is_current_after_publish(&publication) {
                return Err(superseded());
            }
            let shard = state.ok_or_else(superseded)?;
            shard.file_restore_frontier = snapshot.file_restore_frontier;
            Ok(())
        })
    }

    pub fn install_shared_outcomes(
        &self,
        shard_id: ShardId,
        outcomes: &[crate::wal::WalOutcomeItem],
    ) -> bool {
        self.install_shared_outcomes_with_blocks(shard_id, outcomes, &[])
    }

    /// Install results, materialising any blocks the entry carried.
    ///
    /// A result names an address in the ORIGIN's block store. On a successor that address means
    /// nothing unless the block store is shared, so an entry that carries its blocks has them
    /// written here and the LOCAL address installed instead. Without this a successor installs a
    /// perfect index over bytes it does not have: every read of the tail returns nothing, and no
    /// error is raised anywhere.
    pub fn install_shared_outcomes_with_blocks(
        &self,
        shard_id: ShardId,
        outcomes: &[crate::wal::WalOutcomeItem],
        carried: &[crate::wal::StagedBlock],
    ) -> bool {
        self.install_shared_outcomes_with_carriers(shard_id, outcomes, carried, None)
    }

    pub(crate) fn install_shared_outcomes_with_carriers(
        &self,
        shard_id: ShardId,
        outcomes: &[crate::wal::WalOutcomeItem],
        carried: &[crate::wal::StagedBlock],
        carriers: Option<&[Option<usize>]>,
    ) -> bool {
        if !outcomes.is_empty() && outcomes.iter().all(|item| {
            item.kind == "record" && item.deleted && item.meta && item.address.is_none()
                && item.element_name.is_none() && item.value.is_none() && item.ttl.is_none()
        }) {
            return self.shards.with_state_mut(shard_id, |state| {
                let Some(shard) = state else {
                    return false;
                };
                let keys: Vec<_> = outcomes.iter().map(|item| item.object_key.as_str()).collect();
                for key in keys {
                    super::delete_record_exact(shard, key);
                }
                self.replay_installs.fetch_add(outcomes.len() as u64, std::sync::atomic::Ordering::Relaxed);
                true
            });
        }
        let mut localised = Vec::with_capacity(outcomes.len());
        let mut packed_addresses = BTreeMap::<(u64, u64, usize), ElementEntry>::new();
        for (position, item) in outcomes.iter().enumerate() {
            let mut item = item.clone();
            let carrier = carriers.and_then(|carriers| carriers[position]);
            let block = match carriers {
                Some(_) => carrier.and_then(|index| carried.get(index)),
                None => carried.iter().find(|block| {
                    block.object_id == item.object_id
                        && block.element_name.as_deref() == item.element_name.as_deref()
                }),
            };
            if let (Some(address), Some(block)) = (
                item.resolved_address(),
                block,
            ) {
                let packed_key = carrier
                    .filter(|_| item.element_name.is_some() && block.element_name.is_none())
                    .map(|index| (address.address_word(), address.length(), index));
                if let Some(local) = packed_key.and_then(|key| packed_addresses.get(&key)) {
                    item.address = Some(local.clone());
                    localised.push(item);
                    continue;
                }
                if !matches!(self.block_store.read(&address), Ok(bytes) if bytes == block.bytes) {
                    // A foreign address can resolve to unrelated local bytes. The carried
                    // block is authoritative, even when that address is readable here.
                    if let Ok(local) = super::append_value(
                        &self.cache.for_shard(shard_id),
                        &self.block_store,
                        shard_id,
                        &block.bytes,
                        Some(item.object_id),
                        // Taken off the carried block rather than re-derived: this arm is
                        // installing the block the record carried, so the element it is
                        // installing is the one the record says it is.
                        block.element_name.as_deref(),
                        Some(item.routing_bucket),
                        false,
                    ) {
                        if let Some(key) = packed_key {
                            packed_addresses.insert(key, local.clone());
                        }
                        item.address = Some(local);
                    } else {
                        return false;
                    }
                }
            }
            localised.push(item);
        }
        if localised.iter().enumerate().any(|(position, item)| {
            let item_blocks = carriers.and_then(|indices| indices[position])
                .and_then(|index| carried.get(index))
                .map(std::slice::from_ref)
                .unwrap_or(carried);
            !self.apply_outcome_item(shard_id, item, item_blocks)
        }) {
            return false;
        }
        let outcomes = &localised[..];
        self.replay_installs.fetch_add(
            outcomes.len() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        true
    }

    /// Which elements the block an outcome names actually holds, read from the BLOCK -- or WHY it
    /// could not be asked.
    ///
    /// # THE BLOCK IS THE AUTHORITY FOR WHAT ELEMENT IT HOLDS, AND IT IS NOT ALWAYS AVAILABLE
    ///
    /// A container block states its own elements -- `container_blocks` is the module that made it do
    /// so, and its own doc says why: "the element name now exists in a second place, which is the
    /// precondition for it leaving the first." Replay used to ask the RECORDED OUTCOME which
    /// element its block was about; it asks the block.
    ///
    /// AND THE FIRST VERSION OF THIS RETURNED AN `Option`, WHICH LOST THE ONE THING THE CALLER
    /// NEEDED. A `None` meant "no element name from here" and the arms turned it straight into a
    /// refused LOAD -- so a reachable path where the block cannot answer and the OUTCOME CAN became
    /// a store that would not open. `--bins`' `matrixark_publish_visibility_can_target_only_written_keys`
    /// found exactly that, and the message it printed is the shape of the defect: "address
    /// resolved, block UNREADABLE or names nothing, element name present, 27 chars". The information
    /// was sitting right there and the refusal threw it away. So this answers with a REASON, and
    /// the arms fall back to the outcome's own copy rather than refusing.
    ///
    /// # WHAT THAT FAILURE ACTUALLY WAS, MEASURED, AND IT IS NOT WHAT IT LOOKED LIKE
    ///
    /// "The block names nothing" reads as a missing frame, and the first reading of it here was that
    /// some write path stores an unframed block -- `container_blocks::UNFRAMED_CONTAINER_WRITES`
    /// exists for exactly that class, so it was a plausible cause. IT WAS WRONG. The blocks are
    /// framed. Driven from the proxy binary's own suite with a temporary print on this arm, 24 of
    /// 24 fallbacks reported:
    ///
    /// ```text
    ///     kind=hash  element name=Some(27)
    ///     why=the record carries several blocks of this object, so the carried block cannot be
    ///         told apart, and the address is not in the block store
    /// ```
    ///
    /// So BOTH ways of reaching the block failed at once, and neither is about the frame:
    ///
    ///   * the record is a `HashMultiSet` of several fields of ONE key, so it carries several blocks
    ///     under one `object_id` and the carried block cannot be matched to this outcome -- the
    ///     pairing defect `the_shared_install_pairs_carried_blocks_by_object_and_element_name`
    ///     records, arriving in the wild rather than in a fixture;
    ///   * and that test runs with ASYNC STORAGE on, so the block the address names was still
    ///     buffered and the store did not have it.
    ///
    /// THE ELEMENT NAME WAS IN THE BLOCK THE WHOLE TIME. What replay could not do is lay hands on
    /// the block. That changes what this fallback is for: it does not cover blocks that cannot name
    /// their element, it covers blocks this replay cannot reach -- and the durable fix is to make a
    /// carried block identifiable, not to add frames to anything.
    ///
    /// IT ALSO CORRECTS A FIGURE THIS CAMPAIGN PUBLISHED. "0 block reads, structurally zero,
    /// because `stage` is unconditional" was measured on single-block records and is true of them.
    /// `stage` being unconditional says a block is CARRIED; it says nothing about whether the
    /// carried block can be told apart from its siblings, and nothing about whether the address is
    /// readable yet. A targeted fixture could not see either, and the proxy suite did -- which is
    /// the recorded lesson that a targeted run is not a suite.
    ///
    /// NOT A SUBSTRING, A DECODE. The bytes were already known to CONTAIN the name -- a probe found
    /// it in 3 of 3 payloads by searching for it -- and that is a weaker claim than it looks:
    /// present is not the same as recoverable. What makes this sound is that the block carries a
    /// one-byte KEY SPELLING and `element_name_from_element_key` is a defined inverse of the rendering
    /// the write path used, driven both ways by `container_block_element_key`.
    ///
    /// # WHERE THE BYTES COME FROM, AND WHY THE ORDER IS THIS ONE
    ///
    /// THE CARRIED BLOCK FIRST, AND ONLY WHEN IT IS UNAMBIGUOUS. `stage` is unconditional -- its own
    /// doc says the flag that gated it is gone -- so every block a write produces travels inside its
    /// record, and replay has already deserialized them. Taking the name from there costs NO BLOCK
    /// READ AT ALL, and the baseline it has to beat is zero: measured, a cold replay of 64 records
    /// performs 0 block reads.
    ///
    /// But a `StagedBlock` is keyed by `object_id`, and an object id is per (kind, key) and NOT per
    /// element -- its own doc records what that costs ("two blocks of one key sharing an id serve 1
    /// of 2 correctly"). So a record carrying SEVERAL blocks of one key cannot say which of them an
    /// outcome is about, and guessing is how a replay installs a field name against another field's
    /// address. The carried block is therefore used only when exactly ONE of the record's blocks
    /// belongs to this outcome's object.
    ///
    /// THE ADDRESS SECOND, WHICH IS EXACT AND COSTS A READ. `item.address` names one block and no
    /// other, so reading it can never pick the wrong one. It is the fallback rather than the rule
    /// because a read per replayed record is recovery time, and recovery time is a product
    /// property: `durable_outranks_derived::what_resolving_the_element_from_the_block_costs_a_replay`
    /// prices both arms. AND IT CAN FAIL: an asynchronous write leaves its block buffered, so the
    /// address can name bytes the block store does not have yet, which is one of the ways this
    /// answers `Unreadable` rather than naming anything.
    fn elements_the_outcome_block_holds(
        &self,
        item: &crate::wal::WalOutcomeItem,
        carried: &[crate::wal::StagedBlock],
    ) -> OutcomeBlockElements {
        let Some(spelling) = super::container_blocks::ElementKeySpelling::for_kind(&item.kind) else {
            return OutcomeBlockElements::Unreadable("this kind has no element-key block");
        };
        let Some(address) = item.resolved_address() else {
            return OutcomeBlockElements::Unreadable("the outcome names no address");
        };
        let mut of_this_object = carried
            .iter()
            .filter(|block| block.object_id == item.object_id);
        let bytes = match (of_this_object.next(), of_this_object.next()) {
            (Some(only), None) => only.bytes.clone(),
            // READ THROUGH THE STORE AND NOT THE READ FUNNEL, deliberately. The funnel resolves a
            // log-resident block through `wal_resident_blocks`, which is keyed by (object id,
            // ELEMENT NAME) -- so asking it would need the very name this is recovering. The store
            // is keyed by the address, which the outcome has.
            (Some(_), Some(_)) => match self.block_store.read(&address) {
                Ok(bytes) => bytes,
                Err(_) => {
                    return OutcomeBlockElements::Unreadable(
                        "the record carries several blocks of this object, so the carried block \
                         cannot be told apart, and the address is not in the block store",
                    )
                }
            },
            (None, _) => match self.block_store.read(&address) {
                Ok(bytes) => bytes,
                Err(_) => {
                    return OutcomeBlockElements::Unreadable(
                        "the record carries no block for this object and the address is not in the \
                         block store",
                    )
                }
            },
        };
        match super::container_blocks::decode_container_block(&bytes) {
            super::container_blocks::ContainerBlockDecode::Framed {
                spelling: written, items, ..
            } if written == spelling => {
                let mut named = Vec::with_capacity(items.len());
                for element in &items {
                    match super::container_blocks::element_name_from_element_key(written, &element.key) {
                        Some(element_name) => named.push((element_name, element.deleted)),
                        None => {
                            return OutcomeBlockElements::Unreadable(
                                "a block key does not render back as an element name",
                            )
                        }
                    }
                }
                if named.is_empty() {
                    // A FRAME NAMING NOTHING IS NOT AN EMPTY ANSWER. A block exists because a write
                    // put an element on it, so a frame with no items is as unusable as no frame.
                    return OutcomeBlockElements::Unreadable("the frame names no element");
                }
                OutcomeBlockElements::Named(named)
            }
            super::container_blocks::ContainerBlockDecode::Framed { .. } => {
                OutcomeBlockElements::Unreadable("the frame's key spelling is not this kind's")
            }
            super::container_blocks::ContainerBlockDecode::NotFramed => {
                OutcomeBlockElements::Unreadable("the block carries no frame")
            }
            super::container_blocks::ContainerBlockDecode::Corrupt(_) => {
                OutcomeBlockElements::Unreadable("the frame could not be walked")
            }
        }
    }

    /// Apply one replayed outcome, and then put its key allocations back together.
    ///
    /// WRAPPED RATHER THAN EDITED PER ARM, for the reason `decode_index_bytes` gives for the same
    /// shape: the match below returns from a dozen arms, so an adoption written into each would be
    /// a thing to remember. Written here it is a thing nobody can forget.
    ///
    /// WHY A REPLAY NEEDS THIS AT ALL. A `WalOutcomeItem` carries its `object_key` as a `String`,
    /// so unlike the two rebuild paths there is no handle to pass through -- the record genuinely
    /// carries characters, and every map the replay touches minted its own copy from them. Nothing
    /// adopted afterwards: `adopt_object_key_allocations` had exactly ONE call site, on the write
    /// path. Measured, a reopen recovering purely from the log came back with each key held in
    /// FIVE allocations where a fresh write holds one.
    ///
    /// AFTER, NOT DURING, and that is the whole of the placement. The arms below file into the
    /// bucket index -- `upsert_bucket_index_block`, `sync_bucket_index_object_blocks` -- and the
    /// handle to borrow does not exist until they have. The write path's own adoption carries the
    /// same note from the same mistake: an attempt at the end of the write arm found no handle on
    /// 400 of 400 writes.
    ///
    /// The cost is one more uncontended lock acquisition per replayed item, on a load-time path
    /// rather than a serving one. Stated rather than hidden: the alternative was adopting inside
    /// each arm while the guard is still held, which trades that for a line every future arm has
    /// to remember.
    pub(super) fn apply_outcome_item(
        &self,
        shard_id: ShardId,
        item: &crate::wal::WalOutcomeItem,
        carried: &[crate::wal::StagedBlock],
    ) -> bool {
        let applied = self.apply_outcome_item_inner(shard_id, item, carried);
        if applied {
            self.shards.with_state_mut(shard_id, |state| {
                if let Some(shard) = state {
                    shard.adopt_object_key_allocations(&item.object_key);
                }
            });
        }
        applied
    }

    fn apply_outcome_item_inner(
        &self,
        shard_id: ShardId,
        item: &crate::wal::WalOutcomeItem,
        carried: &[crate::wal::StagedBlock],
    ) -> bool {
        // RESOLVED BEFORE THE SHARD LOCK IS TAKEN, because it can read the block store and holding
        // the shard write guard across an I/O would serialise every reader of the shard behind a
        // replay. The arms below need no lock to decide they do not want it.
        let block = self.elements_the_outcome_block_holds(item, carried);
        let live = block.element_names(item, false);
        let removed = block.element_names(item, true);
        // THE BOUND IN FORCE AT THIS RECORD, for a counter point. The replay loop installs the
        // config entry in force at each record's frontier before it installs the record, so this
        // is the bound the write that produced the point trimmed to. A bound of 0 is unbounded.
        let counter_bound = if item.kind == "control_counter" {
            self.configs.with(shard_id, |config| {
                config
                    .map(|config| config.control_state_max_size())
                    .unwrap_or_else(|| crate::control::Config::default().control_state_max_size())
            })
        } else {
            0
        };
        self.shards.with_state_mut(shard_id, |state| {
            let Some(shard) = state else {
                return false;
            };
            match item.kind.as_str() {
                // A TYPED REMOVAL. `mark_bucket_index_block_deleted` records one with no address --
                // nothing was written, so there is none to name -- and `stage_meta_outcome` does the
                // same for a string delete. Every arm below opens by demanding an address, so before
                // this branch existed a removal could not be installed, `apply_outcome_item` answered
                // false, and the caller refused the whole shard load over a member that is meant to be
                // gone. `list_recovery` and `zset_recovery` fail on main for exactly that, and the
                // string, hash and set equivalents were untested.
                //
                // `meta` is what says this is not a block upsert. It is written on every such outcome
                // and it round-trips as `meta_log`; nothing read it until now.
                //
                // Each removal mirrors the write path it undoes: the same element name decoding as the
                // insert arm below, and the bucket index cleared through the same helper, asked not
                // to stage -- replay installs a removal that was already recorded, and staging another
                // would record the recovery as a write of its own.
                "string" | "hash" | "set" | "list" | "zset" if item.deleted => {
                    // THE TOMBSTONE BLOCK NAMES WHAT WAS REMOVED, so a removal reads its element the
                    // same way an insert does.
                    //
                    // `remove_container_element` appends `container_blocks::tombstone_block(kind,
                    // element name)` before it records anything, and the outcome carries THAT block's
                    // address -- the comment on the re-filing below already says the address travels
                    // for the entry's sake. The block it names is a frame whose item for the removed
                    // element has `deleted` set, which is the whole reason the v2 block shape exists.
                    // So the element the removal is about is readable from the block, and the recorded
                    // outcome does not have to spell it.
                    //
                    // A REMOVAL WITH NO TOMBSTONE BLOCK IS REFUSED, and that is a deliberate narrowing
                    // rather than a gap left open. `tombstone_block` answers `None` for a kind with no
                    // element-key spelling and counts it, and the append can fail and is counted by
                    // `TOMBSTONE_APPEND_FAILURES`. In either case the removal was never recorded IN THE
                    // BLOCKS -- so a derivation after the replay would resurrect the element whatever
                    // this arm did with it. Refusing the load says so; installing from a name the
                    // outcome happened to carry would hide it. `"string"` is untouched: its block is its
                    // whole object, it has no element, and it never had an element name.
                    // ONE REMOVAL AT A TIME, by taking the SINGLE removed element and refusing a
                    // block that names several. A tombstone block is written per removal and holds
                    // exactly one removed item; a frame naming two would mean one outcome stood for two
                    // removals, and dropping both from a record that recorded one is a guess.
                    let element_name = match removed.as_deref() {
                        Some([only]) => Some(only.clone()),
                        _ => None,
                    };
                    let vacated = match (item.kind.as_str(), element_name.as_deref()) {
                        ("string", _) => {
                            super::mark_bucket_index_object_deleted(shard, &item.object_key);
                            shard.remove_string_row(item.object_key.as_str());
                            None
                        }
                        ("hash", Some(field)) => {
                            // `&field.to_string()` because this kind's element IS a `String` and the replayed item
                            // carries a `&str`. One allocation on a replay removal, which is the honest
                            // cost of the element type being the key rather than a borrow of it.
                            super::recorded_map::remove_replayed_element::<super::recorded_map::HashKind>(
                                    shard,
                                    &item.object_key,
                                    &std::sync::Arc::from(&field[..]),
                                )
                        }
                        ("set", Some(encoded)) => {
                            let Some(member) =
                                super::container_blocks::member_from_element_name(encoded)
                            else {
                                return false;
                            };
                            super::recorded_map::remove_replayed_element::<super::recorded_map::SetKind>(shard, &item.object_key, &member)
                        }
                        ("list", Some(encoded)) => {
                            let Ok(biased) = u64::from_str_radix(encoded, 16) else {
                                return false;
                            };
                            let sequence = biased.wrapping_add(i64::MIN as u64) as i64;
                            super::recorded_map::remove_replayed_element::<super::recorded_map::ListKind>(shard, &item.object_key, &sequence)
                        }
                        // THE SCORE HALF IS GONE FROM THIS STRING -- a removal never needed it for
                        // anything beyond finding the member to drop, which is still all this arm
                        // does.
                        ("zset", Some(encoded)) => {
                            let Some(member) =
                                super::container_blocks::member_from_element_name(encoded)
                            else {
                                return false;
                            };
                            super::recorded_map::remove_replayed_element::<super::recorded_map::ZSetKind>(shard, &item.object_key, &member)
                        }
                        // An element-name-keyed kind with no element names nothing to remove.
                        _ => return false,
                    };
                    if item.kind != "string" {
                        // THE OUTCOME'S ADDRESS IS THE TOMBSTONE BLOCK, AND REPLAY HAS TO RE-FILE IT.
                        //
                        // A container removal appends a block stating the removal and keeps an entry
                        // pointing at it, so a membership derived from the blocks does not resurrect the
                        // element. The block survives a crash like any other block. The ENTRY does not: it
                        // lives in the index, and a replay is what runs when the index was not usable.
                        //
                        // So the address travels in the outcome -- `mark_bucket_index_block_deleted_recording`
                        // puts it there at the original removal -- and is handed back here. Drop it and the
                        // replay re-drops the entry, the tombstone block is named by nothing, and a
                        // derivation after the recovery puts the element back: the original defect,
                        // reappearing only on the path where it is hardest to see.
                        //
                        // `None` for an outcome written before this change, which is correct: there was no
                        // tombstone block, so there is no entry to file.
                        super::mark_bucket_index_block_deleted_recording(
                            shard,
                            shard_id,
                            &item.kind,
                            &item.object_key,
                            element_name.as_deref(),
                            false,
                            item.address.clone(),
                        );
                        if let Some(address) = vacated {
                            super::storage_bucket_internals::drop_vacated_live_block(
                                shard, &item.kind, &item.object_key, &address);
                        }
                    }
                    true
                }
                // Lazy expiry retires one exact record, not its independently live families.
                "record" if item.deleted && item.meta && item.address.is_none()
                    && item.element_name.is_none() && item.value.is_none() && item.ttl.is_none() => {
                    super::delete_record_exact(shard, &item.object_key);
                    true
                }
                // The object is gone, everywhere it appeared.
                "object" if item.deleted => {
                    super::delete_record(shard, &item.object_key);
                    true
                }
                // A deadline, already resolved by the write that set it -- so installing it needs
                // no clock, where re-running the command would resolve it against this one.
                "object" => {
                    // No deadline and no deletion means the deadline was CLEARED -- which a write
                    // that refreshes a value without a TTL does, and which has to be installable or
                    // a lapsed deadline from an earlier record outlives the write that removed it.
                    let Some(expires_at) = item.ttl else {
                        for record_key in super::associated_record_keys(&item.object_key) {
                            crate::engine::clear_expiry(shard, &record_key);
                        }
                        return true;
                    };
                    for record_key in super::associated_record_keys(&item.object_key) {
                        if super::record_exists_exact(shard, &record_key) {
                            crate::engine::set_expiry(shard, record_key, expires_at);
                        }
                    }
                    true
                }
                // State no block backs: the member and the moment it was seen.
                "seen" => {
                    let (Some(member), Some(seen_at)) = (item.value.clone(), item.ttl) else {
                        return false;
                    };
                    let seen = shard.seen.entry(std::sync::Arc::from(&item.object_key[..])).or_default();
                    if let Some(previous) = seen.by_member.insert(member.clone(), seen_at) {
                        seen.by_time.remove(&(previous, member.clone()));
                    }
                    seen.by_time.insert((seen_at, member), ());
                    let (start, end) = shard.routing_range();
                    storage_bucket_internals::refresh_live_blockless_owner(shard, &item.object_key, start, end);
                    true
                }
                // The bucket the take left behind: tokens, then the refill moment.
                "bucket" => {
                    let Some(bytes) = item.value.as_ref() else {
                        return false;
                    };
                    if bytes.len() != 16 {
                        return false;
                    }
                    let tokens = f64::from_le_bytes(bytes[..8].try_into().expect("8 bytes"));
                    let refilled_at = u64::from_le_bytes(bytes[8..].try_into().expect("8 bytes"));
                    shard
                        .buckets
                        .insert(std::sync::Arc::from(&item.object_key[..]), (tokens, refilled_at));
                    let (start, end) = shard.routing_range();
                    storage_bucket_internals::refresh_live_blockless_owner(shard, &item.object_key, start, end);
                    true
                }
                // A retry token a merge-reduce append filed in its key's ring, and the receipt it
                // landed: state no block backs, which lives in the index image and so is older than
                // the append when the append is only in the log. Installing it files the entry the
                // write filed, so a retry of that request after a crash answers its first receipt.
                //
                // The series is installed by the items before this one in the record, so the same rule
                // the write applies holds here: a key that holds no snapshot remembers nothing. A
                // token the ring already holds (the image was flushed after this record) is left as
                // it is, which is what makes the record replayable more than once. A value that is not
                // one entry in its one spelling is refused, and a refused item fails the load.
                // The item kind text is stored in the log, so it keeps its original spelling: it is a storage tag, not a name.
                "cell_retry" => {
                    let Some(Ok((token, receipt))) =
                        item.value.as_deref().map(super::cell_retry_ring::decode_logged_entry)
                    else {
                        return false;
                    };
                    let live = shard.features().get(&item.object_key[..]).is_some_and(|series| series.len() > 0);
                    if !live {
                        shard.forget_retry_ring(&item.object_key);
                        return true;
                    }
                    let held = shard.retry_ring(&item.object_key).map(|ring| ring.admit(token));
                    if matches!(held, Some(super::cell_retry_ring::Admission::Replay(_))) {
                        return true;
                    }
                    shard.record_retry_token(&item.object_key, token, receipt).is_ok()
                }
                // One write of a sample's tail, or the clear that says a whole write, a replacement
                // or a trim took the tail. State no block backs: it lives in the index image, which is
                // older than the record when the record is only in the log, and it is applied in log
                // order. A write carries the number of writes the tail held before it, so a record the
                // image already holds changes nothing when it is replayed again. A key that holds no
                // series remembers no tail. A value that is not one item in its one spelling is refused,
                // and a refused item fails the load.
                "sample_tail" => {
                    let Some(Ok(tail_item)) = item.value.as_deref().map(super::sample_tail::TailItem::decode) else {
                        return false;
                    };
                    let live = shard.features().get(&item.object_key[..]).is_some_and(|series| series.len() > 0);
                    if !live {
                        shard.forget_sample_tails(&item.object_key);
                        return true;
                    }
                    let applied = shard.sample_tails_for_write(&item.object_key).apply_item(&tail_item);
                    shard.drop_empty_sample_tails(&item.object_key);
                    applied.is_ok()
                }
                "string" => {
                    let Some(address) = item.resolved_address() else {
                        return false;
                    };
                    super::upsert_bucket_index_block(
                        shard,
                        shard_id,
                        "string",
                        &item.object_key,
                        None,
                        address.clone(),
                        true,
                    );
                    let stored_key = shard
                        .bucket_index
                        .any_shared_object_key(item.object_key.as_str())
                        .unwrap_or_else(|| std::sync::Arc::from(item.object_key.as_str()));
                    shard.set_string_address(stored_key, &address);
                    true
                }
                // The element name is what the map is keyed by, encoded. Each of these mirrors the
                // encoder that produced it; a wrong decode shows up as an equivalence failure, not
                // as a silently different shard.
                // THE BLOCK SAYS WHICH FIELD IT HOLDS, AND THE OUTCOME NO LONGER HAS TO.
                //
                // This arm read `item.element_name` -- the recorded outcome's own copy of the field name
                // -- and refused when it was absent. It reads the block the outcome's address names
                // instead, through `elements_the_outcome_block_holds`, which decodes the container frame
                // and renders each element key back through the spelling the write path used.
                //
                // EVERY ELEMENT THE BLOCK NAMES IS INSTALLED, not one, and that is a widening rather
                // than a substitution. Under one entry a block a folded block backs SEVERAL fields at one
                // address, and all of them resolve through it -- so installing the block's whole element
                // set is what the resident map should hold, where the outcome's single name could only
                // ever describe one of them. Measured on the shape a write actually produces: every
                // staged block holds exactly ONE item, so on the common path this installs exactly what
                // the previous arm did.
                //
                // A REMOVED ITEM IS SKIPPED AND NOT INSTALLED. The v2 block shape can say an element is
                // gone, and `ContainerBlockItem::deleted` is that statement; installing it would put
                // back the element the block records the removal of, which is the resurrection the shape
                // exists to prevent.
                "hash" => {
                    let (Some(address), Some(fields)) = (item.resolved_address(), live.as_ref()) else {
                        return false;
                    };
                    let (start, end) = shard.routing_range();
                    let routing_bucket = super::hashing::block_routing_bucket(&item.object_key, start, end);
                    let object_id = super::stable_block_object_id(shard_id, "hash", &item.object_key);
                    super::recorded_map::install_packed_hash_block_at_bucket(
                        &self.cache.for_shard(shard_id), shard, shard_id, routing_bucket, object_id, &item.object_key,
                        fields.iter().map(String::as_str), address, None,
                    );
                    true
                }
                // set: the BLOCK spells the member, and the block's key IS the member.
                //
                // THE SAME MOVE AS THE HASH ARM AND ONE DEGREE MORE DIRECT. For
                // `ElementKeySpelling::Name`, and for `Hex` before it on blocks written earlier, the
                // element key stored in the block is the member's own bytes and the element name is a
                // rendering of them -- so the round trip below is undoing a rendering that only
                // ever existed to put the member in a `String`. It is kept rather than short-circuited
                // because `elements_the_outcome_block_holds` answers in element names for every kind, which
                // is what lets all four arms share one resolver instead of each decoding the frame its
                // own way.
                "set" => {
                    let (Some(address), Some(members)) = (item.resolved_address(), live.as_ref()) else {
                        return false;
                    };
                    for element_name in members {
                        let Some(member) = super::container_blocks::member_from_element_name(element_name)
                        else {
                            return false;
                        };
                        let element_name = element_name.clone();
                        let address = address.clone();
                        super::recorded_map::install_element::<super::recorded_map::SetKind>(
                            shard,
                            shard_id,
                            &item.object_key,
                            Some(element_name),
                            member,
                            address.clone(),
                            true,
                            address,
                        );
                    }
                    true
                }
                // list: the BLOCK spells the sequence, as sixteen hex digits of a biased word so the
                // text sorts in list order.
                "list" => {
                    let (Some(address), Some(positions)) =
                        (item.resolved_address(), live.as_ref())
                    else {
                        return false;
                    };
                    for element_name in positions {
                        let Ok(biased) = u64::from_str_radix(element_name, 16) else {
                            return false;
                        };
                        let sequence = biased.wrapping_add(i64::MIN as u64) as i64;
                        let element_name = element_name.clone();
                        let address = address.clone();
                    // THE STANDALONE UPSERT IS GONE BECAUSE THE OPERATION DOES IT. Leaving both
                    // filed the record twice, which a replay would then install twice -- the mirror
                    // image of the defect the container exists to stop, and the compiler caught it as
                    // a moved `element_name` rather than as a double write.
                        super::recorded_map::install_element::<super::recorded_map::ListKind>(
                            shard,
                            shard_id,
                            &item.object_key,
                            Some(element_name),
                            sequence,
                            address.clone(),
                            true,
                            address,
                        );
                    }
                    true
                }
                // zset: the member in hex. THE SCORE NO LONGER RIDES THE ELEMENT NAME -- it rides
                // `item.value`, eight big-endian bytes, which `RecordedKind::outcome_value` is the
                // only producer of. There is no fallback to a score-shaped element name: a record this
                // old does not exist, because this replay arm and the writer that feeds it moved in
                // the same change, and a value-less zset insert outcome is therefore always a replay
                // this arm cannot recover -- refuse rather than install a wrong score.
                // zset: the BLOCK spells the member. THE SCORE STILL COMES FROM THE OUTCOME, and that
                // is deliberate rather than an oversight.
                //
                // The block's key for this spelling is eight bytes of biased score followed by the
                // member, so the score IS in the block -- but `element_name_from_element_key` drops those
                // eight bytes, because the element name stopped spelling a score when zset collapsed to
                // one entry a block. Reading the score back out of the key would mean this arm decoding
                // the frame itself instead of going through the shared resolver, for a value the
                // outcome already carries in `value`. The member is what was duplicated; the score was
                // not.
                "zset" => {
                    let (Some(address), Some(members)) = (item.resolved_address(), live.as_ref()) else {
                        return false;
                    };
                    let Some(biased) = item
                        .value
                        .as_deref()
                        .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
                        .map(u64::from_be_bytes)
                    else {
                        return false;
                    };
                    for element_name in members {
                        let Some(member) = super::container_blocks::member_from_element_name(element_name)
                        else {
                            return false;
                        };
                        let element_name = element_name.clone();
                        let address = address.clone();
                    // THE STANDALONE UPSERT IS GONE BECAUSE THE OPERATION DOES IT. Leaving both
                    // filed the record twice, which a replay would then install twice -- the mirror
                    // image of the defect the container exists to stop, and the compiler caught it as
                    // a moved `element_name` rather than as a double write.
                        super::recorded_map::install_element::<super::recorded_map::ZSetKind>(
                            shard,
                            shard_id,
                            &item.object_key,
                            Some(element_name),
                            member,
                            (biased, address.clone()),
                            true,
                            address,
                        );
                    }
                    true
                }
                // Every timestamped series is the same shape: stored key -> block, with the key in
                // the element name. One arm covers all of them, so a new kind is a line in the map
                // below rather than another branch that can be forgotten here.
                //
                // For a feature the key is the point's timestamp, and a trim or a replace arrives
                // as a removal -- which is the whole reason replay can stop consulting the config
                // that decided the trim.
                "feature"
                | "context_index"
                | "context_audit"
                | "context_child"
                | "context_summary"
                | "context_compression" => {
                    // No element name on a removal means the whole series went, not one point of it.
                    if item.deleted && item.element_name.is_none() {
                        // THE MARK FIRST, THEN THE DROP -- the order the live delete keeps
                        // (`delete_record_exact`). The mark names the object's blocks from what the
                        // shard still holds for it; dropping the series first took that away, so the
                        // series' block stayed filed in its bucket, dirty and named by nothing, and the
                        // next load refused the whole shard over it (`dirty_block_identity_unresolved`).
                        super::mark_bucket_index_object_deleted(shard, &item.object_key);
                        // The kind is one of the six matched above, so a `false` here can only mean
                        // the key held no series -- which a removal has nothing to do about.
                        remove_timestamped_series(shard, &item.kind, &item.object_key);
                        return true;
                    }
                    let Some(element_name) = item.element_name.clone() else {
                        return false;
                    };
                    // A TRIM STATES ITS BOUNDARY, not every point it dropped: one record stands for as
                    // many as the append was wide. Resolved back to the set here, so everything below
                    // keeps working on one instant at a time and an emptied series still takes its key
                    // with it.
                    if item.deleted {
                        if let Some(through) = super::packed_blocks::timestamped_boundary_through(
                            Some(element_name.as_str()),
                        ) {
                            let Some(instants) = timestamped_instants_through(
                                shard,
                                &item.kind,
                                &item.object_key,
                                through,
                            ) else {
                                return false;
                            };
                            // Nothing at or below the boundary is not a failure to apply -- a replay
                            // that has already dropped them, or a dump taken after the trim, both
                            // arrive here with nothing left to do.
                            let mut live_addresses = None;
                            for stored_key in instants {
                                live_addresses = apply_timestamped_point(
                                    shard_id,
                                    shard,
                                    &item.kind,
                                    &item.object_key,
                                    stored_key,
                                    None,
                                );
                            }
                            if let Some(live_addresses) = live_addresses {
                                super::sync_bucket_index_object_blocks(
                                    shard,
                                    shard_id,
                                    &item.kind,
                                    &item.object_key,
                                    live_addresses,
                                    true,
                                );
                            }
                            return true;
                        }
                    }
                    let Ok(stored_key) = element_name.parse::<u64>() else {
                        return false;
                    };
                    if !item.deleted && item.address.is_none() {
                        return false;
                    }
                    // Mutate the series, then hand the SURVIVING blocks to the same index sync the
                    // write path uses. Registering the block directly here instead looked equivalent
                    // and was not: the write path registers a timestamped block with no element name,
                    // one entry per address, so imitating it with an element name produced a bucket
                    // index that disagreed about every block while the typed maps matched exactly.
                    let point = match item.resolved_address() {
                        Some(address) if !item.deleted => Some(address),
                        _ => None,
                    };
                    if let Some(address) = point.as_ref() {
                        if insert_timestamped_point_if_absent(
                            shard,
                            &item.kind,
                            &item.object_key,
                            stored_key,
                            address,
                        ) == Some(true) {
                            // Match the live append path: no existing point was displaced.
                            super::sync_bucket_index_object_blocks_with_mode(
                                shard,
                                shard_id,
                                &item.kind,
                                &item.object_key,
                                vec![address.clone()],
                                true,
                                false,
                            );
                            return true;
                        }
                    }
                    let Some(live_addresses) =
                        apply_timestamped_point(shard_id, shard, &item.kind, &item.object_key, stored_key, point)
                    else {
                        return false;
                    };
                    super::sync_bucket_index_object_blocks(
                        shard,
                        shard_id,
                        &item.kind,
                        &item.object_key,
                        live_addresses,
                        true,
                    );
                    true
                }
                // context_event: the block is timestamp-keyed but the index entry is keyed by the
                // event id, so the element name carries both -- sixteen hex digits of the timeline key,
                // then sixteen of the id. Two maps have to move together: the primary, and the time
                // index that every windowed read goes through. Installing only the primary leaves a
                // shard whose events exist and whose time queries return nothing.
                "context_event" => {
                    let Some(element_name) = item.element_name.clone() else {
                        return false;
                    };
                    if element_name.len() != 32 {
                        return false;
                    }
                    let (timeline_hex, id_hex) = element_name.split_at(16);
                    let (Ok(timeline_key), Ok(event_id_hash)) = (
                        u64::from_str_radix(timeline_hex, 16),
                        u64::from_str_radix(id_hex, 16),
                    ) else {
                        return false;
                    };
                    if !item.deleted && item.address.is_none() {
                        return false;
                    }
                    let live_addresses = {
                        // ONE POINT, THROUGH THE SHARED GENERIC OPERATION. That helper takes the key
                        // out of the map when the series empties, which is what the two statements at
                        // the end of this block used to do by hand. It can be handed this map directly
                        // because there is one live copy: no closure, no re-mirroring on exit.
                        // ONE HANDLE, AND BOTH MAPS TAKE IT. The series map and the time index are filed
                        // under the same object key, so they share one allocation instead of minting two.
                        // Taken here rather than before the append on purpose: the handle this borrows has
                        // to exist already, and the block index is what holds it.
                        let stored_key = shard
                            .bucket_index
                            .any_shared_object_key(&*item.object_key)
                            .unwrap_or_else(|| std::sync::Arc::from(&*item.object_key));
                        let live = super::timestamped_series::set_point_and_collect_live(
                            shard.context_events_mut(),
                            std::sync::Arc::clone(&stored_key),
                            event_id_hash,
                            match item.resolved_address() {
                                Some(address) if !item.deleted => Some(address),
                                _ => None,
                            },
                        );
                        let timeline = shard
                            .context_event_timeline
                            .entry(std::sync::Arc::clone(&stored_key))
                            .or_default();
                        if item.deleted {
                            timeline.remove(&timeline_key);
                        } else {
                            timeline.insert(timeline_key, event_id_hash);
                        }
                        if timeline.is_empty() {
                            shard.context_event_timeline.remove(&*stored_key);
                        }
                        live
                    };
                    super::sync_bucket_index_object_blocks(
                        shard,
                        shard_id,
                        "context_event",
                        &item.object_key,
                        live_addresses,
                        true,
                    );
                    true
                }
                // The whole counter series, serialized to one block. The write registers it in the
                // bucket index through the same upsert the string kind uses, so this does too.
                "control_state" => {
                    let Some(address) = item.resolved_address() else {
                        return false;
                    };
                    super::upsert_bucket_index_block(
                        shard,
                        shard_id,
                        "control_state",
                        &item.object_key,
                        None,
                        address.clone(),
                        true,
                    );
                    let mut record = crate::engine::object_record::ObjectRecord::default();
                    record.set_address(&address);
                    shard.insert_control_state_block(
                        item.object_key.as_str().into(),
                        record.into(),
                    );
                    true
                }
                "context_entity" => {
                    let (Some(address), Some(element_name)) =
                        (item.resolved_address(), item.element_name.clone())
                    else {
                        return false;
                    };
                    let Ok(entity_hash) = element_name.parse::<u64>() else {
                        return false;
                    };
                    shard
                        .context_entities_mut()
                        .entry(std::sync::Arc::from(&item.object_key[..]))
                        .or_default()
                        .set(entity_hash, address.clone());
                    let entity_key = format!("{}:{entity_hash}", item.object_key);
                    super::sync_bucket_index_object_blocks(
                        shard, shard_id, "context_entity", &entity_key, vec![address], true,
                    );
                    true
                }
                "context_node" => {
                    let (Some(address), Some(field)) = (item.resolved_address(), item.element_name.clone())
                    else {
                        return false;
                    };
                    // A context node is stored in a hash field. Replay must retire the
                    // previous frame and file the replacement together, just like a
                    // hash overwrite. Updating only the field leaves a dirty orphan.
                    let (start, end) = shard.routing_range();
                    let routing_bucket = super::hashing::block_routing_bucket(&item.object_key, start, end);
                    let object_id = super::stable_block_object_id(shard_id, "hash", &item.object_key);
                    super::recorded_map::install_packed_hash_block_at_bucket(
                        &self.cache.for_shard(shard_id), shard, shard_id, routing_bucket, object_id,
                        &item.object_key, std::iter::once(field.as_str()), address, None,
                    );
                    true
                }
                // The counter's RESULTING value at one bucket. Installing a result twice is the same
                // result; replaying an increment twice is not, which is the whole reason the record
                // carries the total rather than the delta.
                "control_counter" if item.deleted => {
                    #[cfg(test)]
                    if super::execute_on_shard::REPLAY_IGNORES_CONTROL_REMOVAL.with(|cell| cell.get()) {
                        return true;
                    }
                    // A bucket removed by a manager DEL. Removing an absent bucket is the same
                    // series, which is what lets the record replay more than once.
                    let Some(Ok(bucket_ms)) = item.element_name.as_deref().map(str::parse::<u64>) else {
                        return false;
                    };
                    if let Some(series) = shard.control_state_mut().get_mut(&item.object_key[..]) {
                        series.remove(&bucket_ms);
                    }
                    true
                }
                "control_counter" => {
                    let (Some(bytes), Some(element_name)) = (item.value.as_ref(), item.element_name.clone())
                    else {
                        return false;
                    };
                    let (Ok(bucket_ms), Ok(total)) = (
                        element_name.parse::<u64>(),
                        bytes.as_slice().try_into().map(i64::from_le_bytes),
                    ) else {
                        return false;
                    };
                    shard
                        .control_state_mut()
                        .entry(std::sync::Arc::from(&item.object_key[..]))
                        .or_default()
                        .insert(bucket_ms, total);
                    // THE TRIM THE WRITE RAN AFTER ADDING THIS POINT. An outcome carries the point and
                    // not the trim that followed it, and no removal is recorded for the points that
                    // trim dropped, so installing without it brought every one of them back: a series
                    // recovered with no unload held the live points plus every point the bound had
                    // trimmed since the log began (10,500 points against a bound of 10,000 after 10,500
                    // increments). The same function, in the same order, as the write path ran, so the
                    // series converges on the one the write path held, whatever order the buckets
                    // arrived in.
                    super::trim_control_state_series(shard, &item.object_key, counter_bound);
                    true
                }
                // A control-state `uuid`'s dedup entry, with the instant it lapses. Installing it twice
                // is the same entry, and one already lapsed is dropped by the ledger's own sweep.
                "control_uuid" => {
                    let (Some(bytes), Some(uuid)) = (item.value.as_ref(), item.element_name.as_ref()) else {
                        return false;
                    };
                    let Ok(expires_at) = bytes.as_slice().try_into().map(u64::from_le_bytes) else {
                        return false;
                    };
                    let dedup_key = format!("{}\u{1}{uuid}", item.object_key);
                    shard
                        .control_state_uuid_mut()
                        .insert(std::sync::Arc::from(dedup_key.as_str()), expires_at);
                    true
                }
                // A key pinned (or released) against the sketch conversion by `dont_upgrade`.
                "control_change_pin" => {
                    let Some(value) = item.value.as_ref() else {
                        return false;
                    };
                    let Some(&pinned) = value.first() else {
                        return false;
                    };
                    if pinned != 0 {
                        shard
                            .control_state_distinct_dont_upgrade
                            .insert(std::sync::Arc::from(&item.object_key[..]), true);
                    } else {
                        shard.control_state_distinct_dont_upgrade.remove(&item.object_key[..]);
                    }
                    true
                }
                // A distinct member. Installed through the write path's own producer so the exact-set
                // and sketch representations are chosen the same way they were originally.
                "control_change" => {
                    let (Some(value), Some(element_name)) = (item.value.clone(), item.element_name.clone())
                    else {
                        return false;
                    };
                    let Ok(bucket_ms) = element_name.parse::<u64>() else {
                        return false;
                    };
                    super::hll::record_change(shard, &item.object_key, bucket_ms, value);
                    let (start, end) = shard.routing_range();
                    storage_bucket_internals::refresh_live_blockless_owner(shard, &item.object_key, start, end);
                    true
                }
                // The value that won a first/last comparison. The winner is installed directly rather
                // than re-comparing against whatever this shard happens to hold.
                "control_selection" => {
                    let (Some(value), Some(element_name)) = (item.value.clone(), item.element_name.clone())
                    else {
                        return false;
                    };
                    let selection_type = match element_name.as_str() {
                        "first" => crate::types::ControlStateSelectionType::First,
                        "last" => crate::types::ControlStateSelectionType::Last,
                        _ => return false,
                    };
                    shard.control_state_selection.insert(
                        std::sync::Arc::from(&item.object_key[..]),
                        super::state::ControlStateSelectionValue {
                            occur_time_ms: item.ttl.unwrap_or_default(),
                            value,
                            selection_type,
                        },
                    );
                    let (start, end) = shard.routing_range();
                    storage_bucket_internals::refresh_live_blockless_owner(shard, &item.object_key, start, end);
                    true
                }
                _ => false,
            }
        })
    }

    /// The address the index holds for a string key, so a test can compare it against what a
    /// record claims the write did.
    pub(super) fn string_block_address(
        &self,
        shard_id: ShardId,
        key: &str,
    ) -> Option<crate::block_store::ElementEntry> {
        self.shards.with_state(shard_id, |state| state.and_then(|shard| shard.string_address(key)))
    }

    /// Write every in-process-only block into the block store, so the index can travel.
    ///
    /// A synthetic address names a block inside a WAL record or in memory. It resolves here and
    /// nowhere else, so an index carrying one is not portable: a checkpoint uploads the slabs the
    /// block store HAS, and a synthetic slab is not among them.
    ///
    /// Called before a checkpoint exports the index. Returns how many were materialised, so a
    /// caller can tell the difference between "none needed it" and "it did not run".
    /// Move the OLDEST log-resident blocks into the block store, keeping the most recent
    /// `keep` where they are. Returns how many moved.
    ///
    /// A block whose only durable copy is inside a WAL record costs twice. It holds a registration,
    /// which is memory, and that registration pins `min_registered_sequence` -- reclaim may not
    /// truncate below the lowest one, so a registry that only grows is a log that can never be
    /// reclaimed no matter what the retention policy says. Measured on an ingest of distinct keys,
    /// registrations track writes ONE FOR ONE: 200 writes, 200 held; 1200 writes, 1200 held.
    ///
    /// So the recent stay resident -- they are the ones a read is most likely to want, and their
    /// bytes are in the record just written -- and everything older is written where anyone can
    /// find it. Oldest first, because the oldest is the one holding the floor down.
    pub fn materialize_oldest_resident_blocks(&self, shard_id: ShardId, keep: usize) -> usize {
        let ordered = super::block_in_wal::oldest_registered_objects(&self.block_store, shard_id);
        if ordered.len() <= keep {
            return 0;
        }
        // The element term is dropped here on purpose, and it costs nothing today: the only blocks
        // this stage can materialise are `shard.strings`, whose element name is `None`, so a block key
        // and its object id are the same number for every block that reaches
        // `materialize_resident_blocks_where` below. A container element still has no path out of
        // the log through this stage -- that was true before this change and is unchanged by it.
        let retiring: std::collections::HashSet<u64> = ordered[..ordered.len() - keep]
            .iter()
            .map(|(_, (object_id, _))| *object_id)
            .collect();
        self.materialize_resident_blocks_where(shard_id, |object_id| retiring.contains(&object_id))
    }

    /// TEST ONLY. The oldest log-resident strings into blocks, a bounded count of them. No stage
    /// runs it: a dump leaves strings in the log and the log-piece relocation moves them. Tests use
    /// it to build a moved state, and `WAL_STAGE_MOVES_STRINGS_FOR_PLANT` puts it back in the dump.
    #[cfg(test)]
    pub(crate) fn materialize_periodic_resident_blocks(
        &self,
        shard_id: ShardId,
        max_blocks: usize,
    ) -> usize {
        let resident = self.wal_resident_block_count(shard_id);
        if resident == 0 {
            return 0;
        }
        if max_blocks != 0 {
            // A bounded pass cannot release the WAL tail just by copying its last live frame.
            let last = self.wal_store.cached_last_sequence(shard_id);
            let registered = super::block_in_wal::min_registered_sequence(
                &self.block_store, shard_id, &self.wal_store,
            );
            if last != 0 && registered == Some(last) {
                return 0;
            }
        }
        let keep = if max_blocks == 0 { 0 } else { resident.saturating_sub(max_blocks) };
        self.materialize_oldest_resident_blocks(shard_id, keep)
    }

    /// Moves every log-resident string value of the given routing buckets into a block, so that a
    /// dump of exactly those buckets captures block addresses for them. Returns how many moved.
    ///
    /// THIS IS HOW A DUMPED VALUE LEAVES THE LOG. A value kept only in its log record holds a
    /// registration, and the lowest registration is the log's retention floor. The periodic pass
    /// moves a fixed count of the oldest, so a shard with more never-rewritten keys than that never
    /// moved its floor off the first segment: measured on a 100k-key server, seven dumps moved
    /// 1,400 values against ~100k live ones, and the run's first segment was still on disk 75
    /// minutes later with 455 MB of log behind it.
    ///
    /// THE DUMP NO LONGER CALLS IT: a dump leaves log-resident strings in the log, and the log-piece
    /// relocation moves them (`relocate_wal_piece_values_bounded`). What follows is the contract it
    /// keeps for a caller that moves a dump's buckets before the capture, as the dump once did.
    ///
    /// Called for the buckets about to be captured, BEFORE the capture, and for no
    /// other buckets. A moved value re-dirties its bucket, and a bucket re-dirtied by a move but
    /// not dumped in the same round is the window a larger move outside the dump lost keys in on
    /// reopen; moving only what this dump captures leaves no such bucket. The dump then syncs the
    /// block store before it publishes, so the image names a durable block address.
    pub(super) fn materialize_resident_blocks_in_buckets(
        &self,
        shard_id: ShardId,
        buckets: &std::collections::BTreeSet<u32>,
    ) -> usize {
        if self.wal_resident_block_count(shard_id) == 0 {
            return 0;
        }
        // THE CAPTURED BUCKETS' OWN ROWS, NOT THE SHARD'S. String rows are filed by the bucket their
        // key routes to, so the capture reads the selected owners and the misfiled exceptions under
        // its guard and nothing else. An empty set means every bucket.
        let scope = (!buckets.is_empty()).then_some(buckets);
        self.materialize_selected_resident_blocks(shard_id, scope, |_| true, |_| {})
    }

    /// Moves every log-resident CONTAINER element of the given routing buckets into a block --
    /// hash fields, set and sorted-set members, list items -- so the dump of those buckets captures
    /// block addresses for them, as [`Self::materialize_resident_blocks_in_buckets`] does for strings.
    /// Returns how many log registrations it retired.
    ///
    /// WITHOUT IT A CONTAINER ELEMENT NEVER LEFT THE LOG BUT THROUGH COMPACTION. On the log-carried
    /// path a container write keeps its element in its log record; the dump's image then names it by
    /// that record, and every retained image that names a record holds the log's reclaim floor at
    /// it, registration or not. A container-only workload reclaimed nothing.
    ///
    /// The move is compaction's own per-key relocation, restricted two ways: to the container keys of
    /// these buckets that hold a log-resident element, and -- through the drain set -- to the blocks
    /// sitting on the two log sentinels, so an element already in a slab is not rewritten. The blocks
    /// it writes are made durable by the dump's barrier before the capture, as the string move's are.
    pub(super) fn materialize_resident_container_blocks_in_buckets(
        &self,
        shard_id: ShardId,
        buckets: &std::collections::BTreeSet<u32>,
    ) -> usize {
        let Some(handle) = self.shards.handle(shard_id) else {
            return 0;
        };
        self.materialize_resident_container_blocks_for_owner_in_buckets(&handle, buckets)
    }

    pub(super) fn materialize_resident_container_blocks_for_owner_in_buckets(
        &self,
        handle: &shard_guard::ShardHandle,
        buckets: &std::collections::BTreeSet<u32>,
    ) -> usize {
        let shard_id = handle.shard_id();
        #[cfg(test)]
        if std::env::var_os("TS_PLANT_DUMP_MOVES_STRINGS_ONLY").is_some() {
            return 0;
        }
        if self.wal_resident_block_count(shard_id) == 0 {
            return 0;
        }
        fn resident_keys<K: super::recorded_map::RecordedKind>(
            map: &super::recorded_map::RecordedMap<K>,
            wanted: &impl Fn(&str) -> bool,
            keys: &mut std::collections::HashSet<crate::engine::state::ModelKey>,
        ) {
            use super::recorded_map::AddressedElementMap;
            for (key, elements) in map.iter() {
                if !wanted(key) {
                    continue;
                }
                let mut resident = false;
                elements.visit_addresses(|address| {
                    resident |= crate::wal_record::is_wal_resident(address.block_slab_id());
                });
                if resident {
                    keys.insert(std::sync::Arc::clone(key));
                }
            }
        }
        let keys = handle
            .with_read(|state| {
                let shard = state?;
                let (start, end) = shard.routing_range();
                let wanted = |key: &str| {
                    buckets.is_empty()
                        || buckets.contains(&super::hashing::block_routing_bucket(key, start, end))
                };
                let mut keys = std::collections::HashSet::new();
                resident_keys(&shard.bucket_index.hashes, &wanted, &mut keys);
                resident_keys(&shard.bucket_index.sets, &wanted, &mut keys);
                resident_keys(&shard.bucket_index.zsets, &wanted, &mut keys);
                resident_keys(&shard.bucket_index.lists, &wanted, &mut keys);
                Some(keys)
            })
            .unwrap_or_default();
        if keys.is_empty() {
            return 0;
        }
        self.shards.with_handle_state_mut(handle, |state| {
            let Some(shard) = state else {
                return 0;
            };
            let (start, end) = shard.routing_range();
            // The index must name every block before any moves: the view refresh below replaces the
            // entry of each moved block, and an entry the index never held would stay missing.
            super::storage_bucket_internals::promote_model_maps_to_bucket_index_authority(
                shard_id, shard, start, end,
            );
            // Only the blocks on the two log sentinels move. The target is no real slab, so no block
            // is skipped as "already on the slab this round fills".
            let drain: std::collections::BTreeSet<u64> =
                [crate::wal_record::WAL_LOG_SLAB_ID, crate::engine::HOT_BLOCK_SLAB_ID].into_iter().collect();
            let mut stats = super::compaction::CompactionRewriteStats::for_drain_round(
                0, u64::MAX, usize::MAX, drain,
            );
            // A relocation that fails partway leaves the moved addresses consistent: the views are
            // refreshed and the moved registrations retired either way; the rest stay in the log for
            // a later dump.
            let _ = self.relocate_keyed_blocks(shard_id, shard, start, end, Some(&keys), &mut stats);
            super::recovery_sweep_compact::update_compacted_bucket_views(
                shard_id, shard, start, end, &stats.moved,
                super::recovery_sweep_compact::CompactionIndexRefresh::Complete,
            );
            // THE MOVED KEYS ARE DIRTY, as a moved string's is (`repoint_resident_string`): the dump
            // that follows captures the keys its buckets hold dirty, so a container moved here without
            // being named would leave that dump's record without its new addresses.
            #[cfg(test)]
            let mark = !MOVED_KEY_LEFT_CLEAN.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let mark = true;
            // THE LOWEST RECORD ANY MOVED ELEMENT CAME FROM, read before its registration is retired below.
            let lowest_source_record = stats
                .retired_container_wal_blocks
                .iter()
                .filter_map(|(object_id, element_name)| {
                    shard
                        .wal_resident_blocks
                        .get(&super::block_in_wal::wal_resident_key(*object_id, Some(element_name)))
                        .map(|placement| placement.sequence)
                })
                .filter(|sequence| *sequence > 0)
                .min();
            if mark && !stats.moved.is_empty() {
                // THE BUCKETS ALREADY DIRTY AT CLAIM 0, read before the marking below: that debt is
                // unknown and a move cannot narrow it, so they keep 0 (as a replay keeps them).
                let unknown_before = replay_unknown_owner_claims(shard, keys.iter().map(|key| key.as_ref()), (start, end));
                for key in &keys {
                    super::storage_bucket_internals::mark_object_dirty(shard, key.as_ref(), start, end);
                }
                // A MOVE WRITES NO LOG RECORD, SO IT CLAIMS THE ONE THE ELEMENTS CAME FROM, as a moved
                // string does (`repoint_resident_string`). A bucket marked dirty with no claim reads as
                // unknown, and one unknown claim anywhere in the shard keeps a dump from answering a
                // frontier. The lowest source record is used for every bucket: a lower claim only holds
                // the log longer. An older claim already on a bucket stands.
                #[cfg(test)]
                let claims = !CONTAINER_MOVE_CLAIMS_NOTHING_FOR_PLANT.with(std::cell::Cell::get);
                #[cfg(not(test))]
                let claims = true;
                if let (true, Some(sequence)) = (claims, lowest_source_record) {
                    for key in &keys {
                        let bucket = super::hashing::block_routing_bucket(key.as_ref(), start, end);
                        if unknown_before.contains(&bucket) {
                            continue;
                        }
                        if let Some(mut node) = shard.bucket_index.bucket_map.get_mut(&bucket) {
                            if node.dirty() && (node.first_dirty_wal_sequence == 0 || node.first_dirty_wal_sequence > sequence) {
                                node.first_dirty_wal_sequence = sequence;
                            }
                        }
                    }
                }
            }
            let mut retired = 0usize;
            for (object_id, element_name) in &stats.retired_container_wal_blocks {
                shard.wal_resident_blocks.remove(
                    &super::block_in_wal::wal_resident_key(*object_id, Some(element_name)),
                );
                super::block_in_wal::deregister(&self.block_store, shard_id, *object_id, Some(element_name));
                retired += 1;
            }
            retired
        })
    }

    /// Writes the series block of every dirty control-state key in the given routing buckets, so
    /// the dump of those buckets anchors each key in the bucket index and its image names a block
    /// holding the whole series. Returns how many blocks it wrote. An empty set means every bucket.
    ///
    /// A CONTROL-STATE SERIES IS WRITTEN AT THE DUMP, NOT ON THE WRITE PATH. A counter write stages
    /// the total it left in one bucket as a `control_counter` outcome and writes no block, so between
    /// two dumps the log is the only durable copy of what changed. Without this a key that no block
    /// ever named was not in the bucket index, the dump carried nothing for it, and once the reclaim
    /// freed the log behind that dump a reopen served only the points written after it.
    ///
    /// Called for the buckets about to be captured, BEFORE the capture, like the container move; the
    /// blocks it writes are buffered and made durable by the dump's barrier.
    pub(super) fn write_control_state_series_in_buckets(
        &self,
        shard_id: ShardId,
        buckets: &std::collections::BTreeSet<u32>,
    ) -> usize {
        let Some(handle) = self.shards.handle(shard_id) else {
            return 0;
        };
        self.write_control_state_series_for_owner_in_buckets(&handle, buckets)
    }

    pub(super) fn write_control_state_series_for_owner_in_buckets(
        &self,
        handle: &shard_guard::ShardHandle,
        buckets: &std::collections::BTreeSet<u32>,
    ) -> usize {
        let shard_id = handle.shard_id();
        #[cfg(test)]
        if DUMP_SKIPS_CONTROL_STATE_SERIES.with(std::cell::Cell::get) {
            return 0;
        }
        let cache = self.cache.for_shard(shard_id);
        self.shards.with_handle_state_mut(handle, |state| {
            let Some(shard) = state else {
                return 0;
            };
            if shard.control_state().is_empty() {
                return 0;
            }
            let (start, end) = shard.routing_range();
            let dirty: Vec<String> = if buckets.is_empty() {
                shard.dirty_objects.iter().map(str::to_string).collect()
            } else {
                buckets
                    .iter()
                    .flat_map(|bucket| shard.dirty_objects.keys_in_bucket(*bucket))
                    .collect()
            };
            let mut written = 0usize;
            for key in dirty {
                if !shard.control_state().contains_key(key.as_str()) {
                    continue;
                }
                super::trim_control_state_series(shard, &key, shard.control_state_max_size);
                let Some(series) = shard.control_state().get(key.as_str()) else {
                    continue;
                };
                let bytes = super::control_state_block::encode_control_state_block(
                    series,
                    &shard.control_state_dedup_of(&key),
                );
                // A SLAB BLOCK, NOT A LOG BLOCK. The dump thread appends no record, so a block
                // addressed into the log would be named by the bucket index with no placement
                // behind it, and the dump would refuse every round ("resident model entry has no
                // placement"). Written physically it needs none, and the dump's barrier makes it
                // durable. The append also stages the bytes for "the next record"; nothing here
                // will carry them, so drop them rather than leave them for an unrelated write.
                #[cfg(test)]
                let into_the_log = DUMP_WRITES_SERIES_INTO_THE_LOG.with(std::cell::Cell::get);
                #[cfg(not(test))]
                let into_the_log = false;
                let appended = super::append_control_state_block(
                    &cache, &self.block_store, shard_id, shard, &key, &bytes, start, end, into_the_log,
                );
                let _ = super::block_in_wal::take_staged();
                if appended {
                    written += 1;
                }
            }
            written
        })
    }

    pub fn materialize_synthetic_blocks(&self, shard_id: ShardId) -> usize {
        self.materialize_resident_blocks_where(shard_id, |_| true)
    }

    /// The one implementation both callers use: everything, or only what `wanted` selects.
    fn materialize_resident_blocks_where(
        &self,
        shard_id: ShardId,
        wanted: impl Fn(u64) -> bool,
    ) -> usize {
        self.materialize_resident_blocks_with_before_publish(shard_id, wanted, |_| {})
    }

    pub(super) fn capture_resident_string_blocks(
        &self,
        shard_id: ShardId,
        wanted: impl Fn(u64) -> bool,
    ) -> Option<ResidentStringCapture> {
        self.capture_selected_resident_string_blocks(shard_id, None, wanted)
    }

    /// The capture, reading only the rows routed into `scope` when it names buckets, or every
    /// string row when it is `None`.
    fn capture_selected_resident_string_blocks(
        &self,
        shard_id: ShardId,
        scope: Option<&std::collections::BTreeSet<u32>>,
        wanted: impl Fn(u64) -> bool,
    ) -> Option<ResidentStringCapture> {
        let handle = self.shards.handle(shard_id)?;
        let (resident, start, end) = handle.with_read(|state| {
            let shard = state?;
            let (start, end) = shard.routing_range();
            let mut resident = Vec::new();
            let mut keep = |key: &std::sync::Arc<str>, slot: &super::object_record::ObjectSlot| {
                let address = slot.address();
                if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                    resident.push((std::sync::Arc::clone(key), address));
                }
            };
            match scope {
                Some(buckets) => {
                    for (key, slot) in shard.strings().rows_routed_into(buckets, (start, end)) {
                        keep(key, slot);
                    }
                }
                None => {
                    for (key, slot) in shard.strings() {
                        keep(key, slot);
                    }
                }
            }
            Some((resident, start, end))
        })?;
        // Hash and select outside the guard. The captured address still fences publication.
        let mut addresses = Vec::new();
        for (key, address) in resident {
            let object_id = super::stable_block_object_id(shard_id, "string", &key);
            if wanted(object_id) {
                addresses.push((key, address, object_id));
            }
        }
        Some(ResidentStringCapture { handle, addresses, start, end })
    }

    /// MOVE THE LIVE VALUES OF ONE SEALED LOG PIECE INTO SLABS, so the piece holds nothing a reader
    /// still needs and can be dropped whole once the dump frontier passes it.
    ///
    /// The values are the log-resident strings whose record lies in `first_sequence..=last_sequence`.
    /// Each is read, written as a block without the shard lock, and re-pointed under it by
    /// [`Self::repoint_resident_string`] -- the same mover and the same order the dump uses -- which
    /// retires its registration and so takes it out of the piece's live count. A value a writer
    /// superseded while it was in flight is left alone (the writer's own registration is elsewhere).
    ///
    /// CRASH ORDER. A re-point marks its bucket dirty; the piece cannot be dropped until the log's
    /// floor -- the lower of the dump frontier and the lowest live registration -- passes it, so
    /// the new address is in a dump before the only record of the old one is gone. A crash before
    /// that dump replays the piece and the value comes back log-resident.
    ///
    /// Returns how many values were moved. Values of other kinds resident in the piece keep it
    /// live; the count says so.
    pub(crate) fn relocate_wal_piece_values(
        &self,
        shard_id: ShardId,
        first_sequence: u64,
        last_sequence: u64,
    ) -> usize {
        self.relocate_wal_piece_values_bounded(shard_id, first_sequence, last_sequence, usize::MAX, u64::MAX)
            .0
    }

    /// [`Self::relocate_wal_piece_values`] as one bounded step: at most `max_values` values, oldest
    /// record first, stopping after the value whose registered bytes take the step to `max_bytes`.
    /// Returns how many moved and whether the piece holds no further log-resident value. Resumable
    /// with no cursor: a moved value leaves the log-resident set, so the next step selects only what
    /// is left.
    pub(crate) fn relocate_wal_piece_values_bounded(
        &self,
        shard_id: ShardId,
        first_sequence: u64,
        last_sequence: u64,
        max_values: usize,
        max_bytes: u64,
    ) -> (usize, bool) {
        self.move_piece_after_selection(
            shard_id, first_sequence, last_sequence, max_values, max_bytes, || {},
        )
    }

    /// Periodic relocation walks filed rows in bounded windows. The owner
    /// holds only the position between calls. No state guard spans block I/O.
    pub(crate) fn scan_wal_piece_strings(
        &self,
        shard_id: ShardId,
        first: u64,
        last: u64,
        limit: usize,
        max_bytes: u64,
    ) -> (usize, usize, bool, Status) {
        if limit == 0 || max_bytes == 0 { return (0, 0, false, Status::ok()) }
        let Some(owner) = self.shards.handle(shard_id) else {
            return (0, 0, false, Status::error("shard_not_loaded", "piece scan lost its shard"));
        };
        let Some(mut scan) = owner.try_piece_scan() else {
            return (0, 0, false, Status::ok());
        };
        let Some((window, start, end)) = owner.with_read(|state| {
            let shard = state?;
            if scan.piece != Some((first, last)) {
                scan.piece = Some((first, last));
                scan.after = None;
                scan.end = shard.strings().piece_end();
            }
            let (start, end) = shard.routing_range();
            Some((shard.strings().piece_window(scan.after.as_ref(), limit), start, end))
        }) else {
            return (0, 0, false, Status::error("shard_not_loaded", "piece scan lost its owner"));
        };
        let examined = window.len();
        let candidates: Vec<_> = window.into_iter().map(|(filed, key, address)| {
            let id = super::stable_block_object_id(shard_id, "string", &key);
            ((filed, key), address, id)
        }).collect();
        let mut after = None;
        let mut complete = examined < limit;
        let mut addresses = Vec::new();
        let mut bytes = 0_u64;
        let current = owner.with_read(|state| {
            let Some(shard) = state else { return false };
            if shard.routing_range() != (start, end) { return false; }
            for (position, address, id) in candidates {
                if scan.end.as_ref().is_none_or(|upper| &position > upper) {
                    complete = true;
                    break;
                }
                if bytes >= max_bytes {
                    complete = false;
                    break;
                }
                let key = &position.1;
                if crate::wal_record::is_wal_resident(address.block_slab_id())
                    && shard.wal_resident_blocks.get(&id)
                        .is_some_and(|placement| (first..=last).contains(&placement.sequence))
                    && shard.string_address(key).as_ref() == Some(&address)
                {
                    bytes = bytes.saturating_add(address.length());
                    addresses.push((key.clone(), address, id));
                }
                if Some(&position) == scan.end.as_ref() { complete = true; }
                after = Some(position);
            }
            true
        });
        if !current {
            *scan = Default::default();
            return (0, examined, false, Status::error("piece_owner_changed", "piece scan lost its route"));
        }
        let expected = addresses.clone();
        let moved = self.materialize_captured_strings(shard_id, ResidentStringCapture {
            handle: owner.clone(), addresses, start, end,
        }, |_| {});
        if moved < expected.len() {
            let pending = owner.with_read(|state| state.is_none_or(|shard| {
                expected.iter().any(|(key, address, id)| {
                    shard.string_address(key).as_ref() == Some(address)
                        && shard.wal_resident_blocks.get(id)
                            .is_some_and(|placement| (first..=last).contains(&placement.sequence))
                })
            }));
            if pending {
                return (moved, examined, false, Status::error(
                    "wal_piece_copy_incomplete", "a selected source still needs its copy",
                ));
            }
        }
        if complete { *scan = Default::default(); } else { scan.after = after; }
        (moved, examined, complete, Status::ok())
    }

    pub(crate) fn move_piece_after_selection(
        &self,
        shard_id: ShardId,
        first_sequence: u64,
        last_sequence: u64,
        max_values: usize,
        max_bytes: u64,
        after_selection: impl FnOnce(),
    ) -> (usize, bool) {
        let Some(owner) = self.shards.handle(shard_id) else { return (0, true) };
        let mut in_piece = owner.with_read(|state| {
            state
                .map(|shard| {
                    shard
                        .wal_resident_blocks
                        .iter()
                        .filter(|(_, block)| (first_sequence..=last_sequence).contains(&block.sequence))
                        .map(|(key, block)| (block.sequence, *key))
                        .collect::<Vec<(u64, u64)>>()
                })
                .unwrap_or_default()
        });
        if in_piece.is_empty() {
            return (0, true);
        }
        if max_values == 0 || max_bytes == 0 {
            return (0, false);
        }
        // Only the oldest prefix needs byte marks. Order ties by the folded key.
        let total = in_piece.len();
        if max_values < total {
            in_piece.select_nth_unstable(max_values);
            in_piece.truncate(max_values);
        }
        in_piece.sort_unstable();
        let ranges: Vec<(u64, u64)> = in_piece.iter().map(|(sequence, _)| (*sequence, *sequence)).collect();
        let sizes = self.write_ahead_log_store().registered_in_ranges(shard_id, &ranges);
        let mut selected = std::collections::BTreeMap::new();
        let mut bytes = 0_u64;
        for ((sequence, key), (_, size)) in in_piece.iter().zip(&sizes) {
            if selected.len() >= max_values || bytes >= max_bytes {
                break;
            }
            selected.insert(*key, *sequence);
            bytes = bytes.saturating_add(*size);
        }
        let complete = selected.len() == total;
        after_selection();
        // Planted: retire the registrations WITHOUT re-pointing the served addresses, so the log
        // floor passes a piece the index still reads from. A reopen after the piece is dropped must
        // then lose keys.
        #[cfg(test)]
        if std::env::var_os("TS_PLANT_RELOCATION_SKIPS_REPOINT").is_some() {
            let moved = self.shards.with_state_mut(shard_id, |state| {
                let Some(shard) = state else { return 0 };
                for key in selected.keys() {
                    shard.wal_resident_blocks.remove(key);
                    super::block_in_wal::deregister(&self.block_store, shard_id, *key, None);
                }
                selected.len()
            });
            return (moved, complete);
        }
        let Some(mut capture) = self.capture_resident_string_blocks(
            shard_id, |id| selected.contains_key(&id),
        ) else { return (0, false) };
        if !owner.same_incarnation(&capture.handle) {
            return (0, false);
        }
        // A later write can reuse the object ID between selection and capture.
        // Validate the source record before copying. Publication also compares
        // the address under the original owner's write lock.
        let current = owner.with_read(|state| {
            let Some(shard) = state else { return false };
            capture.addresses.retain(|(_, _, id)| {
                shard.wal_resident_blocks.get(id)
                    .is_some_and(|block| selected.get(id) == Some(&block.sequence))
            });
            true
        });
        if !current {
            return (0, false);
        }
        let moved = self.materialize_captured_strings(shard_id, capture, |_| {});
        (moved, complete)
    }

    pub(super) fn materialize_resident_blocks_with_before_publish(
        &self,
        shard_id: ShardId,
        wanted: impl Fn(u64) -> bool,
        before_publish: impl FnMut(&str),
    ) -> usize {
        self.materialize_selected_resident_blocks(shard_id, None, wanted, before_publish)
    }

    fn materialize_selected_resident_blocks(
        &self,
        shard_id: ShardId,
        scope: Option<&std::collections::BTreeSet<u32>>,
        wanted: impl Fn(u64) -> bool,
        before_publish: impl FnMut(&str),
    ) -> usize {
        let Some(capture) = self.capture_selected_resident_string_blocks(shard_id, scope, wanted)
        else {
            return 0;
        };
        self.materialize_captured_strings(shard_id, capture, before_publish)
    }

    fn materialize_captured_strings(
        &self,
        shard_id: ShardId,
        capture: ResidentStringCapture,
        mut before_publish: impl FnMut(&str),
    ) -> usize {
        let ResidentStringCapture {
            handle, addresses, start: start_routing_bucket, end: end_routing_bucket,
        } = capture;
        let mut moved = 0usize;
        for (key, address, object_id) in addresses {
            let routing_bucket = super::hashing::block_routing_bucket(
                &key,
                start_routing_bucket,
                end_routing_bucket,
            );
            // Read it the way a reader here would -- through the registry that still works in
            // this process -- and write it where anyone can find it.
            let Some(bytes) = super::read_block_bytes(
                &self.cache.for_shard(shard_id),
                &self.block_store,
                shard_id,
                &address,
                // This loop walks `shard.strings`, whose blocks ARE their whole object. The same
                // identity `object_id` above was derived from, now stated as one value rather than
                // computed once for the filter and again inside the read.
                BlockIdentity::of(shard_id, "string", &key, None),
                Some(routing_bucket),
            ) else {
                continue;
            };
            let Ok(durable) = super::append_value(
                &self.cache.for_shard(shard_id),
                &self.block_store,
                shard_id,
                &bytes,
                Some(object_id),
                None,
                Some(routing_bucket),
                false,
            ) else {
                continue;
            };
            before_publish(&key);
            #[cfg(test)]
            BEFORE_RESIDENT_MOVE_PUBLISH.with(|cell| {
                if let Some(hook) = cell.borrow_mut().as_mut() {
                    hook(&*key);
                }
            });
            // Through the shard lock's writer, so the published gauges (the dirty set's claim
            // order among them) see the bucket this re-files.
            self.shards.with_handle_state_mut(&handle, |state| {
                if let Some(shard) = state {
                    if self
                        .repoint_resident_string(shard_id, shard, &key, &address, durable, object_id, routing_bucket)
                        .is_some()
                    {
                        moved += 1;
                    }
                }
            });
        }
        moved
    }

    /// RE-POINT ONE LOG-RESIDENT STRING VALUE AT A BLOCK THAT NOW HOLDS ITS BYTES, in the one order
    /// every caller shares -- the dump's mover and the log's own relocation alike. Under the shard
    /// write lock:
    ///
    /// 1. the served address flips to `durable`, in the string map and the bucket index;
    /// 2. the value's log-resident placement leaves `wal_resident_blocks`;
    /// 3. its registration is retired, which releases its hold on the log's floor and sends
    ///    `-bytes` to the registered-bytes sink;
    /// 4. the returned [`ReleasedResident`] is what the resident store drops.
    ///
    /// `None`, and nothing changed, when `previous` is no longer the key's address: the block was
    /// written without the shard lock, and a writer or deleter may have superseded the value while
    /// it was in flight.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn repoint_resident_string(
        &self,
        shard_id: ShardId,
        shard: &mut ShardState,
        key: &std::sync::Arc<str>,
        previous: &crate::block_store::ElementEntry,
        durable: crate::block_store::ElementEntry,
        object_id: u64,
        routing_bucket: u32,
    ) -> Option<ReleasedResident> {
        if shard.string_address(key).as_ref() != Some(previous) {
            return None;
        }
        let unknown_before = shard.bucket_index.bucket_map.get(&routing_bucket)
            .is_some_and(|bucket| bucket.dirty() && bucket.first_dirty_wal_sequence == 0);
        // THE RECORD THE VALUE CAME FROM, read before its registration goes: the bucket this
        // re-files claims it below.
        let moved_from = shard
            .wal_resident_blocks
            .get(&super::block_in_wal::wal_resident_key(object_id, None))
            .map(|block| block.sequence)
            .filter(|sequence| *sequence > 0);
        let stored_key = shard
            .bucket_index
            .any_shared_object_key(key.as_ref())
            .unwrap_or_else(|| key.clone());
        shard.set_string_address(stored_key, &durable);
        // THE MOVED KEY IS DIRTY. Its new address is in memory only until a dump captures it, and a
        // dump captures the keys its buckets hold dirty: re-filing the bucket without naming the key
        // left the next dump's record without the new address, the dump then cleared the claim on
        // the source record, the log was trimmed past it, and a reload lost the value.
        #[cfg(test)]
        let mark = !MOVED_KEY_LEFT_CLEAN.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let mark = true;
        if mark {
            super::storage_bucket_internals::mark_object_dirty_at_bucket(shard, key.as_ref(), routing_bucket);
        }
        super::upsert_bucket_index_block(
            shard,
            shard_id,
            "string",
            key,
            None,
            durable,
            true,
        );
        // A MOVE WRITES NO LOG RECORD, SO IT CLAIMS THE ONE THE VALUE CAME FROM. Left at 0, the
        // re-filed bucket added nothing to the undumped figures and the reclaim plan could not name
        // its floor, so only a forced dump cleared it. Claiming the source record keeps the log from
        // that record on until a dump captures the new address -- the crash order above -- and ranks
        // the bucket among the dirty ones by the age of what it holds. An OLDER claim stands; a
        // LATER one does not. The record this value came from is what the last dump's record for the
        // bucket still names, so a bucket whose claim is newer than it (a write dirtied the bucket
        // after that dump) would let the log be trimmed past the record before a dump captures the
        // new address, and a reload would find the value nowhere.
        // Moving one value cannot qualify unrelated debt already held by this bucket.
        if let Some(sequence) = moved_from.filter(|_| !unknown_before && !moved_claim_left_unknown()) {
            if let Some(mut bucket) = shard.bucket_index.bucket_map.get_mut(&routing_bucket) {
                let claim = bucket.first_dirty_wal_sequence;
                if bucket.dirty() && (claim == 0 || (claim > sequence && !moved_claim_keeps_a_later_one())) {
                    bucket.first_dirty_wal_sequence = sequence;
                }
            }
        }
        // The index no longer names a synthetic slab for this object, so nothing can resolve
        // through its record any more.
        //
        // `None` is the kind, not a default: a string is re-filed under `"string"` with `None`
        // above, so the block it retires is a whole-object block and its folded key is the
        // object id itself.
        shard
            .wal_resident_blocks
            .remove(&super::block_in_wal::wal_resident_key(object_id, None));
        // Retire under the same lock as publication, so it cannot remove a registration
        // installed by a subsequent writer.
        super::block_in_wal::deregister(&self.block_store, shard_id, object_id, None);
        Some(ReleasedResident {
            offset: previous.offset() as u64,
            len: previous.length() as u64,
            slot: routing_bucket,
        })
    }

    /// How many log-resident registrations this shard holds.
    pub(crate) fn registration_count_for_test(&self, shard_id: ShardId) -> usize {
        super::block_in_wal::registration_count(&self.block_store, shard_id)
    }

    /// How many addresses in the served index name a slab that is not a file.
    ///
    /// A synthetic slab id means the bytes are inside a WAL record or in memory, resolvable only
    /// through this process's registry. A checkpoint uploads the slabs the block store HAS, so an
    /// address like this cannot travel: it names a place that does not exist anywhere else.
    pub(crate) fn synthetic_address_count_for_test(&self, shard_id: ShardId) -> usize {
        self.shards.with_state(shard_id, |state| {
            let Some(shard) = state else {
                return 0;
            };
            let mut count = 0usize;
            let mut check = |address: &crate::block_store::ElementEntry| {
                if crate::wal_record::is_wal_resident(address.block_slab_id()) {
                    count += 1;
                }
            };
            for slot in shard.strings().values() {
                check(&slot.address());
            }
            for fields in shard.bucket_index.hashes.values() {
                for address in fields.values() {
                    check(address);
                }
            }
            for series in shard.features().values() {
                for address in series.addresses() {
                    check(address);
                }
            }
            for bucket in shard.bucket_index.bucket_map.values() {
                for block in bucket.block_index.values() {
                    check(&block.address);
                }
            }
            count
        })
    }

    /// How many WAL-resident block locations this shard's index is carrying.
    ///
    /// The point of the map is that it is part of the index rather than process state, so a
    /// test needs to be able to look at it to say anything about that.
    pub(crate) fn wal_resident_block_count(&self, shard_id: ShardId) -> usize {
        self.shards.with_state(shard_id, |state| state.map_or(0, |shard| shard.wal_resident_blocks.len()))
    }

    /// Restore persisted locations one record at a time, including packed-frame field aliases.
    pub(super) fn rehydrate_wal_resident_blocks(&self, shard_id: ShardId) -> Result<(), Status> {
        let Some((unresolved, require_wal)) = self.shards.with_state(shard_id, |state| {
            let shard = state.filter(|shard| !shard.wal_resident_blocks.is_empty())?;
            // A complete checkpoint can carry old placement metadata after its blocks moved to
            // durable slabs. Such an image needs only those slabs, not the source node's WAL.
            // Keep strict record validation whenever any served block still needs that WAL.
            let needs_wal = shard.bucket_index.bucket_map.values().any(|bucket| {
                bucket.block_index.values().any(|block| {
                    crate::wal_record::is_wal_resident(block.address.block_slab_id())
                })
            });
            let require_wal = needs_wal || shard.bucket_index.bucket_map.is_empty();
            let mut unresolved = std::collections::BTreeMap::<u64, Vec<(u64, u64)>>::new();
            for (folded, placement) in &shard.wal_resident_blocks {
                unresolved
                    .entry(placement.log_id)
                    .or_default()
                    .push((*folded, placement.sequence));
            }
            Some((unresolved, require_wal))
        }) else { return Ok(()); };
        // Readonly restore must not acquire lifetime append ownership merely to read.
        // Both restore callers hold the same-ID lifecycle reservation through this step.
        let writable_intent = self.infos.read().expect("info lock poisoned")
            .get(&shard_id).is_some_and(|info| !info.readonly);
        // The records are read in batches, in log-id order: a batch lists the log's segments once
        // and reuses the open file, where a read per value listed them every time (about 100 s for
        // 100,000 values over a 300 MB log). A batch that fails as a whole is read value by value,
        // so an unreadable record is reported exactly as it always was.
        let unresolved: Vec<(u64, Vec<(u64, u64)>)> = unresolved.into_iter().collect();
        for batch in unresolved.chunks(4096) {
            let ids: Vec<u64> = batch.iter().map(|(log_id, _)| *log_id).collect();
            let qualified: Option<Vec<(u64, u64)>> = batch.iter().map(|(log_id, placements)| {
                let sequence = placements.first()?.1;
                (sequence > 0 && placements.iter().all(|(_, other)| *other == sequence))
                    .then_some((*log_id, sequence))
            }).collect();
            let admitted = match qualified.as_deref() {
                Some(requests) => self.wal_store.read_restore_frames_at_log_ids(shard_id, requests, writable_intent),
                None => Ok(None),
            };
            let frames = match match admitted {
                Ok(Some(frames)) => Ok(frames),
                // Cold ownership refusal, an in-flight collector, or a changed/corrupt
                // extent retains the complete old batch and individual-record behavior.
                _ => self.wal_store.read_frames_at_log_ids(shard_id, &ids),
            } {
                Ok(frames) => frames,
                Err(_) => ids
                    .iter()
                    .map(|log_id| self.wal_store.read_frame_at_log_id(shard_id, *log_id).ok().flatten())
                    .collect(),
            };
            for ((log_id, placements), frame) in batch.iter().zip(frames) {
                if !super::block_in_wal::register_from_record(
                    &self.block_store,
                    shard_id,
                    *log_id,
                    frame,
                    placements,
                    &self.wal_store,
                ) {
                    // Fully materialized imports can carry optional placements from
                    // another log domain. Local placements still restore fallbacks
                    // for unreadable real slabs after a partial compaction.
                    if !require_wal {
                        return Ok(());
                    }
                    return Err(Status::error(
                        "wal_resident_block_missing",
                        format!("shard {shard_id} cannot recover WAL-backed block at log id {log_id}"),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn replay_wal_into_shard(
        &self,
        shard_id: ShardId,
        watermark: u64,
    ) -> Result<(), Status> {
        self.replay_wal_into_shard_windowed(shard_id, watermark, WAL_REPLAY_WINDOW_BYTES)
    }

    /// Replay, reading the log in windows of `window_bytes`.
    ///
    /// The size is a parameter rather than only a constant so a test can force MANY windows over
    /// a small log. A boundary that only appears once the log passes four megabytes is a boundary
    /// no test would ever reach, and the rules that make windowing safe -- a batch never split, a
    /// hole in the sequence still refused, the resume point always advancing -- all live at that
    /// boundary.
    pub(crate) fn replay_wal_into_shard_windowed(
        &self,
        shard_id: ShardId,
        watermark: u64,
        window_bytes: u64,
    ) -> Result<(), Status> {
        // See `REPLAY_ENTERED_WITH_SERVING_GATE_SHUT`. Read before any record is applied, so it
        // reports the gate the CALLER left, not one this function could set for itself.
        #[cfg(test)]
        REPLAY_ENTERED_WITH_SERVING_GATE_SHUT.store(
            self.shard_is_recovering(shard_id),
            std::sync::atomic::Ordering::SeqCst,
        );
        // Reuse staging capacity between records, then release it on every exit, including
        // scan errors and refused outcomes. Incoming record blocks are owned separately.
        struct DrainStagedOnExit {
            release_capacity: bool,
        }
        impl Drop for DrainStagedOnExit {
            fn drop(&mut self) {
                #[cfg(test)]
                super::replay_scratch::observe_staging();
                if self.release_capacity {
                    let _ = super::block_in_wal::take_outcomes();
                    let _ = super::block_in_wal::take_staged();
                } else {
                    super::block_in_wal::begin_write();
                }
            }
        }
        let _drain_staged = DrainStagedOnExit { release_capacity: true };

        // A corrupt / unreadable WAL scan is DATA LOSS, not "nothing to replay": swallowing it
        // to Ok(()) would load the shard from the stale base index only, silently discarding
        // the committed WAL tail and defeating the caller's refuse-load-on-DataLoss guard. An
        // absent WAL file is the only "nothing to replay" case, and `scan` already returns an
        // empty vec for it (never an error), so any Err here is a genuine failure -> abort.
        // Start reading past the pieces that hold nothing after the watermark. Reading from the
        // beginning made a restart cost the size of the LOG rather than the size of what was left
        // to replay: every record was read and integrity-checked, and then nearly all of them were
        // dropped by the sequence test below. The answer is conservative -- it never skips a record
        // after the watermark -- so that test still decides what is replayed.
        let start_at = self
            .wal_store
            .replay_start_after_sequence(shard_id, watermark)
            .unwrap_or_else(|_| crate::wal::ReplayPosition::at_start_of_log());

        // Replay config-driven eviction (feature_max_size trims) with the config that was
        // effective at each record's WAL frontier. An entry stamped `after_seq` is effective for
        // records with sequence > after_seq, so before executing a record we apply every
        // not-yet-applied config entry with `after_seq < record.sequence`. This re-derives the
        // exact historical trim -- no resurrection (default config would skip the trim) and no
        // over-trim/loss (the latest config applied to an older record). Runs in every barrier
        // mode now that the config-log is persisted unconditionally; empty (and inert) for a
        // shard that never had a config change logged.
        let config_log: Vec<ConfigLogEntry> = self.config_log_entries(shard_id);
        let mut config_cursor = 0usize;

        let _guard = WalReplayGuard::enter();
        let replay_range = self.shard_routing_range(shard_id);
        // What the load folded from bucket dump records: an outcome for a key a folded record NAMED,
        // at or below that record's dumped sequence, is already in the index and is passed over. A
        // key no record named is replayed, whatever its bucket was stamped with. Registration, the
        // config cursor and the continuity check still see every record.
        let bucket_dumped = super::persistence::take_bucket_dumped_at_load(shard_id);
        let bucket_of = self.routing_bucket_resolver(shard_id);
        let mut expected = watermark.saturating_add(1);
        let mut replayed_through = watermark;
        let mut wal_resident_updates = HashMap::<u64, crate::engine::state::WalResidentBlock>::new();
        let mut replayed_any = false;
        let mut materialized_replay_blocks = false;

        // The log is read in BOUNDED WINDOWS rather than all at once. An unbounded scan decoded
        // every un-replayed record -- each carrying its staged block -- into one vector before
        // applying any of them, so recovery peaked at roughly twice the shard's steady footprint
        // and that peak grew with the length of the log still to replay.
        //
        // The walk hands back where it stopped, so each window resumes exactly where the last ran
        // out of budget. Only the FIRST window verifies the log's tail: that walk costs the whole
        // file, and repeating it per window would trade a memory problem for a quadratic one.
        let mut window_start = start_at;
        let mut verify_tail = true;
        // Records held back because an atomic batch must not be split across windows; see below.
        let mut carried: Vec<WriteAheadLogRecord> = Vec::new();
        let mut carried_log_ids: std::collections::HashMap<u64, u64> =
            std::collections::HashMap::new();
        loop {
            // A corrupt / unreadable WAL scan is DATA LOSS, not "nothing to replay": swallowing it
            // to Ok(()) would load the shard from the stale base index only, silently discarding
            // the committed WAL tail and defeating the caller's refuse-load-on-DataLoss guard. An
            // absent WAL file is the only "nothing to replay" case, and the walk already returns
            // an empty vec for it (never an error), so any Err here is a genuine failure -> abort.
            //
            // `scan_decoded_window`, not `scan`: the walk decodes every record to verify it, and
            // asking for the bytes instead threw that away and decoded the window a second time.
            let (scanned, more_to_come, resume_at) = match self.wal_store.scan_decoded_window(
                shard_id,
                window_start,
                window_bytes,
                verify_tail,
            ) {
                Ok(window) => window,
                Err(err) => {
                    // A record that will not decode is corruption and says so; anything else is an
                    // ordinary scan failure. The decode moved into the walk, so this is where that
                    // distinction has to be drawn now -- losing it would report a bit-flip as an
                    // I/O problem, which sends an operator looking in the wrong place.
                    let code = match err {
                        crate::wal::WriteAheadLogError::Corruption(_) => "wal_record_corruption",
                        _ => "wal_scan_failed",
                    };
                    return Err(Status::error(
                        code,
                        format!(
                            "WAL scan failed during recovery for shard {shard_id}; refusing load rather than serving a truncated prefix: {err}"
                        ),
                    ));
                }
            };
            verify_tail = false;

            // The walk above decoded and integrity-checked every record and PROPAGATED a failure
            // rather than dropping it via `.ok()`, which would silently truncate the replayed
            // tail. What is left here is choosing which of those records to replay.
            //
            // Where each record physically lives. The scan hands this back and replay used to drop
            // it (`for (_, line)`), which is why the registration below could not be done at all.
            let mut pending: Vec<WriteAheadLogRecord> = std::mem::take(&mut carried);
            let mut log_id_by_sequence: std::collections::HashMap<u64, u64> =
                std::mem::take(&mut carried_log_ids);
            let mut scanned_any = false;
            for (log_id, record) in scanned {
                scanned_any = true;
                // Before the branch, deliberately. Counting inside either arm would leave the
                // other arm's records uncounted, and the whole point of this pair is the
                // RELATION between the two -- how much of what the walk decoded is thrown away.
                #[cfg(test)]
                restore_phase_probe::record_decoded(record.sequence <= watermark);
                if record.sequence > watermark {
                    log_id_by_sequence.insert(record.sequence, log_id);
                    pending.push(record);
                }
            }
            pending.sort_by_key(|record| record.sequence);

            if more_to_come {
                // A batch is applied all-or-nothing, and whether its final record is present can
                // only be told once the whole run is in hand -- so a trailing run sharing one
                // batch id is deferred to the next window rather than judged at a boundary the
                // log did not put there. That is what keeps the rule below reading only the TRUE
                // tail, which is the only place an incomplete batch can be.
                carried = split_off_trailing_batch_run(&mut pending);
                for record in &carried {
                    if let Some(log_id) = log_id_by_sequence.remove(&record.sequence) {
                        carried_log_ids.insert(record.sequence, log_id);
                    }
                }
            } else {
                // Drop a trailing atomic batch that never reached its durability barrier. A batch
                // is written as N contiguously-sequenced records sharing one batch_id, buffered,
                // then made durable by a SINGLE barrier; a crash before that barrier can leave a
                // partial suffix on disk. Because the engine assigns the batch a contiguous
                // sequence block and serializes writes, an incomplete batch is always the WAL
                // tail, so truncating it preserves strict sequence continuity for everything
                // before it -- and guarantees the batch is applied all-or-nothing (never a
                // double-applied durable prefix on retry).
                truncate_trailing_incomplete_batch(&mut pending);
            }

            // Nothing read and nothing held back: the log has no more to give.
            if !scanned_any && pending.is_empty() && carried.is_empty() {
                break;
            }
            if !pending.is_empty() {
                replayed_any = true;
            }
            #[cfg(test)]
            super::replay_scratch::observe_window(pending.len());
            for record in pending {
                let _record_staging = DrainStagedOnExit { release_capacity: false };
                // Strict sequence continuity, matching the WAL replay, which
                // returns DataLoss and aborts Load on a hole in the retained WAL. A hole means
                // a WAL record was lost (partial-GC crash / corruption); refuse the load
                // rather than silently serve a truncated prefix.
                if record.sequence != expected {
                    return Err(Status::error(
                        "wal_replay_sequence_gap",
                        format!(
                            "WAL replay hole during recovery: expected sequence {expected}, found {}",
                            record.sequence
                        ),
                    ));
                }
                while config_cursor < config_log.len()
                    && config_log[config_cursor].after_seq < record.sequence
                {
                    self.configs.insert(shard_id, Arc::new(config_log[config_cursor].config.clone()));
                    config_cursor += 1;
                }
                // A block whose only durable copy is INSIDE this record is addressable only if
                // something says where it lives. The write path registered exactly that when it
                // appended; replay registered nothing, so recovery installed outcomes naming blocks
                // the successor could not resolve -- and a read for one of them answered None. Not
                // an error, not an empty shard: a durably acknowledged write reported as absent,
                // which is the quietest way a store can lose data. Registering here, where the log
                // id is still in hand, makes a replayed record as addressable as a written one.
                let deferred_hash_log = (!record.staged_blocks.is_empty() && !record.outcomes.is_empty()
                    && record.outcomes.iter().all(|item| item.kind == "hash" || item.resolved_address().is_none()))
                    .then(|| log_id_by_sequence.get(&record.sequence).copied()).flatten();
                if !record.staged_blocks.is_empty() && deferred_hash_log.is_none() {
                    if let Some(&log_id) = log_id_by_sequence.get(&record.sequence) {
                        let locations = super::block_in_wal::register_record_with_outcomes(
                            &self.block_store,
                            shard_id,
                            &record.staged_blocks,
                            &record.outcomes,
                            log_id,
                            record.sequence,
                            &self.wal_store,
                        );
                        // The same fact written where it survives this process, so a later reload
                        // rehydrates it instead of rediscovering that it cannot.
                        wal_resident_updates.extend(locations.into_iter().map(|folded| {
                            (
                                // The record says which element each block is, so replay files one
                                // entry PER BLOCK. Keyed on the object alone, a record carrying
                                // several elements of one key would file one entry and the blocks
                                // that lost would be unreachable after the next reload.
                                folded,
                                crate::engine::state::WalResidentBlock {
                                    log_id,
                                    sequence: record.sequence,
                                },
                            )
                        }));
                        #[cfg(test)]
                        super::replay_scratch::observe_placements(
                            wal_resident_updates.len(), wal_resident_updates.capacity(),
                        );
                    }
                }
                // A record that says what its write DID is installed, not re-executed. Re-executing
                // reproduces state only if everything that influenced the original execution is
                // reproduced with it -- which is why the two lines below this exist at all.
                //
                // The fallback is not a nicety. A record carrying no outcomes is replayed as a
                // command exactly as before, so a kind that records nothing recovers correctly
                // instead of silently recovering as nothing. The command cannot be dropped from the
                // record until no accepted write can produce an empty one.
                if !record.outcomes.is_empty() {
                    let (keys, unknown) = self.shards.with_state(shard_id, |state| {
                        let shard = state.ok_or_else(|| Status::error(
                            "shard_not_loaded", "replaying shard disappeared"))?;
                        let mut keys = std::collections::BTreeSet::new();
                        for item in &record.outcomes {
                            keys.insert(item.object_key.clone());
                            if item.kind == "object" {
                                // Capture actual families before a whole-object removal erases them.
                                // Do not create pending owners for nonexistent family expansions.
                                for key in super::associated_record_keys(&item.object_key) {
                                    if super::record_exists_exact(shard, &key)
                                        || shard.expires_at_ms().contains_key(key.as_str())
                                    {
                                        keys.insert(key);
                                    }
                                }
                            }
                        }
                        let unknown = replay_unknown_owner_claims(shard, keys.iter().map(String::as_str), replay_range);
                        Ok::<_, Status>((keys, unknown))
                    })?;
                    let bindings = super::block_in_wal::outcome_block_bindings(&record.outcomes, &record.staged_blocks);
                    for item in &record.outcomes {
                        if bucket_dumped
                            .reflected_through(item.object_key.as_str(), &bucket_of)
                            .is_some_and(|folded| folded >= record.sequence)
                        {
                            #[cfg(test)]
                            super::persistence::BUCKET_REPLAY_SKIPPED
                                .with(|skipped| skipped.set(skipped.get() + 1));
                            continue;
                        }
                        let address = item.resolved_address();
                        let bound_block = address.as_ref()
                            .and_then(|address| bindings.get(&(item.object_id, super::live_block_key(address))))
                            .map(|index| &record.staged_blocks[*index]);
                        let selected = bound_block.map(std::slice::from_ref)
                            .unwrap_or(&record.staged_blocks);
                        // Without Index authority the physical namespace rejects appends.
                        // Keep the recorded address and its existing WAL binding in that case.
                        let remapped = match (address, bound_block) {
                            (Some(address), Some(block))
                                if item.kind == "string"
                                    && !crate::wal_record::is_wal_resident(address.block_slab_id())
                                    && self.block_store.admits_owned_writers()
                                    && !self.block_store.read(&address)
                                        .is_ok_and(|bytes| bytes.as_slice() == block.bytes.as_slice()) =>
                            {
                                // A later replayed command can reuse a missing physical address.
                                // Install the carried value at an address owned by this replay.
                                let replacement = self.block_store.append_block_of_object_for_shard(
                                    shard_id, &block.bytes, Some(item.object_id), Some(item.routing_bucket), 0,
                                ).map_err(|err| Status::error(
                                    "wal_replay_materialization_failed",
                                    format!("could not restore carried string at sequence {}: {err}", record.sequence),
                                ))?;
                                materialized_replay_blocks = true;
                                let mut remapped = item.clone();
                                remapped.address = Some(replacement);
                                Some(remapped)
                            }
                            _ => None,
                        };
                        let item = remapped.as_ref().unwrap_or(item);
                        if !self.apply_outcome_item(shard_id, item, selected) {
                            // Say which precondition was unmet. `apply_outcome_item` answers with a
                            // bool from eighteen different places, so the caller was reporting that
                            // an outcome would not install and never which part of it was missing --
                            // and this refusal FAILS THE LOAD, so it is the last thing anyone sees.
                            // Nearly every arm needs a resolved address and, for the keyed kinds, a
                            // element name; those two are what the caller can check for itself.
                            //
                            // The element name VALUE is deliberately not printed: for a zset it is the
                            // member, which is caller data. Present-or-missing and its length localise
                            // the failure without putting a record key into an error string.
                            let element_name = match item.element_name.as_deref() {
                                None => "missing".to_string(),
                                Some(value) => format!("present, {} chars", value.len()),
                            };
                            // AND WHETHER THE BLOCK NAMES ITS OWN ELEMENTS, which is the term that
                            // was missing from this message and is now the one the hash arm
                            // actually fails on. A message naming only the element name sent the next
                            // reader to look at a field the arm no longer asks for -- the shape
                            // this file documents elsewhere as a gate whose output is not the thing
                            // it measured.
                            //
                            // RESOLVED A SECOND TIME, DELIBERATELY. It costs a block read on a path
                            // that is about to refuse the whole load, and the alternative is
                            // threading a diagnostic out of eighteen `false` returns.
                            let block = self
                                .elements_the_outcome_block_holds(item, &record.staged_blocks)
                                .why()
                                .to_string();
                            return Err(Status::error(
                                "wal_replay_outcome_refused",
                                format!(
                                    "WAL replay could not install a recorded {} outcome at sequence {}; refusing load rather than serving a shard missing it (address {}, block {}, element name {})",
                                    item.kind,
                                    record.sequence,
                                    if item.resolved_address().is_some() { "resolved" } else { "UNRESOLVED" },
                                    block,
                                    element_name
                                ),
                            ));
                        }
                    }
                    if let Some(log_id) = deferred_hash_log {
                        self.shards.with_state_mut(shard_id, |state| {
                            let shard = state.ok_or_else(|| Status::error(
                                "shard_not_loaded", "replaying shard disappeared before frame publication"))?;
                            for (folded, placement) in wal_resident_updates.drain() {
                                shard.wal_resident_blocks.insert(folded, placement);
                            }
                            let locations = super::block_in_wal::register_shared_hash_record(
                                &self.block_store, shard_id, &record.staged_blocks, &record.outcomes,
                                log_id, record.sequence, &self.wal_store, &[], shard,
                            );
                            #[cfg(test)]
                            super::replay_scratch::observe_placements(locations.len(), locations.capacity());
                            for folded in locations {
                                shard.wal_resident_blocks.insert(folded, crate::engine::state::WalResidentBlock {
                                    log_id, sequence: record.sequence,
                                });
                            }
                            Ok::<(), Status>(())
                        })?;
                    }
                    self.shards.with_state_mut(shard_id, |state| {
                        let shard = state.ok_or_else(|| Status::error(
                            "shard_not_loaded", "replaying shard disappeared before debt publication"))?;
                        let set_additions = record.outcomes.iter().all(|item| item.kind == "set" && !item.deleted);
                        note_replayed_owner_claims(
                            shard, keys.iter().map(String::as_str), replay_range,
                            &unknown, record.sequence, set_additions,
                        );
                        Ok::<(), Status>(())
                    })?;
                    self.replay_installs.fetch_add(
                        record.outcomes.len() as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                    replayed_through = record.sequence;
                    expected = expected.saturating_add(1);
                    continue;
                }
                // Resolve TTL deadlines / event times against the LEADER's timestamp
                // captured when this record was written, not the (later) restart clock, so
                // recovery reconstructs the identical absolute deadlines the leader logged
                // (resolve-then-log) instead of extending every recently-SETEX'd key.
                //
                // A ZERO STAMP IS NOT AN INSTANT, it is a record that never carried one, and it
                // gets the same reading here that `ReplayClockGuard::enter` gives it on the
                // raft-apply path: leave the live clock in charge. Passing the zero through
                // pinned this thread's clock to the epoch, and the deadline every relative TTL
                // in that record resolved to was then `ttl_ms` past 1970 -- already expired, so
                // a durably acknowledged write came back from recovery absent. The zero is
                // reachable rather than theoretical: protobuf is the only WAL encoder and its
                // decoder copies this field verbatim, so an absent `timestamp_ms` arrives as 0
                // while `version`, the field beside it, is normalized for exactly this case.
                set_replay_clock_ms(
                    record
                        .metadata
                        .as_ref()
                        .map(|meta| meta.timestamp_ms)
                        .filter(|stamp| *stamp > 0),
                );
                // Neither results nor an operation. Refusing is the only honest answer: replaying it
                // as nothing would serve a shard missing a durable write and report success.
                let Some(command) = record.command else {
                    return Err(Status::error(
                        "wal_replay_record_empty",
                        format!(
                            "WAL record at sequence {} carries neither results nor an operation; refusing load rather than skipping a durable write",
                            record.sequence
                        ),
                    ));
                };
                let mut keys = super::command_validation::command_object_keys(&command);
                if keys.is_empty() {
                    // A legacy read can have been logged for lazy expiry of its exact key.
                    if let Some(key) = super::command_validation::command_read_key(&command) {
                        keys = super::command_validation::CommandObjectKeys::One(key.to_owned());
                    }
                }
                let unknown = self.shards.with_state(shard_id, |state| {
                    state.map(|shard| replay_unknown_owner_claims(shard, keys.iter().map(String::as_str), replay_range))
                        .ok_or_else(|| Status::error("shard_not_loaded", "replaying shard disappeared"))
                })?;
                // An operation-only record has no carried block or placement to install.
                // Write its reconstructed bytes to a slab so the next checkpoint can name them.
                let response = self.execute_with_storage_override(
                    ExecuteRequest { shard_id, command },
                    Some(false),
                    Vec::new(),
                    false,
                );
                if !response.status.ok {
                    return Err(Status::error(
                        "wal_replay_failed",
                        format!("WAL replay command at sequence {} failed", record.sequence),
                    ));
                }
                materialized_replay_blocks = true;
                self.shards.with_state_mut(shard_id, |state| {
                    let shard = state.ok_or_else(|| Status::error(
                        "shard_not_loaded", "replaying shard disappeared before debt publication"))?;
                    note_replayed_owner_claims(shard, keys.iter().map(String::as_str), replay_range, &unknown, record.sequence, false);
                    Ok::<(), Status>(())
                })?;
                replayed_through = record.sequence;
                expected = expected.saturating_add(1);
            }

            // Publish placement metadata after each applied window. Repeated writes within
            // the window retain only their latest location; none of this advances a durable
            // replay frontier or publishes an index before the entire replay succeeds.
            if !wal_resident_updates.is_empty() {
                self.shards.with_state_mut(shard_id, |state| {
                    if let Some(shard) = state {
                        for (object_id, placement) in wal_resident_updates.drain() {
                            shard.wal_resident_blocks.insert(object_id, placement);
                        }
                    }
                });
            }
            if !more_to_come {
                break;
            }
            // A window that did not advance would spin. The walk only reports more to come after
            // refusing a record for budget, and it always yields at least one record, so its
            // resume point is past this window's start -- refusing to assume that is cheaper than
            // a recovery that hangs.
            if scanned_any && resume_at.log_id() <= window_start.log_id() {
                let stalled_at = window_start.log_id();
                return Err(Status::error(
                    "wal_replay_window_stalled",
                    format!(
                        "WAL replay made no progress past log id {stalled_at} for shard {shard_id}; refusing load rather than reading the same window forever"
                    ),
                ));
            }
            window_start = resume_at;
        }
        #[cfg(test)]
        restore_phase_probe::mark("wal_replay");
        if !replayed_any {
            // Nothing to fold. Closed anyway, so the phases still account for the whole
            // restore on a load that had no tail to replay.
            #[cfg(test)]
            restore_phase_probe::mark("index_fold");
            return Ok(());
        }
        // Restore the latest config for post-recovery client writes: any config entries stamped
        // at/after the last replayed sequence (future-effective changes) were intentionally not
        // applied above.
        while config_cursor < config_log.len() {
            self.configs.insert(shard_id, Arc::new(config_log[config_cursor].config.clone()));
            config_cursor += 1;
        }

        if replayed_through > watermark {
            #[cfg(test)]
            if let Some(hook) = BEFORE_CHECKED_REPLAY_REBUILD.with(|slot| slot.borrow_mut().take()) {
                hook(self, shard_id);
            }
            // Physical appends can defer their data barrier. Complete it before
            // publishing an image whose frontier skips the records they came from.
            if materialized_replay_blocks {
                self.block_store.sync_durable().map_err(|err| Status::error(
                    "wal_replay_materialization_failed",
                    format!("could not commit materialized replay blocks: {err}"),
                ))?;
            }
            // Only the uncaptured tail beyond the reconstructed delta anchor reaches here
            // (e.g. async writes, which do not append index-log deltas). The delta path's
            // sync writes were already folded at their original addresses in load_index, so
            // this reconstruct handles just the replayed tail.
            // Read OUTSIDE the shards write lock. `shard_routing_range` takes `infos.read()`,
            // copies the two numbers out and drops the guard before it returns, so no path ever
            // HOLDS one of these locks while acquiring the other -- which is what makes the order
            // a non-question rather than a convention to keep. Taken here rather than inside the
            // block below so that stays true by construction.
            let (start_routing_bucket, end_routing_bucket) = self.shard_routing_range(shard_id);
            let index_bytes = self.shards.with_state_mut(shard_id, |state| -> Result<Option<Vec<u8>>, Status> {
                #[cfg(test)]
                restore_phase_probe::lock_held_begin();
                match state {
                    Some(shard) => {
                        // The per-command model-map -> bucket-index promotion and
                        // first-index rebuild were deferred for every replayed command
                        // (defer_bucket_index_reconstruct() is true under the WalReplayGuard),
                        // which is what turns an O(n^2) reload into O(n). Fold every
                        // replayed record into the bucket index ONCE here, mirroring
                        // flush_shard_index()'s reconstruct-once pass, so serving reads see
                        // the replayed records and the persisted index reflects them.
                        if try_promote_model_maps_to_bucket_index_authority(
                            shard_id,
                            shard,
                            start_routing_bucket,
                            end_routing_bucket,
                        ).map_err(|error| error.into_status())? {
                            reconcile_secondary_views_from_bucket_index(
                                &self.block_store,
                                shard
                            );
                        }
                        try_rebuild_bucket_first_index(
                            shard_id,
                            shard,
                            start_routing_bucket,
                            end_routing_bucket,
                        ).map_err(|error| error.into_status())?;
                        refresh_bucket_runtime_flags(shard);
                        shard.applied_wal_sequence = Some(replayed_through);
                        Ok(Some(serialize_index(shard)))
                    }
                    None => Ok(None),
                }
            });
            #[cfg(test)]
            restore_phase_probe::lock_held_end();
            let index_bytes = index_bytes?;
            if let Some(index_bytes) = index_bytes {
                // Discarding this result is safe, and the reason is not local, so: nothing here
                // truncates the WAL. `shard.applied_wal_sequence` was advanced in MEMORY a few
                // lines up, but WAL reclaim does not read it -- `storage_wal_reclaim_plan` takes
                // its floor from each bucket's `first_dirty_wal_sequence` and from the durable
                // dump manifests. So a failed persist leaves the older anchor on disk with every
                // record it covers still in the WAL, and the next load simply replays from that
                // older anchor and re-derives the same blocks. Replaying more than necessary is
                // the safe direction here; the tail is applied exactly once from whatever anchor
                // is found.
                //
                // What would make it unsafe is a WAL truncation keyed on the in-memory anchor.
                // If one is ever added, this result has to be handled.
                let _ = self.persist_index_bytes(shard_id, &index_bytes);
                #[cfg(test)]
                restore_phase_probe::after_engine_lock();
            }
        }
        #[cfg(test)]
        restore_phase_probe::mark("index_fold");
        Ok(())
    }

    pub fn unload_shard(&self, shard_id: ShardId) {
        let _ = self.unload_shard_with(UnloadShardRequest { shard_id });
    }

    pub fn unload_shard_with(&self, request: UnloadShardRequest) -> UnloadShardResponse {
        self.unload_shard_with_hooks(request, || {}, || {})
    }

    fn unload_shard_with_hooks(
        &self, request: UnloadShardRequest, after_flush: impl FnOnce(), before_drain: impl FnOnce(),
    ) -> UnloadShardResponse {
        let slot = self.pass_slot(request.shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        if !self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&request.shard_id)
            .map(|info| info.loaded)
            .unwrap_or(false)
        {
            return UnloadShardResponse {
                status: Status::error("shard_not_found", "shard is not loaded"),
            };
        }
        // The per-write base rewrite is deferred, so unload materializes the current
        // in-memory index to disk before the shard leaves memory. This keeps a later cold
        // load (and any consumer that reads shard-{id}.index.json directly) on a current
        // base. The index-log is bounded separately by the storage-manager's consumer-aware
        // index GC, so unload does not truncate it here.
        self.flush_shard_index(request.shard_id);
        after_flush();
        self.retire_loaded_shard_reserved(request.shard_id, before_drain);
        UnloadShardResponse { status: Status::ok() }
    }

    /// The caller holds the same-ID pass reservation through side cleanup.
    fn retire_loaded_shard_reserved(&self, shard_id: ShardId, before_drain: impl FnOnce()) {
        let Some(handle) = self.shards.handle(shard_id) else { return; };
        let Some(closing) = handle.with_write(|state| {
            state?;
            if let Some(info) = self.infos.write().expect("info lock poisoned").get_mut(&shard_id) {
                info.recovering = true;
            }
            Some(self.checkpoint_publications.begin_close(shard_id))
        }) else { return; };

        before_drain();
        let drained = closing.drain();
        assert!(self.checkpoint_publications.is_current_close(&drained));
        let retired = self.shards.retire_if_current(&handle)
            .expect("reserved shard changed during close");
        let scrape_cache = self.detach_scrape_bucket_summaries(&handle);
        let unpublished = self.unpublished_compaction_slabs.write()
            .expect("unpublished compaction lock poisoned").remove(&shard_id);
        self.infos.write().expect("info lock poisoned").remove(&shard_id);
        self.configs.remove(shard_id);
        self.cache.remove_shard(shard_id);
        self.admissions.write().expect("admission lock poisoned").remove(&AdmissionScope::Shard(shard_id));
        block_in_wal::clear_shard(&self.block_store, shard_id);
        assert!(self.checkpoint_publications.finish_close(drained));
        drop((retired, unpublished, scrape_cache));
    }

    pub fn reload_shard_with(&self, request: LoadShardRequest) -> LoadShardResponse {
        self.reload_shard_with_shared_install(request, || Ok(()), |()| Ok(()), || Ok(()))
    }

    pub(crate) fn reload_shard_with_shared_install<T>(
        &self,
        request: LoadShardRequest,
        install: impl FnOnce() -> Result<T, Status>,
        replay_tail: impl FnOnce(T) -> Result<(), Status>,
        validate_loaded: impl FnOnce() -> Result<(), Status>,
    ) -> LoadShardResponse {
        let slot = self.pass_slot(request.shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        let existing = self
            .infos
            .read()
            .expect("info lock poisoned")
            .get(&request.shard_id)
            .cloned();
        let Some(existing) = existing else {
            self.wal_store.mark_block_retention_floor_unknown(request.shard_id);
            return self.load_shard_with_shared_tail_reserved(request, install, replay_tail);
        };
        if request.load_version < existing.load_version {
            return LoadShardResponse {
                status: Status::error(
                    "stale_load_version",
                    format!(
                        "reload version {} is older than loaded version {}",
                        request.load_version, existing.load_version
                    ),
                ),
            };
        }
        let Some(owner) = self.shards.handle(request.shard_id) else {
            return LoadShardResponse {
                status: Status::error("shard_not_found", "shard owner is not loaded"),
            };
        };
        if let Err(status) = validate_loaded() {
            return LoadShardResponse { status };
        }
        let range_changed = (request.start_routing_bucket, request.end_routing_bucket)
            != (existing.start_routing_bucket, existing.end_routing_bucket);
        let replacement = ShardInfo {
            shard_id: request.shard_id,
            loaded: true,
            table_name: request.table_name,
            shard_uri: request.shard_uri,
            start_routing_bucket: request.start_routing_bucket,
            end_routing_bucket: request.end_routing_bucket,
            readonly: request.readonly,
            load_version: request.load_version,
            local_node_id: request.local_node_id,
            membership_version: existing.membership_version,
            replica_membership_version: existing.replica_membership_version,
            membership_valid: existing.membership_valid,
            replica_node_ids: existing.replica_node_ids,
            leader_node_id: existing.leader_node_id,
            // Metadata reload cannot certify a recovery that has not completed.
            recovering: existing.recovering,
        };
        let replace_metadata = || {
            let mut infos = self.infos.write().expect("info lock poisoned");
            let scrape_cache = self.detach_scrape_bucket_summaries(&owner);
            let previous = infos.insert(request.shard_id, replacement);
            (previous, scrape_cache)
        };
        let displaced = if range_changed {
            // Fence the old physical ownership before publishing a different range.
            self.shards.with_handle_state_mut(&owner, |state| {
                state.map(|shard| {
                    shard.source_owner_range = None;
                    replace_metadata()
                })
            })
        } else {
            // The lifecycle slot pins the owner, and the unchanged range leaves its
            // physical filing and authority intact. Invalidate any parked scrape.
            Some(replace_metadata())
        };
        if displaced.is_none() {
            return LoadShardResponse {
                status: Status::error("shard_not_found", "shard owner was retired"),
            };
        }
        drop(displaced);
        LoadShardResponse {
            status: Status::ok(),
        }
    }

    /// Is this shard inside its recovery window -- published, but with WAL replay still to run
    /// (or still running)?
    ///
    /// The bucket index is half-reconstructed for the whole of that window, so anything that
    /// derives a LIVE SET from it sees a set that is missing everything still waiting in the
    /// log. Reclaim is the dangerous reader: a slab whose only referents have not been replayed
    /// yet reads as dead, and reclaim is irreversible.
    ///
    /// This is the same signal the storage-manager cycle gates on, and it is deliberately
    /// path-independent: the synchronous load path calls load_shard_with directly and never
    /// registers in running_shards, so the shard info row is the only place the recovery window
    /// is visible from outside the engine. Callers outside this module could not read it at all
    /// before this accessor existed, which is why the reclaim entry point went unguarded.
    pub fn shard_is_recovering(&self, shard_id: ShardId) -> bool {
        self.infos
            .read()
            .expect("info lock poisoned")
            .get(&shard_id)
            .map(|info| info.recovering)
            .unwrap_or(false)
    }

    /// Test-only: run the publish phase of `load_shard_with` (install newer manifest, load
    /// the served-index base, publish the shard as `recovering: true`) but STOP before WAL
    /// replay, leaving the shard parked in the recovery window. Returns the WAL replay
    /// watermark to hand to `test_finish_recovery`. Reuses the exact real recovery helpers so
    /// the observed gate behaviour matches production; it only splits the single synchronous
    /// `load_shard_with` into two steps a single-threaded test can observe between.
    #[cfg(test)]
    pub(crate) fn test_publish_recovering_shard(&self, shard_id: ShardId) -> u64 {
        let slot = self.pass_slot(shard_id);
        let _lifecycle = slot.lock().expect("compaction pass lock poisoned");
        let prepare_catalog = |catalog: Option<&crate::index_log::MetaItem>,
                               offsets: &std::collections::BTreeMap<u64, u64>| {
            let slabs = catalog.map(|meta| meta.slabs.as_slice()).unwrap_or(&[]);
            self.block_store.adopt_shard_slabs_with_index_cuts(shard_id, slabs, offsets).map(|_| ()).map_err(|error| {
                Status::error("slab_catalog_refused", format!(
                    "shard {shard_id} cannot adopt the slabs its meta lists: {error}",
                ))
            })
        };
        let (loaded, replay_watermark, _catalog, _wal_proof) = self
            .load_durable_index_with_prepared_catalog(
                shard_id, self.eager_cache_warm(), prepare_catalog,
            )
            .expect("durable recovery base should load in test");
        let mut state = loaded.unwrap_or_default();
        promote_model_maps_to_bucket_index_authority(shard_id, &mut state, 0, u32::MAX);
        crate::engine::storage_bucket_internals::seed_block_slab_live(&mut state);
        self.infos.write().expect("info lock poisoned").insert(
            shard_id,
            ShardInfo {
                shard_id,
                loaded: true,
                table_name: String::new(),
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                load_version: 0,
                local_node_id: None,
                membership_version: 0,
                replica_membership_version: 0,
                membership_valid: true,
                replica_node_ids: Vec::new(),
                leader_node_id: None,
                recovering: true,
            },
        );
        self.install_shard_state(shard_id, state);
        self.configs.ensure(shard_id);
        self.admissions
            .write()
            .expect("admission lock poisoned")
            .entry(AdmissionScope::Shard(shard_id))
            .or_default();
        replay_watermark
    }

    /// Test-only: finish the recovery started by `test_publish_recovering_shard` by running
    /// the real WAL replay and then clearing the `recovering` gate, exactly as
    /// `load_shard_with`'s tail does.
    #[cfg(test)]
    pub(crate) fn test_finish_recovery(&self, shard_id: ShardId, watermark: u64) {
        self.rehydrate_wal_resident_blocks(shard_id)
            .expect("resident recovery bindings should load in test");
        self.replay_wal_into_shard(shard_id, watermark)
            .expect("wal replay should succeed in test");
        self.wal_store.seed_undumped_from_sequence(shard_id, watermark);
        if let Some(info) = self
            .infos
            .write()
            .expect("info lock poisoned")
            .get_mut(&shard_id)
        {
            info.recovering = false;
        }
    }
}

/// Truncate a trailing atomic batch that is missing its commit marker.
///
/// `pending` is the sorted, contiguous WAL tail about to be replayed. The last record is
/// inspected: if it carries batch framing (`batch_id` + `batch_size`) and the batch is not fully
/// present -- fewer than `batch_size` records for that id, or the terminal `batch_index ==
/// batch_size` commit marker is absent -- every record of that trailing batch is dropped. A
/// complete batch (all records present, commit marker last) is kept; a non-batch tail record is
/// left untouched. Interior batches are always complete (an incomplete batch can only be the
/// crash tail), so this never opens a hole before a surviving record.
/// How much of the log one replay window reads.
///
/// A window holds its records DECODED, which measured about three times what they occupy on disk,
/// so this is not the memory a window takes -- it is roughly a third of it.
///
/// Measured on a 40,000-record store whose log was 5.25 MB, recovering the whole of it: reading
/// the log in one piece peaked at 354.6 MB, and windows of 512 KB and 64 KB both peaked at 338,
/// so the saving saturates once the window is well under the log. Recovery took 25.0 s unwindowed
/// and 24.3 s either way, so the repeated walk costs nothing measurable here. Four megabytes was
/// the first value tried and saved NOTHING on that log, which is the trap this note exists for:
/// a window only helps while it is small against the log it is reading.
const WAL_REPLAY_WINDOW_BYTES: u64 = 512 * 1024;

/// Remove and return the trailing run of records sharing the last record's batch id.
///
/// Used at a WINDOW boundary, where the log has more to give: a batch that might continue into
/// the next window is held back whole rather than judged here. A record that carries no batch id
/// is complete on its own, so nothing is held back for it.
///
/// This is what lets `truncate_trailing_incomplete_batch` keep its meaning once replay reads the
/// log in pieces -- it only ever sees the true tail, and an incomplete batch can only be there.
fn split_off_trailing_batch_run(
    pending: &mut Vec<WriteAheadLogRecord>,
) -> Vec<WriteAheadLogRecord> {
    let Some(last) = pending.last() else {
        return Vec::new();
    };
    let Some(batch_id) = last.metadata.as_ref().and_then(|meta| meta.batch_id) else {
        return Vec::new();
    };
    let mut first_index = pending.len();
    for (index, record) in pending.iter().enumerate().rev() {
        if record.metadata.as_ref().and_then(|meta| meta.batch_id) != Some(batch_id) {
            break;
        }
        first_index = index;
    }
    pending.split_off(first_index)
}

fn truncate_trailing_incomplete_batch(pending: &mut Vec<WriteAheadLogRecord>) {
    let Some(last) = pending.last() else {
        return;
    };
    let Some((batch_id, batch_size)) = last
        .metadata
        .as_ref()
        .and_then(|meta| meta.batch_id.zip(meta.batch_size))
    else {
        return;
    };
    // Walk back over the contiguous run of records sharing this batch id.
    let mut first_index = pending.len();
    let mut count = 0u32;
    let mut commit_marker_present = false;
    for (index, record) in pending.iter().enumerate().rev() {
        let record_batch = record.metadata.as_ref().and_then(|meta| meta.batch_id);
        if record_batch != Some(batch_id) {
            break;
        }
        first_index = index;
        count = count.saturating_add(1);
        if record
            .metadata
            .as_ref()
            .and_then(|meta| meta.batch_index)
            == Some(batch_size)
        {
            commit_marker_present = true;
        }
    }
    if count < batch_size || !commit_marker_present {
        pending.truncate(first_index);
    }
}

#[cfg(test)]
mod replay_window_tests {
    use super::{split_off_trailing_batch_run, WAL_REPLAY_WINDOW_BYTES};
    use crate::types::Command;
    use crate::wal::{WriteAheadLogRecord, WriteAheadLogRecordMetadata};

    fn rec(seq: u64, batch: Option<(u64, u32, u32)>) -> WriteAheadLogRecord {
        WriteAheadLogRecord {
            shard_id: 1,
            sequence: seq,
            command: Some(Command::StringSet {
                key: format!("k{seq}"),
                value: Vec::new(),
            }),
            metadata: Some(WriteAheadLogRecordMetadata {
                version: crate::wal::WRITE_AHEAD_LOG_FORMAT_VERSION,
                timestamp_ms: 1,
                batch_id: batch.map(|(id, _, _)| id),
                batch_size: batch.map(|(_, size, _)| size),
                batch_index: batch.map(|(_, _, index)| index),
            }),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        }
    }

    fn sequences(records: &[WriteAheadLogRecord]) -> Vec<u64> {
        records.iter().map(|record| record.sequence).collect()
    }

    /// A batch that might continue past the window is held back whole, and nothing else is.
    ///
    /// This is what keeps `truncate_trailing_incomplete_batch` meaning what it says once replay
    /// reads the log in pieces: an incomplete batch can only be at the TRUE tail, so a run that
    /// merely reaches a window boundary must never be judged there.
    #[test]
    fn a_batch_at_a_window_edge_is_held_back_whole() {
        // ... 1, 2 standalone, then two of a three-record batch: the run goes, the rest stays.
        let mut pending = vec![
            rec(1, None),
            rec(2, None),
            rec(3, Some((77, 3, 1))),
            rec(4, Some((77, 3, 2))),
        ];
        let carried = split_off_trailing_batch_run(&mut pending);
        assert_eq!(sequences(&pending), vec![1, 2], "only the batch run is held back");
        assert_eq!(sequences(&carried), vec![3, 4], "and it is held back whole");

        // A record outside a batch is complete on its own, so nothing is deferred for it.
        let mut plain = vec![rec(1, Some((77, 2, 1))), rec(2, Some((77, 2, 2))), rec(3, None)];
        let none = split_off_trailing_batch_run(&mut plain);
        assert!(none.is_empty(), "a record with no batch id holds nothing back");
        assert_eq!(sequences(&plain), vec![1, 2, 3], "and nothing is taken from the window");

        // A window that is ENTIRELY one batch run defers all of it: the next window continues the
        // run rather than the boundary cutting it. Replay must still advance, which it does
        // because the walk resumes past what it read, not past what was applied.
        let mut whole = vec![rec(1, Some((88, 4, 1))), rec(2, Some((88, 4, 2)))];
        let all = split_off_trailing_batch_run(&mut whole);
        assert!(whole.is_empty(), "nothing is applied at this boundary");
        assert_eq!(sequences(&all), vec![1, 2], "the whole run waits for its rest");

        // A run is the CONTIGUOUS tail sharing one id: an earlier, different batch is not part
        // of it and is applied now.
        let mut two_batches = vec![
            rec(1, Some((11, 1, 1))),
            rec(2, Some((22, 2, 1))),
            rec(3, Some((22, 2, 2))),
        ];
        let tail = split_off_trailing_batch_run(&mut two_batches);
        assert_eq!(sequences(&two_batches), vec![1], "a completed earlier batch still applies");
        assert_eq!(sequences(&tail), vec![2, 3], "only the trailing id is deferred");
    }

    /// The window is a bound, not a default that happens to be large.
    #[test]
    fn the_replay_window_is_bounded() {
        assert!(
            WAL_REPLAY_WINDOW_BYTES > 0 && WAL_REPLAY_WINDOW_BYTES <= 64 * 1024 * 1024,
            "a window that is unbounded, or as good as, is what this change removed: {WAL_REPLAY_WINDOW_BYTES}"
        );
    }
}

#[cfg(test)]
mod batch_truncation_tests {
    use super::truncate_trailing_incomplete_batch;
    use crate::types::Command;
    use crate::wal::{WriteAheadLogRecord, WriteAheadLogRecordMetadata};

    fn rec(seq: u64, batch: Option<(u64, u32, u32)>) -> WriteAheadLogRecord {
        let command = Command::StringSet {
            key: format!("k{seq}"),
            value: Vec::new(),
        };
        let mut metadata = WriteAheadLogRecordMetadata::single_command(&command);
        if let Some((id, size, index)) = batch {
            metadata.batch_id = Some(id);
            metadata.batch_size = Some(size);
            metadata.batch_index = Some(index);
        }
        WriteAheadLogRecord {
            shard_id: 1,
            sequence: seq,
            command: Some(command),
            metadata: Some(metadata),
            staged_blocks: Vec::new(),
            outcomes: Vec::new(),
        }
    }

    #[test]
    fn keeps_complete_trailing_batch() {
        let mut pending = vec![rec(1, None), rec(2, Some((7, 2, 1))), rec(3, Some((7, 2, 2)))];
        truncate_trailing_incomplete_batch(&mut pending);
        assert_eq!(pending.len(), 3);
    }

    #[test]
    fn drops_incomplete_trailing_batch_missing_commit_marker() {
        // batch id 7 has size 3 but only indexes 1 and 2 persisted (commit marker 3 lost to a
        // crash before the barrier) -> the whole batch is dropped, all-or-nothing.
        let mut pending = vec![rec(1, None), rec(2, Some((7, 3, 1))), rec(3, Some((7, 3, 2)))];
        truncate_trailing_incomplete_batch(&mut pending);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].sequence, 1);
    }

    #[test]
    fn keeps_non_batch_tail() {
        let mut pending = vec![rec(1, None), rec(2, None)];
        truncate_trailing_incomplete_batch(&mut pending);
        assert_eq!(pending.len(), 2);
    }

    #[test]
    fn keeps_complete_batch_before_non_batch_tail() {
        let mut pending = vec![rec(1, Some((7, 2, 1))), rec(2, Some((7, 2, 2))), rec(3, None)];
        truncate_trailing_incomplete_batch(&mut pending);
        assert_eq!(pending.len(), 3);
    }

    #[test]
    fn drops_single_persisted_record_of_larger_batch() {
        // Only the first record of a 3-record batch survived the crash.
        let mut pending = vec![rec(1, None), rec(2, Some((9, 3, 1)))];
        truncate_trailing_incomplete_batch(&mut pending);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].sequence, 1);
    }
}

/// One per-kind series map, in the deterministic shape `index_shape_for_test` emits.
///
/// Generic over the KEY so that maps keyed by `ModelKey` and maps keyed by `String` can both be
/// rendered by one body. They used to ride in an array literal, which forces a single element type
/// and so would have required converting every map in the list the moment one of them changed.
fn append_series_shape<K, S>(out: &mut String, kind: &str, series: &std::collections::BTreeMap<K, S>)
where
    K: Ord + std::fmt::Display,
    S: super::timestamped_series::TimestampedSeries,
{
    let mut keys: Vec<_> = series.iter().collect();
    keys.sort_by(|left, right| left.0.cmp(right.0));
    for (key, entries) in keys {
        // THROUGH THE TRAIT, NOT THE CONTAINER, so a map holding the owned array and a map holding
        // a B-tree render identically. `points()` promises ascending order, which is the only
        // property this shape depends on.
        for (stored_key, address) in entries.points() {
            out.push_str(&format!(
                "{kind} {key} at={stored_key} slab={} off={} len={}
",
                address.block_slab_id(),
                address.offset(),
                address.length()
            ));
        }
    }
}

#[cfg(test)]
mod file_restore_publication_tests {
    use super::*;

    #[test]
    fn file_restore_checkpoint_cannot_publish_after_its_capture_is_invalidated() {
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"),
            root.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: "prior".into(), value: b"seed".to_vec() },
        }).status.ok);
        engine.materialize_synthetic_blocks(1);
        engine.flush_shard_index(1);
        let prior = std::fs::read(engine.index_path(1)).unwrap();
        let owner = engine.clone();
        let failure = engine.block_store.with_after_next_sync_for_test(
            move || owner.checkpoint_publications.forget(1),
            || engine.commit_file_restore_image(1, "source", 1),
        ).unwrap_err();
        assert_eq!(failure.code, "shared_wal_commit_superseded");
        assert_eq!(std::fs::read(engine.index_path(1)).unwrap(), prior);
        assert!(engine.capture_shard_checkpoint(1).unwrap().0.file_restore_frontier.is_none());
    }
}

#[cfg(test)]
mod unload_publication_tests {
    use super::*;
    use std::sync::mpsc::channel;
    use std::time::Duration;

    fn record(shard_id: ShardId, key: &str) -> ExecuteRequest {
        ExecuteRequest {
            shard_id,
            command: Command::StringSet { key: key.into(), value: b"acknowledged".to_vec() },
        }
    }

    fn check(engine: &TemporalEngine, shard_id: ShardId, key: &str) {
        let response = engine.execute(ExecuteRequest {
            shard_id, command: Command::StringGet { key: key.into() },
        });
        assert!(response.status.ok);
        assert_eq!(response.response, CommandResponse::Bytes { value: Some(b"acknowledged".to_vec()) });
    }

    fn local_load(shard_id: ShardId) -> LoadShardRequest {
        LoadShardRequest {
            shard_id, load_version: 0, local_node_id: None,
            shard_uri: String::new(), start_routing_bucket: 0, end_routing_bucket: u32::MAX,
            readonly: false, table_name: String::new(),
        }
    }

    #[test]
    fn fast_read_waiting_for_owner_refuses_a_shard_in_unload_drain() {
        let timeout = Duration::from_secs(10);
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        assert!(engine.load_shard_with(local_load(1)).status.ok);
        assert!(engine.execute_durable(record(1, "seed")).status.ok);
        check(&engine, 1, "seed");
        assert_eq!(engine.execute_read_only_fast_path(&ExecuteRequest {
            shard_id: 1, command: Command::StringGet { key: "seed".into() },
        }).unwrap().response, CommandResponse::Bytes { value: Some(b"acknowledged".to_vec()) });

        std::thread::scope(|scope| {
            let (before_owner, owner_reached) = channel();
            let (allow_owner, wait_owner) = channel();
            let (reader_finished, reader_result) = channel();
            let read_engine = &engine;
            let reader = scope.spawn(move || {
                super::super::BEFORE_FAST_READ_OWNER.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || {
                        before_owner.send(()).unwrap();
                        wait_owner.recv_timeout(timeout).unwrap();
                    }));
                });
                let response = read_engine.execute(ExecuteRequest {
                    shard_id: 1, command: Command::StringGet { key: "seed".into() },
                });
                reader_finished.send(response).unwrap();
            });
            owner_reached.recv_timeout(timeout).unwrap();

            let (before_drain, drain_reached) = channel();
            let (allow_drain, wait_drain) = channel();
            let unload_engine = &engine;
            let unloader = scope.spawn(move || {
                unload_engine.unload_shard_with_hooks(
                    UnloadShardRequest { shard_id: 1 },
                    || {},
                    || {
                        before_drain.send(()).unwrap();
                        wait_drain.recv_timeout(timeout).unwrap();
                    },
                )
            });
            drain_reached.recv_timeout(timeout).unwrap();
            // The flag is visible, but the old owner and its exact value are still installed.
            assert!(engine.get_info(1).info.unwrap().recovering);
            assert!(engine.shards.with_state(1, |state| state.unwrap().string_address("seed").is_some()));
            allow_owner.send(()).unwrap();
            let response = reader_result.recv_timeout(timeout);
            // Resume and join both workers before asserting the read result.
            allow_drain.send(()).unwrap();
            reader.join().unwrap();
            assert!(unloader.join().unwrap().status.ok);
            let response = response.expect("read waited for the parked unload to finish");
            assert_eq!(response.status.code, "shard_not_loaded", "{response:?}");
            assert_eq!(response.response, CommandResponse::Empty);
        });
        assert!(engine.load_shard_with(local_load(1)).status.ok);
        check(&engine, 1, "seed");
    }

    fn run_close_case(fail_publication: bool) {
        let timeout = Duration::from_secs(10);
        let root = tempfile::tempdir().unwrap();
        let open = || TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"), root.path().join("indexes"),
        );
        let engine = open();
        for id in [1, 2] {
            assert!(engine.load_shard_with(local_load(id)).status.ok);
            assert!(engine.execute_durable(record(id, "seed")).status.ok);
        }
        let old = engine.shards.handle(1).unwrap();
        let (flushed_tx, flushed_rx) = channel();
        let (publishing_tx, publishing_rx) = channel();
        let (release_tx, release_rx) = channel();
        let (draining_tx, draining_rx) = channel();
        let unload_engine = engine.clone();
        let unload = std::thread::spawn(move || {
            unload_engine.unload_shard_with_hooks(
                UnloadShardRequest { shard_id: 1 },
                || {
                    flushed_tx.send(()).unwrap();
                    publishing_rx.recv_timeout(timeout).unwrap();
                },
                || draining_tx.send(()).unwrap(),
            )
        });
        flushed_rx.recv_timeout(timeout).unwrap();
        let writer = engine.clone();
        let publishing = std::thread::spawn(move || {
            writer.checkpoint_publications.publish_current(1, || {
                publishing_tx.send(()).unwrap();
                release_rx.recv_timeout(timeout).unwrap();
                if fail_publication { return Err(std::io::Error::other("injected publication failure")); }
                Ok(())
            })
        });
        draining_rx.recv_timeout(timeout).unwrap();
        assert!(engine.pass_slot(1).try_lock().is_err());

        let (peer_tx, peer_rx) = channel();
        let peer_engine = engine.clone();
        let peer = std::thread::spawn(move || {
            assert!(peer_engine.execute_durable(record(2, "peer-direct")).status.ok);
            assert!(peer_engine.execute_raft_apply(record(2, "peer-raft")).status.ok);
            check(&peer_engine, 2, "peer-direct");
            check(&peer_engine, 2, "peer-raft");
            peer_tx.send(()).unwrap();
        });
        let reload_engine = engine.clone();
        let (reload_tx, reload_rx) = channel();
        let reload = std::thread::spawn(move || {
            reload_tx.send(reload_engine.reload_shard_with(local_load(1))).unwrap();
        });
        let progressed = peer_rx.recv_timeout(timeout);
        assert!(reload_rx.try_recv().is_err());
        release_tx.send(()).unwrap();
        assert_eq!(publishing.join().unwrap().is_err(), fail_publication);
        assert!(unload.join().unwrap().status.ok);
        assert!(reload_rx.recv_timeout(timeout).unwrap().status.ok);
        reload.join().unwrap();
        peer.join().unwrap();
        progressed.expect("peer writes waited for shard 1 publication drain");

        let new = engine.shards.handle(1).unwrap();
        assert!(!old.same_incarnation(&new));
        assert!(old.with_read(|state| state.is_none()));
        check(&engine, 1, "seed");
        drop(engine);
        let reopened = open();
        for id in [1, 2] {
            assert!(reopened.load_shard_with(local_load(id)).status.ok);
            check(&reopened, id, "seed");
        }
        check(&reopened, 2, "peer-direct");
        check(&reopened, 2, "peer-raft");
    }

    #[test]
    fn unload_drains_after_flush_without_blocking_peer_engine_writers() {
        run_close_case(false);
    }

    #[test]
    fn failed_publication_still_allows_close_and_exact_reload() {
        run_close_case(true);
    }

    #[test]
    fn cache_storage_defaults_yield_to_persisted_sync() {
        let root = tempfile::tempdir().unwrap();
        let open = || {
            let engine = TemporalEngine::with_local_dirs(
                16 << 20, root.path().join("cache"), root.path().join("blocks"),
                root.path().join("indexes"),
            );
            let mut request = local_load(1);
            request.table_name = "kvcache/model".into();
            assert!(engine.load_shard_with(request).status.ok);
            assert!(engine.load_shard_with(local_load(2)).status.ok);
            assert!(!engine.get_config(2).config.async_storage);
            engine
        };
        let engine = open();
        let mut config = engine.get_config(1).config;
        assert!(config.async_storage);
        config.version += 1;
        config.async_storage = false;
        let status = engine.set_config(crate::control::SetConfigRequest {
            shard_id: 1,
            config: config.clone(),
        });
        assert!(status.ok);
        drop(engine);
        assert_eq!(open().get_config(1).config, config);
    }

    fn check_metadata_reload_recovery_gate(recovering: bool) {
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"),
            root.path().join("indexes"),
        );
        assert!(engine.load_shard_with(local_load(1)).status.ok);
        assert!(engine.execute_durable(record(1, "seed")).status.ok);
        let before = engine.shards.with_state(1, |state| serialize_index(state.unwrap()));
        engine.infos.write().unwrap().get_mut(&1).unwrap().recovering = recovering;
        let mut request = local_load(1);
        request.load_version = 1;
        request.table_name = "updated".into();
        assert!(engine.reload_shard_with(request).status.ok);
        let info = engine.get_info(1).info.unwrap();
        assert_eq!(info.load_version, 1);
        assert_eq!(info.table_name, "updated");
        assert_eq!(info.recovering, recovering);
        assert_eq!(engine.shards.with_state(1, |state| serialize_index(state.unwrap())), before);
        if recovering {
            assert!(!engine.execute(ExecuteRequest {
                shard_id: 1, command: Command::StringGet { key: "seed".into() },
            }).status.ok);
        } else {
            check(&engine, 1, "seed");
        }
    }

    #[test]
    fn metadata_reload_preserves_unfinished_recovery_gate() {
        check_metadata_reload_recovery_gate(true);
    }

    #[test]
    fn metadata_reload_keeps_a_healthy_owner_serving() {
        check_metadata_reload_recovery_gate(false);
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_CHECKED_FILE_RESTORE: std::cell::RefCell<
        Option<Box<dyn FnOnce(&TemporalEngine, ShardId)>>,
    > = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static BEFORE_CHECKED_REPLAY_REBUILD: std::cell::RefCell<
        Option<Box<dyn FnOnce(&TemporalEngine, ShardId)>>,
    > = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Plant: a value moved out of the log re-files its bucket but leaves its key clean.
    pub(crate) static MOVED_KEY_LEFT_CLEAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
