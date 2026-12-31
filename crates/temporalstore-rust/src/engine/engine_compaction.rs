// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Compaction utility/policy/layout reporting helpers, split from engine.rs.
use crate::engine::timestamped_series::TimestampedSeries as _;
use super::*;

/// How many bytes one compaction round may relocate.
///
/// Compaction used to relocate EVERY live block of every model in one pass, holding the shard
/// write lock throughout, so the stall grew with the store. A bound makes the round's cost a
/// property of the constant rather than of the corpus.
///
/// Large enough that a store whose live blocks fit inside it still compacts in a single round --
/// which is every store the suite builds, so the existing assertions about what one compaction
/// leaves behind are unchanged. A store bigger than this takes several rounds, and each one
/// relocates blocks that have not moved yet rather than re-moving the last round's work.
pub(super) const COMPACTION_ROUND_BYTES: u64 = 256 * 1024 * 1024;

/// How many block refs one compaction round may relocate.
///
/// The stall this bounds tracks the NUMBER of refs moved, not their size: measured in release,
/// a relocation costs ~200 us per ref almost regardless of block size. So a byte budget bounds it
/// only through average block size, and the same byte constant gives wildly different stalls --
/// 256 KiB is ~2,400 refs of 100-byte values but ~64 refs of 4 KiB ones. A ref budget bounds the
/// stall directly.
///
/// 2,048 puts a round near 0.4 s of shard write lock at the measured per-ref cost. It is chosen
/// to sit ABOVE every fixture the suite builds -- which are tens of objects, so they still
/// compact in one round and their single-round assumptions hold -- and BELOW production scale,
/// where 20k refs in one round measured 3.1 s. That is the difference from
/// `COMPACTION_ROUND_BYTES`, which was sized only to clear the suite and so never binds anywhere.
///
/// A round that stops here stays open and the next one resumes onto the same slab, so bounding
/// costs round count, not progress.
pub(super) const COMPACTION_ROUND_BLOCK_REFS: usize = 2_048;

/// Blocks per slab, counted by header walk.
///
/// Both callers below read `block_count` and nothing else off a slab report, and `slab_reports()`
/// reaches that by calling `decode_block_record` on every record in the store -- a CRC32C verify
/// and a decompress each. The compaction phase builds a utility report and a model-layout report
/// BEFORE and AFTER the relocation, so that was four whole-store decodes per round to populate a
/// before/after figure. `count_slab_blocks` walks headers instead: measured 35x cheaper at 32,000
/// records, with identical counts.
///
/// The relocation itself was never the problem -- it has a 256 MiB budget and resumes. This is
/// the survey around it.
pub(super) fn slab_block_counts_by_slab(block_store: &BlockStore) -> BTreeMap<u64, u64> {
    block_store
        .slab_block_counts()
        .unwrap_or_default()
        .into_iter()
        .map(|(block_slab_id, _physical_bytes, block_count)| (block_slab_id, block_count))
        .collect()
}

pub(super) fn compaction_utility_report(
    block_store: &BlockStore,
    shard: &ShardState,
) -> ShardCompactionUtilityReport {
    compaction_utility_report_from_entries(block_store, shard, &collect_live_block_entries(shard))
}

/// The same report, from live-block entries the caller ALREADY has.
///
/// `collect_live_block_entries` materializes every live block in the shard. The compaction preamble
/// builds several reports from that same set, so one walk can serve them all; the wrapper above
/// keeps the old signature for callers with nothing to share.
pub(super) fn compaction_utility_report_from_entries(
    block_store: &BlockStore,
    shard: &ShardState,
    entries: &[LiveBlockEntry],
) -> ShardCompactionUtilityReport {
    let counts = slab_block_counts_by_slab(block_store);
    compaction_utility_report_from_counts(shard, entries, &counts)
}

pub(super) fn compaction_utility_report_from_counts(
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    slab_block_counts: &BTreeMap<u64, u64>,
) -> ShardCompactionUtilityReport {
    let addresses = entries
        .iter()
        .filter(|entry| !entry.deleted)
        .map(|entry| entry.address.clone())
        .collect::<Vec<_>>();
    let live_block_slab_ids = addresses
        .iter()
        .map(|address| address.block_slab_id())
        .collect::<BTreeSet<_>>();
    let total_block_count = live_block_slab_ids
        .iter()
        .map(|block_slab_id| {
            slab_block_counts
                .get(block_slab_id)
                .copied()
                .unwrap_or_default()
        })
        .sum::<u64>();
    let live_block_refs = addresses.len() as u64;
    let stale_block_estimate = total_block_count.saturating_sub(live_block_refs);
    let live_ref_density_basis_points = if total_block_count == 0 {
        0
    } else {
        live_block_refs.saturating_mul(10_000) / total_block_count
    };
    ShardCompactionUtilityReport {
        live_block_slab_count: live_block_slab_ids.len(),
        total_block_count,
        live_block_refs,
        stale_block_estimate,
        live_ref_density_basis_points,
        model_policies: model_compaction_policy_reports(shard, entries, slab_block_counts),
    }
}

pub(super) fn model_compaction_policy_reports(
    shard: &ShardState,
    entries: &[LiveBlockEntry],
    slab_block_counts: &BTreeMap<u64, u64>,
) -> Vec<ModelCompactionPolicyReport> {
    #[derive(Default)]
    struct ModelStats {
        live_block_refs: u64,
        deleted_block_refs: u64,
        slab_ids: BTreeSet<u64>,
    }

    let mut by_model = BTreeMap::<String, ModelStats>::new();
    for entry in entries {
        let stats = by_model.entry(entry.kind.clone().to_string()).or_default();
        if entry.deleted {
            stats.deleted_block_refs = stats.deleted_block_refs.saturating_add(1);
        } else {
            stats.live_block_refs = stats.live_block_refs.saturating_add(1);
            stats.slab_ids.insert(entry.address.block_slab_id());
        }
    }
    for key in shard
        .dirty_objects
        .iter()
        .filter(|key| !record_exists(shard, key))
    {
        let model_id = if shard.bucket_index.hashes.contains_key(key) {
            "hash"
        } else if shard.bucket_index.sets.contains_key(key) {
            "set"
        } else if shard.bucket_index.lists.contains_key(key) {
            "list"
        } else if shard.bucket_index.zsets.contains_key(key) {
            "zset"
        } else if shard.features().contains_key(key) {
            "feature"
        } else if shard.control_state_blocks().contains_key(key) {
            "control_state"
        } else if shard.context_nodes().contains_key(key) {
            "context_node"
        } else if split_context_entity_key(key)
            .map(|(collection_key, entity_hash)| {
                shard
                    .context_entities()
                    .get(&collection_key[..])
                    .is_some_and(|series| series.get(entity_hash).is_some())
            })
            .unwrap_or(false)
        {
            "context_entity"
        } else {
            "string"
        };
        let stats = by_model.entry(model_id.to_string()).or_default();
        stats.deleted_block_refs = stats.deleted_block_refs.saturating_add(1);
    }

    by_model
        .into_iter()
        .map(|(model_id, stats)| {
            let total_slab_blocks = stats
                .slab_ids
                .iter()
                .map(|slab_id| {
                    slab_block_counts
                        .get(slab_id)
                        .copied()
                        .unwrap_or_default()
                })
                .sum::<u64>();
            let stale_block_estimate = total_slab_blocks.saturating_sub(stats.live_block_refs);
            let stale_density_basis_points = if total_slab_blocks == 0 {
                0
            } else {
                stale_block_estimate.saturating_mul(10_000) / total_slab_blocks
            };
            let total_refs = stats.live_block_refs.saturating_add(stats.deleted_block_refs);
            let delete_marker_density_basis_points = if total_refs == 0 {
                0
            } else {
                stats.deleted_block_refs.saturating_mul(10_000) / total_refs
            };
            let layout_policy = compaction_layout_policy_for_model(&model_id);
            let stale_density_triggered = stale_density_basis_points > 0;
            let delete_marker_compaction_triggered =
                stats.deleted_block_refs > 0 || delete_marker_density_basis_points > 0;
            let object_block_packing_enabled = compaction_object_block_packing_enabled(&model_id);
            let layout_aware_rewrite_required = object_block_packing_enabled
                || matches!(
                    layout_policy,
                    "timestamped_chunked_blocks" | "context_timeline_or_sidecar_blocks"
                )
                || model_id == "control_state";
            ModelCompactionPolicyReport {
                layout_policy: layout_policy.to_string(),
                object_block_packing_enabled,
                model_id,
                live_block_refs: stats.live_block_refs,
                deleted_block_refs: stats.deleted_block_refs,
                total_slab_blocks,
                stale_block_estimate,
                stale_density_basis_points,
                delete_marker_density_basis_points,
                object_block_pack_group_count: stats.slab_ids.len() as u64,
                cold_block_rewrite_eligible_refs: stats.live_block_refs,
                compaction_action: compaction_action_for_policy(
                    stats.live_block_refs,
                    stats.deleted_block_refs,
                    stale_density_basis_points,
                    delete_marker_density_basis_points,
                )
                .to_string(),
                stale_density_triggered,
                delete_marker_compaction_triggered,
                layout_aware_rewrite_required,
            }
        })
        .collect()
}

pub(super) fn compaction_layout_policy_for_model(model_id: &str) -> &'static str {
    match model_id {
        "string" | "control_state" | "context_node" | "context_entity" | "context_embedding" => {
            "single_block_object"
        }
        "hash" | "set" => "element_block_object",
        "feature" | "sequence" => "timestamped_chunked_blocks",
        model if model.starts_with("context_") => "context_timeline_or_sidecar_blocks",
        _ => "generic_block_object",
    }
}

pub(super) fn compaction_object_block_packing_enabled(model_id: &str) -> bool {
    matches!(
        compaction_layout_policy_for_model(model_id),
        "single_block_object" | "element_block_object"
    )
}

pub(super) fn compaction_action_for_policy(
    live_block_refs: u64,
    deleted_block_refs: u64,
    stale_density_basis_points: u64,
    delete_marker_density_basis_points: u64,
) -> &'static str {
    if live_block_refs == 0 && deleted_block_refs > 0 {
        "drop_tombstones"
    } else if delete_marker_density_basis_points > 0 || deleted_block_refs > 0 {
        "rewrite_live_drop_tombstones"
    } else if stale_density_basis_points > 0 {
        "rewrite_stale_density"
    } else {
        "rewrite_cold_or_pack"
    }
}

#[derive(Debug, Default)]
pub(super) struct CompactionRewriteStats {
    pub(super) retired_container_wal_blocks: Vec<(u64, String)>,
    pub(super) rewritten_block_refs: usize,
    pub(super) cold_block_rewrite_refs: usize,
    by_model: BTreeMap<String, ModelCompactionRewriteStats>,
    /// The slab this round is filling. A block already there does not move.
    target_block_slab_id: u64,
    /// Bytes this round may still relocate. Saturates at zero, and a round that reaches zero
    /// leaves the rest where it is for the next one.
    budget_bytes: u64,
    /// Block refs this round may still relocate, the bound that actually tracks the stall.
    /// Same saturating behaviour as `budget_bytes`; whichever runs out first ends the round.
    budget_block_refs: usize,
    pub(super) skipped_by_budget: usize,
    pub(super) skipped_by_budget_bytes: u64,
    /// Bytes this round committed to copying, charged at the same point the byte budget is.
    ///
    /// This is the cost of the round stated in the unit that matters. `rewritten_block_refs`
    /// counts relocations; a relocation reads a block and appends it verbatim somewhere else, so
    /// what it actually spends is its LENGTH, and two rounds with the same ref count can differ
    /// by orders of magnitude in what they moved.
    pub(super) relocated_bytes: u64,
    /// The slabs the caller asked this round to empty, or `None` for every live block.
    ///
    /// `None` is what a DIRECT compaction has always meant and still means: the operator RPC
    /// and the on-demand cycle are instructions, not suggestions. `Some` is what the PERIODIC
    /// loop issues, and it names the only slabs a relocation can recover anything for -- the ones
    /// carrying dead space that objects still hold blocks on. A block on any OTHER slab comes out
    /// of a relocation byte for byte what it went in as, on a slab that is now the one carrying
    /// the dead space, so moving it recovers nothing and costs a read, an append and a share of
    /// an index record.
    drain_block_slab_ids: Option<BTreeSet<u64>>,
    /// THE BLOCKS A PER-OBJECT MERGE FOLDS, by `(slab, offset)`, or `None` for a relocation. When set,
    /// an address moves exactly when its block is one of these, wherever it sits -- on the writer's
    /// slab too, which is where an object's newest small blocks are -- and the drain set is not asked.
    merge_blocks: Option<std::collections::HashSet<(u64, u64)>>,
    /// Blocks left where they are because emptying their slab was not asked for.
    ///
    /// NOT work left behind, and the distinction is the termination argument: a later round will
    /// not want these either, so this must never keep the round open. That is why
    /// `should_relocate` tests the drain set BEFORE the budget -- charging these to
    /// `skipped_by_budget` would make `left_work_behind` true for ever on any shard with a
    /// block outside the drain set, and the round would never close.
    pub(super) skipped_off_drain_set: usize,
    /// Blocks whose bytes could not be read, left where they are while the round carries on.
    pub(super) skipped_unreadable: usize,
    /// The addresses behind `skipped_unreadable`, in the order they failed. A sliced pass copies its
    /// keyed blocks outside the shard guard, so a read can fail because a writer replaced the block
    /// meanwhile; the install step looks these up again to tell that case from a block that is
    /// really unreadable.
    pub(super) unreadable_addresses: Vec<ElementEntry>,
    /// Blocks `should_relocate` was asked about. A drain round is bounded by what its drain set
    /// names, and this is what shows it: keys with no block on a drain slab are never asked.
    pub(super) decisions: usize,
    /// Every block this round moved, old address beside new. The bucket index is updated for
    /// exactly these blocks, so a round no longer rebuilds the whole index from the model maps.
    pub(super) moved: Vec<MovedBlock>,
    /// The blocks of `moved` that the log held, each with its placement. Filled by
    /// [`CompactionRewriteStats::note_relocated_wal_blocks`], which the round calls once it has moved
    /// what it is going to move.
    pub(super) relocated_wal_blocks: Vec<RelocatedWalBlock>,
}

/// TEST ONLY: counts the blocks compaction copies on a thread that holds the shard guard. A sliced
/// round marks the two holds it takes (`enter`), and every block copy calls `note_block_copy`, so a
/// test can assert that a round reads and appends no block while it holds the guard.
#[cfg(test)]
pub(super) struct ShardGuardHeldForTest {
    was: bool,
    /// The snapshot probe's mark before this hold, so a slab directory listing inside the hold is
    /// counted as one taken under the shard guard.
    probe_was: bool,
}

#[cfg(test)]
thread_local! {
    static SHARD_GUARD_HELD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(super) static BLOCK_COPIES_UNDER_SHARD_GUARD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Walks of a shard's registrations (logical or physical) made while a compaction hold is marked.
    pub(super) static REGISTRY_WALKS_UNDER_SHARD_GUARD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
impl ShardGuardHeldForTest {
    pub(super) fn enter() -> Self {
        Self {
            was: SHARD_GUARD_HELD.with(|held| held.replace(true)),
            probe_was: crate::snapshot_probe::mark_shard_write_guard(true),
        }
    }

    pub(super) fn note_block_copy() {
        if SHARD_GUARD_HELD.with(|held| held.get()) {
            BLOCK_COPIES_UNDER_SHARD_GUARD.with(|count| count.set(count.get() + 1));
        }
    }

    pub(super) fn note_registry_walk() {
        if SHARD_GUARD_HELD.with(|held| held.get()) {
            REGISTRY_WALKS_UNDER_SHARD_GUARD.with(|count| count.set(count.get() + 1));
        }
    }
}

#[cfg(test)]
impl Drop for ShardGuardHeldForTest {
    fn drop(&mut self) {
        SHARD_GUARD_HELD.with(|held| held.set(self.was));
        crate::snapshot_probe::mark_shard_write_guard(self.probe_was);
    }
}

/// One block a round relocated: the object it belongs to, the model that holds it, and where it
/// was and now is. The index entry that named `old` is the one the round has to replace.
#[derive(Debug, Clone)]
pub(super) struct MovedBlock {
    pub(super) model_id: String,
    pub(super) object_key: String,
    /// The element the block holds, for a container element; `None` for a string or a series block.
    pub(super) element_name: Option<String>,
    pub(super) old: ElementEntry,
    pub(super) new: ElementEntry,
}

/// A block a round relocated that the log was holding, with the placement it had then. A log record
/// may be reclaimed only once nothing needs the placement any more, and the round is what knows
/// which blocks it took out of the log: this names each, and the placement lets the finish tell a
/// registration nobody has touched from one a writer has replaced since.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RelocatedWalBlock {
    pub(super) object_id: u64,
    pub(super) element_name: Option<String>,
    pub(super) from_log_id: u64,
    pub(super) from_sequence: u64,
}

impl CompactionRewriteStats {
    /// Name, for every block this round moved, the log placement it held when it moved, if it held
    /// one. Any address kind: a string or series block is looked up by its object alone, a
    /// container element by its object and element name. A block with no registration is not named.
    pub(super) fn note_relocated_wal_blocks(&mut self, shard_id: ShardId, shard: &ShardState) {
        for moved in &self.moved {
            let object_id = stable_block_object_id(shard_id, &moved.model_id, &moved.object_key);
            let key = super::block_in_wal::wal_resident_key(object_id, moved.element_name.as_deref());
            if let Some(placement) = shard.wal_resident_blocks.get(&key) {
                self.relocated_wal_blocks.push(RelocatedWalBlock {
                    object_id,
                    element_name: moved.element_name.clone(),
                    from_log_id: placement.log_id,
                    from_sequence: placement.sequence,
                });
            }
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct ModelCompactionRewriteStats {
    rewritten_block_refs: usize,
    cold_block_rewrite_refs: usize,
}

impl CompactionRewriteStats {
    /// A round that relocates onto `target_block_slab_id`, spending at most `budget_bytes` and
    /// `budget_block_refs`. Whichever runs out first ends the round.
    pub(super) fn for_round(
        target_block_slab_id: u64,
        budget_bytes: u64,
        budget_block_refs: usize,
    ) -> Self {
        Self {
            target_block_slab_id,
            budget_bytes,
            budget_block_refs,
            ..Self::default()
        }
    }

    /// The same round, restricted to the blocks sitting on `drain_block_slab_ids`.
    ///
    /// The set comes off the reclaim plan the maintenance round has already built, so asking for
    /// it costs no walk of the shard -- see `compaction_drain_block_slab_ids`. A round built
    /// this way moves exactly the blocks the relocation hint names: the ones whose movement
    /// empties a slab, and nothing else.
    pub(super) fn for_drain_round(
        target_block_slab_id: u64,
        budget_bytes: u64,
        budget_block_refs: usize,
        drain_block_slab_ids: BTreeSet<u64>,
    ) -> Self {
        Self {
            drain_block_slab_ids: Some(drain_block_slab_ids),
            ..Self::for_round(target_block_slab_id, budget_bytes, budget_block_refs)
        }
    }

    /// A load pass that stopped at its cap held only a prefix of the blocks this round picked: spend
    /// no more than those charge, so the move pass moves exactly them and leaves the rest, still open,
    /// for the next round.
    pub(super) fn limit_to_loaded(&mut self, held_length: u64, held_refs: usize) {
        self.budget_bytes = self.budget_bytes.min(held_length);
        self.budget_block_refs = self.budget_block_refs.min(held_refs);
    }

    /// The same round with nothing spent yet, for a whole round's load pass: it decides block by
    /// block exactly as this one will, so the two passes pick the same blocks.
    pub(super) fn for_load_pass(&self) -> Self {
        Self {
            target_block_slab_id: self.target_block_slab_id,
            budget_bytes: self.budget_bytes,
            budget_block_refs: self.budget_block_refs,
            drain_block_slab_ids: self.drain_block_slab_ids.clone(),
            merge_blocks: self.merge_blocks.clone(),
            ..Self::default()
        }
    }

    /// The same round as a per-object merge of exactly `blocks`, or unchanged for `None`.
    pub(super) fn with_merge_blocks(mut self, blocks: Option<std::collections::HashSet<(u64, u64)>>) -> Self {
        self.merge_blocks = blocks;
        self
    }

    /// Whether this address should move, charging the budget when it should.
    ///
    /// Three reasons not to move one: it is already on the slab this round is filling, which is
    /// how a resumed round avoids redoing its predecessor's work; its slab is not one this round
    /// was asked to empty, so moving it would recover nothing; or the round has spent its budget,
    /// which is how it stays bounded. The budget is charged BEFORE the block is read, since
    /// reading is the expensive half and the length is known from the address.
    ///
    /// ORDER MATTERS between the last two. A block outside the drain set must not be charged to
    /// `skipped_by_budget`, because that is what `left_work_behind` reads to keep a round
    /// open for the next one -- and a round kept open by blocks nobody will ever want moved never
    /// closes.
    pub(super) fn should_relocate(&mut self, address: &ElementEntry) -> bool {
        self.decisions = self.decisions.saturating_add(1);
        if let Some(blocks) = &self.merge_blocks {
            // A MERGE moves exactly the blocks it folds. A block it has just written has a new offset,
            // so it is never asked about twice.
            if !blocks.contains(&(address.block_slab_id(), address.offset())) {
                self.skipped_off_drain_set = self.skipped_off_drain_set.saturating_add(1);
                return false;
            }
        } else {
            if address.block_slab_id() == self.target_block_slab_id {
                return false;
            }
            if self
                .drain_block_slab_ids
                .as_ref()
                .is_some_and(|drain| !drain.contains(&address.block_slab_id()))
            {
                self.skipped_off_drain_set = self.skipped_off_drain_set.saturating_add(1);
                return false;
            }
        }
        if address.length() > self.budget_bytes || self.budget_block_refs == 0 {
            self.skipped_by_budget = self.skipped_by_budget.saturating_add(1);
            self.skipped_by_budget_bytes =
                self.skipped_by_budget_bytes.saturating_add(address.length());
            return false;
        }
        self.budget_bytes = self.budget_bytes.saturating_sub(address.length());
        self.budget_block_refs = self.budget_block_refs.saturating_sub(1);
        self.relocated_bytes = self.relocated_bytes.saturating_add(address.length());
        true
    }

    /// A block `should_relocate` approved turned out to be unreadable.
    ///
    /// Nothing moved, so the refs and bytes charged for it are given back: an unreadable block
    /// must not spend the budget that readable ones behind it are waiting on. It is counted, not
    /// hidden, and it does not count as work left by the budget (it would keep the round open
    /// for ever).
    pub(super) fn skip_unreadable(&mut self, address: &ElementEntry) {
        self.budget_bytes = self.budget_bytes.saturating_add(address.length());
        self.budget_block_refs = self.budget_block_refs.saturating_add(1);
        self.relocated_bytes = self.relocated_bytes.saturating_sub(address.length());
        self.skipped_unreadable = self.skipped_unreadable.saturating_add(1);
        self.unreadable_addresses.push(address.clone());
    }

    /// A move that was copied but not installed, because its element changed while the copy ran
    /// outside the shard guard. Its counts are given back so the pass reports, and the finish
    /// compares records against, only the moves the index took.
    ///
    /// The cold-read counters are left as they are: they count reads the copy did make.
    pub(super) fn reject_move(&mut self, shard_id: ShardId, moved: &MovedBlock) {
        self.rewritten_block_refs = self.rewritten_block_refs.saturating_sub(1);
        if let Some(model) = self.by_model.get_mut(&moved.model_id) {
            model.rewritten_block_refs = model.rewritten_block_refs.saturating_sub(1);
        }
        self.relocated_bytes = self.relocated_bytes.saturating_sub(moved.old.length());
        if let Some(element_name) = &moved.element_name {
            let object_id = stable_block_object_id(shard_id, &moved.model_id, &moved.object_key);
            if let Some(at) = self
                .retired_container_wal_blocks
                .iter()
                .position(|(id, name)| *id == object_id && name == element_name)
            {
                self.retired_container_wal_blocks.remove(at);
            }
        }
    }

    /// A sliced round that met an unreadable block writes nothing: the bytes it charged for the
    /// blocks it had read and staged are given back, so the slice reports that it moved nothing. The
    /// unreadable count and addresses stay, which is what fails the pass.
    pub(super) fn reject_round_for_unreadable_blocks(&mut self) {
        self.relocated_bytes = 0;
    }

    /// The slabs this round was asked to empty, or `None` for every live block.
    pub(super) fn drain_block_slab_ids(&self) -> Option<&BTreeSet<u64>> {
        self.drain_block_slab_ids.as_ref()
    }

    /// Reads that failed for blocks a writer has since replaced: dropped moves, not unreadable
    /// blocks, so they must not fail the pass.
    pub(super) fn forgive_unreadable(&mut self, count: usize) {
        self.skipped_unreadable = self.skipped_unreadable.saturating_sub(count);
    }

    /// Whether the round stopped early, so the engine keeps it open for the next one.
    pub(super) fn left_work_behind(&self) -> bool {
        self.skipped_by_budget > 0
    }

    /// Add one slice's counts to a whole pass's: what moved, by model, and what was left and why.
    pub(super) fn absorb(&mut self, slice: &CompactionRewriteStats) {
        self.rewritten_block_refs = self.rewritten_block_refs.saturating_add(slice.rewritten_block_refs);
        self.cold_block_rewrite_refs =
            self.cold_block_rewrite_refs.saturating_add(slice.cold_block_rewrite_refs);
        self.relocated_bytes = self.relocated_bytes.saturating_add(slice.relocated_bytes);
        self.skipped_by_budget = self.skipped_by_budget.saturating_add(slice.skipped_by_budget);
        self.skipped_by_budget_bytes =
            self.skipped_by_budget_bytes.saturating_add(slice.skipped_by_budget_bytes);
        self.skipped_off_drain_set = self.skipped_off_drain_set.saturating_add(slice.skipped_off_drain_set);
        self.skipped_unreadable = self.skipped_unreadable.saturating_add(slice.skipped_unreadable);
        self.decisions = self.decisions.saturating_add(slice.decisions);
        for (model_id, counts) in &slice.by_model {
            let model = self.by_model.entry(model_id.clone()).or_default();
            model.rewritten_block_refs = model.rewritten_block_refs.saturating_add(counts.rewritten_block_refs);
            model.cold_block_rewrite_refs =
                model.cold_block_rewrite_refs.saturating_add(counts.cold_block_rewrite_refs);
        }
    }

    fn record(&mut self, model_id: &str, cold_block: bool) {
        self.rewritten_block_refs = self.rewritten_block_refs.saturating_add(1);
        let model = self.by_model.entry(model_id.to_string()).or_default();
        model.rewritten_block_refs = model.rewritten_block_refs.saturating_add(1);
        if cold_block {
            self.cold_block_rewrite_refs = self.cold_block_rewrite_refs.saturating_add(1);
            model.cold_block_rewrite_refs = model.cold_block_rewrite_refs.saturating_add(1);
        }
    }

    pub(super) fn into_reports(
        self,
        before: &ShardCompactionUtilityReport,
    ) -> Vec<ModelCompactionRewriteReport> {
        self.by_model
            .into_iter()
            .map(|(model_id, stats)| {
                let before_policy = before
                    .model_policies
                    .iter()
                    .find(|policy| policy.model_id == model_id);
                ModelCompactionRewriteReport {
                    layout_policy: compaction_layout_policy_for_model(&model_id).to_string(),
                    model_id,
                    rewritten_block_refs: stats.rewritten_block_refs,
                    cold_block_rewrite_refs: stats.cold_block_rewrite_refs,
                    object_block_pack_group_count: before_policy
                        .map(|policy| policy.object_block_pack_group_count as usize)
                        .unwrap_or_default(),
                    delete_marker_density_basis_points: before_policy
                        .map(|policy| policy.delete_marker_density_basis_points)
                        .unwrap_or_default(),
                    stale_density_basis_points: before_policy
                        .map(|policy| policy.stale_density_basis_points)
                        .unwrap_or_default(),
                }
            })
            .collect()
    }
}

/// Whether a read would find this block in memory, asked with the key a read files it under.
///
/// Compaction fills nothing: a block enters the cache when a read misses and reads it, and only
/// then. So the only entry this can find is one a read put there.
pub(super) fn block_memory_resident(
    cache: &MultiLayerCache,
    shard_id: ShardId,
    address: &ElementEntry,
    routing_bucket: Option<u32>,
) -> bool {
    // Compaction asking the serving cache a question is still a read of it, and it is charged the
    // same way the three serving primitives are. Charging it rather than excusing it is what lets
    // `every_production_cache_read_is_charged_to_the_read_class` carry no exemption list at all --
    // and an exemption list is where a site goes to stop being looked at.
    crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheRead, || {
        cache
            .get_memory(&CacheKey::page_with_slot(
                shard_id,
                address.block_slab_id(),
                address.offset(),
                address.length(),
                routing_bucket,
            ))
            .is_some()
    })
}

pub(super) fn compaction_model_layout_reports(
    block_store: &BlockStore,
    shard: &ShardState,
) -> Vec<ShardCompactionModelLayoutReport> {
    let slab_block_counts = slab_block_counts_by_slab(block_store);
    let mut reports = Vec::new();
    reports.push(compaction_layout_from_addresses(
        "string",
        shard.strings().len(),
        shard.strings().values().map(|slot| slot.address()),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_layout_from_addresses(
        "hash",
        shard.bucket_index.hashes.len(),
        shard
            .bucket_index.hashes
            .values()
            .flat_map(|fields| fields.values().cloned()),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_layout_from_addresses(
        "zset",
        shard.bucket_index.zsets.len(),
        shard
            .bucket_index.zsets
            .values()
            .flat_map(|members| members.values().map(|(_, address)| address.clone())),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_layout_from_addresses(
        "list",
        shard.bucket_index.lists.len(),
        shard
            .bucket_index.lists
            .values()
            .flat_map(|elements| elements.values().cloned()),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_layout_from_addresses(
        "set",
        shard.bucket_index.sets.len(),
        shard
            .bucket_index.sets
            .values()
            .flat_map(|members| members.values().cloned()),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_timestamped_layout(
        "feature",
        shard.features(),
        &slab_block_counts,
    ));
    reports.push(compaction_layout_from_addresses(
        "context_node",
        shard.context_nodes().len(),
        shard.context_nodes().values().cloned(),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_timestamped_layout(
        "context_event",
        shard.context_events(),
        &slab_block_counts,
    ));
    reports.push(compaction_timestamped_layout(
        "context_index",
        shard.context_indexes(),
        &slab_block_counts,
    ));
    reports.push(compaction_timestamped_layout(
        "context_audit",
        shard.context_audits(),
        &slab_block_counts,
    ));
    reports.push(compaction_layout_from_addresses(
        "context_entity",
        shard
            .context_entities()
            .values()
            .map(|slot| slot.owned_element_count())
            .sum(),
        shard
            .context_entities()
            .values()
            .flat_map(|series| series.addresses().cloned()),
        &slab_block_counts,
        None,
    ));
    reports.push(compaction_timestamped_layout(
        "context_child",
        shard.context_children(),
        &slab_block_counts,
    ));
    reports.push(compaction_timestamped_layout(
        "context_summary",
        shard.context_summaries(),
        &slab_block_counts,
    ));
    reports.push(compaction_timestamped_layout(
        "context_compression",
        shard.context_compressions(),
        &slab_block_counts,
    ));
    reports.retain(|report| report.object_count > 0 || report.index_refs > 0);
    reports
}

/// GENERIC OVER THE SERIES AND THE KEY, for the reason the walk and the reconcile already are:
/// this reads a series by its addresses alone, and naming one container here is what made a
/// representation change all six maps or none. The key is abstract one step further out for the
/// same reason: the consolidated map these tenants migrate into is not keyed by `String`.
pub(super) fn compaction_timestamped_layout<K, S>(
    kind: &str,
    timelines: &BTreeMap<K, S>,
    slab_block_counts: &BTreeMap<u64, u64>,
) -> ShardCompactionModelLayoutReport
where
    S: super::timestamped_series::TimestampedSeries,
{
    let mut ref_counts = HashMap::<ElementEntry, usize>::new();
    for address in timelines
        .values()
        .flat_map(|series| series.addresses().cloned())
    {
        *ref_counts.entry(address).or_default() += 1;
    }
    let packed_blocks = ref_counts.values().filter(|count| **count > 1).count();
    compaction_layout_from_addresses(
        kind,
        timelines.len(),
        ref_counts.keys().cloned(),
        slab_block_counts,
        Some(packed_blocks),
    )
    .with_index_refs(ref_counts.values().sum())
}

pub(super) fn compaction_layout_from_addresses(
    kind: &str,
    object_count: usize,
    addresses: impl IntoIterator<Item = ElementEntry>,
    slab_block_counts: &BTreeMap<u64, u64>,
    packed_blocks: Option<usize>,
) -> ShardCompactionModelLayoutReport {
    let addresses = addresses.into_iter().collect::<Vec<_>>();
    let unique_addresses = addresses
        .iter()
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let live_slab_ids = unique_addresses
        .iter()
        .map(|address| address.block_slab_id())
        .collect::<BTreeSet<_>>();
    let total_blocks_in_live_slabs = live_slab_ids
        .iter()
        .map(|slab_id| {
            slab_block_counts
                .get(slab_id)
                .copied()
                .unwrap_or_default()
        })
        .sum::<u64>();
    let unique_block_refs = unique_addresses.len();
    let packed_timestamped_blocks = packed_blocks.unwrap_or_default();
    let live_ref_density_basis_points = if total_blocks_in_live_slabs == 0 {
        0
    } else {
        (unique_block_refs as u64).saturating_mul(10_000) / total_blocks_in_live_slabs
    };
    ShardCompactionModelLayoutReport {
        kind: kind.to_string(),
        object_count,
        index_refs: addresses.len(),
        unique_block_refs,
        packed_timestamped_blocks,
        legacy_value_blocks: unique_block_refs.saturating_sub(packed_timestamped_blocks),
        stale_block_estimate: total_blocks_in_live_slabs.saturating_sub(unique_block_refs as u64),
        live_ref_density_basis_points,
    }
}

pub(super) trait CompactionLayoutIndexRefs {
    fn with_index_refs(self, index_refs: usize) -> Self;
}

impl CompactionLayoutIndexRefs for ShardCompactionModelLayoutReport {
    fn with_index_refs(mut self, index_refs: usize) -> Self {
        self.index_refs = index_refs;
        self
    }
}

thread_local! {
    /// A reported sliced pass's totals, summed slice by slice on the thread that runs the pass, with
    /// the slab it fills. `None` when no reported pass is running here.
    static SLICED_PASS_TOTALS: std::cell::RefCell<Option<(CompactionRewriteStats, u64)>> =
        const { std::cell::RefCell::new(None) };
}

/// Start summing a sliced pass's slices on this thread.
pub(super) fn begin_sliced_pass_totals() {
    SLICED_PASS_TOTALS.with(|totals| *totals.borrow_mut() = Some((CompactionRewriteStats::default(), 0)));
}

/// Add one slice, if a reported pass is running on this thread.
pub(super) fn add_to_sliced_pass_totals(slice: &CompactionRewriteStats, target_block_slab_id: u64) {
    SLICED_PASS_TOTALS.with(|totals| {
        if let Some((sum, target)) = totals.borrow_mut().as_mut() {
            sum.absorb(slice);
            *target = target_block_slab_id;
        }
    });
}

/// The pass's totals and the slab it filled, and stop summing.
pub(super) fn take_sliced_pass_totals() -> (CompactionRewriteStats, u64) {
    SLICED_PASS_TOTALS.with(|totals| totals.borrow_mut().take()).unwrap_or_default()
}

/// Fault seam: make the block read inside a compaction round fail after N relocations.
///
/// The ONLY way a round fails partway in production is `read_block_bytes` returning `None` --
/// a torn or missing block -- and nothing else in the round can produce that state on demand. The
/// resume-anchor behaviour on the partial-failure path is therefore untestable without a seam, so
/// this is it. Thread-local, because a round runs on its caller's thread and tests that set it
/// must not reach a round another test is driving.
#[cfg(test)]
thread_local! {
    static FAIL_BLOCK_READ_AFTER: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    static FEATURE_ADDRESS_REMAP_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Fault seam: make exactly ONE block read inside a compaction round fail, the `n`th (0-based),
/// and every other read succeed. The seam above fails every read after its threshold, which cannot
/// say whether a round walked PAST the bad block.
#[cfg(test)]
thread_local! {
    static FAIL_ONLY_BLOCK_READ_AT: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn fail_only_compaction_block_read_at_for_test(read: Option<usize>) {
    FAIL_ONLY_BLOCK_READ_AT.with(|cell| cell.set(read));
}

/// Arm (`Some(n)`) or disarm (`None`) the seam above. `Some(0)` fails the first read.
#[cfg(test)]
pub(crate) fn fail_compaction_block_read_after_for_test(relocations: Option<usize>) {
    FAIL_BLOCK_READ_AFTER.with(|cell| cell.set(relocations));
}

/// Fault seam: make the `n`th (0-based) round write fail, after the round has loaded every block.
/// A whole round that cannot read a block now moves nothing, so a failed write is the one way left
/// to stop a round after some of its arms have moved their blocks.
#[cfg(test)]
thread_local! {
    static FAIL_ROUND_WRITE_AT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Arm (`Some(n)`) or disarm (`None`) the seam above.
#[cfg(test)]
pub(crate) fn fail_compaction_round_write_at_for_test(write: Option<usize>) {
    FAIL_ROUND_WRITE_AT.with(|cell| cell.set(write));
}

/// Bytes a whole round loads before it stops. The load pass holds every block it reads, in walk
/// order, until the next would take it past this; that block and every one after it wait for the next
/// round, and the move pass is budgeted to exactly the held blocks. So the move pass reads nothing
/// and a round stays all-or-nothing. The first block is always held, however large.
const COMPACTION_LOAD_HELD_BYTES: usize = 64 * 1024 * 1024;

#[cfg(test)]
thread_local! {
    static LOAD_HELD_BYTES_FOR_TEST: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// Lower (`Some(n)`) or restore (`None`) the load cap above on this thread.
#[cfg(test)]
pub(crate) fn set_compaction_load_held_bytes_for_test(bytes: Option<usize>) {
    LOAD_HELD_BYTES_FOR_TEST.with(|cell| cell.set(bytes));
}

fn compaction_load_held_bytes() -> usize {
    #[cfg(test)]
    if let Some(bytes) = LOAD_HELD_BYTES_FOR_TEST.with(|cell| cell.get()) {
        return bytes;
    }
    COMPACTION_LOAD_HELD_BYTES
}

/// A WHOLE ROUND LOADS EVERY BLOCK IT WILL MOVE BEFORE IT MOVES ANY.
///
/// The round runs its arms twice under the same shard guard. The load pass decides, reads and
/// records each block and moves nothing: every write is skipped. If any block would not read, the
/// round fails there and the index is exactly what it was. Otherwise the move pass runs the same
/// arms over the same maps with a fresh budget, so it picks the same blocks in the same order, and
/// takes each block's bytes and cold flag from what the load pass recorded.
#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum LoadPass {
    #[default]
    Off,
    Load,
    Move,
}

#[derive(Default)]
struct LoadedBlock {
    bytes: Option<Vec<u8>>,
    cold: Option<bool>,
}

#[derive(Default)]
struct RoundLoad {
    pass: LoadPass,
    held_bytes: usize,
    /// The load reached its cap: nothing after this point is read or moved this round.
    full: bool,
    /// What the held blocks charge the budget: stored length and refs.
    held_length: u64,
    held_refs: usize,
    blocks: HashMap<(ElementEntry, Option<String>), LoadedBlock>,
}

thread_local! {
    static ROUND_LOAD: std::cell::RefCell<RoundLoad> = std::cell::RefCell::new(RoundLoad::default());
}

/// Holds a whole round's load on this thread; dropping it forgets the load.
pub(super) struct RoundLoadGuard(());

impl RoundLoadGuard {
    /// Start the load pass.
    pub(super) fn load() -> Self {
        ROUND_LOAD.with(|load| {
            *load.borrow_mut() = RoundLoad { pass: LoadPass::Load, ..RoundLoad::default() };
        });
        Self(())
    }

    /// The load pass read every block: start the move pass. Returns the budget the held blocks
    /// charge (stored bytes, refs) when the load stopped at its cap, so the move pass moves exactly
    /// those; `None` when it held everything the round picked.
    pub(super) fn start_moving(&self) -> Option<(u64, usize)> {
        ROUND_LOAD.with(|load| {
            let mut load = load.borrow_mut();
            load.pass = LoadPass::Move;
            load.full.then_some((load.held_length, load.held_refs))
        })
    }
}

impl Drop for RoundLoadGuard {
    fn drop(&mut self) {
        ROUND_LOAD.with(|load| *load.borrow_mut() = RoundLoad::default());
    }
}

/// Whether this thread is in a whole round's load pass, where nothing may be written.
pub(super) fn round_is_loading() -> bool {
    ROUND_LOAD.with(|load| load.borrow().pass == LoadPass::Load)
}

/// A block's bytes for a round: read and held in the load pass, served in the move pass. The load
/// pass hands back an empty buffer, since nothing it reads is written. Once the load is full it reads
/// nothing more: those blocks wait for the next round.
fn read_through_round_load(
    address: &ElementEntry,
    element: Option<&str>,
    read: impl FnOnce() -> Option<Vec<u8>>,
) -> Option<Vec<u8>> {
    let pass = ROUND_LOAD.with(|load| load.borrow().pass);
    match pass {
        LoadPass::Off => read(),
        LoadPass::Load => {
            if ROUND_LOAD.with(|load| load.borrow().full) {
                return Some(Vec::new());
            }
            let bytes = read()?;
            ROUND_LOAD.with(|load| {
                let mut load = load.borrow_mut();
                let fits = load.held_bytes == 0
                    || load.held_bytes.saturating_add(bytes.len()) <= compaction_load_held_bytes();
                if !fits {
                    load.full = true;
                    return;
                }
                load.held_bytes += bytes.len();
                load.held_length = load.held_length.saturating_add(address.length());
                load.held_refs += 1;
                load.blocks
                    .entry((address.clone(), element.map(str::to_string)))
                    .or_default()
                    .bytes = Some(bytes);
            });
            Some(Vec::new())
        }
        LoadPass::Move => {
            let held = ROUND_LOAD.with(|load| {
                load.borrow_mut()
                    .blocks
                    .get_mut(&(address.clone(), element.map(str::to_string)))
                    .and_then(|block| block.bytes.take())
            });
            held.or_else(read)
        }
    }
}

/// Whether a block was cold when the round first asked, so the move pass reports what the load
/// pass saw rather than the cache the load pass warmed.
fn cold_through_round_load(address: &ElementEntry, element: Option<&str>, cold: impl FnOnce() -> bool) -> bool {
    let pass = ROUND_LOAD.with(|load| load.borrow().pass);
    match pass {
        LoadPass::Off => cold(),
        LoadPass::Load => {
            let cold = cold();
            ROUND_LOAD.with(|load| {
                load.borrow_mut()
                    .blocks
                    .entry((address.clone(), element.map(str::to_string)))
                    .or_default()
                    .cold = Some(cold);
            });
            cold
        }
        LoadPass::Move => ROUND_LOAD
            .with(|load| {
                load.borrow()
                    .blocks
                    .get(&(address.clone(), element.map(str::to_string)))
                    .and_then(|block| block.cold)
            })
            .unwrap_or_else(cold),
    }
}

/// `read_block_bytes`, with the test seam in front of it. Compiles to a direct call outside
/// tests: the hook exists only under `cfg(test)`, so no production round pays for it.
fn read_block_bytes_for_compaction(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    // WHICH BLOCK, which this function could not say and now must. The element stays `None` for the
    // reason spelled out below; what changed is that the OBJECT is stated from the key rather than
    // recovered from the address, so a relocation cannot read a block it cannot name.
    identity: BlockIdentity<'_>,
    routing_bucket: Option<u32>,
) -> Option<Vec<u8>> {
    #[cfg(test)]
    {
        let armed = FAIL_BLOCK_READ_AFTER.with(|cell| cell.get());
        if let Some(remaining) = armed {
            if remaining == 0 {
                return None;
            }
            FAIL_BLOCK_READ_AFTER.with(|cell| cell.set(Some(remaining - 1)));
        }
        let only = FAIL_ONLY_BLOCK_READ_AT.with(|cell| cell.get());
        if let Some(remaining) = only {
            FAIL_ONLY_BLOCK_READ_AT.with(|cell| cell.set(remaining.checked_sub(1)));
            if remaining == 0 {
                return None;
            }
        }
    }
    // `None`, AND THIS IS THE ONE PLACE IN THIS CHANGE THAT PASSES IT WITHOUT THE BLOCK BEING
    // A WHOLE OBJECT. Compaction walks the model maps, and for the container kinds those maps
    // are keyed by the element's VALUE (a set's member bytes, a zset's member, a list's
    // sequence) rather than by the element name the index filed the block under -- which is a
    // rendering of it: `member_element_name(member)` for a set and for a zset alike -- one tag byte
    // then the member, the score having left the zset string -- and `{:016x}` of the biased
    // sequence for a list.
    //
    // SET AND ZSET DO HAVE A SHARED RENDERER NOW, which this comment used to deny: both reach
    // `member_element_name` through `set_element_name` and `zset_element_name`. List and hash are still
    // spelled inline, so the drift argument below holds over those two rather than over all
    // four. Re-spelling them here would be a second copy of those rules, free to drift from the
    // originals, and an element name that drifted would be indistinguishable from this `None` in its
    // effect -- which is why the decision is unchanged even though one of its two reasons is.
    //
    // WHAT IT COSTS, stated rather than implied: the in-log fallback inside `read_block_bytes`
    // will not resolve a container ELEMENT block whose only durable copy is still a WAL record,
    // so compaction cannot relocate that block -- and the round FAILS.
    // The callers leave that block's address alone (`skip_unreadable`) and keep walking, so the
    // blocks behind it still move, and the round returns `Status::error("block_compaction_failed",
    // ...)` once the walk is done. That is what CP4 requires: a round that did not complete must
    // propagate, so the consistent partial index is durably committed, or reclaim purges a slab
    // the durable index still names. Do NOT make the round return success past an unreadable
    // block; the guard is
    // `part4::partial_compaction_failure_durably_persists_the_consistent_partial_index`. The
    // bytes are never wrong either way -- what is at stake is whether the failure stays loud.
    // Whole-object blocks, which is every `string` and `control_state`, are unaffected: `None`
    // is their actual element name.
    timed_copy_read(|| read_block_bytes(cache, block_store, shard_id, address, identity, routing_bucket))
}

/// `TS_COMPACTION_PHASE_TIMING=1` also sums the time the compaction copy spends in its block reads
/// (positioned read, decompression, checksum), per thread, so the copy phase can be split into read,
/// encode and write. Off by default: no clock is read unless it is on.
fn copy_read_timing_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        matches!(std::env::var("TS_COMPACTION_PHASE_TIMING").as_deref(), Ok("1") | Ok("true"))
    })
}

thread_local! {
    static COPY_READ_NS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn timed_copy_read<T>(read: impl FnOnce() -> T) -> T {
    if !copy_read_timing_on() {
        return read();
    }
    let started = std::time::Instant::now();
    let value = read();
    let spent = started.elapsed().as_nanos() as u64;
    COPY_READ_NS.with(|total| total.set(total.get().saturating_add(spent)));
    value
}

/// Nanoseconds this thread's compaction block reads spent since the last call; resets it.
pub(super) fn take_copy_read_ns() -> u64 {
    COPY_READ_NS.with(|total| total.replace(0))
}

/// How many elements one rewritten container block may hold.
///
/// A cap and not a target: the byte target below is what usually binds, and this stops a container
/// of tiny elements -- a set of eight-byte members, a hash of counters -- from putting tens of
/// thousands of them behind one address. Everything behind one address shares a cache entry, a
/// checksum and a read, so a block that holds the whole container turns every point read into a read
/// of the container.
///
/// 128 because that is the order the comparison design bounds its own delta chain at, and because
/// the measured saving is nearly all spent by then: `container_blocks`'s ladder puts a set of
/// eight-byte members at 12 bytes of framing per element at one per block and 3.1 at 128, and the
/// curve between 32 and 128 is worth half a byte.
pub const CONTAINER_BATCH_ELEMENT_CAP: usize = 128;

/// The byte target a rewritten container block is chunked against.
///
/// The SAME target the timestamped chunker uses (`context_block_target_bytes`), deliberately, so the
/// engine has one answer to "how big should a block be" rather than two that can drift. A container
/// block and a packed series block are read by the same block store through the same cache with the
/// same record header; nothing about a container makes a different size right, and a second constant
/// would be a second thing to tune.
fn container_batch_target_bytes() -> usize {
    crate::storage_config::context_block_target_bytes()
}

/// One element of a container, as compaction sees it: the bytes that name it, and where it lives.
///
/// The KEY BYTES and not the element name. The element name is a rendering of these -- hex for a set,
/// a score before that hex for a zset, the biased word for a list, the field name itself for a hash
/// -- and `container_blocks::element_name_from_element_key` is the one renderer for all four. Before it
/// existed, `read_block_bytes_for_compaction` documented at length why this function could not have
/// the element name: "There is no shared renderer to call; each write site spells it out inline.
/// Re-spelling them here would be a second copy of four rules, free to drift from the four
/// originals." There is a renderer now, so the caller hands over key bytes and this asks it.
pub(super) struct ContainerElementRef<'a> {
    key: DeferredContainerKey<'a>,
    pub(super) address: &'a mut ElementEntry,
}

enum DeferredContainerKey<'a> {
    Bytes(&'a [u8]),
    Inline([u8; 8]),
    Prefixed([u8; 8], &'a [u8]),
}

impl DeferredContainerKey<'_> {
    fn encode(self) -> Vec<u8> {
        match self {
            Self::Bytes(bytes) => bytes.to_vec(),
            Self::Inline(bytes) => bytes.to_vec(),
            Self::Prefixed(prefix, bytes) => {
                let mut key = Vec::with_capacity(prefix.len() + bytes.len());
                key.extend_from_slice(&prefix);
                key.extend_from_slice(bytes);
                key
            }
        }
    }
}

impl<'a> ContainerElementRef<'a> {
    pub(super) fn bytes(key: &'a [u8], address: &'a mut ElementEntry) -> Self {
        Self { key: DeferredContainerKey::Bytes(key), address }
    }

    pub(super) fn inline(key: [u8; 8], address: &'a mut ElementEntry) -> Self {
        Self { key: DeferredContainerKey::Inline(key), address }
    }

    pub(super) fn prefixed(prefix: [u8; 8], key: &'a [u8], address: &'a mut ElementEntry) -> Self {
        Self { key: DeferredContainerKey::Prefixed(prefix, key), address }
    }

    /// The element name a relocation of this element records in its `MovedBlock`, rendered the same
    /// way `flush_container_batch` renders it.
    pub(super) fn element_name(&self, model_id: &str) -> Option<String> {
        let spelling = super::container_blocks::ElementKeySpelling::for_kind(model_id)?;
        let key = match &self.key {
            DeferredContainerKey::Bytes(bytes) => bytes.to_vec(),
            DeferredContainerKey::Inline(bytes) => bytes.to_vec(),
            DeferredContainerKey::Prefixed(prefix, bytes) => {
                let mut key = Vec::with_capacity(prefix.len() + bytes.len());
                key.extend_from_slice(prefix);
                key.extend_from_slice(bytes);
                key
            }
        };
        super::container_blocks::element_name_from_element_key(spelling, &key)
    }
}

#[cfg(test)]
mod deferred_container_key_tests {
    use super::DeferredContainerKey;

    #[test]
    fn deferred_compaction_keys_preserve_encoded_bytes() {
        assert_eq!(DeferredContainerKey::Bytes(b"field").encode(), b"field");
        assert_eq!(DeferredContainerKey::Bytes(&[0, 255]).encode(), [0, 255]);
        let prefix = 17u64.to_be_bytes();
        assert_eq!(DeferredContainerKey::Inline(prefix).encode(), prefix);
        let mut expected = prefix.to_vec();
        expected.extend_from_slice(&[0, 255]);
        assert_eq!(DeferredContainerKey::Prefixed(prefix, &[0, 255]).encode(), expected);
    }
}

/// Rewrite a container's blocks as FEWER, LARGER blocks that each hold several elements.
///
/// # WHAT THIS CHANGES AND WHAT IT DOES NOT
///
/// It changes the BLOCK count and the ENTRY count falls with it. Several elements come to share one
/// address, and `block_index_handle` hashes the model spelling, the object key and that address and
/// nothing per-element, so entries converge on blocks -- `entry_count_versus_block_count`'s
/// `one_block_is_one_entry_because_the_handle_can_no_longer_name_an_element` holds the mechanism and
/// `container_blocks_are_batched::a_compaction_round_folds_a_containers_pages_and_folds_its_entry_
/// count_with_them` measures it through a round, 40 entries over 40 blocks before and 1 over 1 after.
///
/// THIS PARAGRAPH SAID THE OPPOSITE AND IT WAS TRUE WHEN IT WAS WRITTEN: "It changes the BLOCK count
/// and not the ENTRY count ... `block_index_handle` hashes the element name beside the address, so the
/// block index still holds one entry per element ... The entry count is a later stage's subject."
/// That later stage has landed -- `BlockIndex` has no element-name field -- so the entry count is
/// this round's subject too.
///
/// Block count is what a load path that reads every block pays, which is why it comes first: a replay
/// that read a block per element once read 987 MB off a 32 MB log, and the reason that was
/// affordable anywhere is that the timestamped kinds hold many items per block already.
///
/// # ONLY BLOCKS THIS ROUND WOULD HAVE MOVED ANYWAY
///
/// `should_relocate` is asked per element and an element it refuses is left where it is, its address
/// untouched, and is NOT pulled into a batch. So this adds no reads and no writes to a round: it
/// changes the shape of what a round was already going to rewrite. A round that relocates nothing
/// batches nothing.
///
/// # AND IT IS THE MIGRATION OFF UNFRAMED BLOCKS
///
/// A block written before `container_blocks` carries a bare value and no element key. Read through the
/// funnel with its element name it hands that value back, and this function writes it into a frame that
/// names it. So an old store becomes a framed one as it is compacted, without a migration pass of
/// its own.
///
/// # THE READ THAT MUST NOT BE SILENTLY EMPTY, AND MUST NOT BE SILENTLY SKIPPED EITHER
///
/// An element whose block cannot be read FAILS THE ROUND, which is what `compact_block_addresses`
/// does for the same case and is not what this function did when it was first written. Both halves
/// of that matter and they are different failures:
///
///   * contributing an EMPTY value to the batch would rewrite a live element as a zero-length one,
///     and it would read back as PRESENT AND EMPTY -- #1989's shape, and worse than a miss because a
///     miss is visible. That is why the read's failure arm is not an `unwrap_or_default`.
///   * SKIPPING the element and carrying on would be safe for the element and unsafe for the ROUND.
///     CP4 is the recorded reason: a round that hits an unreadable block must propagate the error so
///     the handler durably commits the consistent partial index, because a round that returns
///     success having quietly left the volatile index advanced past the durable one lets the
///     independent reclaim path purge a slab the durable index still names.
///     `part4::partial_compaction_failure_durably_persists_the_consistent_partial_index` is the
///     guard, and it caught exactly this: the first version of this function skipped, so the round
///     succeeded and that test's `result.is_err()` went red.
///
/// Whatever was already flushed stays flushed and its addresses stay moved -- that IS the consistent
/// partial the handler commits. The batch under construction when the read failed is dropped
/// unwritten, so its elements keep their own blocks.
/// `a_container_element_whose_block_cannot_be_read_fails_the_round_rather_than_folding_an_empty_value`
/// drives it.
#[allow(clippy::too_many_arguments)]
pub(super) fn compact_container_blocks_batched<'a>(
    block_store: &BlockStore,
    cache: &MultiLayerCache,
    shard_id: ShardId,
    model_id: &str,
    object_key: &str,
    routing_bucket: u32,
    elements: impl IntoIterator<Item = ContainerElementRef<'a>>,
    rewrite_stats: &mut CompactionRewriteStats,
) -> Result<(), Status> {
    let mut round = RoundAppends::default();
    stage_container_blocks_batched(
        block_store, cache, shard_id, model_id, object_key, routing_bucket, elements, rewrite_stats,
        &mut round,
    )?;
    round.write(block_store, shard_id, rewrite_stats)
}

/// The blocks one compaction round re-encodes, HELD until the round writes them all at once.
///
/// A round reads every block it moves and encodes each again for the target slab, as before; what
/// this changes is the write. Each block used to be appended the moment it was encoded: one writer
/// lock and one `write` per block. The round now stages them here, and [`RoundAppends::write`] hands
/// all of them to the block store in one call, which takes the writer lock once and issues one
/// `write` per stretch between slab rolls. The round's one durability barrier is where it was.
///
/// Nothing names a staged block until the write succeeds: every address, `MovedBlock` and cache
/// entry is filled in by `write`, after the block store has answered. So a round whose write fails
/// moves nothing, and every element keeps the block it had.
#[derive(Default)]
pub(super) struct RoundAppends<'a> {
    records: Vec<RoundRecord>,
    moves: Vec<StagedMove<'a>>,
}

struct RoundRecord {
    bytes: Vec<u8>,
    object_id: Option<u64>,
    routing_bucket: u32,
    ordinal: u32,
}

/// What a staged record becomes once it has an address.
enum StagedMove<'a> {
    /// One element's block, moved whole.
    Block {
        record: usize,
        model_id: String,
        object_key: String,
        destination: &'a mut ElementEntry,
        cold: bool,
    },
    /// Several container elements folded into one block.
    Batch {
        record: usize,
        model_id: String,
        object_key: String,
        spelling: super::container_blocks::ElementKeySpelling,
        object_id: Option<u64>,
        keys: Vec<Vec<u8>>,
        destinations: Vec<&'a mut ElementEntry>,
        cold: bool,
    },
}

impl<'a> RoundAppends<'a> {
    fn stage(&mut self, bytes: Vec<u8>, object_id: Option<u64>, routing_bucket: u32, ordinal: u32) -> usize {
        self.records.push(RoundRecord { bytes, object_id, routing_bucket, ordinal });
        self.records.len() - 1
    }

    /// Write every staged block in one call, then point each staged element at its new address.
    pub(super) fn write(
        self,
        block_store: &BlockStore,
        shard_id: ShardId,
        rewrite_stats: &mut CompactionRewriteStats,
    ) -> Result<(), Status> {
        if self.records.is_empty() || round_is_loading() {
            return Ok(());
        }
        #[cfg(test)]
        {
            let at = FAIL_ROUND_WRITE_AT.with(|cell| cell.get());
            if let Some(remaining) = at {
                FAIL_ROUND_WRITE_AT.with(|cell| cell.set(remaining.checked_sub(1)));
                if remaining == 0 {
                    return Err(Status::error("block_compaction_failed", "injected round write failure"));
                }
            }
        }
        let parts: Vec<crate::block_store::BlockAppendRecord<'_>> = self
            .records
            .iter()
            .map(|record| (record.bytes.as_slice(), record.object_id, Some(record.routing_bucket), record.ordinal))
            .collect();
        let addresses = block_store
            .append_blocks_of_objects_for_shard(shard_id, &parts)
            .map_err(|err| Status::error("block_compaction_failed", err.to_string()))?;
        drop(parts);
        #[cfg(test)]
        ROUND_WRITES.with(|writes| writes.set(writes.get() + 1));
        for staged in self.moves {
            match staged {
                StagedMove::Block { record, model_id, object_key, destination, cold } => {
                    let new_address = addresses[record].clone();
                    rewrite_stats.moved.push(MovedBlock {
                        model_id: model_id.clone(),
                        object_key,
                        element_name: None,
                        old: destination.clone(),
                        new: new_address.clone(),
                    });
                    *destination = new_address;
                    rewrite_stats.record(&model_id, cold);
                }
                StagedMove::Batch { record, model_id, object_key, spelling, object_id, keys, destinations, cold } => {
                    let new_address = &addresses[record];
                    for (destination, key) in destinations.into_iter().zip(keys.iter()) {
                        let element_name = super::container_blocks::element_name_from_element_key(spelling, key);
                        if crate::wal_record::is_wal_resident(destination.block_slab_id()) {
                            if let (Some(object_id), Some(element_name)) = (object_id, element_name.clone()) {
                                rewrite_stats.retired_container_wal_blocks.push((object_id, element_name));
                            }
                        }
                        rewrite_stats.moved.push(MovedBlock {
                            model_id: model_id.clone(),
                            object_key: object_key.clone(),
                            element_name,
                            old: destination.clone(),
                            new: new_address.clone(),
                        });
                        *destination = new_address.clone();
                        rewrite_stats.record(&model_id, cold);
                    }
                }
            }
        }
        // No cache fill: compaction leaves the cache to reads.
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    /// Block-store writes a compaction round made on this thread: one per round that moved anything.
    static ROUND_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many round writes this thread has made since the last call; resets the count.
#[cfg(test)]
pub(crate) fn take_round_writes_for_test() -> usize {
    ROUND_WRITES.with(|writes| writes.replace(0))
}

/// [`compact_container_blocks_batched`] without the write: reads and folds the elements as before and
/// stages each batch in `round`, which the caller writes once for the whole round.
#[allow(clippy::too_many_arguments)]
pub(super) fn stage_container_blocks_batched<'a>(
    block_store: &BlockStore,
    cache: &MultiLayerCache,
    shard_id: ShardId,
    model_id: &str,
    // THE OBJECT THESE BLOCKS BELONG TO, and one value for the whole call rather than one per
    // element -- the shape `compact_feature_block_addresses` already uses, for the same reason: the
    // caller is standing on one object and every element it hands over is an element OF that object.
    // `compact_block_addresses` carries a key per ITEM because its string arm walks a map of many
    // objects; these four arms do not.
    //
    // AND IT IS NOT OPTIONAL, because a [`BlockIdentity`] cannot be built without it. The read below
    // asks for ONE ELEMENT of a block, and a read handed only an element name and no object cannot say
    // which object's element it means.
    object_key: &str,
    routing_bucket: u32,
    elements: impl IntoIterator<Item = ContainerElementRef<'a>>,
    rewrite_stats: &mut CompactionRewriteStats,
    round: &mut RoundAppends<'a>,
) -> Result<(), Status> {
    let Some(spelling) = super::container_blocks::ElementKeySpelling::for_kind(model_id) else {
        // Not a kind whose blocks name an element, so there is nothing to batch by. Never reached
        // from the arms below, which are the four container kinds; stated rather than asserted
        // because a fifth kind added to those arms should degrade to doing nothing, not panic.
        return Ok(());
    };
    let target_bytes = container_batch_target_bytes();

    // One batch under construction: the items, the addresses that will point at it, and whether any
    // of its blocks was cold. Held as owned bytes because the frame is built from all of them at
    // once, after the last one is read.
    let mut items: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut destinations: Vec<&mut ElementEntry> = Vec::new();
    let mut batch_bytes = 0usize;
    let mut cold_in_batch = false;
    let mut batches = 0usize;
    let mut blocks_folded = 0usize;

    // The object id every element of this object already carries. #2019 made it the OBJECT's rather
    // than one of its elements, which is what lets one block stand for several elements at all: a
    // batched block can carry only one object id, and before #2019 that id named one element and
    // would have been wrong for the rest.
    let mut object_id: Option<u64> = None;

    for element in elements {
        if !rewrite_stats.should_relocate(element.address) {
            continue;
        }
        let key = element.key.encode();
        let element_name = match super::container_blocks::element_name_from_element_key(
            spelling,
            &key,
        ) {
            Some(element_name) => element_name,
            // A key this spelling cannot render names no element name, so no page can be found for it.
            // Counted by being skipped; the address is left alone.
            None => continue,
        };
        let Some(value) = read_through_round_load(element.address, Some(element_name.as_str()), || {
            read_block_bytes_for_container_element(
                cache,
                block_store,
                shard_id,
                element.address,
                // THE TERMS, NOT AN ID. The object comes from the key this call is standing on and the
                // element from the element name just rendered, so the identity is derived here from both
                // halves rather than recovered from the address -- which is what #2024 made the only
                // way to name a block, precisely so a relocation cannot read a block it cannot name.
                BlockIdentity::of(shard_id, model_id, object_key, Some(element_name.as_str())),
                routing_bucket,
            )
        }) else {
            rewrite_stats.skip_unreadable(element.address);
            continue;
        };
        let cold = cold_through_round_load(element.address, Some(element_name.as_str()), || {
            !block_memory_resident(cache, shard_id, element.address, Some(routing_bucket))
        });
        if object_id.is_none() {
            object_id = Some(stable_block_object_id(shard_id, model_id, object_key));
        }

        // Would this element take the batch past either bound? Flush first, so a batch is sealed
        // BEFORE it exceeds the target rather than after -- the same order the timestamped chunker
        // splits in.
        let item_bytes = key.len() + value.len() + 8;
        if !items.is_empty()
            && (items.len() >= CONTAINER_BATCH_ELEMENT_CAP
                || batch_bytes + item_bytes > target_bytes)
        {
            blocks_folded += stage_container_batch(
                model_id,
                spelling,
                object_key,
                routing_bucket,
                object_id,
                batches,
                &mut items,
                &mut destinations,
                &mut batch_bytes,
                &mut cold_in_batch,
                round,
            );
            batches += 1;
        }

        batch_bytes += item_bytes;
        cold_in_batch |= cold;
        items.push((key, value));
        destinations.push(element.address);
    }

    if !items.is_empty() {
        blocks_folded += stage_container_batch(
            model_id,
            spelling,
            object_key,
            routing_bucket,
            object_id,
            batches,
            &mut items,
            &mut destinations,
            &mut batch_bytes,
            &mut cold_in_batch,
            round,
        );
        batches += 1;
    }
    if !round_is_loading() {
        note_container_batch_round(batches, blocks_folded);
    }
    Ok(())
}

/// One element's VALUE out of the block its index entry names.
///
/// Through the read funnel WITH THE ELEMENT NAME NAMED IN THE IDENTITY, which is the one thing that
/// makes this different from `read_block_bytes_for_compaction`: that one builds its identity with
/// `None` for the element name and so gets the whole payload, because until `container_blocks` there was
/// no renderer to turn a model-map key into an element name. There is one now, so this asks for the
/// element and gets its value whether the stored block is framed or is a bare value from before the
/// frame existed -- `select_container_element` answers `NotFramed` for the second and the funnel
/// hands back the whole block, which for an unframed block IS the element.
fn read_block_bytes_for_container_element(
    cache: &MultiLayerCache,
    block_store: &BlockStore,
    shard_id: ShardId,
    address: &ElementEntry,
    identity: BlockIdentity<'_>,
    routing_bucket: u32,
) -> Option<Vec<u8>> {
    #[cfg(test)]
    {
        let armed = FAIL_BLOCK_READ_AFTER.with(|cell| cell.get());
        if let Some(remaining) = armed {
            if remaining == 0 {
                return None;
            }
            FAIL_BLOCK_READ_AFTER.with(|cell| cell.set(Some(remaining - 1)));
        }
        let only = FAIL_ONLY_BLOCK_READ_AT.with(|cell| cell.get());
        if let Some(remaining) = only {
            FAIL_ONLY_BLOCK_READ_AT.with(|cell| cell.set(remaining.checked_sub(1)));
            if remaining == 0 {
                return None;
            }
        }
    }
    timed_copy_read(|| read_block_bytes(
        cache,
        block_store,
        shard_id,
        address,
        identity,
        Some(routing_bucket),
    ))
}

/// Encode one batch and stage it in the round; [`RoundAppends::write`] points every contributing
/// address at it once the round's write has given it one. Returns how many blocks it folds.
#[allow(clippy::too_many_arguments)]
fn stage_container_batch<'a>(
    model_id: &str,
    spelling: super::container_blocks::ElementKeySpelling,
    object_key: &str,
    routing_bucket: u32,
    object_id: Option<u64>,
    batch_ordinal: usize,
    items: &mut Vec<(Vec<u8>, Vec<u8>)>,
    destinations: &mut Vec<&'a mut ElementEntry>,
    batch_bytes: &mut usize,
    cold_in_batch: &mut bool,
    round: &mut RoundAppends<'a>,
) -> usize {
    #[allow(unused_mut)]
    let mut borrowed: Vec<(&[u8], &[u8])> = items
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    #[cfg(test)]
    if borrowed.len() > 1 && MERGE_DROPS_AN_ELEMENT_FOR_PLANT.with(|plant| plant.get()) {
        // The block is written without its last element, while every key -- that one included --
        // is still pointed at it below.
        borrowed.pop();
    }
    // A load pass writes nothing, so it does not encode.
    let bytes = if round_is_loading() {
        Vec::new()
    } else {
        super::container_blocks::encode_container_block(spelling, &borrowed)
    };
    // WHICH block of its object this is, and it is the BATCH's ordinal rather than any element's.
    // #2008 threaded this so the record header and the address are built from ONE value, because
    // `decode_block_record` refuses a block whose two copies disagree. A batched block has one
    // header and one address, so it has one ordinal, and numbering batches is the only numbering
    // that stays true when the elements inside them move between blocks.
    let ordinal = u32::try_from(batch_ordinal).unwrap_or(u32::MAX);
    let record = round.stage(bytes, object_id, routing_bucket, ordinal);
    let folded = destinations.len();
    round.moves.push(StagedMove::Batch {
        record,
        model_id: model_id.to_string(),
        object_key: object_key.to_string(),
        spelling,
        object_id,
        keys: items.drain(..).map(|(key, _)| key).collect(),
        destinations: std::mem::take(destinations),
        cold: *cold_in_batch,
    });
    items.clear();
    *batch_bytes = 0;
    *cold_in_batch = false;
    folded
}

#[cfg(test)]
thread_local! {
    /// PLANT: a batch is encoded without its last element while that element's key is still
    /// pointed at it, so the element is lost. The merge test turns it on around one merge only,
    /// and must go red with it on. (Dropping the key too would not lose anything: keys and
    /// destinations are zipped, so the element would keep its old, still readable address.)
    pub(crate) static MERGE_DROPS_AN_ELEMENT_FOR_PLANT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}


/// Batches written and blocks folded into them, so a guard can assert a round actually batched.
///
/// A COUNTER AND NOT A DERIVED FIGURE. "Blocks went down" is measurable from the store, and it is
/// also what a round that relocated nothing reports, so a test that only looked at the store could
/// not tell batching from an idle round. These two say what this code DID.
static CONTAINER_BATCHES_WRITTEN: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static CONTAINER_BLOCKS_FOLDED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn note_container_batch_round(batches: usize, blocks_folded: usize) {
    CONTAINER_BATCHES_WRITTEN.fetch_add(batches as u64, std::sync::atomic::Ordering::Relaxed);
    CONTAINER_BLOCKS_FOLDED.fetch_add(blocks_folded as u64, std::sync::atomic::Ordering::Relaxed);
}

/// Batches written and element blocks folded into them since the last reset.
pub fn container_batch_counts() -> (u64, u64) {
    (
        CONTAINER_BATCHES_WRITTEN.load(std::sync::atomic::Ordering::Relaxed),
        CONTAINER_BLOCKS_FOLDED.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Forget the counts, so a test measures its own round.
pub fn reset_container_batch_counts() {
    CONTAINER_BATCHES_WRITTEN.store(0, std::sync::atomic::Ordering::Relaxed);
    CONTAINER_BLOCKS_FOLDED.store(0, std::sync::atomic::Ordering::Relaxed);
}

/// THE BUCKET AND THE KEY COME IN BESIDE EACH ADDRESS, because compaction reads and re-writes
/// blocks and the read is keyed by both.
///
/// The bucket used to come off the address and the key was never carried at all. A compaction round
/// walks a model map and every entry in that map belongs to one object key, so the caller has both
/// already -- what it did not have was a reason to say so. `Item = (u32, &str, &mut BlockAddress)`
/// makes the caller say them, and the compiler name any caller that cannot.
///
/// THE KEY IS THE ADDITION, and it is the same doctrine one term further. The relocation read needs
/// a [`BlockIdentity`], the identity is `(shard, kind, key)`, and `model_id` beside this parameter is
/// only two of those three. Every arm in `recovery_sweep_compact` was ALREADY deriving its bucket
/// from the key it is iterating, so no arm had to find one it did not have.
///
/// A `Cow` AND NOT A `&str`, FOR ONE ARM. Twelve of the thirteen arms iterate a map whose key IS the
/// object key and can lend it for the length of the walk. The ENTITY arm cannot: a block there is
/// filed under `context_entity_key(..)`, the collection key with the entity hash appended, which is
/// COMPOSED per entity and so is a temporary no borrow can outlive. `Cow` lets that arm hand over
/// the string it already builds -- it has always built one, to derive the bucket -- instead of
/// forcing every arm to allocate, or forcing that arm to collect the whole walk into a `Vec` first.
pub(super) fn compact_block_addresses<'a>(
    block_store: &BlockStore,
    cache: &MultiLayerCache,
    shard_id: ShardId,
    model_id: &str,
    addresses: impl IntoIterator<Item = (u32, std::borrow::Cow<'a, str>, &'a mut ElementEntry)>,
    rewrite_stats: &mut CompactionRewriteStats,
) -> Result<(), Status> {
    let mut round = RoundAppends::default();
    stage_block_addresses(block_store, cache, shard_id, model_id, addresses, rewrite_stats, &mut round)?;
    round.write(block_store, shard_id, rewrite_stats)
}

/// [`compact_block_addresses`] without the write: reads each block that moves and stages it, whole,
/// in `round`, which the caller writes once for the whole round.
pub(super) fn stage_block_addresses<'a>(
    block_store: &BlockStore,
    cache: &MultiLayerCache,
    shard_id: ShardId,
    model_id: &str,
    addresses: impl IntoIterator<Item = (u32, std::borrow::Cow<'a, str>, &'a mut ElementEntry)>,
    rewrite_stats: &mut CompactionRewriteStats,
    round: &mut RoundAppends<'a>,
) -> Result<(), Status> {
    for (routing_bucket, object_key, address) in addresses {
        if !rewrite_stats.should_relocate(address) {
            continue;
        }
        let cold_block = cold_through_round_load(address, None, || {
            !block_memory_resident(cache, shard_id, address, Some(routing_bucket))
        });
        let Some(bytes) = read_through_round_load(address, None, || {
            read_block_bytes_for_compaction(
                cache,
                block_store,
                shard_id,
                address,
                BlockIdentity::of(shard_id, model_id, object_key.as_ref(), None),
                Some(routing_bucket),
            )
        }) else {
            rewrite_stats.skip_unreadable(address);
            continue;
        };
        // Compaction REWRITES a block that already exists, so it keeps the id that block
        // already has. A block id is an index inside its object: taking a fresh one here would
        // give every block of a multi-block object the same index, and the index entries would
        // collide -- which reads back as a reload losing rows.
        let object_id = Some({
            #[cfg(test)]
            ShardGuardHeldForTest::note_block_copy();
            stable_block_object_id(shard_id, model_id, &object_key)
        });
        let ordinal = address.block_id().unwrap_or_default() as u32;
        let record = round.stage(bytes, object_id, routing_bucket, ordinal);
        round.moves.push(StagedMove::Block {
            record,
            model_id: model_id.to_string(),
            object_key: object_key.to_string(),
            destination: address,
            cold: cold_block,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn compact_feature_block_addresses(
    block_store: &BlockStore,
    cache: &MultiLayerCache,
    shard_id: ShardId,
    model_id: &str,
    // The object these series blocks belong to. One series is one object, so this is one value for
    // the whole call rather than one per address -- which is why it is a parameter here and a term
    // of the iterator item in `compact_block_addresses`.
    object_key: &str,
    // GENERIC OVER THE SERIES, same argument as the layout report above: this rewrites addresses
    // in place and reads them back, both of which the series trait names.
    series: &mut impl super::timestamped_series::TimestampedSeries,
    rewrite_stats: &mut CompactionRewriteStats,
    routing_bucket: u32,
) -> Result<(), Status> {
    let unique_addresses = super::storage_reporting::unique_timestamped_kv_block_addresses(series);
    let mut rewritten = HashMap::<ElementEntry, ElementEntry>::new();
    // ONE WRITE FOR THE SERIES. Every block of the series that moves is read first and kept here;
    // the block store then gets all of them in one call (one writer lock, one `write` per stretch
    // between slab rolls, at most one sync), and only then do the points name their new addresses.
    // A failed write moves none of this series' blocks.
    let mut pending: Vec<(ElementEntry, Vec<u8>, bool)> = Vec::new();
    for old_address in unique_addresses {
        if !rewrite_stats.should_relocate(&old_address) {
            continue;
        }
        let cold_block = cold_through_round_load(&old_address, None, || {
            !block_memory_resident(cache, shard_id, &old_address, Some(routing_bucket))
        });
        let Some(bytes) = read_through_round_load(&old_address, None, || {
            read_block_bytes_for_compaction(
                cache,
                block_store,
                shard_id,
                &old_address,
                BlockIdentity::of(shard_id, model_id, object_key, None),
                Some(routing_bucket),
            )
        }) else {
            rewrite_stats.skip_unreadable(&old_address);
            continue;
        };
        // A load pass writes nothing.
        if round_is_loading() {
            continue;
        }
        #[cfg(test)]
        ShardGuardHeldForTest::note_block_copy();
        pending.push((old_address, bytes, cold_block));
    }
    if pending.is_empty() {
        return Ok(());
    }
    let object_id = Some(stable_block_object_id(shard_id, model_id, object_key));
    let parts: Vec<crate::block_store::BlockAppendRecord<'_>> = pending
        .iter()
        .map(|(old_address, bytes, _)| {
            (
                bytes.as_slice(),
                object_id,
                Some(routing_bucket),
                old_address.block_id().unwrap_or_default() as u32,
            )
        })
        .collect();
    let addresses = block_store
        .append_blocks_of_objects_for_shard(shard_id, &parts)
        .map_err(|err| Status::error("block_compaction_failed", err.to_string()))?;
    drop(parts);
    for ((old_address, _, cold_block), new_address) in pending.into_iter().zip(addresses) {
        rewrite_stats.moved.push(MovedBlock {
            model_id: model_id.to_string(),
            object_key: object_key.to_string(),
            element_name: None,
            old: old_address.clone(),
            new: new_address.clone(),
        });
        rewritten.insert(old_address, new_address);
        rewrite_stats.record(model_id, cold_block);
    }
    for (_, address) in series.points_mut() {
        #[cfg(test)]
        FEATURE_ADDRESS_REMAP_VISITS.with(|visits| visits.set(visits.get() + 1));
        if let Some(new_address) = rewritten.get(address) {
            *address = new_address.clone();
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// THE RELOCATION HINT: which blocks a round would move, and WHY, asked one object at a time.
// ---------------------------------------------------------------------------------------------

/// The slabs a relocation round could actually empty.
///
/// A reclaim candidate is any slab carrying dead space, and that is TWO different situations the
/// maintenance round has never told apart:
///
///   - a slab with dead space that objects STILL HOLD BLOCKS ON. Only relocation empties it, so
///     it is compaction's job.
///   - a slab holding nothing but dead space. No object has a block left on it, so there is
///     nothing for compaction to relocate; destroying it is the COLLECTOR's job.
///
/// The second is the one a compaction round manufactures FOR ITSELF. A round relocates a slab's
/// live blocks onto a fresh one, and the slab it just emptied stays a reclaim candidate until the
/// collector destroys it. `stale_block_pressure` counts candidates without asking which kind they
/// are, so the round that emptied a slab is the reason the next round runs -- on a shard nobody
/// is writing to, for ever, each round persisting another index record.
///
/// No threshold here, and no shard-wide question about staleness or density: the three predicates
/// of that shape were each refused by the suite. This is the drain SET, and what makes a slab a
/// member of it is that some object still has a block there.
/// THE ONE slab a pass drains: the drainable slab with the least live data for its size.
///
/// A pass works on one slab until it is empty. Its utility is `live_physical_bytes /
/// physical_bytes` (a slab with no physical bytes counts as zero), and the slab with the lowest
/// utility is taken: it returns the most space for the bytes the pass has to rewrite. Ties go to the
/// lowest slab id. A slab no object holds a block on is never taken; that is the collector's. A slab
/// a writer is still filling is never taken either: only sealed slabs are candidates.
///
/// A slab holding more refs than one round moves is still taken whole: the pass keeps it across
/// rounds until it is empty, and the next pass picks again.
pub(super) fn compaction_selected_drain_candidates(
    reclaim_candidates: &[StorageReclaimCandidate],
) -> Vec<&StorageReclaimCandidate> {
    reclaim_candidates
        .iter()
        .filter(|candidate| candidate.live_block_refs > 0 && !candidate.writer_slab)
        .min_by(|left, right| {
            compare_slab_utility(left, right).then(left.block_slab_id.cmp(&right.block_slab_id))
        })
        .into_iter()
        .collect()
}

/// `live_physical_bytes / physical_bytes` of two slabs, compared exactly as a cross-product. A slab
/// with no physical bytes has utility zero.
fn compare_slab_utility(
    left: &StorageReclaimCandidate,
    right: &StorageReclaimCandidate,
) -> std::cmp::Ordering {
    match (left.physical_bytes, right.physical_bytes) {
        (0, 0) => std::cmp::Ordering::Equal,
        (0, _) => 0_u128.cmp(&(right.live_physical_bytes as u128)),
        (_, 0) => (left.live_physical_bytes as u128).cmp(&0),
        (left_total, right_total) => (left.live_physical_bytes as u128 * right_total as u128)
            .cmp(&(right.live_physical_bytes as u128 * left_total as u128)),
    }
}

/// The slabs a round will relocate off, as a set for membership tests.
///
/// Reads [`compaction_selected_drain_candidates`], so this and
/// [`compaction_relocatable_block_refs`] cannot disagree about which slabs the round is about --
/// they used to carry two independent copies of the same filter.
pub fn compaction_drain_block_slab_ids(
    reclaim_candidates: &[StorageReclaimCandidate],
) -> BTreeSet<u64> {
    compaction_selected_drain_candidates(reclaim_candidates)
        .into_iter()
        .map(|candidate| candidate.block_slab_id)
        .collect()
}

/// What a relocation round should move FOR THIS OBJECT, as indexes into `object_blocks`.
///
/// The decision belongs at this granularity and not to the shard. An object's blocks are worth
/// relocating when they sit on a slab the collector wants emptied, because vacating that slab is
/// the only thing a relocation achieves for them: `compact_block_addresses` copies a block's bytes
/// verbatim and appends them elsewhere, so a block that moves off a slab nobody is draining comes
/// out byte for byte what it went in as, on a slab that is now the one carrying dead space.
///
/// `model_id` is the second half of the question and has no answer to give yet IN THIS TREE, for
/// the reason just given -- every model's blocks are copied verbatim, so no model can improve
/// itself by being rewritten in place. A model that PACKED several element names into one block on
/// rewrite could, and this is where it says so: it would name its own blocks here whether or not
/// their slab is being drained. The hint carries a per-model tally so the answer stays
/// attributable when that arrives.
pub(super) fn compaction_object_block_hint(
    model_id: &str,
    object_blocks: &[ElementEntry],
    drain_block_slab_ids: &BTreeSet<u64>,
) -> Vec<usize> {
    let _ = model_id;
    object_blocks
        .iter()
        .enumerate()
        .filter(|(_, address)| drain_block_slab_ids.contains(&address.block_slab_id()))
        .map(|(index, _)| index)
        .collect()
}

/// The shard's answer, composed from the per-object ones. Walks the live block set once.
///
/// This is the NORMATIVE definition of the hint. The maintenance round does not call it -- it
/// takes the same number off the reclaim plan it has already built, which costs no walk at all --
/// and `the_relocation_hint_agrees_with_the_plan_it_is_taken_from` is what holds the two to the
/// same answer, so a change that separates them fails there rather than in a shipped round.
pub(super) fn compaction_relocation_hint_per_object(
    shard_id: ShardId,
    shard: &ShardState,
    reclaim_candidates: &[StorageReclaimCandidate],
) -> ShardCompactionRelocationHint {
    let drain_block_slab_ids = compaction_drain_block_slab_ids(reclaim_candidates);
    let mut object_blocks: BTreeMap<(String, String), Vec<ElementEntry>> = BTreeMap::new();
    for entry in collect_live_block_entries(shard) {
        object_blocks
            .entry((entry.kind.to_string(), entry.object_key.to_string()))
            .or_default()
            .push(entry.address);
    }
    let examined_object_count = object_blocks.len() as u64;
    let mut relocatable_object_count = 0_u64;
    let mut relocatable_block_refs = 0_u64;
    let mut by_model: BTreeMap<String, u64> = BTreeMap::new();
    for ((model_id, _object_key), blocks) in &object_blocks {
        let hint = compaction_object_block_hint(model_id, blocks, &drain_block_slab_ids);
        if hint.is_empty() {
            continue;
        }
        relocatable_object_count = relocatable_object_count.saturating_add(1);
        relocatable_block_refs = relocatable_block_refs.saturating_add(hint.len() as u64);
        *by_model.entry(model_id.clone()).or_default() += hint.len() as u64;
    }
    let collector_only_block_slab_ids = reclaim_candidates
        .iter()
        .filter(|candidate| candidate.live_block_refs == 0)
        .map(|candidate| candidate.block_slab_id)
        .collect::<Vec<_>>();
    ShardCompactionRelocationHint {
        shard_id,
        examined_object_count,
        relocatable_object_count,
        relocatable_block_refs,
        drain_block_slab_ids: drain_block_slab_ids.into_iter().collect(),
        collector_only_block_slab_ids,
        relocatable_block_refs_by_model: by_model,
    }
}

/// The same count, off the reclaim plan the maintenance round has already built.
///
/// `live_page_refs` on a candidate is the tally of live block addresses that landed on that slab,
/// summed over the same live block set `compaction_relocation_hint_per_object` walks -- so summing
/// it over the drain set is the per-object answer, aggregated, for no extra walk of the shard.
/// The round runs eight of those already; a ninth to ask whether it should run is not a trade
/// worth making on a loop that ticks every thirty seconds per shard.
pub fn compaction_relocatable_block_refs(reclaim_candidates: &[StorageReclaimCandidate]) -> u64 {
    // OVER THE SELECTED SET, not over every drainable candidate. This count is read as "what a
    // round will move"; summing slabs the round is not pointed at overstates it, and it used to
    // carry its own copy of the `live_block_refs > 0` filter, which is exactly how two answers to
    // one question drift apart.
    compaction_selected_drain_candidates(reclaim_candidates)
        .into_iter()
        .map(|candidate| candidate.live_block_refs)
        .fold(0_u64, |total, refs| total.saturating_add(refs))
}

#[cfg(test)]
mod compaction_selection_tests {
    use super::*;

    #[test]
    fn unchanged_feature_pages_skip_the_mutable_timestamp_remap() {
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"),
            root.path().join("indexes"),
        );
        engine.load_shard(1);
        assert!(engine.execute_durable(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureAppend {
                key: "series".into(),
                points: (0..1024).map(|timestamp_ms| FeaturePoint {
                    timestamp_ms, value: b"value".to_vec(),
                }).collect(),
            },
        }).status.ok);
        let writes = engine.block_store.stats().writes;
        FEATURE_ADDRESS_REMAP_VISITS.with(|visits| visits.set(0));
        engine.shards.with_state_mut(1, |state| {
            let state = state.unwrap();
            let before = serialize_index(state);
            let (start, end) = state.routing_range();
            let route = super::super::hashing::block_routing_bucket("series", start, end);
            let mut stats = CompactionRewriteStats::for_drain_round(
                u64::MAX, u64::MAX, usize::MAX, BTreeSet::new(),
            );
            let series = state.features_mut().get_mut("series").unwrap();
            assert_eq!(series.len(), 1024);
            compact_feature_block_addresses(
                &engine.block_store, &engine.cache.for_shard(1), 1, "feature", "series", series, &mut stats, route,
            ).unwrap();
            assert!(stats.decisions > 0, "the fixture must contain actual filed pages");
            assert_eq!(stats.rewritten_block_refs, 0);
            assert!(stats.moved.is_empty());
            assert_eq!(serialize_index(state), before);
        });
        FEATURE_ADDRESS_REMAP_VISITS.with(|visits| assert_eq!(visits.get(), 0));
        assert_eq!(engine.block_store.stats().writes, writes);
    }

    /// A SERIES MOVES ALL ITS BLOCKS IN ONE WRITE. Eight appends give the series several blocks;
    /// a round that moves all of them must reach the slab once, not once per block, and every point
    /// must then name a block the round wrote.
    #[test]
    fn a_series_moves_its_blocks_in_one_write() {
        let root = tempfile::tempdir().unwrap();
        let engine = TemporalEngine::with_local_dirs(
            16 << 20, root.path().join("cache"), root.path().join("blocks"),
            root.path().join("indexes"),
        );
        engine.load_shard(1);
        for batch in 0..8 {
            assert!(engine.execute_durable(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureAppend {
                    key: "series".into(),
                    points: (batch * 128..(batch + 1) * 128).map(|timestamp_ms| FeaturePoint {
                        timestamp_ms, value: format!("value-{timestamp_ms}").into_bytes(),
                    }).collect(),
                },
            }).status.ok);
        }
        engine.shards.with_state_mut(1, |state| {
            let state = state.unwrap();
            let (start, end) = state.routing_range();
            let route = super::super::hashing::block_routing_bucket("series", start, end);
            let mut stats = CompactionRewriteStats::for_round(u64::MAX, u64::MAX, usize::MAX);
            let series = state.features_mut().get_mut("series").unwrap();
            let _ = crate::block_store::take_owned_slab_writes_for_test();
            compact_feature_block_addresses(
                &engine.block_store, &engine.cache.for_shard(1), 1, "feature", "series", series, &mut stats, route,
            ).unwrap();
            let writes = crate::block_store::take_owned_slab_writes_for_test();
            assert!(
                stats.rewritten_block_refs >= 2,
                "the fixture must give the series several blocks, or one write per block is one write: {}",
                stats.rewritten_block_refs
            );
            assert_eq!(writes, 1, "a series of {} blocks reached the slab {writes} times", stats.rewritten_block_refs);
            let moved_to = stats.moved.iter().map(|moved| moved.new.clone()).collect::<std::collections::HashSet<_>>();
            for (_, address) in series.points_mut() {
                assert!(moved_to.contains(address), "a point still names a block the round did not write");
            }
        });
    }

    fn address_on(block_slab_id: u64, length: u64) -> ElementEntry {
        ElementEntry::from_parts(block_slab_id, 0, length, Some(0), Some(1))
    }

    fn candidate(block_slab_id: u64, live_block_refs: u64) -> StorageReclaimCandidate {
        StorageReclaimCandidate {
            block_slab_id,
            live_block_refs,
            ..StorageReclaimCandidate::default()
        }
    }

    /// A candidate with a size and its live share, which is what the selection reads.
    fn sized_candidate(
        block_slab_id: u64,
        live_block_refs: u64,
        live_physical_bytes: u64,
        physical_bytes: u64,
    ) -> StorageReclaimCandidate {
        StorageReclaimCandidate {
            block_slab_id,
            live_block_refs,
            live_physical_bytes,
            physical_bytes,
            stale_physical_bytes: physical_bytes - live_physical_bytes,
            ..StorageReclaimCandidate::default()
        }
    }

    /// A PASS DRAINS ONE SLAB: THE ONE WITH THE LEAST LIVE DATA FOR ITS SIZE.
    ///
    /// Four drainable slabs and one the collector owns. The pass must name exactly one slab, the
    /// drainable one with the lowest live share, however few refs it holds and however many the
    /// others hold; an empty slab is never named; ties go to the lowest slab id; and a slab holding
    /// more refs than a whole round is still named, since the pass keeps it across rounds.
    #[test]
    fn a_pass_drains_the_one_slab_with_the_least_live_data() {
        let candidates = vec![
            sized_candidate(1, 900, 800, 1_000), // 80% live
            sized_candidate(2, 3, 300, 1_000),   // 30% live
            sized_candidate(3, 40, 100, 1_000),  // 10% live: the one
            sized_candidate(4, 0, 0, 1_000),     // nothing live: the collector's
            sized_candidate(5, 7, 500, 1_000),   // 50% live
        ];
        assert_eq!(
            compaction_drain_block_slab_ids(&candidates),
            [3_u64].into_iter().collect::<BTreeSet<_>>(),
            "the pass must drain only the slab with the lowest live share"
        );
        assert_eq!(
            compaction_relocatable_block_refs(&candidates),
            40,
            "the count a round reads must be the picked slab's refs and nothing else"
        );

        // Ties go to the lowest slab id, so the pick does not depend on input order.
        let tied = vec![sized_candidate(8, 5, 100, 1_000), sized_candidate(6, 9, 200, 2_000)];
        assert_eq!(
            compaction_drain_block_slab_ids(&tied),
            [6_u64].into_iter().collect::<BTreeSet<_>>()
        );

        // A slab bigger than a whole round is still picked.
        let only_expensive =
            vec![sized_candidate(9, COMPACTION_ROUND_BLOCK_REFS as u64 * 4, 10, 1_000)];
        assert_eq!(
            compaction_drain_block_slab_ids(&only_expensive),
            [9_u64].into_iter().collect::<BTreeSet<_>>()
        );

        // Nothing drainable, nothing picked.
        assert!(compaction_drain_block_slab_ids(&[sized_candidate(4, 0, 0, 1_000)]).is_empty());
    }

    /// ONLY A SEALED SLAB IS A CANDIDATE. The slab a writer is still filling has the lowest live
    /// share here and would win the pick, so it must be passed over for the next-lowest sealed one;
    /// alone, it is not picked at all.
    #[test]
    fn a_pass_never_picks_a_slab_a_writer_is_still_filling() {
        let mut filling = sized_candidate(7, 5, 10, 1_000); // 1% live, and a writer's slab
        filling.writer_slab = true;
        let candidates = vec![filling.clone(), sized_candidate(3, 40, 100, 1_000)];
        assert_eq!(
            compaction_drain_block_slab_ids(&candidates),
            [3_u64].into_iter().collect::<BTreeSet<_>>(),
            "the pass picked the slab a writer is still filling"
        );
        assert_eq!(compaction_relocatable_block_refs(&candidates), 40);
        assert!(compaction_drain_block_slab_ids(std::slice::from_ref(&filling)).is_empty());
    }

    /// A block left where it is because nobody asked for its slab is NOT work left behind.
    ///
    /// `should_relocate` tests the drain set BEFORE the budget, and the doc comment there says why
    /// in one line: `left_work_behind` reads `skipped_by_budget`, and that flag is what keeps a
    /// round OPEN for the next one. Charge a block nobody will ever want moved to the budget
    /// counter and the round reports unfinished for ever -- on an idle shard, every thirty
    /// seconds, each round persisting another whole served index.
    ///
    /// The existing drain tests cannot see this. They run on the shipped budget (2,048 refs)
    /// against fixtures of ~1,200 refs, so the budget never binds and the two orders are
    /// indistinguishable. Distinguishing them needs a round whose budget is ALREADY spent while
    /// blocks outside the drain set remain -- which is what this asks for directly.
    ///
    /// Mutation-verified: swapping the two checks in `should_relocate` passed all twenty
    /// compaction tests in the suite and fails here.
    #[test]
    fn a_spent_draining_round_charges_off_drain_set_blocks_to_the_drain_counter() {
        let drained: BTreeSet<u64> = [7_u64].into_iter().collect();

        // POSITIVE CONTROL: the budget counter can see an exhausted budget, because here is one.
        // Without this the assertion below is satisfied just as well by a counter that never
        // increments, and by a `left_work_behind` wired to a constant.
        let mut spent_on_drain_set = CompactionRewriteStats::for_drain_round(99, 0, 0, drained.clone());
        assert!(
            !spent_on_drain_set.should_relocate(&address_on(7, 64)),
            "a round with no budget left must decline a block even on a slab it wants emptied",
        );
        assert_eq!(
            spent_on_drain_set.skipped_by_budget, 1,
            "the budget counter did not move for a block ON the drain set, so this test cannot \
             tell the two counters apart",
        );
        assert!(
            spent_on_drain_set.left_work_behind(),
            "a round that declined a block it wanted, for want of budget, must stay open",
        );

        // THE ASSERTION. Same exhausted budget, a block OUTSIDE the drain set.
        let mut spent_off_drain_set = CompactionRewriteStats::for_drain_round(99, 0, 0, drained);
        assert!(
            !spent_off_drain_set.should_relocate(&address_on(3, 64)),
            "a block on a slab nobody asked to empty must not move",
        );
        assert_eq!(
            spent_off_drain_set.skipped_off_drain_set, 1,
            "a block outside the drain set was not counted as declined",
        );
        assert_eq!(
            spent_off_drain_set.skipped_by_budget, 0,
            "a block outside the drain set was charged to the BUDGET counter. The drain-set test \
             has to come first: `left_work_behind` reads this counter to keep the round open, and \
             a round kept open by blocks nobody will ever want moved never closes",
        );
        assert!(
            !spent_off_drain_set.left_work_behind(),
            "declining a block off the drain set left the round open, so the periodic loop will \
             re-issue it for ever on a shard nobody is writing to",
        );
    }

    /// The two slab lists the relocation hint reports are answers to different questions, and a
    /// slab cannot be in both.
    ///
    /// `drain_block_slab_ids` is "relocation can empty this", `collector_only_block_slab_ids` is
    /// "nothing is left here to relocate, destroy it". The whole of #1627 is that those are
    /// different, and the membership test that separates them is `live_block_refs > 0` in
    /// `compaction_drain_block_slab_ids`. Dropping that filter puts every reclaim candidate in
    /// both lists at once.
    ///
    /// Mutation-verified: dropping the filter passed all twenty compaction tests in the suite --
    /// the gate reads a DIFFERENT function with its own copy of the same filter, and the hint's
    /// per-object count is unchanged because an empty slab contributes no objects. Only the
    /// reported sets move, and nothing was reading them.
    #[test]
    fn the_drain_set_and_the_collector_only_set_never_name_the_same_slab() {
        let candidates = vec![
            candidate(1, 4),
            candidate(2, 0),
            candidate(3, 7),
            candidate(4, 0),
        ];

        let drain = compaction_drain_block_slab_ids(&candidates);
        let collector_only = candidates
            .iter()
            .filter(|candidate| candidate.live_block_refs == 0)
            .map(|candidate| candidate.block_slab_id)
            .collect::<BTreeSet<_>>();

        // DENOMINATORS. Two empty sets are trivially disjoint, and a plan with candidates of only
        // one kind cannot show the split at all.
        assert!(
            !drain.is_empty(),
            "no slab carries live refs, so the drain set is empty and disjointness proves nothing",
        );
        assert!(
            !collector_only.is_empty(),
            "no slab is empty, so there is no collector-only set to be disjoint FROM",
        );

        let both = drain.intersection(&collector_only).copied().collect::<Vec<_>>();
        assert!(
            both.is_empty(),
            "slab(s) {both:?} are named as drainable AND as collector-only. A slab holding nothing \
             but dead space has no block for a relocation to move: putting it in the drain set is \
             how compaction comes to run on its own residue",
        );
        // Slabs 1 and 3 both hold live refs and have no size, so both have utility zero and the
        // lower id is the one slab the pass drains.
        assert_eq!(
            drain,
            [1_u64].into_iter().collect::<BTreeSet<_>>(),
            "the drain set must be the one slab, among those some object still holds a block on, \
             with the least live data",
        );

        // And the sum the gate reads agrees with the set, over the same plan.
        assert_eq!(
            compaction_relocatable_block_refs(&candidates),
            4,
            "the gate's count must be the live refs on the drain set and nothing else",
        );
    }

    /// A round must still hold the shard write guard when it PUBLISHES its durable index, not
    /// merely when it encodes it.
    ///
    /// `the_compaction_flush_stays_inside_its_write_guard` pins the invariant by counting encodes
    /// taken inside the region, and an encode is the first of three steps: encode, persist the
    /// base index, append to the index log. Dropping the guard after the encode satisfies that
    /// count exactly and still opens the window the invariant exists to close -- a concurrent
    /// `storage_lifecycle_plan` reading a volatile live set that no longer names the vacated
    /// slabs, while the durable index that does name them has not been written yet. Compaction
    /// advances no `applied_wal_sequence` and emits no record, so a crash there is unrecoverable.
    ///
    /// Mutation-verified: inserting `drop(shards)` between the encode and `persist_index_bytes`
    /// passed all twenty compaction tests in the suite, the named guard among them.
    #[test]
    fn a_compaction_round_publishes_its_durable_index_under_the_write_guard() {
        const RECORDS: usize = 64;

        // POSITIVE CONTROL: the predicate the seam reads is capable of saying `false`, because
        // here it does. Without this, `Some(true)` below is satisfied by a predicate stuck on.
        assert!(
            !crate::engine::recovery_sweep_compact::shard_write_guard_held_for_test(),
            "this thread holds a shard write guard before the round even starts, so the \
             observation below cannot distinguish the region from its outside",
        );

        let dir = tempfile::tempdir().unwrap();
        let engine = crate::engine::TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        engine.load_shard(1);
        for index in 0..RECORDS {
            let response = engine.execute(crate::types::ExecuteRequest {
                shard_id: 1,
                command: crate::types::Command::StringSet {
                    key: format!("publish-guard-{index:05}"),
                    value: vec![b'v'; 64],
                },
            });
            assert!(response.status.ok, "write {index}: {:?}", response.status);
        }

        crate::engine::recovery_sweep_compact::reset_compaction_flush_publish_observation_for_test();
        // The guarded relocation path publishes under the write guard.
        // The sliced path has its own relocation records and source pins.
        let report = engine
            .compact_shard_blocks_relocating(1, u64::MAX, usize::MAX, None)
            .expect("compaction round must succeed");

        // DENOMINATOR. A round that published nothing, or moved nothing, says nothing about where
        // the publish happened.
        assert!(
            report.rewritten_block_refs > 0,
            "the round relocated no block refs, so this measures nothing",
        );
        let observed =
            crate::engine::recovery_sweep_compact::compaction_flush_published_under_guard_for_test();
        assert!(
            observed.is_some(),
            "the round never reached its publish, so the observation is vacuous",
        );

        // THE ASSERTION.
        assert_eq!(
            observed,
            Some(true),
            "compaction published its durable index with the shard write guard already dropped. \
             The encode being inside the region is not enough: the relocations this publishes are \
             in NO log, so between the drop and the write a storage cycle can reclaim the slabs \
             this round vacated while the on-disk index still names them",
        );

        // Also run the public sliced path and reopen without unloading.
        engine.block_store().roll_slab_for_shard(1).unwrap();
        assert!(engine.compact_shard_blocks(1).unwrap().rewritten_block_refs > 0);
        assert!(engine.list_bucket_dump_manifests(1).is_empty());
        drop(engine);
        let reopened = crate::engine::TemporalEngine::with_local_dirs(
            16 * 1024 * 1024,
            dir.path().join("fresh-cache"),
            dir.path().join("blocks"),
            dir.path().join("indexes"),
        );
        reopened.load_shard(1);
        for index in 0..RECORDS {
            let response = reopened.execute(crate::types::ExecuteRequest {
                shard_id: 1,
                command: crate::types::Command::StringGet {
                    key: format!("publish-guard-{index:05}"),
                },
            });
            assert!(response.status.ok);
            assert_eq!(response.response, crate::types::CommandResponse::Bytes {
                value: Some(vec![b'v'; 64]),
            });
        }
    }
}
