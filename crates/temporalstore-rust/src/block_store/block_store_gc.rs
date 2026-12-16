// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! BlockStore garbage-collection methods, extracted from block_store.rs.

use super::*;

/// The per-slab live figures a reader consults: the table the shard indexes keep on their
/// mutation path when every loaded shard is attached to it, else the last published snapshot.
#[derive(Clone)]
pub(super) enum LiveTally {
    Kept(Arc<SlabLiveStats>),
    Published(Arc<BTreeMap<u64, BlockStoreSlabLive>>),
}

impl LiveTally {
    pub(super) fn get(&self, block_slab_id: u64) -> Option<BlockStoreSlabLive> {
        match self {
            LiveTally::Kept(stats) => stats.get(block_slab_id).map(|live| BlockStoreSlabLive {
                live_block_refs: live.block_refs,
                live_bytes: live.bytes,
            }),
            LiveTally::Published(published) => published.get(&block_slab_id).copied(),
        }
    }
}

impl BlockStore {
    /// The table the shard indexes keep per slab. One per store, shared by every engine on it.
    pub fn slab_live_stats(&self) -> Arc<SlabLiveStats> {
        Arc::clone(&self.read_view.slab_live)
    }

    /// What a reader of live bytes should consult. The kept table wins whenever it is ready;
    /// `None` means no figure at all, which every reader treats as unknown.
    pub(super) fn live_tally(&self, inner: &BlockStoreInner) -> Option<LiveTally> {
        if self.read_view.slab_live.is_ready() {
            return Some(LiveTally::Kept(Arc::clone(&self.read_view.slab_live)));
        }
        inner.live_block_bytes.clone().map(LiveTally::Published)
    }

    /// Take the per-slab live tally the INDEX maintains.
    ///
    /// Publishing rather than deriving, because the store has no way to derive it: a block dies
    /// when an index entry stops naming it, and that event never reaches here. The index keeps a
    /// running tally on its own mutation path and hands a snapshot over; this only reads it.
    ///
    /// Idempotent, and the last publish wins. Cheap: one map, once per maintenance round, sized
    /// by SLABS rather than by blocks.
    pub fn publish_live_block_bytes(&self, live: BTreeMap<u64, BlockStoreSlabLive>) {
        let live = Arc::new(live);
        let retired = {
            let mut inner = self.catalog();
            inner.live_block_bytes.replace(live)
        };
        drop(retired);
    }

    /// What was last published, or `None` if nothing ever was.
    pub fn published_live_block_bytes(&self) -> Option<BTreeMap<u64, BlockStoreSlabLive>> {
        if self.read_view.slab_live.is_ready() {
            return Some(
                self.read_view
                    .slab_live
                    .snapshot()
                    .into_iter()
                    .map(|(id, live)| {
                        (id, BlockStoreSlabLive { live_block_refs: live.block_refs, live_bytes: live.bytes })
                    })
                    .collect(),
            );
        }
        let snapshot = {
            let inner = self.inner.lock().expect("block store lock poisoned");
            inner.live_block_bytes.clone()
        };
        snapshot.map(|live| (*live).clone())
    }

    /// Whether a writer is still filling this slab (or holds it for one), so it is not sealed.
    pub(crate) fn is_writer_slab(&self, block_slab_id: u64) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner.protects_writer_slab(block_slab_id)
    }

    /// Whether the collector is worth running now: the live fraction over noncurrent slabs
    /// against `threshold_basis_points`. O(slabs), one lock, no file is opened and no block read.
    ///
    /// The denominator is each slab descriptor's `logical_bytes` and the numerator the published
    /// per-slab live tally. Nothing published is `ready == false`, which the evaluator reads as due:
    /// an unknown is never a reason to skip a round.
    pub fn reclaim_gate(&self, threshold_basis_points: u64) -> ReclaimGate {
        let inner = self.inner.lock().expect("block store lock poisoned");
        // A SLAB ALREADY SET ASIDE OR PURGED IS NOT COLLECTABLE, and counting it (all its logical
        // bytes, none live) held the gate due while anything sat in quarantine, so every idle call
        // of every shard built a round.
        #[cfg(test)]
        let counts_set_aside = std::env::var_os("TS_PLANT_GATE_COUNTS_QUARANTINE").is_some();
        #[cfg(not(test))]
        let counts_set_aside = false;
        let set_aside = |state: &BlockStoreSlabState| {
            !counts_set_aside
                && matches!(state, BlockStoreSlabState::DelayedDestroy | BlockStoreSlabState::Purged)
        };
        let counted = |id: u64| {
            !inner.protects_writer_slab(id)
                && inner.slabs.get(&id).is_none_or(|slab| !set_aside(&slab.state))
        };
        let logical: u64 = inner
            .slabs
            .iter()
            .filter(|(id, slab)| !inner.protects_writer_slab(**id) && !set_aside(&slab.state))
            .fold(0_u64, |sum, (_, slab)| sum.saturating_add(stored_record_bytes(&slab)));
        match self.live_tally(&inner) {
            // O(slabs in the catalog), one atomic read apiece; no shard guard.
            Some(tally @ LiveTally::Kept(_)) => {
                let live: u64 = inner
                    .slabs
                    .keys()
                    .filter(|id| counted(**id))
                    .filter_map(|id| tally.get(*id))
                    .fold(0_u64, |sum, slab| sum.saturating_add(slab.live_bytes));
                evaluate_reclaim_gate(live, logical, true, threshold_basis_points)
            }
            Some(LiveTally::Published(published)) => {
                let live: u64 = published
                    .iter()
                    .filter(|(id, _)| counted(**id))
                    .fold(0_u64, |sum, (_, slab)| sum.saturating_add(slab.live_bytes));
                evaluate_reclaim_gate(live, logical, true, threshold_basis_points)
            }
            None => evaluate_reclaim_gate(0, logical, false, threshold_basis_points),
        }
    }

    /// THE GATE ONE SHARD'S SLAB COLLECTION ASKS: its own sealed slabs, as
    /// [`Self::pick_reclaim_victim`] weighs them, so one shard's dead space never makes another
    /// shard's tick build a round. Slabs with no owner (a store written before slabs had owners)
    /// belong to no shard, so a separate gate over the unowned sealed slabs alone is asked too, and
    /// whichever is due answers: those slabs are still collected, by any shard's round.
    pub fn shard_reclaim_gate(&self, shard_id: u64, threshold_basis_points: u64) -> ReclaimGate {
        // Planted: the store-wide gate answers for every shard
        // (`one_shards_dead_space_does_not_make_another_shards_tick_build_a_round` must fail).
        #[cfg(test)]
        if std::env::var_os("TS_PLANT_SLAB_GATE_IS_STORE_WIDE").is_some() {
            return self.reclaim_gate(threshold_basis_points);
        }
        let own = self.pick_reclaim_victim(shard_id, threshold_basis_points).gate;
        if own.due && own.logical_bytes > 0 {
            return own;
        }
        let inner = self.inner.lock().expect("block store lock poisoned");
        let tally = self.live_tally(&inner);
        let (mut live, mut logical) = (0_u64, 0_u64);
        for (id, slab) in inner.slabs.iter() {
            if slab.owner_shard_id.is_some()
                || slab.state != BlockStoreSlabState::Sealed
                || inner.protects_writer_slab(*id)
            {
                continue;
            }
            let bytes = stored_record_bytes(&slab);
            logical = logical.saturating_add(bytes);
            live = live.saturating_add(
                tally.as_ref().and_then(|tally| tally.get(*id)).map_or(0, |live| live.live_bytes).min(bytes),
            );
        }
        let unowned = evaluate_reclaim_gate(live, logical, tally.is_some(), threshold_basis_points);
        if unowned.due && unowned.logical_bytes > 0 { unowned } else { own }
    }

    /// THE NEXT SLAB TO EMPTY, for one shard, and the gate that decides whether to empty any.
    ///
    /// Over the shard's SEALED slabs only (the writer's slab and any slab a writer still holds are
    /// left out of both the pick and the totals): the utility is the kept live tally over each
    /// slab's logical bytes, the gate is the shard's summed live over summed logical against
    /// `threshold_basis_points`, and the pick is the sealed slab with the lowest utility. When the
    /// gate is not due there is no pick. O(the shard's slabs), one catalog lock, no file opened and
    /// no shard guard: every input is a figure kept on the write path.
    pub fn pick_reclaim_victim(&self, shard_id: u64, threshold_basis_points: u64) -> ReclaimPick {
        let inner = self.inner.lock().expect("block store lock poisoned");
        let tally = self.live_tally(&inner);
        let mut live_total = 0_u64;
        let mut logical_total = 0_u64;
        // (utility in basis points, slab id): the lowest utility wins, the lower id on a tie.
        let mut lowest: Option<(u128, u64)> = None;
        for id in inner.slabs.owned_slab_ids(shard_id) {
            if inner.protects_writer_slab(id) {
                continue;
            }
            let Some(descriptor) = inner.slabs.get(&id) else { continue };
            if descriptor.state != BlockStoreSlabState::Sealed {
                continue;
            }
            let logical = stored_record_bytes(&descriptor);
            drop(descriptor);
            let live = tally
                .as_ref()
                .and_then(|tally| tally.get(id))
                .map_or(0, |slab| slab.live_bytes)
                .min(logical);
            live_total = live_total.saturating_add(live);
            logical_total = logical_total.saturating_add(logical);
            let utility = if logical == 0 { 0 } else { u128::from(live) * 10_000 / u128::from(logical) };
            if lowest.is_none_or(|(best, _)| utility < best) {
                lowest = Some((utility, id));
            }
        }
        let gate = evaluate_reclaim_gate(live_total, logical_total, tally.is_some(), threshold_basis_points);
        ReclaimPick {
            victim: if gate.due { lowest.map(|(_, id)| id) } else { None },
            lowest: lowest.map(|(utility, id)| (id, utility as u64)),
            gate,
        }
    }

    /// THE QUARANTINED SLABS ONE SHARD'S PURGE MAY ACT ON: the slabs set aside that this shard owns,
    /// and those with no owner at all (a store written before slabs had owners). Read from the
    /// catalog alone. A slab whose owner has not loaded yet has no catalog row and is not listed, so
    /// it waits for its owner's purge.
    pub(crate) fn quarantined_slab_ids_for_owner(&self, shard_id: u64) -> Vec<u64> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner
            .slabs
            .iter()
            .filter(|(_, slab)| {
                slab.state == BlockStoreSlabState::DelayedDestroy
                    && slab.owner_shard_id.is_none_or(|owner| owner == shard_id)
            })
            .map(|(id, _)| *id)
            .collect()
    }

    pub(crate) fn has_quarantined_slab_for_owner(&self, shard_id: u64) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        let has_quarantined_slab = inner.slabs.values().any(|slab| {
            slab.state == BlockStoreSlabState::DelayedDestroy
                && slab.owner_shard_id.is_none_or(|owner| owner == shard_id)
        });
        has_quarantined_slab
    }

    /// Record that `shard_id`'s purge checked these slabs of its own slice against the live set.
    /// `checked` is the slice as listed BEFORE the purge, so a slab set aside while the purge ran
    /// is not recorded as checked; of those, only the ones still in quarantine are kept.
    pub(crate) fn note_owned_quarantine_checked(&self, shard_id: u64, checked: &[u64]) {
        let mut inner = self.inner.lock().expect("block store lock poisoned");
        let still = checked
            .iter()
            .copied()
            .filter(|id| {
                inner.slabs.get(id).is_some_and(|slab| {
                    slab.state == BlockStoreSlabState::DelayedDestroy
                        && slab.owner_shard_id.is_none_or(|owner| owner == shard_id)
                })
            })
            .collect::<BTreeSet<_>>();
        inner.quarantine_owner_checked.insert(shard_id, still);
    }

    /// WHETHER `shard_id`'s OWN PURGE HAS NOTHING TO DO: every slab of its slice was checked by its
    /// last complete purge and none can have aged past `min_age_ms`. An empty slice that was
    /// recorded answers true. A shard with no record (a fresh process), a slab of the slice that
    /// arrived since, a slab with no known arrival time and a `min_age_ms` of zero all answer
    /// false, so every doubt costs a purge that looks.
    pub(crate) fn owned_quarantine_waits_for_age(&self, shard_id: u64, min_age_ms: u64) -> bool {
        if min_age_ms == 0 {
            return false;
        }
        let inner = self.inner.lock().expect("block store lock poisoned");
        let Some(checked) = inner.quarantine_owner_checked.get(&shard_id) else {
            return false;
        };
        let now = now_unix_ms();
        let waits = inner
            .slabs
            .iter()
            .filter(|(_, slab)| {
                slab.state == BlockStoreSlabState::DelayedDestroy
                    && slab.owner_shard_id.is_none_or(|owner| owner == shard_id)
            })
            .all(|(id, _)| {
                checked.contains(id)
                    && match inner.namespace.current.get(id) {
                        Some(durable_namespace::Binding::Quarantine { arrived_ms, .. }) => {
                            now.saturating_sub(*arrived_ms) < min_age_ms
                        }
                        _ => false,
                    }
            });
        waits
    }

    /// How much of each slab is still live, for EVERY slab -- not just the collectable ones.
    ///
    /// This is the answer to "does `utility_basis_points` stop being uniformly zero", and it has
    /// to be asked of every slab to be worth asking. The GC candidate list cannot answer it: a
    /// candidate is a slab that no live block points at, so its live fraction is zero by
    /// construction and will stay zero however the figure is computed. The slabs with an
    /// interesting fraction are exactly the ones the collector is not allowed to touch.
    ///
    /// Empty live figures when nothing has published; the physical and logical columns still
    /// stand, so a caller can tell "no live pages" from "no tally".
    pub fn slab_live_fractions(&self) -> Result<Vec<BlockStoreSlabLiveFraction>, BlockStoreError> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        let published = self.live_tally(&inner);
        let mut out = Vec::new();
        for block_slab_id in slab_ids_at(&inner.root)?.into_iter().filter(|id| inner.namespace.binds_root(*id)) {
            let physical_bytes = crate::served_storage::metadata(self.slab_file(block_slab_id))
                .map(|metadata| metadata.len())
                .unwrap_or_default();
            let logical_bytes = inner
                .slabs
                .get(&block_slab_id)
                .map(|slab| stored_record_bytes(&slab))
                .filter(|bytes| *bytes > 0)
                .unwrap_or(physical_bytes);
            let live = published.as_ref().and_then(|tally| tally.get(block_slab_id)).unwrap_or_default();
            // Capped at the denominator. A live block can be counted at its logical length while
            // the slab total was written before that block was rewritten in place, and a fraction
            // above 1 is never a useful reading.
            let live_bytes = live.live_bytes.min(logical_bytes);
            let live_basis_points = if logical_bytes == 0 {
                0
            } else {
                live_bytes.saturating_mul(10_000) / logical_bytes
            };
            out.push(BlockStoreSlabLiveFraction {
                block_slab_id,
                physical_bytes,
                logical_bytes,
                live_block_refs: live.live_block_refs,
                live_bytes,
                live_basis_points,
                garbage_basis_points: 10_000_u64.saturating_sub(live_basis_points),
            });
        }
        Ok(out)
    }

    pub fn gc_slabs_before(
        &self,
        retain_from_block_slab_id: u64,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        self.gc_slabs_before_with_live_refs(retain_from_block_slab_id, std::iter::empty())
    }

    pub fn gc_slabs_before_with_live_refs(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        self.gc_slabs_before_with_live_refs_mode(
            retain_from_block_slab_id,
            live_block_slab_ids,
            false,
        )
    }

    pub fn gc_slabs_before_with_live_refs_delayed_destroy(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        self.gc_slabs_before_with_live_refs_mode(
            retain_from_block_slab_id,
            live_block_slab_ids,
            true,
        )
    }

    pub fn gc_slabs_before_with_live_refs_utility(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        max_destroy_slabs: usize,
        delayed_destroy: bool,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        if max_destroy_slabs == 0 {
            return self.gc_slabs_before_with_live_refs_selected(
                retain_from_block_slab_id,
                live_block_slab_ids,
                delayed_destroy,
                Some(BTreeSet::new()),
            );
        }
        self.gc_slabs_before_with_live_refs_policy(
            retain_from_block_slab_id,
            live_block_slab_ids,
            BlockStoreGcPolicy::max_slabs(max_destroy_slabs),
            delayed_destroy,
        )
    }

    pub fn gc_slabs_before_with_live_refs_policy(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        policy: BlockStoreGcPolicy,
        delayed_destroy: bool,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        let live_block_slab_ids = live_block_slab_ids.into_iter().collect::<BTreeSet<_>>();
        let selected = self
            .gc_policy_plan(
                retain_from_block_slab_id,
                live_block_slab_ids.iter().copied(),
                &policy,
            )?
            .selected_block_slab_ids
            .into_iter()
            .collect::<BTreeSet<_>>();
        self.gc_slabs_before_with_live_refs_selected(
            retain_from_block_slab_id,
            live_block_slab_ids,
            delayed_destroy,
            Some(selected),
        )
    }

    /// Policy-planned collection, narrowed to the slabs a caller's own analysis still allows.
    ///
    /// Two independent filters, deliberately kept separate. The POLICY decides which candidates
    /// are worth collecting (garbage ratio, age, per-round budget); `allowed_block_slab_ids`
    /// carries a decision the block store cannot make for itself -- which slabs are pinned by a
    /// follower's replay cursor, a snapshot floor or a retained manifest. Intersecting them here
    /// rather than folding one into the other keeps either side auditable on its own: the plan
    /// still reports what the policy skipped, and what the caller withheld does not masquerade
    /// as a policy decision.
    ///
    /// `None` allows everything the policy selected, which is what the unnarrowed entry does.
    pub fn gc_slabs_before_with_live_refs_policy_limited(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        policy: BlockStoreGcPolicy,
        delayed_destroy: bool,
        allowed_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        let live_block_slab_ids = live_block_slab_ids.into_iter().collect::<BTreeSet<_>>();
        let plan = self.gc_policy_plan(
            retain_from_block_slab_id,
            live_block_slab_ids.iter().copied(),
            &policy,
        )?;
        let scan_examined_slabs = plan.candidate_count;
        let scan_last_block_slab_id = plan.scan_last_block_slab_id;
        let scan_complete = plan.scan_complete;
        let selected = plan
            .selected_block_slab_ids
            .into_iter()
            .filter(|block_slab_id| {
                allowed_block_slab_ids
                    .as_ref()
                    .map(|allowed| allowed.contains(block_slab_id))
                    .unwrap_or(true)
            })
            .collect::<BTreeSet<_>>();
        let mut report = self.gc_slabs_before_with_live_refs_selected(
            retain_from_block_slab_id,
            live_block_slab_ids,
            delayed_destroy,
            Some(selected),
        )?;
        report.scan_examined_slabs = scan_examined_slabs;
        report.scan_last_block_slab_id = scan_last_block_slab_id;
        report.scan_complete = scan_complete;
        Ok(report)
    }

    pub fn gc_policy_plan(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        policy: &BlockStoreGcPolicy,
    ) -> Result<BlockStoreGcPolicyPlan, BlockStoreError> {
        let window = self.gc_utility_candidates_window(
            retain_from_block_slab_id,
            live_block_slab_ids,
            policy.scan_after_slab_id,
            policy.max_scan_slabs,
        )?;
        let scan_last_block_slab_id = window.last_examined_block_slab_id;
        let scan_complete = window.scan_complete;
        let candidates = window.candidates;
        let mut selected_block_slab_ids = Vec::new();
        let mut selected_physical_bytes = 0_u64;
        let candidate_physical_bytes = candidates.iter().map(|candidate| candidate.bytes).sum();
        let candidate_total_bytes = candidates
            .iter()
            .map(|candidate| candidate.total_bytes)
            .sum::<u64>();
        let candidate_used_bytes = candidates
            .iter()
            .map(|candidate| candidate.used_bytes)
            .sum::<u64>();
        let candidate_stale_bytes = candidates
            .iter()
            .map(|candidate| candidate.stale_bytes)
            .sum::<u64>();
        let candidate_utility_basis_points = if candidate_total_bytes == 0 {
            0
        } else {
            candidate_used_bytes.saturating_mul(10_000) / candidate_total_bytes
        };
        let mut skipped_by_policy_count = 0_usize;
        let mut skipped_by_policy_physical_bytes = 0_u64;
        let mut skipped_by_budget_count = 0_usize;
        let mut skipped_by_budget_physical_bytes = 0_u64;

        for candidate in &candidates {
            let utility_allowed = policy
                .max_utility_score
                .map(|max_score| candidate.utility_score <= max_score)
                .unwrap_or(true);
            let age_allowed = policy
                .min_age_ms
                .map(|min_age| candidate.age_ms.unwrap_or_default() >= min_age)
                .unwrap_or(true);
            // Garbage-ratio gate (GetGarbageRate threshold): keep slabs whose
            // garbage ratio is below the floor. garbage = 10_000 - live-fraction.
            let garbage_allowed = policy
                .min_slab_garbage_basis_points
                .map(|floor| 10_000u64.saturating_sub(candidate.utility_basis_points) >= floor)
                .unwrap_or(true);
            if !utility_allowed || !age_allowed || !garbage_allowed {
                skipped_by_policy_count += 1;
                skipped_by_policy_physical_bytes =
                    skipped_by_policy_physical_bytes.saturating_add(candidate.bytes);
                continue;
            }

            if policy.max_destroy_slabs > 0
                && selected_block_slab_ids.len() >= policy.max_destroy_slabs
            {
                skipped_by_budget_count += 1;
                skipped_by_budget_physical_bytes =
                    skipped_by_budget_physical_bytes.saturating_add(candidate.bytes);
                continue;
            }
            // A SPENDING bound, not a refusal. The question is whether the budget has already
            // been spent -- never whether THIS candidate would overshoot it. A refusal compares a
            // whole budget against one unit of work, and the unit here is a slab targeting
            // `DEFAULT_BLOCK_SLAB_TARGET_BYTES` (one gibibyte), so every budget below one slab
            // refused the first candidate and every candidate behind it, round after round. A
            // budget whose unit exceeds the budget is a closed gate, not a small bound, and that
            // is why this ceiling had to ship at 0. Spending-first means the first candidate
            // always goes through and the round yields once the budget is gone, so ANY value is a
            // real bound and no value can switch the stage off. The slab-COUNT bound above
            // already had this shape, because a length against a length has no unit to mismatch.
            if policy.max_destroy_physical_bytes > 0
                && selected_physical_bytes >= policy.max_destroy_physical_bytes
            {
                skipped_by_budget_count += 1;
                skipped_by_budget_physical_bytes =
                    skipped_by_budget_physical_bytes.saturating_add(candidate.bytes);
                continue;
            }

            selected_block_slab_ids.push(candidate.block_slab_id);
            selected_physical_bytes = selected_physical_bytes.saturating_add(candidate.bytes);
        }

        Ok(BlockStoreGcPolicyPlan {
            retain_from_block_slab_id,
            selected_block_slab_ids,
            selected_physical_bytes,
            candidate_total_bytes,
            candidate_used_bytes,
            candidate_stale_bytes,
            candidate_utility_basis_points,
            candidate_count: candidates.len(),
            candidate_physical_bytes,
            skipped_by_policy_count,
            skipped_by_policy_physical_bytes,
            skipped_by_budget_count,
            skipped_by_budget_physical_bytes,
            scan_last_block_slab_id,
            scan_complete,
            candidates,
        })
    }

    pub fn gc_utility_candidates(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<BlockStoreGcUtilityCandidate>, BlockStoreError> {
        self.gc_utility_candidates_window(retain_from_block_slab_id, live_block_slab_ids, None, 0)
            .map(|window| window.candidates)
    }

    /// The candidates of one bounded scan. Candidates are examined in slab-id order starting
    /// above `scan_after_slab_id`, at most `max_scan_slabs` of them (0 examines all). The
    /// highest-garbage-first ordering applies within what was examined.
    pub fn gc_utility_candidates_window(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        scan_after_slab_id: Option<u64>,
        max_scan_slabs: usize,
    ) -> Result<BlockStoreCandidateWindow, BlockStoreError> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner.check_owned_recovery()?;
        let published_live = self.live_tally(&inner);
        let live_block_slab_ids = live_block_slab_ids.into_iter().collect::<BTreeSet<_>>();
        let slab_ids = slab_ids_at(&inner.root)?
            .into_iter()
            .filter(|id| inner.namespace.binds_root(*id))
            .collect::<Vec<_>>();
        let mut slab_total_bytes = BTreeMap::<u64, u64>::new();
        let mut slab_used_bytes = BTreeMap::<u64, u64>::new();
        // The sizes gathered here feed only the no-tally branch below. With a published tally
        // they are never read, so the stat of every slab file is skipped.
        for block_slab_id in slab_ids.iter().filter(|_| published_live.is_none()) {
            let bytes = crate::served_storage::metadata(self.slab_file(*block_slab_id))
                .map(|metadata| metadata.len())
                .unwrap_or_default();
            let stored_slab_id = inner
                .slabs
                .get(block_slab_id)
                .map(|slab| slab.stored_slab_id)
                .unwrap_or(*block_slab_id);
            *slab_total_bytes.entry(stored_slab_id).or_default() = slab_total_bytes
                .get(&stored_slab_id)
                .copied()
                .unwrap_or_default()
                .saturating_add(bytes);
            let below_retention_floor = *block_slab_id < retain_from_block_slab_id;
            let is_current = inner.protects_writer_slab(*block_slab_id);
            let is_live = live_block_slab_ids.contains(block_slab_id)
                || inner.read_pins.contains_key(block_slab_id);
            if !below_retention_floor || is_current || is_live {
                *slab_used_bytes.entry(stored_slab_id).or_default() = slab_used_bytes
                    .get(&stored_slab_id)
                    .copied()
                    .unwrap_or_default()
                    .saturating_add(bytes);
            }
        }
        let mut candidates = Vec::new();
        let now = now_unix_ms();
        let mut examined = 0usize;
        let mut last_examined = None;
        let mut scan_complete = true;
        for block_slab_id in slab_ids {
            if scan_after_slab_id.is_some_and(|after| block_slab_id <= after) {
                continue;
            }
            let below_retention_floor = block_slab_id < retain_from_block_slab_id;
            let is_current = inner.protects_writer_slab(block_slab_id);
            let is_live = live_block_slab_ids.contains(&block_slab_id)
                || inner.read_pins.contains_key(&block_slab_id);
            if below_retention_floor && !is_current && !is_live {
                if max_scan_slabs > 0 && examined >= max_scan_slabs {
                    scan_complete = false;
                    break;
                }
                examined += 1;
                last_examined = Some(block_slab_id);
                let bytes = crate::served_storage::metadata(self.slab_file(block_slab_id))
                    .map(|metadata| metadata.len())
                    .unwrap_or_default();
                let descriptor = inner.slabs.get(&block_slab_id);
                let slab = descriptor.as_deref();
                let created_unix_ms = slab.and_then(|slab| slab.created_unix_ms);
                let updated_unix_ms = slab.and_then(|slab| slab.updated_unix_ms);
                let age_ms = updated_unix_ms
                    .or(created_unix_ms)
                    .map(|timestamp| now.saturating_sub(timestamp));
                let stored_slab_id = slab
                    .map(|slab| slab.stored_slab_id)
                    .unwrap_or(block_slab_id);
                // USED BYTES MEANS LIVE BLOCK BYTES IN THIS SLAB, once an index has published a
                // tally. Before that it means what it always meant, which is a different
                // quantity and a much worse one: the file sizes of the slabs grouped under the
                // same stored id that are NOT collectable. Since the candidate filter is the
                // exact negation of that test, and a stored id names exactly one slab, a
                // candidate could never contribute to its own used bytes -- so every candidate
                // reported zero, and reported it by accident rather than by measurement.
                //
                // The denominator changes with it. A live block is counted at its LOGICAL length,
                // so the total it is a fraction of has to be logical too: the slab descriptor
                // carries exactly that, `logical_bytes`, summed over every block ever appended
                // here. That field only ever grows -- which is a BUG when it is read as a live
                // figure, and is precisely right for a denominator.
                //
                // The numbers for a CANDIDATE do not move, and that is the point: a candidate is
                // a slab no live block points at, so its maintained live bytes are zero. It now
                // reads zero because it was counted, not because two filters happened to
                // contradict each other. `slab_live_fractions` is where the slabs with a fraction
                // between the two extremes are visible.
                let (total_bytes, used_bytes) = match published_live.as_ref() {
                    Some(published) => {
                        let logical_bytes = slab
                            .map(|slab| stored_record_bytes(&slab))
                            .filter(|logical| *logical > 0)
                            .unwrap_or(bytes);
                        let live_bytes = published
                            .get(block_slab_id)
                            .map(|live| live.live_bytes)
                            .unwrap_or_default();
                        (logical_bytes, live_bytes.min(logical_bytes))
                    }
                    None => (
                        slab_total_bytes.get(&stored_slab_id).copied().unwrap_or(bytes),
                        slab_used_bytes.get(&stored_slab_id).copied().unwrap_or_default(),
                    ),
                };
                let stale_bytes = total_bytes.saturating_sub(used_bytes);
                let utility_basis_points = if total_bytes == 0 {
                    0
                } else {
                    used_bytes.saturating_mul(10_000) / total_bytes
                };
                candidates.push(BlockStoreGcUtilityCandidate {
                    block_slab_id,
                    bytes,
                    total_bytes,
                    used_bytes,
                    stale_bytes,
                    utility_basis_points,
                    utility_score: block_slab_utility_score(
                        below_retention_floor,
                        is_current,
                        is_live,
                    ),
                    created_unix_ms,
                    updated_unix_ms,
                    age_ms,
                });
            }
        }
        candidates.sort_by(|left, right| {
            // Reclaim the highest-garbage slab first: a lower slab live-fraction
            // (utility_basis_points) means more garbage, so ascending live-fraction ==
            // descending garbage ratio. That is the GC victim order, which the previous
            // key (a categorical utility_score, uniformly 0 for all candidates) never
            // actually applied.
            left.utility_basis_points
                .cmp(&right.utility_basis_points)
                .then_with(|| left.utility_score.cmp(&right.utility_score))
                .then_with(|| right.bytes.cmp(&left.bytes))
                .then_with(|| {
                    right
                        .age_ms
                        .unwrap_or_default()
                        .cmp(&left.age_ms.unwrap_or_default())
                })
                .then_with(|| left.block_slab_id.cmp(&right.block_slab_id))
        });
        Ok(BlockStoreCandidateWindow {
            candidates,
            last_examined_block_slab_id: last_examined,
            scan_complete,
        })
    }

    pub(super) fn gc_slabs_before_with_live_refs_mode(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        delayed_destroy: bool,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        self.gc_slabs_before_with_live_refs_selected(
            retain_from_block_slab_id,
            live_block_slab_ids,
            delayed_destroy,
            None,
        )
    }

    pub(super) fn gc_slabs_before_with_live_refs_selected(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: impl IntoIterator<Item = u64>,
        delayed_destroy: bool,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        self.catalog().check_stored_export_reclaim()?;
        if self.read_view.slab_log.is_some() {
            return self.gc_slabs_in_logs(
                retain_from_block_slab_id,
                live_block_slab_ids.into_iter().collect(),
                delayed_destroy,
                selected_block_slab_ids,
            );
        }
        let root = self.read_view.root.clone();
        crate::served_storage::create_dir_all(&root)?;
        if delayed_destroy {
            crate::served_storage::create_dir_all(delayed_destroy_dir(&root))?;
        }
        self.catalog().check_owned_recovery()?;
        self.retry_namespace_debt()?;
        let mut tickets = Vec::new();
        let mut plans = Vec::new();
        let live_block_slab_ids = live_block_slab_ids.into_iter().collect::<BTreeSet<_>>();
        let mut removed = Vec::new();
        let mut retained = Vec::new();
        let mut delayed_destroy_ids = Vec::new();
        let mut retained_live = Vec::new();
        let mut retained_current = Vec::new();
        let mut retained_live_bytes = Vec::new();
        let mut removed_physical_bytes = 0;
        let mut retained_physical_bytes = 0;
        let mut delayed_destroy_physical_bytes = 0;
        let mut retained_live_physical_bytes = 0;
        let mut retained_current_physical_bytes = 0;
        let mut retained_live_bytes_physical_bytes = 0;
        for block_slab_id in self.bound_slab_ids_at(&root)? {
            let slab_physical_bytes = crate::served_storage::metadata(self.slab_file(block_slab_id))
                .map(|metadata| metadata.len())
                .unwrap_or_default();
            let Some(mut ticket) = self.try_slab_operation(block_slab_id) else {
                // Another operation owns this slab right now (a roll creating it, a purge, an
                // install). It is kept either way; report it as current when a writer holds it,
                // so a provisional slab mid-create reads as what it is.
                if block_slab_id < retain_from_block_slab_id
                    && self.catalog().protects_writer_slab(block_slab_id)
                {
                    retained_current.push(block_slab_id);
                    retained_current_physical_bytes += slab_physical_bytes;
                }
                retained.push(block_slab_id);
                retained_physical_bytes += slab_physical_bytes;
                continue;
            };
            self.recover_namespace(std::slice::from_ref(&ticket))?;
            let below_retention_floor = block_slab_id < retain_from_block_slab_id;
            let mut inner = self.catalog();
            let is_current = inner.protects_writer_slab(block_slab_id);
            let is_live = live_block_slab_ids.contains(&block_slab_id)
                || inner.read_pins.contains_key(&block_slab_id);
            let is_selected = selected_block_slab_ids
                .as_ref()
                .map(|selected| selected.contains(&block_slab_id))
                .unwrap_or(true);
            // ASK THE TALLY ONE LAST TIME, IMMEDIATELY BEFORE THE IRREVERSIBLE STEP.
            //
            // The header on `live_block_bytes` states the rule this enforces: the tally "only ever
            // KEEPS a slab; it never grants permission to delete one". Nothing made that true. The
            // only consumer was the garbage floor in `gc_policy_plan`, and a floor is a THRESHOLD
            // -- at the shipped 4,000 basis points a slab the tally credits with 200 live bytes out
            // of 1,000 is 8,000 bp of garbage, clears the floor, and is selected for destruction.
            // So the tally could keep a slab only once it was more than 60% live, and below that it
            // was silently overruled in exactly the case it exists to notice.
            //
            // The two reclaim entries that take no policy at all -- `gc_slabs_before_with_live_refs`
            // and its delayed-destroy sibling, which is what the operator reclaim RPC calls -- never
            // consulted it in any form.
            //
            // The constructor doc on `with_slab_garbage_floor` states the invariant from the other
            // side: a collector candidate is a slab no live block points at, "so its maintained live
            // bytes are genuinely zero". That was asserted in prose and nowhere in code. It is a
            // claim about two INDEPENDENT derivations agreeing -- `live_block_slab_ids` is walked
            // fresh from the index at every call, while the tally is maintained incrementally on the
            // index's own mutation path and has a drift check of its own -- so the case where they
            // disagree is real, and the direction that matters is the tally saying live where the
            // walk said dead.
            //
            // `None` (nobody has published) reads as zero and the check is inert, which is the only
            // reading that is safe: a store with no tally must reclaim exactly as it did before.
            let tallied_live_bytes = self
                .live_tally(&inner)
                .and_then(|tally| tally.get(block_slab_id))
                .map(|live| live.live_bytes)
                .unwrap_or_default();
            let holds_tallied_live_bytes = tallied_live_bytes > 0;
            // A bound slab with no catalog row belongs to a shard that has not loaded: nothing in
            // this store can say whether its blocks are live, so it is kept until its shard adopts it.
            let is_catalogued = inner.slabs.contains_key(&block_slab_id);
            if below_retention_floor
                && !is_current
                && !is_live
                && is_selected
                && !holds_tallied_live_bytes
                && is_catalogued
                && ticket.begin_irreversible()
            {
                drop(inner);
                plans.push(self.namespace_plan(block_slab_id, if delayed_destroy {
                    durable_namespace::Action::Quarantine
                } else { durable_namespace::Action::DestroyRoot })?);
                removed_physical_bytes += slab_physical_bytes;
                self.catalog().note_quarantine_scan_change();
                if delayed_destroy {
                    // THE ONLY PLACE A SLAB ENTERS QUARANTINE, so the only place the purge's
                    // earliest-arrival can be made to under-state the truth.
                    //
                    // `set_slab_state` stamps `now`, and `now` cannot precede an arrival already
                    // counted, so under a clock that only moves forwards this `min` never changes
                    // anything. It is written as a `min` anyway because the alternative is a
                    // cache whose correctness rests on the clock being monotonic -- and the one
                    // direction this cache must never be wrong in is LATE, which is exactly what
                    // a backwards step would make it. `None` stays `None`: a round that was not
                    // entitled to an opinion is not given one by a new arrival.
                    //
                    // Removing this whole block survives the suite, and that is what an
                    // EQUIVALENT mutant looks like rather than a hole in the guards: under a
                    // clock that only moves forwards there is no input on which the `min` changes
                    // the value, and the crate has no seam for stepping the clock backwards
                    // between two quarantines. It is kept for the case that seam would expose.
                    // A slab nobody has checked against a live set yet. See
                    // `BlockStore::quarantine_waits_for_age`.
                    delayed_destroy_ids.push(block_slab_id);
                    delayed_destroy_physical_bytes += slab_physical_bytes;
                }
                removed.push(block_slab_id);
                tickets.push(ticket);
            } else {
                if below_retention_floor && is_current {
                    retained_current.push(block_slab_id);
                    retained_current_physical_bytes += slab_physical_bytes;
                }
                if below_retention_floor && is_live {
                    retained_live.push(block_slab_id);
                    retained_live_physical_bytes += slab_physical_bytes;
                }
                // Everything the destroy branch required EXCEPT the tally. Reported on its own so
                // a slab held back by the disagreement cannot be read as an ordinary retention.
                if below_retention_floor
                    && !is_current
                    && !is_live
                    && is_selected
                    && holds_tallied_live_bytes
                {
                    retained_live_bytes.push(block_slab_id);
                    retained_live_bytes_physical_bytes += slab_physical_bytes;
                }
                retained_physical_bytes += slab_physical_bytes;
                retained.push(block_slab_id);
            }
        }
        // Only when this round actually changed something.
        //
        // `inner.slabs` is mutated in exactly one place in the loop above -- `set_slab_state`,
        // inside the branch that also pushes onto `removed` -- so an empty `removed` means the
        // manifest would be rewritten with byte-identical content. That rewrite is not free: it
        // serialises every slab, fsyncs the temp file, renames it, and fsyncs the parent
        // directory. TWO fsyncs, on a stage the periodic loop runs whenever block pressure holds.
        //
        // Measured on a fixture where the store settles at three slabs and a round reclaims
        // nothing: 4.0 ms per round before, and the round does no other durable work.
        //
        // TWO DIRECTORY FSYNCS FOR THE WHOLE ROUND, and they must land HERE: after every rename,
        // before the manifest that records them.
        //
        // The loop above used to fsync the store root and the trash directory once per
        // quarantined slab -- the SAME two directories every iteration. Measured with
        // `strace -y -e trace=fsync` on the unmodified loop: quarantining 199 slabs issued 199
        // fsyncs of the trash directory and 199 of the root, and 799 slabs issued 799 and 799.
        // Two per slab, so 160,000 at eighty thousand slabs, to commit one directory entry each.
        // A directory fsync commits every pending entry in that directory, so one pair after the
        // loop makes the same renames durable. See `sync_delayed_destroy_dirs` for why widening
        // the crash window reaches no state the manifest-written-once shape did not already
        // reach.
        if !removed.is_empty() {
            let batch = self.prepare_namespace(plans, &mut tickets)?;
            for ticket in &tickets { batch.execute(self, ticket)?; }
            durable_namespace::sync_names_for(&root, batch.plan_owners(), true, delayed_destroy)?;
            let mut inner = self.catalog();
            for ticket in &tickets {
                let completion = ticket.completion();
                if completion.current(self) {
                    set_slab_state(&mut inner.slabs, completion.slab(), if delayed_destroy {
                        BlockStoreSlabState::DelayedDestroy
                    } else { BlockStoreSlabState::Purged });
                    if delayed_destroy {
                        inner.quarantine_arrivals += 1;
                    }
                }
            }
            batch.commit(&mut inner, &tickets)?;
            drop(inner);
            if !delayed_destroy {
                self.cleanup_purged_reservations(&removed, &root, &tickets)?;
            }
            batch.cleanup(self, &tickets)?;
        }
        Ok(BlockStoreGcReport {
            retain_from_block_slab_id,
            removed_block_slab_ids: removed,
            retained_block_slab_ids: retained,
            removed_physical_bytes,
            retained_physical_bytes,
            delayed_destroy_block_slab_ids: delayed_destroy_ids,
            delayed_destroy_physical_bytes,
            retained_live_block_slab_ids: retained_live,
            retained_live_physical_bytes,
            retained_current_block_slab_ids: retained_current,
            retained_current_physical_bytes,
            retained_live_bytes_block_slab_ids: retained_live_bytes,
            retained_live_bytes_physical_bytes,
            scan_examined_slabs: 0,
            scan_last_block_slab_id: None,
            scan_complete: true,
        })
    }
}

#[cfg(test)]
#[path = "gc_scale.rs"]
mod gc_scale;

/// THE STORED BYTES OF A SLAB'S RECORDS: its length past the slab header, every record at the
/// length it occupies in the file. The live tally counts each live block at exactly that length
/// (compressed when the record is), so this is the denominator a live fraction must use: the
/// descriptor's `logical_bytes` is uncompressed, and against it a fully live slab of records that
/// compress 3:1 read as a third live and kept the gate due on a store with nothing to collect.
/// An owned slab starts with its owner header; a slab with no owner has none.
fn stored_record_bytes(slab: &BlockStoreSlabDescriptor) -> u64 {
    // Planted: the denominator is the uncompressed total again
    // (`a_fully_live_compressed_slab_reads_fully_live` must fail).
    #[cfg(test)]
    if std::env::var_os("TS_PLANT_GATE_USES_LOGICAL_BYTES").is_some() {
        return slab.logical_bytes;
    }
    let header = if slab.owner_shard_id.is_some() { record::OWNED_SLAB_HEADER_LEN as u64 } else { 0 };
    slab.physical_bytes.saturating_sub(header)
}
