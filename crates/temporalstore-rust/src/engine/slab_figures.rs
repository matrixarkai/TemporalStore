// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! The slab figures a maintenance tick reads, from memory only.
//!
//! The loop's snapshot needs four numbers about a shard's slabs: how many are stale, how many are
//! worth reclaiming, how many sit in quarantine and how many bytes those hold. They gate stages,
//! so they must be right; they do not need a directory listing. The catalog knows each slab's
//! state, owner and size, and the shard keeps the live tally of every slab on its write path.
//! Joining the two answers all four with no file opened.

use super::*;
use super::storage_lifecycle_methods::StorageSlabPressure;
use crate::block_store::BlockStoreSlabState;
use std::collections::BTreeMap;

/// What the snapshot publishes about a shard's slabs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SlabFigures {
    /// Sealed slabs of this shard that no live block names (and no unpublished pass pins).
    pub(crate) stale_block_slab_ids: Vec<u64>,
    /// Sealed slabs with a dead block on them, plus the quarantined ones.
    pub(crate) reclaim_candidate_count: usize,
    /// Every quarantined slab in the store, whoever owns it, as the store's trash lists them.
    pub(crate) delayed_destroy_slab_count: usize,
    pub(crate) delayed_destroy_bytes: u64,
}

impl SlabFigures {
    /// The same figures read off the file-census pressure, for a shard whose tally is not ready.
    pub(crate) fn from_pressure(slab: &StorageSlabPressure) -> Self {
        Self {
            stale_block_slab_ids: slab.stale_block_slab_ids.clone(),
            reclaim_candidate_count: slab.reclaim_candidates.len(),
            delayed_destroy_slab_count: slab.delayed_destroy_reports.len(),
            delayed_destroy_bytes: slab.delayed_destroy_bytes(),
        }
    }
}

// PLANT for `a_loop_tick_reads_its_slab_figures_from_memory`: make the in-memory read decline, so
// the snapshot takes the file census again and the guard can be shown to fail by name.
#[cfg(test)]
thread_local! {
    pub(crate) static PLANT_SNAPSHOT_READS_THE_FILES: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

// PLANT for `the_in_memory_slab_figures_never_call_a_slab_stale_that_the_tally_omits`: let the tally
// alone authorize a stale slab again, as the first version of this file did.
#[cfg(test)]
thread_local! {
    pub(crate) static PLANT_THE_TALLY_ALONE_AUTHORIZES_STALE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

fn tally_alone_authorizes_stale() -> bool {
    #[cfg(test)]
    {
        PLANT_THE_TALLY_ALONE_AUTHORIZES_STALE.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// One sealed, owned, non-writer slab of a shard, as the maintenance loop reads it from memory: the
/// live tally's figures beside what the slab's records total. The tally counts each address's
/// STORED length, so the comparison is against `stored_record_bytes` (the slab file less its owner
/// header), never the descriptor's uncompressed `logical_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlabLiveRow {
    pub(crate) block_slab_id: u64,
    pub(crate) live_refs: u64,
    pub(crate) live_bytes: u64,
    pub(crate) stored_record_bytes: u64,
}

impl SlabLiveRow {
    /// A dead block is on the slab: nothing on it is live, or what is live is less than what the
    /// records total.
    pub(crate) fn has_dead_space(&self) -> bool {
        self.live_refs == 0 || self.live_bytes < self.stored_record_bytes
    }

    /// Worth moving: something live to relocate and dead space to give back.
    #[allow(dead_code)] // read by the compaction stage's drain-set choice once it decides from memory
    pub(crate) fn is_relocatable(&self) -> bool {
        self.live_refs > 0 && self.live_bytes < self.stored_record_bytes
    }
}

impl TemporalEngine {
    #[cfg(test)]
    pub(crate) fn forget_slab_live_tally_for_test(&self, shard_id: ShardId) -> bool {
        self.shards.with_state_mut(shard_id, |state| {
            let Some(state) = state else { return false; };
            state.bucket_index.block_slab_live.forget_for_test();
            true
        })
    }

    #[allow(dead_code)] // read by the compaction stage's drain-set choice once it decides from memory
    /// The sealed, owned, non-writer slabs of a shard with their live figures, from memory only.
    /// `None` on the same conditions as [`Self::storage_slab_figures_in_memory`]: the tally is not
    /// derived, or a slab on the shard is neither named by the tally nor pinned, which only the
    /// authoritative address walk may rule on.
    pub(crate) fn sealed_slab_live_rows(&self, shard_id: ShardId) -> Option<Vec<SlabLiveRow>> {
        self.sealed_slab_live_rows_inner(shard_id, true)
    }

    /// The same rows for the compaction drain-set choice ONLY: a sealed slab the tally does not name
    /// is a row with no live ref instead of a refusal. Nothing live is on it to relocate, so the
    /// choice may skip it; if the tally is stale the worst case is a compaction missed this round,
    /// never a lost block. This answer MUST NOT feed stale authorization or destruction: a slab the
    /// tally omits could be stale, and only the authoritative address walk may rule on that, which
    /// [`Self::sealed_slab_live_rows`] and [`Self::storage_slab_figures_in_memory`] still enforce by
    /// declining. `None` only when the tally is not derived.
    pub(crate) fn sealed_slab_live_rows_for_drain(&self, shard_id: ShardId) -> Option<Vec<SlabLiveRow>> {
        self.sealed_slab_live_rows_inner(shard_id, false)
    }

    fn sealed_slab_live_rows_inner(&self, shard_id: ShardId, every_slab_named: bool) -> Option<Vec<SlabLiveRow>> {
        #[cfg(test)]
        if PLANT_SNAPSHOT_READS_THE_FILES.with(std::cell::Cell::get) {
            return None;
        }
        let live = self.shards.with_state(shard_id, |shard| {
            shard
                .filter(|shard| shard.bucket_index.block_slab_live.is_ready())
                .map(|shard| {
                    shard
                        .bucket_index
                        .block_slab_live
                        .iter()
                        .filter(|(_, tally)| tally.block_refs > 0)
                        .map(|(id, tally)| (id, (tally.block_refs, tally.bytes)))
                        .collect::<BTreeMap<u64, (u64, u64)>>()
                })
        })?;
        let pinned = self
            .unpublished_compaction_slabs
            .read()
            .expect("unpublished compaction lock poisoned")
            .get(&shard_id)
            .cloned()
            .unwrap_or_default();
        let mut rows = Vec::new();
        for row in self.block_store.catalog_slab_rows(shard_id) {
            if every_slab_named
                && row.state != BlockStoreSlabState::DelayedDestroy
                && (row.owned || row.unowned)
                && row.physical_bytes > 0
                && !live.contains_key(&row.block_slab_id)
                && !pinned.contains(&row.block_slab_id)
            {
                return None;
            }
            if row.state == BlockStoreSlabState::Sealed && row.owned && !row.writer {
                let (live_refs, live_bytes) = live.get(&row.block_slab_id).copied().unwrap_or((0, 0));
                rows.push(SlabLiveRow {
                    block_slab_id: row.block_slab_id,
                    live_refs,
                    live_bytes,
                    stored_record_bytes: row.stored_record_bytes,
                });
            }
        }
        Some(rows)
    }

    /// The slab figures from the catalog and the shard's live tally. `None` when the shard's tally
    /// is not derived yet: an empty tally cannot be told from a shard with no live blocks, which
    /// would make every slab look stale, so the caller takes the file census instead. It is also
    /// `None` when any slab on the shard is neither named by the tally nor pinned: that slab may
    /// be stale, and a tally never authorizes saying so. The answer here therefore has no stale
    /// slab in it.
    pub(crate) fn storage_slab_figures_in_memory(&self, shard_id: ShardId) -> Option<SlabFigures> {
        #[cfg(test)]
        if PLANT_SNAPSHOT_READS_THE_FILES.with(std::cell::Cell::get) {
            return None;
        }
        let live = self.shards.with_state(shard_id, |shard| {
            shard
                .filter(|shard| shard.bucket_index.block_slab_live.is_ready())
                .map(|shard| {
                    shard
                        .bucket_index
                        .block_slab_live
                        .iter()
                        // Named means holding a live block, as the plan's own live set reads it.
                        .filter(|(_, tally)| tally.block_refs > 0)
                        .map(|(id, tally)| (id, (tally.block_refs, tally.bytes)))
                        .collect::<BTreeMap<u64, (u64, u64)>>()
                })
        })?;
        let pinned = self
            .unpublished_compaction_slabs
            .read()
            .expect("unpublished compaction lock poisoned")
            .get(&shard_id)
            .cloned()
            .unwrap_or_default();
        let mut figures = SlabFigures::default();
        let rows = self.block_store.catalog_slab_rows(shard_id);
        // The quarantine's bytes are the trash files' sizes. A row that records none cannot be
        // summed here, so the file census answers while one is in quarantine.
        if crate::block_store::delayed_destroy_bytes_unknown(&rows) {
            return None;
        }
        (figures.delayed_destroy_slab_count, figures.delayed_destroy_bytes) =
            crate::block_store::delayed_destroy_totals(&rows);
        for row in rows {
            // A positive tally may postpone collection, never authorize deletion. A slab the
            // tally does not name could be stale, and only the authoritative address walk may say
            // so: the caller takes the file census, exactly as the plan does for such a slab.
            // A slab with no bytes has no file yet, so the directory listing never named it either.
            if row.state != BlockStoreSlabState::DelayedDestroy
                && (row.owned || row.unowned)
                && row.physical_bytes > 0
                && !live.contains_key(&row.block_slab_id)
                && !pinned.contains(&row.block_slab_id)
                && !tally_alone_authorizes_stale()
            {
                return None;
            }
            if tally_alone_authorizes_stale()
                && row.state != BlockStoreSlabState::DelayedDestroy
                && (row.owned || row.unowned)
                && !live.contains_key(&row.block_slab_id)
                && !pinned.contains(&row.block_slab_id)
            {
                figures.stale_block_slab_ids.push(row.block_slab_id);
            }
            match row.state {
                BlockStoreSlabState::Sealed if row.owned && !row.writer => {
                    let (live_refs, live_bytes) = live.get(&row.block_slab_id).copied().unwrap_or((0, 0));
                    let slab = SlabLiveRow {
                        block_slab_id: row.block_slab_id,
                        live_refs,
                        live_bytes,
                        stored_record_bytes: row.stored_record_bytes,
                    };
                    if slab.has_dead_space() {
                        figures.reclaim_candidate_count += 1;
                    }
                }
                _ => {}
            }
        }
        // The file census ranks quarantined slabs among the candidates too.
        figures.reclaim_candidate_count += figures.delayed_destroy_slab_count;
        // Every slab on the shard is named by the tally or pinned, so none is stale.
        Some(figures)
    }
}
