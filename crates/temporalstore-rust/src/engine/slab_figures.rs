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
    /// Quarantined slabs this shard owns. Unowned ones are counted apart so a sum over shards
    /// counts each of them once.
    pub(crate) delayed_destroy_slab_count: usize,
    pub(crate) delayed_destroy_bytes: u64,
    pub(crate) unowned_delayed_destroy_slab_count: usize,
}

impl SlabFigures {
    /// The same figures read off the file-census pressure, for a shard whose tally is not ready.
    pub(crate) fn from_pressure(slab: &StorageSlabPressure) -> Self {
        Self {
            stale_block_slab_ids: slab.stale_block_slab_ids.clone(),
            reclaim_candidate_count: slab.reclaim_candidates.len(),
            delayed_destroy_slab_count: slab.delayed_destroy_reports.len(),
            delayed_destroy_bytes: slab.delayed_destroy_bytes(),
            unowned_delayed_destroy_slab_count: 0,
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

impl TemporalEngine {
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
        for row in self.block_store.catalog_slab_rows(shard_id) {
            // A positive tally may postpone collection, never authorize deletion. A slab the
            // tally does not name could be stale, and only the authoritative address walk may say
            // so: the caller takes the file census, exactly as the plan does for such a slab.
            // A slab with no bytes has no file yet, so the directory listing never named it either.
            if row.state != BlockStoreSlabState::DelayedDestroy
                && row.physical_bytes > 0
                && !live.contains_key(&row.block_slab_id)
                && !pinned.contains(&row.block_slab_id)
                && !tally_alone_authorizes_stale()
            {
                return None;
            }
            if tally_alone_authorizes_stale()
                && row.state != BlockStoreSlabState::DelayedDestroy
                && !row.writer
                && !live.contains_key(&row.block_slab_id)
                && !pinned.contains(&row.block_slab_id)
            {
                figures.stale_block_slab_ids.push(row.block_slab_id);
            }
            match row.state {
                BlockStoreSlabState::DelayedDestroy if row.owned => {
                    figures.delayed_destroy_slab_count += 1;
                    figures.delayed_destroy_bytes =
                        figures.delayed_destroy_bytes.saturating_add(row.physical_bytes);
                }
                BlockStoreSlabState::DelayedDestroy if row.unowned => {
                    figures.unowned_delayed_destroy_slab_count += 1;
                }
                BlockStoreSlabState::Sealed if row.owned && !row.writer => {
                    let (refs, bytes) = live.get(&row.block_slab_id).copied().unwrap_or((0, 0));
                    // A dead block is on the slab when its stored bytes exceed what is live.
                    if refs == 0 || bytes < row.stored_record_bytes {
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
