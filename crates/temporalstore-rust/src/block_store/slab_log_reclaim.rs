// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Collecting, quarantining and purging slabs that are kept in durable logs.
//!
//! A slab in a log has no file to rename, so setting one aside is a change of its catalog row:
//! `DelayedDestroy`, stamped with the moment it arrived. The row is published first and the log is
//! removed after, so a crash between the two leaves a log nothing refers to and never a row that
//! names a log that is gone. A restore is the same change back to `Sealed`. The rules that pick a
//! slab, the re-check against the live set and the age a slab must reach are those of the file
//! path; only the way a slab is set aside and given up differs.

use super::slab_backend::SlabBackend;
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
pub(super) mod plants {
    use std::sync::atomic::AtomicBool;

    /// A purge destroys a quarantined slab without waiting for its age.
    pub(crate) static PLANT_PURGE_IGNORES_AGE: AtomicBool = AtomicBool::new(false);
    /// A purge destroys a quarantined slab the live set still names.
    pub(crate) static PLANT_PURGE_SKIPS_THE_LIVE_RECHECK: AtomicBool = AtomicBool::new(false);
}

#[cfg(test)]
fn purge_ignores_age() -> bool {
    plants::PLANT_PURGE_IGNORES_AGE.load(std::sync::atomic::Ordering::SeqCst)
}
#[cfg(not(test))]
fn purge_ignores_age() -> bool {
    false
}

#[cfg(test)]
fn purge_skips_the_live_recheck() -> bool {
    plants::PLANT_PURGE_SKIPS_THE_LIVE_RECHECK.load(std::sync::atomic::Ordering::SeqCst)
}
#[cfg(not(test))]
fn purge_skips_the_live_recheck() -> bool {
    false
}

impl BlockStore {
    /// The length of each named slab's log, read without the catalog lock: a probe may open a log.
    fn slab_log_lengths(&self, ids: &[u64]) -> BTreeMap<u64, u64> {
        let Some(backend) = self.read_view.slab_log.as_ref() else {
            return BTreeMap::new();
        };
        ids.iter().map(|id| (*id, backend.len(*id).unwrap_or(0))).collect()
    }

    /// One collection round over a store whose slabs are logs. The candidates are the rolled slabs
    /// below the retention floor that nothing live names; with `delayed_destroy` they are set aside
    /// and otherwise they are given up at once.
    pub(super) fn gc_slabs_in_logs(
        &self,
        retain_from_block_slab_id: u64,
        live_block_slab_ids: BTreeSet<u64>,
        delayed_destroy: bool,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
    ) -> Result<BlockStoreGcReport, BlockStoreError> {
        let backend = self.read_view.slab_log.clone().expect("a store in slab log mode");
        let examined: Vec<u64> = {
            let inner = self.catalog();
            inner
                .slabs
                .iter()
                .filter(|(_, slab)| matches!(slab.state, BlockStoreSlabState::Sealed | BlockStoreSlabState::Active))
                .map(|(id, _)| *id)
                .collect()
        };
        let lengths = self.slab_log_lengths(&examined);
        let mut removed = Vec::new();
        let mut retained = Vec::new();
        let mut delayed_destroy_ids = Vec::new();
        let mut retained_live = Vec::new();
        let mut retained_current = Vec::new();
        let mut retained_live_bytes = Vec::new();
        let (mut removed_bytes, mut retained_bytes, mut delayed_bytes) = (0u64, 0u64, 0u64);
        let (mut live_bytes_total, mut current_bytes_total, mut tallied_bytes_total) = (0u64, 0u64, 0u64);
        let mut inner = self.catalog();
        for id in examined {
            let bytes = lengths.get(&id).copied().unwrap_or(0);
            let still_a_candidate_state = inner
                .slabs
                .get(&id)
                .is_some_and(|slab| matches!(slab.state, BlockStoreSlabState::Sealed | BlockStoreSlabState::Active));
            if !still_a_candidate_state {
                continue;
            }
            let below_retention_floor = id < retain_from_block_slab_id;
            let is_current = inner.protects_writer_slab(id);
            let is_live = live_block_slab_ids.contains(&id) || inner.read_pins.contains_key(&id);
            let is_selected = selected_block_slab_ids.as_ref().map(|selected| selected.contains(&id)).unwrap_or(true);
            let tallied_live_bytes = self
                .live_tally(&inner)
                .and_then(|tally| tally.get(id))
                .map(|live| live.live_bytes)
                .unwrap_or_default();
            let holds_tallied_live_bytes = tallied_live_bytes > 0;
            if below_retention_floor && !is_current && !is_live && is_selected && !holds_tallied_live_bytes {
                set_slab_state(
                    &mut inner.slabs,
                    id,
                    if delayed_destroy { BlockStoreSlabState::DelayedDestroy } else { BlockStoreSlabState::Purged },
                );
                inner.note_quarantine_scan_change();
                if delayed_destroy {
                    inner.quarantine_arrivals += 1;
                    delayed_destroy_ids.push(id);
                    delayed_bytes += bytes;
                }
                removed.push(id);
                removed_bytes += bytes;
            } else {
                if below_retention_floor && is_current {
                    retained_current.push(id);
                    current_bytes_total += bytes;
                }
                if below_retention_floor && is_live {
                    retained_live.push(id);
                    live_bytes_total += bytes;
                }
                if below_retention_floor && !is_current && !is_live && is_selected && holds_tallied_live_bytes {
                    retained_live_bytes.push(id);
                    tallied_bytes_total += bytes;
                }
                retained_bytes += bytes;
                retained.push(id);
            }
        }
        // The row is published before the log is given up.
        if !removed.is_empty() {
            inner.persist_slab_manifest_counted()?;
        }
        drop(inner);
        if !delayed_destroy {
            let mut first_error = None;
            for id in &removed {
                if let Err(error) = backend.remove(*id) {
                    first_error.get_or_insert(error);
                }
            }
            if let Some(error) = first_error {
                return Err(error.into());
            }
        }
        Ok(BlockStoreGcReport {
            retain_from_block_slab_id,
            removed_block_slab_ids: removed,
            retained_block_slab_ids: retained,
            removed_physical_bytes: removed_bytes,
            retained_physical_bytes: retained_bytes,
            delayed_destroy_block_slab_ids: delayed_destroy_ids,
            delayed_destroy_physical_bytes: delayed_bytes,
            retained_live_block_slab_ids: retained_live,
            retained_live_physical_bytes: live_bytes_total,
            retained_current_block_slab_ids: retained_current,
            retained_current_physical_bytes: current_bytes_total,
            retained_live_bytes_block_slab_ids: retained_live_bytes,
            retained_live_bytes_physical_bytes: tallied_bytes_total,
            scan_examined_slabs: 0,
            scan_last_block_slab_id: None,
            scan_complete: true,
        })
    }

    /// One purge-and-restore round over a store whose slabs are logs. A set-aside slab the live set
    /// still names goes back to `Sealed`; one that has waited long enough and is not named is given
    /// up. `allow_destroy` false restores and never destroys.
    pub(super) fn run_delayed_destroy_round_in_logs(
        &self,
        min_age_ms: u64,
        mut live_block_slab_ids: BTreeSet<u64>,
        selected_block_slab_ids: Option<BTreeSet<u64>>,
        max_slabs_per_round: usize,
        allow_destroy: bool,
    ) -> Result<BlockStorePurgeDelayedDestroyReport, BlockStoreError> {
        let backend = self.read_view.slab_log.clone().expect("a store in slab log mode");
        let quarantined: Vec<u64> = {
            let inner = self.catalog();
            inner
                .slabs
                .iter()
                .filter(|(_, slab)| slab.state == BlockStoreSlabState::DelayedDestroy)
                .map(|(id, _)| *id)
                .collect()
        };
        let lengths = self.slab_log_lengths(&quarantined);
        let mut inner = self.catalog();
        live_block_slab_ids.extend(inner.slabs.protected_ids());
        live_block_slab_ids.extend(inner.read_pins.keys().copied());
        let arrivals_seen = inner.quarantine_arrivals;
        let mut purged = Vec::new();
        let mut purged_bytes = 0u64;
        let mut too_young = Vec::new();
        let mut too_young_bytes = 0u64;
        let mut restored = Vec::new();
        let mut restored_bytes = 0u64;
        let mut processed = 0usize;
        let mut examined = 0usize;
        let mut budget_exhausted = false;
        for id in quarantined {
            examined += 1;
            if max_slabs_per_round > 0 && processed >= max_slabs_per_round {
                budget_exhausted = true;
                break;
            }
            let Some((state, stamped_at)) = inner.slabs.get(&id).map(|slab| (slab.state, slab.updated_unix_ms)) else {
                continue;
            };
            if state != BlockStoreSlabState::DelayedDestroy {
                continue;
            }
            // Not this round's business: left exactly as it is, and not reported as too young.
            if selected_block_slab_ids.as_ref().map(|selected| !selected.contains(&id)).unwrap_or(false) {
                continue;
            }
            let bytes = lengths.get(&id).copied().unwrap_or(0);
            // The last-chance re-check, before the age is consulted: a live slab is not too young
            // to destroy, it is not for destroying, and it goes back to the store.
            let live_now = inner.slabs.protected(id) || inner.protects_writer_slab(id) || inner.read_pins.contains_key(&id);
            if !purge_skips_the_live_recheck() && (live_block_slab_ids.contains(&id) || live_now) {
                set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Sealed);
                inner.note_quarantine_scan_change();
                tracing::error!(block_slab_id = id, bytes, "bug: a quarantined slab is still in use, restored to sealed");
                restored.push(id);
                restored_bytes += bytes;
                processed += 1;
                continue;
            }
            // Deletion authority cannot grow when the clock crosses the grace boundary.
            if !allow_destroy {
                continue;
            }
            // A row with no arrival stamp is not destroyed: there is no file mtime to fall back to,
            // and no clock is a reason to wait, not to destroy.
            let old_enough = match stamped_at {
                Some(stamped_at) => now_unix_ms().saturating_sub(stamped_at) >= min_age_ms,
                None => false,
            };
            if !old_enough && !purge_ignores_age() {
                too_young.push(id);
                too_young_bytes += bytes;
                continue;
            }
            set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Purged);
            inner.note_quarantine_scan_change();
            purged.push(id);
            purged_bytes += bytes;
            processed += 1;
        }
        // The rows are published before any log is given up.
        if !purged.is_empty() || !restored.is_empty() {
            inner.persist_slab_manifest_counted()?;
        }
        // This round is not entitled to say anything about the earliest arrival or an empty
        // quarantine: both answer "unknown", which costs the next round a look and nothing more.
        inner.delayed_destroy_earliest_unix_ms = None;
        inner.quarantine_known_empty = false;
        drop(inner);
        let mut first_error = None;
        #[cfg(test)]
        if !purged.is_empty() {
            crate::snapshot_probe::note_first_slab_destroy();
        }
        for id in &purged {
            if let Err(error) = backend.remove(*id) {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error.into());
        }
        purged.sort_unstable();
        restored.sort_unstable();
        too_young.sort_unstable();
        Ok(BlockStorePurgeDelayedDestroyReport {
            purged_block_slab_ids: purged,
            purged_physical_bytes: purged_bytes,
            retained_too_young_block_slab_ids: too_young,
            retained_too_young_physical_bytes: too_young_bytes,
            restored_block_slab_ids: restored,
            restored_physical_bytes: restored_bytes,
            processed_block_slabs: processed,
            budget_exhausted,
            max_slabs_per_round,
            examined_block_slabs: examined,
            declined_without_examining: false,
            quarantine_arrivals_seen: arrivals_seen,
            ..Default::default()
        })
    }
}

#[cfg(test)]
#[path = "slab_log_reclaim_tests.rs"]
mod slab_log_reclaim_tests;
