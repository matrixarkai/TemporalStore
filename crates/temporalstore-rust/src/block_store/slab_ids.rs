// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Slab id / address helpers + delayed-destroy slab scanning, extracted from block_store.rs.

use super::*;
use std::path::Path;

pub(crate) fn block_slab_utility_score(below_retention_floor: bool, is_current: bool, is_live: bool) -> u64 {
    if is_current || is_live {
        100
    } else if below_retention_floor {
        0
    } else {
        50
    }
}

/// Rename one slab into quarantine, WITHOUT making the rename durable.
///
/// The caller owes a [`sync_delayed_destroy_dirs`] before it writes anything that asserts the
/// slab is quarantined -- read that function for why the two are split, and for what the split
/// does and does not change about a crash.
///
/// There is deliberately no rename-and-fsync spelling beside this one. A single-slab helper is
/// how the per-slab fsync got there: every caller is a loop, and one that is handed the fused
/// version fsyncs the same two directories once per iteration without anyone noticing.
pub(crate) fn move_slab_to_delayed_destroy_unsynced(
    root: &Path,
    block_slab_id: u64,
) -> Result<PathBuf, BlockStoreError> {
    let source = locate_slab_file(root, block_slab_id);
    let trash_dir = delayed_destroy_dir(root);
    crate::served_storage::create_dir_all(&trash_dir)?;
    let destination = delayed_destroy_path(root, block_slab_id);
    crate::served_storage::rename(&source, &destination)?;
    Ok(destination)
}

/// fsync the two directories a quarantine rename moves between: the store root and the trash
/// directory.
///
/// ONE CALL MAKES EVERY RENAME IN THE ROUND DURABLE, NOT JUST THE LAST ONE. `fsync` on a
/// directory commits that directory's pending entry changes -- all of them, not the most recent
/// -- so N renames followed by one fsync of each directory leave exactly the same entries on disk
/// as N rename/fsync pairs do. Every rename in the round moves between these same two
/// directories, which is the whole reason the per-slab version was redundant: it re-synced the
/// same two inodes N times to commit one entry each time.
///
/// WHAT THE SPLIT DOES CHANGE is the size of the window in which a crash can leave the batch
/// half-applied -- and the store already had to survive that window, because the collector
/// persists the slab manifest ONCE, after its loop. A crash mid-loop therefore already produced
/// files sitting in quarantine that the manifest never learned about, whether or not each rename
/// had been fsynced; `purge_delayed_destroy_slabs_selected` handles exactly that case, falling
/// back to the file's mtime for a slab with no descriptor stamp. Widening the window does not
/// introduce a state that was not already reachable.
///
/// THE ORDERING THAT MAKES THE RENAME DURABLE IS PRESERVED, and it is the reason this is called
/// where it is: every rename reaches the disk BEFORE the manifest that claims those slabs are
/// quarantined. Move this call below `persist_slab_manifest` and a crash between the two leaves a
/// manifest asserting a quarantine the directory does not show -- a slab recorded as
/// `DelayedDestroy` while its file is still at its old name, which is the one ordering this code
/// must not lose.
pub(crate) fn sync_delayed_destroy_dirs(root: &Path) -> Result<(), BlockStoreError> {
    #[cfg(test)]
    super::slab_operations::error("namespace_sync")?;
    paths::sync_required_dir(root)?;
    paths::sync_required_dir(&delayed_destroy_dir(root))?;
    Ok(())
}

/// Put a quarantined slab back where readers look for it.
///
/// The inverse of [`move_slab_to_delayed_destroy`], and the reason it has to exist: phase 1 of
/// the delayed destroy RENAMES the file out of the store, so by the time the grace window is
/// running the slab is already unreachable by path. A reader that still needs it cannot be
/// served by waiting -- it can only be served by moving the file back.
///
/// Returns `false` and moves NOTHING when a file already sits at the destination. Restoring over
/// it would replace a slab the store is currently serving with an older one of the same id, so
/// the conservative answer is to leave the quarantined copy alone: the caller keeps it in
/// quarantine rather than destroying it.
///
/// Like [`move_slab_to_delayed_destroy_unsynced`], this leaves the rename UNSYNCED. A restore
/// travels between the same two directories as a quarantine, in the other direction, so the same
/// [`sync_delayed_destroy_dirs`] after the loop commits it -- and the purge's loop is the only
/// caller, so the fsync it owes is one per round rather than one per restored slab.
pub(crate) fn restore_slab_from_delayed_destroy_unsynced(
    root: &Path,
    block_slab_id: u64,
    quarantined_path: &Path,
) -> Result<bool, BlockStoreError> {
    let destination = locate_slab_file(root, block_slab_id);
    if crate::served_storage::exists(&destination) {
        return Ok(false);
    }
    crate::served_storage::rename(quarantined_path, &destination)?;
    Ok(true)
}

pub(crate) fn delayed_destroy_slab_ids_at(root: &Path) -> Result<Vec<u64>, BlockStoreError> {
    Ok(delayed_destroy_slab_reports_at(root)?
        .into_iter()
        .map(|report| report.block_slab_id)
        .collect())
}

pub(crate) fn delayed_destroy_slab_reports_at(
    root: &Path,
) -> Result<Vec<BlockStoreDelayedDestroySlabReport>, BlockStoreError> {
    let trash_dir = delayed_destroy_dir(root);
    let mut reports = Vec::new();
    if !crate::served_storage::exists(&trash_dir) {
        return Ok(reports);
    }
    // COUNTED BECAUSE NOBODY COULD SAY HOW MANY OF THESE A ROUND TAKES. This walk stats every
    // entry and builds a `Vec` of owned reports; one periodic storage round reaches it twice
    // before the purge opens the same directory for itself. Attributing the walks by reading the
    // call graph is how the number was arrived at, and a read is a hypothesis -- so each walk
    // says so instead. The lock is nanoseconds against a directory read.
    crate::durability_metrics::record_scan("block_store_trash_dir_walk", 1);
    for entry in crate::served_storage::list(trash_dir)? {
        let entry = entry?;
        if let Some(id) = delayed_destroy_slab_id_from_name(&entry.file_name()) {
            let metadata = entry.metadata().ok();
            reports.push(BlockStoreDelayedDestroySlabReport {
                block_slab_id: id,
                physical_bytes: metadata
                    .as_ref()
                    .map(|metadata| metadata.len())
                    .unwrap_or_default(),
                modified_unix_ms: metadata
                    .as_ref()
                    .and_then(|metadata| metadata.modified().ok())
                    .and_then(system_time_unix_ms),
            });
        }
    }
    reports.sort_by_key(|report| report.block_slab_id);
    Ok(reports)
}

pub(crate) fn delayed_destroy_slab_id_from_name(name: &std::ffi::OsStr) -> Option<u64> {
    let name = name.to_str()?;
    let id = name
        .strip_prefix("block_segment_")?
        .strip_suffix(name.split_once(".seg.deleted.")?.1)?
        .strip_suffix(".seg.deleted.")?;
    id.parse::<u64>().ok()
}

/// THE SAME PACKING THE ADDRESS ITSELF NOW USES, AND IT WAS HERE FIRST.
///
/// This 32/32 split was already in this file, reporting a "compact slab address" in slab
/// metadata, for the whole time the doc comment on `BlockAddress` argued that merging its slab id
/// and its offset was impossible. It is now the address's own representation, so these three
/// DELEGATE rather than repeat it: two copies of a packing that must agree is one of them
/// drifting, and a delegation is still a function.
///
/// The `Option` stays, because these are the OUTWARD-FACING spelling: a caller holding an
/// unpacked pair asks whether it fits and gets `None` if it does not, where the address's own
/// constructor returns an error naming the values. Both refuse; neither truncates.
pub(crate) fn compact_slab_address_from_parts(block_slab_id: u64, offset: u64) -> Option<u64> {
    let packed_slab_id = u32::try_from(block_slab_id).ok()?;
    let slab_offset = u32::try_from(offset).ok()?;
    Some(crate::block_store::make_block_address_word(
        packed_slab_id,
        slab_offset,
    ))
}

pub(crate) fn compact_extract_slab_id(address: u64) -> u32 {
    crate::block_store::extract_block_slab_id(address)
}

pub(crate) fn compact_extract_slab_offset(address: u64) -> u32 {
    crate::block_store::extract_block_offset(address)
}

/// Every slab id the store root holds, by READING THE DIRECTORY.
///
/// COUNTED, BECAUSE THE COST IS THE DIRECTORY AND NOT THE CALL. This is O(entries in the store
/// root) every time it is asked, and eleven places ask -- the slab roll among them, where the
/// directory being walked is the set of slabs the rolls before it created. A count of CALLS
/// cannot see that shape; a count of ENTRIES WALKED can, and it is what
/// `what_a_large_store_costs_at_two_slab_counts` divides by the slab count.
///
/// The counters sit INSIDE the walk rather than at any call site, for the reason
/// `slab_manifest_writes` gives at length: this crate has already shipped one counter that saw
/// two of nine sites. A new caller of this function is counted because it called this function.
///
/// `block_store_root_dir_walk` is recorded BEFORE the loop, so a walk that fails part way
/// through is still visible; `block_store_root_dir_entries` is recorded after it and is
/// therefore the entry count of a COMPLETED walk. Two sites rather than one for exactly that
/// reason -- a walk with no entry count beside it died in the middle, which is a different thing
/// from a walk over an empty directory.
pub(crate) fn slab_ids_at(root: &Path) -> Result<Vec<u64>, BlockStoreError> {
    let mut ids = Vec::new();
    if !crate::served_storage::exists(root) {
        return Ok(ids);
    }
    crate::durability_metrics::record_scan("block_store_root_dir_walk", 1);
    let mut entries_walked = 0u64;
    // The root holds the slabs no shard owns; each shard directory holds that shard's slabs.
    let mut dirs = vec![root.to_path_buf()];
    let mut first = true;
    while let Some(dir) = dirs.pop() {
        for entry in crate::served_storage::list(&dir)? {
            let entry = entry?;
            entries_walked += 1;
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if first && super::paths::shard_of_dir_name(&name).is_some() && entry.file_type()?.is_dir() {
                dirs.push(entry.path());
                continue;
            }
            if let Some(id) = name
                .strip_prefix("block_segment_")
                .and_then(|name| name.strip_suffix(".seg"))
                .and_then(|id| id.parse::<u64>().ok())
            {
                ids.push(id);
            }
        }
        first = false;
    }
    crate::durability_metrics::record_scan("block_store_root_dir_entries", entries_walked);
    ids.sort_unstable();
    ids.dedup();
    Ok(ids)
}

/// Where slab `id`'s file is, for a caller that holds only the id and no catalog (open, rebuild,
/// recovery). The slab's reservation names its owner; with no readable reservation, the file's own
/// location does, so the root and then each shard directory are looked in. A slab found nowhere
/// resolves to the root, where a slab with no owner record belongs.
pub(crate) fn locate_slab_file(root: &Path, id: u64) -> PathBuf {
    if let Ok(Some(owner)) = super::owned_writer::stored_slab_owner(root, id) {
        return super::slab_path_of(root, Some(owner), id);
    }
    let at_root = super::slab_path_of(root, None, id);
    if crate::served_storage::exists(&at_root) {
        return at_root;
    }
    for dir in super::paths::shard_dirs(root).unwrap_or_default() {
        let candidate = dir.join(format!("block_segment_{id:020}.seg"));
        if crate::served_storage::exists(&candidate) {
            return candidate;
        }
    }
    at_root
}

pub(crate) fn latest_slab_id_at(root: &Path) -> Result<u64, BlockStoreError> {
    Ok(slab_ids_at(root)?.into_iter().max().unwrap_or_default())
}
