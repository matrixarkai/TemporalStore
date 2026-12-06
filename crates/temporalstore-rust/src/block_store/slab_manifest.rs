// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Slab manifest load/rebuild/reconcile/persist + slab descriptor maintenance, extracted from block_store.rs.

use super::*;
use super::slab_ids::*;
use super::slab_manifest_wire::decode_slab_manifest;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(test)]
#[path = "quarantine_restart_tests.rs"]
mod quarantine_restart_tests;

#[cfg(test)]
mod rebuild_record_tests {
    use super::*;

    #[test]
    fn missing_and_corrupt_manifests_rebuild_delayed_only_and_existing_rows() {
        for corrupt in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            let absent = store.append(b"delayed-only payload").unwrap();
            store.roll_slab().unwrap();
            let overlap = store.append(b"live inspected overlap payload").unwrap();
            store.roll_slab().unwrap();
            let survivor = store.append(b"survivor exact data").unwrap();
            store.sync_durable().unwrap();
            drop(store);
            let mut tally = BlockStoreReadTally::start();
            let baseline = rebuild_slab_manifest_at(root.path(), &mut tally).unwrap().snapshot();
            std::fs::create_dir_all(delayed_destroy_dir(root.path())).unwrap();
            std::fs::rename(slab_path(root.path(), absent.block_slab_id()),
                delayed_destroy_path(root.path(), absent.block_slab_id())).unwrap();
            std::fs::write(delayed_destroy_path(root.path(), overlap.block_slab_id()),
                b"older quarantined physical bytes").unwrap();
            let reports = delayed_destroy_slab_reports_at(root.path()).unwrap();
            if corrupt {
                std::fs::write(slab_manifest_path(root.path()), b"invalid manifest frame").unwrap();
                assert!(load_slab_manifest_at(root.path(), &mut tally).is_err());
            } else {
                std::fs::remove_file(slab_manifest_path(root.path())).unwrap();
                assert!(!slab_manifest_path(root.path()).exists());
            }
            let rebuilt = rebuild_slab_manifest_at(root.path(), &mut tally).unwrap();
            let existing = rebuilt.get(&overlap.block_slab_id()).unwrap().clone();
            let mut expected_existing = baseline[&overlap.block_slab_id()].clone();
            let overlap_report = reports.iter().find(|row| row.block_slab_id == overlap.block_slab_id()).unwrap();
            expected_existing.state = BlockStoreSlabState::DelayedDestroy;
            expected_existing.updated_unix_ms = existing.updated_unix_ms;
            expected_existing.physical_bytes = overlap_report.physical_bytes;
            assert!(existing.updated_unix_ms.is_some());
            assert_eq!(existing, expected_existing, "all other inspected fields must survive merge");
            let missing = rebuilt.get(&absent.block_slab_id()).unwrap().clone();
            let absent_report = reports.iter().find(|row| row.block_slab_id == absent.block_slab_id()).unwrap();
            assert_eq!(missing, BlockStoreSlabDescriptor {
                stored_slab_id: absent.block_slab_id(), block_slab_id: absent.block_slab_id(),
                owner_shard_id: None, state: BlockStoreSlabState::DelayedDestroy,
                physical_bytes: absent_report.physical_bytes, logical_bytes: 0,
                created_unix_ms: absent_report.modified_unix_ms, updated_unix_ms: missing.updated_unix_ms,
                first_block_id: None, last_block_id: None, readable_prefix_physical_bytes: 0,
                verified_source_mtime_unix_ms: None, has_corruption: false,
                first_error_offset: None, first_error: None,
            }, "a delayed-only row does not claim inspected contents or ownership");
            assert!(missing.updated_unix_ms.is_some());
            let reopened = BlockStore::new(root.path());
            assert_eq!(reopened.read(&survivor).unwrap(), b"survivor exact data");
            assert_eq!(reopened.delayed_destroy_slab_ids().unwrap(),
                vec![absent.block_slab_id(), overlap.block_slab_id()]);
        }
    }
}

/// Every `write(2)` the manifest file is handed, counted for the life of the process.
///
/// COUNTED RATHER THAN TIMED, for the reason `directory_fsyncs` is: how many syscalls one persist
/// costs is the shape itself, and it reads the same number on a loaded box as on an idle one.
///
/// THE COUNTER SITS ON THE FILE, UNDER THE ONE `write_all`. The manifest used to be a JSON
/// document that `serde_json` hands to its writer in fragments -- a key, a colon, a number, a
/// comma -- and against a bare `File` that was one syscall per fragment: measured at 8,000 slabs,
/// two persists of a 2,813,816-byte manifest cost 1,600,144 `write` calls and 97.8% of the
/// process's syscall time, which is why a buffer and this counter went in. The manifest is one
/// encoded frame now and goes out in a single `write_all`, so the count is one per persist. The
/// counter stays on the file rather than above anything, so a regression back to a writer that
/// emits the document in pieces would still read as what it is.
static MANIFEST_FILE_WRITES: AtomicU64 = AtomicU64::new(0);

/// `write(2)` calls the manifest file has taken so far.
///
/// Process-global and shared by every store in the process, so a caller measuring one persist must
/// take a DELTA across it, never an absolute.
pub(crate) fn manifest_file_writes() -> u64 {
    MANIFEST_FILE_WRITES.load(Ordering::Relaxed)
}

/// A writer that counts the syscalls it actually issues.
pub(super) struct CountedFileWrites<W: Write>(pub(super) W);

impl<W: Write> Write for CountedFileWrites<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        MANIFEST_FILE_WRITES.fetch_add(1, Ordering::Relaxed);
        self.0.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

pub(super) fn load_slab_manifest_at(
    root: &Path,
    tally: &mut BlockStoreReadTally,
) -> Result<SlabCatalog, BlockStoreError> {
    let path = slab_manifest_path(root);
    if !crate::served_storage::try_exists(&path)? {
        return Ok(SlabCatalog::new());
    }
    let raw = read_block_store_file(&path, tally)?
        .into_bytes_charged_to_the_process_only();
    let manifest = decode_slab_manifest(&raw).map_err(|reason| {
        BlockStoreError::CorruptBlockEnvelope {
            block_slab_id: 0,
            offset: 0,
            reason: format!("corrupt slab manifest: {reason}"),
        }
    })?;
    Ok(manifest
        .slabs
        .into_iter()
        .map(|slab| (slab.block_slab_id, slab))
        .collect())
}

pub(super) fn rebuild_slab_manifest_at(
    root: &Path,
    tally: &mut BlockStoreReadTally,
) -> Result<SlabCatalog, BlockStoreError> {
    rebuild_slab_manifest_of(root, slab_ids_at(root)?, tally)
}

/// `rebuild_slab_manifest_at` over the given root slabs only: a file at a slab name outside the
/// set is neither read nor described. Nor is a slab reserved for a shard: its row is the shard's,
/// and comes back with the shard's meta when the shard adopts it.
pub(super) fn rebuild_slab_manifest_of(
    root: &Path,
    slab_ids: Vec<u64>,
    tally: &mut BlockStoreReadTally,
) -> Result<SlabCatalog, BlockStoreError> {
    let mut slabs = SlabCatalog::new();
    let mut retired = Vec::new();
    let latest = slab_ids.iter().copied().max().unwrap_or_default();
    let owned_formats = owned_writer::owned_format_ids(root)?;
    for block_slab_id in slab_ids.into_iter().filter(|id| !owned_formats.contains(id)) {
        let path = super::slab_ids::locate_slab_file(root, block_slab_id);
        let bytes = read_block_store_file(&path, tally)?
            .into_bytes_charged_to_the_process_only();
        let owned_format = owned_formats.contains(&block_slab_id);
        let report = inspect_slab(&bytes, block_slab_id, owned_format);
        slabs.insert(
            block_slab_id,
            BlockStoreSlabDescriptor {
                stored_slab_id: block_slab_id,
                block_slab_id,
                owner_shard_id: report.owner_shard_id,
                state: if block_slab_id == latest && !owned_format {
                    BlockStoreSlabState::Active
                } else {
                    BlockStoreSlabState::Sealed
                },
                physical_bytes: bytes.len() as u64,
                logical_bytes: report.logical_bytes,
                created_unix_ms: file_created_unix_ms(&path)
                    .or_else(|| file_modified_unix_ms(&path)),
                updated_unix_ms: file_modified_unix_ms(&path)
                    .or_else(|| file_created_unix_ms(&path)),
                first_block_id: report.first_block_id,
                last_block_id: report.last_block_id,
                readable_prefix_physical_bytes: report.readable_prefix_physical_bytes,
                // This path inspected the slab, so record the identity it was verified against;
                // leaving it empty makes the next reconcile re-read a slab this one just proved.
                verified_source_mtime_unix_ms: file_modified_unix_ms(&path)
                    .or_else(|| file_created_unix_ms(&path)),
                has_corruption: report.has_corruption,
                first_error_offset: report.first_error_offset,
                first_error: report.first_error,
            }, &mut retired,
        );
        retired.clear(); // Startup-local catalog: no shared catalog guard to outlive.
    }
    for delayed in delayed_destroy_slab_reports_at(root)? {
        if owned_formats.contains(&delayed.block_slab_id) {
            continue;
        }
        let updated_unix_ms = Some(now_unix_ms());
        let mut slab = slabs.ensure_with(delayed.block_slab_id, || BlockStoreSlabDescriptor {
                stored_slab_id: delayed.block_slab_id,
                block_slab_id: delayed.block_slab_id,
                owner_shard_id: None,
                state: BlockStoreSlabState::DelayedDestroy,
                physical_bytes: delayed.physical_bytes,
                logical_bytes: 0,
                created_unix_ms: delayed.modified_unix_ms,
                updated_unix_ms,
                first_block_id: None,
                last_block_id: None,
                readable_prefix_physical_bytes: 0,
                verified_source_mtime_unix_ms: None,
                has_corruption: false,
                first_error_offset: None,
                first_error: None,
            });
        // A disk-inspected row keeps all other fields; a delayed-only row keeps
        // the historical unknown-owner/zero-readable-prefix defaults above.
        slab.state = BlockStoreSlabState::DelayedDestroy;
        slab.updated_unix_ms = updated_unix_ms;
        slab.physical_bytes = delayed.physical_bytes;
    }
    Ok(slabs)
}

/// Re-verify every slab on every open, as before this was made skippable.
///
/// The escape hatch for a deployment that suspects its slabs: it costs the full cold-start CPU
/// again, which is the point.
fn reverify_all_slabs() -> bool {
    std::env::var("TS_REVERIFY_ALL_SLABS")
        .map(|value| matches!(value.trim(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

/// What one reconcile did, beyond whether it changed anything.
///
/// `slabs_skipped_reinspection` is the DENOMINATOR for the skip route. The skip is on by default
/// (`TS_REVERIFY_ALL_SLABS` unset) but needs a slab that is sealed AND already carries a
/// `verified_source_mtime_unix_ms` matching the file -- which the open that stamped it only wrote
/// out afterwards. A guard that opens the store twice therefore skips NOTHING and tests nothing;
/// it takes a third open. Reporting the count is what lets such a guard prove the route ran
/// before it asserts anything about it.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct SlabManifestReconcileOutcome {
    pub changed: bool,
    pub slabs_skipped_reinspection: usize,
    /// What the slab inspection read off disk, summed from the WORKERS OWN TALLIES.
    ///
    /// Carried back rather than read off the process counter because the inspection runs on
    /// threads this function spawns: a caller sampling the process counter either side of this
    /// call would read every other store in the process along with its own.
    pub file_bytes_read: u64,
    pub file_reads: u64,
}

pub(super) fn reconcile_slab_manifest_with_disk(
    root: &Path,
    slabs: &mut SlabCatalog,
) -> Result<SlabManifestReconcileOutcome, BlockStoreError> {
    reconcile_with_reports(root, slabs, delayed_destroy_slab_reports_at(root)?, None)
}

pub(super) fn reconcile_with_identity(
    root: &Path, slabs: &mut SlabCatalog, catalog: &durable_namespace::Catalog,
) -> Result<SlabManifestReconcileOutcome, BlockStoreError> {
    let mut outcome = reconcile_with_reports(root, slabs, catalog.delayed_reports(root)?, Some(catalog))?;
    outcome.changed |= catalog.apply_lifecycle(slabs);
    Ok(outcome)
}

fn reconcile_with_reports(
    root: &Path, slabs: &mut SlabCatalog, reports: Vec<BlockStoreDelayedDestroySlabReport>,
    catalog: Option<&durable_namespace::Catalog>,
) -> Result<SlabManifestReconcileOutcome, BlockStoreError> {
    let mut retired = Vec::new();
    let mut changed = false;
    let mut file_bytes_read = 0_u64;
    let mut file_reads = 0_u64;
    let bound_slab_ids = slab_ids_at(root)?
        .into_iter()
        .filter(|id| catalog.map_or(true, |catalog| catalog.binds_root(*id)))
        .collect::<BTreeSet<_>>();
    let owned_formats = owned_writer::owned_format_ids(root)?;
    // A slab reserved for a shard is neither read nor given a row here: both come with the
    // shard's own meta when the shard adopts it.
    let live_slab_ids = bound_slab_ids
        .iter()
        .copied()
        .filter(|id| !owned_formats.contains(id))
        .collect::<BTreeSet<_>>();
    let delayed_slabs = reports
        .into_iter()
        .filter(|report| !owned_formats.contains(&report.block_slab_id))
        .map(|report| (report.block_slab_id, report))
        .collect::<BTreeMap<_, _>>();
    let latest = bound_slab_ids
        .iter()
        .next_back()
        .copied()
        .unwrap_or_default();

    // Read and hash the slabs in parallel, then apply the slab updates in the original order.
    //
    // Inspecting a slab re-verifies the sha256 of every block record in it, and this runs at EVERY
    // engine open. Measured on a live store: ~950 MB of slabs took about 70 s of a cold start
    // (13.5 MB/s, against hundreds of MB/s for sha256) with the process pinned at 99% of one core.
    // Only the reads and hashing are shared out; the update loop below is unchanged and still walks
    // `live_slab_ids` in order, so it makes the same decisions in the same sequence.
    let mut ordered_slab_ids = live_slab_ids.iter().copied().collect::<Vec<_>>();
    // Leave out the sealed slabs whose file is still exactly what their descriptor was verified
    // against. Inspecting one re-reads it and re-hashes every record in it, which is the bulk of a
    // cold open -- 30.7 s of CPU in a 32.0 s restart on this store, 96% CPU-bound -- and for a slab
    // nobody has touched it recomputes an answer already on disk.
    //
    // Deliberately narrow. Only a SEALED slab already in the manifest, not marked corrupt, already
    // in the state it should be in, whose size AND mtime both still match what was verified. The
    // active slab is always inspected: it is the one being appended to. Anything unreadable or
    // unrecorded falls through to a full inspection, so the skip can only ever be taken on evidence.
    if !reverify_all_slabs() {
        ordered_slab_ids.retain(|block_slab_id| {
            if *block_slab_id == latest {
                return true;
            }
            let Some(slab) = slabs.get(block_slab_id).map(|slab| slab.clone()) else {
                return true;
            };
            if slab.owner_shard_id.is_some() != owned_formats.contains(block_slab_id) {
                return true;
            }
            if slab.has_corruption || slab.state != BlockStoreSlabState::Sealed {
                return true;
            }
            let Some(verified_mtime) = slab.verified_source_mtime_unix_ms else {
                return true;
            };
            let path = slab_path_of(root, slab.owner_shard_id, *block_slab_id);
            let Ok(meta) = crate::served_storage::metadata(&path) else {
                return true;
            };
            if meta.len() != slab.physical_bytes {
                return true;
            }
            file_modified_unix_ms(&path) != Some(verified_mtime)
        });
    }
    let slabs_skipped_reinspection = live_slab_ids.len().saturating_sub(ordered_slab_ids.len());
    let workers = std::thread::available_parallelism()
        .map(|value| value.get())
        .unwrap_or(1)
        .clamp(1, 8)
        .min(ordered_slab_ids.len().max(1));
    type InspectedSlab = (u64, BlockStoreSlabReport, Option<u64>, Option<u64>, u64, u64);
    // A BATCH at a time. Fanning out over the whole list first was the same 2x, but held every
    // slab's report until the update loop ran and took peak RSS from 385 MB to ~960 MB. Worker
    // count made no difference to that, which is the tell: it is the retained reports, not the slab
    // buffers. One batch in flight keeps the speed and the memory.
    for batch in ordered_slab_ids.chunks(workers.max(1)) {
        let mut inspected: Vec<Option<Result<InspectedSlab, std::io::Error>>> =
            (0..batch.len()).map(|_| None).collect();
        std::thread::scope(|scope| {
            for (slot, block_slab_id) in inspected.iter_mut().zip(batch.iter()) {
                let owned_format = owned_formats.contains(block_slab_id);
                scope.spawn(move || {
                    *slot = Some(inspect_slab_file(root, *block_slab_id, owned_format).map(|file| {
                        (
                            file.physical_bytes,
                            file.report,
                            file.created_unix_ms,
                            file.updated_unix_ms,
                            file.bytes_read,
                            file.reads,
                        )
                    }));
                });
            }
        });

        for (slot, block_slab_id) in inspected.iter_mut().zip(batch.iter()) {
            let (
                physical_bytes,
                report,
                created_unix_ms,
                updated_unix_ms,
                taken_bytes,
                taken_reads,
            ) = slot
                .take()
                .expect("every slab in the batch is inspected exactly once")?;
            file_bytes_read = file_bytes_read.saturating_add(taken_bytes);
            file_reads = file_reads.saturating_add(taken_reads);
            let desired_state = if *block_slab_id == latest && !owned_formats.contains(block_slab_id) {
            BlockStoreSlabState::Active
        } else {
            BlockStoreSlabState::Sealed
        };
        if slabs.contains_key(block_slab_id) {
                let mut slab = slabs.get_mut(block_slab_id).expect("reconciled record");
                let old = slab.clone();
                let content_changed = slab.stored_slab_id != *block_slab_id
                    || slab.block_slab_id != *block_slab_id
                    || slab.owner_shard_id != report.owner_shard_id
                    || slab.state != desired_state
                    || slab.physical_bytes != physical_bytes
                    || slab.logical_bytes != report.logical_bytes
                    || slab.first_block_id != report.first_block_id
                    || slab.last_block_id != report.last_block_id
                    || slab.readable_prefix_physical_bytes
                        != report.readable_prefix_physical_bytes
                    || slab.has_corruption != report.has_corruption
                    || slab.first_error_offset != report.first_error_offset
                    || slab.first_error != report.first_error;
                slab.stored_slab_id = *block_slab_id;
                slab.block_slab_id = *block_slab_id;
                slab.owner_shard_id = report.owner_shard_id;
                slab.state = desired_state;
                slab.physical_bytes = physical_bytes;
                slab.logical_bytes = report.logical_bytes;
                slab.created_unix_ms = slab.created_unix_ms.or(created_unix_ms);
                if content_changed {
                    slab.updated_unix_ms = updated_unix_ms;
                }
                slab.first_block_id = report.first_block_id;
                slab.last_block_id = report.last_block_id;
                slab.readable_prefix_physical_bytes = report.readable_prefix_physical_bytes;
                slab.has_corruption = report.has_corruption;
                slab.first_error_offset = report.first_error_offset;
                slab.first_error = report.first_error;
                // What this descriptor has now been verified against, so the next open can tell
                // whether the file still matches without reading it.
                slab.verified_source_mtime_unix_ms = updated_unix_ms;
                changed |= *slab != old;
        } else {
                slabs.insert(
                    *block_slab_id,
                    BlockStoreSlabDescriptor {
                        stored_slab_id: *block_slab_id,
                        block_slab_id: *block_slab_id,
                        owner_shard_id: report.owner_shard_id,
                        state: desired_state,
                        physical_bytes,
                        logical_bytes: report.logical_bytes,
                        created_unix_ms,
                        updated_unix_ms,
                        first_block_id: report.first_block_id,
                        last_block_id: report.last_block_id,
                        readable_prefix_physical_bytes: report.readable_prefix_physical_bytes,
                        // Just inspected, so record what it was verified against; otherwise the
                        // next open re-reads and re-hashes a slab this one already proved.
                        verified_source_mtime_unix_ms: updated_unix_ms,
                        has_corruption: report.has_corruption,
                        first_error_offset: report.first_error_offset,
                        first_error: report.first_error,
                    }, &mut retired,
                );
                retired.clear(); // Reconcile is startup-local, not catalog-guarded.
                changed = true;
        }
        }
    }

    for (block_slab_id, report) in &delayed_slabs {
        let old = slabs.get(block_slab_id).map(|slab| slab.clone());
        slabs.insert(
            *block_slab_id,
            BlockStoreSlabDescriptor {
                stored_slab_id: *block_slab_id,
                block_slab_id: *block_slab_id,
                owner_shard_id: old.as_ref().and_then(|slab| slab.owner_shard_id),
                state: BlockStoreSlabState::DelayedDestroy,
                physical_bytes: report.physical_bytes,
                logical_bytes: old.as_ref().map(|slab| slab.logical_bytes).unwrap_or(0),
                created_unix_ms: old
                    .as_ref()
                    .and_then(|slab| slab.created_unix_ms)
                    .or(report.modified_unix_ms),
                // A rename preserves the last append's mtime, not the quarantine arrival.
                // Keep a durable arrival stamp, or restart the grace window if it was lost.
                updated_unix_ms: old
                    .as_ref()
                    .filter(|slab| slab.state == BlockStoreSlabState::DelayedDestroy)
                    .and_then(|slab| slab.updated_unix_ms)
                    .or_else(|| Some(now_unix_ms())),
                first_block_id: old.as_ref().and_then(|slab| slab.first_block_id),
                last_block_id: old.as_ref().and_then(|slab| slab.last_block_id),
                readable_prefix_physical_bytes: 0,
                verified_source_mtime_unix_ms: None,
                has_corruption: false,
                first_error_offset: None,
                first_error: None,
            }, &mut retired,
        );
        retired.clear();
        changed |= slabs.get(block_slab_id).as_deref() != old.as_ref();
    }

    let known_ids = slabs.keys().copied().collect::<Vec<_>>();
    for block_slab_id in known_ids {
        if live_slab_ids.contains(&block_slab_id)
            || delayed_slabs.contains_key(&block_slab_id)
        {
            continue;
        }
        if let Some(mut slab) = slabs.get_mut(&block_slab_id) {
            if slab.state != BlockStoreSlabState::Purged {
                slab.state = BlockStoreSlabState::Purged;
                slab.updated_unix_ms = Some(now_unix_ms());
                changed = true;
            }
        }
    }

    // NORMALISE THE GROUPING ID ON EVERY DESCRIPTOR, not only on the ones this open re-read.
    //
    // The stored id IS the slab id, and every path that WRITES one now writes the slab id itself,
    // so a descriptor this process builds cannot diverge. The manifest is the one way a different
    // number enters: `stored_slab_id` serializes -- as of #2487 under its own canonical key, with
    // the older `band_id` accepted on read only -- and
    // `load_slab_manifest_at` keeps whatever the file carried. The inspect loop above rewrites
    // it, but only for the slabs it actually inspected, and by default this open deliberately
    // SKIPS every sealed slab whose size and mtime still match what it was verified against. A
    // descriptor on that skip route, and one for a slab no longer on disk at all, never reached
    // that write.
    //
    // It matters because consumers read the STORED value instead of recomputing it:
    // `gc_utility_candidates` groups slabs by it in two places, and `compute_slab_usage`
    // keys its per-slab usage rows by it. Two slabs carrying one id there are summed together, so
    // each slab's GC utility is scored against the other slab's bytes. Enforcing the invariant
    // once, here, at the only point a stored id enters the process, is what makes every consumer
    // -- including the next one written -- correct without having to know about this.
    for (block_slab_id, mut slab) in slabs.iter_mut() {
        let normalised_slab_id = *block_slab_id;
        if slab.stored_slab_id != normalised_slab_id || slab.block_slab_id != *block_slab_id {
            slab.stored_slab_id = normalised_slab_id;
            slab.block_slab_id = *block_slab_id;
            changed = true;
        }
    }

    Ok(SlabManifestReconcileOutcome {
        changed,
        slabs_skipped_reinspection,
        file_bytes_read,
        file_reads,
    })
}

/// One slab file read and verified: its length, what inspecting it found, its created and
/// modified stamps, and what the read took off disk.
pub(super) struct InspectedSlabFile {
    pub(super) physical_bytes: u64,
    pub(super) report: BlockStoreSlabReport,
    pub(super) created_unix_ms: Option<u64>,
    pub(super) updated_unix_ms: Option<u64>,
    pub(super) bytes_read: u64,
    pub(super) reads: u64,
}

/// Reads slab `block_slab_id` and re-verifies every record in it.
///
/// The read is taken on a tally of its own: an open runs this on worker threads it spawns, and the
/// tally publishes into the process counter when it drops, which is the only way a worker's bytes
/// reach that total. The bytes read are also handed back, so the caller can charge them to the
/// store that asked.
pub(super) fn inspect_slab_file(
    root: &Path,
    block_slab_id: u64,
    owned_format: bool,
) -> std::io::Result<InspectedSlabFile> {
    let path = super::slab_ids::locate_slab_file(root, block_slab_id);
    let mut tally = BlockStoreReadTally::start();
    // The read is consumed first, which ends its borrow of the tally before the tally is asked
    // what it took.
    let read = read_block_store_file(&path, &mut tally)
        .map(|read| read.into_bytes_charged_to_the_process_only());
    let (bytes_read, reads) = tally.taken();
    let bytes = read?;
    Ok(InspectedSlabFile {
        physical_bytes: bytes.len() as u64,
        report: inspect_slab(&bytes, block_slab_id, owned_format),
        created_unix_ms: file_created_unix_ms(&path).or_else(|| file_modified_unix_ms(&path)),
        updated_unix_ms: file_modified_unix_ms(&path).or_else(|| file_created_unix_ms(&path)),
        bytes_read,
        reads,
    })
}

/// Takes what reading the file found into a row: its size, its records' bytes and block range,
/// how far it reads cleanly and any damage, and the stamp it was verified against. The row's
/// state and owner are left as they are.
pub(super) fn apply_slab_inspection(slab: &mut BlockStoreSlabDescriptor, file: &InspectedSlabFile) {
    slab.physical_bytes = file.physical_bytes;
    slab.logical_bytes = file.report.logical_bytes;
    slab.created_unix_ms = slab.created_unix_ms.or(file.created_unix_ms);
    slab.first_block_id = file.report.first_block_id;
    slab.last_block_id = file.report.last_block_id;
    slab.readable_prefix_physical_bytes = file.report.readable_prefix_physical_bytes;
    slab.has_corruption = file.report.has_corruption;
    slab.first_error_offset = file.report.first_error_offset;
    slab.first_error = file.report.first_error.clone();
    slab.verified_source_mtime_unix_ms = file.updated_unix_ms;
}

/// Write the whole slab manifest out, and COUNT that it happened.
///
/// THE COUNTER IS A PARAMETER, NOT THE CALLER'S RESPONSIBILITY. `slab_manifest_writes` used to be
/// bumped by hand at the call sites, and exactly ONE of the twelve did it -- the periodic write in
/// `install_slab`. Every other route here, the slab roll included, wrote a whole manifest the
/// counter never saw, so a rolling round reported zero manifest writes while its roll barriers
/// fired. Taking `stats` makes counting a condition of calling at all, the way
/// `manifest_file_writes` counts inside the writer it wraps: a new call site cannot compile
/// without handing over somewhere to count.
pub(super) fn persist_slab_manifest(
    root: &Path,
    slabs: &SlabCatalog,
    stats: &mut BlockStoreStats,
) -> Result<(), BlockStoreError> {
    if crate::served_storage::try_exists(durable_namespace::marker(root))? {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "identity manifest cannot be replaced by a descriptor-only cache").into());
    }
    // Only the rows no shard owns: an owned row's durable home is its shard's meta.
    let unowned = slabs.values().filter(|slab| slab.owner_shard_id.is_none());
    let bytes = super::slab_manifest_wire::encode_slab_record_manifest(1, unowned);
    persist_slab_manifest_bytes(root, bytes, stats, false)
}

/// Writes the store's manifest with its identity catalog. It lists only the rows no shard owns:
/// an owned row's durable home is its shard's meta, which the shard adopts at load.
pub(super) fn persist_slab_manifest_with_identity(
    root: &Path, slabs: &BTreeMap<u64, BlockStoreSlabDescriptor>,
    namespace: &durable_namespace::Catalog, stats: &mut BlockStoreStats,
) -> Result<(), BlockStoreError> {
    let unowned = slabs.values().filter(|row| row.owner_shard_id.is_none());
    let bytes = super::slab_manifest_wire::encode_slab_manifest_with_identity(unowned, namespace)?;
    persist_slab_manifest_bytes(root, bytes, stats, true)
}

fn persist_slab_manifest_bytes(root: &Path, bytes: Vec<u8>, stats: &mut BlockStoreStats, identity: bool) -> Result<(), BlockStoreError> {
    crate::served_storage::create_dir_all(root)?;
    let path = slab_manifest_path(root);
    let temp_path = path.with_extension(format!(
        "tmp.{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or_default()
    ));
    // ENCODED STRAIGHT FROM THE DESCRIPTORS, in one buffer, and written once. The document is a
    // single checksummed frame, so its length and crc have to be known before the first byte goes
    // out; holding the encoded bytes is what that costs, and cloning every descriptor into a
    // `BlockStoreSlabManifest` first would hold them all a second time.
    #[cfg(test)]
    if identity { durable_namespace::note_publication(); }
    {
        let mut temp = CountedFileWrites(crate::served_storage::create(&temp_path)?);
        temp.write_all(&bytes)?;
        temp.flush()?;
        // `sync_all` on the `File` itself. Nothing is buffered above it, so what is made durable
        // is exactly the frame that was encoded.
        #[cfg(test)]
        catalog_publication::publication_error("temp_sync")?;
        #[cfg(test)]
        if identity { durable_namespace::note_metadata_sync(); }
        temp.0.sync_all()?;
    }
    crate::served_storage::rename(&temp_path, &path)?;
    #[cfg(test)]
    catalog_publication::publication_error("directory_sync")?;
    if identity { durable_namespace::sync_dir(root)?; } else { sync_parent_dir(&path)?; }
    // Counted where the manifest LANDS. Any `?` above means the document never replaced the live
    // one, and a count taken on entry would report a write that did not happen.
    stats.slab_manifest_writes = stats.slab_manifest_writes.saturating_add(1);
    Ok(())
}

/// Slab descriptors walked by `summarize_slabs`, counted for the life of the process.
///
/// THE COUNTER SITS ON THE WALK, not on any caller. Summarising is O(slabs) and several callers
/// reach it; what a caller is charged is the number of descriptors it walked, and only the walk
/// itself can report that whoever asked for it.
static SLAB_DESCRIPTORS_SUMMARISED: AtomicU64 = AtomicU64::new(0);

/// Slab descriptors summarised so far. Process-global: take a DELTA across the stage.
pub(crate) fn slab_descriptors_summarised() -> u64 {
    SLAB_DESCRIPTORS_SUMMARISED.load(Ordering::Relaxed)
}

pub(super) fn summarize_slabs(
    slabs: &impl SlabView,
) -> BlockStoreSlabSummary {
    let mut summary = BlockStoreSlabSummary::default();
    SLAB_DESCRIPTORS_SUMMARISED.fetch_add(slabs.descriptor_count() as u64, Ordering::Relaxed);
    let now = now_unix_ms();
    slabs.visit_descriptors(&mut |slab| {
        update_oldest_slab_timestamp(&mut summary.oldest_known_slab_unix_ms, slab);
        summary.total_known_physical_bytes = summary
            .total_known_physical_bytes
            .saturating_add(slab.physical_bytes);
        match slab.state {
            BlockStoreSlabState::Active => {
                update_oldest_slab_timestamp(&mut summary.oldest_live_slab_unix_ms, slab);
                summary.active_slabs = summary.active_slabs.saturating_add(1);
                summary.active_physical_bytes = summary
                    .active_physical_bytes
                    .saturating_add(slab.physical_bytes);
                summary.live_physical_bytes = summary
                    .live_physical_bytes
                    .saturating_add(slab.physical_bytes);
            }
            BlockStoreSlabState::Sealed => {
                update_oldest_slab_timestamp(&mut summary.oldest_live_slab_unix_ms, slab);
                summary.sealed_slabs = summary.sealed_slabs.saturating_add(1);
                summary.sealed_physical_bytes = summary
                    .sealed_physical_bytes
                    .saturating_add(slab.physical_bytes);
                summary.live_physical_bytes = summary
                    .live_physical_bytes
                    .saturating_add(slab.physical_bytes);
            }
            BlockStoreSlabState::DelayedDestroy => {
                update_oldest_slab_timestamp(
                    &mut summary.oldest_reclaimable_slab_unix_ms,
                    slab,
                );
                summary.delayed_destroy_slabs = summary.delayed_destroy_slabs.saturating_add(1);
                summary.delayed_destroy_physical_bytes = summary
                    .delayed_destroy_physical_bytes
                    .saturating_add(slab.physical_bytes);
                summary.reclaimable_physical_bytes = summary
                    .reclaimable_physical_bytes
                    .saturating_add(slab.physical_bytes);
            }
            BlockStoreSlabState::Purged => {
                summary.purged_slabs = summary.purged_slabs.saturating_add(1);
                summary.purged_physical_bytes = summary
                    .purged_physical_bytes
                    .saturating_add(slab.physical_bytes);
            }
        }
    });
    summary.oldest_known_slab_age_ms = summary
        .oldest_known_slab_unix_ms
        .map(|timestamp| now.saturating_sub(timestamp));
    summary.oldest_live_slab_age_ms = summary
        .oldest_live_slab_unix_ms
        .map(|timestamp| now.saturating_sub(timestamp));
    summary.oldest_reclaimable_slab_age_ms = summary
        .oldest_reclaimable_slab_unix_ms
        .map(|timestamp| now.saturating_sub(timestamp));
    summary
}

pub(super) fn update_oldest_slab_timestamp(
    target: &mut Option<u64>,
    slab: &BlockStoreSlabDescriptor,
) {
    let Some(timestamp) = slab.updated_unix_ms.or(slab.created_unix_ms) else {
        return;
    };
    if target.map(|current| timestamp < current).unwrap_or(true) {
        *target = Some(timestamp);
    }
}

pub(super) fn ensure_slab_descriptor(
    slabs: &mut SlabCatalog,
    root: &Path,
    block_slab_id: u64,
    state: BlockStoreSlabState,
) {
    drop(slabs.ensure_with(block_slab_id, || {
        let physical_bytes = slab_path_of(root, None, block_slab_id)
            .metadata()
            .map(|metadata| metadata.len())
            .unwrap_or_default();
        BlockStoreSlabDescriptor {
            stored_slab_id: block_slab_id,
            block_slab_id,
            owner_shard_id: None,
            state,
            physical_bytes,
            logical_bytes: physical_bytes,
            created_unix_ms: file_created_unix_ms(&slab_path_of(root, None, block_slab_id))
                .or_else(|| file_modified_unix_ms(&slab_path_of(root, None, block_slab_id))),
            updated_unix_ms: file_modified_unix_ms(&slab_path_of(root, None, block_slab_id)),
            first_block_id: None,
            last_block_id: None,
            readable_prefix_physical_bytes: physical_bytes,
            verified_source_mtime_unix_ms: None,
            has_corruption: false,
            first_error_offset: None,
            first_error: None,
        }
    }));
    let transition_unix_ms = now_unix_ms();
    for mut slab in slabs.values_mut() {
        if slab.block_slab_id == block_slab_id {
            slab.state = state;
            slab.updated_unix_ms = Some(transition_unix_ms);
        } else if slab.state == BlockStoreSlabState::Active && slab.owner_shard_id.is_none() {
            slab.state = BlockStoreSlabState::Sealed;
            slab.updated_unix_ms = Some(transition_unix_ms);
        }
    }
}

pub(super) fn upsert_slab_after_append(
    slabs: &mut SlabCatalog,
    block_slab_id: u64,
    physical_bytes: u64,
    logical_bytes_written: u64,
    block_id: u64,
) {
    let mut slab = slabs.ensure_with(block_slab_id, || BlockStoreSlabDescriptor {
            stored_slab_id: block_slab_id,
            block_slab_id,
            owner_shard_id: None,
            state: BlockStoreSlabState::Active,
            physical_bytes: 0,
            logical_bytes: 0,
            created_unix_ms: Some(now_unix_ms()),
            updated_unix_ms: Some(now_unix_ms()),
            first_block_id: Some(block_id),
            last_block_id: Some(block_id),
            readable_prefix_physical_bytes: 0,
            verified_source_mtime_unix_ms: None,
            has_corruption: false,
            first_error_offset: None,
            first_error: None,
        });
    let updated_unix_ms = now_unix_ms();
    slab.state = BlockStoreSlabState::Active;
    slab.physical_bytes = physical_bytes;
    slab.readable_prefix_physical_bytes = physical_bytes;
    slab.has_corruption = false;
    slab.first_error_offset = None;
    slab.first_error = None;
    slab.logical_bytes = slab.logical_bytes.saturating_add(logical_bytes_written);
    if slab.created_unix_ms.is_none() {
        slab.created_unix_ms = Some(updated_unix_ms);
    }
    slab.updated_unix_ms = Some(updated_unix_ms);
    slab.first_block_id = Some(
        slab
            .first_block_id
            .map_or(block_id, |first| first.min(block_id)),
    );
    slab.last_block_id = Some(
        slab
            .last_block_id
            .map_or(block_id, |last| last.max(block_id)),
    );
}

pub(super) fn set_slab_state(
    slabs: &mut SlabCatalog,
    block_slab_id: u64,
    state: BlockStoreSlabState,
) {
    let mut slab = slabs.ensure_with(block_slab_id, || BlockStoreSlabDescriptor {
            stored_slab_id: block_slab_id,
            block_slab_id,
            owner_shard_id: None,
            state,
            physical_bytes: 0,
            logical_bytes: 0,
            created_unix_ms: Some(now_unix_ms()),
            updated_unix_ms: Some(now_unix_ms()),
            first_block_id: None,
            last_block_id: None,
            readable_prefix_physical_bytes: 0,
            verified_source_mtime_unix_ms: None,
            has_corruption: false,
            first_error_offset: None,
            first_error: None,
        });
    slab.state = state;
    slab.updated_unix_ms = Some(now_unix_ms());
}

