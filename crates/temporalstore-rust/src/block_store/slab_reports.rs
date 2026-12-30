// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! BlockStore slab descriptor/summary + stream-backed slab runtime report, extracted from block_store.rs.

use super::*;

/// Map a slab descriptor's lifecycle state to the index-log `SlabCatalogState` (1:1). Kept a free fn
/// so both directions of the MANIFEST-CONFORMANCE FOLD conversion share one mapping.
fn slab_state_to_catalog_state(state: BlockStoreSlabState) -> crate::index_log::SlabCatalogState {
    match state {
        BlockStoreSlabState::Active => crate::index_log::SlabCatalogState::Active,
        BlockStoreSlabState::Sealed => crate::index_log::SlabCatalogState::Sealed,
        BlockStoreSlabState::DelayedDestroy => crate::index_log::SlabCatalogState::DelayedDestroy,
        BlockStoreSlabState::Purged => crate::index_log::SlabCatalogState::Purged,
    }
}

/// One owned slab as the durable entry a shard's index-log meta records.
fn owned_slab_entry(slab: &BlockStoreSlabDescriptor) -> crate::index_log::SlabCatalogEntry {
    crate::index_log::SlabCatalogEntry { owner_shard_id: slab.owner_shard_id,
        block_slab_id: slab.block_slab_id,
        state: slab_state_to_catalog_state(slab.state),
        physical_bytes: slab.physical_bytes,
        logical_bytes: slab.logical_bytes,
        created_unix_ms: slab.created_unix_ms,
        updated_unix_ms: slab.updated_unix_ms,
        first_block_id: slab.first_block_id,
        last_block_id: slab.last_block_id,
        version: 0,
    }
}

#[cfg(test)]
mod indexed_roll_catalog_tests {
    use super::*;

    #[test]
    fn roll_meta_snapshot_visits_only_the_selected_shards_slabs() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let first = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        for peer in 8..24 {
            store.roll_slab_for_shard(peer).unwrap();
        }
        let last = store.roll_slab_for_shard(7).unwrap().new_block_slab_id;
        let (expected, walks, visits) = {
            let inner = store.catalog();
            let expected: Vec<_> = inner.slabs.values()
                .filter(|slab| slab.owner_shard_id == Some(7))
                .map(|slab| owned_slab_entry(&slab)).collect();
            assert!(inner.slabs.len() > expected.len());
            (expected, inner.slabs.enumeration_counters(), inner.slabs.owner_index_visits())
        };
        let actual = store.shard_slab_catalog(7);
        assert_eq!(actual, expected);
        assert_eq!(actual.iter().map(|slab| slab.block_slab_id).collect::<Vec<_>>(), [first, last]);
        assert_eq!(actual[0].state, crate::index_log::SlabCatalogState::Sealed);
        assert_eq!(actual[1].state, crate::index_log::SlabCatalogState::Active);
        assert!(store.shard_slab_catalog(99).is_empty());
        let inner = store.catalog();
        assert_eq!(inner.slabs.enumeration_counters(), walks);
        assert_eq!(inner.slabs.owner_index_visits() - visits, 2);
    }
}

fn catalog_state_to_slab_state(state: crate::index_log::SlabCatalogState) -> BlockStoreSlabState {
    match state {
        crate::index_log::SlabCatalogState::Active => BlockStoreSlabState::Active,
        crate::index_log::SlabCatalogState::Sealed => BlockStoreSlabState::Sealed,
        crate::index_log::SlabCatalogState::DelayedDestroy => BlockStoreSlabState::DelayedDestroy,
        crate::index_log::SlabCatalogState::Purged => BlockStoreSlabState::Purged,
    }
}

impl BlockStore {
    pub(crate) fn checkpoint_slab_descriptors(
        &self,
        ids: &BTreeSet<u64>,
    ) -> BTreeMap<u64, BlockStoreSlabDescriptor> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        ids.iter().filter_map(|&id| inner.slabs.get(&id).map(|slab| (id, slab.clone()))).collect()
    }

    /// Every slab the catalog holds. A sealed slab a lazy checkpoint restore imported and nothing has
    /// fetched yet is reported as owned by the importing shard: that is whose slab it is, and the
    /// catalog itself keeps it unowned until the fetch names the owner, so nothing that selects slabs
    /// for reclaim, tally or placement reads this attribution.
    pub fn slab_descriptors(&self) -> Vec<BlockStoreSlabDescriptor> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner
            .slabs
            .values()
            .map(|slab| {
                let mut descriptor: BlockStoreSlabDescriptor = slab.clone();
                if descriptor.owner_shard_id.is_none() && descriptor.state == BlockStoreSlabState::Sealed {
                    if let Some(owner) = inner.lazy_import_owners.get(&descriptor.block_slab_id) {
                        descriptor.owner_shard_id = Some(*owner);
                    }
                }
                descriptor
            })
            .collect()
    }

    /// How many sealed slabs this open kept from the manifest WITHOUT re-reading them.
    ///
    /// The skip is the default (`TS_REVERIFY_ALL_SLABS` unset) and it is where a descriptor is
    /// carried across an open untouched -- so it is the route worth guarding, and the one easiest
    /// to guard vacuously. Arming it takes THREE opens: the open that inspects a slab stamps
    /// `verified_source_mtime_unix_ms` on its descriptor and only then writes the manifest out,
    /// so the second open is the first that can read a stamped descriptor back and the third is
    /// the first where the stamp is already on disk when a test edits the manifest around it.
    /// A guard that asserts a property of the skip route without first asserting this count is
    /// non-zero is asserting it of a route that never ran.
    pub fn slabs_skipped_reinspection_on_open(&self) -> usize {
        self.inner
            .lock()
            .expect("block store lock poisoned")
            .slabs_skipped_reinspection_on_open
    }

    /// Bytes and reads THIS store's open took off its own disk: the slab manifest, plus every
    /// slab the inspection did not skip.
    ///
    /// THIS IS THE ROW THAT READ ZERO. `BlockStoreStats::bytes_read` counts records handed back
    /// through the four read entry points, and an open hands back no record -- so a cold open of
    /// a populated store moved no counter in this engine at all, and a restore harness sampling
    /// the store either side of its load saw `bytes_read: 0` and could not tell that from a store
    /// that had read nothing. Measured at 50 and 200 slabs, the open read 152,760 and 611,360
    /// bytes while the store reported zero.
    ///
    /// Per store, and taken from the tallies the open itself used, so a suite opening stores in
    /// parallel does not read one store's open as another's -- which the process-wide
    /// [`block_store_file_read_counts`] cannot avoid.
    ///
    /// [`block_store_file_read_counts`]: crate::block_store::block_store_file_read_counts
    pub fn open_file_read_counts(&self) -> (u64, u64) {
        let inner = self.inner.lock().expect("block store lock poisoned");
        (inner.open_file_bytes_read, inner.open_file_reads)
    }

    /// MANIFEST-CONFORMANCE FOLD: project the in-memory slab catalog into the DURABLE `SlabCatalogEntry`
    /// subset kept in the index-log slab catalog. Only the durable fields ride in
    /// the fold; the slab descriptor's diagnostic fields (readable_prefix / corruption / errors)
    /// are deliberately dropped -- they are recomputed on load by scanning the slab, exactly as
    /// this design does not persist them. `slab_version` stamps every entry so a folded anchor
    /// carries a monotonically-versioned snapshot.
    pub fn slab_catalog(&self, slab_version: u64) -> Vec<crate::index_log::SlabCatalogEntry> {
        self.inner
            .lock()
            .expect("block store lock poisoned")
            .slabs
            .values()
            .map(|slab| crate::index_log::SlabCatalogEntry { owner_shard_id: slab.owner_shard_id,
                block_slab_id: slab.block_slab_id,
                state: slab_state_to_catalog_state(slab.state),
                physical_bytes: slab.physical_bytes,
                logical_bytes: slab.logical_bytes,
                created_unix_ms: slab.created_unix_ms,
                updated_unix_ms: slab.updated_unix_ms,
                first_block_id: slab.first_block_id,
                last_block_id: slab.last_block_id,
                version: slab_version,
            })
            .collect()
    }

    /// What shard `shard_id`'s index-log meta lists: the slabs it owns and the slabs no shard
    /// owns, never another shard's. Every entry is stamped with `slab_version`.
    pub fn shard_meta_slab_catalog(
        &self,
        shard_id: u64,
        slab_version: u64,
    ) -> Vec<crate::index_log::SlabCatalogEntry> {
        let mut entries: Vec<_> = self
            .catalog()
            .slabs
            .values()
            .filter(|slab| slab.owner_shard_id.is_none() || slab.owner_shard_id == Some(shard_id))
            .map(|slab| owned_slab_entry(&slab))
            .collect();
        for entry in &mut entries {
            entry.version = slab_version;
        }
        entries
    }

    /// The slabs one shard owns, as the durable entries its index-log meta records.
    pub(super) fn shard_slab_catalog(&self, shard_id: u64) -> Vec<crate::index_log::SlabCatalogEntry> {
        let inner = self.catalog();
        // The owner index copies only this shard's IDs and releases its lock before
        // any descriptor guard is acquired. The catalog guard keeps membership fixed.
        inner.slabs.owned_slab_ids(shard_id)
            .into_iter()
            .map(|id| {
                let slab = inner.slabs.get(&id).expect("indexed owned slab exists");
                assert_eq!(slab.owner_shard_id, Some(shard_id), "indexed slab changed owner");
                owned_slab_entry(&slab)
            })
            .collect()
    }

    /// Records, for every shard whose owned slabs differ from what was last recorded for it, the
    /// shard's slab list as `snapshot` holds it. A shard whose last slab is gone records an empty
    /// list. Called with the publisher lock held and no block store lock.
    pub(super) fn record_changed_shards(
        &self,
        publisher: &mut catalog_publication::ManifestPublisher,
        snapshot: &std::collections::BTreeMap<u64, BlockStoreSlabDescriptor>,
    ) -> Result<(), BlockStoreError> {
        if !self.slab_meta_sink.is_set() {
            return Ok(());
        }
        let mut owned: std::collections::BTreeMap<u64, Vec<crate::index_log::SlabCatalogEntry>> =
            std::collections::BTreeMap::new();
        for slab in snapshot.values() {
            if let Some(shard) = slab.owner_shard_id {
                owned.entry(shard).or_default().push(owned_slab_entry(slab));
            }
        }
        for shard in publisher.recorded_shards() {
            owned.entry(shard).or_default();
        }
        for (shard, slabs) in owned {
            if publisher.snapshot_catalog_is_deferred(shard)
                || publisher.recorded_for(shard) == Some(&slabs)
            {
                continue;
            }
            self.slab_meta_sink.record(shard, slabs.clone())?;
            publisher.note_recorded(shard, slabs);
        }
        Ok(())
    }

    /// Records each shard's slab list through `recorder` whenever one of its slabs changes. A
    /// second call replaces the first, for every clone of this store.
    pub(crate) fn set_slab_meta_sink(
        &self,
        recorder: impl Fn(u64, Vec<crate::index_log::SlabCatalogEntry>) -> Result<(), String>
            + Send + Sync + 'static,
    ) {
        *self.slab_meta_sink.0.write().expect("slab meta sink poisoned") = Some(Arc::new(recorder));
    }

    /// Defer only the target's Index catalog, not the physical manifest or any peer.
    /// The caller holds the target's lifecycle reservation through image installation.
    pub(crate) fn defer_snapshot_slab_catalog(&self, shard_id: u64) {
        self.manifest_publisher.lock().expect("slab manifest publisher poisoned")
            .defer_snapshot_catalog(shard_id);
    }

    /// Called after the image is durable. A failed write keeps the target deferred;
    /// another shard publishing its catalog cannot certify this one.
    pub(crate) fn publish_snapshot_slab_catalog(&self, shard_id: u64) -> Result<(), BlockStoreError> {
        let mut publisher = self.manifest_publisher.lock().expect("slab manifest publisher poisoned");
        assert!(publisher.snapshot_catalog_is_deferred(shard_id));
        let slabs = self.shard_slab_catalog(shard_id);
        if self.slab_meta_sink.is_set() && (!slabs.is_empty() || publisher.recorded_for(shard_id).is_some()) {
            self.slab_meta_sink.record(shard_id, slabs.clone())?;
            publisher.note_recorded(shard_id, slabs);
        }
        publisher.finish_snapshot_catalog(shard_id);
        Ok(())
    }

    pub(super) fn record_shard_slabs(&self, shard_id: u64) -> Result<(), BlockStoreError> {
        // Serialized with the publication records, so a record taken from an older snapshot
        // never lands after this one.
        let owner = self.manifest_publisher.clone();
        let mut publisher = owner.lock().expect("slab manifest publisher poisoned");
        if publisher.snapshot_catalog_is_deferred(shard_id) {
            return Ok(());
        }
        let slabs = self.shard_slab_catalog(shard_id);
        self.slab_meta_sink.record(shard_id, slabs.clone())?;
        if self.slab_meta_sink.is_set() {
            publisher.note_recorded(shard_id, slabs);
        }
        Ok(())
    }

    /// MANIFEST-CONFORMANCE FOLD recovery: seed the slab catalog from a folded `SlabCatalogEntry` snapshot
    /// recovered from the index-log MetaItem. Applied on load AFTER the block store has already
    /// reconciled from durable blocks (reconcile stays authoritative for on-disk physical bytes
    /// and diagnostics), so this only RESTORES the catalog fields a pure disk scan cannot infer:
    /// the exact lifecycle state, the creation/update timestamps, the logical byte count, and the
    /// first/last block-id range. It never deletes a slab reconcile found on disk and never
    /// downgrades physical bytes below what the slab actually holds -- so it cannot lose durable
    /// state; it is a metadata refinement layered on the lossless disk-derived catalog. Persists
    /// the merged manifest once. Returns whether anything changed.
    pub fn install_slab_catalog(
        &self,
        catalog: &[crate::index_log::SlabCatalogEntry],
    ) -> Result<bool, BlockStoreError> {
        self.install_catalog_rows(catalog)
    }

    /// A shard's load adopts the slabs its meta lists. A row the meta names as this shard's
    /// takes the shard as its owner; a row the meta names as another shard's is skipped. A slab
    /// already owned by a different shard is refused before anything changes.
    ///
    /// The store's open builds no row for a shard's slabs and resumes no shard's writer, so the
    /// shard's first adoption in this store's lifetime also brings them in: a slab reserved for
    /// the shard that the meta does not list is adopted from its file when the file's header names
    /// the shard, and refuses the load before anything changes when it names another; the writer
    /// slab and the active slabs are read and verified, and the writer resumes at its cursor. A
    /// later adoption of the same shard only refines its rows.
    pub fn adopt_shard_slabs(
        &self,
        shard_id: u64,
        catalog: &[crate::index_log::SlabCatalogEntry],
    ) -> Result<bool, BlockStoreError> {
        self.adopt_shard_slabs_with_index_cuts(shard_id, catalog, &BTreeMap::new())
    }

    pub(crate) fn supports_index_bound_dumps(&self) -> bool {
        self.read_view.slab_log.is_none() && !crate::served_storage::is_served(&self.read_view.root)
    }

    pub(crate) fn adopt_shard_slabs_with_index_cuts(
        &self,
        shard_id: u64,
        catalog: &[crate::index_log::SlabCatalogEntry],
        index_durable_offsets: &BTreeMap<u64, u64>,
    ) -> Result<bool, BlockStoreError> {
        let rows = catalog
            .iter()
            .filter(|entry| entry.owner_shard_id.is_none() || entry.owner_shard_id == Some(shard_id))
            .cloned()
            .collect::<Vec<_>>();
        if self.owned_directory.has_adopted(shard_id) {
            return self.install_catalog_rows(&rows);
        }
        let (reserved, unlisted) = self.check_shard_reservations(shard_id, &rows)?;
        // A bound reserved slab the meta does not list (or lists as purged) is recorded by its
        // file alone: it enters as an active row owned by the shard, and the recovery below reads
        // the file for its sizes and seals it unless the cursor names it.
        let mut rows = rows;
        rows.retain(|row| !unlisted.contains(&row.block_slab_id));
        rows.extend(unlisted.iter().map(|&block_slab_id| crate::index_log::SlabCatalogEntry {
            block_slab_id,
            state: crate::index_log::SlabCatalogState::Active,
            physical_bytes: 0,
            logical_bytes: 0,
            created_unix_ms: None,
            updated_unix_ms: None,
            first_block_id: None,
            last_block_id: None,
            version: 0,
            owner_shard_id: Some(shard_id),
        }));
        // The shard's rows this adoption adds. A refused adoption takes them out again, so a
        // shard that did not load leaves no row the collector could act on.
        let inner = self.catalog();
        let added = rows
            .iter()
            .filter(|entry| entry.owner_shard_id == Some(shard_id))
            .map(|entry| entry.block_slab_id)
            .filter(|id| !inner.slabs.contains_key(id))
            .collect::<BTreeSet<_>>();
        drop(inner);
        let adopted = self.install_catalog_rows(&rows).and_then(|installed| {
            self.recover_shard_writer(shard_id, &reserved, index_durable_offsets).map(|recovered| installed || recovered)
        });
        if adopted.is_err() {
            self.withdraw_adopted_rows(shard_id, &added);
        }
        adopted
    }

    fn install_catalog_rows(
        &self,
        catalog: &[crate::index_log::SlabCatalogEntry],
    ) -> Result<bool, BlockStoreError> {
        let mut retired = Vec::new();
        let ids = catalog.iter().map(|entry| entry.block_slab_id).collect::<BTreeSet<_>>();
        let mut tickets = ids.into_iter().map(|id| self.slab_operation(id)).collect::<Result<Vec<_>, _>>()?;
        self.recover_namespace(&tickets)?;
        let mut inner = self.catalog();
        for entry in catalog {
            let (Some(named), Some(slab)) = (entry.owner_shard_id, inner.slabs.get(&entry.block_slab_id)) else {
                continue;
            };
            if let Some(held) = slab.owner_shard_id.filter(|held| *held != named) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("slab {} is owned by shard {held}, its meta names shard {named}", entry.block_slab_id),
                )
                .into());
            }
        }
        let mut changed = false;
        for entry in catalog {
            let state = catalog_state_to_slab_state(entry.state);
            let active = inner.protects_writer_slab(entry.block_slab_id);
            if inner.slabs.contains_key(&entry.block_slab_id) {
                    let mut slab = inner.slabs.get_mut(&entry.block_slab_id).expect("folded record");
                    let before = slab.clone();
                    // Never override the live ACTIVE slab's disk-derived state (it holds the open
                    // write frontier); for every other slab adopt the folded lifecycle state.
                    if !active {
                        slab.state = state;
                    }
                    slab.created_unix_ms = slab.created_unix_ms.or(entry.created_unix_ms);
                    if slab.updated_unix_ms.is_none() {
                        slab.updated_unix_ms = entry.updated_unix_ms;
                    }
                    if slab.logical_bytes == 0 {
                        slab.logical_bytes = entry.logical_bytes;
                    }
                    slab.first_block_id = slab.first_block_id.or(entry.first_block_id);
                    slab.last_block_id = slab.last_block_id.or(entry.last_block_id);
                    slab.owner_shard_id = slab.owner_shard_id.or(entry.owner_shard_id);
                    changed |= *slab != before;
            } else {
                    // A slab the disk scan did not surface (e.g. a purged/reclaimed slab with no
                    // live file): install it from the fold so accounting/GC see the full history.
                    inner.slabs.insert(
                        entry.block_slab_id,
                        BlockStoreSlabDescriptor {
                            stored_slab_id: entry.block_slab_id,
                            block_slab_id: entry.block_slab_id,
                            owner_shard_id: entry.owner_shard_id,
                            state,
                            physical_bytes: entry.physical_bytes,
                            logical_bytes: entry.logical_bytes,
                            created_unix_ms: entry.created_unix_ms,
                            updated_unix_ms: entry.updated_unix_ms,
                            first_block_id: entry.first_block_id,
                            last_block_id: entry.last_block_id,
                            readable_prefix_physical_bytes: entry.physical_bytes,
                            verified_source_mtime_unix_ms: None,
                            has_corruption: false,
                            first_error_offset: None,
                            first_error: None,
                        }, &mut retired,
                    );
                    changed = true;
            }
        }
        let namespace = inner.namespace.clone();
        for entry in catalog {
            let id = entry.block_slab_id;
            let active = inner.protects_writer_slab(id);
            let mut row = inner.slabs.get_mut(&id).expect("folded descriptor");
            changed |= namespace.apply_lifecycle_row(id, &mut row);
            if !namespace.current.contains_key(&id) && !active {
                changed |= row.state != BlockStoreSlabState::Purged;
                row.state = BlockStoreSlabState::Purged;
            }
        }
        if changed {
            inner.persist_slab_manifest_counted()?;
        }
        drop(inner);
        drop(tickets);
        Ok(changed)
    }

    pub fn slab_summary(&self) -> BlockStoreSlabSummary {
        crate::engine::shard_guard::note_store_read();
        summarize_slabs(
            &self
                .inner
                .lock()
                .expect("block store lock poisoned")
                .slabs,
        )
    }

    pub fn stream_backed_slab_runtime_report(
        &self,
    ) -> Result<StreamBackedSlabRuntimeReport, BlockStoreError> {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner.check_owned_recovery()?;
        if !inner.namespace.pending.is_empty() {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, "slab namespace recovery is pending").into());
        }
        let namespace_epoch = inner.quarantine_epoch;
        let mut slabs = inner.slabs.snapshot();
        let root = inner.root.clone();
        let options = inner.owned_directory.options();
        let mut stats = inner.stats;
        let slab_manifest_reconciled_on_open = inner.slab_manifest_reconciled_on_open;
        drop(inner);

        // This report consumes read counters only, not append accounting totals.
        self.read_view.counters.merge_into(&mut stats);
        let slab_reports = {
            let mut tally = BlockStoreReadTally::start();
            let mut reports = Vec::new();
            for id in self.bound_slab_ids_at(&root)? {
                // This report inspects slab files; slabs kept in durable logs have none to inspect.
                if self.read_view.slab_log.is_some() {
                    break;
                }
                // A slab with no row belongs to a shard that has not adopted it yet.
                if !slabs.contains_key(&id) {
                    continue;
                }
                let _incarnation = self.slab_read_guard(id)?;
                let bytes = LocalSlabBackend::with_owners(&root, &self.read_view.owners)
                    .read_all(id, &mut tally)?
                    .into_bytes_charged_to_the_process_only();
                reports.push(inspect_slab(&bytes, id, owned_writer::has_owned_format(&root, id)?));
            }
            reports
        };
        let stream_slab_count = slab_reports
            .iter()
            .filter(|report| report.block_count > 0 || report.physical_bytes > 0)
            .count() as u64;
        let live_slab_ids = slab_reports
            .iter()
            .map(|report| report.block_slab_id)
            .collect::<BTreeSet<_>>();
        // The legacy writer reserves zero before its first append. A store
        // using only owned writers may never create that empty file.
        if !live_slab_ids.contains(&0)
            && slabs.values().any(|row| row.owner_shard_id.is_some())
            && slabs.get(&0).is_some_and(|row| {
                row.owner_shard_id.is_none() && row.state == BlockStoreSlabState::Active
                    && row.physical_bytes == 0 && row.logical_bytes == 0
                    && row.first_block_id.is_none() && row.last_block_id.is_none()
                    && !row.has_corruption
            })
        {
            slabs.remove(&0);
        }
        let summary = summarize_slabs(&slabs);
        let slab_usage = compute_slab_usage(&slabs);
        let slab_stats_ready = slab_usage.iter().all(|slab| {
            slab.stored_slab_id == slab.block_slab_id
                && slab.block_store_used_bytes
                    == slab
                        .live_block_store_used_bytes
                        .saturating_add(slab.reclaimable_block_store_used_bytes)
                        .saturating_add(slab.purged_block_store_used_bytes)
        });
        let delayed_slab_ids = delayed_destroy_slab_reports_at(&root)?
            .into_iter()
            .map(|report| report.block_slab_id)
            .collect::<BTreeSet<_>>();
        let manifest_missing_stream_slabs = slabs
            .values()
            .filter(|slab| {
                !matches!(slab.state, BlockStoreSlabState::Purged)
                    && !live_slab_ids.contains(&slab.block_slab_id)
                    && !delayed_slab_ids.contains(&slab.block_slab_id)
            })
            .count() as u64;
        let manifest_extra_stream_slabs = live_slab_ids
            .iter()
            .filter(|block_slab_id| !slabs.contains_key(block_slab_id))
            .count() as u64;
        let slab_manifest_disk_consistent =
            manifest_missing_stream_slabs == 0 && manifest_extra_stream_slabs == 0;
        let physical_bytes = slab_reports
            .iter()
            .map(|report| report.physical_bytes)
            .sum::<u64>();
        let logical_bytes = slab_reports
            .iter()
            .map(|report| report.logical_bytes)
            .sum::<u64>();
        let stream_record_count = slab_reports
            .iter()
            .map(|report| report.block_count)
            .sum::<u64>();
        let corrupt_slab_count = slab_reports
            .iter()
            .filter(|report| report.has_corruption)
            .count() as u64;
        let partial_slab_count = slab_reports
            .iter()
            .filter(|report| {
                report.has_corruption
                    && report.readable_prefix_physical_bytes > 0
                    && report.readable_prefix_physical_bytes < report.physical_bytes
            })
            .count() as u64;
        let readable_prefix_physical_bytes = slab_reports
            .iter()
            .map(|report| report.readable_prefix_physical_bytes)
            .sum::<u64>();
        let first_block_id = slab_reports
            .iter()
            .filter_map(|report| report.first_block_id)
            .min();
        let last_block_id = slab_reports
            .iter()
            .filter_map(|report| report.last_block_id)
            .max();
        // Block ids are indexes INSIDE an object now, not a run of numbers handed out across
        // the store, so "first to last covers exactly this many records" is no longer a
        // property the store has: two objects in one slab both start at block 0. What still
        // holds is that a slab holding records reports the range it holds.
        let block_id_continuity_ready = match (first_block_id, last_block_id) {
            (Some(first), Some(last)) => stream_record_count > 0 && last >= first,
            _ => stream_record_count == 0,
        };
        let logical_stream_read_ready = slab_reports.iter().any(|report| report.block_count > 0);
        let append_roll_ready = summary.active_slabs == 1
            && summary
                .sealed_slabs
                .saturating_add(summary.delayed_destroy_slabs)
                .saturating_add(summary.purged_slabs)
                > 0;
        let slab_manifest_ready = self.physical_index.ready()
            && !slabs.is_empty()
            && slabs
                .values()
                .all(|slab| slab.stored_slab_id == slab.block_slab_id);
        let slab_manifest_rebuild_ready = slab_manifest_ready
            && slab_reports.iter().all(|report| {
                slabs
                    .get(&report.block_slab_id)
                    .map(|slab| {
                        slab.first_block_id == report.first_block_id
                            && slab.last_block_id == report.last_block_id
                            && slab.logical_bytes == report.logical_bytes
                            && slab.readable_prefix_physical_bytes
                                == report.readable_prefix_physical_bytes
                            && slab.has_corruption == report.has_corruption
                    })
                    .unwrap_or(false)
            });
        let partial_slab_recovery_ready = corrupt_slab_count == 0
            || slab_reports
                .iter()
                .filter(|report| report.has_corruption)
                .all(|report| {
                    slabs
                        .get(&report.block_slab_id)
                        .map(|slab| {
                            slab.has_corruption
                                && slab.first_error_offset == report.first_error_offset
                                && slab.readable_prefix_physical_bytes
                                    == report.readable_prefix_physical_bytes
                                && slab.first_block_id == report.first_block_id
                                && slab.last_block_id == report.last_block_id
                        })
                        .unwrap_or(false)
                });
        let envelope_checksum_ready = slab_reports
            .iter()
            .filter(|report| report.block_count > 0)
            .all(|report| !report.has_corruption && report.logical_bytes > 0);
        let compression_stream_ready = options.compression_enabled
            && slab_reports
                .iter()
                .any(|report| report.compressed_records > 0);
        let delayed_destroy_ready =
            summary.delayed_destroy_slabs > 0 || summary.purged_slabs > 0;
        let purge_lifecycle_ready = summary.purged_slabs > 0;
        let slab_lifecycle_states = slab_lifecycle_states(&summary);
        let slab_state_transition_count = [
            summary.active_slabs,
            summary.sealed_slabs,
            summary.delayed_destroy_slabs,
            summary.purged_slabs,
        ]
        .into_iter()
        .filter(|count| *count > 0)
        .count() as u64;

        let mut blockers = Vec::new();
        if !logical_stream_read_ready {
            blockers.push("no readable block stream records found".to_string());
        }
        if !append_roll_ready {
            blockers.push(
                "append/roll band lifecycle has not produced active plus sealed bands"
                    .to_string(),
            );
        }
        if !slab_manifest_ready {
            blockers.push("band manifest is missing or inconsistent".to_string());
        }
        if !slab_manifest_rebuild_ready {
            blockers.push("band manifest does not match what the slabs hold".to_string());
        }
        if !slab_manifest_disk_consistent {
            blockers.push(
                "band manifest still diverges from live/delayed-destroy stream files".to_string(),
            );
        }
        if !slab_stats_ready {
            blockers.push("block-store band usage accounting is inconsistent".to_string());
        }
        if !envelope_checksum_ready {
            blockers.push("stream record envelope/checksum inspection is not clean".to_string());
        }
        if corrupt_slab_count > 0 && partial_slab_recovery_ready {
            blockers.push(
                "corrupt stream band detected; readable prefix was preserved in rebuilt manifest"
                    .to_string(),
            );
        }
        if !block_id_continuity_ready {
            blockers.push("stream block ids are not contiguous across bands".to_string());
        }

        {
            let inner = self.inner.lock().expect("block store lock poisoned");
            inner.check_owned_recovery()?;
            if inner.quarantine_epoch != namespace_epoch || !inner.namespace.pending.is_empty() {
                return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, "slab namespace changed while building the runtime report").into());
            }
        }
        let runtime_ready = blockers.is_empty();
        Ok(StreamBackedSlabRuntimeReport {
            runtime_ready,
            slab_lifecycle_states,
            slab_count: slabs.len() as u64,
            active_slabs: summary.active_slabs,
            sealed_slabs: summary.sealed_slabs,
            delayed_destroy_slabs: summary.delayed_destroy_slabs,
            purged_slabs: summary.purged_slabs,
            slab_stats_ready,
            slab_usage,
            stream_slab_count,
            physical_bytes,
            logical_bytes,
            stream_record_count,
            first_block_id,
            last_block_id,
            block_id_continuity_ready,
            logical_stream_bytes_read: stats.logical_bytes_read,
            slab_state_transition_count,
            logical_stream_read_ready,
            append_roll_ready,
            slab_manifest_ready,
            slab_manifest_rebuild_ready,
            slab_manifest_reconciled_on_open,
            slab_manifest_disk_consistent,
            manifest_missing_stream_slabs,
            manifest_extra_stream_slabs,
            corrupt_slab_count,
            partial_slab_count,
            readable_prefix_physical_bytes,
            partial_slab_recovery_ready,
            envelope_checksum_ready,
            compression_stream_ready,
            delayed_destroy_ready,
            purge_lifecycle_ready,
            blockers,
            evidence: vec![
                "block records are appended as self-describing stream envelopes".to_string(),
                "logical stream reads span records while skipping envelopes and decompression"
                    .to_string(),
                "slab roll seals the previous band and opens a new active band".to_string(),
                "band manifest persists active/sealed/delayed-destroy/purged lifecycle state"
                    .to_string(),
                "stream runtime reports page-id continuity and logical read byte evidence"
                    .to_string(),
                "band manifest descriptors are validated against inspected stream boundaries"
                    .to_string(),
                "open-time reconciliation repairs manifest/live stream divergence like band updates"
                    .to_string(),
                "band usage reports map band ids to block-store used bytes like SlabStats"
                    .to_string(),
            ],
        })
    }
}
