// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
#[cfg(target_os = "linux")]
use std::path::Path;

pub(super) const LAZY_SLAB: &str = "confirmed remote-only slab";
const ABSENT_SLAB_FILE: &str = "physical file is absent";

impl BlockStoreError {
    pub(crate) fn is_absent_slab_file(&self, id: u64) -> bool {
        matches!(self, Self::SlabReadUnavailable {
            block_slab_id, reason: ABSENT_SLAB_FILE | LAZY_SLAB,
        } if *block_slab_id == id)
    }
}

/// A single-use capture of an open physical file under its shared namespace guard.
/// It cannot survive replacement or be recreated from a detached numeric ID.
pub(crate) struct SlabReadAuthority {
    slab: u64,
    guard: slab_operations::ReadGuard,
    _file: crate::served_storage::StorageFile,
    scratch: Vec<u8>,
}

/// A namespace generation reserved under the shard owner; it is not yet a physical pin.
pub(crate) struct PendingExportSlabRead {
    slab: u64,
    guard: slab_operations::ReadGuard,
}

impl SlabReadAuthority {
    pub(super) fn is_for_slab(&self, slab: u64) -> bool {
        self.slab == slab
    }

    pub(super) fn open_for_local_read(
        store: &BlockStore,
        slab: u64,
    ) -> Result<Self, BlockStoreError> {
        store.ensure_slab_present(slab)?;
        store.capture_known_slab_read_with_metadata(slab)
            .map(|(authority, _, _)| authority)
    }

    pub(super) fn read_reused_range(
        &mut self,
        store: &BlockStore,
        offset: u64,
        length: u64,
    ) -> Result<&[u8], BlockStoreError> {
        let mut tally = BlockStoreReadTally::start();
        let read = slab_backend::read_open_slab_range_buffered(
            &self._file, offset, length, &mut tally, &mut self.scratch,
        )?;
        self.scratch = read.charge(&store.read_view.counters);
        Ok(&self.scratch)
    }

    pub(super) fn read_durable_range(
        &self,
        store: &BlockStore,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, BlockStoreError> {
        let mut tally = BlockStoreReadTally::start();
        let read = slab_backend::read_open_slab_range(&self._file, offset, length, &mut tally)?;
        Ok(read.charge(&store.read_view.counters))
    }

}

impl BlockStore {
    /// Called while the serving owner still protects the address being captured.
    /// Busy namespace operations fail instead of waiting across an incarnation change.
    pub(crate) fn capture_slab_read(&self, slab: u64) -> Result<SlabReadAuthority, BlockStoreError> {
        let known = {
            let inner = self.inner.lock().expect("block store lock poisoned");
            inner.slabs.contains_key(&slab)
                || inner.block_slab_id == slab
                || inner.slabs.protected(slab)
        };
        // An observer miss must not allocate a permanent namespace owner. A root
        // file outside the catalog remains admissible, but this probe is not a
        // lease: the actual file and generation are checked again under a ticket.
        if !known {
            let metadata = crate::served_storage::metadata(self.slab_file(slab)).map_err(|error| {
                if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory) {
                    BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: ABSENT_SLAB_FILE }
                } else { error.into() }
            })?;
            if !metadata.is_file() {
                return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: "physical file is not regular" });
            }
        }
        self.capture_known_slab_read_with_metadata(slab).map(|(authority, _, _)| authority)
    }

    /// Capture a slab already found in the catalog or probed on disk.
    pub(super) fn capture_known_slab_read_with_metadata(
        &self,
        slab: u64,
    ) -> Result<(SlabReadAuthority, String, crate::served_storage::StorageMetadata), BlockStoreError> {
        let guard = self.slab_read_guard(slab)?;
        self.open_guarded_slab_read(slab, guard)
    }

    /// Reserve the existing published slab generation without opening files under the owner.
    pub(crate) fn reserve_export_slab_read(&self, slab: u64) -> Result<PendingExportSlabRead, BlockStoreError> {
        Ok(PendingExportSlabRead { slab, guard: self.slab_read_guard(slab)? })
    }

    pub(crate) fn certify_export_slab_read(&self, pending: PendingExportSlabRead) -> Result<SlabReadAuthority, BlockStoreError> {
        self.open_guarded_slab_read(pending.slab, pending.guard).map(|(authority, _, _)| authority)
    }

    /// Resolve the durable owner before a loaded shard has rebuilt the routing index.
    #[cfg(target_os = "linux")]
    pub(crate) fn capture_cold_export_slab_read(
        &self, slab: u64,
    ) -> Result<SlabReadAuthority, BlockStoreError> {
        let guard = self.slab_read_guard(slab)?;
        let root = &self.read_view.root;
        let owner = owned_writer::stored_slab_owner(root, slab)?;
        let path = slab_path_of(root, owner, slab);
        self.open_guarded_slab_read_at(slab, guard, &path)
            .map(|(authority, _, _)| authority)
    }

    fn open_guarded_slab_read(
        &self, slab: u64, guard: slab_operations::ReadGuard,
    ) -> Result<(SlabReadAuthority, String, crate::served_storage::StorageMetadata), BlockStoreError> {
        self.open_guarded_slab_read_at(slab, guard, &self.slab_file(slab))
    }

    fn open_guarded_slab_read_at(
        &self, slab: u64, guard: slab_operations::ReadGuard, path: &std::path::Path,
    ) -> Result<(SlabReadAuthority, String, crate::served_storage::StorageMetadata), BlockStoreError> {
        if !guard.read_authorizes(self, slab) {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id: slab, reason: "physical mutation has an uncertain outcome",
            });
        }
        let file = crate::served_storage::open_read(path).map_err(|error| {
            if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory) {
                BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: ABSENT_SLAB_FILE }
            } else { error.into() }
        })?;
        let (token, metadata) = guard.verify_open_root(self, &file)?;
        Ok((SlabReadAuthority { slab, guard, _file: file, scratch: Vec::new() }, token, metadata))
    }
}

/// Retains distinct slabs until their captured addresses have finished loading.
pub(crate) struct BlockStoreReadSnapshot {
    store: BlockStore,
    first: Option<u64>,
    remaining: BTreeSet<u64>,
}

/// Exact managed manifest identity, including the coverage that authorizes retirement.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct StoredExportPinKey {
    pub(crate) shard_id: u64,
    pub(crate) manifest_id: String,
    pub(crate) manifest_checksum: String,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum StoredExportAdmission {
    Standalone,
    AwaitingCensus,
    Ready,
}

impl BlockStoreInner {
    pub(super) fn check_stored_export_reclaim(&self) -> Result<(), BlockStoreError> {
        if self.stored_export_admission == StoredExportAdmission::AwaitingCensus {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "stored export census has not been admitted").into());
        }
        Ok(())
    }
}

impl BlockStoreReadSnapshot {
    pub(crate) fn new(store: &BlockStore) -> Self {
        Self {
            store: store.clone(),
            first: None,
            remaining: BTreeSet::new(),
        }
    }

    /// The caller still holds the index scope protecting this address from retirement.
    pub(crate) fn pin(&mut self, authority: SlabReadAuthority) -> Result<(), BlockStoreError> {
        let result = {
            let store = self.store.clone();
            let mut inner = store.inner.lock().expect("block store lock poisoned");
            self.pin_read_locked(&mut inner, authority.slab, &authority.guard)
        };
        // The file and namespace guard are released only after the catalog guard.
        drop(authority);
        result
    }

    pub(crate) fn belongs_to(&self, store: &BlockStore) -> bool {
        Arc::ptr_eq(&self.store.inner, &store.inner)
    }

    pub(crate) fn covers(&self, slab: u64) -> bool {
        self.first == Some(slab) || self.remaining.contains(&slab)
    }

    /// Relabel a live capture without a gap in the final collector's reference counts.
    /// The caller owns the matching export namespace; this does not write its manifest.
    #[cfg(target_os = "linux")]
    pub(crate) fn transfer_to_stored_export(
        mut self, namespace: &Arc<stored_export_namespace::LocalStoredExportNamespace>, key: StoredExportPinKey,
        range: (u32, u32),
    ) -> bool {
        let mut inner = self.store.inner.lock().expect("block store lock poisoned");
        if inner.stored_export_admission != StoredExportAdmission::Ready
            || !inner.stored_export_namespace.as_ref().is_some_and(|bound| Arc::ptr_eq(bound, namespace))
            || inner.stored_export_pins.contains_key(&key)
            || !export_range_matches(&inner.stored_export_ranges, key.shard_id, range) {
            return false;
        }
        let mut ids = std::mem::take(&mut self.remaining);
        ids.extend(self.first.take());
        inner.stored_export_ranges.insert(key.shard_id, range);
        inner.stored_export_pins.insert(key, ids);
        true
    }

    /// Called under the lock that makes an imported slab visible to collection.
    pub(super) fn pin_locked(&mut self, inner: &mut BlockStoreInner, slab: u64, ticket: &slab_operations::Ticket) -> Result<(), BlockStoreError> {
        if !ticket.read_authorizes(&self.store, slab) {
            return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: "capture belongs to another store or incarnation" });
        }
        self.pin_current_locked(inner, slab)
    }

    fn pin_read_locked(&mut self, inner: &mut BlockStoreInner, slab: u64, guard: &slab_operations::ReadGuard) -> Result<(), BlockStoreError> {
        if !guard.read_authorizes(&self.store, slab) {
            return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: "capture belongs to another store or incarnation" });
        }
        self.pin_current_locked(inner, slab)
    }

    fn pin_current_locked(&mut self, inner: &mut BlockStoreInner, slab: u64) -> Result<(), BlockStoreError> {
        inner.check_owned_recovery()?;
        if inner.slabs.get(&slab).is_some_and(|entry| matches!(entry.state,
            BlockStoreSlabState::DelayedDestroy | BlockStoreSlabState::Purged)) {
            return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: "captured incarnation is retired or its durability is uncertain" });
        }
        if self.first == Some(slab) || self.remaining.contains(&slab) {
            return Ok(());
        }
        Self::insert_pin(inner, &mut self.first, &mut self.remaining, slab)
    }

    fn insert_pin(
        inner: &mut BlockStoreInner,
        first: &mut Option<u64>,
        remaining: &mut BTreeSet<u64>,
        slab: u64,
    ) -> Result<(), BlockStoreError> {
        let readers = inner.read_pins.entry(slab).or_default();
        *readers = readers.checked_add(1).ok_or(BlockStoreError::SlabReadUnavailable {
            block_slab_id: slab, reason: "read lease count exhausted",
        })?;
        if first.is_none() {
            *first = Some(slab);
        } else {
            remaining.insert(slab);
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn export_range_matches(ranges: &BTreeMap<u64, (u32, u32)>, shard: u64, range: (u32, u32)) -> bool {
    range.0 <= range.1 && ranges.get(&shard).is_none_or(|&previous| previous == range)
}

fn unpin_read_slabs(inner: &mut BlockStoreInner, slabs: impl IntoIterator<Item = u64>) {
    for slab in slabs {
        if let Some(readers) = inner.read_pins.get_mut(&slab) {
            *readers -= 1;
            if *readers == 0 {
                inner.read_pins.remove(&slab);
            }
        }
    }
}

impl BlockStore {
    /// Bind the one Index namespace before exposing clones of this physical store.
    #[cfg(target_os = "linux")]
    pub(crate) fn begin_stored_export_census(
        &mut self, index: &Path, issue_local_binding: bool,
    ) -> Result<Arc<stored_export_namespace::LocalStoredExportNamespace>, std::io::Error> {
        use stored_export_namespace::LocalStoredExportNamespace;
        let catalog = Arc::get_mut(&mut self.inner).ok_or_else(|| std::io::Error::new(
            std::io::ErrorKind::WouldBlock, "stored export census requires an exclusive store"))?;
        {
            let mut inner = catalog.lock().expect("block store lock poisoned");
            if inner.stored_export_namespace.is_some() || inner.stored_export_admission == StoredExportAdmission::Ready {
                return Err(std::io::Error::new(std::io::ErrorKind::AlreadyExists,
                    "stored export census is already bound"));
            }
            inner.stored_export_admission = StoredExportAdmission::AwaitingCensus;
            inner.check_owned_recovery().map_err(|error| std::io::Error::other(error.to_string()))?;
        }
        if self.read_view.slab_log.is_some() {
            return Err(std::io::Error::new(std::io::ErrorKind::Unsupported,
                "managed relocation exports require local slab files"));
        }
        let blocks = &self.read_view.root;
        let namespace = if issue_local_binding && !stored_export_namespace::needs_census(blocks) {
            // A managed reopen requires a catalog. Commit it before the binding.
            if !self.physical_index.ready() {
                let mut inner = catalog.lock().expect("block store lock poisoned");
                let BlockStoreInner { slabs, namespace, stats, .. } = &mut *inner;
                self.physical_index.publish(
                    &slabs.snapshot(), namespace, stats,
                ).map_err(|error| std::io::Error::other(error.to_string()))?;
            }
            LocalStoredExportNamespace::issue(blocks, index)?
        } else {
            LocalStoredExportNamespace::reopen(blocks, index)?
        };
        let namespace = Arc::new(namespace);
        catalog.lock().expect("block store lock poisoned").stored_export_namespace = Some(Arc::clone(&namespace));
        Ok(namespace)
    }

    /// Commit a qualified cold census as one catalog update. The caller must still hold
    /// exclusive startup admission and the Index namespace used for discovery.
    #[cfg(target_os = "linux")]
    pub(crate) fn install_cold_export_pin_set(
        &self,
        namespace: &Arc<stored_export_namespace::LocalStoredExportNamespace>,
        index: &Path,
        captured: Vec<(StoredExportPinKey, (u32, u32), BlockStoreReadSnapshot)>,
    ) -> Result<(), std::io::Error> {
        let mut distinct = BTreeSet::new();
        let mut ranges = BTreeMap::new();
        for (key, range, snapshot) in &captured {
            if !snapshot.belongs_to(self) || !distinct.insert(key)
                || !export_range_matches(&ranges, key.shard_id, *range) {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData,
                    "cold export census has a foreign store, repeated root, or mixed source ranges"));
            }
            ranges.insert(key.shard_id, *range);
        }
        drop(distinct);
        namespace.require_current(&self.read_view.root, index)?;
        let mut inner = self.inner.lock().expect("block store lock poisoned");
        if inner.stored_export_admission != StoredExportAdmission::AwaitingCensus
            || !inner.stored_export_namespace.as_ref().is_some_and(|bound| Arc::ptr_eq(bound, namespace))
            || !inner.stored_export_pins.is_empty() || !inner.stored_export_ranges.is_empty() {
            return Err(std::io::Error::new(std::io::ErrorKind::AlreadyExists,
                "cold export census cannot replace existing roots"));
        }
        for (key, _, mut snapshot) in captured {
            let mut ids = std::mem::take(&mut snapshot.remaining);
            ids.extend(snapshot.first.take());
            inner.stored_export_pins.insert(key, ids);
        }
        inner.stored_export_ranges = ranges;
        inner.stored_export_admission = StoredExportAdmission::Ready;
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn ready_local_stored_export_namespace(
        &self, index: &Path,
    ) -> Result<Option<Arc<stored_export_namespace::LocalStoredExportNamespace>>, std::io::Error> {
        let namespace = {
            let inner = self.inner.lock().expect("block store lock poisoned");
            match inner.stored_export_admission {
                StoredExportAdmission::Standalone => return Ok(None),
                StoredExportAdmission::AwaitingCensus => return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock, "stored export census has not been admitted")),
                StoredExportAdmission::Ready => {},
            }
            inner.stored_export_namespace.clone().expect("ready census owns a namespace")
        };
        namespace.require_current(&self.read_view.root, index)?;
        Ok(Some(namespace))
    }

    pub(crate) fn check_standalone_export_mutation(&self) -> Result<(), std::io::Error> {
        if self.has_managed_stored_exports() {
            return Err(std::io::Error::new(std::io::ErrorKind::WouldBlock,
                "a managed export namespace requires a bound writer"));
        }
        Ok(())
    }

    /// Pending cold admission is managed too: legacy mutation must not resume on refusal.
    pub(crate) fn has_managed_stored_exports(&self) -> bool {
        self.inner.lock().expect("block store lock poisoned").stored_export_admission
            != StoredExportAdmission::Standalone
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn holds_stored_export(
        &self, namespace: &Arc<stored_export_namespace::LocalStoredExportNamespace>, key: &StoredExportPinKey,
    ) -> bool {
        self.holds_all_stored_exports(namespace, std::iter::once(key))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn holds_all_stored_exports<'a>(
        &self, namespace: &Arc<stored_export_namespace::LocalStoredExportNamespace>,
        keys: impl IntoIterator<Item = &'a StoredExportPinKey>,
    ) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner.stored_export_namespace.as_ref().is_some_and(|bound| Arc::ptr_eq(bound, namespace))
            && keys.into_iter().all(|key| inner.stored_export_pins.contains_key(key))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn stored_export_range_matches(&self, shard: u64, range: (u32, u32)) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        export_range_matches(&inner.stored_export_ranges, shard, range)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn has_stored_export_range(&self, shard: u64) -> bool {
        let inner = self.inner.lock().expect("block store lock poisoned");
        inner.stored_export_ranges.contains_key(&shard)
    }

    /// Only after namespace-qualified unlink and its successful durability boundary.
    #[cfg(target_os = "linux")]
    pub(crate) fn release_removed_stored_export(
        &self, namespace: &Arc<stored_export_namespace::LocalStoredExportNamespace>, key: &StoredExportPinKey,
    ) -> bool {
        let mut inner = self.inner.lock().expect("block store lock poisoned");
        if !inner.stored_export_namespace.as_ref().is_some_and(|bound| Arc::ptr_eq(bound, namespace)) {
            return false;
        }
        let Some(slabs) = inner.stored_export_pins.remove(key) else {
            return false;
        };
        unpin_read_slabs(&mut inner, slabs);
        true
    }
}

impl Drop for BlockStoreReadSnapshot {
    fn drop(&mut self) {
        let Some(first) = self.first else {
            return;
        };
        if let Ok(mut inner) = self.store.inner.lock() {
            unpin_read_slabs(&mut inner, std::iter::once(first).chain(self.remaining.iter().copied()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct RawSlabSource {
        id: u64,
        contents: &'static [u8],
    }

    impl SharedSlabSource for RawSlabSource {
        fn fetch_slab(&self, id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
            Ok((id == self.id).then(|| self.contents.to_vec()))
        }
    }

    #[test]
    fn a_read_capture_shares_the_incarnation_with_an_active_reader() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(9, b"original").unwrap();
        let reader = store.slab_read_guard(9).unwrap();
        let authority = store.capture_slab_read(9).expect("another reader does not mutate the namespace");
        assert!(store.try_slab_operation(9).is_none());
        let mut snapshot = BlockStoreReadSnapshot::new(&store);
        snapshot.pin(authority).unwrap();
        drop(reader);
        assert!(store.install_slab(9, b"replacement").is_err());
        assert_eq!(store.read_slab(9).unwrap(), b"original");
        drop(snapshot);
        store.install_slab(9, b"replacement").unwrap();
        assert_eq!(store.read_slab(9).unwrap(), b"replacement");
    }

    #[test]
    fn two_read_captures_pin_the_same_incarnation_independently() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        store.install_slab(9, b"original").unwrap();
        let first = store.capture_slab_read(9).unwrap();
        let second = store.capture_slab_read(9).expect("read captures share a physical incarnation");
        assert!(store.try_slab_operation(9).is_none());
        let mut first_pin = BlockStoreReadSnapshot::new(&store);
        let mut second_pin = BlockStoreReadSnapshot::new(&store);
        first_pin.pin(first).unwrap();
        second_pin.pin(second).unwrap();
        drop(first_pin);
        assert!(store.install_slab(9, b"replacement").is_err());
        drop(second_pin);
        store.install_slab(9, b"replacement").unwrap();
        assert_eq!(store.read_slab(9).unwrap(), b"replacement");
    }

    #[test]
    fn dropping_an_empty_read_snapshot_does_not_wait_for_the_catalog() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let snapshot = BlockStoreReadSnapshot::new(&store);
        let held = store.inner.lock().unwrap();
        let (done, completed) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            drop(snapshot);
            done.send(()).unwrap();
        });
        let observed = completed.recv_timeout(std::time::Duration::from_secs(5));
        drop(held);
        reader.join().unwrap();
        observed.expect("empty snapshot teardown waited for the catalog");
    }

    #[test]
    fn replacing_the_default_source_releases_the_registry_before_dropping_it() {
        #[derive(Debug)]
        struct PausedSource {
            entered: std::sync::mpsc::Sender<()>,
            resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        }

        impl SharedSlabSource for PausedSource {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
                Ok(None)
            }
        }

        impl Drop for PausedSource {
            fn drop(&mut self) {
                let _ = self.entered.send(());
                let _ = self.resume.get_mut().unwrap().recv();
            }
        }

        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (entered, paused) = std::sync::mpsc::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let id = store.current_block_slab_id() + 8;
        store.attach_shared_slab_source(Arc::new(PausedSource {
            entered, resume: std::sync::Mutex::new(resume),
        }));
        let writer = store.clone();
        let attach = std::thread::spawn(move || {
            writer.attach_shared_slab_source(Arc::new(RawSlabSource { id, contents: b"new source" }));
        });

        let timeout = std::time::Duration::from_secs(5);
        if let Err(error) = paused.recv_timeout(timeout) {
            let _ = release.send(());
            let _ = attach.join();
            panic!("previous source did not reach teardown: {error}");
        }
        let reader = store.clone();
        let (done, complete) = std::sync::mpsc::channel();
        let fetching = std::thread::spawn(move || done.send(reader.read_slab(id)).unwrap());
        let observed = complete.recv_timeout(timeout);
        release.send(()).unwrap();
        attach.join().unwrap();
        fetching.join().unwrap();
        assert_eq!(observed.unwrap().unwrap(), b"new source");
    }

    #[test]
    fn lazy_source_batch_rejects_late_overlap_without_exposing_the_prefix() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let ids = store.reserve_checkpoint_slab_ids(3).unwrap();
        let (a, b, c) = (*ids.start(), *ids.start() + 1, *ids.end());
        let range = |id, name: &str, contents: &'static [u8]| CheckpointSourceRange {
            first: id, last: id, generation: name.to_owned(),
            source: Arc::new(RawSlabSource { id, contents }),
        };
        let slabs = [a, b].map(|id| LazyCheckpointSlab {
            block_slab_id: id, physical_bytes: 1, logical_bytes: 1,
            owner_shard_id: Some(1), ..Default::default()
        });
        let live = || store.read_view.sources.read().unwrap().ranges.keys().copied().collect::<Vec<_>>();
        store.install_checkpoint_sources(&[], vec![range(c, "prior", b"c")]).unwrap();
        for last in [range(c, "other", b"x"), range(b, "duplicate", b"x")] {
            let error = store.install_checkpoint_sources(&slabs, vec![
                range(a, "first", b"a"), range(b, "second", b"b"), last,
            ]).unwrap_err();
            assert!(error.to_string().contains("allocations overlap"));
            assert_eq!(live(), [c]);
            assert!(!store.catalog().lazy_import_owners.contains_key(&a));
            assert!(!store.catalog().lazy_import_owners.contains_key(&b));
        }
        store.install_checkpoint_sources(&slabs, vec![
            range(b, "second", b"b"), range(a, "first", b"a"),
        ]).unwrap();
        assert_eq!(live(), [a, b, c]);
        store.install_checkpoint_sources(&[], vec![range(a, "first", b"x")]).unwrap();
        assert_eq!(store.read_slab(a).unwrap(), b"a");
        assert_eq!(store.read_slab(b).unwrap(), b"b");
        assert_eq!(store.read_slab(c).unwrap(), b"c");
    }

    #[test]
    fn attaching_a_second_checkpoint_source_preserves_the_first() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let cursor = store.current_block_slab_id();
        let ids = store.reserve_checkpoint_slab_ids(2).unwrap();
        let first = *ids.start();
        let second = *ids.end();
        let source = |id, contents| Arc::new(RawSlabSource { id, contents });
        store
            .attach_checkpoint_slab_source(first, first, "first", source(first, b"first"))
            .unwrap();
        store
            .attach_checkpoint_slab_source(second, second, "second", source(second, b"second"))
            .unwrap();
        assert!(store
            .attach_checkpoint_slab_source(first, second, "overlap", source(first, b"wrong"))
            .is_err());
        assert!(store.slab_ids().unwrap().is_empty());
        assert_eq!(store.read_slab(first).unwrap(), b"first");
        assert_eq!(store.read_slab(second).unwrap(), b"second");
        assert_eq!(store.current_block_slab_id(), cursor);
    }

    #[test]
    fn a_remapped_raw_slab_does_not_become_the_legacy_writer_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let legacy = store.append(b"local").unwrap();
        let incoming = record::encode_slab_owner(19, 42);
        let imported = *store.reserve_checkpoint_slab_ids(1).unwrap().start();
        let mut staging = BlockStoreReadSnapshot::new(&store);
        store
            .stage_transferred_slab(imported, &incoming, None, &mut staging, true)
            .unwrap();
        assert_eq!(store.current_block_slab_id(), legacy.block_slab_id());
        store.sync_durable().unwrap();
        drop(staging);
        drop(store);
        // Reopen with the physical-identity authority intact. Descriptor-only
        // loss recovery is exercised separately on genuine legacy fixtures.

        let reopened = BlockStore::new(root.path());
        assert_eq!(reopened.current_block_slab_id(), legacy.block_slab_id());
        assert_eq!(reopened.read_slab(imported).unwrap(), incoming);
        assert_eq!(reopened.exported_slab_owner(imported).unwrap(), None);
        let next = reopened.append(b"next").unwrap();
        assert_eq!(next.block_slab_id(), legacy.block_slab_id());
        assert_eq!(reopened.read_slab(imported).unwrap(), incoming);
    }

    #[test]
    fn staged_checkpoint_slab_is_retained_and_conflicts_leave_its_bytes_intact() {
        let source = tempfile::tempdir().unwrap();
        let destination = tempfile::tempdir().unwrap();
        let source = BlockStore::new(source.path());
        let destination = BlockStore::new(destination.path());
        let first = source
            .append_block_of_object_for_shard(42, b"first", None, None, 0)
            .unwrap();
        source.sync_durable().unwrap();
        let id = first.block_slab_id();
        let (bytes, owner) = source.read_slab_for_transfer(id).unwrap();
        let mut staging = BlockStoreReadSnapshot::new(&destination);
        destination
            .stage_transferred_slab(id, &bytes, owner, &mut staging, false)
            .unwrap();
        assert!(destination
            .gc_slabs_before(u64::MAX)
            .unwrap()
            .removed_block_slab_ids
            .is_empty());
        destination
            .stage_transferred_slab(id, &bytes, owner, &mut staging, false)
            .unwrap();
        let mut changed = bytes.clone();
        *changed.last_mut().unwrap() ^= 1;
        assert!(destination
            .stage_transferred_slab(id, &changed, owner, &mut staging, false)
            .is_err());
        assert_eq!(destination.read(&first).unwrap(), b"first");
        drop(staging);
        assert_eq!(
            destination
                .gc_slabs_before(u64::MAX)
                .unwrap()
                .removed_block_slab_ids,
            [id]
        );
    }

    #[test]
    fn nested_readers_protect_only_named_slabs_until_last_release() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"first").unwrap();
        store.roll_slab().unwrap();
        let second = store.append(b"second").unwrap();
        store.roll_slab().unwrap();
        let mut outer = BlockStoreReadSnapshot::new(&store);
        outer.pin(store.capture_slab_read(first.block_slab_id()).unwrap()).unwrap();
        outer.pin(store.capture_slab_read(first.block_slab_id()).unwrap()).unwrap();
        let mut nested = BlockStoreReadSnapshot::new(&store);
        nested.pin(store.capture_slab_read(first.block_slab_id()).unwrap()).unwrap();
        assert_eq!(
            store.inner.lock().unwrap().read_pins[&first.block_slab_id()],
            2
        );
        assert!(store
            .gc_utility_candidates(u64::MAX, [])
            .unwrap()
            .iter()
            .all(|candidate| candidate.block_slab_id != first.block_slab_id()));
        let collected = store.gc_slabs_before(u64::MAX).unwrap();
        assert_eq!(collected.removed_block_slab_ids, [second.block_slab_id()]);
        assert_eq!(store.read(&first).unwrap(), b"first");
        drop(outer);
        assert!(store
            .gc_slabs_before(u64::MAX)
            .unwrap()
            .removed_block_slab_ids
            .is_empty());
        drop(nested);
        assert!(store.inner.lock().unwrap().read_pins.is_empty());
        assert_eq!(
            store
                .gc_slabs_before(u64::MAX)
                .unwrap()
                .removed_block_slab_ids,
            [first.block_slab_id()]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cold_census_wait_blocks_collection_until_the_complete_set_is_admitted() {
        let root = tempfile::tempdir().unwrap();
        let mut store = BlockStore::new(root.path());
        let held = store.append(b"cold export data").unwrap();
        store.roll_slab().unwrap();
        let index = root.path().join("index");
        std::fs::create_dir(&index).unwrap();
        let alias = store.clone();
        assert!(matches!(store.begin_stored_export_census(&index, true),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock));
        drop(alias);
        let namespace = store.begin_stored_export_census(&index, true).unwrap();
        let error = store.gc_slabs_before(u64::MAX).unwrap_err();
        assert!(error.to_string().contains("stored export census has not been admitted"));
        assert_eq!(store.read(&held).unwrap(), b"cold export data");
        let key = StoredExportPinKey {
            shard_id: 1, manifest_id: "reopened-export".into(), manifest_checksum: "reopened-manifest".into(),
        };
        let mut capture = BlockStoreReadSnapshot::new(&store);
        capture.pin(store.capture_slab_read(held.block_slab_id()).unwrap()).unwrap();
        store.install_cold_export_pin_set(&namespace, &index, vec![(key, (0, 63), capture)]).unwrap();
        assert!(store.gc_slabs_before(u64::MAX).unwrap().removed_block_slab_ids.is_empty());
        assert_eq!(store.read(&held).unwrap(), b"cold export data");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_foreign_cold_export_pin_cannot_install_a_partial_census() {
        let root = tempfile::tempdir().unwrap();
        let other_root = tempfile::tempdir().unwrap();
        let mut store = BlockStore::new(root.path());
        let other = BlockStore::new(other_root.path());
        let first = store.append(b"local placement").unwrap();
        let foreign = other.append(b"foreign placement").unwrap();
        let index = root.path().join("index");
        std::fs::create_dir(&index).unwrap();
        let namespace = store.begin_stored_export_census(&index, true).unwrap();
        let mut local = BlockStoreReadSnapshot::new(&store);
        local.pin(store.capture_slab_read(first.block_slab_id()).unwrap()).unwrap();
        let mut misplaced = BlockStoreReadSnapshot::new(&other);
        misplaced.pin(other.capture_slab_read(foreign.block_slab_id()).unwrap()).unwrap();
        let key = StoredExportPinKey {
            shard_id: 1, manifest_id: "local".into(), manifest_checksum: "local-manifest".into(),
        };
        let bad = StoredExportPinKey { manifest_id: "foreign".into(), ..key.clone() };
        let error = store.install_cold_export_pin_set(&namespace, &index, vec![
            (key, (0, 63), local), (bad, (0, 63), misplaced),
        ]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(store.inner.lock().unwrap().stored_export_pins.is_empty());
        assert!(store.inner.lock().unwrap().read_pins.is_empty());
        assert!(other.inner.lock().unwrap().read_pins.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stored_export_pin_transfer_protects_a_slab_from_an_older_empty_gc_set() {
        let root = tempfile::tempdir().unwrap();
        let mut store = BlockStore::new(root.path());
        let held = store.append(b"held by exported image").unwrap();
        store.roll_slab().unwrap();
        let orphan = store.append(b"no owner").unwrap();
        store.roll_slab().unwrap();
        let key = StoredExportPinKey {
            shard_id: 1, manifest_id: "frozen-export".into(), manifest_checksum: "bound-manifest".into(),
        };
        let index = root.path().join("index");
        std::fs::create_dir(&index).unwrap();
        let namespace = store.begin_stored_export_census(&index, true).unwrap();
        store.install_cold_export_pin_set(&namespace, &index, Vec::new()).unwrap();
        let stale_live = BTreeSet::new();
        let mut capture = BlockStoreReadSnapshot::new(&store);
        capture.pin(store.capture_slab_read(held.block_slab_id()).unwrap()).unwrap();
        assert!(capture.transfer_to_stored_export(&namespace, key.clone(), (0, 63)));
        let mut duplicate = BlockStoreReadSnapshot::new(&store);
        duplicate.pin(store.capture_slab_read(held.block_slab_id()).unwrap()).unwrap();
        assert!(!duplicate.transfer_to_stored_export(&namespace, key.clone(), (0, 63)));
        let new_image = StoredExportPinKey { manifest_id: "other-range".into(), ..key.clone() };
        let mut wrong_range = BlockStoreReadSnapshot::new(&store);
        wrong_range.pin(store.capture_slab_read(held.block_slab_id()).unwrap()).unwrap();
        assert!(!wrong_range.transfer_to_stored_export(&namespace, new_image.clone(), (1, 64)));
        assert!(!store.holds_all_stored_exports(&namespace, [&key, &new_image]));
        let wrong = StoredExportPinKey { manifest_checksum: "changed-coverage".into(), ..key.clone() };
        assert!(!store.holds_all_stored_exports(&namespace, [&key, &wrong]));
        assert!(!store.release_removed_stored_export(&namespace, &wrong));
        assert_eq!(store.gc_slabs_before_with_live_refs(u64::MAX, stale_live).unwrap()
            .removed_block_slab_ids, [orphan.block_slab_id()]);
        assert_eq!(store.read(&held).unwrap(), b"held by exported image");
        assert!(store.release_removed_stored_export(&namespace, &key));
        assert!(!store.release_removed_stored_export(&namespace, &key));
        assert_eq!(store.gc_slabs_before(u64::MAX).unwrap().removed_block_slab_ids,
            [held.block_slab_id()]);
    }

    #[test]
    fn read_pins_survive_quarantine_plans_and_restore_before_purge() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let first = store.append(b"held").unwrap();
        store.roll_slab().unwrap();
        let mut snapshot = BlockStoreReadSnapshot::new(&store);
        snapshot.pin(store.capture_slab_read(first.block_slab_id()).unwrap()).unwrap();
        let held = store
            .gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, [])
            .unwrap();
        assert!(held.delayed_destroy_block_slab_ids.is_empty());
        drop(snapshot);
        let moved = store
            .gc_slabs_before_with_live_refs_delayed_destroy(u64::MAX, [])
            .unwrap();
        assert_eq!(
            moved.delayed_destroy_block_slab_ids,
            [first.block_slab_id()]
        );
        let mut restored = BlockStoreReadSnapshot::new(&store);
        assert!(matches!(store.capture_slab_read(first.block_slab_id()),
            Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert!(!store.inner.lock().unwrap().read_pins.contains_key(&first.block_slab_id()));
        let purge = store.purge_delayed_destroy_slabs_checked(0, [first.block_slab_id()]).unwrap();
        assert_eq!(purge.restored_block_slab_ids, [first.block_slab_id()]);
        assert!(purge.purged_block_slab_ids.is_empty());
        assert_eq!(store.read(&first).unwrap(), b"held");
        restored.pin(store.capture_slab_read(first.block_slab_id()).unwrap()).unwrap();
        drop(restored);
        assert_eq!(
            store
                .gc_slabs_before(u64::MAX)
                .unwrap()
                .removed_block_slab_ids,
            [first.block_slab_id()]
        );
    }

    #[test]
    fn import_cannot_replace_an_open_slab_under_a_read_pin() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        let id = 9;
        store.install_slab(id, b"legacy bytes").unwrap();
        let mut reader = BlockStoreReadSnapshot::new(&store);
        reader.pin(store.capture_slab_read(id).unwrap()).unwrap();
        assert!(store.install_slab(id, b"replacement").is_err());
        assert_eq!(store.read_slab(id).unwrap(), b"legacy bytes");
        drop(reader);
        store.install_slab(id, b"replacement").unwrap();
        assert_eq!(store.read_slab(id).unwrap(), b"replacement");
    }

    #[test]
    fn captured_file_cannot_change_incarnation_before_or_after_lease_publication() {
        use std::sync::mpsc;
        use std::time::Duration;
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(7, b"captured exact bytes").unwrap();
        let authority = store.capture_slab_read(7).unwrap();
        let replacing = store.clone();
        let (entered, attempted) = mpsc::channel();
        let replacement = std::thread::spawn(move || {
            slab_operations::HOOK.with(|slot| *slot.borrow_mut() = Some(("before_owner_wait", Box::new(move |id| {
                assert_eq!(id, 7);
                entered.send(()).unwrap();
            }))));
            replacing.install_slab(7, b"replacement bytes")
        });
        attempted.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(store.read_slab(7).unwrap(), b"captured exact bytes");
        let mut retained = BlockStoreReadSnapshot::new(&store);
        retained.pin(authority).unwrap();
        assert!(replacement.join().unwrap().is_err());
        assert_eq!(store.read_slab_for_transfer_retained(&retained, 7).unwrap().0, b"captured exact bytes");
        drop(retained);
        store.install_slab(7, b"replacement bytes").unwrap();
        let mut current = BlockStoreReadSnapshot::new(&store);
        current.pin(store.capture_slab_read(7).unwrap()).unwrap();
        assert_eq!(store.read_slab_for_transfer_retained(&current, 7).unwrap().0, b"replacement bytes");
    }

    #[test]
    fn another_store_cannot_publish_a_captured_authority() {
        let root = tempfile::tempdir().unwrap();
        let a = BlockStore::new(root.path().join("a"));
        let b = BlockStore::new(root.path().join("b"));
        a.install_slab(7, b"a bytes").unwrap();
        b.install_slab(7, b"b bytes").unwrap();
        let mut wrong = BlockStoreReadSnapshot::new(&b);
        assert!(matches!(wrong.pin(a.capture_slab_read(7).unwrap()),
            Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert!(!wrong.covers(7));
        assert!(b.inner.lock().unwrap().read_pins.is_empty());
        assert!(a.inner.lock().unwrap().read_pins.is_empty());
        assert_eq!(b.read_slab(7).unwrap(), b"b bytes");
    }

    #[test]
    fn failed_unlink_and_quarantine_sync_never_create_a_pin_for_absent_bytes() {
        for failure in ["unlink", "namespace_sync"] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            store.install_slab(0, b"retained exact bytes").unwrap();
            store.install_slab(1, b"unrelated exact bytes").unwrap();
            if failure == "unlink" {
                store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
                slab_operations::ERROR.with(|slot| slot.set(Some(failure)));
                assert!(store.purge_delayed_destroy_slabs_older_than(0).is_err());
            } else {
                slab_operations::ERROR.with(|slot| slot.set(Some(failure)));
                assert!(store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).is_err());
            }
            slab_operations::ERROR.with(|slot| slot.set(None));
            assert!(matches!(store.capture_slab_read(0), Err(BlockStoreError::SlabReadUnavailable { .. })));
            assert!(store.inner.lock().unwrap().read_pins.is_empty());
            let restored = store.purge_delayed_destroy_slabs_checked(0, [0]).unwrap();
            if failure == "unlink" { assert_eq!(restored.restored_block_slab_ids, [0]); }
            else { assert!(restored.restored_block_slab_ids.is_empty()); }
            let mut retained = BlockStoreReadSnapshot::new(&store);
            retained.pin(store.capture_slab_read(0).unwrap()).unwrap();
            assert_eq!(store.read_slab_for_transfer_retained(&retained, 0).unwrap().0, b"retained exact bytes");
            assert!(store.gc_slabs_before(1).unwrap().removed_block_slab_ids.is_empty());
            assert_eq!(store.read_slab(1).unwrap(), b"unrelated exact bytes");
        }
    }

    #[test]
    fn failed_post_unlink_sync_cannot_recreate_protection_after_ticket_release() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"retired bytes").unwrap();
        store.install_slab(1, b"survivor bytes").unwrap();
        store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
        slab_operations::ERROR.with(|slot| slot.set(Some("namespace_sync")));
        assert!(store.purge_delayed_destroy_slabs_older_than(0).is_err());
        slab_operations::ERROR.with(|slot| slot.set(None));
        assert!(matches!(store.capture_slab_read(0), Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert!(store.inner.lock().unwrap().read_pins.is_empty());
        assert_eq!(store.read_slab(1).unwrap(), b"survivor bytes");
    }

    #[test]
    fn failed_replacement_sync_cannot_pin_new_bytes_as_the_previous_incarnation() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(7, b"old exact bytes").unwrap();
        slab_operations::ERROR.with(|slot| slot.set(Some("install_directory_sync")));
        assert!(store.install_slab(7, b"new exact bytes").is_err());
        slab_operations::ERROR.with(|slot| slot.set(None));
        assert!(store.read_slab(7).is_err());
        assert_eq!(std::fs::read(slab_path(root.path(), 7)).unwrap(), b"new exact bytes");
        assert!(matches!(store.capture_slab_read(7), Err(BlockStoreError::SlabReadUnavailable { .. })));
        let mut staged = BlockStoreReadSnapshot::new(&store);
        assert!(store.stage_transferred_slab(7, b"new exact bytes", None, &mut staged, false).is_err());
        assert_eq!(store.read_slab(7).unwrap(), b"old exact bytes");
        assert!(!staged.covers(7));
        assert!(store.inner.lock().unwrap().read_pins.is_empty());
        store.install_slab(7, b"new exact bytes").unwrap();
        staged.pin(store.capture_slab_read(7).unwrap()).unwrap();
        assert_eq!(store.read_slab_for_transfer_retained(&staged, 7).unwrap().0, b"new exact bytes");
    }

    #[test]
    fn failed_replacement_publication_cannot_reuse_a_successful_looking_capture() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(7, b"old exact bytes").unwrap();
        catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(Some("temp_sync")));
        assert!(store.install_slab(7, b"new exact bytes").is_err());
        catalog_publication::PUBLICATION_ERROR.with(|slot| slot.set(None));
        assert!(store.read_slab(7).is_err());
        assert_eq!(std::fs::read(slab_path(root.path(), 7)).unwrap(), b"old exact bytes");
        assert!(matches!(store.capture_slab_read(7), Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert!(store.inner.lock().unwrap().read_pins.is_empty());
        store.install_slab(7, b"new exact bytes").unwrap();
        store.sync_durable().unwrap();
        let mut retained = BlockStoreReadSnapshot::new(&store);
        retained.pin(store.capture_slab_read(7).unwrap()).unwrap();
        assert_eq!(store.read_slab_for_transfer_retained(&retained, 7).unwrap().0, b"new exact bytes");
    }
}
