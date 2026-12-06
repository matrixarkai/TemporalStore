// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

/// A single-use capture of an open physical file under its shared namespace guard.
/// It cannot survive replacement or be recreated from a detached numeric ID.
pub(crate) struct SlabReadAuthority {
    slab: u64,
    guard: slab_operations::ReadGuard,
    _file: crate::served_storage::StorageFile,
}

#[cfg(any(test, all(feature = "navy-recovery", target_os = "linux")))]
impl SlabReadAuthority {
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
                    BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: "physical file is absent" }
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
        if !guard.read_authorizes(self, slab) {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id: slab, reason: "physical mutation has an uncertain outcome",
            });
        }
        let file = crate::served_storage::open_read(self.slab_file(slab)).map_err(|error| {
            if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory) {
                BlockStoreError::SlabReadUnavailable { block_slab_id: slab, reason: "physical file is absent" }
            } else { error.into() }
        })?;
        let (token, metadata) = guard.verify_open_root(self, &file)?;
        Ok((SlabReadAuthority { slab, guard, _file: file }, token, metadata))
    }
}

/// Retains distinct slabs until their captured addresses have finished loading.
pub(crate) struct BlockStoreReadSnapshot {
    store: BlockStore,
    first: Option<u64>,
    remaining: BTreeSet<u64>,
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

impl Drop for BlockStoreReadSnapshot {
    fn drop(&mut self) {
        let Some(first) = self.first else {
            return;
        };
        if let Ok(mut inner) = self.store.inner.lock() {
            for slab in std::iter::once(&first).chain(self.remaining.iter()) {
                if let Some(readers) = inner.read_pins.get_mut(slab) {
                    *readers -= 1;
                    if *readers == 0 {
                        inner.read_pins.remove(slab);
                    }
                }
            }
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
