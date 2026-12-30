// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::path::Path;
use std::sync::{Condvar, Weak};

#[derive(Debug, Default)]
pub(super) struct Operations {
    owners: Mutex<BTreeMap<u64, Arc<Owner>>>,
}

#[derive(Debug, Default)]
struct Owner {
    state: Mutex<State>,
    wake: Condvar,
}

#[derive(Debug, Default)]
struct State {
    binding: durable_namespace::Binding,
    readers: usize,
    next: u64,
    active: u64,
    generation: u64,
    confirmed_generation: u64,
    current_trash: Option<PathBuf>,
}

pub(super) struct Ticket {
    owner: Arc<Owner>,
    store: usize,
    slab: u64,
    serial: u64,
    generation: u64,
}

pub(super) struct ReadGuard { owner: Arc<Owner>, store: usize, slab: u64, generation: u64 }

impl ReadGuard {
    pub(super) fn generation(&self) -> u64 { self.generation }

    #[cfg(test)]
    pub(super) fn durable_token(&self, store: &BlockStore, slab: u64) -> Option<String> {
        let state = self.owner.state.lock().expect("slab operation state poisoned");
        match &state.binding {
            durable_namespace::Binding::Root { token } if self.current_root(&state, store, slab) => {
                Some(token.clone())
            }
            _ => None,
        }
    }

    fn current_root(&self, state: &State, store: &BlockStore, slab: u64) -> bool {
        self.store == store.store_id() && self.slab == slab
            && state.active == 0 && state.readers != 0
            && state.generation == self.generation
            && state.confirmed_generation == self.generation
            && matches!(state.binding, durable_namespace::Binding::Root { .. })
    }

    pub(super) fn read_authorizes(&self, store: &BlockStore, slab: u64) -> bool {
        let state = self.owner.state.lock().expect("slab operation state poisoned");
        self.current_root(&state, store, slab)
    }

    pub(super) fn verify_open_root(
        &self,
        store: &BlockStore,
        file: &crate::served_storage::StorageFile,
    ) -> Result<(String, crate::served_storage::StorageMetadata), BlockStoreError> {
        let token = {
            let state = self.owner.state.lock().expect("slab operation state poisoned");
            if !self.current_root(&state, store, self.slab) {
                return Err(BlockStoreError::SlabReadUnavailable {
                    block_slab_id: self.slab, reason: "opened file has no current slab read authority",
                });
            }
            let durable_namespace::Binding::Root { token } = &state.binding else {
                return Err(BlockStoreError::SlabReadUnavailable {
                    block_slab_id: self.slab, reason: "opened file has no committed root binding",
                });
            };
            token.clone()
        };
        let metadata = durable_namespace::verified_open_alias_metadata(
            &store.read_view.root, self.slab, &token, file,
        )?;
        Ok((token, metadata))
    }
}

impl Drop for ReadGuard {
    fn drop(&mut self) {
        let mut state = self.owner.state.lock().expect("slab operation state poisoned");
        state.readers -= 1;
        self.owner.wake.notify_all();
    }
}

#[derive(Clone)]
pub(super) struct Completion {
    owner: Weak<Owner>,
    store: usize,
    slab: u64,
    serial: u64,
    generation: u64,
}

impl Operations {
    pub(super) fn recover(root: &Path, catalog: &durable_namespace::Catalog) -> Result<Self, BlockStoreError> {
        let ids = catalog.current.keys().copied().chain(catalog.history.values().map(|entry| entry.id)).collect::<BTreeSet<_>>();
        let mut owners = BTreeMap::new();
        for id in ids {
            let binding = catalog.current.get(&id).cloned().unwrap_or_default();
            let current_trash = match &binding {
                durable_namespace::Binding::Quarantine { name, .. } =>
                    Some(delayed_destroy_dir(root).join(name)),
                _ => None,
            };
            let state = State { current_trash, binding, ..State::default() };
            owners.insert(id, Arc::new(Owner { state: Mutex::new(state), wake: Condvar::new() }));
        }
        Ok(Self { owners: Mutex::new(owners) })
    }

    fn owner(&self, id: u64) -> Arc<Owner> {
        if let Some(owner) = self.owners.lock().expect("slab operation directory poisoned").get(&id).cloned() {
            return owner;
        }
        let candidate = Arc::new(Owner::default());
        let winner = {
            let mut owners = self.owners.lock().expect("slab operation directory poisoned");
            owners.entry(id).or_insert_with(|| candidate.clone()).clone()
        };
        drop(candidate);
        winner
    }

    fn acquire(&self, store: usize, slab: u64, wait: bool) -> Option<Ticket> {
        let owner = self.owner(slab);
        #[cfg(test)]
        phase("before_owner_wait", slab);
        let mut state = owner.state.lock().expect("slab operation state poisoned");
        while state.active != 0 || state.readers != 0 {
            if !wait { return None; }
            state = owner.wake.wait(state).expect("slab operation state poisoned");
        }
        state.next = state.next.checked_add(1).expect("slab operation serial exhausted");
        state.active = state.next;
        let serial = state.active;
        let generation = state.generation;
        drop(state);
        Some(Ticket { owner, store, slab, serial, generation })
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static HOOK: std::cell::RefCell<Option<(&'static str, Box<dyn FnOnce(u64)>)>> = const { std::cell::RefCell::new(None) };
    pub(super) static ERROR: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn phase(name: &'static str, id: u64) {
    let hook = HOOK.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|(expected, _)| *expected == name) {
            slot.take().map(|(_, hook)| hook)
        } else { None }
    });
    if let Some(hook) = hook { hook(id); }
}

#[cfg(test)]
pub(super) fn error(name: &'static str) -> std::io::Result<()> {
    ERROR.with(|slot| if slot.get() == Some(name) {
        Err(std::io::Error::other(format!("injected slab {name} failure")))
    } else { Ok(()) })
}

impl Ticket {
    pub(super) fn bind_durable(&self, store: &BlockStore, binding: &durable_namespace::Binding) -> Result<(), BlockStoreError> {
        let mut state = self.owner.state.lock().expect("slab operation state poisoned");
        if self.store != store.store_id() || state.active != self.serial || state.generation != self.generation {
            return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: self.slab, reason: "durable namespace completion is stale" });
        }
        state.binding = binding.clone();
        state.current_trash = match binding { durable_namespace::Binding::Quarantine { name, .. } => Some(delayed_destroy_dir(&store.read_view.root).join(name)), _ => None };
        Ok(())
    }

    pub(super) fn read_authorizes(&self, store: &BlockStore, slab: u64) -> bool {
        if self.store != store.store_id() || self.slab != slab { return false; }
        let state = self.owner.state.lock().expect("slab operation state poisoned");
        state.active == self.serial && state.generation == self.generation
            && state.confirmed_generation == self.generation
            && matches!(state.binding, durable_namespace::Binding::Root { .. })
    }

    pub(super) fn require_open_root(&self, store: &BlockStore, file: &crate::served_storage::StorageFile) -> Result<(), BlockStoreError> {
        let token = {
            let state = self.owner.state.lock().expect("slab operation state poisoned");
            if self.store != store.store_id() || state.active != self.serial
                || state.generation != self.generation || state.confirmed_generation != self.generation
            {
                return Err(BlockStoreError::SlabReadUnavailable {
                    block_slab_id: self.slab, reason: "opened file has no current slab authority",
                });
            }
            let durable_namespace::Binding::Root { token } = &state.binding else {
                return Err(BlockStoreError::SlabReadUnavailable {
                    block_slab_id: self.slab, reason: "opened file has no committed root binding",
                });
            };
            token.clone()
        };
        durable_namespace::require_open_alias(&store.read_view.root, self.slab, &token, file)
    }

    pub(super) fn confirm_namespace(&self, store: &BlockStore) -> Result<(), BlockStoreError> {
        let mut state = self.owner.state.lock().expect("slab operation state poisoned");
        if self.store != store.store_id() || state.active != self.serial || state.generation != self.generation {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id: self.slab, reason: "namespace completion is stale",
            });
        }
        state.confirmed_generation = self.generation;
        Ok(())
    }

    pub(super) fn may_restore(&self, path: &Path) -> bool {
        self.owner.state.lock().expect("slab operation state poisoned")
            .current_trash.as_deref() == Some(path)
    }

    pub(super) fn authorizes(&self, store: &BlockStore, slab: u64) -> bool {
        self.store == store.store_id() && self.slab == slab && self.completion().current(store)
    }

    pub(super) fn completion(&self) -> Completion {
        Completion { owner: Arc::downgrade(&self.owner), store: self.store, slab: self.slab,
            serial: self.serial, generation: self.generation }
    }

    pub(super) fn advance(&mut self, store: &BlockStore) {
        {
            let mut state = self.owner.state.lock().expect("slab operation state poisoned");
            assert_eq!(state.active, self.serial);
            state.generation = state.generation.checked_add(1).expect("slab incarnation exhausted");
            self.generation = state.generation;
        }
        // Invalidate before filesystem mutation, not merely after success.
        let mut inner = store.catalog();
        inner.quarantine_epoch = inner.quarantine_epoch.checked_add(1).expect("quarantine epoch exhausted");
        inner.delayed_destroy_earliest_unix_ms = None;
        inner.quarantine_known_empty = false;
    }

    pub(super) fn begin_irreversible(&self) -> bool {
        let state = self.owner.state.lock().expect("slab operation state poisoned");
        if state.active != self.serial || state.generation != self.generation {
            return false;
        }
        true
    }
}

impl Completion {
    pub(super) fn current(&self, store: &BlockStore) -> bool {
        if self.store != store.store_id() { return false; }
        self.owner.upgrade().is_some_and(|owner| {
            let state = owner.state.lock().expect("slab operation state poisoned");
            state.active == self.serial && state.generation == self.generation
        })
    }

    pub(super) fn slab(&self) -> u64 { self.slab }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = self.owner.state.lock().expect("slab operation state poisoned");
        if state.active == self.serial {
            state.active = 0;
            self.owner.wake.notify_all();
        }
    }
}

thread_local! {
    static LAZY_CALLBACKS: std::cell::RefCell<Vec<(usize, u64)>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

pub(super) struct LazyCallback;

impl Drop for LazyCallback {
    fn drop(&mut self) {
        LAZY_CALLBACKS.with(|active| {
            active.borrow_mut().pop().expect("active lazy callback");
        });
    }
}

impl BlockStore {
    pub(super) fn check_lazy_callback_reentry(&self, id: u64) -> Result<(), BlockStoreError> {
        if LAZY_CALLBACKS.with(|active| active.borrow().contains(&(self.store_id(), id))) {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id: id, reason: "same-slab lazy provider reentry",
            });
        }
        Ok(())
    }

    pub(crate) fn check_legacy_writer_callback(&self) -> Result<(), BlockStoreError> {
        let active = LAZY_CALLBACKS.with(|callbacks| {
            callbacks.borrow().iter().rev().find(|(store, _)| *store == self.store_id())
                .map(|(_, id)| *id)
        });
        if let Some(id) = active {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id: id, reason: "legacy cursor access from a lazy provider callback",
            });
        }
        Ok(())
    }

    pub(super) fn lock_legacy_writer(&self) -> Result<std::sync::MutexGuard<'_, ()>, BlockStoreError> {
        self.check_legacy_writer_callback()?;
        Ok(self.legacy_writer.lock().expect("legacy slab writer poisoned"))
    }

    pub(super) fn enter_lazy_callback(&self, id: u64) -> LazyCallback {
        LAZY_CALLBACKS.with(|active| active.borrow_mut().push((self.store_id(), id)));
        LazyCallback
    }

    pub(super) fn finish_lazy_miss(&self, ticket: Ticket) {
        let id = ticket.slab;
        let unbound = {
            let inner = self.catalog();
            !inner.slabs.contains_key(&id)
                && !inner.namespace.current.contains_key(&id)
                && !inner.namespace.pending.contains_key(&id)
        };
        let owner = Arc::clone(&ticket.owner);
        drop(ticket);
        if !unbound { return; }

        let mut owners = self.slab_operations.owners.lock().expect("slab operation directory poisoned");
        // A prospective waiter clones its Arc under this same registry lock.
        // With only the registry and this local handle, no old waiter can
        // acquire the detached owner after a new registry entry appears.
        if Arc::strong_count(&owner) != 2
            || !owners.get(&id).is_some_and(|current| Arc::ptr_eq(current, &owner))
        {
            drop(owner);
            #[cfg(test)]
            phase("lazy_miss_shared_owner_released", id);
            return;
        }
        let state = owner.state.lock().expect("slab operation state poisoned");
        if state.active == 0 && state.readers == 0 && state.generation == 0
            && state.current_trash.is_none() && matches!(state.binding, durable_namespace::Binding::Absent)
        {
            let removed = owners.remove(&id);
            drop(state);
            drop(owners);
            drop(removed);
        } else {
            drop(state);
            drop(owner);
        }
    }

    pub(super) fn slab_read_guard(&self, id: u64) -> Result<ReadGuard, BlockStoreError> {
        let owner = self.slab_operations.owners.lock().expect("slab operation directory poisoned").get(&id).cloned()
            .ok_or(BlockStoreError::SlabReadUnavailable { block_slab_id: id, reason: "physical incarnation is not published" })?;
        let mut state = owner.state.lock().expect("slab operation state poisoned");
        if state.active == 0 && state.generation == state.confirmed_generation
            && state.current_trash.is_none() && matches!(state.binding, durable_namespace::Binding::Lazy { .. })
        {
            return Err(BlockStoreError::SlabReadUnavailable {
                block_slab_id: id, reason: super::read_retention::LAZY_SLAB,
            });
        }
        if state.active != 0 || state.generation != state.confirmed_generation
            || !matches!(state.binding, durable_namespace::Binding::Root { .. }) {
            return Err(BlockStoreError::SlabReadUnavailable { block_slab_id: id, reason: "physical incarnation is busy or uncertain" });
        }
        state.readers = state.readers.checked_add(1).expect("slab reader count exhausted");
        let generation = state.generation;
        drop(state);
        Ok(ReadGuard { owner, store: self.store_id(), slab: id, generation })
    }

    pub(super) fn slab_operation(&self, id: u64) -> Result<Ticket, BlockStoreError> {
        self.check_lazy_callback_reentry(id)?;
        Ok(self.slab_operations.acquire(self.store_id(), id, true).expect("waiting slab operation"))
    }

    pub(super) fn try_slab_operation(&self, id: u64) -> Option<Ticket> {
        self.slab_operations.acquire(self.store_id(), id, false)
    }

    pub(super) fn publish_slab_state(
        &self, completion: &Completion, state: BlockStoreSlabState,
    ) -> Result<bool, BlockStoreError> {
        let mut inner = self.catalog();
        if !completion.current(self) { return Ok(false); }
        set_slab_state(&mut inner.slabs, completion.slab(), state);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[derive(Debug)]
    struct TestProvider {
        bytes: Vec<u8>,
        owner: Option<u64>,
        ready: Option<mpsc::Sender<()>>,
        release: Option<Mutex<mpsc::Receiver<()>>>,
    }

    impl SharedSlabSource for TestProvider {
        fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
            if let Some(ready) = &self.ready { ready.send(()).unwrap(); }
            if let Some(release) = &self.release {
                release.lock().unwrap().recv_timeout(Duration::from_secs(15)).unwrap();
            }
            Ok(Some(self.bytes.clone()))
        }

        fn slab_owner_shard_id(&self, _: u64) -> Result<Option<u64>, BlockStoreError> { Ok(self.owner) }
    }

    fn provider(bytes: &'static [u8]) -> Arc<TestProvider> {
        Arc::new(TestProvider { bytes: bytes.to_vec(), owner: None, ready: None, release: None })
    }

    fn owned_source_bytes(root: &Path, owner: u64, bytes: &[u8]) -> (ElementEntry, Vec<u8>) {
        let source = BlockStore::new(root.join(format!("source-{owner}")));
        let address = source.append_block_of_object_for_shard(owner, bytes, None, None, 0).unwrap();
        source.sync_durable().unwrap();
        let stored = source.read_slab(address.block_slab_id()).unwrap();
        (address, stored)
    }

    #[test]
    fn default_replacement_before_physical_admission_reselects_the_provider() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (a, old_bytes) = owned_source_bytes(root.path(), 41, b"old");
        let (b, new_bytes) = owned_source_bytes(root.path(), 42, b"new");
        let id = b.block_slab_id();
        assert_eq!(a.block_slab_id(), id);
        let (old_fetch, old_called) = mpsc::channel();
        store.attach_shared_slab_source(Arc::new(TestProvider {
            bytes: old_bytes, owner: Some(41), ready: Some(old_fetch), release: None,
        }));
        let peer = store.clone();
        let (entered, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let reading = std::thread::spawn(move || {
            HOOK.with(|slot| *slot.borrow_mut() = Some(("before_owner_wait", Box::new(move |observed| {
                assert_eq!(observed, id);
                entered.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            peer.ensure_slab_present(id)
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        store.attach_shared_slab_source(Arc::new(TestProvider { bytes: new_bytes, owner: Some(42), ready: None, release: None }));
        release.send(()).unwrap();
        reading.join().unwrap().unwrap();
        assert!(!matches!(old_called.try_recv(), Ok(())));
        assert_eq!(store.read(&b).unwrap(), b"new");
        assert_eq!(store.exported_slab_owner(id).unwrap(), Some(42));
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&b).unwrap(), b"new");
        assert_eq!(reopened.exported_slab_owner(id).unwrap(), Some(42));
    }

    #[test]
    fn admitted_default_fill_survives_replacement_and_excludes_conflicting_import() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (address, bytes) = owned_source_bytes(root.path(), 41, b"admitted old");
        let id = address.block_slab_id();
        let (entered, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        store.attach_shared_slab_source(Arc::new(TestProvider {
            bytes, owner: Some(41), ready: Some(entered), release: Some(Mutex::new(resume)),
        }));
        let peer = store.clone();
        let reading = std::thread::spawn(move || peer.ensure_slab_present(id));
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        store.attach_shared_slab_source(provider(b"new default"));

        let peer = store.clone();
        let (attempted, waiting) = mpsc::channel();
        let (done, installed) = mpsc::channel();
        let importing = std::thread::spawn(move || {
            HOOK.with(|slot| *slot.borrow_mut() = Some(("before_owner_wait", Box::new(move |observed| {
                assert_eq!(observed, id);
                attempted.send(()).unwrap();
            }))));
            let mut retained = BlockStoreReadSnapshot::new(&peer);
            let result = peer.stage_transferred_slab(id, b"wrong import", None, &mut retained, false);
            done.send(result).unwrap();
        });
        let entered_import = waiting.recv_timeout(Duration::from_secs(5));
        let import_ran_early = matches!(installed.try_recv(), Ok(_));
        release.send(()).unwrap();
        reading.join().unwrap().unwrap();
        importing.join().unwrap();
        entered_import.unwrap();
        assert!(!import_ran_early);
        installed.recv_timeout(Duration::from_secs(5)).unwrap()
            .expect_err("conflicting import may not replace the admitted fill");
        assert_eq!(store.read(&address).unwrap(), b"admitted old");
        assert_eq!(store.exported_slab_owner(id).unwrap(), Some(41));
        assert_eq!(store.read_slab(8).unwrap(), b"new default");
        let reopened = store.reopen_adopting_for_test();
        assert_eq!(reopened.read(&address).unwrap(), b"admitted old");
        assert_eq!(reopened.exported_slab_owner(id).unwrap(), Some(41));
        assert_eq!(reopened.read_slab(8).unwrap(), b"new default");
    }

    #[test]
    fn lazy_fill_failure_keeps_authority_recoverable_and_no_source_miss_is_inert() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = 7;
        let owners = store.slab_operations.owners.lock().unwrap().len();
        store.ensure_slab_present(id).unwrap();
        assert_eq!(store.slab_operations.owners.lock().unwrap().len(), owners);
        store.attach_shared_slab_source(provider(b"retry bytes"));
        ERROR.with(|slot| slot.set(Some("install_directory_sync")));
        let failed = store.ensure_slab_present(id);
        ERROR.with(|slot| slot.set(None));
        assert!(failed.unwrap_err().to_string().contains("install_directory_sync"));
        assert!(store.capture_slab_read(id).is_err());
        drop(store);

        let reopened = BlockStore::new(root.path());
        reopened.attach_shared_slab_source(provider(b"retry bytes"));
        reopened.ensure_slab_present(id).unwrap();
        assert_eq!(reopened.read_slab(id).unwrap(), b"retry bytes");
        drop(reopened);
        assert_eq!(BlockStore::new(root.path()).read_slab(id).unwrap(), b"retry bytes");
    }

    #[test]
    fn attached_provider_misses_and_same_id_callback_reentry_are_bounded() {
        #[derive(Debug)]
        struct Missing;
        impl SharedSlabSource for Missing {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, BlockStoreError> { Ok(None) }
        }

        #[derive(Debug)]
        struct Reenter(BlockStore);
        impl SharedSlabSource for Reenter {
            fn fetch_slab(&self, id: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
                let read = self.0.ensure_slab_present(id).unwrap_err();
                let write = self.0.install_slab(id, b"invalid recursive fill").unwrap_err();
                assert!(read.to_string().contains("same-slab lazy provider reentry"));
                assert!(write.to_string().contains("same-slab lazy provider reentry"));
                let descriptor = self.0.install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
                    block_slab_id: id, ..Default::default()
                }]).unwrap_err();
                assert!(descriptor.to_string().contains("same-slab lazy provider reentry"));
                let cursor = self.0.append(b"callback append").unwrap_err();
                assert!(cursor.to_string().contains("legacy cursor access from a lazy provider callback"));
                let batch = self.0.append_batch_with_block_metadata(vec![
                    (&b"callback a"[..], None, None, 0), (&b"callback b"[..], None, None, 1),
                ]).unwrap_err();
                assert!(batch.to_string().contains("legacy cursor access from a lazy provider callback"));
                let roll = self.0.roll_slab().unwrap_err();
                assert!(roll.to_string().contains("legacy cursor access from a lazy provider callback"));
                let sync = self.0.sync_durable().unwrap_err();
                assert!(sync.to_string().contains("legacy cursor access from a lazy provider callback"));
                Ok(None)
            }
        }
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let before = store.slab_operations.owners.lock().unwrap().len();
        store.attach_shared_slab_source(Arc::new(Missing));
        for id in 10_000..10_256 {
            store.ensure_slab_present(id).unwrap();
            assert_eq!(store.slab_operations.owners.lock().unwrap().len(), before);
        }
        store.attach_shared_slab_source(Arc::new(Reenter(store.clone())));
        let clone = store.clone();
        let (done, result) = mpsc::channel();
        let worker = std::thread::spawn(move || { let _ = done.send(clone.ensure_slab_present(20_000)); });
        result.recv_timeout(Duration::from_secs(5)).expect("callback must not self-wait").unwrap();
        worker.join().unwrap();
        store.attach_shared_slab_source(Arc::new(Missing));
        assert!(!store.has_local_slab(20_000).unwrap());
        assert_eq!(store.slab_operations.owners.lock().unwrap().len(), before);
    }

    #[test]
    fn overlapping_lazy_miss_callers_release_their_shared_unbound_owner() {
        #[derive(Debug)]
        struct ParkedNone {
            calls: std::sync::atomic::AtomicUsize,
            entered: mpsc::Sender<()>,
            resume: Mutex<mpsc::Receiver<()>>,
        }
        impl SharedSlabSource for ParkedNone {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
                if self.calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                    self.entered.send(()).unwrap();
                    self.resume.lock().unwrap().recv_timeout(Duration::from_secs(15)).unwrap();
                }
                Ok(None)
            }
        }
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = 51_000;
        let (entered, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let provider = Arc::new(ParkedNone {
            calls: Default::default(), entered, resume: Mutex::new(resume),
        });
        store.attach_shared_slab_source(provider.clone());
        let peer = store.clone();
        let (disposed, observed) = mpsc::channel();
        let (check_done, checked) = mpsc::channel();
        let first = std::thread::spawn(move || {
            HOOK.with(|slot| *slot.borrow_mut() = Some(("lazy_miss_shared_owner_released", Box::new(move |observed| {
                assert_eq!(observed, id);
                disposed.send(()).unwrap();
                checked.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            peer.ensure_slab_present(id)
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let owner = {
            let owners = store.slab_operations.owners.lock().unwrap();
            Arc::downgrade(owners.get(&id).unwrap())
        };
        let (waiting, parked) = mpsc::channel();
        let (advance, wait) = mpsc::channel();
        let peer = store.clone();
        let second = std::thread::spawn(move || {
            HOOK.with(|slot| *slot.borrow_mut() = Some(("before_owner_wait", Box::new(move |observed| {
                assert_eq!(observed, id);
                waiting.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            peer.ensure_slab_present(id)
        });
        let entered_wait = parked.recv_timeout(Duration::from_secs(5));
        let _ = release.send(());
        let disposal_seen = observed.recv_timeout(Duration::from_secs(5));
        // The first finisher is still under the registry lock. The registry
        // and parked waiter must be the only two remaining strong references.
        let refs_while_serialized = owner.strong_count();
        let _ = check_done.send(());
        let first_result = first.join();
        let still_registered = store.slab_operations.owners.lock().unwrap().contains_key(&id);
        let _ = advance.send(());
        let second_result = second.join();
        entered_wait.unwrap();
        disposal_seen.unwrap();
        assert_eq!(refs_while_serialized, 2);
        first_result.unwrap().unwrap();
        second_result.unwrap().unwrap();
        assert!(still_registered, "a waiter already holds the old owner Arc");
        assert!(!store.slab_operations.owners.lock().unwrap().contains_key(&id));
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[test]
    fn invalid_fetched_bytes_release_unbound_owner_without_touching_durable_debt() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = 52_000;
        store.attach_shared_slab_source(Arc::new(TestProvider {
            bytes: b"invalid owned header".to_vec(), owner: Some(42), ready: None, release: None,
        }));
        assert!(store.ensure_slab_present(id).is_err());
        assert!(!store.slab_operations.owners.lock().unwrap().contains_key(&id));
        assert!(!store.has_local_slab(id).unwrap());
        assert!(!store.catalog().namespace.pending.contains_key(&id));
    }

    #[test]
    fn callback_whole_sync_refuses_before_waiting_for_a_loaded_owned_writer() {
        #[derive(Debug)]
        struct SyncFromProvider {
            store: BlockStore,
            entered: mpsc::Sender<()>,
        }
        impl SharedSlabSource for SyncFromProvider {
            fn fetch_slab(&self, _: u64) -> Result<Option<Vec<u8>>, BlockStoreError> {
                self.entered.send(()).unwrap();
                let error = self.store.sync_durable().unwrap_err();
                assert!(error.to_string().contains("legacy cursor access from a lazy provider callback"));
                Ok(None)
            }
        }
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let owner = 42;
        let address = store.append_block_of_object_for_shard(owner, b"owned bytes", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let cursor = root.path().join(format!("slab_writer_{owner:020}"));
        let manifest = slab_index::active_path(root.path());
        let cursor_before = std::fs::read(&cursor).unwrap();
        let manifest_before = std::fs::read(&manifest).unwrap();
        let entry = store.owned_directory.existing(owner).unwrap().expect("seeded owner writer");
        let held = store.owned_directory.lock_writer(&entry);

        struct DetachProvider<'a>(&'a BlockStore);
        impl Drop for DetachProvider<'_> {
            fn drop(&mut self) {
                self.0.attach_shared_slab_source(provider(b"no pending callback"));
            }
        }
        let (entered, callback_entered) = mpsc::channel();
        store.attach_shared_slab_source(Arc::new(SyncFromProvider { store: store.clone(), entered }));
        let detach = DetachProvider(&store);
        let clone = store.clone();
        let (sent, received) = mpsc::channel();
        let worker = std::thread::spawn(move || { let _ = sent.send(clone.ensure_slab_present(50_000)); });
        let entered = callback_entered.recv_timeout(Duration::from_secs(5));
        let refused = received.recv_timeout(Duration::from_secs(5));
        let unchanged = refused.is_ok().then(|| {
            (std::fs::read(&cursor).unwrap(), std::fs::read(&manifest).unwrap())
        });
        drop(held);
        drop(detach);
        worker.join().unwrap();
        entered.expect("fixture must execute the provider callback");
        refused.expect("callback tried to wait for the existing owned writer").unwrap();
        assert_eq!(unchanged.unwrap(), (cursor_before.clone(), manifest_before.clone()));
        assert_eq!(std::fs::read(cursor).unwrap(), cursor_before);
        assert_eq!(std::fs::read(manifest).unwrap(), manifest_before);
        assert_eq!(store.read(&address).unwrap(), b"owned bytes");
    }

    fn quarantined(store: &BlockStore) {
        store.install_slab(0, b"retired exact bytes").unwrap();
        store.install_slab(1, b"survivor exact bytes").unwrap();
        let report = store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
        assert_eq!(report.delayed_destroy_block_slab_ids, vec![0]);
    }

    fn paused_purge(store: &BlockStore) -> (mpsc::Receiver<()>, mpsc::Sender<()>, std::thread::JoinHandle<BlockStorePurgeDelayedDestroyReport>) {
        paused_purge_at(store, "before_unlink")
    }

    fn paused_purge_at(store: &BlockStore, phase: &'static str) -> (mpsc::Receiver<()>, mpsc::Sender<()>, std::thread::JoinHandle<BlockStorePurgeDelayedDestroyReport>) {
        let (entered, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let store = store.clone();
        let worker = std::thread::spawn(move || {
            HOOK.with(|slot| *slot.borrow_mut() = Some((phase, Box::new(move |id| {
                assert_eq!(id, 0);
                entered.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            store.purge_delayed_destroy_slabs_older_than(0).unwrap()
        });
        (ready, release, worker)
    }

    #[test]
    fn paused_purge_allows_unrelated_owned_append_and_selected_barrier() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        quarantined(&store);
        store.append_block_of_object_for_shard(42, b"seed", None, None, 0).unwrap();
        let (ready, release, purge) = paused_purge(&store);
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let peer = store.clone();
        let (done, completed) = mpsc::channel();
        let writing = std::thread::spawn(move || {
            let address = peer.append_block_of_object_for_shard(42, b"unrelated", None, None, 1).unwrap();
            peer.sync_relocation_destinations(42, [&address]).unwrap();
            done.send(address).unwrap();
        });
        let observed = completed.recv_timeout(Duration::from_secs(5));
        release.send(()).unwrap();
        let report = purge.join().unwrap();
        writing.join().unwrap();
        assert_eq!(report.purged_block_slab_ids, vec![0]);
        assert_eq!(store.read(&observed.expect("purge held shared catalog")).unwrap(), b"unrelated");
    }

    #[test]
    fn paused_purge_allows_peer_roll_and_preserves_its_manifest_on_reopen() {
        for phase in ["before_unlink", "before_purge_directory_sync"] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            quarantined(&store);
            let seed = store.append_block_of_object_for_shard(42, b"seed", None, None, 0).unwrap();
            let (ready, release, purge) = paused_purge_at(&store, phase);
            let entered = ready.recv_timeout(Duration::from_secs(5));
            let peer = store.clone();
            let (done, completed) = mpsc::channel();
            let writing = std::thread::spawn(move || {
                peer.roll_slab_for_shard(42).unwrap();
                let address = peer.append_block_of_object_for_shard(42, b"after roll", None, None, 1).unwrap();
                peer.sync_relocation_destinations(42, [&address]).unwrap();
                let _ = done.send(address);
            });
            let read_manifest = || slab_index::snapshot(root.path());
            let observed = completed.recv_timeout(Duration::from_secs(5));
            let before = observed.as_ref().ok().map(|_| read_manifest());
            let _ = release.send(());
            let report = purge.join().unwrap();
            writing.join().unwrap();
            entered.expect("purge must reach the actual I/O boundary");
            let address = observed.expect("peer roll and sync must finish while purge is parked");
            assert_ne!(seed.block_slab_id(), address.block_slab_id());
            assert_eq!(report.purged_block_slab_ids, vec![0]);
            let (before_manifest, before_namespace) = before.unwrap();
            let (after_manifest, after_namespace) = read_manifest();
            let id = address.block_slab_id();
            // The peer's row is shard 42's: it is in the shard's meta and never in the store's
            // manifest, which keeps only the peer's binding.
            assert!(before_manifest.slabs.iter().all(|row| row.block_slab_id != id));
            assert!(after_manifest.slabs.iter().all(|row| row.block_slab_id != id));
            let meta_row = store.shard_slab_catalog(42).into_iter().find(|row| row.block_slab_id == id)
                .expect("the peer roll's row is in its shard's meta");
            assert_eq!(meta_row.owner_shard_id, Some(42));
            let binding = after_namespace.current.get(&id).expect("peer root binding");
            assert_eq!(Some(binding), before_namespace.current.get(&id));
            let durable_namespace::Binding::Root { token } = binding else {
                panic!("peer slab must have a committed root");
            };
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let alias = std::fs::metadata(store.slab_file(id)).unwrap();
                let anchor = std::fs::metadata(durable_namespace::object(root.path(), id, token)).unwrap();
                assert_eq!((alias.dev(), alias.ino()), (anchor.dev(), anchor.ino()));
            }
            assert!(matches!(after_namespace.current.get(&1), Some(durable_namespace::Binding::Root { .. })));
            assert!(after_manifest.slabs.iter().any(|row| row.block_slab_id == 0
                && row.state == BlockStoreSlabState::Purged));
            assert_eq!(store.read(&address).unwrap(), b"after roll");
            assert_eq!(store.read_slab(1).unwrap(), b"survivor exact bytes");
            let reopened = store.reopen_adopting_for_test();
            assert_eq!(reopened.read(&address).unwrap(), b"after roll");
            assert_eq!(reopened.exported_slab_owner(address.block_slab_id()).unwrap(), Some(42));
            assert_eq!(reopened.read_slab(1).unwrap(), b"survivor exact bytes");
            assert!(reopened.delayed_destroy_slab_ids().unwrap().is_empty());
        }
    }

    #[test]
    fn pin_arrival_before_and_after_irreversible_never_publishes_deleted_bytes() {
        for phase in ["before_unlink", "after_irreversible"] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            quarantined(&store);
            let (ready, release, purge) = paused_purge_at(&store, phase);
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            if phase == "after_irreversible" {
                assert_ne!(store.slab_operations.owner(0).state.lock().unwrap().active, 0);
                assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![0]);
            }
            let retained = BlockStoreReadSnapshot::new(&store);
            let failed = store.capture_slab_read(0);
            assert!(matches!(failed, Err(BlockStoreError::SlabReadUnavailable { .. })));
            assert!(!retained.covers(0));
            assert!(!store.catalog().read_pins.contains_key(&0));
            release.send(()).unwrap();
            assert_eq!(purge.join().unwrap().purged_block_slab_ids, vec![0]);
            assert!(matches!(store.capture_slab_read(0), Err(BlockStoreError::SlabReadUnavailable { .. })));
            assert!(!store.catalog().read_pins.contains_key(&0));
        }
    }

    #[test]
    fn same_id_install_waits_and_stale_completion_cannot_retire_replacement() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"old").unwrap();
        store.install_slab(1, b"active").unwrap();
        let mut ticket = store.slab_operation(0).unwrap();
        ticket.advance(&store);
        let stale = ticket.completion();
        let installing = store.clone();
        let (done, completed) = mpsc::channel();
        let (attempt, attempted) = mpsc::channel();
        let install = std::thread::spawn(move || {
            HOOK.with(|slot| *slot.borrow_mut() = Some(("before_owner_wait", Box::new(move |id| {
                assert_eq!(id, 0);
                attempt.send(()).unwrap();
            }))));
            installing.install_slab(0, b"replacement").unwrap();
            done.send(()).unwrap();
        });
        attempted.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(completed.recv_timeout(Duration::from_millis(50)).is_err());
        // This succeeds while the installer waits on the physical owner.
        assert_eq!(store.current_block_slab_id(), 1);
        drop(ticket);
        completed.recv_timeout(Duration::from_secs(5)).unwrap();
        install.join().unwrap();
        assert!(!store.publish_slab_state(&stale, BlockStoreSlabState::Purged).unwrap());
        assert_eq!(store.read_slab(0).unwrap(), b"replacement");
        assert_eq!(store.slab_descriptors().iter().find(|slab| slab.block_slab_id == 0).unwrap().state,
            BlockStoreSlabState::Sealed);
    }

    #[test]
    fn failed_unlink_retries_without_publishing_an_empty_quarantine() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        quarantined(&store);
        ERROR.with(|slot| slot.set(Some("unlink")));
        let failed = store.purge_delayed_destroy_slabs_older_than(0);
        ERROR.with(|slot| slot.set(None));
        assert!(failed.is_err());
        assert!(!store.catalog().quarantine_known_empty);
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![0]);
        assert_eq!(store.purge_delayed_destroy_slabs_older_than(0).unwrap().purged_block_slab_ids, vec![0]);
        drop(store);
        let reopened = BlockStore::new(root.path());
        assert_eq!(reopened.read_slab(1).unwrap(), b"survivor exact bytes");
        assert!(!slab_path(root.path(), 0).exists());
    }

    #[test]
    fn failed_namespace_sync_keeps_memos_unknown_and_reopen_recovers_quarantine() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.install_slab(0, b"retired exact bytes").unwrap();
        store.install_slab(1, b"survivor exact bytes").unwrap();
        store.catalog().slabs.get_mut(&0).unwrap().updated_unix_ms = Some(1);
        ERROR.with(|slot| slot.set(Some("namespace_sync")));
        let failed = store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]);
        ERROR.with(|slot| slot.set(None));
        assert!(failed.is_err());
        assert!(!store.catalog().quarantine_known_empty);
        assert_eq!(store.catalog().delayed_destroy_earliest_unix_ms, None);
        store.retry_namespace_debt().unwrap();
        assert_eq!(store.read_slab(0).unwrap(), b"retired exact bytes");
        store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
        let held = store.purge_delayed_destroy_slabs_older_than(DELAYED_DESTROY_MIN_AGE_MS).unwrap();
        assert_eq!(held.retained_too_young_block_slab_ids, vec![0]);
        assert!(held.purged_block_slab_ids.is_empty());
        drop(store);
        let reopened = BlockStore::new(root.path());
        assert_eq!(reopened.read_slab(1).unwrap(), b"survivor exact bytes");
        assert_eq!(reopened.delayed_destroy_slab_ids().unwrap(), vec![0]);
        assert!(reopened.purge_delayed_destroy_slabs_older_than(DELAYED_DESTROY_MIN_AGE_MS).unwrap().purged_block_slab_ids.is_empty());
    }

    #[test]
    fn concurrent_owner_publication_cannot_certify_an_empty_scan_epoch() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        quarantined(&store);
        let (ready, release, purge) = paused_purge(&store);
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let address = store.append_block_of_object_for_shard(99, b"new owner", None, None, 0).unwrap();
        release.send(()).unwrap();
        purge.join().unwrap();
        assert!(!store.catalog().quarantine_known_empty);
        assert_eq!(store.read(&address).unwrap(), b"new owner");
    }

    #[test]
    fn same_id_historical_trash_cannot_restore_or_retire_newer_bytes() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        quarantined(&store);
        store.install_slab(0, b"new incarnation").unwrap();
        store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
        assert_eq!(store.delayed_destroy_slab_ids().unwrap(), vec![0, 0]);
        let restored = store.purge_delayed_destroy_slabs_checked(0, [0]).unwrap();
        assert_eq!(restored.restored_block_slab_ids, vec![0]);
        assert_eq!(store.read_slab(0).unwrap(), b"new incarnation");
        store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        assert_eq!(store.read_slab(0).unwrap(), b"new incarnation");
        assert_eq!(store.slab_descriptors().iter().find(|slab| slab.block_slab_id == 0).unwrap().state,
            BlockStoreSlabState::Sealed);
    }

    #[test]
    fn old_trash_cannot_materialize_or_retire_a_new_lazy_incarnation() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        quarantined(&store);
        store.install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
            block_slab_id: 0, physical_bytes: 99, logical_bytes: 99, ..Default::default()
        }]).unwrap();
        let retained = store.purge_delayed_destroy_slabs_checked(0, [0]).unwrap();
        assert!(retained.restored_block_slab_ids.is_empty());
        assert_eq!(retained.restore_blocked_block_slab_ids, vec![0]);
        assert!(!slab_path(root.path(), 0).exists());
        store.purge_delayed_destroy_slabs_older_than(0).unwrap();
        let slabs = store.slab_descriptors();
        let lazy = slabs.iter().find(|slab| slab.block_slab_id == 0).unwrap();
        assert_eq!(lazy.state, BlockStoreSlabState::Sealed);
        assert_eq!(lazy.physical_bytes, 99);
    }

    #[test]
    fn restart_uses_durable_binding_between_multiple_historical_incarnations() {
        let root = tempfile::tempdir().unwrap();
        {
            let store = BlockStore::new(root.path());
            quarantined(&store);
            store.install_slab(0, b"new incarnation").unwrap();
            store.gc_slabs_before_with_live_refs_delayed_destroy(1, [1]).unwrap();
        }
        let reopened = BlockStore::new(root.path());
        let held = reopened.purge_delayed_destroy_slabs_checked(0, [0]).unwrap();
        assert_eq!(held.restored_block_slab_ids, vec![0]);
        assert!(held.purged_block_slab_ids.is_empty());
        assert_eq!(reopened.delayed_destroy_slab_ids().unwrap(), vec![0]);
        assert_eq!(reopened.read_slab(0).unwrap(), b"new incarnation");
    }

    #[test]
    fn replacement_timestamp_cannot_certify_historical_trash_arrival() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        quarantined(&store);
        store.install_slab(0, b"new incarnation").unwrap();
        let held = store.purge_delayed_destroy_slabs_older_than(u64::MAX).unwrap();
        assert_eq!(held.retained_too_young_block_slab_ids, vec![0]);
        assert!(store.catalog().delayed_destroy_earliest_unix_ms.is_some());
        assert!(!store.catalog().quarantine_known_empty);
    }

    #[test]
    fn distinct_unknown_observer_misses_do_not_allocate_namespace_owners() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        assert!(!store.has_shared_slab_source());
        let owners = store.slab_operations.owners.lock().unwrap().len();
        let descriptors = store.catalog().slabs.len();
        for id in 10_000..10_256 {
            assert!(!slab_path(root.path(), id).exists());
            assert!(matches!(store.capture_slab_read(id),
                Err(BlockStoreError::SlabReadUnavailable { .. })));
            assert!(matches!(store.read_slab_for_transfer(id),
                Err(BlockStoreError::SlabReadUnavailable { .. })));
            assert!(store.read_slab(id).is_err());
            assert_eq!(store.slab_operations.owners.lock().unwrap().len(), owners);
            let inner = store.catalog();
            assert_eq!(inner.slabs.len(), descriptors);
            assert!(inner.read_pins.is_empty());
        }
        let nonregular = 20_000;
        std::fs::create_dir(slab_path(root.path(), nonregular)).unwrap();
        assert!(matches!(store.capture_slab_read(nonregular),
            Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert_eq!(store.slab_operations.owners.lock().unwrap().len(), owners);
    }

    #[test]
    fn unknown_observer_misses_do_not_wait_for_an_unrelated_ticket() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let held = store.slab_operation(store.current_block_slab_id()).unwrap();
        let observer = store.clone();
        let (done, completed) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            done.send(matches!(observer.capture_slab_read(10_000),
                Err(BlockStoreError::SlabReadUnavailable { .. }))).unwrap();
        });
        let result = completed.recv_timeout(Duration::from_secs(5));
        drop(held);
        worker.join().unwrap();
        assert!(result.expect("unknown observer waited for an unrelated ticket"));
    }

    #[test]
    fn current_and_preexisting_legacy_roots_keep_authority_but_running_aliases_do_not() {
        let root = tempfile::tempdir().unwrap();
        let id = 30_000;
        let preexisting = slab_path(root.path(), id);
        assert!(!durable_namespace::marker(root.path()).exists());
        std::fs::write(&preexisting, b"uncatalogued root bytes").unwrap();
        std::fs::write(slab_path(root.path(), id + 1), []).unwrap();
        let store = BlockStore::new(root.path());
        assert!(!durable_namespace::marker(root.path()).exists());
        assert!(matches!(
            store.catalog().namespace.current.get(&id),
            Some(durable_namespace::Binding::Root { .. })
        ));
        let current = store.append(b"legacy payload").unwrap();
        assert_eq!(current.block_slab_id(), store.current_block_slab_id());
        let owned = store.append_block_of_object_for_shard(42, b"owned payload", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        assert!(store.catalog().slabs.protected(owned.block_slab_id()));
        for address in [&current, &owned] {
            let id = address.block_slab_id();
            let owner = store.slab_operations.owner(id);
            let mut retained = BlockStoreReadSnapshot::new(&store);
            retained.pin(store.capture_slab_read(id).unwrap()).unwrap();
            assert_eq!(store.read_slab_for_transfer_retained(&retained, id).unwrap().0,
                store.read_slab(id).unwrap());
            drop(retained);
            assert!(Arc::ptr_eq(&owner, &store.slab_operations.owner(id)));
        }
        assert_eq!(store.read(&current).unwrap(), b"legacy payload");
        assert_eq!(store.read(&owned).unwrap(), b"owned payload");

        let mut retained = BlockStoreReadSnapshot::new(&store);
        retained.pin(store.capture_slab_read(id).unwrap()).unwrap();
        let owner = store.slab_operations.owner(id);
        assert_eq!(store.read_slab_for_transfer_retained(&retained, id).unwrap(),
            (b"uncatalogued root bytes".to_vec(), None));
        assert!(store.install_slab(id, b"replacement root bytes").is_err());
        drop(retained);
        store.install_slab(id, b"replacement root bytes").unwrap();
        assert!(Arc::ptr_eq(&owner, &store.slab_operations.owner(id)));
        assert_eq!(store.read_slab_for_transfer(id).unwrap().0, b"replacement root bytes");

        let running_id = 60_000;
        let running = slab_path(root.path(), running_id);
        std::fs::write(&running, b"unqualified running alias").unwrap();
        assert!(!store.catalog().namespace.current.contains_key(&running_id));
        assert!(!store.slab_operations.owners.lock().unwrap().contains_key(&running_id));
        assert!(store.capture_slab_read(running_id).is_err());
        assert!(store.read_slab_for_transfer(running_id).is_err());
        assert!(!store.catalog().read_pins.contains_key(&running_id));
        assert_eq!(std::fs::read(&running).unwrap(), b"unqualified running alias");
    }

    #[test]
    fn an_unfetched_lazy_slab_is_reported_owned_and_never_picked_for_reclaim() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = 40_000;
        store.install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
            block_slab_id: id, physical_bytes: 4096, logical_bytes: 4096, owner_shard_id: Some(7),
            ..Default::default()
        }]).unwrap();
        assert!(!slab_path(root.path(), id).exists(), "the slab must not be fetched for this test");
        let listed = store.slab_descriptors().into_iter().find(|slab| slab.block_slab_id == id)
            .expect("the lazy slab is listed");
        assert_eq!(listed.state, BlockStoreSlabState::Sealed);
        assert_eq!(listed.owner_shard_id, Some(7), "an imported slab is reported as the importing shard's");
        // Nothing that selects slabs reads that attribution before the fetch.
        assert!(
            !store.shard_slab_ids(7).contains(&id),
            "an unfetched lazy slab entered the shard's owned set: {:?}", store.shard_slab_ids(7)
        );
        let pick = store.pick_reclaim_victim(7, 10_000);
        assert_eq!(pick.victim, None, "an unfetched lazy slab was picked for reclaim: {pick:?}");
        assert_eq!(pick.gate.logical_bytes, 0, "an unfetched lazy slab was counted in the shard's gate: {pick:?}");
    }

    #[test]
    fn a_lazy_slab_joins_the_shards_owned_set_once_it_is_fetched() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (address, bytes) = owned_source_bytes(root.path(), 7, b"fetched payload");
        let id = address.block_slab_id();
        store.install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
            block_slab_id: id, physical_bytes: bytes.len() as u64, logical_bytes: bytes.len() as u64,
            owner_shard_id: Some(7), ..Default::default()
        }]).unwrap();
        assert!(!store.shard_slab_ids(7).contains(&id), "an unfetched lazy slab is not yet the shard's own");
        store.attach_shared_slab_source(Arc::new(TestProvider {
            bytes, owner: Some(7), ready: None, release: None,
        }));
        store.ensure_slab_present(id).unwrap();
        assert!(
            store.shard_slab_ids(7).contains(&id),
            "a fetched lazy slab must join the shard's owned set, or lazy restore exempts it from reclaim for good: {:?}",
            store.shard_slab_ids(7)
        );
        let listed = store.slab_descriptors().into_iter().find(|slab| slab.block_slab_id == id).unwrap();
        assert_eq!(listed.owner_shard_id, Some(7));
    }

    #[test]
    fn a_known_lazy_descriptor_still_attempts_checked_capture_without_fetching() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = 40_000;
        store.install_lazy_checkpoint_slabs(&[LazyCheckpointSlab {
            block_slab_id: id, physical_bytes: 123, logical_bytes: 99, ..Default::default()
        }]).unwrap();
        assert!(!slab_path(root.path(), id).exists());
        assert!(!store.has_shared_slab_source());
        assert_eq!(store.catalog().slabs.get(&id).unwrap().state, BlockStoreSlabState::Sealed);
        let owner = store.slab_operations.owner(id);
        // A capture is a read guard and never waits for the slab's owner, so it is refused at
        // once: the slab has no published root incarnation to read.
        let result = store.capture_slab_read(id);
        assert!(matches!(result, Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert!(Arc::ptr_eq(&owner, &store.slab_operations.owner(id)));
        assert!(store.catalog().read_pins.is_empty());
        assert_eq!(store.stats().shared_slab_fetches, 0);
        assert!(!slab_path(root.path(), id).exists());
    }

    #[test]
    fn a_waiting_capture_cannot_certify_a_racing_failed_replacement() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = 50_000;
        store.install_slab(id, b"old root bytes").unwrap();
        store.install_slab(id + 1, b"current cursor bytes").unwrap();
        assert_ne!(store.current_block_slab_id(), id);
        assert!(matches!(store.catalog().namespace.current.get(&id),
            Some(durable_namespace::Binding::Root { .. })));
        // A capture never waits for the slab's owner, so the failed replacement runs first and the
        // capture that follows meets its uncertain outcome and must be refused, not certified.
        ERROR.with(|slot| slot.set(Some("install_directory_sync")));
        let replacement = store.install_slab(id, b"replacement root bytes");
        ERROR.with(|slot| slot.set(None));
        let bytes = std::fs::read(slab_path(root.path(), id));
        let result = store.capture_slab_read(id);
        assert!(replacement.is_err());
        assert_eq!(bytes.unwrap(), b"replacement root bytes");
        assert!(matches!(result, Err(BlockStoreError::SlabReadUnavailable { .. })));
        assert!(store.catalog().read_pins.is_empty());
        store.install_slab(id, b"replacement root bytes").unwrap();
        assert_eq!(store.read_slab_for_transfer(id).unwrap().0, b"replacement root bytes");
    }
}
