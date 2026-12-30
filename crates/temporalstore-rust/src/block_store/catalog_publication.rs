// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::ops::{Deref, DerefMut};
use std::sync::MutexGuard;

#[derive(Debug, Default)]
pub(super) struct ManifestPublisher {
    // Physical manifest durability alone cannot satisfy a waiting publisher.
    completed_generation: u64,
    /// Each shard's owned slab list as last recorded in its index-log meta. Changed only under the
    /// publisher lock, so records reach the meta in the order their snapshots were taken.
    recorded: std::collections::BTreeMap<u64, Vec<crate::index_log::SlabCatalogEntry>>,
    deferred_snapshot_catalogs: std::collections::BTreeSet<u64>,
}

impl ManifestPublisher {
    pub(super) fn defer_snapshot_catalog(&mut self, shard: u64) {
        self.deferred_snapshot_catalogs.insert(shard);
    }

    pub(super) fn snapshot_catalog_is_deferred(&self, shard: u64) -> bool {
        self.deferred_snapshot_catalogs.contains(&shard)
    }

    pub(super) fn finish_snapshot_catalog(&mut self, shard: u64) {
        self.deferred_snapshot_catalogs.remove(&shard);
    }

    pub(super) fn recorded_shards(&self) -> Vec<u64> {
        self.recorded.keys().copied().collect()
    }

    pub(super) fn recorded_for(&self, shard: u64) -> Option<&Vec<crate::index_log::SlabCatalogEntry>> {
        self.recorded.get(&shard)
    }

    pub(super) fn note_recorded(&mut self, shard: u64, slabs: Vec<crate::index_log::SlabCatalogEntry>) {
        self.recorded.insert(shard, slabs);
    }

    /// Forgets what was recorded for `shard`, so a later publication records nothing for it
    /// until it has rows again; an empty list would overwrite the shard's meta.
    pub(super) fn forget(&mut self, shard: u64) {
        self.recorded.remove(&shard);
    }
}

pub(super) struct CatalogGuard<'a> {
    store: &'a BlockStore,
    guard: Option<MutexGuard<'a, BlockStoreInner>>,
}

impl Deref for CatalogGuard<'_> {
    type Target = BlockStoreInner;
    fn deref(&self) -> &Self::Target { self.guard.as_deref().expect("catalog guard suspended") }
}

impl DerefMut for CatalogGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.as_deref_mut().expect("catalog guard suspended")
    }
}

impl<'a> CatalogGuard<'a> {
    fn resume(&mut self) {
        self.guard = Some(self.store.inner.lock().expect("block store lock poisoned"));
    }

    pub(super) fn store(&self) -> &'a BlockStore { self.store }

    pub(super) fn unlocked<R>(&mut self, action: impl FnOnce() -> Result<R, BlockStoreError>) -> Result<R, BlockStoreError> {
        drop(self.guard.take());
        let result = action();
        self.resume();
        result
    }

    pub(super) fn persist_slab_manifest_counted(&mut self) -> Result<(), BlockStoreError> {
        let required = self.manifest_requested.checked_add(1).expect("slab publication generation exhausted");
        self.manifest_requested = required;
        drop(self.guard.take());
        #[cfg(test)]
        publication_hook("before_publisher");
        let owner = self.store.manifest_publisher.clone();
        let mut publisher = owner.lock().expect("slab manifest publisher poisoned");
        self.resume();
        if publisher.completed_generation >= required {
            self.store.manifest_owner.check(&self.root)?;
            return Ok(());
        }
        // Capture only after acquiring the publisher. A delayed request cannot
        // publish a snapshot prepared before a newer publisher completed.
        let generation = self.manifest_requested;
        let snapshot = self.slabs.snapshot();
        let namespace = self.namespace.clone();
        drop(self.guard.take());
        #[cfg(test)]
        publication_hook("captured");
        let mut stats = BlockStoreStats::default();
        // A block root can change independently of its Index root. Never
        // acknowledge that mount's generation on a replacement, even when
        // the Index update itself has already completed.
        let check = || self.store.manifest_owner.check(&self.store.read_view.root);
        let result = check().map_err(BlockStoreError::from).and_then(|_| {
            self.store.physical_index.publish(&snapshot, &namespace, &mut stats)?;
            #[cfg(test)]
            publication_hook("after_physical_index");
            check()?;
            Ok(())
        });
        // Every change to a shard's owned slabs reaches that shard's index-log meta, with no
        // block store lock held.
        let recorded = if result.is_ok() {
            self.store.record_changed_shards(&mut publisher, &snapshot)
        } else {
            Ok(())
        };
        self.resume();
        if result.is_ok() {
            self.stats.slab_manifest_writes = self.stats.slab_manifest_writes
                .saturating_add(stats.slab_manifest_writes);
        }
        result?;
        recorded?;
        self.store.manifest_owner.check(&self.root)?;
        // The public sync retry reads this watermark without taking the publisher lock.
        // A manifest write that failed its Index acknowledgement must still be retried.
        self.manifest_committed = self.manifest_committed.max(generation);
        publisher.completed_generation = generation;
        Ok(())
    }
}

impl BlockStore {
    pub(super) fn catalog(&self) -> CatalogGuard<'_> {
        CatalogGuard { store: self, guard: Some(self.inner.lock().expect("block store lock poisoned")) }
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static PUBLICATION_HOOK: std::cell::RefCell<Option<(&'static str, Box<dyn FnOnce()>)>> = const { std::cell::RefCell::new(None) };
    pub(super) static PUBLICATION_ERROR: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn publication_hook(phase: &'static str) {
    PUBLICATION_HOOK.with(|slot| {
        let hook = {
            let mut slot = slot.borrow_mut();
            if slot.as_ref().is_some_and(|(expected, _)| *expected == phase) {
                slot.take().map(|(_, hook)| hook)
            } else { None }
        };
        if let Some(hook) = hook { hook(); }
    });
}

#[cfg(test)]
pub(super) fn publication_error(phase: &'static str) -> std::io::Result<()> {
    PUBLICATION_ERROR.with(|slot| {
        if slot.get() == Some(phase) {
            Err(std::io::Error::other(format!("injected slab manifest {phase} failure")))
        } else { Ok(()) }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn snapshot_defers_only_its_catalog_until_the_sink_acknowledges_it() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let published = Arc::new(Mutex::new(Vec::new()));
        let refuse = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let journal = Arc::clone(&published);
        let reject = Arc::clone(&refuse);
        store.set_slab_meta_sink(move |shard, rows| {
            if shard == 7 && reject.load(std::sync::atomic::Ordering::Relaxed) {
                return Err("injected index publication refusal".into());
            }
            journal.lock().unwrap().push((shard, rows.len()));
            Ok(())
        });
        store.defer_snapshot_slab_catalog(7);
        let selected = store.append_block_of_object_for_shard(7, b"selected", None, None, 0).unwrap();
        let peer = store.append_block_of_object_for_shard(8, b"peer", None, None, 0).unwrap();
        store.catalog().persist_slab_manifest_counted().unwrap();
        store.record_shard_slabs(7).unwrap();
        {
            let recorded = published.lock().unwrap();
            assert!(recorded.iter().any(|&(id, count)| id == 8 && count > 0));
            assert!(recorded.iter().all(|&(id, _)| id == 8));
        }
        let error = store.publish_snapshot_slab_catalog(7).unwrap_err();
        assert!(error.to_string().contains("injected index publication refusal"));
        store.catalog().persist_slab_manifest_counted().unwrap();
        assert!(store.manifest_publisher.lock().unwrap().recorded_for(7).is_none());
        refuse.store(false, std::sync::atomic::Ordering::Relaxed);
        store.publish_snapshot_slab_catalog(7).unwrap();
        store.catalog().persist_slab_manifest_counted().unwrap();
        {
            let recorded = published.lock().unwrap();
            assert_eq!(recorded.iter().filter(|&&(id, _)| id == 7).count(), 1);
            assert!(recorded.iter().any(|&(id, count)| id == 7 && count > 0));
        }
        assert_eq!(store.read(&selected).unwrap(), b"selected");
        assert_eq!(store.read(&peer).unwrap(), b"peer");
    }

    #[test]
    fn captured_manifest_does_not_block_unrelated_owned_append_and_selected_barrier() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        store.append_block_of_object_for_shard(42, b"seed", None, None, 0).unwrap();
        let (paused, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let publishing = store.clone();
        let publisher = std::thread::spawn(move || {
            PUBLICATION_HOOK.with(|slot| *slot.borrow_mut() = Some(("captured", Box::new(move || {
                paused.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            publishing.catalog().persist_slab_manifest_counted().unwrap();
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let peer = store.clone();
        let (done, completed) = mpsc::channel();
        let writing = std::thread::spawn(move || {
            let address = peer.append_block_of_object_for_shard(42, b"peer", None, None, 1).unwrap();
            peer.sync_relocation_destinations(42, [&address]).unwrap();
            done.send(address).unwrap();
        });
        let observed = completed.recv_timeout(Duration::from_secs(5));
        release.send(()).unwrap();
        publisher.join().unwrap();
        writing.join().unwrap();
        let address = observed.expect("publication I/O held the shared catalog");
        assert_eq!(store.read(&address).unwrap(), b"peer");
    }

    #[test]
    fn delayed_request_cannot_replace_a_newer_catalog_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let (paused, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let delayed = store.clone();
        let older = std::thread::spawn(move || {
            PUBLICATION_HOOK.with(|slot| *slot.borrow_mut() = Some(("before_publisher", Box::new(move || {
                paused.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            delayed.catalog().persist_slab_manifest_counted().unwrap();
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        {
            let mut inner = store.catalog();
            let id = inner.block_slab_id;
            inner.slabs.get_mut(&id).unwrap().logical_bytes = 991;
            inner.persist_slab_manifest_counted().unwrap();
        }
        release.send(()).unwrap();
        older.join().unwrap();
        let mut tally = BlockStoreReadTally::start();
        let durable = load_slab_manifest_at(root.path(), &mut tally).unwrap();
        assert_eq!(durable.get(&store.current_block_slab_id()).unwrap().logical_bytes, 991);
        let inner = store.catalog();
        assert_eq!(inner.manifest_committed, inner.manifest_requested);
    }

    #[test]
    fn a_coalesced_catalog_request_retries_an_unacknowledged_index() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = tempfile::tempdir().unwrap();
        let logs = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = store.append_block_of_object_for_shard(7, b"selected", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let index = crate::index_log::LocalIndexLogStore::new(logs.path());
        let sink = index.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink_attempts = Arc::clone(&attempts);
        store.set_slab_meta_sink(move |shard, rows| {
            assert_eq!(shard, 7);
            if sink_attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err("injected Index acknowledgement failure".into());
            }
            sink.set_slabs(shard, rows).map(|_| ()).map_err(|error| format!("{error:?}"))
        });

        let (paused, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let delayed = store.clone();
        let older = std::thread::spawn(move || {
            PUBLICATION_HOOK.with(|slot| *slot.borrow_mut() = Some(("before_publisher", Box::new(move || {
                paused.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(15)).unwrap();
            }))));
            delayed.catalog().persist_slab_manifest_counted()
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let failure = store.catalog().persist_slab_manifest_counted().unwrap_err();
        assert!(failure.to_string().contains("injected Index acknowledgement failure"));
        assert!(index.latest_slab_catalog(7).unwrap().is_none());
        {
            let inner = store.catalog();
            assert!(inner.manifest_committed < inner.manifest_requested);
        }
        release.send(()).unwrap();
        older.join().unwrap().unwrap();
        assert_eq!(attempts.load(Ordering::Relaxed), 2);
        drop(store);
        drop(index);

        let index = crate::index_log::LocalIndexLogStore::new(logs.path());
        let catalog = index.latest_slab_catalog(7).unwrap().unwrap();
        assert!(catalog.slabs.iter().any(|row| row.block_slab_id == address.block_slab_id()
            && row.owner_shard_id == Some(7)));
        let reopened = BlockStore::new(root.path());
        reopened.adopt_shard_slabs(7, &catalog.slabs).unwrap();
        assert_eq!(reopened.read(&address).unwrap(), b"selected");
    }

    #[test]
    fn public_sync_retries_a_manifest_with_an_unacknowledged_index() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = tempfile::tempdir().unwrap();
        let logs = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let address = store.append_block_of_object_for_shard(7, b"selected", None, None, 0).unwrap();
        store.sync_durable().unwrap();
        let index = crate::index_log::LocalIndexLogStore::new(logs.path());
        let sink = index.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let sink_attempts = Arc::clone(&attempts);
        store.set_slab_meta_sink(move |shard, rows| {
            assert_eq!(shard, 7);
            if sink_attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err("injected Index acknowledgement failure".into());
            }
            sink.set_slabs(shard, rows).map(|_| ()).map_err(|error| format!("{error:?}"))
        });

        let failure = store.catalog().persist_slab_manifest_counted().unwrap_err();
        assert!(failure.to_string().contains("injected Index acknowledgement failure"));
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        assert!(index.latest_slab_catalog(7).unwrap().is_none());
        assert!(!store.catalog().relaxed_dirty, "no legacy data writes to force publication");

        store.sync_durable().unwrap();
        assert_eq!(attempts.load(Ordering::Relaxed), 2, "sync must settle the pending catalog");
        store.sync_durable().unwrap();
        assert_eq!(attempts.load(Ordering::Relaxed), 2, "a completed generation is not republished");
        {
            let inner = store.catalog();
            assert_eq!(inner.manifest_committed, inner.manifest_requested);
        }
        drop(store);
        drop(index);

        let index = crate::index_log::LocalIndexLogStore::new(logs.path());
        let catalog = index.latest_slab_catalog(7).unwrap().unwrap();
        assert!(catalog.slabs.iter().any(|row| row.block_slab_id == address.block_slab_id()
            && row.owner_shard_id == Some(7)));
        let reopened = BlockStore::new(root.path());
        reopened.adopt_shard_slabs(7, &catalog.slabs).unwrap();
        assert_eq!(reopened.read(&address).unwrap(), b"selected");
    }

    #[test]
    fn failed_manifest_sync_keeps_debt_and_full_barrier_retries_before_reopen() {
        for phase in ["temp_sync", "directory_sync"] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            let address = store.append_block_of_object_for_shard(42, b"durable payload", None, None, 0).unwrap();
            PUBLICATION_ERROR.with(|slot| slot.set(Some(phase)));
            let failed = store.catalog().persist_slab_manifest_counted();
            PUBLICATION_ERROR.with(|slot| slot.set(None));
            assert!(failed.is_err());
            {
                let inner = store.catalog();
                assert!(inner.manifest_requested > inner.manifest_committed);
            }
            store.sync_durable().unwrap();
            {
                let inner = store.catalog();
                assert_eq!(inner.manifest_committed, inner.manifest_requested);
            }
            let reopened = store.reopen_adopting_for_test();
            assert_eq!(reopened.read(&address).unwrap(), b"durable payload");
        }
    }
}
