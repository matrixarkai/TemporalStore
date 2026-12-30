// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::index_log::{CatalogIndexGc, IndexPrefixCut};
use crate::types::ShardId;

static NEXT_PUBLICATION_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct PublicationState {
    identity: u64,
    revision: AtomicU64,
    last_dump_time_ms: AtomicU64,
    closing: AtomicBool,
    active: Mutex<ActivePublication>,
}

#[derive(Debug)]
struct ActivePublication {
    open: bool,
    catalog_prefix: Option<Arc<CatalogIndexGc>>,
    periodic_prefix_cut: Option<IndexPrefixCut>,
}

pub(super) struct PublishedCatalogPrefix {
    state: Arc<PublicationState>,
    revision: u64,
    pub(super) authority: Arc<CatalogIndexGc>,
    pub(super) periodic_cut: Option<IndexPrefixCut>,
}

/// Declare before a publication guard, so unwind also unlocks before FD teardown.
struct RetiredPrefix {
    value: Option<Arc<CatalogIndexGc>>,
    cancel: bool,
}

impl Default for RetiredPrefix {
    fn default() -> Self { Self { value: None, cancel: true } }
}

impl Drop for RetiredPrefix {
    fn drop(&mut self) {
        if self.cancel {
            if let Some(prefix) = &self.value { prefix.cancel_active_validation(); }
        }
    }
}

impl PublicationState {
    fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    fn advance(&self) -> io::Result<()> {
        let revision = self
            .revision
            .load(Ordering::Relaxed)
            .checked_add(1)
            .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "checkpoint revision exhausted"))?;
        self.revision.store(revision, Ordering::Release);
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct CheckpointPublication {
    shard_id: ShardId,
    state: Arc<PublicationState>,
    revision: u64,
    published_successfully: AtomicBool,
}

impl CheckpointPublication {
    /// Only after successful publish, while holding the captured shard owner's write guard.
    /// Every directory detachment closes its old state first. This does not bind an ID-only
    /// caller to an owner. Later publications do not revoke an unchanged bucket's coverage.
    pub(super) fn is_completed_for_captured_owner(&self) -> bool {
        self.published_successfully.load(Ordering::Acquire) && !self.state.is_closing()
    }

    pub(super) fn allocate_dump_time_ms(&self, now_ms: u64, persisted_ms: u64) -> io::Result<u64> {
        let exhausted = || io::Error::new(io::ErrorKind::Other, "checkpoint timestamp exhausted");
        let minimum = persisted_ms.checked_add(1).ok_or_else(exhausted)?.max(now_ms);
        let previous = self.state.last_dump_time_ms.fetch_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |previous| previous.checked_add(1).map(|next| next.max(minimum)),
        ).map_err(|_| exhausted())?;
        Ok((previous + 1).max(minimum))
    }
}

#[derive(Debug, Default)]
pub(super) struct CheckpointPublications {
    states: Mutex<HashMap<ShardId, Arc<PublicationState>>>,
}

pub(super) struct ClosingPublication {
    shard_id: ShardId,
    state: Arc<PublicationState>,
}

pub(super) struct DrainedPublication(ClosingPublication);

impl DrainedPublication {
    pub(super) fn shard_id(&self) -> ShardId {
        self.0.shard_id
    }
}

impl ClosingPublication {
    /// Wait outside the engine shard guards. The returned token holds no mutex.
    pub(super) fn drain(self) -> DrainedPublication {
        let mut retired = RetiredPrefix::default();
        {
            let mut active = self.state.active.lock().expect("checkpoint publication lock poisoned");
            active.open = false;
            active.periodic_prefix_cut = None;
            retired.value = active.catalog_prefix.take();
        }
        drop(retired);
        DrainedPublication(self)
    }
}

impl CheckpointPublications {
    fn state(&self, shard_id: ShardId) -> Arc<PublicationState> {
        self.states
            .lock()
            .expect("checkpoint map lock poisoned")
            .entry(shard_id)
            .or_insert_with(|| {
                Arc::new(PublicationState {
                    identity: NEXT_PUBLICATION_ID.fetch_update(Ordering::AcqRel, Ordering::Acquire,
                        |id| id.checked_add(1)).expect("checkpoint identity exhausted"),
                    revision: AtomicU64::new(0),
                    last_dump_time_ms: AtomicU64::new(0),
                    closing: AtomicBool::new(false),
                    active: Mutex::new(ActivePublication { open: true, catalog_prefix: None, periodic_prefix_cut: None }),
                })
            })
            .clone()
    }

    #[cfg(test)]
    pub(super) fn active_publication_is_locked_for_test(&self, shard_id: ShardId) -> bool {
        let state = self.state(shard_id);
        let result = match state.active.try_lock() {
            Ok(_) => false,
            Err(std::sync::TryLockError::WouldBlock) => true,
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("publication lock poisoned"),
        };
        result
    }

    pub(super) fn capture(&self, shard_id: ShardId) -> CheckpointPublication {
        let state = self.state(shard_id);
        // Captures run under the shard guard; never wait there for publication I/O.
        let revision = state.revision.load(Ordering::Acquire);
        CheckpointPublication {
            shard_id,
            state,
            revision,
            published_successfully: AtomicBool::new(false),
        }
    }

    pub(super) fn publish<T>(
        &self,
        captured: &CheckpointPublication,
        write: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<Option<T>> {
        self.publish_with_catalog_prefix(captured, || write().map(|value| (value, None)))
    }

    /// The completing dump appended its bucket records before reaching this site.
    /// Bind its actual durable frontier append to that same still-current owner.
    /// A superseded caller may still record its conservative frontier through
    /// the legacy path, but cannot register retirement authority here.
    pub(super) fn publish_dump_frontier<T>(
        &self, completed: &CheckpointPublication,
        write: impl FnOnce() -> io::Result<(T, Option<CatalogIndexGc>)>,
    ) -> io::Result<Option<(T, CheckpointPublication)>> {
        self.publish_dump_frontier_if_prepared(completed, |begin| {
            begin()?;
            write().map(Some)
        })
    }

    /// A preflight may decline while the original publication is still current.
    /// Once it begins changing the durable frontier, errors invalidate its predecessors.
    pub(super) fn publish_dump_frontier_if_prepared<T>(
        &self,
        completed: &CheckpointPublication,
        write: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> io::Result<Option<(T, Option<CatalogIndexGc>)>>,
    ) -> io::Result<Option<(T, CheckpointPublication)>> {
        if !completed.is_completed_for_captured_owner() { return Ok(None); }
        let Some(revision) = completed.revision.checked_add(1) else {
            return Err(io::Error::other("checkpoint revision exhausted"));
        };
        let next = CheckpointPublication {
            shard_id: completed.shard_id, state: Arc::clone(&completed.state), revision,
            published_successfully: AtomicBool::new(false),
        };
        let result = self.publish_with_catalog_prefix_if_prepared(&next, write)?;
        Ok(result.map(|value| (value, next)))
    }

    /// This caller publishes no base/manifest namespace change. Keep the
    /// previous recovery root only on success; failed capture still revokes it.
    pub(super) fn publish_dump_capture<T>(
        &self, captured: &CheckpointPublication, write: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<Option<T>> {
        let current = self.states.lock().expect("checkpoint map lock poisoned")
            .get(&captured.shard_id).cloned();
        if !current.as_ref().is_some_and(|state| Arc::ptr_eq(state, &captured.state)) {
            return Ok(None);
        }
        let mut retired = RetiredPrefix::default();
        let mut active = captured.state.active.lock().expect("checkpoint publication lock poisoned");
        if !active.open || captured.state.is_closing()
            || captured.state.revision.load(Ordering::Acquire) != captured.revision {
            return Ok(None);
        }
        captured.state.advance()?;
        retired.value = active.catalog_prefix.take();
        let previous_cut = active.periodic_prefix_cut.take();
        let result = write().map(|value| {
            active.catalog_prefix = retired.value.take();
            active.periodic_prefix_cut = previous_cut;
            captured.published_successfully.store(true, Ordering::Release);
            Some(value)
        });
        drop(active);
        drop(retired);
        result
    }

    pub(super) fn publish_with_catalog_prefix<T>(
        &self,
        captured: &CheckpointPublication,
        write: impl FnOnce() -> io::Result<(T, Option<CatalogIndexGc>)>,
    ) -> io::Result<Option<T>> {
        self.publish_with_catalog_prefix_if_prepared(captured, |begin| {
            begin()?;
            write().map(Some)
        })
    }

    fn publish_with_catalog_prefix_if_prepared<T>(
        &self,
        captured: &CheckpointPublication,
        write: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> io::Result<Option<(T, Option<CatalogIndexGc>)>>,
    ) -> io::Result<Option<T>> {
        let current = self
            .states
            .lock()
            .expect("checkpoint map lock poisoned")
            .get(&captured.shard_id)
            .cloned();
        if !current
            .as_ref()
            .is_some_and(|state| Arc::ptr_eq(state, &captured.state))
        {
            return Ok(None);
        }
        let mut previous_prefix = RetiredPrefix::default();
        let mut active = captured
            .state
            .active
            .lock()
            .expect("checkpoint publication lock poisoned");
        if !active.open || captured.state.is_closing() || captured.state.revision.load(Ordering::Acquire) != captured.revision {
            return Ok(None);
        }
        let mut started = false;
        let mut previous_cut = None;
        let result = write(&mut || {
            assert!(!started, "checkpoint publication began twice");
            // An error may follow a successful rename or append. Invalidate before I/O.
            captured.state.advance()?;
            started = true;
            previous_prefix.value = active.catalog_prefix.take();
            previous_cut = active.periodic_prefix_cut.take();
            Ok(())
        }).map(|publication| {
            assert_eq!(started, publication.is_some(), "checkpoint publication result disagrees with its start");
            publication.map(|(value, prefix)| {
                if let Some(mut prefix) = prefix {
                    prefix.continue_manifest_scan_from(previous_prefix.value.as_deref());
                    previous_prefix.cancel = !previous_prefix.value.as_ref()
                        .is_some_and(|previous| prefix.shares_active_validation(previous));
                    if !previous_prefix.cancel { active.periodic_prefix_cut = previous_cut; }
                    active.catalog_prefix = Some(Arc::new(prefix));
                }
                captured.published_successfully.store(true, Ordering::Release);
                value
            })
        });
        drop(active);
        drop(previous_prefix);
        result
    }

    pub(super) fn publish_current<T>(
        &self,
        shard_id: ShardId,
        write: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        let publication = self.state(shard_id);
        let mut retired = RetiredPrefix::default();
        let mut active = publication
            .active
            .lock()
            .expect("checkpoint publication lock poisoned");
        if !active.open || publication.is_closing() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "checkpoint generation is closed",
            ));
        }
        publication.advance()?;
        retired.value = active.catalog_prefix.take();
        active.periodic_prefix_cut = None;
        let result = write();
        drop(active);
        drop(retired);
        result
    }

    pub(super) fn remember_catalog_prefix(
        &self,
        completed: &CheckpointPublication,
        authority: CatalogIndexGc,
    ) -> Option<PublishedCatalogPrefix> {
        let revision = completed.revision.checked_add(1)?;
        let mut retired = RetiredPrefix::default();
        let mut active = completed.state.active.lock().expect("checkpoint publication lock poisoned");
        if !active.open || !completed.is_completed_for_captured_owner()
            || completed.state.revision.load(Ordering::Acquire) != revision
        {
            return None;
        }
        let authority = Arc::new(authority);
        retired.value = active.catalog_prefix.replace(Arc::clone(&authority));
        active.periodic_prefix_cut = None;
        drop(active);
        drop(retired);
        Some(PublishedCatalogPrefix {
            state: Arc::clone(&completed.state), revision, authority, periodic_cut: None,
        })
    }

    pub(super) fn current_catalog_prefix(&self, shard_id: ShardId) -> Option<PublishedCatalogPrefix> {
        let state = self.states.lock().expect("checkpoint map lock poisoned")
            .get(&shard_id)?.clone();
        let active = state.active.try_lock().ok()?;
        if !active.open || state.is_closing() {
            return None;
        }
        let authority = active.catalog_prefix.as_ref()?.clone();
        let revision = state.revision.load(Ordering::Acquire);
        let periodic_cut = active.periodic_prefix_cut;
        drop(active);
        Some(PublishedCatalogPrefix { state, revision, authority, periodic_cut })
    }

    pub(super) fn current_image_marker(&self, shard: ShardId) -> Option<(u64, u64)> {
        let current = self.current_catalog_prefix(shard)?;
        current.authority.is_periodic_root().then_some((current.state.identity, current.revision))
    }

    /// Activate a manifest-backed cursor only after the real periodic planner
    /// has returned a safe protected pair of frontiers.
    pub(super) fn admit_periodic_prefix(
        &self,
        mut pending: PublishedCatalogPrefix,
        cut: IndexPrefixCut,
    ) -> Option<PublishedCatalogPrefix> {
        if !pending.authority.is_periodic_root() {
            return None;
        }
        let mut active = pending.state.active.lock().expect("checkpoint publication lock poisoned");
        if !active.open || pending.state.is_closing()
            || pending.state.revision.load(Ordering::Acquire) != pending.revision
            || !active.catalog_prefix.as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &pending.authority))
        {
            return None;
        }
        active.periodic_prefix_cut = Some(cut);
        pending.periodic_cut = Some(cut);
        drop(active);
        Some(pending)
    }

    /// Check the same successful base installation and keep replacement out of
    /// the adoption window. The callback must never acquire an engine owner guard.
    pub(super) fn with_catalog_prefix<T>(
        &self,
        pending: &PublishedCatalogPrefix,
        adopt: impl FnOnce() -> (T, bool),
    ) -> Option<T> {
        let mut retired = RetiredPrefix::default();
        let mut active = pending.state.active.lock().expect("checkpoint publication lock poisoned");
        if !active.open || pending.state.is_closing()
            || pending.state.revision.load(Ordering::Acquire) != pending.revision
            || active.periodic_prefix_cut != pending.periodic_cut
            || !active.catalog_prefix.as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &pending.authority))
        {
            return None;
        }
        let (outcome, keep_pending) = adopt();
        retired.value = if !keep_pending {
            active.periodic_prefix_cut = None;
            active.catalog_prefix.take()
        } else { None };
        drop(active);
        drop(retired);
        Some(outcome)
    }

    /// Keep recovery-image replacement out of the WAL proof and truncation window.
    /// The callback reads durable state and must not acquire a shard state guard.
    pub(super) fn with_wal_reclaim_publication<T>(
        &self, shard_id: ShardId, reclaim: impl FnOnce() -> T,
    ) -> Option<T> {
        let state = self.state(shard_id);
        let active = state.active.lock().expect("checkpoint publication lock poisoned");
        if !active.open || state.is_closing() {
            return None;
        }
        Some(reclaim())
    }

    /// Check a completed publication without waiting for another publisher's I/O.
    pub(super) fn is_current_after_publish(&self, captured: &CheckpointPublication) -> bool {
        let Some(revision) = captured.revision.checked_add(1) else { return false; };
        self.states.lock().expect("checkpoint map lock poisoned")
            .get(&captured.shard_id)
            .is_some_and(|state| Arc::ptr_eq(state, &captured.state) && !state.is_closing()
                && state.revision.load(Ordering::Acquire) == revision)
    }

    /// Reserve close while the caller owns the shard's lifecycle reservation and state guard.
    /// Keep the entry discoverable so ID-based lookups cannot allocate another generation.
    pub(super) fn begin_close(&self, shard_id: ShardId) -> ClosingPublication {
        let state = self.state(shard_id);
        assert!(!state.closing.swap(true, Ordering::AcqRel), "publication already closing");
        ClosingPublication { shard_id, state }
    }

    /// Check identity before detaching live state and clearing ID-based registrations.
    pub(super) fn is_current_close(&self, drained: &DrainedPublication) -> bool {
        let closing = &drained.0;
        self.states.lock().expect("checkpoint map lock poisoned")
            .get(&closing.shard_id)
            .is_some_and(|state| Arc::ptr_eq(state, &closing.state) && state.is_closing())
    }

    /// Remove the closed entry only after the lifecycle reservation's side cleanup is complete.
    pub(super) fn finish_close(&self, drained: DrainedPublication) -> bool {
        let closing = drained.0;
        let mut states = self.states.lock().expect("checkpoint map lock poisoned");
        if !states.get(&closing.shard_id)
            .is_some_and(|state| Arc::ptr_eq(state, &closing.state) && state.is_closing())
        {
            return false;
        }
        states.remove(&closing.shard_id);
        true
    }

    pub(super) fn forget(&self, shard_id: ShardId) {
        let state = self.states.lock().expect("checkpoint map lock poisoned")
            .get(&shard_id).cloned();
        let retired = state.and_then(|state| {
            let mut active = state.active.lock().expect("checkpoint publication lock poisoned");
            let mut states = self.states.lock().expect("checkpoint map lock poisoned");
            if states.get(&shard_id).is_some_and(|current| Arc::ptr_eq(current, &state) && !current.is_closing()) {
                state.closing.store(true, Ordering::Release);
                active.open = false;
                let prefix = active.catalog_prefix.take();
                active.periodic_prefix_cut = None;
                Some((prefix, states.remove(&shard_id)))
            } else {
                None
            }
        });
        #[cfg(test)]
        {
            let hook = BEFORE_FORGET_PREFIX_DROP.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook { hook(); }
        }
        if let Some((Some(prefix), _)) = &retired { prefix.cancel_active_validation(); }
        drop(retired);
    }

    #[cfg(test)]
    pub(super) fn tracked_shards_for_test(&self) -> usize {
        self.states.lock().unwrap().len()
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_FORGET_PREFIX_DROP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declining_dump_frontier_keeps_the_previous_authority_current() {
        let root = tempfile::tempdir().unwrap();
        let store = crate::index_log::LocalIndexLogStore::new(root.path().join("index"));
        let path = root.path().join("retained-root");
        std::fs::write(&path, b"retained file lifetime control").unwrap();
        let authority = CatalogIndexGc::published_manifest(&store, 1, path, 1, 1).unwrap();
        let publications = CheckpointPublications::default();
        let completed = publications.capture(1);
        assert!(publications.publish(&completed, || Ok(())).unwrap().is_some());
        let pending = publications.remember_catalog_prefix(&completed, authority).unwrap();

        assert!(publications.publish_dump_frontier_if_prepared::<()>(&completed, |_| Ok(None))
            .unwrap().is_none());
        assert!(publications.is_current_after_publish(&completed));
        assert!(completed.state.active.lock().unwrap().catalog_prefix.as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &pending.authority)));

        let (sequence, next) = publications.publish_dump_frontier(&completed, || Ok((19, None)))
            .unwrap().expect("regular publication may retry the declined batch");
        assert_eq!(sequence, 19);
        assert!(!publications.is_current_after_publish(&completed));
        assert!(publications.is_current_after_publish(&next));
        assert!(next.is_completed_for_captured_owner());
    }

    #[test]
    fn same_segment_dump_frontier_keeps_publication_available_on_no_fit() {
        use crate::index_log::{set_index_log_segment_bytes_for_test, BucketDump, LocalIndexLogStore};

        struct RestoreThreshold;
        impl Drop for RestoreThreshold {
            fn drop(&mut self) {
                set_index_log_segment_bytes_for_test(None);
            }
        }
        let _restore = RestoreThreshold;
        let root = tempfile::tempdir().unwrap();
        let store = LocalIndexLogStore::new(root.path());
        let publications = CheckpointPublications::default();
        let completed = publications.capture(5);
        assert!(publications.publish(&completed, || Ok(())).unwrap().is_some());
        let dumps = [BucketDump {
            routing_bucket: 7,
            dumped_wal_sequence: 20,
            items: Vec::new(),
            key_states: Vec::new(),
        }];
        let append = |begin: &mut dyn FnMut() -> io::Result<()>| {
            store.try_append_same_piece_dump_with_frontier(5, &dumps, 20, 2, None, begin)
                .map_err(io::Error::other)
        };
        set_index_log_segment_bytes_for_test(Some(1));
        assert!(publications.publish_dump_frontier_if_prepared(&completed, append).unwrap().is_none());
        assert!(publications.is_current_after_publish(&completed));
        assert_eq!(store.dumped_wal_sequence(5).unwrap(), None);

        set_index_log_segment_bytes_for_test(Some(64 * 1024));
        let (sequence, next) = publications.publish_dump_frontier_if_prepared(&completed, append)
            .unwrap().expect("the same publication can retry a declined append");
        assert_eq!(sequence, 2);
        assert!(publications.is_current_after_publish(&next));
        assert_eq!(store.latest_noted_bucket_record(5, 7), Some(1));
        drop(store);
        let reopened = LocalIndexLogStore::new(root.path());
        assert_eq!(reopened.dumped_wal_sequence(5).unwrap(), Some((20, 2)));
    }

    #[test]
    fn a_failure_after_beginning_dump_frontier_revokes_the_previous_authority() {
        let publications = CheckpointPublications::default();
        let completed = publications.capture(1);
        assert!(publications.publish(&completed, || Ok(())).unwrap().is_some());
        let failed = publications.publish_dump_frontier_if_prepared::<()>(&completed, |begin| {
            begin()?;
            Err(io::Error::other("injected append failure"))
        });
        assert_eq!(failed.unwrap_err().to_string(), "injected append failure");
        assert!(!publications.is_current_after_publish(&completed));
        assert!(publications.publish_dump_frontier(&completed, || -> io::Result<((), _)> {
            panic!("a stale token must not append the frontier")
        }).unwrap().is_none());
    }

    #[test]
    fn forgotten_prefix_is_destroyed_after_map_and_owner_publication_unlock() {
        let root = tempfile::tempdir().unwrap();
        let store = crate::index_log::LocalIndexLogStore::new(root.path().join("index"));
        let path = root.path().join("retained-root");
        std::fs::write(&path, b"retained file lifetime control").unwrap();
        // This control exercises retained FD destruction, not manifest validity or GC admission.
        let authority = CatalogIndexGc::published_manifest(&store, 1, path, 1, 1).unwrap();
        let publications = Arc::new(CheckpointPublications::default());
        let captured = publications.capture(1);
        assert!(publications.publish(&captured, || Ok(())).unwrap().is_some());
        let pending = publications.remember_catalog_prefix(&captured, authority).unwrap();
        let prefix = Arc::downgrade(&pending.authority);
        drop(pending);
        let ran = Arc::new(AtomicBool::new(false));
        let replacement = Arc::new(Mutex::new(None));
        BEFORE_FORGET_PREFIX_DROP.with(|slot| {
            let source = Arc::clone(&publications);
            let old_state = Arc::clone(&captured.state);
            let retained = prefix.clone();
            let checked = Arc::clone(&ran);
            let replacement = Arc::clone(&replacement);
            *slot.borrow_mut() = Some(Box::new(move || {
                assert!(retained.upgrade().is_some(), "authority must remain alive until off-lock cleanup");
                assert!(source.states.try_lock().is_ok(), "global map lock must be released before destruction");
                assert!(old_state.active.try_lock().is_ok(), "owner publication lock must be released");
                assert!(old_state.is_closing());
                let peer = source.capture(2);
                assert!(source.publish(&peer, || Ok(())).unwrap().is_some());
                let next = source.capture(1);
                assert!(!Arc::ptr_eq(&next.state, &old_state));
                *replacement.lock().unwrap() = Some(Arc::clone(&next.state));
                checked.store(true, Ordering::Release);
            }));
        });
        publications.forget(1);
        assert!(ran.load(Ordering::Acquire));
        assert!(prefix.upgrade().is_none(), "forgotten authority must not be retained");
        let replacement = replacement.lock().unwrap().take().unwrap();
        assert!(publications.states.lock().unwrap().get(&1)
            .is_some_and(|current| Arc::ptr_eq(current, &replacement)));
    }

    #[test]
    fn captured_owner_check_requires_own_success_and_allows_later_publications() {
        let publications = CheckpointPublications::default();
        let first = publications.capture(1);
        assert!(!first.is_completed_for_captured_owner());
        assert!(publications.publish(&first, || Ok(())).unwrap().is_some());
        assert!(first.is_completed_for_captured_owner());
        let next = publications.capture(1);
        assert!(!next.is_completed_for_captured_owner());
        assert!(publications.publish(&next, || Ok(())).unwrap().is_some());
        assert!(first.is_completed_for_captured_owner());
        assert!(next.is_completed_for_captured_owner());
        assert!(!publications.is_current_after_publish(&first));
        publications.publish_current(1, || Ok(())).unwrap();
        assert!(first.is_completed_for_captured_owner());
        assert!(next.is_completed_for_captured_owner());
        assert!(!publications.is_current_after_publish(&next));
    }

    #[test]
    fn captured_owner_check_keeps_old_success_but_never_borrows_newer_success() {
        let publications = CheckpointPublications::default();
        let first = publications.capture(1);
        assert!(publications.publish(&first, || Ok(())).unwrap().is_some());
        assert!(first.is_completed_for_captured_owner());
        let next = publications.capture(1);
        assert!(publications.publish(&next, || -> io::Result<()> {
            Err(io::Error::other("newer publication failed after revision invalidation"))
        }).is_err());
        assert!(first.is_completed_for_captured_owner());
        assert!(!next.is_completed_for_captured_owner());
        assert!(!publications.is_current_after_publish(&first));
        let last = publications.capture(1);
        assert!(publications.publish(&last, || Ok(())).unwrap().is_some());
        assert!(first.is_completed_for_captured_owner());
        assert!(last.is_completed_for_captured_owner());
        assert!(!next.is_completed_for_captured_owner());
    }

    #[test]
    fn forget_closes_a_completed_token_before_same_id_reuse() {
        let publications = CheckpointPublications::default();
        let first = publications.capture(1);
        assert!(publications.publish(&first, || Ok(())).unwrap().is_some());
        publications.forget(1);
        assert!(first.state.is_closing());
        assert!(!first.is_completed_for_captured_owner());
        assert!(!publications.is_current_after_publish(&first));
        let next = publications.capture(1);
        assert!(!Arc::ptr_eq(&first.state, &next.state));
        assert!(publications.publish(&next, || Ok(())).unwrap().is_some());
        assert!(next.is_completed_for_captured_owner());
        assert!(!first.is_completed_for_captured_owner());
    }

    #[test]
    fn close_invalidates_a_completed_token_before_drain_and_detachment() {
        let publications = CheckpointPublications::default();
        let first = publications.capture(1);
        assert!(publications.publish(&first, || Ok(())).unwrap().is_some());
        let closing = publications.begin_close(1);
        assert!(!first.is_completed_for_captured_owner());
        let drained = closing.drain();
        assert!(publications.is_current_close(&drained));
        assert!(publications.finish_close(drained));
        let next = publications.capture(1);
        assert!(publications.publish(&next, || Ok(())).unwrap().is_some());
        assert!(next.is_completed_for_captured_owner());
        assert!(!first.is_completed_for_captured_owner());
    }

    #[test]
    fn captured_owner_check_progresses_while_global_membership_is_locked() {
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let publications = Arc::new(CheckpointPublications::default());
        let capture = Arc::new(publications.capture(1));
        assert!(publications.publish(&capture, || Ok(())).unwrap().is_some());
        let guard = publications.states.lock().unwrap();
        let (local_tx, local_rx) = channel();
        let local_capture = Arc::clone(&capture);
        let local = std::thread::spawn(move || {
            local_tx.send(local_capture.is_completed_for_captured_owner()).unwrap();
        });
        let (started_tx, started_rx) = channel();
        let (generic_tx, generic_rx) = channel();
        let generic_publications = Arc::clone(&publications);
        let generic_capture = Arc::clone(&capture);
        let generic = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            generic_tx.send(generic_publications.is_current_after_publish(&generic_capture)).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let local_result = local_rx.recv_timeout(Duration::from_secs(10));
        let generic_waits = generic_rx.try_recv();
        drop(guard);
        local.join().unwrap();
        generic.join().unwrap();
        assert_eq!(local_result.expect("token-local check waited for global membership"), true);
        assert!(matches!(generic_waits, Err(std::sync::mpsc::TryRecvError::Empty)));
        assert!(generic_rx.recv_timeout(Duration::from_secs(10)).unwrap());
    }

    #[test]
    fn captured_owner_check_refuses_revision_wraparound() {
        let publications = CheckpointPublications::default();
        let mut capture = publications.capture(1);
        capture.revision = u64::MAX;
        capture.state.revision.store(u64::MAX, Ordering::Release);
        let mut wrote = false;
        assert!(publications.publish(&capture, || { wrote = true; Ok(()) }).is_err());
        assert!(!wrote);
        assert!(!capture.is_completed_for_captured_owner());
    }

    #[test]
    fn dump_names_advance_when_the_wall_clock_stops_or_moves_back() {
        let publications = CheckpointPublications::default();
        let capture = publications.capture(1);
        assert_eq!(capture.allocate_dump_time_ms(1000, 0).unwrap(), 1000);
        assert_eq!(capture.allocate_dump_time_ms(1000, 0).unwrap(), 1001);
        assert_eq!(capture.allocate_dump_time_ms(900, 0).unwrap(), 1002);
        assert_eq!(publications.capture(2).allocate_dump_time_ms(900, 0).unwrap(), 900);
    }

    #[test]
    fn a_reopened_dump_clock_starts_after_the_persisted_parent() {
        let publications = CheckpointPublications::default();
        assert_eq!(publications.capture(1).allocate_dump_time_ms(8000, 9000).unwrap(), 9001);
        publications.forget(1);
        assert_eq!(publications.capture(1).allocate_dump_time_ms(8000, 9001).unwrap(), 9002);
    }

    #[test]
    fn concurrent_dump_captures_reserve_distinct_times() {
        let publications = Arc::new(CheckpointPublications::default());
        let workers: Vec<_> = (0..16).map(|_| {
            let publications = Arc::clone(&publications);
            std::thread::spawn(move || {
                let capture = publications.capture(1);
                (0..64).map(|_| capture.allocate_dump_time_ms(1000, 0).unwrap()).collect::<Vec<_>>()
            })
        }).collect();
        let stamps: std::collections::BTreeSet<_> = workers.into_iter()
            .flat_map(|worker| worker.join().unwrap()).collect();
        assert_eq!(stamps.len(), 1024);
        assert_eq!(stamps.first(), Some(&1000));
        assert_eq!(stamps.last(), Some(&2023));
    }

    #[test]
    fn an_exhausted_dump_clock_refuses_to_wrap() {
        let publications = CheckpointPublications::default();
        let capture = publications.capture(1);
        assert!(capture.allocate_dump_time_ms(1000, u64::MAX).is_err());
        assert_eq!(capture.allocate_dump_time_ms(1000, 0).unwrap(), 1000);
        assert_eq!(capture.allocate_dump_time_ms(u64::MAX, 0).unwrap(), u64::MAX);
        assert!(capture.allocate_dump_time_ms(1000, 0).is_err());
    }

    #[test]
    fn a_completed_publication_is_current_only_until_replaced_or_forgotten() {
        let publications = CheckpointPublications::default();
        let first = publications.capture(1);
        assert!(!publications.is_current_after_publish(&first));
        assert!(publications.publish(&first, || Ok(())).unwrap().is_some());
        assert!(publications.is_current_after_publish(&first));
        let next = publications.capture(1);
        assert!(publications.publish(&next, || Ok(())).unwrap().is_some());
        assert!(!publications.is_current_after_publish(&first));
        assert!(publications.is_current_after_publish(&next));
        publications.forget(1);
        assert!(!publications.is_current_after_publish(&next));
        let _ = publications.capture(1);
        assert!(!publications.is_current_after_publish(&next));
    }

    #[test]
    fn captures_do_not_wait_for_checkpoint_io() {
        let publications = Arc::new(CheckpointPublications::default());
        let writer = Arc::clone(&publications);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let publishing = std::thread::spawn(move || {
            writer
                .publish_current(1, || {
                    started_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .unwrap();
        });
        started_rx.recv().unwrap();
        let reader = Arc::clone(&publications);
        let (captured_tx, captured_rx) = std::sync::mpsc::channel();
        let capturing = std::thread::spawn(move || {
            captured_tx.send(reader.capture(1)).unwrap();
        });
        let captured = captured_rx.recv_timeout(std::time::Duration::from_secs(10));
        release_tx.send(()).unwrap();
        publishing.join().unwrap();
        capturing.join().unwrap();
        let captured = captured.expect("capture waited for publication I/O");
        assert!(publications
            .publish(&captured, || Ok(()))
            .unwrap()
            .is_some());
    }

    #[test]
    fn a_newer_publication_rejects_an_older_capture() {
        let publications = CheckpointPublications::default();
        let older = publications.capture(1);
        publications.publish_current(1, || Ok(())).unwrap();
        let wrote = std::cell::Cell::new(false);
        assert!(publications
            .publish(&older, || {
                wrote.set(true);
                Ok(())
            })
            .unwrap()
            .is_none());
        assert!(!wrote.get());
    }

    #[test]
    fn a_failed_publication_still_invalidates_older_captures() {
        let publications = CheckpointPublications::default();
        let older = publications.capture(1);
        assert!(publications
            .publish_current::<()>(1, || {
                Err(io::Error::new(io::ErrorKind::Other, "publication failed"))
            })
            .is_err());
        assert!(publications.publish(&older, || Ok(())).unwrap().is_none());
    }

    #[test]
    fn unrelated_shards_keep_their_captured_revisions() {
        let publications = CheckpointPublications::default();
        let captured = publications.capture(1);
        publications.publish_current(2, || Ok(())).unwrap();
        assert!(publications
            .publish(&captured, || Ok(()))
            .unwrap()
            .is_some());
    }

    #[test]
    fn closing_publication_keeps_its_identity_until_cleanup_finishes() {
        let publications = CheckpointPublications::default();
        let before = publications.capture(1);
        let closing = publications.begin_close(1);
        let during = publications.capture(1);
        assert!(Arc::ptr_eq(&before.state, &during.state));
        assert!(during.state.is_closing());
        assert!(publications.publish(&during, || -> io::Result<()> {
            panic!("closed capture published");
        }).unwrap().is_none());
        assert!(publications.publish_current(1, || -> io::Result<()> {
            panic!("ID-only publisher entered a closing generation");
        }).is_err());
        let drained = closing.drain();
        assert!(publications.is_current_close(&drained));
        assert!(publications.finish_close(drained));
        let replacement = publications.capture(1);
        assert!(!Arc::ptr_eq(&during.state, &replacement.state));
        assert!(publications.publish(&before, || Ok(())).unwrap().is_none());
        assert!(publications.publish(&replacement, || Ok(())).unwrap().is_some());
    }

    #[test]
    fn close_reservation_does_not_wait_for_a_failing_publisher() {
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let publications = Arc::new(CheckpointPublications::default());
        let writer = Arc::clone(&publications);
        let (started_tx, started_rx) = channel();
        let (release_tx, release_rx) = channel();
        let publishing = std::thread::spawn(move || {
            writer.publish_current(1, || -> io::Result<()> {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                Err(io::Error::other("publication failed"))
            })
        });
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let closer = Arc::clone(&publications);
        let (reserved_tx, reserved_rx) = channel();
        let closing = std::thread::spawn(move || {
            let reservation = closer.begin_close(1);
            reserved_tx.send(()).unwrap();
            reservation.drain()
        });
        let reserved = reserved_rx.recv_timeout(Duration::from_secs(5));
        let peer = publications.publish_current(2, || Ok(()));
        release_tx.send(()).unwrap();
        assert!(publishing.join().unwrap().is_err());
        let drained = closing.join().unwrap();
        reserved.expect("close reservation waited for the publication");
        peer.unwrap();
        assert!(publications.is_current_close(&drained));
        assert!(publications.finish_close(drained));
    }

    #[test]
    fn forgotten_shards_release_state_and_refuse_old_captures() {
        let publications = CheckpointPublications::default();
        let older = publications.capture(1);
        publications.forget(1);
        assert!(publications.states.lock().unwrap().is_empty());
        let newer = publications.capture(1);
        assert!(publications.publish(&older, || Ok(())).unwrap().is_none());
        assert!(publications.publish(&newer, || Ok(())).unwrap().is_some());
        publications.forget(1);
        assert!(publications.states.lock().unwrap().is_empty());
    }
}
