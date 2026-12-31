// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};

use arc_swap::ArcSwap;

#[path = "shard_lock_diagnostics.rs"]
pub(super) mod diagnostics;
use diagnostics::ShardLockSite::*;

/// WHICH SHARDS ARE LOADED, AND WHERE EACH ONE'S STATE LIVES.
///
/// Every shard access looks its shard up here first, and that lookup took the registry's
/// engine-wide `RwLock` -- so every command of every shard met on one lock's counter. The map is
/// now published whole through an atomic pointer: a lookup loads it with no lock. A change to the
/// membership (a load, a reload, an unload) copies the map, changes the copy and publishes it,
/// holding `membership` for write; the coherent cross-shard operations hold `membership` for read
/// across their callback, so membership is still frozen for them exactly as it was.
pub(super) struct ShardStateRegistry<T> {
    entries: ArcSwap<BTreeMap<u64, Arc<ShardStateOwner<T>>>>,
    membership: RwLock<()>,
}

// Transient recency belongs to the allocation, not the reusable shard ID or a
// cloned payload. Retired plans retain only their own incarnation's stamps.
#[derive(Default)]
pub(super) struct PieceScan {
    pub(super) piece: Option<(u64, u64)>,
    pub(super) after: Option<(u32, Arc<str>)>,
    pub(super) end: Option<(u32, Arc<str>)>,
}

struct ShardStateOwner<T> {
    piece_scan: Mutex<PieceScan>,
    value: diagnostics::StateLock<Option<T>>,
    fast_read_recency: Mutex<BTreeMap<u32, u64>>,
    /// This owner's gauge iterator. Take before the state read; it guards only metrics scans.
    metrics_reap_after: Mutex<super::storage_reports::MetricsCursor>,
    /// Sampled-eviction resume point and candidate pool, per incarnation like the stamps above.
    /// Kept off the state so victim selection needs only a READ guard on `value`. A load or a
    /// replacement builds a new owner, so the sampler restarts from the top exactly as it did when
    /// it was a `#[serde(skip)]` field of the state. LOCK ORDER: this mutex FIRST, then `value`
    /// for read; it is never taken while `value` is held for write.
    evict_sampler: Mutex<super::eviction_sampler::EvictionSamplerState>,
    prepare_refresh: Mutex<Option<std::time::Instant>>,
}

pub(super) struct ShardStateHandle<T> {
    shard_id: u64,
    state: Arc<ShardStateOwner<T>>,
}

impl<T> Clone for ShardStateHandle<T> {
    fn clone(&self) -> Self {
        Self { shard_id: self.shard_id, state: Arc::clone(&self.state) }
    }
}

impl<T> ShardStateHandle<T> {
    pub(super) fn lock_metrics_reap_after(&self) -> std::sync::MutexGuard<'_, super::storage_reports::MetricsCursor> {
        self.state.metrics_reap_after.lock().expect("metrics cursor lock poisoned")
    }

    pub(super) fn try_prepare_refresh(
        &self,
    ) -> Option<std::sync::MutexGuard<'_, Option<std::time::Instant>>> {
        match self.state.prepare_refresh.try_lock() {
            Ok(slot) => Some(slot),
            Err(std::sync::TryLockError::WouldBlock) => None,
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("prepare refresh clock poisoned"),
        }
    }

    pub(super) fn note_fast_read_recency(&self, bucket: u32, stamp: u64) {
        let mut stamps = self.state.fast_read_recency.lock().expect("fast read recency lock poisoned");
        let slot = stamps.entry(bucket).or_insert(0);
        *slot = (*slot).max(stamp);
    }

    pub(super) fn take_fast_read_recency(&self) -> BTreeMap<u32, u64> {
        let mut stamps = self.state.fast_read_recency.lock().expect("fast read recency lock poisoned");
        std::mem::take(&mut *stamps)
    }

    /// This incarnation's eviction sampler. Take it BEFORE any guard on the shard's state, and
    /// never while holding the state for write.
    pub(super) fn lock_evict_sampler(
        &self,
    ) -> std::sync::MutexGuard<'_, super::eviction_sampler::EvictionSamplerState> {
        self.state.evict_sampler.lock().expect("eviction sampler lock poisoned")
    }

    #[cfg(test)]
    pub(super) fn with_fast_read_recency_for_test<R>(
        &self, read: impl FnOnce(&BTreeMap<u32, u64>) -> R,
    ) -> R {
        let stamps = self.state.fast_read_recency.lock().unwrap();
        read(&stamps)
    }

    pub(super) fn shard_id(&self) -> u64 {
        self.shard_id
    }
    pub(super) fn try_piece_scan(&self) -> Option<std::sync::MutexGuard<'_, PieceScan>> {
        match self.state.piece_scan.try_lock() {
            Ok(scan) => Some(scan),
            Err(std::sync::TryLockError::WouldBlock) => None,
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("piece cursor poisoned"),
        }
    }


    pub(super) fn same_incarnation(&self, other: &Self) -> bool {
        self.shard_id == other.shard_id && Arc::ptr_eq(&self.state, &other.state)
    }

    #[cfg(test)]
    pub(super) fn try_read_loaded_for_test(&self) -> Result<bool, std::sync::TryLockError<()>> {
        match self.state.value.try_read() {
            Some(state) => Ok(state.is_some()),
            None => Err(std::sync::TryLockError::WouldBlock),
        }
    }

    #[cfg(test)]
    pub(super) fn try_write_loaded_for_test(&self) -> Result<bool, std::sync::TryLockError<()>> {
        match self.state.value.try_write() {
            Some(state) => Ok(state.is_some()),
            None => Err(std::sync::TryLockError::WouldBlock),
        }
    }

    pub(super) fn try_read_loaded<R>(&self, read: impl FnOnce(&T) -> R) -> Option<R> {
        let state = diagnostics::state_try_read(&self.state.value)?;
        state.as_ref().map(read)
    }

    pub(super) fn with_read<R>(&self, read: impl FnOnce(Option<&T>) -> R) -> R {
        let state = diagnostics::state_read(&self.state.value, OwnerAccess);
        read(state.as_ref())
    }

    pub(super) fn with_write<R>(&self, write: impl FnOnce(Option<&mut T>) -> R) -> R {
        let mut state = diagnostics::state_write(&self.state.value, OwnerAccess);
        write(state.as_mut())
    }

    /// A write hold released FAIRLY: a writer already waiting for this shard gets it before this
    /// thread can take it again. For maintenance steps that take one hold after another.
    pub(super) fn with_write_fair<R>(&self, write: impl FnOnce(Option<&mut T>) -> R) -> R {
        let mut state = diagnostics::state_write(&self.state.value, OwnerAccess);
        let result = write(state.as_mut());
        state.release_fair();
        result
    }
}

impl<T> Default for ShardStateRegistry<T> {
    fn default() -> Self {
        Self { entries: ArcSwap::from_pointee(BTreeMap::new()), membership: RwLock::new(()) }
    }
}

impl<T> ShardStateRegistry<T> {
    /// NO LOCK: the published map is loaded and the shard's owner cloned out of it. A membership
    /// change in progress is not waited for; a handle to an owner it retires reads `None`, as a
    /// handle taken just before a retirement always did.
    pub(super) fn handle(&self, shard_id: u64) -> Option<ShardStateHandle<T>> {
        let entries = self.entries.load();
        entries.get(&shard_id).map(|state| ShardStateHandle {
            shard_id,
            state: Arc::clone(state),
        })
    }

    pub(super) fn shard_ids(&self) -> Vec<u64> {
        self.entries.load().keys().copied().collect()
    }

    pub(super) fn with_shard<R>(&self, shard_id: u64, read: impl FnOnce(Option<&T>) -> R) -> R {
        match self.handle(shard_id) {
            Some(handle) => handle.with_read(read),
            None => read(None),
        }
    }

    pub(super) fn with_shard_mut<R>(
        &self,
        shard_id: u64,
        write: impl FnOnce(Option<&mut T>) -> R,
    ) -> R {
        match self.handle(shard_id) {
            Some(handle) => handle.with_write(write),
            None => write(None),
        }
    }

    /// [`Self::with_shard_mut`], released fairly (see [`ShardStateHandle::with_write_fair`]).
    pub(super) fn with_shard_mut_fair<R>(
        &self,
        shard_id: u64,
        write: impl FnOnce(Option<&mut T>) -> R,
    ) -> R {
        match self.handle(shard_id) {
            Some(handle) => handle.with_write_fair(write),
            None => write(None),
        }
    }

    // Lifecycle callers must reserve the shard ID through side-resource cleanup.
    // The old state is returned so its destruction occurs outside registry guards.
    pub(super) fn replace(&self, shard_id: u64, state: T) -> Option<T> {
        let replacement = Arc::new(ShardStateOwner {
            piece_scan: Mutex::new(PieceScan::default()),
            value: diagnostics::StateLock::new(Some(state)),
            fast_read_recency: Mutex::new(BTreeMap::new()),
            metrics_reap_after: Mutex::default(),
            evict_sampler: Mutex::new(Default::default()),
            prepare_refresh: Mutex::new(None),
        });
        loop {
            let Some(previous) = self.handle(shard_id) else {
                let _membership = diagnostics::write(&self.membership, RegistryLifecycle);
                if self.entries.load().contains_key(&shard_id) {
                    continue;
                }
                self.publish(|entries| {
                    entries.insert(shard_id, replacement);
                });
                return None;
            };
            let mut old = diagnostics::state_write(&previous.state.value, OwnerLifecycle);
            let _membership = diagnostics::write(&self.membership, RegistryLifecycle);
            if !self.entries.load().get(&shard_id).is_some_and(|current| Arc::ptr_eq(current, &previous.state)) {
                continue;
            }
            let retired = old.take();
            self.publish(|entries| {
                entries.insert(shard_id, replacement);
            });
            return retired;
        }
    }

    pub(super) fn retire_if_current(&self, expected: &ShardStateHandle<T>) -> Option<T> {
        let mut state = diagnostics::state_write(&expected.state.value, OwnerLifecycle);
        let _membership = diagnostics::write(&self.membership, RegistryLifecycle);
        if !self.entries.load().get(&expected.shard_id).is_some_and(|current| Arc::ptr_eq(current, &expected.state)) {
            return None;
        }
        let retired = state.take();
        self.publish(|entries| {
            entries.remove(&expected.shard_id);
        });
        retired
    }

    /// Publishes a changed copy of the membership map. The caller holds `membership` for write.
    fn publish(&self, change: impl FnOnce(&mut BTreeMap<u64, Arc<ShardStateOwner<T>>>)) {
        let mut next = BTreeMap::clone(&self.entries.load());
        #[cfg(test)]
        tests::pause_publish(self as *const Self as usize);
        change(&mut next);
        self.entries.store(Arc::new(next));
    }

    fn snapshot(&self) -> Vec<ShardStateHandle<T>> {
        let _membership = diagnostics::read(&self.membership, CoherentRegistry);
        self.entries.load().iter()
            .map(|(&shard_id, state)| ShardStateHandle { shard_id, state: Arc::clone(state) })
            .collect()
    }

    fn same_membership(
        entries: &BTreeMap<u64, Arc<ShardStateOwner<T>>>,
        handles: &[ShardStateHandle<T>],
    ) -> bool {
        entries.len() == handles.len() && handles.iter().all(|handle| {
            entries.get(&handle.shard_id).is_some_and(|state| Arc::ptr_eq(state, &handle.state))
        })
    }

    // Coherent cross-shard operations lock owners in ascending order. No registry
    // guard or earlier owner guard is held while waiting for a busy owner.
    // Retry with fresh membership after the wait. The final read guard freezes
    // membership while the callback sees a coherent view of all owners.
    pub(super) fn with_all_shards_read<R>(
        &self,
        read: impl FnOnce(&BTreeMap<u64, &T>) -> R,
    ) -> R {
        'capture: loop {
            let handles = self.snapshot();
            #[cfg(test)]
            tests::notify_captured_membership();
            let mut states = Vec::with_capacity(handles.len());
            for handle in &handles {
                match diagnostics::state_try_read(&handle.state.value) {
                    Some(state) => states.push(state),
                    None => {
                        drop(states);
                        diagnostics::retry(true);
                        #[cfg(test)]
                        tests::notify_capture_wait(handle.shard_id);
                        drop(diagnostics::state_read(&handle.state.value, CoherentWait));
                        continue 'capture;
                    }
                }
            }
            let _membership = diagnostics::read(&self.membership, CoherentRegistry);
            let entries = self.entries.load();
            if !Self::same_membership(&entries, &handles) {
                diagnostics::retry(false);
                continue;
            }
            let view = handles.iter().zip(&states).map(|(handle, state)| {
                (handle.shard_id, state.as_ref().expect("live shard has no state"))
            }).collect();
            return read(&view);
        }
    }

    pub(super) fn with_all_shards_mut<R>(
        &self,
        write: impl FnOnce(&mut BTreeMap<u64, &mut T>) -> R,
    ) -> R {
        'capture: loop {
            let handles = self.snapshot();
            #[cfg(test)]
            tests::notify_captured_membership();
            let mut states = Vec::with_capacity(handles.len());
            for handle in &handles {
                match diagnostics::state_try_write(&handle.state.value) {
                    Some(state) => states.push(state),
                    None => {
                        drop(states);
                        diagnostics::retry(true);
                        #[cfg(test)]
                        tests::notify_capture_wait(handle.shard_id);
                        drop(diagnostics::state_write(&handle.state.value, CoherentWait));
                        continue 'capture;
                    }
                }
            }
            let _membership = diagnostics::read(&self.membership, CoherentRegistry);
            let entries = self.entries.load();
            if !Self::same_membership(&entries, &handles) {
                diagnostics::retry(false);
                continue;
            }
            let mut view = handles.iter().zip(&mut states).map(|(handle, state)| {
                (handle.shard_id, state.as_mut().expect("live shard has no state"))
            }).collect();
            return write(&mut view);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    thread_local! {
        static CAPTURE_WAIT: std::cell::RefCell<Option<mpsc::Sender<u64>>> =
            const { std::cell::RefCell::new(None) };
    }

    thread_local! {
        static CAPTURE_MEMBERSHIP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn notify_captured_membership() {
        if let Some(notify) = CAPTURE_MEMBERSHIP.with(|slot| slot.borrow_mut().take()) {
            notify();
        }
    }

    pub(super) fn notify_capture_wait(shard_id: u64) {
        CAPTURE_WAIT.with(|slot| {
            if let Some(notify) = slot.borrow_mut().take() {
                let _ = notify.send(shard_id);
            }
        });
    }

    fn coherent_capture_yields_prefix_while_waiting(write: bool) {
        const DEADLINE: Duration = Duration::from_secs(5);
        let states = Arc::new(ShardStateRegistry::default());
        states.replace(1, 10_u64);
        states.replace(2, 20);
        let busy = states.handle(2).unwrap();
        let mut busy_state = busy.state.value.write();

        let (waiting, wait_observed) = mpsc::channel();
        let (finished, finish_observed) = mpsc::channel();
        let capture = Arc::clone(&states);
        let capture_thread = std::thread::spawn(move || {
            CAPTURE_WAIT.with(|slot| *slot.borrow_mut() = Some(waiting));
            let mut calls = 0;
            let (view, measurements) = diagnostics::measure_shard_locks(|| if write {
                capture.with_all_shards_mut(|all| {
                    calls += 1;
                    let view = all.iter().map(|(&id, value)| (id, **value)).collect::<Vec<_>>();
                    **all.get_mut(&1).unwrap() += 100;
                    view
                })
            } else {
                capture.with_all_shards_read(|all| {
                    calls += 1;
                    all.iter().map(|(&id, value)| (id, **value)).collect::<Vec<_>>()
                })
            });
            let _ = finished.send((calls, view, measurements));
        });

        // The event comes from WouldBlock after the prefix is dropped. Keep
        // owner 2 locked until the peer proves both mutation and registry progress.
        let waited_on = wait_observed.recv_timeout(DEADLINE);
        let (updated, update_observed) = mpsc::channel();
        let peer = Arc::clone(&states);
        let peer_thread = std::thread::spawn(move || {
            peer.with_shard_mut(1, |state| *state.unwrap() += 1);
            peer.replace(3, 30);
            let _ = updated.send(());
        });
        let progressed = update_observed.recv_timeout(DEADLINE);
        *busy_state = Some(22);
        drop(busy_state);

        // Release before asserting so a failing check cannot strand the workers
        // behind the injected contention. Wait for completion with a deadline.
        let completed = finish_observed.recv_timeout(DEADLINE);
        let peer_done = progressed.is_ok() || update_observed.recv_timeout(DEADLINE).is_ok();
        if peer_done || peer_thread.is_finished() {
            peer_thread.join().unwrap();
        }
        if completed.is_ok() || capture_thread.is_finished() {
            capture_thread.join().unwrap();
        }
        assert_eq!(waited_on.expect("capture never reached a busy shard"), 2);
        progressed.expect("peer mutation or registry insertion stalled behind the busy shard");
        let (calls, view, measurements) = completed.expect("capture did not finish");
        assert_eq!((calls, view), (1, vec![(1, 11), (2, 22), (3, 30)]));
        assert_eq!(measurements.busy_retries, 1);
        assert_eq!(measurements.membership_retries, 0);
        let tries = measurements.times(CoherentTry, write);
        assert_eq!((tries.acquired, tries.would_block), (4, 1));
        assert_eq!(tries.hold_buckets.iter().sum::<u64>(), 4);
        assert_eq!(tries.wait_buckets.iter().sum::<u64>(), 4);
        let waited = measurements.times(CoherentWait, write);
        assert_eq!(waited.acquired, 1);
        assert_eq!(waited.hold_buckets.iter().sum::<u64>(), 1);
        assert_eq!(waited.wait_buckets.iter().sum::<u64>(), 1);
        assert_eq!(measurements.times(CoherentRegistry, false).acquired, 3);
        states.with_shard(1, |state| assert_eq!(state.copied(), Some(if write { 111 } else { 11 })));
    }

    #[test]
    fn measurements_keep_released_guards_from_a_membership_retry() {
        let registry = Arc::new(ShardStateRegistry::default());
        registry.replace(1, 10_u64);
        let (captured, ready) = mpsc::sync_channel(0);
        let (resume, replaced) = mpsc::sync_channel(0);
        let worker_registry = Arc::clone(&registry);
        let worker = std::thread::spawn(move || {
            CAPTURE_MEMBERSHIP.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    captured.send(()).unwrap();
                    replaced.recv_timeout(Duration::from_secs(5)).unwrap();
                }));
            });
            diagnostics::measure_shard_locks(|| {
                worker_registry.with_all_shards_read(|all| *all[&1])
            })
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(registry.replace(1, 20), Some(10));
        resume.send(()).unwrap();
        let (value, measurements) = worker.join().unwrap();
        assert_eq!(value, 20);
        assert_eq!(measurements.membership_retries, 1);
        assert_eq!(measurements.busy_retries, 0);
        let acquired = measurements.times(CoherentTry, false);
        assert_eq!(acquired.acquired, 2);
        assert_eq!(acquired.hold_buckets.iter().sum::<u64>(), 2);
        assert_eq!(measurements.times(CoherentRegistry, false).acquired, 4);
    }

    #[test]
    fn coherent_read_yields_prefix_before_waiting_for_busy_shard() {
        coherent_capture_yields_prefix_while_waiting(false);
    }

    #[test]
    fn coherent_mutation_yields_prefix_before_waiting_for_busy_shard() {
        coherent_capture_yields_prefix_while_waiting(true);
    }

    #[test]
    fn held_owner_does_not_block_peer_lookup_or_mutation() {
        let states = Arc::new(ShardStateRegistry::default());
        states.replace(1, 10_u64);
        states.replace(2, 20);
        let (held, ready) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let owner = Arc::clone(&states);
        let first = std::thread::spawn(move || owner.with_shard_mut(1, |state| {
            held.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(5)).unwrap();
            *state.unwrap() += 1;
        }));
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let (done, completed) = mpsc::channel();
        let peer = Arc::clone(&states);
        let second = std::thread::spawn(move || {
            let (_, measurements) = diagnostics::measure_shard_locks(|| {
                peer.with_shard_mut(2, |state| *state.unwrap() += 1);
            });
            done.send(measurements).unwrap();
        });
        let progressed = completed.recv_timeout(Duration::from_secs(2));
        release.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
        let measurements = progressed.expect("peer blocked behind a different owner");
        assert_eq!(measurements.times(RegistryLookup, false).acquired, 0, "a shard lookup took the registry lock");
        assert_eq!(measurements.times(OwnerAccess, true).acquired, 1);
        assert_eq!(measurements.times(CoherentWait, true).acquired, 0);
        states.with_all_shards_read(|all| assert_eq!(**all.get(&2).unwrap(), 21));
    }

    #[test]
    fn retired_waiter_and_cleanup_cannot_rebind_to_a_replacement() {
        let states = ShardStateRegistry::default();
        states.replace(1, 10_u64);
        let old = states.handle(1).unwrap();
        assert_eq!(states.replace(1, 20), Some(10));
        let current = states.handle(1).unwrap();
        assert!(!old.same_incarnation(&current));
        old.with_write(|state| assert!(state.is_none()));
        assert_eq!(states.retire_if_current(&old), None);
        current.with_read(|state| assert_eq!(state, Some(&20)));
        assert_eq!(states.retire_if_current(&current), Some(20));
        assert!(states.shard_ids().is_empty());
    }

    #[test]
    fn retired_stamp_storage_is_reclaimed_with_the_last_captured_handle() {
        let states = ShardStateRegistry::default();
        states.replace(1, 0_u64);
        for generation in 1..100 {
            let old = states.handle(1).unwrap();
            old.note_fast_read_recency(7, generation);
            let weak = Arc::downgrade(&old.state);
            states.replace(1, generation);
            let current = states.handle(1).unwrap();
            current.with_fast_read_recency_for_test(|stamps| assert!(stamps.is_empty()));
            old.with_read(|state| assert!(state.is_none()));
            assert!(weak.upgrade().is_some());
            drop(old);
            assert!(weak.upgrade().is_none(), "registry retained a retired stamp map");
        }
        let last = states.handle(1).unwrap();
        let weak = Arc::downgrade(&last.state);
        assert!(states.retire_if_current(&last).is_some());
        drop(last);
        assert!(weak.upgrade().is_none());
        assert!(states.shard_ids().is_empty());
    }

    /// A PANIC INSIDE A WRITE HOLD STILL POISONS THE SHARD. The state lock does not poison by
    /// itself, so the flag beside it must: the next access panics with the message the server's
    /// fail-stop relies on, for a plain and for a fairly released hold.
    #[test]
    fn a_panic_inside_a_write_hold_poisons_the_shard() {
        for fair in [false, true] {
            let states = Arc::new(ShardStateRegistry::default());
            states.replace(1, 10_u64);
            let inside = Arc::clone(&states);
            let panicked = std::thread::spawn(move || {
                let hold = |state: Option<&mut u64>| -> () {
                    *state.unwrap() += 1;
                    panic!("a step failed halfway");
                };
                if fair { inside.with_shard_mut_fair(1, hold) } else { inside.with_shard_mut(1, hold) }
            })
            .join();
            assert!(panicked.is_err(), "the hold did not panic");
            let after = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                states.with_shard(1, |state| state.copied())
            }));
            let message = after.err().expect("a shard written by a panicking hold was read as if whole");
            assert!(
                message.downcast_ref::<&str>().is_some_and(|m| m.contains("shard state lock poisoned"))
                    || message.downcast_ref::<String>().is_some_and(|m| m.contains("shard state lock poisoned")),
                "the read after a panicking hold failed with another message (fair: {fair})"
            );
        }
    }

    /// How many holds the looping thread STARTED while one writer waited, per trial. `hold` takes
    /// one maintenance hold and returns.
    fn holds_started_while_a_writer_waits(
        trials: usize,
        hold: impl Fn(&std::sync::atomic::AtomicU64, &std::sync::atomic::AtomicBool) + Send + Sync + 'static,
        take: impl Fn(&std::sync::atomic::AtomicU64) -> u64,
    ) -> Vec<u64> {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        const MAX_HOLDS_PER_TRIAL: usize = 16;
        let hold = Arc::new(hold);
        let mut counts = Vec::with_capacity(trials);
        for _ in 0..trials {
            let holds = Arc::new(AtomicU64::new(0));
            let inside = Arc::new(AtomicBool::new(false));
            let stop = Arc::new(AtomicBool::new(false));
            let looping = {
                let (hold, holds, inside, stop) =
                    (Arc::clone(&hold), Arc::clone(&holds), Arc::clone(&inside), Arc::clone(&stop));
                std::thread::spawn(move || {
                    // A plain lock may starve the probe writer until the looper stops.
                    // Allow enough holds to observe a bypass without waiting indefinitely.
                    for _ in 0..MAX_HOLDS_PER_TRIAL {
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        hold(&holds, &inside);
                    }
                })
            };
            while !inside.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            let before = holds.load(Ordering::Acquire);
            let after = take(&holds);
            stop.store(true, Ordering::Release);
            looping.join().unwrap();
            counts.push(after - before);
        }
        counts
    }

    /// A WRITER WAITING FOR A SHARD GETS IT BEFORE THE NEXT FAIRLY RELEASED HOLD. One thread takes
    /// back-to-back 2 ms holds through `with_shard_mut_fair`, as a sliced maintenance pass does;
    /// another asks for one plain write hold while the first is inside a hold. At most one hold may
    /// START between that request and its grant. CONTROL: the same loop over a plain `std` lock,
    /// which lets the releasing thread take it straight back, must show two or more, or this
    /// instrument cannot see the starvation it guards against.
    #[test]
    fn a_waiting_writer_gets_the_shard_before_the_next_fair_hold() {
        use std::sync::atomic::Ordering;
        const TRIALS: usize = 40;
        let states = Arc::new(ShardStateRegistry::default());
        states.replace(1, 0_u64);
        let looped = Arc::clone(&states);
        let fair = holds_started_while_a_writer_waits(
            TRIALS,
            move |holds, inside| {
                looped.with_shard_mut_fair(1, |_| {
                    holds.fetch_add(1, Ordering::AcqRel);
                    inside.store(true, Ordering::Release);
                    std::thread::sleep(Duration::from_millis(2));
                });
            },
            |holds| states.with_shard_mut(1, |_| holds.load(Ordering::Acquire)),
        );
        let plain = Arc::new(RwLock::new(0_u64));
        let looped = Arc::clone(&plain);
        let control = holds_started_while_a_writer_waits(
            TRIALS,
            move |holds, inside| {
                let _guard = looped.write().unwrap();
                holds.fetch_add(1, Ordering::AcqRel);
                inside.store(true, Ordering::Release);
                std::thread::sleep(Duration::from_millis(2));
            },
            |holds| {
                let _guard = plain.write().unwrap();
                holds.load(Ordering::Acquire)
            },
        );
        println!("holds started while one writer waited: fair max {:?}, std max {:?}",
            fair.iter().max(), control.iter().max());
        // ONE hold is allowed under a fair release: the hold in progress can end and the next start
        // in the instant between the writer reading its count and queueing. Two or more means the
        // looping thread took the lock back while the writer was already queued.
        assert!(
            control.iter().any(|&count| count >= 2),
            "CONTROL: a plain lock never let the looping thread take it back twice over {TRIALS} trials, \
             so this test cannot see a writer being passed over: {control:?}"
        );
        assert!(
            fair.iter().all(|&count| count <= 1),
            "a waiting writer was passed over by later maintenance holds: {fair:?}"
        );
    }

    #[test]
    fn coherent_mutation_visits_owners_in_key_order() {
        let states = ShardStateRegistry::default();
        states.replace(2, 20_u64);
        states.replace(1, 10);
        states.with_all_shards_mut(|all| {
            assert_eq!(all.keys().copied().collect::<Vec<_>>(), [1, 2]);
            for value in all.values_mut() {
                **value += 1;
            }
        });
        states.with_all_shards_read(|all| assert_eq!(all.values().map(|value| **value).sum::<u64>(), 32));
    }

    /// A SHARD LOOKUP DOES NOT WAIT FOR A MEMBERSHIP CHANGE. The membership lock is held for write,
    /// as a load or an unload in progress holds it, while another thread looks a loaded shard up and
    /// changes it: that must finish, and must take no registry lock.
    #[test]
    fn a_lookup_does_not_wait_for_a_membership_change() {
        let states = Arc::new(ShardStateRegistry::default());
        states.replace(1, 10_u64);
        let held = states.membership.write().unwrap();
        let (done, completed) = mpsc::channel();
        let peer = Arc::clone(&states);
        let worker = std::thread::spawn(move || {
            let (_, measurements) = diagnostics::measure_shard_locks(|| {
                peer.with_shard_mut(1, |state| *state.unwrap() += 1);
            });
            done.send(measurements).unwrap();
        });
        let finished = completed.recv_timeout(Duration::from_secs(5));
        drop(held);
        worker.join().unwrap();
        let measurements = finished.expect("a shard lookup waited for a membership change");
        assert_eq!(measurements.times(RegistryLookup, false).acquired, 0);
        states.with_all_shards_read(|all| assert_eq!(**all.get(&1).unwrap(), 11));
    }

    /// Parks the publish of one registry, between its copy of the map and its store, once.
    static PUBLISH_PAUSE: Mutex<Option<(usize, mpsc::Sender<()>, mpsc::Receiver<()>)>> = Mutex::new(None);

    pub(super) fn pause_publish(registry: usize) {
        let taken = {
            let mut pause = PUBLISH_PAUSE.lock().unwrap();
            match pause.as_ref() {
                Some((target, _, _)) if *target == registry => pause.take(),
                _ => None,
            }
        };
        if let Some((_, reached, release)) = taken {
            let _ = reached.send(());
            let _ = release.recv_timeout(Duration::from_secs(10));
        }
    }

    /// A RETIREMENT AND A LOAD DO NOT LOSE EACH OTHER'S CHANGE, AND A HANDLE TAKEN WITHOUT A LOCK
    /// NEVER WRITES INTO A RETIRED SHARD. A command takes shard 1's handle with no lock and writes
    /// through it; shard 1 is then retired, its publish parked between copying the map and storing
    /// it, while another thread loads shard 2. The load must wait for the retirement -- membership
    /// changes are serialised -- so shard 2 survives the retirement's store. The old handle then
    /// sees its shard gone (`None`), never a state to write into, and a fresh lookup finds nothing.
    #[test]
    fn a_retirement_and_a_load_do_not_lose_each_others_change() {
        let states = Arc::new(ShardStateRegistry::default());
        states.replace(1, 10_u64);
        let old = states.handle(1).expect("shard 1 is loaded");
        old.with_write(|state| *state.unwrap() += 1);

        let (reached_tx, reached) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        *PUBLISH_PAUSE.lock().unwrap() = Some((Arc::as_ptr(&states) as usize, reached_tx, release_rx));
        let retirer = Arc::clone(&states);
        let retiring = old.clone();
        let retire = std::thread::spawn(move || retirer.retire_if_current(&retiring));
        reached.recv_timeout(Duration::from_secs(5)).expect("the retirement never reached its publish");
        let loader = Arc::clone(&states);
        let load = std::thread::spawn(move || loader.replace(2, 20_u64));
        // The load is given time to publish over the parked retirement, if nothing stops it.
        std::thread::sleep(Duration::from_millis(300));
        release.send(()).unwrap();
        let retired = retire.join().expect("the retirement panicked");
        assert_eq!(load.join().expect("the load panicked"), None);

        assert_eq!(retired, Some(11), "the retirement did not take the state the command wrote");
        assert_eq!(states.shard_ids(), vec![2], "a membership change was lost: the load and the retirement overwrote each other");
        assert!(old.with_write(|state| state.is_none()), "a handle to a retired shard still reached a state to write into");
        assert!(states.handle(1).is_none(), "a retired shard is still found");
    }
}
