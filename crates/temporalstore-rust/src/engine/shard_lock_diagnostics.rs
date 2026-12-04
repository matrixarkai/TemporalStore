// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::cell::{Cell, RefCell};
use std::ops::{Deref, DerefMut};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};
use std::time::Instant;

/// Physical lock sites, separate from the existing callback hold probe.
#[repr(usize)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardLockSite {
    RegistryLookup,
    RegistryLifecycle,
    OwnerAccess,
    OwnerLifecycle,
    CoherentRegistry,
    CoherentTry,
    CoherentWait,
    WalWriter,
    WalBufferedAdmission,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardLockTimes {
    pub acquired: u64,
    pub would_block: u64,
    /// Bucket zero counts 0 ns; bucket i counts 2^(i-1)..2^i ns, exclusive at the upper end.
    pub wait_buckets: [u64; 65],
    pub hold_buckets: [u64; 65],
    pub wait_total_ns: u64,
    pub hold_total_ns: u64,
    pub wait_max_ns: u64,
    pub hold_max_ns: u64,
}

impl ShardLockTimes {
    const EMPTY: Self = Self {
        acquired: 0,
        would_block: 0,
        wait_buckets: [0; 65],
        hold_buckets: [0; 65],
        wait_total_ns: 0,
        hold_total_ns: 0,
        wait_max_ns: 0,
        hold_max_ns: 0,
    };
}

/// One thread's measurements. Enable separately on each worker being measured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardLockDiagnostics {
    sites: [[ShardLockTimes; 2]; ShardLockSite::WalBufferedAdmission as usize + 1],
    active_guards: u64,
    pub busy_retries: u64,
    pub membership_retries: u64,
}

impl ShardLockDiagnostics {
    const EMPTY: Self = Self {
        sites: [const { [const { ShardLockTimes::EMPTY }; 2] }; ShardLockSite::WalBufferedAdmission as usize + 1],
        active_guards: 0,
        busy_retries: 0,
        membership_retries: 0,
    };

    pub fn times(&self, site: ShardLockSite, write: bool) -> &ShardLockTimes {
        &self.sites[site as usize][usize::from(write)]
    }
}

thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static REPORT: RefCell<Option<Box<ShardLockDiagnostics>>> = const { RefCell::new(None) };
}

/// Measure physical acquisitions and guard lifetimes on the calling thread for one operation.
/// This scope is independent of the callback hold probe. Nested scopes on one thread are invalid.
/// Start the scope outside the operation's locks. Registry guards stay inside the registry.
/// The scope rejects an operation if a measured guard is still alive when it returns.
pub fn measure_shard_locks<R>(run: impl FnOnce() -> R) -> (R, ShardLockDiagnostics) {
    assert!(!ENABLED.with(Cell::get), "nested shard lock diagnostics");
    REPORT.with(|report| *report.borrow_mut() = Some(Box::new(ShardLockDiagnostics::EMPTY)));
    ENABLED.with(|enabled| enabled.set(true));
    struct Disable;
    impl Drop for Disable {
        fn drop(&mut self) {
            ENABLED.with(|enabled| enabled.set(false));
            REPORT.with(|report| drop(report.borrow_mut().take()));
        }
    }
    let scope = Disable;
    let value = run();
    let report = REPORT.with(|report| {
        let mut report = report.borrow_mut();
        assert_eq!(report.as_ref().expect("active diagnostics").active_guards, 0,
            "measured shard lock escaped its diagnostics scope");
        report.take().expect("active diagnostics")
    });
    drop(scope);
    (value, *report)
}

/// Measure on this worker unless a caller already owns its diagnostic scope.
/// `None` means the outer scope owns the observations, not that no locks were acquired.
pub fn measure_shard_locks_if_unmeasured<R>(
    run: impl FnOnce() -> R,
) -> (R, Option<ShardLockDiagnostics>) {
    if ENABLED.with(Cell::get) {
        (run(), None)
    } else {
        let (value, report) = measure_shard_locks(run);
        (value, Some(report))
    }
}

#[inline]
fn start() -> Option<Instant> {
    ENABLED.with(Cell::get).then(Instant::now)
}

fn record(site: ShardLockSite, write: bool, acquired: bool, update: impl FnOnce(&mut ShardLockTimes)) {
    REPORT.with(|report| {
        if let Some(report) = report.borrow_mut().as_mut() {
            if acquired {
                report.active_guards += 1;
            } else {
                report.active_guards -= 1;
            }
            update(&mut report.sites[site as usize][usize::from(write)]);
        }
    });
}

fn ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

fn bucket(ns: u64) -> usize {
    (u64::BITS - ns.leading_zeros()) as usize
}

pub(super) fn retry(busy: bool) {
    if ENABLED.with(Cell::get) {
        REPORT.with(|report| {
            let mut report = report.borrow_mut();
            let report = report.as_mut().expect("active diagnostics");
            let count = if busy { &mut report.busy_retries } else { &mut report.membership_retries };
            *count = count.saturating_add(1);
        });
    }
}

#[derive(Debug)]
pub(crate) struct Observed<G> {
    guard: Option<G>,
    timing: Option<(Instant, ShardLockSite, bool)>,
}

impl<G> Observed<G> {
    fn new(guard: G, attempt: Option<Instant>, site: ShardLockSite, write: bool) -> Self {
        let timing = attempt.map(|attempt| {
            let acquired = Instant::now();
            let elapsed = ns(acquired.duration_since(attempt));
            record(site, write, true, |times| {
                times.acquired = times.acquired.saturating_add(1);
                times.wait_total_ns = times.wait_total_ns.saturating_add(elapsed);
                times.wait_max_ns = times.wait_max_ns.max(elapsed);
                let count = &mut times.wait_buckets[bucket(elapsed)];
                *count = count.saturating_add(1);
            });
            (acquired, site, write)
        });
        Self { guard: Some(guard), timing }
    }
}

impl<G: Deref> Deref for Observed<G> {
    type Target = G::Target;

    fn deref(&self) -> &Self::Target {
        self.guard.as_deref().expect("live lock guard")
    }
}

impl<G: DerefMut> DerefMut for Observed<G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.as_deref_mut().expect("live lock guard")
    }
}

impl<G> Drop for Observed<G> {
    fn drop(&mut self) {
        drop(self.guard.take());
        if let Some((acquired, site, write)) = self.timing {
            let elapsed = ns(acquired.elapsed());
            record(site, write, false, |times| {
                times.hold_total_ns = times.hold_total_ns.saturating_add(elapsed);
                times.hold_max_ns = times.hold_max_ns.max(elapsed);
                let count = &mut times.hold_buckets[bucket(elapsed)];
                *count = count.saturating_add(1);
            });
        }
    }
}

pub(crate) type DiagnosticMutexGuard<'a, T> = Observed<std::sync::MutexGuard<'a, T>>;

/// Keeps the original mutex, including poison and nonblocking acquisition semantics.
#[derive(Debug)]
pub(crate) struct DiagnosticMutex<T> {
    lock: std::sync::Mutex<T>,
    site: ShardLockSite,
}

impl<T> DiagnosticMutex<T> {
    pub(crate) fn new(value: T, site: ShardLockSite) -> Self {
        Self { lock: std::sync::Mutex::new(value), site }
    }

    #[cfg(test)]
    pub(crate) fn clear_poison(&self) {
        self.lock.clear_poison();
    }

    pub(crate) fn lock(&self) -> std::sync::LockResult<DiagnosticMutexGuard<'_, T>> {
        let attempt = start();
        match self.lock.lock() {
            Ok(guard) => Ok(Observed::new(guard, attempt, self.site, true)),
            Err(error) => Err(std::sync::PoisonError::new(
                Observed::new(error.into_inner(), attempt, self.site, true))),
        }
    }

    pub(crate) fn try_lock(&self) -> std::sync::TryLockResult<DiagnosticMutexGuard<'_, T>> {
        let attempt = start();
        match self.lock.try_lock() {
            Ok(guard) => Ok(Observed::new(guard, attempt, self.site, true)),
            Err(TryLockError::WouldBlock) => {
                would_block_at(attempt, self.site, true);
                Err(TryLockError::WouldBlock)
            }
            Err(TryLockError::Poisoned(error)) => Err(TryLockError::Poisoned(
                std::sync::PoisonError::new(Observed::new(error.into_inner(), attempt, self.site, true)))),
        }
    }
}

#[inline]
pub(super) fn read<T>(lock: &RwLock<T>, site: ShardLockSite) -> Observed<RwLockReadGuard<'_, T>> {
    let attempt = start();
    let guard = lock.read().expect(poison_message(site));
    Observed::new(guard, attempt, site, false)
}

#[inline]
pub(super) fn write<T>(lock: &RwLock<T>, site: ShardLockSite) -> Observed<RwLockWriteGuard<'_, T>> {
    let attempt = start();
    let guard = lock.write().expect(poison_message(site));
    Observed::new(guard, attempt, site, true)
}

fn poison_message(site: ShardLockSite) -> &'static str {
    match site {
        ShardLockSite::RegistryLookup | ShardLockSite::RegistryLifecycle | ShardLockSite::CoherentRegistry =>
            "shard registry lock poisoned",
        _ => "shard state lock poisoned",
    }
}

pub(super) fn try_read<T>(lock: &RwLock<T>) -> Option<Observed<RwLockReadGuard<'_, T>>> {
    let attempt = start();
    match lock.try_read() {
        Ok(guard) => Some(Observed::new(guard, attempt, ShardLockSite::CoherentTry, false)),
        Err(TryLockError::WouldBlock) => {
            would_block(attempt, false);
            None
        }
        Err(TryLockError::Poisoned(_)) => panic!("shard state lock poisoned"),
    }
}

pub(super) fn try_write<T>(lock: &RwLock<T>) -> Option<Observed<RwLockWriteGuard<'_, T>>> {
    let attempt = start();
    match lock.try_write() {
        Ok(guard) => Some(Observed::new(guard, attempt, ShardLockSite::CoherentTry, true)),
        Err(TryLockError::WouldBlock) => {
            would_block(attempt, true);
            None
        }
        Err(TryLockError::Poisoned(_)) => panic!("shard state lock poisoned"),
    }
}

/// A SHARD'S STATE LOCK. A `parking_lot` lock, so a counted maintenance hold can hand the lock to
/// the writer already waiting for it (`unlock_fair`) instead of taking it straight back for its next
/// hold -- the order a single owner thread gives a command queued behind a step. Plus a POISON FLAG:
/// `parking_lot` never poisons, and the shard lock must stay fail-stop as `std`'s was. A panic while
/// the write guard is held sets the flag, and every later acquire panics with the same message.
pub(super) struct StateLock<T> {
    lock: parking_lot::RwLock<T>,
    poisoned: std::sync::atomic::AtomicBool,
}

impl<T> StateLock<T> {
    pub(super) fn new(value: T) -> Self {
        Self { lock: parking_lot::RwLock::new(value), poisoned: std::sync::atomic::AtomicBool::new(false) }
    }

    fn check_poison(&self) {
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            panic!("shard state lock poisoned");
        }
    }

    pub(super) fn read(&self) -> StateRead<'_, T> {
        let guard = self.lock.read();
        self.check_poison();
        StateRead(guard)
    }

    pub(super) fn write(&self) -> StateWrite<'_, T> {
        let guard = self.lock.write();
        self.check_poison();
        StateWrite { guard: Some(guard), poisoned: &self.poisoned, fair: false }
    }

    pub(super) fn try_read(&self) -> Option<StateRead<'_, T>> {
        let guard = self.lock.try_read()?;
        self.check_poison();
        Some(StateRead(guard))
    }

    pub(super) fn try_write(&self) -> Option<StateWrite<'_, T>> {
        let guard = self.lock.try_write()?;
        self.check_poison();
        Some(StateWrite { guard: Some(guard), poisoned: &self.poisoned, fair: false })
    }
}

pub(super) struct StateRead<'a, T>(parking_lot::RwLockReadGuard<'a, T>);

impl<T> Deref for StateRead<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

pub(super) struct StateWrite<'a, T> {
    guard: Option<parking_lot::RwLockWriteGuard<'a, T>>,
    poisoned: &'a std::sync::atomic::AtomicBool,
    fair: bool,
}

impl<T> Deref for StateWrite<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.guard.as_deref().expect("live shard state guard")
    }
}

impl<T> DerefMut for StateWrite<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.guard.as_deref_mut().expect("live shard state guard")
    }
}

impl<T> Drop for StateWrite<'_, T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.poisoned.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(guard) = self.guard.take() {
            if self.fair {
                parking_lot::RwLockWriteGuard::unlock_fair(guard);
            } else {
                drop(guard);
            }
        }
    }
}

impl<T> Observed<StateWrite<'_, T>> {
    /// Release this write hold FAIRLY: a writer already waiting gets the lock before this thread
    /// can take it again.
    pub(super) fn release_fair(mut self) {
        if let Some(guard) = self.guard.as_mut() {
            guard.fair = true;
        }
    }
}

#[inline]
pub(super) fn state_read<T>(lock: &StateLock<T>, site: ShardLockSite) -> Observed<StateRead<'_, T>> {
    let attempt = start();
    let guard = lock.read();
    Observed::new(guard, attempt, site, false)
}

#[inline]
pub(super) fn state_write<T>(lock: &StateLock<T>, site: ShardLockSite) -> Observed<StateWrite<'_, T>> {
    let attempt = start();
    let guard = lock.write();
    Observed::new(guard, attempt, site, true)
}

pub(super) fn state_try_read<T>(lock: &StateLock<T>) -> Option<Observed<StateRead<'_, T>>> {
    let attempt = start();
    match lock.try_read() {
        Some(guard) => Some(Observed::new(guard, attempt, ShardLockSite::CoherentTry, false)),
        None => {
            would_block(attempt, false);
            None
        }
    }
}

pub(super) fn state_try_write<T>(lock: &StateLock<T>) -> Option<Observed<StateWrite<'_, T>>> {
    let attempt = start();
    match lock.try_write() {
        Some(guard) => Some(Observed::new(guard, attempt, ShardLockSite::CoherentTry, true)),
        None => {
            would_block(attempt, true);
            None
        }
    }
}

fn would_block(attempt: Option<Instant>, write: bool) {
    would_block_at(attempt, ShardLockSite::CoherentTry, write);
}

fn would_block_at(attempt: Option<Instant>, site: ShardLockSite, write: bool) {
    if attempt.is_some() {
        REPORT.with(|report| {
            let mut report = report.borrow_mut();
            let report = report.as_mut().expect("active diagnostics");
            let times = &mut report.sites[site as usize][usize::from(write)];
            times.would_block = times.would_block.saturating_add(1);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_physical_mutex_diagnostics_allocate_no_report_and_keep_try_lock_semantics() {
        let lock = DiagnosticMutex::new(7, ShardLockSite::WalWriter);
        let guard = lock.lock().unwrap();
        assert!(guard.timing.is_none());
        assert!(matches!(lock.try_lock(), Err(TryLockError::WouldBlock)));
        assert!(REPORT.with(|report| report.borrow().is_none()));
        drop(guard);
        assert_eq!(*lock.try_lock().unwrap(), 7);
        assert!(start().is_none());
    }

    #[test]
    fn physical_mutex_diagnostics_count_success_busy_and_poisoned_guard_lifetimes() {
        let lock = DiagnosticMutex::new(7, ShardLockSite::WalWriter);
        let (_, counted) = measure_shard_locks(|| {
            let guard = lock.lock().unwrap();
            assert!(matches!(lock.try_lock(), Err(TryLockError::WouldBlock)));
            drop(guard);
            assert_eq!(*lock.try_lock().unwrap(), 7);
        });
        let times = counted.times(ShardLockSite::WalWriter, true);
        assert_eq!(times.acquired, 2);
        assert_eq!(times.would_block, 1);
        assert_eq!(times.wait_buckets.iter().sum::<u64>(), 2);
        assert_eq!(times.hold_buckets.iter().sum::<u64>(), 2);
        assert!(counted.times(ShardLockSite::WalBufferedAdmission, true).acquired == 0);
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = lock.lock().unwrap();
            panic!("poison the actual underlying mutex");
        }));
        assert!(failed.is_err());
        let (_, poisoned) = measure_shard_locks(|| {
            let guard = match lock.lock() {
                Err(error) => error.into_inner(),
                Ok(_) => panic!("diagnostics cleared mutex poison"),
            };
            assert_eq!(*guard, 7);
            drop(guard);
            match lock.try_lock() {
                Err(TryLockError::Poisoned(error)) => assert_eq!(*error.into_inner(), 7),
                _ => panic!("try_lock lost the poison result"),
            };
        });
        assert_eq!(poisoned.times(ShardLockSite::WalWriter, true).acquired, 2);
        assert_eq!(poisoned.times(ShardLockSite::WalWriter, true).hold_buckets.iter().sum::<u64>(), 2);
        lock.clear_poison();
        assert_eq!(*lock.lock().unwrap(), 7);
    }

    #[test]
    fn disabled_diagnostics_take_no_timestamp_or_report_buffer() {
        let lock = RwLock::new(7);
        assert!(start().is_none());
        let guard = read(&lock, ShardLockSite::OwnerAccess);
        assert!(guard.timing.is_none());
        assert_eq!(*guard, 7);
        drop(guard);
        assert!(REPORT.with(|report| report.borrow().is_none()));
    }

    #[test]
    fn diagnostic_scope_resets_after_panic_and_between_measurements() {
        let lock = RwLock::new(7);
        let aborted = std::panic::catch_unwind(|| measure_shard_locks(|| {
            let _guard = read(&lock, ShardLockSite::OwnerAccess);
            panic!("interrupt measured callback");
        }));
        assert!(aborted.is_err());
        assert!(start().is_none());
        assert!(REPORT.with(|report| report.borrow().is_none()));
        let (value, first) = measure_shard_locks(|| *read(&lock, ShardLockSite::OwnerAccess));
        assert_eq!(value, 7);
        assert_eq!(first.times(ShardLockSite::OwnerAccess, false).acquired, 1);
        let (_, empty) = measure_shard_locks(|| ());
        assert_eq!(empty, ShardLockDiagnostics::EMPTY);
        let (_, second) = measure_shard_locks(|| {
            *write(&lock, ShardLockSite::OwnerAccess) = 8;
        });
        assert_eq!(second.times(ShardLockSite::OwnerAccess, false).acquired, 0);
        assert_eq!(second.times(ShardLockSite::OwnerAccess, true).acquired, 1);
    }

    #[test]
    fn diagnostic_scope_rejects_an_escaping_guard() {
        let lock = RwLock::new(7);
        let escaped = std::panic::catch_unwind(|| {
            measure_shard_locks(|| read(&lock, ShardLockSite::OwnerAccess))
        });
        let panic = escaped.err().expect("guard escaped its measured scope");
        assert!(panic.downcast_ref::<String>().is_some_and(|message| {
            message.contains("measured shard lock escaped its diagnostics scope")
        }));
        assert!(lock.try_write().is_ok());
        assert!(REPORT.with(|report| report.borrow().is_none()));
    }

    #[test]
    fn optional_worker_measurement_keeps_outer_observations_without_a_false_zero() {
        let lock = RwLock::new(7);
        let ((value, nested), outer) = measure_shard_locks(|| {
            measure_shard_locks_if_unmeasured(|| *read(&lock, ShardLockSite::OwnerAccess))
        });
        assert_eq!(value, 7);
        assert!(nested.is_none());
        assert_eq!(outer.times(ShardLockSite::OwnerAccess, false).acquired, 1);
        let (value, own) = measure_shard_locks_if_unmeasured(|| {
            *read(&lock, ShardLockSite::OwnerAccess)
        });
        assert_eq!(value, 7);
        assert_eq!(own.unwrap().times(ShardLockSite::OwnerAccess, false).acquired, 1);
    }
}
