// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE BLOCK CACHE'S MEMORY TIER: A SEGMENTED LRU WITH THREE LISTS PER SEGMENT.
//!
//! * The capacity is split evenly over 256 segments (one segment when the capacity is smaller than
//!   that), and a key's segment is its hash masked to the segment count.
//! * Each segment keeps three lists: HOT, WARM and COLD. A new entry goes to the head of HOT with
//!   its flag at INIT; a lookup moves the flag INIT -> FETCHED -> ACTIVE and moves nothing.
//! * A put that leaves its segment over its share evicts at once: from the tail of COLD an ACTIVE
//!   entry goes to the head of WARM (flag reset) and any other entry is evicted; when COLD runs out
//!   the tails of WARM and then HOT are evicted. Every entry evicted this way is handed to the
//!   caller's spill WHILE THE COLD LIST AND THE INDEX ARE STILL LOCKED, so the next tier holds it
//!   before any reader of this segment can miss it here.
//! * A maintainer pass, every two seconds, keeps HOT under 20% and WARM under 40% of each segment:
//!   from the tail of HOT an ACTIVE entry goes to WARM and any other to COLD; from the tail of WARM
//!   an ACTIVE entry goes back to the head of WARM and any other to COLD; then, while the segment is
//!   over its share, an ACTIVE COLD tail goes to WARM and any other is dropped. A moved entry's flag
//!   is reset. Every lock the pass takes is a try-lock, one entry at a time, and a segment that is
//!   busy is left for the next pass.
//! * An entry costs its key's bytes plus its value's.
//!
//! LOCKS. Each segment has an index behind a read-write lock and each of its three lists behind a
//! mutex of its own; the byte counts are atomics. A lookup takes the index's read lock alone and
//! steps the flag atomically -- no list lock. A put takes the index's write lock and then the HOT
//! list's. Eviction holds a list's lock and TRY-locks the index, retrying while it is busy, so the
//! two orders never wait on each other. A move between two lists holds the source list's lock and
//! try-locks the destination's.

use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockWriteGuard};

pub(crate) const NUM_SEGMENTS: usize = 256;
pub(crate) const HOT_PCT: usize = 20;
pub(crate) const WARM_PCT: usize = 40;
pub(crate) const MAINTAINER_INTERVAL: std::time::Duration = std::time::Duration::from_millis(2000);

const HOT: usize = 0;
const WARM: usize = 1;
const COLD: usize = 2;

const INIT: u8 = 4;
const FETCHED: u8 = 8;
const ACTIVE: u8 = 16;

#[derive(Debug)]
struct Entry {
    key: Arc<str>,
    /// The bytes, when this tier holds them in memory; `None` for a disk tier entry whose bytes
    /// are on the device.
    value: Option<Arc<[u8]>>,
    size: usize,
    flag: AtomicU8,
    /// The list the entry is on and its position there. Changed only under that list's lock.
    list: AtomicU8,
    seq: AtomicU64,
}

impl Entry {
    fn charge(&self) -> usize {
        self.key.len() + self.size
    }

    fn step(&self) {
        let _ = self.flag.fetch_update(Ordering::AcqRel, Ordering::Acquire, |flag| match flag {
            ACTIVE => None,
            FETCHED => Some(ACTIVE),
            _ => Some(FETCHED),
        });
    }
}

/// What a put or a removal pushed out: the key, and its bytes when the tier held them.
pub(crate) type Evicted = (Arc<str>, Option<Arc<[u8]>>);

/// One list: entries by position, the oldest (the tail) first.
#[derive(Debug, Default)]
struct List {
    order: BTreeMap<u64, Arc<Entry>>,
}

#[derive(Debug, Default)]
struct Segment {
    index: RwLock<HashMap<Arc<str>, Arc<Entry>>>,
    lists: [Mutex<List>; 3],
    list_used: [AtomicUsize; 3],
    used: AtomicUsize,
    next_seq: AtomicU64,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn try_lock<T>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    match mutex.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}

impl Segment {
    fn write_index(&self) -> RwLockWriteGuard<'_, HashMap<Arc<str>, Arc<Entry>>> {
        self.index.write().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn try_write_index(&self) -> Option<RwLockWriteGuard<'_, HashMap<Arc<str>, Arc<Entry>>>> {
        match self.index.try_write() {
            Ok(guard) => Some(guard),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    fn lookup(&self, key: &str) -> Option<Arc<Entry>> {
        self.index.read().unwrap_or_else(std::sync::PoisonError::into_inner).get(key).cloned()
    }

    /// Puts `entry` at the head of `list`, whose lock the caller holds.
    fn push_head(&self, list: usize, guard: &mut List, entry: Arc<Entry>) {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        entry.list.store(list as u8, Ordering::Release);
        entry.seq.store(seq, Ordering::Release);
        self.list_used[list].fetch_add(entry.charge(), Ordering::AcqRel);
        guard.order.insert(seq, entry);
    }

    /// Takes `entry` off `list`, whose lock the caller holds. `false` when it is not there.
    fn unlink(&self, list: usize, guard: &mut List, entry: &Entry) -> bool {
        let seq = entry.seq.load(Ordering::Acquire);
        match guard.order.get(&seq) {
            Some(held) if std::ptr::eq(Arc::as_ptr(held), entry) => {
                guard.order.remove(&seq);
                self.list_used[list].fetch_sub(entry.charge(), Ordering::AcqRel);
                true
            }
            _ => false,
        }
    }

    /// Takes `entry` off whichever list holds it, locking that list (retrying if it moves).
    fn unlink_anywhere(&self, entry: &Entry) {
        loop {
            let list = entry.list.load(Ordering::Acquire) as usize;
            let mut guard = lock(&self.lists[list]);
            if entry.list.load(Ordering::Acquire) as usize == list {
                self.unlink(list, &mut guard, entry);
                return;
            }
        }
    }

    /// Moves the tail of `from` to the head of `to`, its flag reset. The caller holds `from`;
    /// `to` is try-locked. `false` when `to` is busy.
    fn move_tail(&self, from: usize, from_guard: &mut List, to: usize) -> bool {
        let Some((_, entry)) = from_guard.order.first_key_value().map(|(seq, entry)| (*seq, Arc::clone(entry))) else {
            return true;
        };
        if from == to {
            self.unlink(from, from_guard, &entry);
            entry.flag.store(INIT, Ordering::Release);
            self.push_head(to, from_guard, entry);
            return true;
        }
        let Some(mut to_guard) = try_lock(&self.lists[to]) else { return false };
        self.unlink(from, from_guard, &entry);
        entry.flag.store(INIT, Ordering::Release);
        self.push_head(to, &mut to_guard, entry);
        true
    }

    /// The put-time eviction. COLD first (ACTIVE to WARM, others out), then the WARM and HOT
    /// tails. Each evicted entry is spilled while its list and the index are still locked.
    fn evict(&self, limit: usize, spill: &mut dyn FnMut(Evicted)) {
        if self.used.load(Ordering::Acquire) < limit {
            return;
        }
        for list in [COLD, WARM, HOT] {
            while self.used.load(Ordering::Acquire) > limit {
                let mut guard = lock(&self.lists[list]);
                let Some(entry) = guard.order.first_key_value().map(|(_, entry)| Arc::clone(entry)) else { break };
                if list == COLD && entry.flag.load(Ordering::Acquire) == ACTIVE {
                    if !self.move_tail(COLD, &mut guard, WARM) {
                        drop(guard);
                        std::thread::yield_now();
                    }
                    continue;
                }
                let Some(mut index) = self.try_write_index() else {
                    drop(guard);
                    std::thread::yield_now();
                    continue;
                };
                self.unlink(list, &mut guard, &entry);
                if index.get(&entry.key).is_some_and(|held| Arc::ptr_eq(held, &entry)) {
                    index.remove(&entry.key);
                }
                self.used.fetch_sub(entry.charge(), Ordering::AcqRel);
                spill((Arc::clone(&entry.key), entry.value.clone()));
                drop(index);
                drop(guard);
            }
        }
    }

    /// One maintainer pass. Every lock is a try-lock; a busy segment is left for the next pass.
    /// Returns what it dropped (not spilled).
    fn maintain(&self, limit: usize, dropped: &mut Vec<Evicted>) {
        let hot_limit = limit * HOT_PCT / 100;
        while self.list_used[HOT].load(Ordering::Acquire) > hot_limit {
            let Some(mut guard) = try_lock(&self.lists[HOT]) else { return };
            let Some(entry) = guard.order.first_key_value().map(|(_, entry)| Arc::clone(entry)) else { break };
            let to = if entry.flag.load(Ordering::Acquire) == ACTIVE { WARM } else { COLD };
            if !self.move_tail(HOT, &mut guard, to) {
                return;
            }
        }
        let warm_limit = limit * WARM_PCT / 100;
        let mut rotations = 0usize;
        while self.list_used[WARM].load(Ordering::Acquire) > warm_limit {
            let Some(mut guard) = try_lock(&self.lists[WARM]) else { return };
            let Some(entry) = guard.order.first_key_value().map(|(_, entry)| Arc::clone(entry)) else { break };
            let to = if entry.flag.load(Ordering::Acquire) == ACTIVE { WARM } else { COLD };
            // An all-ACTIVE WARM would rotate forever; a full turn of it is enough for one pass.
            if to == WARM {
                rotations += 1;
                if rotations > guard.order.len() {
                    break;
                }
            }
            if !self.move_tail(WARM, &mut guard, to) {
                return;
            }
        }
        while self.used.load(Ordering::Acquire) > limit {
            let Some(mut guard) = try_lock(&self.lists[COLD]) else { return };
            let Some(entry) = guard.order.first_key_value().map(|(_, entry)| Arc::clone(entry)) else { break };
            if entry.flag.load(Ordering::Acquire) == ACTIVE {
                if !self.move_tail(COLD, &mut guard, WARM) {
                    return;
                }
                continue;
            }
            let Some(mut index) = self.try_write_index() else { return };
            self.unlink(COLD, &mut guard, &entry);
            if index.get(&entry.key).is_some_and(|held| Arc::ptr_eq(held, &entry)) {
                index.remove(&entry.key);
            }
            self.used.fetch_sub(entry.charge(), Ordering::AcqRel);
            dropped.push((Arc::clone(&entry.key), entry.value.clone()));
        }
    }
}

/// What the maintainer does with the entries it drops (a disk tier deletes their bytes).
pub(crate) type OnDrop = Box<dyn Fn(Vec<Evicted>) + Send + Sync>;

struct Shared {
    segments: Vec<Segment>,
    bytes_each_segment: AtomicUsize,
    stop: Mutex<bool>,
    wake: Condvar,
    running: AtomicBool,
    on_drop: Option<OnDrop>,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shared").field("segments", &self.segments.len()).finish_non_exhaustive()
    }
}

impl Shared {
    fn maintain_all(&self) {
        let limit = self.bytes_each_segment.load(Ordering::Acquire);
        let mut dropped = Vec::new();
        for segment in &self.segments {
            segment.maintain(limit, &mut dropped);
        }
        // The bytes of a dropped disk entry are deleted after every lock is released.
        if let (Some(on_drop), false) = (self.on_drop.as_ref(), dropped.is_empty()) {
            on_drop(dropped);
        }
    }
}

/// The memory tier. Dropping it stops and joins its maintainer.
#[derive(Debug)]
pub(crate) struct SlruTier {
    shared: Arc<Shared>,
    maintainer: Option<std::thread::JoinHandle<()>>,
}

impl SlruTier {
    /// A tier of `capacity` bytes. `maintainer` starts the two-second pass; tests drive
    /// [`SlruTier::maintain_now`] instead.
    pub(crate) fn new(capacity: usize, maintainer: bool) -> Self {
        Self::with_drop(capacity, maintainer, None)
    }

    /// A tier whose maintainer hands what it drops to `on_drop`.
    pub(crate) fn with_drop(capacity: usize, maintainer: bool, on_drop: Option<OnDrop>) -> Self {
        let segments = if capacity < NUM_SEGMENTS { 1 } else { NUM_SEGMENTS };
        let shared = Arc::new(Shared {
            segments: (0..segments).map(|_| Segment::default()).collect(),
            bytes_each_segment: AtomicUsize::new(capacity / segments),
            stop: Mutex::new(false),
            wake: Condvar::new(),
            running: AtomicBool::new(maintainer),
            on_drop,
        });
        let maintainer = maintainer.then(|| {
            let shared = Arc::clone(&shared);
            std::thread::Builder::new()
                .name("block-cache-slru".into())
                .spawn(move || loop {
                    shared.maintain_all();
                    let stop = lock(&shared.stop);
                    let (stop, _) = shared
                        .wake
                        .wait_timeout_while(stop, MAINTAINER_INTERVAL, |stop| !*stop)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if *stop {
                        break;
                    }
                })
                .expect("spawn the block cache maintainer")
        });
        Self { shared, maintainer }
    }

    pub(crate) fn segment_count(&self) -> usize {
        self.shared.segments.len()
    }

    fn segment(&self, key: &str) -> &Segment {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let n = self.shared.segments.len();
        &self.shared.segments[(hasher.finish() as usize) & (n - 1)]
    }

    /// The value under `key`, stepping its flag INIT -> FETCHED -> ACTIVE. `None` when absent, or
    /// when the entry's bytes are on the device (see [`SlruTier::lookup`]).
    pub(crate) fn get(&self, key: &str) -> Option<Arc<[u8]>> {
        self.lookup(key).flatten()
    }

    /// Whether `key` is held, stepping its flag: `Some(Some(bytes))` when this tier holds the
    /// bytes, `Some(None)` when they are on the device. Takes the index's read lock only.
    pub(crate) fn lookup(&self, key: &str) -> Option<Option<Arc<[u8]>>> {
        let entry = self.segment(key).lookup(key)?;
        entry.step();
        Some(entry.value.clone())
    }

    /// Whether `key` is held, without touching its flag.
    pub(crate) fn peek(&self, key: &str) -> bool {
        self.segment(key).lookup(key).is_some()
    }

    /// The bytes held under `key`, without touching its flag.
    pub(crate) fn peek_value(&self, key: &str) -> Option<Arc<[u8]>> {
        self.segment(key).lookup(key)?.value.clone()
    }

    /// Inserts at the head of HOT and evicts the segment back under its share, returning what the
    /// eviction pushed out.
    pub(crate) fn put(&self, key: Arc<str>, value: Arc<[u8]>) -> Vec<(Arc<str>, Arc<[u8]>)> {
        let size = value.len();
        self.put_entry(key, Some(value), size)
            .into_iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect()
    }

    /// Inserts an entry of `size` bytes, held here (`Some`) or on the device (`None`), and evicts
    /// the segment back under its share, returning what the eviction pushed out.
    pub(crate) fn put_entry(&self, key: Arc<str>, value: Option<Arc<[u8]>>, size: usize) -> Vec<Evicted> {
        let mut evicted = Vec::new();
        self.put_spilling(key, value, size, &mut |entry| evicted.push(entry));
        evicted
    }

    /// Inserts and evicts, handing each evicted entry to `spill` while the list it left and the
    /// segment's index are still locked.
    pub(crate) fn put_spilling(
        &self,
        key: Arc<str>,
        value: Option<Arc<[u8]>>,
        size: usize,
        spill: &mut dyn FnMut(Evicted),
    ) {
        let limit = self.shared.bytes_each_segment.load(Ordering::Acquire);
        let segment = self.segment(&key);
        let entry = Arc::new(Entry {
            key: Arc::clone(&key),
            value,
            size,
            flag: AtomicU8::new(INIT),
            list: AtomicU8::new(HOT as u8),
            seq: AtomicU64::new(0),
        });
        {
            let mut index = segment.write_index();
            if let Some(old) = index.remove(&key) {
                segment.unlink_anywhere(&old);
                segment.used.fetch_sub(old.charge(), Ordering::AcqRel);
            }
            segment.used.fetch_add(entry.charge(), Ordering::AcqRel);
            index.insert(key, Arc::clone(&entry));
            let mut hot = lock(&segment.lists[HOT]);
            segment.push_head(HOT, &mut hot, entry);
        }
        segment.evict(limit, spill);
    }

    pub(crate) fn remove(&self, key: &str) -> bool {
        let segment = self.segment(key);
        let mut index = segment.write_index();
        let Some(entry) = index.remove(key) else { return false };
        segment.unlink_anywhere(&entry);
        segment.used.fetch_sub(entry.charge(), Ordering::AcqRel);
        true
    }

    /// Bytes held, keys and values. Read from the segments' counters; takes no lock.
    pub(crate) fn used(&self) -> usize {
        self.shared.segments.iter().map(|segment| segment.used.load(Ordering::Acquire)).sum()
    }

    /// One maintainer pass over every segment.
    pub(crate) fn maintain_now(&self) {
        self.shared.maintain_all();
    }

    #[cfg(test)]
    fn position(&self, key: &str) -> Option<(usize, u8)> {
        let entry = self.segment(key).lookup(key)?;
        Some((entry.list.load(Ordering::Acquire) as usize, entry.flag.load(Ordering::Acquire)))
    }
}

impl Drop for SlruTier {
    fn drop(&mut self) {
        self.shared.running.store(false, Ordering::Release);
        *lock(&self.shared.stop) = true;
        self.shared.wake.notify_all();
        if let Some(maintainer) = self.maintainer.take() {
            let _ = maintainer.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(n: usize) -> Arc<[u8]> {
        Arc::from(vec![1u8; n])
    }

    /// 256 SEGMENTS, ONE WHEN THE CAPACITY IS SMALLER THAN THAT, AND AN EVEN SHARE EACH.
    #[test]
    fn the_tier_has_two_hundred_fifty_six_segments_and_one_below_that_many_bytes() {
        assert_eq!(SlruTier::new(1 << 20, false).segment_count(), 256);
        assert_eq!(SlruTier::new(255, false).segment_count(), 1);
        assert_eq!(SlruTier::new(1 << 20, false).shared.bytes_each_segment.load(Ordering::Relaxed), (1 << 20) / 256);
    }

    /// A NEW ENTRY GOES TO HOT AT INIT; LOOKUPS STEP ITS FLAG TO FETCHED, THEN ACTIVE, AND MOVE
    /// NOTHING; A PEEK TOUCHES NOTHING.
    #[test]
    fn a_new_entry_is_hot_and_lookups_step_its_flag_without_moving_it() {
        let tier = SlruTier::new(100, false);
        tier.put(Arc::from("k"), value(10));
        assert_eq!(tier.position("k"), Some((HOT, INIT)));
        assert!(tier.peek("k"));
        assert_eq!(tier.position("k"), Some((HOT, INIT)), "a peek stepped the flag");
        tier.get("k");
        assert_eq!(tier.position("k"), Some((HOT, FETCHED)));
        tier.get("k");
        assert_eq!(tier.position("k"), Some((HOT, ACTIVE)));
        tier.get("k");
        assert_eq!(tier.position("k"), Some((HOT, ACTIVE)));
    }

    /// THE MAINTAINER: HOT OVER 20% SENDS AN ACTIVE TAIL TO WARM AND ANY OTHER TO COLD; WARM OVER
    /// 40% SENDS A NON-ACTIVE TAIL TO COLD; A MOVE RESETS THE FLAG.
    #[test]
    fn the_maintainer_moves_hot_tails_by_their_flag_and_resets_it() {
        // One segment of 100 bytes: hot limit 20, warm limit 40. Each entry costs 1 + 9 = 10.
        let tier = SlruTier::new(100, false);
        for key in ["a", "b", "c", "d"] {
            tier.put(Arc::from(key), value(9));
        }
        tier.get("a");
        tier.get("a");
        tier.maintain_now();
        assert_eq!(tier.position("d"), Some((HOT, INIT)));
        assert_eq!(tier.position("c"), Some((HOT, INIT)));
        assert_eq!(tier.position("a"), Some((WARM, INIT)));
        assert_eq!(tier.position("b"), Some((COLD, INIT)));
    }

    /// A PUT OVER THE SHARE EVICTS FROM COLD, PROMOTING ACTIVE COLD ENTRIES TO WARM, THEN FROM THE
    /// TAILS OF WARM AND HOT, AND HANDS BACK WHAT IT EVICTED.
    #[test]
    fn a_put_over_the_share_evicts_cold_first_and_saves_an_active_cold_entry() {
        let tier = SlruTier::new(50, false);
        for key in ["a", "b", "c", "d", "e"] {
            tier.put(Arc::from(key), value(9));
        }
        tier.maintain_now(); // hot limit 10: a, b, c, d leave HOT for COLD
        assert_eq!(tier.position("a"), Some((COLD, INIT)));
        tier.get("a");
        tier.get("a"); // a is ACTIVE in COLD
        let evicted = tier.put(Arc::from("f"), value(9));
        let names: Vec<&str> = evicted.iter().map(|(key, _)| &**key).collect();
        assert_eq!(names, vec!["b"]);
        assert_eq!(tier.position("a"), Some((WARM, INIT)));
        assert!(tier.used() <= 50);
    }

    /// THE MAINTAINER DROPS COLD ENTRIES TO BRING A SEGMENT UNDER ITS SHARE.
    #[test]
    fn the_maintainer_drops_cold_entries_over_the_share() {
        let tier = SlruTier::new(100, false);
        for i in 0..10 {
            tier.put(Arc::from(format!("{i}")), value(9));
        }
        assert_eq!(tier.used(), 100);
        tier.remove("0");
        tier.put(Arc::from("big"), value(20));
        assert!(tier.used() <= 100, "{}", tier.used());
        tier.maintain_now();
        assert!(tier.used() <= 100);
    }

    /// A REPLACED KEY IS CHARGED ONCE.
    #[test]
    fn a_replaced_key_is_charged_once() {
        // The replacement must fit in its segment, while charging both values
        // would exceed that segment's share.
        let tier = SlruTier::new(NUM_SEGMENTS * 21, false);
        tier.put(Arc::from("k"), value(10));
        assert_eq!(tier.used(), 11);
        tier.put(Arc::from("k"), value(20));
        assert_eq!(tier.used(), 21);
        assert_eq!(tier.get("k").map(|v| v.len()), Some(20));
    }

    /// A LOOKUP TAKES NO LIST LOCK: it answers while every list of its segment is held.
    #[test]
    fn a_lookup_answers_while_every_list_of_its_segment_is_held() {
        let tier = SlruTier::new(100, false);
        tier.put(Arc::from("k"), value(10));
        let segment = tier.segment("k");
        let held = [lock(&segment.lists[HOT]), lock(&segment.lists[WARM]), lock(&segment.lists[COLD])];
        assert_eq!(tier.get("k").map(|v| v.len()), Some(10));
        assert!(tier.peek("k"));
        drop(held);
        assert_eq!(tier.position("k"), Some((HOT, FETCHED)));
    }

    /// AN EVICTED ENTRY IS SPILLED BEFORE ITS SEGMENT'S INDEX IS RELEASED: a reader that waits for
    /// the index cannot miss it in both places.
    #[test]
    fn an_evicted_entry_is_spilled_while_the_index_is_still_locked() {
        let tier = SlruTier::new(30, false);
        tier.put(Arc::from("a"), value(9));
        tier.put(Arc::from("b"), value(9));
        tier.put(Arc::from("c"), value(9));
        let segment = tier.segment("a");
        let mut saw_index_locked = Vec::new();
        tier.put_spilling(Arc::from("d"), Some(value(9)), 9, &mut |(key, _)| {
            saw_index_locked.push((key, segment.index.try_read().is_err()));
        });
        assert!(!saw_index_locked.is_empty());
        assert!(saw_index_locked.iter().all(|(_, locked)| *locked), "{saw_index_locked:?}");
    }

    /// THE MAINTAINER SKIPS A BUSY SEGMENT: with its HOT list held, a pass moves nothing there.
    #[test]
    fn the_maintainer_skips_a_segment_whose_list_is_held() {
        let tier = SlruTier::new(100, false);
        for key in ["a", "b", "c", "d"] {
            tier.put(Arc::from(key), value(9));
        }
        let segment = tier.segment("a");
        let hot = lock(&segment.lists[HOT]);
        tier.maintain_now();
        drop(hot);
        for key in ["a", "b", "c", "d"] {
            assert_eq!(tier.position(key).map(|(list, _)| list), Some(HOT), "{key} moved while HOT was held");
        }
    }
}
