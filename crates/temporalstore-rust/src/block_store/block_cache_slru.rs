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
//!   the tails of WARM and then HOT are evicted. Every entry evicted this way is handed back to the
//!   caller, which spills it to the disk tier.
//! * A maintainer pass, every two seconds, keeps HOT under 20% and WARM under 40% of each segment:
//!   from the tail of HOT an ACTIVE entry goes to WARM and any other to COLD; from the tail of WARM
//!   an ACTIVE entry goes back to the head of WARM and any other to COLD; then, while the segment is
//!   over its share, an ACTIVE COLD tail goes to WARM and any other is dropped. A moved entry's flag
//!   is reset. A segment another thread holds is skipped until the next pass.
//! * An entry costs its key's bytes plus its value's.
//!
//! Each segment's lists and index sit behind one lock, so a lookup takes one of 256 locks.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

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
struct Node {
    key: Arc<str>,
    /// The bytes, when this tier holds them in memory; `None` for a disk tier entry whose bytes
    /// are on the device.
    value: Option<Arc<[u8]>>,
    size: usize,
    list: usize,
    flag: u8,
    prev: Option<usize>,
    next: Option<usize>,
}

impl Node {
    fn charge(&self) -> usize {
        self.key.len() + self.size
    }
}

/// What a put or a removal pushed out: the key, and its bytes when the tier held them.
pub(crate) type Evicted = (Arc<str>, Option<Arc<[u8]>>);

/// One segment: an index and three doubly linked lists over one arena. `head` is the most recent
/// end of a list, `tail` the end entries leave from.
#[derive(Debug, Default)]
struct Segment {
    index: HashMap<Arc<str>, usize>,
    arena: Vec<Option<Node>>,
    free: Vec<usize>,
    head: [Option<usize>; 3],
    tail: [Option<usize>; 3],
    list_used: [usize; 3],
    used: usize,
}

impl Segment {
    fn node(&self, at: usize) -> &Node {
        self.arena[at].as_ref().expect("a linked slot holds a node")
    }

    fn node_mut(&mut self, at: usize) -> &mut Node {
        self.arena[at].as_mut().expect("a linked slot holds a node")
    }

    fn unlink(&mut self, at: usize) {
        let (list, prev, next, charge) = {
            let node = self.node(at);
            (node.list, node.prev, node.next, node.charge())
        };
        match prev {
            Some(prev) => self.node_mut(prev).next = next,
            None => self.head[list] = next,
        }
        match next {
            Some(next) => self.node_mut(next).prev = prev,
            None => self.tail[list] = prev,
        }
        self.list_used[list] -= charge;
        let node = self.node_mut(at);
        node.prev = None;
        node.next = None;
    }

    fn push_front(&mut self, at: usize, list: usize) {
        let old_head = self.head[list];
        let charge = {
            let node = self.node_mut(at);
            node.list = list;
            node.prev = None;
            node.next = old_head;
            node.charge()
        };
        match old_head {
            Some(old) => self.node_mut(old).prev = Some(at),
            None => self.tail[list] = Some(at),
        }
        self.head[list] = Some(at);
        self.list_used[list] += charge;
    }

    /// Moves `at` to the head of `list`, its flag reset to INIT.
    fn move_to(&mut self, at: usize, list: usize) {
        self.unlink(at);
        self.node_mut(at).flag = INIT;
        self.push_front(at, list);
    }

    /// Removes `at` from its list and the index, returning its key and value.
    fn erase(&mut self, at: usize) -> Evicted {
        self.unlink(at);
        let node = self.arena[at].take().expect("a linked slot holds a node");
        self.used -= node.charge();
        self.index.remove(&node.key);
        self.free.push(at);
        (node.key, node.value)
    }

    fn insert(&mut self, key: Arc<str>, value: Option<Arc<[u8]>>, size: usize) {
        if let Some(at) = self.index.get(&key).copied() {
            self.erase(at);
        }
        let node = Node { key: key.clone(), value, size, list: HOT, flag: INIT, prev: None, next: None };
        self.used += node.charge();
        let at = match self.free.pop() {
            Some(at) => {
                self.arena[at] = Some(node);
                at
            }
            None => {
                self.arena.push(Some(node));
                self.arena.len() - 1
            }
        };
        self.push_front(at, HOT);
        self.index.insert(key, at);
    }

    /// The put-time eviction: COLD first (ACTIVE to WARM, others out), then the WARM and HOT tails.
    fn evict(&mut self, limit: usize, evicted: &mut Vec<Evicted>) {
        if self.used < limit {
            return;
        }
        while self.used > limit {
            let Some(at) = self.tail[COLD] else { break };
            if self.node(at).flag == ACTIVE {
                self.move_to(at, WARM);
            } else {
                evicted.push(self.erase(at));
            }
        }
        for list in [WARM, HOT] {
            while self.used > limit {
                let Some(at) = self.tail[list] else { break };
                evicted.push(self.erase(at));
            }
        }
    }

    /// One maintainer pass over this segment. Entries it drops are not spilled, and are returned
    /// so a disk tier can delete their bytes.
    fn maintain(&mut self, limit: usize, dropped: &mut Vec<Evicted>) {
        let hot_limit = limit * HOT_PCT / 100;
        while self.list_used[HOT] > hot_limit {
            let Some(at) = self.tail[HOT] else { break };
            let to = if self.node(at).flag == ACTIVE { WARM } else { COLD };
            self.move_to(at, to);
        }
        let warm_limit = limit * WARM_PCT / 100;
        while self.list_used[WARM] > warm_limit {
            let Some(at) = self.tail[WARM] else { break };
            let to = if self.node(at).flag == ACTIVE { WARM } else { COLD };
            self.move_to(at, to);
        }
        while self.used > limit {
            let Some(at) = self.tail[COLD] else { break };
            if self.node(at).flag == ACTIVE {
                self.move_to(at, WARM);
            } else {
                dropped.push(self.erase(at));
            }
        }
    }
}

/// What the maintainer does with the entries it drops (a disk tier deletes their bytes).
pub(crate) type OnDrop = Box<dyn Fn(Vec<Evicted>) + Send + Sync>;

struct Shared {
    segments: Vec<Mutex<Segment>>,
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
    fn maintain_all(&self, wait: bool) {
        let limit = self.bytes_each_segment.load(Ordering::Acquire);
        let mut dropped = Vec::new();
        for segment in &self.segments {
            let guard = if wait { Some(segment.lock().unwrap_or_else(std::sync::PoisonError::into_inner)) } else { segment.try_lock().ok() };
            if let Some(mut segment) = guard {
                segment.maintain(limit, &mut dropped);
            }
        }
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
            segments: (0..segments).map(|_| Mutex::new(Segment::default())).collect(),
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
                    shared.maintain_all(false);
                    let stop = shared.stop.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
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

    fn segment(&self, key: &str) -> &Mutex<Segment> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let n = self.shared.segments.len();
        &self.shared.segments[(hasher.finish() as usize) & (n - 1)]
    }

    fn lock(&self, key: &str) -> std::sync::MutexGuard<'_, Segment> {
        self.segment(key).lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The value under `key`, stepping its flag INIT -> FETCHED -> ACTIVE. `None` when absent, or
    /// when the entry's bytes are on the device (see [`SlruTier::lookup`]).
    pub(crate) fn get(&self, key: &str) -> Option<Arc<[u8]>> {
        self.lookup(key).flatten()
    }

    /// Whether `key` is held, stepping its flag: `Some(Some(bytes))` when this tier holds the
    /// bytes, `Some(None)` when they are on the device.
    pub(crate) fn lookup(&self, key: &str) -> Option<Option<Arc<[u8]>>> {
        let mut segment = self.lock(key);
        let at = *segment.index.get(key)?;
        let node = segment.node_mut(at);
        if node.flag != ACTIVE {
            node.flag = if node.flag != FETCHED { FETCHED } else { ACTIVE };
        }
        Some(node.value.clone())
    }

    /// Whether `key` is held, without touching its flag.
    pub(crate) fn peek(&self, key: &str) -> bool {
        self.lock(key).index.contains_key(key)
    }

    /// The bytes held under `key`, without touching its flag.
    pub(crate) fn peek_value(&self, key: &str) -> Option<Arc<[u8]>> {
        let segment = self.lock(key);
        let at = *segment.index.get(key)?;
        segment.node(at).value.clone()
    }

    /// Inserts at the head of HOT and evicts the segment back under its share, returning what the
    /// eviction pushed out (for the disk tier).
    pub(crate) fn put(&self, key: Arc<str>, value: Arc<[u8]>) -> Vec<(Arc<str>, Arc<[u8]>)> {
        let size = value.len();
        self.put_entry(key, Some(value), size)
            .into_iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect()
    }

    /// Inserts an entry of `size` bytes, held here (`Some`) or on the device (`None`), and evicts
    /// the segment back under its share.
    pub(crate) fn put_entry(&self, key: Arc<str>, value: Option<Arc<[u8]>>, size: usize) -> Vec<Evicted> {
        let limit = self.shared.bytes_each_segment.load(Ordering::Acquire);
        let mut evicted = Vec::new();
        let mut segment = self.lock(&key);
        segment.insert(key, value, size);
        segment.evict(limit, &mut evicted);
        evicted
    }

    pub(crate) fn remove(&self, key: &str) -> bool {
        let mut segment = self.lock(key);
        match segment.index.get(key).copied() {
            Some(at) => {
                segment.erase(at);
                true
            }
            None => false,
        }
    }

    /// Bytes held, keys and values.
    pub(crate) fn used(&self) -> usize {
        self.shared.segments.iter().map(|segment| segment.lock().unwrap_or_else(std::sync::PoisonError::into_inner).used).sum()
    }

    /// One maintainer pass over every segment, waiting for each.
    pub(crate) fn maintain_now(&self) {
        self.shared.maintain_all(true);
    }

    #[cfg(test)]
    fn position(&self, key: &str) -> Option<(usize, u8)> {
        let segment = self.lock(key);
        let at = *segment.index.get(key)?;
        let node = segment.node(at);
        Some((node.list, node.flag))
    }
}

impl Drop for SlruTier {
    fn drop(&mut self) {
        self.shared.running.store(false, Ordering::Release);
        *self.shared.stop.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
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
        // HOT keeps the two newest (d, c); a was ACTIVE, so WARM; b was not, so COLD.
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
        // Over by 10: the COLD tail is a, which is ACTIVE and goes to WARM; then b is evicted.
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
        tier.put(Arc::from("big"), value(20)); // 113 bytes: the put evicts down to the share
        assert!(tier.used() <= 100, "{}", tier.used());
        tier.maintain_now();
        assert!(tier.used() <= 100);
    }

    /// A REPLACED KEY IS CHARGED ONCE.
    #[test]
    fn a_replaced_key_is_charged_once() {
        let tier = SlruTier::new(1000, false);
        tier.put(Arc::from("k"), value(10));
        tier.put(Arc::from("k"), value(20));
        assert_eq!(tier.used(), 21);
        assert_eq!(tier.get("k").map(|v| v.len()), Some(20));
    }
}
