// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ACCESS RECORD BEHIND THE BLOCK CACHE'S DISK TIER: AN ADAPTIVE REPLACEMENT LIST OF KEYS.
//!
//! It holds no bytes. Every put, lookup and removal of the block cache is recorded here, and the
//! disk tier's writer asks it for the least recent keys of its two data lists -- blocks seen once
//! (the fetch list) and blocks seen again (the active list), alternately -- to copy to disk while
//! they are still in memory.
//!
//! The algorithm, with the paper's names: T1/T2 are the fetch and active data lists, B1/B2 their
//! ghost lists, `p` the fetch list's capacity and `c` the whole.
//!   * I: a key in T1 or T2 moves to the head of T2.
//!   * II: a key in B1 raises `p` by max(1, b2/b1) (at most `c`), replaces, and goes to T2.
//!   * III: a key in B2 lowers `p` by max(1, b1/b2) (at least 0), replaces, and goes to T2.
//!   * IV: a new key. When T1+B1 holds `c` keys, the oldest of B1 goes and a replace follows, or,
//!     with B1 empty, the oldest of T1 goes. Otherwise, when all four hold at least `c`, the oldest
//!     of B2 goes once they hold `2c`, and a replace follows. The key then goes to T1.
//!   * Replace moves the oldest of T1 to B1 when T1 is over `p` (or at `p` after a B2 hit), and the
//!     oldest of T2 to B2 otherwise.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// A list of keys, most recent first, with removal by key.
#[derive(Debug, Default)]
struct KeyList {
    capacity: usize,
    index: HashMap<Arc<str>, usize>,
    arena: Vec<Option<(Arc<str>, Option<usize>, Option<usize>)>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl KeyList {
    fn new(capacity: usize) -> Self {
        Self { capacity, ..Self::default() }
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    fn unlink(&mut self, at: usize) -> Arc<str> {
        let (key, prev, next) = self.arena[at].take().expect("a linked slot");
        match prev {
            Some(prev) => self.arena[prev].as_mut().expect("linked").2 = next,
            None => self.head = next,
        }
        match next {
            Some(next) => self.arena[next].as_mut().expect("linked").1 = prev,
            None => self.tail = prev,
        }
        self.free.push(at);
        self.index.remove(&key);
        key
    }

    /// Inserts `key` at the head, first removing it if present.
    fn put(&mut self, key: Arc<str>) {
        self.delete(&key);
        let slot = (key.clone(), None, self.head);
        let at = match self.free.pop() {
            Some(at) => {
                self.arena[at] = Some(slot);
                at
            }
            None => {
                self.arena.push(Some(slot));
                self.arena.len() - 1
            }
        };
        match self.head {
            Some(old) => self.arena[old].as_mut().expect("linked").1 = Some(at),
            None => self.tail = Some(at),
        }
        self.head = Some(at);
        self.index.insert(key, at);
    }

    fn delete(&mut self, key: &str) -> bool {
        match self.index.get(key).copied() {
            Some(at) => {
                self.unlink(at);
                true
            }
            None => false,
        }
    }

    /// Up to `size` keys from the tail, oldest first.
    fn tail(&self, size: usize) -> Vec<Arc<str>> {
        let mut keys = Vec::with_capacity(size.min(self.len()));
        let mut at = self.tail;
        while let (Some(here), true) = (at, keys.len() < size) {
            let (key, prev, _) = self.arena[here].as_ref().expect("linked");
            keys.push(key.clone());
            at = *prev;
        }
        keys
    }

    fn evict_one(&mut self) -> Option<Arc<str>> {
        self.tail.map(|at| self.unlink(at))
    }
}

/// A data list and its ghost list (T1+B1 or T2+B2).
#[derive(Debug)]
struct GhostList {
    data: KeyList,
    ghost: KeyList,
}

impl GhostList {
    fn new(capacity: usize) -> Self {
        Self { data: KeyList::new(capacity), ghost: KeyList::new(capacity) }
    }

    fn set_capacity(&mut self, capacity: usize) {
        self.data.capacity = capacity;
        self.ghost.capacity = capacity;
    }

    fn capacity(&self) -> usize {
        self.data.capacity
    }

    fn total(&self) -> usize {
        self.data.len() + self.ghost.len()
    }

    /// Removes `key` from the data list, and then from the ghost list -- the ghost only when the
    /// data removal found it, exactly as the access record has always behaved.
    fn delete(&mut self, key: &str) -> bool {
        self.data.delete(key) && self.ghost.delete(key)
    }

    /// Where `key` was, removing it: `Some(false)` from data, `Some(true)` from the ghost.
    fn pop(&mut self, key: &str) -> Option<bool> {
        if self.data.delete(key) {
            Some(false)
        } else if self.ghost.delete(key) {
            Some(true)
        } else {
            None
        }
    }

    /// Moves the oldest data key to the ghost list.
    fn downgrade(&mut self) {
        if let Some(key) = self.data.evict_one() {
            self.ghost.put(key);
        }
    }
}

#[derive(Debug)]
struct ArcList {
    capacity: usize,
    fetch: GhostList,
    active: GhostList,
}

impl ArcList {
    fn new(capacity: usize) -> Self {
        Self { capacity, fetch: GhostList::new(capacity / 2), active: GhostList::new(capacity - capacity / 2) }
    }

    fn total(&self) -> usize {
        self.fetch.total() + self.active.total()
    }

    fn replace(&mut self, key_in_active_ghost: bool) {
        let t1 = self.fetch.data.len();
        let p = self.fetch.capacity();
        if t1 != 0 && (t1 > p || (key_in_active_ghost && t1 == p)) {
            self.fetch.downgrade();
        } else {
            self.active.downgrade();
        }
    }

    /// Records an access; `true` when `key` was in T1 or T2.
    fn access(&mut self, key: Arc<str>) -> bool {
        let popped = match self.fetch.pop(&key) {
            Some(ghost) => Some((false, ghost)),
            None => self.active.pop(&key).map(|ghost| (true, ghost)),
        };
        match popped {
            None => {
                let c = self.capacity;
                if self.fetch.total() >= c {
                    if self.fetch.data.len() < c {
                        self.fetch.ghost.evict_one();
                        self.replace(false);
                    } else {
                        self.fetch.data.evict_one();
                    }
                } else if self.total() >= c {
                    if self.total() >= 2 * c {
                        self.active.ghost.evict_one();
                    }
                    self.replace(false);
                }
                self.fetch.data.put(key);
                false
            }
            Some((in_active, true)) => {
                let c = self.capacity as i64;
                let mut p = self.fetch.capacity() as i64;
                let mut b1 = self.fetch.ghost.len() as i64;
                let mut b2 = self.active.ghost.len() as i64;
                if in_active {
                    b2 += 1;
                    p = (p - (b1 / b2).max(1)).max(0);
                } else {
                    b1 += 1;
                    p = (p + (b2 / b1).max(1)).min(c);
                }
                self.fetch.set_capacity(p as usize);
                self.active.set_capacity(self.capacity - p as usize);
                self.replace(in_active);
                self.active.data.put(key);
                false
            }
            Some((_, false)) => {
                self.active.data.put(key);
                true
            }
        }
    }

    fn delete(&mut self, key: &str) -> bool {
        self.fetch.delete(key) || self.active.delete(key)
    }
}

/// The access record, behind one lock.
#[derive(Debug)]
pub(crate) struct AccessArc(Mutex<ArcList>);

impl AccessArc {
    pub(crate) fn new(item_capacity: usize) -> Self {
        Self(Mutex::new(ArcList::new(item_capacity)))
    }

    fn list(&self) -> std::sync::MutexGuard<'_, ArcList> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A put or a lookup: both are one access. An empty key is not recorded.
    pub(crate) fn access(&self, key: Arc<str>) -> bool {
        if key.is_empty() {
            return false;
        }
        self.list().access(key)
    }

    pub(crate) fn delete(&self, key: &str) -> bool {
        self.list().delete(key)
    }

    /// Up to `size` of the oldest keys seen once.
    pub(crate) fn fetch_tail(&self, size: usize) -> Vec<Arc<str>> {
        self.list().fetch.data.tail(size)
    }

    /// Up to `size` of the oldest keys seen again.
    pub(crate) fn active_tail(&self, size: usize) -> Vec<Arc<str>> {
        self.list().active.data.tail(size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn k(s: &str) -> Arc<str> {
        Arc::from(s)
    }

    /// A NEW KEY GOES TO THE FETCH LIST; A SECOND ACCESS MOVES IT TO THE ACTIVE LIST.
    #[test]
    fn a_key_seen_twice_moves_from_the_fetch_list_to_the_active_list() {
        let arc = AccessArc::new(4);
        assert!(!arc.access(k("a")));
        assert_eq!(arc.fetch_tail(10), vec![k("a")]);
        assert!(arc.access(k("a")));
        assert!(arc.fetch_tail(10).is_empty());
        assert_eq!(arc.active_tail(10), vec![k("a")]);
    }

    /// THE TAIL IS THE OLDEST FIRST, CUT AT THE ASKED SIZE.
    #[test]
    fn a_tail_is_the_oldest_keys_first() {
        let arc = AccessArc::new(10);
        for key in ["a", "b", "c"] {
            arc.access(k(key));
        }
        assert_eq!(arc.fetch_tail(2), vec![k("a"), k("b")]);
    }

    /// A FULL FETCH LIST WITH NO GHOSTS DROPS ITS OLDEST KEY (CASE IV-A.2).
    #[test]
    fn a_fetch_list_holding_c_keys_drops_its_oldest_for_a_new_one() {
        let arc = AccessArc::new(2);
        arc.access(k("a"));
        arc.access(k("b"));
        arc.access(k("c"));
        assert_eq!(arc.fetch_tail(10), vec![k("b"), k("c")]);
    }

    /// A GHOST HIT GROWS ITS LIST'S SHARE AND LANDS THE KEY IN THE ACTIVE LIST (CASE II).
    #[test]
    fn a_fetch_ghost_hit_lands_the_key_in_the_active_list() {
        let arc = AccessArc::new(4);
        for key in ["a", "b", "c"] {
            arc.access(k(key));
        }
        // Make the active list non-empty, then push the fetch list over its share of 2 so a
        // replace moves its oldest ("a") to the ghost list.
        arc.access(k("c"));
        arc.access(k("d"));
        arc.access(k("e"));
        let ghosted = !arc.fetch_tail(10).contains(&k("a")) && !arc.active_tail(10).contains(&k("a"));
        assert!(ghosted, "control: a was not moved out of the data lists");
        assert!(!arc.access(k("a")), "a ghost hit is a miss");
        assert!(arc.active_tail(10).contains(&k("a")));
    }

    /// A DELETE REMOVES A KEY FROM THE DATA LISTS.
    #[test]
    fn a_deleted_key_leaves_the_tails() {
        let arc = AccessArc::new(4);
        arc.access(k("a"));
        arc.access(k("b"));
        arc.delete("a");
        assert_eq!(arc.fetch_tail(10), vec![k("b")]);
    }
}
