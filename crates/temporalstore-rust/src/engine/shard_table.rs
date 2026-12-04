// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A PER-SHARD TABLE A COMMAND READS WITHOUT A LOCK.
//!
//! Every command read its shard's config and serving facts (recovering, read-only, routing range)
//! through engine-wide `RwLock`s -- the config one inside the shard write guard, with the whole
//! config cloned -- so commands for unrelated shards met on those locks, and a writer on one shard
//! (a `set_config`, a load, a recovery flag) held every shard's commands. A table is now published
//! whole through an atomic pointer: a reader loads the current table with no lock and keeps it for
//! as long as it reads. Writers -- rare: config changes, loads, reloads, recovery transitions,
//! unloads -- are serialised on a writer-only mutex, change a COPY and publish it when done, so a
//! reader never waits for one and never sees a half-made change.
//!
//! `read()` and `write()` keep the shape of the lock they replace (each returns `Ok`, so a call
//! site's `.expect(..)` stays as it was): `read()` takes NO lock, and `write()`'s guard publishes
//! its copy when it is dropped.

use std::collections::HashMap;
use std::convert::Infallible;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arc_swap::{ArcSwap, Guard};

use crate::types::ShardId;

pub(crate) struct ShardTable<V> {
    current: ArcSwap<HashMap<ShardId, V>>,
    writer: Mutex<()>,
}

impl<V> Default for ShardTable<V> {
    fn default() -> Self {
        Self { current: ArcSwap::from_pointee(HashMap::new()), writer: Mutex::new(()) }
    }
}

impl<V> std::fmt::Debug for ShardTable<V> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ShardTable").field("shards", &self.current.load().len()).finish()
    }
}

/// A writer's copy of the table, published when the guard is dropped.
pub(crate) struct ShardTableWrite<'a, V> {
    table: &'a ShardTable<V>,
    next: Option<HashMap<ShardId, V>>,
    _writer: Option<MutexGuard<'a, ()>>,
}

impl<V> Deref for ShardTableWrite<'_, V> {
    type Target = HashMap<ShardId, V>;
    fn deref(&self) -> &Self::Target {
        self.next.as_ref().expect("a shard table write is published only on drop")
    }
}

impl<V> DerefMut for ShardTableWrite<'_, V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.next.as_mut().expect("a shard table write is published only on drop")
    }
}

impl<V> Drop for ShardTableWrite<'_, V> {
    fn drop(&mut self) {
        let retired = self.next.take().map(|next| self.table.current.swap(Arc::new(next)));
        // Publish before unlocking, but destroy the displaced map after unlocking.
        // A removed value may release resources or reenter this table on its final drop.
        drop(self._writer.take());
        drop(retired);
    }
}

impl<V: Clone> ShardTable<V> {
    /// The table as published now. NO LOCK: a writer in progress is not waited for, and its change
    /// is seen by the next `read()` after it publishes.
    pub(crate) fn read(&self) -> Result<Guard<Arc<HashMap<ShardId, V>>>, Infallible> {
        Ok(self.current.load())
    }

    /// A copy of the table to change, serialised with every other writer and published on drop.
    pub(crate) fn write(&self) -> Result<ShardTableWrite<'_, V>, Infallible> {
        let writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let next = HashMap::clone(&self.current.load());
        Ok(ShardTableWrite { table: self, next: Some(next), _writer: Some(writer) })
    }

    /// The shard's entry as published now. No lock.
    pub(crate) fn get(&self, shard_id: ShardId) -> Option<V> {
        self.current.load().get(&shard_id).cloned()
    }

    /// Reads the shard's entry in place. No lock.
    pub(crate) fn with<R>(&self, shard_id: ShardId, read: impl FnOnce(Option<&V>) -> R) -> R {
        let table = self.current.load();
        read(table.get(&shard_id))
    }

    /// Changes the table as one writer step, published when `change` returns.
    pub(crate) fn update<R>(&self, change: impl FnOnce(&mut HashMap<ShardId, V>) -> R) -> R {
        let mut table = self.write().unwrap_or_else(|never| match never {});
        change(&mut table)
    }

    pub(crate) fn insert(&self, shard_id: ShardId, value: V) {
        self.update(|table| {
            table.insert(shard_id, value);
        });
    }

    pub(crate) fn remove(&self, shard_id: ShardId) {
        self.update(|table| {
            table.remove(&shard_id);
        });
    }

    /// Holds the writer side, as a writer in progress would, for a test that a reader does not wait.
    #[cfg(test)]
    pub(crate) fn hold_writer_for_test(&self) -> MutexGuard<'_, ()> {
        self.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<V: Clone + Default> ShardTable<V> {
    /// Gives the shard the default entry unless it has one.
    pub(crate) fn ensure(&self, shard_id: ShardId) {
        if self.current.load().contains_key(&shard_id) {
            return;
        }
        self.update(|table| {
            table.entry(shard_id).or_default();
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_sees_the_old_table_until_the_writer_publishes() {
        let table = ShardTable::<u32>::default();
        table.insert(1, 10);
        let mut write = table.write().unwrap();
        write.insert(1, 11);
        assert_eq!(table.get(1), Some(10), "a reader saw a write that was not yet published");
        drop(write);
        assert_eq!(table.get(1), Some(11));
        table.remove(1);
        assert_eq!(table.get(1), None);
    }

    #[test]
    fn a_reader_does_not_wait_for_a_held_writer() {
        let table = ShardTable::<u32>::default();
        table.insert(7, 70);
        let _held = table.hold_writer_for_test();
        assert_eq!(table.with(7, |value| value.copied()), Some(70));
        assert_eq!(table.read().unwrap().get(&7), Some(&70));
    }

    #[test]
    fn a_removed_value_drops_after_publication_without_the_directory_writer() {
        use std::sync::{mpsc, Weak};
        struct Probe {
            id: u64,
            table: Weak<ShardTable<Arc<Probe>>>,
            done: mpsc::Sender<(bool, bool, bool)>,
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                if self.id != 1 { return; }
                let table = self.table.upgrade().expect("table remains live through removal");
                let unlocked = match table.writer.try_lock() {
                    Ok(held) => { drop(held); true }
                    Err(_) => false,
                };
                let published = table.get(1).is_none();
                if unlocked {
                    let peer = table.get(2).expect("retained peer");
                    table.insert(3, peer);
                }
                let reentered = table.get(3).is_some_and(|value| value.id == 2);
                self.done.send((unlocked, published, reentered)).unwrap();
            }
        }
        let table = Arc::new(ShardTable::default());
        let (tx, rx) = mpsc::channel();
        table.insert(1, Arc::new(Probe { id: 1, table: Arc::downgrade(&table), done: tx.clone() }));
        table.insert(2, Arc::new(Probe { id: 2, table: Arc::downgrade(&table), done: tx }));
        table.remove(1);
        assert_eq!(rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap(), (true, true, true));
        assert!(table.get(1).is_none());
        assert_eq!(table.get(3).unwrap().id, 2);
    }
}
