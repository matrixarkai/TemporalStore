// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! EVERY SHARD'S CONFIG, READ WITHOUT A LOCK.
//!
//! Every command read its shard's config through one engine-wide `RwLock` -- twice on the plain
//! path, once of them inside the shard write guard with a whole `Config` cloned -- so commands for
//! unrelated shards met on that lock's counter, and a `set_config` on one shard held every shard's
//! commands. A command now loads the current table (one atomic load, no lock) and keeps an `Arc` of
//! its shard's entry. Writers -- `set_config`, a load, a reload, a replay crossing a config change,
//! an unload -- are serialised on a writer-only mutex, copy the table, change the copy and publish
//! it; a reader never waits for them and never sees a half-made change.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use arc_swap::ArcSwap;

use crate::control::Config;
use crate::types::ShardId;

#[derive(Default)]
pub(crate) struct ConfigTable {
    current: ArcSwap<HashMap<ShardId, Arc<Config>>>,
    writer: Mutex<()>,
}

impl std::fmt::Debug for ConfigTable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ConfigTable").field("shards", &self.current.load().len()).finish()
    }
}

impl ConfigTable {
    /// The shard's config as published now, or `None` for a shard with no entry. No lock.
    pub(crate) fn get(&self, shard_id: ShardId) -> Option<Arc<Config>> {
        self.current.load().get(&shard_id).cloned()
    }

    /// Reads the shard's config in place. No lock.
    pub(crate) fn read<R>(&self, shard_id: ShardId, read: impl FnOnce(Option<&Config>) -> R) -> R {
        let table = self.current.load();
        read(table.get(&shard_id).map(Arc::as_ref))
    }

    /// Changes the table: serialised with every other writer, published whole when `change` returns.
    pub(crate) fn update<R>(&self, change: impl FnOnce(&mut HashMap<ShardId, Arc<Config>>) -> R) -> R {
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = HashMap::clone(&self.current.load());
        let result = change(&mut next);
        self.current.store(Arc::new(next));
        result
    }

    pub(crate) fn insert(&self, shard_id: ShardId, config: Config) {
        self.update(|table| {
            table.insert(shard_id, Arc::new(config));
        });
    }

    /// Gives the shard the default config unless it has one.
    pub(crate) fn ensure(&self, shard_id: ShardId) {
        if self.current.load().contains_key(&shard_id) {
            return;
        }
        self.update(|table| {
            table.entry(shard_id).or_default();
        });
    }

    pub(crate) fn remove(&self, shard_id: ShardId) {
        self.update(|table| {
            table.remove(&shard_id);
        });
    }

    /// Holds the writer side as a `set_config` would, for a test that a command does not wait on it.
    #[cfg(test)]
    pub(crate) fn hold_writer_for_test(&self) -> std::sync::MutexGuard<'_, ()> {
        self.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
