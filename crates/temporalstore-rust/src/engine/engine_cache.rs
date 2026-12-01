// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ENGINE'S RESIDENT STORE: ONE PER SHARD, OR ONE SHARED.
//!
//! This holds a shard's RESIDENT VALUES -- the bytes of values carried in the log, kept until the
//! dump writes their blocks -- in a [`ResidentStore`]: a map with no budget, no replacement policy and
//! no disk tier. It holds no blocks: blocks read from slabs are cached by the process's block cache
//! (`block_store::block_cache`), inside the read.
//!
//! Built from a [`CacheFactory`] (`TemporalEngine::with_cache_factory`), the engine keeps ONE STORE
//! PER LOADED SHARD -- added when the shard loads, removed when it closes -- and a command locks
//! only its own shard's store. Built with a single `MultiLayerCache` (`TemporalEngine::new` and the
//! constructors that take one), every shard shares one store; the cache handed in only configures
//! how it was built before and is not used.
//!
//! Every method the engine and its callers use is here: a key's method goes to the store of
//! `key.shard_id`, a shard's method to that shard's store, and a whole-store method (stats,
//! pressure) to every store, with the results folded.

use std::path::PathBuf;
use std::sync::Arc;

use matrixcache::{
    CacheEntryInfo, CacheError, CacheGcReport, CacheKey, CacheOptions, CachePressureSnapshot,
    CacheReadTier, CacheRecordKeySnapshot, CacheStats, CacheTier, CacheWritebackDrainReport,
    MultiLayerCache,
};

use super::resident_store::ResidentStore;
use super::shard_table::ShardTable;
use crate::types::ShardId;

/// How a shard's store is built. The options and directory a server configures are accepted and
/// kept for reporting; a resident store has no capacity, tier or directory of its own.
#[derive(Debug, Clone)]
pub struct CacheFactory {
    options: CacheOptions,
    #[allow(dead_code)]
    base_dir: PathBuf,
}

impl CacheFactory {
    pub fn new(options: CacheOptions, base_dir: impl Into<PathBuf>) -> Self {
        Self { options, base_dir: base_dir.into() }
    }

    /// One shard's store, its backstop ceiling the configured memory.
    fn build(&self, _shard: ShardId) -> Result<ResidentStore, String> {
        Ok(ResidentStore::with_ceiling(self.options.dram_capacity))
    }
}

#[derive(Debug, Clone)]
pub struct EngineCache {
    /// The store of every shard in the single-store mode, and of a shard with no store of its own
    /// in the per-shard mode.
    shared: ResidentStore,
    factory: Option<Arc<CacheFactory>>,
    shards: Arc<ShardTable<ResidentStore>>,
    /// Serialises adding and removing shard stores (rare).
    membership: Arc<std::sync::Mutex<()>>,
}

impl EngineCache {
    /// Every shard shares one store, its backstop ceiling the memory of the cache it is built from.
    pub fn shared(cache: MultiLayerCache) -> Self {
        Self {
            shared: ResidentStore::with_ceiling(cache.capacity_for_tier(CacheTier::Memory)),
            factory: None,
            shards: Arc::default(),
            membership: Arc::default(),
        }
    }

    /// One store per loaded shard.
    pub fn per_shard(factory: CacheFactory) -> Result<Self, String> {
        Ok(Self {
            shared: ResidentStore::with_ceiling(factory.options.dram_capacity),
            factory: Some(Arc::new(factory)),
            shards: Arc::default(),
            membership: Arc::default(),
        })
    }

    /// Every value is filed by its record already; kept for the callers that ask.
    pub fn enable_record_key_index(&self, _namespace: &str) {}

    pub fn is_per_shard(&self) -> bool {
        self.factory.is_some()
    }

    /// The store that holds `shard`'s values. No lock.
    pub fn for_shard(&self, shard: ShardId) -> ResidentStore {
        self.shards.get(shard).unwrap_or_else(|| self.shared.clone())
    }

    fn for_key(&self, key: &CacheKey) -> ResidentStore {
        self.for_shard(key.shard_id)
    }

    /// Every store, the shared one first.
    fn all(&self) -> Vec<ResidentStore> {
        let mut stores = vec![self.shared.clone()];
        stores.extend(self.shards.read().unwrap_or_else(|never| match never {}).values().cloned());
        stores
    }

    /// Gives a loading shard its own store (per-shard mode only). No other shard's store changes.
    pub(crate) fn add_shard(&self, shard: ShardId) -> Result<(), String> {
        let Some(factory) = self.factory.as_ref() else { return Ok(()) };
        let _membership = self.membership.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.shards.get(shard).is_some() {
            return Ok(());
        }
        self.shards.insert(shard, factory.build(shard)?);
        Ok(())
    }

    /// Drops a closing shard's values: its own store in the per-shard mode, its entries in the
    /// shared store otherwise.
    pub(crate) fn remove_shard(&self, shard: ShardId) {
        if self.factory.is_none() {
            let _ = self.shared.invalidate_shard(shard);
            return;
        }
        let _membership = self.membership.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.shards.remove(shard);
    }

    // ---- a key's methods: the cache of `key.shard_id` ----

    pub fn peek(&self, key: &CacheKey) -> bool {
        self.for_key(key).peek(key)
    }

    pub fn peek_tier(&self, key: &CacheKey) -> Option<CacheReadTier> {
        self.for_key(key).peek_tier(key)
    }

    pub fn invalidate(&self, key: &CacheKey) -> Result<(), CacheError> {
        self.for_key(key).invalidate(key)
    }

    pub fn get(&self, key: &CacheKey) -> Result<Option<Vec<u8>>, CacheError> {
        self.for_key(key).get(key)
    }

    pub fn get_memory(&self, key: &CacheKey) -> Option<Vec<u8>> {
        self.for_key(key).get_memory(key)
    }

    pub fn get_shared(&self, key: &CacheKey) -> Result<Option<Arc<[u8]>>, CacheError> {
        self.for_key(key).get_shared(key)
    }

    pub fn put(&self, key: CacheKey, value: Vec<u8>) -> Result<(), CacheError> {
        self.for_key(&key).put(key, value)
    }

    pub fn put_memory_only(&self, key: CacheKey, value: Vec<u8>) {
        self.for_key(&key).put_memory_only(key, value);
    }

    pub fn pin(&self, key: CacheKey) {
        self.for_key(&key).pin(key)
    }

    pub fn unpin(&self, key: &CacheKey) {
        self.for_key(key).unpin(key)
    }

    // ---- a shard's methods: that shard's cache ----

    pub fn invalidate_shard(&self, shard_id: ShardId) -> Result<CacheGcReport, CacheError> {
        self.for_shard(shard_id).invalidate_shard(shard_id)
    }

    pub fn entries_for_shard(&self, shard_id: ShardId) -> Vec<CacheEntryInfo> {
        self.for_shard(shard_id).entries_for_shard(shard_id)
    }

    pub fn entries_for_shard_matching(
        &self,
        shard_id: ShardId,
        matches: impl FnMut(&CacheKey) -> bool,
    ) -> Vec<CacheEntryInfo> {
        self.for_shard(shard_id).entries_for_shard_matching(shard_id, matches)
    }

    pub fn keys_for_shard(&self, shard_id: ShardId) -> Vec<CacheKey> {
        self.for_shard(shard_id).keys_for_shard(shard_id)
    }

    pub fn keys_for_shard_matching(
        &self,
        shard_id: ShardId,
        matches: impl FnMut(&CacheKey) -> bool,
    ) -> Vec<CacheKey> {
        self.for_shard(shard_id).keys_for_shard_matching(shard_id, matches)
    }

    pub fn keys_for_records(&self, shard_id: ShardId, namespace: &str, records: &[&str]) -> CacheRecordKeySnapshot {
        self.for_shard(shard_id).keys_for_records(shard_id, namespace, records)
    }

    pub fn invalidate_slot(&self, shard_id: ShardId, routing_slot: u32) -> Result<CacheGcReport, CacheError> {
        self.for_shard(shard_id).invalidate_slot(shard_id, routing_slot)
    }

    pub fn invalidate_slots(&self, shard_id: ShardId, routing_slots: &[u32]) -> Result<CacheGcReport, CacheError> {
        self.for_shard(shard_id).invalidate_slots(shard_id, routing_slots)
    }

    pub fn invalidate_page_segment(&self, shard_id: ShardId, page_segment_id: u64) -> Result<CacheGcReport, CacheError> {
        self.for_shard(shard_id).invalidate_page_segment(shard_id, page_segment_id)
    }

    // ---- whole-cache methods: every cache, folded ----

    /// Every cache's statistics, folded the way a sharded cache folds its shards: counts add,
    /// maxima take the largest, and the write-budget share takes the tightest. One cache folds to
    /// exactly its own statistics.
    pub fn stats(&self) -> CacheStats {
        fold_serialized(self.all().iter().map(ResidentStore::stats)).unwrap_or_default()
    }

    pub fn pressure_snapshot(&self) -> CachePressureSnapshot {
        let mut total = CachePressureSnapshot::default();
        for cache in self.all() {
            let pressure = cache.pressure_snapshot();
            total.memory_bytes = total.memory_bytes.saturating_add(pressure.memory_bytes);
            total.disk_bytes = total.disk_bytes.saturating_add(pressure.disk_bytes);
            total.async_writeback_queue_bytes =
                total.async_writeback_queue_bytes.saturating_add(pressure.async_writeback_queue_bytes);
            total.async_writeback_queue_depth =
                total.async_writeback_queue_depth.saturating_add(pressure.async_writeback_queue_depth);
        }
        total
    }

    pub fn item_count_for_tier(&self, tier: CacheTier) -> usize {
        self.all().iter().map(|cache| cache.item_count_for_tier(tier)).sum()
    }

    pub fn drain_async_writeback(&self, max_jobs: usize) -> Result<CacheWritebackDrainReport, CacheError> {
        let mut reports = Vec::new();
        for cache in self.all() {
            reports.push(cache.drain_async_writeback(max_jobs)?);
        }
        Ok(fold_serialized(reports).expect("the shared cache always reports"))
    }

    pub fn record_compaction_latency_micros(&self, micros: u64) {
        self.shared.record_compaction_latency_micros(micros)
    }

    pub fn set_async_writeback_queue_limit_for_test(&self, limit: usize) {
        for cache in self.all() {
            cache.set_async_writeback_queue_limit_for_test(limit);
        }
    }

    pub fn clear_memory_for_test(&self) {
        for cache in self.all() {
            cache.clear_memory_for_test();
        }
    }
}

/// Folds serialisable reports field by field: numbers add (saturating), a field named for a
/// maximum takes the largest, the write-budget share takes the smallest, nested objects fold the
/// same way, and anything else keeps the first value. One report folds to itself.
fn fold_serialized<T, I>(reports: I) -> Option<T>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
    I: IntoIterator<Item = T>,
{
    let mut total: Option<serde_json::Value> = None;
    for report in reports {
        let value = serde_json::to_value(&report).unwrap_or(serde_json::Value::Null);
        total = Some(match total {
            None => value,
            Some(mut sum) => {
                fold_value(&mut sum, &value, "");
                sum
            }
        });
    }
    total.and_then(|value| serde_json::from_value(value).ok())
}

fn fold_value(sum: &mut serde_json::Value, add: &serde_json::Value, name: &str) {
    use serde_json::Value;
    match (sum, add) {
        (Value::Object(sum), Value::Object(add)) => {
            for (field, value) in add {
                match sum.get_mut(field) {
                    Some(existing) => fold_value(existing, value, field),
                    None => {
                        sum.insert(field.clone(), value.clone());
                    }
                }
            }
        }
        (Value::Number(sum), Value::Number(add)) => {
            if let (Some(left), Some(right)) = (sum.as_u64(), add.as_u64()) {
                let folded = if name.contains("max") {
                    left.max(right)
                } else if name == "ssd_write_budget_share" {
                    left.min(right)
                } else {
                    left.saturating_add(right)
                };
                *sum = folded.into();
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(shard: ShardId, record: &str) -> CacheKey {
        CacheKey::string(shard, record)
    }

    fn per_shard(shards: std::ops::RangeInclusive<ShardId>) -> (tempfile::TempDir, EngineCache) {
        let dir = tempfile::tempdir().unwrap();
        let cache = EngineCache::per_shard(CacheFactory::new(CacheOptions::default(), dir.path())).unwrap();
        for shard in shards {
            cache.add_shard(shard).unwrap();
        }
        (dir, cache)
    }

    /// THE SINGLE-STORE MODE ROUTES EVERY METHOD TO THE ONE STORE.
    #[test]
    fn the_single_store_mode_routes_every_method_to_the_one_store() {
        let cache = EngineCache::shared(MultiLayerCache::default());
        assert!(!cache.is_per_shard());
        cache.put(key(1, "a"), b"one".to_vec()).unwrap();
        cache.put_memory_only(key(2, "b"), b"two".to_vec());
        let store = cache.for_shard(7);
        assert_eq!(store.get(&key(1, "a")).unwrap(), Some(b"one".to_vec()));
        assert_eq!(cache.get(&key(2, "b")).unwrap(), Some(b"two".to_vec()));
        assert_eq!(cache.peek_tier(&key(1, "a")), Some(CacheReadTier::Memory));
        assert_eq!(cache.item_count_for_tier(CacheTier::Memory), 2);
        cache.invalidate(&key(1, "a")).unwrap();
        assert!(!store.peek(&key(1, "a")));
        cache.remove_shard(2);
        assert!(!store.peek(&key(2, "b")), "closing a shard left its values in the shared store");
    }

    /// THE PER-SHARD MODE GIVES EACH LOADED SHARD ITS OWN STORE.
    #[test]
    fn the_per_shard_mode_keeps_each_shards_entries_in_its_own_store() {
        let (_dir, cache) = per_shard(1..=2);
        cache.put(key(1, "a"), b"one".to_vec()).unwrap();
        cache.put(key(2, "b"), b"two".to_vec()).unwrap();
        assert!(cache.for_shard(1).peek(&key(1, "a")) && !cache.for_shard(2).peek(&key(1, "a")));
        assert!(cache.for_shard(2).peek(&key(2, "b")) && !cache.for_shard(1).peek(&key(2, "b")));
        cache.invalidate_shard(1).unwrap();
        assert!(!cache.peek(&key(1, "a")) && cache.peek(&key(2, "b")));
        cache.remove_shard(2);
        assert!(!cache.for_shard(1).peek(&key(2, "b")));
    }

    /// A SHARD'S RESIDENT STORE HAS NO DISK TIER, AND ITS ONLY LIMIT IS THE BACKSTOP: with the
    /// default ceiling far more stays resident than the old per-shard budget, and no tier but
    /// memory reports a capacity.
    #[test]
    fn a_shards_resident_store_has_no_disk_tier_and_only_a_backstop() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = CacheOptions::default();
        options.dram_capacity = 1 << 40;
        let cache = EngineCache::per_shard(CacheFactory::new(options, dir.path())).unwrap();
        cache.add_shard(1).unwrap();
        for i in 0..4_096u64 {
            cache.put_memory_only(CacheKey::page_with_slot(1, u32::MAX as u64, i * 64, 64, Some(1)), vec![9u8; 64 << 10]);
        }
        assert_eq!(cache.item_count_for_tier(CacheTier::Memory), 4_096, "a value was aged out");
        assert_eq!(cache.pressure_snapshot().memory_bytes, 4_096 * (64 << 10));
        let store = cache.for_shard(1);
        assert_eq!(store.capacity_for_tier(CacheTier::Memory), 1 << 40);
        assert_eq!(store.backstop_drops(), 0);
        assert_eq!(store.capacity_for_tier(CacheTier::Ssd), 0);
        assert_eq!(store.capacity_for_tier(CacheTier::Pmem), 0);
    }

    /// A WRITE ON ONE SHARD DOES NOT WAIT FOR ANOTHER SHARD'S STORE.
    #[test]
    fn a_shard_writes_while_another_shards_store_is_busy() {
        let (_dir, cache) = per_shard(1..=2);
        let other = cache.for_shard(2);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    other.put_memory_only(CacheKey::string(2, &format!("busy-{}", i % 1024)), vec![0u8; 4096]);
                    i += 1;
                }
            })
        };
        let started = std::time::Instant::now();
        for i in 0..2_000u64 {
            cache.put_memory_only(key(1, &format!("k{i}")), vec![1u8; 64]);
            assert!(cache.get_memory(&key(1, &format!("k{i}"))).is_some());
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        busy.join().unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(30));
        assert!(cache.for_shard(2).keys_for_shard(1).is_empty(), "shard 1's writes landed in shard 2's store");
    }
}
