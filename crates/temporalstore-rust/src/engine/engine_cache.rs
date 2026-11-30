// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ENGINE'S CACHE: ONE PER SHARD, OR ONE SHARED.
//!
//! The engine kept every shard's cached blocks in one `MultiLayerCache`, behind one lock: a value-
//! once write took its write side twice and a read its read side, so every shard's commands met
//! on it. Built from a [`CacheFactory`] (`TemporalEngine::with_cache_factory`), the engine keeps
//! ONE CACHE PER LOADED SHARD instead -- added when the shard loads, removed when it closes -- and a
//! command locks only its own shard's cache. The memory and disk budgets are divided among the
//! loaded shards and rebalanced as shards come and go, so the total never exceeds what the factory
//! was given. Built from a single `MultiLayerCache` (`TemporalEngine::new` and the constructors
//! that take one), every shard shares that cache, exactly as before.
//!
//! Every method the engine and its callers use is here, with the cache's own signature: a key's
//! method goes to the cache of `key.shard_id`, a shard's method to that shard's cache, and a
//! whole-cache method (stats, pressure, writeback) to every cache, with the results folded.

use std::path::PathBuf;
use std::sync::Arc;

use matrixcache::{
    CacheEntryInfo, CacheError, CacheGcReport, CacheKey, CacheOptions, CachePressureSnapshot,
    CacheReadTier, CacheRecordKeySnapshot, CacheStats, CacheTier, CacheWritebackDrainReport,
    CacheWritebackJob, MultiLayerCache,
};

use super::shard_table::ShardTable;
use crate::types::ShardId;

/// How a shard's own cache is built: the options the whole cache was configured with, and the
/// directory under which each shard's disk tier gets `shard-<id>`.
#[derive(Debug, Clone)]
pub struct CacheFactory {
    options: CacheOptions,
    base_dir: PathBuf,
}

impl CacheFactory {
    pub fn new(options: CacheOptions, base_dir: impl Into<PathBuf>) -> Self {
        Self { options, base_dir: base_dir.into() }
    }

    /// The whole budget, as configured.
    fn budgets(&self) -> (usize, usize, usize) {
        (self.options.dram_capacity, self.options.pmem_capacity, self.options.ssd_capacity)
    }

    /// One shard's cache, with a `shares`-th of every budget. Its disk paths are its own.
    fn build(&self, shard: ShardId, shares: usize) -> Result<MultiLayerCache, String> {
        let shares = shares.max(1);
        let mut options = self.options.clone();
        options.dram_capacity /= shares;
        options.pmem_capacity /= shares;
        options.ssd_capacity /= shares;
        let dir = self.base_dir.join(format!("shard-{shard}"));
        options.ssd_paths = vec![dir.clone()];
        if !options.pmem_paths.is_empty() {
            options.pmem_paths = vec![dir.join("pmem")];
        }
        MultiLayerCache::try_with_options(options).map_err(|error| error.to_string())
    }

    /// The cache for keys of a shard that is not loaded (rare: a stray key after a close). Memory
    /// only, and small: such a shard has nothing a reader can be served from.
    fn unrouted(&self) -> Result<MultiLayerCache, String> {
        let mut options = self.options.clone();
        options.dram_capacity = (options.dram_capacity / 64).max(1 << 20);
        options.pmem_capacity = 0;
        options.ssd_capacity = 0;
        options.ssd_paths = vec![self.base_dir.join("unrouted")];
        options.pmem_paths.clear();
        MultiLayerCache::try_with_options(options).map_err(|error| error.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct EngineCache {
    /// The cache of every shard in the single-cache mode, and of a shard with no cache of its own
    /// in the per-shard mode.
    shared: MultiLayerCache,
    factory: Option<Arc<CacheFactory>>,
    shards: Arc<ShardTable<MultiLayerCache>>,
    /// Serialises adding, removing and rebalancing shard caches (rare).
    membership: Arc<std::sync::Mutex<()>>,
    /// Record-key namespaces enabled on the engine's cache, applied to every shard cache built.
    record_namespaces: Arc<std::sync::Mutex<Vec<String>>>,
}

impl EngineCache {
    /// Every shard shares `cache`: the engine's behaviour before per-shard caches.
    pub fn shared(cache: MultiLayerCache) -> Self {
        Self {
            shared: cache,
            factory: None,
            shards: Arc::default(),
            membership: Arc::default(),
            record_namespaces: Arc::default(),
        }
    }

    /// One cache per loaded shard, built by `factory`.
    pub fn per_shard(factory: CacheFactory) -> Result<Self, String> {
        let shared = factory.unrouted()?;
        Ok(Self {
            shared,
            factory: Some(Arc::new(factory)),
            shards: Arc::default(),
            membership: Arc::default(),
            record_namespaces: Arc::default(),
        })
    }

    /// Keeps a per-record key index for `namespace` in every cache, now and as shards load.
    pub fn enable_record_key_index(&self, namespace: &str) {
        let mut namespaces = self.record_namespaces.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !namespaces.iter().any(|known| known == namespace) {
            namespaces.push(namespace.to_string());
        }
        drop(namespaces);
        for cache in self.all() {
            cache.enable_record_key_index(namespace);
        }
    }

    pub fn is_per_shard(&self) -> bool {
        self.factory.is_some()
    }

    /// The cache that holds `shard`'s entries. No lock.
    pub fn for_shard(&self, shard: ShardId) -> MultiLayerCache {
        self.shards.get(shard).unwrap_or_else(|| self.shared.clone())
    }

    fn for_key(&self, key: &CacheKey) -> MultiLayerCache {
        self.for_shard(key.shard_id)
    }

    /// Every cache, the shared one first.
    fn all(&self) -> Vec<MultiLayerCache> {
        let mut caches = vec![self.shared.clone()];
        caches.extend(self.shards.read().unwrap_or_else(|never| match never {}).values().cloned());
        caches
    }

    /// Gives a loading shard its own cache (per-shard mode only) and rebalances the budgets.
    pub(crate) fn add_shard(&self, shard: ShardId) -> Result<(), String> {
        let Some(factory) = self.factory.as_ref() else { return Ok(()) };
        let _membership = self.membership.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.shards.get(shard).is_some() {
            return Ok(());
        }
        let loaded = self.shards.read().unwrap_or_else(|never| match never {}).len() + 1;
        let cache = factory.build(shard, loaded)?;
        for namespace in self.record_namespaces.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter() {
            cache.enable_record_key_index(namespace);
        }
        self.shards.insert(shard, cache);
        self.rebalance(factory);
        Ok(())
    }

    /// Drops a closing shard's cache (per-shard mode only) and rebalances the budgets.
    pub(crate) fn remove_shard(&self, shard: ShardId) {
        let Some(factory) = self.factory.as_ref() else { return };
        let _membership = self.membership.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.shards.get(shard).is_none() {
            return;
        }
        self.shards.remove(shard);
        self.rebalance(factory);
    }

    /// Each loaded shard's cache gets an equal share of every budget, so the shares never add up
    /// to more than the whole. Called with `membership` held.
    fn rebalance(&self, factory: &CacheFactory) {
        let table = self.shards.read().unwrap_or_else(|never| match never {});
        let loaded = table.len().max(1);
        let (memory, pmem, ssd) = factory.budgets();
        for cache in table.values() {
            cache.set_capacity_for_tier(CacheTier::Memory, memory / loaded);
            if pmem > 0 {
                cache.set_capacity_for_tier(CacheTier::Pmem, pmem / loaded);
            }
            if ssd > 0 {
                cache.set_capacity_for_tier(CacheTier::Ssd, ssd / loaded);
            }
        }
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
        self.for_key(&key).put_memory_only(key, value)
    }

    pub fn enqueue_async_writeback(&self, key: CacheKey, value: Vec<u8>) -> Result<(), CacheWritebackJob> {
        self.for_key(&key).enqueue_async_writeback(key, value)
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
        fold_serialized(self.all().iter().map(MultiLayerCache::stats)).unwrap_or_default()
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

    /// THE SINGLE-CACHE MODE ROUTES EVERY METHOD TO THE ONE CACHE. A put, read, peek, pin and
    /// invalidation through the engine cache are seen by the cache it wraps, a shard's listing and
    /// invalidation reach it, and the folded statistics of one cache are that cache's own.
    #[test]
    fn the_single_cache_mode_routes_every_method_to_the_one_cache() {
        let inner = MultiLayerCache::default();
        let cache = EngineCache::shared(inner.clone());
        assert!(!cache.is_per_shard());
        cache.put(key(1, "a"), b"one".to_vec()).unwrap();
        cache.put_memory_only(key(2, "b"), b"two".to_vec());
        assert_eq!(inner.get(&key(1, "a")).unwrap(), Some(b"one".to_vec()));
        assert_eq!(cache.get(&key(2, "b")).unwrap(), Some(b"two".to_vec()));
        assert!(cache.peek(&key(1, "a")) && inner.peek(&key(2, "b")));
        assert_eq!(cache.peek_tier(&key(1, "a")), inner.peek_tier(&key(1, "a")));
        assert_eq!(cache.get_shared(&key(1, "a")).unwrap().as_deref(), Some(&b"one"[..]));
        cache.pin(key(1, "a"));
        cache.unpin(&key(1, "a"));
        assert_eq!(cache.item_count_for_tier(CacheTier::Memory), inner.item_count_for_tier(CacheTier::Memory));
        cache.drain_async_writeback(16).unwrap();
        cache.invalidate_slot(9, 1).unwrap();
        cache.invalidate_slots(9, &[1, 2]).unwrap();
        cache.invalidate_page_segment(9, 1).unwrap();
        assert!(inner.peek(&key(1, "a")), "invalidating another shard's slots reached shard 1");
        assert!(cache.get_memory(&key(2, "b")).is_some());
        assert_eq!(cache.keys_for_shard(1), inner.keys_for_shard(1));
        assert_eq!(cache.entries_for_shard(2).len(), inner.entries_for_shard(2).len());
        cache.invalidate(&key(1, "a")).unwrap();
        assert!(!inner.peek(&key(1, "a")));
        cache.invalidate_shard(2).unwrap();
        assert!(!inner.peek(&key(2, "b")));
        assert_eq!(cache.stats(), inner.stats(), "one cache's folded statistics are its own");
        assert_eq!(cache.pressure_snapshot(), inner.pressure_snapshot());
    }

    /// THE PER-SHARD MODE GIVES EACH LOADED SHARD ITS OWN CACHE. A shard's entries live in its own
    /// cache, invalidating one shard leaves the other's entries, the memory budgets add up to no
    /// more than the configured whole, and a closed shard's cache is gone.
    #[test]
    fn the_per_shard_mode_keeps_each_shards_entries_in_its_own_cache() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = CacheOptions::default();
        options.dram_capacity = 64 << 20;
        options.pmem_capacity = 0;
        options.ssd_capacity = 0;
        let cache = EngineCache::per_shard(CacheFactory::new(options, dir.path())).unwrap();
        cache.add_shard(1).unwrap();
        cache.add_shard(2).unwrap();
        cache.put(key(1, "a"), b"one".to_vec()).unwrap();
        cache.put(key(2, "b"), b"two".to_vec()).unwrap();
        assert!(cache.for_shard(1).peek(&key(1, "a")) && !cache.for_shard(2).peek(&key(1, "a")));
        assert!(cache.for_shard(2).peek(&key(2, "b")) && !cache.for_shard(1).peek(&key(2, "b")));
        cache.invalidate_shard(1).unwrap();
        assert!(!cache.peek(&key(1, "a")), "invalidating shard 1 left its entry");
        assert!(cache.peek(&key(2, "b")), "invalidating shard 1 touched shard 2");
        let budget: usize = [1, 2].iter().map(|shard| cache.for_shard(*shard).capacity_for_tier(CacheTier::Memory)).sum();
        assert!(budget <= 64 << 20, "the shards' memory budgets add up to {budget}, over the whole");
        cache.remove_shard(2);
        assert!(!cache.for_shard(1).peek(&key(2, "b")));
        assert_eq!(cache.for_shard(1).capacity_for_tier(CacheTier::Memory), 64 << 20, "the one shard left did not get the whole budget back");
    }

    /// A WRITE ON ONE SHARD DOES NOT WAIT FOR ANOTHER SHARD'S CACHE. Shard 2's cache is held busy
    /// by a thread inside its write path while shard 1 is written and read: both must finish.
    #[test]
    fn a_shard_writes_while_another_shards_cache_is_busy() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = CacheOptions::default();
        options.dram_capacity = 64 << 20;
        options.pmem_capacity = 0;
        options.ssd_capacity = 0;
        let cache = EngineCache::per_shard(CacheFactory::new(options, dir.path())).unwrap();
        cache.add_shard(1).unwrap();
        cache.add_shard(2).unwrap();
        let other = cache.for_shard(2);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut i = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    other.put_memory_only(CacheKey::string(2, &format!("busy-{i}")), vec![0u8; 4096]);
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
        assert!(cache.for_shard(2).keys_for_shard(1).is_empty(), "shard 1's writes landed in shard 2's cache");
    }
}
