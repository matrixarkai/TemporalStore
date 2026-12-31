// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ENGINE'S RESIDENT STORE: ONE PER SHARD, OR ONE SHARED.
//!
//! This holds a shard's RESIDENT VALUES -- what a value-once write made resident, what a read of
//! a value carried in the log made resident again, and the encoded answers commands keep -- the
//! role the partition index plays for a live object. It holds no blocks: blocks read from slabs are
//! cached by the process's block cache (`block_store::block_cache`), inside the read.
//!
//! Built from a [`CacheFactory`] (`TemporalEngine::with_cache_factory`), the engine keeps ONE STORE
//! PER LOADED SHARD -- added when the shard loads, removed when it closes -- and a command locks
//! only its own shard's store. A store is memory only, and NO BUDGET IS DIVIDED OR REBALANCED among
//! the shards: each shard's store is built with the configured memory as its ceiling, and what
//! bounds resident memory is the evicter, which releases an evicted object's values (see
//! `apply_storage_eviction`). Built from a single `MultiLayerCache` (`TemporalEngine::new` and the
//! constructors that take one), every shard shares that store.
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

/// How a shard's own store is built: the options it was configured with, memory only.
#[derive(Debug, Clone)]
pub struct CacheFactory {
    options: CacheOptions,
    base_dir: PathBuf,
}

impl CacheFactory {
    pub fn new(options: CacheOptions, base_dir: impl Into<PathBuf>) -> Self {
        Self { options, base_dir: base_dir.into() }
    }

    /// One shard's store: MEMORY ONLY, with the configured memory as its ceiling, whatever else is
    /// loaded. Resident values have no disk tier -- a value that leaves memory is still durable in
    /// the log or its block, and the block cache's disk tier is the only cache on disk.
    fn build(&self, shard: ShardId) -> Result<MultiLayerCache, String> {
        let mut options = self.options.clone();
        options.pmem_capacity = 0;
        options.ssd_capacity = 0;
        options.ssd_paths = vec![self.base_dir.join(format!("shard-{shard}"))];
        options.pmem_paths.clear();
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

    /// Gives a loading shard its own store (per-shard mode only). No other shard's store changes.
    pub(crate) fn add_shard(&self, shard: ShardId) -> Result<(), String> {
        let Some(factory) = self.factory.as_ref() else { return Ok(()) };
        let _membership = self.membership.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.shards.get(shard).is_some() {
            return Ok(());
        }
        let cache = factory.build(shard)?;
        for namespace in self.record_namespaces.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter() {
            cache.enable_record_key_index(namespace);
        }
        self.shards.insert(shard, cache);
        Ok(())
    }

    /// Drops a closing shard's store (per-shard mode only). No other shard's store changes.
    pub(crate) fn remove_shard(&self, shard: ShardId) {
        if self.factory.is_none() {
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
        crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheInvalidation, || {
            self.for_key(key).invalidate(key)
        })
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
        crate::alloc_probe::in_class(crate::alloc_probe::AllocClass::CacheInvalidation, || {
            self.for_shard(shard_id).invalidate_shard(shard_id)
        })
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

    /// THE PER-SHARD MODE GIVES EACH LOADED SHARD ITS OWN STORE. A shard's entries live in its own
    /// store, invalidating one shard leaves the other's entries, and a closed shard's store is gone.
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
        cache.remove_shard(2);
        assert!(!cache.for_shard(1).peek(&key(2, "b")));
    }

    /// A SHARD'S RESIDENT STORE IS MEMORY ONLY AND ITS CEILING IS NOT SHARED OUT. However many
    /// shards load or close, each store keeps the configured memory as its own ceiling -- nothing is
    /// divided among shards or moved between them by demand -- and no store has a disk or
    /// persistent-memory tier, even when the options it was configured with ask for one.
    #[test]
    fn a_shards_resident_store_is_memory_only_and_its_ceiling_is_not_shared_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut options = CacheOptions::default();
        options.dram_capacity = 64 << 20;
        options.pmem_capacity = 0;
        options.ssd_capacity = 256 << 20;
        let cache = EngineCache::per_shard(CacheFactory::new(options, dir.path())).unwrap();
        for shard in 1..=4 {
            cache.add_shard(shard).unwrap();
        }
        for _ in 0..2_000 {
            assert!(cache.get(&key(1, "hot")).unwrap().is_none());
        }
        for shard in 1..=4 {
            let store = cache.for_shard(shard);
            assert_eq!(store.capacity_for_tier(CacheTier::Memory), 64 << 20, "shard {shard}'s ceiling was shared out");
            assert_eq!(store.capacity_for_tier(CacheTier::Ssd), 0, "shard {shard}'s store has a disk tier");
            assert_eq!(store.capacity_for_tier(CacheTier::Pmem), 0, "shard {shard}'s store has a pmem tier");
        }
        cache.remove_shard(4);
        for shard in 1..=3 {
            assert_eq!(cache.for_shard(shard).capacity_for_tier(CacheTier::Memory), 64 << 20, "a close moved shard {shard}'s ceiling");
        }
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
