// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE ENGINE'S CACHE: ONE CACHE FOR THE WHOLE SERVER, STRIPED BY KEY.
//!
//! Every shard's cached blocks live in one cache with one budget, so a busy shard can fill as much
//! of it as its reads earn. The cache is kept as stripes -- `MultiLayerCache`s, each with its own
//! lock and an equal part of every budget -- and a key always goes to the stripe its record hashes
//! to. Two commands meet on a lock only when their records share a stripe, never because they are
//! on the same server.
//!
//! A stripe is chosen by `(shard_id, record_key)`, not by the whole key: every key of one record
//! (its namespaces and selectors) lands in one stripe, so a record's invalidation and its record-key
//! lookup visit ONE stripe. A shard's listing and invalidation visit every stripe in turn.
//!
//! Built from a single `MultiLayerCache` (`TemporalEngine::new` and the constructors that take one),
//! the cache has exactly one stripe: that cache, as before.

use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::Arc;

use matrixcache::{
    CacheEntryInfo, CacheError, CacheEvictionReport, CacheGcReport, CacheKey, CacheOptions,
    CachePressureSnapshot, CacheReadTier, CacheRecordKeySnapshot, CacheStats, CacheTier,
    CacheWritebackDrainReport, CacheWritebackJob, MultiLayerCache,
};

use crate::types::ShardId;

/// How many stripes a server cache is built with unless told otherwise.
pub const DEFAULT_CACHE_STRIPES: usize = 16;

/// How the server's cache is built: the options for the whole cache, the directory its disk tiers
/// live under, and how many stripes it is cut into.
#[derive(Debug, Clone)]
pub struct CacheFactory {
    options: CacheOptions,
    base_dir: PathBuf,
    stripes: usize,
}

impl CacheFactory {
    pub fn new(options: CacheOptions, base_dir: impl Into<PathBuf>) -> Self {
        Self { options, base_dir: base_dir.into(), stripes: DEFAULT_CACHE_STRIPES }
    }

    /// The same cache cut into `stripes` stripes (at least one).
    pub fn with_stripes(mut self, stripes: usize) -> Self {
        self.stripes = stripes.max(1);
        self
    }

    /// Stripe `index`, with a `stripes`-th of every budget. Its disk paths are under
    /// `stripes-<count>/stripe-<index>`: the count is in the path, so a cache rebuilt with a
    /// different count never reads a stripe that keys no longer route to.
    fn build(&self, index: usize) -> Result<MultiLayerCache, String> {
        let stripes = self.stripes.max(1);
        let mut options = self.options.clone();
        options.dram_capacity /= stripes;
        options.pmem_capacity /= stripes;
        options.ssd_capacity /= stripes;
        let dir = self.base_dir.join(format!("stripes-{stripes}")).join(format!("stripe-{index}"));
        options.ssd_paths = vec![dir.clone()];
        if !options.pmem_paths.is_empty() {
            options.pmem_paths = vec![dir.join("pmem")];
        }
        MultiLayerCache::try_with_options(options).map_err(|error| error.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct EngineCache {
    stripes: Arc<[MultiLayerCache]>,
}

/// The stripe of a record: a fixed hash of `(shard_id, record_key)`, the same in every process.
fn stripe_of(shard_id: ShardId, record_key: &str, stripes: usize) -> usize {
    if stripes <= 1 {
        return 0;
    }
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    shard_id.hash(&mut hasher);
    record_key.hash(&mut hasher);
    (hasher.finish() % stripes as u64) as usize
}

impl EngineCache {
    /// One stripe: `cache`, as the engine was before striping.
    pub fn shared(cache: MultiLayerCache) -> Self {
        Self { stripes: Arc::from(vec![cache]) }
    }

    /// The server's cache, cut into the factory's stripes.
    pub fn striped(factory: CacheFactory) -> Result<Self, String> {
        let stripes = (0..factory.stripes.max(1)).map(|index| factory.build(index)).collect::<Result<Vec<_>, _>>()?;
        Ok(Self { stripes: Arc::from(stripes) })
    }

    pub fn stripe_count(&self) -> usize {
        self.stripes.len()
    }

    /// The cache a shard's commands use. Every shard shares the one striped cache, so this is the
    /// whole cache; it is kept so call sites name the shard they are working for.
    pub fn for_shard(&self, _shard: ShardId) -> EngineCache {
        self.clone()
    }

    fn stripe(&self, key: &CacheKey) -> &MultiLayerCache {
        self.record_stripe(key.shard_id, &key.record_key)
    }

    fn record_stripe(&self, shard_id: ShardId, record_key: &str) -> &MultiLayerCache {
        &self.stripes[stripe_of(shard_id, record_key, self.stripes.len())]
    }

    /// Keeps a per-record key index for `namespace` in every stripe.
    pub fn enable_record_key_index(&self, namespace: &str) {
        for stripe in self.stripes.iter() {
            stripe.enable_record_key_index(namespace);
        }
    }

    // ---- a key's methods: the key's stripe ----

    pub fn peek(&self, key: &CacheKey) -> bool {
        self.stripe(key).peek(key)
    }

    pub fn peek_tier(&self, key: &CacheKey) -> Option<CacheReadTier> {
        self.stripe(key).peek_tier(key)
    }

    pub fn invalidate(&self, key: &CacheKey) -> Result<(), CacheError> {
        self.stripe(key).invalidate(key)
    }

    pub fn remove(&self, key: &CacheKey) -> Result<(), CacheError> {
        self.stripe(key).remove(key)
    }

    pub fn acquire(&self, key: &CacheKey) -> Result<Option<matrixcache::CachePinnedHandle>, CacheError> {
        self.stripe(key).acquire(key)
    }

    pub fn invalidate_memory_only(&self, key: &CacheKey) {
        self.stripe(key).invalidate_memory_only(key)
    }

    pub fn get(&self, key: &CacheKey) -> Result<Option<Vec<u8>>, CacheError> {
        self.stripe(key).get(key)
    }

    pub fn get_memory(&self, key: &CacheKey) -> Option<Vec<u8>> {
        self.stripe(key).get_memory(key)
    }

    pub fn get_memory_shared(&self, key: &CacheKey) -> Option<Arc<[u8]>> {
        self.stripe(key).get_memory_shared(key)
    }

    pub fn get_shared(&self, key: &CacheKey) -> Result<Option<Arc<[u8]>>, CacheError> {
        self.stripe(key).get_shared(key)
    }

    pub fn put(&self, key: CacheKey, value: Vec<u8>) -> Result<(), CacheError> {
        self.stripe(&key).put(key, value)
    }

    pub fn put_shared(&self, key: CacheKey, value: Arc<[u8]>) -> Result<(), CacheError> {
        self.stripe(&key).put_shared(key, value)
    }

    pub fn insert(&self, key: CacheKey, value: Vec<u8>, size: usize) -> Result<(), CacheError> {
        self.stripe(&key).insert(key, value, size)
    }

    pub fn put_memory_only(&self, key: CacheKey, value: Vec<u8>) {
        self.stripe(&key).put_memory_only(key, value)
    }

    pub fn enqueue_async_writeback(&self, key: CacheKey, value: Vec<u8>) -> Result<(), CacheWritebackJob> {
        self.stripe(&key).enqueue_async_writeback(key, value)
    }

    pub fn pin(&self, key: CacheKey) {
        self.stripe(&key).pin(key)
    }

    pub fn unpin(&self, key: &CacheKey) {
        self.stripe(key).unpin(key)
    }

    // ---- batches: split by stripe, answered in the caller's order ----

    /// Each key's position in the batch, grouped by its stripe. One stripe keeps the batch whole.
    fn by_stripe<'k>(&self, keys: impl IntoIterator<Item = &'k CacheKey>) -> Vec<Vec<usize>> {
        let mut groups = vec![Vec::new(); self.stripes.len()];
        for (position, key) in keys.into_iter().enumerate() {
            groups[stripe_of(key.shard_id, &key.record_key, self.stripes.len())].push(position);
        }
        groups
    }

    pub fn get_shared_batch(&self, keys: &[CacheKey]) -> Result<Vec<Option<Arc<[u8]>>>, CacheError> {
        if self.stripes.len() == 1 {
            return self.stripes[0].get_shared_batch(keys);
        }
        let mut results = vec![None; keys.len()];
        for (stripe, positions) in self.stripes.iter().zip(self.by_stripe(keys)) {
            if positions.is_empty() {
                continue;
            }
            let group = positions.iter().map(|position| keys[*position].clone()).collect::<Vec<_>>();
            for (position, value) in positions.into_iter().zip(stripe.get_shared_batch(&group)?) {
                results[position] = value;
            }
        }
        Ok(results)
    }

    pub fn put_batch(&self, entries: Vec<(CacheKey, Vec<u8>)>) -> Result<usize, CacheError> {
        if self.stripes.len() == 1 {
            return self.stripes[0].put_batch(entries);
        }
        let mut groups = vec![Vec::new(); self.stripes.len()];
        for (key, value) in entries {
            groups[stripe_of(key.shard_id, &key.record_key, self.stripes.len())].push((key, value));
        }
        let mut stored = 0usize;
        for (stripe, group) in self.stripes.iter().zip(groups) {
            if !group.is_empty() {
                stored = stored.saturating_add(stripe.put_batch(group)?);
            }
        }
        Ok(stored)
    }

    pub fn invalidate_batch(&self, keys: &[CacheKey]) -> Result<usize, CacheError> {
        if self.stripes.len() == 1 {
            return self.stripes[0].invalidate_batch(keys);
        }
        let mut removed = 0usize;
        for (stripe, positions) in self.stripes.iter().zip(self.by_stripe(keys)) {
            if positions.is_empty() {
                continue;
            }
            let group = positions.iter().map(|position| keys[*position].clone()).collect::<Vec<_>>();
            removed = removed.saturating_add(stripe.invalidate_batch(&group)?);
        }
        Ok(removed)
    }

    // ---- a record's methods: the record's stripe ----

    pub fn invalidate_record(&self, shard_id: ShardId, namespace: &str, record_key: &str) -> Result<(), CacheError> {
        self.record_stripe(shard_id, record_key).invalidate_record(shard_id, namespace, record_key)
    }

    pub fn keys_for_records(&self, shard_id: ShardId, namespace: &str, records: &[&str]) -> CacheRecordKeySnapshot {
        if self.stripes.len() == 1 {
            return self.stripes[0].keys_for_records(shard_id, namespace, records);
        }
        let mut groups: Vec<Vec<&str>> = vec![Vec::new(); self.stripes.len()];
        for record in records {
            groups[stripe_of(shard_id, record, self.stripes.len())].push(record);
        }
        let mut result = CacheRecordKeySnapshot { indexed: true, ..Default::default() };
        let mut keys = std::collections::BTreeSet::new();
        for (stripe, group) in self.stripes.iter().zip(groups) {
            let snapshot = stripe.keys_for_records(shard_id, namespace, &group);
            result.indexed &= snapshot.indexed;
            result.entries_examined = result.entries_examined.saturating_add(snapshot.entries_examined);
            keys.extend(snapshot.keys);
        }
        result.keys = keys.into_iter().collect();
        result
    }

    // ---- a shard's methods: every stripe in turn ----

    fn fold_gc(&self, each: impl Fn(&MultiLayerCache) -> Result<CacheGcReport, CacheError>) -> Result<CacheGcReport, CacheError> {
        let mut reports = Vec::with_capacity(self.stripes.len());
        for stripe in self.stripes.iter() {
            reports.push(each(stripe)?);
        }
        Ok(fold_serialized(reports).unwrap_or_default())
    }

    pub fn invalidate_shard(&self, shard_id: ShardId) -> Result<CacheGcReport, CacheError> {
        self.fold_gc(|stripe| stripe.invalidate_shard(shard_id))
    }

    pub fn invalidate_slot(&self, shard_id: ShardId, routing_slot: u32) -> Result<CacheGcReport, CacheError> {
        self.fold_gc(|stripe| stripe.invalidate_slot(shard_id, routing_slot))
    }

    pub fn invalidate_slots(&self, shard_id: ShardId, routing_slots: &[u32]) -> Result<CacheGcReport, CacheError> {
        self.fold_gc(|stripe| stripe.invalidate_slots(shard_id, routing_slots))
    }

    pub fn invalidate_page_segment(&self, shard_id: ShardId, page_segment_id: u64) -> Result<CacheGcReport, CacheError> {
        self.fold_gc(|stripe| stripe.invalidate_page_segment(shard_id, page_segment_id))
    }

    pub fn entries_for_shard(&self, shard_id: ShardId) -> Vec<CacheEntryInfo> {
        self.stripes.iter().flat_map(|stripe| stripe.entries_for_shard(shard_id)).collect()
    }

    pub fn entries_for_shard_matching(
        &self,
        shard_id: ShardId,
        mut matches: impl FnMut(&CacheKey) -> bool,
    ) -> Vec<CacheEntryInfo> {
        self.stripes.iter().flat_map(|stripe| stripe.entries_for_shard_matching(shard_id, &mut matches)).collect()
    }

    pub fn keys_for_shard(&self, shard_id: ShardId) -> Vec<CacheKey> {
        self.stripes.iter().flat_map(|stripe| stripe.keys_for_shard(shard_id)).collect()
    }

    pub fn keys_for_shard_matching(
        &self,
        shard_id: ShardId,
        mut matches: impl FnMut(&CacheKey) -> bool,
    ) -> Vec<CacheKey> {
        self.stripes.iter().flat_map(|stripe| stripe.keys_for_shard_matching(shard_id, &mut matches)).collect()
    }

    // ---- whole-cache methods: every stripe, folded ----

    /// Every stripe's statistics, folded: counts add, maxima take the largest, and the write-budget
    /// share takes the tightest. One stripe folds to exactly its own statistics.
    pub fn stats(&self) -> CacheStats {
        fold_serialized(self.stripes.iter().map(MultiLayerCache::stats)).unwrap_or_default()
    }

    pub fn eviction_report(&self) -> CacheEvictionReport {
        fold_serialized(self.stripes.iter().map(MultiLayerCache::eviction_report)).unwrap_or_default()
    }

    pub fn pressure_snapshot(&self) -> CachePressureSnapshot {
        let mut total = CachePressureSnapshot::default();
        for stripe in self.stripes.iter() {
            let pressure = stripe.pressure_snapshot();
            total.memory_bytes = total.memory_bytes.saturating_add(pressure.memory_bytes);
            total.disk_bytes = total.disk_bytes.saturating_add(pressure.disk_bytes);
            total.async_writeback_queue_bytes =
                total.async_writeback_queue_bytes.saturating_add(pressure.async_writeback_queue_bytes);
            total.async_writeback_queue_depth =
                total.async_writeback_queue_depth.saturating_add(pressure.async_writeback_queue_depth);
        }
        total
    }

    /// Each stripe's resident memory bytes, in stripe order: how evenly the stripes fill.
    pub fn stripe_memory_bytes(&self) -> Vec<u64> {
        self.stripes.iter().map(|stripe| stripe.pressure_snapshot().memory_bytes as u64).collect()
    }

    pub fn item_count_for_tier(&self, tier: CacheTier) -> usize {
        self.stripes.iter().map(|stripe| stripe.item_count_for_tier(tier)).sum()
    }

    /// The whole cache's budget for `tier`: the stripes' budgets added up.
    pub fn capacity_for_tier(&self, tier: CacheTier) -> usize {
        self.stripes.iter().map(|stripe| stripe.capacity_for_tier(tier)).sum()
    }

    /// Sets the whole cache's budget for `tier`, an equal part to each stripe. The parts never add
    /// up to more than `capacity`.
    pub fn set_capacity_for_tier(&self, tier: CacheTier, capacity: usize) {
        let part = capacity / self.stripes.len();
        for stripe in self.stripes.iter() {
            stripe.set_capacity_for_tier(tier, part);
        }
    }

    pub fn drain_async_writeback(&self, max_jobs: usize) -> Result<CacheWritebackDrainReport, CacheError> {
        let mut reports = Vec::with_capacity(self.stripes.len());
        for stripe in self.stripes.iter() {
            reports.push(stripe.drain_async_writeback(max_jobs)?);
        }
        Ok(fold_serialized(reports).expect("a cache has at least one stripe"))
    }

    pub fn record_compaction_latency_micros(&self, micros: u64) {
        self.stripes[0].record_compaction_latency_micros(micros)
    }

    pub fn set_async_writeback_queue_limit_for_test(&self, limit: usize) {
        for stripe in self.stripes.iter() {
            stripe.set_async_writeback_queue_limit_for_test(limit);
        }
    }

    pub fn clear_memory_for_test(&self) {
        for stripe in self.stripes.iter() {
            stripe.clear_memory_for_test();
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

    fn striped(memory: usize, stripes: usize) -> (tempfile::TempDir, EngineCache) {
        let dir = tempfile::tempdir().unwrap();
        let mut options = CacheOptions::default();
        options.dram_capacity = memory;
        options.pmem_capacity = 0;
        options.ssd_capacity = 0;
        let cache = EngineCache::striped(CacheFactory::new(options, dir.path()).with_stripes(stripes)).unwrap();
        (dir, cache)
    }

    /// ONE STRIPE ROUTES EVERY METHOD TO THE ONE CACHE. A put, read, peek, pin and invalidation
    /// through the engine cache are seen by the cache it wraps, a shard's listing and invalidation
    /// reach it, and the folded statistics of one cache are that cache's own.
    #[test]
    fn the_single_cache_mode_routes_every_method_to_the_one_cache() {
        let inner = MultiLayerCache::default();
        let cache = EngineCache::shared(inner.clone());
        assert_eq!(cache.stripe_count(), 1);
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

    /// THE WHOLE BUDGET HOLDS, AND ONE BUSY SHARD CAN FILL MORE THAN ITS SHARE OF IT. Sixteen stripes
    /// share 16 MiB; the stripes' budgets add up to no more than that. Shard 1 alone writes 12 MiB
    /// of 4 KiB values -- three quarters of the cache, far past the 1/4 an even split among four
    /// shards would give it -- and keeps most of them resident, while the cache never holds more
    /// than its budget.
    #[test]
    fn one_busy_shard_fills_more_than_its_share_of_one_budget() {
        let total = 16 << 20;
        let (_dir, cache) = striped(total, 16);
        assert!(cache.capacity_for_tier(CacheTier::Memory) <= total);
        let value = vec![5u8; 4096];
        let written = (12 << 20) / value.len();
        for i in 0..written {
            cache.put_memory_only(key(1, &format!("hot-{i}")), value.clone());
        }
        for shard in [2, 3, 4] {
            cache.put_memory_only(key(shard, "cold"), value.clone());
        }
        let resident = cache.keys_for_shard(1).len() * value.len();
        assert!(resident > total / 4, "the busy shard holds {resident} bytes: no more than a quarter of {total}");
        let held = cache.pressure_snapshot().memory_bytes;
        assert!(held as usize <= total, "the cache holds {held} bytes, over its budget {total}");
    }

    /// INVALIDATING A SHARD REACHES ITS KEYS IN EVERY STRIPE AND NO OTHER SHARD'S.
    #[test]
    fn invalidating_a_shard_touches_only_that_shards_keys() {
        let (_dir, cache) = striped(64 << 20, 8);
        for i in 0..200 {
            cache.put(key(1, &format!("a{i}")), b"one".to_vec()).unwrap();
            cache.put(key(2, &format!("b{i}")), b"two".to_vec()).unwrap();
        }
        let stripes_used = (0..200).map(|i| stripe_of(1, &format!("a{i}"), 8)).collect::<std::collections::BTreeSet<_>>();
        assert!(stripes_used.len() > 1, "shard 1's keys all landed in one stripe: {stripes_used:?}");
        cache.invalidate_shard(1).unwrap();
        assert!((0..200).all(|i| !cache.peek(&key(1, &format!("a{i}")))), "a key of shard 1 survived its invalidation");
        assert!((0..200).all(|i| cache.peek(&key(2, &format!("b{i}")))), "invalidating shard 1 removed a key of shard 2");
    }

    /// EVERY KEY OF ONE RECORD SHARES A STRIPE, so a record's invalidation and its record-key
    /// lookup visit one stripe and still find every key.
    #[test]
    fn a_records_keys_share_a_stripe_and_its_invalidation_finds_them() {
        let (_dir, cache) = striped(64 << 20, 8);
        cache.enable_record_key_index("string");
        for record in ["r1", "r2", "r3", "r4", "r5"] {
            cache.put(key(3, record), b"v".to_vec()).unwrap();
        }
        let found = cache.keys_for_records(3, "string", &["r1", "r2", "r3", "r4", "r5"]);
        assert_eq!(found.keys.len(), 5, "{found:?}");
        cache.invalidate_record(3, "string", "r2").unwrap();
        assert!(!cache.peek(&key(3, "r2")));
        assert!(cache.peek(&key(3, "r1")) && cache.peek(&key(3, "r5")));
    }

    /// A batch answers in the caller's order whatever stripes its keys land in.
    #[test]
    fn a_batch_answers_in_the_callers_order_across_stripes() {
        let (_dir, cache) = striped(64 << 20, 8);
        let keys = (0..64).map(|i| key(1 + i % 3, &format!("k{i}"))).collect::<Vec<_>>();
        let stored = cache.put_batch(keys.iter().map(|key| (key.clone(), key.record_key.as_bytes().to_vec())).collect()).unwrap();
        assert_eq!(stored, keys.len());
        let values = cache.get_shared_batch(&keys).unwrap();
        for (key, value) in keys.iter().zip(values) {
            assert_eq!(value.as_deref(), Some(key.record_key.as_bytes()));
        }
        assert_eq!(cache.invalidate_batch(&keys).unwrap(), keys.len());
    }

    /// READERS ON DIFFERENT STRIPES DO NOT WAIT FOR EACH OTHER. One thread keeps a stripe's write
    /// lock busy with writes to keys routed to it; reads and writes of keys routed to every OTHER
    /// stripe all finish meanwhile.
    #[test]
    fn a_read_on_one_stripe_finishes_while_another_stripe_is_busy() {
        let (_dir, cache) = striped(64 << 20, 8);
        let busy_stripe = stripe_of(2, "busy-0", 8);
        let busy_keys = (0..100_000)
            .map(|i| format!("busy-{i}"))
            .filter(|record| stripe_of(2, record, 8) == busy_stripe)
            .take(64)
            .collect::<Vec<_>>();
        let other_keys = (0..100_000)
            .map(|i| format!("k{i}"))
            .filter(|record| stripe_of(1, record, 8) != busy_stripe)
            .take(2_000)
            .collect::<Vec<_>>();
        assert_eq!(other_keys.len(), 2_000, "too few records route away from the busy stripe");
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy = {
            let (cache, stop) = (cache.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut i = 0usize;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    cache.put_memory_only(key(2, &busy_keys[i % busy_keys.len()]), vec![0u8; 4096]);
                    i += 1;
                }
            })
        };
        let started = std::time::Instant::now();
        for record in &other_keys {
            cache.put_memory_only(key(1, record), vec![1u8; 64]);
            assert!(cache.get_memory(&key(1, record)).is_some());
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        busy.join().unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(30));
        assert!(other_keys.iter().all(|record| stripe_of(1, record, 8) != busy_stripe));
    }

    /// A HOT SHARD'S KEYS LAND ON EVERY STRIPE, NOT ONE, AND THE STRIPES FILL EVENLY UNDER A SKEWED
    /// LOAD. Shard 1 writes 90% of 4,000 records and shards 2-4 the rest. Shard 1's keys reach all 16
    /// stripes, and no stripe holds more than twice the mean resident bytes. Prints the per-stripe
    /// spread as `STRIPE_OCCUPANCY min=.. mean=.. max=..`.
    #[test]
    fn a_hot_shards_keys_land_on_every_stripe_under_a_skewed_load() {
        let (_dir, cache) = striped(256 << 20, 16);
        let value = vec![3u8; 1024];
        for i in 0..4_000 {
            let shard = if i % 10 == 0 { 2 + (i / 10) % 3 } else { 1 };
            cache.put_memory_only(key(shard, &format!("rec-{i}")), value.clone());
        }
        let hot_stripes = cache.keys_for_shard(1).iter().map(|key| stripe_of(1, &key.record_key, 16)).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(hot_stripes.len(), 16, "the hot shard's keys reached only {} of 16 stripes", hot_stripes.len());
        let bytes = cache.stripe_memory_bytes();
        let (min, max) = (*bytes.iter().min().unwrap(), *bytes.iter().max().unwrap());
        let mean = bytes.iter().sum::<u64>() / bytes.len() as u64;
        println!("STRIPE_OCCUPANCY min={min} mean={mean} max={max} stripes={}", bytes.len());
        assert!(max <= mean * 2, "one stripe holds {max} bytes, over twice the mean {mean}: {bytes:?}");
    }

    /// MEASUREMENT, not a gate: eight threads read and rewrite records of one shard through a cache
    /// of 1 stripe and of 16. Prints `STRIPE_READ_MS stripes=<k> ms=<n>` for each.
    #[test]
    #[ignore = "measurement; run with --ignored --nocapture"]
    fn measure_a_read_heavy_load_on_one_stripe_and_on_sixteen() {
        for stripes in [1usize, 16] {
            let (_dir, cache) = striped(256 << 20, stripes);
            let records = (0..4_096).map(|i| format!("rec-{i}")).collect::<Arc<[String]>>();
            for record in records.iter() {
                cache.put_memory_only(key(1, record), vec![1u8; 256]);
            }
            let started = std::time::Instant::now();
            let workers = (0..8)
                .map(|worker| {
                    let (cache, records) = (cache.clone(), records.clone());
                    std::thread::spawn(move || {
                        for i in 0..50_000usize {
                            let record = &records[(i * 31 + worker * 977) % records.len()];
                            if i % 10 == 0 {
                                cache.put_memory_only(key(1, record), vec![2u8; 256]);
                            } else {
                                assert!(cache.get_memory_shared(&key(1, record)).is_some());
                            }
                        }
                    })
                })
                .collect::<Vec<_>>();
            for worker in workers {
                worker.join().unwrap();
            }
            println!("STRIPE_READ_MS stripes={stripes} ms={}", started.elapsed().as_millis());
        }
    }

    /// The stripe of a record is fixed: the same in every call and every process.
    #[test]
    fn a_records_stripe_is_fixed() {
        assert_eq!(stripe_of(7, "row", 16), stripe_of(7, "row", 16));
        assert_eq!(stripe_of(7, "row", 1), 0);
        let spread = (0..1_000).map(|i| stripe_of(7, &format!("row-{i}"), 16)).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(spread.len(), 16, "1,000 records reached only {} of 16 stripes", spread.len());
    }
}
