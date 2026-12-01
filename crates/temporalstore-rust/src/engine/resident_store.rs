// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SHARD'S RESIDENT VALUES: the bytes of values carried in the log, kept in memory until the dump
//! writes their blocks -- the role a partition's in-memory log items play.
//!
//! It is a map with NO REPLACEMENT POLICY and NO DISK TIER: a value stays until it is overwritten,
//! invalidated, or released when the index stops naming its address. Blocks read from slabs are not
//! here; they are cached by the block cache.
//!
//! A BACKSTOP, NOT A BUDGET. A store built with a ceiling drops its OLDEST values once it holds more
//! than that, and counts each drop (`backstop_drops`). A dropped value is still durable in the log
//! and the next read makes it resident again, so the backstop costs a read and never a value. It is
//! there for the values whose index entries die where no release reaches them yet; once every death
//! releases, the counter stays at zero and the backstop goes.
//!
//! A value's key is its block key. The routing slot a `page_with_slot` key carries is kept as a side
//! index (so the values of one slot can be named) but is not part of the identity: the same
//! address names the same bytes whatever slot it was filed under, so a release needs the address
//! alone.
//!
//! The methods carry the signatures of the cache this store replaced, so the engine's read and
//! write paths call it unchanged.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use matrixcache::{
    CacheEntryInfo, CacheError, CacheGcReport, CacheKey, CachePressureSnapshot, CacheReadTier,
    CacheRecordKeySnapshot, CacheStats, CacheTier, CacheWritebackDrainReport,
};

use crate::types::ShardId;

/// The routing slot a key was filed under, and its selector without it.
fn split_slot(selector: &str) -> (Option<u32>, &str) {
    if let Some(rest) = selector.strip_prefix("slot-") {
        if let Some((slot, tail)) = rest.split_once(':') {
            if let Ok(slot) = slot.parse() {
                return (Some(slot), tail);
            }
        }
    }
    (None, selector)
}

/// The key a value is held under: the block key with the routing slot taken out of the selector.
fn identity(key: &CacheKey) -> (CacheKey, Option<u32>) {
    let (slot, tail) = split_slot(&key.selector);
    if slot.is_none() {
        return (key.clone(), None);
    }
    let mut held = key.clone();
    held.selector = Cow::Owned(tail.to_string());
    (held, slot)
}

#[derive(Debug)]
struct Inner {
    values: HashMap<CacheKey, (Arc<[u8]>, Option<u32>)>,
    by_slot: HashMap<(ShardId, u32), HashSet<CacheKey>>,
    bytes: usize,
    /// Insertion order, oldest first, for the backstop. A key that left is skipped when reached.
    order: VecDeque<CacheKey>,
    ceiling: usize,
    backstop_drops: u64,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            values: HashMap::new(),
            by_slot: HashMap::new(),
            bytes: 0,
            order: VecDeque::new(),
            ceiling: usize::MAX,
            backstop_drops: 0,
        }
    }
}

impl Inner {
    fn insert(&mut self, key: &CacheKey, value: Arc<[u8]>) {
        let (held, slot) = identity(key);
        let len = value.len();
        if let Some((old, old_slot)) = self.values.insert(held.clone(), (value, slot)) {
            self.bytes = self.bytes.saturating_sub(old.len());
            if old_slot != slot {
                self.unindex(&held, old_slot);
            }
        }
        self.bytes = self.bytes.saturating_add(len);
        if let Some(slot) = slot {
            self.by_slot.entry((held.shard_id, slot)).or_default().insert(held.clone());
        }
        if self.ceiling != usize::MAX {
            self.order.push_back(held);
            self.backstop();
        }
    }

    /// Drops the oldest values until the store is back under its ceiling.
    fn backstop(&mut self) {
        while self.bytes > self.ceiling {
            let Some(oldest) = self.order.pop_front() else { break };
            if self.remove_held(&oldest) {
                self.backstop_drops += 1;
            }
        }
        if self.order.len() > 2 * self.values.len() + 64 {
            let values = &self.values;
            let mut seen = HashSet::new();
            let mut order = std::mem::take(&mut self.order);
            order.retain(|key| values.contains_key(key) && seen.insert(key.clone()));
            self.order = order;
        }
    }

    fn unindex(&mut self, held: &CacheKey, slot: Option<u32>) {
        let Some(slot) = slot else { return };
        let id = (held.shard_id, slot);
        if let Some(keys) = self.by_slot.get_mut(&id) {
            keys.remove(held);
            if keys.is_empty() {
                self.by_slot.remove(&id);
            }
        }
    }

    fn remove_held(&mut self, held: &CacheKey) -> bool {
        let Some((old, slot)) = self.values.remove(held) else { return false };
        self.bytes = self.bytes.saturating_sub(old.len());
        self.unindex(held, slot);
        true
    }

    fn remove_where(&mut self, keep: impl Fn(&CacheKey) -> bool) -> usize {
        let doomed = self.values.keys().filter(|key| !keep(key)).cloned().collect::<Vec<_>>();
        doomed.iter().filter(|key| self.remove_held(key)).count()
    }
}

/// One shard's resident values. Cloning shares the store.
#[derive(Debug, Clone, Default)]
pub struct ResidentStore {
    inner: Arc<RwLock<Inner>>,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
    puts: Arc<AtomicU64>,
    invalidations: Arc<AtomicU64>,
}

fn report(shard_id: ShardId, memory_entries_removed: usize) -> CacheGcReport {
    CacheGcReport { shard_id, memory_entries_removed, disk_bytes_removed: 0 }
}

impl ResidentStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// A store whose backstop drops its oldest values beyond `ceiling` bytes.
    pub fn with_ceiling(ceiling: usize) -> Self {
        let store = Self::default();
        store.write().ceiling = ceiling.max(1);
        store
    }

    /// Values the backstop has dropped since the store was built.
    pub fn backstop_drops(&self) -> u64 {
        self.read().backstop_drops
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lookup(&self, key: &CacheKey) -> Option<Arc<[u8]>> {
        let (held, _) = identity(key);
        let value = self.read().values.get(&held).map(|(value, _)| Arc::clone(value));
        let counter = if value.is_some() { &self.hits } else { &self.misses };
        counter.fetch_add(1, Ordering::Relaxed);
        value
    }

    pub fn get(&self, key: &CacheKey) -> Result<Option<Vec<u8>>, CacheError> {
        Ok(self.lookup(key).map(|value| value.to_vec()))
    }

    pub fn get_shared(&self, key: &CacheKey) -> Result<Option<Arc<[u8]>>, CacheError> {
        Ok(self.lookup(key))
    }

    pub fn get_memory(&self, key: &CacheKey) -> Option<Vec<u8>> {
        self.lookup(key).map(|value| value.to_vec())
    }

    pub fn get_memory_shared(&self, key: &CacheKey) -> Option<Arc<[u8]>> {
        self.lookup(key)
    }

    pub fn get_shared_batch(&self, keys: &[CacheKey]) -> Result<Vec<Option<Arc<[u8]>>>, CacheError> {
        Ok(keys.iter().map(|key| self.lookup(key)).collect())
    }

    pub fn peek(&self, key: &CacheKey) -> bool {
        let (held, _) = identity(key);
        self.read().values.contains_key(&held)
    }

    pub fn peek_tier(&self, key: &CacheKey) -> Option<CacheReadTier> {
        self.peek(key).then_some(CacheReadTier::Memory)
    }

    pub fn put(&self, key: CacheKey, value: Vec<u8>) -> Result<(), CacheError> {
        self.put_shared(key, value.into())
    }

    pub fn put_shared(&self, key: CacheKey, value: Arc<[u8]>) -> Result<(), CacheError> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.write().insert(&key, value);
        Ok(())
    }

    pub fn put_memory_only(&self, key: CacheKey, value: Vec<u8>) {
        let _ = self.put(key, value);
    }

    pub fn invalidate(&self, key: &CacheKey) -> Result<(), CacheError> {
        let (held, _) = identity(key);
        if self.write().remove_held(&held) {
            self.invalidations.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn invalidate_memory_only(&self, key: &CacheKey) {
        let _ = self.invalidate(key);
    }

    pub fn invalidate_batch(&self, keys: &[CacheKey]) -> Result<usize, CacheError> {
        let mut inner = self.write();
        Ok(keys.iter().filter(|key| inner.remove_held(&identity(key).0)).count())
    }

    /// Releases the value held at a block address, whatever slot it was filed under.
    pub fn release_address(&self, shard_id: ShardId, slab: u64, offset: u64, length: u64) -> bool {
        let (held, _) = identity(&CacheKey::page_with_slot(shard_id, slab, offset, length, None));
        self.write().remove_held(&held)
    }

    pub fn invalidate_shard(&self, shard_id: ShardId) -> Result<CacheGcReport, CacheError> {
        Ok(report(shard_id, self.write().remove_where(|key| key.shard_id != shard_id)))
    }

    pub fn invalidate_slot(&self, shard_id: ShardId, routing_slot: u32) -> Result<CacheGcReport, CacheError> {
        self.invalidate_slots(shard_id, &[routing_slot])
    }

    pub fn invalidate_slots(&self, shard_id: ShardId, routing_slots: &[u32]) -> Result<CacheGcReport, CacheError> {
        let mut inner = self.write();
        let keys = routing_slots
            .iter()
            .filter_map(|slot| inner.by_slot.get(&(shard_id, *slot)))
            .flat_map(|keys| keys.iter().cloned())
            .collect::<Vec<_>>();
        let removed = keys.iter().filter(|key| inner.remove_held(key)).count();
        Ok(report(shard_id, removed))
    }

    pub fn invalidate_page_segment(&self, shard_id: ShardId, page_segment_id: u64) -> Result<CacheGcReport, CacheError> {
        let record_key = format!("segment-{page_segment_id:020}");
        let removed = self.write().remove_where(|key| {
            !(key.shard_id == shard_id && key.namespace == "page" && key.record_key.as_ref() == record_key)
        });
        Ok(report(shard_id, removed))
    }

    pub fn entries_for_shard(&self, shard_id: ShardId) -> Vec<CacheEntryInfo> {
        self.entries_for_shard_matching(shard_id, |_| true)
    }

    pub fn entries_for_shard_matching(
        &self,
        shard_id: ShardId,
        mut matches: impl FnMut(&CacheKey) -> bool,
    ) -> Vec<CacheEntryInfo> {
        let inner = self.read();
        let mut entries = inner
            .values
            .iter()
            .filter(|(key, _)| key.shard_id == shard_id)
            .filter(|(key, _)| matches(key))
            .map(|(key, (value, slot))| CacheEntryInfo {
                shard_id,
                namespace: key.namespace.to_string(),
                record_key: key.record_key.to_string(),
                selector: key.selector.to_string(),
                memory_bytes: value.len() as u64,
                routing_slot: *slot,
                ..Default::default()
            })
            .collect::<Vec<_>>();
        entries.sort_by(|a, b| (&a.namespace, &a.record_key, &a.selector).cmp(&(&b.namespace, &b.record_key, &b.selector)));
        entries
    }

    pub fn keys_for_shard(&self, shard_id: ShardId) -> Vec<CacheKey> {
        self.keys_for_shard_matching(shard_id, |_| true)
    }

    pub fn keys_for_shard_matching(&self, shard_id: ShardId, mut matches: impl FnMut(&CacheKey) -> bool) -> Vec<CacheKey> {
        let mut keys = self
            .read()
            .values
            .keys()
            .filter(|key| key.shard_id == shard_id && matches(key))
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    pub fn keys_for_records(&self, shard_id: ShardId, namespace: &str, records: &[&str]) -> CacheRecordKeySnapshot {
        let keys = self.keys_for_shard_matching(shard_id, |key| {
            key.namespace == namespace && records.contains(&key.record_key.as_ref())
        });
        CacheRecordKeySnapshot { entries_examined: keys.len(), keys, indexed: true }
    }

    pub fn len(&self) -> usize {
        self.read().values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn memory_used(&self) -> usize {
        self.read().bytes
    }

    pub fn stats(&self) -> CacheStats {
        let mut stats = CacheStats {
            memory_hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed),
            invalidations: self.invalidations.load(Ordering::Relaxed),
            ..Default::default()
        };
        stats.memory_bytes = self.memory_used() as u64;
        stats
    }

    pub fn pressure_snapshot(&self) -> CachePressureSnapshot {
        CachePressureSnapshot { memory_bytes: self.memory_used() as u64, ..Default::default() }
    }

    pub fn item_count_for_tier(&self, tier: CacheTier) -> usize {
        if matches!(tier, CacheTier::Memory) { self.len() } else { 0 }
    }

    /// Memory reports the backstop's ceiling (unbounded when there is none); no other tier exists.
    pub fn capacity_for_tier(&self, tier: CacheTier) -> usize {
        if matches!(tier, CacheTier::Memory) { self.read().ceiling } else { 0 }
    }

    pub fn drain_async_writeback(&self, _max_jobs: usize) -> Result<CacheWritebackDrainReport, CacheError> {
        Ok(CacheWritebackDrainReport { requested: 0, drained: 0, remaining: 0 })
    }

    /// Nothing is ever evicted, so nothing needs pinning.
    pub fn pin(&self, _key: CacheKey) {}

    pub fn unpin(&self, _key: &CacheKey) {}

    /// Every value is indexed by its record already.
    pub fn enable_record_key_index(&self, _namespace: &str) {}

    pub fn record_compaction_latency_micros(&self, _micros: u64) {}

    pub fn set_async_writeback_queue_limit_for_test(&self, _limit: usize) {}

    pub fn clear_memory_for_test(&self) {
        let mut inner = self.write();
        inner.values.clear();
        inner.by_slot.clear();
        inner.order.clear();
        inner.bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOT: u64 = u32::MAX as u64;

    fn hot(shard: ShardId, offset: u64, slot: u32) -> CacheKey {
        CacheKey::page_with_slot(shard, HOT, offset, 8, Some(slot))
    }

    /// A RESIDENT VALUE STAYS UNTIL SOMETHING RELEASES IT: no budget ages it out, and the byte
    /// count is exact through overwrites.
    #[test]
    fn a_resident_value_stays_until_released_whatever_the_total() {
        let store = ResidentStore::new();
        for offset in 0..1_024u64 {
            store.put_memory_only(hot(1, offset, (offset % 16) as u32), vec![7u8; 64 << 10]);
        }
        assert_eq!(store.len(), 1_024);
        assert_eq!(store.memory_used(), 1_024 * (64 << 10));
        assert!((0..1_024u64).all(|offset| store.peek(&hot(1, offset, (offset % 16) as u32))));
        store.put_memory_only(hot(1, 0, 0), vec![1u8; 10]);
        assert_eq!(store.memory_used(), 1_023 * (64 << 10) + 10, "an overwrite is charged once");
    }

    /// THE BACKSTOP DROPS THE OLDEST VALUES PAST ITS CEILING, AND COUNTS THEM.
    #[test]
    fn the_backstop_drops_the_oldest_values_past_its_ceiling_and_counts_them() {
        let store = ResidentStore::with_ceiling(100);
        for offset in 0..12u64 {
            store.put_memory_only(hot(1, offset, 1), vec![1u8; 10]);
        }
        assert_eq!(store.memory_used(), 100);
        assert_eq!(store.backstop_drops(), 2);
        assert!(!store.peek(&hot(1, 0, 1)) && !store.peek(&hot(1, 1, 1)), "the oldest stayed");
        assert!(store.peek(&hot(1, 11, 1)), "the newest was dropped");
        assert_eq!(ResidentStore::new().capacity_for_tier(CacheTier::Memory), usize::MAX);
    }

    /// AN ADDRESS NAMES ITS VALUE WHATEVER SLOT IT WAS FILED UNDER, so a release needs the address
    /// alone; the slot still names the values filed under it.
    #[test]
    fn an_address_names_its_value_whatever_slot_it_was_filed_under() {
        let store = ResidentStore::new();
        store.put_memory_only(hot(1, 40, 3), b"value".to_vec());
        assert_eq!(store.get(&hot(1, 40, 9)).unwrap().as_deref(), Some(&b"value"[..]));
        assert!(store.release_address(1, HOT, 40, 8));
        assert!(!store.peek(&hot(1, 40, 3)));
        store.put_memory_only(hot(1, 41, 3), b"a".to_vec());
        store.put_memory_only(hot(1, 42, 4), b"b".to_vec());
        assert_eq!(store.invalidate_slots(1, &[3]).unwrap().memory_entries_removed, 1);
        assert!(store.peek(&hot(1, 42, 4)) && !store.peek(&hot(1, 41, 3)));
        assert_eq!(store.memory_used(), 1);
    }
}
