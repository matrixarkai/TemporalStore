// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::collections::HashMap;
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};

/// Derived membership only: the values are the canonical descriptor records.
/// Never acquire a descriptor, writer, or catalog guard while holding this lock.
#[derive(Debug, Default)]
struct ActiveLeaseIndex {
    entries: Mutex<BTreeMap<u64, Arc<SlabRecord>>>,
    #[cfg(test)]
    visits: AtomicUsize,
    #[cfg(test)]
    lock_attempts: AtomicUsize,
}

impl ActiveLeaseIndex {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Arc<SlabRecord>>> {
        #[cfg(test)]
        self.lock_attempts.fetch_add(1, Ordering::Relaxed);
        self.entries.lock().expect("active lease index poisoned")
    }

    fn remove_if_current(entries: &mut BTreeMap<u64, Arc<SlabRecord>>, record: &Arc<SlabRecord>) {
        if entries
            .get(&record.index_id)
            .is_some_and(|entry| Arc::ptr_eq(entry, record))
        {
            entries.remove(&record.index_id);
        }
    }
}

/// Derived membership only, like [`ActiveLeaseIndex`]: the slabs each shard owns, keyed by the
/// owning shard. It is the per-shard view of one store-wide catalog. A shard creates, rolls and
/// destroys only slabs it owns, so "the slabs of shard X" is a question about X alone and is
/// answered from X's entry instead of a filter over every slab the store holds.
///
/// Nothing assigns an owner through it. A record is indexed when it is installed, unindexed when
/// it is retired, and re-indexed whenever a descriptor write guard that changed its owner drops
/// -- so every site that writes `owner_shard_id` (rolls, recovery, manifest rebuild) is followed
/// without being edited, and a write that bypasses the index cannot exist.
///
/// Lock order: a descriptor guard may be held while taking this lock, never the reverse.
#[derive(Debug, Default)]
pub(super) struct OwnerIndex {
    maps: Mutex<OwnerMaps>,
    #[cfg(test)]
    visits: AtomicUsize,
}

/// Both directions of the owner index, changed together under one lock.
#[derive(Debug, Default)]
struct OwnerMaps {
    /// Each shard's owned slab ids.
    shards: BTreeMap<u64, BTreeSet<u64>>,
    /// Each owned slab's shard: what a reader holding only a slab id resolves a file through.
    owner_of: HashMap<u64, u64>,
    unowned_sealed: BTreeSet<u64>,
    quarantine: BTreeSet<(Option<u64>, u64)>,
}

impl OwnerIndex {
    fn lock(&self) -> std::sync::MutexGuard<'_, OwnerMaps> {
        self.maps.lock().expect("slab owner index poisoned")
    }

    fn unlink(maps: &mut OwnerMaps, owner: u64, id: u64) {
        if let Some(owned) = maps.shards.get_mut(&owner) {
            owned.remove(&id);
            if owned.is_empty() {
                maps.shards.remove(&owner);
            }
        }
        if maps.owner_of.get(&id) == Some(&owner) {
            maps.owner_of.remove(&id);
        }
    }

    /// The shard that owns slab `id`, or `None` for an unowned or retired slab. Takes only this
    /// index's own lock, which nests inside no other, so a reader may call it with no catalog lock.
    pub(super) fn owner_of(&self, id: u64) -> Option<u64> {
        self.lock().owner_of.get(&id).copied()
    }
}

// Only transitions that change membership take the shared index lock.
// An owned slab becoming sealed stays in its existing shard list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Membership {
    owner: Option<u64>,
    unowned_sealed: bool,
    quarantined: bool,
}

impl Membership {
    fn of(row: &BlockStoreSlabDescriptor) -> Self {
        Self {
            owner: row.owner_shard_id,
            unowned_sealed: row.owner_shard_id.is_none() && row.state == BlockStoreSlabState::Sealed,
            quarantined: row.state == BlockStoreSlabState::DelayedDestroy,
        }
    }
}

/// A descriptor write guard that keeps the owner index in step with the record when it drops.
pub(super) struct DescriptorWrite<'a> {
    guard: RwLockWriteGuard<'a, BlockStoreSlabDescriptor>,
    record: &'a SlabRecord,
}

impl std::fmt::Debug for DescriptorWrite<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.guard.fmt(formatter)
    }
}

impl std::ops::Deref for DescriptorWrite<'_> {
    type Target = BlockStoreSlabDescriptor;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl std::ops::DerefMut for DescriptorWrite<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl Drop for DescriptorWrite<'_> {
    fn drop(&mut self) {
        // Still holding the descriptor guard, so no later writer can index an older owner.
        self.record.index_owner(Some(Membership::of(&self.guard)));
    }
}

#[derive(Debug)]
pub(super) struct SlabRecord {
    descriptor: RwLock<BlockStoreSlabDescriptor>,
    writers: AtomicUsize,
    index_id: u64,
    index: Weak<ActiveLeaseIndex>,
    owners: Weak<OwnerIndex>,
    // The membership this record is filed under in `owners`; written only under that lock, and read
    // alone by the unchanged-membership fast path.
    indexed_owner: Mutex<Option<Membership>>,
    // One-way namespace-incarnation fence, not a second active-state authority.
    retired: AtomicBool,
    #[cfg(test)]
    drop_probe: Mutex<Option<RecordDropProbe>>,
}

#[cfg(test)]
#[derive(Debug)]
struct RecordDropProbe {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
    drops: Arc<AtomicUsize>,
}

#[cfg(test)]
impl Drop for SlabRecord {
    fn drop(&mut self) {
        if let Some(probe) = self.drop_probe.get_mut().unwrap().take() {
            probe.drops.fetch_add(1, Ordering::Relaxed);
            let _ = probe.entered.send(());
            let _ = probe.release.recv();
        }
    }
}

impl SlabRecord {
    fn new(
        id: u64,
        descriptor: BlockStoreSlabDescriptor,
        index: &Arc<ActiveLeaseIndex>,
        owners: &Arc<OwnerIndex>,
    ) -> Arc<Self> {
        Arc::new(Self {
            descriptor: RwLock::new(descriptor),
            writers: AtomicUsize::new(0),
            index_id: id,
            index: Arc::downgrade(index),
            owners: Arc::downgrade(owners),
            indexed_owner: Mutex::new(None),
            retired: AtomicBool::new(false),
            #[cfg(test)]
            drop_probe: Mutex::new(None),
        })
    }

    fn read(&self) -> RwLockReadGuard<'_, BlockStoreSlabDescriptor> {
        self.descriptor.read().expect("slab record poisoned")
    }

    fn write(&self) -> DescriptorWrite<'_> {
        DescriptorWrite {
            guard: self.descriptor.write().expect("slab record poisoned"),
            record: self,
        }
    }

    /// File this record under `owner` in the owner index, moving it from any owner it was filed
    /// under before. A retired record is never filed: its replacement, if any, files itself.
    fn index_owner(&self, owner: Option<Membership>) {
        // Fast path, taken by almost every descriptor write: membership did not change, so the
        // store-wide index lock is not touched and writes on different shards do not meet here.
        // Only this record's own slot is read; it changes only under the index lock below, and a
        // concurrent retire can only move it toward `None`, which the slow path settles.
        {
            let indexed = self.indexed_owner.lock().expect("slab owner slot poisoned");
            let owner = if self.retired.load(Ordering::Acquire) { None } else { owner };
            if *indexed == owner {
                return;
            }
        }
        let Some(owners) = self.owners.upgrade() else {
            return;
        };
        let mut maps = owners.lock();
        let mut indexed = self.indexed_owner.lock().expect("slab owner slot poisoned");
        let owner = if self.retired.load(Ordering::Acquire) { None } else { owner };
        if *indexed == owner {
            return;
        }
        let previous = indexed.take();
        let old_shard = previous.and_then(|entry| entry.owner);
        let new_shard = owner.and_then(|entry| entry.owner);
        if old_shard != new_shard {
            if let Some(old) = old_shard {
                OwnerIndex::unlink(&mut maps, old, self.index_id);
            }
            if let Some(new) = new_shard {
                maps.shards.entry(new).or_default().insert(self.index_id);
                maps.owner_of.insert(self.index_id, new);
            }
        }
        if previous.is_some_and(|entry| entry.unowned_sealed) {
            maps.unowned_sealed.remove(&self.index_id);
        }
        if previous.is_some_and(|entry| entry.quarantined) {
            maps.quarantine.remove(&(old_shard, self.index_id));
        }
        if owner.is_some_and(|entry| entry.unowned_sealed) {
            maps.unowned_sealed.insert(self.index_id);
        }
        if owner.is_some_and(|entry| entry.quarantined) {
            maps.quarantine.insert((new_shard, self.index_id));
        }
        *indexed = owner;
    }

    /// Take a retired record out of the owner index. Called after `retired` is set.
    fn unindex_owner(&self) {
        self.index_owner(None);
    }

    /// File a newly installed record under the owner its descriptor names.
    fn index_installed(&self) {
        let descriptor = self.read();
        self.index_owner(Some(Membership::of(&descriptor)));
    }

    fn protected(&self) -> bool {
        self.writers.load(Ordering::Acquire) != 0
    }

    fn lease(record: &Arc<Self>) -> Option<SlabWriterLease> {
        let index = record.index.upgrade()?;
        let mut entries = index.lock();
        if record.retired.load(Ordering::Acquire) {
            return None;
        }
        if let Some(entry) = entries.get(&record.index_id) {
            assert!(
                Arc::ptr_eq(entry, record),
                "different active physical incarnation"
            );
        }
        record
            .writers
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                count.checked_add(1)
            })
            .expect("physical writer lease count exhausted");
        entries
            .entry(record.index_id)
            .or_insert_with(|| record.clone());
        Some(SlabWriterLease {
            record: record.clone(),
            index: index.clone(),
        })
    }
}

/// The Arc allocation is this physical incarnation's identity. A stale lease can
/// only release its own record, never a replacement installed under the same ID.
#[derive(Debug)]
pub(super) struct SlabWriterLease {
    record: Arc<SlabRecord>,
    index: Arc<ActiveLeaseIndex>,
}

impl SlabWriterLease {
    pub(super) fn snapshot(&self) -> BlockStoreSlabDescriptor {
        self.record.read().clone()
    }

    pub(super) fn fork(&self) -> Self {
        SlabRecord::lease(&self.record).expect("live lease cannot belong to a retired record")
    }

    pub(super) fn seal(&self) {
        let mut slab = self.record.write();
        slab.state = BlockStoreSlabState::Sealed;
        slab.updated_unix_ms = Some(now_unix_ms());
    }

    pub(super) fn publish_header(&self, offset: u64) {
        let mut slab = self.record.write();
        slab.physical_bytes = offset;
        slab.readable_prefix_physical_bytes = offset;
    }

    pub(super) fn publish_append(&self, offset: u64, logical: u64, block: u64) {
        let mut slab = self.record.write();
        slab.state = BlockStoreSlabState::Active;
        slab.physical_bytes = offset;
        slab.readable_prefix_physical_bytes = offset;
        slab.logical_bytes = slab.logical_bytes.saturating_add(logical);
        slab.has_corruption = false;
        slab.first_error_offset = None;
        slab.first_error = None;
        let now = now_unix_ms();
        slab.created_unix_ms.get_or_insert(now);
        slab.updated_unix_ms = Some(now);
        slab.first_block_id = Some(slab.first_block_id.map_or(block, |first| first.min(block)));
        slab.last_block_id = Some(slab.last_block_id.map_or(block, |last| last.max(block)));
    }

    #[cfg(test)]
    pub(super) fn standalone(descriptor: BlockStoreSlabDescriptor) -> Self {
        let index = Arc::new(ActiveLeaseIndex::default());
        let owners = Arc::new(OwnerIndex::default());
        SlabRecord::lease(&SlabRecord::new(0, descriptor, &index, &owners)).unwrap()
    }
}

impl Drop for SlabWriterLease {
    fn drop(&mut self) {
        let mut entries = self.index.lock();
        let before = self.record.writers.fetch_sub(1, Ordering::AcqRel);
        assert!(before > 0, "unbalanced physical writer lease");
        if before == 1 {
            ActiveLeaseIndex::remove_if_current(&mut entries, &self.record);
        }
    }
}

/// One topology map; record guards only protect memory and never span I/O.
#[derive(Debug, Default)]
pub(super) struct SlabCatalog {
    records: BTreeMap<u64, Arc<SlabRecord>>,
    active: Arc<ActiveLeaseIndex>,
    owners: Arc<OwnerIndex>,
    #[cfg(test)]
    topology_visits: AtomicUsize,
}

impl SlabCatalog {
    pub(super) fn new() -> Self {
        Self::default()
    }
    pub(super) fn len(&self) -> usize {
        self.records.len()
    }
    pub(super) fn contains_key(&self, id: &u64) -> bool {
        self.records.contains_key(id)
    }
    pub(super) fn keys(&self) -> impl DoubleEndedIterator<Item = &u64> {
        self.records.keys().inspect(|_| self.note_topology_visit())
    }
    pub(super) fn get(&self, id: &u64) -> Option<RwLockReadGuard<'_, BlockStoreSlabDescriptor>> {
        self.records.get(id).map(|record| record.read())
    }
    pub(super) fn get_mut(&mut self, id: &u64) -> Option<DescriptorWrite<'_>> {
        self.records.get(id).map(|record| record.write())
    }
    pub(super) fn values(
        &self,
    ) -> impl DoubleEndedIterator<Item = RwLockReadGuard<'_, BlockStoreSlabDescriptor>> {
        self.records.values().map(|record| {
            self.note_topology_visit();
            record.read()
        })
    }
    pub(super) fn values_mut(&mut self) -> impl DoubleEndedIterator<Item = DescriptorWrite<'_>> {
        self.records.values().map(|record| {
            self.note_topology_visit();
            record.write()
        })
    }
    pub(super) fn iter(
        &self,
    ) -> impl DoubleEndedIterator<Item = (&u64, RwLockReadGuard<'_, BlockStoreSlabDescriptor>)>
    {
        self.records.iter().map(|(id, record)| {
            self.note_topology_visit();
            (id, record.read())
        })
    }
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&u64, DescriptorWrite<'_>)> {
        self.records.iter().map(|(id, record)| {
            self.note_topology_visit();
            (id, record.write())
        })
    }
    pub(super) fn range_mut(
        &mut self,
        range: impl RangeBounds<u64>,
    ) -> impl Iterator<Item = (&u64, DescriptorWrite<'_>)> {
        self.records.range(range).map(|(id, record)| {
            self.note_topology_visit();
            (id, record.write())
        })
    }
    pub(super) fn last_key_value(&self) -> Option<(&u64, &Arc<SlabRecord>)> {
        self.records.last_key_value()
    }
    // The caller must own this buffer outside any catalog guard, including on
    // error exits. It holds detached ownership only, never serving authority.
    pub(super) fn insert(
        &mut self,
        id: u64,
        descriptor: BlockStoreSlabDescriptor,
        retired: &mut Vec<Arc<SlabRecord>>,
    ) {
        let replacement = SlabRecord::new(id, descriptor, &self.active, &self.owners);
        let mut entries = self.active.lock();
        if let Some(old) = self.records.get(&id) {
            assert!(!old.protected(), "cannot replace a leased physical slab");
            old.retired.store(true, Ordering::Release);
            ActiveLeaseIndex::remove_if_current(&mut entries, old);
        }
        let detached = self.records.insert(id, replacement.clone());
        drop(entries);
        // Unfile the old incarnation before filing the new one: both carry the same id, and the
        // reverse order would let the old record's removal take the new record's entry with it.
        if let Some(old) = &detached {
            old.unindex_owner();
        }
        replacement.index_installed();
        retired.extend(detached);
    }
    pub(super) fn remove_descriptor(&mut self, id: u64, retired: &mut Vec<Arc<SlabRecord>>) {
        let mut entries = self.active.lock();
        if let Some(record) = self.records.get(&id) {
            assert!(!record.protected(), "cannot remove a leased physical slab");
            record.retired.store(true, Ordering::Release);
            ActiveLeaseIndex::remove_if_current(&mut entries, record);
        }
        let detached = self.records.remove(&id);
        drop(entries);
        if let Some(record) = &detached {
            record.unindex_owner();
        }
        retired.extend(detached);
    }

    pub(super) fn restore_descriptor(
        &mut self,
        id: u64,
        descriptor: Option<&BlockStoreSlabDescriptor>,
        retired: &mut Vec<Arc<SlabRecord>>,
    ) {
        if let Some(descriptor) = descriptor {
            if self.contains_key(&id) {
                *self.get_mut(&id).expect("existing slab descriptor") = descriptor.clone();
            } else {
                self.insert(id, descriptor.clone(), retired);
            }
        } else {
            self.remove_descriptor(id, retired);
        }
    }

    pub(super) fn ensure_with(
        &mut self,
        id: u64,
        create: impl FnOnce() -> BlockStoreSlabDescriptor,
    ) -> DescriptorWrite<'_> {
        let active = &self.active;
        let owners = &self.owners;
        // A record created here is filed when the returned guard drops.
        self.records
            .entry(id)
            .or_insert_with(|| SlabRecord::new(id, create(), active, owners))
            .write()
    }

    /// The slabs `shard` owns, in id order, read from the shard's own entry: the cost is that
    /// shard's slab count, not the store's.
    pub(super) fn owned_slab_ids(&self, shard: u64) -> Vec<u64> {
        let maps = self.owners.lock();
        let Some(owned) = maps.shards.get(&shard) else {
            return Vec::new();
        };
        #[cfg(test)]
        self.owners.visits.fetch_add(owned.len(), Ordering::Relaxed);
        owned.iter().copied().collect()
    }

    /// Every shard's owned slabs. A whole-map read, for recovery checks and tests.
    pub(super) fn owner_map(&self) -> BTreeMap<u64, BTreeSet<u64>> {
        self.owners.lock().shards.clone()
    }

    pub(super) fn unowned_sealed_ids(&self) -> Vec<u64> {
        let maps = self.owners.lock();
        #[cfg(test)]
        self.owners.visits.fetch_add(maps.unowned_sealed.len(), Ordering::Relaxed);
        maps.unowned_sealed.iter().copied().collect()
    }

    pub(super) fn has_quarantine(&self, shard: u64) -> bool {
        let maps = self.owners.lock();
        [None, Some(shard)].into_iter().any(|owner| {
            maps.quarantine.range((owner, 0)..=(owner, u64::MAX)).next().is_some()
        })
    }

    pub(super) fn quarantine_ids(&self, shard: u64) -> Vec<u64> {
        let maps = self.owners.lock();
        let mut ids = Vec::new();
        for owner in [None, Some(shard)] {
            ids.extend(maps.quarantine.range((owner, 0)..=(owner, u64::MAX)).map(|&(_, id)| id));
        }
        drop(maps);
        #[cfg(test)]
        self.owners.visits.fetch_add(ids.len(), Ordering::Relaxed);
        // Preserve the catalog's global ID order across the two slices.
        ids.sort_unstable();
        ids
    }

    /// The owner index itself. The store's read view keeps this handle: the catalog is built
    /// once at open and never replaced, so the handle stays the live index.
    pub(super) fn owner_index(&self) -> Arc<OwnerIndex> {
        self.owners.clone()
    }

    #[cfg(test)]
    pub(super) fn owner_index_visits(&self) -> usize {
        self.owners.visits.load(Ordering::Relaxed)
    }
    pub(super) fn protected(&self, id: u64) -> bool {
        self.records
            .get(&id)
            .is_some_and(|record| record.protected())
    }
    pub(super) fn protected_ids(&self) -> BTreeSet<u64> {
        self.active
            .lock()
            .keys()
            .map(|id| {
                #[cfg(test)]
                self.active.visits.fetch_add(1, Ordering::Relaxed);
                *id
            })
            .collect()
    }
    pub(super) fn writer_lease(&self, id: u64) -> Option<SlabWriterLease> {
        self.records.get(&id).and_then(SlabRecord::lease)
    }
    pub(super) fn snapshot(&self) -> BTreeMap<u64, BlockStoreSlabDescriptor> {
        self.iter().map(|(id, slab)| (*id, slab.clone())).collect()
    }

    fn note_topology_visit(&self) {
        #[cfg(test)]
        self.topology_visits.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn active_index_lock_attempts(&self) -> usize {
        self.active.lock_attempts.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn enumeration_counters(&self) -> (usize, usize) {
        (
            self.active.visits.load(Ordering::Relaxed),
            self.topology_visits.load(Ordering::Relaxed),
        )
    }
}

impl FromIterator<(u64, BlockStoreSlabDescriptor)> for SlabCatalog {
    fn from_iter<T: IntoIterator<Item = (u64, BlockStoreSlabDescriptor)>>(iter: T) -> Self {
        let mut catalog = Self::new();
        let mut retired = Vec::new();
        for (id, slab) in iter {
            catalog.insert(id, slab, &mut retired);
            retired.clear(); // Construction has no shared catalog guard.
        }
        catalog
    }
}

pub(super) trait SlabView {
    fn visit_descriptors(&self, visitor: &mut dyn FnMut(&BlockStoreSlabDescriptor));
    fn descriptor_count(&self) -> usize;
}
impl SlabView for SlabCatalog {
    fn visit_descriptors(&self, visitor: &mut dyn FnMut(&BlockStoreSlabDescriptor)) {
        for slab in self.values() {
            visitor(&slab);
        }
    }
    fn descriptor_count(&self) -> usize {
        self.len()
    }
}
impl SlabView for BTreeMap<u64, BlockStoreSlabDescriptor> {
    fn visit_descriptors(&self, visitor: &mut dyn FnMut(&BlockStoreSlabDescriptor)) {
        for slab in self.values() {
            visitor(slab);
        }
    }
    fn descriptor_count(&self) -> usize {
        self.len()
    }
}

/// One coherent counter transaction per owner; aggregate samples are not one instant.
/// Guards never span file/catalog/record operations.
#[derive(Debug, Default)]
pub(super) struct AppendAccounting {
    totals: Mutex<BlockStoreStats>,
    directory: std::sync::OnceLock<Weak<owned_writer::OwnedWriterDirectory>>,
    #[cfg(test)]
    attempt_observer: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    #[cfg(test)]
    after_first_field: Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl AppendAccounting {
    pub(super) fn attach_directory(&self, directory: &Arc<owned_writer::OwnedWriterDirectory>) {
        self.directory.set(Arc::downgrade(directory)).expect("accounting directory attached once");
    }

    pub(super) fn sum_saturating(total: &mut BlockStoreStats, owner: &BlockStoreStats) {
        // Cumulative metrics cap at u64::MAX. The last-assigned baseline is not summed.
        macro_rules! sum {
            ($field:ident) => {
                total.$field = total.$field.saturating_add(owner.$field);
            };
        }
        sum!(writes);
        sum!(bytes_written);
        sum!(logical_bytes_written);
        sum!(compressed_records_written);
        sum!(compression_bytes_saved);
    }

    pub(super) fn lock_totals(&self) -> std::sync::MutexGuard<'_, BlockStoreStats> {
        #[cfg(test)]
        if let Some(observer) = self.attempt_observer.lock().unwrap().as_ref() {
            let _ = observer.send(());
        }
        self.totals.lock().expect("append accounting poisoned")
    }

    #[cfg(test)]
    pub(super) fn park_for_test(
        &self,
        observer: std::sync::mpsc::Sender<()>,
    ) -> std::sync::MutexGuard<'_, BlockStoreStats> {
        let held = self.totals.lock().unwrap();
        *self.attempt_observer.lock().unwrap() = Some(observer);
        held
    }

    #[cfg(test)]
    pub(super) fn pause_first_field_for_test(
        &self,
        attempt: std::sync::mpsc::Sender<()>,
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        *self.attempt_observer.lock().unwrap() = Some(attempt);
        *self.after_first_field.lock().unwrap() = Some((entered, release));
    }

    pub(super) fn add(&self, writes: u64, bytes: u64, logical: u64, compressed: u64, saved: u64) {
        let mut totals = self.lock_totals();
        totals.writes = totals.writes.saturating_add(writes);
        #[cfg(test)]
        {
            let pause = self.after_first_field.lock().unwrap().take();
            if let Some((entered, release)) = pause {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
        }
        totals.bytes_written = totals.bytes_written.saturating_add(bytes);
        totals.logical_bytes_written = totals.logical_bytes_written.saturating_add(logical);
        totals.compressed_records_written = totals.compressed_records_written.saturating_add(compressed);
        totals.compression_bytes_saved = totals.compression_bytes_saved.saturating_add(saved);
    }
    pub(super) fn add_batch(
        &self,
        writes: u64,
        bytes: u64,
        logical: u64,
        compressed: u64,
        saved: u64,
    ) {
        let mut totals = self.lock_totals();
        totals.writes = totals.writes.saturating_add(writes);
        totals.bytes_written = totals.bytes_written.saturating_add(bytes);
        totals.logical_bytes_written = totals.logical_bytes_written.saturating_add(logical);
        totals.compressed_records_written =
            totals.compressed_records_written.saturating_add(compressed);
        totals.compression_bytes_saved = totals.compression_bytes_saved.saturating_add(saved);
    }
    pub(super) fn merge_into(&self, stats: &mut BlockStoreStats) {
        let totals = if let Some(directory) = self.directory.get() {
            directory.upgrade().expect("store accounting outlives canonical directory")
                .accounting_snapshot(self)
        } else {
            *self.lock_totals()
        };
        stats.writes = totals.writes;
        stats.bytes_written = totals.bytes_written;
        stats.logical_bytes_written = totals.logical_bytes_written;
        stats.compressed_records_written = totals.compressed_records_written;
        stats.compression_bytes_saved = totals.compression_bytes_saved;
        stats.bytes_written_at_last_compaction = totals.bytes_written_at_last_compaction;
    }
    pub(super) fn mark_window(&self, baseline: u64) {
        self.lock_totals().bytes_written_at_last_compaction = baseline;
    }
}

/// One shard's slab space: every slab the shard owns, and the ones among them it is writing.
///
/// Live bytes are not here. They are kept per slab, store-wide; a shard's share is its `slabs`
/// joined with those per-slab counts.
#[allow(dead_code)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ShardSlabSpace {
    pub(crate) slabs: Vec<u64>,
    pub(crate) writing: Vec<u64>,
}

// The per-shard reads. The collector and the purge enumerate by shard through these.
#[allow(dead_code)]
impl BlockStore {
    /// The slabs `shard_id` owns, in id order, costing that shard's slab count.
    pub(crate) fn shard_slab_ids(&self, shard_id: u64) -> Vec<u64> {
        self.catalog().slabs.owned_slab_ids(shard_id)
    }

    /// `shard_id`'s slab space: its owned slabs and its writing slabs.
    pub(crate) fn shard_slab_space(&self, shard_id: u64) -> ShardSlabSpace {
        let inner = self.catalog();
        let slabs = inner.slabs.owned_slab_ids(shard_id);
        let writing = slabs
            .iter()
            .copied()
            .filter(|id| {
                inner
                    .slabs
                    .get(id)
                    .is_some_and(|slab| slab.state == BlockStoreSlabState::Active)
            })
            .collect();
        ShardSlabSpace { slabs, writing }
    }

    /// Every shard's owned slabs.
    pub(crate) fn shard_slab_owners(&self) -> BTreeMap<u64, BTreeSet<u64>> {
        self.catalog().slabs.owner_map()
    }
}

#[cfg(all(test, feature = "alloc-probe"))]
impl Clone for SlabCatalog {
    // Only the heap probe deep-clones this diagnostic structure. Count the real
    // map nodes and Arc/record allocations, not an unrepresentative DTO map.
    fn clone(&self) -> Self {
        // Copy descriptors before freezing membership: even this diagnostic must
        // not acquire a descriptor guard while holding the lifecycle index.
        let mut copy = Self::new();
        for (id, record) in &self.records {
            let cloned = SlabRecord::new(*id, record.read().clone(), &copy.active, &copy.owners);
            cloned.index_installed();
            copy.records.insert(*id, cloned);
        }
        let _held = self.active.lock();
        for (id, record) in &self.records {
            let cloned = &copy.records[id];
            let count = record.writers.load(Ordering::Acquire);
            cloned.writers.store(count, Ordering::Release);
            if count != 0 {
                copy.active
                    .entries
                    .lock()
                    .unwrap()
                    .insert(*id, cloned.clone());
            }
        }
        copy
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_local_accounting_aggregate_caps_without_panicking() {
        let mut total = BlockStoreStats { bytes_written: u64::MAX, ..BlockStoreStats::default() };
        let owner = BlockStoreStats { bytes_written: 1, ..BlockStoreStats::default() };
        AppendAccounting::sum_saturating(&mut total, &owner);
        assert_eq!(total.bytes_written, u64::MAX);
        AppendAccounting::sum_saturating(&mut total, &owner);
        assert_eq!(total.bytes_written, u64::MAX);
    }

    #[test]
    fn former_mixed_wrapping_and_saturation_had_order_dependent_results() {
        let normal_then_batch = u64::MAX.wrapping_add(1).saturating_add(1);
        let batch_then_normal = u64::MAX.saturating_add(1).wrapping_add(1);
        assert_eq!(normal_then_batch, 1);
        assert_eq!(batch_then_normal, 0);
    }

    #[test]
    fn final_record_drop_after_real_import_releases_catalog_and_index_on_success_and_error() {
        use std::sync::mpsc;
        use std::time::Duration;
        for fail_persist in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let store = BlockStore::new(root.path());
            let address = store.append(b"same-ID exact legacy payload").unwrap();
            let peer = store
                .append_block_of_object_for_shard(7, b"peer writer anchor", None, None, 0)
                .unwrap();
            let bytes = std::fs::read(slab_path(root.path(), address.block_slab_id())).unwrap();
            let target_id = address.block_slab_id();
            let peer_id = peer.block_slab_id();
            let drops = Arc::new(AtomicUsize::new(0));
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let old_weak = {
                let mut inner = store.inner.lock().unwrap();
                let record = &inner.slabs.records[&address.block_slab_id()];
                record.write().first_error = Some("old descriptor allocation".repeat(65_536));
                *record.drop_probe.lock().unwrap() = Some(RecordDropProbe {
                    entered: entered_tx,
                    release: release_rx,
                    drops: drops.clone(),
                });
                let weak = Arc::downgrade(record);
                weak
            };
            let outcome = std::thread::scope(|scope| {
                let source = &store;
                let (done_tx, done_rx) = mpsc::channel();
                let import = scope.spawn(move || {
                    if fail_persist {
                        slab_operations::HOOK.with(|slot| {
                            *slot.borrow_mut() = Some(("identity_after_transition", Box::new(move |id| {
                                assert_eq!(id, target_id);
                                catalog_publication::PUBLICATION_ERROR.with(|error| error.set(Some("temp_sync")));
                            })));
                        });
                    }
                    done_tx
                        .send(source.install_slab(target_id, &bytes))
                        .unwrap();
                });
                let entered = entered_rx.recv_timeout(Duration::from_secs(5));
                let observed_drops = drops.load(Ordering::Relaxed);
                let no_retained_old_arc = old_weak.upgrade().is_none();
                let (probe_tx, probe_rx) = mpsc::channel();
                let probe = scope.spawn(move || {
                    let inner = source.inner.lock().unwrap();
                    let lease = inner.slabs.writer_lease(peer_id).unwrap();
                    let ids = inner.slabs.protected_ids();
                    drop(inner);
                    let fork = lease.fork();
                    drop(lease);
                    drop(fork);
                    probe_tx.send(ids).unwrap();
                });
                let accessible = probe_rx.recv_timeout(Duration::from_secs(5));
                let waiting = matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
                let _ = release_tx.send(());
                import.join().unwrap();
                probe.join().unwrap();
                (
                    entered,
                    observed_drops,
                    no_retained_old_arc,
                    accessible,
                    waiting,
                    done_rx.recv().unwrap(),
                )
            });
            outcome.0.unwrap();
            assert_eq!(
                outcome.1, 1,
                "actual final destructor, not expected budget or detached Arc drop"
            );
            assert!(outcome.2, "no retained old Arc may mask final destruction");
            assert!(outcome.3.unwrap().contains(&peer.block_slab_id()));
            assert!(
                outcome.4,
                "import has reached final destruction and awaits explicit release"
            );
            if fail_persist {
                let failure = outcome.5.expect_err("expected the injected manifest write failure");
                let BlockStoreError::Io(error) = failure else {
                    panic!("expected a manifest I/O error, got {failure:?}");
                };
                assert_eq!(error.kind(), std::io::ErrorKind::Other);
                assert_eq!(error.to_string(), "injected slab manifest temp_sync failure");
            } else {
                outcome.5.expect("ordinary import must succeed");
            }
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            if fail_persist {
                let bytes = store.read_slab(peer.block_slab_id()).unwrap();
                assert!(!bytes.is_empty());
                let ticket = store.slab_operation(target_id).unwrap();
                store.recover_namespace(std::slice::from_ref(&ticket)).unwrap();
            }
            assert_eq!(
                store.read(&address).unwrap(),
                b"same-ID exact legacy payload"
            );
            assert_eq!(store.read(&peer).unwrap(), b"peer writer anchor");
        }
    }

    #[test]
    fn legacy_file_selection_releases_descriptor_before_real_metadata_probe() {
        let root = tempfile::tempdir().unwrap();
        let mut catalog = SlabCatalog::new();
        for id in 0..4 {
            set_slab_state(&mut catalog, id, BlockStoreSlabState::Sealed);
        }
        catalog.get_mut(&3).unwrap().owner_shard_id = Some(7);
        catalog.get_mut(&0).unwrap().state = BlockStoreSlabState::Active;
        std::fs::write(slab_path(root.path(), 1), b"legacy candidate").unwrap();
        std::fs::write(slab_path(root.path(), 3), b"owned candidate excluded").unwrap();
        let mut probes = Vec::new();
        let selected = latest_sealed_legacy_slab_with(&catalog, |id| {
            let record = &catalog.records[&id];
            let write_guard = record
                .descriptor
                .try_write()
                .expect("selection must release its read guard before the metadata probe");
            drop(write_guard);
            probes.push(id);
            slab_path(root.path(), id).is_file()
        });
        assert_eq!(selected, Some(1));
        assert_eq!(
            probes,
            vec![2, 1],
            "skip missing file but exclude owned/active candidates"
        );
        assert_eq!(latest_sealed_legacy_slab_with(&catalog, |_| false), None);
    }

    #[test]
    fn stale_same_id_cleanup_racing_current_forks_preserves_the_current_record() {
        let mut catalog = SlabCatalog::new();
        set_slab_state(&mut catalog, 17, BlockStoreSlabState::Active);
        let old = catalog.writer_lease(17).unwrap();
        let stale = old.record.clone();
        let replacement = old.snapshot();
        drop(old);
        catalog.insert(17, replacement, &mut Vec::new());
        let current = catalog.writer_lease(17).unwrap();
        let start = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            let stale_worker = scope.spawn(|| {
                start.wait();
                for _ in 0..64 {
                    assert!(SlabRecord::lease(&stale).is_none());
                    // Adversarial old callback uses the same cleanup primitive
                    // as last drop; it must not erase a newer incarnation.
                    ActiveLeaseIndex::remove_if_current(&mut current.index.lock(), &stale);
                }
            });
            let current_worker = scope.spawn(|| {
                start.wait();
                for _ in 0..64 {
                    drop(current.fork());
                }
            });
            start.wait();
            stale_worker.join().unwrap();
            current_worker.join().unwrap();
        });
        assert_eq!(catalog.protected_ids(), BTreeSet::from([17]));
        assert_eq!(current.record.writers.load(Ordering::Acquire), 1);
        assert!(Arc::ptr_eq(&current.index.lock()[&17], &current.record));
        drop(current);
        assert!(catalog.protected_ids().is_empty());
    }

    #[test]
    fn leases_keep_the_index_alive_without_a_record_index_cycle() {
        let mut catalog = SlabCatalog::new();
        set_slab_state(&mut catalog, 17, BlockStoreSlabState::Active);
        let lease = catalog.writer_lease(17).unwrap();
        let weak_index = Arc::downgrade(&catalog.active);
        let retained_record = lease.record.clone();
        drop(catalog);
        let fork = lease.fork();
        drop(lease);
        assert_eq!(retained_record.writers.load(Ordering::Acquire), 1);
        assert!(weak_index.upgrade().is_some());
        drop(fork);
        assert_eq!(retained_record.writers.load(Ordering::Acquire), 0);
        assert!(weak_index.upgrade().is_none());
        assert!(SlabRecord::lease(&retained_record).is_none());
    }

    #[test]
    fn active_enumeration_visits_only_leased_records_not_sealed_history() {
        let mut catalog = SlabCatalog::new();
        for id in 0..8192 {
            set_slab_state(&mut catalog, id, BlockStoreSlabState::Sealed);
        }
        let leases = [3, 97, 8001].map(|id| catalog.writer_lease(id).unwrap());
        let fork = leases[0].fork();
        catalog.topology_visits.store(0, Ordering::Relaxed);
        catalog.active.visits.store(0, Ordering::Relaxed);
        assert_eq!(catalog.protected_ids(), BTreeSet::from([3, 97, 8001]));
        assert_eq!(catalog.active.visits.load(Ordering::Relaxed), 3);
        assert_eq!(catalog.topology_visits.load(Ordering::Relaxed), 0);
        // Positive control exercises the actual topology visitor, not len().
        let mut visited = 0;
        for record in catalog.values() {
            drop(record);
            visited += 1;
        }
        assert_eq!(visited, 8192);
        assert_eq!(catalog.topology_visits.load(Ordering::Relaxed), 8192);
        drop(leases);
        assert_eq!(catalog.protected_ids(), BTreeSet::from([3]));
        drop(fork);
        assert!(catalog.protected_ids().is_empty());
    }

    #[test]
    fn last_drop_racing_reacquire_cannot_remove_the_new_membership() {
        use std::sync::{mpsc, Barrier};
        use std::time::Duration;
        let mut catalog = SlabCatalog::new();
        set_slab_state(&mut catalog, 17, BlockStoreSlabState::Active);
        let initial = catalog.writer_lease(17).unwrap();
        let start = Barrier::new(3);
        std::thread::scope(|scope| {
            let (dropped_tx, dropped_rx) = mpsc::channel();
            let (acquired_tx, acquired_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let barrier = &start;
            let source = &catalog;
            let dropping = scope.spawn(move || {
                barrier.wait();
                drop(initial);
                dropped_tx.send(()).unwrap();
            });
            let acquiring = scope.spawn(move || {
                barrier.wait();
                let current = source.writer_lease(17).unwrap();
                acquired_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                drop(current);
            });
            start.wait();
            let dropped = dropped_rx.recv_timeout(Duration::from_secs(5));
            let acquired = acquired_rx.recv_timeout(Duration::from_secs(5));
            let ids = catalog.protected_ids();
            let count = catalog.records[&17].writers.load(Ordering::Acquire);
            release_tx.send(()).unwrap();
            dropping.join().unwrap();
            acquiring.join().unwrap();
            dropped.unwrap();
            acquired.unwrap();
            assert_eq!(ids, BTreeSet::from([17]));
            assert_eq!(count, 1);
        });
        assert!(catalog.protected_ids().is_empty());
    }

    #[test]
    fn concurrent_fork_drops_preserve_the_anchor_and_exact_index_identity() {
        let mut catalog = SlabCatalog::new();
        set_slab_state(&mut catalog, 17, BlockStoreSlabState::Active);
        let anchor = catalog.writer_lease(17).unwrap();
        let start = std::sync::Barrier::new(9);
        std::thread::scope(|scope| {
            let workers = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        let fork = anchor.fork();
                        start.wait();
                        drop(fork);
                    })
                })
                .collect::<Vec<_>>();
            start.wait();
            for worker in workers {
                worker.join().unwrap();
            }
        });
        assert_eq!(anchor.record.writers.load(Ordering::Acquire), 1);
        let entries = catalog.active.entries.lock().unwrap();
        assert_eq!(entries.len(), 1);
        assert!(Arc::ptr_eq(&entries[&17], &anchor.record));
        drop(entries);
        drop(anchor);
        assert!(catalog.protected_ids().is_empty());
    }

    #[test]
    fn an_old_incarnation_release_cannot_unprotect_the_replacement() {
        let mut catalog = SlabCatalog::new();
        set_slab_state(&mut catalog, 17, BlockStoreSlabState::Active);
        let first = catalog.writer_lease(17).unwrap();
        let old_record = first.record.clone();
        assert!(catalog.protected(17));
        drop(first);
        let mut replacement = old_record.read().clone();
        replacement.logical_bytes = 991;
        catalog.insert(17, replacement, &mut Vec::new());
        let current = catalog.writer_lease(17).unwrap();
        assert!(!Arc::ptr_eq(&old_record, &current.record));
        assert!(SlabRecord::lease(&old_record).is_none());
        // Exercise the exact cleanup primitive against a replacement entry.
        ActiveLeaseIndex::remove_if_current(
            &mut catalog.active.entries.lock().unwrap(),
            &old_record,
        );
        assert!(catalog.protected(17));
        assert_eq!(catalog.protected_ids(), BTreeSet::from([17]));
        assert_eq!(catalog.get(&17).unwrap().logical_bytes, 991);
        drop(current);
        assert!(!catalog.protected(17));
    }

    #[test]
    fn record_manifest_is_byte_identical_to_the_existing_physical_format() {
        let mut catalog = SlabCatalog::new();
        for id in [0, 1, 255, 65536] {
            set_slab_state(&mut catalog, id, BlockStoreSlabState::Sealed);
            let mut slab = catalog.get_mut(&id).unwrap();
            slab.owner_shard_id = Some(id + 9);
            slab.physical_bytes = id + 193;
            slab.logical_bytes = id + 117;
            slab.first_block_id = Some(2);
            slab.last_block_id = Some(31);
            slab.readable_prefix_physical_bytes = slab.physical_bytes;
        }
        let snapshot = catalog.snapshot();
        let prior = super::super::slab_manifest_wire::encode_slab_manifest(1, snapshot.values());
        let records =
            super::super::slab_manifest_wire::encode_slab_record_manifest(1, catalog.values());
        assert_eq!(prior, records, "no physical manifest migration is intended");
        let decoded = super::super::slab_manifest_wire::decode_slab_manifest(&records).unwrap();
        assert_eq!(decoded.slabs, snapshot.into_values().collect::<Vec<_>>());
    }

    #[test]
    fn descriptor_read_and_write_guards_do_not_acquire_the_owner_mutex() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let id = store
            .prepare_next_slab_for_shard(7, u64::MAX)
            .unwrap()
            .unwrap()
            .new_block_slab_id;
        let writer = store.owned_directory.existing(7).unwrap().unwrap();
        let completed = std::thread::scope(|scope| {
            let held = writer.lock().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let store_ref = &store;
            let worker = scope.spawn(move || {
                let mut inner = store_ref.inner.lock().unwrap();
                assert!(inner.slabs.get(&id).is_some());
                let mut record = inner.slabs.get_mut(&id).unwrap();
                assert_eq!(record.owner_shard_id, Some(7));
                record.owner_shard_id = Some(7);
                tx.send(()).unwrap();
            });
            let result = rx.recv_timeout(std::time::Duration::from_secs(5));
            drop(held);
            worker.join().unwrap();
            result
        });
        completed.expect("record guards finish before explicit owner-mutex release");
    }
}

#[cfg(test)]
mod shard_slab_space_tests {
    use super::*;

    /// Every slab each shard wrote into, read from the addresses it was handed back.
    fn written_by(entries: &BTreeMap<u64, Vec<ElementEntry>>) -> BTreeMap<u64, BTreeSet<u64>> {
        entries
            .iter()
            .map(|(shard, written)| (*shard, written.iter().map(ElementEntry::block_slab_id).collect()))
            .collect()
    }

    /// The owner map as a filter over the whole catalog: the answer the index must equal.
    fn owners_by_filter(store: &BlockStore) -> BTreeMap<u64, BTreeSet<u64>> {
        let inner = store.catalog();
        let mut owners: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
        for (id, slab) in inner.slabs.iter() {
            if let Some(owner) = slab.owner_shard_id {
                owners.entry(owner).or_default().insert(*id);
            }
        }
        owners
    }

    /// Shards 1..=`shards` each write `blocks` blocks from their own thread at the same time,
    /// rolling every `roll_every` blocks.
    fn write_concurrently(
        store: &BlockStore,
        shards: u64,
        blocks: u32,
        roll_every: u32,
    ) -> BTreeMap<u64, Vec<ElementEntry>> {
        std::thread::scope(|scope| {
            let workers: Vec<_> = (1..=shards)
                .map(|shard| {
                    scope.spawn(move || {
                        let mut written = Vec::new();
                        for ordinal in 0..blocks {
                            if ordinal > 0 && ordinal % roll_every == 0 {
                                store.roll_slab_for_shard(shard).unwrap();
                            }
                            let payload = format!("shard {shard} block {ordinal}");
                            written.push(
                                store
                                    .append_block_of_object_for_shard(shard, payload.as_bytes(), None, None, ordinal)
                                    .unwrap(),
                            );
                        }
                        (shard, written)
                    })
                })
                .collect();
            workers.into_iter().map(|worker| worker.join().unwrap()).collect()
        })
    }

    #[test]
    fn each_shards_slabs_and_writing_slab_stay_disjoint_under_concurrent_writes() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let entries = write_concurrently(&store, 4, 40, 10);
        let written = written_by(&entries);
        let owners = store.shard_slab_owners();
        // Each shard owns exactly the slabs it wrote into.
        assert_eq!(owners, written, "the owner map must name exactly the slabs each shard wrote");
        assert_eq!(owners, owners_by_filter(&store), "the index must equal the catalog filtered by owner");
        let mut seen = BTreeSet::new();
        for (shard, owned) in &owners {
            assert_eq!(owned.len(), 4, "shard {shard} rolled three times, so it owns four slabs");
            for id in owned {
                assert!(seen.insert(*id), "slab {id} is filed under two shards");
            }
            let space = store.shard_slab_space(*shard);
            assert_eq!(space.slabs, owned.iter().copied().collect::<Vec<_>>());
            assert_eq!(space.writing.len(), 1, "shard {shard} writes one slab at a time: {space:?}");
            assert_eq!(space.writing[0], entries[shard].last().unwrap().block_slab_id());
        }
        for (shard, written) in &entries {
            for (ordinal, entry) in written.iter().enumerate() {
                let expected = format!("shard {shard} block {ordinal}");
                assert_eq!(store.read(entry).unwrap(), expected.as_bytes());
            }
        }
    }

    #[test]
    fn page_victim_compares_utilities_before_rounding_for_reports() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlockStore::new(dir.path());
        {
            let mut inner = store.catalog();
            for id in [101, 102, 103] {
                set_slab_state(&mut inner.slabs, id, BlockStoreSlabState::Sealed);
                let mut row = inner.slabs.get_mut(&id).unwrap();
                row.owner_shard_id = Some(7);
                row.physical_bytes = 100_000 + record::OWNED_SLAB_HEADER_LEN as u64;
            }
        }
        store.publish_live_block_bytes([101, 102, 103].into_iter().map(|id| {
            let live_bytes = if id == 101 { 10_001 } else { 10_000 };
            (id, BlockStoreSlabLive { live_block_refs: 1, live_bytes })
        }).collect());
        let (report, utility) = store.pick_reclaim_with_utility(7, 5000);
        assert_eq!(report.victim, Some(102));
        assert_eq!(report.lowest, Some((102, 1000)));
        assert_eq!(utility, Some(0.1));
    }

    #[test]
    fn the_owner_map_rebuilds_at_open_to_the_same_map() {
        let root = tempfile::tempdir().unwrap();
        let (before, metas) = {
            let store = BlockStore::new(root.path());
            let entries = write_concurrently(&store, 3, 25, 10);
            store.sync_durable().unwrap();
            let owners = store.shard_slab_owners();
            assert_eq!(owners, written_by(&entries));
            assert!(owners.values().all(|owned| owned.len() == 3), "{owners:?}");
            (owners, store.shard_metas_for_test())
        };
        // The open files no shard's slabs; each shard's load adopts its own, from its meta.
        let reopened = BlockStore::new(root.path());
        assert!(reopened.shard_slab_owners().is_empty(), "the open builds no owned row");
        let reopened = reopened.adopted_for_test(&metas);
        assert_eq!(reopened.shard_slab_owners(), before, "adoption must rebuild the same owner map");
        assert_eq!(reopened.shard_slab_owners(), owners_by_filter(&reopened));
        // It keeps following after reopen: a new roll files the new slab under its shard.
        let rolled = reopened.roll_slab_for_shard(2).unwrap().new_block_slab_id;
        let mut expected = before.clone();
        expected.get_mut(&2).unwrap().insert(rolled);
        assert_eq!(reopened.shard_slab_owners(), expected);
    }

    #[test]
    fn reclamation_membership_tracks_replacement_and_retired_writers() {
        use BlockStoreSlabState::{Active, DelayedDestroy, Purged, Sealed};
        let mut rows = SlabCatalog::new();
        let mut retired = Vec::new();
        for id in [1, 3, 5] {
            set_slab_state(&mut rows, id, Sealed);
        }
        assert_eq!(rows.unowned_sealed_ids(), [1, 3, 5]);
        rows.get_mut(&3).unwrap().owner_shard_id = Some(7);
        assert_eq!(rows.unowned_sealed_ids(), [1, 5]);
        for id in [1, 3, 5] {
            rows.get_mut(&id).unwrap().state = DelayedDestroy;
        }
        assert!(rows.unowned_sealed_ids().is_empty());
        assert_eq!(rows.quarantine_ids(7), [1, 3, 5]);
        assert_eq!(rows.quarantine_ids(8), [1, 5]);
        rows.get_mut(&3).unwrap().owner_shard_id = Some(8);
        rows.get_mut(&1).unwrap().state = Active;
        rows.get_mut(&5).unwrap().state = Purged;
        assert!(!rows.has_quarantine(7));
        assert_eq!(rows.quarantine_ids(8), [3]);
        let mut next = rows.get(&3).unwrap().clone();
        next.owner_shard_id = None;
        next.state = Sealed;
        rows.insert(3, next, &mut retired);
        assert!(!rows.has_quarantine(8));
        assert_eq!(rows.unowned_sealed_ids(), [3]);
        retired.last().unwrap().write().state = DelayedDestroy;
        assert!(!rows.has_quarantine(8));
        assert_eq!(rows.unowned_sealed_ids(), [3]);
        rows.remove_descriptor(3, &mut retired);
        assert!(rows.unowned_sealed_ids().is_empty());
    }

    #[test]
    fn matrixobject_page_gates_skip_peer_slab_descriptors() {
        use crate::served_storage::{serve_root_from_object_store_batched, stop_serving_root};
        struct Reset(std::path::PathBuf);
        impl Drop for Reset {
            fn drop(&mut self) { stop_serving_root(&self.0); }
        }
        let dir = tempfile::tempdir().unwrap();
        let backend = crate::served_storage::tests::matrixobject();
        serve_root_from_object_store_batched(dir.path(), backend, "page-gate/").unwrap();
        let _reset = Reset(dir.path().to_owned());
        let store = BlockStore::new(dir.path());
        store.install_slab(3, b"shared").unwrap();
        store.install_slab(4, b"current").unwrap();
        let mut first = 10;
        let mut baseline = None;
        for end in [10, 74, 4106] {
            {
                let mut inner = store.catalog();
                for id in first..end {
                    set_slab_state(&mut inner.slabs, id, if id % 2 == 0 {
                        BlockStoreSlabState::Sealed
                    } else {
                        BlockStoreSlabState::DelayedDestroy
                    });
                    inner.slabs.get_mut(&id).unwrap().owner_shard_id = Some(99);
                }
                first = end;
                assert_eq!(inner.slabs.unowned_sealed_ids(), [0, 3]);
            }
            let before = store.catalog().slabs.enumeration_counters().1;
            let visits = store.catalog().slabs.owner_index_visits();
            let gate = store.shard_reclaim_gate(7, 5000);
            assert!(gate.due);
            assert_eq!(gate.logical_bytes, b"shared".len() as u64);
            let outcome = (gate.due, gate.logical_bytes);
            assert_eq!(*baseline.get_or_insert(outcome), outcome);
            assert!(!store.has_quarantined_slab_for_owner(7));
            assert!(store.quarantined_slab_ids_for_owner(7).is_empty());
            store.note_owned_quarantine_checked(7, &[]);
            assert!(store.owned_quarantine_waits_for_age(7, 10));
            assert_eq!(store.catalog().slabs.enumeration_counters().1, before);
            assert_eq!(store.catalog().slabs.owner_index_visits() - visits, 2);
            let expected: Vec<_> = (10..end).filter(|id| id % 2 == 1).collect();
            assert_eq!(store.quarantined_slab_ids_for_owner(99), expected);
        }
    }

    #[test]
    fn a_shards_enumeration_visits_only_its_own_slabs() {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::new(root.path());
        let entries = write_concurrently(&store, 3, 30, 5);
        let own: Vec<u64> = written_by(&entries)[&2].iter().copied().collect();
        assert_eq!(own.len(), 6);
        let before = store.catalog().slabs.owner_index_visits();
        let (_, topology_before) = store.catalog().slabs.enumeration_counters();
        let listed = store.shard_slab_ids(2);
        let after = store.catalog().slabs.owner_index_visits();
        let (_, topology_after) = store.catalog().slabs.enumeration_counters();
        assert_eq!(listed, own, "shard 2 lists exactly its own slabs");
        assert_eq!(after - before, own.len(), "the enumeration visits shard 2's entries only");
        assert_eq!(topology_after, topology_before, "and walks no slab of the whole catalog");
        assert!(store.shard_slab_ids(99).is_empty());
    }

    #[test]
    fn replacing_retiring_and_reassigning_a_record_keeps_the_owner_map_exact() {
        let mut catalog = SlabCatalog::new();
        let mut retired = Vec::new();
        set_slab_state(&mut catalog, 3, BlockStoreSlabState::Sealed);
        set_slab_state(&mut catalog, 4, BlockStoreSlabState::Sealed);
        let owned = |catalog: &SlabCatalog, owner: Option<u64>| {
            let mut descriptor = catalog.get(&3).unwrap().clone();
            descriptor.owner_shard_id = owner;
            descriptor
        };
        assert!(catalog.owner_map().is_empty());
        catalog.get_mut(&3).unwrap().owner_shard_id = Some(7);
        assert_eq!(catalog.owner_map(), BTreeMap::from([(7, BTreeSet::from([3]))]));
        // A replacement under the same id and owner leaves exactly one entry, not zero.
        let same = owned(&catalog, Some(7));
        catalog.insert(3, same, &mut retired);
        assert_eq!(catalog.owner_map(), BTreeMap::from([(7, BTreeSet::from([3]))]));
        // A replacement under another owner moves it.
        let moved = owned(&catalog, Some(8));
        catalog.insert(3, moved, &mut retired);
        assert_eq!(catalog.owner_map(), BTreeMap::from([(8, BTreeSet::from([3]))]));
        // An owner written through any guard is followed when the guard drops.
        for (id, mut slab) in catalog.iter_mut() {
            if *id == 4 {
                slab.owner_shard_id = Some(8);
            }
        }
        assert_eq!(catalog.owner_map(), BTreeMap::from([(8, BTreeSet::from([3, 4]))]));
        // A retired incarnation written to afterwards does not file itself again.
        let old = catalog.records[&4].clone();
        catalog.remove_descriptor(4, &mut retired);
        old.write().owner_shard_id = Some(9);
        assert_eq!(catalog.owner_map(), BTreeMap::from([(8, BTreeSet::from([3]))]));
        catalog.remove_descriptor(3, &mut retired);
        assert!(catalog.owner_map().is_empty());
        retired.clear();
    }

    /// Both directions of the owner index name the same pairs.
    fn assert_directions_agree(catalog: &SlabCatalog, ids: impl IntoIterator<Item = u64>) {
        let index = catalog.owner_index();
        let by_shard = catalog.owner_map();
        for id in ids {
            let named = by_shard.iter().find(|(_, owned)| owned.contains(&id)).map(|(shard, _)| *shard);
            assert_eq!(index.owner_of(id), named, "slab {id}: id->owner must match shard->ids");
        }
    }

    #[test]
    fn a_slabs_owner_is_resolved_by_id_through_every_move_and_retire() {
        let mut catalog = SlabCatalog::new();
        let mut retired = Vec::new();
        set_slab_state(&mut catalog, 3, BlockStoreSlabState::Sealed);
        set_slab_state(&mut catalog, 4, BlockStoreSlabState::Sealed);
        assert_directions_agree(&catalog, [3, 4]);
        assert_eq!(catalog.owner_index().owner_of(3), None, "an unowned slab has no owner");
        catalog.get_mut(&3).unwrap().owner_shard_id = Some(7);
        assert_eq!(catalog.owner_index().owner_of(3), Some(7));
        let mut moved = catalog.get(&3).unwrap().clone();
        moved.owner_shard_id = Some(8);
        catalog.insert(3, moved, &mut retired);
        assert_eq!(catalog.owner_index().owner_of(3), Some(8), "a move re-resolves the id");
        assert_directions_agree(&catalog, [3, 4]);
        catalog.remove_descriptor(3, &mut retired);
        assert_eq!(catalog.owner_index().owner_of(3), None, "a retired slab resolves to no owner");
        assert_directions_agree(&catalog, [3, 4]);
        retired.clear();
    }

    #[test]
    fn a_reader_resolves_each_written_slabs_owner_with_no_catalog_lock_before_and_after_reopen() {
        let root = tempfile::tempdir().unwrap();
        let written = {
            let store = BlockStore::new(root.path());
            let entries = write_concurrently(&store, 3, 25, 10);
            store.sync_durable().unwrap();
            let written = written_by(&entries);
            for (shard, slabs) in &written {
                for id in slabs {
                    assert_eq!(store.read_view.owners.owner_of(*id), Some(*shard), "slab {id}");
                }
            }
            (written, store.shard_metas_for_test())
        };
        let (written, metas) = written;
        // Before a shard loads, the reopened store resolves none of its slabs; after each shard
        // adopts its meta, every slab resolves to its shard's directory.
        let reopened = BlockStore::new(root.path());
        for slabs in written.values() {
            for id in slabs {
                assert_eq!(reopened.read_view.owners.owner_of(*id), None, "unadopted slab {id}");
            }
        }
        let reopened = reopened.adopted_for_test(&metas);
        for (shard, slabs) in &written {
            for id in slabs {
                assert_eq!(reopened.read_view.owners.owner_of(*id), Some(*shard), "reopened slab {id}");
                // Every owned slab resolves to its file in the owner's shard directory.
                assert_eq!(reopened.slab_file(*id), slab_path_of(root.path(), Some(*shard), *id));
            }
        }
    }
}
