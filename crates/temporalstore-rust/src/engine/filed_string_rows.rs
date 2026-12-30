// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Canonical String slots, ordered by filed owner and then by key.
//!
//! Routing is supplied by the caller, never inferred from the slot. A key's route
//! must stay stable between insertion and explicit `remap`. Route changes update
//! the exceptional locators before the caller publishes its new routing bounds.

use std::collections::{btree_map, BTreeMap};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

use super::object_record::{ObjectRecord, ObjectSlot};
use super::state::ModelKey;

#[derive(Clone, Debug, Default)]
pub(super) struct FiledStringRows {
    owners: BTreeMap<u32, FiledStringOwner>,
    // Only a misfiled row pays for a second key handle; never a second slot.
    exceptions: BTreeMap<ModelKey, u32>,
    len: usize,
    // A mutable borrow can outlive get_mut. Exclude just that slot and
    // resolve its current address at the next read or distinct edit.
    hot: std::sync::OnceLock<HotTotals>,
    excluded: Option<(u32, ModelKey)>,
}

#[derive(Clone, Debug, Default)]
struct HotTotals {
    // At most usize::MAX slots, each at most u64::MAX bytes.
    bytes: u128,
    unknown: usize,
    cold: std::sync::OnceLock<Vec<(u32, ModelKey)>>,
}

impl HotTotals {
    fn length(slot: &ObjectSlot) -> Option<u64> {
        let address = slot.try_address().ok()?;
        (address.block_slab_id() == super::HOT_BLOCK_SLAB_ID).then(|| address.length())
    }

    const COLD_LIMIT: usize = 16;
    // Keep some headroom for edits around the read limit. After a larger
    // overflow, repopulate only when header reads are affordable again.
    const TRACK_LIMIT: usize = 2 * Self::COLD_LIMIT;

    fn add(&mut self, filed: u32, key: &ModelKey, length: Option<u64>) {
        if let Some(n) = length {
            self.bytes += u128::from(n);
        } else {
            if self.unknown == 0 {
                self.cold.get_or_init(Vec::new);
            }
            self.unknown += 1;
            if self.unknown == Self::TRACK_LIMIT + 1 {
                self.cold.take();
            } else if let Some(cold) = self.cold.get_mut() {
                cold.push((filed, key.clone()));
            }
        }
    }

    fn subtract(&mut self, key: &str, length: Option<u64>) {
        if let Some(n) = length {
            self.bytes -= u128::from(n);
        } else {
            self.unknown -= 1;
            if let Some(cold) = self.cold.get_mut() {
                if let Some(at) = cold.iter().position(|(_, stored)| stored.as_ref() == key) {
                    cold.swap_remove(at);
                } else {
                    self.cold.take();
                }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum FiledStringOwner {
    One(ModelKey, ObjectSlot),
    // Checkpoints share each owner's tree. A writer copies only a shared owner it changes.
    Many(Arc<SharedStringOwnerRows>),
}

pub(super) struct SharedStringOwnerRows {
    rows: BTreeMap<ModelKey, ObjectSlot>,
    no_wal_addresses: std::sync::atomic::AtomicBool,
}

impl SharedStringOwnerRows {
    fn new(rows: BTreeMap<ModelKey, ObjectSlot>) -> Self {
        Self { rows, no_wal_addresses: std::sync::atomic::AtomicBool::new(false) }
    }

    pub(super) fn into_rows(self) -> BTreeMap<ModelKey, ObjectSlot> {
        self.rows
    }

    fn has_wal_address(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        if self.no_wal_addresses.load(Relaxed) {
            return false;
        }
        let has_wal = self.rows.values().any(slot_has_wal_address);
        if !has_wal {
            self.no_wal_addresses.store(true, Relaxed);
        }
        has_wal
    }
}

impl std::fmt::Debug for SharedStringOwnerRows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.rows, formatter)
    }
}

impl Clone for SharedStringOwnerRows {
    fn clone(&self) -> Self {
        Self::new(self.rows.clone())
    }
}

impl std::ops::Deref for SharedStringOwnerRows {
    type Target = BTreeMap<ModelKey, ObjectSlot>;

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

impl std::ops::DerefMut for SharedStringOwnerRows {
    fn deref_mut(&mut self) -> &mut Self::Target {
        *self.no_wal_addresses.get_mut() = false;
        &mut self.rows
    }
}

pub(super) fn visit_wal_string_slots<'a>(
    rows: impl IntoIterator<Item = (&'a ModelKey, &'a ObjectSlot)>,
    emit: &mut impl FnMut(&ModelKey, &crate::block_store::ElementEntry),
) -> (u64, bool) {
    let mut visited = 0;
    let mut found = false;
    for (key, slot) in rows {
        visited += 1;
        let address = slot.address();
        if crate::wal_record::is_wal_resident(address.block_slab_id()) {
            found = true;
            emit(key, &address);
        }
    }
    (visited, found)
}

pub(super) fn slot_has_wal_address(slot: &ObjectSlot) -> bool {
    crate::wal_record::is_wal_resident(slot.address().block_slab_id())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RemapError {
    MissingSource,
    DestinationExists,
}

enum OwnerRowsIter<'a> {
    One(std::option::IntoIter<(&'a ModelKey, &'a ObjectSlot)>),
    Many(btree_map::Iter<'a, ModelKey, ObjectSlot>),
}

impl<'a> Iterator for OwnerRowsIter<'a> {
    type Item = (&'a ModelKey, &'a ObjectSlot);
    fn next(&mut self) -> Option<Self::Item> {
        match self { Self::One(rows) => rows.next(), Self::Many(rows) => rows.next() }
    }
}

enum OwnerRowsIterMut<'a> {
    One(std::option::IntoIter<(&'a ModelKey, &'a mut ObjectSlot)>),
    Many(btree_map::IterMut<'a, ModelKey, ObjectSlot>),
}

impl<'a> Iterator for OwnerRowsIterMut<'a> {
    type Item = (&'a ModelKey, &'a mut ObjectSlot);
    fn next(&mut self) -> Option<Self::Item> {
        match self { Self::One(rows) => rows.next(), Self::Many(rows) => rows.next() }
    }
}

pub(super) struct FiledRowsIter<'a> {
    owners: btree_map::Values<'a, u32, FiledStringOwner>,
    current: Option<OwnerRowsIter<'a>>,
    remaining: usize,
}

impl<'a> Iterator for FiledRowsIter<'a> {
    type Item = (&'a ModelKey, &'a ObjectSlot);
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.current.as_mut().and_then(Iterator::next) {
                self.remaining -= 1;
                return Some(row);
            }
            self.current = Some(self.owners.next()?.iter());
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) { (self.remaining, Some(self.remaining)) }
}

impl ExactSizeIterator for FiledRowsIter<'_> {}
impl std::iter::FusedIterator for FiledRowsIter<'_> {}

pub(super) struct FiledRowsIterMut<'a> {
    owners: btree_map::ValuesMut<'a, u32, FiledStringOwner>,
    current: Option<OwnerRowsIterMut<'a>>,
    remaining: usize,
}

impl<'a> Iterator for FiledRowsIterMut<'a> {
    type Item = (&'a ModelKey, &'a mut ObjectSlot);
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.current.as_mut().and_then(Iterator::next) {
                self.remaining -= 1;
                return Some(row);
            }
            self.current = Some(self.owners.next()?.iter_mut());
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) { (self.remaining, Some(self.remaining)) }
}

impl ExactSizeIterator for FiledRowsIterMut<'_> {}
impl std::iter::FusedIterator for FiledRowsIterMut<'_> {}

impl<'a> IntoIterator for &'a FiledStringRows {
    type Item = (&'a ModelKey, &'a ObjectSlot);
    type IntoIter = FiledRowsIter<'a>;
    fn into_iter(self) -> Self::IntoIter { self.iter() }
}

impl<'a> IntoIterator for &'a mut FiledStringRows {
    type Item = (&'a ModelKey, &'a mut ObjectSlot);
    type IntoIter = FiledRowsIterMut<'a>;
    fn into_iter(self) -> Self::IntoIter { self.iter_mut() }
}

impl FiledStringOwner {
    fn iter(&self) -> OwnerRowsIter<'_> {
        match self {
            Self::One(key, slot) => OwnerRowsIter::One(Some((key, slot)).into_iter()),
            Self::Many(rows) => OwnerRowsIter::Many(rows.iter()),
        }
    }

    fn iter_mut(&mut self) -> OwnerRowsIterMut<'_> {
        match self {
            Self::One(key, slot) => OwnerRowsIterMut::One(Some((&*key, slot)).into_iter()),
            Self::Many(rows) => OwnerRowsIterMut::Many(Arc::make_mut(rows).iter_mut()),
        }
    }

    pub(super) fn into_rows(self) -> impl Iterator<Item = (ModelKey, ObjectSlot)> {
        let (one, many) = match self {
            Self::One(key, slot) => (Some((key, slot)), None),
            Self::Many(rows) => (None, Some(Arc::unwrap_or_clone(rows).into_rows().into_iter())),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }
}

impl FiledStringRows {
    pub(super) fn piece_end(&self) -> Option<(u32, ModelKey)> {
        let (&filed, owner) = self.owners.last_key_value()?;
        let key = match owner {
            FiledStringOwner::One(key, _) => key,
            FiledStringOwner::Many(tree) => tree.rows.last_key_value()?.0,
        };
        Some((filed, key.clone()))
    }

    pub(super) fn piece_window(
        &self,
        after: Option<&(u32, ModelKey)>,
        limit: usize,
    ) -> Vec<(u32, ModelKey, crate::block_store::ElementEntry)> {
        if limit == 0 { return Vec::new(); }
        let mut found = Vec::new();
        let start = after.map_or(0, |(filed, _)| *filed);
        for (&filed, owner) in self.owners.range(start..) {
            let previous = after.filter(|(id, _)| *id == filed).map(|(_, key)| key);
            match owner {
                FiledStringOwner::One(key, slot) => {
                    if previous.is_none_or(|last| key > last) {
                        found.push((filed, key.clone(), slot.address()));
                    }
                }
                FiledStringOwner::Many(tree) => {
                    let lower = previous.map_or(Unbounded, Excluded);
                    for (key, slot) in tree.rows.range::<ModelKey, _>((lower, Unbounded)) {
                        found.push((filed, key.clone(), slot.address()));
                        if found.len() == limit { break; }
                    }
                }
            }
            if found.len() == limit { break; }
        }
        found
    }

    pub(super) fn visit_wal_slots(
        &self,
        mut emit: impl FnMut(&ModelKey, &crate::block_store::ElementEntry),
    ) -> u64 {
        use std::sync::atomic::Ordering::Relaxed;

        let mut visited = 0;
        for owner in self.owners.values() {
            match owner {
                FiledStringOwner::One(key, slot) => {
                    visited += visit_wal_string_slots([(key, slot)], &mut emit).0;
                }
                FiledStringOwner::Many(tree) => {
                    if tree.no_wal_addresses.load(Relaxed) {
                        continue;
                    }
                    let (count, found) = visit_wal_string_slots(&tree.rows, &mut emit);
                    visited += count;
                    if !found {
                        tree.no_wal_addresses.store(true, Relaxed);
                    }
                }
            }
        }
        visited
    }

    pub(super) fn has_wal_address(&self) -> bool {
        self.owners.values().any(|owner| match owner {
            FiledStringOwner::One(_, slot) => slot_has_wal_address(slot),
            FiledStringOwner::Many(rows) => rows.has_wal_address(),
        })
    }

    /// Every row whose key `route`s into `buckets`, with the owner it is filed under.
    ///
    /// Costs the selected owners plus the misfiled rows, not the table: a row whose filed owner
    /// equals its route is found under that owner, and a row filed anywhere else is in
    /// `exceptions`. A row filed inside `buckets` whose key routes outside them is left out, so
    /// the answer partitions by route and not by filing.
    ///
    /// Exact when `route` agrees with the route the rows were installed under.
    pub(super) fn routed_into<'a>(
        &'a self,
        buckets: &std::collections::BTreeSet<u32>,
        route: &dyn Fn(&str) -> u32,
    ) -> Vec<(u32, &'a ModelKey, &'a ObjectSlot)> {
        let mut found = Vec::new();
        for &filed in buckets {
            for (key, slot) in self.capture(filed) {
                if buckets.contains(&route(key)) {
                    found.push((filed, key, slot));
                }
            }
        }
        for (key, &filed) in &self.exceptions {
            if buckets.contains(&filed) || !buckets.contains(&route(key)) {
                continue;
            }
            let row = match self.owners.get(&filed) {
                Some(FiledStringOwner::One(stored, slot)) if stored == key => Some((stored, slot)),
                Some(FiledStringOwner::Many(rows)) => rows.get_key_value(key.as_ref()),
                _ => None,
            };
            if let Some((stored, slot)) = row {
                found.push((filed, stored, slot));
            }
        }
        found
    }

    // Capture a bounded list of addresses. No storage reads under the shard guard.
    pub(super) fn budget_parts(&self) -> Option<(u64, Vec<crate::block_store::ElementEntry>)> {
        let cached = self.hot.get_or_init(|| {
            let mut totals = HotTotals::default();
            for (filed, key, slot) in self.iter_filed() {
                totals.add(filed, key, HotTotals::length(slot));
            }
            totals
        });
        if cached.unknown > HotTotals::COLD_LIMIT {
            return None;
        }
        let mut bytes = u64::try_from(cached.bytes).ok()?;
        let mut cold = Vec::with_capacity(cached.unknown);
        if let Some((filed, key)) = &self.excluded {
            let address = self.get(key, *filed)?.try_address().ok()?;
            if address.block_slab_id() == super::HOT_BLOCK_SLAB_ID {
                bytes = bytes.checked_add(address.length())?;
            } else if cached.unknown < HotTotals::COLD_LIMIT {
                cold.push(address);
            } else {
                return None;
            }
        }
        if cached.unknown != 0 {
            let tracked = cached.cold.get_or_init(|| {
                let mut rows = Vec::with_capacity(cached.unknown);
                for (filed, key, slot) in self.iter_filed() {
                    if self.excluded.as_ref().is_some_and(|(_, pending)| pending == key) {
                        continue;
                    }
                    if HotTotals::length(slot).is_none() {
                        rows.push((filed, key.clone()));
                    }
                }
                rows
            });
            if tracked.len() != cached.unknown {
                return None;
            }
            for (filed, key) in tracked {
                cold.push(self.get(key, *filed)?.try_address().ok()?);
            }
        }
        Some((bytes, cold))
    }

    #[cfg(test)]
    fn hot_payload_bytes(&self) -> Option<u64> {
        let (bytes, cold) = self.budget_parts()?;
        cold.is_empty().then_some(bytes)
    }

    fn settle_hot(&mut self) {
        if let Some((filed, key)) = self.excluded.take() {
            let slot = self.get(&key, filed).expect("pending slot is still filed");
            let length = HotTotals::length(slot);
            self.hot.get_mut().expect("pending subtotal").add(filed, &key, length);
        }
    }

    fn invalidate_hot(&mut self) {
        self.hot.take();
        self.excluded = None;
    }

    pub(super) fn len(&self) -> usize { self.len }

    pub(super) fn is_empty(&self) -> bool { self.len == 0 }

    pub(super) fn reroute_all(&mut self, mut route: impl FnMut(&str) -> u32) {
        let Self { owners, exceptions, .. } = self;
        for (&filed, owner) in owners.iter() {
            for (key, _) in owner.iter() {
                if route(key.as_ref()) == filed {
                    exceptions.remove(key.as_ref());
                } else {
                    exceptions.insert(key.clone(), filed);
                }
            }
        }
    }

    /// Resolve a point lookup using the route valid for this installed key.
    /// Share complete owner rows when no exceptional filing needs to be copied.
    pub(super) fn capture_regular_owners(
        &self,
        selected: &std::collections::BTreeSet<u32>,
    ) -> Option<Self> {
        if !self.exceptions.is_empty() {
            return None;
        }
        let mut captured = Self::default();
        for bucket in selected {
            if let Some(owner) = self.owners.get(bucket) {
                captured.len += match owner {
                    FiledStringOwner::One(..) => 1,
                    FiledStringOwner::Many(rows) => rows.len(),
                };
                captured.owners.insert(*bucket, owner.clone());
            }
        }
        Some(captured)
    }

    pub(super) fn filed_owner(&self, key: &str, routed: u32) -> u32 {
        self.exceptions.get(key).copied().unwrap_or(routed)
    }

    pub(super) fn get(&self, key: &str, routed: u32) -> Option<&ObjectSlot> {
        self.get_key_value(key, routed).map(|(_, slot)| slot)
    }

    pub(super) fn get_key_value(&self, key: &str, routed: u32) -> Option<(&ModelKey, &ObjectSlot)> {
        self.get_key_value_in_owner(key, self.filed_owner(key, routed))
    }

    pub(super) fn get_key_value_in_owner(
        &self,
        key: &str,
        filed: u32,
    ) -> Option<(&ModelKey, &ObjectSlot)> {
        match self.owners.get(&filed)? {
            FiledStringOwner::One(stored, slot) => (stored.as_ref() == key).then_some((stored, slot)),
            FiledStringOwner::Many(rows) => rows.get_key_value(key),
        }
    }

    pub(super) fn get_mut(&mut self, key: &str, routed: u32) -> Option<&mut ObjectSlot> {
        let filed = self.filed_owner(key, routed);
        if self.hot.get().is_some()
            && !matches!(&self.excluded, Some((owner, pending)) if *owner == filed && pending.as_ref() == key)
        {
            self.settle_hot();
            let (stored, slot) = self.get_key_value(key, routed)?;
            let length = HotTotals::length(slot);
            self.excluded = Some((filed, stored.clone()));
            self.hot.get_mut().unwrap().subtract(key, length);
        }
        match self.owners.get_mut(&filed)? {
            FiledStringOwner::One(stored, slot) => (stored.as_ref() == key).then_some(slot),
            FiledStringOwner::Many(rows) => {
                if Arc::strong_count(rows) > 1 && !rows.contains_key(key) {
                    return None;
                }
                Arc::make_mut(rows).get_mut(key)
            }
        }
    }

    /// Replace just metadata, preserving the slot's owned elements and block refs.
    pub(super) fn replace_record(
        &mut self,
        key: &str,
        routed: u32,
        record: ObjectRecord,
    ) -> Option<ObjectRecord> {
        Some(std::mem::replace(&mut self.get_mut(key, routed)?.record, record))
    }

    /// Exchange an entire slot, returning the previous owned slot, if any.
    /// `routed` must be the existing route on replacement. Use `remap` to change it.
    /// Unlike `replace_record`, this does not merge old payload or block refs.
    pub(super) fn insert(
        &mut self,
        key: ModelKey,
        routed: u32,
        filed: u32,
        slot: ObjectSlot,
    ) -> Option<ObjectSlot> {
        if self.filed_owner(key.as_ref(), routed) == filed {
            if let Some(current) = self.get_mut(key.as_ref(), routed) {
                return Some(std::mem::replace(current, slot));
            }
        }
        let old = self.remove(key.as_ref(), routed);
        self.install(key, routed, filed, slot);
        old
    }

    pub(super) fn remove(&mut self, key: &str, routed: u32) -> Option<ObjectSlot> {
        let filed = self.filed_owner(key, routed);
        self.settle_hot();
        let btree_map::Entry::Occupied(mut owner) = self.owners.entry(filed) else {
            return None;
        };
        let removed = match owner.get_mut() {
            FiledStringOwner::One(stored, _) if stored.as_ref() == key => {
                let FiledStringOwner::One(_, slot) = owner.remove() else { unreachable!() };
                slot
            }
            FiledStringOwner::One(..) => return None,
            FiledStringOwner::Many(rows) => {
                if Arc::strong_count(rows) > 1 && !rows.contains_key(key) {
                    return None;
                }
                let rows = Arc::make_mut(rows);
                let slot = rows.remove(key)?;
                if rows.len() == 1 {
                    let (key, remaining) = rows.pop_first().expect("one remaining row");
                    owner.insert(FiledStringOwner::One(key, remaining));
                }
                slot
            }
        };
        self.exceptions.remove(key);
        if let Some(total) = self.hot.get_mut() { total.subtract(key, HotTotals::length(&removed)); }
        self.len -= 1;
        Some(removed)
    }

    /// Visit each canonical slot once, retaining matching rows in place. Keys
    /// and filing identities cannot be changed by the predicate.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&ModelKey, &mut ObjectSlot) -> bool) {
        self.invalidate_hot();
        let exceptions = &mut self.exceptions;
        let len = &mut self.len;
        self.owners.retain(|_, owner| match owner {
            FiledStringOwner::One(key, slot) => {
                if keep(key, slot) { return true; }
                exceptions.remove(key.as_ref());
                *len -= 1;
                false
            }
            FiledStringOwner::Many(rows) => {
                let rows = Arc::make_mut(rows);
                rows.retain(|key, slot| {
                    if keep(key, slot) { return true; }
                    exceptions.remove(key.as_ref());
                    *len -= 1;
                    false
                });
                if rows.len() == 1 {
                    let (key, slot) = rows.pop_first().expect("one retained row");
                    *owner = FiledStringOwner::One(key, slot);
                    true
                } else {
                    !rows.is_empty()
                }
            }
        });
    }

    /// Move/rekey a slot without rebuilding or cloning its payload.
    /// Both routes must come from their respective identities. A same-key route
    /// change still requires this call, even when the filed owner stays unchanged.
    /// Errors leave both rows and locators untouched. External indexes must be
    /// updated under the same CoreIndex guard as this operation.
    pub(super) fn remap(
        &mut self,
        old_key: &str,
        old_routed: u32,
        new_key: ModelKey,
        new_routed: u32,
        new_filed: u32,
    ) -> Result<(), RemapError> {
        if self.get(old_key, old_routed).is_none() {
            return Err(RemapError::MissingSource);
        }
        if old_key != new_key.as_ref() && self.get(new_key.as_ref(), new_routed).is_some() {
            return Err(RemapError::DestinationExists);
        }
        if old_key == new_key.as_ref() && self.filed_owner(old_key, old_routed) == new_filed {
            return self.reroute(old_key, old_routed, new_routed);
        }
        let slot = self.remove(old_key, old_routed).expect("validated source");
        self.install(new_key, new_routed, new_filed, slot);
        Ok(())
    }

    /// Change only the exceptional locator. The canonical owner, key, and slot
    /// stay in place, including when routing changes into or out of misfiling.
    pub(super) fn reroute(
        &mut self,
        key: &str,
        old_routed: u32,
        new_routed: u32,
    ) -> Result<(), RemapError> {
        let filed = self.filed_owner(key, old_routed);
        let (canonical, _) = self.get_key_value(key, old_routed).ok_or(RemapError::MissingSource)?;
        if filed != new_routed {
            let canonical = canonical.clone();
            self.exceptions.insert(canonical, filed);
        } else {
            self.exceptions.remove(key);
        }
        Ok(())
    }

    /// Decode/migrate owned rows without cloning slots. `route` must return the
    /// stable route for each key. Duplicate keys reject the entire import;
    /// partial state, the rejected slot, and the input iterator are dropped on error.
    pub(super) fn try_from_rows(
        rows: impl IntoIterator<Item = (u32, ModelKey, ObjectSlot)>,
        mut route: impl FnMut(&str) -> u32,
    ) -> Result<Self, ModelKey> {
        let mut result = Self::default();
        for (filed, key, slot) in rows {
            let routed = route(key.as_ref());
            if result.get(key.as_ref(), routed).is_some() { return Err(key); }
            result.install(key, routed, filed, slot);
        }
        Ok(result)
    }

    // Caller has removed any existing row. This touches only one owner and one
    // exceptional locator, not a flat mirror or a whole-table derived cache.
    fn install(&mut self, key: ModelKey, routed: u32, filed: u32, slot: ObjectSlot) {
        self.settle_hot();
        if routed != filed {
            self.exceptions.insert(key.clone(), filed);
        }
        if let Some(total) = self.hot.get_mut() { total.add(filed, &key, HotTotals::length(&slot)); }
        match self.owners.entry(filed) {
            btree_map::Entry::Vacant(owner) => {
                owner.insert(FiledStringOwner::One(key, slot));
            }
            btree_map::Entry::Occupied(mut owner) => match owner.get_mut() {
                FiledStringOwner::Many(rows) => {
                    assert!(!rows.contains_key(key.as_ref()), "inconsistent routed identity");
                    Arc::make_mut(rows).insert(key, slot);
                }
                FiledStringOwner::One(stored, _) => {
                    assert!(stored.as_ref() != key.as_ref(), "inconsistent routed identity");
                    let FiledStringOwner::One(first_key, first_slot) = owner.remove() else {
                        unreachable!()
                    };
                    self.owners.insert(filed, FiledStringOwner::Many(Arc::new(SharedStringOwnerRows::new(BTreeMap::from([
                        (first_key, first_slot), (key, slot),
                    ])))));
                }
            },
        }
        self.len += 1;
    }

    pub(super) fn capture(&self, filed: u32) -> impl Iterator<Item = (&ModelKey, &ObjectSlot)> {
        self.rows_after(filed, None, usize::MAX)
    }

    /// Exclusive lexical seek within one filed owner. No cloned prefix or scan.
    /// A resumed page requires caller-managed owner revision validation.
    pub(super) fn rows_after<'a>(
        &'a self,
        filed: u32,
        after: Option<&str>,
        limit: usize,
    ) -> impl Iterator<Item = (&'a ModelKey, &'a ObjectSlot)> + 'a {
        let (one, many) = match self.owners.get(&filed) {
            Some(FiledStringOwner::One(key, slot)) => (
                after.map_or(true, |after| key.as_ref() > after).then_some((key, slot)), None,
            ),
            Some(FiledStringOwner::Many(rows)) => (
                None, Some(rows.range::<str, _>((after.map_or(Unbounded, Excluded), Unbounded))),
            ),
            None => (None, None),
        };
        one.into_iter().chain(many.into_iter().flatten()).take(limit)
    }

    /// Deterministic filed-owner order, then lexical key order within each owner.
    pub(super) fn iter(&self) -> FiledRowsIter<'_> {
        FiledRowsIter { owners: self.owners.values(), current: None, remaining: self.len }
    }

    pub(super) fn iter_mut(&mut self) -> FiledRowsIterMut<'_> {
        self.invalidate_hot();
        FiledRowsIterMut { owners: self.owners.values_mut(), current: None, remaining: self.len }
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &ModelKey> {
        self.iter().map(|(key, _)| key)
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &ObjectSlot> {
        self.iter().map(|(_, slot)| slot)
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut ObjectSlot> {
        self.iter_mut().map(|(_, slot)| slot)
    }

    pub(super) fn iter_filed(&self) -> impl Iterator<Item = (u32, &ModelKey, &ObjectSlot)> {
        self.owners.iter().flat_map(|(&filed, owner)| {
            owner.iter().map(move |(key, slot)| (filed, key, slot))
        })
    }

    pub(super) fn iter_filed_mut(&mut self) -> impl Iterator<Item = (u32, &ModelKey, &mut ObjectSlot)> {
        self.invalidate_hot();
        self.owners.iter_mut().flat_map(|(&filed, owner)| {
            owner.iter_mut().map(move |(key, slot)| (filed, key, slot))
        })
    }

    pub(super) fn into_rows(self) -> impl Iterator<Item = (u32, ModelKey, ObjectSlot)> {
        self.into_owners().flat_map(|(filed, owner)| {
            owner.into_rows().map(move |(key, slot)| (filed, key, slot))
        })
    }

    /// The exception locator is derived and is intentionally not exported.
    pub(super) fn into_owners(self) -> btree_map::IntoIter<u32, FiledStringOwner> {
        self.owners.into_iter()
    }
}

#[cfg(test)]
#[path = "filed_string_rows_tests.rs"]
mod tests;
