// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

pub(super) type PhysicalKey = (u64, crate::engine::LiveBlockKey);
type Addresses = HashMap<crate::engine::LiveBlockKey, Registration, ahash::RandomState>;
type Objects = HashMap<u64, Addresses, ahash::RandomState>;
#[derive(Default)]
struct PhysicalShard {
    owner: usize,
    shard: ShardId,
    objects: Objects,
    len: usize,
    folded_counts: Option<HashMap<u64, usize, ahash::RandomState>>,
}

impl Drop for PhysicalShard {
    fn drop(&mut self) {
        for location in self.objects.values().flat_map(|pages| pages.values()) {
            untrack_location(self.owner, self.shard, location);
        }
    }
}

impl PhysicalShard {
    fn new(owner: usize, shard: ShardId) -> Self {
        Self { owner, shard, objects: HashMap::default(), len: 0, folded_counts: None }
    }
}

/// ONE CELL PER (BLOCK STORE, SHARD), EACH UNDER ITS OWN LOCK.
///
/// The physical locator was one process-wide `Mutex` over every store's every shard, taken on
/// every write that stages a block (`install_many`) and every read of a WAL-resident block
/// (`lookup_retaining`) -- so every shard's writes and WAL-resident reads met on one lock. Every
/// operation here names one (store, shard), so each now locks that cell alone. The cell map is
/// published whole and read with no lock; a cell is added under `structure` the first time its
/// shard stages a block.
///
/// A CELL IS NEVER DROPPED BEFORE ITS STORE CLOSES. An emptied shard keeps its (empty) cell, and
/// `clear_shard` empties the cell in place rather than removing it, so a writer that fetched a cell
/// can never install into one that is no longer in the map -- an empty cell answers every query
/// exactly as a missing entry did. Only `clear_store`, when the block store itself is gone,
/// removes cells, and it empties each one under its lock first.
struct Cells {
    map: arc_swap::ArcSwap<HashMap<(usize, ShardId), Arc<Mutex<PhysicalShard>>>>,
    structure: Mutex<()>,
}

fn cells() -> &'static Cells {
    static CELLS: OnceLock<Cells> = OnceLock::new();
    CELLS.get_or_init(|| Cells { map: arc_swap::ArcSwap::from_pointee(HashMap::new()), structure: Mutex::new(()) })
}

/// The shard's cell, if it has ever staged a block. No lock.
fn cell(owner: usize, shard: ShardId) -> Option<Arc<Mutex<PhysicalShard>>> {
    cells().map.load().get(&(owner, shard)).cloned()
}

fn cell_or_insert(owner: usize, shard: ShardId) -> Arc<Mutex<PhysicalShard>> {
    if let Some(cell) = cell(owner, shard) {
        return cell;
    }
    let cells = cells();
    let _structure = cells.structure.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(cell) = cells.map.load().get(&(owner, shard)) {
        return cell.clone();
    }
    let cell = Arc::new(Mutex::new(PhysicalShard::new(owner, shard)));
    let mut next = HashMap::clone(&cells.map.load());
    next.insert((owner, shard), cell.clone());
    cells.map.store(Arc::new(next));
    cell
}

/// Reads one shard's state under its cell lock, or `None` for a shard that never staged a block.
fn with_physical<R>(owner: usize, shard: ShardId, read: impl FnOnce(Option<&PhysicalShard>) -> R) -> Option<R> {
    let cell = cell(owner, shard)?;
    let state = cell.lock().ok()?;
    Some(read(Some(&state)))
}

#[cfg(test)]
fn store_has_cells(owner: usize) -> bool {
    cells().map.load().keys().any(|(store, _)| *store == owner)
}

#[cfg(test)]
fn with_physical_for_test<R>(owner: usize, shard: ShardId, read: impl FnOnce(Option<&PhysicalShard>) -> R) -> R {
    match cell(owner, shard) {
        Some(cell) => read(Some(&cell.lock().unwrap())),
        None => read(None),
    }
}

#[cfg(test)]
fn physical_cell_for_test(owner: usize, shard: ShardId) -> Option<Arc<Mutex<PhysicalShard>>> {
    cell(owner, shard)
}

pub(super) fn enable_fold_tracking(blocks: &crate::block_store::BlockStore, shard: ShardId) {
    // Keep lock order aligned with collision checks and hash-frame retirement.
    let logical_cell = logical_cell_or_insert(blocks.store_id(), shard);
    let mut logical = logical_cell.lock().expect("logical WAL locator lock poisoned");
    let cell = cell_or_insert(blocks.store_id(), shard);
    let mut physical = cell.lock().expect("physical WAL locator lock poisoned");
    logical.enable_fold_tracking();
    let state = &mut *physical;
    if state.folded_counts.is_none() {
        let mut counts = HashMap::<_, _, ahash::RandomState>::default();
        for (object, pages) in &state.objects {
            for address in pages.keys() {
                *counts.entry(folded((*object, *address))).or_default() += 1;
            }
        }
        state.folded_counts = Some(counts);
    }
}

fn series(kind: &str) -> bool {
    matches!(
        kind,
        "feature"
            | "context_event"
            | "context_index"
            | "context_audit"
            | "context_child"
            | "context_summary"
            | "context_compression"
    )
}

pub(super) fn bindings(
    outcomes: &[crate::wal::WalOutcomeItem],
    blocks: &[StagedBlock],
    shared_hash_frames: bool,
) -> Vec<(PhysicalKey, usize)> {
    if shared_hash_frames && outcomes.len() == blocks.len() {
        let mut seen = std::collections::HashSet::<_, ahash::RandomState>::default();
        let mut paired = Vec::with_capacity(blocks.len());
        let valid = outcomes
            .iter()
            .zip(blocks)
            .enumerate()
            .all(|(index, (item, block))| {
                let Some(address) = item.resolved_address() else {
                    return false;
                };
                if item.kind != "hash"
                    || item.object_id != block.object_id
                    || (crate::wal_record::is_wal_resident(address.block_slab_id())
                        && address.length() != block.bytes.len() as u64)
                {
                    return false;
                }
                let key = (item.object_id, crate::engine::live_block_key(&address));
                if !seen.insert(key) {
                    return false;
                }
                paired.push((key, index));
                true
            });
        if valid {
            return paired;
        }
    }
    let objects: std::collections::HashSet<_> = outcomes
        .iter()
        .filter(|item| series(&item.kind) || (shared_hash_frames && item.kind == "hash"))
        .map(|item| item.object_id)
        .collect();
    if objects.is_empty() {
        return Vec::new();
    }
    outcome_block_bindings(outcomes, blocks)
        .into_iter()
        .filter(|((object, _), _)| objects.contains(object))
        .collect()
}

const PHYSICAL_KEY_PRIME: u64 = 0x0000_0100_0000_01b3;
const PHYSICAL_KEY_PREFIX: u64 = {
    let domain = b"physical-frame-v1";
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut offset = 0;
    while offset < domain.len() {
        hash = (hash ^ domain[offset] as u64).wrapping_mul(PHYSICAL_KEY_PRIME);
        offset += 1;
    }
    hash
};

pub(super) fn folded((object, (slab, offset, length)): PhysicalKey) -> u64 {
    let mut hash = PHYSICAL_KEY_PREFIX;
    for word in [object, slab, offset, length] {
        for byte in word.to_le_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(PHYSICAL_KEY_PRIME);
        }
    }
    hash
}

#[cfg(test)]
#[test]
fn physical_placement_keys_keep_the_existing_encoding() {
    assert_eq!(folded((0, (0, 0, 0))), 0x1962b4eefadee5fa);
    assert_eq!(folded((7, (u64::MAX, 8192, 128))), 0x213849abbc4d38d5);
    assert_eq!(folded((u64::MAX, (23, (1 << 40) + 7, 1 << 24))), 0xddb92495078beb6a);
}

#[cfg(test)]
pub(super) fn install(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    key: PhysicalKey,
    location: Registration,
) -> u64 {
    install_many(blocks, shard, std::iter::once((key, location)))[0]
}

pub(super) fn install_many(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    locations: impl IntoIterator<Item = (PhysicalKey, Registration)>,
) -> Vec<u64> {
    let mut locations = locations.into_iter().peekable();
    let mut folded_keys = Vec::with_capacity(locations.size_hint().0);
    if locations.peek().is_none() {
        return folded_keys;
    }
    // A carrying record publishes all its locations under the shard's write guard.
    // Hold the locator lock once rather than once per carried frame.
    let cell = cell_or_insert(blocks.store_id(), shard);
    let mut state = cell.lock().expect("physical WAL locator lock poisoned");
    for (key, location) in locations {
        track_location(blocks.store_id(), shard, &location,
            state.objects.get(&key.0).and_then(|pages| pages.get(&key.1)));
        let folded_key = folded(key);
        if state
            .objects
            .entry(key.0)
            .or_default()
            .insert(key.1, location)
            .is_none()
        {
            state.len += 1;
            if let Some(counts) = state.folded_counts.as_mut() {
                *counts.entry(folded_key).or_default() += 1;
            }
        }
        folded_keys.push(folded_key);
    }
    folded_keys
}

pub(super) fn lookup(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    object: u64,
    address: crate::engine::LiveBlockKey,
) -> Option<Option<Registration>> {
    lookup_retaining(blocks, shard, object, address, |_| {})
}

pub(super) fn lookup_retaining(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    object: u64,
    address: crate::engine::LiveBlockKey,
    mut retain: impl FnMut(&Registration),
) -> Option<Option<Registration>> {
    with_physical(blocks.store_id(), shard, |state| {
        let pages = state?.objects.get(&object)?;
        let location = pages.get(&address).cloned();
        if let Some(location) = &location { retain(location); }
        Some(location)
    })?
}

pub(super) fn locations(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
) -> Vec<Registration> {
    with_physical(blocks.store_id(), shard, |state| {
        state
            .into_iter()
            .flat_map(|state| state.objects.values())
            .flat_map(|pages| pages.values())
            .cloned()
            .collect()
    })
    .unwrap_or_default()
}

pub(super) fn count(blocks: &crate::block_store::BlockStore, shard: ShardId) -> usize {
    with_physical(blocks.store_id(), shard, |state| state.map_or(0, |state| state.len)).unwrap_or(0)
}

pub(super) fn folded_keys(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
) -> std::collections::HashSet<u64> {
    with_physical(blocks.store_id(), shard, |state| {
        let mut keys = std::collections::HashSet::new();
        if let Some(state) = state {
            keys.reserve(state.len);
            for (object, pages) in &state.objects {
                keys.extend(pages.keys().map(|address| folded((*object, *address))));
            }
        }
        keys
    })
    .unwrap_or_default()
}

pub(super) fn recover(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    store: &LocalWriteAheadLogStore,
    log_id: u64,
    record: &crate::wal::WriteAheadLogRecord,
    wanted: &std::collections::BTreeSet<u64>,
) -> Vec<u64> {
    let candidates = bindings(&record.outcomes, &record.staged_blocks, true);
    let hash_objects: std::collections::HashSet<_> = record
        .outcomes
        .iter()
        .filter(|item| item.kind == "hash")
        .map(|item| item.object_id)
        .collect();
    let shared_hash_frames = candidates
        .iter()
        .any(|(key, _)| hash_objects.contains(&key.0) && wanted.contains(&folded(*key)));
    if shared_hash_frames { enable_fold_tracking(blocks, shard); }
    let bindings = if shared_hash_frames {
        candidates
    } else {
        bindings(&record.outcomes, &record.staged_blocks, false)
    };
    let packed = packed_objects(&record.outcomes);
    let mut pool = std::collections::HashSet::new();
    let physical_indices: std::collections::HashSet<_> =
        bindings.iter().map(|(_, index)| *index).collect();
    let expected = bindings.len()
        + record
            .staged_blocks
            .iter()
            .enumerate()
            .filter(|(index, _)| !physical_indices.contains(index))
            .map(|(_, block)| registration_names(block, &packed, &mut pool).len())
            .sum::<usize>();
    install_many(
        blocks,
        shard,
        bindings.into_iter().filter_map(|(key, index)| {
            wanted.contains(&folded(key)).then(|| {
                (
                    key,
                    Arc::new((
                        store.clone(),
                        log_id,
                        record.sequence,
                        expected,
                        Some(index),
                        record.staged_blocks.get(index).map_or(0, |block| block.bytes.len() as u64),
                        None,
                    )),
                )
            })
        }),
    )
}

#[track_caller]
fn retained_frame_folds(
    state: &crate::engine::ShardState,
    shard: ShardId,
    retain_live_real_frames: bool,
) -> std::collections::HashSet<u64> {
    use crate::engine::storage_bucket_internals::{visit_model_live_blocks, ModelWalkTally};

    let mut retained = std::collections::HashSet::new();
    visit_model_live_blocks(
        state,
        ModelWalkTally::WholeShardEntries,
        |_, _| true,
        |kind, key, _, address| {
            if retain_live_real_frames
                || crate::wal_record::is_wal_resident(address.block_slab_id())
            {
                retained.insert(folded((
                    crate::engine::stable_block_object_id(shard, kind.as_str(), key.as_str()),
                    crate::engine::live_block_key(address),
                )));
            }
        },
    );
    retained
}

/// Try-only capture admission. Busy or poisoned state cannot certify an empty registry.
pub(super) fn try_has_entries(blocks: &crate::block_store::BlockStore, shard: ShardId) -> Option<bool> {
    let Some(cell) = cell(blocks.store_id(), shard) else { return Some(false); };
    let state = cell.try_lock().ok()?;
    Some(state.len != 0)
}

/// Whether this shard has any physical registration. The same test `retirements` opens with: when
/// this is false it returns nothing, so a caller may skip the walk it would otherwise run first.
/// A poisoned lock reads as "yes", which keeps the walk.
pub(super) fn has_entries(blocks: &crate::block_store::BlockStore, shard: ShardId) -> bool {
    let Some(cell) = cell(blocks.store_id(), shard) else {
        return false;
    };
    let Ok(state) = cell.lock() else {
        return true;
    };
    state.len != 0
}

pub(super) fn retirements(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    store: &LocalWriteAheadLogStore,
    state: &crate::engine::ShardState,
    retain_live_real_frames: bool,
) -> Vec<RegistrationRetirement> {
    {
        if with_physical(blocks.store_id(), shard, |state| state.is_none_or(|state| state.len == 0))
            .unwrap_or(true)
        {
            return Vec::new();
        }
    }
    let retained_folded = retained_frame_folds(state, shard, retain_live_real_frames);
    // The persisted locator map folds both key domains into u64. Keep a collision
    // rather than retiring the other domain's still-needed location.
    let logical_folded: std::collections::HashSet<_> = match logical_cell(blocks.store_id(), shard) {
        None => std::collections::HashSet::new(),
        Some(cell) => match cell.lock() {
            Ok(entries) => counted_entries(&entries)
                .map(|((object, name), _)| wal_resident_key(*object, name.as_deref()))
                .collect(),
            Err(_) => return Vec::new(),
        },
    };
    let mut retirements = Vec::new();
    let Some(cell) = cell(blocks.store_id(), shard) else {
        return Vec::new();
    };
    let Ok(guard) = cell.lock() else {
        return Vec::new();
    };
    {
        let state = &*guard;
        for (object, pages) in &state.objects {
            for (address, location) in pages {
                let key = (*object, *address);
                let folded_key = folded(key);
                if !retained_folded.contains(&folded_key)
                    && !logical_folded.contains(&folded_key)
                    && location.0.same_log(store)
                {
                    retirements.push(RegistrationRetirement {
                        folded_key,
                        log_id: location.1,
                        sequence: location.2,
                        block: RetirementKey::Physical(key),
                        location: location.clone(),
                    });
                }
            }
        }
    }
    retirements
}

pub(super) fn retire_logical_hints(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    state: &mut crate::engine::ShardState,
    retired: &[(u64, Registration)],
) {
    if retired.is_empty() {
        return;
    }
    let logical_cell = logical_cell(blocks.store_id(), shard);
    let logical = match logical_cell.as_ref().map(|cell| cell.lock()) {
        Some(Ok(guard)) => Some(guard),
        Some(Err(_)) => return,
        None => None,
    };
    let cell = cell(blocks.store_id(), shard);
    let physical = match cell.as_ref().map(|cell| cell.lock()) {
        Some(Ok(guard)) => Some(guard),
        Some(Err(_)) => return,
        None => None,
    };
    for (key, location) in retired {
        let logical_collision = logical
            .as_deref()
            .is_some_and(|entries| entries.has_fold(key));
        let physical_collision = physical
            .as_deref()
            .is_some_and(|entries| entries.folded_counts.as_ref().is_some_and(|counts| counts.contains_key(key)));
        if !logical_collision
            && !physical_collision
            && state
                .wal_resident_blocks
                .get(key)
                .is_some_and(|held| held.log_id == location.1 && held.sequence == location.2)
        {
            state.wal_resident_blocks.remove(key);
        }
    }
}

pub(super) fn prune_hash_frames(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    store: &LocalWriteAheadLogStore,
    state: &mut crate::engine::ShardState,
    outcomes: &[crate::wal::WalOutcomeItem],
) -> std::collections::HashSet<u64> {
    let mut live = HashMap::<
        u64,
        std::collections::HashSet<crate::engine::LiveBlockKey, ahash::RandomState>,
        ahash::RandomState,
    >::default();
    for item in outcomes.iter().filter(|item| item.kind == "hash") {
        if live.contains_key(&item.object_id) {
            continue;
        }
        let mut addresses = std::collections::HashSet::default();
        let mut previous = None;
        for address in state
            .bucket_index
            .hashes
            .get(&item.object_key)
            .into_iter()
            .flat_map(|fields| fields.values())
        {
            let address = crate::engine::live_block_key(address);
            // Packed columns commonly share one frame; do not hash it once per column.
            if previous != Some(address) {
                addresses.insert(address);
                previous = Some(address);
            }
        }
        live.insert(item.object_id, addresses);
    }
    let mut retired = std::collections::HashSet::new();
    let logical_cell = logical_cell(blocks.store_id(), shard);
    let logical = match logical_cell.as_ref().map(|cell| cell.lock()) {
        Some(Ok(guard)) => Some(guard),
        Some(Err(_)) => return retired,
        None => None,
    };
    let Some(cell) = cell(blocks.store_id(), shard) else {
        return retired;
    };
    let Ok(mut guard) = cell.lock() else {
        return retired;
    };
    let physical = &mut *guard;
    for (object, live) in live {
        let Some(pages) = physical.objects.get_mut(&object) else {
            continue;
        };
        let dead: Vec<_> = pages
            .iter()
            .filter(|(address, location)| !live.contains(address) && location.0.same_log(store))
            .map(|(address, location)| (*address, location.clone()))
            .collect();
        for (address, location) in dead {
            pages.remove(&address);
            untrack_location(blocks.store_id(), shard, &location);
            physical.len -= 1;
            let key = folded((object, address));
            let count = physical
                .folded_counts
                .as_mut().expect("hash frame folds enabled")
                .get_mut(&key)
                .expect("physical fold exists");
            *count -= 1;
            if *count == 0 {
                physical.folded_counts.as_mut().unwrap().remove(&key);
            }
            if !physical.folded_counts.as_ref().unwrap().contains_key(&key) {
                retired.insert(key);
                let logical_collision = logical
                    .as_deref()
                    .is_some_and(|entries| entries.has_fold(&key));
                if !logical_collision
                    && state.wal_resident_blocks.get(&key).is_some_and(|held| {
                        held.log_id == location.1 && held.sequence == location.2
                    })
                {
                    state.wal_resident_blocks.remove(&key);
                }
            }
        }
        if pages.is_empty() {
            physical.objects.remove(&object);
        }
    }
    if physical.objects.is_empty() {
        physical.objects.shrink_to_fit();
        if let Some(counts) = physical.folded_counts.as_mut() { counts.shrink_to_fit(); }
    }
    retired
}

pub(super) fn try_with_retirement_cell(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    apply: impl FnOnce(&mut dyn FnMut(&RegistrationRetirement) -> Option<Registration>),
) -> bool {
    let Some(cell) = cell(blocks.store_id(), shard) else {
        apply(&mut |_| None);
        return true;
    };
    let Ok(mut state) = cell.try_lock() else {
        return false;
    };
    apply(&mut |retirement| detach_locked(&mut state, retirement));
    true
}

pub(super) fn retire(
    blocks: &crate::block_store::BlockStore,
    shard: ShardId,
    retirement: &RegistrationRetirement,
) {
    if !matches!(&retirement.block, RetirementKey::Physical(_)) {
        return;
    }
    let Some(cell) = cell(blocks.store_id(), shard) else {
        return;
    };
    let Ok(mut guard) = cell.lock() else {
        return;
    };
    if let Some(location) = detach_locked(&mut guard, retirement) {
        untrack_location(blocks.store_id(), shard, &location);
    }
}

fn detach_locked(
    state: &mut PhysicalShard,
    retirement: &RegistrationRetirement,
) -> Option<Registration> {
    let RetirementKey::Physical((object, address)) = &retirement.block else {
        return None;
    };
    let objects = &mut state.objects;
    let pages = objects.get_mut(object)?;
    let removed = if pages
        .get(address)
        .is_some_and(|held| Arc::ptr_eq(held, &retirement.location))
    {
        let removed = pages.remove(address).expect("retired physical location exists");
        state.len -= 1;
        if let Some(counts) = state.folded_counts.as_mut() {
            let folded = folded((*object, *address));
            let count = counts.get_mut(&folded).expect("physical fold exists");
            *count -= 1;
            if *count == 0 { counts.remove(&folded); }
        }
        Some(removed)
    } else {
        None
    };
    if pages.is_empty() {
        objects.remove(object);
    }
    // An emptied shard keeps its cell (see `Cells`): shrink, never remove.
    if objects.is_empty() {
        objects.shrink_to_fit();
        if let Some(counts) = state.folded_counts.as_mut() { counts.shrink_to_fit(); }
    }
    removed
}

/// Empties the shard's cell IN PLACE (see `Cells`); the old registrations are dropped, and so
/// untracked, after the cell's lock is released.
pub(super) fn clear_shard(owner: usize, shard: ShardId) {
    let Some(cell) = cell(owner, shard) else { return };
    let emptied = match cell.lock() {
        Ok(mut state) => std::mem::replace(&mut *state, PhysicalShard::new(owner, shard)),
        Err(_) => return,
    };
    drop(emptied);
}

/// The block store is gone: its cells leave the map, each emptied under its lock first so a
/// holder of a stale cell sees nothing.
pub(super) fn clear_store(owner: usize) {
    let cells = cells();
    let removed: Vec<_> = {
        let _structure = cells.structure.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = cells.map.load();
        let removed: Vec<_> = current.iter()
            .filter(|((store, _), _)| *store == owner)
            .map(|(key, cell)| (*key, cell.clone()))
            .collect();
        if !removed.is_empty() {
            let mut next = HashMap::clone(&current);
            next.retain(|(store, _), _| *store != owner);
            cells.map.store(Arc::new(next));
        }
        removed
    };
    for ((_, shard), cell) in removed {
        let emptied = match cell.lock() {
            Ok(mut state) => std::mem::replace(&mut *state, PhysicalShard::new(owner, shard)),
            Err(_) => continue,
        };
        drop(emptied);
    }
}

#[cfg(test)]
#[path = "wal_retention_work_tests.rs"]
mod retention_work_tests;

#[cfg(test)]
#[path = "wal_location_batch_tests.rs"]
mod location_batch_tests;

#[cfg(test)]
#[path = "wal_registration_summary_tests.rs"]
mod registration_summary_tests;

#[cfg(test)]
#[path = "wal_hash_frame_tests.rs"]
mod hash_frame_locator_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::TemporalEngine;
    use crate::types::{Command, CommandResponse, ExecuteRequest, FeaturePoint};
    use crate::{Config, SetConfigRequest};

    #[test]
    fn a_busy_physical_cell_leaves_the_mixed_retirement_chunk_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path(), "indexes");
        source.load_shard(1);
        assert!(source.set_config(SetConfigRequest {
            shard_id: 1,
            config: Config { version: 2, async_storage: true, ..Config::default() },
        }).ok);
        append(&source, 1, 1);
        let blocks = &source.block_store;
        let cell = physical_cell_for_test(blocks.store_id(), 1).expect("WAL append created a physical cell");
        let (key, location) = {
            let state = cell.lock().unwrap();
            let (object, pages) = state.objects.iter().next().unwrap();
            let (address, location) = pages.iter().next().unwrap();
            ((*object, *address), location.clone())
        };
        let logical = key.0 ^ 1;
        register_at(blocks, 1, logical, None, location.1, location.2, &source.wal_store);
        let mut candidates = unreferenced_registrations(
            blocks, 1, &source.wal_store, &std::collections::HashSet::new(),
        );
        assert_eq!(candidates.len(), 1);
        candidates.push(RegistrationRetirement {
            folded_key: folded(key),
            log_id: location.1,
            sequence: location.2,
            block: RetirementKey::Physical(key),
            location: location.clone(),
        });
        assert_eq!(registration_count(blocks, 1), 2);
        let attempt = std::thread::scope(|scope| {
            let guard = cell.lock().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let candidates = &candidates;
            scope.spawn(move || {
                tx.send(try_retire_unchanged_registrations(blocks, 1, candidates)).unwrap();
            });
            let attempt = rx.recv_timeout(std::time::Duration::from_secs(3));
            drop(guard);
            attempt
        });
        assert_eq!(attempt, Ok(false), "retirement must decline before physical lock release");
        assert_eq!(registration_count(blocks, 1), 2);
        let retained = lookup(blocks, 1, key.0, key.1).unwrap().unwrap();
        assert!(Arc::ptr_eq(&retained, &location));
        let wal = &source.wal_store;
        let mut detached = CheckpointRetirements::new(blocks, 1, candidates.len());
        let detached_result = std::thread::scope(|scope| {
            let (detached, candidates) = (&mut detached, &candidates);
            wal.with_block_registration_retention_for_test(1, move || {
                let (tx, rx) = std::sync::mpsc::channel();
                scope.spawn(move || {
                    tx.send(try_detach_checkpoint_registrations(detached, candidates)).unwrap();
                });
                rx.recv_timeout(std::time::Duration::from_secs(3))
            })
        });
        assert_eq!(detached_result, Ok(true), "detachment must not wait for the WAL ledger");
        assert_eq!(registration_count(blocks, 1), 0);
        super::super::clear_shard(blocks, 1);
        assert_eq!(wal.registered_block_floor(blocks.store_id(), 1), Some(location.2));

        // Reuse both locator slots before the detached registrations are settled.
        let replacement = Arc::new((*location).clone());
        install(blocks, 1, key, replacement.clone());
        register_at(blocks, 1, logical, None, location.1 + 1, location.2 + 1, wal);
        detached.settle();
        detached.settle();
        assert_eq!(registration_count(blocks, 1), 2);
        let current = lookup(blocks, 1, key.0, key.1).unwrap().unwrap();
        assert!(Arc::ptr_eq(&current, &replacement));
        assert_eq!(
            wal.registered_bytes_by_sequence(blocks.store_id(), 1),
            vec![(location.2, location.5), (location.2 + 1, 0)],
        );
        super::super::clear_shard(blocks, 1);
        assert_eq!(wal.registered_block_floor(blocks.store_id(), 1), None);
    }

    fn engine(root: &std::path::Path, index: &str) -> TemporalEngine {
        TemporalEngine::with_local_dirs(
            4096,
            root.join(format!("{index}-cache")),
            root.join("blocks"),
            root.join(index),
        )
    }

    fn append(engine: &TemporalEngine, at: u64, value: u64) {
        assert!(
            engine
                .execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::FeatureAppend {
                        key: "series".into(),
                        points: vec![FeaturePoint {
                            timestamp_ms: at,
                            value: value.to_le_bytes().to_vec()
                        }],
                    }
                })
                .status
                .ok
        );
    }

    fn check(engine: &TemporalEngine, rewritten: bool) {
        engine.cache().invalidate_shard(1).unwrap();
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery {
                key: "series".into(),
                start_ms: 0,
                end_ms: 128,
                count: None,
            },
        });
        assert!(response.status.ok, "{response:?}");
        assert_eq!(
            response.response,
            CommandResponse::FeaturePoints {
                points: (0..128u64)
                    .map(|at| FeaturePoint {
                        timestamp_ms: at,
                        value: if rewritten && at == 0 { 999u64 } else { at }
                            .to_le_bytes()
                            .to_vec(),
                    })
                    .collect()
            }
        );
    }

    #[test]
    fn physical_wal_series_frames_survive_cold_reads_checkpoint_and_replay() {
        for checkpoint in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source = engine(dir.path(), "indexes");
            source.load_shard(1);
            assert!(
                source
                    .set_config(SetConfigRequest {
                        shard_id: 1,
                        config: Config {
                            version: 2,
                            async_storage: true,
                            ..Config::default()
                        }
                    })
                    .ok
            );
            for at in 0..128 {
                append(&source, at, at);
            }
            check(&source, false);
            assert_eq!(source.registration_count_for_test(1), 128);
            assert_eq!(
                min_registered_sequence(&source.block_store, 1, &source.wal_store),
                Some(1)
            );
            append(&source, 0, 999);
            check(&source, true);
            if checkpoint {
                source.create_bucket_dump_manifest(1, []).unwrap();
                assert_eq!(
                    source.registration_count_for_test(1),
                    128,
                    "a completed dump must retire the overwritten frame, not its replacement"
                );
                source.flush_shard_index(1);
            }
            source.wal_store.flush(1).unwrap();
            drop(source);
            let mut restored = engine(
                dir.path(),
                if checkpoint {
                    "indexes"
                } else {
                    "fresh-indexes"
                },
            );
            if !checkpoint {
                restored.wal_store = LocalWriteAheadLogStore::new(dir.path().join("indexes/wals"));
            }
            restored.load_shard(1);
            check(&restored, true);
        }
    }

    #[test]
    fn physical_wal_locators_leave_with_the_final_block_store_owner() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path(), "indexes");
        source.load_shard(1);
        assert!(
            source
                .set_config(SetConfigRequest {
                    shard_id: 1,
                    config: Config {
                        version: 2,
                        async_storage: true,
                        ..Config::default()
                    }
                })
                .ok
        );
        append(&source, 1, 1);
        let blocks = source.block_store();
        let owner = blocks.store_id();
        drop(source);
        assert!(store_has_cells(owner));
        drop(blocks);
        assert!(!store_has_cells(owner));
    }

    #[test]
    fn physical_wal_series_batch_frames_keep_distinct_positions() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path(), "indexes");
        source.load_shard(1);
        assert!(
            source
                .set_config(SetConfigRequest {
                    shard_id: 1,
                    config: Config {
                        version: 2,
                        async_storage: true,
                        ..Config::default()
                    }
                })
                .ok
        );
        assert!(
            source
                .batch_execute(crate::types::BatchExecuteRequest {
                    shard_id: 1,
                    commands: (0..128u64)
                        .map(|at| Command::FeatureAppend {
                            key: "series".into(),
                            points: vec![FeaturePoint {
                                timestamp_ms: at,
                                value: at.to_le_bytes().to_vec()
                            }]
                        })
                        .collect(),
                })
                .status
                .ok
        );
        assert_eq!(source.registration_count_for_test(1), 128);
        check(&source, false);
        source.wal_store.flush(1).unwrap();
        drop(source);
        let mut restored = engine(dir.path(), "fresh-indexes");
        restored.wal_store = LocalWriteAheadLogStore::new(dir.path().join("indexes/wals"));
        restored.load_shard(1);
        check(&restored, false);
    }

    #[test]
    fn physical_wal_dump_preserves_cross_domain_folded_collisions() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path(), "indexes");
        source.load_shard(1);
        assert!(
            source
                .set_config(SetConfigRequest {
                    shard_id: 1,
                    config: Config {
                        version: 2,
                        async_storage: true,
                        ..Config::default()
                    }
                })
                .ok
        );
        append(&source, 1, 1);
        let key = {
            with_physical_for_test(source.block_store.store_id(), 1, |state| {
                let (object, pages) = state.unwrap().objects.iter().next().unwrap();
                (*object, *pages.keys().next().unwrap())
            })
        };
        let location = lookup(&source.block_store, 1, key.0, key.1)
            .unwrap()
            .unwrap();
        let folded_key = folded(key);
        register_at(
            &source.block_store,
            1,
            folded_key,
            None,
            location.1,
            location.2,
            &source.wal_store,
        );
        assert!(retirements(
            &source.block_store,
            1,
            &source.wal_store,
            &crate::engine::ShardState::default(),
            false
        )
        .is_empty());
        source.create_bucket_dump_manifest(1, []).unwrap();
        assert!(source.shards.with_state(1, |state| {
            state.unwrap().wal_resident_blocks.contains_key(&folded_key)
        }));
        source.flush_shard_index(1);
        source.wal_store.flush(1).unwrap();
        drop(source);
        let restored = engine(dir.path(), "indexes");
        restored.load_shard(1);
        restored.cache().invalidate_shard(1).unwrap();
        let read = restored.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::FeatureQuery {
                key: "series".into(),
                start_ms: 0,
                end_ms: 2,
                count: None,
            },
        });
        assert!(read.status.ok);
        assert_eq!(
            read.response,
            CommandResponse::FeaturePoints {
                points: vec![FeaturePoint {
                    timestamp_ms: 1,
                    value: 1u64.to_le_bytes().to_vec(),
                }]
            }
        );
    }

    #[test]
    fn physical_wal_series_mixed_placement_retires_only_durable_frames() {
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path(), "indexes");
        source.load_shard(1);
        assert!(
            source
                .set_config(SetConfigRequest {
                    shard_id: 1,
                    config: Config {
                        version: 2,
                        async_storage: true,
                        ..Config::default()
                    }
                })
                .ok
        );
        for at in 0..64 {
            append(&source, at, at);
        }
        assert!(
            source
                .set_config(SetConfigRequest {
                    shard_id: 1,
                    config: Config {
                        version: 3,
                        async_storage: false,
                        ..Config::default()
                    }
                })
                .ok
        );
        for at in 64..128 {
            append(&source, at, at);
        }
        assert_eq!(source.registration_count_for_test(1), 128);
        check(&source, false);
        source.create_bucket_dump_manifest(1, []).unwrap();
        source.flush_shard_index(1);
        assert_eq!(
            source.registration_count_for_test(1),
            64,
            "only log-only frames must keep pinning records after the durability barrier"
        );
        drop(source);
        let restored = engine(dir.path(), "indexes");
        restored.load_shard(1);
        check(&restored, false);
    }

    #[test]
    #[ignore = "large frame-locator recovery measurement"]
    fn physical_wal_series_recover_a_hundred_thousand_points() {
        const KEYS: usize = 10_000;
        const POINTS: u64 = 10;
        let dir = tempfile::tempdir().unwrap();
        let source = engine(dir.path(), "indexes");
        source.load_shard(1);
        assert!(
            source
                .set_config(SetConfigRequest {
                    shard_id: 1,
                    config: Config {
                        version: 2,
                        async_storage: true,
                        ..Config::default()
                    }
                })
                .ok
        );
        let started = std::time::Instant::now();
        for key in 0..KEYS {
            for at in 0..POINTS {
                let mut value = (key as u64).to_le_bytes().to_vec();
                value.extend_from_slice(&at.to_le_bytes());
                assert!(
                    source
                        .execute(ExecuteRequest {
                            shard_id: 1,
                            command: Command::FeatureAppend {
                                key: format!("series-{key:05}"),
                                points: vec![FeaturePoint {
                                    timestamp_ms: at,
                                    value
                                }],
                            }
                        })
                        .status
                        .ok
                );
            }
        }
        assert_eq!(
            source.registration_count_for_test(1),
            KEYS * POINTS as usize
        );
        assert_eq!(
            min_registered_sequence(&source.block_store, 1, &source.wal_store),
            Some(1)
        );
        source.create_bucket_dump_manifest(1, []).unwrap();
        source.flush_shard_index(1);
        source.wal_store.flush(1).unwrap();
        drop(source);
        let restored = engine(dir.path(), "indexes");
        restored.load_shard(1);
        restored.cache().invalidate_shard(1).unwrap();
        for key in 0..KEYS {
            let response = restored.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::FeatureQuery {
                    key: format!("series-{key:05}"),
                    start_ms: 0,
                    end_ms: POINTS,
                    count: None,
                },
            });
            assert!(response.status.ok, "{response:?}");
            assert_eq!(
                response.response,
                CommandResponse::FeaturePoints {
                    points: (0..POINTS)
                        .map(|at| {
                            let mut value = (key as u64).to_le_bytes().to_vec();
                            value.extend_from_slice(&at.to_le_bytes());
                            FeaturePoint {
                                timestamp_ms: at,
                                value,
                            }
                        })
                        .collect()
                }
            );
        }
        println!(
            "PHYSICAL_WAL_RECOVERY keys={KEYS} points={} elapsed_ms={}",
            KEYS * POINTS as usize,
            started.elapsed().as_millis()
        );
    }

    fn locator_key(object: u64) -> PhysicalKey {
        let address = crate::block_store::ElementEntry::from_parts(crate::engine::HOT_BLOCK_SLAB_ID, object, 48, None, None);
        (object, crate::engine::live_block_key(&address))
    }

    /// ONE SHARD'S LOCATOR WORK DOES NOT WAIT FOR ANOTHER'S. Shard 2's cell is held, as a write
    /// staging blocks on shard 2 holds it, while another thread stages a block on shard 1 and looks
    /// it up: both must finish. The process-wide locator lock this replaces made them wait.
    #[test]
    fn a_shard_stages_blocks_while_another_shards_cell_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
        let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
        install(&blocks, 2, locator_key(1), Arc::new((wal.clone(), 1, 1, 1, Some(0), 1, None)));
        let held_cell = cell(blocks.store_id(), 2).expect("shard 2 has a cell");
        let held = held_cell.lock().unwrap();
        let (done, finished) = std::sync::mpsc::channel();
        let worker_blocks = blocks.clone();
        let worker_wal = wal.clone();
        let handle = std::thread::spawn(move || {
            install(&worker_blocks, 1, locator_key(5), Arc::new((worker_wal, 2, 2, 1, Some(0), 1, None)));
            let found = lookup(&worker_blocks, 1, locator_key(5).0, locator_key(5).1);
            let _ = done.send(found.is_some_and(|location| location.is_some()));
        });
        let result = finished.recv_timeout(std::time::Duration::from_secs(10));
        drop(held);
        handle.join().expect("the shard 1 thread panicked");
        assert_eq!(result, Ok(true), "shard 1's locator work waited for shard 2's cell");
    }

    /// A CELL IS NEVER DROPPED BEFORE ITS STORE CLOSES. After `clear_shard` the shard still has the
    /// SAME cell, now empty: a writer that fetched it before the clear installs into the cell every
    /// later lookup reads, never into one that left the map.
    #[test]
    fn clearing_a_shard_empties_its_cell_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let blocks = crate::block_store::BlockStore::new(dir.path().join("blocks"));
        let wal = LocalWriteAheadLogStore::new(dir.path().join("wal"));
        install(&blocks, 1, locator_key(3), Arc::new((wal.clone(), 1, 1, 1, Some(0), 1, None)));
        let before = cell(blocks.store_id(), 1).expect("shard 1 has a cell");
        clear_shard(blocks.store_id(), 1);
        let after = cell(blocks.store_id(), 1).expect("clearing a shard removed its cell");
        assert!(Arc::ptr_eq(&before, &after), "clearing a shard replaced its cell");
        assert_eq!(count(&blocks, 1), 0, "clearing a shard left a registration");
        assert!(lookup(&blocks, 1, locator_key(3).0, locator_key(3).1).is_none(), "a cleared registration is still found");
        install(&blocks, 1, locator_key(4), Arc::new((wal.clone(), 2, 2, 1, Some(0), 1, None)));
        assert!(lookup(&blocks, 1, locator_key(4).0, locator_key(4).1).is_some_and(|location| location.is_some()));
    }
}
