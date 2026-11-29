// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A shard image restricted to some routing buckets, and the fold that puts one back.
//!
//! A whole dump carries every bucket of the shard. A dump of a few dirty buckets only needs what
//! belongs to those buckets: their bucket-map nodes and every object whose key routes into them.
//! [`slice_of`] builds that restricted image as a `ShardState`, and [`fold_slice`] replaces the
//! same buckets of an older image with it.
//!
//! # WHAT BELONGS TO A BUCKET
//!
//! Every serialized field of `ShardState` is one of two kinds, and each is named below with the
//! reason it is that kind:
//!
//!   * PER-OBJECT: keyed by an object key, so an entry belongs to the bucket its key routes to.
//!     The slice carries the selected entries; the fold drops the base's selected entries and
//!     inserts the slice's. A selected object absent from the slice ends absent: that is how a
//!     deletion travels.
//!   * GLOBAL: not about any one object. The slice copies it whole and the fold takes the slice's.
//!
//! Which TABLES exist (a side-table domain, an object kind) is global even where the entries are
//! per object, because an empty table is still written. The slice carries every table the source
//! has, emptied to its selected entries, and the fold keeps a base table the slice lacks only
//! while entries outside the selection remain in it.
//!
//! # WHAT THE FOLD LEAVES TO INSTALL
//!
//! The folded state is an image. Fields that are derived and never written are left for the
//! install path to rebuild, as it does for a decoded image. Two are reset here because a stale
//! copy would be wrong rather than slow: the deadline-ordered expiry mirror (rebuilt only when
//! empty) and the per-bucket owner index and slab tally of the bucket index (both read as
//! "not derived" when absent).
//!
//! # WHAT IS STILL A FULL SCAN
//!
//! Bucket-map nodes and String rows are reached through the selected buckets. Every other
//! per-object map is keyed by object key with no bucket index beside it, so it is filtered by
//! routing every key. The global fields are copied whole.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::object_rows::ObjectRows;
use super::state::{BlockKeysByPosition, CoreIndex, ModelKey, ShardState, SideTable, SideTableData};

/// The part of `state` that belongs to `buckets`, as a state of its own.
///
/// `route` must be the routing the shard files under: a pure function of the object key.
pub(super) fn slice_of(
    state: &ShardState,
    buckets: &BTreeSet<u32>,
    route: impl Fn(&str) -> u32,
) -> ShardState {
    let route: &dyn Fn(&str) -> u32 = &route;
    let owned = |key: &str| buckets.contains(&route(key));
    let mut out = ShardState::default();
    // GLOBAL: the stamp describes the shape of the whole image.
    out.index_format_version = state.index_format_version;
    // GLOBAL: keyed by a hashed block-object id that cannot be routed back to its key, and a stale
    // entry costs a miss, never wrong bytes. Copied whole.
    out.wal_resident_blocks = state.wal_resident_blocks.clone();
    // PER-OBJECT inside each domain, keyed by object key (the dedup ledger by its owning key, see
    // `owner_of`). Which domains exist is global.
    out.side_tables = state
        .side_tables
        .iter()
        .map(|(domain, table)| (*domain, slice_side_table(*domain, table, &owned)))
        .collect();
    // PER-OBJECT: one windowed seen-set per object key.
    out.seen = owned_hashed(&state.seen, &owned);
    // PER-OBJECT: one token bucket per object key.
    out.buckets = owned_hashed(&state.buckets, &owned);
    // GLOBAL: a handle-addressed arena. A record names a slot by position and generation, so a
    // subset would renumber every handle. Empty in every image today; see the report.
    out.object_block_layouts = state.object_block_layouts.clone();
    // PER-OBJECT: distinct-count state per object key.
    out.control_state_changes = owned_hashed(&state.control_state_changes, &owned);
    // PER-OBJECT: one selection per object key.
    out.control_state_selection = owned_hashed(&state.control_state_selection, &owned);
    // PER-OBJECT: one time index per event object key.
    out.context_event_timeline = owned_hashed(&state.context_event_timeline, &owned);
    // PER-BUCKET AND PER-OBJECT: the selected nodes, and the rows of every object routed into them.
    out.bucket_index = slice_core_index(&state.bucket_index, buckets, route);
    // GLOBAL: the replay anchor of the whole image.
    out.applied_wal_sequence = state.applied_wal_sequence;
    // GLOBAL: the restore source and sequence the whole image was installed from.
    out.file_restore_frontier = state.file_restore_frontier.clone();
    // GLOBAL: the relocation prefix folded into the whole image.
    out.captured_relocation_sequence = state.captured_relocation_sequence;
    // GLOBAL: the source filing range of the whole image.
    out.source_owner_range = state.source_owner_range;
    out
}

/// Replace everything of `base` that belongs to `buckets` with `slice`.
///
/// `slice` must come from [`slice_of`] over the same `buckets` and `route`. A selected object the
/// slice does not hold is removed from `base`.
pub(super) fn fold_slice(
    base: &mut ShardState,
    slice: ShardState,
    buckets: &BTreeSet<u32>,
    route: impl Fn(&str) -> u32,
) {
    let route: &dyn Fn(&str) -> u32 = &route;
    let owned = |key: &str| buckets.contains(&route(key));
    let ShardState {
        index_format_version,
        wal_resident_blocks,
        side_tables,
        seen,
        buckets: token_buckets,
        object_block_layouts,
        control_state_changes,
        control_state_selection,
        context_event_timeline,
        bucket_index,
        applied_wal_sequence,
        file_restore_frontier,
        captured_relocation_sequence,
        source_owner_range,
        ..
    } = slice;
    base.index_format_version = index_format_version;
    base.wal_resident_blocks = wal_resident_blocks;
    fold_side_tables(&mut base.side_tables, side_tables, &owned);
    fold_hashed(&mut base.seen, seen, &owned);
    fold_hashed(&mut base.buckets, token_buckets, &owned);
    base.object_block_layouts = object_block_layouts;
    fold_hashed(&mut base.control_state_changes, control_state_changes, &owned);
    fold_hashed(&mut base.control_state_selection, control_state_selection, &owned);
    fold_hashed(&mut base.context_event_timeline, context_event_timeline, &owned);
    fold_core_index(&mut base.bucket_index, bucket_index, buckets, route);
    base.applied_wal_sequence = applied_wal_sequence;
    base.file_restore_frontier = file_restore_frontier;
    base.captured_relocation_sequence = captured_relocation_sequence;
    base.source_owner_range = source_owner_range;
    // The deadline-ordered mirror is rebuilt only from an EMPTY map; a populated one that missed
    // the fold would hide the new deadlines for good.
    base.expiry_by_deadline.clear();
    base.expiry_scan_positions = [None, None];
}

/// The object key an entry of `domain` belongs to.
///
/// Every domain is keyed by its object key except the dedup ledger, whose key is
/// `{object key}\u{1}{uuid}`. The owner is taken up to the FIRST separator, so an object key that
/// itself contains the separator is attributed to its own prefix. That is deterministic, which is
/// all the fold needs to be self-consistent, but such an object's dedup entries travel with another
/// bucket's delta.
fn owner_of(domain: SideTable, key: &str) -> &str {
    match domain {
        SideTable::ContextNodes
        | SideTable::ControlStateCounters
        | SideTable::FeatureCounters
        | SideTable::ContextCompressionWatermark
        | SideTable::Expiry
        | SideTable::RetryRings => key,
        SideTable::ControlStateUuid => key.split('\u{1}').next().unwrap_or(key),
    }
}

fn slice_side_table(
    domain: SideTable,
    table: &SideTableData,
    owned: &impl Fn(&str) -> bool,
) -> SideTableData {
    let keep = |key: &str| owned(owner_of(domain, key));
    match table {
        SideTableData::Addresses(rows) => SideTableData::Addresses(owned_hashed(rows, &keep)),
        SideTableData::Counters(rows) => SideTableData::Counters(owned_hashed(rows, &keep)),
        SideTableData::U64s(rows) => SideTableData::U64s(owned_ordered(rows, &keep)),
        SideTableData::Rings(rows) => SideTableData::Rings(owned_ordered(rows, &keep)),
    }
}

fn fold_side_tables(
    base: &mut HashMap<SideTable, SideTableData>,
    mut slice: HashMap<SideTable, SideTableData>,
    owned: &impl Fn(&str) -> bool,
) {
    let domains: Vec<SideTable> = base.keys().copied().collect();
    for domain in domains {
        let keep = |key: &str| !owned(owner_of(domain, key));
        let table = base.get_mut(&domain).expect("listed above");
        let incoming = slice.remove(&domain);
        let empty = match (table, incoming) {
            (SideTableData::Addresses(rows), incoming) => {
                rows.retain(|key, _| keep(key));
                if let Some(SideTableData::Addresses(more)) = incoming {
                    rows.extend(more);
                    false
                } else {
                    rows.is_empty()
                }
            }
            (SideTableData::Counters(rows), incoming) => {
                rows.retain(|key, _| keep(key));
                if let Some(SideTableData::Counters(more)) = incoming {
                    rows.extend(more);
                    false
                } else {
                    rows.is_empty()
                }
            }
            (SideTableData::U64s(rows), incoming) => {
                rows.retain(|key, _| keep(key));
                if let Some(SideTableData::U64s(more)) = incoming {
                    rows.extend(more);
                    false
                } else {
                    rows.is_empty()
                }
            }
            (SideTableData::Rings(rows), incoming) => {
                rows.retain(|key, _| keep(key));
                if let Some(SideTableData::Rings(more)) = incoming {
                    rows.extend(more);
                    false
                } else {
                    rows.is_empty()
                }
            }
        };
        // A domain the slice does not carry was absent from the newer image. It can only go if
        // nothing outside the selection still holds an entry in it.
        if empty {
            base.remove(&domain);
        }
    }
    // Domains the newer image has and the base did not.
    base.extend(slice);
}

fn slice_core_index(
    index: &CoreIndex,
    buckets: &BTreeSet<u32>,
    route: &dyn Fn(&str) -> u32,
) -> CoreIndex {
    let owned = |key: &str| buckets.contains(&route(key));
    let mut out = CoreIndex::default();
    // PER-OBJECT rows; which kinds exist is global. Installed BEFORE any block is filed, for the
    // decoder's reason: a block of an object with a row files its ref into the row.
    for (kind, rows) in &index.objects {
        out.objects.insert(*kind, rows.slice_routed(buckets, route));
    }
    // PER-OBJECT container maps.
    out.hashes = index.hashes.slice_where(owned);
    out.sets = index.sets.slice_where(owned);
    out.zsets = index.zsets.slice_where(owned);
    out.lists = index.lists.slice_where(owned);
    // PER-BUCKET nodes, each with the identity of every live block it holds, filed the way the
    // decoder files them. The inversion costs the selected buckets when the owner index is
    // present and the shard when it is not.
    let selected: Vec<u32> =
        buckets.iter().copied().filter(|bucket| index.bucket_map.contains_key(bucket)).collect();
    let keys = BlockKeysByPosition::from_owned_buckets(
        &index.objects,
        &index.object_block_lookup,
        index.bucket_owners.get(),
        &selected,
    );
    for bucket in selected {
        let node = index.bucket_map.get(&bucket).expect("selected from the map");
        for (handle, block) in node.block_index.iter() {
            if let Some((_, object_key)) = keys.live_identity(bucket, *handle) {
                out.insert_object_block_lookup(bucket, *handle, object_key, block);
            }
        }
        out.bucket_map.insert(bucket, node.clone());
        if index.released_buckets.contains(&bucket) {
            out.released_buckets.insert(bucket);
        }
    }
    out
}

fn fold_core_index(
    base: &mut CoreIndex,
    mut slice: CoreIndex,
    buckets: &BTreeSet<u32>,
    route: &dyn Fn(&str) -> u32,
) {
    let owned = |key: &str| buckets.contains(&route(key));
    // Derived and optional: absent reads as "not derived" and every reader falls back. Dropped
    // FIRST so no door below maintains a half of it.
    base.bucket_owners = Default::default();
    base.block_slab_live = Default::default();

    // The identities of the slice's live blocks, taken from the slice before its rows move.
    let identities: Vec<(u32, u64, Arc<str>)> = {
        let keys =
            BlockKeysByPosition::from_parts_by_position(&slice.objects, &slice.object_block_lookup);
        let mut found = Vec::new();
        for (bucket, node) in slice.bucket_map.iter() {
            for (handle, _) in node.block_index.iter() {
                if let Some((_, object_key)) = keys.live_identity(*bucket, *handle) {
                    found.push((*bucket, *handle, Arc::clone(object_key)));
                }
            }
        }
        found
    };

    // Drop the selected objects' refs from the lookup home. Their slot rows go with the rows.
    let doomed: Vec<(Arc<str>, Arc<str>)> = base
        .object_block_lookup
        .iter()
        .filter(|(_, object_key, _)| owned(object_key))
        .map(|(model_id, object_key, _)| (Arc::clone(model_id), Arc::clone(object_key)))
        .collect();
    for (model_id, object_key) in doomed {
        base.remove_object_block_lookup_entry(&model_id, &object_key, None);
    }
    // The selected nodes.
    for bucket in buckets {
        base.bucket_map.remove(bucket);
        base.released_buckets.remove(bucket);
    }
    // Rows, kind by kind, before any block is filed.
    let mut incoming = std::mem::take(&mut slice.objects);
    let kinds: Vec<_> = base.objects.keys().copied().collect();
    for kind in kinds {
        let rows = base.objects.get_mut(&kind).expect("listed above");
        rows.drop_routed(buckets, route);
        match incoming.remove(&kind) {
            Some(more) => rows.absorb(more),
            None => {
                if rows.is_empty() {
                    base.objects.remove(&kind);
                }
            }
        }
    }
    base.objects.extend(incoming);
    base.hashes.fold_bucket_slice(owned, std::mem::take(&mut slice.hashes));
    base.sets.fold_bucket_slice(owned, std::mem::take(&mut slice.sets));
    base.zsets.fold_bucket_slice(owned, std::mem::take(&mut slice.zsets));
    base.lists.fold_bucket_slice(owned, std::mem::take(&mut slice.lists));
    // The nodes, each block filed under the object the slice named for it, then the node itself:
    // the decoder's order.
    let mut by_bucket: BTreeMap<u32, Vec<(u64, Arc<str>)>> = BTreeMap::new();
    for (bucket, handle, object_key) in identities {
        by_bucket.entry(bucket).or_default().push((handle, object_key));
    }
    let slice_buckets: Vec<u32> = slice.bucket_map.keys().copied().collect();
    for bucket in slice_buckets {
        let node = slice.bucket_map.remove(&bucket).expect("listed above");
        for (handle, object_key) in by_bucket.remove(&bucket).unwrap_or_default() {
            if let Some((_, block)) = node.block_index.iter().find(|(held, _)| **held == handle) {
                base.insert_object_block_lookup(bucket, handle, &object_key, block);
            }
        }
        base.bucket_map.insert(bucket, node);
        if slice.released_buckets.contains(&bucket) {
            base.released_buckets.insert(bucket);
        }
    }
}

fn owned_hashed<V: Clone>(
    map: &HashMap<ModelKey, V>,
    owned: &impl Fn(&str) -> bool,
) -> HashMap<ModelKey, V> {
    map.iter()
        .filter(|(key, _)| owned(key))
        .map(|(key, value)| (Arc::clone(key), value.clone()))
        .collect()
}

fn owned_ordered<V: Clone>(
    map: &BTreeMap<ModelKey, V>,
    owned: &impl Fn(&str) -> bool,
) -> BTreeMap<ModelKey, V> {
    map.iter()
        .filter(|(key, _)| owned(key))
        .map(|(key, value)| (Arc::clone(key), value.clone()))
        .collect()
}

fn fold_hashed<V>(
    base: &mut HashMap<ModelKey, V>,
    slice: HashMap<ModelKey, V>,
    owned: &impl Fn(&str) -> bool,
) {
    base.retain(|key, _| !owned(key));
    base.extend(slice);
}
