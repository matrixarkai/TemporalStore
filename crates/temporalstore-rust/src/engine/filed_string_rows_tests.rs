// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;
use std::sync::Arc;
use crate::engine::state::BlockLookupRef;

fn key(value: &str) -> ModelKey { Arc::from(value) }

fn slot() -> ObjectSlot { ObjectSlot::default() }

#[test]
fn singleton_collision_and_collapse_keep_one_slot_per_key() {
    let mut rows = FiledStringRows::default();
    assert!(rows.is_empty());
    rows.insert(key("a"), 7, 7, slot());
    assert!(matches!(rows.owners[&7], FiledStringOwner::One(..)));
    let canonical = rows.get_key_value("a", 7).unwrap().0.clone();
    rows.insert(key("b"), 7, 7, slot());
    assert!(matches!(rows.owners[&7], FiledStringOwner::Many(..)));
    assert!(Arc::ptr_eq(&canonical, rows.get_key_value("a", 7).unwrap().0));
    assert_eq!(rows.len(), 2);
    assert!(rows.get("other", 7).is_none());
    assert!(rows.remove("other", 7).is_none());
    assert!(rows.remove("b", 7).is_some());
    assert!(matches!(rows.owners[&7], FiledStringOwner::One(..)));
    assert!(rows.exceptions.is_empty());
    assert!(rows.remove("a", 7).is_some());
    assert!(rows.is_empty());
    assert!(rows.owners.is_empty());
}

#[test]
fn reroute_updates_only_locator_and_never_orphans_misfiled_row() {
    let mut rows = FiledStringRows::default();
    rows.insert(key("a"), 1, 4, slot());
    let pointer = rows.get("a", 1).unwrap() as *const ObjectSlot;
    rows.reroute("a", 1, 2).unwrap();
    assert_eq!(rows.exceptions.get("a"), Some(&4));
    assert_eq!(rows.get("a", 2).unwrap() as *const ObjectSlot, pointer);
    rows.reroute("a", 2, 4).unwrap();
    assert!(rows.exceptions.is_empty());
    assert_eq!(rows.get("a", 4).unwrap() as *const ObjectSlot, pointer);
    rows.reroute("a", 4, 9).unwrap();
    assert_eq!(rows.exceptions.get("a"), Some(&4));
    assert_eq!(rows.capture(4).count(), 1);
    assert_eq!(rows.capture(9).count(), 0);
    assert!(rows.remove("a", 9).is_some());
    assert!(rows.exceptions.is_empty());
    assert!(rows.is_empty());
}

#[test]
fn remap_moves_rekeys_and_rejects_collision_without_changes() {
    let mut rows = FiledStringRows::default();
    rows.insert(key("a"), 1, 4, slot());
    rows.insert(key("b"), 2, 4, slot());
    assert_eq!(rows.remap("a", 1, key("b"), 2, 8), Err(RemapError::DestinationExists));
    assert_eq!(rows.capture(4).count(), 2);
    assert_eq!(rows.exceptions.get("a"), Some(&4));
    assert_eq!(rows.remap("missing", 1, key("c"), 3, 8), Err(RemapError::MissingSource));
    rows.remap("a", 1, key("c"), 3, 8).unwrap();
    assert!(rows.get("a", 1).is_none());
    assert!(!rows.exceptions.contains_key("a"));
    assert_eq!(rows.exceptions.get("c"), Some(&8));
    assert!(rows.get("c", 3).is_some());
    assert!(matches!(rows.owners[&4], FiledStringOwner::One(..)));
    rows.remap("c", 3, key("c"), 8, 8).unwrap();
    assert!(!rows.exceptions.contains_key("c"));
    assert_eq!(rows.len(), 2);
    rows.remap("c", 8, key("d"), 9, 8).unwrap();
    assert_eq!(rows.capture(8).next().unwrap().0.as_ref(), "d");
    assert!(rows.get("d", 9).is_some());
}

#[test]
fn metadata_replacement_and_remap_preserve_blocks_and_owned_elements() {
    let mut rows = FiledStringRows::default();
    let block = BlockLookupRef { routing_bucket: 6, block_ref_key: 42 };
    let mut original = ObjectSlot::from(BTreeMap::from([(10, crate::block_store::ElementEntry::default())]));
    assert!(original.file_ref(block.clone()));
    let elements_pointer = original.owned_elements().unwrap().as_ptr();
    rows.insert(key("a"), 1, 4, original);
    rows.replace_record("a", 1, ObjectRecord::default()).unwrap();
    assert!(!rows.get_mut("a", 1).unwrap().file_ref(block.clone()));
    assert_eq!(rows.get("a", 1).unwrap().owned_elements().unwrap().as_ptr(), elements_pointer);
    rows.remap("a", 1, key("renamed"), 2, 5).unwrap();
    assert!(!rows.get_mut("renamed", 2).unwrap().file_ref(block));
    assert_eq!(rows.get("renamed", 2).unwrap().owned_elements().unwrap().as_ptr(), elements_pointer);
    let displaced = rows.insert(key("renamed"), 2, 6, slot()).unwrap();
    assert!(displaced.refs().is_some());
    assert_eq!(displaced.owned_elements().unwrap().as_ptr(), elements_pointer);
    assert!(rows.get("renamed", 2).unwrap().refs().is_none());
    assert_eq!(rows.exceptions.get("renamed"), Some(&6));
    assert!(!rows.owners.contains_key(&5));
    assert_eq!(rows.len(), 1);
}

#[test]
fn bounded_cursor_seeks_exclusively_in_one_owner() {
    let mut rows = FiledStringRows::default();
    for name in ["c", "a", "b"] { rows.insert(key(name), 1, 4, slot()); }
    rows.insert(key("elsewhere"), 8, 8, slot());
    let page = |after, limit| rows.rows_after(4, after, limit)
        .map(|(key, _)| key.to_string()).collect::<Vec<_>>();
    assert_eq!(page(None, 2), ["a", "b"]);
    assert_eq!(page(Some("b"), 2), ["c"]);
    assert_eq!(page(Some("az"), 1), ["b"]);
    assert!(page(Some("z"), 5).is_empty());
    assert!(page(None, 0).is_empty());
    assert!(rows.rows_after(99, None, 1).next().is_none());
    assert!(rows.rows_after(8, Some("elsewhere"), 1).next().is_none());
    assert_eq!(rows.capture(4).count(), 3);
}

#[test]
fn same_owner_replacement_keeps_the_canonical_key_and_slot_position() {
    for second_row in [false, true] {
        let mut rows = FiledStringRows::default();
        let original = key("hot-row");
        let mut before = slot();
        // The packed size class stores 91 bytes as 92.
        before.set_logical_size(91);
        rows.insert(original.clone(), 1, 4, before);
        if second_row { rows.insert(key("peer"), 1, 4, slot()); }
        rows.insert(key("other-owner"), 8, 8, slot());
        let position = rows.get("hot-row", 1).unwrap() as *const ObjectSlot;
        let fresh_key = key("hot-row");
        assert!(!Arc::ptr_eq(&original, &fresh_key));
        let mut replacement = slot();
        replacement.set_logical_size(17);
        let retired = rows.insert(fresh_key, 1, 4, replacement).unwrap();
        assert_eq!(retired.logical_size(), Some(92));
        assert_eq!(rows.get("hot-row", 1).unwrap().logical_size(), Some(17));
        assert_eq!(rows.get("hot-row", 1).unwrap() as *const ObjectSlot, position);
        assert!(Arc::ptr_eq(&original, rows.get_key_value("hot-row", 1).unwrap().0));
        assert_eq!(rows.len(), if second_row { 3 } else { 2 });
        assert_eq!(rows.capture(4).count(), if second_row { 2 } else { 1 });
        assert_eq!(rows.exceptions.get("hot-row"), Some(&4));
        assert!(rows.get("other-owner", 8).is_some());
    }
}

#[test]
fn flat_mutable_iteration_has_unique_slots_and_exact_size() {
    let mut rows = FiledStringRows::default();
    for (name, filed) in [("b", 2), ("a", 2), ("c", 5)] {
        rows.insert(key(name), 1, filed, slot());
    }
    let mut iter: FiledRowsIterMut<'_> = (&mut rows).into_iter();
    assert_eq!(iter.len(), 3);
    // Retain simultaneous mutable borrows across next() and across owner boundaries.
    let (_, first) = iter.next().unwrap();
    let (_, second) = iter.next().unwrap();
    let (_, third) = iter.next().unwrap();
    assert_eq!(iter.len(), 0);
    assert!(iter.next().is_none());
    assert!(iter.next().is_none());
    first.file_ref(BlockLookupRef { routing_bucket: 1, block_ref_key: 1 });
    second.file_ref(BlockLookupRef { routing_bucket: 1, block_ref_key: 2 });
    third.file_ref(BlockLookupRef { routing_bucket: 1, block_ref_key: 3 });
    assert!(rows.values().all(|slot| slot.refs().is_some()));
    assert_eq!(rows.keys().map(|key| key.as_ref()).collect::<Vec<_>>(), ["a", "b", "c"]);
    assert_eq!(rows.iter_filed().map(|(filed, _, _)| filed).collect::<Vec<_>>(), [2, 2, 5]);
    for (_, _, slot) in rows.iter_filed_mut() { assert!(slot.take_refs().is_some()); }
    for slot in rows.values_mut() { assert!(slot.refs().is_none()); }
    let iter: FiledRowsIter<'_> = (&rows).into_iter();
    assert_eq!(iter.len(), 3);
    assert_eq!(rows.clone().len(), 3);
}

#[test]
fn consuming_export_import_moves_allocations_and_retains_filed_identity() {
    let payload = ObjectSlot::from(BTreeMap::from([(10, crate::block_store::ElementEntry::default())]));
    let pointer = payload.owned_elements().unwrap().as_ptr();
    let mut rows = FiledStringRows::default();
    rows.insert(key("a"), 1, 7, payload);
    rows.insert(key("b"), 1, 7, slot());
    let restored = FiledStringRows::try_from_rows(rows.into_rows(), |_| 2).unwrap();
    assert_eq!(restored.get("a", 2).unwrap().owned_elements().unwrap().as_ptr(), pointer);
    assert_eq!(restored.exceptions.get("a"), Some(&7));
    let mut owners = restored.into_owners();
    let (filed, owner) = owners.next().unwrap();
    assert_eq!(filed, 7);
    assert_eq!(owner.into_rows().count(), 2);
    assert!(owners.next().is_none());
    assert!(FiledStringRows::try_from_rows([(1, key("x"), slot()), (2, key("x"), slot())], |_| 3).is_err());
}

#[test]
fn retain_mutates_without_copying_and_cleans_locators_and_owners() {
    let mut rows = FiledStringRows::default();
    for (name, filed) in [("a", 4), ("b", 4), ("c", 4), ("d", 8)] {
        rows.insert(key(name), 1, filed, slot());
    }
    let canonical = rows.get_key_value("a", 1).unwrap().0.clone();
    let mut visits = 0;
    rows.retain(|key, slot| {
        visits += 1;
        slot.file_ref(BlockLookupRef { routing_bucket: 2, block_ref_key: 99 });
        key.as_ref() == "a"
    });
    assert_eq!(visits, 4);
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows.owners[&4], FiledStringOwner::One(..)));
    assert!(!rows.owners.contains_key(&8));
    assert_eq!(rows.exceptions.len(), 1);
    assert_eq!(rows.exceptions.get("a"), Some(&4));
    assert!(Arc::ptr_eq(&canonical, rows.get_key_value("a", 1).unwrap().0));
    assert!(rows.get("a", 1).unwrap().refs().is_some());
    rows.retain(|_, _| false);
    assert!(rows.is_empty());
    assert!(rows.owners.is_empty());
    assert!(rows.exceptions.is_empty());
}

#[test]
fn a_snapshot_shares_string_owner_rows_until_that_owner_changes() {
    let mut rows = FiledStringRows::default();
    for (name, owner) in [("a", 7), ("b", 7), ("c", 19), ("d", 19)] {
        rows.insert(key(name), owner, owner, slot());
    }
    let snapshot = rows.clone();
    let shared = |left: &FiledStringRows, right: &FiledStringRows, owner| {
        let FiledStringOwner::Many(left) = &left.owners[&owner] else { return false; };
        let FiledStringOwner::Many(right) = &right.owners[&owner] else { return false; };
        Arc::ptr_eq(left, right)
    };
    assert!(shared(&rows, &snapshot, 7));
    assert!(shared(&rows, &snapshot, 19));

    assert!(rows.remove("absent", 7).is_none());
    assert!(shared(&rows, &snapshot, 7));
    assert!(rows.remove("a", 7).is_some());
    assert!(rows.get("a", 7).is_none());
    assert!(snapshot.get("a", 7).is_some());
    assert_eq!(snapshot.capture(7).count(), 2);
    assert!(shared(&rows, &snapshot, 19));
    assert_eq!(rows.len(), 3);
    assert_eq!(snapshot.len(), 4);
}

#[test]
fn a_wal_retirement_walk_reuses_a_shared_absence_until_write() {
    let mut live = FiledStringRows::default();
    live.insert(key("a"), 7, 7, slot());
    live.insert(key("b"), 7, 7, slot());
    let mut emitted = 0;
    let mut emit = |_: &ModelKey, _: &crate::block_store::ElementEntry| emitted += 1;
    assert_eq!(live.visit_wal_slots(&mut emit), 2);
    let captured = live.clone();
    assert_eq!(captured.visit_wal_slots(&mut emit), 0);

    *live.get_mut("a", 7).unwrap() = slot();
    assert_eq!(live.visit_wal_slots(&mut emit), 2);
    assert_eq!(captured.visit_wal_slots(&mut emit), 0);
    assert_eq!(emitted, 0);
}

#[test]
fn exact_hot_bytes_follow_owner_writes_and_shared_snapshots() {
    let hot = |bytes| {
        let mut value = slot();
        value.set_address(&crate::block_store::ElementEntry::from_parts(
            crate::engine::HOT_BLOCK_SLAB_ID, 128, bytes, Some(0), Some(19),
        ));
        value
    };
    let mut live = FiledStringRows::default();
    live.insert(key("a"), 1, 7, hot(17));
    live.insert(key("b"), 7, 7, hot(65));
    live.insert(key("c"), 9, 9, hot(3));
    assert_eq!(live.hot_payload_bytes(), Some(85));
    let snapshot = live.clone();
    assert_eq!(snapshot.hot.get().unwrap().bytes, 85);
    *live.get_mut("a", 1).unwrap() = hot(100);
    assert_eq!(live.hot_payload_bytes(), Some(168));
    assert_eq!(snapshot.hot_payload_bytes(), Some(85));
    *live.get_mut("b", 7).unwrap() = slot();
    assert_eq!(live.hot_payload_bytes(), None);
    live.insert(key("b"), 7, 7, hot(5));
    assert_eq!(live.hot_payload_bytes(), Some(108));
    live.remove("b", 7).unwrap();
    assert_eq!(live.hot_payload_bytes(), Some(103));

    for i in 0..1024 {
        live.insert(key(&format!("k{i}")), 7, 7, hot(3));
    }
    assert_eq!(live.hot_payload_bytes(), Some(3175));
    let before = live.clone();
    for i in 0..512 {
        let name = format!("k{i}");
        *live.get_mut(&name, 7).unwrap() = hot(8);
        *live.get_mut(&name, 7).unwrap() = hot(9);
        live.insert(key(&format!("new{i}")), 7, 7, hot(11));
        live.remove(&format!("k{}", i + 512), 7).unwrap();
        assert_eq!(live.hot.get().unwrap().bytes, 3175 + 14 * (i as u128 + 1));
        assert_eq!(live.hot_payload_bytes(), Some(3175 + 14 * (i as u64 + 1)));
    }
    assert_eq!(before.hot_payload_bytes(), Some(3175));
    *live.get_mut("a", 1).unwrap() = hot(1);
    let pending = live.clone();
    *live.get_mut("k0", 7).unwrap() = hot(4);
    assert_eq!(pending.hot_payload_bytes(), Some(10244));
    assert_eq!(live.hot_payload_bytes(), Some(10239));
    for (_, name, value) in live.iter_filed_mut() {
        if name.as_ref() == "k0" { *value = hot(8); }
    }
    assert!(live.hot.get().is_none() && live.excluded.is_none());
    assert_eq!(live.hot_payload_bytes(), Some(10243));
}

#[test]
fn slot_changes_and_insertions_reset_wal_absence_after_budget_checks() {
    let mut rows = FiledStringRows::default();
    let hot = crate::block_store::ElementEntry::from_parts(
        crate::engine::HOT_BLOCK_SLAB_ID, 128, 101, Some(0), Some(19),
    );
    for name in ["a", "b"] {
        let mut value = slot();
        value.set_address(&hot);
        rows.insert(key(name), 7, 7, value);
    }
    assert_eq!(rows.hot_payload_bytes(), Some(202));
    *rows.get_mut("a", 7).unwrap() = slot();
    *rows.get_mut("b", 7).unwrap() = slot();
    assert!(!rows.has_wal_address());
    assert_eq!(rows.hot_payload_bytes(), None);
    rows.get_mut("b", 7).unwrap().set_address(&hot);
    assert!(rows.has_wal_address());
    rows.get_mut("a", 7).unwrap().set_address(&hot);
    assert_eq!(rows.hot_payload_bytes(), Some(202));
    rows.remove("a", 7).unwrap();
    *rows.get_mut("b", 7).unwrap() = slot();
    rows.insert(key("c"), 7, 7, slot());
    assert!(!rows.has_wal_address());
    let saved = rows.clone();
    rows.insert(key("d"), 7, 7, {
        let mut value = slot();
        value.set_address(&hot);
        value
    });
    assert!(rows.has_wal_address());
    assert!(!saved.has_wal_address());
}

#[test]
fn hot_budget_keeps_one_subtotal_across_singleton_owners_and_remaps() {
    let mut rows = FiledStringRows::default();
    let hot = |bytes| {
        let mut value = slot();
        value.set_address(&crate::block_store::ElementEntry::from_parts(
            crate::engine::HOT_BLOCK_SLAB_ID, 128, bytes, Some(0), Some(19),
        ));
        value
    };
    for i in 0..4096u32 {
        rows.insert(key(&format!("k{i}")), i, i, hot(3));
    }
    assert_eq!(rows.hot_payload_bytes(), Some(12288));
    for i in 0..4096u32 {
        let name = format!("k{i}");
        *rows.get_mut(&name, i).unwrap() = hot(4);
        assert_eq!(rows.hot.get().unwrap().bytes, 12285 + u128::from(i));
        assert_eq!(rows.hot_payload_bytes(), Some(12289 + u64::from(i)));
    }
    rows.reroute("k4095", 4095, 2).unwrap();
    let snapshot = rows.clone();
    rows.remap("k4095", 2, key("moved"), 8, 0).unwrap();
    *rows.get_mut("moved", 8).unwrap() = slot();
    assert_eq!(rows.hot_payload_bytes(), None);
    assert!(rows.remove("absent", 0).is_none());
    assert_eq!(rows.hot.get().unwrap().unknown, 1);
    rows.remove("moved", 8).unwrap();
    assert_eq!(rows.hot.get().unwrap().unknown, 0);
    assert_eq!(rows.hot_payload_bytes(), Some(16380));
    assert_eq!(snapshot.hot_payload_bytes(), Some(16384));
    *rows.values_mut().next().unwrap() = hot(5);
    assert!(rows.hot.get().is_none());
    assert_eq!(rows.hot_payload_bytes(), Some(16381));
    rows.retain(|name, _| name.as_ref() != "k0");
    assert!(rows.hot.get().is_none());
    assert_eq!(rows.hot_payload_bytes(), Some(16376));
}

#[test]
fn sparse_cold_budget_tracks_remaps_and_refuses_incomplete_windows() {
    let cold = |i: u32| {
        let mut value = slot();
        value.set_address(&crate::block_store::ElementEntry::from_parts(
            7, u64::from(i) * 128, 64, Some(0), Some(19),
        ));
        value
    };
    let mut rows = FiledStringRows::default();
    for i in 0..16 {
        rows.insert(key(&format!("k{i}")), i, i, cold(i));
    }
    assert_eq!(rows.budget_parts().unwrap().1.len(), 16);
    let snapshot = rows.clone();
    rows.insert(key("spill"), 42, 42, cold(42));
    assert!(rows.budget_parts().is_none());
    rows.remove("k0", 0).unwrap();
    let retained = rows.hot.get().unwrap().cold.get().unwrap().as_ptr();
    let addresses = rows.budget_parts().unwrap().1;
    assert_eq!(addresses.len(), 16);
    assert!(addresses.iter().any(|a| a.offset() == 42 * 128));
    assert_eq!(rows.hot.get().unwrap().cold.get().unwrap().as_ptr(), retained);
    rows.remove("spill", 42).unwrap();
    assert_eq!(rows.budget_parts().unwrap().1.len(), 15);
    rows.remap("k1", 1, key("moved"), 17, 2).unwrap();
    *rows.get_mut("moved", 17).unwrap() = cold(90);
    let (hot, addresses) = rows.budget_parts().unwrap();
    assert_eq!((hot, addresses.len()), (0, 15));
    assert!(addresses.iter().any(|a| a.offset() == 90 * 128));
    assert!(!addresses.iter().any(|a| a.offset() == 128));
    assert_eq!(snapshot.budget_parts().unwrap().1.len(), 16);

    for i in 100..140 {
        rows.insert(key(&format!("spill-{i}")), i, i, cold(i));
    }
    assert!(rows.budget_parts().is_none());
    assert!(rows.hot.get().unwrap().cold.get().is_none());
    for i in 100..139 {
        rows.remove(&format!("spill-{i}"), i).unwrap();
    }
    *rows.get_mut("moved", 17).unwrap() = cold(91);
    assert!(rows.hot.get().unwrap().cold.get().is_none());
    let restored = rows.budget_parts().unwrap().1;
    let mut offsets: Vec<_> = restored.iter().map(|a| a.offset() / 128).collect();
    offsets.sort_unstable();
    assert_eq!(offsets, (2..16u64).chain([91, 139]).collect::<Vec<_>>());
    assert_eq!(rows.hot.get().unwrap().cold.get().unwrap().len(), 15);
    rows.remove("spill-139", 139).unwrap();
    assert_eq!(rows.budget_parts().unwrap().1.len(), 15);
    assert_eq!(rows.hot.get().unwrap().cold.get().unwrap().len(), 15);
}
