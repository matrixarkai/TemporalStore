// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Collection, quarantine, restore and purge of slabs kept in durable logs.
//!
//! The plants are process-wide switches, so each test that arms one disarms it before it asserts.

use super::plants::{PLANT_PURGE_IGNORES_AGE, PLANT_PURGE_SKIPS_THE_LIVE_RECHECK};
use super::*;
use std::sync::atomic::Ordering;

fn log_options() -> BlockStoreOptions {
    BlockStoreOptions { slab_log: true, compression_enabled: false, ..BlockStoreOptions::default() }
}

fn payload(i: usize) -> Vec<u8> {
    (0..50 + (i % 7) * 900).map(|b| (b as u8).wrapping_mul(7).wrapping_add(i as u8)).collect()
}

fn append_range(store: &BlockStore, range: std::ops::Range<usize>) -> Vec<(ElementEntry, Vec<u8>)> {
    range
        .map(|i| {
            let bytes = payload(i);
            let address = store.append_block_of_object(&bytes, Some(i as u64), None, 0).unwrap();
            (address, bytes)
        })
        .collect()
}

fn state_of(store: &BlockStore, id: u64) -> BlockStoreSlabState {
    let state = store.catalog().slabs.get(&id).unwrap().state;
    state
}

/// A store with several rolled slabs and a writer slab: the addresses written, the writer slab's id
/// and the ids of the slabs below it.
fn filled(store: &BlockStore) -> (Vec<(ElementEntry, Vec<u8>)>, u64, BTreeSet<u64>) {
    let written = append_range(store, 0..40);
    store.sync_durable().unwrap();
    let current = written.last().unwrap().0.block_slab_id();
    let older: BTreeSet<u64> =
        written.iter().map(|(address, _)| address.block_slab_id()).filter(|id| *id < current).collect();
    assert!(older.len() >= 2, "DENOMINATOR: the target made several rolled slabs: {older:?}");
    (written, current, older)
}

fn readable(store: &BlockStore, written: &[(ElementEntry, Vec<u8>)], slabs: &BTreeSet<u64>) -> bool {
    written
        .iter()
        .filter(|(address, _)| slabs.contains(&address.block_slab_id()))
        .all(|(address, bytes)| store.read(address).map(|read| &read == bytes).unwrap_or(false))
}

fn unreadable(store: &BlockStore, written: &[(ElementEntry, Vec<u8>)], slabs: &BTreeSet<u64>) -> bool {
    written
        .iter()
        .filter(|(address, _)| slabs.contains(&address.block_slab_id()))
        .all(|(address, _)| store.read(address).is_err())
}

fn set_aside(store: &BlockStore, current: u64, older: &BTreeSet<u64>) {
    let report = store.gc_slabs_before_with_live_refs_delayed_destroy(current, std::iter::empty()).unwrap();
    assert_eq!(report.delayed_destroy_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), *older);
}

#[test]
fn a_collection_in_a_log_store_sets_old_slabs_aside_by_state_and_keeps_their_logs() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, older) = filled(&store);
    let report = store.gc_slabs_before_with_live_refs_delayed_destroy(current, std::iter::empty()).unwrap();
    assert_eq!(report.removed_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), older);
    assert_eq!(report.delayed_destroy_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), older);
    for id in &older {
        assert_eq!(state_of(&store, *id), BlockStoreSlabState::DelayedDestroy, "slab {id}");
    }
    assert_ne!(state_of(&store, current), BlockStoreSlabState::DelayedDestroy, "the writer slab is not set aside");
    assert!(readable(&store, &written, &older), "a set-aside slab's log is kept until the purge");
    assert_eq!(store.quarantined_slab_ids_for_owner(0).into_iter().collect::<BTreeSet<_>>(), older);
    assert!(store.has_quarantined_slab_for_owner(0));
}

#[test]
fn a_purge_in_a_log_store_waits_for_the_age_and_then_gives_up_the_logs() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, older) = filled(&store);
    set_aside(&store, current, &older);
    let young = store.purge_delayed_destroy_slabs_older_than(3_600_000).unwrap();
    assert!(young.purged_block_slab_ids.is_empty(), "nothing has waited an hour: {young:?}");
    assert_eq!(young.retained_too_young_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), older);
    assert!(readable(&store, &written, &older), "a slab that is too young keeps its log");
    let report = store.purge_delayed_destroy_slabs_older_than(0).unwrap();
    assert_eq!(report.purged_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), older);
    for id in &older {
        assert_eq!(state_of(&store, *id), BlockStoreSlabState::Purged, "slab {id}");
    }
    assert!(unreadable(&store, &written, &older), "a purged slab's log is gone");
    assert!(readable(&store, &written, &BTreeSet::from([current])), "the writer slab is untouched");
}

#[test]
fn a_purge_in_a_log_store_waits_for_the_age_and_then_gives_up_the_logs_goes_red_under_its_plant() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, older) = filled(&store);
    set_aside(&store, current, &older);
    PLANT_PURGE_IGNORES_AGE.store(true, Ordering::SeqCst);
    let report = store.purge_delayed_destroy_slabs_older_than(3_600_000);
    PLANT_PURGE_IGNORES_AGE.store(false, Ordering::SeqCst);
    let report = report.unwrap();
    assert_eq!(
        report.purged_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(),
        older,
        "with the age ignored a slab that has not waited is destroyed"
    );
    assert!(unreadable(&store, &written, &older));
}

#[test]
fn a_purge_in_a_log_store_gives_back_a_slab_the_live_set_names() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, older) = filled(&store);
    set_aside(&store, current, &older);
    let live = *older.iter().next().unwrap();
    let report = store.purge_delayed_destroy_slabs_checked(0, [live]).unwrap();
    assert_eq!(report.restored_block_slab_ids, vec![live], "the slab the live set names is restored");
    assert_eq!(state_of(&store, live), BlockStoreSlabState::Sealed);
    let others: BTreeSet<u64> = older.iter().copied().filter(|id| *id != live).collect();
    assert_eq!(report.purged_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), others);
    assert!(readable(&store, &written, &BTreeSet::from([live])), "a restored slab reads again");
    assert!(unreadable(&store, &written, &others));
}

#[test]
fn a_purge_in_a_log_store_gives_back_a_slab_the_live_set_names_goes_red_under_its_plant() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, older) = filled(&store);
    set_aside(&store, current, &older);
    let live = *older.iter().next().unwrap();
    PLANT_PURGE_SKIPS_THE_LIVE_RECHECK.store(true, Ordering::SeqCst);
    let report = store.purge_delayed_destroy_slabs_checked(0, [live]);
    PLANT_PURGE_SKIPS_THE_LIVE_RECHECK.store(false, Ordering::SeqCst);
    let report = report.unwrap();
    assert!(
        report.purged_block_slab_ids.contains(&live),
        "without the re-check a slab the live set names is destroyed: {report:?}"
    );
    assert!(unreadable(&store, &written, &BTreeSet::from([live])));
}

#[test]
fn a_set_aside_slab_stays_set_aside_across_a_reopen_and_is_then_purged() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let (written, current, older) = {
        let store = BlockStore::with_options(&root, log_options());
        let filled = filled(&store);
        set_aside(&store, filled.1, &filled.2);
        filled
    };
    let reopened = BlockStore::with_options(&root, log_options());
    for id in &older {
        assert_eq!(state_of(&reopened, *id), BlockStoreSlabState::DelayedDestroy, "slab {id} after the reopen");
    }
    assert!(readable(&reopened, &written, &older), "the logs are still there after the reopen");
    assert!(readable(&reopened, &written, &BTreeSet::from([current])));
    let report = reopened.purge_delayed_destroy_slabs_older_than(0).unwrap();
    assert_eq!(report.purged_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), older);
    assert!(unreadable(&reopened, &written, &older));
}

#[test]
fn an_immediate_collection_in_a_log_store_gives_up_the_logs_at_once() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, older) = filled(&store);
    let report = store.gc_slabs_before_with_live_refs(current, std::iter::empty()).unwrap();
    assert_eq!(report.removed_block_slab_ids.iter().copied().collect::<BTreeSet<_>>(), older);
    assert!(report.delayed_destroy_block_slab_ids.is_empty());
    for id in &older {
        assert_eq!(state_of(&store, *id), BlockStoreSlabState::Purged, "slab {id}");
    }
    assert!(unreadable(&store, &written, &older));
    assert!(readable(&store, &written, &BTreeSet::from([current])));
}

#[test]
fn the_writer_slab_is_never_set_aside_and_appends_continue_after_a_round() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let (written, current, _older) = filled(&store);
    let report = store
        .gc_slabs_before_with_live_refs_delayed_destroy(current.saturating_add(10), std::iter::empty())
        .unwrap();
    assert!(report.retained_current_block_slab_ids.contains(&current), "{report:?}");
    assert!(!report.removed_block_slab_ids.contains(&current));
    let more = append_range(&store, 40..46);
    store.sync_durable().unwrap();
    for (address, bytes) in more.iter().chain(written.iter().filter(|(a, _)| a.block_slab_id() == current)) {
        if !report.removed_block_slab_ids.contains(&address.block_slab_id()) {
            assert_eq!(&store.read(address).unwrap(), bytes);
        }
    }
}
