// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A block store opened with `slab_log` keeps the legacy writer's slabs in durable logs.
//!
//! The mode covers a store with no slab files and the legacy writer's append, sync, roll and
//! read-by-address. Everything that reads a slab as one byte string says it is not available yet.

use super::*;

fn log_options() -> BlockStoreOptions {
    BlockStoreOptions { slab_log: true, compression_enabled: false, ..BlockStoreOptions::default() }
}

fn payload(i: usize) -> Vec<u8> {
    (0..50 + (i % 7) * 900).map(|b| (b as u8).wrapping_mul(7).wrapping_add(i as u8)).collect()
}

/// Append `range` of payloads, one block each, and answer each address with its bytes.
fn append_range(store: &BlockStore, range: std::ops::Range<usize>) -> Vec<(ElementEntry, Vec<u8>)> {
    range
        .map(|i| {
            let bytes = payload(i);
            let address = store.append_block_of_object(&bytes, Some(i as u64), None, 0).unwrap();
            (address, bytes)
        })
        .collect()
}

#[test]
fn a_store_in_slab_log_mode_appends_rolls_syncs_reopens_and_reads_every_address() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let mut written = Vec::new();
    {
        let store = BlockStore::with_options(&root, log_options());
        written.extend(append_range(&store, 0..30));
        store.sync_durable().unwrap();
        store.roll_slab().unwrap();
        written.extend(append_range(&store, 30..50));
        store.sync_durable().unwrap();
        for (address, bytes) in &written {
            assert_eq!(&store.read(address).unwrap(), bytes, "before the reopen: {address:?}");
        }
    }
    let slabs: std::collections::BTreeSet<u64> = written.iter().map(|(address, _)| address.block_slab_id()).collect();
    assert!(slabs.len() >= 3, "DENOMINATOR: the target and the roll made several slabs: {slabs:?}");
    assert!(
        slab_ids_at(&root).unwrap_or_default().is_empty(),
        "no slab file exists: the slabs are logs"
    );
    let reopened = BlockStore::with_options(&root, log_options());
    for (address, bytes) in &written {
        assert_eq!(&reopened.read(address).unwrap(), bytes, "after the reopen: {address:?}");
    }
}

#[test]
fn an_address_is_the_id_the_log_answered_not_the_previous_offset_plus_length() {
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    let written = append_range(&store, 0..12);
    store.sync_durable().unwrap();
    let mut jumps = 0;
    for pair in written.windows(2) {
        let (before, after) = (&pair[0].0, &pair[1].0);
        assert_eq!(before.block_slab_id(), after.block_slab_id(), "DENOMINATOR: one slab");
        assert!(after.offset() > before.offset(), "ids increase");
        if after.offset() != before.offset() + before.length() {
            jumps += 1;
        }
    }
    assert!(jumps > 0, "the log's framing and footers make ids that are not contiguous offsets");
}

#[test]
fn what_reads_a_slab_as_one_byte_string_refuses_in_slab_log_mode() {
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), log_options());
    append_range(&store, 0..3);
    store.sync_durable().unwrap();
    for refused in [
        store.read_slab(0).map(|_| ()),
        store.read_logical_range(0, 0, 10).map(|_| ()),
        store.slab_block_counts().map(|_| ()),
        store.install_slab(9, b"a slab file").map(|_| ()),
    ] {
        let error = refused.expect_err("a slab log does not answer from a slab file that is not there");
        assert!(error.to_string().contains("durable logs"), "{error}");
    }
}

#[test]
fn a_store_that_already_has_slab_files_refuses_the_slab_log_mode() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let address = {
        let files = BlockStore::with_options(&root, BlockStoreOptions { compression_enabled: false, ..BlockStoreOptions::default() });
        let address = files.append(b"a block in a slab file").unwrap();
        files.sync_durable().unwrap();
        address
    };
    assert!(!slab_ids_at(&root).unwrap_or_default().is_empty(), "DENOMINATOR: the store has a slab file");
    let mixed = BlockStore::with_options(&root, log_options());
    assert!(
        mixed.read(&address).is_err(),
        "files and logs are never mixed: the open is refused, not served from either"
    );
}

#[test]
fn the_default_options_keep_slabs_in_files_and_serialise_exactly_as_before() {
    let defaults = BlockStoreOptions::default();
    assert!(!defaults.slab_log);
    let json = serde_json::to_string(&defaults).unwrap();
    assert!(!json.contains("slab_log"), "a store that does not use the mode serialises as it always did: {json}");
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::with_options(dir.path().join("store"), defaults);
    let address = store.append(b"a block").unwrap();
    store.sync_durable().unwrap();
    assert!(!slab_ids_at(&dir.path().join("store")).unwrap_or_default().is_empty(), "the default store writes a slab file");
    assert_eq!(store.read(&address).unwrap(), b"a block");
}

#[test]
fn a_healthy_store_reports_no_fenced_shard_log_in_either_mode() {
    let dir = tempfile::tempdir().unwrap();
    let files = BlockStore::with_options(&dir.path().join("files"), BlockStoreOptions::default());
    assert!(!files.shard_log_is_fenced(0), "a store whose slabs are files has no fenced log");
    let logs = BlockStore::with_options(&dir.path().join("logs"), log_options());
    assert!(!logs.shard_log_is_fenced(0), "a log store with no writer yet");
    append_range(&logs, 0..5);
    logs.sync_durable().unwrap();
    assert!(!logs.shard_log_is_fenced(0), "a log store with an open writer that still holds its fence");
    assert!(!logs.shard_log_is_fenced(7), "the shard argument does not make a healthy store fenced");
}

fn states_of(store: &BlockStore) -> Vec<(u64, BlockStoreSlabState)> {
    let states = store.catalog().slabs.iter().map(|(id, slab)| (*id, slab.state)).collect();
    states
}

/// Several rolled slabs written and synced, the store closed: the addresses written and the last slab.
fn written_over_several_slabs(root: &std::path::Path) -> (Vec<(ElementEntry, Vec<u8>)>, u64, Vec<(u64, BlockStoreSlabState)>) {
    let store = BlockStore::with_options(root, log_options());
    let written = append_range(&store, 0..40);
    store.sync_durable().unwrap();
    let last = written.iter().map(|(address, _)| address.block_slab_id()).max().unwrap();
    (written, last, states_of(&store))
}

#[test]
fn a_reopened_log_store_resumes_the_slab_it_was_writing() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let (written, last, before) = written_over_several_slabs(&root);
    assert!(last >= 2, "DENOMINATOR: the target rolled several slabs, so slab 0 is not where the writer stopped: {last}");
    let reopened = BlockStore::with_options(&root, log_options());
    assert_eq!(states_of(&reopened), before, "the open changes no slab's state");
    let more = append_range(&reopened, 40..50);
    reopened.sync_durable().unwrap();
    for (address, _) in &more {
        assert!(address.block_slab_id() >= last, "a write after the reopen lands in the slab that was being written or a later one: {address:?}");
    }
    for (address, bytes) in written.iter().chain(more.iter()) {
        assert_eq!(&reopened.read(address).unwrap(), bytes, "{address:?}");
    }
}

#[test]
fn a_reopened_log_store_resumes_the_slab_it_was_writing_goes_red_under_its_plant() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let (_written, last, before) = written_over_several_slabs(&root);
    assert!(last >= 2, "DENOMINATOR: {last}");
    super::PLANT_SLAB_LOG_CURSOR_STAYS_AT_THE_FILE_GUESS.store(true, std::sync::atomic::Ordering::SeqCst);
    let reopened = BlockStore::with_options(&root, log_options());
    super::PLANT_SLAB_LOG_CURSOR_STAYS_AT_THE_FILE_GUESS.store(false, std::sync::atomic::Ordering::SeqCst);
    let after = states_of(&reopened);
    let more = append_range(&reopened, 40..50);
    assert_ne!(after, before, "under the plant the open seals the slab that was being written");
    assert!(more[0].0.block_slab_id() < last, "under the plant the write lands below slab {last}: {:?}", more[0].0);
}

#[test]
fn a_reopened_log_store_keeps_every_slab_row_goes_red_when_the_open_reconciles_against_files() {
    let _target = crate::storage_config::slab_target_scope_for_test(8 * 1024);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("store");
    let (_written, last, before) = written_over_several_slabs(&root);
    assert!(last >= 2, "DENOMINATOR: {last}");
    super::PLANT_SLAB_LOG_OPEN_RECONCILES_AGAINST_FILES.store(true, std::sync::atomic::Ordering::SeqCst);
    let reopened = BlockStore::with_options(&root, log_options());
    super::PLANT_SLAB_LOG_OPEN_RECONCILES_AGAINST_FILES.store(false, std::sync::atomic::Ordering::SeqCst);
    let after = states_of(&reopened);
    assert_ne!(after, before, "under the plant the open gives up the rows of slabs that have no file");
    assert!(
        after.iter().filter(|(_, state)| *state == BlockStoreSlabState::Purged).count() >= 2,
        "under the plant the rolled slabs read as purged: {after:?}"
    );
}

#[test]
fn the_cursor_of_a_log_store_is_the_last_active_slab_else_one_past_every_row() {
    use BlockStoreSlabState::{Active, DelayedDestroy, Purged, Sealed};
    assert_eq!(slab_log_cursor_of(&[]), None, "an empty catalog keeps the guess");
    assert_eq!(slab_log_cursor_of(&[(0, None, Sealed), (1, None, Sealed)]), Some(2), "all sealed: one past the last");
    assert_eq!(slab_log_cursor_of(&[(0, None, Sealed), (1, None, Sealed), (2, None, Active)]), Some(2), "the last active slab");
    assert_eq!(
        slab_log_cursor_of(&[(0, None, DelayedDestroy), (1, None, Sealed), (2, None, Active)]),
        Some(2),
        "set-aside slabs below the active one change nothing"
    );
    assert_eq!(
        slab_log_cursor_of(&[(0, None, Sealed), (3, None, DelayedDestroy)]),
        Some(4),
        "a set-aside slab is never the cursor; the cursor is past it"
    );
    assert_eq!(slab_log_cursor_of(&[(0, None, Sealed), (3, None, Purged)]), Some(4), "nor is a purged one");
    assert_eq!(slab_log_cursor_of(&[(5, Some(1), Active), (1, None, Active)]), Some(1), "an owned writer's slab does not count");
}
