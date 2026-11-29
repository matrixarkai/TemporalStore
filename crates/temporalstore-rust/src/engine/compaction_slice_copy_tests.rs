// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A COMPACTION SLICE COPIES ITS BLOCKS WITH THE SHARD GUARD RELEASED.
//!
//! A slice chooses its keys and notes where their blocks are under the shard guard, copies the
//! blocks with the guard released, and installs each new address under the guard only where the
//! element still holds the address it copied. These tests park a slice between choosing and copying
//! (`set_slice_copy_for_test`) and write from another thread meanwhile:
//!
//! * a write to a key the slice did not choose must complete while the slice is parked, so the
//!   copy cannot be holding the guard;
//! * every seeded key is overwritten while the slice is parked, so every key that slice chose
//!   changes under its copy. Every new value must survive the pass and a restart, the slice must
//!   report rejected moves, and the live tally must agree with the index (a rejected copy is dead
//!   bytes, never counted live);
//! * the control switches the install check off on the slicing thread. The same writes must then be
//!   lost, which proves the second test is able to see a lost write;
//! * a hash whose fields are separate blocks has ONE field rewritten while the slice is parked. The
//!   round installs an object's moves all or nothing, so none of that hash's other fields may move:
//!   the hash is never left half on its old blocks and half on its new ones. Its control turns the
//!   per-object rule off and must see the hash left half moved.

use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc;
use std::time::Duration;

const KEYS: usize = 400;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: String::new(),
            })
            .status
            .ok
    );
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: Config {
                    version: 2,
                    async_storage: false,
                    ..Config::default()
                },
            })
            .ok
    );
    engine
}

fn value_of(i: usize, generation: u8) -> Vec<u8> {
    vec![(i as u8).wrapping_add(generation); 96]
}

/// Strings on a slab that is then rolled, so every seeded key has a block on a drain slab.
fn seed(engine: &TemporalEngine) -> (BTreeMap<String, Vec<u8>>, BTreeSet<u64>) {
    let mut expected = BTreeMap::new();
    let mut commands = Vec::new();
    for i in 0..KEYS {
        commands.push(Command::StringSet {
            key: format!("key-{i}"),
            value: value_of(i, 0),
        });
        expected.insert(format!("key-{i}"), value_of(i, 0));
    }
    assert!(
        engine
            .batch_execute(BatchExecuteRequest {
                shard_id: 1,
                commands
            })
            .status
            .ok
    );
    engine.block_store.roll_slab_for_shard(1).unwrap();
    let newest = *engine.block_store.slab_ids().unwrap().iter().max().unwrap();
    let drain = engine
        .block_store
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|slab| *slab != newest)
        .collect();
    (expected, drain)
}

fn read(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet {
            key: key.to_string(),
        },
    });
    assert!(response.status.ok);
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("unexpected response {other:?}"),
    }
}

/// Keys whose value is not the expected one.
fn wrong_keys(engine: &TemporalEngine, expected: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
    expected
        .iter()
        .filter(|(key, value)| read(engine, key).as_ref() != Some(*value))
        .map(|(key, _)| key.clone())
        .collect()
}

fn assert_tally_agrees(engine: &TemporalEngine, when: &str) {
    engine.shards.with_state_mut(1, |owner_state| {
        let drift = reconcile_block_slab_live(owner_state.unwrap());
        assert_eq!(
            drift.drifted_slabs, 0,
            "{when}: the live tally disagrees with the index: {drift:?}"
        );
    });
}

/// Runs `writes` on a helper thread and waits for it, so a write that blocks fails the test
/// instead of hanging it. Returns whether the writes finished in time.
fn timed_writes(engine: &TemporalEngine, writes: Vec<(String, Vec<u8>)>) -> bool {
    let (done, finished) = mpsc::channel();
    let writer = engine.clone();
    let handle = std::thread::spawn(move || {
        for (key, value) in writes {
            let response = writer.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringSet { key, value },
            });
            assert!(response.status.ok, "{:?}", response.status);
        }
        let _ = done.send(());
    });
    let in_time = finished.recv_timeout(Duration::from_secs(60)).is_ok();
    if in_time {
        // No clone of the engine may outlive the test's own, which a restart reopens.
        handle.join().expect("the writer thread panicked");
    }
    in_time
}

/// Run a sliced pass on another thread, parked inside its FIRST slice between choosing its keys
/// and copying their blocks. `while_parked` runs on this thread meanwhile. Returns the pass result
/// and the moves the slicing thread rejected.
fn pass_with_a_parked_slice(
    engine: &TemporalEngine,
    drain: BTreeSet<u64>,
    install_check: bool,
    while_parked: impl FnOnce(),
) -> (Result<(), Status>, usize) {
    pass_with_a_parked_slice_installing(engine, drain, install_check, true, while_parked)
}

fn pass_with_a_parked_slice_installing(
    engine: &TemporalEngine,
    drain: BTreeSet<u64>,
    install_check: bool,
    per_object: bool,
    while_parked: impl FnOnce(),
) -> (Result<(), Status>, usize) {
    let (parked_tx, parked_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let slicer = engine.clone();
    let handle = std::thread::spawn(move || {
        super::compaction_slices::INSTALL_CHECK.with(|check| check.set(install_check));
        super::compaction_slices::INSTALL_PER_OBJECT.with(|rule| rule.set(per_object));
        super::compaction_slices::REJECTED_MOVES.with(|count| count.set(0));
        let mut first = true;
        super::compaction_slices::set_slice_copy_for_test(Some(Box::new(move |_engine| {
            if std::mem::take(&mut first) {
                let _ = parked_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(120));
            }
        })));
        let result = slicer
            .compact_shard_blocks_draining_sliced(1, drain, 32)
            .map(|_| ());
        super::compaction_slices::set_slice_copy_for_test(None);
        super::compaction_slices::INSTALL_CHECK.with(|check| check.set(true));
        super::compaction_slices::INSTALL_PER_OBJECT.with(|rule| rule.set(true));
        (
            result,
            super::compaction_slices::REJECTED_MOVES.with(|count| count.get()),
        )
    });
    let parked = parked_rx.recv_timeout(Duration::from_secs(60)).is_ok();
    if parked {
        while_parked();
    }
    let _ = release_tx.send(());
    let outcome = handle.join().expect("the slicing thread panicked");
    assert!(parked, "the pass never reached the copy step of a slice");
    outcome
}

#[test]
fn a_write_to_another_key_completes_while_a_slice_copies_its_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (mut expected, drain) = seed(&engine);
    let mut finished_in_time = false;
    let (result, _) = pass_with_a_parked_slice(&engine, drain.clone(), true, || {
        finished_in_time = timed_writes(&engine, vec![("late-key".to_string(), vec![7u8; 96])]);
    });
    assert!(
        finished_in_time,
        "a write waited for a slice that was copying its blocks"
    );
    result.expect("the pass failed");
    expected.insert("late-key".to_string(), vec![7u8; 96]);
    assert_eq!(wrong_keys(&engine, &expected), Vec::<String>::new());
    assert_tally_agrees(&engine, "after the pass");
    let still_on_drain = engine.shards.with_state_mut(1, |owner_state| {
        collect_live_block_entries(owner_state.as_deref().unwrap())
            .into_iter()
            .filter(|entry| drain.contains(&entry.address.block_slab_id()))
            .count()
    });
    assert_eq!(still_on_drain, 0, "blocks were left on the drained slabs");
}

/// Overwrite every seeded key while the first slice is parked; returns the expected values.
fn overwrite_all_while_parked(
    engine: &TemporalEngine,
    drain: BTreeSet<u64>,
    install_check: bool,
) -> (BTreeMap<String, Vec<u8>>, Result<(), Status>, usize) {
    let expected: BTreeMap<String, Vec<u8>> = (0..KEYS)
        .map(|i| (format!("key-{i}"), value_of(i, 9)))
        .collect();
    let writes = expected
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let mut finished_in_time = false;
    let (result, rejected) = pass_with_a_parked_slice(engine, drain, install_check, || {
        finished_in_time = timed_writes(engine, writes);
    });
    assert!(
        finished_in_time,
        "the overwrites waited for a slice that was copying its blocks"
    );
    (expected, result, rejected)
}

#[test]
fn a_key_overwritten_while_its_slice_copies_keeps_the_new_value() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_, drain) = seed(&engine);
    let (expected, result, rejected) = overwrite_all_while_parked(&engine, drain, true);
    result.expect("the pass failed");
    assert!(
        rejected > 0,
        "no copied move was rejected, so the overwrites never raced a copy"
    );
    assert_eq!(
        wrong_keys(&engine, &expected),
        Vec::<String>::new(),
        "a write made during the copy was lost"
    );
    assert_tally_agrees(&engine, "after the pass");
    drop(engine);
    let restarted = open(dir.path());
    assert_eq!(
        wrong_keys(&restarted, &expected),
        Vec::<String>::new(),
        "a write made during the copy was lost across a restart"
    );
}

#[test]
fn without_the_install_check_a_write_made_during_the_copy_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_, drain) = seed(&engine);
    let (expected, _result, rejected) = overwrite_all_while_parked(&engine, drain, false);
    assert_eq!(rejected, 0, "with the check off nothing is rejected");
    // CONTROL: installing a copy over a newer write loses that write. If nothing is lost here, the
    // test above could not have seen a lost write either.
    assert!(
        !wrong_keys(&engine, &expected).is_empty(),
        "with the install check off no write was lost, so the overwrite test proves nothing"
    );
}

const FIELDS: usize = 12;

/// One hash whose fields are written one command each, so each field is its own block, on a slab
/// that is then rolled. Returns the drain slabs.
fn seed_hash(engine: &TemporalEngine) -> BTreeSet<u64> {
    for i in 0..FIELDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::HashSet {
                key: "catalog".into(),
                field: format!("f-{i}"),
                value: vec![i as u8; 64],
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    engine.block_store.roll_slab_for_shard(1).unwrap();
    let newest = *engine.block_store.slab_ids().unwrap().iter().max().unwrap();
    engine
        .block_store
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|slab| *slab != newest)
        .collect()
}

fn hash_field(engine: &TemporalEngine, field: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashGet {
            key: "catalog".into(),
            field: field.to_string(),
        },
    });
    assert!(response.status.ok);
    match response.response {
        CommandResponse::Bytes { value } => value,
        other => panic!("unexpected response {other:?}"),
    }
}

/// The fields of the hash other than `except` whose block is no longer on a drain slab.
fn moved_fields(engine: &TemporalEngine, drain: &BTreeSet<u64>, except: &str) -> Vec<String> {
    let keys: std::collections::HashSet<crate::engine::state::ModelKey> =
        [std::sync::Arc::<str>::from("catalog")]
            .into_iter()
            .collect();
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        let mut moved = Vec::new();
        let _ =
            shard
                .bucket_index
                .hashes
                .try_visit_element_values_mut(Some(&keys), |_, mut fields| {
                    for (field, address) in fields.iter_mut() {
                        let field = field.to_string();
                        if field != except && !drain.contains(&address.block_slab_id()) {
                            moved.push(field);
                        }
                    }
                    Ok::<(), Status>(())
                });
        moved
    })
}

fn rewrite_one_field_while_parked(
    per_object: bool,
) -> (TemporalEngine, tempfile::TempDir, BTreeSet<u64>, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let drain = seed_hash(&engine);
    let mut finished_in_time = false;
    let (result, rejected) =
        pass_with_a_parked_slice_installing(&engine, drain.clone(), true, per_object, || {
            let (done, finished) = mpsc::channel();
            let writer = engine.clone();
            let handle = std::thread::spawn(move || {
                let response = writer.execute(ExecuteRequest {
                    shard_id: 1,
                    command: Command::HashSet {
                        key: "catalog".into(),
                        field: "f-3".into(),
                        value: vec![99u8; 64],
                    },
                });
                assert!(response.status.ok, "{:?}", response.status);
                let _ = done.send(());
            });
            finished_in_time = finished.recv_timeout(Duration::from_secs(60)).is_ok();
            if finished_in_time {
                handle.join().expect("the writer thread panicked");
            }
        });
    assert!(
        finished_in_time,
        "a field write waited for a slice that was copying its blocks"
    );
    result.expect("the pass failed");
    (engine, dir, drain, rejected)
}

#[test]
fn a_container_with_one_element_rewritten_during_the_copy_is_not_half_moved() {
    let (engine, _dir, drain, rejected) = rewrite_one_field_while_parked(true);
    assert_eq!(
        hash_field(&engine, "f-3"),
        Some(vec![99u8; 64]),
        "the rewrite was lost"
    );
    for i in (0..FIELDS).filter(|i| *i != 3) {
        assert_eq!(
            hash_field(&engine, &format!("f-{i}")),
            Some(vec![i as u8; 64]),
            "field f-{i}"
        );
    }
    assert_eq!(
        moved_fields(&engine, &drain, "f-3"),
        Vec::<String>::new(),
        "the hash was left half moved: a round installed some of its moves after one of its blocks changed"
    );
    assert!(
        rejected >= FIELDS - 1,
        "only {rejected} moves were rejected"
    );
    assert_tally_agrees(&engine, "after the pass");
}

#[test]
fn without_the_per_object_rule_a_container_is_left_half_moved() {
    let (engine, _dir, drain, _) = rewrite_one_field_while_parked(false);
    // CONTROL: installing per block moves the fields that did not change and leaves the rewritten
    // one where the writer put it. If nothing moved here, the test above could not see a half move.
    assert!(
        !moved_fields(&engine, &drain, "f-3").is_empty(),
        "with the per-object rule off no field moved, so the per-object test proves nothing"
    );
    assert_eq!(hash_field(&engine, "f-3"), Some(vec![99u8; 64]));
}
