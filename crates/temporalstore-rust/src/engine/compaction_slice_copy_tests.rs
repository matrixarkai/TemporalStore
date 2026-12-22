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
//! * series, control-state and context objects are copied in the same step as every other object: a
//!   round must read and append no block at all while it holds the shard guard, and a series point
//!   rewritten while its round is parked keeps its new value. Its control turns the install check off
//!   and must see the series lose that point.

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

// ---------------------------------------------------------------------------------------------
// SERIES, CONTROL-STATE AND CONTEXT OBJECTS ARE COPIED WITH THE GUARD RELEASED TOO.
// ---------------------------------------------------------------------------------------------

const SERIES_KEYS: usize = 40;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn append_point(engine: &TemporalEngine, key: &str, timestamp_ms: u64, value: Vec<u8>) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureAppend {
            key: key.to_string(),
            points: vec![crate::types::FeaturePoint { timestamp_ms, value }],
        },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn series_points(engine: &TemporalEngine, key: &str) -> Vec<(u64, Vec<u8>)> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::FeatureQuery { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: None },
    });
    assert!(response.status.ok, "{:?}", response.status);
    match response.response {
        CommandResponse::FeaturePoints { points } => {
            points.into_iter().map(|point| (point.timestamp_ms, point.value)).collect()
        }
        other => panic!("unexpected response {other:?}"),
    }
}

/// Strings, feature series and control-state counters on a slab that is then rolled. Returns the
/// drain slabs and the timestamp every series point was written at.
fn seed_every_arm(engine: &TemporalEngine) -> (BTreeSet<u64>, u64) {
    let at = now_ms();
    // A counter write files no block of its own: its series is written at the dump, so without this
    // switch there are no control-state blocks for a pass to move and the seed has none on the drain
    // slabs. The switch puts the every-write block back, which is the block this fixture needs.
    crate::engine::ALWAYS_WRITE_COUNTER_BLOCK.with(|flag| flag.set(true));
    for i in 0..SERIES_KEYS {
        append_point(engine, &format!("series-{i}"), at, value_of(i, 0));
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateSet {
                family: crate::types::ControlStateFamily::Counter,
                key: format!("counter-{i}"),
                timestamp_ms: at,
                amount: i as i64 + 1,
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("key-{i}"), value: value_of(i, 0) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    crate::engine::ALWAYS_WRITE_COUNTER_BLOCK.with(|flag| flag.set(false));
    engine.block_store.roll_slab_for_shard(1).unwrap();
    let newest = *engine.block_store.slab_ids().unwrap().iter().max().unwrap();
    let drain = engine
        .block_store
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|slab| *slab != newest)
        .collect();
    (drain, at)
}

/// How many series points and control-state blocks still sit on a drain slab.
fn unkeyed_left_on(engine: &TemporalEngine, drain: &BTreeSet<u64>) -> (usize, usize) {
    use crate::engine::timestamped_series::TimestampedSeries as _;
    engine.shards.with_state_mut(1, |owner_state| {
        let shard = owner_state.unwrap();
        let points = shard
            .features_mut()
            .values_mut()
            .map(|series| {
                series.points_mut().filter(|(_, address)| drain.contains(&address.block_slab_id())).count()
            })
            .sum();
        let counters = shard
            .control_state_blocks()
            .iter()
            .filter(|(_, record)| drain.contains(&record.address().block_slab_id()))
            .count();
        (points, counters)
    })
}

#[test]
fn a_round_reads_and_appends_no_block_while_it_holds_the_shard_guard() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (drain, at) = seed_every_arm(&engine);
    assert_eq!(unkeyed_left_on(&engine, &drain), (SERIES_KEYS, SERIES_KEYS), "the seed is not on the drain slabs");
    super::compaction::BLOCK_COPIES_UNDER_SHARD_GUARD.with(|count| count.set(0));
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).expect("the pass failed");
    let under_guard = super::compaction::BLOCK_COPIES_UNDER_SHARD_GUARD.with(|count| count.get());
    assert_eq!(under_guard, 0, "a round copied {under_guard} blocks while it held the shard guard");
    // The pass did move them: nothing of any arm is left on a drain slab.
    assert_eq!(unkeyed_left_on(&engine, &drain), (0, 0), "series or control-state blocks were not moved");
    for i in 0..SERIES_KEYS {
        assert_eq!(series_points(&engine, &format!("series-{i}")), vec![(at, value_of(i, 0))], "series-{i}");
        assert_eq!(read(&engine, &format!("key-{i}")), Some(value_of(i, 0)), "key-{i}");
    }
    assert_tally_agrees(&engine, "after the pass");
}

fn rewrite_series_while_parked(install_check: bool) -> (TemporalEngine, tempfile::TempDir, u64, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (drain, at) = seed_every_arm(&engine);
    let mut finished_in_time = false;
    let (result, rejected) = pass_with_a_parked_slice(&engine, drain, install_check, || {
        let (done, finished) = mpsc::channel();
        let writer = engine.clone();
        let handle = std::thread::spawn(move || {
            for i in 0..SERIES_KEYS {
                append_point(&writer, &format!("series-{i}"), at, value_of(i, 7));
            }
            let _ = done.send(());
        });
        finished_in_time = finished.recv_timeout(Duration::from_secs(60)).is_ok();
        if finished_in_time {
            handle.join().expect("the writer thread panicked");
        }
    });
    assert!(finished_in_time, "a series write waited for a round that was copying its blocks");
    result.expect("the pass failed");
    (engine, dir, at, rejected)
}

#[test]
fn a_series_point_rewritten_while_its_round_copies_keeps_the_new_value() {
    let (engine, _dir, at, rejected) = rewrite_series_while_parked(true);
    for i in 0..SERIES_KEYS {
        assert_eq!(
            series_points(&engine, &format!("series-{i}")),
            vec![(at, value_of(i, 7))],
            "series-{i}: the point written during the copy was lost"
        );
    }
    assert!(rejected > 0, "no move was rejected, so no series changed under its copy");
    assert_tally_agrees(&engine, "after the pass");
    // ACROSS A RESTART: the relocation records name only installed moves, so a reopen reads the
    // point the writer left, not the copy of the one it replaced.
    let (engine, dir) = (engine, _dir);
    drop(engine);
    let restarted = open(dir.path());
    for i in 0..SERIES_KEYS {
        assert_eq!(
            series_points(&restarted, &format!("series-{i}")),
            vec![(at, value_of(i, 7))],
            "series-{i}: the point written during the copy was lost across a restart"
        );
    }
}

#[test]
fn without_the_install_check_a_series_point_written_during_the_copy_is_lost() {
    let (engine, _dir, at, _) = rewrite_series_while_parked(false);
    // CONTROL: with the check off the round installs its copies of the OLD points over the new
    // ones. If every series still read its new value here, the test above could not see a loss.
    let lost = (0..SERIES_KEYS)
        .filter(|i| series_points(&engine, &format!("series-{i}")) != vec![(at, value_of(*i, 7))])
        .count();
    assert!(lost > 0, "with the install check off no series point was lost, so the check proves nothing");
}

#[test]
fn a_write_completes_while_a_pass_rolls_its_target_slab() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_expected, drain) = seed(&engine);
    let (parked_tx, parked_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let slicer = engine.clone();
    let handle = std::thread::spawn(move || {
        super::compaction_slices::BEFORE_PASS_ROLL.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                let _ = parked_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(120));
            }));
        });
        let result = slicer.compact_shard_blocks_draining_sliced(1, drain, 32).map(|_| ());
        super::compaction_slices::BEFORE_PASS_ROLL.with(|cell| *cell.borrow_mut() = None);
        result
    });
    assert!(
        parked_rx.recv_timeout(Duration::from_secs(60)).is_ok(),
        "the pass never rolled its target slab outside the shard guard"
    );
    let in_time = timed_writes(&engine, vec![("written-during-the-roll".to_string(), vec![7u8; 32])]);
    let _ = release_tx.send(());
    handle.join().expect("the slicing thread panicked").expect("the pass failed");
    assert!(in_time, "a write waited for a pass that was rolling its target slab");
    assert_eq!(read(&engine, "written-during-the-roll"), Some(vec![7u8; 32]));
    assert_tally_agrees(&engine, "after the pass");
}

#[test]
fn a_pass_the_tally_cannot_gate_takes_the_writer_slab_under_the_guard_and_rolls_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine);
    // With the tally forgotten the pre-check cannot tell whether the pass has work, so the target is
    // picked inside the guard. The writer already has a slab, so the pick reads it and rolls nothing.
    engine.shards.with_state_mut(1, |owner_state| {
        owner_state.unwrap().bucket_index.block_slab_live.forget_for_test();
    });
    let slabs_before = engine.block_store.slab_ids().unwrap().len();
    let before = super::compaction_slices::ROLLS_UNDER_GUARD_ON_THIS_THREAD.with(|count| count.get());
    engine.compact_shard_blocks_draining_sliced(1, drain, 32).expect("the pass failed");
    let counted = super::compaction_slices::ROLLS_UNDER_GUARD_ON_THIS_THREAD.with(|count| count.get()) - before;
    assert_eq!(counted, 0, "the pass rolled a slab under the guard although the writer had one");
    assert!(
        engine.block_store.slab_ids().unwrap().len() <= slabs_before,
        "the fallback pass added a slab"
    );
    assert!(wrong_keys(&engine, &expected).is_empty(), "a key changed across the fallback pass");
}

/// A PASS SEALS NOTHING EARLY. It appends what it moves to the slab the shard's writer is filling,
/// like any other write, so the pass adds no slab and the writer's slab is the same before and after.
/// A pass that rolled a fresh slab for its output would seal the writer's partly filled slab: the
/// plant for this test is exactly that, and it adds a slab and changes the writer's slab.
#[test]
fn a_pass_seals_no_slab_early_and_fills_the_writer_slab() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine);
    let writer_before = engine.block_store.writer_slab_for_shard(1).unwrap().expect("the writer has a slab");
    assert!(!drain.contains(&writer_before), "CONTROL: the writer's slab must not be a drain slab");
    let slabs_before = engine.block_store.slab_ids().unwrap();
    engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 32).expect("the pass failed");
    assert_eq!(
        engine.block_store.writer_slab_for_shard(1).unwrap(),
        Some(writer_before),
        "the pass sealed the writer's slab and started another"
    );
    let added = engine
        .block_store
        .slab_ids()
        .unwrap()
        .into_iter()
        .filter(|slab| !slabs_before.contains(slab))
        .count();
    assert_eq!(added, 0, "the pass added {added} slab(s) for its output");
    // Every block the pass moved is on the writer's slab, and nothing is left on a drain slab.
    engine.shards.with_state(1, |owner_state| {
        let entries = collect_live_block_entries(owner_state.unwrap());
        assert!(
            entries.iter().all(|entry| !drain.contains(&entry.address.block_slab_id())),
            "a live block is still on a drain slab"
        );
    });
    assert!(wrong_keys(&engine, &expected).is_empty(), "a key changed across the pass");
    assert_tally_agrees(&engine, "after the pass");
}

/// THE WRITER ROLLS PARTWAY THROUGH A PASS. A pass appends to the writer's slab like any write, so
/// when that slab fills and the writer rolls between slices, the rest of the pass's blocks land on the
/// new slab. The pass must still finish, leave nothing on a drain slab, and lose no key.
#[test]
fn a_pass_survives_the_writer_rolling_between_its_slices() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine);
    let rolled = std::rc::Rc::new(std::cell::Cell::new(false));
    let seen = std::rc::Rc::clone(&rolled);
    crate::engine::set_slice_boundary_for_test(Some(Box::new(move |engine: &TemporalEngine| {
        if !seen.get() {
            assert!(
                engine.block_store.prepare_next_slab_for_shard(1, 1).expect("the roll").is_some(),
                "the writer did not roll between slices"
            );
            seen.set(true);
        }
    })));
    let result = engine.compact_shard_blocks_draining_sliced(1, drain.clone(), 2);
    crate::engine::set_slice_boundary_for_test(None);
    result.expect("the pass failed after the writer rolled");
    assert!(rolled.get(), "CONTROL: the pass had one slice only, so the writer never rolled inside it");
    engine.shards.with_state(1, |owner_state| {
        let entries = collect_live_block_entries(owner_state.unwrap());
        assert!(
            entries.iter().all(|entry| !drain.contains(&entry.address.block_slab_id())),
            "a live block is still on a drain slab"
        );
    });
    assert!(wrong_keys(&engine, &expected).is_empty(), "a key changed across the pass");
    assert_tally_agrees(&engine, "after the pass");
}

/// MEASUREMENT, not a check: how many distinct blocks one container object holds after its elements
/// are written over several rounds, per kind. A per-object merge only has work if an object ends up
/// holding several blocks. Prints `PROBE blocks_per_object kind=.. objects=.. min=.. median=.. max=..`.
#[test]
#[ignore]
fn probe_blocks_per_container_object() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    const OBJECTS: usize = 40;
    const ELEMENTS: usize = 200;
    const ROUNDS: usize = 4;
    for round in 0..ROUNDS {
        let mut commands = Vec::new();
        for object in 0..OBJECTS {
            for element in (round..ELEMENTS).step_by(ROUNDS) {
                let member = format!("m{element:05}").into_bytes();
                commands.push(Command::HashSet {
                    key: format!("h-{object}"),
                    field: format!("f{element:05}"),
                    value: vec![round as u8; 64],
                });
                commands.push(Command::SetAdd { key: format!("s-{object}"), member: member.clone() });
                commands.push(Command::ZSetAdd { key: format!("z-{object}"), member: member.clone(), score: element as f64 });
                commands.push(Command::ListPush { key: format!("l-{object}"), member, left: false });
            }
        }
        assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
        let _ = engine.dump_index_catalog(1);
    }
    let per_object = engine.shards.with_state(1, |owner_state| {
        let mut blocks: BTreeMap<String, BTreeSet<(u64, u64)>> = BTreeMap::new();
        for entry in collect_live_block_entries(owner_state.unwrap()) {
            blocks
                .entry(entry.object_key.to_string())
                .or_default()
                .insert((entry.address.block_slab_id(), entry.address.offset()));
        }
        blocks
    });
    for prefix in ["h-", "s-", "z-", "l-"] {
        let mut counts: Vec<usize> = per_object
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(_, blocks)| blocks.len())
            .collect();
        counts.sort();
        let at = |q: usize| counts.get(q).copied().unwrap_or(0);
        println!(
            "PROBE blocks_per_object kind={prefix} objects={} min={} median={} max={} elements_per_object={ELEMENTS} rounds={ROUNDS}",
            counts.len(),
            at(0),
            at(counts.len() / 2),
            counts.last().copied().unwrap_or(0),
        );
    }
}

/// THE SLAB MOVER STEPS ONE SLAB OFF, BOUNDED BY BUCKETS AND BYTES. Each step examines at most its
/// bucket cap and stops on the bucket where its moved bytes reach the byte cap; steps resume until
/// the pass publishes, and then no live block is left on the slab and every key reads its value. With
/// a byte cap of one byte every step that moves anything stops after its first moving bucket, so the
/// move takes several steps: the control that the byte stop is what splits it.
#[test]
fn the_slab_mover_steps_one_slab_off_bounded_by_buckets_and_bytes() {
    for (max_slots, max_bytes) in [(500_usize, 1_u64 << 20), (500, 1)] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let (expected, drain) = seed(&engine);
        // The sealed slab the seed's keys live on.
        let slab = engine.shards.with_state(1, |owner_state| {
            let mut on: BTreeMap<u64, usize> = BTreeMap::new();
            for entry in collect_live_block_entries(owner_state.unwrap()) {
                if drain.contains(&entry.address.block_slab_id()) {
                    *on.entry(entry.address.block_slab_id()).or_default() += 1;
                }
            }
            on.into_iter().max_by_key(|(_, count)| *count).map(|(slab, _)| slab)
        });
        let slab = slab.expect("CONTROL: the seed left no live block on a sealed slab");
        let mut cursor = RelocateCursor::default();
        let mut steps = Vec::new();
        loop {
            let step = engine
                .relocate_slab_step(1, slab, &mut cursor, max_slots, max_bytes)
                .expect("a mover step");
            assert!(step.examined_slots <= max_slots, "a step examined {} buckets: {steps:?}", step.examined_slots);
            steps.push(step);
            if step.complete {
                break;
            }
            assert!(steps.len() < 100_000, "the mover never completed: {} steps", steps.len());
        }
        let moved: u64 = steps.iter().map(|step| step.moved_bytes).sum();
        assert!(moved > 0, "CONTROL: the mover moved nothing off slab {slab}: {steps:?}");
        if max_bytes == 1 {
            assert!(
                steps.iter().filter(|step| step.moved_bytes > 0).count() > 1,
                "a one-byte cap did not split the move: {steps:?}"
            );
        }
        engine.shards.with_state(1, |owner_state| {
            let left = collect_live_block_entries(owner_state.unwrap())
                .into_iter()
                .filter(|entry| entry.address.block_slab_id() == slab)
                .count();
            assert_eq!(left, 0, "the mover left {left} live block(s) on slab {slab}");
        });
        assert!(wrong_keys(&engine, &expected).is_empty(), "a key changed across the move");
        assert_tally_agrees(&engine, "after the mover");
    }
}

/// The distinct blocks the live index names for one object.
fn blocks_of(engine: &TemporalEngine, object_key: &str) -> usize {
    engine.shards.with_state(1, |owner_state| {
        collect_live_block_entries(owner_state.unwrap())
            .into_iter()
            .filter(|entry| &*entry.object_key == object_key)
            .map(|entry| (entry.address.block_slab_id(), entry.address.offset()))
            .collect::<BTreeSet<_>>()
            .len()
    })
}

/// A hash field read that reports a failed read as missing instead of failing the test.
fn try_hash_field(engine: &TemporalEngine, field: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashGet { key: "catalog".into(), field: field.to_string() },
    });
    match (response.status.ok, response.response) {
        (true, CommandResponse::Bytes { value }) => value,
        _ => None,
    }
}

/// The fields of the seeded hash that do not read back their value.
fn wrong_fields(engine: &TemporalEngine) -> Vec<usize> {
    (0..FIELDS)
        .filter(|i| try_hash_field(engine, &format!("f-{i}")) != Some(vec![*i as u8; 64]))
        .collect()
}

/// One merge of the seeded hash, with or without the planted element drop. Returns the engine, its
/// directory, the hash's block count before and after, and the fields that read back wrong.
fn merge_the_seeded_hash(plant: bool) -> (TemporalEngine, tempfile::TempDir, usize, usize, Vec<usize>) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed_hash(&engine);
    // Dumped first: until then the log holds every block and the scan leaves such an object alone.
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    let before = blocks_of(&engine, "catalog");
    assert!(
        before > super::compaction_slices::MERGE_MAX_BLOCKS_PER_TIER,
        "CONTROL: the hash holds {before} blocks, too few for a tier to overflow"
    );
    let mut cursor = crate::engine::MergeScanCursor::default();
    let mut candidates = Vec::new();
    loop {
        let scan = engine.merge_scan_step(1, &mut cursor, crate::engine::MERGE_SCAN_OBJECTS_PER_STEP);
        candidates.extend(scan.candidates);
        if scan.wrapped {
            break;
        }
    }
    let candidate = candidates
        .into_iter()
        .find(|candidate| &*candidate.object_key == "catalog")
        .expect("CONTROL: the hint did not pick the hash's small blocks");
    assert_eq!(candidate.blocks.len(), before, "the hint picked {} of {before} blocks", candidate.blocks.len());
    super::compaction::MERGE_DROPS_AN_ELEMENT_FOR_PLANT.with(|drop| drop.set(plant));
    let merged = engine.merge_object_blocks(1, &candidate);
    super::compaction::MERGE_DROPS_AN_ELEMENT_FOR_PLANT.with(|drop| drop.set(false));
    assert!(merged.expect("the merge failed"), "the merge did not run");
    let after = blocks_of(&engine, "catalog");
    let wrong = wrong_fields(&engine);
    (engine, dir, before, after, wrong)
}

/// THE MERGE FOLDS AN OBJECT'S SMALL BLOCKS AND KEEPS EVERY ELEMENT. Twelve fields written one by
/// one are twelve small blocks, one size tier holding more than two, so the hint picks all twelve;
/// the merge re-batches them into fewer blocks, every field reads back its value, the tally agrees,
/// and a restart serves the same.
#[test]
fn the_merge_folds_an_objects_small_blocks_and_keeps_every_element() {
    let (engine, dir, before, after, wrong) = merge_the_seeded_hash(false);
    assert!(wrong.is_empty(), "the merge lost or changed fields {wrong:?}");
    assert!(after < before, "the merge left the hash on {after} blocks, from {before}");
    assert_tally_agrees(&engine, "after the merge");
    drop(engine);
    let restarted = open(dir.path());
    assert_eq!(wrong_fields(&restarted), Vec::<usize>::new(), "a field is wrong after a restart");
}

/// THE PLANT: the merge folds a batch without its last element while still pointing that element at
/// the batch. Some field must then read back wrong, or the test above could pass while losing one.
#[test]
fn with_the_planted_drop_the_merge_loses_an_element() {
    let (_engine, _dir, _before, _after, wrong) = merge_the_seeded_hash(true);
    assert!(!wrong.is_empty(), "with the planted drop every field still read back, so the merge test proves nothing");
}

/// A DIRECT COMPACTION OF A SHARD WITH LIVE BLOCKS ON ITS WRITER'S SLAB SUCCEEDS. The pass appends to
/// that slab, so it is the pass's target and is not drained: the operator's compact request moves
/// every other live block and leaves the writer's slab where it is. Naming the writer's slab in the
/// drain set made the pass refuse (`compaction_target_is_draining`).
#[test]
fn a_direct_compaction_with_live_blocks_on_the_writer_slab_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (mut expected, drain) = seed(&engine);
    // Live blocks on the writer's slab too.
    for i in 0..32 {
        let key = format!("on-writer-{i}");
        let value = value_of(i, 3);
        assert!(engine
            .execute(ExecuteRequest { shard_id: 1, command: Command::StringSet { key: key.clone(), value: value.clone() } })
            .status
            .ok);
        expected.insert(key, value);
    }
    let writer = engine.block_store.writer_slab_for_shard(1).unwrap().expect("the writer has a slab");
    let on_writer = engine.shards.with_state(1, |owner_state| {
        collect_live_block_entries(owner_state.unwrap())
            .into_iter()
            .filter(|entry| entry.address.block_slab_id() == writer)
            .count()
    });
    assert!(on_writer > 0, "CONTROL: no live block on the writer's slab, so this proves nothing");
    let report = engine.compact_shard_blocks(1).expect("a direct compaction refused");
    assert!(report.rewritten_block_refs > 0, "the direct compaction moved nothing");
    assert_eq!(engine.block_store.writer_slab_for_shard(1).unwrap(), Some(writer), "the pass changed the writer's slab");
    engine.shards.with_state(1, |owner_state| {
        let left = collect_live_block_entries(owner_state.unwrap())
            .into_iter()
            .filter(|entry| drain.contains(&entry.address.block_slab_id()))
            .count();
        assert_eq!(left, 0, "the direct compaction left live blocks on the sealed slabs");
    });
    assert!(wrong_keys(&engine, &expected).is_empty(), "a key changed across the direct compaction");
    assert_tally_agrees(&engine, "after the direct compaction");
}

/// THE SIZE-TIERED MERGE HINT, case by case. Blocks are given oldest first as (length, held only by
/// the log). Tiers are 1 KiB, 2 KiB, 4 KiB, ...; a tier merges once it holds more than two blocks; a
/// block in the log stops the hint.
#[test]
fn the_size_tiered_merge_hint_picks_an_overflowing_tier() {
    let small = (100_u64, false);
    // Two small blocks: no tier overflows.
    assert_eq!(size_tiered_merge_hint(&[small, small], 0), None);
    // Three small blocks: the one tier overflows, and it is the oldest tier.
    assert_eq!(size_tiered_merge_hint(&[small, small, small], 0), Some((vec![0, 1, 2], true)));
    // A block still in the log stops the hint.
    assert_eq!(size_tiered_merge_hint(&[small, (100, true), small], 0), None);
    // Three large blocks of one size: each opens a tier of its own, so none overflows.
    let huge = (300 * 1024_u64, false);
    assert_eq!(size_tiered_merge_hint(&[huge, huge, huge], 0), None);
    // Three large old blocks, four small new ones. Walking newest first, the four small blocks fill
    // the 1 KiB tier; each large block then opens a larger tier of its own (2, 4 and 8 KiB). Only the
    // first tier overflows, and it is not the oldest.
    let large = (5000_u64, false);
    assert_eq!(
        size_tiered_merge_hint(&[large, large, large, small, small, small, small], 7),
        Some((vec![3, 4, 5, 6], false))
    );
    // Nothing to hint on.
    assert_eq!(size_tiered_merge_hint(&[], 0), None);
}

#[test]
fn a_pass_the_tally_can_gate_does_not_roll_under_the_guard() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (_expected, drain) = seed(&engine);
    let before = super::compaction_slices::ROLLS_UNDER_GUARD_ON_THIS_THREAD.with(|count| count.get());
    engine.compact_shard_blocks_draining_sliced(1, drain, 32).expect("the pass failed");
    let counted = super::compaction_slices::ROLLS_UNDER_GUARD_ON_THIS_THREAD.with(|count| count.get()) - before;
    assert_eq!(counted, 0, "a pass whose tally answered before the guard still rolled under it");
}

/// A CLIENT WRITE SHARES THE SLAB A PASS FILLS. The pass appends what it moves to the writer's slab,
/// so a write made while a slice copies lands on the same slab as the pass's output. Neither may be
/// taken for the other: after the pass finishes, block reclaim deletes the drained slabs, and a
/// restart reopens the shard, the new key, the overwritten keys and every untouched key all read back.
#[test]
fn a_client_write_into_the_slab_a_pass_fills_survives_the_pass_reclaim_and_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (mut expected, drain) = seed(&engine);
    let writer_slab = engine.block_store.writer_slab_for_shard(1).unwrap().expect("the writer has a slab");
    assert!(!drain.contains(&writer_slab), "CONTROL: the writer's slab must not be a drain slab");
    let late: Vec<(String, Vec<u8>)> = std::iter::once(("late-key".to_string(), vec![7u8; 96]))
        .chain((0..KEYS).step_by(7).map(|i| (format!("key-{i}"), value_of(i, 5))))
        .collect();
    let mut finished_in_time = false;
    let (result, _) = pass_with_a_parked_slice(&engine, drain.clone(), true, || {
        finished_in_time = timed_writes(&engine, late.clone());
    });
    assert!(finished_in_time, "a client write waited for a slice that was copying its blocks");
    result.expect("the pass failed");
    expected.extend(late);
    // CONTROL: the client write really went to the slab the pass was filling.
    let late_slab = engine.shards.with_state(1, |owner_state| {
        owner_state
            .and_then(|shard| shard.string_address("late-key"))
            .expect("the late key has an address")
            .block_slab_id()
    });
    assert_eq!(late_slab, writer_slab, "CONTROL: the client write did not land on the pass's slab");
    assert_eq!(
        engine.block_store.writer_slab_for_shard(1).unwrap(),
        Some(writer_slab),
        "the pass changed the writer's slab"
    );
    assert!(wrong_keys(&engine, &expected).is_empty(), "a key is wrong after the pass");
    assert_tally_agrees(&engine, "after the pass");

    // Block reclaim, the path that deletes slabs in service, removes the drained slabs and only them.
    let mut gone = false;
    for _ in 0..8 {
        let cycle = engine.run_storage_manager_cycle(crate::engine::reports::StorageManagerCycleRequest {
            shard_id: 1, enable_prepare: false, enable_wal_reclaim: false,
            enable_evict: false, enable_expire: false, enable_block_reclaim: true,
            enable_block_compaction: false, enable_index_gc: false,
            min_undumped_wal_records: u64::MAX, min_undumped_wal_bytes: u64::MAX,
            max_dump_buckets_per_round: 0,
            ..crate::engine::reports::StorageManagerCycleRequest::default()
        });
        assert!(cycle.errors.is_empty(), "block reclaim failed: {:?}", cycle.errors);
        let present = engine.block_store.slab_ids().unwrap();
        assert!(present.contains(&writer_slab), "block reclaim deleted the slab the pass filled");
        if drain.iter().all(|slab| !present.contains(slab)) {
            gone = true;
            break;
        }
    }
    assert!(gone, "block reclaim left a drained slab behind");
    assert!(wrong_keys(&engine, &expected).is_empty(), "a key is wrong after block reclaim");

    drop(engine);
    let restarted = open(dir.path());
    assert_eq!(
        wrong_keys(&restarted, &expected),
        Vec::<String>::new(),
        "a key is wrong after a restart"
    );
    assert_tally_agrees(&restarted, "after a restart");
}

/// What one counted-out drain did: the buckets its steps examined, the buckets the shard holds, the
/// live blocks it left on the slab, and the keys that read back wrong before and after a restart.
struct CountedOutDrain {
    examined: usize,
    buckets: usize,
    left: usize,
    wrong: Vec<String>,
    wrong_after_restart: Vec<String>,
    /// Store-wide durability barriers the stepping ran.
    store_wide_barriers: u64,
}

/// Seed the slab, keep the two keys filed in its two lowest buckets on it, overwrite every other
/// key (so its block leaves the slab), then step the slab off with `plant` live blocks allowed to
/// remain when the drain is taken as counted out.
fn drain_with_two_survivors(plant: u64) -> CountedOutDrain {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (mut expected, drain) = seed(&engine);
    let (slab, survivors) = engine.shards.with_state(1, |owner_state| {
        let mut on: BTreeMap<u64, Vec<(u32, String)>> = BTreeMap::new();
        for entry in collect_live_block_entries(owner_state.unwrap()) {
            let slab = entry.address.block_slab_id();
            if drain.contains(&slab) {
                let bucket = entry.filed_bucket().expect("CONTROL: a live block with no filed bucket");
                on.entry(slab).or_default().push((bucket, entry.object_key.to_string()));
            }
        }
        let (slab, mut keys) = on.into_iter().max_by_key(|(_, keys)| keys.len()).expect("CONTROL: no block on a sealed slab");
        keys.sort();
        let mut survivors: Vec<(u32, String)> = Vec::new();
        for (bucket, key) in keys {
            if survivors.len() < 2 && survivors.iter().all(|(taken, _)| *taken != bucket) {
                survivors.push((bucket, key));
            }
        }
        (slab, survivors.into_iter().map(|(_, key)| key).collect::<BTreeSet<String>>())
    });
    assert_eq!(survivors.len(), 2, "CONTROL: the slab holds fewer than two buckets");
    let mut commands = Vec::new();
    for i in 0..KEYS {
        let key = format!("key-{i}");
        if !survivors.contains(&key) {
            commands.push(Command::StringSet { key: key.clone(), value: value_of(i, 1) });
            expected.insert(key, value_of(i, 1));
        }
    }
    assert!(engine.batch_execute(BatchExecuteRequest { shard_id: 1, commands }).status.ok);
    let (live_on_slab, buckets) = engine.shards.with_state(1, |owner_state| {
        let shard = owner_state.unwrap();
        (
            shard.bucket_index.block_slab_live.tally(slab).block_refs,
            shard.bucket_index.bucket_map.range_after(None).count(),
        )
    });
    assert_eq!(live_on_slab, 2, "CONTROL: the overwrites left {live_on_slab} live blocks on slab {slab}, not the two survivors");
    super::compaction_slices::COUNTED_OUT_WITH_BLOCKS_LEFT_FOR_PLANT.with(|allowed| allowed.set(plant));
    let mut cursor = RelocateCursor::default();
    let mut examined = 0;
    let barriers_before = crate::snapshot_probe::store_wide_barriers();
    loop {
        let step = engine.relocate_slab_step(1, slab, &mut cursor, 500, 1 << 20);
        let step = step.inspect_err(|_| super::compaction_slices::COUNTED_OUT_WITH_BLOCKS_LEFT_FOR_PLANT.with(|allowed| allowed.set(0))).expect("a mover step");
        examined += step.examined_slots;
        if step.complete {
            break;
        }
        assert!(examined < 100_000, "the mover never completed");
    }
    let store_wide_barriers = crate::snapshot_probe::store_wide_barriers() - barriers_before;
    super::compaction_slices::COUNTED_OUT_WITH_BLOCKS_LEFT_FOR_PLANT.with(|allowed| allowed.set(0));
    let left = engine.shards.with_state(1, |owner_state| {
        collect_live_block_entries(owner_state.unwrap())
            .into_iter()
            .filter(|entry| entry.address.block_slab_id() == slab)
            .count()
    });
    let wrong = wrong_keys(&engine, &expected);
    drop(engine);
    let restarted = open(dir.path());
    let wrong_after_restart = wrong_keys(&restarted, &expected);
    CountedOutDrain { examined, buckets, left, wrong, wrong_after_restart, store_wide_barriers }
}

/// A DRAIN ENDS ON ITS SLAB'S LIVE COUNT, NOT AFTER WALKING EVERY BUCKET. With the slab's only two
/// live blocks in its two lowest buckets, the drain moves them and ends: it examines a few buckets
/// of the hundreds the shard holds, leaves no live block on the slab, and every key reads back,
/// before and after a restart.
#[test]
fn a_drain_ends_when_its_slab_counts_zero_live_blocks() {
    let drain = drain_with_two_survivors(0);
    assert_eq!(drain.left, 0, "the drain left {} live block(s) on the slab", drain.left);
    assert!(drain.wrong.is_empty(), "keys wrong after the drain: {:?}", drain.wrong);
    assert!(drain.wrong_after_restart.is_empty(), "keys wrong after a restart: {:?}", drain.wrong_after_restart);
    assert!(
        drain.examined * 4 < drain.buckets,
        "the drain examined {} of {} buckets: it walked past its last live block",
        drain.examined,
        drain.buckets
    );
}

/// THE PLANT: the drain is taken as counted out while one live block is still on the slab. It then
/// ends after the first survivor's bucket and leaves the second on the slab, so the test above,
/// which asserts the slab is empty, could not pass with that bug.
#[test]
fn with_the_planted_early_count_the_drain_leaves_a_block_behind() {
    let drain = drain_with_two_survivors(1);
    assert!(drain.left > 0, "with the planted early count the slab was still emptied, so the test above proves nothing");
}

/// A SLAB ROUND'S FINISH SYNCS ITS OWN SHARD, NOT EVERY SHARD. A round that moves a slab's last
/// live blocks off it ends with a durability barrier, and the blocks it names are the ones its own
/// shard's writer appended, so the barrier is that shard's (plus the shared writer's). A store-wide
/// barrier takes every other shard's writer lock to stage and to finish its sync, which stalls their
/// appends while this shard collects. The round must run no store-wide barrier, and the slab still
/// empties with every key reading back, before and after a restart.
#[test]
fn a_finishing_slab_round_runs_no_store_wide_barrier() {
    let drain = drain_with_two_survivors(0);
    assert_eq!(drain.left, 0, "CONTROL: the drain left {} live block(s) on the slab", drain.left);
    assert!(drain.wrong.is_empty(), "keys wrong after the drain: {:?}", drain.wrong);
    assert!(drain.wrong_after_restart.is_empty(), "keys wrong after a restart: {:?}", drain.wrong_after_restart);
    assert_eq!(
        drain.store_wide_barriers, 0,
        "the round ran {} store-wide barrier(s): every shard's writer lock was taken",
        drain.store_wide_barriers
    );
}

/// THE PLANT: the round's barrier is store-wide again. The same drain must then count one, so the
/// test above is able to see the barrier it asserts away.
#[test]
fn with_the_planted_store_wide_barrier_a_finishing_round_counts_one() {
    super::ROUND_BARRIER_IS_STORE_WIDE_FOR_PLANT.with(|plant| plant.set(true));
    let drain = drain_with_two_survivors(0);
    super::ROUND_BARRIER_IS_STORE_WIDE_FOR_PLANT.with(|plant| plant.set(false));
    assert!(
        drain.store_wide_barriers > 0,
        "with the planted store-wide barrier the round still ran none, so the test above proves nothing"
    );
}

/// What a direct compaction called between two slices of a pass in flight answered: `Ok` or the
/// error code it was refused with.
fn direct_compaction_between_slices(plant: bool) -> Result<(), String> {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let (expected, drain) = seed(&engine);
    let answer: std::rc::Rc<std::cell::RefCell<Option<Result<(), String>>>> = Default::default();
    {
        let answer = std::rc::Rc::clone(&answer);
        super::compaction_slices::set_slice_boundary_for_test(Some(Box::new(move |engine| {
            if answer.borrow().is_some() {
                return;
            }
            assert!(engine.compaction_pass_in_flight(1), "CONTROL: no pass in flight at a slice boundary");
            super::recovery_sweep_compact::DIRECT_COMPACTION_IGNORES_A_PASS_IN_FLIGHT_FOR_PLANT
                .with(|skip| skip.set(plant));
            let result = engine.compact_shard_blocks(1).map(|_| ()).map_err(|status| status.code);
            super::recovery_sweep_compact::DIRECT_COMPACTION_IGNORES_A_PASS_IN_FLIGHT_FOR_PLANT
                .with(|skip| skip.set(false));
            *answer.borrow_mut() = Some(result);
        })));
    }
    let outer = engine.compact_shard_blocks_draining_sliced(1, drain, 32);
    super::compaction_slices::set_slice_boundary_for_test(None);
    let answer = answer.borrow_mut().take().expect("CONTROL: the pass had no slice boundary");
    if !plant {
        outer.expect("the pass in flight failed");
        assert!(wrong_keys(&engine, &expected).is_empty(), "a key is wrong after the pass");
    }
    answer
}

/// A PASS IN FLIGHT OWNS ITS SHARD. A direct compaction asked for between two of its slices is
/// refused, instead of taking up that pass and finishing it with its own drain set.
#[test]
fn a_direct_compaction_is_refused_while_a_pass_is_in_flight() {
    assert_eq!(
        direct_compaction_between_slices(false),
        Err("compaction_pass_in_progress".to_string())
    );
}

/// THE PLANT: with the refusal skipped, the same call succeeds, so the test above can see it.
#[test]
fn with_the_refusal_planted_away_a_direct_compaction_takes_over_the_pass() {
    assert_eq!(direct_compaction_between_slices(true), Ok(()));
}
