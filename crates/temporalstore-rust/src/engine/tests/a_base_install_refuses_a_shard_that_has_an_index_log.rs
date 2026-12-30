// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A BASE INSTALL REFUSES A SHARD THAT STILL HOLDS AN INDEX LOG.
//!
//! An install replaces the shard's base file and routing-range stamp and nothing else. The shard's
//! index log -- its bucket dump records and the dumped frontier recorded beside them -- is left as it
//! was, and a load folds every bucket record stamped above the installed base's anchor and starts its
//! replay at the recorded frontier. A base installed over a log that belongs to another life of the
//! shard is therefore overlaid with that life's records and replayed from the wrong place.
//!
//! The install now asks, before it writes the stamp or the base (and, for the entry that ships a log
//! tail, before it appends the tail), whether the shard's index log is empty, and refuses with
//! `AlreadyExists` when it is not.
//!
//! WHAT THIS DRIVES.
//!   * a shard with dump records and a recorded frontier refuses an install and keeps every byte on
//!     disk, and reopens to the same state;
//!   * a shard with no index log installs, and every key of the installed base reads back;
//!   * the entries that refuse a loaded shard or a non-empty WAL (the rebased install and the
//!     install with a log tail) refuse an index log too, on a shard whose WAL is gone but whose log
//!     is not, and the tail entry appends nothing;
//!   * PLANT: `INSTALL_SKIPS_THE_INDEX_LOG_CHECK_FOR_PLANT` skips the check, and the defect shows.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const KEYS: usize = 16;

fn engine_in(root: &std::path::Path, cache: &str, indexes: &str) -> TemporalEngine {
    // Every Index owns its matching physical namespace.
    TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        root.join(cache),
        root.join(format!("{indexes}-blocks")),
        root.join(indexes),
    )
}

fn load(engine: &TemporalEngine) -> crate::control::LoadShardResponse {
    engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "base-install-guard".to_string(),
        shard_uri: "local://base-install-guard/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    })
}

fn open(root: &std::path::Path) -> TemporalEngine {
    let engine = engine_in(root, "cache", "indexes");
    let response = load(&engine);
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    engine
}

fn key(item: usize) -> String {
    format!("guarded-{item:02}")
}

fn set(engine: &TemporalEngine, key: &str, byte: u8) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key.to_string(), value: vec![byte; 48] },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

fn get(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringGet { key: key.to_string() },
    });
    match response.response {
        CommandResponse::Bytes { value } if response.status.ok => value,
        _ => None,
    }
}

fn dump_everything(engine: &TemporalEngine) {
    engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
}

/// The base file and the stamp as they are on disk, `None` for a file that is absent.
fn on_disk(engine: &TemporalEngine) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    (
        std::fs::read(engine.index_path(SHARD)).ok(),
        std::fs::read(crate::engine::routing_range_stamp::routing_range_stamp_path(&engine.index_dir, SHARD)).ok(),
    )
}

struct OldLife {
    /// The shard's index as it stood after the first round of writes.
    older_base: Vec<u8>,
    /// The frontier the dump of the second round recorded.
    frontier: (u64, u64),
    /// One record of the write-ahead log, framed as a snapshot ships it.
    tail_line: Vec<u8>,
}

/// A shard that has lived: two rounds of writes to the same keys ('a' then 'b'), a completing dump
/// after the second (bucket records and a recorded frontier in the index log), and an engine dropped.
fn old_life(root: &std::path::Path) -> OldLife {
    let engine = open(root);
    for item in 0..KEYS {
        set(&engine, &key(item), b'a');
    }
    let older_base = engine.export_index_bytes(SHARD).unwrap();
    for item in 0..KEYS {
        set(&engine, &key(item), b'b');
    }
    dump_everything(&engine);
    let frontier = engine
        .index_log_store
        .dumped_wal_sequence(SHARD)
        .unwrap()
        .expect("the dump recorded no frontier, so the shard holds nothing an install could disturb");
    assert!(frontier.0 > KEYS as u64, "the frontier {frontier:?} does not cover the second round");
    let mut records = 0usize;
    engine.index_log_store.for_each_bucket_dump_record(SHARD, |_| records += 1).unwrap();
    assert!(records > 0, "the dump wrote no bucket record");
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    let (scanned, _) = engine.write_ahead_log_store().scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
    let tail_line = crate::wal::encode_wal_line_for_test(&scanned.first().expect("the log holds no record").1).unwrap();
    OldLife { older_base, frontier, tail_line }
}

/// An index built elsewhere: every key holds 'z', and one more key only this base has. Its values are
/// in the source block directory, none of them in a write-ahead log.
fn foreign_base(root: &std::path::Path) -> (Vec<u8>, crate::engine::routing_range_stamp::RoutingRangeStamp) {
    let source = engine_in(root, "src-cache", "src-indexes");
    assert!(load(&source).status.ok);
    let config = crate::control::Config { version: 2, async_storage: false, ..Default::default() };
    assert!(source.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
    for item in 0..KEYS {
        set(&source, &key(item), b'z');
    }
    set(&source, "only-in-the-installed-base", b'o');
    source.block_store.sync_durable().unwrap();
    let bytes = source.export_index_bytes(SHARD).unwrap();
    let (start_routing_bucket, end_routing_bucket) = source.shard_routing_range(SHARD);
    (bytes, crate::engine::routing_range_stamp::RoutingRangeStamp { start_routing_bucket, end_routing_bucket })
}

/// Transfer the same physical bytes instead of pairing foreign anchors with
/// an empty Index. Keep them present in the old life too, so the negative
/// control can fail only because of the replay history.
fn transfer(root: &std::path::Path, target: &TemporalEngine, install: impl FnOnce()) {
    let source = engine_in(root, "src-cache", "src-indexes");
    assert!(load(&source).status.ok);
    target.with_pristine_snapshot_destination(SHARD, || {
        for id in source.block_store.slab_ids().unwrap() {
            let (bytes, owner) = source.block_store.read_slab_for_transfer(id).unwrap();
            target.block_store.install_transferred_slab(id, &bytes, owner).unwrap();
        }
        install();
        Ok(())
    }).unwrap();
}

/// A range that is not the one the shard holds, so a stamp that was written shows.
fn another_range() -> crate::engine::routing_range_stamp::RoutingRangeStamp {
    crate::engine::routing_range_stamp::RoutingRangeStamp { start_routing_bucket: 0, end_routing_bucket: 2047 }
}

#[test]
fn an_install_over_a_shard_with_an_index_log_is_refused_and_changes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let life = old_life(root.path());

    let engine = engine_in(root.path(), "cache", "indexes");
    let before = on_disk(&engine);
    assert!(
        engine.index_log_store.stats(SHARD).last_sequence > 0,
        "CONTROL: the shard holds no index log, so a refusal proves nothing"
    );
    assert_ne!(
        before.0.as_ref(),
        Some(&life.older_base),
        "CONTROL: the older base is already the base on disk, so an install that ran would leave no trace"
    );

    let error = engine
        .install_index_bytes(SHARD, &life.older_base, another_range())
        .expect_err("a base was installed over a shard that holds an index log");
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists, "{error}");
    assert!(error.to_string().contains("index log"), "the refusal does not say why: {error}");
    assert_eq!(on_disk(&engine), before, "a refused install changed the base or the stamp on disk");
    drop(engine);

    let reopened = open(root.path());
    for item in 0..KEYS {
        assert_eq!(get(&reopened, &key(item)), Some(vec![b'b'; 48]), "{} after the refused install", key(item));
    }
    assert_eq!(
        reopened.index_log_store.dumped_wal_sequence(SHARD).unwrap(),
        Some(life.frontier),
        "the recorded frontier moved across a refused install"
    );
}

#[test]
fn an_install_on_a_shard_with_no_index_log_installs_and_every_key_reads_back() {
    let root = tempfile::tempdir().unwrap();
    let (bytes, range) = foreign_base(root.path());

    let destination = engine_in(root.path(), "dst-cache", "dst-indexes");
    assert_eq!(
        destination.index_log_store.stats(SHARD).last_sequence,
        0,
        "CONTROL: the destination already holds an index log"
    );
    assert_eq!(on_disk(&destination).0, None, "CONTROL: the destination already holds a base");
    transfer(root.path(), &destination, || destination.install_index_bytes_in_empty_wal(SHARD, &bytes, range).unwrap());
    assert!(on_disk(&destination).0.is_some(), "the install wrote no base");
    assert!(load(&destination).status.ok);
    for item in 0..KEYS {
        assert_eq!(get(&destination, &key(item)), Some(vec![b'z'; 48]), "{} of the installed base", key(item));
    }
    assert_eq!(get(&destination, "only-in-the-installed-base"), Some(vec![b'o'; 48]));
}

#[test]
fn the_entries_that_rebase_or_ship_a_log_tail_refuse_an_index_log_and_append_nothing() {
    let root = tempfile::tempdir().unwrap();
    let life = old_life(root.path());
    // The write-ahead log is gone and the index log is not: the state the two entries' own
    // checks (an unloaded shard, an empty WAL) cannot tell from a fresh one.
    let wal_dir = root.path().join("indexes").join("wals");
    assert!(wal_dir.exists(), "CONTROL: the shard has no write-ahead log directory to remove");
    std::fs::remove_dir_all(&wal_dir).unwrap();

    let engine = engine_in(root.path(), "cache", "indexes");
    assert_eq!(engine.wal_store.stats_without_rescan(SHARD).last_sequence, 0, "CONTROL: the log was not emptied");
    assert!(engine.index_log_store.stats(SHARD).last_sequence > 0, "CONTROL: the index log is gone too");
    let before = on_disk(&engine);

    let rebased = engine
        .install_index_bytes_in_empty_wal(SHARD, &life.older_base, another_range())
        .expect_err("a rebased install ran over an index log");
    assert_eq!(rebased.kind(), std::io::ErrorKind::AlreadyExists, "{rebased}");

    let no_tail = engine
        .install_index_bytes_with_log_tail(SHARD, &life.older_base, another_range(), &[])
        .expect_err("an install with an empty tail ran over an index log");
    assert_eq!(no_tail.kind(), std::io::ErrorKind::AlreadyExists, "{no_tail}");

    let with_tail = engine
        .install_index_bytes_with_log_tail(SHARD, &life.older_base, another_range(), &[life.tail_line.clone()])
        .expect_err("an install with a log tail ran over an index log");
    assert_eq!(with_tail.kind(), std::io::ErrorKind::AlreadyExists, "{with_tail}");
    assert_eq!(
        engine.wal_store.stats_without_rescan(SHARD).last_sequence,
        0,
        "the refused install appended its tail to the write-ahead log"
    );
    assert_eq!(on_disk(&engine), before, "a refused install changed the base or the stamp on disk");
}

/// Returns (keys of the installed base that read the OLD life's value after the reload, keys that read
/// the installed base's value, the load was refused, bucket records above the installed anchor,
/// the installed base replaced the file on disk).
fn a_foreign_base_over_an_old_life(plant: bool) -> (usize, usize, bool, usize, bool) {
    let root = tempfile::tempdir().unwrap();
    let (foreign, range) = foreign_base(root.path());
    transfer(root.path(), &engine_in(root.path(), "cache", "indexes"), || {});
    let life = old_life(root.path());

    // CONTROL: the same base on a shard with no index log reads 'z' for every key.
    let clean = engine_in(root.path(), "clean-cache", "clean-indexes");
    transfer(root.path(), &clean, || clean.install_index_bytes_in_empty_wal(SHARD, &foreign, range).unwrap());
    assert!(load(&clean).status.ok);
    for item in 0..KEYS {
        assert_eq!(get(&clean, &key(item)), Some(vec![b'z'; 48]), "CONTROL: {} on a clean shard", key(item));
    }
    drop(clean);

    let destination = engine_in(root.path(), "cache", "indexes");
    crate::engine::recovery_sweep_compact::INSTALL_SKIPS_THE_INDEX_LOG_CHECK_FOR_PLANT.with(|cell| cell.set(plant));
    let installed = destination.install_index_bytes(SHARD, &foreign, range);
    crate::engine::recovery_sweep_compact::INSTALL_SKIPS_THE_INDEX_LOG_CHECK_FOR_PLANT.with(|cell| cell.set(false));
    let replaced = installed.is_ok() && std::fs::read(destination.index_path(SHARD)).ok().as_ref() == Some(&foreign);
    let anchor = crate::engine::base_checkpoint_anchor::read(&destination.index_path(SHARD));
    assert!(
        anchor < life.frontier.0,
        "CONTROL: the installed base's anchor {anchor} is not below the old life's frontier {}",
        life.frontier.0
    );
    let mut above = 0usize;
    destination
        .index_log_store
        .for_each_bucket_dump_record(SHARD, |record| {
            if record.dumped_wal_sequence > anchor {
                above += 1;
            }
        })
        .unwrap();
    drop(destination);

    let reopened = engine_in(root.path(), "cache", "indexes");
    let refused = !load(&reopened).status.ok;
    let (mut old, mut installed_values) = (0usize, 0usize);
    for item in 0..KEYS {
        match get(&reopened, &key(item)) {
            Some(value) if value == vec![b'b'; 48] => old += 1,
            Some(value) if value == vec![b'z'; 48] => installed_values += 1,
            _ => {}
        }
    }
    (old, installed_values, refused, above, replaced)
}

/// THE RED EVIDENCE. With the check skipped, a base built elsewhere is installed over a shard whose
/// log holds an earlier life's records, and the load folds those records over it.
///
/// What the reload reads follows from the load's fold rule (every bucket record stamped above the
/// installed anchor is folded over the installed base), so the test asserts that at least one key
/// reads the old life's value instead of the installed base's, or that the load is refused; either
/// is the defect.
#[test]
fn an_older_base_installed_over_an_old_index_log_corrupts_the_load_without_the_guard() {
    let (old, installed, refused, above, replaced) = a_foreign_base_over_an_old_life(true);
    println!(
        "PLANT: {old} of {KEYS} keys read the old life's value, {installed} read the installed base's; \
         load refused: {refused}; bucket records above the installed anchor: {above}"
    );
    assert!(replaced, "PLANT: the install did not run, so nothing was tested");
    assert!(above > 0, "no bucket record of the old life sits above the installed anchor, so nothing is folded");
    assert!(
        refused || old > 0,
        "the load neither refused nor read a single old value: the old records were not folded over the installed base"
    );
}

#[test]
fn a_base_built_elsewhere_over_the_same_old_index_log_is_refused_with_the_guard_and_the_log_is_untouched() {
    let root = tempfile::tempdir().unwrap();
    let (foreign, range) = foreign_base(root.path());
    transfer(root.path(), &engine_in(root.path(), "cache", "indexes"), || {});
    let life = old_life(root.path());
    let destination = engine_in(root.path(), "cache", "indexes");
    let before = on_disk(&destination);
    let error = destination.install_index_bytes(SHARD, &foreign, range).expect_err("the guard did not refuse");
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists, "{error}");
    assert_eq!(on_disk(&destination), before);
    drop(destination);
    let reopened = open(root.path());
    for item in 0..KEYS {
        assert_eq!(get(&reopened, &key(item)), Some(vec![b'b'; 48]), "{}", key(item));
    }
    assert_eq!(reopened.index_log_store.dumped_wal_sequence(SHARD).unwrap(), Some(life.frontier));
}
