// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A read of a block the index names but no copy can produce answers with an error, not "not found".

use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 << 20,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn get(engine: &TemporalEngine, key: &str) -> ExecuteResponse {
    engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringGet { key: key.to_string() },
    })
}

fn address(engine: &TemporalEngine, key: &str) -> ElementEntry {
    engine
        .shards
        .with_state(1, |state| state.and_then(|shard| shard.string_address(key)))
        .expect("the key has an address")
}

/// Overwrite the middle of one block's record inside its own slab: that block's checksum fails,
/// and every other block of the slab, its header included, is untouched.
fn damage_one_block(blocks: &std::path::Path, address: &ElementEntry) {
    use std::io::{Seek, SeekFrom, Write};
    // An owned slab lives in its shard's own directory (block_store_paths::slab_path_of /
    // shard_dir), not at the blocks root.
    let path = blocks
        .join(format!("shard-{:020}", 1u64))
        .join(format!("block_segment_{:020}.seg", address.block_slab_id()));
    let mut file = std::fs::OpenOptions::new().write(true).open(&path).expect("the slab file exists");
    let middle = address.offset() + address.length() / 2;
    file.seek(SeekFrom::Start(middle)).unwrap();
    file.write_all(&[0xA5; 8]).unwrap();
    file.sync_all().unwrap();
}

/// A store whose two values live in one slab, with no other copy of them: the log's copies are
/// retired and the persistent cache is removed, so the slab is the only place either value can
/// come from.
fn two_values_only_in_their_slab(dir: &std::path::Path) -> (ElementEntry, ElementEntry) {
    let engine = open(dir);
    for (key, value) in [("damaged", b'd'), ("intact", b'i')] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: key.to_string(), value: vec![value; 512] },
        });
        assert!(response.status.ok, "{key}: {:?}", response.status);
    }
    engine.materialize_synthetic_blocks(1);
    engine.flush_shard_index(1);
    engine
        .dump_and_reclaim_index_logs_with_min_reclaimable(1, 0)
        .expect("the dump that retires the log copies ran");
    let damaged = address(&engine, "damaged");
    let intact = address(&engine, "intact");
    assert!(!crate::wal_record::is_wal_resident(damaged.block_slab_id()), "the value is still in the log");
    assert_eq!(damaged.block_slab_id(), intact.block_slab_id(), "the two values share a slab");
    drop(engine);
    let _ = std::fs::remove_dir_all(dir.join("cache"));
    (damaged, intact)
}

#[test]
fn a_read_of_a_damaged_block_answers_block_read_failed_and_never_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let (damaged, _intact) = two_values_only_in_their_slab(dir.path());
    // Damage the page after open so the read path observes the fault.
    // A corrupt slab at open can instead refuse the entire shard.
    let engine = open(dir.path());
    assert_eq!(address(&engine, "damaged"), damaged);
    damage_one_block(&dir.path().join("blocks"), &damaged);
    // PRECONDITION: the store really cannot produce the damaged block, and can produce the other.
    assert!(engine.block_store.read(&address(&engine, "damaged")).is_err(),
        "the damage did not make the block unreadable; the test would prove nothing");
    assert!(engine.block_store.read(&address(&engine, "intact")).is_ok(),
        "the damage reached the other block of the slab");

    let before = block_read_failure::total();
    let response = get(&engine, "damaged");
    assert!(!response.status.ok,
        "a read of an unreadable block answered ok with {:?}: a corrupt block read as a missing key",
        response.response);
    assert_eq!(response.status.code, "block_read_failed", "{:?}", response.status);
    assert!(response.status.message.contains(&format!("slab {}", damaged.block_slab_id())),
        "the error does not name the slab: {}", response.status.message);
    assert!(block_read_failure::total() > before, "the failed read was not counted");

    // The other block of the same slab still reads, and a key that does not exist is still "not
    // found" with an ok status: only an unreadable block is an error.
    let intact = get(&engine, "intact");
    assert!(intact.status.ok, "{:?}", intact.status);
    assert!(matches!(intact.response, CommandResponse::Bytes { value: Some(ref v) } if v == &vec![b'i'; 512]));
    let missing = get(&engine, "never-written");
    assert!(missing.status.ok, "{:?}", missing.status);
    assert!(matches!(missing.response, CommandResponse::Bytes { value: None }));
}

/// A LIVE value carried only in the log, whose record can no longer be reached, is lost exactly as a
/// torn slab block is, and is answered the same way. Only a caller that answers an unreadable block
/// itself (a declined set fold) may treat that read's `None` as anything else.
#[test]
fn a_live_value_whose_log_record_is_gone_answers_block_read_failed() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    assert!(engine.set_config(crate::control::SetConfigRequest {
        shard_id: 1,
        config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
    }).ok);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: "live".to_string(), value: vec![b'l'; 64] },
    });
    assert!(response.status.ok, "{:?}", response.status);
    let live = address(&engine, "live");
    assert!(crate::wal_record::is_wal_resident(live.block_slab_id()),
        "PRECONDITION: the value must be carried only in the log, or the test proves nothing");
    // The record answers while it is reachable.
    engine.cache.invalidate_shard(1).unwrap();
    let before_loss = get(&engine, "live");
    assert!(before_loss.status.ok, "{:?}", before_loss.status);
    assert!(matches!(before_loss.response, CommandResponse::Bytes { value: Some(ref v) } if v == &vec![b'l'; 64]),
        "{:?}", before_loss.response);

    // THE RECORD IS GONE: no registration resolves the block any more, and no cached copy holds it.
    super::block_in_wal::clear_shard(&engine.block_store, 1);
    engine.cache.invalidate_shard(1).unwrap();

    let before = block_read_failure::total();
    let lost = get(&engine, "live");
    assert!(!lost.status.ok,
        "a live value whose log record is gone answered ok with {:?}: a lost write read as a missing key",
        lost.response);
    assert_eq!(lost.status.code, "block_read_failed", "{:?}", lost.status);
    assert!(block_read_failure::total() > before, "the failed read was not counted");
}

#[test]
fn the_metric_names_unreadable_indexed_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let (damaged, _) = two_values_only_in_their_slab(dir.path());
    let engine = open(dir.path());
    assert_eq!(address(&engine, "damaged"), damaged);
    damage_one_block(&dir.path().join("blocks"), &damaged);
    let _ = get(&engine, "damaged");
    let metrics = engine.prometheus_metrics();
    let line = metrics
        .lines()
        .find(|line| line.starts_with("temporalstore_read_block_errors_total "))
        .expect("the counter is exported");
    let value: u64 = line.rsplit(' ').next().unwrap().parse().unwrap();
    assert!(value >= 1, "{line}");
}
