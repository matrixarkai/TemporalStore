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
    let path = blocks.join(format!("block_segment_{:020}.seg", address.block_slab_id()));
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
    damage_one_block(&dir.path().join("blocks"), &damaged);
    let engine = open(dir.path());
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

#[test]
fn the_metric_names_unreadable_indexed_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let (damaged, _) = two_values_only_in_their_slab(dir.path());
    damage_one_block(&dir.path().join("blocks"), &damaged);
    let engine = open(dir.path());
    let _ = get(&engine, "damaged");
    let metrics = engine.prometheus_metrics();
    let line = metrics
        .lines()
        .find(|line| line.starts_with("temporalstore_read_block_errors_total "))
        .expect("the counter is exported");
    let value: u64 = line.rsplit(' ').next().unwrap().parse().unwrap();
    assert!(value >= 1, "{line}");
}
