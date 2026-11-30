// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A WRITE IN THE DEFAULT MODE APPENDS AN EMPTY INDEX-LOG RECORD.
//!
//! The default load folds no command's record (base image, relocation and catalog records, WAL
//! replay from the base anchor), so a command's record carries no blocks and no key states. It is
//! still appended -- it advances the index-log sequence and its bucket's claim -- so every bound on
//! either log is unchanged.
//!
//! PLANT: `FULL_INDEX_RECORD_FOR_TEST` restores the full record, and the guard must fail.
#![allow(clippy::all)]
use super::*;

fn engine_on(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "empty-record".to_string(),
        shard_uri: "local://empty-record/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load failed: {:?}", response.status);
    engine
}

/// The blocks and key states the records these writes appended carry, and how many records.
fn what_the_writes_recorded(plant: bool) -> (usize, usize, usize) {
    crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(plant));
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            crate::engine::FULL_INDEX_RECORD_FOR_TEST.with(|cell| cell.set(false));
        }
    }
    let _reset = Reset;
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_on(dir.path());
    let before = engine.index_log_store.read_delta_records(1, 0).unwrap().len();
    for command in [
        Command::StringSet { key: "s".to_string(), value: b"v".to_vec() },
        Command::HashSet { key: "h".to_string(), field: "f".to_string(), value: b"1".to_vec() },
        Command::SetAdd { key: "set".to_string(), member: b"m".to_vec() },
        Command::SetRemove { key: "set".to_string(), member: b"m".to_vec() },
    ] {
        let response = engine.execute(ExecuteRequest { shard_id: 1, command });
        assert!(response.status.ok, "{:?}", response.status);
    }
    let records = engine.index_log_store.read_delta_records(1, 0).unwrap();
    let written = &records[before.min(records.len())..];
    let items = written.iter().map(|record| record.items.len()).sum();
    let key_states = written.iter().map(|record| record.key_states.len()).sum();
    (written.len(), items, key_states)
}

#[test]
fn a_default_write_appends_an_empty_index_record() {
    let (records, items, key_states) = what_the_writes_recorded(false);
    // DENOMINATOR: the writes still append their records, so the sequence and the claims advance.
    assert!(records >= 4, "the four writes must still append a record each, got {records}");
    assert_eq!((items, key_states), (0, 0), "a default-mode write's record carries no blocks and no key states");
}

/// PLANT for the guard above: the full foldable record is written again, and it carries blocks.
#[test]
fn a_foldable_record_fails_the_empty_record_guard() {
    let (records, items, _key_states) = what_the_writes_recorded(true);
    assert!(records >= 4, "the plant must still see the records, got {records}");
    assert!(items > 0, "the plant must restore the blocks a write records, so the guard would fail");
}
