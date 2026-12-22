// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CHANGE-COUNTING WRITE REMEMBERS THE LAST VALUE EXACTLY, AND IT SURVIVES A REOPEN.
//!
//! The key holds the last value it was given (empty means none). A write whose value differs adds 1
//! to its bucket and becomes the new last value; a write with the same value changes nothing. The
//! last value is the key's selection cell with occur time 0, so the dump, reload, reclaim and reopen
//! paths that already carry that cell carry it, and nothing is hashed: two different values never
//! compare equal.
#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 22,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn change(engine: &TemporalEngine, key: &str, ts: u64, value: &[u8]) {
    run(
        engine,
        Command::ControlStateChangeCountWrite {
            key: key.to_string(),
            timestamp_ms: ts,
            value: value.to_vec(),
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
        },
    );
}

fn changes(engine: &TemporalEngine, key: &str) -> i64 {
    match run(
        engine,
        Command::ControlStateQuery {
            with_detail: false,
            key: key.to_string(),
            start_ms: 0,
            end_ms: u64::MAX,
            aggregator: "sum".to_string(),
            precision_ms: None,
        },
    ) {
        CommandResponse::Integer { value } => value,
        other => panic!("expected Integer, got {other:?}"),
    }
}

#[test]
fn a_write_counts_only_when_its_value_differs_from_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let key = "change-basic";
    // first (counts), same (no), different (counts), same (no), back to the first (counts)
    for value in [&b"a"[..], b"a", b"b", b"b", b"a"] {
        change(&engine, key, 1_000, value);
    }
    assert_eq!(changes(&engine, key), 3);
}

#[test]
fn an_empty_value_is_unset_so_it_never_counts_against_an_unset_key() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // Empty against nothing: equal, no count.
    change(&engine, "change-empty-first", 1_000, b"");
    assert_eq!(changes(&engine, "change-empty-first"), 0);
    // A value, then empty (differs, counts), then empty again (equal, no count), then the value
    // again (differs from empty, counts).
    let key = "change-empty-after";
    for value in [&b"x"[..], b"", b"", b"x"] {
        change(&engine, key, 1_000, value);
    }
    assert_eq!(changes(&engine, key), 3);
}

#[test]
fn values_that_differ_by_one_byte_or_by_length_are_different() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let key = "change-exact";
    let long_a = vec![7u8; 4096];
    let mut long_b = long_a.clone();
    *long_b.last_mut().unwrap() = 8;
    // The values agree on every byte but the last, and one is a prefix of the other.
    for value in [&long_a[..], &long_b[..], &long_b[..4095], &long_b[..]] {
        change(&engine, key, 1_000, value);
    }
    assert_eq!(changes(&engine, key), 4);
}

#[test]
fn a_value_over_the_cap_is_refused_and_one_at_the_cap_is_taken() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    change(&engine, "change-cap", 1_000, &vec![1u8; 4096]);
    assert_eq!(changes(&engine, "change-cap"), 1);
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::ControlStateChangeCountWrite {
            key: "change-cap".to_string(),
            timestamp_ms: 1_000,
            value: vec![2u8; 4097],
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
        },
    });
    assert!(!response.status.ok);
    assert_eq!(response.status.code, "invalid_argument");
    // The refusal changed nothing: the next write of the 4096-byte value is not a change.
    change(&engine, "change-cap", 1_000, &vec![1u8; 4096]);
    assert_eq!(changes(&engine, "change-cap"), 1);
}

fn dump_and_reclaim(engine: &TemporalEngine) {
    engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
    engine.apply_storage_wal_reclaim(plan);
}

/// Twelve keys, each given a history, then the same history's next write after a reopen with no
/// dump and again after a dump and a reclaim. A last value lost in either path would make the
/// repeated value count again.
#[test]
fn every_key_remembers_its_last_value_across_a_reopen_and_a_dump() {
    let dir = tempfile::tempdir().unwrap();
    let keys: Vec<String> = (0..12).map(|n| format!("change-reopen-{n}")).collect();
    {
        let engine = open(dir.path());
        for (n, key) in keys.iter().enumerate() {
            let last = format!("value-{n}").into_bytes();
            change(&engine, key, 5_000, b"first");
            change(&engine, key, 5_000, &last);
            // The empty last value of the last key proves an empty cell reloads as unset.
            if n == 11 {
                change(&engine, key, 5_000, b"");
            }
        }
    }
    for round in 0..2 {
        let engine = open(dir.path());
        for (n, key) in keys.iter().enumerate() {
            let last = if n == 11 { Vec::new() } else { format!("value-{n}").into_bytes() };
            let before = changes(&engine, key);
            // Repeating the last value after the reopen counts nothing...
            change(&engine, key, 5_000, &last);
            assert_eq!(changes(&engine, key), before, "{key} counted its remembered value again, round {round}");
            // ...and a different value counts exactly once.
            change(&engine, key, 5_000, b"another");
            assert_eq!(changes(&engine, key), before + 1, "{key} round {round}");
            change(&engine, key, 5_000, &last);
            assert_eq!(changes(&engine, key), before + 2, "{key} round {round}");
        }
        if round == 0 {
            dump_and_reclaim(&engine);
        }
    }
}

fn dir_bytes(path: &std::path::Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let meta = entry.metadata().unwrap();
            total += if meta.is_dir() { dir_bytes(&entry.path()) } else { meta.len() };
        }
    }
    total
}

/// A write that changes the value logs its bucket total and the new last value: bytes that depend on
/// the value's length and not on how many buckets the series holds. A repeat writes nothing.
#[test]
fn a_change_adds_the_same_bytes_whatever_the_size_of_the_series() {
    let mut changed = Vec::new();
    let mut repeated = Vec::new();
    for size in [10u64, 100, 1_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let key = "change-size-k";
        for ts in 0..size {
            change(&engine, key, 10_000 + ts, if ts % 2 == 0 { b"even" } else { b"odd" });
        }
        let before = dir_bytes(dir.path());
        change(&engine, key, 10_000, b"a-new-sixteen-b!");
        let mid = dir_bytes(dir.path());
        change(&engine, key, 10_000, b"a-new-sixteen-b!");
        let after = dir_bytes(dir.path());
        changed.push(mid.saturating_sub(before));
        repeated.push(after.saturating_sub(mid));
    }
    eprintln!("change durable bytes at 10 / 100 / 1000 buckets: changed {changed:?}, repeated {repeated:?}");
    assert!(changed.iter().all(|bytes| *bytes > 0), "a change wrote nothing: {changed:?}");
    assert!(changed[2] <= changed[0] + 8, "a change's bytes grew with the series: {changed:?}");
    assert!(changed.iter().all(|bytes| *bytes <= 160), "a change wrote more than its bucket and value: {changed:?}");
    assert!(repeated.iter().all(|bytes| *bytes == 0), "a repeated value wrote: {repeated:?}");
}

#[test]
fn the_change_write_is_a_protobuf_message_and_comes_back_field_for_field() {
    for (value, precision_ms, ttl_ms) in [
        (Vec::new(), Some(0u64), None),
        (b"\x00\xffbinary".to_vec(), None, Some(0u64)),
        (vec![9u8; 4096], Some(60_000), Some(9)),
    ] {
        let command = Command::ControlStateChangeCountWrite {
            key: "k".to_string(),
            timestamp_ms: 12,
            value,
            precision_ms,
            ttl_ms,
            uuid: None,
        };
        let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
        assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
    }
}
