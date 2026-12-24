// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE MANAGER'S DEL OP REMOVES NAMED ENTRIES AND THE REMOVAL SURVIVES A REOPEN.
//!
//! Mirrors the other implementation's `Manager`/`CPCManager` DEL: named field keys (the exact
//! packed series keys, as `FIELD_LIST`/`QUERY` already read and write them) are removed from the
//! chosen family's series, and the removal is a durable write like any other control-state write,
//! not a cache-only trim: it must still be gone after a crash and a reopen.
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

fn field_keys(engine: &TemporalEngine, key: &str, is_distinct: bool) -> Vec<String> {
    match run(
        engine,
        Command::ControlStateManager {
            key: key.to_string(),
            op_type: Some("FIELD_LIST".to_string()),
            field_list: Vec::new(),
            start_offset: "0".to_string(),
            end_offset: u64::MAX.to_string(),
            is_distinct,
        },
    ) {
        CommandResponse::HashEntries { entries } => {
            let value = entries
                .into_iter()
                .find(|(field, _)| field == "key_list")
                .map(|(_, value)| String::from_utf8(value).unwrap())
                .unwrap_or_default();
            if value.is_empty() {
                Vec::new()
            } else {
                value.split(',').map(str::to_string).collect()
            }
        }
        other => panic!("expected HashEntries, got {other:?}"),
    }
}

#[test]
fn del_removes_the_named_entries_and_leaves_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let key = "manager-del-k";
    for ts in [100u64, 200, 300] {
        run(
            &engine,
            Command::ControlStateSet { family: ControlStateFamily::Counter, key: key.to_string(), timestamp_ms: ts, amount: 1 },
        );
    }
    let before = field_keys(&engine, key, false);
    assert_eq!(before.len(), 3, "{before:?}");
    let to_delete = before[1].clone();

    run(
        &engine,
        Command::ControlStateManagerWrite {
            key: key.to_string(),
            op_type: "DEL".to_string(),
            field_list: vec![to_delete.clone()],
            is_distinct: false,
        },
    );

    let after = field_keys(&engine, key, false);
    assert_eq!(after.len(), 2, "{after:?}");
    assert!(!after.contains(&to_delete), "{after:?} still has {to_delete}");
}

#[test]
fn del_survives_a_crash_and_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let key = "manager-del-reopen-k";
    let to_delete;
    {
        let engine = open(dir.path());
        run(
            &engine,
            Command::ControlStateSet { family: ControlStateFamily::Counter, key: key.to_string(), timestamp_ms: 10, amount: 1 },
        );
        run(
            &engine,
            Command::ControlStateSet { family: ControlStateFamily::Counter, key: key.to_string(), timestamp_ms: 20, amount: 1 },
        );
        to_delete = field_keys(&engine, key, false)[0].clone();
        run(
            &engine,
            Command::ControlStateManagerWrite {
                key: key.to_string(),
                op_type: "DEL".to_string(),
                field_list: vec![to_delete.clone()],
                is_distinct: false,
            },
        );
    }
    // Crash: a fresh engine over the same directories, no dump, no graceful shutdown in between --
    // the DEL must be in the log like any other write, not only applied to the in-memory series.
    let engine = open(dir.path());
    let after = field_keys(&engine, key, false);
    assert_eq!(after.len(), 1, "{after:?}");
    assert!(!after.contains(&to_delete), "{after:?} still has {to_delete}");
}

fn set_counter(engine: &TemporalEngine, key: &str, ts: u64) {
    run(
        engine,
        Command::ControlStateSet { family: ControlStateFamily::Counter, key: key.to_string(), timestamp_ms: ts, amount: 1 },
    );
}

fn del(engine: &TemporalEngine, key: &str, fields: Vec<String>) -> i64 {
    match run(
        engine,
        Command::ControlStateManagerWrite { key: key.to_string(), op_type: "DEL".to_string(), field_list: fields, is_distinct: false },
    ) {
        CommandResponse::Integer { value } => value,
        other => panic!("expected Integer, got {other:?}"),
    }
}

/// A delete is in the log, so it is removed again on replay. With the replay planted to ignore the
/// removal the deleted bucket comes back, which is what proves the test reads the replay path.
fn crash_after_a_delete(plant: bool) -> (Vec<String>, String) {
    let dir = tempfile::tempdir().unwrap();
    let key = "manager-del-plant-k";
    let deleted;
    {
        let engine = open(dir.path());
        for ts in [1_000u64, 2_000, 3_000, 4_000] {
            set_counter(&engine, key, ts);
        }
        deleted = field_keys(&engine, key, false)[2].clone();
        assert_eq!(del(&engine, key, vec![deleted.clone()]), 1);
    }
    crate::engine::execute_on_shard::REPLAY_IGNORES_CONTROL_REMOVAL.with(|cell| cell.set(plant));
    let reopened = open(dir.path());
    crate::engine::execute_on_shard::REPLAY_IGNORES_CONTROL_REMOVAL.with(|cell| cell.set(false));
    (field_keys(&reopened, key, false), deleted)
}

#[test]
fn a_replay_that_ignores_the_removal_brings_the_deleted_bucket_back() {
    let (served, deleted) = crash_after_a_delete(true);
    assert!(served.contains(&deleted), "the plant changed nothing: {served:?}");
    let (served, deleted) = crash_after_a_delete(false);
    assert_eq!(served.len(), 3, "{served:?}");
    assert!(!served.contains(&deleted), "{served:?} still has {deleted}");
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

#[test]
fn a_delete_before_a_dump_and_a_delete_after_one_both_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let key = "manager-del-dump-k";
    let (first, second);
    {
        let engine = open(dir.path());
        for ts in [1_000u64, 2_000, 3_000, 4_000, 5_000] {
            set_counter(&engine, key, ts);
        }
        let all = field_keys(&engine, key, false);
        first = all[0].clone();
        second = all[4].clone();
        assert_eq!(del(&engine, key, vec![first.clone()]), 1);
        // The dump carries the series without the first bucket and the log behind it is freed.
        dump_and_reclaim(&engine);
        assert_eq!(del(&engine, key, vec![second.clone()]), 1);
        // Deleting what is already gone changes nothing and says so.
        assert_eq!(del(&engine, key, vec![first.clone(), "999999999".to_string(), "not-a-number".to_string()]), 0);
    }
    let engine = open(dir.path());
    let served = field_keys(&engine, key, false);
    assert_eq!(served.len(), 3, "{served:?}");
    assert!(!served.contains(&first) && !served.contains(&second), "{served:?}");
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

/// The bytes one DEL adds do not depend on how many buckets the series holds: it logs the removed
/// bucket, not the series. Measured at three sizes.
#[test]
fn a_delete_writes_the_same_bytes_whatever_the_size_of_the_series() {
    let mut grown = Vec::new();
    for size in [10u64, 100, 1_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let key = "manager-del-size-k";
        for ts in 0..size {
            set_counter(&engine, key, 10_000 + ts);
        }
        let victim = field_keys(&engine, key, false)[0].clone();
        let before = dir_bytes(dir.path());
        assert_eq!(del(&engine, key, vec![victim]), 1);
        let after = dir_bytes(dir.path());
        grown.push(after.saturating_sub(before));
    }
    eprintln!("DEL durable bytes at 10 / 100 / 1000 buckets: {grown:?}");
    assert!(grown.iter().all(|bytes| *bytes > 0), "a delete wrote nothing durable: {grown:?}");
    // Flat: 100x the buckets adds no more than a couple of bytes of length and counter width, and a
    // whole-series rewrite would add thousands.
    assert!(grown[2] <= grown[0] + 8, "a delete's bytes grew with the series: {grown:?}");
    assert!(grown.iter().all(|bytes| *bytes <= 64), "a delete wrote more than its own removal: {grown:?}");
}

#[test]
fn the_manager_write_is_a_protobuf_message_and_comes_back_field_for_field() {
    let command = Command::ControlStateManagerWrite {
        key: "k".to_string(),
        op_type: "DEL".to_string(),
        field_list: vec!["12".to_string(), "34".to_string()],
        is_distinct: true,
    };
    let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
    assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
}

#[test]
fn an_unknown_op_and_an_empty_field_list_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for (op, fields) in [("FULLGC", vec!["1".to_string()]), ("DEL", Vec::new())] {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::ControlStateManagerWrite {
                key: "k".to_string(),
                op_type: op.to_string(),
                field_list: fields,
                is_distinct: false,
            },
        });
        assert!(!response.status.ok, "{op} was accepted");
        assert_eq!(response.status.code, "invalid_argument");
    }
}
