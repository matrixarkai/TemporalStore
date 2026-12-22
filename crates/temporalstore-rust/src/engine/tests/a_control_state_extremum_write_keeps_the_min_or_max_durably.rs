// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CONTROL-STATE MIN OR MAX WRITE KEEPS THE SMALLER OR LARGER VALUE, AND IT SURVIVES A REOPEN.
//!
//! The sum write adds to its bucket. These writes put the smaller (or larger) of the incoming value
//! and what the bucket holds, and a bucket that holds nothing takes the value as it is. What is
//! logged is the bucket's resulting value, the same record the sum write logs, so a replay installs
//! the same number and no new record kind or field exists.
#![allow(clippy::all)]
use super::*;

use crate::types::ControlStateExtremum;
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

fn write(engine: &TemporalEngine, key: &str, ts: u64, value: i64, mode: ControlStateExtremum) {
    run(
        engine,
        Command::ControlStateExtremumWrite {
            key: key.to_string(),
            timestamp_ms: ts,
            value,
            mode,
            precision_ms: None,
            ttl_ms: None,
            uuid: None,
        },
    );
}

fn read(engine: &TemporalEngine, key: &str, aggregator: &str) -> i64 {
    match run(
        engine,
        Command::ControlStateQuery {
            with_detail: false,
            key: key.to_string(),
            start_ms: 0,
            end_ms: u64::MAX,
            aggregator: aggregator.to_string(),
            precision_ms: None,
        },
    ) {
        CommandResponse::Integer { value } => value,
        other => panic!("expected Integer, got {other:?}"),
    }
}

#[test]
fn min_keeps_the_smaller_value_and_max_the_larger() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // One bucket each: the timestamps are the same, so the writes meet in one cell.
    for value in [7i64, 3, 9] {
        write(&engine, "extremum-min", 1_000, value, ControlStateExtremum::Min);
        write(&engine, "extremum-max", 1_000, value, ControlStateExtremum::Max);
    }
    assert_eq!(read(&engine, "extremum-min", "min"), 3);
    assert_eq!(read(&engine, "extremum-max", "max"), 9);
}

#[test]
fn the_first_value_is_taken_as_it_is_not_compared_with_zero() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // A cell created at zero would make a min of 5 read 0 and a max of -4 read 0.
    write(&engine, "extremum-first-min", 2_000, 5, ControlStateExtremum::Min);
    write(&engine, "extremum-first-max", 2_000, -4, ControlStateExtremum::Max);
    assert_eq!(read(&engine, "extremum-first-min", "min"), 5);
    assert_eq!(read(&engine, "extremum-first-max", "max"), -4);
}

#[test]
fn different_buckets_keep_their_own_extremum() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    write(&engine, "extremum-buckets", 1_000, 10, ControlStateExtremum::Min);
    write(&engine, "extremum-buckets", 2_000, 4, ControlStateExtremum::Min);
    write(&engine, "extremum-buckets", 2_000, 8, ControlStateExtremum::Min);
    // Two buckets: 10 and 4. The read over the window takes the smallest bucket.
    assert_eq!(read(&engine, "extremum-buckets", "min"), 4);
    assert_eq!(read(&engine, "extremum-buckets", "max"), 10);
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

/// Every key written, then every key read after a reopen with no dump and again after a dump and a
/// reclaim. A replay that re-ran the comparison against a sum, or lost the first value, would show
/// here.
#[test]
fn every_key_reads_back_the_same_after_a_reopen_and_after_a_dump() {
    let dir = tempfile::tempdir().unwrap();
    let keys: Vec<(String, i64, i64)> = (0..12i64)
        .map(|n| (format!("extremum-reopen-{n}"), 100 - n, 50 + n))
        .collect();
    {
        let engine = open(dir.path());
        for (key, low, high) in &keys {
            for value in [*high, *low, (*low + *high) / 2] {
                write(&engine, key, 5_000, value, ControlStateExtremum::Min);
            }
            for value in [*low, *high, (*low + *high) / 2] {
                write(&engine, &format!("{key}-max"), 5_000, value, ControlStateExtremum::Max);
            }
        }
    }
    for round in 0..2 {
        let engine = open(dir.path());
        for (key, low, high) in &keys {
            assert_eq!(read(&engine, key, "min"), (*low).min(*high), "{key} after reopen {round}");
            assert_eq!(
                read(&engine, &format!("{key}-max"), "max"),
                (*low).max(*high),
                "{key}-max after reopen {round}"
            );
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

/// A write that moves its bucket adds a bytes count that does not depend on how many buckets the
/// series holds, and one that does not move it adds nothing. Measured at three sizes.
#[test]
fn a_write_adds_the_same_bytes_whatever_the_size_of_the_series() {
    let mut moved = Vec::new();
    let mut unmoved = Vec::new();
    for size in [10u64, 100, 1_000] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        let key = "extremum-size-k";
        for ts in 0..size {
            write(&engine, key, 10_000 + ts, 1_000, ControlStateExtremum::Min);
        }
        let before = dir_bytes(dir.path());
        write(&engine, key, 10_000, 5, ControlStateExtremum::Min);
        let mid = dir_bytes(dir.path());
        write(&engine, key, 10_000, 6, ControlStateExtremum::Min);
        let after = dir_bytes(dir.path());
        moved.push(mid.saturating_sub(before));
        unmoved.push(after.saturating_sub(mid));
    }
    eprintln!("extremum durable bytes at 10 / 100 / 1000 buckets: moved {moved:?}, unmoved {unmoved:?}");
    assert!(moved.iter().all(|bytes| *bytes > 0), "a write that moved its bucket wrote nothing: {moved:?}");
    assert!(moved[2] <= moved[0] + 8, "a write's bytes grew with the series: {moved:?}");
    assert!(moved.iter().all(|bytes| *bytes <= 96), "a write wrote more than its own bucket: {moved:?}");
    assert!(unmoved.iter().all(|bytes| *bytes == 0), "a write that moved nothing wrote: {unmoved:?}");
}

#[test]
fn the_extremum_write_is_a_protobuf_message_and_comes_back_field_for_field() {
    for (mode, precision_ms, ttl_ms) in [
        (ControlStateExtremum::Min, Some(0u64), None),
        (ControlStateExtremum::Max, None, Some(0u64)),
        (ControlStateExtremum::Max, Some(60_000), Some(9)),
    ] {
        let command = Command::ControlStateExtremumWrite {
            key: "k".to_string(),
            timestamp_ms: 12,
            value: -9,
            mode,
            precision_ms,
            ttl_ms,
            uuid: None,
        };
        let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
        assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
    }
}
