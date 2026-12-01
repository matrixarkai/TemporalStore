// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CONTROL-STATE SERIES IS WRITTEN AT THE DUMP, NOT AT WRITE TIME.
//!
//! Every counter arm stages the total it left in one bucket as a `control_counter` outcome, and the
//! series is part of the image a dump captures, which a load keeps in preference to any block. So a
//! write needs no series block, neither on a key's first write nor on a later one. The one write that
//! had nothing else to record, a repeated `uuid`, changes no point; what keeps it a repeat across a
//! crash is the first write's dedup entry, which is now its own outcome (`control_uuid`) in the log
//! and not only in the next image.
//!
//! The plant `SKIP_CONTROL_UUID_OUTCOME` stages no dedup outcome: a crash before the next dump then
//! forgets the entry, and a retry of the same `uuid` after the restart counts twice.
#![allow(clippy::all)]
use super::*;

use crate::types::CommandResponse;
use std::collections::BTreeMap;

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

fn series_of(engine: &TemporalEngine, key: &str) -> BTreeMap<u64, i64> {
    match run(
        engine,
        Command::ControlStateDetail { key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: None },
    ) {
        CommandResponse::FeaturePoints { points } => points
            .into_iter()
            .map(|point| (point.timestamp_ms, String::from_utf8(point.value).unwrap().parse::<i64>().unwrap()))
            .collect(),
        other => panic!("expected FeaturePoints, got {other:?}"),
    }
}

const FAMILIES: [ControlStateFamily; 3] =
    [ControlStateFamily::Counter, ControlStateFamily::Distinct, ControlStateFamily::Selection];

fn keys() -> Vec<String> {
    let mut keys = vec!["c".to_string()];
    keys.extend(FAMILIES.iter().map(|family| control_state_family_key(*family, "c")));
    keys
}

/// One round of writes through every counter arm and every family.
fn write_round(engine: &TemporalEngine, round: u64) {
    for step in 0..20u64 {
        let at = 1_000 + round * 7 + step * 3;
        run(engine, Command::ControlStateIncrement { key: "c".to_string(), timestamp_ms: at, amount: 1 + step as i64 });
        for family in FAMILIES {
            run(engine, Command::ControlStateSet { family, key: "c".to_string(), timestamp_ms: at, amount: 2 });
            run(
                engine,
                Command::ControlStateSetAndGetWithOptions {
                    family,
                    key: "c".to_string(),
                    timestamp_ms: at + 1,
                    amount: 3,
                    start_ms: 0,
                    end_ms: u64::MAX,
                    aggregator: "sum".to_string(),
                    precision_ms: None,
                    ttl_ms: None,
                    uuid: None,
                },
            );
        }
    }
}

fn dump_and_reclaim(engine: &TemporalEngine) -> usize {
    engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..crate::engine::reports::StorageLifecycleRequest::default()
    });
    let plan = engine.storage_wal_reclaim_plan(1, Vec::new(), Vec::new());
    engine.apply_storage_wal_reclaim(plan).wal_records_removed
}

#[test]
fn a_control_state_write_writes_no_block_and_every_series_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let oracle = {
        let engine = open(dir.path());
        let before = engine.block_store().stats().bytes_written;
        write_round(&engine, 0);
        assert_eq!(engine.block_store().stats().bytes_written, before, "a control-state write wrote a series block");
        assert!(dump_and_reclaim(&engine) > 0, "no log was reclaimed behind the dump");
        // More writes on top of the dumped image, then a crash: no unload, no dump.
        write_round(&engine, 1);
        let oracle: Vec<_> = keys().iter().map(|key| series_of(&engine, key)).collect();
        assert!(oracle.iter().all(|series| series.len() >= 20), "a series is too short to mean anything: {oracle:?}");
        oracle
    };
    let reopened = open(dir.path());
    for (key, wanted) in keys().iter().zip(&oracle) {
        assert_eq!(&series_of(&reopened, key), wanted, "{key}: the reopen served another series");
    }
    // The forced arm is the differential: the old every-write block does write.
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let before = engine.block_store().stats().bytes_written;
    crate::engine::ALWAYS_WRITE_COUNTER_BLOCK.with(|flag| flag.set(true));
    write_round(&engine, 0);
    crate::engine::ALWAYS_WRITE_COUNTER_BLOCK.with(|flag| flag.set(false));
    assert!(engine.block_store().stats().bytes_written > before, "the forced arm wrote no block, so the counter is blind");
}

fn with_uuid(engine: &TemporalEngine, uuid: &str) -> i64 {
    match run(
        engine,
        Command::ControlStateSetAndGetWithOptions {
            family: ControlStateFamily::Counter,
            key: "u".to_string(),
            timestamp_ms: 5_000,
            amount: 5,
            start_ms: 0,
            end_ms: u64::MAX,
            aggregator: "sum".to_string(),
            precision_ms: None,
            ttl_ms: None,
            uuid: Some(uuid.to_string()),
        },
    ) {
        CommandResponse::Integer { value } => value,
        other => panic!("expected Integer, got {other:?}"),
    }
}

/// Writes `uuid` once, optionally dumps, crashes, reopens and retries the same `uuid`. Returns the
/// series the retry leaves.
fn retry_after_crash(plant: bool, dump_between: bool) -> BTreeMap<u64, i64> {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        crate::engine::execute_on_shard::SKIP_CONTROL_UUID_OUTCOME.with(|cell| cell.set(plant));
        assert_eq!(with_uuid(&engine, "retry-1"), 5);
        crate::engine::execute_on_shard::SKIP_CONTROL_UUID_OUTCOME.with(|cell| cell.set(false));
        // A repeat before the crash is a no-op that writes no block.
        let before = engine.block_store().stats().bytes_written;
        assert_eq!(with_uuid(&engine, "retry-1"), 5, "a repeat counted before the crash");
        assert_eq!(engine.block_store().stats().bytes_written, before, "a repeated uuid wrote a block");
        if dump_between {
            dump_and_reclaim(&engine);
        }
    }
    let reopened = open(dir.path());
    with_uuid(&reopened, "retry-1");
    series_of(&reopened, &control_state_family_key(ControlStateFamily::Counter, "u"))
}

#[test]
fn a_repeated_uuid_counts_once_across_a_crash() {
    let once = BTreeMap::from([(5_000u64, 5i64)]);
    let planted = retry_after_crash(true, false);
    assert_ne!(planted, once, "the plant still counted once, so this test cannot see the dedup outcome");
    assert_eq!(retry_after_crash(false, false), once, "a retry after a crash counted the uuid twice");
    assert_eq!(retry_after_crash(false, true), once, "a retry after a dump and a crash counted the uuid twice");
}
