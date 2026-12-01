// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CONTROL-STATE SERIES REOPENS WHOLE AFTER A DUMP, A RECLAIM AND A CRASH.
//!
//! No write writes a series block. Every counter arm stages the total it left in one bucket as a
//! `control_counter` outcome, and the dump writes the series block of each dirty key in the buckets
//! it captures, which anchors the key in the bucket index; the reclaim may then free the log behind
//! that dump, and the points written after it come back from the log. A reopen must serve both.
//!
//! The plant `DUMP_SKIPS_CONTROL_STATE_SERIES` makes the dump write no series block: the key is
//! never anchored, the dump carries nothing for it, and the reopen serves only the points written
//! after the dump.
//!
//! The dedup entry of a `uuid` is its own outcome (`control_uuid`) in the log, not only in the next
//! image, so a retry after a crash before the next dump counts once. The plant
//! `SKIP_CONTROL_UUID_OUTCOME` stages no such outcome, and the retry counts twice.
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

/// Writes a round, dumps and reclaims, writes a second round, crashes and reopens. Returns, per key,
/// the series before the crash and the series the reopen serves.
fn crash_after_a_dump(plant: bool) -> Vec<(String, BTreeMap<u64, i64>, BTreeMap<u64, i64>)> {
    let dir = tempfile::tempdir().unwrap();
    crate::engine::lifecycle::DUMP_SKIPS_CONTROL_STATE_SERIES.with(|cell| cell.set(plant));
    let oracle = {
        let engine = open(dir.path());
        let before = engine.block_store().stats().bytes_written;
        write_round(&engine, 0);
        assert_eq!(engine.block_store().stats().bytes_written, before, "a control-state write wrote a series block");
        assert!(dump_and_reclaim(&engine) > 0, "no log was reclaimed behind the dump, so the dump carried nothing");
        if !plant {
            assert!(
                engine.block_store().stats().bytes_written > before,
                "the dump wrote no series block, so the reopen below has nothing to read it from"
            );
        }
        // More writes on top of the dumped image, then a crash: no unload, no dump.
        write_round(&engine, 1);
        let oracle: Vec<_> = keys().iter().map(|key| series_of(&engine, key)).collect();
        assert!(oracle.iter().all(|series| series.len() >= 20), "a series is too short to mean anything: {oracle:?}");
        oracle
    };
    crate::engine::lifecycle::DUMP_SKIPS_CONTROL_STATE_SERIES.with(|cell| cell.set(false));
    let reopened = open(dir.path());
    keys()
        .into_iter()
        .zip(oracle)
        .map(|(key, wanted)| {
            let served = series_of(&reopened, &key);
            (key, wanted, served)
        })
        .collect()
}

#[test]
fn every_control_state_series_reopens_after_a_dump_a_reclaim_and_a_crash() {
    let planted = crash_after_a_dump(true);
    assert!(
        planted.iter().any(|(_, wanted, served)| wanted != served),
        "the plant's dump wrote no series block and every series still reopened, so this test cannot see the anchor"
    );
    for (key, wanted, served) in crash_after_a_dump(false) {
        assert_eq!(served, wanted, "{key}: the reopen served another series");
    }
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
        // A repeat restates the entry it matched, whatever the plant says, and that restatement
        // alone would carry the dedup across the crash: so the planted run makes no repeat.
        if !plant {
            assert_eq!(with_uuid(&engine, "retry-1"), 5, "a repeat counted before the crash");
        }
        if dump_between {
            // Enough writes behind the dump that the reclaim frees log, or the reopen below could
            // be served by the log and say nothing about the image.
            write_round(&engine, 0);
            assert!(dump_and_reclaim(&engine) > 0, "no log was reclaimed behind the dump");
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
}

/// A retried `uuid` counts once after a dump, the reclaim of the log behind it and a crash: the dedup
/// entries ride in the key's series block, which the dump writes and the reload reads. This was
/// matrixarkai/TemporalStore#3921, hidden while the dump refused every round and reclaimed nothing.
#[test]
fn a_repeated_uuid_counts_once_across_a_dump_a_reclaim_and_a_crash() {
    let once = BTreeMap::from([(5_000u64, 5i64)]);
    assert_eq!(retry_after_crash(false, true), once, "a retry after a dump and a crash counted the uuid twice");
}

/// THE PLANT for the test above: the series block states no dedup entries, so the dump carries none
/// and the retry after the reopen counts the uuid twice. Without it the test above could pass because
/// the log, not the block, restored the entry.
#[test]
fn a_series_block_without_its_dedup_entries_forgets_the_uuid() {
    let once = BTreeMap::from([(5_000u64, 5i64)]);
    crate::engine::control_state_block::BLOCK_OMITS_DEDUP.with(|cell| cell.set(true));
    let planted = retry_after_crash(false, true);
    crate::engine::control_state_block::BLOCK_OMITS_DEDUP.with(|cell| cell.set(false));
    assert_ne!(planted, once, "the block carried no dedup entries and the uuid still counted once, so the test above cannot see them");
}

/// A dump under the ASYNC config must not refuse. The series block the dump writes is addressed
/// onto a slab, not into the log: nothing on the dump thread appends a record to carry a log
/// block, so a log-addressed one would be named by the bucket index with no placement behind it and
/// every round's dump would refuse. The sync config above never reached that address.
#[test]
fn a_dump_under_the_async_config_writes_its_series_without_refusing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok,
        "the config must apply"
    );
    write_round(&engine, 0);
    let before = engine.block_store().stats().bytes_written;
    assert_eq!(engine.storage_dump_failures(), 0, "CONTROL: nothing has failed yet");
    dump_and_reclaim(&engine);
    assert_eq!(engine.storage_dump_failures(), 0, "the dump refused: a series block it wrote has no placement");
    assert!(
        engine.block_store().stats().bytes_written > before,
        "CONTROL: the dump wrote no series block, so this test saw nothing"
    );
    let oracle: Vec<_> = keys().iter().map(|key| series_of(&engine, key)).collect();
    drop(engine);
    let reopened = open(dir.path());
    for (key, wanted) in keys().iter().zip(oracle) {
        assert_eq!(series_of(&reopened, key), wanted, "{key}: the reopen served another series");
    }
}

/// THE PLANT for the test above: the dump writes the series into the log, as a write under the async
/// config does. The dump must then refuse (it counts a failure), or the test above cannot see the
/// address the series block is written to.
#[test]
fn a_series_block_written_into_the_log_makes_the_dump_refuse() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: crate::control::Config { version: 2, async_storage: true, ..Default::default() },
            })
            .ok,
        "the config must apply"
    );
    write_round(&engine, 0);
    crate::engine::lifecycle::DUMP_WRITES_SERIES_INTO_THE_LOG.with(|cell| cell.set(true));
    dump_and_reclaim(&engine);
    crate::engine::lifecycle::DUMP_WRITES_SERIES_INTO_THE_LOG.with(|cell| cell.set(false));
    assert!(
        engine.storage_dump_failures() > 0,
        "a series block in the log left the dump whole, so the async-config test above cannot see its address"
    );
}
