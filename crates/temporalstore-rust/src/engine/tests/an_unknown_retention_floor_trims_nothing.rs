// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A LOADED SHARD'S RETENTION FLOOR STARTS UNKNOWN, AND AN UNKNOWN FLOOR TRIMS NOTHING.
//!
//! The floor that keeps log records live values still point at is a side entry in the log store.
//! A missing entry used to read as "nothing registered", so a trim that ran before anything
//! computed the floor removed records whose only copy was in the log. A load now marks the floor
//! unknown, an unknown floor reads as 0, and only a refresh (or an explicit set or clear) makes it
//! known. Here a trim runs straight after the writes, with no refresh: it must remove nothing, and
//! a reopen must read every key. The dead-piece drop must refuse too.
//!
//! PLANT: `ABSENT_FLOOR_IS_UNCONSTRAINED_FOR_PLANT` (per thread) reads the missing entry as unconstrained again,
//! and the same trim must then remove records.

use crate::engine::{Command, CommandResponse, ExecuteRequest, TemporalEngine};

const SHARD: u64 = 1;
const KEYS: usize = 200;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(SHARD);
    engine
}

fn value(item: usize) -> Vec<u8> {
    let mut bytes = format!("unknown-floor-{item:04}-").into_bytes();
    bytes.resize(256, (item % 251) as u8);
    bytes
}

/// Writes log-resident values on a freshly loaded shard and trims with no refresh. Returns the
/// records the trim removed and the log's last sequence.
fn trim_without_refresh(dir: &std::path::Path) -> (usize, u64) {
    let engine = open(dir);
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("unknown-floor-key-{item:04}"), value: value(item) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    let wal = engine.write_ahead_log_store();
    wal.flush(SHARD).unwrap();
    let last = wal.stats(SHARD).last_sequence;
    // NON-VACUITY: the values live in the log, so a trim past them would lose them.
    assert!(engine.registration_count_for_test(SHARD) > 0, "CONTROL: no value is log-resident");
    assert!(last > 2, "CONTROL: the log holds {last} records");
    let anchor = crate::wal::DurableIndexAnchor::proven_durable_through(SHARD, last);
    let report = wal.gc_before_sequence(SHARD, last, &anchor).unwrap();
    let (dropped, _) = wal.drop_sealed_pieces_with_no_live_value(SHARD, u64::MAX).unwrap();
    assert_eq!(dropped, 0, "the dead-piece drop ran while the floor was unknown");
    (report.records_removed, last)
}

#[test]
fn a_trim_before_the_floor_is_computed_removes_nothing_and_a_reopen_reads_every_key() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let (removed, last) = trim_without_refresh(dir.path());
    assert_eq!(removed, 0, "a trim with the floor unknown removed {removed} of {last} records");

    let reopened = open(dir.path());
    let wrong: Vec<usize> = (0..KEYS)
        .filter(|item| {
            let response = reopened.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::StringGet { key: format!("unknown-floor-key-{item:04}") },
            });
            !matches!(&response.response, CommandResponse::Bytes { value: Some(bytes) } if *bytes == value(*item))
        })
        .collect();
    assert!(wrong.is_empty(), "{} of {KEYS} keys unreadable after the reopen, first {:?}",
        wrong.len(), &wrong[..wrong.len().min(5)]);
}

#[test]
fn reading_an_absent_floor_as_unconstrained_lets_the_same_trim_remove_records() {
    let _on = crate::engine::value_once_in_test(true);
    let _plant = PlantOn::new();
    let dir = tempfile::tempdir().unwrap();
    let (removed, last) = trim_without_refresh_planted(dir.path());
    assert!(removed > 0, "PLANT: with the absent floor unconstrained the trim must remove records (0 of {last})");
}

/// The plant arm skips the dead-piece assertion: with the floor unconstrained the drop is free to
/// run, and whether it finds a dead piece depends on the roll size, not on the floor.
fn trim_without_refresh_planted(dir: &std::path::Path) -> (usize, u64) {
    let engine = open(dir);
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringSet { key: format!("unknown-floor-key-{item:04}"), value: value(item) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    let wal = engine.write_ahead_log_store();
    wal.flush(SHARD).unwrap();
    let last = wal.stats(SHARD).last_sequence;
    let anchor = crate::wal::DurableIndexAnchor::proven_durable_through(SHARD, last);
    (wal.gc_before_sequence(SHARD, last, &anchor).unwrap().records_removed, last)
}

/// Turns the plant on for this thread and off however the test ends.
struct PlantOn;

impl PlantOn {
    fn new() -> Self {
        crate::wal::ABSENT_FLOOR_IS_UNCONSTRAINED_FOR_PLANT.with(|cell| cell.set(true));
        PlantOn
    }
}

impl Drop for PlantOn {
    fn drop(&mut self) {
        crate::wal::ABSENT_FLOOR_IS_UNCONSTRAINED_FOR_PLANT.with(|cell| cell.set(false));
    }
}
