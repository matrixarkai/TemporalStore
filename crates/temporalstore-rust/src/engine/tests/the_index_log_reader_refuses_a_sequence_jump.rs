// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE BUCKET DUMP READER REFUSES A REPEATED OR REORDERED RECORD, AND ACCEPTS A HOLE.
//!
//! A load folds the bucket dump records of the index log in log order, and each record replaces
//! what an older one said for the keys it names. A record that repeats an earlier sequence, or that
//! comes before one already read, folds in the wrong order and builds a state no log ever held.
//! The reader now carries the last sequence it accepted across pieces and fails the load with a
//! sequence-jump error when a record does not exceed it. A jump UPWARD is healthy: the checkpoint
//! sweep rewrites the piece being written and keeps an interior subset, so sequences above the
//! truncation mark are strictly increasing but not contiguous.
//!
//! WHAT THIS DRIVES. A hash is rewritten and dumped three times, so the log holds three bucket
//! dump records for it. Then the piece file is edited with the framing helpers:
//! - a HOLE (the middle record removed): the load succeeds and every field reads the last value;
//! - a DUPLICATE (a record repeated): the load fails with `index_log_bucket_dump_corruption` and a
//!   message naming both sequences;
//! - a REORDERED pair: the same refusal.
//!
//! PLANT: `INDEX_LOG_JUMP_CHECK_OFF_FOR_PLANT` turns the check off; the damaged logs then load, and
//! the reordered one reads back stale values, which is the loss the check exists to refuse.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const FIELDS: usize = 12;
const ROUNDS: usize = 3;

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    )
}

/// Loads the shard and returns the engine with the load's status.
fn load(dir: &std::path::Path) -> (TemporalEngine, crate::types::Status) {
    let engine = engine_at(dir);
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "sequence-jump".to_string(),
        shard_uri: "local://sequence-jump/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    (engine, response.status)
}

fn field_name(field: usize) -> String {
    format!("f{field:02}")
}

fn value(round: usize, field: usize) -> Vec<u8> {
    format!("round-{round}-{field}").into_bytes()
}

/// Writes the hash three times, dumping after each, and returns the sequences of the bucket dump
/// records the log holds, oldest first.
fn build(dir: &std::path::Path) -> Vec<u64> {
    let (engine, status) = load(dir);
    assert!(status.ok, "load shard {SHARD}: {status:?}");
    let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
    for round in 0..ROUNDS {
        let response = engine.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::HashMultiSet {
                key: "kept-hash".to_string(),
                entries: (0..FIELDS).map(|field| (field_name(field), value(round, field))).collect(),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
        engine.write_ahead_log_store().flush(SHARD).unwrap();
        engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
    }
    let mut sequences = Vec::new();
    engine
        .index_log_store
        .for_each_bucket_dump_record(SHARD, |record| sequences.push(record.sequence))
        .unwrap();
    sequences
}

/// The shard's log file: the one piece being written (the test never fills a piece).
fn log_file(dir: &std::path::Path) -> std::path::PathBuf {
    fn walk(at: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(at) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&format!("shard-{SHARD}.indexlog.")) && name.ends_with(".bin"))
            {
                out.push(path);
            }
        }
    }
    let mut found = Vec::new();
    walk(dir, &mut found);
    assert_eq!(found.len(), 1, "expected one index log piece, found {found:?}");
    found.pop().unwrap()
}

fn read_payloads(path: &std::path::Path) -> Vec<Vec<u8>> {
    let mut reader = std::io::BufReader::new(std::fs::File::open(path).unwrap());
    let mut payloads = Vec::new();
    while let Some((_, payload)) = crate::log_framing::read_frame(&mut reader).expect("frame") {
        payloads.push(payload);
    }
    payloads
}

fn write_payloads(path: &std::path::Path, payloads: &[Vec<u8>]) {
    let mut bytes = Vec::new();
    for payload in payloads {
        bytes.extend_from_slice(&crate::log_framing::encode_record(payload));
    }
    std::fs::write(path, bytes).unwrap();
}

/// Positions, in the file, of the bucket dump records.
fn dump_positions(payloads: &[Vec<u8>]) -> Vec<usize> {
    payloads
        .iter()
        .enumerate()
        .filter(|(_, payload)| {
            crate::index_log::index_payload_shape(payload) == Some(crate::index_log::INDEX_LOG_SHAPE_BUCKET_DUMP)
        })
        .map(|(at, _)| at)
        .collect()
}

#[derive(Clone, Copy)]
enum Damage {
    /// The middle bucket dump record removed.
    Hole,
    /// The middle bucket dump record written twice in a row.
    Duplicate,
    /// The first and the middle bucket dump records exchanged.
    ReorderFirstTwo,
    /// The middle and the last bucket dump records exchanged.
    ReorderLastTwo,
}

/// Builds a log, damages it, and returns (the sequences of its bucket dump records before the
/// damage, the directory).
fn damaged(damage: Damage) -> (Vec<u64>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let sequences = build(dir.path());
    let path = log_file(dir.path());
    let mut payloads = read_payloads(&path);
    let at = dump_positions(&payloads);
    assert!(at.len() >= ROUNDS, "CONTROL: the log holds {} bucket dump records, need {ROUNDS}", at.len());
    assert_eq!(sequences.len(), at.len(), "CONTROL: the reader and the file disagree on the record count");
    match damage {
        Damage::Hole => {
            payloads.remove(at[1]);
        }
        Damage::Duplicate => {
            let copy = payloads[at[1]].clone();
            payloads.insert(at[1] + 1, copy);
        }
        Damage::ReorderFirstTwo => payloads.swap(at[0], at[1]),
        Damage::ReorderLastTwo => payloads.swap(at[1], at[2]),
    }
    write_payloads(&path, &payloads);
    (sequences, dir)
}

/// How many fields of the hash do not read back the last round's value.
fn wrong_fields(engine: &TemporalEngine) -> usize {
    (0..FIELDS)
        .filter(|field| {
            let response = engine.execute(ExecuteRequest {
                shard_id: SHARD,
                command: Command::HashGet { key: "kept-hash".to_string(), field: field_name(*field) },
            });
            let got = match response.response {
                CommandResponse::Bytes { value } if response.status.ok => value,
                _ => None,
            };
            got != Some(value(ROUNDS - 1, *field))
        })
        .count()
}

#[test]
fn an_untouched_log_with_several_dumps_loads_and_every_field_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let sequences = build(dir.path());
    assert!(sequences.len() >= ROUNDS, "CONTROL: only {} bucket dump records", sequences.len());
    let (engine, status) = load(dir.path());
    assert!(status.ok, "a healthy log was refused: {status:?}");
    assert_eq!(wrong_fields(&engine), 0);
}

#[test]
fn a_hole_between_kept_records_is_healthy_and_every_field_reads_back() {
    let (sequences, dir) = damaged(Damage::Hole);
    println!("BUCKET DUMP SEQUENCES before the hole: {sequences:?}");
    let (engine, status) = load(dir.path());
    assert!(status.ok, "a log with a hole between kept records was refused: {status:?}");
    assert_eq!(wrong_fields(&engine), 0, "a hole between kept records lost a field");
}

fn refused(damage: Damage, found_at: usize, previous_at: usize) {
    let (sequences, dir) = damaged(damage);
    let (_engine, status) = load(dir.path());
    assert!(!status.ok, "a damaged log loaded: sequences {sequences:?}");
    assert_eq!(status.code, "index_log_bucket_dump_corruption", "{status:?}");
    let message = &status.message;
    assert!(message.contains("sequence jump"), "the message does not say jump: {message}");
    assert!(message.contains(&format!("shard {SHARD}")), "the message does not name the shard: {message}");
    assert!(message.contains(".indexlog."), "the message does not name the piece: {message}");
    let found = sequences[found_at];
    let previous = sequences[previous_at];
    assert!(
        message.contains(&format!("record {found} follows record {previous}")),
        "the message does not name the two sequences {found} and {previous}: {message}"
    );
}

#[test]
fn a_repeated_record_fails_the_load_naming_both_sequences() {
    // ... s, s: the second copy of the middle record follows the first.
    refused(Damage::Duplicate, 1, 1);
}

#[test]
fn a_reordered_pair_fails_the_load_naming_both_sequences() {
    // The middle and the last exchanged: the middle record is read after the last one.
    refused(Damage::ReorderLastTwo, 1, 2);
}

#[test]
fn a_reordered_first_pair_fails_the_load_naming_both_sequences() {
    // The first and the middle exchanged: the first record is read after the middle one.
    refused(Damage::ReorderFirstTwo, 0, 1);
}

// Disabling the reader check exposes a second ordering assertion in the debug
// fold. Release builds reach the stale read below. Restore the switch on unwind.
fn with_the_check_off<T>(run: impl FnOnce() -> T) -> T {
    use crate::index_log::INDEX_LOG_JUMP_CHECK_OFF_FOR_PLANT as CHECK_OFF;
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            CHECK_OFF.with(|cell| cell.set(self.0));
        }
    }
    let _restore = Restore(CHECK_OFF.with(|cell| cell.replace(true)));
    run()
}

#[test]
#[cfg_attr(debug_assertions, should_panic(expected = "bucket dump records must fold oldest first"))]
fn a_planted_log_with_the_check_off_loads_a_repeated_record_without_an_error() {
    let (_, dir) = damaged(Damage::Duplicate);
    let (_engine, status) = with_the_check_off(|| load(dir.path()));
    assert!(status.ok, "PLANT: with the check off the repeated record still failed the load: {status:?}");
}

#[test]
#[cfg_attr(debug_assertions, should_panic(expected = "bucket dump records must fold oldest first"))]
fn a_planted_log_with_the_check_off_folds_a_reordered_pair_and_reads_stale_values() {
    let (_, dir) = damaged(Damage::ReorderLastTwo);
    let (engine, status) = with_the_check_off(|| load(dir.path()));
    assert!(status.ok, "PLANT: with the check off the reordered pair still failed the load: {status:?}");
    let wrong = wrong_fields(&engine);
    println!("REORDERED PAIR, CHECK OFF: {wrong} of {FIELDS} fields read a stale value");
    assert!(wrong > 0, "PLANT: the reordered log folded without a visible loss, so the test cannot see what the check refuses");
}
