// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A REPEATED `uuid` ON A PLAIN CONTROL-STATE WRITE COUNTS ONCE, ACROSS A CRASH AND A DUMP.
//!
//! The sum, distinct, min/max and change-counting writes take a `uuid`. A write whose `uuid` was
//! already seen on its key inside the dedup window writes nothing, so a queue that delivers a
//! request twice counts it once. The ledger entry is logged, so it holds across a restart, and it
//! rides in the dump, so it holds across a dump and a reclaim.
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

#[derive(Clone, Copy, Debug)]
enum Kind {
    Sum,
    Distinct,
    Min,
    Changes,
}

const KINDS: [Kind; 4] = [Kind::Sum, Kind::Distinct, Kind::Min, Kind::Changes];

/// The `n`th (0 or 1) write of a kind. Two writes with one `uuid` must leave what the first alone
/// leaves; the same two writes with no `uuid` must leave something else, so the read below can tell
/// the two apart.
fn write(engine: &TemporalEngine, kind: Kind, key: &str, uuid: Option<&str>, n: usize) {
    let uuid = uuid.map(str::to_string);
    let command = match kind {
        Kind::Sum => Command::ControlStateIncrementWithOptions {
            key: key.to_string(),
            timestamp_ms: 5_000,
            amount: [3, 4][n],
            precision_ms: None,
            ttl_ms: None,
            uuid,
        },
        Kind::Distinct => Command::ControlStateChangeAdd {
            values: Vec::new(), dont_upgrade: None,
            key: key.to_string(),
            timestamp_ms: 5_000,
            value: [b"x".to_vec(), b"y".to_vec()][n].clone(),
            precision_ms: None,
            ttl_ms: None,
            uuid,
        },
        Kind::Min => Command::ControlStateExtremumWrite {
            key: key.to_string(),
            timestamp_ms: 5_000,
            value: [5, 2][n],
            mode: crate::types::ControlStateExtremum::Min,
            precision_ms: None,
            ttl_ms: None,
            uuid,
        },
        Kind::Changes => Command::ControlStateChangeCountWrite {
            key: key.to_string(),
            timestamp_ms: 5_000,
            value: [b"a".to_vec(), b"b".to_vec()][n].clone(),
            precision_ms: None,
            ttl_ms: None,
            uuid,
        },
    };
    run(engine, command);
}

fn read(engine: &TemporalEngine, kind: Kind, key: &str) -> i64 {
    let aggregator = match kind {
        Kind::Sum | Kind::Changes => "sum",
        Kind::Distinct => "change",
        Kind::Min => "min",
    };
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

/// What the key reads after the first write alone, and after both writes counted separately.
fn once_and_twice(kind: Kind) -> (i64, i64) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    write(&engine, kind, "once", None, 0);
    let once = read(&engine, kind, "once");
    write(&engine, kind, "twice", None, 0);
    write(&engine, kind, "twice", None, 1);
    (once, read(&engine, kind, "twice"))
}

#[test]
fn a_repeated_uuid_counts_once_and_the_reads_can_tell() {
    for kind in KINDS {
        let (once, twice) = once_and_twice(kind);
        assert_ne!(once, twice, "{kind:?}: the two writes read alike, so this test cannot see a dedup");
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        write(&engine, kind, "same", Some("u-1"), 0);
        write(&engine, kind, "same", Some("u-1"), 1);
        assert_eq!(read(&engine, kind, "same"), once, "{kind:?}: a repeated uuid counted twice");
        // A different uuid, no uuid and an empty uuid are all different requests.
        for (name, uuid) in [("other", Some("u-2")), ("none", None), ("empty", Some(""))] {
            write(&engine, kind, name, Some("u-1"), 0);
            write(&engine, kind, name, uuid, 1);
            assert_eq!(read(&engine, kind, name), twice, "{kind:?}: {name} was taken for a repeat");
        }
    }
}

/// The same `uuid` on two different keys is two requests.
#[test]
fn the_ledger_is_per_key() {
    for kind in KINDS {
        let (once, _) = once_and_twice(kind);
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path());
        write(&engine, kind, "left", Some("shared"), 0);
        write(&engine, kind, "right", Some("shared"), 0);
        assert_eq!(read(&engine, kind, "left"), once, "{kind:?}");
        assert_eq!(read(&engine, kind, "right"), once, "{kind:?}: another key's uuid suppressed this write");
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

/// Writes the first request, optionally dumps behind it, crashes, reopens and delivers the second
/// request with the same `uuid`. Returns what the key reads.
fn retry_after_crash(kind: Kind, plant: bool, dump_between: bool) -> i64 {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        crate::engine::execute_on_shard::SKIP_CONTROL_UUID_OUTCOME.with(|cell| cell.set(plant));
        write(&engine, kind, "retry", Some("u-1"), 0);
        if dump_between {
            // Enough other writes behind the dump that the reclaim frees log, or the reopen would be
            // served by the log and say nothing about the image.
            for step in 0..30u64 {
                run(
                    &engine,
                    Command::ControlStateIncrement { key: "filler".to_string(), timestamp_ms: 1_000 + step, amount: 1 },
                );
            }
            assert!(dump_and_reclaim(&engine) > 0, "no log was reclaimed behind the dump");
        }
    }
    crate::engine::execute_on_shard::SKIP_CONTROL_UUID_OUTCOME.with(|cell| cell.set(false));
    let reopened = open(dir.path());
    write(&reopened, kind, "retry", Some("u-1"), 1);
    read(&reopened, kind, "retry")
}

#[test]
fn a_repeated_uuid_counts_once_across_a_crash_and_the_plant_proves_the_log_carried_it() {
    for kind in KINDS {
        let (once, twice) = once_and_twice(kind);
        assert_eq!(
            retry_after_crash(kind, true, false),
            twice,
            "{kind:?}: the plant still counted once, so this test cannot see the dedup outcome"
        );
        assert_eq!(retry_after_crash(kind, false, false), once, "{kind:?}: a retry after a crash counted twice");
    }
}

#[test]
fn a_repeated_uuid_counts_once_across_a_dump_a_reclaim_and_a_crash() {
    for kind in KINDS {
        let (once, _) = once_and_twice(kind);
        assert_eq!(
            retry_after_crash(kind, false, true),
            once,
            "{kind:?}: a retry after a dump, a reclaim and a crash counted twice"
        );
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

/// What a `uuid` adds to a write: its ledger entry, which does not depend on how many buckets the key
/// holds. Measured at three series sizes as the bytes per write that twenty writes each carrying its
/// own 12-byte `uuid` add beyond the same twenty writes without one.
#[test]
fn a_uuid_adds_the_same_bytes_whatever_the_size_of_the_series() {
    // The log record of a write is its protobuf command plus, for a uuid, one ledger outcome. Both
    // are functions of the key and the uuid alone, so the bytes a uuid adds cannot depend on how
    // many buckets the series holds. Measured on the encoded command, at three key lengths that
    // stand for three series, and on the directory growth of twenty writes at three series sizes.
    use prost::Message as _;
    const WRITES: u64 = 20;
    let mut command_delta = Vec::new();
    for size in [10usize, 100, 1_000] {
        let write = |uuid: Option<String>| Command::ControlStateIncrementWithOptions {
            key: "size-k".to_string(),
            timestamp_ms: 10_000 + size as u64,
            amount: 1,
            precision_ms: None,
            ttl_ms: None,
            uuid,
        };
        let plain = crate::shared_store::command_to_sdk_proto(&write(None)).unwrap().encoded_len();
        let with = crate::shared_store::command_to_sdk_proto(&write(Some("uuid-0000001".to_string())))
            .unwrap()
            .encoded_len();
        command_delta.push(with - plain);
    }
    eprintln!("uuid bytes added to the encoded command, at 10 / 100 / 1000 buckets: {command_delta:?}");
    assert!(command_delta.iter().all(|bytes| *bytes == command_delta[0] && *bytes > 0 && *bytes <= 16));

    let mut per_write = Vec::new();
    for size in [10u64, 100, 1_000] {
        let mut added = Vec::new();
        for with_uuid in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let engine = open(dir.path());
            for ts in 0..size {
                run(
                    &engine,
                    Command::ControlStateIncrementWithOptions {
                        key: "size-k".to_string(),
                        timestamp_ms: 10_000 + ts,
                        amount: 1,
                        precision_ms: None,
                        ttl_ms: None,
                        uuid: None,
                    },
                );
            }
            let before = dir_bytes(dir.path());
            for n in 0..WRITES {
                run(
                    &engine,
                    Command::ControlStateIncrementWithOptions {
                        key: "size-k".to_string(),
                        timestamp_ms: 10_000 + n,
                        amount: 1,
                        precision_ms: None,
                        ttl_ms: None,
                        uuid: with_uuid.then(|| format!("uuid-{n:07}")),
                    },
                );
            }
            added.push(dir_bytes(dir.path()).saturating_sub(before));
        }
        per_write.push(added[1].saturating_sub(added[0]) / WRITES);
    }
    eprintln!("directory bytes per uuid write beyond the same write without one, at 10 / 100 / 1000 buckets: {per_write:?}");
    assert!(per_write[2] <= per_write[0] + 16, "a uuid's bytes grew with the series: {per_write:?}");
    assert!(per_write.iter().all(|bytes| *bytes <= 96), "a uuid wrote more than its own ledger entry: {per_write:?}");
}

#[test]
fn the_uuid_rides_the_protobuf_message_and_comes_back_field_for_field() {
    for uuid in [None, Some(String::new()), Some("a-uuid".to_string())] {
        let commands = [
            Command::ControlStateIncrementWithOptions {
                key: "k".to_string(),
                timestamp_ms: 1,
                amount: 2,
                precision_ms: None,
                ttl_ms: None,
                uuid: uuid.clone(),
            },
            Command::ControlStateChangeAdd {
                values: Vec::new(), dont_upgrade: None,
                key: "k".to_string(),
                timestamp_ms: 1,
                value: b"v".to_vec(),
                precision_ms: None,
                ttl_ms: None,
                uuid: uuid.clone(),
            },
            Command::ControlStateExtremumWrite {
                key: "k".to_string(),
                timestamp_ms: 1,
                value: 7,
                mode: crate::types::ControlStateExtremum::Max,
                precision_ms: None,
                ttl_ms: None,
                uuid: uuid.clone(),
            },
            Command::ControlStateChangeCountWrite {
                key: "k".to_string(),
                timestamp_ms: 1,
                value: b"v".to_vec(),
                precision_ms: None,
                ttl_ms: None,
                uuid: uuid.clone(),
            },
        ];
        for command in commands {
            let proto = crate::shared_store::command_to_sdk_proto(&command).expect("must have a protobuf encoding");
            assert_eq!(crate::sdk::sdk_command_to_types(proto).unwrap(), command);
        }
    }
}
