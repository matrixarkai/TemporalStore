// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A SYNCHRONOUS HASH WRITE KEEPS ITS VALUE IN THE LOG, as a synchronous string write does.
//!
//! With value-once on, every hash write -- set, multi-set, multi-set with a deadline, increment,
//! delete -- puts its field frames (a delete, its tombstone) into the engine record it acks on and
//! writes no block-store byte. The dump moves them into blocks for the buckets it captures, and the
//! log is reclaimed behind it. Three tests:
//!
//! - placement: no block-store byte, elements log-resident, latest values after a reopen; with the
//!   switch off the same writes do write blocks (the control that keeps the first assertion honest);
//! - a raft apply takes the same placement;
//! - a dump and a log reclaim remove records, and a reopen reads every latest value.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 16;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn key(item: usize) -> String {
    format!("h-{item:03}")
}

/// Every hash write form, ending with a known latest state per key.
fn writes(item: usize) -> Vec<Command> {
    vec![
        Command::HashSet { key: key(item), field: "a".to_owned(), value: format!("a{item}").into_bytes() },
        Command::HashMultiSet {
            key: key(item),
            entries: vec![
                ("b".to_owned(), format!("b{item}").into_bytes()),
                ("c".to_owned(), format!("c{item}").into_bytes()),
                ("gone".to_owned(), b"soon".to_vec()),
            ],
        },
        Command::HashMultiSetWithTtl {
            key: key(item),
            entries: vec![("d".to_owned(), format!("d{item}").into_bytes())],
            ttl_ms: 3_600_000,
        },
        Command::HashIncrBy { key: key(item), field: "n".to_owned(), increment: item as i64 + 1 },
        Command::HashSet { key: key(item), field: "a".to_owned(), value: format!("a{item}-latest").into_bytes() },
        Command::HashDelete { key: key(item), field: "gone".to_owned() },
    ]
}

fn write_all(engine: &TemporalEngine) {
    for item in 0..KEYS {
        for command in writes(item) {
            let response = engine.execute(ExecuteRequest { shard_id: 1, command });
            assert!(response.status.ok, "hash write {item}: {:?}", response.status);
        }
    }
}

fn read_all(engine: &TemporalEngine) -> Vec<String> {
    (0..KEYS)
        .map(|item| {
            let response = engine.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::HashGetAll { key: key(item) },
            });
            assert!(response.status.ok, "hash read {item}: {:?}", response.status);
            format!("{:?}", response.response)
        })
        .collect()
}

#[test]
fn a_synchronous_hash_write_writes_no_block_and_reopens_from_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let expected = {
        let _value_once = value_once_in_test(true);
        let engine = open(dir.path());
        let before = engine.block_store.stats().bytes_written;
        write_all(&engine);
        assert_eq!(
            engine.block_store.stats().bytes_written,
            before,
            "a synchronous hash write wrote its value to a block instead of keeping it in the log"
        );
        assert!(engine.wal_resident_block_count(1) > 0, "no hash element is log-resident");
        let expected = read_all(&engine);
        // NON-VACUITY: the latest state holds the overwrite, the increment, and no deleted field.
        let response = engine.execute(ExecuteRequest { shard_id: 1,
            command: Command::HashGetAll { key: key(3) } });
        assert!(response.status.ok);
        let CommandResponse::HashEntries { entries } = response.response else {
            panic!("expected typed hash entries");
        };
        assert!(entries.iter().any(|(field, value)| field == "a" && value == b"a3-latest"));
        assert!(entries.iter().any(|(field, value)| field == "n" && value == b"4"));
        assert!(!entries.iter().any(|(field, _)| field == "soon"));
        expected
    };
    let _value_once = value_once_in_test(true);
    let reopened = open(dir.path());
    reopened.cache.invalidate_shard(1).unwrap();
    assert_eq!(read_all(&reopened), expected, "a hash value kept in the log was lost on reopen");

    // CONTROL: with the switch off the same writes write blocks.
    let control = tempfile::tempdir().unwrap();
    let _off = value_once_in_test(false);
    let engine = open(control.path());
    let before = engine.block_store.stats().bytes_written;
    write_all(&engine);
    assert!(
        engine.block_store.stats().bytes_written > before,
        "with value-once off a hash write still wrote no block, so the placement assertion proves nothing"
    );
}

#[test]
fn a_replicated_hash_write_keeps_its_value_in_the_log() {
    let _value_once = value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let before = engine.block_store.stats().bytes_written;
    let leader_stamp = crate::engine::now_ms();
    let requests = (0..KEYS)
        .flat_map(writes)
        .enumerate()
        .map(|(index, command)| (ExecuteRequest { shard_id: 1, command }, Some(leader_stamp + index as u64)))
        .collect();
    for response in engine.execute_raft_apply_batch_at(requests) {
        assert!(response.status.ok, "{response:?}");
    }
    assert_eq!(
        engine.block_store.stats().bytes_written,
        before,
        "a replicated hash write wrote its value to a block instead of keeping it in the log"
    );
    let expected = read_all(&engine);
    drop(engine);
    let reopened = open(dir.path());
    reopened.cache.invalidate_shard(1).unwrap();
    assert_eq!(read_all(&reopened), expected, "a replicated hash value was lost on reopen");
}

#[test]
fn a_dump_moves_the_hash_values_and_the_log_is_reclaimed_behind_it() {
    let _value_once = value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    write_all(&engine);
    engine.wal_store.flush(1).unwrap();
    let expected = read_all(&engine);
    let resident = engine.wal_resident_block_count(1);
    assert!(resident > 0, "nothing is log-resident, so the dump has nothing to move");

    let dumped = engine.apply_storage_lifecycle(crate::engine::reports::StorageLifecycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: 4096,
        min_undumped_wal_records: 0,
        min_undumped_wal_bytes: 0,
        ..Default::default()
    });
    assert!(dumped.dump_manifest.is_some(), "the dump wrote no manifest: selected {:?}", dumped.plan.selected_dump_buckets);
    assert!(
        engine.wal_resident_block_count(1) < resident,
        "the dump left every hash element in the log ({resident})"
    );
    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    let report = engine.apply_storage_wal_reclaim(plan);
    assert!(
        report.wal_records_removed > 0 || report.wal_segments_dropped > 0,
        "the log was not reclaimed behind the dump: {:?}",
        report.plan.blocker_reasons
    );
    engine.cache.invalidate_shard(1).unwrap();
    assert_eq!(read_all(&engine), expected, "reads changed after the dump and reclaim");

    drop(engine);
    let reopened = open(dir.path());
    assert_eq!(read_all(&reopened), expected, "reads changed after the dump, reclaim and reopen");
}
