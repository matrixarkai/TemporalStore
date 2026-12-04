// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A CLEAN BUCKET IS RE-RECORDED BY A COMPARE-AND-APPEND, AND THE OLDER RECORDS BECOME DEAD.
//!
//! A bucket record pins the index-log prefix it sits in until a base covers it. A clean bucket can be
//! recorded again from its in-memory state (`redump_clean_bucket`); the new record supersedes every
//! older one of that bucket, so the ledger forgets them and the collector may take the prefix.
//!
//! WHAT THESE DRIVE. Keys of each model are written and dumped (bucket records, no base). Every
//! bucket that has a record is re-dumped, the ledger is checked, the WAL is reclaimed, the index log
//! is collected up to the oldest of the new records (so the older records are gone from disk, which is
//! asserted), and the engine is reopened: every key must read back exactly, elements included.
//!
//! PLANTS: `REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT` (a write after the re-dump is lost on reopen),
//! `REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT` (an older capture lands after a newer record and wins),
//! and `DROP_CARRIED_CONTAINER_ELEMENTS` (the shared record body carries no element row).
#![allow(clippy::all)]
use super::*;
use crate::engine::bucket_redump_methods::{
    RedumpOutcome, BEFORE_REDUMP_APPEND, REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT,
    REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT,
};
use std::collections::{BTreeMap, BTreeSet};

const SHARD: u64 = 1;
const KEYS: usize = 16;
const ELEMENTS: usize = 5;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "a-clean-bucket-is-re-recorded".to_string(),
        shard_uri: "local://a-clean-bucket-is-re-recorded/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 63,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    let config = crate::control::Config { version: 2, async_storage: true, ..Default::default() };
    assert!(engine.set_config(crate::control::SetConfigRequest { shard_id: SHARD, config }).ok);
    engine
}

#[derive(Clone, Copy, Debug)]
enum Model {
    Str,
    Hash,
    Set,
    ZSet,
    List,
}

impl Model {
    fn name(self) -> &'static str {
        match self {
            Model::Str => "str",
            Model::Hash => "hash",
            Model::Set => "set",
            Model::ZSet => "zset",
            Model::List => "list",
        }
    }
}

fn key(model: Model, item: usize) -> String {
    format!("redump-{}-{item:03}", model.name())
}

fn string_value(item: usize) -> Vec<u8> {
    format!("string-value-{item}-{}", "x".repeat(40)).into_bytes()
}

fn member(model: Model, item: usize, element: usize) -> Vec<u8> {
    format!("{}-{item}-m{element}", model.name()).into_bytes()
}

fn field_value(item: usize, element: usize) -> Vec<u8> {
    format!("hash-value-{item}-{element}").into_bytes()
}

fn field_name(element: usize) -> String {
    format!("f{element:02}")
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

fn try_run(engine: &TemporalEngine, command: Command) -> Option<CommandResponse> {
    let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
    response.status.ok.then_some(response.response)
}

fn write(engine: &TemporalEngine, model: Model, item: usize) {
    let key = key(model, item);
    match model {
        Model::Str => {
            run(engine, Command::StringSet { key, value: string_value(item) });
        }
        Model::Hash => {
            run(
                engine,
                Command::HashMultiSet {
                    key,
                    entries: (0..ELEMENTS).map(|e| (field_name(e), field_value(item, e))).collect(),
                },
            );
        }
        Model::Set => {
            for e in 0..ELEMENTS {
                run(engine, Command::SetAdd { key: key.clone(), member: member(model, item, e) });
            }
        }
        Model::ZSet => {
            for e in 0..ELEMENTS {
                run(
                    engine,
                    Command::ZSetAdd { key: key.clone(), member: member(model, item, e), score: e as f64 },
                );
            }
        }
        Model::List => {
            for e in 0..ELEMENTS {
                run(
                    engine,
                    Command::ListPush { key: key.clone(), member: member(model, item, e), left: false },
                );
            }
        }
    }
}

/// Whether the key reads back with exactly what was written, every element included.
fn exact(engine: &TemporalEngine, model: Model, item: usize) -> bool {
    let key = key(model, item);
    let expected_members: Vec<Vec<u8>> = (0..ELEMENTS).map(|e| member(model, item, e)).collect();
    match model {
        Model::Str => matches!(
            try_run(engine, Command::StringGet { key }),
            Some(CommandResponse::Bytes { value }) if value == Some(string_value(item))
        ),
        Model::Hash => match try_run(engine, Command::HashGetAll { key }) {
            Some(CommandResponse::HashEntries { mut entries }) => {
                entries.sort();
                let mut expected: Vec<(String, Vec<u8>)> =
                    (0..ELEMENTS).map(|e| (field_name(e), field_value(item, e))).collect();
                expected.sort();
                entries == expected
            }
            _ => false,
        },
        Model::Set => match try_run(engine, Command::SetMembers { key }) {
            Some(CommandResponse::Members { mut members }) => {
                members.sort();
                let mut expected = expected_members;
                expected.sort();
                members == expected
            }
            _ => false,
        },
        Model::ZSet => match try_run(engine, Command::ZSetRange { key, start: 0, stop: -1, rev: false }) {
            Some(CommandResponse::Members { members }) => {
                members.len() == 2 * ELEMENTS
                    && (0..ELEMENTS).all(|e| {
                        members[2 * e] == expected_members[e]
                            && std::str::from_utf8(&members[2 * e + 1])
                                .ok()
                                .and_then(|text| text.parse::<f64>().ok())
                                == Some(e as f64)
                    })
            }
            _ => false,
        },
        Model::List => match try_run(engine, Command::ListRange { key, start: 0, stop: -1 }) {
            Some(CommandResponse::Members { members }) => members == expected_members,
            _ => false,
        },
    }
}

/// A completing dump of every bucket: bucket records, no base.
fn dump_all(engine: &TemporalEngine) {
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
}

/// Each bucket's oldest noted record above a base that holds nothing.
fn noted(engine: &TemporalEngine) -> Vec<(u32, u64)> {
    engine.index_log_store.oldest_noted_bucket_records(SHARD, usize::MAX, 0)
}

struct OnDisk {
    bucket: u32,
    sequence: u64,
    stamp: u64,
    keys: BTreeSet<String>,
    hash_field_rows: usize,
}

/// Every bucket record in the log as the load would read it now.
fn on_disk(engine: &TemporalEngine) -> Vec<OnDisk> {
    let mut out = Vec::new();
    engine
        .index_log_store
        .for_each_bucket_dump_record(SHARD, |record| {
            let mut keys = BTreeSet::new();
            let mut hash_field_rows = 0;
            for blob in &record.key_states {
                if let Some(name) = blob.get("key").and_then(|value| value.as_str()) {
                    keys.insert(name.to_string());
                }
                if let Some(rows) = blob.get("hash_fields").and_then(|value| value.as_array()) {
                    hash_field_rows += rows.len();
                }
            }
            for item in &record.items {
                keys.insert(item.object_key.to_string());
            }
            out.push(OnDisk {
                bucket: record.routing_bucket,
                sequence: record.sequence,
                stamp: record.dumped_wal_sequence,
                keys,
                hash_field_rows,
            });
        })
        .unwrap();
    out
}

fn redumped(outcome: RedumpOutcome, bucket: u32) -> (u64, u64) {
    match outcome {
        RedumpOutcome::Redumped { new_sequence, forgot_through, .. } => (new_sequence, forgot_through),
        other => panic!("bucket {bucket} was not re-dumped: {other:?}"),
    }
}

/// Re-dump every bucket that has a record; returns (bucket, old oldest sequence, new sequence).
/// Checks the ledger and the record content on the way.
fn redump_every_bucket(engine: &TemporalEngine) -> Vec<(u32, u64, u64)> {
    let before = noted(engine);
    assert!(!before.is_empty(), "CONTROL: the dump left no bucket record noted, so nothing is re-dumped");
    let disk_before = on_disk(engine);
    let mut done = Vec::new();
    for (bucket, old_sequence) in &before {
        let (new_sequence, forgot_through) =
            redumped(engine.redump_clean_bucket(SHARD, *bucket).unwrap(), *bucket);
        assert!(new_sequence > *old_sequence, "bucket {bucket}: the new record is not newer than the old one");
        assert_eq!(forgot_through, new_sequence - 1);
        done.push((*bucket, *old_sequence, new_sequence));
    }
    // THE LEDGER: one entry per bucket, and it is the new record. The older entries are gone.
    let after = noted(engine);
    assert_eq!(after.len(), before.len(), "the ledger lost or gained a bucket");
    for (bucket, _, new_sequence) in &done {
        assert!(
            after.contains(&(*bucket, *new_sequence)),
            "bucket {bucket}: the oldest noted record is not the new one {new_sequence}: {after:?}"
        );
        assert_eq!(engine.index_log_store.latest_noted_bucket_record(SHARD, *bucket), Some(*new_sequence));
    }
    // THE RECORD ON DISK: the same keys the dump recorded for the bucket, at the same stamp (nothing
    // was written between, so the position the state reflects did not move).
    let disk_after = on_disk(engine);
    for (bucket, _, new_sequence) in &done {
        let old = disk_before.iter().find(|r| r.bucket == *bucket).expect("an old record on disk");
        let new = disk_after.iter().find(|r| r.sequence == *new_sequence).expect("the new record on disk");
        assert_eq!(new.bucket, *bucket);
        assert!(!old.keys.is_empty(), "CONTROL: the old record names no key");
        assert_eq!(new.keys, old.keys, "bucket {bucket}: the re-dump covers other keys than the dump did");
        assert_eq!(new.stamp, old.stamp, "bucket {bucket}: the re-dump is stamped at another position");
    }
    done
}

/// What the collector does once the ledger lets it: the WAL is reclaimed, then the index log is cut
/// to the oldest of the new records. Returns the WAL records removed.
fn reclaim_and_collect(engine: &TemporalEngine, done: &[(u32, u64, u64)]) -> usize {
    // The periodic meta refresh keeps the shard's meta record above what is collected.
    engine.index_log_store.refresh_meta(SHARD).unwrap();
    assert!(
        engine.index_log_store.dumped_wal_sequence(SHARD).unwrap().is_some(),
        "CONTROL: the dump recorded no frontier, so nothing could be trimmed"
    );
    let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
    let removed = engine.apply_storage_wal_reclaim(plan).wal_records_removed as usize;
    let first_new = done.iter().map(|(_, _, new)| *new).min().unwrap();
    engine.index_log_store.gc_before_sequence(SHARD, first_new).unwrap();
    let left = on_disk(engine);
    assert!(!left.is_empty(), "CONTROL: the collection removed every bucket record");
    assert!(
        left.iter().all(|record| record.sequence >= first_new),
        "CONTROL: an older bucket record is still in the log, so the reopen does not need the new ones"
    );
    removed
}

/// Returns the number of keys that do not read back exactly after the reopen.
fn redump_collect_and_reopen(model: Model) -> usize {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        for item in 0..KEYS {
            write(&engine, model, item);
        }
        for item in 0..KEYS {
            assert!(exact(&engine, model, item), "CONTROL: {model:?} key {item} is wrong before any dump");
        }
        dump_all(&engine);
        let done = redump_every_bucket(&engine);
        let removed = reclaim_and_collect(&engine, &done);
        assert!(removed > 0, "the reclaim removed no WAL record, so a clean reopen proves nothing");
    }
    let reopened = open(dir.path());
    (0..KEYS).filter(|item| !exact(&reopened, model, *item)).count()
}

#[test]
fn a_re_dumped_string_bucket_reads_back_after_its_older_records_are_collected() {
    assert_eq!(redump_collect_and_reopen(Model::Str), 0);
}

#[test]
fn a_re_dumped_hash_bucket_reads_back_after_its_older_records_are_collected() {
    assert_eq!(redump_collect_and_reopen(Model::Hash), 0);
}

#[test]
fn a_re_dumped_set_bucket_reads_back_after_its_older_records_are_collected() {
    assert_eq!(redump_collect_and_reopen(Model::Set), 0);
}

#[test]
fn a_re_dumped_zset_bucket_reads_back_after_its_older_records_are_collected() {
    assert_eq!(redump_collect_and_reopen(Model::ZSet), 0);
}

#[test]
fn a_re_dumped_list_bucket_reads_back_after_its_older_records_are_collected() {
    assert_eq!(redump_collect_and_reopen(Model::List), 0);
}

const FIELDS: usize = 40;

/// One hash of many fields: (element rows the new record carries, fields wrong after the reopen).
fn one_wide_hash(drop_rows: bool) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let rows;
    {
        let engine = open(dir.path());
        let entries: Vec<(String, Vec<u8>)> =
            (0..FIELDS).map(|e| (field_name(e), field_value(0, e))).collect();
        run(&engine, Command::HashMultiSet { key: "wide-hash".to_string(), entries });
        dump_all(&engine);
        let bucket = engine.routing_bucket_for_key(SHARD, "wide-hash");
        let old_sequence = noted(&engine).iter().find(|(b, _)| *b == bucket).map(|(_, s)| *s).unwrap();
        crate::engine::bucket_dump_manifest_methods::DROP_CARRIED_CONTAINER_ELEMENTS
            .with(|cell| cell.set(drop_rows));
        let outcome = engine.redump_clean_bucket(SHARD, bucket);
        crate::engine::bucket_dump_manifest_methods::DROP_CARRIED_CONTAINER_ELEMENTS
            .with(|cell| cell.set(false));
        let (new_sequence, _) = redumped(outcome.unwrap(), bucket);
        assert!(new_sequence > old_sequence);
        rows = on_disk(&engine)
            .iter()
            .find(|record| record.sequence == new_sequence)
            .map(|record| record.hash_field_rows)
            .unwrap();
        let done = vec![(bucket, old_sequence, new_sequence)];
        // Only this bucket's older record matters here; the other buckets hold no key.
        let removed = reclaim_and_collect(&engine, &done);
        assert!(removed > 0, "the reclaim removed no WAL record, so a clean reopen proves nothing");
    }
    let reopened = open(dir.path());
    let wrong = (0..FIELDS)
        .filter(|e| {
            matches!(
                try_run(&reopened, Command::HashGet { key: "wide-hash".to_string(), field: field_name(*e) }),
                Some(CommandResponse::Bytes { value }) if value == Some(field_value(0, *e))
            ) == false
        })
        .count();
    (rows, wrong)
}

#[test]
fn a_re_dumped_hash_carries_every_field_row_and_loses_none_on_reopen() {
    let (rows, wrong) = one_wide_hash(false);
    assert_eq!(rows, FIELDS, "the new record carries {rows} of {FIELDS} field rows");
    assert_eq!(wrong, 0, "{wrong} of {FIELDS} fields read back wrong");
}

#[test]
fn a_re_dump_planted_to_carry_no_element_row_loses_the_fields() {
    let (rows, wrong) = one_wide_hash(true);
    assert!(rows < FIELDS, "PLANT: the record still carried {rows} field rows");
    assert!(wrong > 0, "PLANT: with no element row in the record every field still read back");
}

/// Compaction relocates strings, then every bucket is re-dumped and the older records are collected.
/// Returns (strings compaction moved, strings served at the slab compaction gave, strings readable).
fn relocate_redump_and_reload() -> (usize, usize, usize) {
    const STRINGS: usize = 64;
    let skey = |item: usize| format!("redump-relocated-{item:04}");
    let address_of = |engine: &TemporalEngine, item: usize| {
        engine.shards.with_state(SHARD, |state| {
            state?.string_address(skey(item).as_str()).map(|address| address.block_slab_id())
        })
    };
    let dir = tempfile::tempdir().unwrap();
    let moved;
    {
        let engine = open(dir.path());
        for item in 0..STRINGS {
            run(&engine, Command::StringSet { key: skey(item), value: vec![(item % 251) as u8; 96] });
        }
        dump_all(&engine);
        let before: Vec<Option<u64>> = (0..STRINGS).map(|item| address_of(&engine, item)).collect();
        let drain: BTreeSet<u64> = engine.block_store.slab_ids().unwrap().into_iter().collect();
        engine.block_store.roll_slab_for_shard(SHARD).unwrap();
        engine.compact_shard_blocks_draining_sliced(SHARD, drain, 200).expect("the compaction failed");
        let after: Vec<Option<u64>> = (0..STRINGS).map(|item| address_of(&engine, item)).collect();
        moved = (0..STRINGS).filter(|item| before[*item] != after[*item]).count();
        std::fs::write(
            dir.path().join("expected-addresses"),
            after.iter().map(|slab| format!("{slab:?}")).collect::<Vec<_>>().join("\n"),
        )
        .unwrap();
        // The relocation record is in the log after the dump records; the re-dump comes after it.
        let done = redump_every_bucket(&engine);
        reclaim_and_collect(&engine, &done);
    }
    let reopened = open(dir.path());
    let expected = std::fs::read_to_string(dir.path().join("expected-addresses")).unwrap();
    let expected: Vec<&str> = expected.lines().collect();
    let at_new_address = (0..STRINGS)
        .filter(|item| format!("{:?}", address_of(&reopened, *item)) == expected[*item])
        .count();
    let readable = (0..STRINGS)
        .filter(|item| {
            matches!(
                try_run(&reopened, Command::StringGet { key: skey(*item) }),
                Some(CommandResponse::Bytes { value }) if value == Some(vec![(*item % 251) as u8; 96])
            )
        })
        .count();
    (moved, at_new_address, readable)
}

#[test]
fn a_re_dump_after_a_compaction_relocation_keeps_the_strings_at_the_address_compaction_gave() {
    let (moved, at_new_address, readable) = relocate_redump_and_reload();
    assert!(moved > 0, "CONTROL: the compaction moved no string, so this measures nothing");
    assert_eq!(at_new_address, 64, "{at_new_address} of 64 strings are at the address compaction gave them");
    assert_eq!(readable, 64, "{readable} of 64 strings read back");
}

/// Counters are incremented, dumped and re-dumped, then incremented once more with no dump after.
/// Returns the number of counters that do not read exactly BEFORE + 1 after the reopen.
fn increment_after_the_redump(plant: bool) -> usize {
    const BEFORE: i64 = 5;
    let ckey = |item: usize| format!("redump-counter-{item:03}");
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = open(dir.path());
        for item in 0..KEYS {
            run(&engine, Command::StringIncrBy { key: ckey(item), increment: BEFORE });
        }
        dump_all(&engine);
        REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT.with(|cell| cell.set(plant));
        // Not `redump_every_bucket`: its content check asserts the stamp, which the plant breaks.
        let buckets = noted(&engine);
        assert!(!buckets.is_empty(), "CONTROL: the dump left no bucket record noted");
        for (bucket, _) in &buckets {
            redumped(engine.redump_clean_bucket(SHARD, *bucket).unwrap(), *bucket);
        }
        REDUMP_STAMPS_ABOVE_THE_STATE_FOR_PLANT.with(|cell| cell.set(false));
        for item in 0..KEYS {
            run(&engine, Command::StringIncrBy { key: ckey(item), increment: 1 });
        }
        engine.write_ahead_log_store().flush(SHARD).unwrap();
        for item in 0..KEYS {
            assert!(
                matches!(
                    run(&engine, Command::StringGet { key: ckey(item) }),
                    CommandResponse::Bytes { value } if value == Some((BEFORE + 1).to_string().into_bytes())
                ),
                "CONTROL: counter {item} is not {} before the reopen",
                BEFORE + 1
            );
        }
    }
    let reopened = open(dir.path());
    (0..KEYS)
        .filter(|item| {
            !matches!(
                try_run(&reopened, Command::StringGet { key: ckey(*item) }),
                Some(CommandResponse::Bytes { value }) if value == Some((BEFORE + 1).to_string().into_bytes())
            )
        })
        .count()
}

#[test]
fn a_write_after_a_re_dump_replays_exactly_once_after_a_reopen() {
    assert_eq!(increment_after_the_redump(false), 0);
}

#[test]
fn a_re_dump_planted_to_stamp_above_its_state_loses_the_write_after_it() {
    let wrong = increment_after_the_redump(true);
    assert!(wrong > 0, "PLANT: with the stamp above the state every counter still replayed its write");
}

#[test]
fn a_compare_and_append_with_a_stale_expectation_appends_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..KEYS {
        write(&engine, Model::Str, item);
    }
    dump_all(&engine);
    let (bucket, first) = noted(&engine)[0];
    let on_disk_count = |engine: &TemporalEngine| on_disk(engine).len();
    let dump = |stamp: u64| crate::index_log::BucketDump {
        routing_bucket: bucket,
        dumped_wal_sequence: stamp,
        items: Vec::new(),
        key_states: Vec::new(),
    };
    // A newer record of the same bucket lands first.
    let newer = engine.index_log_store.append_bucket_dumps(SHARD, vec![dump(1)]).unwrap()[0];
    assert!(newer > first);
    let records = on_disk_count(&engine);
    assert_eq!(engine.index_log_store.latest_noted_bucket_record(SHARD, bucket), Some(newer));
    // The stale expectation (the record the capture saw) loses; the none expectation loses too.
    for stale in [Some(first), None] {
        let appended = engine.index_log_store.append_bucket_dump_if_latest(SHARD, dump(1), stale).unwrap();
        assert_eq!(appended, None, "a stale expectation {stale:?} appended a record");
    }
    assert_eq!(on_disk_count(&engine), records, "a refused compare-and-append wrote a record");
    assert_eq!(engine.index_log_store.latest_noted_bucket_record(SHARD, bucket), Some(newer));
    // The current expectation wins.
    let won = engine
        .index_log_store
        .append_bucket_dump_if_latest(SHARD, dump(1), Some(newer))
        .unwrap()
        .expect("the current expectation was refused");
    assert!(won > newer);
    assert_eq!(on_disk_count(&engine), records + 1);
    assert_eq!(engine.index_log_store.latest_noted_bucket_record(SHARD, bucket), Some(won));
}

/// A newer dump of the bucket lands between the re-dump's capture and its append. Returns
/// (the outcome, bucket records appended by the re-dump, the value read after the reopen).
fn a_newer_record_lands_between_capture_and_append(plant: bool) -> (RedumpOutcome, usize, Option<Vec<u8>>) {
    let dir = tempfile::tempdir().unwrap();
    let outcome;
    let appended;
    {
        let engine = open(dir.path());
        let target = key(Model::Str, 0);
        run(&engine, Command::StringSet { key: target.clone(), value: b"old".to_vec() });
        dump_all(&engine);
        let bucket = engine.routing_bucket_for_key(SHARD, &target);
        // The hook runs after the capture's guard is dropped, before the append: it overwrites the
        // key and dumps its bucket, which appends a record newer than the one the capture saw.
        // SAFETY: the hook runs on this thread, inside `redump_clean_bucket`, while `engine` is alive,
        // and no lock is held at that point.
        let engine_at = &engine as *const TemporalEngine as usize;
        let hook_target = target.clone();
        BEFORE_REDUMP_APPEND.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move || {
                let engine = unsafe { &*(engine_at as *const TemporalEngine) };
                run(engine, Command::StringSet { key: hook_target, value: b"new".to_vec() });
                dump_all_buckets_of(engine, bucket);
            }));
        });
        let records_before_the_dump = on_disk(&engine).len();
        REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT.with(|cell| cell.set(plant));
        outcome = engine.redump_clean_bucket(SHARD, bucket).unwrap();
        REDUMP_APPENDS_WITHOUT_COMPARE_FOR_PLANT.with(|cell| cell.set(false));
        // One record from the hook's dump; a second one only if the re-dump appended.
        appended = on_disk(&engine).len() - records_before_the_dump - 1;
        // The newer dump recorded a frontier past the overwrite; the WAL record of the overwrite goes.
        engine.index_log_store.refresh_meta(SHARD).unwrap();
        let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
        let removed = engine.apply_storage_wal_reclaim(plan).wal_records_removed;
        assert!(removed > 0, "the reclaim removed no WAL record, so the reopen cannot see an old record win");
    }
    let reopened = open(dir.path());
    let value = match try_run(&reopened, Command::StringGet { key: key(Model::Str, 0) }) {
        Some(CommandResponse::Bytes { value }) => value,
        _ => None,
    };
    (outcome, appended, value)
}

fn dump_all_buckets_of(engine: &TemporalEngine, bucket: u32) {
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    engine.create_bucket_dump_manifest_and_clear(SHARD, vec![bucket], true).unwrap();
}

#[test]
fn a_re_dump_that_loses_the_compare_appends_nothing_and_the_newer_record_stands() {
    let (outcome, appended, value) = a_newer_record_lands_between_capture_and_append(false);
    assert_eq!(outcome, RedumpOutcome::SkippedSuperseded);
    assert_eq!(appended, 0, "a re-dump that lost the compare still appended {appended} record(s)");
    assert_eq!(value, Some(b"new".to_vec()), "the newer record did not stand after the reopen");
}

#[test]
fn a_re_dump_planted_to_append_without_the_compare_lets_the_older_capture_win() {
    let (outcome, appended, value) = a_newer_record_lands_between_capture_and_append(true);
    assert!(matches!(outcome, RedumpOutcome::Redumped { .. }), "PLANT: the append did not happen: {outcome:?}");
    assert_eq!(appended, 1, "PLANT: the stale record was not appended");
    assert_eq!(value, Some(b"old".to_vec()), "PLANT: the stale record did not override the newer one");
}

#[test]
fn a_dirty_bucket_is_skipped_and_nothing_is_appended() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let target = key(Model::Str, 0);
    run(&engine, Command::StringSet { key: target.clone(), value: b"dirty".to_vec() });
    let bucket = engine.routing_bucket_for_key(SHARD, &target);
    assert_eq!(engine.redump_clean_bucket(SHARD, bucket).unwrap(), RedumpOutcome::SkippedDirty);
    assert!(on_disk(&engine).is_empty(), "a skipped re-dump wrote a record");
    assert!(noted(&engine).is_empty(), "a skipped re-dump noted a record");
    // CONTROL: once the dump has cleaned the bucket the same call re-records it, so it was the
    // dirt that skipped it.
    dump_all(&engine);
    let (_, _) = redumped(engine.redump_clean_bucket(SHARD, bucket).unwrap(), bucket);
}

#[test]
fn a_bucket_with_no_resident_blocks_and_an_unloaded_shard_are_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let written: BTreeSet<u32> = (0..KEYS).map(|i| engine.routing_bucket_for_key(SHARD, &key(Model::Str, i))).collect();
    for item in 0..KEYS {
        write(&engine, Model::Str, item);
    }
    dump_all(&engine);
    let empty = (0..64u32).find(|bucket| !written.contains(bucket)).expect("every bucket holds a key");
    assert_eq!(engine.redump_clean_bucket(SHARD, empty).unwrap(), RedumpOutcome::SkippedNotResident);
    assert_eq!(engine.redump_clean_bucket(SHARD + 998, empty).unwrap(), RedumpOutcome::SkippedNotResident);
    let records: BTreeMap<u32, usize> = on_disk(&engine).iter().fold(BTreeMap::new(), |mut acc, r| {
        *acc.entry(r.bucket).or_default() += 1;
        acc
    });
    assert!(!records.contains_key(&empty), "a skipped re-dump wrote a record for bucket {empty}");
    // CONTROL: a bucket that holds keys is re-dumped by the same call.
    let held = *written.iter().next().unwrap();
    redumped(engine.redump_clean_bucket(SHARD, held).unwrap(), held);
}
