// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A BUCKET REPLAYS ONLY WHAT ITS DUMP MISSED.
//!
//! Recovery restores an image and replays the log on top of it. Each routing bucket of the image is
//! current to some log point, its dumped sequence. Replay reads from the lowest of them and applies
//! a record to a bucket only when the record is newer than that bucket's dumped sequence.
//!
//! - A whole image puts every bucket at its anchor, so the replay is the one that always ran: it
//!   starts at the anchor and skips nothing.
//! - An image whose buckets differ -- one dumped at a later point than another -- gets each
//!   bucket's missing records and none of the ones it already holds. A string increment is the
//!   witness: it is re-executed from the log, so applying it twice shows up as a count too high,
//!   and missing it as a count too low.
//! - A delete whose bucket was dumped after it, followed by a re-creation, keeps the re-created key.
//!   The delete reaches the key's control-state families too, and they route with the key, so the
//!   record names one bucket and one comparison decides it.
//!
//! No delta dump exists yet, so the mixed images here are BUILT through the load hook: a restore that
//! is told one bucket is already current applies only the other bucket's records, and what it
//! persists is an image whose buckets really do stand at different points. The final restore is
//! then told the truth about that image.
//!
//! Two planted faults show the checks are the ones that catch the damage: with the per-bucket skip
//! off, the early bucket's records are applied twice; with replay starting at the newest dumped
//! sequence, the early bucket loses them.
#![allow(clippy::all)]
use super::*;

use crate::control::{Config, LoadShardRequest, SetConfigRequest};
use crate::engine::bucket_dumped_sequences::planted;
use crate::engine::BucketDumpedSequences;
use crate::types::CommandResponse;

const SHARD: u64 = 1;
const LAST_BUCKET: u32 = 1023;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(LoadShardRequest {
        shard_id: SHARD,
        table_name: "dumped-sequence".to_string(),
        shard_uri: "local://dumped-sequence/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    engine
}

/// A reopen whose replay is handed `dumped` instead of the map the load derives.
fn open_with(dir: &std::path::Path, dumped: BucketDumpedSequences) -> TemporalEngine {
    planted::on_next_load(dumped.clone());
    let engine = open(dir);
    // The load must have taken it. A map left in the slot means the replay never saw it, and every
    // assertion after this would be about the derived map instead.
    assert!(planted::take_on_next_load().is_none(), "the load did not take the planted map");
    assert_eq!(planted::last_loaded(), Some(dumped));
    engine
}

/// Log records written by the replica that owns the shard but not yet applied anywhere, as after a
/// crash. Async storage, as in the other command-only replay tests: the image is only ever the one
/// a flush or a replay published.
fn make_async(engine: &TemporalEngine) {
    assert!(engine.set_config(SetConfigRequest {
        shard_id: SHARD,
        config: Config { version: 2, async_storage: true, ..Config::default() },
    }).ok);
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let response = engine.execute(ExecuteRequest { shard_id: SHARD, command });
    assert!(response.status.ok, "{:?}", response.status);
    response.response
}

/// Appends a command-only record straight to the log, answering its sequence. Nothing applies it
/// until a replay does.
fn append(engine: &TemporalEngine, command: Command) -> u64 {
    engine.wal_store.append_with_sync(SHARD, command, true).expect("append a log record").sequence
}

fn incr(key: &str) -> Command {
    Command::StringIncrBy { key: key.to_string(), increment: 1 }
}

fn string(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    match run(engine, Command::StringGet { key: key.to_string() }) {
        CommandResponse::Bytes { value } => value,
        other => panic!("unexpected string response {other:?}"),
    }
}

fn number(engine: &TemporalEngine, key: &str) -> i64 {
    string(engine, key)
        .map(|bytes| String::from_utf8(bytes).unwrap().parse::<i64>().unwrap())
        .unwrap_or(0)
}

fn points(engine: &TemporalEngine, key: &str) -> Vec<(u64, i64)> {
    match run(engine, Command::ControlStateDetail {
        key: key.to_string(), start_ms: 0, end_ms: u64::MAX, count: None,
    }) {
        CommandResponse::FeaturePoints { points } => points
            .into_iter()
            .map(|point| (point.timestamp_ms, String::from_utf8(point.value).unwrap().parse::<i64>().unwrap()))
            .collect(),
        other => panic!("unexpected counter response {other:?}"),
    }
}

fn applied(engine: &TemporalEngine) -> Option<u64> {
    engine.shards.with_state(SHARD, |state| state.and_then(|shard| shard.applied_wal_sequence))
}

fn last_sequence(engine: &TemporalEngine) -> u64 {
    engine.wal_store.stats_without_rescan(SHARD).last_sequence
}

/// A key routed to a different bucket from `other`.
fn key_outside(engine: &TemporalEngine, prefix: &str, other: u32) -> String {
    (0..)
        .map(|n| format!("{prefix}-{n}"))
        .find(|key| engine.routing_bucket_for_key(SHARD, key) != other)
        .expect("some key routes elsewhere")
}

/// A fresh store with an anchored image and async storage, ready for raw log appends. The anchoring
/// write and flush matter: an image that carries no anchor at all is read as "replay nothing".
fn fresh_store(dir: &std::path::Path) -> TemporalEngine {
    let engine = open(dir);
    make_async(&engine);
    run(&engine, Command::StringSet { key: "anchor".to_string(), value: b"anchor".to_vec() });
    engine.flush_shard_index(SHARD);
    engine
}

// ---------------------------------------------------------------------------------------------
// (a) A whole image.
// ---------------------------------------------------------------------------------------------

/// Sets, an overwrite, member removals, a delete and two kinds of counter, half before an image is
/// published and half after it. Answers the image's anchor, the last sequence and what the live
/// store reads back.
fn whole_workload(dir: &std::path::Path) -> (u64, u64, Vec<CommandResponse>) {
    let engine = open(dir);
    make_async(&engine);
    run(&engine, Command::StringSet { key: "w:str".into(), value: b"one".to_vec() });
    run(&engine, Command::StringSet { key: "w:str".into(), value: b"two".to_vec() });
    run(&engine, Command::SetAdd { key: "w:set".into(), member: b"m1".to_vec() });
    run(&engine, Command::SetAdd { key: "w:set".into(), member: b"m2".to_vec() });
    run(&engine, Command::StringSet { key: "w:gone".into(), value: b"soon".to_vec() });
    for _ in 0..3 {
        run(&engine, incr("w:ctr"));
    }
    run(&engine, Command::ControlStateIncrement { key: "w:ctl".into(), timestamp_ms: 1_000, amount: 2 });
    engine.flush_shard_index(SHARD);
    // The anchor the published image carries, read from the image itself rather than assumed.
    let anchor = crate::engine::decode_index_bytes(&std::fs::read(engine.index_path(SHARD)).unwrap())
        .unwrap()
        .applied_wal_sequence
        .expect("the flushed image carries an anchor");

    run(&engine, Command::StringSet { key: "w:str".into(), value: b"three".to_vec() });
    run(&engine, Command::SetRemove { key: "w:set".into(), member: b"m1".to_vec() });
    run(&engine, Command::SetAdd { key: "w:set".into(), member: b"m3".to_vec() });
    run(&engine, Command::CommonDelete { key: "w:gone".into() });
    for _ in 0..2 {
        run(&engine, incr("w:ctr"));
    }
    run(&engine, Command::ControlStateIncrement { key: "w:ctl".into(), timestamp_ms: 1_000, amount: 3 });
    run(&engine, Command::ControlStateIncrement { key: "w:ctl".into(), timestamp_ms: 2_000, amount: 1 });
    engine.wal_store.flush(SHARD).unwrap();
    let last = last_sequence(&engine);
    assert!(last > anchor, "the workload left nothing to replay past the image");
    let live = snapshot(&engine);
    drop(engine);
    (anchor, last, live)
}

fn snapshot(engine: &TemporalEngine) -> Vec<CommandResponse> {
    engine.cache().invalidate_shard(SHARD).unwrap();
    vec![
        run(engine, Command::StringGet { key: "w:str".into() }),
        run(engine, Command::SetMembers { key: "w:set".into() }),
        run(engine, Command::StringGet { key: "w:gone".into() }),
        run(engine, Command::StringGet { key: "w:ctr".into() }),
        run(engine, Command::ControlStateDetail {
            key: "w:ctl".into(), start_ms: 0, end_ms: u64::MAX, count: None,
        }),
    ]
}

#[test]
fn a_whole_image_hands_replay_one_point_and_replays_exactly_what_it_did() {
    // TODAY'S PATH: nothing planted, the load derives the map itself.
    let today = tempfile::tempdir().unwrap();
    let (anchor, last, live) = whole_workload(today.path());
    planted::reset_skipped();
    let reopened = open(today.path());
    let dumped = planted::last_loaded().expect("the load handed its replay a map");
    assert!(dumped.is_uniform(), "a whole image put its buckets at different points: {dumped:?}");
    assert_eq!(dumped, BucketDumpedSequences::whole(anchor));
    assert_eq!(dumped.replay_start(), anchor, "a whole image's replay starts anywhere but its anchor");
    assert_eq!(planted::skipped(), (0, 0), "a whole image covered a record past its anchor");
    assert_eq!(snapshot(&reopened), live, "the whole-image restore differs from the live store");
    assert_eq!(applied(&reopened), Some(last));
    drop(reopened);

    // THE SAME WORKLOAD, RESTORED THROUGH THE PER-BUCKET TEST. Every bucket of the range is named at
    // the anchor and the default is zero, so replay reads the log from its first record and must
    // skip, bucket by bucket, everything the image already holds. A whole image restored this way
    // has to come back identical to the path above.
    let named = tempfile::tempdir().unwrap();
    let (named_anchor, named_last, named_live) = whole_workload(named.path());
    assert_eq!(named_live, live, "the workload is not deterministic, so the comparison means nothing");
    let mut every_bucket = BucketDumpedSequences::whole(0);
    for bucket in 0..=LAST_BUCKET {
        every_bucket = every_bucket.with_bucket(bucket, named_anchor);
    }
    planted::reset_skipped();
    let per_bucket = open_with(named.path(), every_bucket);
    let (records, items) = planted::skipped();
    assert!(records > 0, "replay from the start of the log skipped nothing, so the test did not run");
    // Each record of this workload names one key, so no record is applied in part.
    assert_eq!(items, 0, "a record was applied in part: {records} records skipped, {items} items");
    assert_eq!(snapshot(&per_bucket), live, "the per-bucket restore differs from the whole-image restore");
    assert_eq!(applied(&per_bucket), Some(named_last));
}

// ---------------------------------------------------------------------------------------------
// (b) Two buckets dumped at different points, and (d) the two planted faults.
// ---------------------------------------------------------------------------------------------

/// The counters as the mixed image was built, and as the final restore reads them back.
#[derive(Debug)]
struct Mixed {
    built: (i64, i64),
    restored: (i64, i64),
    built_anchor: Option<u64>,
}

/// Bucket A ("late") ends up dumped at `second`, bucket B ("early") at `first`. Each receives five
/// increments before `first`, ten between `first` and `second`, and five after `second`, so a
/// correct restore reads twenty for each.
fn mixed_dump_scenario() -> Mixed {
    let dir = tempfile::tempdir().unwrap();
    let source = fresh_store(dir.path());
    let late = "dumped-late".to_string();
    let late_bucket = source.routing_bucket_for_key(SHARD, &late);
    let early = key_outside(&source, "dumped-early", late_bucket);
    let early_bucket = source.routing_bucket_for_key(SHARD, &early);
    let both = |engine: &TemporalEngine, rounds: usize| {
        let mut last = 0;
        for _ in 0..rounds {
            append(engine, incr(&late));
            last = append(engine, incr(&early));
        }
        last
    };
    let first = both(&source, 5);
    drop(source);

    // A whole reopen: both buckets current to `first`.
    let whole = open(dir.path());
    assert_eq!((number(&whole, &late), number(&whole, &early)), (5, 5), "the whole reopen missed records");
    assert_eq!(applied(&whole), Some(first));
    let second = both(&whole, 10);
    drop(whole);

    // BUILD THE MIXED IMAGE. Told that the early bucket already holds everything through `second`,
    // this restore applies only the late bucket's records -- so what it publishes is an image with
    // the late bucket at `second` and the early bucket still at `first`.
    let build = open_with(
        dir.path(),
        BucketDumpedSequences::whole(second).with_bucket(late_bucket, first),
    );
    let built = (number(&build, &late), number(&build, &early));
    let built_anchor = applied(&build);
    both(&build, 5);
    drop(build);

    // THE RESTORE UNDER TEST, told the truth about that image.
    let restored = open_with(
        dir.path(),
        BucketDumpedSequences::whole(second).with_bucket(early_bucket, first),
    );
    Mixed {
        built,
        restored: (number(&restored, &late), number(&restored, &early)),
        built_anchor,
    }
}

#[test]
fn a_bucket_dumped_early_replays_its_records_and_a_bucket_dumped_late_skips_them() {
    let mixed = mixed_dump_scenario();
    assert_eq!(mixed.built, (15, 5), "the mixed image was not built as described: {mixed:?}");
    assert!(mixed.built_anchor.is_some(), "the build published no anchor: {mixed:?}");
    assert_eq!(
        mixed.restored,
        (20, 20),
        "late bucket: its records through `second` are in the image and must be skipped; early \
         bucket: its records after `first` are not and must be applied: {mixed:?}"
    );
}

#[test]
fn with_the_skip_planted_off_the_early_buckets_records_are_applied_twice() {
    let _fault = planted::disable_skip();
    let mixed = mixed_dump_scenario();
    assert!(
        mixed.restored.1 > 20,
        "with the skip off the early bucket's records were applied once, so the scenario does not \
         witness the skip: {mixed:?}"
    );
}

#[test]
fn starting_replay_at_the_newest_dump_loses_the_early_buckets_records() {
    let _fault = planted::start_replay_at_highest();
    let mixed = mixed_dump_scenario();
    assert!(
        mixed.restored.1 < 20,
        "replay from the newest dumped sequence still reached the early bucket's records, so the \
         scenario does not witness the start point: {mixed:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// (c) A delete covered by its bucket's dump, then a re-creation after it.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_key_deleted_before_its_buckets_dump_and_re_created_after_it_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let source = fresh_store(dir.path());
    let key = "deleted-then-re-created".to_string();
    let key_bucket = source.routing_bucket_for_key(SHARD, &key);
    // The delete reaches the key's control-state families. They route with the key, so the delete
    // record names exactly one bucket -- the property this whole replay rule rests on.
    for touched in crate::engine::associated_record_keys(&key) {
        assert_eq!(source.routing_bucket_for_key(SHARD, &touched), key_bucket, "{touched}");
    }
    let other = key_outside(&source, "elsewhere", key_bucket);
    let other_bucket = source.routing_bucket_for_key(SHARD, &other);
    append(&source, Command::StringSet { key: key.clone(), value: b"first".to_vec() });
    append(&source, Command::ControlStateIncrement { key: key.clone(), timestamp_ms: 1_000, amount: 5 });
    append(&source, incr(&other));
    let first = append(&source, incr(&other));
    drop(source);

    // Whole reopen: both buckets current to `first`.
    let whole = open(dir.path());
    assert_eq!(string(&whole, &key), Some(b"first".to_vec()));
    assert_eq!(number(&whole, &other), 2);
    let delete = append(&whole, Command::CommonDelete { key: key.clone() });
    let dumped = append(&whole, incr(&other));
    drop(whole);

    // Build: the key's bucket takes the delete and is current to `dumped`; the other bucket is told
    // it is current already, so its increment is left out and it stays at `first`.
    let build = open_with(
        dir.path(),
        BucketDumpedSequences::whole(dumped).with_bucket(key_bucket, first),
    );
    assert_eq!(string(&build, &key), None, "the build did not apply the delete");
    assert_eq!(points(&build, &key), Vec::<(u64, i64)>::new(), "the delete left the counter");
    assert_eq!(number(&build, &other), 2, "the build applied a record it was told to leave out");
    // The re-creation, after the key's bucket was dumped.
    append(&build, Command::StringSet { key: key.clone(), value: b"second".to_vec() });
    append(&build, Command::ControlStateIncrement { key: key.clone(), timestamp_ms: 2_000, amount: 7 });
    append(&build, incr(&other));
    drop(build);

    // Restore from the lower start. The delete at `delete` lies below the key's dumped sequence and
    // is skipped as covered; everything after `dumped` is applied.
    assert!(first < delete && delete < dumped);
    planted::reset_skipped();
    let restored = open_with(
        dir.path(),
        BucketDumpedSequences::whole(dumped).with_bucket(other_bucket, first),
    );
    let (skipped_records, _) = planted::skipped();
    assert!(skipped_records >= 1, "the covered delete was not skipped: it was replayed or refused");
    assert_eq!(string(&restored, &key), Some(b"second".to_vec()), "the re-created string was lost");
    assert_eq!(points(&restored, &key), vec![(2_000, 7)], "the re-created counter was lost or the old one came back");
    assert_eq!(number(&restored, &other), 4, "the other bucket's records after its dump were not applied once");
}

// ---------------------------------------------------------------------------------------------
// (e) The boundary: one bucket dumped at S, with records at S - 1, S and S + 1.
// ---------------------------------------------------------------------------------------------

/// A BUCKET DUMPED AT S HOLDS ITS RECORD AT S, SO REPLAY SKIPS S - 1 AND S AND APPLIES S + 1.
///
/// The three records are re-executed increments of one key, so each applied record is visible as
/// one unit. Replay starts below them (the rest of the shard is at the image's anchor), and the
/// key's bucket is declared dumped at the middle record's sequence. Exactly one increment may land:
/// a comparison that let the record AT S through would read 2, and no skip at all would read 3.
#[test]
fn a_bucket_dumped_at_s_skips_its_records_through_s_and_applies_the_one_after() {
    let dir = tempfile::tempdir().unwrap();
    let source = fresh_store(dir.path());
    let anchor = applied(&source).expect("the fresh store publishes an anchor");
    let key = "boundary-counter".to_string();
    let bucket = source.routing_bucket_for_key(SHARD, &key);
    let before = append(&source, incr(&key));
    let at = append(&source, incr(&key));
    let after = append(&source, incr(&key));
    // NON-VACUITY: three consecutive records, all past the image's anchor.
    assert_eq!((at, after), (before + 1, before + 2));
    assert!(before > anchor, "the records are not past the image's anchor");
    drop(source);

    planted::reset_skipped();
    let restored = open_with(dir.path(), BucketDumpedSequences::whole(anchor).with_bucket(bucket, at));
    assert_eq!(
        number(&restored, &key),
        1,
        "records at {before} and {at} are held by a bucket dumped at {at} and must be skipped; the \
         record at {after} must be applied"
    );
    assert_eq!(planted::skipped().0, 2, "exactly the records at S - 1 and S are skipped");
    assert_eq!(applied(&restored), Some(after), "the applied sequence is the last record replayed");
}
