// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX STAGE'S ROUND RE-RECORDS THE CLEAN BUCKETS THAT PIN THE LOG.
//!
//! `redump_pinning_buckets` asks the ledger for the oldest record of each bucket above the base and
//! re-records the clean ones. These drive the round itself: what it asks, what it writes, what it
//! skips, and that every key reads back after a reopen.
//!
//! PLANT: `REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT` (a round that skipped a dirty bucket leaves
//! the write-ahead log unsynced).
#![allow(clippy::all)]
use super::*;
use crate::engine::index_redump_round::{
    RedumpRound, REDUMP_BUCKETS_PER_ROUND, REDUMP_PAUSE_ROUNDS, REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT,
};

const SHARD: u64 = 1;
const KEYS: usize = 48;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: SHARD,
        table_name: "an-index-round-re-records".to_string(),
        shard_uri: "local://an-index-round-re-records/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 63,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard {SHARD}: {:?}", response.status);
    engine
}

fn key(item: usize) -> String {
    format!("round-key-{item:03}")
}

fn value(item: usize) -> Vec<u8> {
    format!("{item:02}{}", "x".repeat(46)).into_bytes()
}

fn set(engine: &TemporalEngine, item: usize, value: Vec<u8>) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key(item), value },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

fn exact(engine: &TemporalEngine, item: usize) -> bool {
    let response = engine.execute(ExecuteRequest { shard_id: SHARD, command: Command::StringGet { key: key(item) } });
    response.status.ok
        && matches!(response.response, CommandResponse::Bytes { value: Some(ref got) } if *got == self::value(item))
}

fn dump_all(engine: &TemporalEngine) {
    engine.write_ahead_log_store().flush(SHARD).unwrap();
    engine.create_bucket_dump_manifest_and_clear(SHARD, Vec::<u32>::new(), true).unwrap();
}

fn pinning(engine: &TemporalEngine) -> Vec<(u32, u64)> {
    engine.oldest_pinning_bucket_records(SHARD, usize::MAX)
}

/// Every clean bucket is asked, re-recorded, and its oldest record moves above every record the
/// round replaced; every key reads back after a reopen.
#[test]
fn a_round_re_records_every_clean_bucket_and_every_key_reads_back_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let round = {
        let engine = open(dir.path());
        for item in 0..KEYS {
            set(&engine, item, value(item));
        }
        dump_all(&engine);
        let before = pinning(&engine);
        assert!(!before.is_empty(), "vacuous: the dump left no bucket record above the base");
        let newest_before = before.iter().map(|(_, sequence)| *sequence).max().unwrap();
        let round = engine.redump_pinning_buckets(SHARD, REDUMP_BUCKETS_PER_ROUND, u64::MAX);
        assert_eq!(
            round,
            RedumpRound {
                asked: before.len(),
                redumped: before.len(),
                skipped_dirty: 0,
                skipped_other: 0,
                wal_synced: false,
                busy: false,
            },
            "{round:?}"
        );
        let after = pinning(&engine);
        assert_eq!(after.len(), before.len(), "a bucket lost its record");
        assert!(
            after.iter().all(|(_, sequence)| *sequence > newest_before),
            "an old record still pins the log: before {before:?} after {after:?}"
        );
        round
    };
    assert!(round.redumped > 0);
    let reopened = open(dir.path());
    let missing = (0..KEYS).filter(|item| !exact(&reopened, *item)).count();
    assert_eq!(missing, 0, "{missing} keys are wrong after the round and a reopen");
}

/// The round asks for at most its limit, oldest record first.
#[test]
fn a_round_asks_for_at_most_its_limit() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..KEYS {
        set(&engine, item, value(item));
    }
    dump_all(&engine);
    let all = pinning(&engine);
    assert!(all.len() > 2, "vacuous: fewer than three buckets hold a record");
    let round = engine.redump_pinning_buckets(SHARD, 2, u64::MAX);
    assert_eq!(round.asked, 2, "{round:?}");
    assert_eq!(round.redumped, 2, "{round:?}");
}

/// A dirty bucket is skipped and keeps its old record, and the round makes the write-ahead log
/// durable. The plant leaves it unsynced.
fn dirty_round(plant: bool) -> RedumpRound {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..KEYS {
        set(&engine, item, value(item));
    }
    dump_all(&engine);
    // Dirty one bucket after the dump: its old record must stay noted.
    let bucket = engine.routing_bucket_for_key(SHARD, &key(0));
    let old = pinning(&engine).into_iter().find(|(b, _)| *b == bucket).expect("bucket has a record").1;
    set(&engine, 0, b"changed-after-the-dump".to_vec());
    REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT.with(|cell| cell.set(plant));
    let round = engine.redump_pinning_buckets(SHARD, REDUMP_BUCKETS_PER_ROUND, u64::MAX);
    REDUMP_ROUND_SKIPS_THE_WAL_SYNC_FOR_PLANT.with(|cell| cell.set(false));
    let still = pinning(&engine).into_iter().find(|(b, _)| *b == bucket).expect("bucket kept a record").1;
    assert_eq!(still, old, "the dirty bucket's old record was forgotten");
    // THE INVARIANT THE SKIP PROTECTS: the floor the reclaim plan would retain from stays at or
    // below the skipped bucket's old record, so a collection cannot drop it.
    let plan = engine
        .storage_wal_reclaim_plan_from_claims(SHARD, &[], &[])
        .expect("the dirty bucket's claims are known");
    assert!(
        plan.retain_from_index_log_sequence <= old,
        "the floor {} passed the skipped bucket's record {old}",
        plan.retain_from_index_log_sequence
    );
    round
}

#[test]
fn a_skipped_dirty_bucket_keeps_its_record_and_the_round_syncs_the_wal() {
    let round = dirty_round(false);
    assert_eq!(round.skipped_dirty, 1, "{round:?}");
    assert!(round.redumped > 0, "{round:?}");
    assert!(round.wal_synced, "a dirty bucket was skipped and the WAL was not synced: {round:?}");
}

#[test]
fn a_round_planted_to_skip_the_sync_leaves_the_wal_unsynced() {
    let round = dirty_round(true);
    assert_eq!(round.skipped_dirty, 1, "{round:?}");
    assert!(!round.wal_synced, "the plant did not take effect: {round:?}");
}

/// A round that asked and re-recorded nothing (every bucket dirty) pauses the periodic entry for
/// `REDUMP_PAUSE_ROUNDS` gated rounds, then asks again.
#[test]
fn a_round_that_re_records_nothing_pauses_the_next_ones() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..KEYS {
        set(&engine, item, value(item));
    }
    dump_all(&engine);
    // A second dump: the frontier a dump records stops at its capture, below the records it wrote,
    // so only a later dump raises it above them.
    dump_all(&engine);
    // Dirty every bucket: each key written again after the dump.
    for item in 0..KEYS {
        set(&engine, item, b"changed-after-the-dump".to_vec());
    }
    let first = engine.redump_pinning_buckets_if_due(SHARD).expect("the first round is due");
    assert!(first.asked > 0 && first.redumped == 0, "vacuous: {first:?}");
    for round in 0..REDUMP_PAUSE_ROUNDS {
        assert!(
            engine.redump_pinning_buckets_if_due(SHARD).is_none(),
            "round {round} after an empty round asked again"
        );
    }
    let again = engine.redump_pinning_buckets_if_due(SHARD).expect("the pause ended");
    assert!(again.asked > 0, "{again:?}");
}

/// A round that re-recorded buckets does not pause: the next batch is due at once.
#[test]
fn a_round_that_re_records_something_does_not_pause() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..KEYS {
        set(&engine, item, value(item));
    }
    dump_all(&engine);
    // A second dump: the frontier a dump records stops at its capture, below the records it wrote,
    // so only a later dump raises it above them.
    dump_all(&engine);
    let first = engine.redump_pinning_buckets_if_due(SHARD).expect("the first round is due");
    assert!(first.redumped > 0, "{first:?}");
    assert!(engine.redump_pinning_buckets_if_due(SHARD).is_some(), "a productive round paused the next");
}

/// With nothing dumped there is nothing to ask about.
#[test]
fn a_round_with_no_bucket_record_does_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, 0, value(0));
    assert_eq!(engine.redump_pinning_buckets(SHARD, REDUMP_BUCKETS_PER_ROUND, u64::MAX), RedumpRound::default());
}

/// Only buckets whose oldest record is at or below the bound are asked: a record above the recorded
/// frontier holds the floor back by nothing, and re-recording it would feed the round.
#[test]
fn a_round_only_asks_about_records_at_or_below_the_frontier() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..KEYS {
        set(&engine, item, value(item));
    }
    dump_all(&engine);
    let oldest = pinning(&engine).iter().map(|(_, sequence)| *sequence).min().expect("a record is noted");
    let below = engine.redump_pinning_buckets(SHARD, REDUMP_BUCKETS_PER_ROUND, oldest - 1);
    assert_eq!(below, RedumpRound::default(), "a bucket above the bound was asked: {below:?}");
    let at = engine.redump_pinning_buckets(SHARD, REDUMP_BUCKETS_PER_ROUND, oldest);
    assert_eq!(at.asked, 1, "{at:?}");
    assert_eq!(at.redumped, 1, "{at:?}");
}
