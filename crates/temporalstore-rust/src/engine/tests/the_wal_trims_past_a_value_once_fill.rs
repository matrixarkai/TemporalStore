// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE WAL TRIMS PAST A FILL WHILE VALUE-ONCE BUCKETS STAY DIRTY.
//!
//! A value-once write keeps the value in its WAL record and appends no index-log record, so the
//! bucket it dirties holds a WAL claim and an index claim of 0. The reclaim read that 0 as an
//! UNKNOWN claim: the dump recorded no frontier while such a bucket stayed dirty, and both the claims
//! plan and the whole plan refused the round. Under steady writes some bucket always is, so a
//! 100k-key run kept every WAL segment from its fill to its end.
//!
//! The fixture makes that state without timing: a fill, a completing dump of half the buckets, a
//! rewrite of the first half, a completing dump of the second half, the relocation of the fill's log
//! pieces, and a second dump of the second half. A dump moves no value: it records a frontier no
//! higher than the oldest log record its captured state still names, so the fill leaves the log only
//! once the collector has relocated the live values of its pieces into slabs and a dump has captured
//! them. The first half is then dirty with WAL claims past the fill and an index claim of 0, and no
//! moment had an empty dirty set.
//!
//! PLANT: `INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT` restores the old reading, and the round's plan must
//! then refuse.
#![allow(clippy::all)]
use super::*;
use crate::engine::storage_lifecycle_methods::INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT;

const SHARD: u64 = 1;
const KEYS: usize = 1_500;

fn key_at(item: usize) -> String {
    format!("once-{item:06}")
}

fn value_for(item: usize, generation: usize) -> Vec<u8> {
    format!("value-{item:06}-g{generation}-{}", "v".repeat(64)).into_bytes()
}

fn engine_over(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(SHARD);
    engine
}

fn set(engine: &TemporalEngine, item: usize, generation: usize) {
    let response = engine.execute(ExecuteRequest {
        shard_id: SHARD,
        command: Command::StringSet { key: key_at(item), value: value_for(item, generation) },
    });
    assert!(response.status.ok, "write {item}: {:?}", response.status);
}

fn dump(engine: &TemporalEngine, buckets: &std::collections::BTreeSet<u32>) {
    engine
        .create_bucket_dump_manifest_and_clear(SHARD, buckets.iter().copied(), true)
        .expect("a completing dump of the selected buckets");
}

struct Fixture {
    _dir: tempfile::TempDir,
    dir_path: std::path::PathBuf,
    engine: TemporalEngine,
    fill_end: u64,
    min_dirty_wal_claim: u64,
    latest: Vec<usize>,
}

fn fixture(plant: bool) -> Fixture {
    crate::wal::set_wal_segment_bytes_for_test(Some(8192));
    INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT.with(|cell| cell.set(plant));
    let dir = tempfile::tempdir().expect("tempdir");
    let dir_path = dir.path().to_path_buf();
    let engine = engine_over(&dir_path);
    for item in 0..KEYS {
        set(&engine, item, 0);
    }
    let fill_end = engine.write_ahead_log_store().stats_without_rescan(SHARD).last_sequence;
    // CONTROL: the fill is value-once, so its values live in the log until a dump moves them.
    let resident = engine.shards.with_state(SHARD, |state| {
        state.and_then(|shard| shard.string_address(&key_at(0)))
    });
    assert!(
        resident.is_some_and(|address| crate::wal_record::is_wal_resident(address.block_slab_id())),
        "PRECONDITION: a value-once write keeps its value in the log"
    );
    let buckets: std::collections::BTreeSet<u32> =
        (0..KEYS).map(|item| engine.routing_bucket_for_key(SHARD, &key_at(item))).collect();
    assert!(buckets.len() >= 4, "PRECONDITION: the keys must spread over several buckets");
    let half = buckets.len() / 2;
    let first: std::collections::BTreeSet<u32> = buckets.iter().copied().take(half).collect();
    let second: std::collections::BTreeSet<u32> = buckets.iter().copied().skip(half).collect();
    dump(&engine, &first);
    let mut latest = vec![0usize; KEYS];
    for item in 0..KEYS {
        if first.contains(&engine.routing_bucket_for_key(SHARD, &key_at(item))) {
            set(&engine, item, 1);
            latest[item] = 1;
        }
    }
    dump(&engine, &second);
    // THE FILL LEAVES THE LOG BY PIECE RELOCATION, the collector's log-piece victim step run to
    // completion over the fill's sequences. The second half's fill values are still log-resident;
    // relocation writes each live one as a block and re-files its bucket under the record it read, and
    // a second dump of the second half captures them. The first half's fill values were superseded by
    // its rewrites, which follow the fill and stay in the log, so the first half keeps their claims.
    let moved = engine.relocate_wal_piece_values(SHARD, 1, fill_end);
    assert!(moved > 0, "PRECONDITION: the fill's pieces still held live values to relocate");
    dump(&engine, &second);
    // CONTROL: buckets are still dirty, and every one of them holds an index claim of 0.
    let claims = engine.shards.with_state(SHARD, |state| {
        crate::engine::storage_reporting::dirty_bucket_claims(state.expect("loaded"))
    });
    assert!(!claims.is_empty(), "PRECONDITION: the rewritten half must still be dirty");
    assert!(
        claims.values().all(|&(wal, index, _)| wal > fill_end && index == 0),
        "PRECONDITION: value-once buckets claim the WAL after the fill and no index record: {claims:?}"
    );
    let min_dirty_wal_claim = claims.values().map(|&(wal, _, _)| wal).min().expect("non-empty");
    Fixture { _dir: dir, dir_path, engine, fill_end, min_dirty_wal_claim, latest }
}

struct PlantReset;
impl Drop for PlantReset {
    fn drop(&mut self) {
        crate::wal::set_wal_segment_bytes_for_test(None);
        INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT.with(|cell| cell.set(false));
    }
}

#[test]
fn the_wal_trims_past_a_fill_while_value_once_buckets_stay_dirty() {
    let _value_once = crate::engine::value_once_in_test(true);
    let _reset = PlantReset;
    let fixture = fixture(false);
    let plan = fixture.engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
    assert!(plan.safe_to_reclaim, "the round must be able to reclaim: {:?}", plan.blocker_reasons);
    assert!(
        plan.retain_from_wal_sequence > fixture.fill_end,
        "the floor must pass the fill: retain from {} with the fill ending at {}",
        plan.retain_from_wal_sequence,
        fixture.fill_end
    );
    assert!(
        plan.retain_from_wal_sequence <= fixture.min_dirty_wal_claim,
        "the floor must keep every dirty bucket's own writes: retain from {} past the lowest claim {}",
        plan.retain_from_wal_sequence,
        fixture.min_dirty_wal_claim
    );
    let end = plan.current_wal_sequence;
    let report = fixture.engine.apply_storage_wal_reclaim(plan);
    assert!(report.wal_segments_dropped > 0 && report.wal_segment_bytes_dropped > 0, "{report:?}");
    assert_trimmed_tail(&fixture.engine, end);
}

/// With no dump ever recorded there is no frontier to bound an index claim of 0, so value-once
/// buckets must still refuse the round.
#[test]
fn with_no_recorded_frontier_value_once_buckets_still_refuse() {
    let _value_once = crate::engine::value_once_in_test(true);
    let _reset = PlantReset;
    INDEX_CLAIM_ZERO_IS_UNKNOWN_FOR_PLANT.with(|cell| cell.set(false));
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = engine_over(dir.path());
    for item in 0..KEYS {
        set(&engine, item, 0);
    }
    assert!(
        engine.index_log_store.dumped_wal_sequence(SHARD).ok().flatten().is_none(),
        "PRECONDITION: no dump has recorded a frontier"
    );
    let claims = engine.shards.with_state(SHARD, |state| {
        crate::engine::storage_reporting::dirty_bucket_claims(state.expect("loaded"))
    });
    assert!(
        !claims.is_empty() && claims.values().all(|&(_, index, _)| index == 0),
        "PRECONDITION: value-once buckets are dirty with an index claim of 0: {claims:?}"
    );
    let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
    assert!(!plan.safe_to_reclaim, "no frontier bounds the index side, so the round must refuse");
}

/// PLANT for the guard above: an index claim of 0 read as unknown refuses the round.
#[test]
fn reading_an_index_claim_of_zero_as_unknown_keeps_the_fill() {
    let _value_once = crate::engine::value_once_in_test(true);
    let _reset = PlantReset;
    let fixture = fixture(true);
    let plan = fixture.engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
    assert!(
        !(plan.safe_to_reclaim && plan.retain_from_wal_sequence > fixture.fill_end),
        "with the old reading the round must not pass the fill"
    );
}

/// The WAL this frees is gone for good, so a reopen after it must still serve every key it acknowledged.
#[test]
fn a_reopen_after_trimming_past_a_value_once_fill_serves_every_key() {
    let _value_once = crate::engine::value_once_in_test(true);
    let _reset = PlantReset;
    let Fixture { _dir, dir_path, engine, fill_end, latest, .. } = fixture(false);
    let plan = engine.storage_wal_reclaim_plan_for_round(SHARD, Vec::new(), Vec::new());
    assert!(plan.safe_to_reclaim && plan.retain_from_wal_sequence > fill_end, "DENOMINATOR: the round must trim");
    let end = plan.current_wal_sequence;
    let report = engine.apply_storage_wal_reclaim(plan);
    assert!(report.wal_segments_dropped > 0 && report.wal_segment_bytes_dropped > 0, "{report:?}");
    assert_trimmed_tail(&engine, end);
    drop(engine);
    let reopened = engine_over(&dir_path);
    let mut served = 0usize;
    for item in 0..KEYS {
        let response = reopened.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: key_at(item) },
        });
        assert!(response.status.ok, "read {item}: {:?}", response.status);
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } => {
                assert_eq!(bytes, value_for(item, latest[item]), "key {item} came back with the wrong value");
                served += 1;
            }
            other => panic!("key {item} is gone after the reopen: {other:?}"),
        }
    }
    assert_eq!(served, KEYS);
}

fn assert_trimmed_tail(engine: &TemporalEngine, end: u64) {
    let (records, truncated) = engine.write_ahead_log_store()
        .scan_decoded(SHARD, 0, u64::MAX, u64::MAX).unwrap();
    assert!(!truncated);
    assert!(records.first().unwrap().1.sequence > 1);
    assert_eq!(records.last().unwrap().1.sequence, end);
}
