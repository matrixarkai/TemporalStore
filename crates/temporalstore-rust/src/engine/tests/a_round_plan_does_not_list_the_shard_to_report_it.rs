// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A MAINTENANCE ROUND'S PLAN DOES NOT LIST THE SHARD TO REPORT IT.
//!
//! The detailed lifecycle plan lists every live block of the shard (`bucket_storage_summaries`)
//! under one read of it whenever an object is dirty, and the round used that listing only for
//! report figures. The round now builds `storage_lifecycle_plan_for_round`, which ranks the dirty
//! buckets from their claims and leaves those figures NOT MEASURED. These tests pin:
//!
//! * a round on a dirty shard takes no whole-shard listing, while the detailed plan on the same
//!   shard still takes one (the counter's control);
//! * the round's plan names the same dirty buckets and selects the same dump buckets, in the same
//!   order and under the same per-round cap, as the detailed plan -- including after a dump, when
//!   the newest manifest covers some buckets and not others.

use super::*;
use crate::engine::reports::{StorageLifecycleRequest, StorageManagerCycleRequest};

fn engine_at(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        1 << 24,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    engine.load_shard(1);
    engine
}

fn write_keys(engine: &TemporalEngine, prefix: &str, count: usize) {
    for chunk in (0..count).collect::<Vec<_>>().chunks(256) {
        let commands = chunk
            .iter()
            .map(|index| Command::StringSet {
                key: format!("{prefix}-{index:06}"),
                value: vec![b'v'; 64],
            })
            .collect();
        let response = engine.batch_execute(crate::types::BatchExecuteRequest { shard_id: 1, commands });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn dirty_object_count(engine: &TemporalEngine) -> usize {
    engine.shards.with_state(1, |shard| shard.map(|shard| shard.dirty_objects.len()).unwrap_or(0))
}

fn whole_shard_listings() -> u64 {
    crate::engine::bucket_summary_snapshot::WHOLE_SHARD_SUMMARY_CAPTURES.with(|count| count.get())
}

/// A round that only plans: every stage that acts is off and the dump is held back, so nothing
/// but the round's plan can ask about the shard's live blocks.
///
/// `dry_run: true` IS LOAD-BEARING HERE, not cosmetic. `run_storage_manager_cycle` calls
/// `apply_storage_lifecycle` unconditionally -- dump and warmup are charged to the WAL-reclaim
/// stage and are not gated by any of the `enable_*` flags below -- unless `dry_run` suppresses it.
/// Without this, that second call takes its own detailed, summary-requesting plan, which lists the
/// shard exactly once despite every `enable_*` flag here reading false.
fn planning_round() -> StorageManagerCycleRequest {
    StorageManagerCycleRequest {
        shard_id: 1,
        dry_run: true,
        enable_wal_reclaim: false,
        enable_expire: false,
        enable_evict: false,
        enable_block_reclaim: false,
        enable_block_compaction: false,
        enable_index_gc: false,
        min_undumped_wal_records: u64::MAX,
        min_undumped_wal_bytes: u64::MAX,
        ..StorageManagerCycleRequest::default()
    }
}

#[test]
fn a_round_on_a_dirty_shard_takes_no_whole_shard_listing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    write_keys(&engine, "k", 3000);
    assert!(dirty_object_count(&engine) > 0, "the fixture left nothing dirty");

    let before = whole_shard_listings();
    crate::engine::storage_lifecycle_methods::ROUND_PLAN_SKIPPED_SUMMARIES.with(|skipped| skipped.set(false));
    let report = engine.run_storage_manager_cycle(planning_round());
    let listed = whole_shard_listings() - before;
    assert!(
        crate::engine::storage_lifecycle_methods::ROUND_PLAN_SKIPPED_SUMMARIES.with(|skipped| skipped.get()),
        "DENOMINATOR: the round's plan did not see a dirty shard, so it had no listing to skip"
    );
    assert_eq!(listed, 0, "a round on a dirty shard listed every live block {listed} time(s) to report it");
    assert!(
        !report.pressure_signals.live_block_summaries_measured,
        "the round reported its bucket figures as measured without listing the shard"
    );

    // CONTROL: the detailed plan on the same dirty shard still lists it, so the counter can see a
    // listing and the zero above is a measurement.
    let before = whole_shard_listings();
    let detailed = engine.storage_lifecycle_plan(StorageLifecycleRequest { shard_id: 1, ..StorageLifecycleRequest::default() });
    assert!(whole_shard_listings() > before, "the detailed plan took no listing, so the counter proves nothing");
    assert!(detailed.bucket_summaries.is_some());
}

fn assert_same_selection(engine: &TemporalEngine, when: &str) {
    for cap in [0usize, 1, 3, 7] {
        let request = StorageLifecycleRequest {
            shard_id: 1,
            max_dump_buckets_per_round: cap,
            ..StorageLifecycleRequest::default()
        };
        let detailed = engine.storage_lifecycle_plan(request.clone());
        let round = engine.storage_lifecycle_plan_for_round(request);
        assert!(detailed.bucket_summaries.is_some(), "{when}: the detailed plan did not list the shard");
        assert!(round.bucket_summaries.is_none(), "{when}: the round's plan listed the shard");
        assert!(!detailed.dirty_buckets.is_empty(), "{when}: no bucket was dirty, so nothing was compared");
        // A capped round captures only the claims its cap can reach, so its ranked list is a window
        // of the detailed ranking, in the same order, and its count is the whole dirty set.
        let mut whole = detailed.dirty_buckets.iter();
        assert!(round.dirty_buckets.iter().all(|bucket| whole.any(|other| other == bucket)),
            "{when}, cap {cap}: the ranking differs: round {:?} detailed {:?}", round.dirty_buckets, detailed.dirty_buckets);
        assert_eq!(round.dirty_bucket_count, detailed.dirty_buckets.len(), "{when}, cap {cap}: the dirty count");
        assert_eq!(
            round.selected_dump_buckets, detailed.selected_dump_buckets,
            "{when}, cap {cap}: the selection differs"
        );
    }
}

#[test]
fn a_round_plan_selects_the_same_dump_buckets_as_the_detailed_plan() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_at(dir.path());
    write_keys(&engine, "a", 2000);
    assert_same_selection(&engine, "before any dump");

    // A dump of a few buckets, then writes to every bucket again: the newest manifest now covers
    // some dirty buckets and not others, which is what the ranking's tiebreaker separates.
    let dumped = engine.apply_storage_lifecycle(StorageLifecycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: 5,
        ..StorageLifecycleRequest::default()
    });
    assert!(!dumped.plan.selected_dump_buckets.is_empty(), "the fixture's dump selected nothing");
    write_keys(&engine, "b", 2000);
    assert_same_selection(&engine, "after a partial dump");
}
