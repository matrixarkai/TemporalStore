// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX COLLECTION'S FLOOR, TAKEN FROM THE DIRTY BUCKETS' CLAIMS INSTEAD OF A LISTING.
//!
//! Past its byte gate the periodic index collection needs one number from the reclaim plan: how far
//! the logs may go. The whole plan lists every dirty bucket's blocks and matches them against the
//! dump manifests to find it. `storage_wal_reclaim_plan_from_claims` reads it off the first-dirty
//! claims each dirty bucket already holds. These guards pin the three things that substitution has to
//! keep: the floor is never above the whole plan's, an unknown claim never reads as "nothing to
//! retain", and a write landing between a dump's capture and its clear keeps the floor below that dump.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "claim-floor".to_string(),
        shard_uri: "local://claim-floor/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    warm_up(&engine);
    engine
}

/// ONE WRITE AND A FULL DUMP BEFORE THE FIXTURE.
///
/// The first write into a fresh log claims WAL sequence 1, and a WAL claim of 1 or less is read as
/// unknown (`periodic_wal_reclaim_is_pinned` reads it the same way), so a fixture that starts on an
/// empty shard has one bucket the claims cannot place and the claims plan declines the whole round.
/// After this, every claim the fixture's own writes stamp is above 1, and the warm-up bucket is clean.
fn warm_up(engine: &TemporalEngine) {
    set(engine, "warm-up", b"w");
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
}

fn set(engine: &TemporalEngine, key: &str, value: &[u8]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: value.to_vec() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

fn cursor(at: u64) -> Vec<BucketDumpFollowerReplayCursor> {
    vec![BucketDumpFollowerReplayCursor {
        follower_id: "reader".into(),
        shard_id: 1,
        wal_sequence: at,
        index_log_sequence: at,
    }]
}

/// The claim floor beside the whole plan's, for one state of the shard.
fn compare(engine: &TemporalEngine, label: &str, cursors: &[BucketDumpFollowerReplayCursor]) -> (StorageWalReclaimPlan, StorageWalReclaimPlan) {
    let claims = engine
        .storage_wal_reclaim_plan_from_claims(1, cursors, &[])
        .unwrap_or_else(|| panic!("{label}: every dirty bucket holds both claims, so the claims must answer"));
    let whole = engine.storage_wal_reclaim_plan(1, cursors.to_vec(), Vec::new());
    assert!(
        claims.retain_from_index_log_sequence <= whole.retain_from_index_log_sequence
            && claims.durable_bucket_generation_frontier_index_log_sequence
                <= whole.durable_bucket_generation_frontier_index_log_sequence,
        "{label}: the claim floor is above the whole plan's in the index log\n claims {claims:?}\n whole  {whole:?}"
    );
    assert!(
        claims.retain_from_wal_sequence <= whole.retain_from_wal_sequence
            && claims.durable_bucket_generation_frontier_wal_sequence
                <= whole.durable_bucket_generation_frontier_wal_sequence,
        "{label}: the claim floor is above the whole plan's in the write-ahead log\n claims {claims:?}\n whole  {whole:?}"
    );
    (claims, whole)
}

#[test]
fn the_claim_floor_is_never_above_the_whole_plans() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..64 {
        set(&engine, &format!("floor-key-{item:03}"), &[b'a'; 48]);
    }

    // DIRTY SINCE THE WARM-UP DUMP, which captured none of these buckets: the whole plan has no
    // manifest matching their generations, so it takes the same `claim - 1` per bucket and the two
    // plans must agree exactly.
    let (claims, whole) = compare(&engine, "dirty, never dumped", &[]);
    assert_eq!(claims.retain_from_index_log_sequence, whole.retain_from_index_log_sequence, "dirty, never dumped");
    assert_eq!(claims.retain_from_wal_sequence, whole.retain_from_wal_sequence, "dirty, never dumped");
    assert_eq!(claims.safe_to_reclaim, whole.safe_to_reclaim, "dirty, never dumped");

    // DUMPED AND CLEARED, THEN PARTLY RE-DIRTIED: the older manifest no longer matches the rewritten
    // buckets' generations, so the whole plan again takes their claims.
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    for item in 0..8 {
        set(&engine, &format!("floor-key-{item:03}"), &[b'b'; 64]);
    }
    let (claims, whole) = compare(&engine, "dumped, then re-dirtied", &[]);
    assert_eq!(claims.retain_from_index_log_sequence, whole.retain_from_index_log_sequence, "re-dirtied");

    // A LAGGING READER clamps both plans the same way.
    let (claims, whole) = compare(&engine, "a reader held at 1", &cursor(1));
    assert_eq!(claims.retain_from_index_log_sequence, whole.retain_from_index_log_sequence, "cursor");

    // EVERYTHING DUMPED: no dirty bucket, so the claims floor sits at the tail like the whole plan's.
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    let (claims, whole) = compare(&engine, "everything dumped", &[]);
    assert_eq!(claims.retain_from_index_log_sequence, whole.retain_from_index_log_sequence, "clean");
}

#[test]
fn an_unknown_index_claim_sends_the_round_to_the_whole_plan() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    for item in 0..16 {
        set(&engine, &format!("unknown-claim-{item:02}"), &[b'a'; 48]);
    }
    // CONTROL: with every claim known, the claims answer.
    assert!(engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]).is_some(),
        "every claim is known, so the claims must answer");
    // A bucket that a replay or a bulk write left without an index claim: unknown, which is not
    // "nothing to retain" and must not let the floor rise past where that bucket's writes may sit.
    let bucket = engine.routing_bucket_for_key(1, "unknown-claim-00");
    engine.shards.with_state_mut(1, |state| {
        let mut node = state.unwrap().bucket_index.bucket_map.get_mut(&bucket).unwrap();
        assert!(node.dirty(), "the fixture bucket must be dirty");
        node.first_dirty_index_log_sequence = 0;
    });
    assert!(engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]).is_none(),
        "a dirty bucket with no index claim was read as holding nothing");
}

#[test]
fn a_write_between_a_dumps_capture_and_its_clear_keeps_the_floor_below_that_dump() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let key = "captured-then-written";
    set(&engine, key, b"first");
    let bucket = engine.routing_bucket_for_key(1, key);
    let manifest = engine.create_bucket_dump_manifest(1, [bucket]).unwrap();
    // The write lands after the capture and before the clear: the clear sees the generation moved and
    // leaves the bucket dirty with its OLD claim.
    set(&engine, key, b"second");
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    let still_dirty = engine.shards.with_state(1, |state| {
        state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap().dirty()
    });
    assert!(still_dirty, "the clear zeroed a bucket written after its capture");
    let plan = engine
        .storage_wal_reclaim_plan_from_claims(1, &[], &[])
        .expect("the bucket keeps both claims");
    assert!(
        plan.durable_bucket_generation_frontier_index_log_sequence < manifest.index_log_sequence.max(1),
        "the floor {} is not below the dump at {}: the second write's record could be dropped",
        plan.durable_bucket_generation_frontier_index_log_sequence, manifest.index_log_sequence
    );
}

/// THE COST GUARD: past the byte gate, a round whose claims can answer builds no reclaim plan and
/// visits no live block.
#[test]
fn past_the_byte_gate_a_round_with_known_claims_lists_no_block() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // A periodic round needs a published checkpoint lifetime, which only a dump that goes through
    // the durable path creates; the warm-up's direct capture publishes none, and a round on a shard
    // that never published one declines before the gate ("no publication lifetime").
    engine.write_ahead_log_store().flush(1).unwrap();
    engine.create_bucket_dump_manifest_and_clear(1, Vec::<u32>::new(), true).unwrap();
    for item in 0..64 {
        set(&engine, &format!("cost-key-{item:03}"), &[b'a'; 48]);
    }
    assert!(engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]).is_some(),
        "the fixture must leave every claim known");
    crate::engine::reset_live_block_scan_entries();
    let wal_builds_before = crate::engine::calling_thread_wal_reclaim_plan_builds();
    let report = crate::engine::with_periodic_index_gc_bytes_threshold_for_test(0, || {
        engine.apply_periodic_index_gc(
            StorageLifecycleRequest { shard_id: 1, ..Default::default() },
            None,
            crate::engine::reports::DEFAULT_INDEX_GC_MAX_ENTRIES_PER_ROUND,
        )
    });
    let visits = crate::engine::live_block_scan_entries();
    let wal_builds = crate::engine::calling_thread_wal_reclaim_plan_builds() - wal_builds_before;
    assert!(report.retain_from_index_log_sequence.is_some(), "the round did not get past the gate: {report:?}");
    assert_eq!(wal_builds, 0, "past the gate the round built the whole reclaim plan");
    assert_eq!(visits, 0, "past the gate the round listed live blocks");
}
