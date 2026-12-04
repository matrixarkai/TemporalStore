// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE INDEX COLLECTION'S GATE LISTS NO DUMP MANIFEST.
//!
//! The two plans the periodic collection builds each round (from the recorded frontier and from
//! the dirty buckets' claims) used to list the shard's manifest directory and hand the result to
//! `finish_wal_reclaim_plan`, which never reads it. The listing costs a directory walk and one stat
//! per manifest file, every round, so an idle shard paid for a number that grows with the files
//! in the directory and bought nothing.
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
        table_name: "gate-lists-no-manifests".to_string(),
        shard_uri: "local://gate-lists-no-manifests/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn set(engine: &TemporalEngine, key: &str, value: &[u8]) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: value.to_vec() },
    });
    assert!(response.status.ok, "{key}: {:?}", response.status);
}

const ROUNDS: u64 = 20;

/// Listings of the manifest directory made by `ROUNDS` gate plans, on this thread.
fn listings_over_rounds(engine: &TemporalEngine, planted: bool) -> u64 {
    crate::engine::storage_lifecycle_methods::PLANT_THE_GATE_PLANS_LIST_THE_MANIFESTS
        .with(|plant| plant.set(planted));
    crate::engine::reset_bucket_dump_manifest_io_counts();
    for _ in 0..ROUNDS {
        let _ = engine.storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[]);
        let _ = engine.storage_wal_reclaim_plan_from_claims(1, &[], &[]);
    }
    let listings = crate::engine::bucket_dump_manifest_io_counts().dir_listings;
    crate::engine::storage_lifecycle_methods::PLANT_THE_GATE_PLANS_LIST_THE_MANIFESTS
        .with(|plant| plant.set(false));
    listings
}

/// ONE DUMP, THEN QUIET ROUNDS. After the dump a manifest exists and a frontier is recorded, so
/// the recorded plan answers; the claims plan is asked as well, so both call sites are covered.
/// The plant restores the listing and must turn the zero below into at least one per call, which
/// is also what shows the counter can see a listing at all.
#[test]
fn a_collection_round_lists_no_dump_manifests() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, "warm-up", b"w");
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    for item in 0..16 {
        set(&engine, &format!("quiet-{item:02}"), &[b'q'; 32]);
    }
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    assert!(
        engine.storage_wal_reclaim_plan_from_dumped_frontier(1, &[], &[]).is_some(),
        "the fixture must have a recorded frontier, or the recorded plan is not exercised"
    );

    // CONTROL: planted, the same rounds list the directory at least once per recorded plan.
    let planted = listings_over_rounds(&engine, true);
    assert!(
        planted >= ROUNDS,
        "the planted listing made {planted} listings over {ROUNDS} rounds: the counter cannot see one"
    );
    let listed = listings_over_rounds(&engine, false);
    assert_eq!(listed, 0, "{ROUNDS} gate plans listed the manifest directory {listed} times");
}
