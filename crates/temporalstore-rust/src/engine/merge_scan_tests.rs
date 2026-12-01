// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE MERGE SCAN STEPS OVER OBJECTS, NOT BUCKETS.
//!
//! A step looks at no more than [`MERGE_SCAN_OBJECTS_PER_STEP`] objects from a cursor that persists
//! between steps, through each bucket's owners. An object with fewer than two refs is passed over
//! before anything is allocated for it, so a step over a store with nothing to merge builds no
//! identity index and visits no owner through one:
//!
//! * a hash of three small blocks is found again after the cursor has passed it and wrapped;
//! * an idle step's identity visits are zero and its objects are within the budget;
//! * the plant restores the bucket walk (every block of every object of 200 buckets), and the same
//!   guard must then see identity visits.

use super::*;
use crate::engine::{MergeScanCursor, MERGE_SCAN_OBJECTS_PER_STEP};

/// Single-block objects spread across the shard's buckets: many more than one step's budget.
const FILLER: usize = 2_000;
/// The hash whose fields are written one command each, so each field is its own small block.
const TRIPLE: &str = "triple";

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    assert!(
        engine
            .load_shard_with(crate::control::LoadShardRequest {
                shard_id: 1,
                load_version: 0,
                local_node_id: None,
                shard_uri: String::new(),
                start_routing_bucket: 0,
                end_routing_bucket: u32::MAX,
                readonly: false,
                table_name: String::new(),
            })
            .status
            .ok
    );
    assert!(
        engine
            .set_config(crate::control::SetConfigRequest {
                shard_id: 1,
                config: Config { version: 2, async_storage: false, ..Config::default() },
            })
            .status
            .ok
    );
    engine
}

fn hash_set(engine: &TemporalEngine, key: &str, field: &str, value: Vec<u8>) {
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::HashSet { key: key.into(), field: field.into(), value },
    });
    assert!(response.status.ok, "{:?}", response.status);
}

/// `FILLER` one-field hashes and as many strings, all single-block, and the three-block hash when
/// `with_triple`.
fn seed(engine: &TemporalEngine, with_triple: bool) {
    for i in 0..FILLER {
        hash_set(engine, &format!("filler-{i}"), "f", vec![1; 32]);
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("string-{i}"), value: vec![2; 32] },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    if with_triple {
        for field in 0..3u8 {
            hash_set(engine, TRIPLE, &format!("f-{field}"), vec![field; 64]);
        }
    }
    // CONTROL: the owners index the object scan reads is there, so a pass of these tests is not
    // the bucket-walk fallback passing for it.
    let owners = engine.shards.with_state(1, |shard| shard.unwrap().bucket_index.bucket_owners.get().is_some());
    assert!(owners, "the shard has no owners index, so the step would fall back to the bucket walk");
}

/// One step over the seeded store, with the identity visits it made on this thread.
fn idle_step(plant: bool) -> (crate::engine::MergeScan, usize) {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, false);
    super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| walk.set(plant));
    let mut cursor = MergeScanCursor::default();
    let measured = crate::engine::state::measure_block_identity_visits_for_test(|| {
        engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP)
    });
    super::compaction_slices::MERGE_SCAN_WALKS_BUCKETS_FOR_PLANT.with(|walk| walk.set(false));
    measured
}

/// THE SCAN STILL FINDS A THREE-BLOCK HASH AFTER ITS CURSOR WRAPS. The cursor starts just past the
/// hash's bucket, so the hash can only be reached by wrapping to the first bucket; every step stays
/// within its object budget, and the candidate names all three blocks.
#[test]
fn the_merge_scan_finds_a_three_block_object_after_the_cursor_wraps() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    seed(&engine, true);
    let bucket = block_routing_bucket(TRIPLE, 0, u32::MAX);
    let mut cursor = MergeScanCursor { bucket: Some(bucket), next_owner: usize::MAX };
    let mut wrapped = false;
    let mut steps = 0;
    let candidate = loop {
        let scan = engine.merge_scan_step(1, &mut cursor, MERGE_SCAN_OBJECTS_PER_STEP);
        assert!(scan.examined_objects <= MERGE_SCAN_OBJECTS_PER_STEP,
            "a step looked at {} objects past a budget of {MERGE_SCAN_OBJECTS_PER_STEP}", scan.examined_objects);
        if let Some(found) = scan.candidates.into_iter().find(|candidate| &*candidate.object_key == TRIPLE) {
            break found;
        }
        wrapped |= scan.wrapped;
        steps += 1;
        assert!(steps < 1_000, "the scan never found the three-block hash");
    };
    assert!(wrapped, "the hash was found before the cursor wrapped, so the wrap was not exercised");
    assert!(steps > 1, "CONTROL: one step covered the whole shard, so the cursor carried nothing");
    assert_eq!(candidate.blocks.len(), 3, "the hint picked {} of the hash's 3 blocks", candidate.blocks.len());
}

/// AN IDLE STEP LOOKS AT OBJECTS AND BUILDS NO IDENTITY INDEX. Over a store of single-block objects
/// the step finds nothing, looks at no more than its budget of objects, and visits no owner through
/// an identity index (the bucket walk rebuilt one per bucket and visited every owner in it).
#[test]
fn an_idle_merge_scan_step_visits_no_identity_index() {
    let (scan, identity_visits) = idle_step(false);
    assert!(scan.candidates.is_empty(), "a store of single-block objects gave candidates: {scan:?}");
    assert!(scan.examined_objects > 0, "CONTROL: the step looked at no object, so it measured nothing");
    assert!(scan.examined_objects <= MERGE_SCAN_OBJECTS_PER_STEP,
        "an idle step looked at {} objects past a budget of {MERGE_SCAN_OBJECTS_PER_STEP}", scan.examined_objects);
    assert_eq!(identity_visits, 0, "an idle step visited {identity_visits} owners through an identity index");
}

/// THE PLANT: the step walks whole buckets again. The guard above must then see identity visits.
#[test]
fn with_the_bucket_walk_planted_an_idle_step_visits_owners_through_an_identity_index() {
    let (scan, identity_visits) = idle_step(true);
    assert!(scan.examined_buckets > 0, "CONTROL: the planted walk entered no bucket");
    assert!(identity_visits > 0, "the planted bucket walk visited no owner, so the guard above proves nothing");
}
