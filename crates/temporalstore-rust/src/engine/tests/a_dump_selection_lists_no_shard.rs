// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE DUMP SELECTION RANKS THE DIRTY BUCKETS FROM THEIR CLAIMS, WITHOUT LISTING THE SHARD.
//!
//! The executed plan used to list every ref holder of the shard under one read whenever a dirty
//! bucket's flag and the dirty-object set disagreed, only to order the dirty buckets by a tiebreak.
//! The ranking keeps only buckets with a dirty claim and orders them by the oldest undumped write,
//! then by whether the newest dump covers them, which the claims and the newest manifest answer.
//! So the executed plan must take no listing, and must select the same buckets in the same order
//! as the detailed plan, which still lists the shard for its report.
#![allow(clippy::all)]
use super::*;

use crate::engine::bucket_summary_snapshot::WHOLE_SHARD_SUMMARY_CAPTURES;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "selection".to_string(),
        shard_uri: "local://selection/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 255,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

fn write(engine: &TemporalEngine, from: usize, to: usize, generation: usize) {
    for item in from..to {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet {
                key: format!("select-{item:05}"),
                value: format!("value-{item}-{generation}").into_bytes(),
            },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
}

fn listings() -> u64 {
    WHOLE_SHARD_SUMMARY_CAPTURES.with(|count| count.get())
}

#[test]
fn the_executed_dump_selection_takes_no_shard_listing_and_matches_the_report() {
    const CAP: usize = 8;
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    // A first dump covers some buckets, so the "covered by the newest dump" tiebreak has both values,
    // then more writes dirty buckets inside and outside it.
    write(&engine, 0, 400, 0);
    let first = engine.storage_lifecycle_plan(StorageLifecycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: CAP,
        ..StorageLifecycleRequest::default()
    });
    assert!(!first.selected_dump_buckets.is_empty(), "the fixture dirtied nothing");
    engine
        .create_bucket_dump_manifest_and_clear(1, first.selected_dump_buckets.clone(), true)
        .expect("a first dump");
    write(&engine, 0, 600, 1);

    let request = StorageLifecycleRequest {
        shard_id: 1,
        max_dump_buckets_per_round: CAP,
        ..StorageLifecycleRequest::default()
    };
    let before = listings();
    let (executed, _) = engine.storage_lifecycle_pressure_plan(request.clone(), false);
    assert_eq!(listings(), before, "the executed plan listed the shard to select its dump buckets");
    // NON-VACUITY: the cap bound, so the order decided which buckets were selected.
    assert_eq!(executed.selected_dump_buckets.len(), CAP);
    assert!(executed.dirty_bucket_count > CAP, "only {} dirty buckets", executed.dirty_bucket_count);

    let before = listings();
    let detailed = engine.storage_lifecycle_plan(request);
    assert!(listings() > before, "the detailed plan no longer lists the shard; its report has no summaries");
    assert_eq!(executed.selected_dump_buckets, detailed.selected_dump_buckets,
        "the executed and detailed plans select different buckets");
    // The executed plan captures only the claims its cap can reach: a window of the detailed
    // ranking, in the same order, with the whole set's count.
    let mut whole = detailed.dirty_buckets.iter();
    assert!(executed.dirty_buckets.iter().all(|bucket| whole.any(|other| other == bucket)),
        "the executed and detailed plans rank the dirty buckets differently: {:?} vs {:?}",
        executed.dirty_buckets, detailed.dirty_buckets);
    assert_eq!(executed.dirty_bucket_count, detailed.dirty_buckets.len());
}
