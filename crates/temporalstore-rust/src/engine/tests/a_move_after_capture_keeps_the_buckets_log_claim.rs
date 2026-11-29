// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A LOG-RESIDENT VALUE MOVED INTO A BLOCK AFTER A DUMP CAPTURED ITS BUCKET MUST LEAVE THAT BUCKET
//! HOLDING ITS LOG CLAIM.
//!
//! The dump moves the log-resident values of the buckets it captures before it captures them. A move
//! that lands after the capture (the periodic pass, or a request-driven one) rebinds a value whose
//! old record no published image names as a block. That record stays safe only while the bucket
//! keeps `first_dirty_wal_sequence`, because the claim is what caps how far the log may be
//! truncated. The dump's clear zeroes the claim for a bucket whose state still matches what it
//! captured, so the clear must see the move as a change and leave the claim alone.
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
        table_name: "move-claim".to_string(),
        shard_uri: "local://move-claim/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: 1023,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
}

/// Writes one value-once key, dumps its bucket without the completing clear, optionally moves the
/// value into a block, then runs the clear. Returns the bucket's (dirty, first_dirty_wal_sequence).
fn claim_after_clear(move_after_capture: bool) -> (bool, u64) {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let key = "move-claim-key";
    let response = engine.execute(ExecuteRequest {
        shard_id: 1,
        command: Command::StringSet { key: key.to_string(), value: b"value-moved-after-capture".to_vec() },
    });
    assert!(response.status.ok, "{:?}", response.status);
    assert!(engine.wal_resident_block_count(1) > 0, "the value is not log-resident; nothing to move");
    let bucket = engine.routing_bucket_for_key(1, key);
    // The non-completing dump does not move anything, so the capture names the log address.
    let manifest = engine.create_bucket_dump_manifest(1, [bucket]).unwrap();
    if move_after_capture {
        assert_eq!(engine.materialize_synthetic_blocks(1), 1, "the value must move after the capture");
    }
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
    engine.shards.with_state(1, |state| {
        let node = state.unwrap().bucket_index.bucket_map.get(&bucket).unwrap();
        (node.dirty(), node.first_dirty_wal_sequence)
    })
}

#[test]
fn a_move_after_the_capture_leaves_the_claim_in_place() {
    let (dirty, claim) = claim_after_clear(true);
    assert!(dirty && claim != 0,
        "the clear zeroed the claim (dirty {dirty}, claim {claim}) of a bucket whose value moved after the \
         capture: the old log record is named by no published image and nothing caps truncation below it");
}

#[test]
fn without_a_move_the_clear_does_zero_the_claim() {
    // CONTROL: the clear really runs and really zeroes a matching bucket, so the test above is about
    // the move and not about a clear that never fires.
    let (dirty, claim) = claim_after_clear(false);
    assert!(!dirty && claim == 0, "a bucket unchanged since the capture kept dirty {dirty}, claim {claim}");
}
