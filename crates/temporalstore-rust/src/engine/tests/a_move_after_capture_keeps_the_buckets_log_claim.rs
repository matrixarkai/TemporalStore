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

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

fn restore_tree(snapshot: &std::path::Path, live: &std::path::Path) {
    if live.exists() {
        std::fs::remove_dir_all(live).unwrap();
    }
    if snapshot.exists() {
        copy_tree(snapshot, live);
    }
}

/// The dump re-points each moved key at its new block before one sync covers all of them. A crash
/// in that window loses the block bytes, but nothing durable names them: the served index and the
/// manifests still name the log records, and the records are still there because the buckets'
/// dirty claims pin them. The reopen must read every key from its log record.
#[test]
fn a_crash_between_the_move_and_its_sync_reads_every_key_from_the_log() {
    const KEYS: usize = 40;
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let saved = tempfile::tempdir().unwrap();
    let value = |item: usize| format!("crash-window-value-{item:03}").into_bytes();
    let engine = open(dir.path());
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("crash-key-{item:03}"), value: value(item) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    // The durable state a crash falls back to: a served index naming the log addresses.
    engine.flush_shard_index(1);
    assert_eq!(engine.wal_resident_block_count(1), KEYS, "every value must be log-resident before the move");
    for part in ["blocks", "cache"] {
        if dir.path().join(part).exists() {
            copy_tree(&dir.path().join(part), &saved.path().join(part));
        }
    }
    let moved = engine.materialize_resident_blocks_in_buckets(1, &std::collections::BTreeSet::new());
    assert_eq!(moved, KEYS, "the move must re-point every value");
    // NON-VACUITY: the live index now names blocks, so a reopen that still finds the values found
    // them somewhere other than where this process last pointed.
    assert_eq!(engine.wal_resident_block_count(1), 0, "the move left values log-resident");
    // The crash: no sync, no dump, no flush; the block bytes written since the snapshot are lost.
    drop(engine);
    for part in ["blocks", "cache"] {
        restore_tree(&saved.path().join(part), &dir.path().join(part));
    }

    let reopened = open(dir.path());
    assert!(reopened.synthetic_address_count_for_test(1) > 0,
        "the reopened index does not name the log records, so this did not test the crash window");
    let wrong: Vec<usize> = (0..KEYS)
        .filter(|item| {
            let response = reopened.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("crash-key-{item:03}") },
            });
            !matches!(&response.response, CommandResponse::Bytes { value: Some(bytes) } if *bytes == value(*item))
        })
        .collect();
    assert!(wrong.is_empty(), "{} of {KEYS} keys unreadable after a crash before the move's sync, first {:?}",
        wrong.len(), &wrong[..wrong.len().min(5)]);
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
