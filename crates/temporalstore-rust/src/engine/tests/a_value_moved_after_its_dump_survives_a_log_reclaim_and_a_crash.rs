// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A VALUE MOVED AFTER ITS BUCKET WAS DUMPED SURVIVES A LOG RECLAIM AND A CRASH.
//!
//! A dump that does not move leaves its buckets clean while the image it published still names
//! each value by its log record. The periodic move then writes those values into blocks, drops
//! their log registrations and re-files the buckets dirty, but writes no log record, so the
//! buckets carry no log claim at all. Nothing holds those records by registration or by claim.
//!
//! What protects them is the reclaim plan: a dirty bucket that cannot name its claim refuses the
//! whole reclaim (`slot_generation_without_durable_dump`), so no record goes until a dump covers
//! the bucket. Here the reclaim is asked for in that state and must refuse for that reason; then
//! the process dies before any dump and before the move's block writes reach disk, and the reopen
//! must read every key from its log record.
#![allow(clippy::all)]
use super::*;

const KEYS: usize = 600;
const LAST_BUCKET: u32 = 63;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        16 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "moved-after-dump".to_string(),
        shard_uri: "local://moved-after-dump/1".to_string(),
        start_routing_bucket: 0,
        end_routing_bucket: LAST_BUCKET,
        readonly: false,
        load_version: 1,
        local_node_id: Some(1),
    });
    assert!(response.status.ok, "load shard 1: {:?}", response.status);
    engine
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

#[test]
fn a_value_moved_after_its_dump_is_read_back_after_a_log_reclaim_and_a_crash() {
    let _on = crate::engine::value_once_in_test(true);
    let dir = tempfile::tempdir().unwrap();
    let saved = tempfile::tempdir().unwrap();
    let value = |item: usize| {
        let mut bytes = format!("moved-after-dump-{item:04}-").into_bytes();
        bytes.resize(1024, (item % 251) as u8);
        bytes
    };
    let engine = open(dir.path());
    for item in 0..KEYS {
        let response = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("moved-key-{item:04}"), value: value(item) },
        });
        assert!(response.status.ok, "{:?}", response.status);
    }
    assert_eq!(engine.wal_resident_block_count(1), KEYS, "every value must be log-resident before the dump");
    // A dump that moves nothing: the image names the log records, and the buckets go clean.
    engine.dump_without_moving_for_test(1, 0..=LAST_BUCKET);
    assert!(!engine.has_dirty_bucket_without_wal_claim(1), "the dump left a dirty bucket");
    for part in ["blocks", "cache"] {
        if dir.path().join(part).exists() {
            copy_tree(&dir.path().join(part), &saved.path().join(part));
        }
    }

    let moved = engine.materialize_periodic_resident_blocks(1, 0);
    assert_eq!(moved, KEYS, "the periodic move must re-point every value");
    // NON-VACUITY: the state under test. No registration holds the records, and the buckets the
    // move re-dirtied name no log claim.
    assert_eq!(engine.registration_count_for_test(1), 0, "the move left registrations holding the log");
    assert!(engine.has_dirty_bucket_without_wal_claim(1), "the move left no bucket dirty without a log claim");

    let plan = engine.storage_wal_reclaim_plan(1, [], []);
    let report = engine.apply_storage_wal_reclaim(plan);
    println!("reclaim applied {} removed {} records, blockers {:?}",
        report.applied, report.wal_records_removed, report.plan.blocker_reasons);
    assert!(!report.applied && report.wal_records_removed == 0,
        "the reclaim ran with a bucket dirty at claim 0: {:?}", report.plan.blocker_reasons);
    assert!(report.plan.blocker_reasons.iter().any(|reason| reason == "slot_generation_without_durable_dump"),
        "the reclaim refused for another reason, so the unclaimed bucket was not what held it: {:?}",
        report.plan.blocker_reasons);

    // The crash: no dump, no sync; the block bytes the move wrote are lost.
    drop(engine);
    for part in ["blocks", "cache"] {
        restore_tree(&saved.path().join(part), &dir.path().join(part));
    }
    let reopened = open(dir.path());
    let wrong: Vec<usize> = (0..KEYS)
        .filter(|item| {
            let response = reopened.execute(ExecuteRequest {
                shard_id: 1,
                command: Command::StringGet { key: format!("moved-key-{item:04}") },
            });
            !matches!(&response.response, CommandResponse::Bytes { value: Some(bytes) } if *bytes == value(*item))
        })
        .collect();
    assert!(wrong.is_empty(), "{} of {KEYS} keys unreadable after a log reclaim and a crash, first {:?}",
        wrong.len(), &wrong[..wrong.len().min(5)]);
}
