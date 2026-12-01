// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! A LOST TRUNCATION MARK ONLY MEANS READING REFLECTED RECORDS AGAIN.
//!
//! A truncation of the index log moves a mark and writes it beside the log by rename, without a
//! barrier. A crash can therefore leave the mark lower than it was, or absent. This fixture
//! makes that crash by hand: it writes keys, dumps every bucket, truncates the log through the
//! dumped frontier, and then puts the mark back to where it was before the truncation, as if
//! the rename never landed. The reopened store has to serve every key with its latest value:
//! the records the old mark brings back are ones the dump already reflects.
#![allow(clippy::all)]
use super::*;

const SHARD: u64 = 1;
const KEYS: usize = 600;

fn key_at(item: usize) -> String {
    format!("marked-{item:05}")
}

fn value_for(item: usize, generation: usize) -> Vec<u8> {
    format!("value-{item:05}-g{generation}-{}", "m".repeat(48)).into_bytes()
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

fn dump_every_bucket(engine: &TemporalEngine) {
    let buckets: std::collections::BTreeSet<u32> =
        (0..KEYS).map(|item| engine.routing_bucket_for_key(SHARD, &key_at(item))).collect();
    engine
        .create_bucket_dump_manifest_and_clear(SHARD, buckets.iter().copied(), true)
        .expect("a completing dump of every bucket");
}

fn mark_path(dir: &std::path::Path) -> std::path::PathBuf {
    crate::index_log::truncation_mark_path(&dir.join("indexes").join("indexlogs"), SHARD)
}

#[test]
fn a_reopen_after_a_lost_truncation_mark_serves_every_key() {
    // Per-write index records, so the log holds records a truncation can remove.
    let _value_once = crate::engine::value_once_in_test(false);
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = engine_over(dir.path());
    for item in 0..KEYS {
        set(&engine, item, 0);
    }
    dump_every_bucket(&engine);
    for item in 0..KEYS / 2 {
        set(&engine, item, 1);
    }
    dump_every_bucket(&engine);
    let before = std::fs::read_to_string(mark_path(dir.path())).ok();
    let plan = engine.storage_wal_reclaim_plan(SHARD, Vec::new(), Vec::new());
    assert!(plan.safe_to_reclaim, "PRECONDITION: the frontier is known: {:?}", plan.blocker_reasons);
    let report = engine
        .index_log_store
        .gc_before_sequence(SHARD, plan.retain_from_index_log_sequence)
        .expect("truncate through the dumped frontier");
    assert!(report.records_removed > 0, "PRECONDITION: the truncation removed records: {report:?}");
    let after = std::fs::read_to_string(mark_path(dir.path())).expect("the mark was written");
    assert_ne!(before.as_deref(), Some(after.as_str()), "PRECONDITION: the mark moved");
    drop(engine);

    // THE CRASH: the rename never landed, so the mark is what it was before the truncation.
    match &before {
        Some(text) => std::fs::write(mark_path(dir.path()), text).expect("restore the old mark"),
        None => std::fs::remove_file(mark_path(dir.path())).expect("remove the new mark"),
    }

    let reopened = engine_over(dir.path());
    let mut served = 0usize;
    for item in 0..KEYS {
        let response = reopened.execute(ExecuteRequest {
            shard_id: SHARD,
            command: Command::StringGet { key: key_at(item) },
        });
        assert!(response.status.ok, "read {item}: {:?}", response.status);
        let generation = usize::from(item < KEYS / 2);
        match response.response {
            CommandResponse::Bytes { value: Some(bytes) } => {
                assert_eq!(bytes, value_for(item, generation), "key {item} has the wrong value");
                served += 1;
            }
            other => panic!("key {item} is gone after the reopen: {other:?}"),
        }
    }
    assert_eq!(served, KEYS);
}
