// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! WHERE THE INDEX LOG'S BYTES ARE ON A QUIET STORE AFTER ITS DUMPS.
//!
//! A probe, not a guard: it prints one line and is `#[ignore]`d. It answers how much of the log
//! is bucket-dump records, how much of that is still current, and how much is everything else
//! (deltas, anchors, meta, relocation), so that a decision about where bucket-dump records
//! should live rests on a measurement. Run with
//! `--ignored --nocapture`, and read the `INDEX_LOG_SPLIT` line.
#![allow(clippy::all)]
use super::*;

fn open(dir: &std::path::Path) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    let response = engine.load_shard_with(crate::control::LoadShardRequest {
        shard_id: 1,
        table_name: "byte-split".to_string(),
        shard_uri: "local://byte-split/1".to_string(),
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

fn dump_everything(engine: &TemporalEngine) {
    let manifest = engine.create_bucket_dump_manifest(1, Vec::new()).unwrap();
    engine.clear_dumped_bucket_dirty_state(1, &manifest);
}

/// KEYS (default 100000) keys, a full dump, then an overwrite of one key in five and a second full
/// dump: the first leaves every bucket's records, the second supersedes part of them.
#[test]
#[ignore = "a probe: prints INDEX_LOG_SPLIT, asserts only that it saw something"]
fn what_the_index_log_holds_after_two_dumps() {
    let keys: usize = std::env::var("KEYS").ok().and_then(|v| v.parse().ok()).unwrap_or(100_000);
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    set(&engine, "warm-up", b"w");
    dump_everything(&engine);
    for item in 0..keys {
        set(&engine, &format!("split-key-{item:08}"), &[b'v'; 48]);
    }
    dump_everything(&engine);
    for item in (0..keys).step_by(5) {
        set(&engine, &format!("split-key-{item:08}"), &[b'w'; 48]);
    }
    dump_everything(&engine);
    let split = engine.index_log_store.byte_split(1).unwrap();
    let total = split.other_bytes + split.bucket_record_bytes;
    assert!(total > 0, "the probe saw an empty log");
    let pct = |part: u64| if total == 0 { 0.0 } else { part as f64 * 100.0 / total as f64 };
    println!(
        "INDEX_LOG_SPLIT keys={keys} total_bytes={total} other_bytes={} other_records={} \
         bucket_record_bytes={} bucket_records={} bucket_current_by_record={} bucket_current_by_item={} \
         bucket_share_pct={:.1} current_by_item_share_pct={:.1} garbage_by_item_share_pct={:.1}",
        split.other_bytes,
        split.other_records,
        split.bucket_record_bytes,
        split.bucket_records,
        split.bucket_bytes_current_by_record,
        split.bucket_bytes_current_by_item,
        pct(split.bucket_record_bytes),
        pct(split.bucket_bytes_current_by_item),
        pct(split.bucket_record_bytes - split.bucket_bytes_current_by_item),
    );
}
