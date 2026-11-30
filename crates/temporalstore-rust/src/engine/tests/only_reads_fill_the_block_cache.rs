// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! NO WRITE, LOAD OR WARM-UP PUTS A SLAB BLOCK IN THE ENGINE CACHE.
//!
//! A slab block enters a cache one way: a client read that missed fills the block cache. The engine
//! cache holds resident values, and a slab block is not one.
//!
//! * `a_feature_write_and_a_reload_put_no_slab_block_in_the_engine_cache` -- a packed feature write
//!   used to put each block it appended, and a reload used to put every block it rebuilt a view
//!   from. Both read back what was written, and neither leaves a block key in the engine cache.
//! * `a_warm_up_fills_the_block_cache_and_nothing_without_one` -- a warm-up reads through the block
//!   cache and fills only it; with no block cache it reads nothing.

#![allow(clippy::all)]
use super::*;

use crate::block_store::block_cache::BlockCache;
use crate::types::FeaturePoint;

fn engine_on(dir: &std::path::Path, block_cache: Option<std::sync::Arc<BlockCache>>) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    if let Some(block_cache) = block_cache {
        engine.block_store().attach_block_cache(block_cache);
    }
    engine.load_shard(1);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let outcome = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(outcome.status.ok, "{:?}", outcome.response);
    outcome.response
}

fn block_keys(engine: &TemporalEngine) -> usize {
    engine.cache.keys_for_shard(1).into_iter().filter(|key| key.namespace == "page").count()
}

fn points(n: u64) -> Vec<FeaturePoint> {
    (0..n).map(|i| FeaturePoint { timestamp_ms: 1_000 + i, value: format!("v{i}").into_bytes() }).collect()
}

fn feature_values(engine: &TemporalEngine) -> Vec<Vec<u8>> {
    match run(engine, Command::FeatureQuery { key: "f".into(), start_ms: 0, end_ms: u64::MAX, count: None }) {
        CommandResponse::FeaturePoints { points } => points.into_iter().map(|point| point.value).collect(),
        other => panic!("FeatureQuery answered {other:?}"),
    }
}

#[test]
fn a_feature_write_and_a_reload_put_no_slab_block_in_the_engine_cache() {
    let dir = tempfile::tempdir().expect("tempdir");
    let expected: Vec<Vec<u8>> = points(64).into_iter().map(|point| point.value).collect();
    {
        let engine = engine_on(dir.path(), None);
        run(&engine, Command::FeatureAppend { key: "f".into(), points: points(64) });
        for i in 0..16 {
            run(&engine, Command::StringSet { key: format!("s{i}"), value: vec![i as u8; 300] });
        }
        assert_eq!(block_keys(&engine), 0, "a write put slab blocks in the engine cache");
        assert_eq!(expected, feature_values(&engine), "the series reads back");
    }
    let reloaded = engine_on(dir.path(), None);
    assert_eq!(block_keys(&reloaded), 0, "a reload put slab blocks in the engine cache");
    assert_eq!(expected, feature_values(&reloaded), "the series reads back after a reload");
    match run(&reloaded, Command::StringGet { key: "s3".into() }) {
        CommandResponse::Bytes { value } => assert_eq!(Some(vec![3u8; 300]), value),
        other => panic!("GET answered {other:?}"),
    }
    assert_eq!(block_keys(&reloaded), 0, "a read put a slab block in the engine cache");
}

fn hash_entries(engine: &TemporalEngine) -> Vec<(String, Vec<u8>)> {
    engine.cache.clear_memory_for_test();
    match run(engine, Command::HashGetAll { key: "h".into() }) {
        CommandResponse::HashEntries { mut entries } => {
            entries.sort();
            entries
        }
        other => panic!("HGETALL answered {other:?}"),
    }
}

/// A HASH REWRITE RETIRES NO BLOCK, AND NO BLOCK OF THE OLD FRAME ANSWERS FOR THE NEW ONE. The
/// rewrite drops the resident copy of a log-carried frame only; a frame in a slab is left in the
/// block cache under its own address, which the rewrite never reuses.
#[test]
fn a_rewritten_hash_field_is_never_served_from_the_block_of_the_old_frame() {
    let dir = tempfile::tempdir().expect("tempdir");
    let block_cache = BlockCache::for_test(&dir.path().join("block-cache"));
    let engine = engine_on(dir.path(), Some(block_cache.clone()));
    run(&engine, Command::HashSet { key: "h".into(), field: "kept".into(), value: b"same".to_vec() });
    for round in 0u8..4 {
        // Same width every round, so only the address tells the frames apart.
        run(&engine, Command::HashSet { key: "h".into(), field: "f".into(), value: vec![round; 64] });
        let expected = vec![("f".to_string(), vec![round; 64]), ("kept".to_string(), b"same".to_vec())];
        assert_eq!(expected, hash_entries(&engine), "round {round}: first read");
        assert_eq!(expected, hash_entries(&engine), "round {round}: second read");
    }
    let stats = block_cache.stats();
    assert!(stats.hits >= 4 && stats.fills >= 4, "the reads did not go through the block cache: {stats:?}");
    assert_eq!(block_keys(&engine), 0);
}

#[test]
fn a_warm_up_fills_the_block_cache_and_nothing_without_one() {
    for with_block_cache in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let block_cache = with_block_cache.then(|| BlockCache::for_test(&dir.path().join("block-cache")));
        let engine = engine_on(dir.path(), block_cache.clone());
        for i in 0..8 {
            run(&engine, Command::StringSet { key: format!("w{i}"), value: vec![i as u8; 200] });
        }
        let reads = engine.block_store().stats().reads;
        let report = engine.storage_cache_warmup_report(1, Vec::<u32>::new());
        assert!(report.considered_block_refs >= 8, "{report:?}");
        assert_eq!(block_keys(&engine), 0, "a warm-up put slab blocks in the engine cache");
        match block_cache {
            None => {
                assert_eq!(report.warmed_block_refs, 0, "nothing to warm without a block cache: {report:?}");
                assert_eq!(engine.block_store().stats().reads, reads, "a warm-up with no block cache read a slab");
            }
            Some(block_cache) => {
                assert_eq!(report.warmed_block_refs, report.considered_block_refs, "{report:?}");
                assert_eq!(block_cache.stats().fills as usize, report.considered_block_refs, "{:?}", block_cache.stats());
                let again = engine.storage_cache_warmup_report(1, Vec::<u32>::new());
                assert_eq!(again.already_cached_block_refs, again.considered_block_refs, "{again:?}");
                assert_eq!(again.block_store_reads, 0, "{again:?}");
            }
        }
    }
}
