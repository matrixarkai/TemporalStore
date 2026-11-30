// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE BLOCK CACHE HOLDS ONLY BLOCKS THAT CLIENT READS FETCHED FROM SLABS.
//!
//! * `a_block_read_from_a_slab_is_served_from_the_block_cache_the_next_time` -- a write fills
//!   nothing; the first read goes to the slab and fills the block cache once; the second read is a
//!   block-cache hit that reads no slab; and the engine cache never takes the slab block.
//! * `a_rewritten_value_is_never_served_from_the_block_cache_entry_of_the_old_one` -- an overwrite
//!   lands at a new address, so the block-cache entry of the old one can never answer for it. A key
//!   that dropped the position would serve the old value here.
//! * `two_stores_serving_one_shard_share_the_block_cache_without_seeing_each_others_blocks` -- one
//!   cache, two stores, the same shard id and the same first address: each reads its own bytes.
//!   A key that dropped the store would serve the first store's bytes to the second.
//! * `a_reload_fills_nothing_and_without_a_block_cache_every_read_goes_to_the_slab` -- reopening the
//!   engine rebuilds its views from the slabs without a single block-cache fill, and an engine with
//!   no block cache attached reads the slab every time.

#![allow(clippy::all)]
use super::*;

use crate::block_store::block_cache::{BlockCache, BlockCacheConfig, BlockCacheStats};

fn block_cache(dir: &std::path::Path) -> std::sync::Arc<BlockCache> {
    BlockCache::open(&BlockCacheConfig {
        enabled: true,
        memory_bytes: 16 << 20,
        pmem_bytes: 0,
        ssd_bytes: 0,
        dir: dir.to_path_buf(),
    })
    .expect("open the block cache")
    .expect("an enabled block cache is built")
}

fn engine_on(dir: &std::path::Path, cache: Option<&std::sync::Arc<BlockCache>>) -> TemporalEngine {
    let engine = TemporalEngine::with_local_dirs(
        64 * 1024 * 1024,
        dir.join("cache"),
        dir.join("blocks"),
        dir.join("indexes"),
    );
    if let Some(cache) = cache {
        assert!(engine.block_store().attach_block_cache(std::sync::Arc::clone(cache)));
    }
    engine.load_shard(1);
    engine
}

fn run(engine: &TemporalEngine, command: Command) -> CommandResponse {
    let outcome = engine.execute(ExecuteRequest { shard_id: 1, command });
    assert!(outcome.status.ok, "{:?}", outcome.response);
    outcome.response
}

fn set(engine: &TemporalEngine, key: &str, value: &[u8]) {
    run(engine, Command::StringSet { key: key.to_string(), value: value.to_vec() });
}

/// A read with nothing resident: the engine cache is emptied first, so the read has to go to
/// storage, where only the block cache stands before the slab.
fn cold_read(engine: &TemporalEngine, key: &str) -> Option<Vec<u8>> {
    engine.cache.clear_memory_for_test();
    match run(engine, Command::StringGet { key: key.to_string() }) {
        CommandResponse::Bytes { value } => value,
        other => panic!("GET {key} answered {other:?}"),
    }
}

fn slab_reads(engine: &TemporalEngine) -> u64 {
    engine.block_store().stats().reads
}

fn delta(after: BlockCacheStats, before: BlockCacheStats) -> (u64, u64, u64) {
    (after.lookups - before.lookups, after.hits - before.hits, after.fills - before.fills)
}

#[test]
fn a_block_read_from_a_slab_is_served_from_the_block_cache_the_next_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = block_cache(&dir.path().join("block-cache"));
    let engine = engine_on(dir.path(), Some(&cache));
    let value = vec![7u8; 4096];
    let start = cache.stats();
    set(&engine, "k", &value);
    assert_eq!(delta(cache.stats(), start), (0, 0, 0), "a write touched the block cache");

    let reads = slab_reads(&engine);
    let before = cache.stats();
    assert_eq!(Some(value.clone()), cold_read(&engine, "k"));
    assert_eq!(slab_reads(&engine) - reads, 1, "the first read did not go to the slab");
    assert_eq!(delta(cache.stats(), before), (1, 0, 1), "the first read: one lookup, a miss, one fill");

    let reads = slab_reads(&engine);
    let before = cache.stats();
    assert_eq!(Some(value), cold_read(&engine, "k"));
    assert_eq!(delta(cache.stats(), before), (1, 1, 0), "the second read: one lookup, a hit, no fill");
    assert_eq!(slab_reads(&engine) - reads, 0, "a block-cache hit still read the slab");

    // THE ENGINE CACHE NEVER TOOK THE SLAB BLOCK. A synchronous write carries no block in the
    // log, so the engine cache has no block key of any kind -- not after the write, and not after
    // the two reads that went to storage.
    let block_keys = engine.cache.keys_for_shard(1).into_iter().filter(|key| key.namespace == "page").count();
    assert_eq!(block_keys, 0, "the engine cache holds {block_keys} block keys");
}

#[test]
fn a_rewritten_value_is_never_served_from_the_block_cache_entry_of_the_old_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = block_cache(&dir.path().join("block-cache"));
    let engine = engine_on(dir.path(), Some(&cache));
    let mut rewrites = 0usize;
    // Same length every time, so only the position can tell the versions apart.
    for round in 0u8..4 {
        let value = vec![round; 512];
        set(&engine, "k", &value);
        assert_eq!(Some(value.clone()), cold_read(&engine, "k"), "round {round}: first read");
        assert_eq!(Some(value), cold_read(&engine, "k"), "round {round}: second read");
        rewrites += 1;
    }
    assert_eq!(rewrites, 4);
    let stats = cache.stats();
    assert!(stats.hits >= 4, "the second reads did not hit the block cache: {stats:?}");
    assert!(stats.fills >= 4, "each version must have been filled once: {stats:?}");
}

#[test]
fn two_stores_serving_one_shard_share_the_block_cache_without_seeing_each_others_blocks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cache = block_cache(&dir.path().join("block-cache"));
    let first = engine_on(&dir.path().join("first"), Some(&cache));
    let second = engine_on(&dir.path().join("second"), Some(&cache));
    assert_ne!(first.block_store().store_id(), second.block_store().store_id());
    set(&first, "k", &vec![1u8; 256]);
    set(&second, "k", &vec![2u8; 256]);
    for _ in 0..2 {
        assert_eq!(Some(vec![1u8; 256]), cold_read(&first, "k"), "the first store");
        assert_eq!(Some(vec![2u8; 256]), cold_read(&second, "k"), "the second store");
    }
    let stats = cache.stats();
    assert_eq!((stats.fills, stats.hits), (2, 2), "each store filled its own block once and hit it once: {stats:?}");
}

#[test]
fn a_reload_fills_nothing_and_without_a_block_cache_every_read_goes_to_the_slab() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let engine = engine_on(dir.path(), None);
        assert!(engine.block_store().block_cache().is_none());
        set(&engine, "k", b"value");
        for _ in 0..3 {
            let reads = slab_reads(&engine);
            assert_eq!(Some(b"value".to_vec()), cold_read(&engine, "k"));
            assert_eq!(slab_reads(&engine) - reads, 1, "with no block cache every read goes to the slab");
        }
    }
    let cache = block_cache(&dir.path().join("block-cache"));
    let reloaded = engine_on(dir.path(), Some(&cache));
    assert_eq!(cache.stats(), BlockCacheStats::default(), "the reload filled the block cache");
    assert_eq!(Some(b"value".to_vec()), cold_read(&reloaded, "k"));
    assert_eq!(cache.stats().fills, 1);
}
