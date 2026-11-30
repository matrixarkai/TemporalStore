// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! MEASUREMENT: how often a read is served without a slab read, with the block cache off and on.
//!
//! 4,000 strings of 2 KiB (8 MiB) behind a 1 MiB engine cache, then 40,000 reads, 80% of them over
//! a fifth of the keys. Reported per arm: the slab reads, the engine cache's hit rate and the block
//! cache's. `--ignored`; it asserts only what makes the numbers meaningful.
//!
//! rust-internal: measures this crate's own request paths, no product behaviour

#![allow(clippy::all)]
use super::*;

use crate::block_store::block_cache::{BlockCache, BlockCacheConfig};

const KEYS: u64 = 4_000;
const READS: u64 = 40_000;

fn arm(block_cache_bytes: Option<usize>) -> (u64, u64, f64, Option<f64>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = TemporalEngine::with_local_dirs(
        1 << 20,
        dir.path().join("cache"),
        dir.path().join("blocks"),
        dir.path().join("indexes"),
    );
    let block_cache = block_cache_bytes.map(|bytes| {
        BlockCache::open(&BlockCacheConfig {
            enabled: true,
            memory_bytes: bytes,
            pmem_bytes: 0,
            ssd_bytes: 0,
            dir: dir.path().join("block-cache"),
        })
        .unwrap()
        .unwrap()
    });
    if let Some(block_cache) = &block_cache {
        engine.block_store().attach_block_cache(block_cache.clone());
    }
    engine.load_shard(1);
    for i in 0..KEYS {
        let outcome = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringSet { key: format!("k{i:05}"), value: vec![(i % 251) as u8; 2048] },
        });
        assert!(outcome.status.ok);
    }
    let engine_before = engine.cache.stats();
    let slab_before = engine.block_store().stats().reads;
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    for _ in 0..READS {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let hot = state % 10 < 8;
        let key = if hot { state / 10 % (KEYS / 5) } else { state / 10 % KEYS };
        let outcome = engine.execute(ExecuteRequest {
            shard_id: 1,
            command: Command::StringGet { key: format!("k{key:05}") },
        });
        match outcome.response {
            CommandResponse::Bytes { value: Some(value) } => assert_eq!(value.len(), 2048),
            other => panic!("GET k{key:05} answered {other:?}"),
        }
    }
    let engine_after = engine.cache.stats();
    let hits = |s: &matrixcache::CacheStats| s.memory_hits + s.pmem_hits + s.disk_hits;
    let engine_hits = hits(&engine_after) - hits(&engine_before);
    let engine_lookups = engine_hits + engine_after.misses - engine_before.misses;
    let slab_reads = engine.block_store().stats().reads - slab_before;
    (
        READS,
        slab_reads,
        engine_hits as f64 / engine_lookups.max(1) as f64,
        block_cache.map(|block_cache| block_cache.stats().hit_rate().unwrap_or(0.0)),
    )
}

#[test]
#[ignore = "measurement: run with --ignored --nocapture"]
fn block_cache_hit_rate_off_and_on() {
    for (name, bytes) in [("off", None), ("on 4 MiB", Some(4usize << 20)), ("on 16 MiB", Some(16usize << 20))] {
        let (reads, slab_reads, engine_rate, block_rate) = arm(bytes);
        println!(
            "[block cache {name}] reads {reads}, slab reads {slab_reads} ({:.1}% of reads), \
             engine cache hit rate {:.1}%, block cache hit rate {}",
            100.0 * slab_reads as f64 / reads as f64,
            100.0 * engine_rate,
            block_rate.map_or("-".to_string(), |rate| format!("{:.1}%", 100.0 * rate)),
        );
        assert!(slab_reads > 0 || bytes.is_some(), "the off arm read no slab: the workload is all resident");
    }
}
