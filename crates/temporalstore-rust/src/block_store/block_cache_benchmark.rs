// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::time::{Duration, Instant};

use super::*;
use crate::block_store::BlockStore;

const BLOCKS: usize = 16_384;
const BLOCK_BYTES: usize = 4096;
const READS: usize = 100_000;

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn measure(
    name: &str,
    backend: impl FnOnce(&BlockCacheConfig) -> Result<Option<Arc<BlockCache>>, String>,
    memory: usize,
    disk: usize,
) {
    let dir = tempfile::tempdir().unwrap();
    let store = BlockStore::new(dir.path().join("slabs"));
    let config = BlockCacheConfig {
        enabled: memory > 0,
        memory_bytes: memory,
        pmem_bytes: 0,
        ssd_bytes: disk,
        dir: dir.path().join("cache"),
    };
    let cache = backend(&config).unwrap();
    if let Some(cache) = &cache {
        assert!(store.attach_block_cache(Arc::clone(cache)));
    }

    let mut state = 0x2545_F491_4F6C_DD1D;
    let mut payload = [0; BLOCK_BYTES];
    for chunk in payload.chunks_exact_mut(8) {
        chunk.copy_from_slice(&random(&mut state).to_le_bytes());
    }
    let blocks: Vec<_> = (0..BLOCKS)
        .map(|index| {
            payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
            store
                .append_block_of_object(&payload, None, None, index as u32)
                .unwrap()
        })
        .collect();
    let read = |index: usize| {
        let result = store.read_block_cached(1, &blocks[index]).unwrap();
        assert_eq!(result.len(), BLOCK_BYTES);
        assert_eq!(&result[..8], &(index as u64).to_le_bytes());
        std::hint::black_box(result);
    };

    if let Some(cache) = &cache {
        let address = &blocks[0];
        let key = BlockCache::key(
            store.store_id(),
            1,
            address.block_slab_id(),
            address.offset(),
            address.length(),
        );
        cache.put(key.clone(), vec![0; address.length() as usize]);
        assert!(cache.contains(&key));
        read(0);
        assert_eq!(cache.stats().corrupt_hits, 1);
        read(0);
        assert_eq!(cache.stats().hits, 2);
    }

    for index in 0..BLOCKS {
        read(index);
    }
    if disk > 0 {
        // The built-in cache flushes queued writes once per second.
        std::thread::sleep(Duration::from_secs(2));
    }
    let before = cache
        .as_ref()
        .map_or_else(BlockCacheStats::default, |cache| cache.stats());
    let slab_reads = store.stats().reads;
    let keys: Vec<_> = (0..READS)
        .map(|_| {
            let sample = random(&mut state);
            if sample % 10 < 8 {
                (sample / 10) as usize % (BLOCKS / 8)
            } else {
                (sample / 10) as usize % BLOCKS
            }
        })
        .collect();
    let mut latencies = Vec::with_capacity(READS);
    let start = Instant::now();
    for key in keys {
        let read_start = Instant::now();
        read(key);
        latencies.push(read_start.elapsed().as_nanos());
    }
    let elapsed = start.elapsed();
    latencies.sort_unstable();
    let after = cache
        .as_ref()
        .map_or_else(BlockCacheStats::default, |cache| cache.stats());
    println!(
        "{name}: {:.0} reads/s, p50 {:.2} us, p99 {:.2} us, slab reads {}, cache hits {}, SSD-tier hits {}, device writes {}",
        READS as f64 / elapsed.as_secs_f64(),
        latencies[READS / 2] as f64 / 1000.0,
        latencies[READS * 99 / 100] as f64 / 1000.0,
        store.stats().reads - slab_reads,
        after.hits - before.hits,
        after.disk_hits - before.disk_hits,
        after.device_writes,
    );
    if (name.starts_with("cachelib") || name.starts_with("matrixcache")) && disk > 0 {
        assert!(
            after.disk_hits > before.disk_hits,
            "the SSD tier served no reads"
        );
    }
}

#[test]
#[ignore = "release measurement with optional TS_BLOCK_CACHE_CACHELIB_LIBRARY"]
fn block_cache_backend_throughput() {
    let library = std::env::var_os("TS_BLOCK_CACHE_CACHELIB_LIBRARY").map(PathBuf::from);
    measure("off", BlockCache::open, 0, 0);
    for (tier, disk) in [("DRAM", 0), ("DRAM+SSD", 128 << 20)] {
        measure(&format!("builtin {tier}"), BlockCache::open, 16 << 20, disk);
        measure(
            &format!("matrixcache {tier}"),
            BlockCache::open_matrixcache,
            16 << 20,
            disk,
        );
        if let Some(library) = &library {
            measure(
                &format!("cachelib {tier}"),
                |config| BlockCache::open_cachelib(config, library),
                16 << 20,
                disk,
            );
        }
    }
}
