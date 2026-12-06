// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use std::time::{Duration, Instant};

use super::*;
use crate::block_store::BlockStore;

fn drain_navy_fills(cache: &BlockCache) {
    if let Backend::MatrixCache { cache, batch_fills: true, .. } = &cache.backend {
        cache.flush_async_writeback().unwrap();
    }
}

fn navy_fill_counts(cache: &BlockCache) -> Option<(u64, u64, u64)> {
    let fills = cache.fills.load(std::sync::atomic::Ordering::Relaxed);
    match &cache.backend {
        Backend::MatrixCache { cache, .. } => {
            let stats = cache.stats();
            Some((fills, stats.async_writeback_enqueued, stats.async_writeback_drained))
        }
        _ => None,
    }
}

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
    measure_cold_fills: bool,
    drain_navy: impl Fn(),
    navy_device_bytes: impl Fn() -> Option<(f64, f64)>,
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
    let verify = |index: usize, result: &[u8]| {
        assert_eq!(result.len(), BLOCK_BYTES);
        assert_eq!(&result[..8], &(index as u64).to_le_bytes());
        assert_eq!(&result[8..], &payload[8..]);
        std::hint::black_box(result);
    };
    let read = |index: usize| {
        verify(index, &store.read_block_cached(1, &blocks[index]).unwrap());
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
        drain_navy_fills(cache);
        assert!(cache.contains(&key));
        read(0);
        assert_eq!(cache.stats().corrupt_hits, 1);
        drain_navy_fills(cache);
        read(0);
        assert_eq!(cache.stats().hits, 2);
    }

    let device_bytes = || {
        #[cfg(target_os = "linux")]
        if let Some(Backend::CacheLib(cache)) = cache.as_deref().map(|cache| &cache.backend) {
            return cache.device_bytes();
        }
        navy_device_bytes()
    };
    let drain = || {
        if let Some(cache) = &cache {
            drain_navy_fills(cache);
            #[cfg(target_os = "linux")]
            if let Backend::CacheLib(cache) = &cache.backend {
                cache.flush_nvm().unwrap();
            }
        }
        drain_navy();
    };
    if measure_cold_fills {
        drain();
    }
    let device_before = measure_cold_fills.then(&device_bytes).flatten();
    let cold_before = if measure_cold_fills {
        cache.as_deref().and_then(navy_fill_counts)
    } else {
        None
    };
    let cold_start = Instant::now();
    for index in 0..BLOCKS {
        read(index);
    }
    if measure_cold_fills {
        let offered = cold_start.elapsed();
        if let Some(cache) = &cache {
            drain();
            let completed = cold_start.elapsed();
            println!(
                "{name}: {BLOCKS} initial slab reads in {:.2} ms, post-drain elapsed {:.2} ms",
                offered.as_secs_f64() * 1_000.0,
                completed.as_secs_f64() * 1_000.0,
            );
            if let Some(((old_fills, old_queued, old_drained), (fills, queued, drained))) =
                cold_before.zip(navy_fill_counts(cache))
            {
                let queued = queued - old_queued;
                let synchronous = fills - old_fills - queued;
                println!(
                    "{name}: {synchronous} synchronous fills, {queued} queued fills, {} drained jobs",
                    drained - old_drained,
                );
            }
        }
    } else if disk > 0 {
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
    let device_after_cold = measure_cold_fills.then(&device_bytes).flatten();
    let mut latencies = Vec::with_capacity(READS);
    let group_size = std::env::var("TS_BLOCK_CACHE_BENCHMARK_GROUP_SIZE")
        .ok().map(|value| value.parse::<usize>().expect("invalid benchmark group size"))
        .unwrap_or(1);
    assert!((1..=32).contains(&group_size), "benchmark group size must be in 1..=32");
    let use_projection = group_size > 1 && cache.as_ref().is_some_and(|cache| cache.shared_batch_enabled());
    let start = Instant::now();
    for group in keys.chunks(group_size) {
        let read_start = Instant::now();
        let projected = use_projection.then(|| {
            store.read_block_cache_batch(1, group.iter().map(|&key| Some(&blocks[key])))
        }).flatten();
        if let Some(projected) = projected {
            assert_eq!(projected.len(), group.len());
            for (&key, value) in group.iter().zip(projected) {
                match value {
                    Some(bytes) => verify(key, &bytes.unwrap()),
                    None => read(key),
                }
            }
        } else {
            for &key in group {
                read(key);
            }
        }
        latencies.extend(std::iter::repeat_n(read_start.elapsed().as_nanos(), group.len()));
    }
    let elapsed = start.elapsed();
    if measure_cold_fills {
        drain();
    }
    if let Some(((initial, cold), warm)) = device_before
        .zip(device_after_cold)
        .and_then(|cold_samples| device_bytes().map(|warm| (cold_samples, warm)))
    {
        println!(
            "{name}: Navy bytes read/written: cold {:.0}/{:.0}, warm {:.0}/{:.0}",
            cold.0 - initial.0,
            cold.1 - initial.1,
            warm.0 - cold.0,
            warm.1 - cold.1,
        );
    }
    latencies.sort_unstable();
    let after = cache
        .as_ref()
        .map_or_else(BlockCacheStats::default, |cache| cache.stats());
    println!(
        "{name}: {:.0} reads/s, group of {group_size}, projection {use_projection}, p50 {:.2} us, p99 {:.2} us, slab reads {}, cache hits {}, SSD-tier hits {}, device writes {}",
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
    measure("off", BlockCache::open, 0, 0, false, || {}, || None);
    for (tier, disk) in [("DRAM", 0), ("DRAM+SSD", 128 << 20)] {
        measure(&format!("builtin {tier}"), BlockCache::open, 16 << 20, disk, false, || {}, || None);
        measure(
            &format!("matrixcache {tier}"),
            BlockCache::open_matrixcache,
            16 << 20,
            disk,
            false,
            || {},
            || None,
        );
        if let Some(library) = &library {
            measure(
                &format!("cachelib {tier}"),
                |config| BlockCache::open_cachelib(config, library),
                16 << 20,
                disk,
                false,
                || {},
                || None,
            );
        }
    }
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "release Navy slab-read measurement with a native batch bridge"]
fn navy_fill_slab_read_throughput() {
    let library = std::env::var_os("TS_BLOCK_CACHE_CACHELIB_LIBRARY")
        .map(PathBuf::from)
        .expect("TS_BLOCK_CACHE_CACHELIB_LIBRARY points to the native batch bridge");
    for (name, batch_size, admission) in [
        ("matrixcache Navy synchronous", 0, NavyAdmission::WriteThrough),
        ("matrixcache Navy batch 32", 32, NavyAdmission::WriteThrough),
        ("matrixcache Navy eviction admission", 0, NavyAdmission::Eviction),
        ("matrixcache Navy staged eviction", 0, NavyAdmission::StagedEviction),
    ] {
        let store = std::cell::OnceCell::new();
        measure(
            name,
            |config| BlockCache::open_matrixcache_navy_observed(
                config, &library, batch_size, admission, |opened| {
                    store.set(Arc::downgrade(opened)).unwrap();
                },
            ),
            16 << 20,
            128 << 20,
            true,
            || matrixcache::SsdBlockStore::flush(&*store.get().unwrap().upgrade().unwrap()).unwrap(),
            || store.get()?.upgrade()?.device_bytes(),
        );
    }
    measure(
        "cachelib Navy",
        |config| BlockCache::open_cachelib(config, &library),
        16 << 20,
        128 << 20,
        true,
        || {},
        || None,
    );
}
