// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE BLOCK CACHE: BLOCKS READ FROM STORAGE, AND NOTHING ELSE.
//!
//! One per server process, shared by every block store the process opens (the replica engine's
//! included). A block read on the client read path looks here before it goes to the slab file,
//! and a read that went to the slab file puts the raw record it read here afterwards. Nothing else
//! fills it: not a write, not compaction, not recovery, not a warm-up. Nothing removes from it
//! either, except a hit whose record no longer decodes.
//!
//! WHY NOTHING HAS TO BE INVALIDATED. The key is `store:shard:slab:offset:length`. A slab id is
//! never handed out twice by a store, and a slab's bytes never change at an address once an append
//! returned it, so the key names immutable bytes for the life of the store: a rewrite produces a
//! NEW address, and the old key can no longer be built by a reader. `store` is the process-wide
//! [`BlockStore::store_id`](super::BlockStore::store_id), which keeps two stores that serve the
//! same shard ids -- the raft replica's and the server's -- from naming each other's blocks. The
//! cache does not survive the process: the disk tier is emptied when the cache opens and when it
//! closes, so an address reused after a restart (a torn tail truncated at open) can never meet an
//! entry from before it.
//!
//! WHAT IS CACHED IS THE RECORD AS IT SITS IN THE SLAB -- header, checksum and compressed payload --
//! and a hit decodes it exactly as a disk read does. A hit is therefore checked by the same CRC as
//! a disk read, and a hit that fails it is removed and the read goes to the slab.
//!
//! TWO TIERS. Memory is a segmented LRU of 256 segments with hot, warm and cold lists
//! ([`super::block_cache_slru`]). What a put evicts from memory goes to the disk tier, when there is
//! one; a lookup that misses memory looks there, and a disk hit is put back into memory.
//!
//! OFF BY DEFAULT. `TS_BLOCK_CACHE_ENABLED=true` turns it on, with 1 GiB of memory, no PMEM and
//! 10 GiB of disk under `TS_BLOCK_CACHE_DIR`; `TS_BLOCK_CACHE_MEMORY_BYTES`, `TS_BLOCK_CACHE_PMEM_BYTES`
//! and `TS_BLOCK_CACHE_SSD_BYTES` change the sizes.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use matrixcache::{CacheKey, CacheOptions, CacheReplacementPolicy, MultiLayerCache};

use super::block_cache_slru::SlruTier;
use crate::types::ShardId;

/// The memory tier when the cache is on and nothing sizes it: 1 GiB.
pub const DEFAULT_MEMORY_BYTES: usize = 1 << 30;
/// The PMEM tier: none.
pub const DEFAULT_PMEM_BYTES: usize = 0;
/// The disk tier: 10 GiB.
pub const DEFAULT_SSD_BYTES: usize = 10 << 30;

/// How the block cache is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockCacheConfig {
    pub enabled: bool,
    pub memory_bytes: usize,
    pub pmem_bytes: usize,
    pub ssd_bytes: usize,
    /// The disk tier's directory. Emptied when the cache opens and when it closes.
    pub dir: PathBuf,
}

impl BlockCacheConfig {
    /// Off, with the default sizes, its disk tier under `dir`.
    pub fn off(dir: impl Into<PathBuf>) -> Self {
        Self {
            enabled: false,
            memory_bytes: DEFAULT_MEMORY_BYTES,
            pmem_bytes: DEFAULT_PMEM_BYTES,
            ssd_bytes: DEFAULT_SSD_BYTES,
            dir: dir.into(),
        }
    }

    /// Read from `TS_BLOCK_CACHE_*`, with `default_dir` when `TS_BLOCK_CACHE_DIR` is unset.
    pub fn from_env(default_dir: impl Into<PathBuf>) -> Result<Self, String> {
        use crate::env_flag::{env_bool, env_value};
        let bytes = |name: &str, default: usize| -> Result<usize, String> {
            match env_value(name) {
                None => Ok(default),
                Some(value) => value
                    .trim()
                    .parse()
                    .map_err(|_| format!("{name} must be a nonnegative byte count")),
            }
        };
        Ok(Self {
            enabled: env_bool("TS_BLOCK_CACHE_ENABLED", false),
            memory_bytes: bytes("TS_BLOCK_CACHE_MEMORY_BYTES", DEFAULT_MEMORY_BYTES)?,
            pmem_bytes: bytes("TS_BLOCK_CACHE_PMEM_BYTES", DEFAULT_PMEM_BYTES)?,
            ssd_bytes: bytes("TS_BLOCK_CACHE_SSD_BYTES", DEFAULT_SSD_BYTES)?,
            dir: env_value("TS_BLOCK_CACHE_DIR").map(PathBuf::from).unwrap_or_else(|| default_dir.into()),
        })
    }
}

/// A block's key: `store:shard:slab:offset:length`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockCacheKey(Arc<str>);

impl BlockCacheKey {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The disk tier's spelling of the same key.
    fn disk_key(&self) -> CacheKey {
        CacheKey {
            shard_id: 0,
            record_key: Arc::clone(&self.0),
            namespace: std::borrow::Cow::Borrowed("page"),
            selector: std::borrow::Cow::Borrowed(""),
        }
    }
}

/// What the block cache has done since it opened.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BlockCacheStats {
    pub lookups: u64,
    pub hits: u64,
    /// Hits served by the disk tier (also counted in `hits`).
    pub disk_hits: u64,
    pub fills: u64,
    /// Hits whose record did not decode: removed, and the read went to the slab.
    pub corrupt_hits: u64,
}

impl BlockCacheStats {
    /// Hits over lookups, `None` before the first lookup.
    pub fn hit_rate(&self) -> Option<f64> {
        (self.lookups > 0).then(|| self.hits as f64 / self.lookups as f64)
    }
}

#[derive(Debug)]
pub struct BlockCache {
    memory: SlruTier,
    /// The disk tier, when it has a capacity; taken on drop so its files are closed before its
    /// directory is emptied.
    disk: Option<MultiLayerCache>,
    dir: PathBuf,
    lookups: AtomicU64,
    hits: AtomicU64,
    disk_hits: AtomicU64,
    fills: AtomicU64,
    corrupt_hits: AtomicU64,
}

impl BlockCache {
    /// The cache `config` describes, or `None` when it is off. The disk tier's directory is
    /// emptied first: nothing in it survives a restart.
    pub fn open(config: &BlockCacheConfig) -> Result<Option<Arc<Self>>, String> {
        Self::open_with(config, true)
    }

    fn open_with(config: &BlockCacheConfig, maintainer: bool) -> Result<Option<Arc<Self>>, String> {
        if !config.enabled {
            return Ok(None);
        }
        clear_dir(&config.dir).map_err(|error| {
            format!("could not empty the block cache directory {}: {error}", config.dir.display())
        })?;
        let disk = if config.ssd_bytes > 0 {
            let mut options = CacheOptions::default();
            options.dram_capacity = 0;
            options.pmem_capacity = 0;
            options.ssd_capacity = config.ssd_bytes;
            options.ssd_paths = vec![config.dir.join("ssd")];
            options.pmem_paths = Vec::new();
            options.auto_recover_on_start = false;
            let slru = CacheReplacementPolicy::Slru.as_config_name().to_string();
            options.cache_dram_replacement_policy = slru.clone();
            options.cache_pmem_replacement_policy = slru.clone();
            options.cache_ssd_replacement_policy = slru;
            let disk = MultiLayerCache::try_with_options(options).map_err(|error| error.to_string())?;
            disk.set_ssd_instance_only(true);
            Some(disk)
        } else {
            None
        };
        Ok(Some(Arc::new(Self {
            memory: SlruTier::new(config.memory_bytes, maintainer),
            disk,
            dir: config.dir.clone(),
            lookups: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            disk_hits: AtomicU64::new(0),
            fills: AtomicU64::new(0),
            corrupt_hits: AtomicU64::new(0),
        })))
    }

    /// An enabled, memory-only block cache of 16 MiB under `dir`, for tests.
    #[cfg(test)]
    pub(crate) fn for_test(dir: &Path) -> Arc<Self> {
        Self::open_with(
            &BlockCacheConfig { enabled: true, memory_bytes: 16 << 20, pmem_bytes: 0, ssd_bytes: 0, dir: dir.to_path_buf() },
            false,
        )
        .expect("open a test block cache")
        .expect("an enabled block cache is built")
    }

    /// The key of the block at `(slab, offset, length)` of store `store` serving `shard`.
    pub fn key(store: usize, shard: ShardId, slab: u64, offset: u64, length: u64) -> BlockCacheKey {
        BlockCacheKey(Arc::from(format!("{store}:{shard}:{slab}:{offset}:{length}")))
    }

    /// The raw record cached under `key`, counted as a lookup. Memory first, then disk; a disk hit
    /// is put back into memory.
    pub(crate) fn get(&self, key: &BlockCacheKey) -> Option<Arc<[u8]>> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        if let Some(record) = self.memory.get(key.as_str()) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(record);
        }
        let disk = self.disk.as_ref()?;
        let record: Arc<[u8]> = disk.get(&key.disk_key()).ok().flatten()?.into();
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.disk_hits.fetch_add(1, Ordering::Relaxed);
        self.spill(self.memory.put(Arc::clone(&key.0), Arc::clone(&record)));
        Some(record)
    }

    /// Whether `key` is cached in either tier, without counting a lookup or touching its recency.
    pub(crate) fn contains(&self, key: &BlockCacheKey) -> bool {
        self.memory.peek(key.as_str()) || self.disk.as_ref().is_some_and(|disk| disk.peek(&key.disk_key()))
    }

    /// Caches the raw record a slab read returned. The only fill.
    pub(crate) fn put(&self, key: BlockCacheKey, record: Vec<u8>) {
        self.fills.fetch_add(1, Ordering::Relaxed);
        self.spill(self.memory.put(key.0, Arc::from(record)));
    }

    /// Hands what a memory put evicted to the disk tier.
    fn spill(&self, evicted: Vec<(Arc<str>, Arc<[u8]>)>) {
        let Some(disk) = self.disk.as_ref() else { return };
        for (key, record) in evicted {
            let _ = disk.put(BlockCacheKey(key).disk_key(), record.to_vec());
        }
    }

    /// Removes a hit whose record did not decode. The only removal.
    pub(crate) fn remove_corrupt(&self, key: &BlockCacheKey) {
        self.corrupt_hits.fetch_add(1, Ordering::Relaxed);
        self.memory.remove(key.as_str());
        if let Some(disk) = self.disk.as_ref() {
            let _ = disk.invalidate(&key.disk_key());
        }
    }

    /// Bytes the memory tier holds, keys and values.
    pub fn memory_used(&self) -> usize {
        self.memory.used()
    }

    pub fn stats(&self) -> BlockCacheStats {
        BlockCacheStats {
            lookups: self.lookups.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            fills: self.fills.load(Ordering::Relaxed),
            corrupt_hits: self.corrupt_hits.load(Ordering::Relaxed),
        }
    }

    #[cfg(test)]
    fn disk_for_test(&self) -> Option<&MultiLayerCache> {
        self.disk.as_ref()
    }

    #[cfg(test)]
    fn memory_segments_for_test(&self) -> usize {
        self.memory.segment_count()
    }
}

impl Drop for BlockCache {
    /// Closes the disk tier, then empties its directory: nothing survives a stop.
    fn drop(&mut self) {
        drop(self.disk.take());
        let _ = clear_dir(&self.dir);
    }
}

/// Removes everything under `dir` and leaves it existing and empty.
fn clear_dir(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    std::fs::create_dir_all(dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use matrixcache::CacheTier;

    fn config(dir: &Path, memory_bytes: usize, ssd_bytes: usize) -> BlockCacheConfig {
        BlockCacheConfig { enabled: true, memory_bytes, pmem_bytes: 0, ssd_bytes, dir: dir.to_path_buf() }
    }

    /// OFF BY DEFAULT, AND THE DEFAULT SIZES ARE 1 GiB MEMORY, NO PMEM, 10 GiB DISK.
    #[test]
    fn the_block_cache_is_off_by_default_with_one_gib_of_memory_and_ten_of_disk() {
        let dir = tempfile::tempdir().unwrap();
        let config = BlockCacheConfig::from_env(dir.path()).unwrap();
        assert!(!config.enabled, "the block cache must be off unless TS_BLOCK_CACHE_ENABLED turns it on");
        assert_eq!(config.memory_bytes, 1 << 30);
        assert_eq!(config.pmem_bytes, 0);
        assert_eq!(config.ssd_bytes, 10 << 30);
        assert!(BlockCache::open(&config).unwrap().is_none(), "an off cache must not be built");
    }

    /// MEMORY IS THE 256-SEGMENT SEGMENTED LRU; THE DISK TIER EVICTS BY SEGMENTED LRU TOO.
    #[test]
    fn every_block_cache_tier_evicts_by_segmented_lru() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open_with(&config(dir.path(), 4 << 20, 8 << 20), false).unwrap().unwrap();
        assert_eq!(cache.memory_segments_for_test(), 256);
        let disk = cache.disk_for_test().expect("a disk tier with a capacity");
        assert_eq!(disk.replacement_policy_for_tier(CacheTier::Ssd), CacheReplacementPolicy::Slru);
    }

    /// WHAT A PUT EVICTS FROM MEMORY IS SERVED FROM DISK, AND A DISK HIT RETURNS TO MEMORY.
    #[test]
    fn a_block_evicted_from_memory_is_served_from_disk() {
        let dir = tempfile::tempdir().unwrap();
        // 255 bytes of memory: one segment, so the second block pushes the first out.
        let cache = BlockCache::open_with(&config(dir.path(), 255, 1 << 20), false).unwrap().unwrap();
        let first = BlockCache::key(1, 1, 1, 0, 200);
        let second = BlockCache::key(1, 1, 1, 200, 200);
        cache.put(first.clone(), vec![1u8; 200]);
        cache.put(second.clone(), vec![2u8; 200]);
        assert!(cache.memory_used() <= 255);
        assert_eq!(cache.get(&first).as_deref(), Some(&[1u8; 200][..]), "the evicted block was lost");
        let stats = cache.stats();
        assert_eq!((stats.lookups, stats.hits, stats.disk_hits), (1, 1, 1), "{stats:?}");
    }

    /// THE DISK TIER'S DIRECTORY IS EMPTIED WHEN THE CACHE OPENS AND WHEN IT CLOSES.
    #[test]
    fn the_block_cache_directory_is_emptied_at_open_and_at_close() {
        let dir = tempfile::tempdir().unwrap();
        let left = dir.path().join("left-from-before");
        std::fs::write(&left, b"stale").unwrap();
        let cache = BlockCache::open_with(&config(dir.path(), 1 << 20, 1 << 20), false).unwrap().unwrap();
        assert!(!left.exists(), "a file from before the open survived it");
        cache.put(BlockCache::key(1, 1, 1, 0, 1), vec![1]);
        std::fs::write(dir.path().join("written-while-open"), b"x").unwrap();
        drop(cache);
        let remaining: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(remaining.is_empty(), "the close left {} entries in the cache directory", remaining.len());
    }

    /// THE STORE IS PART OF THE KEY: two stores serving the same shard never name each other's
    /// blocks, and neither do two shards or two positions.
    #[test]
    fn a_block_key_names_the_store_the_shard_and_the_position() {
        let base = BlockCache::key(1, 7, 3, 128, 64);
        assert_ne!(base, BlockCache::key(2, 7, 3, 128, 64), "two stores");
        assert_ne!(base, BlockCache::key(1, 8, 3, 128, 64), "two shards");
        assert_ne!(base, BlockCache::key(1, 7, 4, 128, 64), "two slabs");
        assert_ne!(base, BlockCache::key(1, 7, 3, 192, 64), "two offsets");
        assert_ne!(base, BlockCache::key(1, 7, 3, 128, 65), "two lengths");
        assert_eq!(base, BlockCache::key(1, 7, 3, 128, 64));
    }
}
