// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! THE PAGE CACHE: BLOCKS READ FROM STORAGE, AND NOTHING ELSE.
//!
//! One per server process, shared by every block store the process opens (the replica engine's
//! included). A block read on the client read path looks here before it goes to the slab file,
//! and a read that went to the slab file puts the raw record it read here afterwards. Nothing else
//! fills it: not a write, not compaction, not recovery, not a warm-up. Nothing removes from it
//! either, except a hit whose record no longer decodes.
//!
//! WHY NOTHING HAS TO BE INVALIDATED. The key is `(store, shard, slab, offset, length)`. A slab id
//! is never handed out twice by a store, and a slab's bytes never change at an address once an
//! append returned it, so the key names immutable bytes for the life of the store: a rewrite
//! produces a NEW address, and the old key can no longer be built by a reader. `store` is the
//! process-wide [`BlockStore::store_id`](super::BlockStore::store_id), which keeps two stores that
//! serve the same shard ids -- the raft replica's and the server's -- from naming each other's
//! blocks. The cache does not survive the process: the disk tier is emptied when the cache opens
//! and when it closes, so an address reused after a restart (a torn tail truncated at open) can
//! never meet an entry from before it.
//!
//! WHAT IS CACHED IS THE RECORD AS IT SITS IN THE SLAB -- header, checksum and compressed payload --
//! and a hit decodes it exactly as a disk read does. A hit is therefore checked by the same CRC as
//! a disk read, and a hit that fails it is removed and the read goes to the slab.
//!
//! OFF BY DEFAULT. `TS_PAGE_CACHE_ENABLED=true` turns it on, with 1 GiB of memory, no PMEM and
//! 10 GiB of disk under `TS_PAGE_CACHE_DIR`; `TS_PAGE_CACHE_MEMORY_BYTES`, `TS_PAGE_CACHE_PMEM_BYTES`
//! and `TS_PAGE_CACHE_SSD_BYTES` change the sizes. Every tier evicts by segmented LRU.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use matrixcache::{CacheKey, CacheOptions, CacheReplacementPolicy, MultiLayerCache};

use crate::types::ShardId;

/// The memory tier when the cache is on and nothing sizes it: 1 GiB.
pub const DEFAULT_MEMORY_BYTES: usize = 1 << 30;
/// The PMEM tier: none.
pub const DEFAULT_PMEM_BYTES: usize = 0;
/// The disk tier: 10 GiB.
pub const DEFAULT_SSD_BYTES: usize = 10 << 30;

/// The namespace every page key is filed under. No other key in a page cache has another.
const PAGE_NAMESPACE: &str = "page";

/// How the page cache is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageCacheConfig {
    pub enabled: bool,
    pub memory_bytes: usize,
    pub pmem_bytes: usize,
    pub ssd_bytes: usize,
    /// The disk tier's directory. Emptied when the cache opens and when it closes.
    pub dir: PathBuf,
}

impl PageCacheConfig {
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

    /// Read from `TS_PAGE_CACHE_*`, with `default_dir` when `TS_PAGE_CACHE_DIR` is unset.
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
            enabled: env_bool("TS_PAGE_CACHE_ENABLED", false),
            memory_bytes: bytes("TS_PAGE_CACHE_MEMORY_BYTES", DEFAULT_MEMORY_BYTES)?,
            pmem_bytes: bytes("TS_PAGE_CACHE_PMEM_BYTES", DEFAULT_PMEM_BYTES)?,
            ssd_bytes: bytes("TS_PAGE_CACHE_SSD_BYTES", DEFAULT_SSD_BYTES)?,
            dir: env_value("TS_PAGE_CACHE_DIR").map(PathBuf::from).unwrap_or_else(|| default_dir.into()),
        })
    }
}

/// What the page cache has done since it opened.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PageCacheStats {
    pub lookups: u64,
    pub hits: u64,
    pub fills: u64,
    /// Hits whose record did not decode: removed, and the read went to the slab.
    pub corrupt_hits: u64,
}

impl PageCacheStats {
    /// Hits over lookups, `None` before the first lookup.
    pub fn hit_rate(&self) -> Option<f64> {
        (self.lookups > 0).then(|| self.hits as f64 / self.lookups as f64)
    }
}

#[derive(Debug)]
pub struct PageCache {
    /// `Some` until the cache closes; taken on drop so the tier's files are closed before its
    /// directory is emptied.
    cache: Option<MultiLayerCache>,
    dir: PathBuf,
    lookups: AtomicU64,
    hits: AtomicU64,
    fills: AtomicU64,
    corrupt_hits: AtomicU64,
}

impl PageCache {
    /// The cache `config` describes, or `None` when it is off. The disk tier's directory is
    /// emptied first: nothing in it survives a restart.
    pub fn open(config: &PageCacheConfig) -> Result<Option<std::sync::Arc<Self>>, String> {
        if !config.enabled {
            return Ok(None);
        }
        clear_dir(&config.dir).map_err(|error| {
            format!("could not empty the page cache directory {}: {error}", config.dir.display())
        })?;
        let mut options = CacheOptions::default();
        options.dram_capacity = config.memory_bytes;
        options.pmem_capacity = config.pmem_bytes;
        options.ssd_capacity = config.ssd_bytes;
        options.ssd_paths = vec![config.dir.join("ssd")];
        options.pmem_paths = if config.pmem_bytes > 0 { vec![config.dir.join("pmem")] } else { Vec::new() };
        options.auto_recover_on_start = false;
        let slru = CacheReplacementPolicy::Slru.as_config_name().to_string();
        options.cache_dram_replacement_policy = slru.clone();
        options.cache_pmem_replacement_policy = slru.clone();
        options.cache_ssd_replacement_policy = slru;
        let cache = MultiLayerCache::try_with_options(options).map_err(|error| error.to_string())?;
        Ok(Some(std::sync::Arc::new(Self {
            cache: Some(cache),
            dir: config.dir.clone(),
            lookups: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            fills: AtomicU64::new(0),
            corrupt_hits: AtomicU64::new(0),
        })))
    }

    fn cache(&self) -> &MultiLayerCache {
        self.cache.as_ref().expect("the page cache is open until it drops")
    }

    /// The key of the block at `(slab, offset, length)` of store `store` serving `shard`.
    pub fn key(store: usize, shard: ShardId, slab: u64, offset: u64, length: u64) -> CacheKey {
        CacheKey {
            shard_id: shard,
            record_key: std::sync::Arc::from(format!("{store}:{slab}")),
            namespace: std::borrow::Cow::Borrowed(PAGE_NAMESPACE),
            selector: std::borrow::Cow::Owned(format!("{offset}:{length}")),
        }
    }

    /// The raw record cached under `key`, counted as a lookup.
    pub(crate) fn get(&self, key: &CacheKey) -> Option<Vec<u8>> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let found = self.cache().get(key).ok().flatten();
        if found.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        found
    }

    /// Caches the raw record a slab read returned. The only fill.
    pub(crate) fn put(&self, key: CacheKey, record: Vec<u8>) {
        if self.cache().put(key, record).is_ok() {
            self.fills.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Removes a hit whose record did not decode. The only removal.
    pub(crate) fn remove_corrupt(&self, key: &CacheKey) {
        self.corrupt_hits.fetch_add(1, Ordering::Relaxed);
        let _ = self.cache().invalidate(key);
    }

    pub fn stats(&self) -> PageCacheStats {
        PageCacheStats {
            lookups: self.lookups.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            fills: self.fills.load(Ordering::Relaxed),
            corrupt_hits: self.corrupt_hits.load(Ordering::Relaxed),
        }
    }

    /// The cache underneath, for tests that check its configuration.
    pub fn inner_for_test(&self) -> &MultiLayerCache {
        self.cache()
    }
}

impl Drop for PageCache {
    /// Closes the tiers, then empties the disk tier's directory: nothing survives a stop.
    fn drop(&mut self) {
        drop(self.cache.take());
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

    fn config(dir: &Path) -> PageCacheConfig {
        PageCacheConfig { enabled: true, memory_bytes: 4 << 20, pmem_bytes: 0, ssd_bytes: 0, dir: dir.to_path_buf() }
    }

    /// OFF BY DEFAULT, AND THE DEFAULT SIZES ARE 1 GiB MEMORY, NO PMEM, 10 GiB DISK.
    #[test]
    fn the_page_cache_is_off_by_default_with_one_gib_of_memory_and_ten_of_disk() {
        let dir = tempfile::tempdir().unwrap();
        let config = PageCacheConfig::from_env(dir.path()).unwrap();
        assert!(!config.enabled, "the page cache must be off unless TS_PAGE_CACHE_ENABLED turns it on");
        assert_eq!(config.memory_bytes, 1 << 30);
        assert_eq!(config.pmem_bytes, 0);
        assert_eq!(config.ssd_bytes, 10 << 30);
        assert!(PageCache::open(&config).unwrap().is_none(), "an off cache must not be built");
    }

    /// EVERY TIER EVICTS BY SEGMENTED LRU.
    #[test]
    fn every_page_cache_tier_evicts_by_segmented_lru() {
        let dir = tempfile::tempdir().unwrap();
        let cache = PageCache::open(&config(dir.path())).unwrap().unwrap();
        for tier in [CacheTier::Memory, CacheTier::Pmem, CacheTier::Ssd] {
            assert_eq!(cache.inner_for_test().replacement_policy_for_tier(tier), CacheReplacementPolicy::Slru, "{tier:?}");
        }
    }

    /// THE DISK TIER'S DIRECTORY IS EMPTIED WHEN THE CACHE OPENS AND WHEN IT CLOSES.
    #[test]
    fn the_page_cache_directory_is_emptied_at_open_and_at_close() {
        let dir = tempfile::tempdir().unwrap();
        let left = dir.path().join("left-from-before");
        std::fs::write(&left, b"stale").unwrap();
        let cache = PageCache::open(&config(dir.path())).unwrap().unwrap();
        assert!(!left.exists(), "a file from before the open survived it");
        std::fs::write(dir.path().join("written-while-open"), b"x").unwrap();
        drop(cache);
        let remaining: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(remaining.is_empty(), "the close left {} entries in the cache directory", remaining.len());
    }

    /// THE STORE IS PART OF THE KEY: two stores serving the same shard never name each other's
    /// blocks, and neither do two shards or two positions.
    #[test]
    fn a_page_key_names_the_store_the_shard_and_the_position() {
        let base = PageCache::key(1, 7, 3, 128, 64);
        assert_ne!(base, PageCache::key(2, 7, 3, 128, 64), "two stores");
        assert_ne!(base, PageCache::key(1, 8, 3, 128, 64), "two shards");
        assert_ne!(base, PageCache::key(1, 7, 4, 128, 64), "two slabs");
        assert_ne!(base, PageCache::key(1, 7, 3, 192, 64), "two offsets");
        assert_ne!(base, PageCache::key(1, 7, 3, 128, 65), "two lengths");
        assert_eq!(base, PageCache::key(1, 7, 3, 128, 64));
    }
}
