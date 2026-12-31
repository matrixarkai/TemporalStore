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
//! TWO TIERS.
//!   * Memory is a segmented LRU of 256 segments with hot, warm and cold lists
//!     ([`super::block_cache_slru`]).
//!   * Disk, when it has a capacity, is the same policy over a store on the device
//!     ([`super::block_cache_disk`]). A block memory evicts enters the disk tier's policy still held
//!     in memory, unless the disk tier already has it.
//!   * Every put, lookup and removal is recorded, in the background, in an adaptive replacement
//!     list of keys ([`super::block_cache_arc`]). Once a second a tail thread takes up to 1,000 of the
//!     oldest keys of its fetch list or its active list (alternately), and queues the ones memory
//!     still holds; once a second a writer puts the queued blocks on the device, skipping any the
//!     device holds. A block that does not fit the queue leaves the disk tier, bytes included.
//!   * A lookup that misses memory looks in the disk tier. A block read from the device is put
//!     back into memory on the reader's thread before it is answered.
//!
//! LOCKS. A memory lookup takes one segment's index read lock and no list lock. What a memory put
//! evicts is spilled to the disk tier while the memory list and index it left are still locked.
//! The disk tier takes its store lock shared around every store call. The writer holds its own lock
//! across a write pass.
//!
//! OFF BY DEFAULT. `TS_BLOCK_CACHE_ENABLED=true` turns it on, with 1 GiB of memory, no PMEM and
//! 10 GiB of disk under `TS_BLOCK_CACHE_DIR`; `TS_BLOCK_CACHE_MEMORY_BYTES`, `TS_BLOCK_CACHE_PMEM_BYTES`
//! and `TS_BLOCK_CACHE_SSD_BYTES` change the sizes.
//! `TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB=true` enables slab-backed DRAM and owning reads.
//! `TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_EXTRA_CLASSES` adds comma-separated slot sizes in bytes
//! to the generated table, for example `4096,8192`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use matrixcache::{CacheKey, CacheOptions, CacheReadTier, CacheTier, MultiLayerCache};

use super::block_cache_arc::AccessArc;
use super::block_cache_disk::{DiskHit, DiskTier};
use super::block_cache_slru::SlruTier;
use crate::types::ShardId;

#[cfg(target_os = "linux")]
#[path = "block_cache_cachelib.rs"]
mod cachelib;

#[cfg(target_os = "linux")]
#[path = "block_cache_navy.rs"]
mod navy;

/// The memory tier when the cache is on and nothing sizes it: 1 GiB.
pub const DEFAULT_MEMORY_BYTES: usize = 1 << 30;
/// The PMEM tier: none.
pub const DEFAULT_PMEM_BYTES: usize = 0;
/// The disk tier: 10 GiB.
pub const DEFAULT_SSD_BYTES: usize = 10 << 30;
pub(super) const MAX_READ_BATCH_SIZE: usize = 32;

/// Keys the access record holds.
pub(crate) const ARC_ITEMS: usize = 100_000;
/// Access records waiting to be applied; more are dropped.
pub(crate) const ACCESS_QUEUE: usize = 100_000;
/// Blocks waiting to be written to the device; one that does not fit leaves the disk tier.
pub(crate) const WRITE_QUEUE: usize = 10_000;
/// Keys the tail thread takes from one list per pass.
pub(crate) const TAIL_BATCH: usize = 1_000;
pub(crate) const TAIL_INTERVAL: Duration = Duration::from_millis(1_000);
pub(crate) const WRITE_INTERVAL: Duration = Duration::from_millis(1_000);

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
    fn matrixcache_key(&self) -> CacheKey {
        CacheKey {
            shard_id: 0,
            record_key: Arc::clone(&self.0),
            namespace: "slab-block".into(),
            selector: "".into(),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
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
    /// Blocks the writer put on the device.
    pub device_writes: u64,
    /// Device hits put back into memory.
    pub promotions: u64,
}

impl BlockCacheStats {
    /// Hits over lookups, `None` before the first lookup.
    pub fn hit_rate(&self) -> Option<f64> {
        (self.lookups > 0).then(|| self.hits as f64 / self.lookups as f64)
    }
}

enum Access {
    Put(Arc<str>),
    Get(Arc<str>),
    Delete(Arc<str>),
}

type Block = (Arc<str>, Arc<[u8]>);

/// Everything the background threads share.
#[derive(Debug)]
struct Tiers {
    memory: SlruTier,
    disk: Option<DiskTier>,
    arc: AccessArc,
    stop: Mutex<bool>,
    wake: Condvar,
    /// The writer's own lock, held across a whole write pass.
    writing: Mutex<()>,
    device_writes: AtomicU64,
    promotions: AtomicU64,
}

impl Tiers {
    /// Puts a block into memory; what that evicts enters the disk tier unless it is there already.
    /// The spill runs inside the memory put, while the memory list and index it left are still
    /// locked, so a reader of that segment finds the block in one tier or the other.
    fn put_in_memory(&self, key: Arc<str>, block: Arc<[u8]>) {
        let size = block.len();
        let disk = self.disk.as_ref();
        self.memory.put_spilling(key, Some(block), size, &mut |(key, block)| {
            let (Some(disk), Some(block)) = (disk, block) else { return };
            if !disk.holds(&key) {
                disk.put_held(key, block);
            }
        });
    }

    fn apply(&self, access: Access) {
        match access {
            Access::Put(key) | Access::Get(key) => {
                self.arc.access(key);
            }
            Access::Delete(key) => {
                self.arc.delete(&key);
            }
        }
    }

    /// One tail pass: the oldest keys of one list that memory still holds go to the write queue.
    /// A block that does not fit leaves the disk tier, its device bytes included: a key the policy
    /// no longer names would otherwise keep its bytes on the device with nothing left to delete them.
    fn tail_pass(&self, from_fetch: bool, writes: &SyncSender<Block>) {
        let keys = if from_fetch { self.arc.fetch_tail(TAIL_BATCH) } else { self.arc.active_tail(TAIL_BATCH) };
        for key in keys {
            let Some(block) = self.memory.peek_value(&key) else { continue };
            if let Err(TrySendError::Full((key, _)) | TrySendError::Disconnected((key, _))) =
                writes.try_send((key, block))
            {
                if let Some(disk) = self.disk.as_ref() {
                    disk.delete(&key);
                }
            }
        }
    }

    /// Writes every queued block the device does not hold yet, holding the writer's own lock for
    /// the whole pass.
    fn write_pass(&self, queue: &Receiver<Block>) {
        let Some(disk) = self.disk.as_ref() else { return };
        let _writing = self.writing.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while let Ok((key, block)) = queue.try_recv() {
            if disk.write(key, &block) {
                self.device_writes.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn stopped(&self) -> bool {
        *self.stop.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sleeps `interval` or until the cache closes; `true` when it is closing.
    fn sleep(&self, interval: Duration) -> bool {
        let stop = self.stop.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (stop, _) = self
            .wake
            .wait_timeout_while(stop, interval, |stop| !*stop)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *stop
    }
}

pub(crate) enum CachedBlockRecord {
    Shared(Arc<[u8]>),
    Bytes(bytes::Bytes),
}

impl std::ops::Deref for CachedBlockRecord {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Shared(value) => value,
            Self::Bytes(value) => value,
        }
    }
}

#[cfg(target_os = "linux")]
type NavyDeviceHandle = Option<std::sync::Weak<navy::NavyStore>>;
#[cfg(not(target_os = "linux"))]
type NavyDeviceHandle = ();

#[derive(Debug)]
enum Backend {
    Builtin(Builtin),
    MatrixCache {
        _dram_rebalance: Mutex<Option<matrixcache::SlabRebalanceWorker>>,
        cache: MultiLayerCache,
        _dir: Option<tempfile::TempDir>,
        batch_fills: bool,
        dram_slab: bool,
        owning_point_reads: bool,
        owning_batch_reads: bool,
        #[cfg(target_os = "linux")]
        navy_device: NavyDeviceHandle,
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        recoverable: Option<Arc<navy::RecoverableNavy>>,
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        recovery_root: Option<(u64, u64)>,
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        recovery_gate: Option<navy::NavyRecoveryGate>,
    },
    #[cfg(target_os = "linux")]
    CacheLib(cachelib::CacheLib),
}

#[derive(Debug)]
struct Builtin {
    tiers: Arc<Tiers>,
    /// Access records for the background applier; `None` without a disk tier. In a cache opened
    /// without background threads, records are applied on the caller's thread.
    access: Option<SyncSender<Access>>,
    background: bool,
    /// The write queue's ends, for a cache opened without background threads (tests drive it).
    manual_writes: Option<(SyncSender<Block>, Mutex<Receiver<Block>>)>,
    workers: Vec<std::thread::JoinHandle<()>>,
    dir: PathBuf,
}

#[derive(Debug)]
pub struct BlockCache {
    backend: Backend,
    shared_batch_enabled: bool,
    read_batch_size: usize,
    lookups: AtomicU64,
    hits: AtomicU64,
    disk_hits: AtomicU64,
    fills: AtomicU64,
    corrupt_hits: AtomicU64,
}

fn spawn(name: &str, work: impl FnOnce() + Send + 'static) -> Result<std::thread::JoinHandle<()>, String> {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(work)
        .map_err(|error| format!("could not start {name}: {error}"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NavyAdmission {
    Auto,
    WriteThrough,
    Eviction,
    StagedEviction,
}

impl BlockCache {
    /// The cache `config` describes, or `None` when it is off. The disk tier's directory is
    /// emptied first: nothing in it survives a restart.
    pub fn open(config: &BlockCacheConfig) -> Result<Option<Arc<Self>>, String> {
        Self::open_with(config, true)
    }

    /// Opens the process cache and applies the optional backend selection.
    pub fn open_from_env(default_dir: impl Into<PathBuf>) -> Result<Option<Arc<Self>>, String> {
        use crate::env_flag::env_value;

        let config = BlockCacheConfig::from_env(default_dir)?;
        if !config.enabled {
            return Ok(None);
        }
        match env_value("TS_BLOCK_CACHE_BACKEND").as_deref() {
            None | Some("builtin") => Self::open(&config),
            Some("matrixcache") => match env_value("TS_BLOCK_CACHE_MATRIXCACHE_SSD_BACKEND").as_deref() {
                Some("rocksdb") => Self::open_matrixcache(&config),
                None if config.ssd_bytes == 0 => Self::open_matrixcache(&config),
                None | Some("navy") => {
                    let library = env_value("TS_BLOCK_CACHE_CACHELIB_LIBRARY")
                        .ok_or("TS_BLOCK_CACHE_CACHELIB_LIBRARY must name the Navy bridge")?;
                    let (fill_batch_size, admission) =
                        Self::navy_admission_from_env(&config, NavyAdmission::Auto)?;
                    Self::open_matrixcache_navy_with_policy(
                        &config, Path::new(&library), fill_batch_size, admission,
                    )
                }
                Some(backend) => Err(format!("unknown TS_BLOCK_CACHE_MATRIXCACHE_SSD_BACKEND {backend:?}; expected rocksdb or navy")),
            },
            Some("cachelib") => {
                let library = env_value("TS_BLOCK_CACHE_CACHELIB_LIBRARY")
                    .ok_or("TS_BLOCK_CACHE_CACHELIB_LIBRARY must name the CacheLib bridge")?;
                Self::open_cachelib(&config, Path::new(&library))
            }
            Some(backend) => Err(format!("unknown TS_BLOCK_CACHE_BACKEND {backend:?}; expected builtin, matrixcache, or cachelib")),
        }
    }

    /// Opens MatrixCache for immutable slab records with a fresh disk tier.
    pub fn open_matrixcache(config: &BlockCacheConfig) -> Result<Option<Arc<Self>>, String> {
        Self::open_matrixcache_with(config, 0, |options, _| {
            let cache = MultiLayerCache::try_with_options(options).map_err(|error| error.to_string())?;
            Ok((cache, NavyDeviceHandle::default()))
        })
    }

    /// Opens the MatrixCache block cache with Navy as its SSD store.
    pub fn open_matrixcache_navy(config: &BlockCacheConfig, library: &Path) -> Result<Option<Arc<Self>>, String> {
        Self::open_matrixcache_navy_with_policy(config, library, 0, NavyAdmission::WriteThrough)
    }

    fn navy_admission_from_env(
        config: &BlockCacheConfig,
        default: NavyAdmission,
    ) -> Result<(usize, NavyAdmission), String> {
        use crate::env_flag::env_value;

        let fill_batch_size = env_value("TS_BLOCK_CACHE_NAVY_FILL_BATCH_SIZE")
            .map_or(Ok(0), |value| {
                value.trim().parse::<usize>().ok().filter(|size| *size <= 32)
                    .ok_or("TS_BLOCK_CACHE_NAVY_FILL_BATCH_SIZE must be in 0..=32")
            })?;
        let admission = match env_value("TS_BLOCK_CACHE_NAVY_ADMISSION").as_deref() {
            None if config.memory_bytes > 0 && config.pmem_bytes == 0 && fill_batch_size == 0 => default,
            None | Some("write-through") => NavyAdmission::WriteThrough,
            Some("eviction") if config.memory_bytes > 0 && fill_batch_size == 0 => NavyAdmission::Eviction,
            Some("eviction-batched") if config.memory_bytes > 0 && fill_batch_size == 0 => NavyAdmission::StagedEviction,
            Some("eviction" | "eviction-batched") => return Err(
                "Navy eviction admission requires nonzero memory and a fill batch size of zero".into(),
            ),
            Some(value) => return Err(format!(
                "unknown TS_BLOCK_CACHE_NAVY_ADMISSION {value:?}; expected write-through, eviction, or eviction-batched"
            )),
        };
        Ok((fill_batch_size, admission))
    }

    fn open_matrixcache_navy_with_policy(
        config: &BlockCacheConfig,
        library: &Path,
        fill_batch_size: usize,
        admission: NavyAdmission,
    ) -> Result<Option<Arc<Self>>, String> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (config, library, fill_batch_size, admission);
            Err("the Navy SSD backend requires Linux".into())
        }
        #[cfg(target_os = "linux")]
        Self::open_matrixcache_navy_observed(config, library, fill_batch_size, admission, |_| {})
    }

    #[cfg(target_os = "linux")]
    fn open_matrixcache_navy_observed(
        config: &BlockCacheConfig,
        library: &Path,
        fill_batch_size: usize,
        admission: NavyAdmission,
        observe: impl FnOnce(&Arc<navy::NavyStore>),
    ) -> Result<Option<Arc<Self>>, String> {
        Self::open_matrixcache_with(config, fill_batch_size, |mut options, dir| {
            if options.ssd_capacity == 0 {
                return Err("Navy requires a nonzero TS_BLOCK_CACHE_SSD_BYTES".into());
            }
            options.ssd_block_durability = false;
            let min_hits = Self::navy_ssd_promotion_min_hits()?;
            let mut store = navy::NavyStore::open(&dir.join("navy.cache"), options.ssd_capacity, library)?;
            let batch_writes = store.supports_batch_writes();
            if fill_batch_size != 0 && !batch_writes {
                return Err("Navy fill batching needs a bridge with native batch writes".into());
            }
            let admission = match admission {
                // A value that can occupy a Navy region must also fit in DRAM.
                // Otherwise eviction-only admission could bypass the cache entirely.
                NavyAdmission::Auto if batch_writes
                    && options.dram_capacity >= navy::configured_region_bytes()? as usize =>
                {
                    NavyAdmission::StagedEviction
                }
                NavyAdmission::Auto => NavyAdmission::WriteThrough,
                explicit => explicit,
            };
            options = Self::apply_navy_options(options, admission);
            if admission == NavyAdmission::StagedEviction {
                store.stage_demotions().map_err(|error| error.to_string())?;
            }
            let store = Arc::new(store);
            observe(&store);
            let navy_device = Arc::downgrade(&store);
            let cache = MultiLayerCache::try_with_ssd_store(options, store).map_err(|error| error.to_string())?;
            cache.set_ssd_promotion_min_hits(min_hits);
            Ok((cache, Some(navy_device)))
        })
    }

    fn open_matrixcache_with(
        config: &BlockCacheConfig,
        fill_batch_size: usize,
        open: impl FnOnce(CacheOptions, &Path) -> Result<(MultiLayerCache, NavyDeviceHandle), String>,
    ) -> Result<Option<Arc<Self>>, String> {
        if !config.enabled {
            return Ok(None);
        }
        std::fs::create_dir_all(&config.dir).map_err(|error| error.to_string())?;
        let dir = tempfile::Builder::new()
            .prefix("matrixcache-")
            .tempdir_in(&config.dir)
            .map_err(|error| format!("could not create the MatrixCache working directory: {error}"))?;
        let options = Self::matrixcache_options(config, dir.path(), fill_batch_size);
        let (cache, _navy_device) = open(options, dir.path())?;
        let (dram_slab, worker) = Self::configure_dram_slab(&cache, config.memory_bytes)?;
        Ok(Some(Self::with_backend(Backend::MatrixCache {
            _dram_rebalance: Mutex::new(worker),
            cache,
            dram_slab,
            owning_point_reads: crate::env_flag::env_bool("TS_BLOCK_CACHE_MATRIXCACHE_OWNED_POINT_READS", false),
            owning_batch_reads: crate::env_flag::env_bool("TS_BLOCK_CACHE_MATRIXCACHE_OWNED_BATCH_READS", false),
            _dir: Some(dir),
            #[cfg(target_os = "linux")]
            navy_device: _navy_device,
            batch_fills: fill_batch_size != 0,
            #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
            recoverable: None,
            #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
            recovery_root: None,
            #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
            recovery_gate: None,
        })))
    }

    fn configure_dram_slab(
        cache: &MultiLayerCache,
        capacity: usize,
    ) -> Result<(bool, Option<matrixcache::SlabRebalanceWorker>), String> {
        use crate::env_flag::env_bool;
        if !env_bool("TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB", false) {
            return Ok((false, None));
        }
        let rebalance = env_bool("TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_REBALANCE", false);
        Self::enable_dram_slab(cache, capacity, rebalance)
    }

    fn enable_dram_slab(
        cache: &MultiLayerCache,
        capacity: usize,
        rebalance: bool,
    ) -> Result<(bool, Option<matrixcache::SlabRebalanceWorker>), String> {
        use matrixcache::{SlabArena, SlabSizeClasses};

        let slab_bytes = SlabSizeClasses::SLAB_BYTES;
        let capacity = capacity / slab_bytes * slab_bytes;
        if capacity == 0 {
            return Ok((false, None));
        }
        let arena = Arc::new(SlabArena::new(capacity));
        let extra = crate::env_flag::env_value("TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_EXTRA_CLASSES");
        let classes = Self::dram_slab_classes(extra.as_deref())?;
        let pool = arena.add_pool("temporalstore-dram", capacity, classes)
            .map_err(|error| error.to_string())?;
        if rebalance {
            arena.set_pool_class_rebalance_policy(pool, matrixcache::SlabClassRebalancePolicy::FreeCapacity)
                .map_err(|error| error.to_string())?;
        }
        cache.set_memory_slab_pool(arena, pool).map_err(|error| error.to_string())?;
        let worker = if rebalance {
            Some(cache.start_dram_slab_rebalance_worker(128, Duration::from_millis(100))
                .map_err(|error| error.to_string())?)
        } else {
            None
        };
        Ok((true, worker))
    }

    fn dram_slab_classes(extra: Option<&str>) -> Result<matrixcache::SlabSizeClasses, String> {
        use matrixcache::SlabSizeClasses;

        let defaults = SlabSizeClasses::generate(72, SlabSizeClasses::SLAB_BYTES, 1.25, false)
            .map_err(|error| error.to_string())?;
        let Some(extra) = extra else {
            return Ok(defaults);
        };
        let sizes = extra.split(',')
            .map(|value| value.trim().parse::<usize>())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| "TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_EXTRA_CLASSES must be comma-separated byte counts".to_string())?;
        SlabSizeClasses::from_sizes(defaults.sizes().iter().copied().chain(sizes))
            .map_err(|error| format!("TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_EXTRA_CLASSES: {error}"))
    }

    fn matrixcache_options(config: &BlockCacheConfig, dir: &Path, fill_batch_size: usize) -> CacheOptions {
        let mut options = CacheOptions {
            dram_capacity: config.memory_bytes,
            pmem_capacity: config.pmem_bytes,
            ssd_capacity: config.ssd_bytes,
            pmem_paths: vec![dir.join("pmem")],
            ssd_paths: vec![dir.join("ssd")],
            ..CacheOptions::default()
        };
        if fill_batch_size != 0 {
            let queue_bytes = config.ssd_bytes.min(16 << 20) as u64;
            options = options.with_async_writeback_limits(fill_batch_size * 4, queue_bytes)
                .with_async_writeback_worker(fill_batch_size, 1);
        }
        // Slab records already carry the store's compression and checksum.
        options.block_options.compression = matrixcache::CacheCompression::None;
        options
    }

    #[cfg(target_os = "linux")]
    fn navy_ssd_promotion_min_hits() -> Result<u32, String> {
        let Some(value) = crate::env_flag::env_value("TS_BLOCK_CACHE_NAVY_SSD_PROMOTION_MIN_HITS") else {
            return Ok(1);
        };
        value.parse::<u32>().ok().filter(|&hits| hits > 0 && hits <= (1 << 31))
            .ok_or_else(|| "TS_BLOCK_CACHE_NAVY_SSD_PROMOTION_MIN_HITS must be in 1..=2147483648".into())
    }

    #[cfg(target_os = "linux")]
    fn apply_navy_options(mut options: CacheOptions, admission: NavyAdmission) -> CacheOptions {
        options.ssd_promotion_enabled =
            crate::env_flag::env_bool("TS_BLOCK_CACHE_NAVY_SSD_PROMOTION", options.ssd_promotion_enabled);
        if admission == NavyAdmission::WriteThrough {
            options
        } else {
            options.with_ssd_write_through(false).with_eviction_handler_enabled(true)
        }
    }

    /// Opens a recoverable Navy cache using the process Navy admission settings.
    #[cfg(all(feature = "navy-recovery", target_os = "linux"))]
    pub fn open_matrixcache_navy_recovery_from_env(
        config: &BlockCacheConfig,
        library: &Path,
        root: &Path,
    ) -> Result<Option<Arc<Self>>, String> {
        let (fill_batch_size, admission) =
            Self::navy_admission_from_env(config, NavyAdmission::WriteThrough)?;
        Self::open_matrixcache_navy_recovery_with_policy(
            config, library, root, fill_batch_size, admission,
        )
    }

    /// Open a recoverable cache in a directory dedicated to one BlockStore root.
    /// The owner must call `shutdown_matrixcache_navy_recovery` on clean shutdown.
    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    pub fn open_matrixcache_navy_recovery(
        config: &BlockCacheConfig,
        library: &Path,
        root: &Path,
        fill_batch_size: usize,
    ) -> Result<Option<Arc<Self>>, String> {
        Self::open_matrixcache_navy_recovery_with_policy(
            config, library, root, fill_batch_size, NavyAdmission::WriteThrough,
        )
    }

    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    fn open_matrixcache_navy_recovery_with_policy(
        config: &BlockCacheConfig,
        library: &Path,
        root: &Path,
        fill_batch_size: usize,
        admission: NavyAdmission,
    ) -> Result<Option<Arc<Self>>, String> {
        if !config.enabled {
            return Ok(None);
        }
        if config.pmem_bytes != 0 || config.ssd_bytes == 0 || fill_batch_size > 32 {
            return Err("Navy recovery requires SSD capacity, no PMEM, and batching in 0..=32".into());
        }
        let min_hits = Self::navy_ssd_promotion_min_hits()?;
        let identity = Self::recovery_root_identity(root)?;
        let namespace = format!("slab-store-v1:{}:{}", identity.0, identity.1);
        std::fs::create_dir_all(&config.dir).map_err(|error| error.to_string())?;
        let open = || {
            let (mut store, reopened) = navy::RecoverableNavy::open(
                &config.dir.join("navy.cache"), config.ssd_bytes, library, &namespace,
            ).map_err(|error| error.to_string())?;
            if fill_batch_size != 0 && !store.supports_batch_writes() {
                return Err("Navy fill batching needs a bridge with native batch writes".into());
            }
            if admission == NavyAdmission::StagedEviction {
                store.stage_demotions().map_err(|error| error.to_string())?;
            }
            let store = Arc::new(store);
            let options = Self::apply_navy_options(
                Self::matrixcache_options(config, &config.dir, fill_batch_size), admission,
            );
            let cache = MultiLayerCache::try_with_ssd_store(options, store.clone())
                .map_err(|error| error.to_string())?;
            cache.set_ssd_promotion_min_hits(min_hits);
            Ok::<_, String>((cache, store, reopened))
        };
        let (mut cache, mut store, reopened) = open()?;
        if reopened {
            let recovered = cache.start_ssd_recovery_worker(128)
                .map(|started| {
                    started && cache.wait_for_ssd_recovery().is_some_and(|status| {
                        status.completed && status.error.is_none()
                    })
                });
            if !matches!(recovered, Ok(true)) {
                drop(cache);
                drop(store);
                // The first open consumed the marker, so retry starts cold.
                (cache, store, _) = open()?;
            }
        }
        let (dram_slab, worker) = Self::configure_dram_slab(&cache, config.memory_bytes)?;
        Ok(Some(Self::with_backend(Backend::MatrixCache {
            _dram_rebalance: Mutex::new(worker),
            cache,
            dram_slab,
            owning_point_reads: crate::env_flag::env_bool("TS_BLOCK_CACHE_MATRIXCACHE_OWNED_POINT_READS", false),
            owning_batch_reads: crate::env_flag::env_bool("TS_BLOCK_CACHE_MATRIXCACHE_OWNED_BATCH_READS", false),
            _dir: None,
            batch_fills: fill_batch_size != 0,
            navy_device: None,
            recoverable: Some(store),
            recovery_root: Some(identity),
            recovery_gate: Some(navy::NavyRecoveryGate::default()),
        })))
    }

    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    fn recovery_root_identity(root: &Path) -> Result<(u64, u64), String> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(root).map_err(|error| error.to_string())?;
        if !metadata.is_dir() {
            return Err("Navy recovery root must be a block store directory".into());
        }
        Ok((metadata.dev(), metadata.ino()))
    }

    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    pub(super) fn accepts_root(&self, root: &Path) -> bool {
        if let Backend::MatrixCache { recovery_root: Some(identity), .. } = &self.backend {
            return Self::recovery_root_identity(root).is_ok_and(|root| root == *identity);
        }
        true
    }

    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    pub(super) fn has_durable_navy(&self) -> bool {
        matches!(&self.backend, Backend::MatrixCache { recoverable: Some(_), .. })
    }

    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    pub(super) fn admit_durable_navy_read(&self) -> Result<Option<std::sync::RwLockReadGuard<'_, ()>>, ()> {
        let Backend::MatrixCache { recovery_gate: Some(gate), .. } = &self.backend else {
            return Ok(None);
        };
        gate.admit().map(Some).ok_or(())
    }

    /// Stop new durable reads, finish admitted lookups and fills, and persist.
    #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
    pub fn shutdown_matrixcache_navy_recovery(&self) -> Result<(), String> {
        let Backend::MatrixCache {
            cache, _dram_rebalance, recoverable: Some(store), recovery_gate: Some(gate), ..
        } = &self.backend else {
            return Err("block cache does not own a recoverable Navy device".into());
        };
        let worker = _dram_rebalance.lock().expect("DRAM slab worker lock poisoned").take();
        drop(worker);
        let _idle = gate.close().ok_or("Navy recovery shutdown has already started")?;
        if !cache.stop() {
            return Err("could not drain MatrixCache writeback before Navy shutdown".into());
        }
        store.shutdown().map_err(|error| error.to_string())
    }

    /// Opens the OSS CacheLib backend with its native DRAM and optional Navy SSD tiers.
    pub fn open_cachelib(config: &BlockCacheConfig, library: &Path) -> Result<Option<Arc<Self>>, String> {
        if !config.enabled {
            return Ok(None);
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = library;
            Err("the CacheLib block cache requires Linux".into())
        }
        #[cfg(target_os = "linux")]
        {
            if config.pmem_bytes != 0 {
                return Err("CacheLib supports DRAM and SSD; set TS_BLOCK_CACHE_PMEM_BYTES=0".into());
            }
            if !library.is_absolute() {
                return Err("TS_BLOCK_CACHE_CACHELIB_LIBRARY must be an absolute path".into());
            }
            // A private directory prevents reuse of Navy files after an unclean
            // shutdown, and scopes cleanup to the directory this instance owns.
            std::fs::create_dir_all(&config.dir).map_err(|error| {
                format!("could not create the block cache directory {}: {error}", config.dir.display())
            })?;
            let dir = tempfile::Builder::new()
                .prefix("cachelib-")
                .tempdir_in(&config.dir)
                .map_err(|error| format!("could not create the CacheLib working directory: {error}"))?;
            let cachelib = cachelib::CacheLib::open(config, library, dir)?;
            Ok(Some(Self::with_backend(Backend::CacheLib(cachelib))))
        }
    }

    fn with_backend(backend: Backend) -> Arc<Self> {
        let shared_batch_enabled = matches!(backend, Backend::MatrixCache { .. })
            && crate::env_flag::env_bool("TS_BLOCK_CACHE_MATRIXCACHE_BATCH_READS", false);
        let read_batch_size = crate::env_flag::env_value("TS_BLOCK_CACHE_MATRIXCACHE_READ_BATCH_SIZE")
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|size| (2..=MAX_READ_BATCH_SIZE).contains(size))
            .unwrap_or(MAX_READ_BATCH_SIZE);
        Arc::new(Self {
            backend,
            shared_batch_enabled,
            read_batch_size,
            lookups: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            disk_hits: AtomicU64::new(0),
            fills: AtomicU64::new(0),
            corrupt_hits: AtomicU64::new(0),
        })
    }

    fn builtin(&self) -> &Builtin {
        match &self.backend {
            Backend::Builtin(cache) => cache,
            #[cfg(target_os = "linux")]
            Backend::CacheLib(_) => unreachable!("built-in block cache operation"),
            Backend::MatrixCache { .. } => unreachable!("built-in block cache operation"),
        }
    }

    fn open_with(config: &BlockCacheConfig, background: bool) -> Result<Option<Arc<Self>>, String> {
        if !config.enabled {
            return Ok(None);
        }
        clear_dir(&config.dir).map_err(|error| {
            format!("could not empty the block cache directory {}: {error}", config.dir.display())
        })?;
        let disk = if config.ssd_bytes > 0 {
            Some(DiskTier::open(&config.dir.join("ssd"), config.ssd_bytes, background)?)
        } else {
            None
        };
        let tiers = Arc::new(Tiers {
            memory: SlruTier::new(config.memory_bytes, background),
            disk,
            arc: AccessArc::new(ARC_ITEMS),
            stop: Mutex::new(false),
            wake: Condvar::new(),
            writing: Mutex::new(()),
            device_writes: AtomicU64::new(0),
            promotions: AtomicU64::new(0),
        });
        let mut workers = Vec::new();
        let mut access = None;
        let mut manual_writes = None;
        if tiers.disk.is_some() {
            let (write_to, writes) = std::sync::mpsc::sync_channel::<Block>(WRITE_QUEUE);
            if background {
                let (record_to, records) = std::sync::mpsc::sync_channel::<Access>(ACCESS_QUEUE);
                let applier = Arc::clone(&tiers);
                workers.push(spawn("block-cache-access", move || {
                    for record in records {
                        applier.apply(record);
                    }
                })?);
                access = Some(record_to);
                let tail = Arc::clone(&tiers);
                workers.push(spawn("block-cache-tail", move || {
                    let mut from_fetch = true;
                    while !tail.sleep(TAIL_INTERVAL) {
                        tail.tail_pass(from_fetch, &write_to);
                        from_fetch = !from_fetch;
                    }
                })?);
                let writer = Arc::clone(&tiers);
                workers.push(spawn("block-cache-write", move || loop {
                    writer.write_pass(&writes);
                    if writer.sleep(WRITE_INTERVAL) {
                        break;
                    }
                })?);
            } else {
                manual_writes = Some((write_to, Mutex::new(writes)));
            }
        }
        Ok(Some(Self::with_backend(Backend::Builtin(Builtin {
            tiers,
            access,
            background,
            manual_writes,
            workers,
            dir: config.dir.clone(),
        }))))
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

    /// Prototype encoding for a verified immutable slab in an exclusively owned cache directory.
    #[cfg(test)]
    pub(super) fn durable_slab_key(
        token: &str, shard: ShardId, slab: u64, offset: u64, length: u64,
    ) -> BlockCacheKey {
        BlockCacheKey(Arc::from(super::durable_navy_key::encode(token, shard, slab, offset, length)))
    }

    #[cfg(any(test, all(feature = "navy-recovery", target_os = "linux")))]
    pub(super) fn verified_durable_slab_key(
        token: &str, size: u64, identity: (u64, u64), times: crate::served_storage::Times,
        shard: ShardId, slab: u64, offset: u64, length: u64,
    ) -> BlockCacheKey {
        BlockCacheKey(Arc::from(super::durable_navy_key::encode_verified(
            token, size, identity, times, shard, slab, offset, length,
        )))
    }

    /// Records an access for the disk tier's writer. Dropped when the queue is full.
    fn record(&self, access: Access) {
        let cache = self.builtin();
        if cache.tiers.disk.is_none() {
            return;
        }
        match cache.access.as_ref() {
            Some(queue) => {
                let _ = queue.try_send(access);
            }
            None if !cache.background => cache.tiers.apply(access),
            None => {}
        }
    }

    /// The raw record cached under `key`, counted as a lookup. Memory first, then disk; a block
    /// read from the device is put back into memory on the reader's own thread, policy step and
    /// spill included, before it is answered.
    pub(crate) fn get(&self, key: &BlockCacheKey) -> Option<CachedBlockRecord> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        if let Backend::MatrixCache { cache, dram_slab, owning_point_reads, .. } = &self.backend {
            let key = key.matrixcache_key();
            let (record, tier) = if *dram_slab || *owning_point_reads {
                let (record, tier) = cache.get_bytes_with_tier(&key).ok()??;
                (CachedBlockRecord::Bytes(record), tier)
            } else {
                let (record, tier) = cache.get_shared_with_tier(&key).ok()??;
                (CachedBlockRecord::Shared(record), tier)
            };
            self.hits.fetch_add(1, Ordering::Relaxed);
            if tier == CacheReadTier::Ssd {
                self.disk_hits.fetch_add(1, Ordering::Relaxed);
            }
            return Some(record);
        }
        #[cfg(target_os = "linux")]
        if let Backend::CacheLib(cache) = &self.backend {
            let (record, from_disk) = cache.get(key.as_str())?;
            self.hits.fetch_add(1, Ordering::Relaxed);
            if from_disk {
                self.disk_hits.fetch_add(1, Ordering::Relaxed);
            }
            return Some(CachedBlockRecord::Shared(record));
        }
        self.record(Access::Get(Arc::clone(&key.0)));
        let tiers = &self.builtin().tiers;
        if let Some(record) = tiers.memory.get(key.as_str()) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(CachedBlockRecord::Shared(record));
        }
        let (record, hit) = tiers.disk.as_ref()?.get(key.as_str())?;
        self.hits.fetch_add(1, Ordering::Relaxed);
        self.disk_hits.fetch_add(1, Ordering::Relaxed);
        if hit == DiskHit::Device {
            tiers.put_in_memory(Arc::clone(&key.0), Arc::clone(&record));
            tiers.promotions.fetch_add(1, Ordering::Release);
        }
        Some(CachedBlockRecord::Shared(record))
    }

    pub(super) fn supports_shared_batch(&self) -> bool {
        matches!(self.backend, Backend::MatrixCache { .. })
    }

    pub(super) fn read_batch_size(&self) -> usize {
        self.read_batch_size
    }

    pub(crate) fn shared_batch_enabled(&self) -> bool {
        if !self.shared_batch_enabled {
            return false;
        }
        #[cfg(all(any(test, feature = "navy-recovery"), target_os = "linux"))]
        if let Backend::MatrixCache { recoverable: Some(store), .. } = &self.backend {
            return store.has_recovered_inventory();
        }
        true
    }

    pub(super) fn get_shared_batch(&self, keys: &[BlockCacheKey]) -> Option<Vec<Option<CachedBlockRecord>>> {
        let Backend::MatrixCache { cache, dram_slab, owning_batch_reads, .. } = &self.backend else {
            return None;
        };
        let matrix_keys: Vec<_> = keys.iter().map(BlockCacheKey::matrixcache_key).collect();
        let mut hits = 0;
        let mut disk_hits = 0;
        let mut record_hit = |(record, tier)| {
            hits += 1;
            disk_hits += u64::from(tier == CacheReadTier::Ssd);
            record
        };
        let records = if *dram_slab || *owning_batch_reads {
            cache.get_bytes_batch_with_tier(&matrix_keys).ok()?.into_iter()
                .map(|hit| hit.map(|(value, tier)| record_hit((CachedBlockRecord::Bytes(value), tier))))
                .collect()
        } else {
            cache.get_shared_batch_with_tier(&matrix_keys).ok()?.into_iter()
                .map(|hit| hit.map(|(value, tier)| record_hit((CachedBlockRecord::Shared(value), tier))))
                .collect()
        };
        self.lookups.fetch_add(keys.len() as u64, Ordering::Relaxed);
        self.hits.fetch_add(hits, Ordering::Relaxed);
        self.disk_hits.fetch_add(disk_hits, Ordering::Relaxed);
        Some(records)
    }

    /// Whether `key` is cached in either tier, without counting a lookup or touching its recency.
    pub(crate) fn contains(&self, key: &BlockCacheKey) -> bool {
        if let Backend::MatrixCache { cache, .. } = &self.backend {
            return cache.peek(&key.matrixcache_key());
        }
        #[cfg(target_os = "linux")]
        if let Backend::CacheLib(cache) = &self.backend {
            return cache.contains(key.as_str());
        }
        let tiers = &self.builtin().tiers;
        tiers.memory.peek(key.as_str()) || tiers.disk.as_ref().is_some_and(|disk| disk.holds(key.as_str()))
    }

    /// Caches the raw record a slab read returned. The only fill.
    pub(crate) fn put(&self, key: BlockCacheKey, record: Vec<u8>) {
        self.fills.fetch_add(1, Ordering::Relaxed);
        if let Backend::MatrixCache { cache, batch_fills, .. } = &self.backend {
            if *batch_fills {
                let _ = cache.submit_async_writeback_or_write_through(key.matrixcache_key(), record);
            } else {
                let _ = cache.put(key.matrixcache_key(), record);
            }
            return;
        }
        #[cfg(target_os = "linux")]
        if let Backend::CacheLib(cache) = &self.backend {
            cache.put(key.as_str(), &record);
            return;
        }
        self.record(Access::Put(Arc::clone(&key.0)));
        self.builtin().tiers.put_in_memory(key.0, Arc::from(record));
    }

    /// Removes a hit whose record did not decode. The only removal.
    pub(crate) fn remove_corrupt(&self, key: &BlockCacheKey) {
        self.corrupt_hits.fetch_add(1, Ordering::Relaxed);
        if let Backend::MatrixCache { cache, .. } = &self.backend {
            let _ = cache.invalidate(&key.matrixcache_key());
            return;
        }
        #[cfg(target_os = "linux")]
        if let Backend::CacheLib(cache) = &self.backend {
            cache.remove(key.as_str());
            return;
        }
        self.record(Access::Delete(Arc::clone(&key.0)));
        self.builtin().tiers.memory.remove(key.as_str());
        if let Some(disk) = self.builtin().tiers.disk.as_ref() {
            disk.delete(key.as_str());
        }
    }

    /// Bytes the memory tier holds, keys and values.
    pub fn memory_used(&self) -> usize {
        if let Backend::MatrixCache { cache, .. } = &self.backend {
            return cache.used_space_for_tier(CacheTier::Memory);
        }
        #[cfg(target_os = "linux")]
        if let Backend::CacheLib(cache) = &self.backend {
            return cache.memory_used();
        }
        self.builtin().tiers.memory.used()
    }

    /// Cumulative bytes submitted to the native Navy device since it opened.
    #[cfg(target_os = "linux")]
    pub(crate) fn navy_device_bytes(&self) -> Option<(u64, u64)> {
        let (read, written) = match &self.backend {
            #[cfg(any(test, feature = "navy-recovery"))]
            Backend::MatrixCache { recoverable: Some(store), .. } => store.device_bytes(),
            Backend::MatrixCache { navy_device: Some(store), .. } => store.upgrade()?.device_bytes(),
            Backend::CacheLib(cache) => cache.device_bytes(),
            _ => None,
        }?;
        (read.is_finite() && written.is_finite() && read >= 0.0 && written >= 0.0)
            .then_some((read as u64, written as u64))
    }

    pub fn stats(&self) -> BlockCacheStats {
        let mut stats = self.request_stats();
        match &self.backend {
            Backend::MatrixCache { cache, .. } => stats.device_writes = cache.stats().disk_fills,
            Backend::Builtin(cache) => {
                stats.device_writes = cache.tiers.device_writes.load(Ordering::Relaxed);
                stats.promotions = cache.tiers.promotions.load(Ordering::Acquire);
            }
            #[cfg(target_os = "linux")]
            Backend::CacheLib(cache) => {
                stats.device_writes = cache.device_writes();
                // CacheLib returns a Navy hit after inserting the item in DRAM.
                stats.promotions = stats.disk_hits;
            }
        }
        stats
    }

    fn request_stats(&self) -> BlockCacheStats {
        BlockCacheStats {
            lookups: self.lookups.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            fills: self.fills.load(Ordering::Relaxed),
            corrupt_hits: self.corrupt_hits.load(Ordering::Relaxed),
            ..BlockCacheStats::default()
        }
    }

    /// One tail pass over each list and one write pass, on this thread (a cache opened without
    /// background threads).
    #[cfg(test)]
    fn write_round_for_test(&self) {
        let (write_to, writes) = self.builtin().manual_writes.as_ref().expect("a cache opened without background threads");
        self.builtin().tiers.tail_pass(true, write_to);
        self.builtin().tiers.tail_pass(false, write_to);
        self.builtin().tiers.write_pass(&writes.lock().unwrap());
    }

    #[cfg(test)]
    fn memory_segments_for_test(&self) -> usize {
        self.builtin().tiers.memory.segment_count()
    }

    #[cfg(test)]
    fn in_memory_for_test(&self, key: &BlockCacheKey) -> bool {
        self.builtin().tiers.memory.peek(key.as_str())
    }

    #[cfg(test)]
    fn on_device_for_test(&self, key: &BlockCacheKey) -> bool {
        self.builtin().tiers.disk.as_ref().is_some_and(|disk| disk.device_holds(key.as_str()))
    }
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        if let Backend::MatrixCache { cache, batch_fills: true, .. } = &self.backend {
            cache.stop_async_writeback_worker();
        }
    }
}

impl Drop for Builtin {
    /// Stops the background threads, closes the disk tier, then empties its directory: nothing
    /// survives a stop.
    fn drop(&mut self) {
        *self.tiers.stop.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.tiers.wake.notify_all();
        drop(self.access.take());
        drop(self.manual_writes.take());
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
        if let Some(tiers) = Arc::get_mut(&mut self.tiers) {
            drop(tiers.disk.take());
        }
        let _ = self.tiers.stopped();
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
#[path = "block_cache_benchmark.rs"]
mod benchmark;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matrixcache_extra_dram_classes_preserve_generated_slots() {
        let defaults = BlockCache::dram_slab_classes(None).unwrap();
        let configured = BlockCache::dram_slab_classes(Some("8192, 4096, 4096")).unwrap();
        assert_eq!(defaults.slot_size(4096), Some(4544));
        assert_eq!(configured.slot_size(4096), Some(4096));
        assert_eq!(configured.slot_size(4097), Some(4544));
        assert_eq!(configured.slot_size(8192), Some(8192));
        assert!(defaults.sizes().iter().all(|size| configured.sizes().contains(size)));
        assert!(BlockCache::dram_slab_classes(Some("4097")).is_err());
        assert!(BlockCache::dram_slab_classes(Some("4096,")).is_err());
    }

    #[test]
    fn matrixcache_slab_point_and_batch_reads_reuse_the_resident_record() {
        let dir = tempfile::tempdir().unwrap();
        let capacity = matrixcache::SlabSizeClasses::SLAB_BYTES;
        let cache = MultiLayerCache::new(capacity, dir.path());
        assert!(BlockCache::enable_dram_slab(&cache, capacity, false).unwrap().0);
        let cache = BlockCache::with_backend(Backend::MatrixCache {
            _dram_rebalance: Mutex::new(None),
            cache,
            _dir: None,
            batch_fills: false,
            dram_slab: true,
            owning_point_reads: false,
            owning_batch_reads: false,
            #[cfg(target_os = "linux")]
            navy_device: None,
            #[cfg(target_os = "linux")]
            recoverable: None,
            #[cfg(target_os = "linux")]
            recovery_root: None,
            #[cfg(target_os = "linux")]
            recovery_gate: None,
        });
        let key = BlockCache::key(0, 1, 2, 3, 4);
        cache.put(key.clone(), b"data".to_vec());
        let Backend::MatrixCache { cache: matrix, .. } = &cache.backend else {
            unreachable!("the test uses MatrixCache");
        };
        assert_eq!(matrix.charged_dram_bytes(), 72);
        assert_eq!(matrix.stats().memory_bytes, b"data".len() as u64);
        let Some(CachedBlockRecord::Bytes(first)) = cache.get(&key) else {
            panic!("expected an owning record from the slab-backed cache");
        };
        let second = cache.get(&key).unwrap();
        assert_eq!(first.as_ref(), b"data");
        assert_eq!(first.as_ptr(), second.as_ptr());
        assert_eq!(cache.stats().hits, 2);
        assert_eq!(cache.stats().disk_hits, 0);

        let missing = BlockCache::key(0, 1, 2, 9, 4);
        let mut batch = cache.get_shared_batch(&[key.clone(), missing, key.clone()]).unwrap();
        let Some(CachedBlockRecord::Bytes(duplicate)) = batch.pop().unwrap() else {
            panic!("expected an owning record for the duplicate");
        };
        assert!(batch[1].is_none());
        assert_eq!(batch[0].as_ref().unwrap().as_ptr(), first.as_ptr());
        assert_eq!(duplicate.as_ptr(), first.as_ptr());
        cache.remove_corrupt(&key);
        assert_eq!(duplicate.as_ref(), b"data");
        assert_eq!(cache.stats().hits, 4);
    }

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

    /// MEMORY IS THE 256-SEGMENT SEGMENTED LRU (THE DISK TIER'S POLICY IS THE SAME TYPE).
    #[test]
    fn every_block_cache_tier_evicts_by_segmented_lru() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open_with(&config(dir.path(), 4 << 20, 8 << 20), false).unwrap().unwrap();
        assert_eq!(cache.memory_segments_for_test(), 256);
        assert!(cache.builtin().tiers.disk.is_some());
    }

    /// A BLOCK MEMORY EVICTS STAYS SERVABLE FROM THE DISK TIER, HELD IN MEMORY: NO DEVICE READ AND
    /// NO PROMOTION.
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
        assert!(!cache.in_memory_for_test(&first), "control: the first block was not evicted from memory");
        assert!(!cache.on_device_for_test(&first), "nothing was written, so nothing is on the device");
        assert_eq!(cache.get(&first).as_deref(), Some(&[1u8; 200][..]), "the evicted block was lost");
        let stats = cache.stats();
        assert_eq!((stats.lookups, stats.hits, stats.disk_hits, stats.promotions), (1, 1, 1, 0), "{stats:?}");
    }

    /// THE WRITER PUTS A BLOCK STILL IN MEMORY ON THE DEVICE; ONCE MEMORY HAS EVICTED IT, A LOOKUP
    /// READS IT FROM THE DEVICE AND PUTS IT BACK INTO MEMORY ON THE READER'S THREAD.
    #[test]
    fn a_written_block_is_read_from_the_device_and_promoted() {
        let dir = tempfile::tempdir().unwrap();
        let cache = BlockCache::open_with(&config(dir.path(), 255, 1 << 20), false).unwrap().unwrap();
        let first = BlockCache::key(1, 1, 1, 0, 200);
        cache.put(first.clone(), vec![1u8; 200]);
        cache.write_round_for_test();
        assert!(cache.on_device_for_test(&first), "the writer did not put the block on the device");
        assert_eq!(cache.stats().device_writes, 1);
        cache.put(BlockCache::key(1, 1, 1, 200, 200), vec![2u8; 200]);
        assert!(!cache.in_memory_for_test(&first), "control: the first block was not evicted from memory");
        assert_eq!(cache.get(&first).as_deref(), Some(&[1u8; 200][..]));
        assert_eq!(cache.stats().promotions, 1, "the device hit was not promoted before it was answered");
        assert!(cache.in_memory_for_test(&first), "the promoted block is not in memory");
    }

    /// THE DISK TIER'S DIRECTORY IS EMPTIED WHEN THE CACHE OPENS AND WHEN IT CLOSES.
    #[test]
    fn the_block_cache_directory_is_emptied_at_open_and_at_close() {
        let dir = tempfile::tempdir().unwrap();
        let left = dir.path().join("left-from-before");
        std::fs::write(&left, b"stale").unwrap();
        let cache = BlockCache::open_with(&config(dir.path(), 1 << 20, 1 << 20), true).unwrap().unwrap();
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

    /// WHAT A READER OF A SEGMENT WAITS WHILE A PUT SPILLS INTO IT. A spill to the disk tier runs
    /// inside the memory put, with the segment's index write-locked, so a lookup of that segment
    /// waits for it. One segment (255 bytes of memory), one writer filling it so every put evicts,
    /// one reader timing lookups; with a disk tier the eviction spills, without one it does not.
    /// Printed, not asserted: a time on this box is a fact about the box.
    #[test]
    fn what_a_segment_read_waits_while_a_put_spills() {
        for ssd_bytes in [0usize, 1 << 20] {
            let dir = tempfile::tempdir().unwrap();
            let cache = BlockCache::open_with(&config(dir.path(), 255, ssd_bytes), false).unwrap().unwrap();
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let writer = {
                let (cache, stop) = (Arc::clone(&cache), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut i = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        cache.put(BlockCache::key(1, 1, 1, i * 64, 64), vec![3u8; 64]);
                        i += 1;
                    }
                    i
                })
            };
            let mut waits = Vec::with_capacity(200_000);
            for i in 0..200_000u64 {
                let key = BlockCache::key(1, 1, 1, (i % 64) * 64, 64);
                let started = std::time::Instant::now();
                std::hint::black_box(cache.get(&key));
                waits.push(started.elapsed().as_nanos());
            }
            stop.store(true, Ordering::Relaxed);
            let puts = writer.join().unwrap();
            waits.sort_unstable();
            let at = |q: f64| waits[((waits.len() as f64 - 1.0) * q).round() as usize];
            eprintln!(
                "SEGMENT_READ_WAIT disk_tier={} puts={puts} reads={} p50_ns={} p99_ns={} p999_ns={} max_ns={}",
                ssd_bytes > 0,
                waits.len(),
                at(0.5),
                at(0.99),
                at(0.999),
                waits[waits.len() - 1],
            );
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn test_navy_library(dir: &Path) -> PathBuf {
    if let Some(library) = std::env::var_os("TS_BLOCK_CACHE_CACHELIB_LIBRARY") {
        return library.into();
    }
    let library = dir.join("libnavy_fixture.so");
    let source = dir.join("navy_fixture.rs");
    std::fs::write(&source, include_str!("navy_test_bridge.rs")).unwrap();
    let status = std::process::Command::new("rustc")
        .args(["--edition=2021", "--crate-type=cdylib"])
        .arg(source)
        .arg("-o")
        .arg(&library)
        .status()
        .unwrap();
    assert!(status.success());
    library
}
