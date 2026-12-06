# CacheLib block cache

TemporalStore's process-wide block cache can use MatrixCache or Meta's OSS CacheLib. CacheLib is available on Linux. CacheLib caches immutable slab records in DRAM and, when configured, in an SSD file through Navy. TemporalStore still validates each cached record and retries the slab on a miss or invalid record. MatrixCache still serves the engine's resident values.

## Build the bridge

The following Linux build uses [CacheLib v2026.11.09.00](https://github.com/meta/CacheLib/tree/v2026.11.09.00),
GCC 13, CMake 3.24 or newer, and a shared system libnuma from the development package.
Run the first two blocks in the CacheLib checkout.

```sh
python3 build/fbcode_builder/getdeps.py install-system-deps --recursive cachelib
# Match the Folly API used by the release's pinned Wangle revision.
echo 'Subproject commit 1c3667fbe287e396be8c6029218f23ceedf62850' \
  > build/deps/github_hashes/facebook/folly-rev.txt
scratch=/absolute/path/to/cachelib-build
python3 build/fbcode_builder/getdeps.py --allow-system-packages --shared-lib \
  --scratch-path "$scratch" build cachelib --only-deps --no-tests --build-type Release
```

```sh
export CMAKE_PREFIX_PATH="$(find "$scratch/installed" -mindepth 1 -maxdepth 1 -type d -printf '%p:' | sed 's/:$//')"
export PATH="$(find "$scratch/installed" -name thrift1 -type f -printf '%h\n' | head -n1):$PATH"
numa="$(gcc -print-file-name=libnuma.so)"
cmake -G Ninja -S cachelib -B "$scratch/release" -DCMAKE_CXX_COMPILER=g++-13 \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
  -DBUILD_SHARED_LIBS=OFF -DBUILD_TESTS=OFF -DNUMA_LIBRARIES="$numa" \
  -DCMAKE_INSTALL_PREFIX="$scratch/cachelib-release"
cmake --build "$scratch/release" --parallel 3
cmake --install "$scratch/release"
```

Then run these commands in the TemporalStore checkout.

```sh
export CMAKE_PREFIX_PATH="$scratch/cachelib-release:$CMAKE_PREFIX_PATH"
cmake -S integrations/cachelib -B /absolute/path/to/bridge-build \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=g++-13 -DNUMA_LIBRARY="$numa"
cmake --build /absolute/path/to/bridge-build
```


## Enable it

Set these variables for the TemporalStore data server.

```sh
export TS_BLOCK_CACHE_ENABLED=true
export TS_BLOCK_CACHE_BACKEND=cachelib
export TS_BLOCK_CACHE_CACHELIB_LIBRARY=/absolute/path/to/bridge-build/libtemporalstore_cachelib.so
export TS_BLOCK_CACHE_DIR=/path/on/ssd/temporalstore-block-cache
export TS_BLOCK_CACHE_MEMORY_BYTES=1073741824
export TS_BLOCK_CACHE_SSD_BYTES=10737418240
```

Set `TS_BLOCK_CACHE_SSD_BYTES=0` for DRAM-only caching. CacheLib supports DRAM and SSD, so leave `TS_BLOCK_CACHE_PMEM_BYTES` at zero. A Navy cache uses a private subdirectory under `TS_BLOCK_CACHE_DIR`. Clean shutdown removes it, and a restart allocates a fresh subdirectory. An abrupt termination can leave an unused cache file on disk.

`TS_BLOCK_CACHE_BACKEND=matrixcache` selects MatrixCache for the same slab-read path and uses the memory, PMEM, and SSD budgets above. Each process starts with a fresh cache directory.

`TS_BLOCK_CACHE_BACKEND=builtin` selects the shipped SLRU backend and remains the default when the block cache is enabled. The block cache is disabled by default.

## Use Navy inside MatrixCache

With `TS_BLOCK_CACHE_BACKEND=matrixcache` and a nonzero SSD budget, TemporalStore selects Navy by default. Set the path to the native bridge on Linux.

```sh
export TS_BLOCK_CACHE_CACHELIB_LIBRARY=/absolute/path/to/bridge-build/libtemporalstore_cachelib.so
```

The MatrixCache memory and admission policies still run in Rust. The SSD
tier writes and reads encoded MatrixCache blocks through the native Navy
engine. Navy requires Linux and an SSD budget of at least 32 MiB. The
slab-block cache is ephemeral and starts with a fresh file. Use
`TS_BLOCK_CACHE_MATRIXCACHE_SSD_BACKEND=rocksdb` to select RocksDB explicitly.
Set `TS_BLOCK_CACHE_SSD_BYTES=0` for a MatrixCache configuration that does not
need a native SSD bridge.

Set `TS_BLOCK_CACHE_NAVY_FILL_BATCH_SIZE=32` to queue slab-read fills and
submit up to 32 at a time through the native Navy bridge. This requires a
bridge built with batch support. The queue is bounded and falls back to
synchronous writes when full. A read can miss before its pending fill is
drained and will read the slab as usual. Omit the setting or use `0` for
synchronous fills.

Set `TS_BLOCK_CACHE_NAVY_ADMISSION=eviction` to admit records to Navy as
MatrixCache evicts them from DRAM. This requires a nonzero memory budget and
a Navy fill batch size of zero. It applies to both ephemeral and recoverable
Navy caches. Select `write-through` to admit fills to Navy immediately.
With admission unset, the data server selects `eviction-batched` for a
temporary MatrixCache Navy cache with a DRAM budget of at least one Navy
region, no PMEM tier,
no fill batching, and a bridge that supports native batch writes. Other
configurations use `write-through` by default.

Use `TS_BLOCK_CACHE_NAVY_ADMISSION=eviction-batched` to stage evictions
before submitting native writes. The staging buffer holds up to 32
records and 256 KiB of keys and payload storage. Reads can use staged
records immediately. Recoverable caches drain the buffer before publishing
their clean-shutdown marker. This mode requires native batch writes.

### Keep the Navy cache across a clean restart

Build the Linux data server with `--features navy-recovery` and rebuild the
native bridge with the Navy persistence entry point. Set
`TS_BLOCK_CACHE_NAVY_RECOVERY_ENABLED=true` and give `TS_BLOCK_CACHE_DIR` a
dedicated local directory for this BlockStore. Keep both directories across
restarts. Recovery requires locally served slabs and a single BlockStore
root, so it is unavailable with shared served roots or `TS_SERVER_RAFT=true`.

SIGTERM and SIGINT stop new HTTP accepts and drain the cache before publishing
its clean-stop marker. The next process reuses validated entries for sealed
slabs. If the process is killed before publishing the marker or validation
fails, the next process starts with a cold cache and reads from the durable
slabs. Use the `disk_hits` and `fills` samples in
`temporalstore_block_cache_operations_total` to verify reuse.

For a small Navy device, `TS_BLOCK_CACHE_NAVY_INDEX_BUCKETS=4096` reduces
the sparse index metadata written at shutdown and read on reopen. Choose
a power of two from 4096 to 65536. The native default is 65536. Benchmark
your workload before reducing the bucket count on a heavily populated
device. Keep the setting fixed across restarts because it changes the
native index layout. To change it, stop the service and choose a new
dedicated cache directory.

Both MatrixCache Navy and direct CacheLib with an SSD tier accept
`TS_BLOCK_CACHE_NAVY_IO_ALIGNMENT=512`, `1024`, `2048` or `4096`.
Set `TS_BLOCK_CACHE_NAVY_REINSERTION_HITS=2` on a MatrixCache Navy
cache to keep frequently hit SSD entries eligible for reinsertion when their
region is reclaimed. The threshold accepts 0 through 255 and defaults to 0
(disabled). A nonzero threshold requires a bridge exporting
`ts_navy_v1_open_reinsertion`. Reinsertion can trade additional SSD traffic for
fewer misses. Clean Navy recovery preserves the index hit counts, and Navy
uses the configured threshold after reopening the cache.

Set `TS_BLOCK_CACHE_NAVY_DIRECT_FLUSH=true` to let MatrixCache's Navy
backend write directly from its aligned region buffer on flush.
With an updated bridge, set `TS_BLOCK_CACHE_NAVY_REGION_BYTES` to
`1048576`, `2097152` or `4194304` to use 1, 2 or 4 MiB regions. The
default is 4 MiB. A smaller region reduces the bytes written when it is
partially filled and lowers the maximum entry size. Changing the region
size of a recoverable cache starts it cold.
The default is 4096. Smaller I/O blocks can reduce device reads for small
cache records. They require a rebuilt bridge and a successful direct I/O
probe in the cache directory. For recoverable MatrixCache Navy, use a new
dedicated cache directory when changing the persisted layout.

Set `TS_BLOCK_CACHE_MATRIXCACHE_BATCH_READS=true` to batch physical
MatrixCache lookups for context vector projections in windows of up to 32.
The default uses point reads. In recoverable Navy mode, the option batches
keys restored from a clean checkpoint and uses point I/O for keys written
since startup. Benchmark the expected workload on your storage before
enabling the option.

Set `TS_BLOCK_CACHE_MATRIXCACHE_READ_BATCH_SIZE` to a value from 2 through
32 to tune the number of positions processed together by the MatrixCache
slab read path. The default is 32.

Set `TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB=true` to enable slab-backed
MatrixCache DRAM. Add workload-specific slot sizes with
`TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_EXTRA_CLASSES=4096,8192`.
Sizes are in bytes, must be multiples of eight, and must be between
64 bytes and 4 MiB. An allocation uses the smallest configured slot
that fits the full cached record, including its header.

With slab-backed DRAM enabled, set
`TS_BLOCK_CACHE_MATRIXCACHE_DRAM_SLAB_REBALANCE=true` to try moving slabs
between size classes under allocation pressure. A donor class must have a
slab's worth of free slots and retain at least one slab after the move.
The optional worker sweeps up to 128 entries every 100 ms. It skips pinned
entries and waits for outstanding byte views to release detached slots.
It is off by default.

Set `TS_BLOCK_CACHE_MATRIXCACHE_OWNED_POINT_READS=true` to let MatrixCache
return owning byte views for point reads. With an updated Navy bridge,
nonpromoting SSD hits can return a slice of the verified native buffer.
Slab-backed DRAM already selects owning point reads. Older bridges use the
existing shared read path.

With batch reads enabled, set
`TS_BLOCK_CACHE_MATRIXCACHE_OWNED_BATCH_READS=true` to use owning batch
views. An updated Navy bridge can transfer verified buffers for
nonpromoting SSD hits. Slab-backed DRAM already selects owning point and
batch reads. When SSD hits are promoted synchronously into a DRAM slab,
MatrixCache can copy directly from the verified Navy buffer into the slab.

## Measure reads

Set `TS_BLOCK_CACHE_NAVY_SSD_PROMOTION=false` to serve MatrixCache Navy
hits without admitting those records back into DRAM. This can reduce
demotion writes and increase repeated SSD reads. Promotion is on by default.
With promotion enabled, set `TS_BLOCK_CACHE_NAVY_SSD_PROMOTION_MIN_HITS=2`
to wait for at least two recorded cache hits before promotion. Hits from
any tier count. The default is one.

Set `TS_BLOCK_CACHE_NAVY_COMPACT_KEYS=true` to use compact native slab keys
on new MatrixCache Navy devices. When a recoverable device reopens after a
clean shutdown, it uses the key format recorded in its shutdown marker.

Run the benchmark on a filesystem that supports Navy's direct I/O. Set `TMPDIR` to control where it places its slabs and cache files.

```sh
cargo test --release -p temporalstore-rust --lib block_cache_backend_throughput \
  -- --ignored --nocapture
```

The benchmark uses the same 100,000 reads and verifies payloads through TemporalStore's slab read path in every arm. It reports throughput, p50 and p99 latency, slab reads, cache hits, disk-tier hits, and writes. The built-in disk tier can serve queued blocks from memory, so its disk-tier hits include those hits. With `TS_BLOCK_CACHE_CACHELIB_LIBRARY` unset, the benchmark runs the baseline arms.

Set `TS_BLOCK_CACHE_BENCHMARK_GROUP_SIZE=8` with
`TS_BLOCK_CACHE_MATRIXCACHE_BATCH_READS=true` to measure grouped reads
through the MatrixCache projection path. Group sizes from 1 to 32 are
supported. The benchmark reports group completion latency for each backend.
