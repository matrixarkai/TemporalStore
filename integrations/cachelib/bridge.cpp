// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

#include <cachelib/allocator/CacheAllocator.h>

#include <algorithm>
#include <bit>
#include <cstdio>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <stdexcept>

namespace {
using Allocator = facebook::cachelib::LruAllocator;
using Key = Allocator::Item::Key;

struct Cache {
  Allocator allocator;
  facebook::cachelib::PoolId pool;

  explicit Cache(const Allocator::Config& config)
      : allocator(config),
        pool(allocator.addPool("blocks",
                               allocator.getCacheMemoryStats().ramCacheSize)) {}
};
}  // namespace

extern "C" {

Cache* ts_cachelib_v1_open_aligned(size_t memory, size_t disk, const char* file,
                                  uint32_t alignment, char* error,
                                  size_t error_size) noexcept {
  try {
    Allocator::Config config;
    config.setCacheSize(memory);
    // Size the index for approximately one entry per 4 KiB block.
    config.setAccessConfig(std::max<size_t>(1024, memory / 4096));
    if (disk != 0) {
      Allocator::NvmCacheConfig nvm;
      if (!std::has_single_bit(alignment) || alignment < 512 || alignment > 4096) {
        throw std::invalid_argument("Invalid Navy I/O alignment");
      }
      nvm.navyConfig.setBlockSize(alignment);
      nvm.navyConfig.setSimpleFile(file, disk, true);
      nvm.navyConfig.blockCache().setRegionSize(4 << 20);
      config.enableNvmCache(nvm);
    }
    return new Cache(config);
  } catch (const std::exception& e) {
    std::snprintf(error, error_size, "%s", e.what());
  } catch (...) {
    std::snprintf(error, error_size, "unknown CacheLib exception");
  }
  return nullptr;
}

Cache* ts_cachelib_v1_open(size_t memory, size_t disk, const char* file,
                          char* error, size_t error_size) noexcept {
  return ts_cachelib_v1_open_aligned(memory, disk, file, 4096, error,
                                   error_size);
}

void ts_cachelib_v1_close(Cache* cache) noexcept { delete cache; }

bool ts_cachelib_v1_flush_nvm(Cache* cache) noexcept {
  try {
    cache->allocator.flushNvmCache();
    return true;
  } catch (...) {
    return false;
  }
}

int ts_cachelib_v1_get(Cache* cache, const char* key, size_t key_size,
                       void* context,
                       void (*copy)(void*, const void*, size_t)) noexcept {
  try {
    auto item = cache->allocator.find(Key{key, key_size});
    if (!item) {
      return 0;
    }
    copy(context, item->getMemory(), item->getSize());
    return item.wentToNvm() ? 2 : 1;
  } catch (...) {
    return 0;
  }
}

bool ts_cachelib_v1_contains(Cache* cache, const char* key,
                            size_t key_size) noexcept {
  try {
    const Key cache_key{key, key_size};
    switch (cache->allocator.existFast(cache_key)) {
      case facebook::cachelib::StorageMedium::DRAM:
        return true;
      case facebook::cachelib::StorageMedium::NONE:
        return false;
      case facebook::cachelib::StorageMedium::NVM: {
        auto entries = cache->allocator.inspectCache(cache_key);
        return bool(entries.first) || bool(entries.second);
      }
    }
    return false;
  } catch (...) {
    return false;
  }
}

void ts_cachelib_v1_put(Cache* cache, const char* key, size_t key_size,
                       const void* value, size_t size) noexcept {
  if (size > std::numeric_limits<uint32_t>::max()) {
    return;
  }
  try {
    auto item = cache->allocator.allocate(cache->pool, Key{key, key_size},
                                          static_cast<uint32_t>(size));
    if (item) {
      std::memcpy(item->getMemory(), value, size);
      cache->allocator.insertOrReplace(item);
    }
  } catch (...) {
    // A cache allocation failure leaves the slab as the source of truth.
  }
}

void ts_cachelib_v1_remove(Cache* cache, const char* key,
                          size_t key_size) noexcept {
  try {
    cache->allocator.remove(Key{key, key_size});
  } catch (...) {
    // The slab reader validates cached records before using their contents.
  }
}

size_t ts_cachelib_v1_memory_used(Cache* cache) noexcept {
  try {
    auto stats = cache->allocator.getPoolStats(cache->pool);
    return stats.poolSize - std::min<uint64_t>(stats.poolSize, stats.freeMemoryBytes());
  } catch (...) {
    return 0;
  }
}

uint64_t ts_cachelib_v1_device_writes(Cache* cache) noexcept {
  try {
    auto stats = cache->allocator.getGlobalCacheStats();
    return stats.numNvmPuts - std::min(stats.numNvmPuts, stats.numNvmPutErrs);
  } catch (...) {
    return 0;
  }
}

bool ts_cachelib_v1_device_bytes(Cache* cache, double* read,
                                 double* written) noexcept {
  try {
    const auto stats = cache->allocator.getNvmCacheStatsMap();
    const auto& rates = stats.getRates();
    const auto reads = rates.find("navy_device_bytes_read");
    const auto writes = rates.find("navy_device_bytes_written");
    if (reads == rates.end() || writes == rates.end()) {
      return false;
    }
    *read = reads->second;
    *written = writes->second;
    return true;
  } catch (...) {
    return false;
  }
}

}  // extern "C"
