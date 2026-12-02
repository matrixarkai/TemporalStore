// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

#include <cachelib/allocator/nvmcache/NavySetup.h>

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <cstdio>
#include <exception>

namespace {
namespace navy = facebook::cachelib::navy;

facebook::cachelib::HashedKey keyOf(const char* key, size_t size) {
  return facebook::cachelib::HashedKey{folly::StringPiece{key, size}};
}

// Stable bridge results, independent of the upstream enum representation.
int result(navy::Status status) noexcept {
  switch (status) {
    case navy::Status::Ok: return 0;
    case navy::Status::NotFound: return 1;
    case navy::Status::Rejected:
    case navy::Status::Retry: return 2;
    case navy::Status::ChecksumError: return 3;
    default: return -1;
  }
}
}  // namespace

extern "C" {

navy::AbstractCache* ts_navy_v1_open(const char* file, uint64_t bytes,
                                     bool fresh, char* error,
                                     size_t error_size) noexcept {
  try {
    if (bytes < (32ULL << 20)) {
      throw std::invalid_argument("Navy SSD capacity must be at least 32 MiB");
    }
    navy::NavyConfig config;
    config.setDeviceMetadataSize(std::max<uint64_t>(8ULL << 20, bytes / 20));
    config.setBlockSize(4096);
    config.setSimpleFile(file, bytes, fresh);
    config.blockCache().setRegionSize(4 << 20);
    return facebook::cachelib::createNavyCache(
        config, {}, {}, fresh, nullptr, false).release();
  } catch (const std::exception& e) {
    std::snprintf(error, error_size, "%s", e.what());
  } catch (...) {
    std::snprintf(error, error_size, "unknown Navy exception");
  }
  return nullptr;
}

void ts_navy_v1_close(navy::AbstractCache* cache) noexcept { delete cache; }

int ts_navy_v1_put(navy::AbstractCache* cache, const char* key,
                   size_t key_size, const uint8_t* bytes, size_t size) noexcept {
  try {
    return result(cache->insert(keyOf(key, key_size), navy::BufferView{size, bytes}));
  } catch (...) {
    return -1;
  }
}

int ts_navy_v1_get(navy::AbstractCache* cache, const char* key, size_t key_size,
                   void* context, void (*copy)(void*, const uint8_t*, size_t)) noexcept {
  try {
    auto hashed = keyOf(key, key_size);
    if (!cache->couldExist(hashed)) {
      return 1;
    }
    navy::Buffer bytes;
    uint32_t accessed = 0;
    const auto status = cache->lookup(hashed, bytes, accessed);
    if (status == navy::Status::Ok) {
      copy(context, bytes.data(), bytes.size());
    }
    return result(status);
  } catch (...) {
    return -1;
  }
}

int ts_navy_v1_remove(navy::AbstractCache* cache, const char* key,
                      size_t key_size) noexcept {
  try {
    return result(cache->remove(keyOf(key, key_size)));
  } catch (...) {
    return -1;
  }
}

int ts_navy_v1_reset(navy::AbstractCache* cache) noexcept {
  try {
    cache->reset();
    return 0;
  } catch (...) {
    return -1;
  }
}

int ts_navy_v1_flush(navy::AbstractCache* cache) noexcept {
  try {
    cache->flush();
    return 0;
  } catch (...) {
    return -1;
  }
}

}  // extern "C"
