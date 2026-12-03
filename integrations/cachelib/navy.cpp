// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

#include <cachelib/allocator/nvmcache/NavySetup.h>

#include <algorithm>
#include <bit>
#include <charconv>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <cstdio>
#include <exception>
#include <future>
#include <vector>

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

navy::AbstractCache* ts_navy_v1_open_aligned(const char* file, uint64_t bytes,
                                             bool fresh, uint32_t alignment,
                                             char* error, size_t error_size) noexcept {
  try {
    if (bytes < (32ULL << 20)) {
      throw std::invalid_argument("Navy SSD capacity must be at least 32 MiB");
    }
    navy::NavyConfig config;
    config.setDeviceMetadataSize(std::max<uint64_t>(8ULL << 20, bytes / 20));
    if (!std::has_single_bit(alignment) || alignment < 512 || alignment > 4096) {
      throw std::invalid_argument("Invalid Navy I/O alignment");
    }
    config.setBlockSize(alignment);
    config.setSimpleFile(file, bytes, fresh);
    config.blockCache().setRegionSize(4 << 20);
    if (const char* value = std::getenv("TS_BLOCK_CACHE_NAVY_INDEX_BUCKETS")) {
      const std::string_view setting(value);
      uint32_t buckets = 0;
      const auto end = setting.data() + setting.size();
      const auto parsed = std::from_chars(setting.data(), end, buckets);
      if (parsed.ec != std::errc{} || parsed.ptr != end ||
          !std::has_single_bit(buckets) || buckets < 4096 || buckets > 65536) {
        throw std::invalid_argument(
            "TS_BLOCK_CACHE_NAVY_INDEX_BUCKETS must be a power of two from 4096 to 65536");
      }
      config.blockCache().enableSparseMapIndex(buckets, std::max(8u, buckets / 1024));
    }
    return facebook::cachelib::createNavyCache(
        config, {}, {}, fresh, nullptr, false).release();
  } catch (const std::exception& e) {
    std::snprintf(error, error_size, "%s", e.what());
  } catch (...) {
    std::snprintf(error, error_size, "unknown Navy exception");
  }
  return nullptr;
}

navy::AbstractCache* ts_navy_v1_open(const char* file, uint64_t bytes,
                                     bool fresh, char* error,
                                     size_t error_size) noexcept {
  return ts_navy_v1_open_aligned(file, bytes, fresh, 4096, error, error_size);
}

void ts_navy_v1_close(navy::AbstractCache* cache) noexcept { delete cache; }

bool ts_navy_v1_device_bytes(navy::AbstractCache* cache, double* read,
                              double* written) noexcept {
  try {
    double read_bytes = -1;
    double written_bytes = -1;
    cache->getCounters(navy::CounterVisitor{[&](folly::StringPiece name,
                                                 double value) {
      if (name == "navy_device_bytes_read") {
        read_bytes = value;
      } else if (name == "navy_device_bytes_written") {
        written_bytes = value;
      }
    }});
    if (read_bytes < 0 || written_bytes < 0) {
      return false;
    }
    *read = read_bytes;
    *written = written_bytes;
    return true;
  } catch (...) {
    return false;
  }
}

int ts_navy_v1_put(navy::AbstractCache* cache, const char* key,
                   size_t key_size, const uint8_t* bytes, size_t size) noexcept {
  try {
    return result(cache->insert(keyOf(key, key_size), navy::BufferView{size, bytes}));
  } catch (...) {
    return -1;
  }
}

struct NavyWrite {
  const char* key;
  size_t key_size;
  const uint8_t* value;
  size_t size;
};

// A bounded window of distinct keys. Wait for every accepted write before
// returning, including when another write in the window fails admission.
int ts_navy_v1_put_batch(navy::AbstractCache* cache, const NavyWrite* writes,
                         size_t count) noexcept {
  std::vector<int> results;
  std::mutex mutex;
  std::condition_variable completed;
  size_t accepted = 0;
  size_t finished = 0;
  int outcome = 0;
  try {
    results.resize(count);
    for (size_t index = 0; index < count; ++index) {
      const auto& write = writes[index];
      const auto status = cache->insertAsync(
          keyOf(write.key, write.key_size), navy::BufferView{write.size, write.value},
          [&mutex, &results, &finished, &completed, index](
              navy::Status status, facebook::cachelib::HashedKey) {
            std::lock_guard lock(mutex);
            results[index] = result(status);
            ++finished;
            completed.notify_one();
          });
      if (status != navy::Status::Ok) {
        outcome = result(status);
        break;
      }
      ++accepted;
    }
  } catch (...) {
    outcome = -1;
  }
  // Only accepted writes invoke the callback. Keep their borrowed inputs alive
  // until every callback completes, including after a submission failure.
  std::unique_lock lock(mutex);
  completed.wait(lock, [&] { return finished == accepted; });
  for (size_t index = 0; index < accepted && outcome == 0; ++index) {
    outcome = results[index];
  }
  return outcome;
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

struct NavyRead {
  const char* key;
  size_t key_size;
};

int ts_navy_v1_get_batch(navy::AbstractCache* cache, const NavyRead* reads,
                        size_t count, void* context,
                        void (*copy)(void*, size_t, const uint8_t*, size_t)) noexcept {
  using ReadResult = std::pair<navy::Status, navy::Buffer>;
  std::vector<std::future<ReadResult>> pending;
  int outcome = 0;
  try {
    pending.reserve(count);
    for (size_t index = 0; index < count; ++index) {
      auto key = std::make_shared<std::string>(reads[index].key, reads[index].key_size);
      auto hashed = keyOf(key->data(), key->size());
      auto completion = std::make_shared<std::promise<ReadResult>>();
      auto ready = completion->get_future();
      if (!cache->couldExist(hashed)) {
        completion->set_value(ReadResult{navy::Status::NotFound, navy::Buffer{}});
      } else {
        // Navy retains hashed's view until the job is done.
        cache->lookupAsync(hashed,
            [key, completion](navy::Status status, facebook::cachelib::HashedKey,
                              navy::Buffer bytes, uint32_t) mutable {
              completion->set_value({status, std::move(bytes)});
            });
      }
      pending.push_back(std::move(ready));
    }
  } catch (...) {
    outcome = -1;
  }
  for (size_t index = 0; index < pending.size(); ++index) {
    try {
      auto [status, bytes] = pending[index].get();
      if (status == navy::Status::Ok) {
        copy(context, index, bytes.data(), bytes.size());
      } else if (status != navy::Status::NotFound && outcome == 0) {
        outcome = result(status);
      }
    } catch (...) {
      outcome = -1;
    }
  }
  return outcome;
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

int ts_navy_v1_persist(navy::AbstractCache* cache) noexcept {
  try {
    cache->flush();
    cache->persist();
    return 0;
  } catch (...) {
    return -1;
  }
}

}  // extern "C"
