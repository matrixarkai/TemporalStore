// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

#include <cachelib/allocator/nvmcache/NavySetup.h>

#include <algorithm>
#include <atomic>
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
#include <memory>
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

navy::AbstractCache* ts_navy_v1_open_reinsertion(
    const char* file, uint64_t bytes, bool fresh, uint32_t alignment,
    uint32_t regionSize, uint8_t hitsThreshold, char* error, size_t error_size) noexcept {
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
    if (regionSize != (1 << 20) && regionSize != (2 << 20) && regionSize != (4 << 20)) {
      throw std::invalid_argument("Invalid Navy region size");
    }
    config.blockCache().setRegionSize(regionSize);
    if (hitsThreshold != 0) {
      if (!fresh) {
        throw std::invalid_argument("Navy hit-based reinsertion requires a fresh cache");
      }
      config.blockCache().enableHitsBasedReinsertion(hitsThreshold);
    }
    if (const char* value = std::getenv("TS_BLOCK_CACHE_NAVY_DIRECT_FLUSH")) {
      const std::string_view setting(value);
      config.blockCache().setDirectFlush(setting == "true" || setting == "1");
    }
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

navy::AbstractCache* ts_navy_v1_open_layout(
    const char* file, uint64_t bytes, bool fresh, uint32_t alignment,
    uint32_t regionSize, char* error, size_t error_size) noexcept {
  return ts_navy_v1_open_reinsertion(
      file, bytes, fresh, alignment, regionSize, 0, error, error_size);
}

navy::AbstractCache* ts_navy_v1_open_aligned(const char* file, uint64_t bytes,
                                             bool fresh, uint32_t alignment,
                                             char* error, size_t error_size) noexcept {
  return ts_navy_v1_open_layout(file, bytes, fresh, alignment, 4 << 20, error, error_size);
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

struct NavyOwnedValue {
  void* owner;
  const uint8_t* data;
  size_t size;
};

int ts_navy_v1_get_owned(navy::AbstractCache* cache, const char* key,
                         size_t key_size, NavyOwnedValue* output) noexcept {
  *output = {};
  try {
    const auto hashed = keyOf(key, key_size);
    if (!cache->couldExist(hashed)) {
      return 1;
    }
    navy::Buffer bytes;
    uint32_t accessed = 0;
    const auto status = cache->lookup(hashed, bytes, accessed);
    if (status != navy::Status::Ok) {
      return result(status);
    }
    auto owner = std::make_unique<navy::Buffer>(std::move(bytes));
    output->data = owner->data();
    output->size = owner->size();
    output->owner = owner.release();
    return 0;
  } catch (...) {
    return -1;
  }
}

void ts_navy_v1_release_owned(void* owner) noexcept {
  delete static_cast<navy::Buffer*>(owner);
}

struct NavyRead {
  const char* key;
  size_t key_size;
};

static int readNavyBatch(navy::AbstractCache* cache, const NavyRead* reads,
                         size_t count, void* context,
                         void (*copy)(void*, size_t, const uint8_t*, size_t),
                         NavyOwnedValue* owned) noexcept {
  if (count == 0) {
    return 0;
  }
  struct ReadResult {
    navy::Status status{navy::Status::NotFound};
    navy::Buffer bytes;
    std::atomic_flag claimed{};
  };
  struct Batch {
    std::string keys;
    std::unique_ptr<ReadResult[]> results;
    // The initial count keeps the batch open while submissions are in progress.
    std::atomic<size_t> remaining{1};

    void complete(size_t index, navy::Status status, navy::Buffer bytes) {
      auto& entry = results[index];
      if (entry.claimed.test_and_set(std::memory_order_relaxed)) {
        return;
      }
      entry.status = status;
      entry.bytes = std::move(bytes);
      finish();
    }

    void finish() {
      // The release chain publishes every completed slot to the waiting caller.
      if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        remaining.notify_one();
      }
    }

    void wait() {
      for (auto pending = remaining.load(std::memory_order_acquire); pending != 0;
           pending = remaining.load(std::memory_order_acquire)) {
        remaining.wait(pending, std::memory_order_acquire);
      }
    }
  };
  std::shared_ptr<Batch> batch;
  size_t first = 0;
  int outcome = 0;
  try {
    while (first < count && !cache->couldExist(keyOf(reads[first].key, reads[first].key_size))) {
      ++first;
    }
    if (first == count) {
      return 0;
    }
    batch = std::make_shared<Batch>();
    batch->results = std::make_unique<ReadResult[]>(count);
    size_t total_key_bytes = 0;
    for (size_t index = first; index < count; ++index) {
      if (reads[index].key_size > batch->keys.max_size() - total_key_bytes) {
        return -1;
      }
      total_key_bytes += reads[index].key_size;
    }
    batch->keys.reserve(total_key_bytes);
    for (size_t index = first; index < count; ++index) {
      batch->keys.append(reads[index].key, reads[index].key_size);
    }
    size_t offset = 0;
    for (size_t index = first; index < count; ++index) {
      const auto size = reads[index].key_size;
      const auto hashed = keyOf(batch->keys.data() + offset, size);
      offset += size;
      if (index != first && !cache->couldExist(hashed)) {
        continue;
      }
      batch->remaining.fetch_add(1, std::memory_order_relaxed);
      try {
        // The callback owns the batch and keeps Navy's view of the key alive.
        cache->lookupAsync(hashed,
            [batch, index](navy::Status status, facebook::cachelib::HashedKey,
                           navy::Buffer bytes, uint32_t) {
              batch->complete(index, status, std::move(bytes));
            });
      } catch (...) {
        batch->complete(index, navy::Status::NotFound, navy::Buffer{});
        throw;
      }
    }
  } catch (...) {
    outcome = -1;
  }
  if (!batch || !batch->results) {
    return outcome;
  }
  batch->finish();
  batch->wait();
  for (size_t index = first; index < count; ++index) {
    try {
      auto& entry = batch->results[index];
      const auto status = entry.status;
      const auto& bytes = entry.bytes;
      if (status == navy::Status::Ok) {
        if (owned) {
          auto buffer = std::make_unique<navy::Buffer>(std::move(entry.bytes));
          owned[index] = {buffer.get(), buffer->data(), buffer->size()};
          buffer.release();
        } else {
          copy(context, index, bytes.data(), bytes.size());
        }
      } else if (status != navy::Status::NotFound && outcome == 0) {
        outcome = result(status);
      }
    } catch (...) {
      outcome = -1;
    }
  }
  return outcome;
}

int ts_navy_v1_get_batch(navy::AbstractCache* cache, const NavyRead* reads,
                        size_t count, void* context,
                        void (*copy)(void*, size_t, const uint8_t*, size_t)) noexcept {
  return readNavyBatch(cache, reads, count, context, copy, nullptr);
}

// Every populated output transfers ownership to the caller, including
// successful entries returned alongside a nonzero batch status.
int ts_navy_v1_get_batch_owned(navy::AbstractCache* cache, const NavyRead* reads,
                              size_t count, NavyOwnedValue* output) noexcept {
  std::fill_n(output, count, NavyOwnedValue{});
  return readNavyBatch(cache, reads, count, nullptr, nullptr, output);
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
    // Return buffers for partially filled regions before the allocator
    // forgets which regions own them.
    cache->flush();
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
