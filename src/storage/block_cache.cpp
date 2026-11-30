#include "nexuskv/storage/block_cache.h"

#include <algorithm>
#include <list>
#include <mutex>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace nexuskv {
namespace {

// 无符号乘法按模运算溢出是哈希算法的一部分，不依赖平台端序或对象布局。
std::uint64_t Mix64(std::uint64_t value) noexcept {
  value += 0x9e3779b97f4a7c15ULL;
  value = (value ^ (value >> 30U)) * 0xbf58476d1ce4e5b9ULL;
  value = (value ^ (value >> 27U)) * 0x94d049bb133111ebULL;
  return value ^ (value >> 31U);
}

}  // 匿名命名空间

std::size_t BlockCacheKeyHash::operator()(const BlockCacheKey& key) const noexcept {
  const std::uint64_t mixed = Mix64(Mix64(key.cache_id) ^ key.block_offset);
  return static_cast<std::size_t>(mixed);
}

struct ShardedLruCache::Shard {
  struct Entry {
    BlockCacheKey key;
    std::shared_ptr<const std::string> block;
    std::size_t charge;
  };

  explicit Shard(std::size_t capacity) : capacity_bytes(capacity) {}

  mutable std::mutex mutex;
  const std::size_t capacity_bytes;
  // 头部为最近使用项，尾部为最久未使用项；splice 不使链表迭代器失效。
  std::list<Entry> lru;
  std::unordered_map<BlockCacheKey, std::list<Entry>::iterator, BlockCacheKeyHash>
      entries;
  std::size_t usage_bytes = 0;
  std::uint64_t hits = 0;
  std::uint64_t misses = 0;
  std::uint64_t evictions = 0;
};

ShardedLruCache::ShardedLruCache(std::size_t capacity_bytes,
                               std::size_t num_shards)
    : capacity_bytes_(capacity_bytes) {
  if (num_shards == 0U) {
    throw std::invalid_argument("块缓存分片数必须大于零");
  }
  // 等价于 (capacity_bytes + num_shards - 1) / num_shards，避免加法溢出。
  const std::size_t shard_capacity =
      capacity_bytes / num_shards + (capacity_bytes % num_shards != 0U ? 1U : 0U);
  shards_.reserve(num_shards);
  for (std::size_t i = 0; i < num_shards; ++i) {
    shards_.push_back(std::make_unique<Shard>(shard_capacity));
  }
}

ShardedLruCache::~ShardedLruCache() = default;

std::uint64_t ShardedLruCache::NewId() noexcept {
  // 仅需要身份唯一性，不承担其他对象的发布，因此使用 relaxed 顺序。
  return next_id_.fetch_add(1U, std::memory_order_relaxed);
}

ShardedLruCache::Shard& ShardedLruCache::FindShard(
    const BlockCacheKey& key) const noexcept {
  return *shards_[BlockCacheKeyHash{}(key) % shards_.size()];
}

std::shared_ptr<const std::string> ShardedLruCache::Lookup(
    std::uint64_t cache_id, std::uint64_t block_offset) {
  const BlockCacheKey key{cache_id, block_offset};
  Shard& shard = FindShard(key);
  std::lock_guard<std::mutex> lock(shard.mutex);
  const auto found = shard.entries.find(key);
  if (found == shard.entries.end()) {
    ++shard.misses;
    return nullptr;
  }
  ++shard.hits;
  shard.lru.splice(shard.lru.begin(), shard.lru, found->second);
  return found->second->block;
}

void ShardedLruCache::Insert(std::uint64_t cache_id, std::uint64_t block_offset,
                            std::shared_ptr<const std::string> block,
                            std::size_t charge) {
  if (!block) {
    return;
  }
  const BlockCacheKey key{cache_id, block_offset};
  Shard& shard = FindShard(key);
  const std::size_t effective_charge =
      charge == 0U ? std::max<std::size_t>(block->size(), 1U) : charge;
  // 容量在构造后只读，提前拒绝超大块不会触及分片的热点顺序或统计。
  if (shard.capacity_bytes == 0U || effective_charge > shard.capacity_bytes) {
    return;
  }
  std::lock_guard<std::mutex> lock(shard.mutex);
  const auto found = shard.entries.find(key);
  if (found != shard.entries.end()) {
    shard.usage_bytes -= found->second->charge;
    found->second->block = std::move(block);
    found->second->charge = effective_charge;
    shard.lru.splice(shard.lru.begin(), shard.lru, found->second);
  } else {
    shard.lru.push_front({key, std::move(block), effective_charge});
    try {
      shard.entries.emplace(key, shard.lru.begin());
    } catch (...) {
      // 哈希表分配失败时撤销新链表节点，维持索引与用量的一致性。
      shard.lru.pop_front();
      throw;
    }
  }
  // 此时 usage 尚未计入新权重；先腾出空间再加回，避免 size_t 临时加法溢出。
  // 新项已经位于头部且权重不超过配额，因此只会淘汰其他最久未使用项。
  while (shard.usage_bytes > shard.capacity_bytes - effective_charge) {
    const auto& victim = shard.lru.back();
    shard.usage_bytes -= victim.charge;
    shard.entries.erase(victim.key);
    shard.lru.pop_back();
    ++shard.evictions;
  }
  shard.usage_bytes += effective_charge;
}

void ShardedLruCache::Erase(std::uint64_t cache_id, std::uint64_t block_offset) {
  const BlockCacheKey key{cache_id, block_offset};
  Shard& shard = FindShard(key);
  std::lock_guard<std::mutex> lock(shard.mutex);
  const auto found = shard.entries.find(key);
  if (found != shard.entries.end()) {
    shard.usage_bytes -= found->second->charge;
    shard.lru.erase(found->second);
    shard.entries.erase(found);
  }
}

void ShardedLruCache::Clear() {
  for (const auto& shard : shards_) {
    std::lock_guard<std::mutex> lock(shard->mutex);
    shard->entries.clear();
    shard->lru.clear();
    shard->usage_bytes = 0U;
  }
}

BlockCacheStats ShardedLruCache::GetStats() const {
  BlockCacheStats stats;
  stats.capacity_bytes = capacity_bytes_;
  for (const auto& shard : shards_) {
    std::lock_guard<std::mutex> lock(shard->mutex);
    stats.hits += shard->hits;
    stats.misses += shard->misses;
    stats.evictions += shard->evictions;
    stats.usage_bytes += shard->usage_bytes;
    stats.entry_count += shard->entries.size();
  }
  return stats;
}

std::size_t ShardedLruCache::NumShards() const noexcept { return shards_.size(); }

}  // 命名空间 nexuskv
