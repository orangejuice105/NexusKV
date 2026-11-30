// 分片 LRU 保存经过校验的不可变数据块，读线程通过共享引用独立持有块内容。
#ifndef NEXUSKV_STORAGE_BLOCK_CACHE_H_
#define NEXUSKV_STORAGE_BLOCK_CACHE_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace nexuskv {

// 文件身份和块偏移共同组成缓存键，避免不同 SSTable 的相同偏移互相覆盖。
struct BlockCacheKey {
  std::uint64_t cache_id = 0;
  std::uint64_t block_offset = 0;

  bool operator==(const BlockCacheKey& other) const noexcept {
    return cache_id == other.cache_id && block_offset == other.block_offset;
  }
};

// 先混合文件身份，再与块偏移组合并打散，兼顾分片选择与哈希表分布。
struct BlockCacheKeyHash {
  std::size_t operator()(const BlockCacheKey& key) const noexcept;
};

struct BlockCacheStats {
  std::uint64_t hits = 0;
  std::uint64_t misses = 0;
  // 仅统计容量不足引起的淘汰，显式 Erase/Clear 不计入。
  std::uint64_t evictions = 0;
  // 用量按条目权重累计，不含外部引用和容器自身的内存开销。
  std::size_t usage_bytes = 0;
  // 用户配置的总容量；分片向上取整后的总配额最多额外增加分片数减一字节。
  std::size_t capacity_bytes = 0;
  std::size_t entry_count = 0;

  double HitRate() const noexcept {
    return hits + misses == 0U
               ? 0.0
               : static_cast<double>(hits) / static_cast<double>(hits + misses);
  }
};

// 默认采用 16 个独立分片；所有公开操作均可并发调用，析构前须结束调用。
// 每片在同一把锁内维护哈希索引、最近使用顺序、用量及统计，避免状态撕裂。
// 淘汰只释放缓存持有的引用，已返回给查询或迭代器的 shared_ptr 仍然有效。
class ShardedLruCache {
 public:
  // 分片数为零时抛出 invalid_argument；容量为零时仅记录查询未命中。
  explicit ShardedLruCache(std::size_t capacity_bytes,
                           std::size_t num_shards = 16U);
  ~ShardedLruCache();
  ShardedLruCache(const ShardedLruCache&) = delete;
  ShardedLruCache& operator=(const ShardedLruCache&) = delete;
  ShardedLruCache(ShardedLruCache&&) = delete;
  ShardedLruCache& operator=(ShardedLruCache&&) = delete;

  // 同一缓存实例内原子分配文件身份，从 1 开始；Clear 不重置身份序列。
  std::uint64_t NewId() noexcept;
  // 命中时移至最近使用端，并在锁内复制共享引用；未命中返回空指针。
  std::shared_ptr<const std::string> Lookup(std::uint64_t cache_id,
                                          std::uint64_t block_offset);
  // 默认按正文长度计费，空正文至少占一字节；自定义 charge 可以覆盖该权重。
  // 空指针和超过单片容量的块直接跳过，已有热点与原值均不受影响。
  void Insert(std::uint64_t cache_id, std::uint64_t block_offset,
              std::shared_ptr<const std::string> block, std::size_t charge = 0U);
  void Erase(std::uint64_t cache_id, std::uint64_t block_offset);
  // 逐片清空缓存条目，保留累计统计；与其他分片操作交错时不提供全局原子快照。
  void Clear();
  // 逐片加锁采样；每片内部一致，并发修改期间各片采样时间可能不同。
  BlockCacheStats GetStats() const;
  std::size_t NumShards() const noexcept;

 private:
  struct Shard;
  Shard& FindShard(const BlockCacheKey& key) const noexcept;

  const std::size_t capacity_bytes_;
  // 分片创建后不再增删，独立分配使含 mutex 的对象无需移动。
  std::vector<std::unique_ptr<Shard>> shards_;
  std::atomic<std::uint64_t> next_id_{1U};
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_STORAGE_BLOCK_CACHE_H_
