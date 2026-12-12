// 验证缓存边界、精确 LRU 顺序、并发争抢以及 SSTable 实际随机读次数。
#include "nexuskv/storage/block_cache.h"
#include "nexuskv/storage/sstable.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace nexuskv {
namespace {

std::shared_ptr<const std::string> Block(std::string value) {
  return std::make_shared<const std::string>(std::move(value));
}

// 拒绝零分片；默认 16 片；零容量和空指针均不存储条目，仅查询累计 miss。
TEST(BlockCacheTest, ConstructorAndDisabledCache) {
  EXPECT_THROW((ShardedLruCache(1U, 0U)), std::invalid_argument);
  ShardedLruCache cache(0U);
  EXPECT_EQ(cache.NumShards(), 16U);
  EXPECT_DOUBLE_EQ(cache.GetStats().HitRate(), 0.0);
  cache.Insert(1U, 0U, Block("x"));
  cache.Insert(1U, 1U, nullptr);
  EXPECT_EQ(cache.Lookup(1U, 0U), nullptr);
  const auto stats = cache.GetStats();
  EXPECT_EQ(stats.misses, 1U);
  EXPECT_EQ(stats.hits + stats.evictions + stats.entry_count + stats.usage_bytes, 0U);
  EXPECT_EQ(stats.capacity_bytes, 0U);
  ShardedLruCache large(std::numeric_limits<std::size_t>::max(), 3U);
  EXPECT_EQ(large.GetStats().capacity_bytes, std::numeric_limits<std::size_t>::max());
  large.Insert(1U, 0U, Block("x"));
  EXPECT_NE(large.Lookup(1U, 0U), nullptr);
}

// 超大新块及超大覆写不驱逐热点；空块至少占一字节，避免无限堆积零权重项。
TEST(BlockCacheTest, OversizedBlocksPreserveHotEntriesAndEmptyBlocksAreCharged) {
  ShardedLruCache cache(4U, 1U);
  const auto hot = Block("hot");
  cache.Insert(1U, 0U, hot);
  cache.Insert(1U, 1U, Block("large"));
  cache.Insert(1U, 0U, Block("large"));
  cache.Insert(1U, 0U, nullptr);
  EXPECT_EQ(cache.Lookup(1U, 0U), hot);
  EXPECT_EQ(cache.Lookup(1U, 1U), nullptr);
  EXPECT_EQ(cache.GetStats().evictions, 0U);
  cache.Insert(1U, 2U, Block(""));
  ASSERT_NE(cache.Lookup(1U, 2U), nullptr);
  EXPECT_TRUE(cache.Lookup(1U, 2U)->empty());
  EXPECT_EQ(cache.GetStats().usage_bytes, 4U);
}

// 单片逐次核对淘汰次序；命中刷新热度，缓存淘汰后外部共享引用仍可读取。
TEST(BlockCacheTest, LookupRefreshesExactLruOrderAndEvictedReferencesSurvive) {
  ShardedLruCache cache(3U, 1U);
  for (std::uint64_t i = 1U; i <= 3U; ++i) cache.Insert(1U, i, Block("x"));
  const auto retained = cache.Lookup(1U, 1U);
  ASSERT_NE(retained, nullptr);
  cache.Insert(1U, 4U, Block("x"));
  EXPECT_EQ(cache.Lookup(1U, 2U), nullptr);
  cache.Insert(1U, 5U, Block("x"));
  EXPECT_EQ(cache.Lookup(1U, 3U), nullptr);
  cache.Insert(1U, 6U, Block("x"));
  EXPECT_EQ(cache.Lookup(1U, 1U), nullptr);
  EXPECT_EQ(*retained, "x");
  EXPECT_NE(cache.Lookup(1U, 4U), nullptr);
  EXPECT_NE(cache.Lookup(1U, 5U), nullptr);
  EXPECT_NE(cache.Lookup(1U, 6U), nullptr);
  EXPECT_EQ(cache.GetStats().evictions, 3U);
}

// 覆写同时更新值、权重和热度，增重淘汰旧尾部，减重准确归还用量。
TEST(BlockCacheTest, OverwriteAdjustsWeightAndRefreshesRecency) {
  ShardedLruCache cache(6U, 1U);
  for (std::uint64_t i = 1U; i <= 3U; ++i) cache.Insert(1U, i, Block("old"), 2U);
  const auto updated = Block("updated");
  cache.Insert(1U, 1U, updated, 3U);
  EXPECT_EQ(cache.Lookup(1U, 1U), updated);
  EXPECT_EQ(cache.GetStats().usage_bytes, 5U);
  EXPECT_EQ(cache.Lookup(1U, 2U), nullptr);
  cache.Insert(1U, 4U, Block("four"), 1U);
  cache.Insert(1U, 3U, Block("three"), 1U);
  EXPECT_EQ(cache.GetStats().usage_bytes, 5U);
  cache.Insert(1U, 5U, Block("five"), 2U);
  EXPECT_EQ(cache.Lookup(1U, 1U), nullptr);
  EXPECT_NE(cache.Lookup(1U, 3U), nullptr);
  EXPECT_NE(cache.Lookup(1U, 4U), nullptr);
  EXPECT_EQ(cache.GetStats().usage_bytes, 4U);
  EXPECT_EQ(cache.GetStats().evictions, 2U);
  EXPECT_EQ(*updated, "updated");
}

// Erase/Clear 幂等且保留累计统计，既有引用与递增文件身份不受清空影响。
TEST(BlockCacheTest, EraseAndClearPreserveCountersAndIdentity) {
  ShardedLruCache cache(8U, 1U);
  EXPECT_EQ(cache.NewId(), 1U);
  cache.Insert(1U, 0U, Block("abc"));
  const auto retained = cache.Lookup(1U, 0U);
  cache.Erase(1U, 0U);
  cache.Erase(1U, 0U);
  EXPECT_EQ(cache.GetStats().usage_bytes, 0U);
  cache.Insert(1U, 1U, Block("x"));
  cache.Clear();
  cache.Clear();
  const auto stats = cache.GetStats();
  EXPECT_EQ(stats.entry_count + stats.usage_bytes + stats.evictions, 0U);
  EXPECT_EQ(stats.hits, 1U);
  ASSERT_NE(retained, nullptr);
  EXPECT_EQ(*retained, "abc");
  EXPECT_EQ(cache.NewId(), 2U);
}

// 16 片由 8 线程同时争抢相同键，穿插删改、清空与统计，检查引用和计数不变量。
TEST(BlockCacheTest, ConcurrentLookupInsertEraseClearAndStats) {
  ShardedLruCache cache(1024U);
  const auto block = Block("payload");
  std::atomic<std::size_t> ready{0U};
  std::atomic<bool> start{false}, valid{true};
  std::vector<std::uint64_t> ids(8U);
  std::vector<std::thread> threads;
  for (std::size_t t = 0; t < 8U; ++t) {
    threads.emplace_back([&, t] {
      ids[t] = cache.NewId();
      ready.fetch_add(1U);
      while (!start.load()) std::this_thread::yield();
      for (std::uint64_t i = 0; i < 4000U; ++i) {
        const auto offset = i % 256U;
        cache.Insert(1U, offset, block, 8U);
        const auto found = cache.Lookup(1U, offset);
        if (found && *found != "payload") valid.store(false);
        cache.Erase(1U, (offset + 17U) % 256U);
        if (i % 127U == 0U) cache.Clear();
        if (i % 16U == 0U) {
          const auto stats = cache.GetStats();
          if (stats.usage_bytes > 1024U || stats.entry_count > 128U) valid.store(false);
        }
      }
    });
  }
  while (ready.load() != 8U) std::this_thread::yield();
  start.store(true);
  for (auto& thread : threads) thread.join();
  std::sort(ids.begin(), ids.end());
  for (std::size_t i = 0; i < ids.size(); ++i) EXPECT_EQ(ids[i], i + 1U);
  EXPECT_TRUE(valid.load());
  EXPECT_EQ(cache.NumShards(), 16U);
  const auto stats = cache.GetStats();
  EXPECT_EQ(stats.hits + stats.misses, 8U * 4000U);
}

// 装饰真实随机读句柄，原子计数可安全用于将来的并发读取测试。
struct ReadCounts {
  std::atomic<std::size_t> total{0U}, at_zero{0U};
};
class CountingFile final : public RandomAccessFile {
 public:
  CountingFile(std::unique_ptr<RandomAccessFile> file, std::shared_ptr<ReadCounts> counts)
      : file_(std::move(file)), counts_(std::move(counts)) {}
  Status Read(std::uint64_t offset, std::size_t n, std::string* result) const override {
    counts_->total.fetch_add(1U);
    if (offset == 0U) counts_->at_zero.fetch_add(1U);
    return file_->Read(offset, n, result);
  }
 private:
  std::unique_ptr<RandomAccessFile> file_;
  std::shared_ptr<ReadCounts> counts_;
};

// 仅包装随机读，其余文件系统操作转发给 POSIX 实现，保留真实 SSTable 路径。
class CountingFileSystem final : public FileSystem {
 public:
  const std::shared_ptr<ReadCounts> counts = std::make_shared<ReadCounts>();
  Status NewRandomAccessFile(const std::string& p, std::unique_ptr<RandomAccessFile>* out) override {
    if (out == nullptr) return Status::InvalidArgument("输出指针为空");
    out->reset();
    std::unique_ptr<RandomAccessFile> file;
    const Status status = base_->NewRandomAccessFile(p, &file);
    if (status.ok()) *out = std::make_unique<CountingFile>(std::move(file), counts);
    return status;
  }
  Status NewSequentialFile(const std::string& p, std::unique_ptr<SequentialFile>* out) override {
    return base_->NewSequentialFile(p, out);
  }
  Status NewWritableFile(const std::string& p, std::unique_ptr<WritableFile>* out) override {
    return base_->NewWritableFile(p, out);
  }
  Status NewAppendableFile(const std::string& p, std::unique_ptr<WritableFile>* out) override {
    return base_->NewAppendableFile(p, out);
  }
  Status LockFile(const std::string& p, std::unique_ptr<FileLock>* out) override {
    return base_->LockFile(p, out);
  }
  Status FileExists(const std::string& p, bool* out) override { return base_->FileExists(p, out); }
  Status GetFileSize(const std::string& p, std::uint64_t* out) override { return base_->GetFileSize(p, out); }
  Status CreateDirIfMissing(const std::string& p) override { return base_->CreateDirIfMissing(p); }
  Status ListDir(const std::string& p, std::vector<std::string>* out) override { return base_->ListDir(p, out); }
  Status RemoveFile(const std::string& p) override { return base_->RemoveFile(p); }
  Status RenameFile(const std::string& a, const std::string& b) override { return base_->RenameFile(a, b); }
  Status SyncDir(const std::string& p) override { return base_->SyncDir(p); }
  Status TruncateFile(const std::string& p, std::uint64_t n) override { return base_->TruncateFile(p, n); }
 private:
  std::shared_ptr<FileSystem> base_ = NewPosixFileSystem();
};

// 每条记录独占数据块，首块偏移确定为零；测试结束后回收读取器和临时文件。
class BlockCacheSstableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char pattern[] = "/tmp/nexuskv_block_cache_test_XXXXXX";
    const char* created = ::mkdtemp(pattern);
    ASSERT_NE(created, nullptr);
    directory_ = created;
    ASSERT_TRUE(Build(directory_ + "/a.sst", 'a').ok());
  }
  void TearDown() override {
    reader_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  Status Build(const std::string& path, char fill) {
    std::unique_ptr<WritableFile> file;
    Status status = fs_->NewWritableFile(path, &file);
    if (!status.ok()) return status;
    SstableBuilder builder(std::move(file), {256U, 0U});
    for (std::size_t i = 0; i < 12U; ++i) {
      status = builder.Add(InternalKey(std::to_string(1000U + i), 1U, ValueType::kPut),
                           std::string(240U, fill));
      if (!status.ok()) return status;
    }
    return builder.Finish();
  }
  Status Open(const std::shared_ptr<ShardedLruCache>& cache) {
    const Status status = SstableReader::Open(fs_, directory_ + "/a.sst", &reader_, true, cache);
    fs_->counts->total.store(0U);  // 排除 Open 的页脚和常驻索引读取。
    return status;
  }
  std::string directory_;
  std::shared_ptr<CountingFileSystem> fs_ = std::make_shared<CountingFileSystem>();
  std::unique_ptr<SstableReader> reader_;
};

// 首次冷读后重复点查 100 次，总共只读盘一次，命中率为 100/101，严格大于 99%。
TEST_F(BlockCacheSstableTest, HotBlockReadsDiskOnceThenHitsOneHundredTimes) {
  auto cache = std::make_shared<ShardedLruCache>(16U * 1024U);
  ASSERT_TRUE(Open(cache).ok());
  for (std::size_t i = 0; i <= 100U; ++i) {
    LookupResult result = LookupResult::kNotPresent;
    std::string value;
    ASSERT_TRUE(reader_->Get({}, "1000", 1U, &result, &value).ok());
    ASSERT_EQ(result, LookupResult::kFound);
    EXPECT_EQ(value, std::string(240U, 'a'));
  }
  EXPECT_EQ(fs_->counts->total.load(), 1U);
  EXPECT_EQ(cache->GetStats().hits, 100U);
  EXPECT_EQ(cache->GetStats().misses, 1U);
  EXPECT_GT(cache->GetStats().HitRate(), 0.99);
}

// 空缓存扫描不填充；缓存只能容纳一块时，后续扫描仍不冲刷已经预热的首块。
TEST_F(BlockCacheSstableTest, NoFillScanKeepsCacheEmptyOrPreservesHotBlock) {
  auto cache = std::make_shared<ShardedLruCache>(300U, 1U);
  ASSERT_TRUE(Open(cache).ok());
  ReadOptions options;
  options.fill_cache = false;
  for (std::size_t pass = 0; pass < 2U; ++pass) {
    const auto before = cache->GetStats();
    auto it = reader_->NewIterator(options);
    std::size_t count = 0U;
    for (it->SeekToFirst(); it->Valid(); it->Next()) ++count;
    ASSERT_TRUE(it->status().ok());
    EXPECT_EQ(count, 12U);
    EXPECT_EQ(cache->GetStats().entry_count, before.entry_count);
    EXPECT_EQ(cache->GetStats().usage_bytes, before.usage_bytes);
    EXPECT_EQ(cache->GetStats().evictions, before.evictions);
    const auto reads = fs_->counts->total.load();
    LookupResult result = LookupResult::kNotPresent;
    ASSERT_TRUE(reader_->Get({}, "1000", 1U, &result, nullptr).ok());
    EXPECT_EQ(result, LookupResult::kFound);
    EXPECT_EQ(fs_->counts->total.load(), reads + (pass == 0U ? 1U : 0U));
    EXPECT_EQ(cache->GetStats().entry_count, 1U);
  }
}

// 两个读取器共享缓存且都读取 offset=0，文件身份必须使不同内容各自命中。
TEST_F(BlockCacheSstableTest, SharedCacheSeparatesReadersWithIdenticalOffsets) {
  ASSERT_TRUE(Build(directory_ + "/b.sst", 'b').ok());
  auto cache = std::make_shared<ShardedLruCache>(16U * 1024U);
  ASSERT_TRUE(Open(cache).ok());
  std::unique_ptr<SstableReader> other;
  ASSERT_TRUE(SstableReader::Open(fs_, directory_ + "/b.sst", &other, true, cache).ok());
  fs_->counts->total.store(0U);
  fs_->counts->at_zero.store(0U);
  for (std::size_t pass = 0; pass < 2U; ++pass) {
    for (SstableReader* reader : {reader_.get(), other.get()}) {
      LookupResult result = LookupResult::kNotPresent;
      std::string value;
      ASSERT_TRUE(reader->Get({}, "1000", 1U, &result, &value).ok());
      EXPECT_EQ(result, LookupResult::kFound);
      EXPECT_EQ(value, std::string(240U, reader == reader_.get() ? 'a' : 'b'));
    }
  }
  EXPECT_EQ(fs_->counts->total.load(), 2U);
  EXPECT_EQ(fs_->counts->at_zero.load(), 2U);
  EXPECT_EQ(cache->GetStats().entry_count, 2U);
}

// 关闭 CRC 的冷读即使允许填充也不得入缓存，随后校验读取须重新读盘并填充。
TEST_F(BlockCacheSstableTest, UnverifiedReadsNeverPopulateSharedCache) {
  auto cache = std::make_shared<ShardedLruCache>(16U * 1024U);
  ASSERT_TRUE(Open(cache).ok());
  ReadOptions options;
  options.verify_checksums = false;
  LookupResult result = LookupResult::kNotPresent;
  for (std::size_t i = 0; i < 2U; ++i)
    ASSERT_TRUE(reader_->Get(options, "1000", 1U, &result, nullptr).ok());
  EXPECT_EQ(cache->GetStats().entry_count, 0U);
  ASSERT_TRUE(reader_->Get({}, "1000", 1U, &result, nullptr).ok());
  EXPECT_EQ(fs_->counts->total.load(), 3U);
  EXPECT_EQ(cache->GetStats().entry_count, 1U);
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
