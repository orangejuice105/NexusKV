#include "nexuskv/storage/memtable.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace nexuskv {
namespace {

// 黄金模型独立使用用户键升序、序号升序的双层 map，不依赖内部键比较器。
struct ModelValue {
  ValueType type;
  std::string value;
};
using VersionMap = std::map<std::uint64_t, ModelValue>;
using GoldenModel = std::map<std::string, VersionMap>;

// 从升序版本中取快照的前驱，逐项验证存在性、墓碑与完整值。
void ExpectModelLookup(const SkipListMemTable& table, const GoldenModel& model,
                       const std::string& key, std::uint64_t snapshot) {
  LookupResult expected = LookupResult::kNotPresent;
  std::string expected_value = "untouched";
  const auto user = model.find(key);
  if (user != model.end()) {
    const auto after = user->second.upper_bound(snapshot);
    if (after != user->second.begin()) {
      const auto version = std::prev(after);
      expected = version->second.type == ValueType::kPut
                     ? LookupResult::kFound
                     : LookupResult::kDeleted;
      expected_value = version->second.value;
    }
  }
  std::string actual_value = "untouched";
  ASSERT_EQ(table.Get(key, snapshot, &actual_value), expected)
      << "快照序号=" << snapshot << "，用户键字节数=" << key.size();
  EXPECT_EQ(actual_value, expected_value) << "快照序号=" << snapshot;
}

// 固定宽度十进制键保证递增序号也对应用户键的严格字典序。
std::string ConcurrentKey(std::uint64_t sequence) {
  std::string key = std::to_string(sequence);
  key.insert(0, 12U - key.size(), '0');
  return key;
}

// 长值包含零字节与重复序号，用于发现未完整初始化或撕裂的读取。
std::string ConcurrentValue(std::uint64_t sequence) {
  const auto fill = static_cast<char>(static_cast<std::uint64_t>('a') +
                                      sequence % 26U);
  std::string value(256, fill);
  const std::string digits = std::to_string(sequence);
  value.replace(0, digits.size(), digits);
  value[64] = '\0';
  value += digits;
  return value;
}

// 空表查询不能伪造命中，所有定位入口均产生无效迭代器。
TEST(MemTableTest, EmptyTableHasNoVisibleEntries) {
  const SkipListMemTable table;
  EXPECT_TRUE(table.Empty());
  EXPECT_EQ(table.EntryCount(), 0U);
  EXPECT_GT(table.ApproximateMemoryUsage(), 0U);
  std::string value = "untouched";
  EXPECT_EQ(table.Get("missing", kMaxSequenceNumber, &value),
            LookupResult::kNotPresent);
  EXPECT_EQ(value, "untouched");
  EXPECT_EQ(table.Get("", 0, nullptr), LookupResult::kNotPresent);
  SkipListMemTable::Iterator iterator(&table);
  EXPECT_FALSE(iterator.Valid());
  iterator.SeekToFirst();
  EXPECT_FALSE(iterator.Valid());
  iterator.Seek(InternalKey("x", 1, ValueType::kPut));
  EXPECT_FALSE(iterator.Valid());
  iterator.SeekUserKey("");
  EXPECT_FALSE(iterator.Valid());
}

// 乱序插入同键版本，快照必须返回不超过边界的最新版本。
TEST(MemTableTest, MultipleVersionsRespectHistoricalSnapshots) {
  SkipListMemTable table;
  table.Put(20, "key", "twenty");
  table.Put(0, "key", "zero");
  table.Put(10, "key", "ten");
  table.Put(kMaxSequenceNumber, "key", "maximum");
  const std::array<std::uint64_t, 8> snapshots{
      0, 9, 10, 19, 20, 21, kMaxSequenceNumber,
      std::numeric_limits<std::uint64_t>::max()};
  const std::array<std::string_view, 8> expected{
      "zero", "zero", "ten", "ten", "twenty", "twenty", "maximum", "maximum"};
  for (std::size_t index = 0; index < snapshots.size(); ++index) {
    std::string value;
    EXPECT_EQ(table.Get("key", snapshots[index], &value), LookupResult::kFound);
    EXPECT_EQ(value, expected[index]);
  }
  EXPECT_EQ(table.Get("key", 20, nullptr), LookupResult::kFound);
  EXPECT_EQ(table.EntryCount(), 4U);
}

// 可见墓碑必须返回已删除；过早快照和其他用户键才返回不存在。
TEST(MemTableTest, TombstoneMasksEarlierValuesWithoutHidingHistory) {
  SkipListMemTable table;
  table.Put(5, "key", "old");
  table.Delete(10, "key");
  table.Add(12, ValueType::kDelete, "only-delete", "ignored");
  std::string value = "old";
  EXPECT_EQ(table.Get("key", 10, &value), LookupResult::kDeleted);
  EXPECT_TRUE(value.empty());
  value = "old";
  EXPECT_EQ(table.Get("key", kMaxSequenceNumber, &value), LookupResult::kDeleted);
  EXPECT_TRUE(value.empty());
  EXPECT_EQ(table.Get("key", 9, &value), LookupResult::kFound);
  EXPECT_EQ(value, "old");
  EXPECT_EQ(table.Get("key", 4, &value), LookupResult::kNotPresent);
  EXPECT_EQ(table.Get("other", 20, &value), LookupResult::kNotPresent);
  EXPECT_EQ(table.Get("only-delete", 11, &value), LookupResult::kNotPresent);
  EXPECT_EQ(table.Get("only-delete", 12, &value), LookupResult::kDeleted);
  EXPECT_TRUE(value.empty());
  EXPECT_EQ(table.Get("only-delete", 12, nullptr), LookupResult::kDeleted);
  SkipListMemTable::Iterator iterator(&table);
  iterator.SeekUserKey("only-delete");
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.type(), ValueType::kDelete);
  EXPECT_TRUE(iterator.value().empty());
}

// 删除后的新写入恢复当前值，但历史快照仍分别看到旧值和墓碑。
TEST(MemTableTest, PutAfterDeleteRestoresLatestValue) {
  SkipListMemTable table;
  table.Put(1, "key", "before");
  table.Delete(2, "key");
  table.Put(3, "key", "after");
  std::string value;
  EXPECT_EQ(table.Get("key", 3, &value), LookupResult::kFound);
  EXPECT_EQ(value, "after");
  EXPECT_EQ(table.Get("key", 2, &value), LookupResult::kDeleted);
  EXPECT_TRUE(value.empty());
  EXPECT_EQ(table.Get("key", 1, &value), LookupResult::kFound);
  EXPECT_EQ(value, "before");
}

// 同序号的写入排在墓碑前，同时覆盖空键、二进制键和空值。
TEST(MemTableTest, SameSequenceTypeOrderAndBinaryKeysArePreserved) {
  SkipListMemTable table(0);
  const std::string binary_key("a\0\xff", 3);
  const std::string binary_value("v\0\xff", 3);
  table.Put(0, "", "");
  table.Delete(7, binary_key);
  table.Put(7, binary_key, binary_value);
  table.Delete(8, binary_key);
  std::string value = "nonempty";
  EXPECT_EQ(table.Get("", 0, &value), LookupResult::kFound);
  EXPECT_TRUE(value.empty());
  EXPECT_EQ(table.Get(binary_key, 6, &value), LookupResult::kNotPresent);
  EXPECT_EQ(table.Get(binary_key, 7, &value), LookupResult::kFound);
  EXPECT_EQ(value, binary_value);
  EXPECT_EQ(table.Get(binary_key, 8, &value), LookupResult::kDeleted);
  EXPECT_TRUE(value.empty());
  SkipListMemTable::Iterator iterator(&table);
  iterator.SeekUserKey(binary_key, 7);
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.type(), ValueType::kPut);
  EXPECT_EQ(iterator.value(), binary_value);
  iterator.Next();
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.seq_no(), 7U);
  EXPECT_EQ(iterator.type(), ValueType::kDelete);
}

// 精确命中、版本间隙、用户键间隙和表首尾均遵循第一个不小于目标的语义。
TEST(MemTableTest, IteratorSeekHonorsExactAndInBetweenBoundaries) {
  SkipListMemTable table;
  table.Put(0, "", "empty-key");
  table.Put(9, "a", "a9");
  table.Delete(9, "a");
  table.Delete(5, "a");
  table.Put(1, "a", "a1");
  table.Put(4, "b", "b4");
  table.Put(0, "z", "z0");
  SkipListMemTable::Iterator iterator(&table);
  iterator.SeekToFirst();
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.user_key(), "");
  EXPECT_EQ(iterator.value(), "empty-key");
  iterator.Seek(InternalKey("a", 9, ValueType::kPut));
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.value(), "a9");
  iterator.Seek(InternalKey("a", 9, ValueType::kDelete));
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.seq_no(), 9U);
  EXPECT_EQ(iterator.type(), ValueType::kDelete);
  iterator.Seek(InternalKey("a", 8, ValueType::kPut));
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.seq_no(), 5U);
  EXPECT_EQ(iterator.type(), ValueType::kDelete);
  iterator.SeekUserKey("a");
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.seq_no(), 9U);
  EXPECT_EQ(iterator.type(), ValueType::kPut);
  iterator.SeekUserKey("a", 6);
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.seq_no(), 5U);
  iterator.SeekUserKey("a", 0);
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.user_key(), "b");
  iterator.SeekUserKey("aa");
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.user_key(), "b");
  iterator.SeekUserKey("a", std::numeric_limits<std::uint64_t>::max());
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.seq_no(), 9U);
  iterator.Seek(InternalKey("z", 0, ValueType::kDelete));
  EXPECT_FALSE(iterator.Valid());
  iterator.SeekUserKey("zz");
  EXPECT_FALSE(iterator.Valid());
  iterator.SeekUserKey("z", 0);
  ASSERT_TRUE(iterator.Valid());
  EXPECT_EQ(iterator.value(), "z0");
  iterator.Next();
  EXPECT_FALSE(iterator.Valid());
}

// 统计随追加单调增加，所有权容器扩容不能使已取得的键值视图失效。
TEST(MemTableTest, StatisticsGrowAndExistingNodeReferencesStayValid) {
  SkipListMemTable table;
  std::size_t memory = table.ApproximateMemoryUsage();
  table.Put(0, "stable", std::string(512, 'v'));
  EXPECT_GT(table.ApproximateMemoryUsage(), memory);
  SkipListMemTable::Iterator iterator(&table);
  iterator.SeekToFirst();
  ASSERT_TRUE(iterator.Valid());
  const InternalKey* const stable_key = &iterator.key();
  const std::string_view stable_value = iterator.value();
  memory = table.ApproximateMemoryUsage();
  for (std::uint64_t sequence = 1; sequence <= 1000U; ++sequence) {
    table.Put(sequence, "stable", std::string(64, 'x'));
    EXPECT_EQ(table.EntryCount(), static_cast<std::size_t>(sequence) + 1U);
    EXPECT_GT(table.ApproximateMemoryUsage(), memory);
    EXPECT_FALSE(table.Empty());
    memory = table.ApproximateMemoryUsage();
  }
  EXPECT_EQ(&iterator.key(), stable_key);
  EXPECT_EQ(stable_key->seq_no(), 0U);
  EXPECT_EQ(stable_value, std::string(512, 'v'));
  EXPECT_EQ(iterator.value(), stable_value);
}

// 三千次确定性随机操作后，全量核验每个键的全部历史快照和全部内部版本。
TEST(MemTableTest, RandomPutDeleteHistoryMatchesGoldenMapAndIteratorOrder) {
  constexpr std::uint64_t kOperations = 3000;
  SkipListMemTable table(0x12345678U);
  GoldenModel model;
  std::mt19937 random(2026U);
  std::vector<std::string> keys{"", std::string("a\0b", 3),
                                std::string("\x80\xff", 2)};
  for (std::size_t index = 0; index < 64U; ++index) {
    keys.push_back(std::string("key-") + std::to_string(index));
  }
  std::size_t previous_memory = table.ApproximateMemoryUsage();
  for (std::uint64_t sequence = 1; sequence <= kOperations; ++sequence) {
    const std::string& key = keys[static_cast<std::size_t>(random() % keys.size())];
    if (random() % 4U == 0U) {
      table.Delete(sequence, key);
      model[key].emplace(sequence, ModelValue{ValueType::kDelete, ""});
    } else {
      const std::string value = ConcurrentValue(sequence);
      table.Put(sequence, key, value);
      model[key].emplace(sequence, ModelValue{ValueType::kPut, value});
    }
    ASSERT_EQ(table.EntryCount(), static_cast<std::size_t>(sequence));
    ASSERT_GT(table.ApproximateMemoryUsage(), previous_memory);
    previous_memory = table.ApproximateMemoryUsage();
    for (const auto& candidate : keys) {
      ExpectModelLookup(table, model, candidate, sequence);
    }
  }
  for (const auto& key : keys) {
    for (std::uint64_t snapshot = 0; snapshot <= kOperations; ++snapshot) {
      ExpectModelLookup(table, model, key, snapshot);
    }
    ExpectModelLookup(table, model, key, kMaxSequenceNumber);
  }

  SkipListMemTable::Iterator iterator(&table);
  iterator.SeekToFirst();
  std::size_t visited = 0;
  InternalKey previous;
  for (const auto& user : model) {
    for (auto version = user.second.rbegin(); version != user.second.rend();
         ++version) {
      ASSERT_TRUE(iterator.Valid());
      EXPECT_EQ(iterator.user_key(), user.first);
      EXPECT_EQ(iterator.seq_no(), version->first);
      EXPECT_EQ(iterator.type(), version->second.type);
      EXPECT_EQ(iterator.value(), version->second.value);
      if (visited != 0U) {
        EXPECT_LT(InternalKeyComparator::Compare(previous, iterator.key()), 0);
      }
      previous = iterator.key();
      ++visited;
      iterator.Next();
    }
  }
  EXPECT_FALSE(iterator.Valid());
  EXPECT_EQ(visited, static_cast<std::size_t>(kOperations));
}

// 单写者与四个读者同时运行；分段确认迫使每个读者在追加期间核验全部已完成键。
TEST(MemTableTest, SingleWriterAndFourLockFreeReadersObserveCompleteValues) {
  constexpr std::size_t kReaders = 4;
  constexpr std::uint64_t kWrites = 8192;
  constexpr std::uint64_t kCheckpoint = 128;
  SkipListMemTable table;
  std::atomic<bool> start{false};
  std::atomic<bool> done{false};
  std::atomic<bool> failed{false};
  std::atomic<std::size_t> ready{0};
  std::atomic<std::uint64_t> published{0};
  std::array<std::atomic<std::uint64_t>, kReaders> checked{};
  for (auto& progress : checked) {
    progress.store(0, std::memory_order_relaxed);
  }
  std::array<std::size_t, kReaders> scan_counts{};
  std::vector<std::thread> readers;
  readers.reserve(kReaders);
  for (std::size_t index = 0; index < kReaders; ++index) {
    readers.emplace_back([&, index] {
      ready.fetch_add(std::size_t{1}, std::memory_order_release);
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      std::uint64_t verified = 0;
      std::size_t previous_count = 0;
      std::size_t previous_memory = table.ApproximateMemoryUsage();
      while (!failed.load(std::memory_order_relaxed)) {
        const std::uint64_t limit = published.load(std::memory_order_acquire);
        // 发布进度只在 Put 返回后前进，因此这里逐项查询必须全部可见。
        for (std::uint64_t sequence = verified + 1U; sequence <= limit; ++sequence) {
          const std::string key = ConcurrentKey(sequence);
          const std::string expected_value = ConcurrentValue(sequence);
          std::string actual_value;
          SkipListMemTable::Iterator seek(&table);
          seek.SeekUserKey(key, sequence);
          if (table.Get(key, sequence, &actual_value) != LookupResult::kFound ||
              actual_value != expected_value || !seek.Valid() ||
              seek.user_key() != key || seek.seq_no() != sequence ||
              seek.type() != ValueType::kPut || seek.value() != expected_value) {
            failed.store(true, std::memory_order_relaxed);
            return;
          }
          verified = sequence;
        }

        // 并发走读有序后继，包括尚未推进 published 的完整新节点。
        SkipListMemTable::Iterator scan(&table);
        if (scan_counts[index] % 2U == 0U || verified == 0U) {
          scan.SeekToFirst();
        } else {
          scan.SeekUserKey(ConcurrentKey(verified));
        }
        InternalKey previous;
        std::size_t scanned = 0;
        while (scan.Valid() && scanned < 64U) {
          const std::uint64_t sequence = scan.seq_no();
          if (sequence == 0U || sequence > kWrites ||
              scan.user_key() != ConcurrentKey(sequence) ||
              scan.value() != ConcurrentValue(sequence) ||
              scan.type() != ValueType::kPut ||
              (scanned != 0U &&
               InternalKeyComparator::Compare(previous, scan.key()) >= 0)) {
            failed.store(true, std::memory_order_relaxed);
            return;
          }
          previous = scan.key();
          ++scanned;
          scan.Next();
        }
        ++scan_counts[index];
        const std::size_t count = table.EntryCount();
        const std::size_t memory = table.ApproximateMemoryUsage();
        if (count < previous_count || memory < previous_memory ||
            count < static_cast<std::size_t>(verified) ||
            (verified != 0U && table.Empty())) {
          failed.store(true, std::memory_order_relaxed);
          return;
        }
        previous_count = count;
        previous_memory = memory;
        checked[index].store(verified, std::memory_order_release);
        if (done.load(std::memory_order_acquire) && verified == kWrites) {
          return;
        }
        std::this_thread::yield();
      }
    });
  }
  std::thread writer([&] {
    while (!start.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    for (std::uint64_t sequence = 1;
         sequence <= kWrites && !failed.load(std::memory_order_relaxed);
         ++sequence) {
      table.Put(sequence, ConcurrentKey(sequence), ConcurrentValue(sequence));
      published.store(sequence, std::memory_order_release);
      if (sequence % kCheckpoint == 0U) {
        // 每段都等四个读者确认；失败标志保证断言失败时也不会困住写线程。
        for (const auto& progress : checked) {
          while (progress.load(std::memory_order_acquire) < sequence &&
                 !failed.load(std::memory_order_relaxed)) {
            std::this_thread::yield();
          }
        }
      }
    }
    done.store(true, std::memory_order_release);
  });
  while (ready.load(std::memory_order_acquire) != kReaders) {
    std::this_thread::yield();
  }
  start.store(true, std::memory_order_release);
  writer.join();
  for (auto& reader : readers) {
    reader.join();
  }

  // 断言集中在线程全部退出后执行，避免早退遗留 joinable 线程。
  ASSERT_FALSE(failed.load(std::memory_order_relaxed))
      << "并发查询、迭代顺序、值完整性或统计单调性不符合约定";
  EXPECT_EQ(published.load(std::memory_order_acquire), kWrites);
  EXPECT_EQ(table.EntryCount(), static_cast<std::size_t>(kWrites));
  for (std::size_t index = 0; index < kReaders; ++index) {
    EXPECT_EQ(checked[index].load(std::memory_order_acquire), kWrites);
    EXPECT_GT(scan_counts[index], 0U);
  }
  SkipListMemTable::Iterator final_scan(&table);
  final_scan.SeekToFirst();
  for (std::uint64_t sequence = 1; sequence <= kWrites; ++sequence) {
    ASSERT_TRUE(final_scan.Valid());
    EXPECT_EQ(final_scan.user_key(), ConcurrentKey(sequence));
    EXPECT_EQ(final_scan.value(), ConcurrentValue(sequence));
    final_scan.Next();
  }
  EXPECT_FALSE(final_scan.Valid());
}

}  // 命名空间
}  // namespace nexuskv
