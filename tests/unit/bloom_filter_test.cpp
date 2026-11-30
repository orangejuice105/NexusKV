#include "nexuskv/storage/bloom_filter.h"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace nexuskv {
namespace {

// 空集合编码为空串，两种入口和空收集器的查询均保守放行。
TEST(BloomFilterTest, EmptyCollectionsAllowLookup) {
  const std::vector<std::string> strings;
  const std::vector<std::string_view> views;
  const std::string filter = BloomFilter::Build(strings, 10U);
  EXPECT_TRUE(filter.empty());
  EXPECT_EQ(filter, BloomFilter::Build(views, 10U));
  EXPECT_TRUE(BloomFilter::MayContain("missing", filter));
  EXPECT_TRUE(BloomFilter::MayContain(std::string_view{}, filter));
  const BloomFilterBuilder builder(10U);
  EXPECT_EQ(builder.KeyCount(), 0U);
  EXPECT_TRUE(builder.Finish().empty());
  EXPECT_TRUE(BloomFilter::MayContain("missing", builder.Finish()));
}

// bits_per_key 为零时不生成位图，已有键和未插入键都允许回源。
TEST(BloomFilterTest, ZeroBitsPerKeyDisablesFiltering) {
  const std::vector<std::string> strings{"", "present"};
  const std::vector<std::string_view> views{"", "present"};
  const std::string filter = BloomFilter::Build(strings, 0U);
  EXPECT_TRUE(filter.empty());
  EXPECT_EQ(filter, BloomFilter::Build(views, 0U));
  EXPECT_TRUE(BloomFilter::MayContain("present", filter));
  EXPECT_TRUE(BloomFilter::MayContain("absent", filter));
}

// 过短编码及零、超范围、最高位为一的 k 均保守放行，避免符号扩展错误。
TEST(BloomFilterTest, ShortAndReservedEncodingsAllowLookup) {
  const std::vector<std::string> keys{"", "key", std::string("a\0b", 3)};
  for (const std::string& key : keys) {
    EXPECT_TRUE(BloomFilter::MayContain(key, std::string_view{}));
    for (const unsigned int k : {0U, 1U, 30U, 31U, 128U, 255U}) {
      const std::string short_filter(1U, static_cast<char>(k));
      EXPECT_TRUE(BloomFilter::MayContain(key, short_filter));
    }
    for (const unsigned int k : {0U, 31U, 127U, 128U, 255U}) {
      std::string filter(8U, '\0');
      filter.push_back(static_cast<char>(k));
      EXPECT_TRUE(BloomFilter::MayContain(key, filter)) << "k=" << k;
    }
  }
}

// 合法 k 必须检查位图，连同 k=1、k=30 的边界和仅一字节位图一起覆盖。
TEST(BloomFilterTest, ValidProbeCountsInspectBitmapBits) {
  for (unsigned int k = 1U; k <= 30U; ++k) {
    SCOPED_TRACE(k);
    for (const std::size_t bytes : {std::size_t{1U}, std::size_t{8U}}) {
      std::string zeros(bytes, '\0');
      zeros.push_back(static_cast<char>(k));
      std::string ones(bytes, static_cast<char>(0xffU));
      ones.push_back(static_cast<char>(k));
      for (const std::string_view key : {std::string_view{},
                                         std::string_view{"key"}}) {
        EXPECT_FALSE(BloomFilter::MayContain(key, zeros));
        EXPECT_TRUE(BloomFilter::MayContain(key, ones));
      }
    }
  }
}

// 固定编码锁定 LevelDB 哈希和双哈希结果，覆盖空键、四字节分组及高位尾字节。
TEST(BloomFilterTest, SerializedBytesMatchLevelDbHashVectors) {
  struct Vector {
    std::string key;
    std::string filter;
  };
  const std::vector<Vector> vectors{
      {"", std::string("\x08\x00\x04\x00\x02\x00\x11\x80\x06", 9)},
      {"foo", std::string("\x20\x49\x12\x00\x00\x00\x00\x00\x06", 9)},
      {"hello", std::string("\x01\x40\x00\x01\x04\x10\x40\x00\x06", 9)},
      {std::string("\x80", 1),
       std::string("\x04\x80\x08\x00\x01\x00\x02\x40\x06", 9)},
      {std::string("\x80\x81", 2),
       std::string("\x80\x00\x10\x00\x03\x20\x00\x04\x06", 9)},
      {std::string("\x80\x81\xfe", 3),
       std::string("\x00\x44\x00\x04\x40\x00\x04\x40\x06", 9)},
      {std::string("\x80\x81\xfe\xff", 4),
       std::string("\x00\x00\x00\x00\x00\x50\x55\x00\x06", 9)},
      {std::string("\x80\x81\xfe\xff\x80", 5),
       std::string("\x80\x08\x00\x11\x00\x02\x00\x04\x06", 9)},
      {std::string("\x80\x81\xfe\xff\x80\x81", 6),
       std::string("\x80\x40\x20\x10\x08\x04\x00\x00\x06", 9)},
      {std::string("\x80\x81\xfe\xff\x80\x81\xfe", 7),
       std::string("\x40\x00\x10\x40\x00\x01\x04\x10\x06", 9)}};
  for (std::size_t index = 0U; index < vectors.size(); ++index) {
    SCOPED_TRACE(index);
    const Vector& vector = vectors[index];
    // 从偏移一字节的位置建立视图，同时检查非对齐输入。
    const std::string unaligned = std::string("x") + vector.key;
    const std::string_view key = std::string_view(unaligned).substr(1U);
    EXPECT_EQ(BloomFilter::Build(std::vector<std::string_view>{key}, 10U),
              vector.filter);
    EXPECT_TRUE(BloomFilter::MayContain(key, vector.filter));
  }
  const std::vector<std::string> keys{"foo", "hello"};
  EXPECT_EQ(BloomFilter::Build(keys, 10U),
            std::string("\x21\x49\x12\x01\x04\x10\x40\x00\x06", 9));
}

// 非空集合至少占 64 位，并向上按字节圆整，末尾独立保存截断及限幅后的 k。
TEST(BloomFilterTest, RoundsBitmapSizeAndClampsProbeCount) {
  struct Setting {
    std::size_t bits_per_key;
    unsigned int probes;
  };
  const std::array<Setting, 8> settings{{
      {1U, 1U}, {2U, 1U}, {3U, 2U}, {10U, 6U},
      {20U, 13U}, {43U, 29U}, {44U, 30U}, {100U, 30U}}};
  for (const Setting setting : settings) {
    SCOPED_TRACE(setting.bits_per_key);
    const std::vector<std::string_view> keys{"key"};
    const std::string filter = BloomFilter::Build(keys, setting.bits_per_key);
    const std::size_t expected_bytes =
        setting.bits_per_key <= 64U ? 8U : 13U;
    ASSERT_EQ(filter.size(), expected_bytes + 1U);
    EXPECT_EQ(static_cast<unsigned char>(filter.back()), setting.probes);
    EXPECT_TRUE(BloomFilter::MayContain("key", filter));
  }
  // 九个键需要 90 位，圆整为 96 位，即 12 字节位图加一字节 k。
  const std::vector<std::string> keys{"0", "1", "2", "3", "4",
                                      "5", "6", "7", "8"};
  const std::string filter = BloomFilter::Build(keys, 10U);
  EXPECT_EQ(filter.size(), 13U);
  for (const std::string& key : keys) {
    EXPECT_TRUE(BloomFilter::MayContain(key, filter));
  }
}

// 多种小集合均无假阴性，包含默认空视图、内嵌零字节和全部尾长度。
TEST(BloomFilterTest, SmallBinaryCollectionsHaveNoFalseNegatives) {
  std::vector<std::string> keys{"", std::string("\0", 1),
                                std::string("a\0b\0", 4)};
  for (std::size_t length = 1U; length <= 17U; ++length) {
    keys.emplace_back(length, static_cast<char>(0xffU));
  }
  for (const std::size_t bits_per_key :
       {std::size_t{1U}, std::size_t{10U}, std::size_t{44U}}) {
    for (std::size_t count = 1U; count <= keys.size(); ++count) {
      std::vector<std::string_view> views;
      for (std::size_t index = 0U; index < count; ++index) {
        views.emplace_back(keys[index]);
      }
      // 默认空视图的 data 可以为空，必须与空字符串键同样处理。
      views.front() = std::string_view{};
      const std::string filter = BloomFilter::Build(views, bits_per_key);
      for (const std::string_view key : views) {
        ASSERT_TRUE(BloomFilter::MayContain(key, filter))
            << "集合大小=" << count << "，键长度=" << key.size();
      }
    }
  }
  std::vector<std::string_view> views;
  for (const std::string& key : keys) {
    views.emplace_back(key);
  }
  EXPECT_EQ(BloomFilter::Build(keys, 10U), BloomFilter::Build(views, 10U));
}

// 位数乘法或圆整加法无法表示时明确拒绝，避免回绕成小位图或除以零。
TEST(BloomFilterTest, RejectsUnrepresentableBitmapSizes) {
  const std::size_t maximum = std::numeric_limits<std::size_t>::max();
  const std::vector<std::string_view> one{"a"};
  const std::vector<std::string_view> two{"a", "b"};
  EXPECT_THROW(BloomFilter::Build(one, maximum), std::length_error);
  EXPECT_THROW(BloomFilter::Build(two, maximum / 2U + 1U), std::length_error);
}

// 相邻多版本只收集一次，空键及二进制键同样去重，编码等于直接构建唯一键。
TEST(BloomFilterBuilderTest, DeduplicatesConsecutiveUserKeys) {
  const std::vector<std::string> unique{
      "", std::string("\0", 1), std::string("\0\0", 2),
      "alpha", "beta", "gamma", "mu", "omega", "zeta"};
  BloomFilterBuilder builder(10U);
  std::vector<std::string> repeated;
  std::vector<std::string_view> views;
  for (const std::string& key : unique) {
    views.emplace_back(key);
    for (std::size_t version = 0U; version < 3U; ++version) {
      builder.AddKey(key);
      repeated.push_back(key);
    }
  }
  EXPECT_EQ(builder.KeyCount(), unique.size());
  const std::string filter = builder.Finish();
  EXPECT_EQ(filter, BloomFilter::Build(unique, 10U));
  EXPECT_EQ(filter, BloomFilter::Build(views, 10U));
  EXPECT_LT(filter.size(), BloomFilter::Build(repeated, 10U).size());
  for (const std::string& key : unique) {
    EXPECT_TRUE(BloomFilter::MayContain(key, filter));
  }
}

// 收集器仅跳过连续重复键，非连续重复仍按输入顺序计数。
TEST(BloomFilterBuilderTest, KeepsNonconsecutiveDuplicates) {
  BloomFilterBuilder builder(10U);
  const std::vector<std::string> keys{"a", "b", "a"};
  for (const std::string& key : keys) {
    builder.AddKey(key);
  }
  EXPECT_EQ(builder.KeyCount(), 3U);
  EXPECT_EQ(builder.Finish(), BloomFilter::Build(keys, 10U));
}

// 收集器拥有键副本，调用者复用和修改输入缓冲区不会改变已收集内容。
TEST(BloomFilterBuilderTest, OwnsCopiesOfAddedKeys) {
  BloomFilterBuilder builder(10U);
  std::string buffer = "first";
  builder.AddKey(buffer);
  buffer = "second";
  builder.AddKey(buffer);
  buffer.assign(128U, 'x');
  const std::vector<std::string> expected{"first", "second"};
  EXPECT_EQ(builder.KeyCount(), 2U);
  EXPECT_EQ(builder.Finish(), BloomFilter::Build(expected, 10U));
}

// Finish 可重复调用且允许继续添加；Reset 清空去重状态并保留原位数配置。
TEST(BloomFilterBuilderTest, FinishPreservesKeysAndResetAllowsReuse) {
  BloomFilterBuilder builder(20U);
  builder.AddKey("same");
  const std::string first = builder.Finish();
  EXPECT_EQ(builder.Finish(), first);
  EXPECT_EQ(builder.KeyCount(), 1U);
  builder.AddKey("same");
  EXPECT_EQ(builder.KeyCount(), 1U);
  builder.AddKey("next");
  const std::vector<std::string> combined{"same", "next"};
  EXPECT_EQ(builder.Finish(), BloomFilter::Build(combined, 20U));
  builder.Reset();
  EXPECT_EQ(builder.KeyCount(), 0U);
  EXPECT_TRUE(builder.Finish().empty());
  builder.AddKey("next");
  const std::vector<std::string> reused{"next"};
  EXPECT_EQ(builder.KeyCount(), 1U);
  EXPECT_EQ(builder.Finish(), BloomFilter::Build(reused, 20U));
  builder.Reset();
  builder.Reset();
  builder.AddKey(std::string_view{});
  builder.AddKey(std::string_view{});
  EXPECT_EQ(builder.KeyCount(), 1U);
  EXPECT_TRUE(BloomFilter::MayContain(std::string_view{}, builder.Finish()));
}

// 禁用时 AddKey 完全忽略所有输入，Reset 和重复 Finish 仍保持空状态。
TEST(BloomFilterBuilderTest, DisabledBuilderIgnoresAllKeys) {
  BloomFilterBuilder builder(0U);
  for (const std::string& key :
       std::vector<std::string>{"", "key", std::string("a\0b", 3)}) {
    builder.AddKey(key);
    builder.AddKey(key);
  }
  EXPECT_EQ(builder.KeyCount(), 0U);
  EXPECT_TRUE(builder.Finish().empty());
  EXPECT_TRUE(BloomFilter::MayContain("missing", builder.Finish()));
  builder.Reset();
  builder.AddKey("after-reset");
  EXPECT_EQ(builder.KeyCount(), 0U);
  EXPECT_TRUE(builder.Finish().empty());
}

// 强制门禁：十万个已插入键零假阴性，十万个不相交键的实测假阳性率不超 1.5%。
TEST(BloomFilterTest, HundredThousandKeysMeetFalsePositiveRateGate) {
  constexpr std::size_t kKeyCount = 100000U;
  constexpr std::size_t kProbeCount = 100000U;
  std::vector<std::string> keys;
  keys.reserve(kKeyCount);
  for (std::size_t index = 0U; index < kKeyCount; ++index) {
    keys.push_back(std::string("present/") + std::to_string(index));
  }
  const std::string filter = BloomFilter::Build(keys, 10U);
  ASSERT_EQ(filter.size(), 125001U);
  ASSERT_EQ(static_cast<unsigned char>(filter.back()), 6U);
  std::size_t false_negatives = 0U;
  for (const std::string& key : keys) {
    if (!BloomFilter::MayContain(key, filter)) {
      ++false_negatives;
    }
  }
  EXPECT_EQ(false_negatives, 0U);

  // 两组使用不同前缀，保证每一个探测键都没有插入，不依赖随机数或外部数据。
  std::size_t false_positives = 0U;
  for (std::size_t index = 0U; index < kProbeCount; ++index) {
    const std::string absent = std::string("absent/") + std::to_string(index);
    if (BloomFilter::MayContain(absent, filter)) {
      ++false_positives;
    }
  }
  const double false_positive_rate =
      static_cast<double>(false_positives) / static_cast<double>(kProbeCount);
  RecordProperty("false_negatives", std::to_string(false_negatives));
  RecordProperty("false_positives", std::to_string(false_positives));
  RecordProperty("false_positive_rate", std::to_string(false_positive_rate));
  EXPECT_LE(false_positive_rate, 0.015)
      << "假阳性数=" << false_positives << "，探测数=" << kProbeCount;
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
