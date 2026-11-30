#include "nexuskv/storage/internal_key.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace nexuskv {
namespace {

// 覆盖空键、二进制键、两种类型以及序号上下界的完整往返。
TEST(InternalKeyTest, RoundTripIncludesBinaryKeysAndSequenceBounds) {
  const std::vector<std::string> keys{
      "", "plain", std::string("a\0b\0", 4), std::string("\x80\xff", 2)};
  const std::array<std::uint64_t, 3> sequences{0, 1, kMaxSequenceNumber};
  const std::array<ValueType, 2> types{ValueType::kDelete, ValueType::kPut};
  for (const auto& user_key : keys) {
    for (const std::uint64_t sequence : sequences) {
      for (const ValueType type : types) {
        const InternalKey original(user_key, sequence, type);
        const std::string encoded = original.Encode();
        ASSERT_EQ(encoded.size(), user_key.size() + 8U);
        ParsedInternalKey parsed;
        ASSERT_TRUE(InternalKey::DecodeFrom(encoded, &parsed));
        EXPECT_EQ(parsed.user_key, user_key);
        EXPECT_EQ(parsed.seq_no, sequence);
        EXPECT_EQ(parsed.type, type);
        // 解析视图直接引用输入，而拥有式解码另存一份用户键。
        EXPECT_EQ(parsed.user_key.data(), encoded.data());
        InternalKey decoded;
        ASSERT_TRUE(InternalKey::Decode(encoded, &decoded).ok());
        EXPECT_EQ(decoded.user_key(), user_key);
        EXPECT_EQ(decoded.seq_no(), sequence);
        EXPECT_EQ(decoded.type(), type);
        EXPECT_EQ(decoded.Encode(), encoded);
        std::string appended = "prefix";
        original.EncodeTo(&appended);
        EXPECT_EQ(appended, std::string("prefix") + encoded);
      }
    }
  }
}

// 固定字节向量验证操作编号、标签打包及小端编码，而非仅验证自洽往返。
TEST(InternalKeyTest, TagHasLevelDbCompatibleLittleEndianBytes) {
  EXPECT_EQ(static_cast<std::uint8_t>(ValueType::kDelete), 0U);
  EXPECT_EQ(static_cast<std::uint8_t>(ValueType::kPut), 1U);
  EXPECT_EQ(PackSequenceAndType(0, ValueType::kDelete), 0U);
  EXPECT_EQ(PackSequenceAndType(kMaxSequenceNumber, ValueType::kPut),
            0xffffffffffffff01ULL);
  constexpr std::uint64_t kSequence = 0x01020304050607ULL;
  EXPECT_EQ(PackSequenceAndType(kSequence, ValueType::kPut),
            0x0102030405060701ULL);
  const std::string expected =
      std::string("k\0", 2) + std::string("\x01\x07\x06\x05\x04\x03\x02\x01", 8);
  EXPECT_EQ(InternalKey(std::string("k\0", 2), kSequence, ValueType::kPut).Encode(),
            expected);
  // 从非对齐位置解码，确保实现没有依赖整数指针强转。
  const std::string unaligned = std::string("x") + expected;
  ParsedInternalKey parsed;
  ASSERT_TRUE(InternalKey::DecodeFrom(std::string_view(unaligned).substr(1),
                                      &parsed));
  EXPECT_EQ(parsed.seq_no, kSequence);
}

// 所有短编码和未知类型均被拒绝，失败不得破坏先前的输出内容。
TEST(InternalKeyTest, RejectsTruncatedTagsAndUnknownTypes) {
  const InternalKey original("retained", 42, ValueType::kDelete);
  InternalKey decoded = original;
  ParsedInternalKey parsed{"retained", 42, ValueType::kDelete};
  std::vector<std::string> corrupt;
  for (std::size_t length = 0; length < 8U; ++length) {
    corrupt.emplace_back(length, '\0');
  }
  for (const unsigned int invalid_type : {2U, 127U, 255U}) {
    std::string encoded = InternalKey("key", 7, ValueType::kPut).Encode();
    encoded[3] = static_cast<char>(static_cast<unsigned char>(invalid_type));
    corrupt.push_back(encoded);
  }
  for (const auto& encoded : corrupt) {
    EXPECT_FALSE(InternalKey::DecodeFrom(encoded, &parsed));
    EXPECT_EQ(parsed.user_key, "retained");
    EXPECT_EQ(parsed.seq_no, 42U);
    EXPECT_EQ(parsed.type, ValueType::kDelete);
    EXPECT_TRUE(InternalKey::Decode(encoded, &decoded).IsCorruption());
    EXPECT_EQ(decoded.Encode(), original.Encode());
  }
  EXPECT_FALSE(InternalKey::DecodeFrom(original.Encode(), nullptr));
  EXPECT_TRUE(InternalKey::Decode(original.Encode(), nullptr).IsCorruption());
}

// 验证用户键升序、同键序号降序和同序号写入优先这三层规则。
TEST(InternalKeyTest, ComparatorOrdersUserBytesAndDescendingFullTags) {
  const std::vector<InternalKey> expected{
      InternalKey("", 0, ValueType::kPut),
      InternalKey(std::string("\0", 1), 0, ValueType::kPut),
      InternalKey("a", kMaxSequenceNumber, ValueType::kDelete),
      InternalKey("a", 9, ValueType::kPut),
      InternalKey("a", 9, ValueType::kDelete),
      InternalKey("a", 0, ValueType::kPut),
      InternalKey(std::string("a\0", 2), 0, ValueType::kPut),
      InternalKey("aa", 0, ValueType::kPut),
      InternalKey("b", 0, ValueType::kPut),
      InternalKey(std::string("\x7f", 1), 0, ValueType::kPut),
      InternalKey(std::string("\x80", 1), 0, ValueType::kPut),
      InternalKey(std::string("\xff", 1), 0, ValueType::kPut)};
  std::vector<InternalKey> sorted(expected.rbegin(), expected.rend());
  std::sort(sorted.begin(), sorted.end(), InternalKeyComparator{});
  for (std::size_t index = 0; index < expected.size(); ++index) {
    EXPECT_EQ(sorted[index].Encode(), expected[index].Encode());
    EXPECT_EQ(InternalKeyComparator::Compare(expected[index], expected[index]), 0);
    if (index != 0U) {
      EXPECT_LT(InternalKeyComparator::Compare(expected[index - 1U],
                                               expected[index]), 0);
      EXPECT_GT(InternalKeyComparator::Compare(expected[index],
                                               expected[index - 1U]), 0);
    }
  }
}

// 对多种键、序号与类型的笛卡尔积逐对比较，确保三种比较入口完全一致。
TEST(InternalKeyTest, EncodedAndStructuredComparisonsAgreeForEveryPair) {
  const std::vector<std::string> keys{
      "", std::string("\0", 1), "a", std::string("a\0", 2),
      std::string("\xff", 1)};
  const std::array<std::uint64_t, 4> sequences{0, 1, 256, kMaxSequenceNumber};
  const std::array<ValueType, 2> types{ValueType::kDelete, ValueType::kPut};
  std::vector<InternalKey> internal_keys;
  for (const auto& key : keys) {
    for (const std::uint64_t sequence : sequences) {
      for (const ValueType type : types) {
        internal_keys.emplace_back(key, sequence, type);
      }
    }
  }
  for (const auto& a : internal_keys) {
    for (const auto& b : internal_keys) {
      const int expected = InternalKeyComparator::Compare(a, b);
      EXPECT_EQ(InternalKeyComparator::CompareEncoded(a.Encode(), b.Encode()),
                expected);
      EXPECT_EQ(InternalKeyComparator::Compare(
                    ParsedInternalKey{a.user_key(), a.seq_no(), a.type()},
                    ParsedInternalKey{b.user_key(), b.seq_no(), b.type()}),
                expected);
    }
  }
}

// 损坏编码仍有确定的比较顺序，避免比较器对异常输入产生循环关系。
TEST(InternalKeyTest, CorruptEncodedKeysHaveDeterministicOrdering) {
  const std::string valid = InternalKey("z", 1, ValueType::kPut).Encode();
  EXPECT_LT(InternalKeyComparator::CompareEncoded(valid, "a"), 0);
  EXPECT_GT(InternalKeyComparator::CompareEncoded("a", valid), 0);
  EXPECT_LT(InternalKeyComparator::CompareEncoded("a", "b"), 0);
  EXPECT_EQ(InternalKeyComparator::CompareEncoded("a", "a"), 0);
}

// 使用真实的有序版本集合验证查找边界，包含同序号墓碑与超范围快照。
TEST(InternalKeyTest, LookupEncodingSelectsNewestVisibleVersion) {
  const std::vector<InternalKey> versions{
      InternalKey("key", 30, ValueType::kPut),
      InternalKey("key", 20, ValueType::kPut),
      InternalKey("key", 20, ValueType::kDelete),
      InternalKey("key", 10, ValueType::kDelete),
      InternalKey("next", 0, ValueType::kPut)};
  const std::array<std::uint64_t, 9> snapshots{
      std::numeric_limits<std::uint64_t>::max(), kMaxSequenceNumber,
      30, 29, 20, 19, 10, 9, 0};
  const std::array<std::size_t, 9> expected_indices{0, 0, 0, 1, 1, 3, 3, 4, 4};
  for (std::size_t index = 0; index < snapshots.size(); ++index) {
    const std::string lookup = InternalKey::EncodeLookupKey("key", snapshots[index]);
    ParsedInternalKey parsed;
    ASSERT_TRUE(InternalKey::DecodeFrom(lookup, &parsed));
    EXPECT_EQ(parsed.type, ValueType::kPut);
    EXPECT_EQ(parsed.seq_no, std::min(snapshots[index], kMaxSequenceNumber));
    const auto found = std::lower_bound(
        versions.begin(), versions.end(), lookup,
        [](const InternalKey& candidate, const std::string& target) {
          return InternalKeyComparator::CompareEncoded(candidate.Encode(),
                                                        target) < 0;
        });
    ASSERT_NE(found, versions.end());
    EXPECT_EQ(found->Encode(), versions[expected_indices[index]].Encode());
  }
}

// 日志表示应保留二进制键、序号与类型的信息。
TEST(InternalKeyTest, DebugStringRepresentsBinaryKeyAndMetadata) {
  const std::string debug =
      InternalKey(std::string("a\0\xff", 3), 42, ValueType::kDelete).DebugString();
  EXPECT_NE(debug.find("6100ff"), std::string::npos);
  EXPECT_NE(debug.find("42"), std::string::npos);
  EXPECT_NE(debug.find("kDelete"), std::string::npos);
  EXPECT_NE(InternalKey("", 0, ValueType::kPut).DebugString().find("kPut"),
            std::string::npos);
}

}  // 命名空间
}  // namespace nexuskv
