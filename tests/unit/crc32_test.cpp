// 用标准向量验证 CRC32C 的具体数值，避免把其他 CRC32 变体误当作 Castagnoli。
// 覆盖分段续算、二进制输入、空指针零长度以及单个位翻转后的检测效果。
// 同时核对 LevelDB 风格掩码的可逆性与旋转方向。
#include "nexuskv/common/crc32.h"

#include <array>
#include <cstring>
#include <string_view>

#include <gtest/gtest.h>

namespace nexuskv::crc32 {
namespace {

// 验证空字符串和默认空视图的 CRC32C 都为 0。
TEST(Crc32Test, EmptyInputVector) {
  EXPECT_EQ(Value(""), 0x00000000u);
  EXPECT_EQ(Value(std::string_view{}), 0x00000000u);
}

// 验证标准字符串 123456789 的 CRC32C 为已知值，两种入参接口结果一致。
TEST(Crc32Test, StandardCheckString) {
  EXPECT_EQ(Value("123456789"), 0xe3069283u);
  EXPECT_EQ(Value("123456789", 9), 0xe3069283u);
}

// 验证 RFC 3720 中 32 个全零字节的已知校验值。
TEST(Crc32Test, Rfc3720AllZeroBytes) {
  const std::array<char, 32> data{};
  EXPECT_EQ(Value(data.data(), data.size()), 0x8a9136aau);
}

// 验证 RFC 3720 中 32 个 0xff 字节的已知校验值。
TEST(Crc32Test, Rfc3720AllOneBytes) {
  std::array<char, 32> data{};
  std::memset(data.data(), 0xff, data.size());
  EXPECT_EQ(Value(data.data(), data.size()), 0x62a8ab43u);
}

// 验证 RFC 3720 中字节值从 0 到 31 递增的已知校验值。
TEST(Crc32Test, Rfc3720AscendingBytes) {
  std::array<char, 32> data{};
  for (std::size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<char>(i);
  }
  EXPECT_EQ(Value(data.data(), data.size()), 0x46dd794eu);
}

// 验证 RFC 3720 中字节值从 31 到 0 递减的已知校验值。
TEST(Crc32Test, Rfc3720DescendingBytes) {
  std::array<char, 32> data{};
  for (std::size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<char>(data.size() - 1 - i);
  }
  EXPECT_EQ(Value(data.data(), data.size()), 0x113fdb5cu);
}

// 验证把标准字符串分成三段连续校验，结果与整段标准值一致。
TEST(Crc32Test, ExtendMatchesKnownVectorAcrossThreeSegments) {
  std::uint32_t crc = Value("123");
  crc = Extend(crc, "456");
  crc = Extend(crc, "789");
  EXPECT_EQ(crc, 0xe3069283u);
}

// 验证包含全部字节值的二进制数据在多个种子、所有两段切分位置下都等价于整段校验。
TEST(Crc32Test, EveryBinarySplitMatchesWholeInputForMultipleSeeds) {
  std::array<std::uint8_t, 256> data{};
  for (std::size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<std::uint8_t>(i);
  }
  const std::string_view input(reinterpret_cast<const char*>(data.data()),
                               data.size());
  const std::array<std::uint32_t, 3> seeds{0u, 0xffffffffu, 0x12345678u};
  EXPECT_EQ(Value(input), Value(input.data(), input.size()));
  for (const std::uint32_t seed : seeds) {
    SCOPED_TRACE(seed);
    const std::uint32_t expected = Extend(seed, input);
    for (std::size_t split = 0; split <= input.size(); ++split) {
      SCOPED_TRACE(split);
      const std::uint32_t prefix = Extend(seed, input.substr(0, split));
      EXPECT_EQ(Extend(prefix, input.substr(split)), expected);
    }
  }
}

// 验证零长度输入不改变种子，且空指针、普通指针和空视图都可使用。
TEST(Crc32Test, ZeroLengthPreservesSeedWithoutDereferencingData) {
  const std::array<std::uint32_t, 4> seeds{
      0u, 1u, 0x12345678u, 0xffffffffu};
  EXPECT_EQ(Value(nullptr, 0), 0u);
  for (const std::uint32_t seed : seeds) {
    SCOPED_TRACE(seed);
    EXPECT_EQ(Extend(seed, nullptr, 0), seed);
    EXPECT_EQ(Extend(seed, "ignored", 0), seed);
    EXPECT_EQ(Extend(seed, std::string_view{}), seed);
  }
}

// 验证测试数据中任意单个位被翻转后，校验值都会发生变化。
TEST(Crc32Test, DetectsEverySingleBitFlip) {
  std::array<std::uint8_t, 32> data{};
  for (std::size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<std::uint8_t>(i);
  }
  const std::uint32_t original =
      Value(reinterpret_cast<const char*>(data.data()), data.size());
  for (std::size_t i = 0; i < data.size(); ++i) {
    SCOPED_TRACE(i);
    for (unsigned int bit = 0; bit < 8U; ++bit) {
      SCOPED_TRACE(bit);
      auto changed = data;
      changed[i] = static_cast<std::uint8_t>(changed[i] ^ (1U << bit));
      EXPECT_NE(Value(reinterpret_cast<const char*>(changed.data()),
                      changed.size()),
                original);
    }
  }
}

// 验证边界值和一批伪随机值的掩码互逆关系，包括连续两次掩码后的还原。
TEST(Crc32Test, MaskAndUnmaskAreMutualInverses) {
  const std::array<std::uint32_t, 7> values{
      0u, 1u, 0xffffffffu, 0x80000000u, 0xe3069283u, 0x12345678u,
      kMaskDelta};
  for (const std::uint32_t crc : values) {
    SCOPED_TRACE(crc);
    EXPECT_EQ(Unmask(Mask(crc)), crc);
    EXPECT_EQ(Mask(Unmask(crc)), crc);
    EXPECT_EQ(Unmask(Unmask(Mask(Mask(crc)))), crc);
  }
  std::uint32_t crc = 0;
  for (unsigned int i = 0; i < 1024U; ++i) {
    crc = crc * 1664525U + 1013904223U;
    EXPECT_EQ(Unmask(Mask(crc)), crc);
    EXPECT_EQ(Mask(Unmask(crc)), crc);
  }
}

// 验证掩码使用 LevelDB 的右旋 15 位方向，避免旋转写反后仍能通过互逆测试。
TEST(Crc32Test, MaskMatchesLevelDbRotationDirection) {
  EXPECT_EQ(Mask(1U), (1U << 17U) + kMaskDelta);
  EXPECT_EQ(Mask(0x8000U), 1U + kMaskDelta);
}

// 验证掩码会改变所测校验值，并确认零校验值映射到固定掩码常数。
TEST(Crc32Test, MaskChangesKnownChecksums) {
  EXPECT_EQ(Mask(0), kMaskDelta);
  const std::uint32_t crc = Value("foo");
  EXPECT_NE(Mask(crc), crc);
  EXPECT_NE(Mask(Mask(crc)), crc);
}

}  // namespace
}  // namespace nexuskv::crc32
