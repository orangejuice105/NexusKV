#include "nexuskv/storage/bloom_filter.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace nexuskv {
namespace {

constexpr std::size_t kMaxProbes = 30U;

// 与 LevelDB 的 Hash(key, 0xbc9f1d34) 一致，所有混合运算按 32 位回绕。
std::uint32_t Hash(std::string_view key) noexcept {
  constexpr std::uint32_t kSeed = 0xbc9f1d34u;
  constexpr std::uint32_t kMultiplier = 0xc6a4a793u;
  std::uint32_t h =
      kSeed ^ (static_cast<std::uint32_t>(key.size()) * kMultiplier);
  const char* data = key.data();
  std::size_t remaining = key.size();

  while (remaining >= 4U) {
    // 先 memcpy 到字节数组，再按小端组装，兼容任意主机端序。
    // 不将输入强转为整数指针，避免未对齐读取和严格别名未定义行为。
    unsigned char bytes[4];
    std::memcpy(bytes, data, sizeof(bytes));
    const std::uint32_t word =
        static_cast<std::uint32_t>(bytes[0]) |
        (static_cast<std::uint32_t>(bytes[1]) << 8U) |
        (static_cast<std::uint32_t>(bytes[2]) << 16U) |
        (static_cast<std::uint32_t>(bytes[3]) << 24U);
    h += word;
    h *= kMultiplier;
    h ^= h >> 16U;
    data += 4U;
    remaining -= 4U;
  }

  // 尾部先转为无符号字节再提升，避免 char 有符号时发生符号扩展。
  // 空视图直接走 default，不解引用可能为空的 data 指针。
  switch (remaining) {
    case 3U:
      h += static_cast<std::uint32_t>(static_cast<unsigned char>(data[2]))
           << 16U;
      [[fallthrough]];
    case 2U:
      h += static_cast<std::uint32_t>(static_cast<unsigned char>(data[1]))
           << 8U;
      [[fallthrough]];
    case 1U:
      h += static_cast<std::uint32_t>(static_cast<unsigned char>(data[0]));
      h *= kMultiplier;
      h ^= h >> 24U;
      break;
    default:
      break;
  }
  return h;
}

}  // 匿名命名空间

std::string BloomFilter::Build(const std::vector<std::string_view>& keys,
                               std::size_t bits_per_key) {
  // 空集合按本项目契约编码为空串，与禁用状态一样允许查询回源。
  if (bits_per_key == 0U || keys.empty()) {
    return {};
  }

  // 同时保护乘法和后续的加七圆整，避免位数回绕后生成错误过滤器。
  if (bits_per_key >
      (std::numeric_limits<std::size_t>::max() - 7U) / keys.size()) {
    throw std::length_error("布隆过滤器位数超出可表示范围");
  }
  const std::size_t k = std::clamp(
      static_cast<std::size_t>(static_cast<double>(bits_per_key) * 0.69),
      std::size_t{1U}, kMaxProbes);
  std::size_t bits = std::max<std::size_t>(keys.size() * bits_per_key, 64U);
  const std::size_t bytes = (bits + 7U) / 8U;
  bits = bytes * 8U;

  // 最后一字节保存 k，不参与位图取模；所有位初始为零。
  std::string filter(bytes + 1U, '\0');
  filter[bytes] = static_cast<char>(k);
  for (const std::string_view key : keys) {
    std::uint32_t h = Hash(key);
    // Kirsch-Mitzenmacher 双哈希：右旋 17 位生成步长，减少重复哈希成本。
    const std::uint32_t delta = (h >> 17U) | (h << 15U);
    for (std::size_t probe = 0U; probe < k; ++probe) {
      const std::size_t bitpos = h % bits;
      const std::size_t byte_index = bitpos / 8U;
      const auto byte = static_cast<unsigned char>(filter[byte_index]);
      filter[byte_index] =
          static_cast<char>(byte | (1U << (bitpos % 8U)));
      h += delta;
    }
  }
  return filter;
}

std::string BloomFilter::Build(const std::vector<std::string>& keys,
                               std::size_t bits_per_key) {
  if (bits_per_key == 0U || keys.empty()) {
    return {};
  }
  std::vector<std::string_view> views;
  views.reserve(keys.size());
  for (const std::string& key : keys) {
    views.emplace_back(key);
  }
  return Build(views, bits_per_key);
}

bool BloomFilter::MayContain(std::string_view key,
                             std::string_view filter_data) noexcept {
  if (filter_data.size() < 2U) {
    return true;
  }
  const auto k = static_cast<unsigned char>(filter_data.back());
  // 未知编码保守放行，为后续新增过滤算法或保留编码保持兼容性。
  if (k == 0U || k > kMaxProbes) {
    return true;
  }
  const std::size_t bytes = filter_data.size() - 1U;
  if (bytes > std::numeric_limits<std::size_t>::max() / 8U) {
    return true;
  }
  const std::size_t bits = bytes * 8U;
  std::uint32_t h = Hash(key);
  const std::uint32_t delta = (h >> 17U) | (h << 15U);
  for (std::size_t probe = 0U; probe < k; ++probe) {
    const std::size_t bitpos = h % bits;
    const auto byte = static_cast<unsigned char>(filter_data[bitpos / 8U]);
    if ((byte & (1U << (bitpos % 8U))) == 0U) {
      return false;
    }
    h += delta;
  }
  return true;
}

BloomFilterBuilder::BloomFilterBuilder(std::size_t bits_per_key) noexcept
    : bits_per_key_(bits_per_key) {}

void BloomFilterBuilder::AddKey(std::string_view user_key) {
  // 通过容器是否为空判断首个键，确保首个空键不会被错误跳过。
  if (bits_per_key_ == 0U ||
      (!keys_.empty() && keys_.back() == user_key)) {
    return;
  }
  keys_.emplace_back(user_key);
}

std::string BloomFilterBuilder::Finish() const {
  return BloomFilter::Build(keys_, bits_per_key_);
}

void BloomFilterBuilder::Reset() { keys_.clear(); }

std::size_t BloomFilterBuilder::KeyCount() const noexcept {
  return keys_.size();
}

}  // 命名空间 nexuskv
