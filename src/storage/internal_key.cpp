#include "nexuskv/storage/internal_key.h"

#include <array>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <utility>

namespace nexuskv {
namespace {

constexpr std::size_t kTagBytes = sizeof(std::uint64_t);

// 将字节比较结果归一化，调用者只需要依赖负数、零、正数的含义。
int CompareBytes(std::string_view a, std::string_view b) noexcept {
  const int result = a.compare(b);
  return result < 0 ? -1 : (result > 0 ? 1 : 0);
}

}  // 命名空间

std::uint64_t PackSequenceAndType(std::uint64_t seq_no,
                                  ValueType type) noexcept {
  assert(seq_no <= kMaxSequenceNumber);
  assert(type == ValueType::kDelete || type == ValueType::kPut);
  return (seq_no << 8U) | static_cast<std::uint8_t>(type);
}

InternalKey::InternalKey(std::string_view user_key, std::uint64_t seq_no,
                         ValueType type)
    : user_key_(user_key), seq_no_(seq_no), type_(type) {
  assert(seq_no <= kMaxSequenceNumber);
  assert(type == ValueType::kDelete || type == ValueType::kPut);
}

std::string InternalKey::Encode() const {
  std::string encoded;
  EncodeTo(&encoded);
  return encoded;
}

void InternalKey::EncodeTo(std::string* dst) const {
  assert(dst != nullptr);
  const std::uint64_t tag = PackSequenceAndType(seq_no_, type_);
  std::array<unsigned char, kTagBytes> bytes{};
  // 显式拆成小端字节，因此编码不依赖主机端序。
  for (std::size_t index = 0; index < bytes.size(); ++index) {
    bytes[index] = static_cast<unsigned char>((tag >> (8U * index)) & 0xffU);
  }
  dst->append(user_key_);
  const std::size_t offset = dst->size();
  dst->resize(offset + bytes.size());
  // 不把字符缓冲区强转成整数指针，避免未对齐访问和严格别名问题。
  std::memcpy(dst->data() + offset, bytes.data(), bytes.size());
}

bool InternalKey::DecodeFrom(std::string_view encoded,
                             ParsedInternalKey* out) noexcept {
  if (out == nullptr || encoded.size() < kTagBytes) {
    return false;
  }
  std::array<unsigned char, kTagBytes> bytes{};
  const std::size_t user_key_size = encoded.size() - kTagBytes;
  std::memcpy(bytes.data(), encoded.data() + user_key_size, bytes.size());
  std::uint64_t tag = 0;
  for (std::size_t index = 0; index < bytes.size(); ++index) {
    tag |= static_cast<std::uint64_t>(bytes[index]) << (8U * index);
  }
  const auto type = static_cast<std::uint8_t>(tag & 0xffU);
  if (type > static_cast<std::uint8_t>(ValueType::kPut)) {
    return false;
  }
  *out = ParsedInternalKey{encoded.substr(0, user_key_size), tag >> 8U,
                           static_cast<ValueType>(type)};
  return true;
}

Status InternalKey::Decode(std::string_view encoded, InternalKey* out) {
  ParsedInternalKey parsed;
  if (out == nullptr || !DecodeFrom(encoded, &parsed)) {
    return Status::Corruption("内部键编码损坏或输出指针为空");
  }
  // 先复制再赋值，允许 encoded 借用 out 原来持有的用户键存储。
  InternalKey decoded(parsed.user_key, parsed.seq_no, parsed.type);
  *out = std::move(decoded);
  return Status::OK();
}

std::string InternalKey::EncodeLookupKey(std::string_view user_key,
                                        std::uint64_t snapshot_seq) {
  const std::uint64_t sequence = snapshot_seq > kMaxSequenceNumber
                                     ? kMaxSequenceNumber
                                     : snapshot_seq;
  return InternalKey(user_key, sequence, ValueType::kPut).Encode();
}

std::string InternalKey::DebugString() const {
  constexpr char kHexDigits[] = "0123456789abcdef";
  std::string result = "user_key=0x";
  for (const char character : user_key_) {
    const auto byte = static_cast<unsigned char>(character);
    result.push_back(kHexDigits[static_cast<std::size_t>(byte >> 4U)]);
    result.push_back(kHexDigits[static_cast<std::size_t>(byte & 0x0fU)]);
  }
  result += " seq_no=";
  result += std::to_string(seq_no_);
  result += type_ == ValueType::kPut ? " type=kPut" : " type=kDelete";
  return result;
}

int InternalKeyComparator::Compare(const ParsedInternalKey& a,
                                   const ParsedInternalKey& b) noexcept {
  const int user_order = CompareBytes(a.user_key, b.user_key);
  if (user_order != 0) {
    return user_order;
  }
  const std::uint64_t a_tag = PackSequenceAndType(a.seq_no, a.type);
  const std::uint64_t b_tag = PackSequenceAndType(b.seq_no, b.type);
  return a_tag > b_tag ? -1 : (a_tag < b_tag ? 1 : 0);
}

int InternalKeyComparator::Compare(const InternalKey& a,
                                   const InternalKey& b) noexcept {
  return Compare(ParsedInternalKey{a.user_key(), a.seq_no(), a.type()},
                 ParsedInternalKey{b.user_key(), b.seq_no(), b.type()});
}

int InternalKeyComparator::CompareEncoded(std::string_view a,
                                          std::string_view b) noexcept {
  ParsedInternalKey parsed_a;
  ParsedInternalKey parsed_b;
  const bool a_valid = InternalKey::DecodeFrom(a, &parsed_a);
  const bool b_valid = InternalKey::DecodeFrom(b, &parsed_b);
  if (a_valid && b_valid) {
    return Compare(parsed_a, parsed_b);
  }
  if (a_valid != b_valid) {
    return a_valid ? -1 : 1;
  }
  return CompareBytes(a, b);
}

}  // namespace nexuskv
