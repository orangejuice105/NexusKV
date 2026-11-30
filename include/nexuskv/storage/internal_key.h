// 内部键在用户键后追加八字节标签，统一多版本排序与快照查找规则。
#ifndef NEXUSKV_STORAGE_INTERNAL_KEY_H_
#define NEXUSKV_STORAGE_INTERNAL_KEY_H_

#include <cstdint>
#include <string>
#include <string_view>

#include "nexuskv/common/status.h"

namespace nexuskv {

// 编号与 WAL 操作类型一致；相同序号下，写入记录排在删除记录之前。
enum class ValueType : std::uint8_t { kDelete = 0, kPut = 1 };

// 标签的高 56 位保存序号，低 8 位保存操作类型。
constexpr std::uint64_t kMaxSequenceNumber = (1ULL << 56U) - 1U;

// 与 LevelDB 相同：调用者必须提供有效序号和类型，调试模式会检查前提。
std::uint64_t PackSequenceAndType(std::uint64_t seq_no,
                                  ValueType type) noexcept;

// 解析结果借用编码缓冲区；使用 user_key 时，原缓冲区必须仍然有效。
struct ParsedInternalKey {
  std::string_view user_key;
  std::uint64_t seq_no = 0;
  ValueType type = ValueType::kPut;
};

// 自行持有用户键，适合存入生命周期长于输入缓冲区的跳表节点。
class InternalKey {
 public:
  InternalKey() = default;
  InternalKey(std::string_view user_key, std::uint64_t seq_no, ValueType type);

  const std::string& user_key() const noexcept { return user_key_; }
  std::uint64_t seq_no() const noexcept { return seq_no_; }
  ValueType type() const noexcept { return type_; }

  // 返回独立编码；EncodeTo 在非空输出指针所指向的字符串末尾追加编码。
  std::string Encode() const;
  void EncodeTo(std::string* dst) const;

  // 拒绝过短编码、未知类型或空输出指针；失败时不改变输出对象。
  static bool DecodeFrom(std::string_view encoded,
                         ParsedInternalKey* out) noexcept;
  static Status Decode(std::string_view encoded, InternalKey* out);

  // 使用最大有效类型构造查找边界，超范围快照饱和到最大合法序号。
  static std::string EncodeLookupKey(std::string_view user_key,
                                     std::uint64_t snapshot_seq);

  // 以十六进制展示用户键，避免二进制字节干扰日志。
  std::string DebugString() const;

 private:
  std::string user_key_;
  std::uint64_t seq_no_ = 0;
  ValueType type_ = ValueType::kPut;
};

// 用户键按无符号字节字典序升序，同键的完整标签按数值降序。
struct InternalKeyComparator {
  static int Compare(const ParsedInternalKey& a,
                     const ParsedInternalKey& b) noexcept;
  static int Compare(const InternalKey& a, const InternalKey& b) noexcept;

  // 合法编码遵循内部键顺序；损坏编码排在合法编码之后，并按原始字节排序。
  static int CompareEncoded(std::string_view a, std::string_view b) noexcept;

  bool operator()(const InternalKey& a, const InternalKey& b) const noexcept {
    return Compare(a, b) < 0;
  }
};

}  // namespace nexuskv

#endif  // NEXUSKV_STORAGE_INTERNAL_KEY_H_
