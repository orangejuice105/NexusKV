// 实现 CRC32C 的可移植逐字节查表算法，使用 Castagnoli 多项式。
// 查找表在编译期生成，运行时每个字节只需一次查表和少量位运算。
// 通过恢复上一段的内部状态，支持不拼接数据的流式分段校验。
#include "nexuskv/common/crc32.h"

#include <array>

namespace nexuskv::crc32 {
namespace {

// 0x82f63b78u 是 Castagnoli 多项式的反射形式，配合从低位到高位、右移的算法。
// 后缀 u 表示无符号常量，位运算按无符号规则进行。
constexpr std::uint32_t kPolynomial = 0x82f63b78u;

// 一个字节有 256 种取值；为每种值预先算好连续处理 8 位后的结果。
// constexpr 函数可参与编译期求值，std::array 则提供固定大小、无需堆分配的表。
constexpr std::array<std::uint32_t, 256> MakeTable() noexcept {
  std::array<std::uint32_t, 256> table{};
  for (std::size_t i = 0; i < table.size(); ++i) {
    std::uint32_t crc = static_cast<std::uint32_t>(i);
    for (unsigned int bit = 0; bit < 8U; ++bit) {
      // 低位为 1 时，右移后还需异或多项式；异或对应二进制多项式的加减。
      crc = (crc >> 1U) ^ ((crc & 1U) != 0U ? kPolynomial : 0U);
    }
    table[i] = crc;
  }
  return table;
}

// 这里的 constexpr 变量要求结果在编译期就确定，运行时无需首次初始化表。
constexpr auto kTable = MakeTable();

}  // namespace

// 直接遍历调用方给出的字节，不创建中间缓冲区；上一段结果就是下一段的种子。
std::uint32_t Extend(std::uint32_t init_crc, const char* data, std::size_t n) {
  // 空段不改变 CRC；提前返回让 nullptr + 零长度的调用完全不接触输入指针，
  // 避免空指针解引用，也无需为这个边界构造占位数据。
  if (n == 0) {
    return init_crc;
  }
  // 对外的 CRC 已做最终取反，先取反恢复内部状态，才能正确衔接上一段。
  std::uint32_t crc = ~init_crc;
  for (std::size_t i = 0; i < n; ++i) {
    // char 在部分平台是有符号类型；先转 unsigned char，保留原始的 0～255 字节值。
    const auto byte = static_cast<unsigned char>(data[i]);
    // 当前 CRC 的低 8 位与新字节异或后查表，一次完成原本需要的 8 轮位处理。
    const auto index = static_cast<std::size_t>(
        (crc ^ static_cast<std::uint32_t>(byte)) & 0xffU);
    crc = kTable[index] ^ (crc >> 8U);
  }
  // 再取反得到对外 CRC；整段计算与任意分段后连续 Extend 的结果一致。
  return ~crc;
}

}  // namespace nexuskv::crc32
