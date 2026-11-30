// 提供 CRC32C（Castagnoli）校验接口，用于检查日志和数据块的字节完整性。
// Extend 支持分段输入，Value 从头计算；指针和 string_view 接口都直接读取原数据。
// Mask/Unmask 沿用 LevelDB 的可逆变换，便于把校验值嵌入还要参与 CRC 的记录中。
#ifndef NEXUSKV_COMMON_CRC32_H_
#define NEXUSKV_COMMON_CRC32_H_

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace nexuskv::crc32 {

// init_crc 是上一段已返回的 CRC，可直接续算下一段，无需拼接或复制数据。
// n == 0 时保留原校验值，data 可为空；n > 0 时 data 指向至少 n 字节可读数据。
std::uint32_t Extend(std::uint32_t init_crc, const char* data, std::size_t n);

// string_view 仅提供指针和长度，转发到同一算法，不生成临时字符串。
// inline 允许在头文件中定义这些小包装函数，供多个编译单元包含。
inline std::uint32_t Extend(std::uint32_t init_crc, std::string_view data) {
  return Extend(init_crc, data.data(), data.size());
}

// 从初始 CRC 0 开始就是整段校验；显式长度也支持包含 '\0' 的二进制数据。
inline std::uint32_t Value(const char* data, std::size_t n) {
  return Extend(0, data, n);
}

// 视图重载同样只借用数据，保持与指针加长度接口一致。
inline std::uint32_t Value(std::string_view data) {
  return Value(data.data(), data.size());
}

// CRC 有线性规律，原样嵌入自身校验值再做外层 CRC 时可能产生抵消。
// 使用 LevelDB 的固定常数 0xa282ead8u 配合位旋转打散这种关系；它是可逆编码。
constexpr std::uint32_t kMaskDelta = 0xa282ead8u;

// 将 32 位 CRC 右旋 15 位（低 15 位绕回高位），再加常数，按无符号整数自然回绕。
// noexcept 表示这些纯整数运算不会抛出异常。
inline std::uint32_t Mask(std::uint32_t crc) noexcept {
  return ((crc >> 15U) | (crc << 17U)) + kMaskDelta;
}

// 逆变换先减去常数，再左旋 15 位（等价于右旋 17 位），恢复原始 CRC。
inline std::uint32_t Unmask(std::uint32_t masked_crc) noexcept {
  const std::uint32_t rotated = masked_crc - kMaskDelta;
  return (rotated >> 17U) | (rotated << 15U);
}

}  // namespace nexuskv::crc32

#endif  // NEXUSKV_COMMON_CRC32_H_
