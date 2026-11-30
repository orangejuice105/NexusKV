// 布隆过滤器只排除一定不存在的用户键，可能命中时仍需读取 SSTable。
#ifndef NEXUSKV_STORAGE_BLOOM_FILTER_H_
#define NEXUSKV_STORAGE_BLOOM_FILTER_H_

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace nexuskv {

// 使用 LevelDB 的哈希算法及“位图字节 + 一字节哈希次数”编码。
// 键按完整字节序列处理，允许空键、内嵌零字节和任意二进制内容。
class BloomFilter {
 public:
  // bits_per_key 通常取 10；为零或键集合为空时返回空串，查询保守放行。
  // 非空集合至少分配 64 位；位数无法用 size_t 表示时抛出 length_error。
  static std::string Build(const std::vector<std::string_view>& keys,
                           std::size_t bits_per_key);

  // 拥有式字符串入口与视图入口产生完全相同的编码，不复制键内容。
  static std::string Build(const std::vector<std::string>& keys,
                           std::size_t bits_per_key);

  // false 表示一定不存在；true 表示可能存在，或编码缺失、使用保留的 k。
  // 查询不分配内存；长度不足两字节及 k 不在 [1, 30] 时均保守放行。
  static bool MayContain(std::string_view key,
                         std::string_view filter_data) noexcept;
};

// 为按用户键排序的 SSTable 收集键，连续的相同用户键只计入一次。
// 仅去重相邻键，不进行排序或全局去重；内部持有键副本，输入可立即复用。
class BloomFilterBuilder {
 public:
  // 为零时禁用收集，避免为过滤器保存任何用户键。
  explicit BloomFilterBuilder(std::size_t bits_per_key) noexcept;

  // 比较完整字节序列，连续的空键、二进制键也能正确去重。
  void AddKey(std::string_view user_key);

  // 生成独立编码，不清空已收集的键，可重复调用。
  std::string Finish() const;

  // 清空键并重置相邻去重状态，保留 bits_per_key 配置以便复用。
  void Reset();

  // 返回经过相邻去重后实际保存的键数；禁用时始终为零。
  std::size_t KeyCount() const noexcept;

 private:
  std::size_t bits_per_key_;
  std::vector<std::string> keys_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_STORAGE_BLOOM_FILTER_H_
