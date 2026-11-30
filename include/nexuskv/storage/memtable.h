// 单写者、无锁多读者的追加式跳表；节点在整张表析构时才统一回收。
#ifndef NEXUSKV_STORAGE_MEMTABLE_H_
#define NEXUSKV_STORAGE_MEMTABLE_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "nexuskv/storage/internal_key.h"

namespace nexuskv {

// 区分“本表没有可见版本”和“本表的可见版本明确删除了此键”。
enum class LookupResult : std::uint8_t {
  kNotPresent = 0,
  kFound = 1,
  kDeleted = 2,
};

// 上层 write_mu_ 必须串行调用写接口；所有读接口均无需获取该互斥量。
// 析构前必须结束全部读写及迭代器访问；迭代器本身由使用它的线程独占。
class SkipListMemTable {
 private:
  struct Node;

 public:
  static constexpr int kMaxHeight = 12;
  static constexpr std::uint32_t kBranching = 4U;

  explicit SkipListMemTable(std::uint32_t seed = 0xdeadbeefU);
  ~SkipListMemTable();
  SkipListMemTable(const SkipListMemTable&) = delete;
  SkipListMemTable& operator=(const SkipListMemTable&) = delete;
  SkipListMemTable(SkipListMemTable&&) = delete;
  SkipListMemTable& operator=(SkipListMemTable&&) = delete;

  // 序号及类型必须合法；完整内部键不得重复，删除记录不保存传入的值。
  void Add(std::uint64_t seq_no, ValueType type, std::string_view key,
           std::string_view value);
  void Put(std::uint64_t seq_no, std::string_view key, std::string_view value);
  void Delete(std::uint64_t seq_no, std::string_view key);

  // 查找不晚于快照的最新版本。删除会清空输出，未命中保持输出不变。
  // value 可以为空指针，此时只返回查询结果。
  LookupResult Get(std::string_view user_key, std::uint64_t snapshot_seq,
                   std::string* value) const;

  // 估算包含节点、键值字节及所有权槽位；统计不要求来自同一瞬间。
  std::size_t ApproximateMemoryUsage() const noexcept;
  std::size_t EntryCount() const noexcept;
  bool Empty() const noexcept;

  // 遍历全部内部版本，包括墓碑。并发追加可被观察到，但不提供固定快照。
  // 已取得的节点引用和字符串视图在表析构前一直有效。
  class Iterator {
   public:
    explicit Iterator(const SkipListMemTable* table) noexcept;
    bool Valid() const noexcept;
    void SeekToFirst();
    void Seek(const InternalKey& target);
    void SeekUserKey(std::string_view user_key,
                     std::uint64_t snapshot_seq = kMaxSequenceNumber);
    // Next 与各访问器要求 Valid() 为真。
    void Next();
    const InternalKey& key() const;
    std::string_view user_key() const;
    std::uint64_t seq_no() const;
    ValueType type() const;
    std::string_view value() const;

   private:
    const SkipListMemTable* table_;
    const Node* node_ = nullptr;
  };

 private:
  // prev 非空时同时记录各层前驱；读者只会传入空指针。
  Node* FindGreaterOrEqual(const InternalKey& target, Node** prev) const noexcept;
  // 随机状态仅由单写者访问，零种子自动替换，避免异或移位发生零循环。
  int RandomHeight() noexcept;
  std::uint32_t NextRandom() noexcept;

  const std::unique_ptr<Node> head_;
  // 只有写者接触该容器；扩容移动 unique_ptr，不移动实际节点。
  std::vector<std::unique_ptr<Node>> nodes_;
  std::atomic<int> max_height_{1};
  std::uint32_t random_state_;
  std::atomic<std::size_t> approximate_memory_usage_{0};
  std::atomic<std::size_t> entry_count_{0};
};

}  // namespace nexuskv

#endif  // NEXUSKV_STORAGE_MEMTABLE_H_
