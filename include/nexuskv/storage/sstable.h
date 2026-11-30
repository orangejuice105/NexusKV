// SSTable 采用“数据块、可选过滤块、索引块、定长页脚”的不可变磁盘布局。
#ifndef NEXUSKV_STORAGE_SSTABLE_H_
#define NEXUSKV_STORAGE_SSTABLE_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "nexuskv/common/file_system.h"
#include "nexuskv/common/options.h"
#include "nexuskv/storage/bloom_filter.h"
#include "nexuskv/storage/internal_key.h"
#include "nexuskv/storage/memtable.h"

namespace nexuskv {

class ShardedLruCache;

// 最低字节保存格式版本；磁盘上始终逐字节编码为小端序。
constexpr std::uint64_t kSstableMagicNumber = 0x4e455855534b5601ULL;

// size 只计算块正文，物理长度还包括紧随其后的四字节掩码 CRC32C。
// 磁盘编码固定为 offset(8B) + size(8B)，不直接写入结构体内存。
struct BlockHandle {
  std::uint64_t offset = 0;
  std::uint64_t size = 0;
};

struct SstableBuildOptions {
  // 包含条目、偏移数组、条目数及 CRC 的刷块阈值；不得小于 256。
  std::size_t block_size = 4U * 1024U;
  // 为零时禁用过滤块；相同用户键的多个版本只向过滤器计入一次。
  std::size_t bloom_bits_per_key = 10U;
};

// 只在 Finish 完整写入、同步并关闭成功后向调用方发布。
struct SstableMetadata {
  std::uint64_t file_size = 0;
  std::uint64_t entry_count = 0;
  std::uint64_t data_block_count = 0;
  InternalKey smallest_key;
  InternalKey largest_key;
};

// 构建器由单线程使用；输入必须按完整内部键严格递增，包括墓碑记录。
// 构造参数错误由 Add/Finish 返回；析构仅关闭资源，不隐式完成文件。
class SstableBuilder {
 public:
  explicit SstableBuilder(std::unique_ptr<WritableFile> file,
                          const SstableBuildOptions& options = {});
  ~SstableBuilder();
  SstableBuilder(const SstableBuilder&) = delete;
  SstableBuilder& operator=(const SstableBuilder&) = delete;
  SstableBuilder(SstableBuilder&&) = delete;
  SstableBuilder& operator=(SstableBuilder&&) = delete;

  // 空用户键和二进制键值合法；墓碑的 value 必须为空。
  // 参数及顺序错误不改变已收录数据；写盘错误会保留到后续调用。
  Status Add(const InternalKey& key, std::string_view value);
  Status Finish(SstableMetadata* metadata = nullptr);
  // 幂等关闭，不同步、不写页脚；文件的删除交给上层管理。
  void Abandon() noexcept;
  std::uint64_t EntryCount() const noexcept;

 private:
  Status FlushDataBlock();
  Status WriteBlock(std::string_view body, BlockHandle* handle);

  std::unique_ptr<WritableFile> file_;
  SstableBuildOptions options_;
  BloomFilterBuilder bloom_builder_;
  // 两类块共享“条目区 + uint32 偏移数组 + uint32 条目数”格式。
  std::string data_entries_;
  std::vector<std::uint32_t> data_offsets_;
  std::string index_entries_;
  std::vector<std::uint32_t> index_offsets_;
  InternalKey smallest_key_;
  InternalKey last_key_;
  std::uint64_t entry_count_ = 0;
  std::uint64_t offset_ = 0;
  Status status_;
  bool closed_ = false;
};

// Open 完成后读取器元数据只读，共享块缓存自行加锁；Get 和 NewIterator 可并发调用。
// 每个迭代器由一个线程独占；销毁读取器前须结束全部查询并销毁迭代器。
class SstableReader {
 public:
  ~SstableReader() = default;
  SstableReader(const SstableReader&) = delete;
  SstableReader& operator=(const SstableReader&) = delete;
  SstableReader(SstableReader&&) = delete;
  SstableReader& operator=(SstableReader&&) = delete;

  // verify_checksums 仅控制打开时常驻的索引块、过滤块；数据块由 ReadOptions 控制。
  // 失败时清空 out；结构及边界校验始终执行，不受 CRC 开关影响。
  // 可选块缓存在成功打开时分配独立身份；默认不使用缓存，兼容既有调用。
  static Status Open(std::shared_ptr<FileSystem> fs, const std::string& path,
                     std::unique_ptr<SstableReader>* out,
                     bool verify_checksums = true,
                     std::shared_ptr<ShardedLruCache> block_cache = nullptr);
  // result 必须非空；value 可为空以便只查询存在性。
  // 删除时清空 value，未命中时保持 value 原值。
  Status Get(const ReadOptions& options, std::string_view user_key,
             std::uint64_t snapshot_seq, LookupResult* result,
             std::string* value) const;

  // 遍历全部内部版本与墓碑，不折叠快照；新迭代器初始无效。
  class Iterator {
   public:
    Iterator(const Iterator&) = delete;
    Iterator& operator=(const Iterator&) = delete;
    bool Valid() const noexcept;
    const Status& status() const noexcept;
    // 定位操作重置此前状态；错误后可重新定位以重试读取。
    void SeekToFirst();
    void Seek(const InternalKey& target);
    void SeekEncoded(std::string_view encoded_target);
    void Next();
    // 访问器要求 Valid()；视图和引用在下次移动迭代器前有效。
    std::string_view encoded_key() const;
    const InternalKey& key() const;
    ParsedInternalKey parsed_key() const;
    std::string_view value() const;

   private:
    friend class SstableReader;
    Iterator(const SstableReader* reader, const ReadOptions& options);
    bool LoadBlock(std::size_t index);
    void UpdateKey();

    const SstableReader* reader_;
    ReadOptions options_;
    std::size_t block_index_ = 0;
    std::uint32_t entry_index_ = 0;
    std::shared_ptr<const std::string> block_;
    InternalKey key_;
    Status status_;
  };

  std::unique_ptr<Iterator> NewIterator(const ReadOptions& options = {}) const;
  std::uint64_t FileSize() const noexcept;
  bool HasBloomFilter() const noexcept;
  std::size_t DataBlockCount() const noexcept;

 private:
  SstableReader() = default;
  // 唯一数据块读取入口：先查分片 LRU，未命中再读盘并完成全部校验。
  // 返回共享的不可变正文；各调用方独立持有引用，不共享游标或校验状态。
  Status ReadDataBlock(const BlockHandle& handle, const ReadOptions& options,
                       std::shared_ptr<const std::string>* block_data) const;
  std::size_t FindIndex(std::string_view encoded_target) const;

  std::shared_ptr<FileSystem> fs_;
  std::unique_ptr<RandomAccessFile> file_;
  std::uint64_t file_size_ = 0;
  std::shared_ptr<ShardedLruCache> block_cache_;
  std::uint64_t cache_id_ = 0;
  std::shared_ptr<const std::string> index_block_;
  std::vector<BlockHandle> data_handles_;
  std::string filter_block_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_STORAGE_SSTABLE_H_
