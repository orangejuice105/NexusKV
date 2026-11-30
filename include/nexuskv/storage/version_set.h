// 不可变版本保存分层 SSTable；完整 MANIFEST 原子替换后才发布新版本。
#ifndef NEXUSKV_STORAGE_VERSION_SET_H_
#define NEXUSKV_STORAGE_VERSION_SET_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "nexuskv/common/file_system.h"
#include "nexuskv/common/options.h"
#include "nexuskv/storage/internal_key.h"
#include "nexuskv/storage/sstable.h"

namespace nexuskv {

class ShardedLruCache;
class FileDeleter;

// 编号至少六位，超过六位时保留全部数字；目录末尾已有斜杠时不重复添加。
std::string WalFileName(const std::string& db_dir, std::uint64_t file_number);
std::string SstableFileName(const std::string& db_dir, std::uint64_t file_number);
std::string ManifestFileName(const std::string& db_dir);
std::string ManifestTempFileName(const std::string& db_dir);
// 只接受“十进制数字 + 指定非空后缀”的完整文件名；拒绝路径、符号和溢出。
// 失败时不修改输出，允许前导零；number 不能为空。
bool ParseNumberedFileName(std::string_view filename, std::string_view suffix,
                           std::uint64_t* number) noexcept;

// 两端键均为完整内部键，file_size 是包含页脚和校验值的物理长度。
struct FileMetaData {
  std::uint64_t file_number = 0;
  std::uint32_t level = 0;
  std::uint64_t file_size = 0;
  InternalKey smallest_key;
  InternalKey largest_key;
};

// 各版本复制本结构时共享同一个删除器，不会重复打开或重复删除同一文件。
struct LiveTable {
  FileMetaData meta;
  // 使用别名 shared_ptr：复制 reader 也会延长删除器的生命，避免句柄尚存就删盘。
  std::shared_ptr<SstableReader> reader;

 private:
  friend class VersionSet;
  // 删除器独占真正的读取器；最后一个引用消失时先关闭读取器，再删除废弃文件。
  std::shared_ptr<FileDeleter> deleter_;
};

// 一次变更同时描述文件集合和持久化水位；未提供的水位沿用当前值。
struct VersionEdit {
  std::vector<FileMetaData> added_files;
  std::vector<std::pair<std::uint32_t, std::uint64_t>> deleted_files;
  std::optional<std::uint64_t> log_number;
  std::optional<std::uint64_t> last_sequence;
  std::optional<std::uint64_t> next_file_number;
};

// 发布后不再修改，读者持有 shared_ptr<const Version> 即可无锁执行全部查询。
class Version {
 public:
  std::size_t NumLevels() const noexcept;
  // L0 按编号降序；其余层按最小内部键升序，且用户键范围严格互不重叠。
  // 非法层号抛出 out_of_range；统计接口对非法层号返回零。
  const std::vector<LiveTable>& FilesAtLevel(std::size_t level) const;
  std::uint64_t LevelBytes(std::size_t level) const noexcept;
  std::size_t FileCountAtLevel(std::size_t level) const noexcept;
  // 墓碑阻止继续向下查找；未命中保持 value 不变，删除则清空 value。
  // result 必须非空；value 可为空。调用期间各线程独立持有输出对象。
  Status Get(const ReadOptions& options, std::string_view user_key,
             std::uint64_t snapshot_seq, LookupResult* result,
             std::string* value) const;

 private:
  friend class VersionSet;
  explicit Version(std::size_t max_levels);
  // 只有管理器能复制候选版本；禁止从读快照构造可变副本或通过赋值改写版本。
  Version(const Version&) = default;
  Version& operator=(const Version&) = delete;
  std::vector<std::vector<LiveTable>> levels_;
  std::vector<std::uint64_t> level_bytes_;
};

// 上层串行协调 LogAndApply、编号分配和序号推进；Current 及水位查询可并发调用。
// 内部锁只保护快照与水位，磁盘 I/O 和旧版本析构均在锁外进行。
class VersionSet {
 public:
  VersionSet(const VersionSet&) = delete;
  VersionSet& operator=(const VersionSet&) = delete;
  ~VersionSet() = default;

  // 失败时清空 out；遵守 create_if_missing/error_if_exists，并校验全部数据库选项。
  // 恢复时扫描编号文件防止编号复用，仅在 MANIFEST 恢复成功后清理残留临时文件。
  static Status Open(std::shared_ptr<FileSystem> fs, const std::string& db_dir,
                     const DbOptions& options,
                     std::shared_ptr<ShardedLruCache> block_cache,
                     std::unique_ptr<VersionSet>* out);
  // 候选版本验证和 MANIFEST 持久化成功后，才切换 current_ 并标记废弃文件。
  // rename 前失败可完全回滚；rename 后目录同步失败则保留旧版本及文件，必须重开。
  Status LogAndApply(const VersionEdit& edit);
  std::shared_ptr<const Version> Current() const;
  // 返回零表示 uint64 编号空间耗尽；始终不回绕、不复用已分配编号。
  std::uint64_t NewFileNumber() noexcept;
  std::uint64_t NextFileNumber() const noexcept;
  std::uint64_t LogNumber() const noexcept;
  std::uint64_t LastSequence() const noexcept;
  // 仅单调推进，超出内部键序号上限时饱和到 kMaxSequenceNumber。
  void SetLastSequence(std::uint64_t seq) noexcept;

 private:
  VersionSet(std::shared_ptr<FileSystem> fs, std::string db_dir,
             std::shared_ptr<ShardedLruCache> block_cache);
  Status OpenTable(LiveTable* table) const;
  // 排序并校验编号、键范围、层间归属和字节数；尚未发布的候选才允许修改。
  Status ValidateVersion(Version* version, std::uint64_t next_file_number,
                         std::uint64_t log_number,
                         std::uint64_t last_sequence) const;
  Status ReadManifest(std::size_t max_levels, std::shared_ptr<Version>* version);
  // renamed 区分可回滚的临时文件失败与已替换目录项后的持久性不确定状态。
  Status WriteManifest(const Version& version, std::uint64_t next_file_number,
                       std::uint64_t log_number, std::uint64_t last_sequence,
                       bool* renamed) const;

  std::shared_ptr<FileSystem> fs_;
  std::string db_dir_;
  std::shared_ptr<ShardedLruCache> block_cache_;
  mutable std::mutex mu_;
  std::shared_ptr<const Version> current_;
  std::uint64_t next_file_number_ = 2;
  std::uint64_t log_number_ = 1;
  std::uint64_t last_sequence_ = 0;
  // 目录同步失败后禁止继续提交，防止用旧内存状态覆盖已重命名的新 MANIFEST。
  Status manifest_status_;
  // 仅弱引用仍被旧快照持有的废弃表，防止重新加入同编号文件后被旧删除器误删。
  std::unordered_map<std::uint64_t, std::weak_ptr<FileDeleter>> retired_tables_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_STORAGE_VERSION_SET_H_
