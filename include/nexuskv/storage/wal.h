// WAL 先保存操作，再由上层更新内存表；掉电后可按原顺序重放已完整落盘的记录。
// 文件只保存固定宽度的小端字段和原始字符串字节，不直接保存 C++ 对象的内存布局。
#ifndef NEXUSKV_STORAGE_WAL_H_
#define NEXUSKV_STORAGE_WAL_H_

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "nexuskv/common/file_system.h"
#include "nexuskv/common/options.h"
#include "nexuskv/common/status.h"

namespace nexuskv {

class AsyncLogger;

// 与内存表的操作编号保持一致；删除也是一条需要持久化的操作。
enum class WalRecordType : std::uint8_t { kDelete = 0, kPut = 1 };

struct WalRecord {
  WalRecordType type = WalRecordType::kPut;
  std::uint64_t seq_no = 0;  // 由上层分配，WAL 按写入顺序保存，不重新编号。
  std::string key;          // 显式长度允许空键，也允许字符串中包含 '\0'。
  std::string value;        // 删除记录也原样保存此字段，由上层解释其语义。
};

struct WalOptions {
  WalSyncPolicy sync_policy = WalSyncPolicy::kSyncEveryWrite;
  std::uint64_t flush_interval_ms = 100;  // 0 关闭时间条件，使用单调时钟计时。
  std::size_t flush_bytes_threshold = 1U * 1024U * 1024U;
  AsyncLogger* logger = nullptr;  // 借用日志器，调用者负责保证其生命周期。

  // 只提取 WAL 配置，不让日志组件依赖数据库其他资源的合法性。
  static WalOptions FromDbOptions(const DbOptions& db_options,
                                  AsyncLogger* wal_logger = nullptr);
};

struct WalRecoveryStats {
  std::size_t records_recovered = 0;
  std::uint64_t valid_bytes = 0;      // 已校验且回调成功的连续前缀长度。
  std::uint64_t truncated_bytes = 0;  // 只有物理截断成功后才更新。
  bool truncated_tail = false;
};

// 与 WritableFile 一样由调用者串行使用，不能并发追加、恢复或修改同一路径。
// 周期策略在 AppendRecord 时检查条件，不创建后台定时线程；空闲期可显式 Sync。
class WalWriter {
 public:
  WalWriter(const WalWriter&) = delete;
  WalWriter& operator=(const WalWriter&) = delete;
  WalWriter(WalWriter&&) = delete;
  WalWriter& operator=(WalWriter&&) = delete;
  ~WalWriter();

  // nullptr 文件系统使用 POSIX 实现；失败清空 out，不自动修复已有的坏尾部。
  static Status Open(std::shared_ptr<FileSystem> fs, const std::string& path,
                     const WalOptions& options,
                     std::unique_ptr<WalWriter>* out);
  Status AppendRecord(const WalRecord& record, bool force_sync = false);
  Status Sync();
  // 正常关闭会同步剩余记录；重复关闭安全，析构也会兜底调用。
  Status Close();
  std::uint64_t FileOffset() const noexcept { return file_offset_; }

 private:
  WalWriter(std::shared_ptr<FileSystem> fs, std::string path,
            const WalOptions& options, std::unique_ptr<WritableFile> file,
            std::uint64_t file_offset);

  std::shared_ptr<FileSystem> fs_;  // 保留注入文件系统，直到写句柄释放。
  std::string path_;
  WalOptions options_;
  std::unique_ptr<WritableFile> file_;
  std::uint64_t file_offset_ = 0;
  std::uint64_t pending_sync_bytes_ = 0;
  std::chrono::steady_clock::time_point last_sync_time_;
  // 部分写之后不能继续追加，否则坏尾部会变成中间损坏；须关闭、恢复后重开。
  Status failure_;
};

class WalReader {
 public:
  // 只容忍最后一条记录的损坏；中间损坏、I/O 错误和回调错误均直接返回。
  // stats 在入口清零；尾部截断必须发生在所有写句柄关闭之后。
  static Status Recover(
      std::shared_ptr<FileSystem> fs, const std::string& path,
      bool truncate_corrupted_tail, AsyncLogger* logger,
      const std::function<Status(const WalRecord&)>& on_record,
      WalRecoveryStats* stats = nullptr);
};

}  // namespace nexuskv

#endif  // NEXUSKV_STORAGE_WAL_H_
