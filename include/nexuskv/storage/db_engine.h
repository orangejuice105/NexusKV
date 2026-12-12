// 单机存储引擎负责串行写入、读快照、日志恢复及后台刷盘和分层合并。
#ifndef NEXUSKV_STORAGE_DB_ENGINE_H_
#define NEXUSKV_STORAGE_DB_ENGINE_H_

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "nexuskv/common/bounded_thread_pool.h"
#include "nexuskv/common/file_system.h"
#include "nexuskv/common/logger.h"
#include "nexuskv/common/options.h"
#include "nexuskv/common/status.h"
#include "nexuskv/storage/block_cache.h"
#include "nexuskv/storage/memtable.h"
#include "nexuskv/storage/version_set.h"
#include "nexuskv/storage/wal.h"

namespace nexuskv {

struct CompactionTask;

// 内存表和块缓存的用量属于并发采样；序号及任务计数在元数据锁内取得。
struct DbStats {
  std::uint64_t last_sequence = 0;             // 已向读者发布的最新写入序号。
  std::uint64_t active_mem_bytes = 0;          // 活跃内存表的近似内存字节数。
  std::size_t active_mem_entries = 0;          // 包括旧版本和墓碑的条目数。
  bool has_immutable_mem = false;              // 是否仍有等待刷盘的冻结表。
  std::vector<std::size_t> level_file_counts;  // 各层当前版本中的文件数。
  std::vector<std::uint64_t> level_bytes;      // 各层文件的物理总字节数。
  BlockCacheStats block_cache_stats;          // 块缓存自身提供的并发统计。
  std::uint64_t flush_count = 0;               // 本次打开后成功提交的刷盘次数。
  std::uint64_t compaction_count = 0;          // 本次打开后成功提交的合并次数。
};

// 允许多个线程同时调用全部业务接口及 Close；析构前仍须结束外部调用。
// 读者仅在取得共享快照时短暂加锁，查询内存表、访问磁盘和归并均在锁外执行。
class DbEngine {
 public:
  // 校验配置，独占目录后恢复日志。目录已被占用时返回 Busy，失败时清空输出。
  static Status Open(const std::string& db_dir, const DbOptions& options,
                     std::unique_ptr<DbEngine>* out);
  ~DbEngine();
  DbEngine(const DbEngine&) = delete;
  DbEngine& operator=(const DbEngine&) = delete;
  DbEngine(DbEngine&&) = delete;
  DbEngine& operator=(DbEngine&&) = delete;

  // 幂等停机：拒绝新操作、等待在途任务，再关闭 WAL、线程池及日志器。
  // 不强制将活跃表刷成 SST；正常关闭会同步 WAL，重开时仍可恢复这批数据。
  Status Close();

  // 写锁保证序号、WAL 和内存表的写入顺序完全一致；空键和二进制键值合法。
  Status Put(const WriteOptions& options, std::string_view key,
             std::string_view value);
  Status Put(std::string_view key, std::string_view value);
  // 删除通过墓碑表达，即使当前键不存在也写入一条新记录。
  Status Delete(const WriteOptions& options, std::string_view key);
  Status Delete(std::string_view key);

  // value 必须非空；墓碑和全层未命中均返回 NotFound，磁盘错误原样返回。
  Status Get(const ReadOptions& options, std::string_view key,
             std::string* value) const;
  Status Get(std::string_view key, std::string* value) const;
  // 扫描半开区间，空 end_key 表示无上界，limit 为零表示不限制结果数。
  // results 必须非空；成功时返回按用户键升序排列、已折叠版本的键值对。
  Status Scan(const ReadOptions& options, std::string_view start_key,
              std::string_view end_key, std::size_t limit,
              std::vector<std::pair<std::string, std::string>>* results) const;

  // 同步等待当前写入刷盘；后台失败会阻止后续写入，但已有数据仍可读取。
  Status Flush();
  // 先刷盘，再逐层强制合并到最深层；与自动合并共用唯一的合并任务槽位。
  Status Compact();
  // 关闭后仍可查看最终内存状态和累计计数，不需要写锁或磁盘访问。
  DbStats GetStats() const;

 private:
  // 共享引用在整个读操作期间固定数据来源，保护旧表和旧版本的生命周期。
  struct ReadSnapshot {
    std::shared_ptr<SkipListMemTable> active;
    std::shared_ptr<SkipListMemTable> immutable;
    std::shared_ptr<const Version> version;
    std::uint64_t sequence = 0;
  };

  DbEngine(std::string db_dir, const DbOptions& options,
           std::shared_ptr<FileSystem> fs);
  Status Recover();
  Status CaptureSnapshot(ReadSnapshot* snapshot) const;
  Status WriteInternal(const WriteOptions& options, ValueType type,
                       std::string_view key, std::string_view value);
  // 调用方持有写锁；等待冻结表时只释放元数据锁，不允许其他写者越过。
  Status MakeRoomForWrite(bool force_flush);
  // 以下三个 Locked 辅助方法要求调用方已持有元数据锁。
  Status WriteStatusLocked() const;
  void RecordBackgroundErrorLocked(const Status& status);
  void MaybeScheduleCompactionLocked();
  // 编号和版本提交共用版本锁，防止提交覆盖磁盘构建期间分配的新编号。
  std::uint64_t AllocateFileNumber();
  // 后台方法始终不获取写锁；异常也必须归还任务槽位并唤醒等待者。
  void BackgroundFlush();
  void BackgroundCompaction();
  Status RunAndApplyCompaction(const std::shared_ptr<const Version>& base,
                               const CompactionTask& task);
  // 仅回收确定未提交的文件；失败只记警告，不覆盖真正的存储错误。
  void RemoveFileWithWarning(const std::string& path);

  // 打开成功后这些资源引用不再替换；关闭仅停止资源，不销毁读路径依赖。
  const std::string db_dir_;
  const DbOptions options_;
  const std::shared_ptr<FileSystem> fs_;
  std::unique_ptr<FileLock> dir_lock_;  // 从恢复开始持有，直到 Close 停止全部写入。
  std::shared_ptr<ShardedLruCache> block_cache_;
  std::unique_ptr<VersionSet> versions_;
  AsyncLogger logger_;
  std::unique_ptr<BoundedThreadPool> bg_pool_;

  // 嵌套加锁只允许 write_mu_ -> version_mu_ -> meta_mu_，可以省略中间层。
  // close_mu_ 仅串行化关闭者；业务接口和后台任务均不获取它。
  std::mutex close_mu_;
  std::mutex write_mu_;
  std::mutex version_mu_;
  mutable std::mutex meta_mu_;
  std::condition_variable bg_cv_;

  // WAL 句柄及编号只由写锁保护；恢复阶段尚未发布对象，可以直接初始化。
  std::unique_ptr<WalWriter> wal_writer_;
  std::uint64_t current_wal_number_ = 0;

  // 下列运行时状态统一由元数据锁保护；内存表内部自行支持单写多读。
  std::shared_ptr<SkipListMemTable> active_mem_;
  std::shared_ptr<SkipListMemTable> immutable_mem_;
  std::uint64_t latest_sequence_ = 0;
  std::uint64_t immutable_old_wal_number_ = 0;
  std::uint64_t immutable_new_wal_number_ = 0;
  std::uint64_t immutable_max_seq_ = 0;
  // 恢复会推进 VersionSet 的内存序号；合并提交前必须先刷盘覆盖这一水位，
  // 否则 MANIFEST 会把尚在 WAL 的记录误标为已经落盘，导致下次恢复跳过它们。
  std::uint64_t recovery_sequence_ = 0;
  std::uint64_t durable_sequence_ = 0;
  bool bg_flush_running_ = false;
  bool bg_compaction_running_ = false;
  bool closing_ = false;
  Status bg_error_;
  std::uint64_t flush_count_ = 0;
  std::uint64_t compaction_count_ = 0;

  // 关闭结果只由 close_mu_ 保护，让所有并发、重复的 Close 返回相同结果。
  bool closed_ = false;
  Status close_status_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_STORAGE_DB_ENGINE_H_
