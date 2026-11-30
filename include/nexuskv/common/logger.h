// 提供可独立实例化的异步日志器：有界排队、批量输出、序号刷盘和大小滚动。
// 文件 I/O 由单一后台线程执行，业务线程只在短临界区内格式化并提交记录。
#ifndef NEXUSKV_COMMON_LOGGER_H_
#define NEXUSKV_COMMON_LOGGER_H_

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <mutex>
#include <queue>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "nexuskv/common/status.h"

namespace nexuskv {

// 强类型枚举避免混入普通整数；固定底层类型便于配置和诊断。
enum class LogLevel : std::uint8_t { kDebug = 0, kInfo = 1, kWarn = 2, kError = 3 };

struct LoggerConfig {
  std::string file_path = "nexuskv.log";
  std::size_t batch_size = 100;       // 每次从共享队列取出的最大记录数。
  LogLevel min_level = LogLevel::kInfo;
  std::size_t queue_capacity = 10000;  // 不包括已取走的后台批次。
  std::uint64_t max_file_size = 10U * 1024U * 1024U;
  std::size_t max_backup_files = 3;  // 0 表示滚动时清空，不保留归档。

  Status Validate() const;
};

struct LoggerStats {
  std::size_t dropped_count = 0;  // 仅统计因队列已满而被拒绝的记录。
  std::size_t queue_peak = 0;
  std::size_t written_count = 0;  // 已输出并完成批次刷新，包含降级输出。
  bool file_output_failed = false;  // 本轮运行中发生过文件输出故障。
};

class AsyncLogger {
 public:
  AsyncLogger() = default;
  ~AsyncLogger();
  AsyncLogger(const AsyncLogger&) = delete;
  AsyncLogger& operator=(const AsyncLogger&) = delete;
  AsyncLogger(AsyncLogger&&) = delete;
  AsyncLogger& operator=(AsyncLogger&&) = delete;

  // Default 仅提供便利实例，仍需调用 Start；局部静态初始化由 C++ 保证线程安全。
  static AsyncLogger& Default();
  Status Start(const LoggerConfig& config);
  void Log(LogLevel level, std::string_view message,
           const char* file = nullptr, int line = 0);
  // 等待调用时已经入队的记录完成 ostream::flush，不代表 fsync 持久化。
  void Flush();
  // 停止接受记录，排空队列并关闭文件；可由多个所有者线程重复调用。
  void Shutdown();
  LoggerStats GetStats() const;
  bool IsRunning() const;

 private:
  struct Record {
    std::string text;  // 入队前复制 message/file，避免 string_view 或指针悬空。
    std::uint64_t seq = 0;
  };

  void WorkerLoop();
  bool RotateFiles();
  void WriteRecord(const Record& record);
  void FlushBatch(const std::vector<Record>& batch);
  void MarkFileFailure();

  // mu_ 保护生命周期标记、队列、序号和统计；后台文件 I/O 不持有此锁。
  mutable std::mutex mu_;
  std::condition_variable work_cv_;
  std::condition_variable flush_cv_;
  std::queue<Record> queue_;
  LoggerConfig config_;  // Start 持锁写入，运行期间只读。
  LoggerStats stats_;
  bool running_ = false;
  bool stopping_ = false;
  // 序号跨重启保持单调，旧 Flush 即使遇到重启也不会等待新一轮的记录。
  std::uint64_t submitted_seq_ = 0;
  std::uint64_t flushed_seq_ = 0;
  std::mutex shutdown_mu_;  // 串行化后台线程 join，独立于队列锁。
  std::thread worker_;
  // 下面三个成员启动时持锁初始化，运行后只由后台线程操作。
  std::ofstream file_;
  std::uint64_t cur_file_size_ = 0;
  bool file_output_failed_ = false;
};

}  // namespace nexuskv

// 括号保护宏参数，且每个参数仅求值一次；自动附带调用位置。
#define NEXUSKV_LOG(logger, level, msg) \
  (logger).Log((level), (msg), __FILE__, __LINE__)
#define NEXUSKV_LOG_DEBUG(logger, msg) \
  NEXUSKV_LOG(logger, ::nexuskv::LogLevel::kDebug, msg)
#define NEXUSKV_LOG_INFO(logger, msg) \
  NEXUSKV_LOG(logger, ::nexuskv::LogLevel::kInfo, msg)
#define NEXUSKV_LOG_WARN(logger, msg) \
  NEXUSKV_LOG(logger, ::nexuskv::LogLevel::kWarn, msg)
#define NEXUSKV_LOG_ERROR(logger, msg) \
  NEXUSKV_LOG(logger, ::nexuskv::LogLevel::kError, msg)

#endif  // NEXUSKV_COMMON_LOGGER_H_
