// 复用 project3 的批量消费和文件滚动思路，补齐可重启生命周期、
// 全部共享状态的锁保护，以及由条件变量和单调序号实现的确定性 Flush。
#include "nexuskv/common/logger.h"

#include <algorithm>
#include <chrono>
#include <ctime>
#include <exception>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <system_error>
#include <utility>

namespace nexuskv {
namespace {

// switch 同时用于校验枚举，避免把强制转换产生的未知值当作有效级别。
const char* LevelName(LogLevel level) {
  switch (level) {
    case LogLevel::kDebug: return "DEBUG";
    case LogLevel::kInfo: return "INFO";
    case LogLevel::kWarn: return "WARN";
    case LogLevel::kError: return "ERROR";
  }
  return nullptr;
}

std::string FormatRecord(LogLevel level, std::string_view message,
                         const char* file, int line) {
  // floor 让秒和毫秒来自同一个时间点，避免跨秒时拼出不一致的时间。
  const auto now = std::chrono::system_clock::now();
  const auto seconds = std::chrono::floor<std::chrono::seconds>(now);
  const auto millis =
      std::chrono::duration_cast<std::chrono::milliseconds>(now - seconds);
  const std::time_t timestamp = std::chrono::system_clock::to_time_t(seconds);
  std::tm local_time{};
  std::ostringstream text;
  // localtime_r 写入调用方的 tm，不使用 localtime 的共享静态缓冲区。
  if (localtime_r(&timestamp, &local_time) != nullptr) {
    text << '[' << std::put_time(&local_time, "%Y-%m-%d %H:%M:%S") << '.'
         << std::setw(3) << std::setfill('0') << millis.count() << "] ";
  } else {
    text << "[time-unavailable] ";
  }
  const std::string_view path = file == nullptr ? "unknown" : file;
  const auto separator = path.find_last_of("/\\");
  const auto basename = separator == std::string_view::npos
                            ? path : path.substr(separator + 1);
  text << '[' << LevelName(level) << "] [thread:" << std::this_thread::get_id()
       << "] [" << basename << ':' << line << "] " << message << '\n';
  return text.str();
}

}  // namespace

Status LoggerConfig::Validate() const {
  if (file_path.empty()) {
    return Status::InvalidArgument("file_path must not be empty");
  }
  if (batch_size == 0) {
    return Status::InvalidArgument("batch_size must be positive");
  }
  if (queue_capacity == 0) {
    return Status::InvalidArgument("queue_capacity must be positive");
  }
  if (max_file_size == 0) {
    return Status::InvalidArgument("max_file_size must be positive");
  }
  if (LevelName(min_level) == nullptr) {
    return Status::InvalidArgument("min_level is invalid");
  }
  return Status::OK();
}

AsyncLogger::~AsyncLogger() { Shutdown(); }

AsyncLogger& AsyncLogger::Default() {
  static AsyncLogger logger;
  return logger;
}

Status AsyncLogger::Start(const LoggerConfig& config) {
  // 初始化整体处于同一个临界区，其他 Start/Log/Shutdown 看不到半初始化状态。
  std::lock_guard<std::mutex> lock(mu_);
  if (running_) {
    return Status::InvalidArgument("logger is already running");
  }
  const Status validation = config.Validate();
  if (!validation.ok()) {
    return validation;
  }
  config_ = config;
  file_.clear();
  file_.open(config_.file_path, std::ios::out | std::ios::app | std::ios::binary);
  if (!file_.is_open()) {
    return Status::IOError("cannot open log file", config_.file_path);
  }
  // error_code 重载用返回值报告文件系统错误，不让正常 I/O 失败抛出异常。
  std::error_code error;
  const auto size = std::filesystem::file_size(config_.file_path, error);
  if (error) {
    file_.close();
    return Status::IOError("cannot read log file size", error.message());
  }
  cur_file_size_ = static_cast<std::uint64_t>(size);
  file_output_failed_ = false;
  stopping_ = false;
  try {
    // 新线程首先获取 mu_；等 Start 提交全部状态并解锁后，它才会消费。
    worker_ = std::thread(&AsyncLogger::WorkerLoop, this);
  } catch (const std::exception& error_info) {
    file_.close();
    return Status::IOError("cannot start logger thread", error_info.what());
  }
  stats_ = LoggerStats{};
  running_ = true;
  return Status::OK();
}

void AsyncLogger::Log(LogLevel level, std::string_view message,
                      const char* file, int line) {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!running_ || stopping_ || LevelName(level) == nullptr ||
        level < config_.min_level) {
      return;
    }
    if (queue_.size() >= config_.queue_capacity) {
      ++stats_.dropped_count;
      return;
    }
    // 先完成可能分配内存的构造和入队，再推进序号，避免失败时留下序号空洞。
    queue_.push(Record{FormatRecord(level, message, file, line),
                       submitted_seq_ + 1});
    ++submitted_seq_;
    stats_.queue_peak = std::max(stats_.queue_peak, queue_.size());
  }
  work_cv_.notify_one();
}

void AsyncLogger::Flush() {
  std::unique_lock<std::mutex> lock(mu_);
  const std::uint64_t target_seq = submitted_seq_;
  work_cv_.notify_one();
  // 谓词先检查已刷序号，所以空队列、已刷完和未启动时均可立即返回。
  flush_cv_.wait(lock, [this, target_seq] {
    return flushed_seq_ >= target_seq || !running_;
  });
}

void AsyncLogger::Shutdown() {
  std::lock_guard<std::mutex> shutdown_lock(shutdown_mu_);
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!running_) {
      return;
    }
    stopping_ = true;
  }
  work_cv_.notify_all();
  // 不持有 mu_ 等待线程，否则消费者无法取走剩余记录并发布刷盘进度。
  worker_.join();
  {
    std::lock_guard<std::mutex> lock(mu_);
    running_ = false;
    stopping_ = false;
  }
  flush_cv_.notify_all();
}

LoggerStats AsyncLogger::GetStats() const {
  std::lock_guard<std::mutex> lock(mu_);
  return stats_;
}

bool AsyncLogger::IsRunning() const {
  std::lock_guard<std::mutex> lock(mu_);
  return running_ && !stopping_;
}

void AsyncLogger::MarkFileFailure() {
  // 文件失败后本轮不再重试；公开统计仍通过 mu_ 发布，供其他线程安全读取。
  file_output_failed_ = true;
  std::lock_guard<std::mutex> lock(mu_);
  stats_.file_output_failed = true;
}

bool AsyncLogger::RotateFiles() {
  file_.flush();
  if (!file_) {
    return false;
  }
  file_.close();
  if (!file_) {
    return false;
  }
  if (config_.max_backup_files > 0) {
    std::error_code error;
    const auto archive = [this](std::size_t index) {
      return config_.file_path + '.' + std::to_string(index);
    };
    std::filesystem::remove(archive(config_.max_backup_files), error);
    if (error) {
      return false;
    }
    // 逆序搬移避免覆盖仍待归档的文件；不存在的中间归档允许跳过。
    for (std::size_t i = config_.max_backup_files; i > 1; --i) {
      const auto source = archive(i - 1);
      const bool exists = std::filesystem::exists(source, error);
      if (error) {
        return false;
      }
      if (exists) {
        std::filesystem::rename(source, archive(i), error);
        if (error) {
          return false;
        }
      }
    }
    std::filesystem::rename(config_.file_path, archive(1), error);
    if (error) {
      return false;
    }
  }
  // 0 个归档时直接截断；有归档时原路径已移走，trunc 创建一个新的空文件。
  file_.clear();
  file_.open(config_.file_path, std::ios::out | std::ios::trunc | std::ios::binary);
  if (!file_) {
    return false;
  }
  cur_file_size_ = 0;
  return true;
}

void AsyncLogger::WriteRecord(const Record& record) {
  if (file_output_failed_) {
    return;
  }
  const auto text_size = static_cast<std::uint64_t>(record.text.size());
  // 先比较当前大小再做减法，避免无符号数下溢；超大的单条允许独占一个文件。
  if (cur_file_size_ > 0 &&
      (cur_file_size_ >= config_.max_file_size ||
       text_size > config_.max_file_size - cur_file_size_)) {
    if (!RotateFiles()) {
      MarkFileFailure();
      return;
    }
  }
  file_ << record.text;
  if (!file_) {
    MarkFileFailure();
    return;
  }
  cur_file_size_ += text_size;
}

void AsyncLogger::FlushBatch(const std::vector<Record>& batch) {
  if (!file_output_failed_) {
    file_.flush();
    if (!file_) {
      MarkFileFailure();
    }
  }
  if (file_output_failed_) {
    // 整批回退覆盖缓冲刷新失败的情况；故障前已落入文件的内容可能在 cerr 重现。
    for (const auto& record : batch) {
      std::cerr << record.text;
    }
    std::cerr.flush();
  }
}

void AsyncLogger::WorkerLoop() {
  for (;;) {
    std::vector<Record> batch;
    {
      std::unique_lock<std::mutex> lock(mu_);
      work_cv_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
      if (stopping_ && queue_.empty()) {
        break;
      }
      const auto count = std::min(config_.batch_size, queue_.size());
      batch.reserve(count);
      for (std::size_t i = 0; i < count; ++i) {
        batch.push_back(std::move(queue_.front()));
        queue_.pop();
      }
    }
    for (const auto& record : batch) {
      WriteRecord(record);
    }
    FlushBatch(batch);
    {
      std::lock_guard<std::mutex> lock(mu_);
      stats_.written_count += batch.size();
      // 仅在整个批次输出并刷新后提交进度，不能在取出队列时提前确认。
      flushed_seq_ = batch.back().seq;
    }
    flush_cv_.notify_all();
  }
  // 正常停机时队列已经排空；文件关闭也必须发生在 join 返回之前。
  if (file_.is_open()) {
    file_.flush();
    file_.close();
    if (!file_) {
      MarkFileFailure();
    }
  }
}

}  // namespace nexuskv
