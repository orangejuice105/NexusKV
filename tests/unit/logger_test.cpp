// 验证日志的确定性刷盘、并发写入、有界丢弃、滚动及故障降级。
// 每个用例使用 mkdtemp 创建唯一目录，所有线程先退出再由 TearDown 清理文件。
#include "nexuskv/common/logger.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <iterator>
#include <limits>
#include <mutex>
#include <regex>
#include <sstream>
#include <streambuf>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {

class LoggerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const auto pattern =
        (std::filesystem::temp_directory_path() / "nexuskv-logger-XXXXXX").string();
    std::vector<char> buffer(pattern.begin(), pattern.end());
    buffer.push_back('\0');
    const char* created = mkdtemp(buffer.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    config_.file_path = (directory_ / "test.log").string();
  }
  void TearDown() override {
    if (!directory_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(directory_, error);
      EXPECT_FALSE(error) << error.message();
    }
  }
  std::string Read(const std::string& path) const {
    std::ifstream input(path, std::ios::binary);
    EXPECT_TRUE(input.is_open()) << path;
    return {std::istreambuf_iterator<char>(input),
            std::istreambuf_iterator<char>()};
  }
  std::string Archive(std::size_t index) const {
    return config_.file_path + '.' + std::to_string(index);
  }
  void BlockRotation() const {
    // 非空目录无法被 remove 删除，稳定触发滚动失败，不依赖文件权限或运行身份。
    std::filesystem::create_directory(Archive(1));
    std::ofstream blocker(Archive(1) + "/keep");
    blocker << "block rotation";
  }

  std::filesystem::path directory_;
  LoggerConfig config_;
};

// 可控的 cerr 缓冲区：后台线程到达输出位置后可停住，测试再精确填满共享队列。
// 析构先放行并回收日志线程，再恢复 cerr，确保没有并发修改 rdbuf 的数据竞争。
class ErrorCapture : public std::streambuf {
 public:
  explicit ErrorCapture(AsyncLogger& logger, bool block = false)
      : logger_(logger), released_(!block), previous_(std::cerr.rdbuf(this)) {}
  ~ErrorCapture() override {
    Release();
    logger_.Shutdown();
    std::cerr.rdbuf(previous_);
  }
  void WaitForOutput() {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [this] { return entered_; });
  }
  void Release() {
    std::lock_guard<std::mutex> lock(mu_);
    released_ = true;
    cv_.notify_all();
  }
  std::string Text() const {
    std::lock_guard<std::mutex> lock(mu_);
    return text_;
  }

 protected:
  std::streamsize xsputn(const char* data, std::streamsize count) override {
    std::unique_lock<std::mutex> lock(mu_);
    entered_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return released_; });
    text_.append(data, static_cast<std::size_t>(count));
    return count;
  }
  int_type overflow(int_type value) override {
    if (traits_type::eq_int_type(value, traits_type::eof())) {
      return traits_type::not_eof(value);
    }
    const char byte = traits_type::to_char_type(value);
    return xsputn(&byte, 1) == 1 ? value : traits_type::eof();
  }
  int sync() override { return 0; }

 private:
  AsyncLogger& logger_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool entered_ = false;
  bool released_;
  std::string text_;
  std::streambuf* previous_;
};

// 核对默认配置及所有合法边界，特别是 0 个归档和任意正的队列/批次大小。
TEST(LoggerConfigTest, DefaultsAndLegalBoundaries) {
  LoggerConfig config;
  EXPECT_EQ(config.file_path, "nexuskv.log");
  EXPECT_EQ(config.batch_size, 100U);
  EXPECT_EQ(config.min_level, LogLevel::kInfo);
  EXPECT_EQ(config.queue_capacity, 10000U);
  EXPECT_EQ(config.max_file_size, 10U * 1024U * 1024U);
  EXPECT_EQ(config.max_backup_files, 3U);
  EXPECT_TRUE(config.Validate().ok());
  config.batch_size = 1;
  config.queue_capacity = 1;
  config.max_file_size = 1;
  config.max_backup_files = 0;
  for (const auto level : {LogLevel::kDebug, LogLevel::kInfo,
                           LogLevel::kWarn, LogLevel::kError}) {
    config.min_level = level;
    EXPECT_TRUE(config.Validate().ok());
  }
  config.batch_size = std::numeric_limits<std::size_t>::max();
  config.max_file_size = std::numeric_limits<std::uint64_t>::max();
  config.max_backup_files = std::numeric_limits<std::size_t>::max();
  EXPECT_TRUE(config.Validate().ok());
}

// 每次只破坏一个字段，确认校验返回 InvalidArgument 并指明问题字段。
TEST(LoggerConfigTest, RejectsEveryInvalidField) {
  const auto check = [](const LoggerConfig& config, const char* field) {
    const Status status = config.Validate();
    EXPECT_TRUE(status.IsInvalidArgument());
    EXPECT_NE(status.Message().find(field), std::string_view::npos);
  };
  LoggerConfig config;
  config.file_path.clear();
  check(config, "file_path");
  config = LoggerConfig{};
  config.batch_size = 0;
  check(config, "batch_size");
  config = LoggerConfig{};
  config.queue_capacity = 0;
  check(config, "queue_capacity");
  config = LoggerConfig{};
  config.max_file_size = 0;
  check(config, "max_file_size");
  config = LoggerConfig{};
  for (const auto invalid : {4, 255}) {
    config.min_level = static_cast<LogLevel>(invalid);
    check(config, "min_level");
  }
}

// 非法配置、打开失败和获取大小失败都不留下半启动状态，并允许随后正常启动。
TEST_F(LoggerTest, StartReportsConfigurationAndFileErrors) {
  AsyncLogger logger;
  auto invalid = config_;
  invalid.batch_size = 0;
  EXPECT_TRUE(logger.Start(invalid).IsInvalidArgument());
  auto missing = config_;
  missing.file_path = (directory_ / "missing" / "test.log").string();
  EXPECT_TRUE(logger.Start(missing).IsIOError());
  auto directory = config_;
  directory.file_path = directory_.string();
  EXPECT_TRUE(logger.Start(directory).IsIOError());
  // /dev/null 可以打开，但不是具有可查询普通文件大小的文件。
  auto device = config_;
  device.file_path = "/dev/null";
  EXPECT_TRUE(logger.Start(device).IsIOError());
  EXPECT_FALSE(logger.IsRunning());
  ASSERT_TRUE(logger.Start(config_).ok());
  logger.Log(LogLevel::kInfo, "recovered");
  logger.Flush();
  EXPECT_NE(Read(config_.file_path).find("recovered"), std::string::npos);
}

// 多个生产者提交唯一标记，Flush 返回后逐行检查完整性、毫秒时间和 basename。
TEST_F(LoggerTest, ConcurrentWritesFlushDeterministicallyAndPreserveContent) {
  constexpr std::size_t kThreads = 6;
  constexpr std::size_t kRecords = 100;
  config_.queue_capacity = kThreads * kRecords;
  config_.batch_size = 7;
  AsyncLogger logger;
  ASSERT_TRUE(logger.Start(config_).ok());
  std::vector<std::thread> producers;
  for (std::size_t producer = 0; producer < kThreads; ++producer) {
    producers.emplace_back([&, producer] {
      for (std::size_t i = 0; i < kRecords; ++i) {
        logger.Log(LogLevel::kInfo,
                   "record-" + std::to_string(producer) + '-' + std::to_string(i),
                   "/source/producer.cpp", 42);
      }
    });
  }
  for (auto& producer : producers) {
    producer.join();
  }
  logger.Flush();
  const auto stats = logger.GetStats();
  EXPECT_EQ(stats.written_count, kThreads * kRecords);
  EXPECT_EQ(stats.dropped_count, 0U);
  EXPECT_GT(stats.queue_peak, 0U);
  EXPECT_LE(stats.queue_peak, config_.queue_capacity);
  EXPECT_FALSE(stats.file_output_failed);
  std::vector<std::vector<bool>> seen(kThreads, std::vector<bool>(kRecords));
  const std::regex format(
      R"(^\[[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}\] \[INFO\] \[thread:[^\]]+\] \[producer\.cpp:42\] record-([0-9]+)-([0-9]+)$)");
  std::istringstream input(Read(config_.file_path));
  std::string line;
  std::size_t count = 0;
  while (std::getline(input, line)) {
    std::smatch matches;
    ASSERT_TRUE(std::regex_match(line, matches, format)) << line;
    const auto producer = static_cast<std::size_t>(std::stoull(matches[1].str()));
    const auto index = static_cast<std::size_t>(std::stoull(matches[2].str()));
    ASSERT_LT(producer, kThreads);
    ASSERT_LT(index, kRecords);
    EXPECT_FALSE(seen[producer][index]);
    seen[producer][index] = true;
    ++count;
  }
  EXPECT_EQ(count, kThreads * kRecords);
}

// 按各个 min_level 检查过滤，并覆盖全部便利宏、空 file 和 Windows 风格 basename。
TEST_F(LoggerTest, FiltersEveryMinimumLevelAndFormatsSourceLocations) {
  AsyncLogger logger;
  for (const auto level : {LogLevel::kDebug, LogLevel::kInfo,
                           LogLevel::kWarn, LogLevel::kError}) {
    auto config = config_;
    config.min_level = level;
    config.file_path += std::to_string(static_cast<unsigned int>(level));
    ASSERT_TRUE(logger.Start(config).ok());
    NEXUSKV_LOG_DEBUG(logger, "debug-marker");
    NEXUSKV_LOG_INFO(logger, "info-marker");
    NEXUSKV_LOG_WARN(logger, "warn-marker");
    NEXUSKV_LOG_ERROR(logger, "error-marker");
    logger.Log(LogLevel::kError, "unknown-source");
    logger.Log(LogLevel::kError, "windows-source", "C:\\src\\win.cpp", 9);
    logger.Log(static_cast<LogLevel>(255), "invalid-level");
    logger.Flush();
    const auto content = Read(config.file_path);
    const std::vector<std::string> markers{
        "debug-marker", "info-marker", "warn-marker", "error-marker"};
    for (std::size_t i = 0; i < markers.size(); ++i) {
      EXPECT_EQ(content.find(markers[i]) != std::string::npos,
                i >= static_cast<std::size_t>(level));
    }
    EXPECT_NE(content.find("[logger_test.cpp:"), std::string::npos);
    EXPECT_NE(content.find("[unknown:0] unknown-source"), std::string::npos);
    EXPECT_NE(content.find("[win.cpp:9] windows-source"), std::string::npos);
    EXPECT_EQ(content.find("invalid-level"), std::string::npos);
    EXPECT_EQ(logger.GetStats().written_count,
              6U - static_cast<std::size_t>(level));
    logger.Shutdown();
  }
}

// 先写一条求得精确长度；等于阈值不滚动，再写一条才滚动，并逆序保留最近三份。
TEST_F(LoggerTest, RotationRetainsNewestArchivesAndHonorsExactSizeBoundary) {
  const auto emit = [](AsyncLogger& logger, int index) {
    logger.Log(LogLevel::kInfo, "rotation-" + std::to_string(index), "r.cpp", 1);
    logger.Flush();
  };
  AsyncLogger logger;
  ASSERT_TRUE(logger.Start(config_).ok());
  emit(logger, 0);
  logger.Shutdown();
  const auto record_size = std::filesystem::file_size(config_.file_path);
  config_.max_file_size = static_cast<std::uint64_t>(record_size * 2);
  ASSERT_TRUE(logger.Start(config_).ok());
  emit(logger, 1);
  EXPECT_FALSE(std::filesystem::exists(Archive(1)));
  EXPECT_EQ(std::filesystem::file_size(config_.file_path), config_.max_file_size);
  emit(logger, 2);
  EXPECT_NE(Read(Archive(1)).find("rotation-0"), std::string::npos);
  for (int i = 3; i < 10; ++i) {
    emit(logger, i);
  }
  EXPECT_NE(Read(config_.file_path).find("rotation-8"), std::string::npos);
  EXPECT_NE(Read(config_.file_path).find("rotation-9"), std::string::npos);
  for (std::size_t i = 1; i <= 3; ++i) {
    const auto content = Read(Archive(i));
    EXPECT_NE(content.find("rotation-" + std::to_string(8 - 2 * i)),
              std::string::npos);
    EXPECT_EQ(content.find("rotation-0"), std::string::npos);
    EXPECT_LE(std::filesystem::file_size(Archive(i)), config_.max_file_size);
  }
  EXPECT_FALSE(std::filesystem::exists(Archive(4)));
  EXPECT_FALSE(logger.GetStats().file_output_failed);
}

// 单条大于阈值时仍完整写入；0 个归档在下一条写入前截断并只保留最后一条。
TEST_F(LoggerTest, ZeroBackupsTruncatesAndOversizedRecordRemainsWhole) {
  config_.max_file_size = 1;
  config_.max_backup_files = 0;
  AsyncLogger logger;
  ASSERT_TRUE(logger.Start(config_).ok());
  const std::string large(2048, 'x');
  logger.Log(LogLevel::kInfo, large);
  logger.Flush();
  EXPECT_NE(Read(config_.file_path).find(large), std::string::npos);
  EXPECT_FALSE(std::filesystem::exists(Archive(1)));
  logger.Log(LogLevel::kInfo, "last-record");
  logger.Flush();
  const auto content = Read(config_.file_path);
  EXPECT_EQ(content.find(large), std::string::npos);
  EXPECT_NE(content.find("last-record"), std::string::npos);
  EXPECT_FALSE(std::filesystem::exists(Archive(1)));
  EXPECT_EQ(logger.GetStats().written_count, 2U);
}

// 后台停在可控 cerr 输出处，精确提交两条再丢五条，验证峰值和 Flush 等待批次输出。
TEST_F(LoggerTest, FullQueueDropsWithoutBlockingAndFlushWaitsForOutput) {
  config_.queue_capacity = 2;
  config_.batch_size = 1;
  config_.max_file_size = 1;
  config_.max_backup_files = 1;
  BlockRotation();
  AsyncLogger logger;
  ErrorCapture capture(logger, true);
  ASSERT_TRUE(logger.Start(config_).ok());
  logger.Log(LogLevel::kInfo, "seed");
  logger.Flush();
  logger.Log(LogLevel::kError, "rotation-failure");
  capture.WaitForOutput();
  logger.Log(LogLevel::kInfo, "queued-first");
  logger.Log(LogLevel::kInfo, "queued-second");
  for (int i = 0; i < 5; ++i) {
    logger.Log(LogLevel::kInfo, "dropped-marker");
  }
  const auto full = logger.GetStats();
  EXPECT_EQ(full.dropped_count, 5U);
  EXPECT_EQ(full.queue_peak, 2U);
  EXPECT_EQ(full.written_count, 1U);
  EXPECT_TRUE(full.file_output_failed);
  std::promise<void> attempting;
  auto entered = attempting.get_future();
  auto flush = std::async(std::launch::async, [&] {
    attempting.set_value();
    logger.Flush();
  });
  entered.get();
  EXPECT_EQ(flush.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
  capture.Release();
  flush.get();
  logger.Shutdown();
  EXPECT_EQ(logger.GetStats().written_count, 4U);
  const auto text = capture.Text();
  EXPECT_NE(text.find("rotation-failure"), std::string::npos);
  EXPECT_NE(text.find("queued-first"), std::string::npos);
  EXPECT_NE(text.find("queued-second"), std::string::npos);
  EXPECT_EQ(text.find("dropped-marker"), std::string::npos);
}

// 利用 Linux /dev/full 稳定触发重开后的写入/刷新失败，确认整条日志回退到 cerr。
TEST_F(LoggerTest, FileWriteAndFlushFailureFallsBackToStandardError) {
  config_.max_file_size = 1;
  config_.max_backup_files = 0;
  AsyncLogger logger;
  ErrorCapture capture(logger);
  ASSERT_TRUE(logger.Start(config_).ok());
  logger.Log(LogLevel::kInfo, "seed");
  logger.Flush();
  // Flush 已建立先后关系，消费者此时不访问路径；下一条滚动才会重新打开它。
  ASSERT_TRUE(std::filesystem::remove(config_.file_path));
  std::filesystem::create_symlink("/dev/full", config_.file_path);
  logger.Log(LogLevel::kError, "write-failure-marker");
  logger.Flush();
  EXPECT_TRUE(logger.GetStats().file_output_failed);
  EXPECT_NE(capture.Text().find("write-failure-marker"), std::string::npos);
  logger.Log(LogLevel::kError, "continued-fallback");
  logger.Flush();
  EXPECT_NE(capture.Text().find("continued-fallback"), std::string::npos);
  EXPECT_EQ(logger.GetStats().written_count, 3U);
}

// 重复 Start 不改变运行配置；停机幂等并排空，重启追加原文件且清零本轮统计。
TEST_F(LoggerTest, DuplicateStartIdempotentShutdownAndRestart) {
  AsyncLogger logger;
  EXPECT_FALSE(logger.IsRunning());
  logger.Log(LogLevel::kInfo, "before-start");
  logger.Flush();
  logger.Shutdown();
  ASSERT_TRUE(logger.Start(config_).ok());
  EXPECT_TRUE(logger.IsRunning());
  auto alternative = config_;
  alternative.file_path = (directory_ / "unused.log").string();
  EXPECT_TRUE(logger.Start(alternative).IsInvalidArgument());
  EXPECT_FALSE(std::filesystem::exists(alternative.file_path));
  logger.Log(LogLevel::kInfo, "first-run");
  logger.Shutdown();
  logger.Shutdown();
  EXPECT_FALSE(logger.IsRunning());
  EXPECT_EQ(logger.GetStats().written_count, 1U);
  logger.Log(LogLevel::kInfo, "after-stop");
  logger.Flush();
  ASSERT_TRUE(logger.Start(config_).ok());
  EXPECT_EQ(logger.GetStats().written_count, 0U);
  logger.Log(LogLevel::kInfo, "second-run");
  logger.Flush();
  const auto content = Read(config_.file_path);
  EXPECT_NE(content.find("first-run"), std::string::npos);
  EXPECT_NE(content.find("second-run"), std::string::npos);
  EXPECT_EQ(content.find("before-start"), std::string::npos);
  EXPECT_EQ(content.find("after-stop"), std::string::npos);
}

// 多个 Flush/Shutdown 可同时调用，且在停机开始前已入队的记录全部完成输出。
TEST_F(LoggerTest, ConcurrentFlushAndShutdownDrainAcceptedRecords) {
  config_.queue_capacity = 1000;
  AsyncLogger logger;
  ASSERT_TRUE(logger.Start(config_).ok());
  for (int i = 0; i < 500; ++i) {
    logger.Log(LogLevel::kInfo, "drain-" + std::to_string(i));
  }
  std::vector<std::thread> callers;
  for (int i = 0; i < 4; ++i) {
    callers.emplace_back([&] { logger.Flush(); });
    callers.emplace_back([&] { logger.Shutdown(); });
  }
  for (auto& caller : callers) {
    caller.join();
  }
  EXPECT_FALSE(logger.IsRunning());
  EXPECT_EQ(logger.GetStats().written_count, 500U);
  EXPECT_EQ(logger.GetStats().dropped_count, 0U);
  const auto content = Read(config_.file_path);
  std::size_t lines = 0;
  for (const char byte : content) {
    if (byte == '\n') {
      ++lines;
    }
  }
  EXPECT_EQ(lines, 500U);
}

// 不同实例的队列、统计和输出文件互相独立，默认实例则始终返回同一个对象。
TEST_F(LoggerTest, InstancesAreIndependentAndDestructorsDrain) {
  auto other_config = config_;
  other_config.file_path = (directory_ / "other.log").string();
  {
    AsyncLogger first;
    AsyncLogger second;
    ASSERT_TRUE(first.Start(config_).ok());
    ASSERT_TRUE(second.Start(other_config).ok());
    first.Log(LogLevel::kInfo, "first-only");
    second.Log(LogLevel::kInfo, "second-only");
  }
  EXPECT_NE(Read(config_.file_path).find("first-only"), std::string::npos);
  EXPECT_EQ(Read(config_.file_path).find("second-only"), std::string::npos);
  EXPECT_NE(Read(other_config.file_path).find("second-only"), std::string::npos);
  EXPECT_EQ(&AsyncLogger::Default(), &AsyncLogger::Default());
}

}  // namespace
}  // namespace nexuskv
