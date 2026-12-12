// 通过公开接口验证读写、分层持久化、缓存与并发快照的一致性。
#include "nexuskv/storage/db_engine.h"

#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace nexuskv {
namespace {

using Model = std::map<std::string, std::string>;
using Rows = std::vector<std::pair<std::string, std::string>>;

std::string Key(int index) { return "k" + std::to_string(100000 + index); }

class DbEngineTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() /
                           "nexuskv-engine-XXXXXX").string();
    const char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    path_ = directory_ + "/db";
  }
  void TearDown() override {
    db_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  void UseSmallTables() {
    options_.memtable_max_bytes = 2048U;
    options_.l0_compaction_trigger = 4U;
    options_.l1_max_bytes = 8192U;
    options_.max_levels = 3U;
    options_.block_size = 256U;
  }
  // 同时检查所有存在键、所有删除键和全量有序扫描，防止墓碑被遗漏。
  void ExpectModel(const Model& expected, int key_count) {
    for (int i = 0; i < key_count; ++i) {
      const std::string key = Key(i);
      SCOPED_TRACE(key);
      std::string value;
      const Status status = db_->Get(key, &value);
      const auto found = expected.find(key);
      if (found == expected.end()) {
        EXPECT_TRUE(status.IsNotFound()) << status.ToString();
      } else {
        EXPECT_TRUE(status.ok()) << status.ToString();
        EXPECT_EQ(value, found->second);
      }
    }
    Rows actual;
    ASSERT_TRUE(db_->Scan(ReadOptions{}, "", "", 0U, &actual).ok());
    EXPECT_EQ(actual, (Rows(expected.begin(), expected.end())));
  }

  std::string directory_;
  std::string path_;
  DbOptions options_;
  std::unique_ptr<DbEngine> db_;
};

// 基本读写覆盖空键、二进制键值、墓碑以及半开区间和扫描数量上限。
TEST_F(DbEngineTest, BasicPutGetDeleteAndScan) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(db_->Put("a", "one").ok());
  std::string value;
  const DbEngine& reader = *db_;
  ASSERT_TRUE(reader.Get("a", &value).ok());
  EXPECT_EQ(value, "one");
  ASSERT_TRUE(db_->Put("a", "two").ok());
  ASSERT_TRUE(reader.Get(ReadOptions{}, "a", &value).ok());
  EXPECT_EQ(value, "two");
  ASSERT_TRUE(db_->Delete("a").ok());
  EXPECT_TRUE(reader.Get("a", &value).IsNotFound());
  ASSERT_TRUE(db_->Put("a", "two").ok());
  const std::string binary_key("b\0k", 3U), binary_value("v\0x", 3U);
  ASSERT_TRUE(db_->Put("", "empty").ok());
  ASSERT_TRUE(db_->Put(binary_key, binary_value).ok());
  ASSERT_TRUE(reader.Get("", &value).ok());
  EXPECT_EQ(value, "empty");
  ASSERT_TRUE(reader.Get(binary_key, &value).ok());
  EXPECT_EQ(value, binary_value);
  for (const auto* key : {"c", "d", "z"}) ASSERT_TRUE(db_->Put(key, key).ok());
  Rows actual;
  ASSERT_TRUE(reader.Scan(ReadOptions{}, "a", "d", 0U, &actual).ok());
  EXPECT_EQ(actual, (Rows{{"a", "two"}, {binary_key, binary_value}, {"c", "c"}}));
  ASSERT_TRUE(reader.Scan(ReadOptions{}, "c", "", 0U, &actual).ok());
  EXPECT_EQ(actual, (Rows{{"c", "c"}, {"d", "d"}, {"z", "z"}}));
  ASSERT_TRUE(reader.Scan(ReadOptions{}, "", "", 2U, &actual).ok());
  EXPECT_EQ(actual, (Rows{{"", "empty"}, {"a", "two"}}));
}

// 重开同时恢复已经刷入 L0 的旧值和仅在 WAL 中的新值、覆写及删除墓碑。
TEST_F(DbEngineTest, PersistsAcrossReopenFromWalAndFlushedSst) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  Model expected;
  for (int i = 0; i < 96; ++i) {
    expected[Key(i)] = "old-" + Key(i);
    ASSERT_TRUE(db_->Put(Key(i), expected.at(Key(i))).ok());
  }
  ASSERT_TRUE(db_->Flush().ok());
  ASSERT_GT(db_->GetStats().level_file_counts.at(0U), 0U);
  for (int i = 0; i < 144; ++i) {
    if (i >= 96 || i % 3 == 0) {
      expected[Key(i)] = "new-" + Key(i);
      ASSERT_TRUE(db_->Put(Key(i), expected.at(Key(i))).ok());
    }
    if (i % 5 == 0) {
      ASSERT_TRUE(db_->Delete(Key(i)).ok());
      expected.erase(Key(i));
    }
  }
  EXPECT_EQ(db_->GetStats().flush_count, 1U);
  EXPECT_GT(db_->GetStats().active_mem_entries, 0U);
  ASSERT_TRUE(db_->Close().ok());
  db_.reset();
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ExpectModel(expected, 144);
}

// 小容量表自动触发多次刷盘和合并，手动收尾后逐键及扫描对照黄金模型。
TEST_F(DbEngineTest, TriggersMultipleFlushesAndAutoCompaction) {
  UseSmallTables();
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  Model expected;
  for (int i = 0; i < 1280; ++i) {
    const std::string key = Key(i);
    expected[key] = std::string(96U, 'a') + key;
    ASSERT_TRUE(db_->Put(key, expected.at(key)).ok());
    if (i % 3 == 0) {
      expected[key] = std::string(96U, 'b') + key;
      ASSERT_TRUE(db_->Put(key, expected.at(key)).ok());
    }
    if (i % 5 == 0) {
      ASSERT_TRUE(db_->Delete(key).ok());
      expected.erase(key);
    }
  }
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (db_->GetStats().compaction_count == 0U &&
         std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
  EXPECT_GE(db_->GetStats().compaction_count, 1U);
  ASSERT_TRUE(db_->Compact().ok());
  EXPECT_GE(db_->GetStats().flush_count, 4U);
  EXPECT_GE(db_->GetStats().compaction_count, 1U);
  ExpectModel(expected, 1280);
}

// 数据刷盘后反复读取同一热点，确认真实 SST 读路径产生块缓存命中。
TEST_F(DbEngineTest, BlockCacheAcceleratesHotReads) {
  options_.block_cache_bytes = 64U * 1024U;
  options_.block_cache_shards = 1U;
  options_.block_size = 256U;
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  for (int i = 0; i < 64; ++i) {
    ASSERT_TRUE(db_->Put(Key(i), std::string(64U, 'v')).ok());
  }
  ASSERT_TRUE(db_->Flush().ok());
  EXPECT_EQ(db_->GetStats().active_mem_entries, 0U);
  for (int i = 0; i < 50; ++i) {
    std::string value;
    ASSERT_TRUE(db_->Get(Key(17), &value).ok());
    EXPECT_EQ(value, std::string(64U, 'v'));
  }
  EXPECT_GT(db_->GetStats().block_cache_stats.hits, 0U);
}

// 两个写者与三个读扫线程同时启动，小表及单后台线程施加刷盘等待压力。
TEST_F(DbEngineTest, ConcurrentWritersReadersAndScanners) {
  UseSmallTables();
  options_.max_background_threads = 1U;
  options_.max_background_queue_size = 1U;
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  std::atomic<int> ready{0}, writers_left{2}, failures{0};
  std::atomic<bool> start{false};
  std::vector<std::thread> threads;
  threads.reserve(5U);
  const auto await_start = [&] {
    ++ready;
    while (!start.load()) std::this_thread::yield();
  };
  for (int writer = 0; writer < 2; ++writer) {
    threads.emplace_back([&, writer] {
      await_start();
      for (int i = writer; i < 640; i += 2) {
        const std::string key = Key(i);
        if (!db_->Put(key, "old-" + key).ok()) ++failures;
        if (!db_->Put(key, "new-" + key + std::string(64U, 'v')).ok()) ++failures;
        if (i % 7 == 0 && !db_->Delete(key).ok()) ++failures;
      }
      --writers_left;
    });
  }
  for (int reader = 0; reader < 3; ++reader) {
    threads.emplace_back([&, reader] {
      await_start();
      int index = reader;
      do {
        const std::string key = Key(index);
        std::string value;
        const Status status = db_->Get(key, &value);
        if (!status.ok() && !status.IsNotFound()) ++failures;
        if (status.ok() && value != "old-" + key &&
            value != "new-" + key + std::string(64U, 'v')) ++failures;
        Rows rows;
        if (!db_->Scan(ReadOptions{}, key, "", 16U, &rows).ok()) ++failures;
        if (rows.size() > 16U) ++failures;
        std::string previous;
        for (const auto& row : rows) {
          if (row.first < key || row.first > Key(639) ||
              (!previous.empty() && previous >= row.first) ||
              (row.second != "old-" + row.first &&
               row.second != "new-" + row.first + std::string(64U, 'v'))) ++failures;
          previous = row.first;
        }
        index = (index + 17) % 640;
      } while (writers_left.load() != 0);
    });
  }
  while (ready.load() != 5) std::this_thread::yield();
  start.store(true);
  for (auto& thread : threads) thread.join();
  ASSERT_EQ(failures.load(), 0);
  Model expected;
  for (int i = 0; i < 640; ++i) {
    if (i % 7 != 0) expected[Key(i)] = "new-" + Key(i) + std::string(64U, 'v');
  }
  ASSERT_TRUE(db_->Compact().ok());
  EXPECT_GE(db_->GetStats().flush_count, 4U);
  EXPECT_GE(db_->GetStats().compaction_count, 1U);
  ExpectModel(expected, 640);
}

// 重复关闭返回成功；关闭后所有依赖引擎运行状态的接口均明确拒绝操作。
TEST_F(DbEngineTest, CloseIsIdempotentAndRejectsSubsequentOperations) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(db_->Put("key", "value").ok());
  ASSERT_TRUE(db_->Close().ok());
  EXPECT_TRUE(db_->Close().ok());
  std::string value;
  Rows rows;
  EXPECT_FALSE(db_->Put("key", "next").ok());
  EXPECT_FALSE(db_->Get("key", &value).ok());
  EXPECT_FALSE(db_->Scan(ReadOptions{}, "", "", 0U, &rows).ok());
  EXPECT_FALSE(db_->Flush().ok());
  EXPECT_FALSE(db_->Delete("key").ok());
  EXPECT_FALSE(db_->Compact().ok());
}

// 不同文件系统实例、含 .. 的路径和符号链接都应命中同一个 LOCK 文件。
TEST_F(DbEngineTest, RejectsConcurrentDoubleOpenSameProcessAndAliasPath) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  const std::string link = directory_ + "/alias";
  std::filesystem::create_directory_symlink(path_, link);
  std::unique_ptr<DbEngine> other;
  for (const auto& dir : {path_, path_ + "/../db/", link}) {
    SCOPED_TRACE(dir);
    const Status status = DbEngine::Open(dir, options_, &other);
    ASSERT_TRUE(status.IsBusy()) << status.ToString();
    EXPECT_NE(status.Message().find("同进程"), std::string_view::npos);
    EXPECT_EQ(other, nullptr);
  }
  ASSERT_TRUE(db_->Put("key", "value").ok());
  ASSERT_TRUE(db_->Close().ok());
  // 特意保留原对象，确保 Close 已归还锁，不必等待析构。
  ASSERT_TRUE(DbEngine::Open(path_, options_, &other).ok());
  std::string value;
  ASSERT_TRUE(other->Get("key", &value).ok());
  EXPECT_EQ(value, "value");
}

// fork 时还没有引擎线程。子进程持锁并同步写入后通知父进程，收到管道 EOF 后直接退出。
TEST_F(DbEngineTest, RejectsCrossProcessOpenAndRecoversAfterChildExit) {
  int ready[2];
  int release[2];
  ASSERT_EQ(::pipe(ready), 0);
  if (::pipe(release) != 0) {
    (void)::close(ready[0]);
    (void)::close(ready[1]);
    FAIL() << "创建退出通知管道失败";
  }
  const pid_t child = ::fork();
  if (child == 0) {
    (void)::close(ready[0]);
    (void)::close(release[1]);
    if (!DbEngine::Open(path_, options_, &db_).ok() ||
        !db_->Put("child", "synced").ok()) {
      ::_exit(1);
    }
    ssize_t count;
    do {
      count = ::write(ready[1], "K", 1U);
    } while (count < 0 && errno == EINTR);
    if (count != 1) ::_exit(2);
    char unused = 0;
    do {
      count = ::read(release[0], &unused, 1U);
    } while (count < 0 && errno == EINTR);
    ::_exit(count == 0 ? 0 : 3);  // 跳过 Close 和析构，由内核回收锁。
  }
  (void)::close(ready[1]);
  (void)::close(release[0]);
  if (child < 0) {
    (void)::close(ready[0]);
    (void)::close(release[1]);
    FAIL() << "fork 失败";
  }

  // 回收子进程前不做致命断言。即使启动超时也要结束子进程并收回管道。
  pollfd event{ready[0], POLLIN, 0};
  int polled;
  do {
    polled = ::poll(&event, 1U, 30000);
  } while (polled < 0 && errno == EINTR);
  const bool notified = polled == 1 && (event.revents & POLLIN) != 0;
  Status competing;
  if (notified) {
    competing = DbEngine::Open(path_, options_, &db_);
  } else {
    (void)::kill(child, SIGKILL);
  }
  (void)::close(ready[0]);
  (void)::close(release[1]);
  int exit_status = 0;
  pid_t waited;
  do {
    waited = ::waitpid(child, &exit_status, 0);
  } while (waited < 0 && errno == EINTR);
  ASSERT_EQ(waited, child);
  ASSERT_TRUE(WIFEXITED(exit_status));
  ASSERT_EQ(WEXITSTATUS(exit_status), 0);
  ASSERT_TRUE(notified);
  ASSERT_TRUE(competing.IsBusy()) << competing.ToString();
  EXPECT_NE(competing.Message().find("其他进程"), std::string_view::npos);
  EXPECT_EQ(db_, nullptr);
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  std::string value;
  ASSERT_TRUE(db_->Get("child", &value).ok());
  EXPECT_EQ(value, "synced");
}

// 不存在目录、空目录和已有数据库分别遵守建库与拒绝覆盖选项。
TEST_F(DbEngineTest, OpenRespectsCreateIfMissingAndErrorIfExists) {
  options_.create_if_missing = false;
  EXPECT_TRUE(DbEngine::Open(path_, options_, &db_).IsNotFound());
  EXPECT_EQ(db_, nullptr);
  EXPECT_FALSE(std::filesystem::exists(path_));
  ASSERT_TRUE(std::filesystem::create_directory(path_));
  EXPECT_TRUE(DbEngine::Open(path_, options_, &db_).IsNotFound());
  EXPECT_EQ(db_, nullptr);
  options_.create_if_missing = true;
  options_.error_if_exists = true;
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(db_->Put("keep", "value").ok());
  ASSERT_TRUE(db_->Close().ok());
  db_.reset();
  EXPECT_TRUE(DbEngine::Open(path_, options_, &db_).IsInvalidArgument());
  EXPECT_EQ(db_, nullptr);
  options_.create_if_missing = false;
  options_.error_if_exists = false;
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  std::string value;
  ASSERT_TRUE(db_->Get("keep", &value).ok());
  EXPECT_EQ(value, "value");
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
