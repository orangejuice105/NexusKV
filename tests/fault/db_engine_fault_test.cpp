// 覆盖确定性掉电、半写尾部、恢复清理以及真实子进程强杀后的数据完整性。
#include "nexuskv/storage/db_engine.h"

#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace nexuskv {
namespace {
using Model = std::map<std::string, std::string>;
using Rows = std::vector<std::pair<std::string, std::string>>;
std::string Key(int index) { return "k" + std::to_string(100000 + index); }

// 大值推动多次轮转，交错覆写和删除让恢复必须正确处理版本及墓碑。
Status WriteBase(DbEngine& db, int count) {
  for (int i = 0; i < count; ++i) {
    Status status = db.Put(Key(i), std::string(256U, 'v') + Key(i));
    if (!status.ok()) return status;
    if (i % 7 == 0) {
      status = db.Put(Key(i), "new-" + Key(i));
      if (!status.ok()) return status;
    }
    if (i % 11 == 0) {
      status = db.Delete(Key(i));
      if (!status.ok()) return status;
    }
  }
  return Status::OK();
}
// 最后一批小值留在同一活跃 WAL，并跨 SST 覆写、删除旧键。
Status WriteTail(DbEngine& db, int base, int count) {
  for (int i = base; i < base + count; ++i) {
    const Status status = db.Put(Key(i), "wal-" + Key(i));
    if (!status.ok()) return status;
  }
  const Status status = db.Delete(Key(1));
  return status.ok() ? db.Put(Key(2), "wal-overwrite") : status;
}
Model Expected(int base, int tail) {
  Model model;
  for (int i = 0; i < base; ++i) {
    if (i % 11 != 0) model[Key(i)] = i % 7 == 0 ? "new-" + Key(i)
                                              : std::string(256U, 'v') + Key(i);
  }
  for (int i = base; i < base + tail; ++i) model[Key(i)] = "wal-" + Key(i);
  if (tail > 0) {
    model.erase(Key(1));
    model[Key(2)] = "wal-overwrite";
  }
  return model;
}

// 任一父进程断言失败也必须强杀并回收子进程，且关闭管道两端。
struct ChildGuard {
  ~ChildGuard() {
    if (pid > 0) { (void)::kill(pid, SIGKILL); (void)Reap(); }
    for (const int fd : fds) if (fd >= 0) (void)::close(fd);
  }
  pid_t Reap() {
    pid_t result;
    do { result = ::waitpid(pid, &status, 0); } while (result < 0 && errno == EINTR);
    if (result > 0) pid = -1;
    return result;
  }
  pid_t pid = -1;
  int fds[2] = {-1, -1};
  int status = 0;
};

class DbEngineFaultTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() /
                           "nexuskv-engine-fault-XXXXXX").string();
    const char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    path_ = directory_ + "/db";
    fs_ = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
    options_.file_system = fs_;
    options_.wal_sync_policy = WalSyncPolicy::kSyncEveryWrite;
    options_.memtable_max_bytes = 32768U;
    options_.l0_compaction_trigger = 4U;
    options_.l1_max_bytes = 8192U;
    options_.max_levels = 3U;
    options_.block_size = 256U;
    // 此处不打开引擎、不创建线程，确保强杀用例可以安全地先 fork。
  }
  void TearDown() override {
    if (fs_) fs_->ClearFaults();
    db_.reset();
    fs_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  std::string LatestWal() {
    std::vector<std::string> names;
    EXPECT_TRUE(fs_->ListDir(path_, &names).ok());
    std::uint64_t latest = 0;
    for (const auto& name : names) {
      std::uint64_t number = 0;
      if (ParseNumberedFileName(name, ".wal", &number) && number > latest) latest = number;
    }
    return latest == 0U ? std::string{} : WalFileName(path_, latest);
  }
  void ExpectModel(const Model& expected, int count) {
    for (int i = 0; i < count; ++i) {
      SCOPED_TRACE(Key(i));
      std::string value;
      const Status status = db_->Get(Key(i), &value);
      const auto found = expected.find(Key(i));
      if (found == expected.end()) {
        EXPECT_TRUE(status.IsNotFound()) << status.ToString();
      } else {
        EXPECT_TRUE(status.ok()) << status.ToString();
        EXPECT_EQ(value, found->second);
      }
    }
    Rows rows;
    ASSERT_TRUE(db_->Scan(ReadOptions{}, "", "", 0U, &rows).ok());
    EXPECT_EQ(rows, (Rows(expected.begin(), expected.end())));
  }
  std::string directory_, path_;
  DbOptions options_;
  std::shared_ptr<FaultInjectionFs> fs_;
  std::unique_ptr<DbEngine> db_;
};

// 多次刷盘和合并后模拟掉电，仅丢弃未确认的半写尾部，所有同步数据及墓碑保留。
TEST_F(DbEngineFaultTest, PowerLossAfterMultipleFlushesAndWalWritesRecoversAllSyncedData) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(WriteBase(*db_, 400).ok());
  ASSERT_TRUE(db_->Compact().ok());
  const auto flushes = db_->GetStats().flush_count;
  ASSERT_GE(flushes, 4U);
  ASSERT_GE(db_->GetStats().compaction_count, 1U);
  ASSERT_TRUE(WriteTail(*db_, 400, 50).ok());
  ASSERT_EQ(db_->GetStats().flush_count, flushes);
  ASSERT_EQ(db_->GetStats().active_mem_entries, 52U);
  const std::string active = LatestWal();
  ASSERT_FALSE(active.empty());
  std::uint64_t synced = 0, torn = 0;
  ASSERT_TRUE(fs_->GetFileSize(active, &synced).ok());
  fs_->InjectWriteError(active, 0U, 13U);
  EXPECT_TRUE(db_->Put(Key(450), std::string(128U, 'x')).IsIOError());
  ASSERT_TRUE(fs_->GetFileSize(active, &torn).ok());
  ASSERT_EQ(torn, synced + 13U);
  ASSERT_TRUE(fs_->DropUnsyncedData().ok());
  ASSERT_TRUE(fs_->GetFileSize(active, &torn).ok());
  EXPECT_EQ(torn, synced);
  EXPECT_TRUE(db_->Close().IsIOError());
  db_.reset();
  fs_->ClearFaults();
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ExpectModel(Expected(400, 50), 451);
}

// 保留真实半写帧直到重开，确认恢复精确截尾、保留前缀并允许继续追加。
TEST_F(DbEngineFaultTest, WalPartialWriteTailTruncatedAndRecoveredOnReopen) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(WriteBase(*db_, 20).ok());
  const auto sequence = db_->GetStats().last_sequence;
  const std::string active = LatestWal();
  ASSERT_FALSE(active.empty());
  std::uint64_t valid = 0, size = 0;
  ASSERT_TRUE(fs_->GetFileSize(active, &valid).ok());
  fs_->InjectWriteError(active, 0U, 17U);
  EXPECT_TRUE(db_->Put(Key(20), "partial-value").IsIOError());
  EXPECT_TRUE(db_->Close().IsIOError());
  db_.reset();
  fs_->ClearFaults();
  ASSERT_TRUE(fs_->GetFileSize(active, &size).ok());
  ASSERT_EQ(size, valid + 17U);
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(fs_->GetFileSize(active, &size).ok());
  EXPECT_EQ(size, valid);
  EXPECT_EQ(db_->GetStats().last_sequence, sequence);
  ExpectModel(Expected(20, 0), 21);
  ASSERT_TRUE(db_->Put(Key(20), "continued").ok());
  Model expected = Expected(20, 0);
  expected[Key(20)] = "continued";
  ExpectModel(expected, 21);
}

// 恢复只保留 MANIFEST 引用的 SST，并忽略且清理归档水位之前的伪旧日志。
TEST_F(DbEngineFaultTest, OrphanSstAndStaleWalCleanedOnRecovery) {
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ASSERT_TRUE(WriteBase(*db_, 100).ok());
  ASSERT_TRUE(db_->Compact().ok());
  ASSERT_TRUE(db_->Close().ok());
  db_.reset();
  std::unique_ptr<VersionSet> versions;
  ASSERT_TRUE(VersionSet::Open(fs_, path_, options_, nullptr, &versions).ok());
  ASSERT_GT(versions->LogNumber(), 1U);
  const std::string stale = WalFileName(path_, versions->LogNumber() - 1U);
  const std::string orphan = SstableFileName(path_, versions->NextFileNumber() + 100U);
  versions.reset();
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(fs_->NewWritableFile(orphan, &file).ok());
  ASSERT_TRUE(file->Append("orphan-table").ok());
  ASSERT_TRUE(file->Sync().ok());
  ASSERT_TRUE(file->Close().ok());
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, stale, WalOptions{}, &writer).ok());
  ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, 50000U, Key(0), "resurrected"}).ok());
  ASSERT_TRUE(writer->Close().ok());
  writer.reset();
  ASSERT_TRUE(std::filesystem::exists(orphan));
  ASSERT_TRUE(std::filesystem::exists(stale));
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  EXPECT_FALSE(std::filesystem::exists(orphan));
  EXPECT_FALSE(std::filesystem::exists(stale));
  ExpectModel(Expected(100, 0), 100);
}

// 父进程尚无引擎线程时先建管道并 fork；收到同步确认后立刻强杀，再全量核对。
TEST_F(DbEngineFaultTest, SigkillChildProcessRecoveryZeroLoss) {
  ASSERT_EQ(db_, nullptr);
  options_.file_system.reset();
  ChildGuard child;
  ASSERT_EQ(::pipe(child.fds), 0);
  child.pid = ::fork();
  if (child.pid == 0) {
    // 子进程不用 GTest 断言或正常退出；失败用 _exit，成功静默等待 SIGKILL。
    (void)::close(child.fds[0]);
    try {
      std::unique_ptr<DbEngine> engine;
      if (!DbEngine::Open(path_, options_, &engine).ok() ||
          !WriteBase(*engine, 500).ok() || !engine->Compact().ok()) ::_exit(10);
      const auto stats = engine->GetStats();
      if (stats.flush_count < 4U || stats.compaction_count < 1U) ::_exit(11);
      if (!WriteTail(*engine, 500, 80).ok()) ::_exit(12);
      if (engine->GetStats().flush_count != stats.flush_count ||
          engine->GetStats().active_mem_entries != 82U) ::_exit(13);
      const char done = 'K';
      ssize_t sent;
      do { sent = ::write(child.fds[1], &done, 1U); } while (sent < 0 && errno == EINTR);
      if (sent != 1) ::_exit(14);
      (void)::close(child.fds[1]);
      for (;;) (void)::pause();
    } catch (...) { ::_exit(15); }
  }
  ASSERT_GT(child.pid, 0);
  (void)::close(child.fds[1]);
  child.fds[1] = -1;
  pollfd ready{child.fds[0], POLLIN, 0};
  int polled;
  do { polled = ::poll(&ready, 1U, 120000); } while (polled < 0 && errno == EINTR);
  ASSERT_EQ(polled, 1) << "等待子进程完成同步写入超时或失败";
  ASSERT_NE(ready.revents & POLLIN, 0) << "子进程未确认全部写入成功";
  char done = 0;
  ssize_t received;
  do { received = ::read(child.fds[0], &done, 1U); } while (received < 0 && errno == EINTR);
  ASSERT_EQ(received, 1);
  ASSERT_EQ(done, 'K');
  ASSERT_EQ(::kill(child.pid, SIGKILL), 0);
  const pid_t killed = child.pid;
  ASSERT_EQ(child.Reap(), killed);
  ASSERT_TRUE(WIFSIGNALED(child.status));
  EXPECT_EQ(WTERMSIG(child.status), SIGKILL);
  ASSERT_TRUE(DbEngine::Open(path_, options_, &db_).ok());
  ExpectModel(Expected(500, 80), 580);
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
