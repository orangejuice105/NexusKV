#include "nexuskv/common/file_system.h"
#include "nexuskv/common/options.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

namespace nexuskv {
namespace {

class FileSystemTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char pattern[] = "/tmp/nexuskv_file_system_test_XXXXXX";
    const char* const created = ::mkdtemp(pattern);
    ASSERT_NE(created, nullptr);
    directory_ = created;
    base_ = NewPosixFileSystem();
    ASSERT_NE(base_, nullptr);
    faults_ = std::make_shared<FaultInjectionFs>(base_);
  }

  void TearDown() override {
    faults_.reset();
    base_.reset();
    if (!directory_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(directory_, error);
      EXPECT_FALSE(static_cast<bool>(error)) << error.message();
    }
  }

  std::string Path(std::string_view name) const {
    return directory_ + "/" + std::string(name);
  }

  Status WriteFile(FileSystem& fs, const std::string& path,
                   std::string_view data) {
    std::unique_ptr<WritableFile> file;
    Status status = fs.NewWritableFile(path, &file);
    if (!status.ok()) {
      return status;
    }
    status = file->Append(data);
    if (!status.ok()) {
      return status;
    }
    return file->Close();
  }

  std::string ReadDisk(const std::string& path) const {
    std::ifstream input(path, std::ios::binary);
    EXPECT_TRUE(input.is_open()) << path;
    return std::string(std::istreambuf_iterator<char>(input),
                       std::istreambuf_iterator<char>());
  }

  std::string directory_;
  std::shared_ptr<FileSystem> base_;
  std::shared_ptr<FaultInjectionFs> faults_;
};

// 小写入合批后刷新，大写入完整保存，关闭幂等且拒绝后续操作。
TEST_F(FileSystemTest, BufferedAndLargeWritesFlushSyncAndClose) {
  PosixFileSystem fs;
  const std::string path = Path("writes");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(fs.NewWritableFile(path, &file).ok());
  ASSERT_NE(file, nullptr);
  std::string expected;
  for (std::size_t index = 0; index < 1000U; ++index) {
    ASSERT_TRUE(file->Append("small;").ok());
    expected += "small;";
  }
  EXPECT_EQ(ReadDisk(path), "");
  ASSERT_TRUE(file->Flush().ok());
  EXPECT_EQ(ReadDisk(path), expected);
  const std::string large(64U * 1024U + 137U, 'L');
  ASSERT_TRUE(file->Append(large).ok());
  expected += large;
  ASSERT_TRUE(file->Sync().ok());
  EXPECT_EQ(ReadDisk(path), expected);
  ASSERT_TRUE(file->Append("close-tail").ok());
  expected += "close-tail";
  ASSERT_TRUE(file->Close().ok());
  EXPECT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), expected);
  EXPECT_TRUE(file->Append("rejected").IsIOError());
  EXPECT_TRUE(file->Flush().IsIOError());
  EXPECT_TRUE(file->Sync().IsIOError());
  EXPECT_TRUE(file->Truncate(0).IsIOError());
}

// 顺序读与跳过共享偏移，短读和重复 EOF 均成功并清空旧结果。
TEST_F(FileSystemTest, SequentialReadSkipAndEof) {
  const std::string path = Path("sequential");
  ASSERT_TRUE(WriteFile(*base_, path, "abcdefghij").ok());
  std::unique_ptr<SequentialFile> file;
  ASSERT_TRUE(base_->NewSequentialFile(path, &file).ok());
  std::string result = "stale";
  ASSERT_TRUE(file->Read(3U, &result).ok());
  EXPECT_EQ(result, "abc");
  ASSERT_TRUE(file->Skip(2).ok());
  ASSERT_TRUE(file->Read(2U, &result).ok());
  EXPECT_EQ(result, "fg");
  ASSERT_TRUE(file->Read(100U, &result).ok());
  EXPECT_EQ(result, "hij");
  for (std::size_t index = 0; index < 2U; ++index) {
    result = "stale";
    ASSERT_TRUE(file->Read(1U, &result).ok());
    EXPECT_TRUE(result.empty());
  }
  ASSERT_TRUE(file->Skip(1000).ok());
  ASSERT_TRUE(file->Skip(0).ok());
  result = "stale";
  ASSERT_TRUE(file->Read(10U, &result).ok());
  EXPECT_TRUE(result.empty());
  EXPECT_TRUE(file->Read(1U, nullptr).IsInvalidArgument());
  EXPECT_TRUE(file->Read(0U, nullptr).IsInvalidArgument());
  ASSERT_TRUE(base_->NewSequentialFile(path, &file).ok());
  result = "stale";
  ASSERT_TRUE(file->Read(0U, &result).ok());
  EXPECT_TRUE(result.empty());
  ASSERT_TRUE(file->Read(1U, &result).ok());
  EXPECT_EQ(result, "a");
}

// 所有空输出参数均返回参数错误，打开失败时清空已有句柄。
TEST_F(FileSystemTest, NullOutputsAndFailedOpens) {
  const std::string path = Path("parameters");
  ASSERT_TRUE(WriteFile(*base_, path, "data").ok());
  EXPECT_TRUE(base_->NewSequentialFile(path, nullptr).IsInvalidArgument());
  EXPECT_TRUE(base_->NewRandomAccessFile(path, nullptr).IsInvalidArgument());
  EXPECT_TRUE(base_->NewWritableFile(path, nullptr).IsInvalidArgument());
  EXPECT_TRUE(base_->NewAppendableFile(path, nullptr).IsInvalidArgument());
  EXPECT_TRUE(base_->FileExists(path, nullptr).IsInvalidArgument());
  EXPECT_TRUE(base_->GetFileSize(path, nullptr).IsInvalidArgument());
  EXPECT_TRUE(base_->ListDir(directory_, nullptr).IsInvalidArgument());
  std::unique_ptr<SequentialFile> sequential;
  std::unique_ptr<RandomAccessFile> random;
  std::unique_ptr<WritableFile> writable;
  ASSERT_TRUE(base_->NewSequentialFile(path, &sequential).ok());
  ASSERT_TRUE(base_->NewRandomAccessFile(path, &random).ok());
  EXPECT_TRUE(random->Read(0, 1U, nullptr).IsInvalidArgument());
  EXPECT_TRUE(random->Read(0, 0U, nullptr).IsInvalidArgument());
  const std::string missing = Path("missing/child");
  EXPECT_TRUE(base_->NewSequentialFile(missing, &sequential).IsIOError());
  EXPECT_EQ(sequential, nullptr);
  EXPECT_TRUE(base_->NewRandomAccessFile(missing, &random).IsIOError());
  EXPECT_EQ(random, nullptr);
  ASSERT_TRUE(base_->NewWritableFile(path, &writable).ok());
  EXPECT_TRUE(base_->NewWritableFile(missing, &writable).IsIOError());
  EXPECT_EQ(writable, nullptr);
  ASSERT_TRUE(base_->NewAppendableFile(path, &writable).ok());
  EXPECT_TRUE(base_->NewAppendableFile(missing, &writable).IsIOError());
  EXPECT_EQ(writable, nullptr);
}

// 同一随机读句柄并发读取独立偏移，各线程只使用自己的结果缓冲。
TEST_F(FileSystemTest, ConcurrentRandomReadsAndEof) {
  const std::string path = Path("random");
  std::string data(256U * 1024U, '\0');
  for (std::size_t index = 0; index < data.size(); ++index) {
    data[index] = static_cast<char>('a' + static_cast<int>(index % 26U));
  }
  ASSERT_TRUE(WriteFile(*base_, path, data).ok());
  std::unique_ptr<RandomAccessFile> file;
  ASSERT_TRUE(base_->NewRandomAccessFile(path, &file).ok());
  std::string result = "stale";
  ASSERT_TRUE(file->Read(static_cast<std::uint64_t>(data.size() - 3U),
                         100U, &result).ok());
  EXPECT_EQ(result, data.substr(data.size() - 3U));
  for (const std::size_t offset : {data.size(), data.size() + 10U}) {
    result = "stale";
    ASSERT_TRUE(file->Read(static_cast<std::uint64_t>(offset), 5U, &result).ok());
    EXPECT_TRUE(result.empty());
  }
  result = "stale";
  ASSERT_TRUE(file->Read(0, 0U, &result).ok());
  EXPECT_TRUE(result.empty());
  std::atomic<bool> matched{true};
  std::vector<std::thread> workers;
  workers.reserve(8U);
  for (std::size_t worker = 0; worker < 8U; ++worker) {
    workers.emplace_back([&file, &data, &matched, worker]() {
      for (std::size_t iteration = 0; iteration < 256U; ++iteration) {
        const std::size_t offset =
            (worker * 104729U + iteration * 8191U) % (data.size() + 64U);
        const std::size_t count = 1U + (worker + iteration) % 1024U;
        std::string actual;
        const Status status = file->Read(
            static_cast<std::uint64_t>(offset), count, &actual);
        const std::string expected =
            offset < data.size() ? data.substr(offset, count) : std::string();
        if (!status.ok() || actual != expected) {
          matched.store(false, std::memory_order_relaxed);
        }
      }
    });
  }
  for (std::thread& worker : workers) {
    worker.join();
  }
  EXPECT_TRUE(matched.load(std::memory_order_relaxed));
}

// 追加打开保留原数据，句柄及路径截断均支持缩短、补零扩展。
TEST_F(FileSystemTest, AppendableAndTruncateShrinkAndExtend) {
  const std::string path = Path("truncate");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(base_->NewAppendableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("abcdef").ok());
  ASSERT_TRUE(file->Close().ok());
  ASSERT_TRUE(base_->NewAppendableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("gh").ok());
  ASSERT_TRUE(file->Truncate(4).ok());
  EXPECT_EQ(ReadDisk(path), "abcd");
  ASSERT_TRUE(file->Append("XY").ok());
  ASSERT_TRUE(file->Flush().ok());
  EXPECT_EQ(ReadDisk(path), "abcdXY");
  ASSERT_TRUE(file->Truncate(9).ok());
  EXPECT_EQ(ReadDisk(path), std::string("abcdXY") + std::string(3U, '\0'));
  ASSERT_TRUE(file->Append("Z").ok());
  ASSERT_TRUE(file->Sync().ok());
  ASSERT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), std::string("abcdXY") + std::string(3U, '\0') + "Z");
  ASSERT_TRUE(base_->TruncateFile(path, 3).ok());
  EXPECT_EQ(ReadDisk(path), "abc");
  ASSERT_TRUE(base_->TruncateFile(path, 7).ok());
  EXPECT_EQ(ReadDisk(path), std::string("abc") + std::string(4U, '\0'));
  std::uint64_t size = 0;
  ASSERT_TRUE(base_->GetFileSize(path, &size).ok());
  EXPECT_EQ(size, std::uint64_t{7});
}

// 递归建目录可重复调用，列表排序且排除点目录，普通文件阻止建目录。
TEST_F(FileSystemTest, DirectoriesAndSortedEntries) {
  ASSERT_TRUE(base_->CreateDirIfMissing(Path("a/b/c")).ok());
  EXPECT_TRUE(base_->CreateDirIfMissing(Path("a/b/c")).ok());
  ASSERT_TRUE(WriteFile(*base_, Path("zeta"), "z").ok());
  ASSERT_TRUE(WriteFile(*base_, Path("alpha"), "a").ok());
  ASSERT_TRUE(WriteFile(*base_, Path("blocker"), "b").ok());
  EXPECT_TRUE(base_->CreateDirIfMissing(Path("blocker")).IsIOError());
  EXPECT_TRUE(base_->CreateDirIfMissing(Path("blocker/child")).IsIOError());
  std::vector<std::string> entries{"stale"};
  ASSERT_TRUE(base_->ListDir(directory_, &entries).ok());
  const std::vector<std::string> expected{"a", "alpha", "blocker", "zeta"};
  EXPECT_EQ(entries, expected);
  ASSERT_TRUE(base_->ListDir(Path("a/b/c"), &entries).ok());
  EXPECT_TRUE(entries.empty());
  EXPECT_TRUE(base_->SyncDir(directory_).ok());
  EXPECT_TRUE(base_->SyncDir(Path("a/b/c")).ok());
}

// 路径查询、替换重命名与删除反映真实文件状态和长度。
TEST_F(FileSystemTest, ExistsSizeRenameRemoveAndSyncDir) {
  const std::string source = Path("source");
  const std::string target = Path("target");
  bool exists = true;
  ASSERT_TRUE(base_->FileExists(source, &exists).ok());
  EXPECT_FALSE(exists);
  std::uint64_t size = 0;
  EXPECT_TRUE(base_->GetFileSize(source, &size).IsIOError());
  ASSERT_TRUE(WriteFile(*base_, source, "source-data").ok());
  ASSERT_TRUE(WriteFile(*base_, target, "old").ok());
  ASSERT_TRUE(base_->FileExists(source, &exists).ok());
  EXPECT_TRUE(exists);
  ASSERT_TRUE(base_->GetFileSize(source, &size).ok());
  EXPECT_EQ(size, std::uint64_t{11});
  ASSERT_TRUE(base_->RenameFile(source, target).ok());
  ASSERT_TRUE(base_->SyncDir(directory_).ok());
  EXPECT_EQ(ReadDisk(target), "source-data");
  ASSERT_TRUE(base_->FileExists(source, &exists).ok());
  EXPECT_FALSE(exists);
  ASSERT_TRUE(base_->FileExists(target, &exists).ok());
  EXPECT_TRUE(exists);
  ASSERT_TRUE(base_->RemoveFile(target).ok());
  ASSERT_TRUE(base_->SyncDir(directory_).ok());
  ASSERT_TRUE(base_->FileExists(target, &exists).ok());
  EXPECT_FALSE(exists);
}

// 完整写故障持续拒绝目标路径，其他路径正常，清除规则后恢复。
TEST_F(FileSystemTest, InjectWriteErrorFailsCompletelyAndCanBeCleared) {
  const std::string path = Path("write-target");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(faults_->NewWritableFile(path, &file).ok());
  faults_->InjectWriteError("write-target");
  EXPECT_TRUE(file->Append("lost").IsIOError());
  EXPECT_TRUE(file->Append("still-lost").IsIOError());
  EXPECT_EQ(ReadDisk(path), "");
  ASSERT_TRUE(WriteFile(*faults_, Path("unaffected"), "ok").ok());
  EXPECT_EQ(ReadDisk(Path("unaffected")), "ok");
  faults_->ClearFaults();
  ASSERT_TRUE(file->Append("recovered").ok());
  ASSERT_TRUE(file->Sync().ok());
  ASSERT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), "recovered");
}

// 部分写故障返回错误前将指定前缀真实刷新到文件。
TEST_F(FileSystemTest, InjectWriteErrorPersistsExactlyThePartialPrefix) {
  const std::string path = Path("partial");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(faults_->NewWritableFile(path, &file).ok());
  faults_->InjectWriteError("partial", 0U, 4U);
  EXPECT_TRUE(file->Append("abcdefghij").IsIOError());
  EXPECT_EQ(ReadDisk(path), "abcd");
  std::uint64_t size = 0;
  ASSERT_TRUE(base_->GetFileSize(path, &size).ok());
  EXPECT_EQ(size, std::uint64_t{4});
  faults_->ClearFaults();
  ASSERT_TRUE(file->Append("efghij").ok());
  ASSERT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), "abcdefghij");
}

// 延迟规则只计数路径匹配的写调用，阈值后持续失败直至清除。
TEST_F(FileSystemTest, WriteFaultCountsOnlyMatchingPaths) {
  const std::string path = Path("delayed-target");
  std::unique_ptr<WritableFile> target;
  std::unique_ptr<WritableFile> other;
  ASSERT_TRUE(faults_->NewWritableFile(path, &target).ok());
  ASSERT_TRUE(faults_->NewWritableFile(Path("other"), &other).ok());
  faults_->InjectWriteError("delayed-target", 2U);
  for (std::size_t index = 0; index < 5U; ++index) {
    ASSERT_TRUE(other->Append("x").ok());
  }
  ASSERT_TRUE(target->Append("one").ok());
  ASSERT_TRUE(other->Append("x").ok());
  ASSERT_TRUE(target->Append("two").ok());
  EXPECT_TRUE(target->Append("three").IsIOError());
  EXPECT_TRUE(target->Append("four").IsIOError());
  ASSERT_TRUE(target->Flush().ok());
  EXPECT_EQ(ReadDisk(path), "onetwo");
  faults_->ClearFaults();
  ASSERT_TRUE(target->Append("five").ok());
  ASSERT_TRUE(target->Close().ok());
  ASSERT_TRUE(other->Close().ok());
  EXPECT_EQ(ReadDisk(path), "onetwofive");
}

// 顺序和随机读均命中读故障，清除后继续读取正确内容。
TEST_F(FileSystemTest, ReadFaultAffectsBothReadersAndClearRestoresThem) {
  const std::string path = Path("read-target");
  ASSERT_TRUE(WriteFile(*faults_, path, "abcdef").ok());
  std::unique_ptr<SequentialFile> sequential;
  std::unique_ptr<RandomAccessFile> random;
  ASSERT_TRUE(faults_->NewSequentialFile(path, &sequential).ok());
  ASSERT_TRUE(faults_->NewRandomAccessFile(path, &random).ok());
  faults_->InjectReadError("read-target");
  std::string result;
  EXPECT_TRUE(sequential->Read(3U, &result).IsIOError());
  EXPECT_TRUE(random->Read(2, 3U, &result).IsIOError());
  faults_->ClearFaults();
  ASSERT_TRUE(sequential->Read(3U, &result).ok());
  EXPECT_EQ(result, "abc");
  ASSERT_TRUE(random->Read(2, 3U, &result).ok());
  EXPECT_EQ(result, "cde");
}

// 同步故障不推进持久化边界，清除后重新同步可恢复持久化。
TEST_F(FileSystemTest, SyncFaultPreservesPreviousDurabilityBoundary) {
  const std::string path = Path("sync-target");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(faults_->NewWritableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("durable").ok());
  ASSERT_TRUE(file->Sync().ok());
  faults_->InjectSyncError("sync-target");
  ASSERT_TRUE(file->Append("lost").ok());
  EXPECT_TRUE(file->Sync().IsIOError());
  faults_->ClearFaults();
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "durable");
  ASSERT_TRUE(file->Append("-new").ok());
  ASSERT_TRUE(file->Sync().ok());
  ASSERT_TRUE(file->Close().ok());
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "durable-new");
}

// 重命名故障分别匹配源和目标路径，清除后操作恢复。
TEST_F(FileSystemTest, RenameFaultMatchesEitherPathAndClearRestoresIt) {
  const std::string source = Path("rename-source");
  const std::string target = Path("rename-target");
  const std::string final_path = Path("rename-final");
  ASSERT_TRUE(WriteFile(*faults_, source, "payload").ok());
  faults_->InjectRenameError("rename-source");
  EXPECT_TRUE(faults_->RenameFile(source, target).IsIOError());
  EXPECT_EQ(ReadDisk(source), "payload");
  bool exists = true;
  ASSERT_TRUE(base_->FileExists(target, &exists).ok());
  EXPECT_FALSE(exists);
  faults_->ClearFaults();
  ASSERT_TRUE(faults_->RenameFile(source, target).ok());
  faults_->InjectRenameError("rename-final");
  EXPECT_TRUE(faults_->RenameFile(target, final_path).IsIOError());
  EXPECT_EQ(ReadDisk(target), "payload");
  faults_->ClearFaults();
  ASSERT_TRUE(faults_->RenameFile(target, final_path).ok());
  EXPECT_EQ(ReadDisk(final_path), "payload");
}

// 掉电同时丢弃活动句柄中的缓冲和已刷新数据，关闭不写回丢弃内容。
TEST_F(FileSystemTest, PowerLossDropsBufferedAndFlushedTailsOfOpenFile) {
  const std::string path = Path("active-power-loss");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(faults_->NewWritableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("synced-prefix").ok());
  ASSERT_TRUE(file->Sync().ok());
  ASSERT_TRUE(file->Append("-flushed-tail").ok());
  ASSERT_TRUE(file->Flush().ok());
  ASSERT_TRUE(file->Append("-buffered-tail").ok());
  EXPECT_EQ(ReadDisk(path), "synced-prefix-flushed-tail");
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "synced-prefix");
  ASSERT_TRUE(file->Close().ok());
  EXPECT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), "synced-prefix");
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "synced-prefix");
}

// 从未同步的新文件掉电后归零，活动与已关闭句柄均不保留尾部。
TEST_F(FileSystemTest, PowerLossDropsAllDataWithoutAnySync) {
  for (const bool close_before_drop : {false, true}) {
    SCOPED_TRACE(close_before_drop);
    const std::string path = Path(close_before_drop ? "closed-zero" : "open-zero");
    std::unique_ptr<WritableFile> file;
    ASSERT_TRUE(faults_->NewWritableFile(path, &file).ok());
    ASSERT_TRUE(file->Append("flushed").ok());
    ASSERT_TRUE(file->Flush().ok());
    ASSERT_TRUE(file->Append("buffered").ok());
    if (close_before_drop) {
      ASSERT_TRUE(file->Close().ok());
    }
    ASSERT_TRUE(faults_->DropUnsyncedData().ok());
    EXPECT_EQ(ReadDisk(path), "");
    ASSERT_TRUE(file->Close().ok());
    EXPECT_EQ(ReadDisk(path), "");
  }
}

// 重开追加句柄不能把未同步长度误当边界，掉电后仍能正确追加。
TEST_F(FileSystemTest, ReopenedAppendableRetainsOriginalSyncedSize) {
  const std::string path = Path("reopened");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(faults_->NewWritableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("durable").ok());
  ASSERT_TRUE(file->Sync().ok());
  ASSERT_TRUE(file->Close().ok());
  ASSERT_TRUE(faults_->NewAppendableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("-closed-tail").ok());
  ASSERT_TRUE(file->Flush().ok());
  ASSERT_TRUE(file->Close().ok());
  ASSERT_TRUE(faults_->NewAppendableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("-flushed-tail").ok());
  ASSERT_TRUE(file->Flush().ok());
  ASSERT_TRUE(file->Append("-buffered-tail").ok());
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "durable");
  ASSERT_TRUE(file->Append("-new").ok());
  ASSERT_TRUE(file->Flush().ok());
  EXPECT_EQ(ReadDisk(path), "durable-new");
  ASSERT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), "durable-new");
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "durable");
}

// 首次追踪已有追加文件时，将已有内容作为初始持久化边界。
TEST_F(FileSystemTest, FirstAppendableOpenPreservesExistingPrefix) {
  const std::string path = Path("existing-append");
  ASSERT_TRUE(WriteFile(*base_, path, "existing").ok());
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(faults_->NewAppendableFile(path, &file).ok());
  ASSERT_TRUE(file->Append("-flushed").ok());
  ASSERT_TRUE(file->Flush().ok());
  ASSERT_TRUE(file->Append("-buffered").ok());
  ASSERT_TRUE(faults_->DropUnsyncedData().ok());
  EXPECT_EQ(ReadDisk(path), "existing");
  ASSERT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), "existing");
}

// 重命名迁移持久化追踪，活动及已关闭文件都精确回退到同步前缀。
TEST_F(FileSystemTest, RenameMigratesPowerLossTracking) {
  for (const bool close_before_rename : {false, true}) {
    SCOPED_TRACE(close_before_rename);
    const std::string source =
        Path(close_before_rename ? "closed-source" : "active-source");
    const std::string target =
        Path(close_before_rename ? "closed-renamed" : "active-renamed");
    std::unique_ptr<WritableFile> file;
    ASSERT_TRUE(faults_->NewWritableFile(source, &file).ok());
    ASSERT_TRUE(file->Append("kept").ok());
    ASSERT_TRUE(file->Sync().ok());
    ASSERT_TRUE(file->Append("-flushed").ok());
    ASSERT_TRUE(file->Flush().ok());
    ASSERT_TRUE(file->Append("-buffered").ok());
    if (close_before_rename) {
      ASSERT_TRUE(file->Close().ok());
    }
    ASSERT_TRUE(faults_->RenameFile(source, target).ok());
    bool exists = true;
    ASSERT_TRUE(faults_->FileExists(source, &exists).ok());
    EXPECT_FALSE(exists);
    ASSERT_TRUE(faults_->DropUnsyncedData().ok());
    EXPECT_EQ(ReadDisk(target), "kept");
    ASSERT_TRUE(file->Close().ok());
    EXPECT_EQ(ReadDisk(target), "kept");
  }
}

// 配置默认不指定文件系统，注入故障文件系统后仍通过校验。
TEST_F(FileSystemTest, DbOptionsAcceptsInjectedFileSystem) {
  DbOptions options;
  EXPECT_EQ(options.file_system, nullptr);
  EXPECT_TRUE(options.Validate().ok());
  options.file_system = faults_;
  EXPECT_EQ(options.file_system.get(), faults_.get());
  EXPECT_TRUE(options.Validate().ok());
  const std::string path = Path("options-injection");
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(options.file_system->NewWritableFile(path, &file).ok());
  faults_->InjectWriteError("options-injection");
  EXPECT_TRUE(file->Append("rejected").IsIOError());
  faults_->ClearFaults();
  ASSERT_TRUE(file->Append("accepted").ok());
  ASSERT_TRUE(file->Close().ok());
  EXPECT_EQ(ReadDisk(path), "accepted");
}

}  // namespace
}  // namespace nexuskv
