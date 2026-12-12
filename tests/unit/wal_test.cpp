// 用真实临时文件验证格式与恢复规则，用透明计数包装验证 Flush/Sync 调用时机。
#include "nexuskv/storage/wal.h"

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "nexuskv/common/crc32.h"

namespace nexuskv {
namespace {

struct IoCounts {
  std::size_t appends = 0;
  std::size_t flushes = 0;
  std::size_t syncs = 0;
};

// 只观察 WAL 发出的接口调用；底层 Sync 自己的 Flush 不重复计入显式 Flush。
class CountingWritableFile final : public WritableFile {
 public:
  CountingWritableFile(std::unique_ptr<WritableFile> file,
                       std::shared_ptr<IoCounts> counts)
      : file_(std::move(file)), counts_(std::move(counts)) {}

  Status Append(std::string_view data) override {
    ++counts_->appends;
    return file_->Append(data);
  }
  Status Flush() override {
    ++counts_->flushes;
    return file_->Flush();
  }
  Status Sync() override {
    ++counts_->syncs;
    return file_->Sync();
  }
  Status Truncate(std::uint64_t size) override { return file_->Truncate(size); }
  Status Close() override { return file_->Close(); }

 private:
  std::unique_ptr<WritableFile> file_;
  std::shared_ptr<IoCounts> counts_;
};

// 其余操作全部转发到 POSIX 文件系统，不用内存模型替代真实追加与截断。
class CountingFileSystem final : public FileSystem {
 public:
  std::shared_ptr<IoCounts> counts = std::make_shared<IoCounts>();

  Status NewSequentialFile(const std::string& path,
                           std::unique_ptr<SequentialFile>* result) override {
    return base_->NewSequentialFile(path, result);
  }
  Status NewRandomAccessFile(
      const std::string& path,
      std::unique_ptr<RandomAccessFile>* result) override {
    return base_->NewRandomAccessFile(path, result);
  }
  Status NewWritableFile(const std::string& path,
                         std::unique_ptr<WritableFile>* result) override {
    return base_->NewWritableFile(path, result);
  }
  Status NewAppendableFile(const std::string& path,
                           std::unique_ptr<WritableFile>* result) override {
    if (result == nullptr) {
      return Status::InvalidArgument("null counting file output");
    }
    result->reset();
    std::unique_ptr<WritableFile> file;
    Status status = base_->NewAppendableFile(path, &file);
    if (status.ok()) {
      *result = std::make_unique<CountingWritableFile>(std::move(file), counts);
    }
    return status;
  }
  Status LockFile(const std::string& path,
                  std::unique_ptr<FileLock>* result) override {
    return base_->LockFile(path, result);
  }
  Status FileExists(const std::string& path, bool* exists) override {
    return base_->FileExists(path, exists);
  }
  Status GetFileSize(const std::string& path, std::uint64_t* size) override {
    return base_->GetFileSize(path, size);
  }
  Status CreateDirIfMissing(const std::string& dir) override {
    return base_->CreateDirIfMissing(dir);
  }
  Status ListDir(const std::string& dir,
                 std::vector<std::string>* entries) override {
    return base_->ListDir(dir, entries);
  }
  Status RemoveFile(const std::string& path) override {
    return base_->RemoveFile(path);
  }
  Status RenameFile(const std::string& source,
                    const std::string& destination) override {
    return base_->RenameFile(source, destination);
  }
  Status SyncDir(const std::string& dir) override { return base_->SyncDir(dir); }
  Status TruncateFile(const std::string& path, std::uint64_t size) override {
    return base_->TruncateFile(path, size);
  }

 private:
  std::shared_ptr<FileSystem> base_ = NewPosixFileSystem();
};

std::uint64_t FrameBytes(const WalRecord& record) {
  return 25U + static_cast<std::uint64_t>(record.key.size()) +
         static_cast<std::uint64_t>(record.value.size());
}

// 独立按协议编码测试字段，便于制造“CRC 正确、语义错误”的记录。
void Store32(char* target, std::uint32_t value) {
  for (std::size_t index = 0; index < 4U; ++index) {
    // 用字节复制保存最高位，避免依赖有符号 char 的窄化结果。
    const auto byte = static_cast<unsigned char>(
        (value >> static_cast<unsigned int>(index * 8U)) & 0xffU);
    std::memcpy(target + index, &byte, 1);
  }
}

void RefreshChecksum(std::string* frame) {
  const auto payload = std::string_view(*frame).substr(8);
  Store32(frame->data(), crc32::Mask(crc32::Value(payload)));
}

void ExpectRecords(const std::vector<WalRecord>& actual,
                   const std::vector<WalRecord>& expected) {
  ASSERT_EQ(actual.size(), expected.size());
  for (std::size_t index = 0; index < actual.size(); ++index) {
    SCOPED_TRACE(index);
    EXPECT_EQ(actual[index].type, expected[index].type);
    EXPECT_EQ(actual[index].seq_no, expected[index].seq_no);
    EXPECT_EQ(actual[index].key, expected[index].key);
    EXPECT_EQ(actual[index].value, expected[index].value);
  }
}

class WalTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() /
                           "nexuskv-wal-unit-XXXXXX").string();
    char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    path_ = directory_ + "/test.wal";
    fs_ = std::make_shared<CountingFileSystem>();
  }

  void TearDown() override {
    fs_.reset();
    if (!directory_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(directory_, error);
      EXPECT_FALSE(static_cast<bool>(error)) << error.message();
    }
  }

  void WriteRecords(const std::vector<WalRecord>& records) {
    std::unique_ptr<WalWriter> writer;
    ASSERT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, &writer).ok());
    for (const auto& record : records) {
      ASSERT_TRUE(writer->AppendRecord(record).ok());
    }
    ASSERT_TRUE(writer->Close().ok());
  }

  void ReadBytes(std::string* bytes) {
    std::unique_ptr<SequentialFile> file;
    ASSERT_TRUE(fs_->NewSequentialFile(path_, &file).ok());
    bytes->clear();
    for (;;) {
      std::string part;
      ASSERT_TRUE(file->Read(4096, &part).ok());
      if (part.empty()) {
        return;
      }
      bytes->append(part);
    }
  }

  void ReplaceBytes(const std::string& bytes) {
    std::unique_ptr<WritableFile> file;
    ASSERT_TRUE(fs_->NewWritableFile(path_, &file).ok());
    ASSERT_TRUE(file->Append(bytes).ok());
    ASSERT_TRUE(file->Sync().ok());
    ASSERT_TRUE(file->Close().ok());
  }

  Status Recover(bool truncate, std::vector<WalRecord>* records,
                 WalRecoveryStats* stats = nullptr) {
    records->clear();
    return WalReader::Recover(fs_, path_, truncate, nullptr,
                              [records](const WalRecord& record) {
                                records->push_back(record);
                                return Status::OK();
                              }, stats);
  }

  std::string directory_;
  std::string path_;
  std::shared_ptr<CountingFileSystem> fs_;
};

// 空文件恰好处于 EOF，不应被误记为损坏，也要清空调用者上次的统计。
TEST_F(WalTest, EmptyWalRecoversWithoutTruncation) {
  WriteRecords({});
  WalRecoveryStats stats;
  stats.records_recovered = 99;
  stats.valid_bytes = 99;
  stats.truncated_bytes = 99;
  stats.truncated_tail = true;
  std::vector<WalRecord> records;
  ASSERT_TRUE(Recover(true, &records, &stats).ok());
  EXPECT_TRUE(records.empty());
  EXPECT_EQ(stats.records_recovered, 0U);
  EXPECT_EQ(stats.valid_bytes, 0U);
  EXPECT_EQ(stats.truncated_bytes, 0U);
  EXPECT_FALSE(stats.truncated_tail);
}

// Put/Delete、空字符串、内嵌零字节和超过底层 64KiB 缓冲的大值都必须逐字节往返。
TEST_F(WalTest, RoundTripsEmptyBinaryAndLargeRecords) {
  const std::vector<WalRecord> expected = {
      {WalRecordType::kPut, 1, "", ""},
      {WalRecordType::kPut, 2, "empty-value", ""},
      {WalRecordType::kDelete, 3, "deleted", ""},
      {WalRecordType::kPut, 4, std::string("a\0b", 3), std::string("\0x\0y", 4)},
      {WalRecordType::kPut, std::numeric_limits<std::uint64_t>::max(), "large",
       std::string(70U * 1024U, '\0')}};
  WriteRecords(expected);
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(false, &actual, &stats).ok());
  ExpectRecords(actual, expected);
  std::uint64_t total = 0;
  for (const auto& record : expected) {
    total += FrameBytes(record);
  }
  EXPECT_EQ(stats.valid_bytes, total);
  EXPECT_EQ(stats.records_recovered, expected.size());
  EXPECT_FALSE(stats.truncated_tail);
}

// 直接观察磁盘字节，防止写入器和读取器共享同一种编码错误却仍能互相往返。
TEST_F(WalTest, EncodesSpecifiedLittleEndianFrameAndMaskedCrc) {
  WriteRecords({{WalRecordType::kPut, 0x0807060504030201ULL, "K", "V"}});
  std::string bytes;
  ReadBytes(&bytes);
  ASSERT_EQ(bytes.size(), 27U);
  const std::array<unsigned char, 23> expected = {
      19, 0, 0, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8,
      1, 0, 0, 0, 1, 0, 0, 0, 'K', 'V'};
  for (std::size_t index = 0; index < expected.size(); ++index) {
    EXPECT_EQ(static_cast<unsigned char>(bytes[index + 4U]), expected[index]);
  }
  std::array<char, 4> expected_crc{};
  Store32(expected_crc.data(), crc32::Mask(crc32::Value(
                                   std::string_view(bytes).substr(8))));
  EXPECT_EQ(bytes.substr(0, 4), std::string(expected_crc.data(), expected_crc.size()));
}

// 每写同步必须逐条建立持久化边界，正常 Close 不重复同步已同步的字节。
TEST_F(WalTest, SyncEveryWriteSynchronizesEachRecord) {
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, &writer).ok());
  for (std::uint64_t seq = 1; seq <= 3; ++seq) {
    ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, seq, "k", "v"}).ok());
    EXPECT_EQ(fs_->counts->syncs, static_cast<std::size_t>(seq));
  }
  EXPECT_EQ(fs_->counts->appends, 3U);
  EXPECT_EQ(fs_->counts->flushes, 0U);
  ASSERT_TRUE(writer->Close().ok());
  EXPECT_EQ(fs_->counts->syncs, 3U);
  EXPECT_TRUE(writer->Close().ok());
  EXPECT_TRUE(writer->AppendRecord(WalRecord{}).IsIOError());
  EXPECT_TRUE(writer->Sync().IsIOError());
}

// 字节阈值包含帧头，达到阈值立即同步；同步后从零累计下一批。
TEST_F(WalTest, PeriodicFlushTriggersAtByteThresholdAndResetsCounter) {
  const WalRecord record{WalRecordType::kPut, 1, "k", "v"};
  WalOptions options;
  options.sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.flush_interval_ms = 0;
  options.flush_bytes_threshold = static_cast<std::size_t>(2U * FrameBytes(record));
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  ASSERT_TRUE(writer->AppendRecord(record).ok());
  EXPECT_EQ(fs_->counts->syncs, 0U);
  EXPECT_EQ(fs_->counts->flushes, 1U);
  ASSERT_TRUE(writer->AppendRecord(record).ok());
  EXPECT_EQ(fs_->counts->syncs, 1U);
  ASSERT_TRUE(writer->AppendRecord(record).ok());
  EXPECT_EQ(fs_->counts->syncs, 1U);
  EXPECT_EQ(fs_->counts->flushes, 3U);
  ASSERT_TRUE(writer->Close().ok());
  EXPECT_EQ(fs_->counts->syncs, 2U);
}

// 关闭字节条件后，等待时间条件成立，再用下一次 Append 触发同步。
TEST_F(WalTest, PeriodicFlushTriggersWhenTimeIntervalElapses) {
  WalOptions options;
  options.sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.flush_interval_ms = 5;
  options.flush_bytes_threshold = 0;
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, 1, "k", "v"}).ok());
  EXPECT_EQ(fs_->counts->flushes, 1U);
  EXPECT_EQ(fs_->counts->syncs, 1U);
  ASSERT_TRUE(writer->Close().ok());
}

// force_sync 覆盖批量策略，显式 Sync 同样清零待同步字节。
TEST_F(WalTest, ForceSyncAndExplicitSyncOverridePeriodicBatching) {
  WalOptions options;
  options.sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.flush_interval_ms = 0;
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, 1, "a", "b"}).ok());
  EXPECT_EQ(fs_->counts->syncs, 0U);
  ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, 2, "c", "d"}, true).ok());
  EXPECT_EQ(fs_->counts->syncs, 1U);
  EXPECT_EQ(fs_->counts->flushes, 1U);
  ASSERT_TRUE(writer->AppendRecord({WalRecordType::kDelete, 3, "a", ""}).ok());
  EXPECT_EQ(fs_->counts->syncs, 1U);
  ASSERT_TRUE(writer->Sync().ok());
  EXPECT_EQ(fs_->counts->syncs, 2U);
  ASSERT_TRUE(writer->Close().ok());
  EXPECT_EQ(fs_->counts->syncs, 2U);
}

// 析构必须同步周期策略留下的最后一批，调用者无需额外调用 Close。
TEST_F(WalTest, DestructorSynchronizesPendingRecords) {
  WalOptions options;
  options.sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.flush_interval_ms = 0;
  {
    std::unique_ptr<WalWriter> writer;
    ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
    ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, 1, "k", "v"}).ok());
    EXPECT_EQ(fs_->counts->syncs, 0U);
  }
  EXPECT_EQ(fs_->counts->syncs, 1U);
  std::vector<WalRecord> actual;
  ASSERT_TRUE(Recover(false, &actual).ok());
  EXPECT_EQ(actual.size(), 1U);
}

// 删除半写尾部后重开必须从真实合法长度追加，旧记录与新记录都不能丢失。
TEST_F(WalTest, ReopensAndAppendsAfterTruncatingTail) {
  std::vector<WalRecord> expected = {
      {WalRecordType::kPut, 1, "first", "one"},
      {WalRecordType::kDelete, 2, "second", ""}};
  WriteRecords(expected);
  std::string original;
  ReadBytes(&original);
  ReplaceBytes(original + "half");
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(true, &actual, &stats).ok());
  ExpectRecords(actual, expected);
  EXPECT_TRUE(stats.truncated_tail);
  EXPECT_EQ(stats.truncated_bytes, 4U);
  EXPECT_EQ(stats.valid_bytes, original.size());
  std::uint64_t physical_size = 0;
  ASSERT_TRUE(fs_->GetFileSize(path_, &physical_size).ok());
  EXPECT_EQ(physical_size, original.size());
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, &writer).ok());
  EXPECT_EQ(writer->FileOffset(), original.size());
  expected.push_back({WalRecordType::kPut, 3, "third", "three"});
  expected.push_back({WalRecordType::kPut, 4, "fourth", "four"});
  ASSERT_TRUE(writer->AppendRecord(expected[2]).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[3]).ok());
  EXPECT_EQ(writer->FileOffset(), original.size() + FrameBytes(expected[2]) +
                                      FrameBytes(expected[3]));
  ASSERT_TRUE(writer->Close().ok());
  ASSERT_TRUE(Recover(false, &actual, &stats).ok());
  ExpectRecords(actual, expected);
  EXPECT_FALSE(stats.truncated_tail);
}

// CRC、Key、Value、Type、PayloadLen 各翻转一位，中间损坏必须报错且不改文件。
TEST_F(WalTest, SingleBitMiddleCorruptionsNeverTruncateFile) {
  const std::vector<WalRecord> records = {
      {WalRecordType::kPut, 1, "first", "one"},
      {WalRecordType::kPut, 2, "middle-key", "middle-value"},
      {WalRecordType::kPut, 3, "last", "three"}};
  WriteRecords(records);
  std::string original;
  ReadBytes(&original);
  struct Mutation {
    const char* name;
    std::size_t byte;
    unsigned char mask;
  };
  const std::array<Mutation, 5> mutations = {{{"CRC", 0, 1},
      {"Key", 25, 1}, {"Value", 35, 1}, {"Type", 8, 0x80},
      {"PayloadLen", 4, 0x20}}};
  for (const auto& mutation : mutations) {
    SCOPED_TRACE(mutation.name);
    std::string damaged = original;
    const std::size_t position = static_cast<std::size_t>(FrameBytes(records[0])) +
                                 mutation.byte;
    unsigned char byte = static_cast<unsigned char>(damaged[position]);
    byte ^= mutation.mask;
    std::memcpy(damaged.data() + position, &byte, 1);
    ReplaceBytes(damaged);
    std::vector<WalRecord> actual;
    WalRecoveryStats stats;
    const Status status = Recover(true, &actual, &stats);
    EXPECT_TRUE(status.IsCorruption()) << status.ToString();
    const std::string reason = mutation.byte == 4U ? "WAL payload length invalid" :
                                                    "WAL middle record corrupted";
    EXPECT_NE(status.Message().find(reason), std::string_view::npos);
    EXPECT_EQ(stats.records_recovered, 1U);
    EXPECT_EQ(stats.valid_bytes, FrameBytes(records[0]));
    EXPECT_FALSE(stats.truncated_tail);
    EXPECT_EQ(stats.truncated_bytes, 0U);
    std::uint64_t size = 0;
    ASSERT_TRUE(fs_->GetFileSize(path_, &size).ok());
    EXPECT_EQ(size, damaged.size());
    std::string after;
    ReadBytes(&after);
    EXPECT_EQ(after, damaged);
  }
}

// 第三帧恰好 32 字节。第二帧的长度从 19 翻到 51 时会吞掉整个第三帧，正好到 EOF。
TEST_F(WalTest, RejectsAll32BitFlipsInMiddleRecordLengthWithoutTruncation) {
  const std::vector<WalRecord> records = {
      {WalRecordType::kPut, 1, "a", "v"},
      {WalRecordType::kPut, 2, "b", "v"},
      {WalRecordType::kPut, 3, "c", "123456"}};
  WriteRecords(records);
  std::string original;
  ReadBytes(&original);
  const auto second = static_cast<std::size_t>(FrameBytes(records[0]));
  const auto length = static_cast<std::uint32_t>(FrameBytes(records[1]) - 8U);
  ASSERT_EQ(original.size(), second + 8U + length + 32U);
  for (unsigned int bit = 0; bit < 32U; ++bit) {
    SCOPED_TRACE(bit);
    std::string damaged = original;
    Store32(damaged.data() + second + 4U, length ^ (std::uint32_t{1} << bit));
    ReplaceBytes(damaged);
    std::vector<WalRecord> actual;
    WalRecoveryStats stats;
    const Status status = Recover(true, &actual, &stats);
    EXPECT_TRUE(status.IsCorruption()) << status.ToString();
    EXPECT_EQ(stats.records_recovered, 1U);
    EXPECT_EQ(stats.valid_bytes, second);
    EXPECT_FALSE(stats.truncated_tail);
    EXPECT_EQ(stats.truncated_bytes, 0U);
    std::uint64_t size = 0;
    ASSERT_TRUE(fs_->GetFileSize(path_, &size).ok());
    EXPECT_EQ(size, damaged.size());
    std::string after;
    ReadBytes(&after);
    EXPECT_EQ(after, damaged);
  }
}

// 首个窗口从偏移 1 开始，末尾恰好容纳下一帧的前 24 字节，负载还需跨窗口续算 CRC。
TEST_F(WalTest, FindsFollowingRecordAcrossScanWindowBoundary) {
  constexpr std::size_t kWindow = 64U * 1024U;
  constexpr std::size_t kFirstFrame = 1U + kWindow - 24U;
  WriteRecords({{WalRecordType::kPut, 1, "", std::string(kFirstFrame - 25U, 'x')},
                {WalRecordType::kPut, 2, "k", std::string(kWindow, 'v')}});
  std::string damaged;
  ReadBytes(&damaged);
  // 同步改大外层长度和内部值长度，使固定头自洽但声明的负载越过 EOF。
  const auto length = static_cast<std::uint32_t>(damaged.size());
  Store32(damaged.data() + 4U, length);
  Store32(damaged.data() + 21U, length - 17U);
  ReplaceBytes(damaged);
  std::vector<WalRecord> actual;
  const Status status = Recover(true, &actual);
  EXPECT_TRUE(status.IsCorruption()) << status.ToString();
  EXPECT_NE(status.Message().find("WAL middle record length corrupted"),
            std::string_view::npos);
  std::string after;
  ReadBytes(&after);
  EXPECT_EQ(after, damaged);
}

// 分别让半写帧的固定头读取、后续帧扫描失败。两次都必须保留原始 I/O 错误和文件。
TEST_F(WalTest, PropagatesTailValidationReadErrorsWithoutTruncation) {
  WriteRecords({{WalRecordType::kPut, 1, "key", "value"}});
  std::string partial;
  ReadBytes(&partial);
  ASSERT_GT(partial.size(), 26U);
  partial.pop_back();
  ReplaceBytes(partial);
  auto faults = std::make_shared<FaultInjectionFs>(fs_);
  for (const std::size_t reads : {1U, 2U}) {
    SCOPED_TRACE(reads);
    faults->ClearFaults();
    faults->InjectReadError(path_, reads);
    const Status status = WalReader::Recover(
        faults, path_, true, nullptr, [](const WalRecord&) { return Status::OK(); });
    EXPECT_EQ(status.ToString(), Status::IOError("injected read error", path_).ToString());
    std::string after;
    ReadBytes(&after);
    EXPECT_EQ(after, partial);
  }
}

// 禁止截断时，帧头半写和负载半写都返回明确的尾部错误，文件保持原状。
TEST_F(WalTest, RefusesPartialTailWhenTruncationIsDisabled) {
  const WalRecord record{WalRecordType::kPut, 1, "key", "value"};
  WriteRecords({record, record});
  std::string complete;
  ReadBytes(&complete);
  const auto prefix_size = static_cast<std::size_t>(FrameBytes(record));
  for (const std::size_t tail_size : {4U, 15U, 30U}) {
    SCOPED_TRACE(tail_size);
    const std::string damaged = complete.substr(0, prefix_size + tail_size);
    ReplaceBytes(damaged);
    std::vector<WalRecord> actual;
    WalRecoveryStats stats;
    const Status status = Recover(false, &actual, &stats);
    EXPECT_TRUE(status.IsCorruption());
    EXPECT_NE(status.Message().find("WAL tail corrupted"), std::string_view::npos);
    EXPECT_EQ(actual.size(), 1U);
    EXPECT_FALSE(stats.truncated_tail);
    std::string after;
    ReadBytes(&after);
    EXPECT_EQ(after, damaged);
  }
}

// 完整外形的最后一条坏记录也能截断；重算 CRC 后仍须拒绝非法类型和长度。
TEST_F(WalTest, TruncatesOnlyFinalCrcTypeOrLengthCorruption) {
  const WalRecord record{WalRecordType::kPut, 1, "key", "value"};
  WriteRecords({record, record});
  std::string complete;
  ReadBytes(&complete);
  const auto prefix_size = static_cast<std::size_t>(FrameBytes(record));
  const std::string prefix = complete.substr(0, prefix_size);
  for (const std::size_t field : {0U, 8U, 17U, 21U}) {
    SCOPED_TRACE(field);
    std::string tail = complete.substr(prefix_size);
    if (field == 0U) {
      const auto byte = static_cast<unsigned char>(
          static_cast<unsigned char>(tail[0]) ^ 1U);
      std::memcpy(tail.data(), &byte, 1);
    } else {
      if (field == 8U) {
        tail[8] = 2;
      } else {
        Store32(tail.data() + field, std::numeric_limits<std::uint32_t>::max());
      }
      RefreshChecksum(&tail);
    }
    ReplaceBytes(prefix + tail);
    std::vector<WalRecord> actual;
    WalRecoveryStats stats;
    ASSERT_TRUE(Recover(true, &actual, &stats).ok());
    ExpectRecords(actual, {record});
    EXPECT_TRUE(stats.truncated_tail);
    EXPECT_EQ(stats.truncated_bytes, tail.size());
    EXPECT_EQ(stats.valid_bytes, prefix.size());
    std::string after;
    ReadBytes(&after);
    EXPECT_EQ(after, prefix);
  }
}

// 长度小于 17 的坏头只有恰好止于 EOF 才能截断，多一个字节也必须报中间损坏。
TEST_F(WalTest, InvalidPayloadLengthRequiresExactHeaderAtEofToTruncate) {
  WriteRecords({{WalRecordType::kPut, 1, "k", "v"}});
  std::string prefix;
  ReadBytes(&prefix);
  const std::string bad_header(8, '\0');
  for (const bool extra_byte : {false, true}) {
    SCOPED_TRACE(extra_byte);
    const std::string damaged = prefix + bad_header + (extra_byte ? "x" : "");
    ReplaceBytes(damaged);
    std::vector<WalRecord> actual;
    WalRecoveryStats stats;
    const Status status = Recover(true, &actual, &stats);
    if (extra_byte) {
      EXPECT_TRUE(status.IsCorruption());
      EXPECT_NE(status.Message().find("WAL payload length invalid"),
                std::string_view::npos);
      EXPECT_FALSE(stats.truncated_tail);
    } else {
      EXPECT_TRUE(status.ok());
      EXPECT_TRUE(stats.truncated_tail);
      EXPECT_EQ(stats.truncated_bytes, 8U);
    }
    std::string after;
    ReadBytes(&after);
    EXPECT_EQ(after, extra_byte ? damaged : prefix);
  }
}

// 回调拒绝第二条时立即停止，保留首次成功统计，并原样返回错误而非截断文件。
TEST_F(WalTest, CallbackFailureStopsRecoveryAndPropagatesStatus) {
  const WalRecord record{WalRecordType::kPut, 1, "k", "v"};
  WriteRecords({record, record, record});
  std::size_t calls = 0;
  WalRecoveryStats stats;
  const Status expected = Status::Busy("callback refused second record");
  const Status status = WalReader::Recover(
      fs_, path_, true, nullptr,
      [&calls, &expected](const WalRecord&) {
        ++calls;
        return calls == 2U ? expected : Status::OK();
      }, &stats);
  EXPECT_EQ(status.ToString(), expected.ToString());
  EXPECT_EQ(calls, 2U);
  EXPECT_EQ(stats.records_recovered, 1U);
  EXPECT_EQ(stats.valid_bytes, FrameBytes(record));
  EXPECT_FALSE(stats.truncated_tail);
  std::uint64_t size = 0;
  ASSERT_TRUE(fs_->GetFileSize(path_, &size).ok());
  EXPECT_EQ(size, 3U * FrameBytes(record));
}

// 非法参数在写文件前拒绝；配置转换只复制 WAL 字段，并支持默认文件系统。
TEST_F(WalTest, ValidatesArgumentsAndConvertsDbOptions) {
  std::unique_ptr<WalWriter> writer;
  EXPECT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, nullptr).IsInvalidArgument());
  EXPECT_TRUE(WalWriter::Open(fs_, "", WalOptions{}, &writer).IsInvalidArgument());
  WalOptions invalid;
  invalid.sync_policy = static_cast<WalSyncPolicy>(255);
  EXPECT_TRUE(WalWriter::Open(fs_, path_, invalid, &writer).IsInvalidArgument());
  invalid.sync_policy = WalSyncPolicy::kPeriodicFlush;
  invalid.flush_interval_ms = 0;
  invalid.flush_bytes_threshold = 0;
  EXPECT_TRUE(WalWriter::Open(fs_, path_, invalid, &writer).IsInvalidArgument());
  EXPECT_EQ(writer, nullptr);
  bool exists = true;
  ASSERT_TRUE(fs_->FileExists(path_, &exists).ok());
  EXPECT_FALSE(exists);

  DbOptions db_options;
  db_options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  db_options.wal_flush_interval_ms = 42;
  db_options.wal_flush_bytes_threshold = 4096;
  const WalOptions converted = WalOptions::FromDbOptions(db_options);
  EXPECT_EQ(converted.sync_policy, db_options.wal_sync_policy);
  EXPECT_EQ(converted.flush_interval_ms, 42U);
  EXPECT_EQ(converted.flush_bytes_threshold, 4096U);
  EXPECT_EQ(converted.logger, nullptr);
  ASSERT_TRUE(WalWriter::Open(nullptr, path_, converted, &writer).ok());
  WalRecord invalid_record;
  invalid_record.type = static_cast<WalRecordType>(2);
  EXPECT_TRUE(writer->AppendRecord(invalid_record).IsInvalidArgument());
  EXPECT_EQ(writer->FileOffset(), 0U);
  ASSERT_TRUE(writer->AppendRecord({WalRecordType::kPut, 1, "k", "v"}).ok());
  ASSERT_TRUE(writer->Close().ok());
  std::vector<WalRecord> actual;
  EXPECT_TRUE(WalReader::Recover(nullptr, path_, false, nullptr,
                                 [&actual](const WalRecord& record) {
                                   actual.push_back(record);
                                   return Status::OK();
                                 }).ok());
  EXPECT_EQ(actual.size(), 1U);
  EXPECT_TRUE(WalReader::Recover(fs_, path_, true, nullptr, {}).IsInvalidArgument());
  EXPECT_TRUE(WalReader::Recover(fs_, "", true, nullptr,
                                 [](const WalRecord&) { return Status::OK(); })
                  .IsInvalidArgument());
}

}  // namespace
}  // namespace nexuskv
