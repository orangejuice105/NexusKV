// 故障注入只命中 data.wal，异步诊断日志保存在独立文件，便于确认 WARN 已输出。
#include "nexuskv/storage/wal.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "nexuskv/common/logger.h"

namespace nexuskv {
namespace {

std::uint64_t FrameBytes(const WalRecord& record) {
  return 25U + static_cast<std::uint64_t>(record.key.size()) +
         static_cast<std::uint64_t>(record.value.size());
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

class WalFaultTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() /
                           "nexuskv-wal-fault-XXXXXX").string();
    char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    path_ = directory_ + "/data.wal";
    log_path_ = directory_ + "/recovery.log";
    fs_ = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
    LoggerConfig config;
    config.file_path = log_path_;
    config.min_level = LogLevel::kWarn;
    ASSERT_TRUE(logger_.Start(config).ok());
  }

  void TearDown() override {
    logger_.Shutdown();
    fs_.reset();
    if (!directory_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(directory_, error);
      EXPECT_FALSE(static_cast<bool>(error)) << error.message();
    }
  }

  std::vector<WalRecord> Records() const {
    return {{WalRecordType::kPut, 1, "key1", "first-value"},
            {WalRecordType::kDelete, 2, "key2", ""},
            {WalRecordType::kPut, 3, "key3",
             std::string("v\0", 2) + std::string(80, 'c')},
            {WalRecordType::kPut, 4, std::string("k\0y4", 4), "fourth-value"}};
  }

  WalOptions PeriodicOptions() {
    WalOptions options;
    options.sync_policy = WalSyncPolicy::kPeriodicFlush;
    options.flush_interval_ms = 0;
    options.flush_bytes_threshold = 1024U * 1024U;
    options.logger = &logger_;
    return options;
  }

  Status Recover(std::vector<WalRecord>* records, WalRecoveryStats* stats,
                 bool truncate = true) {
    records->clear();
    return WalReader::Recover(fs_, path_, truncate, &logger_,
                              [records](const WalRecord& record) {
                                records->push_back(record);
                                return Status::OK();
                              }, stats);
  }

  void ReadLog(std::string* contents) {
    logger_.Flush();
    std::unique_ptr<SequentialFile> file;
    ASSERT_TRUE(fs_->NewSequentialFile(log_path_, &file).ok());
    contents->clear();
    for (;;) {
      std::string part;
      ASSERT_TRUE(file->Read(4096, &part).ok());
      if (part.empty()) {
        return;
      }
      contents->append(part);
    }
  }

  std::string directory_;
  std::string path_;
  std::string log_path_;
  std::shared_ptr<FaultInjectionFs> fs_;
  AsyncLogger logger_;
};

class WalPartialWriteTest : public WalFaultTest,
                            public ::testing::WithParamInterface<std::size_t> {};

// 第三帧分别只落下 4/15/30 字节，恢复必须保住前两条，截尾、记 WARN 后可继续写。
TEST_P(WalPartialWriteTest, TruncatesPartialThirdFrameLogsWarningAndReopens) {
  const auto expected = Records();
  WalOptions options;
  options.logger = &logger_;
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[0]).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[1]).ok());
  const std::uint64_t valid_offset = writer->FileOffset();
  ASSERT_EQ(valid_offset, FrameBytes(expected[0]) + FrameBytes(expected[1]));

  // 单次 Append 对应整帧，partial_bytes 是从第三帧起点计算的精确落盘字节数。
  const std::size_t partial_bytes = GetParam();
  fs_->InjectWriteError(path_, 0, partial_bytes);
  const Status write_error = writer->AppendRecord(expected[2]);
  ASSERT_TRUE(write_error.IsIOError()) << write_error.ToString();
  EXPECT_EQ(writer->FileOffset(), valid_offset);
  EXPECT_EQ(writer->AppendRecord(expected[3]).ToString(), write_error.ToString());
  EXPECT_EQ(writer->Close().ToString(), write_error.ToString());
  writer.reset();

  std::uint64_t before_size = 0;
  ASSERT_TRUE(fs_->GetFileSize(path_, &before_size).ok());
  ASSERT_EQ(before_size, valid_offset + static_cast<std::uint64_t>(partial_bytes));
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(&actual, &stats).ok());
  ExpectRecords(actual, {expected[0], expected[1]});
  EXPECT_EQ(stats.records_recovered, 2U);
  EXPECT_EQ(stats.valid_bytes, valid_offset);
  EXPECT_TRUE(stats.truncated_tail);
  EXPECT_EQ(stats.truncated_bytes, partial_bytes);
  std::uint64_t after_size = 0;
  ASSERT_TRUE(fs_->GetFileSize(path_, &after_size).ok());
  EXPECT_EQ(after_size, valid_offset);

  std::string log;
  ReadLog(&log);
  EXPECT_NE(log.find("WARN"), std::string::npos);
  EXPECT_NE(log.find(path_), std::string::npos);
  EXPECT_NE(log.find("old_size=" + std::to_string(before_size)), std::string::npos);
  EXPECT_NE(log.find("valid_offset=" + std::to_string(valid_offset)),
            std::string::npos);
  EXPECT_EQ(logger_.GetStats().written_count, 1U);

  fs_->ClearFaults();
  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  EXPECT_EQ(writer->FileOffset(), valid_offset);
  ASSERT_TRUE(writer->AppendRecord(expected[2]).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[3]).ok());
  ASSERT_TRUE(writer->Close().ok());
  ASSERT_TRUE(Recover(&actual, &stats, false).ok());
  ExpectRecords(actual, expected);
  EXPECT_EQ(stats.records_recovered, 4U);
  EXPECT_FALSE(stats.truncated_tail);
  EXPECT_EQ(stats.truncated_bytes, 0U);
}

INSTANTIATE_TEST_SUITE_P(FrameHeaderPayloadHeaderAndValue, WalPartialWriteTest,
                        ::testing::Values(std::size_t{4}, std::size_t{15},
                                          std::size_t{30}));

// 每写同步返回 OK 后即使立即模拟掉电，所有已确认的 Put/Delete 都必须保留。
TEST_F(WalFaultTest, SyncEveryWriteLosesNoAcknowledgedRecordsOnPowerLoss) {
  const auto expected = Records();
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, &writer).ok());
  for (const auto& record : expected) {
    ASSERT_TRUE(writer->AppendRecord(record).ok());
    ASSERT_TRUE(fs_->DropUnsyncedData().ok());
  }
  const std::uint64_t offset = writer->FileOffset();
  ASSERT_TRUE(writer->Close().ok());
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(&actual, &stats, false).ok());
  ExpectRecords(actual, expected);
  EXPECT_EQ(stats.valid_bytes, offset);
  EXPECT_FALSE(stats.truncated_tail);
}

// 周期批量中只保留上次 Sync 的前缀；掉电先于 Close，避免析构兜底同步掩盖丢失。
TEST_F(WalFaultTest, PeriodicPowerLossPreservesSyncedPrefixAndAllowsNewAppend) {
  const auto expected = Records();
  const WalOptions options = PeriodicOptions();
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[0]).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[1], true).ok());
  const std::uint64_t synced_offset = writer->FileOffset();
  ASSERT_TRUE(writer->AppendRecord(expected[2]).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[3]).ok());
  std::uint64_t before_size = 0;
  ASSERT_TRUE(fs_->GetFileSize(path_, &before_size).ok());
  EXPECT_EQ(before_size, writer->FileOffset());
  EXPECT_GT(before_size, synced_offset);
  ASSERT_TRUE(fs_->DropUnsyncedData().ok());
  writer.reset();
  std::uint64_t after_size = 0;
  ASSERT_TRUE(fs_->GetFileSize(path_, &after_size).ok());
  EXPECT_EQ(after_size, synced_offset);
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(&actual, &stats, false).ok());
  ExpectRecords(actual, {expected[0], expected[1]});
  EXPECT_EQ(stats.valid_bytes, synced_offset);
  EXPECT_FALSE(stats.truncated_tail);
  EXPECT_EQ(stats.truncated_bytes, 0U);

  ASSERT_TRUE(WalWriter::Open(fs_, path_, options, &writer).ok());
  EXPECT_EQ(writer->FileOffset(), synced_offset);
  ASSERT_TRUE(writer->AppendRecord(expected[2]).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[3], true).ok());
  ASSERT_TRUE(writer->Close().ok());
  ASSERT_TRUE(Recover(&actual, &stats, false).ok());
  ExpectRecords(actual, expected);
}

// 每写同步失败必须向上传播 IOError；拒绝后续追加，掉电后仍保留此前成功前缀。
TEST_F(WalFaultTest, SyncEveryWritePropagatesInjectedSyncError) {
  const auto expected = Records();
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, &writer).ok());
  ASSERT_TRUE(writer->AppendRecord(expected[0]).ok());
  const std::uint64_t prefix_bytes = writer->FileOffset();
  fs_->InjectSyncError(path_);
  const Status error = writer->AppendRecord(expected[1]);
  ASSERT_TRUE(error.IsIOError()) << error.ToString();
  const std::uint64_t failed_offset = writer->FileOffset();
  EXPECT_EQ(failed_offset, prefix_bytes + FrameBytes(expected[1]));
  EXPECT_EQ(writer->Sync().ToString(), error.ToString());
  EXPECT_EQ(writer->AppendRecord(expected[2]).ToString(), error.ToString());
  EXPECT_EQ(writer->FileOffset(), failed_offset);
  EXPECT_EQ(writer->Close().ToString(), error.ToString());
  fs_->ClearFaults();
  ASSERT_TRUE(fs_->DropUnsyncedData().ok());
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(&actual, &stats, false).ok());
  ExpectRecords(actual, {expected[0]});
  EXPECT_EQ(stats.valid_bytes, prefix_bytes);
}

// 手工 Sync 与关闭时的兜底 Sync 也必须返回故障，不能把失败伪装成成功关闭。
TEST_F(WalFaultTest, ExplicitSyncAndClosePropagateInjectedSyncError) {
  const auto records = Records();
  for (const bool explicit_sync : {false, true}) {
    SCOPED_TRACE(explicit_sync);
    fs_->ClearFaults();
    path_ = directory_ + (explicit_sync ? "/explicit.wal" : "/close.wal");
    std::unique_ptr<WalWriter> writer;
    ASSERT_TRUE(WalWriter::Open(fs_, path_, PeriodicOptions(), &writer).ok());
    ASSERT_TRUE(writer->AppendRecord(records[0]).ok());
    fs_->InjectSyncError(path_);
    if (explicit_sync) {
      const Status error = writer->Sync();
      EXPECT_TRUE(error.IsIOError());
      EXPECT_EQ(writer->Close().ToString(), error.ToString());
    } else {
      EXPECT_TRUE(writer->Close().IsIOError());
    }
    EXPECT_TRUE(writer->Close().ok());
  }
}

// 分别在首帧头、首负载、第二帧头注入读取错误，必须原样报 I/O 错且从不截断。
TEST_F(WalFaultTest, ReadErrorsPropagateWithoutTruncation) {
  const auto expected = Records();
  std::unique_ptr<WalWriter> writer;
  ASSERT_TRUE(WalWriter::Open(fs_, path_, WalOptions{}, &writer).ok());
  for (const auto& record : expected) {
    ASSERT_TRUE(writer->AppendRecord(record).ok());
  }
  const std::uint64_t original_size = writer->FileOffset();
  ASSERT_TRUE(writer->Close().ok());
  for (const std::size_t successful_reads : {0U, 1U, 2U}) {
    SCOPED_TRACE(successful_reads);
    fs_->ClearFaults();
    fs_->InjectReadError(path_, successful_reads);
    std::vector<WalRecord> actual;
    WalRecoveryStats stats;
    const Status error = Recover(&actual, &stats);
    EXPECT_TRUE(error.IsIOError()) << error.ToString();
    EXPECT_EQ(stats.records_recovered, successful_reads == 2U ? 1U : 0U);
    EXPECT_EQ(stats.valid_bytes, successful_reads == 2U ? FrameBytes(expected[0]) : 0U);
    EXPECT_FALSE(stats.truncated_tail);
    EXPECT_EQ(stats.truncated_bytes, 0U);
    std::uint64_t size = 0;
    ASSERT_TRUE(fs_->GetFileSize(path_, &size).ok());
    EXPECT_EQ(size, original_size);
  }
  fs_->ClearFaults();
  std::vector<WalRecord> actual;
  WalRecoveryStats stats;
  ASSERT_TRUE(Recover(&actual, &stats, false).ok());
  ExpectRecords(actual, expected);
  EXPECT_EQ(logger_.GetStats().written_count, 0U);
}

}  // namespace
}  // namespace nexuskv
