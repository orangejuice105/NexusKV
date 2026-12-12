#include "nexuskv/storage/sstable.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace nexuskv {
namespace {

class CountingFile final : public RandomAccessFile {
 public:
  CountingFile(std::unique_ptr<RandomAccessFile> file,
               std::shared_ptr<std::atomic<std::size_t>> reads)
      : file_(std::move(file)), reads_(std::move(reads)) {}
  Status Read(std::uint64_t offset, std::size_t n, std::string* result) const override {
    reads_->fetch_add(1U, std::memory_order_relaxed);
    return file_->Read(offset, n, result);
  }
 private:
  std::unique_ptr<RandomAccessFile> file_;
  std::shared_ptr<std::atomic<std::size_t>> reads_;
};

class CountingFileSystem final : public FileSystem {
 public:
  const std::shared_ptr<std::atomic<std::size_t>> reads =
      std::make_shared<std::atomic<std::size_t>>(0U);
  Status NewRandomAccessFile(const std::string& path, std::unique_ptr<RandomAccessFile>* out) override {
    if (out == nullptr) return Status::InvalidArgument("null output");
    out->reset();
    std::unique_ptr<RandomAccessFile> file;
    const Status status = base_->NewRandomAccessFile(path, &file);
    if (status.ok()) *out = std::make_unique<CountingFile>(std::move(file), reads);
    return status;
  }
  Status NewSequentialFile(const std::string& p, std::unique_ptr<SequentialFile>* out) override {
    return base_->NewSequentialFile(p, out);
  }
  Status NewWritableFile(const std::string& p, std::unique_ptr<WritableFile>* out) override {
    return base_->NewWritableFile(p, out);
  }
  Status NewAppendableFile(const std::string& p, std::unique_ptr<WritableFile>* out) override {
    return base_->NewAppendableFile(p, out);
  }
  Status LockFile(const std::string& p, std::unique_ptr<FileLock>* out) override {
    return base_->LockFile(p, out);
  }
  Status FileExists(const std::string& p, bool* out) override { return base_->FileExists(p, out); }
  Status GetFileSize(const std::string& p, std::uint64_t* out) override { return base_->GetFileSize(p, out); }
  Status CreateDirIfMissing(const std::string& p) override { return base_->CreateDirIfMissing(p); }
  Status ListDir(const std::string& p, std::vector<std::string>* out) override { return base_->ListDir(p, out); }
  Status RemoveFile(const std::string& p) override { return base_->RemoveFile(p); }
  Status RenameFile(const std::string& a, const std::string& b) override { return base_->RenameFile(a, b); }
  Status SyncDir(const std::string& p) override { return base_->SyncDir(p); }
  Status TruncateFile(const std::string& p, std::uint64_t n) override { return base_->TruncateFile(p, n); }
 private:
  std::shared_ptr<FileSystem> base_ = NewPosixFileSystem();
};

std::string Key(std::size_t i) {
  const std::string digits = std::to_string(i);
  return "key/" + std::string(6U - digits.size(), '0') + digits;
}
std::string Value(std::size_t i) { return "value/" + std::to_string(i); }

class SstableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char pattern[] = "/tmp/nexuskv_sstable_test_XXXXXX";
    const char* created = ::mkdtemp(pattern);
    ASSERT_NE(created, nullptr);
    directory_ = created;
    path_ = directory_ + "/table.sst";
    fs_ = std::make_shared<CountingFileSystem>();
  }
  void TearDown() override {
    reader_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  Status Build(std::size_t count, const SstableBuildOptions& options = {}) {
    reader_.reset();
    std::unique_ptr<WritableFile> file;
    Status status = fs_->NewWritableFile(path_, &file);
    if (!status.ok()) return status;
    SstableBuilder builder(std::move(file), options);
    for (std::size_t i = 0; i < count; ++i) {
      status = builder.Add(InternalKey(Key(2U * i), 1U, ValueType::kPut), Value(i));
      if (!status.ok()) return status;
    }
    return builder.Finish(&metadata_);
  }
  Status Open(bool verify = true) {
    return SstableReader::Open(fs_, path_, &reader_, verify);
  }
  void Flip(std::uint64_t offset) {
    std::fstream file(path_, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(file.is_open());
    file.seekg(static_cast<std::streamoff>(offset));
    char byte = 0;
    ASSERT_TRUE(static_cast<bool>(file.get(byte)));
    file.seekp(static_cast<std::streamoff>(offset));
    file.put(static_cast<char>(byte ^ 1));
    file.close();
    ASSERT_FALSE(file.fail());
  }
  std::string directory_, path_;
  std::shared_ptr<CountingFileSystem> fs_;
  std::unique_ptr<SstableReader> reader_;
  SstableMetadata metadata_;
};

// 空表完成并重开后，点查与迭代均保持正常的未命中状态。
TEST_F(SstableTest, EmptyTableRoundTrip) {
  ASSERT_TRUE(Build(0U).ok());
  ASSERT_TRUE(Open().ok());
  LookupResult result = LookupResult::kFound;
  std::string value = "untouched";
  ASSERT_TRUE(reader_->Get({}, "missing", 1U, &result, &value).ok());
  EXPECT_EQ(result, LookupResult::kNotPresent);
  EXPECT_EQ(value, "untouched");
  auto it = reader_->NewIterator({});
  EXPECT_FALSE(it->Valid());
  it->SeekToFirst();
  EXPECT_FALSE(it->Valid());
  EXPECT_TRUE(it->status().ok());
}

// 拒绝乱序、重复、带值墓碑和过小块配置，放弃构建可重复调用且不发布完整表。
TEST_F(SstableTest, RejectsOutOfOrderDuplicateAndBadOptions) {
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(fs_->NewWritableFile(path_, &file).ok());
  SstableBuilder builder(std::move(file), {});
  const InternalKey key("b", 2U, ValueType::kPut);
  ASSERT_TRUE(builder.Add(key, "v").ok());
  EXPECT_TRUE(builder.Add(key, "duplicate").IsInvalidArgument());
  EXPECT_TRUE(builder.Add(InternalKey("a", 1U, ValueType::kPut), "v")
                  .IsInvalidArgument());
  EXPECT_TRUE(builder.Add(InternalKey("c", 1U, ValueType::kDelete), "bad")
                  .IsInvalidArgument());
  EXPECT_TRUE(builder.Add(InternalKey("c", 1U, ValueType::kPut), "ok").ok());
  ASSERT_TRUE(builder.Finish(&metadata_).ok());
  EXPECT_EQ(metadata_.entry_count, 2U);
  ASSERT_TRUE(fs_->NewWritableFile(path_, &file).ok());
  SstableBuildOptions bad;
  bad.block_size = 255U;
  SstableBuilder invalid(std::move(file), bad);
  EXPECT_TRUE(invalid.Add(key, "v").IsInvalidArgument());
  EXPECT_TRUE(invalid.Finish(nullptr).IsInvalidArgument());
  ASSERT_TRUE(fs_->NewWritableFile(path_, &file).ok());
  SstableBuilder abandoned(std::move(file), {});
  ASSERT_TRUE(abandoned.Add(key, "v").ok());
  abandoned.Abandon();
  abandoned.Abandon();
  EXPECT_TRUE(abandoned.Add(key, "v").IsInvalidArgument());
  EXPECT_TRUE(abandoned.Finish(nullptr).IsInvalidArgument());
  EXPECT_TRUE(Open().IsCorruption());
}

// 同键版本跨越相邻数据块后，快照仍能分别读取新值、墓碑及删除前的历史值。
TEST_F(SstableTest, MultiVersionTombstoneAndCrossBlockSnapshot) {
  std::unique_ptr<WritableFile> file;
  ASSERT_TRUE(fs_->NewWritableFile(path_, &file).ok());
  SstableBuildOptions options;
  options.block_size = 256U;
  SstableBuilder builder(std::move(file), options);
  for (const std::uint64_t seq : {90U, 80U, 70U, 60U, 50U}) {
    const auto type = seq == 70U ? ValueType::kDelete : ValueType::kPut;
    const std::string value = seq == 70U ? "" :
        std::string(240U, static_cast<char>('0' + seq / 10U));
    ASSERT_TRUE(builder.Add(InternalKey("shared", seq, type), value).ok());
  }
  ASSERT_TRUE(builder.Finish(&metadata_).ok());
  ASSERT_EQ(metadata_.data_block_count, 4U);
  ASSERT_TRUE(Open().ok());
  for (const std::uint64_t snapshot :
       {0U, 49U, 50U, 59U, 60U, 69U, 70U, 79U, 80U, 89U, 90U, 100U}) {
    SCOPED_TRACE(snapshot);
    LookupResult result = LookupResult::kNotPresent;
    std::string value = "untouched";
    ASSERT_TRUE(reader_->Get({}, "shared", snapshot, &result, &value).ok());
    if (snapshot < 50U) {
      EXPECT_EQ(result, LookupResult::kNotPresent);
      EXPECT_EQ(value, "untouched");
    } else if (snapshot >= 70U && snapshot < 80U) {
      EXPECT_EQ(result, LookupResult::kDeleted);
      EXPECT_TRUE(value.empty());
    } else {
      EXPECT_EQ(result, LookupResult::kFound);
      const auto version = snapshot >= 90U ? 9U : snapshot / 10U;
      EXPECT_EQ(value, std::string(240U, static_cast<char>('0' + version)));
    }
  }
  auto it = reader_->NewIterator({});
  it->Seek(InternalKey("shared", 75U, ValueType::kPut));
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(it->parsed_key().type, ValueType::kDelete);
  it->SeekEncoded(InternalKey::EncodeLookupKey("shared", 59U));
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(it->key().seq_no(), 50U);
}

// 十万条全量迭代和两千次均匀点查必须全对，万次表内缺失点查最多读取一百五十次。
TEST_F(SstableTest, HundredThousandEntriesAndBloomFilterSkipRate) {
  SstableBuildOptions options;
  options.block_size = 4096U;
  options.bloom_bits_per_key = 10U;
  ASSERT_TRUE(Build(100000U, options).ok());
  ASSERT_EQ(metadata_.entry_count, 100000U);
  ASSERT_TRUE(Open().ok());
  ASSERT_TRUE(reader_->HasBloomFilter());
  ReadOptions read;
  read.fill_cache = false;
  auto it = reader_->NewIterator(read);
  it->SeekToFirst();
  for (std::size_t i = 0; i < 100000U; ++i, it->Next()) {
    ASSERT_TRUE(it->Valid()) << i;
    const InternalKey expected(Key(2U * i), 1U, ValueType::kPut);
    ASSERT_EQ(it->encoded_key(), expected.Encode()) << i;
    ASSERT_EQ(it->value(), Value(i)) << i;
  }
  EXPECT_FALSE(it->Valid());
  ASSERT_TRUE(it->status().ok());
  it.reset();
  for (std::size_t probe = 0; probe < 2000U; ++probe) {
    const std::size_t i = probe * 50U + 25U;
    LookupResult result = LookupResult::kNotPresent;
    std::string value;
    ASSERT_TRUE(reader_->Get(read, Key(2U * i), 1U, &result, &value).ok());
    ASSERT_EQ(result, LookupResult::kFound) << i;
    ASSERT_EQ(value, Value(i)) << i;
  }
  ASSERT_TRUE(Open().ok());
  fs_->reads->store(0U, std::memory_order_relaxed);
  for (std::size_t i = 0; i < 10000U; ++i) {
    LookupResult result = LookupResult::kFound;
    std::string value = "untouched";
    ASSERT_TRUE(reader_->Get(read, Key(20U * i + 1U), 1U, &result, &value).ok());
    ASSERT_EQ(result, LookupResult::kNotPresent) << i;
    ASSERT_EQ(value, "untouched");
  }
  EXPECT_LE(fs_->reads->load(std::memory_order_relaxed), 150U);
}

// 页脚魔数、文件截断、数据正文及索引正文损坏均须报告 Corruption。
TEST_F(SstableTest, DetectsFooterDataAndIndexCorruption) {
  ASSERT_TRUE(Build(1U).ok());
  ASSERT_NO_FATAL_FAILURE(Flip(metadata_.file_size - 1U));
  EXPECT_TRUE(Open().IsCorruption());
  ASSERT_TRUE(Build(1U).ok());
  ASSERT_TRUE(fs_->TruncateFile(path_, metadata_.file_size - 1U).ok());
  EXPECT_TRUE(Open().IsCorruption());
  ASSERT_TRUE(Build(1U).ok());
  ASSERT_NO_FATAL_FAILURE(Flip(8U + InternalKey(Key(0U), 1U, ValueType::kPut)
                                      .Encode().size()));
  ASSERT_TRUE(Open(true).ok());
  ReadOptions checked;
  checked.verify_checksums = true;
  LookupResult result = LookupResult::kNotPresent;
  std::string value;
  EXPECT_TRUE(reader_->Get(checked, Key(0U), 1U, &result, &value).IsCorruption());
  ASSERT_TRUE(Build(1U).ok());
  std::unique_ptr<RandomAccessFile> file;
  ASSERT_TRUE(fs_->NewRandomAccessFile(path_, &file).ok());
  std::string footer;
  ASSERT_TRUE(file->Read(metadata_.file_size - 48U, 48U, &footer).ok());
  ASSERT_EQ(footer.size(), 48U);
  std::uint64_t index_offset = 0;
  for (std::size_t i = 0; i < 8U; ++i)
    index_offset |= static_cast<std::uint64_t>(
        static_cast<unsigned char>(footer[i])) << (8U * i);
  file.reset();
  ASSERT_NO_FATAL_FAILURE(Flip(index_offset));
  EXPECT_TRUE(Open(true).IsCorruption());
}

// 关闭校验只容许结构完整的值位翻转，破坏长度字段后仍须拒绝读取。
TEST_F(SstableTest, SkipChecksumAllowsUncheckedRead) {
  ASSERT_TRUE(Build(1U).ok());
  ASSERT_NO_FATAL_FAILURE(Flip(8U + InternalKey(Key(0U), 1U, ValueType::kPut)
                                      .Encode().size()));
  ASSERT_TRUE(Open(false).ok());
  LookupResult result = LookupResult::kNotPresent;
  std::string value;
  EXPECT_TRUE(reader_->Get({}, Key(0U), 1U, &result, &value).IsCorruption());
  ReadOptions unchecked;
  unchecked.verify_checksums = false;
  unchecked.fill_cache = false;
  ASSERT_TRUE(reader_->Get(unchecked, Key(0U), 1U, &result, &value).ok());
  EXPECT_EQ(result, LookupResult::kFound);
  std::string expected = Value(0U);
  expected[0] = static_cast<char>(expected[0] ^ 1);
  EXPECT_EQ(value, expected);
  auto it = reader_->NewIterator(unchecked);
  it->SeekToFirst();
  ASSERT_TRUE(it->Valid());
  EXPECT_EQ(it->value(), expected);
  ASSERT_NO_FATAL_FAILURE(Flip(3U));
  it->SeekToFirst();
  EXPECT_FALSE(it->Valid());
  EXPECT_TRUE(it->status().IsCorruption());
}

// 四线程同步起跑并发点查与各自全表扫描，共享读取器与计数器不得引入数据竞争。
TEST_F(SstableTest, ConcurrentReadersGetAndIterateSafely) {
  ASSERT_TRUE(Build(512U).ok());
  ASSERT_TRUE(Open().ok());
  std::atomic<std::size_t> ready{0U}, failures{0U};
  std::atomic<bool> start{false};
  std::vector<std::thread> threads;
  for (std::size_t worker = 0; worker < 4U; ++worker) {
    threads.emplace_back([&, worker] {
      ++ready;
      while (!start.load()) std::this_thread::yield();
      ReadOptions read;
      read.fill_cache = false;
      auto it = reader_->NewIterator(read);
      it->SeekToFirst();
      for (std::size_t i = 0; i < 512U; ++i, it->Next()) {
        if (!it->Valid()) { ++failures; return; }
        const std::size_t probe = (i * 131U + worker) % 512U;
        LookupResult result = LookupResult::kNotPresent;
        std::string value;
        if (!reader_->Get(read, Key(2U * probe), 1U, &result, &value).ok() ||
            result != LookupResult::kFound || value != Value(probe) ||
            it->encoded_key() != InternalKey(Key(2U * i), 1U, ValueType::kPut).Encode() ||
            it->value() != Value(i)) ++failures;
      }
      if (it->Valid() || !it->status().ok()) ++failures;
    });
  }
  while (ready.load() != 4U) std::this_thread::yield();
  start.store(true);
  for (auto& thread : threads) thread.join();
  EXPECT_EQ(failures.load(), 0U);
}

}  // namespace
}  // namespace nexuskv
