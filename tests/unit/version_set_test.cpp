// 验证完整快照持久化、分层读取，以及旧快照引用归零时的同步物理删除。
#include "nexuskv/storage/version_set.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "nexuskv/storage/block_cache.h"

namespace nexuskv {
namespace {

class VersionSetTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char pattern[] = "/tmp/nexuskv_version_set_XXXXXX";
    const char* created = ::mkdtemp(pattern);
    ASSERT_NE(created, nullptr);
    directory_ = created;
    fs_ = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
    cache_ = std::make_shared<ShardedLruCache>(4096U, 2U);
    options_.max_levels = 4;
    ASSERT_TRUE(Open(&vs_).ok());
  }
  void TearDown() override {
    vs_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  Status Open(std::unique_ptr<VersionSet>* out) {
    return VersionSet::Open(fs_, directory_, options_, cache_, out);
  }
  // 构建真实且已经同步的 SSTable，将构建器的两端内部键完整传给版本元数据。
  Status Build(std::uint32_t level, std::string_view key, std::string_view value,
               FileMetaData* meta, std::uint64_t seq = 1,
               ValueType type = ValueType::kPut) {
    meta->file_number = vs_->NewFileNumber();
    meta->level = level;
    std::unique_ptr<WritableFile> file;
    Status status = fs_->NewWritableFile(SstableFileName(directory_, meta->file_number), &file);
    if (!status.ok()) return status;
    SstableBuilder builder(std::move(file));
    status = builder.Add(InternalKey(key, seq, type), value);
    if (!status.ok()) return status;
    SstableMetadata built;
    status = builder.Finish(&built);
    if (!status.ok()) return status;
    meta->file_size = built.file_size;
    meta->smallest_key = built.smallest_key;
    meta->largest_key = built.largest_key;
    return Status::OK();
  }
  bool Exists(const std::string& path) {
    bool exists = false;
    EXPECT_TRUE(fs_->FileExists(path, &exists).ok());
    return exists;
  }
  Status Write(const std::string& path, std::string_view contents) {
    std::unique_ptr<WritableFile> file;
    Status status = fs_->NewWritableFile(path, &file);
    if (status.ok()) status = file->Append(contents);
    if (status.ok()) status = file->Sync();
    if (status.ok()) status = file->Close();
    return status;
  }
  Status ManifestBytes(std::string* bytes) {
    std::unique_ptr<SequentialFile> file;
    Status status = fs_->NewSequentialFile(ManifestFileName(directory_), &file);
    if (!status.ok()) return status;
    bytes->clear();
    for (;;) {
      std::string part;
      status = file->Read(4096U, &part);
      if (!status.ok() || part.empty()) return status;
      bytes->append(part);
    }
  }
  void ExpectGet(const std::shared_ptr<const Version>& version, std::string_view key,
                 LookupResult expected, std::string_view expected_value,
                 std::uint64_t seq = kMaxSequenceNumber) {
    LookupResult result = LookupResult::kNotPresent;
    std::string value = "untouched";
    const Status status = version->Get({}, key, seq, &result, &value);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(result, expected);
    EXPECT_EQ(value, expected_value);
  }
  std::string directory_;
  DbOptions options_;
  std::shared_ptr<FaultInjectionFs> fs_;
  std::shared_ptr<ShardedLruCache> cache_;
  std::unique_ptr<VersionSet> vs_;
};

// 文件名至少六位，解析必须拒绝负数、路径、错误后缀、空输出和 uint64 溢出。
TEST(VersionSetFileNameTest, FormatsAndParsesStrictly) {
  EXPECT_EQ(WalFileName("db", 1U), "db/000001.wal");
  EXPECT_EQ(SstableFileName("db/", 1234567U), "db/1234567.sst");
  EXPECT_EQ(ManifestFileName("db"), "db/MANIFEST");
  EXPECT_EQ(ManifestTempFileName("db"), "db/MANIFEST.tmp");
  std::uint64_t number = 99;
  ASSERT_TRUE(ParseNumberedFileName("000002.sst", ".sst", &number));
  EXPECT_EQ(number, 2U);
  ASSERT_TRUE(ParseNumberedFileName("18446744073709551615.wal", ".wal", &number));
  EXPECT_EQ(number, std::numeric_limits<std::uint64_t>::max());
  for (const auto* name : {".wal", "-1.wal", "dir/1.wal", "1.sst", "1.wal.tmp",
                           "18446744073709551616.wal"}) {
    EXPECT_FALSE(ParseNumberedFileName(name, ".wal", &number));
  }
  EXPECT_EQ(number, std::numeric_limits<std::uint64_t>::max());
  EXPECT_FALSE(ParseNumberedFileName("1.wal", ".wal", nullptr));
  EXPECT_FALSE(ParseNumberedFileName("1", "", &number));
}

// 空库立即落盘 MANIFEST，初始水位固定且无任何层文件，重复打开仍完整保留。
TEST_F(VersionSetTest, InitializesEmptyManifest) {
  EXPECT_TRUE(Exists(ManifestFileName(directory_)));
  EXPECT_FALSE(Exists(ManifestTempFileName(directory_)));
  EXPECT_EQ(vs_->NextFileNumber(), 2U);
  EXPECT_EQ(vs_->LogNumber(), 1U);
  EXPECT_EQ(vs_->LastSequence(), 0U);
  ASSERT_EQ(vs_->Current()->NumLevels(), 4U);
  for (std::size_t level = 0; level < 4U; ++level) {
    EXPECT_EQ(vs_->Current()->FileCountAtLevel(level), 0U);
    EXPECT_EQ(vs_->Current()->LevelBytes(level), 0U);
  }
  ExpectGet(vs_->Current(), "missing", LookupResult::kNotPresent, "untouched");
  vs_.reset();
  ASSERT_TRUE(Open(&vs_).ok());
  EXPECT_EQ(vs_->NextFileNumber(), 2U);
}

// 持久化水位及跨层文件后重开，逐字段恢复大小、内部键与二进制用户键。
TEST_F(VersionSetTest, RecoversAllMetadataAndMultipleLevels) {
  FileMetaData l0, l2;
  const std::string key("k\0y", 3U);
  ASSERT_TRUE(Build(0U, "a", "first", &l0, 7U).ok());
  ASSERT_TRUE(Build(2U, key, "deep", &l2, 9U).ok());
  VersionEdit edit;
  edit.added_files = {l2, l0};
  edit.log_number = 20U;
  edit.last_sequence = 33U;
  edit.next_file_number = 40U;
  ASSERT_TRUE(vs_->LogAndApply(edit).ok());
  vs_.reset();
  ASSERT_TRUE(Open(&vs_).ok());
  EXPECT_EQ(vs_->LogNumber(), 20U);
  EXPECT_EQ(vs_->LastSequence(), 33U);
  EXPECT_EQ(vs_->NextFileNumber(), 40U);
  for (const auto& meta : {l0, l2}) {
    const auto& files = vs_->Current()->FilesAtLevel(meta.level);
    ASSERT_EQ(files.size(), 1U);
    EXPECT_EQ(files[0].meta.file_number, meta.file_number);
    EXPECT_EQ(files[0].meta.file_size, meta.file_size);
    EXPECT_EQ(files[0].meta.smallest_key.Encode(), meta.smallest_key.Encode());
    EXPECT_EQ(files[0].meta.largest_key.Encode(), meta.largest_key.Encode());
    EXPECT_EQ(vs_->Current()->LevelBytes(meta.level), meta.file_size);
  }
  ExpectGet(vs_->Current(), "a", LookupResult::kFound, "first");
  ExpectGet(vs_->Current(), key, LookupResult::kFound, "deep");
  EXPECT_EQ(vs_->NewFileNumber(), 40U);
  vs_->SetLastSequence(50U);
  vs_->SetLastSequence(49U);
  EXPECT_EQ(vs_->LastSequence(), 50U);
}

// 恢复只信任正式 MANIFEST，清理半写临时文件，并避开目录里尚未登记的文件号。
TEST_F(VersionSetTest, CleansStaleTempAndScansOrphanNumbers) {
  ASSERT_TRUE(Write(ManifestTempFileName(directory_), "half written").ok());
  ASSERT_TRUE(Write(WalFileName(directory_, 70U), "orphan wal").ok());
  ASSERT_TRUE(Write(SstableFileName(directory_, 80U), "orphan sst").ok());
  vs_.reset();
  ASSERT_TRUE(Open(&vs_).ok());
  EXPECT_FALSE(Exists(ManifestTempFileName(directory_)));
  EXPECT_EQ(vs_->NewFileNumber(), 81U);
  EXPECT_EQ(vs_->LogNumber(), 1U);
}

// L0 最新文件优先，旧快照跳过不可见记录；L1 二分命中边界，墓碑遮蔽 L2 旧值。
TEST_F(VersionSetTest, ReadsL0NewestFirstAndBinarySearchesHigherLevels) {
  FileMetaData old, fresh, tombstone, deep, a, m, z;
  ASSERT_TRUE(Build(0U, "key", "old", &old, 2U).ok());
  ASSERT_TRUE(Build(0U, "key", "new", &fresh, 8U).ok());
  ASSERT_TRUE(Build(0U, "gone", "", &tombstone, 9U, ValueType::kDelete).ok());
  ASSERT_TRUE(Build(2U, "gone", "buried", &deep, 1U).ok());
  ASSERT_TRUE(Build(1U, "a", "A", &a).ok());
  ASSERT_TRUE(Build(1U, "m", "M", &m).ok());
  ASSERT_TRUE(Build(1U, "z", "Z", &z).ok());
  VersionEdit edit;
  edit.added_files = {old, z, deep, fresh, a, tombstone, m};
  ASSERT_TRUE(vs_->LogAndApply(edit).ok());
  auto version = vs_->Current();
  EXPECT_EQ(version->FilesAtLevel(0U)[0].meta.file_number, tombstone.file_number);
  EXPECT_EQ(version->FilesAtLevel(0U)[1].meta.file_number, fresh.file_number);
  EXPECT_EQ(version->FilesAtLevel(1U)[0].meta.file_number, a.file_number);
  ExpectGet(version, "key", LookupResult::kFound, "new");
  ExpectGet(version, "key", LookupResult::kFound, "old", 3U);
  ExpectGet(version, "gone", LookupResult::kDeleted, "");
  ExpectGet(version, "gone", LookupResult::kFound, "buried", 3U);
  for (const auto& entry : {std::make_pair("a", "A"), std::make_pair("m", "M"),
                            std::make_pair("z", "Z")}) {
    ExpectGet(version, entry.first, LookupResult::kFound, entry.second);
  }
  ExpectGet(version, "n", LookupResult::kNotPresent, "untouched");
  EXPECT_TRUE(version->Get({}, "a", 1U, nullptr, nullptr).IsInvalidArgument());
}

// 旧版本跨越一次额外提交仍保持文件；最后一个旧快照释放的瞬间即自动删盘。
TEST_F(VersionSetTest, DeletesObsoleteFileOnlyAfterLastPinnedVersion) {
  FileMetaData old;
  ASSERT_TRUE(Build(0U, "key", "pinned value", &old).ok());
  VersionEdit add;
  add.added_files = {old};
  ASSERT_TRUE(vs_->LogAndApply(add).ok());
  auto pinned = vs_->Current();
  ASSERT_TRUE(vs_->LogAndApply({}).ok());
  auto second = vs_->Current();
  VersionEdit remove;
  remove.deleted_files = {{0U, old.file_number}};
  ASSERT_TRUE(vs_->LogAndApply(remove).ok());
  const auto path = SstableFileName(directory_, old.file_number);
  EXPECT_TRUE(Exists(path));
  ExpectGet(pinned, "key", LookupResult::kFound, "pinned value");
  ExpectGet(vs_->Current(), "key", LookupResult::kNotPresent, "untouched");
  EXPECT_TRUE(vs_->LogAndApply(add).IsInvalidArgument());
  second.reset();
  EXPECT_TRUE(Exists(path));
  pinned.reset();
  EXPECT_FALSE(Exists(path));
}

// 同编号 SSTable 从 L0 移到 L1 应共享删除器，释放旧版本也不能误删仍然有效的文件。
TEST_F(VersionSetTest, MovingFileBetweenLevelsPreservesPhysicalFile) {
  FileMetaData meta;
  ASSERT_TRUE(Build(0U, "move", "value", &meta).ok());
  VersionEdit edit;
  edit.added_files = {meta};
  ASSERT_TRUE(vs_->LogAndApply(edit).ok());
  edit.deleted_files = {{0U, meta.file_number}};
  edit.added_files[0].level = 1U;
  ASSERT_TRUE(vs_->LogAndApply(edit).ok());
  EXPECT_TRUE(Exists(SstableFileName(directory_, meta.file_number)));
  ExpectGet(vs_->Current(), "move", LookupResult::kFound, "value");
}

// 部分写、文件同步、rename 分别失败时，内存快照、正式 MANIFEST 和旧文件均完整回滚。
TEST_F(VersionSetTest, ManifestFailuresLeaveOldVersionAndManifestIntact) {
  FileMetaData old, added;
  ASSERT_TRUE(Build(0U, "key", "old", &old).ok());
  VersionEdit initial;
  initial.added_files = {old};
  ASSERT_TRUE(vs_->LogAndApply(initial).ok());
  ASSERT_TRUE(Build(0U, "key", "new", &added, 2U).ok());
  VersionEdit edit;
  edit.deleted_files = {{0U, old.file_number}};
  edit.added_files = {added};
  edit.last_sequence = 22U;
  edit.log_number = 30U;
  edit.next_file_number = 40U;
  const auto pinned = vs_->Current();
  const auto next = vs_->NextFileNumber();
  std::string before;
  ASSERT_TRUE(ManifestBytes(&before).ok());
  for (int failure = 0; failure < 3; ++failure) {
    SCOPED_TRACE(failure);
    if (failure == 0) fs_->InjectWriteError("MANIFEST.tmp", 0U, 13U);
    if (failure == 1) fs_->InjectSyncError("MANIFEST.tmp", 0U);
    if (failure == 2) fs_->InjectRenameError("MANIFEST", 0);
    EXPECT_TRUE(vs_->LogAndApply(edit).IsIOError());
    EXPECT_EQ(vs_->Current(), pinned);
    EXPECT_EQ(vs_->NextFileNumber(), next);
    EXPECT_EQ(vs_->LogNumber(), 1U);
    EXPECT_EQ(vs_->LastSequence(), 0U);
    EXPECT_TRUE(Exists(SstableFileName(directory_, old.file_number)));
    EXPECT_FALSE(Exists(ManifestTempFileName(directory_)));
    std::string after;
    ASSERT_TRUE(ManifestBytes(&after).ok());
    EXPECT_EQ(after, before);
    fs_->ClearFaults();
    std::unique_ptr<VersionSet> reopened;
    ASSERT_TRUE(Open(&reopened).ok());
    ExpectGet(reopened->Current(), "key", LookupResult::kFound, "old");
    EXPECT_EQ(reopened->LogNumber(), 1U);
    EXPECT_EQ(reopened->LastSequence(), 0U);
    EXPECT_EQ(reopened->NextFileNumber(), next);
  }
  ASSERT_TRUE(vs_->LogAndApply(edit).ok());
  ExpectGet(vs_->Current(), "key", LookupResult::kFound, "new");
}

// 翻转头部水位中的一位后必须报 Corruption，且失败恢复不得清理残留临时文件。
TEST_F(VersionSetTest, RejectsSingleBitManifestCorruption) {
  vs_.reset();
  ASSERT_TRUE(Write(ManifestTempFileName(directory_), "unfinished").ok());
  std::fstream file(ManifestFileName(directory_), std::ios::in | std::ios::out | std::ios::binary);
  ASSERT_TRUE(file.is_open());
  file.seekg(20);
  char byte = 0;
  ASSERT_TRUE(static_cast<bool>(file.get(byte)));
  file.seekp(20);
  file.put(static_cast<char>(byte ^ 1));
  file.close();
  ASSERT_FALSE(file.fail());
  EXPECT_TRUE(Open(&vs_).IsCorruption());
  EXPECT_EQ(vs_, nullptr);
  EXPECT_TRUE(Exists(ManifestTempFileName(directory_)));
}

// 同层用户键重叠、重复编号、无效删除及配置错误均不得发布候选版本。
TEST_F(VersionSetTest, RejectsInvalidEditsAndOpenOptions) {
  FileMetaData first, overlap;
  ASSERT_TRUE(Build(1U, "same", "one", &first).ok());
  ASSERT_TRUE(Build(1U, "same", "two", &overlap, 2U).ok());
  const auto before = vs_->Current();
  VersionEdit edit;
  edit.added_files = {first, overlap};
  EXPECT_TRUE(vs_->LogAndApply(edit).IsInvalidArgument());
  edit.added_files = {first, first};
  EXPECT_TRUE(vs_->LogAndApply(edit).IsInvalidArgument());
  edit.added_files.clear();
  edit.deleted_files = {{4U, 2U}};
  EXPECT_TRUE(vs_->LogAndApply(edit).IsInvalidArgument());
  EXPECT_EQ(vs_->Current(), before);
  options_.error_if_exists = true;
  std::unique_ptr<VersionSet> rejected;
  EXPECT_TRUE(Open(&rejected).IsInvalidArgument());
  EXPECT_EQ(rejected, nullptr);
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
