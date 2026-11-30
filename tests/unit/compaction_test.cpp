// 使用真实 SSTable 和版本提交验证分层归并，故障路径通过装饰文件系统注入。
#include "nexuskv/storage/compaction.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "nexuskv/storage/block_cache.h"

namespace nexuskv {
namespace {

struct Entry {
  std::string key;
  std::string value;
  std::uint64_t seq;
  ValueType type = ValueType::kPut;
};

class CompactionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char pattern[] = "/tmp/nexuskv_compaction_XXXXXX";
    const char* created = ::mkdtemp(pattern);
    ASSERT_NE(created, nullptr);
    directory_ = created;
    options_.max_levels = 4U;
    options_.block_size = 256U;
    fs_ = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
    cache_ = std::make_shared<ShardedLruCache>(4096U, 2U);
    ASSERT_TRUE(VersionSet::Open(fs_, directory_, options_, cache_, &vs_).ok());
  }
  void TearDown() override {
    vs_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  // 复用待测刷盘入口建立真实表；指定深层时仅调整提交的层号。
  Status Install(std::uint32_t level, const std::vector<Entry>& entries) {
    SkipListMemTable memtable;
    for (const auto& row : entries) memtable.Add(row.seq, row.type, row.key, row.value);
    FileMetaData meta;
    Status status = CompactionWorker::FlushMemTableToL0(
        fs_, directory_, options_, memtable, vs_->NewFileNumber(), &meta);
    if (!status.ok()) return status;
    meta.level = level;
    VersionEdit edit;
    edit.added_files.push_back(meta);
    return vs_->LogAndApply(edit);
  }
  Status Run(const CompactionTask& task, CompactionResult* result,
             std::uint64_t target = 2U * 1024U * 1024U) {
    return CompactionWorker::RunCompaction(fs_, directory_, options_, *vs_->Current(),
        task, [this] { return vs_->NewFileNumber(); }, result, target);
  }
  void ExpectGet(const std::shared_ptr<const Version>& version, std::string_view key,
                 LookupResult expected, std::string_view expected_value = {}) {
    LookupResult result = LookupResult::kNotPresent;
    std::string value;
    ReadOptions read;
    read.fill_cache = false;
    const Status status = version->Get(read, key, kMaxSequenceNumber, &result, &value);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(result, expected);
    EXPECT_EQ(value, expected_value);
  }
  bool Exists(const std::string& path) {
    bool exists = false;
    EXPECT_TRUE(fs_->FileExists(path, &exists).ok());
    return exists;
  }
  std::vector<std::string> Names() {
    std::vector<std::string> names;
    EXPECT_TRUE(fs_->ListDir(directory_, &names).ok());
    return names;
  }
  std::string directory_;
  DbOptions options_;
  std::shared_ptr<FaultInjectionFs> fs_;
  std::shared_ptr<ShardedLruCache> cache_;
  std::unique_ptr<VersionSet> vs_;
};

// 空表不创建文件；刷盘保留空键、二进制键、多版本与墓碑并能通过版本查询。
TEST_F(CompactionTest, FlushesMemTableAndRejectsEmptyTable) {
  SkipListMemTable empty;
  FileMetaData meta;
  const auto before = Names();
  EXPECT_TRUE(CompactionWorker::FlushMemTableToL0(
      fs_, directory_, options_, empty, vs_->NewFileNumber(), &meta).IsInvalidArgument());
  EXPECT_EQ(Names(), before);
  const std::string binary("k\0y", 3U);
  ASSERT_TRUE(Install(0U, {{"", "empty", 1U}, {binary, "old", 2U},
      {binary, "new", 3U}, {"gone", "", 4U, ValueType::kDelete}}).ok());
  const auto& table = vs_->Current()->FilesAtLevel(0U).front();
  EXPECT_EQ(table.meta.level, 0U);
  EXPECT_GT(table.meta.file_size, 0U);
  EXPECT_EQ(table.meta.smallest_key.user_key(), "");
  EXPECT_EQ(table.meta.largest_key.user_key(), binary);
  EXPECT_EQ(table.reader->DataBlockCount(), 1U);
  EXPECT_TRUE(table.reader->HasBloomFilter());
  ExpectGet(vs_->Current(), "", LookupResult::kFound, "empty");
  ExpectGet(vs_->Current(), binary, LookupResult::kFound, "new");
  ExpectGet(vs_->Current(), "gone", LookupResult::kDeleted);
}

// 四个 L0 文件形成逆扫描方向的重叠链；闭环收齐后折叠旧版本且不填充共享缓存。
TEST_F(CompactionTest, ExpandsL0UntilStableAndReclaimsOldFilesWithoutCachePollution) {
  ASSERT_TRUE(Install(1U, {{"a", "old", 1U}, {"d", "D", 1U}, {"g", "old", 1U},
      {"m", "old", 1U}, {"n", "old", 1U}, {"y", "Y", 1U}, {"z", "old", 1U}}).ok());
  ASSERT_TRUE(Install(0U, {{"m", "old", 10U}, {"n", "old", 11U}}).ok());
  ASSERT_TRUE(Install(0U, {{"g", "old", 12U}, {"m", "M", 13U}}).ok());
  ASSERT_TRUE(Install(0U, {{"a", "A", 14U}, {"g", "G", 15U}}).ok());
  EXPECT_FALSE(CompactionWorker::PickCompaction(*vs_->Current(), options_));
  ASSERT_TRUE(Install(0U, {{"n", "N", 16U}, {"z", "Z", 17U}}).ok());
  auto base = vs_->Current();
  auto task = CompactionWorker::PickCompaction(*base, options_);
  ASSERT_TRUE(task);
  EXPECT_EQ(task->input_level, 0U);
  EXPECT_EQ(task->output_level, 1U);
  EXPECT_FALSE(task->is_trivial_move);
  ASSERT_EQ(task->input_level_files.size(), 4U);
  ASSERT_EQ(task->output_level_files.size(), 1U);
  LookupResult lookup;
  std::string warm;
  ASSERT_TRUE(base->Get({}, "d", kMaxSequenceNumber, &lookup, &warm).ok());
  const auto stats = cache_->GetStats();
  ASSERT_GT(stats.entry_count, 0U);
  std::vector<std::string> old_paths;
  for (const auto* files : {&task->input_level_files, &task->output_level_files}) {
    for (const auto& table : *files) old_paths.push_back(SstableFileName(directory_, table.meta.file_number));
  }
  CompactionResult result;
  ASSERT_TRUE(Run(*task, &result).ok());
  EXPECT_EQ(result.input_entries, 15U);
  EXPECT_EQ(result.output_entries, 7U);
  EXPECT_EQ(result.dropped_obsolete_versions, 8U);
  EXPECT_EQ(cache_->GetStats().entry_count, stats.entry_count);
  EXPECT_EQ(cache_->GetStats().usage_bytes, stats.usage_bytes);
  EXPECT_EQ(cache_->GetStats().evictions, stats.evictions);
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  EXPECT_EQ(vs_->Current()->FileCountAtLevel(0U), 0U);
  for (const auto& row : std::vector<Entry>{{"a", "A", 0U}, {"d", "D", 0U},
      {"g", "G", 0U}, {"m", "M", 0U}, {"n", "N", 0U}, {"y", "Y", 0U}, {"z", "Z", 0U}}) {
    ExpectGet(vs_->Current(), row.key, LookupResult::kFound, row.value);
  }
  for (const auto& path : old_paths) EXPECT_TRUE(Exists(path));
  task.reset();
  base.reset();
  for (const auto& path : old_paths) EXPECT_FALSE(Exists(path));
}

// 更深层存在旧值时保留墓碑，下一次合并覆盖旧值所在层后才允许物理回收。
TEST_F(CompactionTest, RetainsTombstoneUntilDeeperOldValueIsIncluded) {
  ASSERT_TRUE(Install(2U, {{"gone", "buried", 1U}}).ok());
  ASSERT_TRUE(Install(0U, {{"gone", "", 10U, ValueType::kDelete}, {"keep", "v", 11U}}).ok());
  auto task = CompactionWorker::PickManualCompaction(*vs_->Current(), 0U);
  ASSERT_TRUE(task);
  EXPECT_FALSE(task->is_trivial_move);
  CompactionResult result;
  ASSERT_TRUE(Run(*task, &result).ok());
  EXPECT_EQ(result.dropped_tombstones, 0U);
  EXPECT_EQ(result.output_entries, 2U);
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  ExpectGet(vs_->Current(), "gone", LookupResult::kDeleted);
  task = CompactionWorker::PickManualCompaction(*vs_->Current(), 1U);
  ASSERT_TRUE(task);
  ASSERT_EQ(task->output_level_files.size(), 1U);
  ASSERT_TRUE(Run(*task, &result).ok());
  EXPECT_EQ(result.dropped_tombstones, 1U);
  EXPECT_EQ(result.dropped_obsolete_versions, 1U);
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  ExpectGet(vs_->Current(), "gone", LookupResult::kNotPresent);
  ExpectGet(vs_->Current(), "keep", LookupResult::kFound, "v");
}

// 合并到最底层时回收空键和普通键墓碑，并折叠空键旧值，输出仅剩有效条目。
TEST_F(CompactionTest, DropsBottomLevelTombstonesAndHandlesEmptyUserKey) {
  ASSERT_TRUE(Install(2U, {{"", "old", 1U}, {"", "", 3U, ValueType::kDelete},
      {"gone", "", 2U, ValueType::kDelete}, {"keep", "v", 4U}}).ok());
  const auto task = CompactionWorker::PickManualCompaction(*vs_->Current(), 2U);
  ASSERT_TRUE(task);
  EXPECT_FALSE(task->is_trivial_move);
  CompactionResult result;
  ASSERT_TRUE(Run(*task, &result).ok());
  EXPECT_EQ(result.input_entries, 4U);
  EXPECT_EQ(result.output_entries, 1U);
  EXPECT_EQ(result.dropped_obsolete_versions, 1U);
  EXPECT_EQ(result.dropped_tombstones, 2U);
  ASSERT_EQ(result.edit.added_files.size(), 1U);
  EXPECT_EQ(result.edit.added_files.front().smallest_key.user_key(), "keep");
  EXPECT_EQ(result.edit.added_files.front().largest_key.user_key(), "keep");
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  ExpectGet(vs_->Current(), "", LookupResult::kNotPresent);
  ExpectGet(vs_->Current(), "gone", LookupResult::kNotPresent);
  ExpectGet(vs_->Current(), "keep", LookupResult::kFound, "v");
}

// 全部条目均可回收时只提交输入删除，不生成空 SSTable。
TEST_F(CompactionTest, ProducesNoFileWhenAllEntriesAreDeleted) {
  ASSERT_TRUE(Install(0U, {{"gone", "old", 1U}, {"gone", "", 2U, ValueType::kDelete}}).ok());
  const auto task = CompactionWorker::PickManualCompaction(*vs_->Current(), 0U);
  ASSERT_TRUE(task);
  CompactionResult result;
  ASSERT_TRUE(Run(*task, &result).ok());
  EXPECT_EQ(result.dropped_tombstones, 1U);
  EXPECT_EQ(result.dropped_obsolete_versions, 1U);
  EXPECT_TRUE(result.created_files.empty());
  EXPECT_TRUE(result.edit.added_files.empty());
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  ExpectGet(vs_->Current(), "gone", LookupResult::kNotPresent);
}

// L1 超容量且 L2 无重叠时，注入全部 SSTable 读写故障仍可原编号直接移动。
TEST_F(CompactionTest, MovesNonOverlappingL1WithoutIoOrAllocatingNumber) {
  options_.l1_max_bytes = 1U;
  ASSERT_TRUE(Install(1U, {{"key", "v", 1U}}).ok());
  const auto task = CompactionWorker::PickCompaction(*vs_->Current(), options_);
  ASSERT_TRUE(task);
  ASSERT_TRUE(task->is_trivial_move);
  EXPECT_EQ(task->input_level, 1U);
  EXPECT_EQ(task->output_level, 2U);
  const auto number = task->input_level_files.front().meta.file_number;
  const auto next = vs_->NextFileNumber();
  fs_->InjectReadError(".sst");
  fs_->InjectWriteError(".sst");
  CompactionResult result;
  ASSERT_TRUE(Run(*task, &result).ok());
  EXPECT_EQ(vs_->NextFileNumber(), next);
  EXPECT_TRUE(result.created_files.empty());
  EXPECT_EQ(result.input_entries, 0U);
  ASSERT_EQ(result.edit.added_files.size(), 1U);
  EXPECT_EQ(result.edit.added_files.front().file_number, number);
  fs_->ClearFaults();
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  EXPECT_EQ(vs_->Current()->FileCountAtLevel(1U), 0U);
  EXPECT_TRUE(Exists(SstableFileName(directory_, number)));
  ExpectGet(vs_->Current(), "key", LookupResult::kFound, "v");
}

// L1 与 L2 重叠时归并全部版本，小目标大小产生多个用户键范围严格分离的输出。
TEST_F(CompactionTest, MergesOverlappingL1AndSplitsDisjointL2Files) {
  options_.l1_max_bytes = 1U;
  std::vector<Entry> old, fresh;
  for (std::uint64_t i = 0; i < 20U; ++i) {
    const std::string key = std::to_string(100U + i);
    old.push_back({key, std::string(80U, 'o'), 1U});
    fresh.push_back({key, std::string(80U, 'n'), 100U + i});
  }
  ASSERT_TRUE(Install(2U, old).ok());
  ASSERT_TRUE(Install(1U, fresh).ok());
  const auto task = CompactionWorker::PickCompaction(*vs_->Current(), options_);
  ASSERT_TRUE(task);
  EXPECT_EQ(task->input_level, 1U);
  EXPECT_FALSE(task->is_trivial_move);
  CompactionResult result;
  ASSERT_TRUE(Run(*task, &result, 180U).ok());
  EXPECT_EQ(result.input_entries, 40U);
  EXPECT_EQ(result.output_entries, 20U);
  EXPECT_EQ(result.dropped_obsolete_versions, 20U);
  ASSERT_GT(result.edit.added_files.size(), 1U);
  EXPECT_EQ(result.created_files.size(), result.edit.added_files.size());
  for (std::size_t i = 1U; i < result.edit.added_files.size(); ++i) {
    EXPECT_LT(result.edit.added_files[i - 1U].largest_key.user_key(),
              result.edit.added_files[i].smallest_key.user_key());
  }
  ASSERT_TRUE(vs_->LogAndApply(result.edit).ok());
  for (const auto& row : fresh) ExpectGet(vs_->Current(), row.key, LookupResult::kFound, row.value);
}

// 第二个输出部分写失败时，清理已完成的首个输出和当前半成品，旧版本保持可读。
TEST_F(CompactionTest, CleansFinishedAndPartialOutputsAfterWriteFailure) {
  ASSERT_TRUE(Install(0U, {{"a", "A", 1U}, {"b", "B", 2U}, {"c", "C", 3U}}).ok());
  const auto base = vs_->Current();
  const auto task = CompactionWorker::PickManualCompaction(*base, 0U);
  ASSERT_TRUE(task);
  const auto before = Names();
  fs_->InjectWriteError(SstableFileName(directory_, vs_->NextFileNumber() + 1U), 0U, 7U);
  CompactionResult result;
  EXPECT_TRUE(Run(*task, &result, 1U).IsIOError());
  EXPECT_TRUE(result.edit.added_files.empty());
  EXPECT_TRUE(result.edit.deleted_files.empty());
  EXPECT_TRUE(result.created_files.empty());
  EXPECT_EQ(Names(), before);
  EXPECT_EQ(vs_->Current(), base);
  ExpectGet(base, "a", LookupResult::kFound, "A");
  ExpectGet(base, "b", LookupResult::kFound, "B");
  ExpectGet(base, "c", LookupResult::kFound, "C");
}

// 首块输出完成后读取下一数据块失败，也必须删除输出且保留全部输入。
TEST_F(CompactionTest, CleansOutputsAfterIteratorReadFailure) {
  ASSERT_TRUE(Install(0U, {{"a", std::string(300U, 'a'), 1U},
      {"b", std::string(300U, 'b'), 2U}}).ok());
  const auto task = CompactionWorker::PickManualCompaction(*vs_->Current(), 0U);
  ASSERT_TRUE(task);
  const auto before = Names();
  fs_->InjectReadError(".sst", 1U);
  CompactionResult result;
  EXPECT_TRUE(Run(*task, &result, 1U).IsIOError());
  EXPECT_EQ(Names(), before);
  EXPECT_TRUE(result.edit.deleted_files.empty());
  fs_->ClearFaults();
  ExpectGet(vs_->Current(), "b", LookupResult::kFound, std::string(300U, 'b'));
}

// 刷盘同步失败后删除半成品，且不把未完成元数据交给调用方。
TEST_F(CompactionTest, CleansFailedFlushAndPreservesMetadata) {
  SkipListMemTable memtable;
  memtable.Put(1U, "key", "v");
  FileMetaData meta;
  meta.file_number = 99U;
  const auto before = Names();
  fs_->InjectSyncError(".sst");
  EXPECT_TRUE(CompactionWorker::FlushMemTableToL0(fs_, directory_, options_,
      memtable, vs_->NewFileNumber(), &meta).IsIOError());
  EXPECT_EQ(Names(), before);
  EXPECT_EQ(meta.file_number, 99U);
}

// 容量溢出时饱和；自动选择最高得分层，手动收齐整层且拒绝非法层号。
TEST_F(CompactionTest, SaturatesLimitsAndRejectsInvalidManualLevels) {
  options_.l1_max_bytes = std::numeric_limits<std::size_t>::max() / 2U + 1U;
  options_.level_size_multiplier = 2U;
  ASSERT_TRUE(Install(2U, {{"key", std::string(2000U, 'd'), 1U}}).ok());
  EXPECT_FALSE(CompactionWorker::PickCompaction(*vs_->Current(), options_));
  options_.l1_max_bytes = 1U;
  ASSERT_TRUE(Install(1U, {{"a", "A", 1U}}).ok());
  ASSERT_TRUE(Install(1U, {{"z", "Z", 1U}}).ok());
  const auto automatic = CompactionWorker::PickCompaction(*vs_->Current(), options_);
  ASSERT_TRUE(automatic);
  EXPECT_EQ(automatic->input_level, 2U);
  const auto manual = CompactionWorker::PickManualCompaction(*vs_->Current(), 1U);
  ASSERT_TRUE(manual);
  EXPECT_EQ(manual->input_level_files.size(), 2U);
  EXPECT_EQ(manual->output_level_files.size(), 1U);
  EXPECT_FALSE(manual->is_trivial_move);
  for (const auto level : {0U, 3U, std::numeric_limits<std::uint32_t>::max()}) {
    EXPECT_FALSE(CompactionWorker::PickManualCompaction(*vs_->Current(), level));
  }
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
