// 验证三级选项的默认值，以及 DbOptions 各字段的合法范围。
// 每次只改变与场景有关的配置，便于确认是哪条校验规则接受或拒绝了参数。
// 特别覆盖周期 WAL 同步的双触发器、单触发器与全部关闭边界。
#include "nexuskv/common/options.h"

#include <string_view>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {

// 统一要求非法参数返回 InvalidArgument，并在消息里指出相关字段，方便定位配置问题。
void ExpectInvalidOption(const DbOptions& options, std::string_view field) {
  const Status status = options.Validate();
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.code(), Status::Code::kInvalidArgument);
  EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
  EXPECT_NE(status.Message().find(field), std::string_view::npos)
      << status.ToString();
}

// 验证数据库选项的所有默认值，并确认整组默认配置通过校验。
TEST(OptionsTest, DbOptionsDefaultsAreValid) {
  const DbOptions options;
  EXPECT_TRUE(options.create_if_missing);
  EXPECT_FALSE(options.error_if_exists);
  EXPECT_EQ(options.memtable_max_bytes, 4U * 1024U * 1024U);
  EXPECT_EQ(options.block_size, 4U * 1024U);
  EXPECT_EQ(options.block_cache_bytes, 8U * 1024U * 1024U);
  EXPECT_EQ(options.block_cache_shards, 16U);
  EXPECT_EQ(options.bloom_bits_per_key, 10U);
  EXPECT_EQ(options.wal_sync_policy, WalSyncPolicy::kSyncEveryWrite);
  EXPECT_EQ(options.wal_flush_interval_ms, 100U);
  EXPECT_EQ(options.wal_flush_bytes_threshold, 1U * 1024U * 1024U);
  EXPECT_EQ(options.max_levels, 7U);
  EXPECT_EQ(options.l0_compaction_trigger, 4U);
  EXPECT_EQ(options.l1_max_bytes, 10U * 1024U * 1024U);
  EXPECT_EQ(options.level_size_multiplier, 10U);
  EXPECT_EQ(options.max_background_threads, 2U);
  EXPECT_EQ(options.max_background_queue_size, 64U);
  EXPECT_TRUE(options.Validate().ok());
}

// 验证单次读取默认启用校验与缓存填充，单次写入默认不额外要求同步。
TEST(OptionsTest, ReadAndWriteOptionsDefaults) {
  const ReadOptions read;
  EXPECT_TRUE(read.verify_checksums);
  EXPECT_TRUE(read.fill_cache);
  const WriteOptions write;
  EXPECT_FALSE(write.sync);
}

// 验证各字段最小合法值、关闭缓存与 Bloom 过滤器，以及逐次同步下关闭周期触发器。
TEST(OptionsTest, AcceptsMinimumValidValues) {
  DbOptions options;
  options.memtable_max_bytes = 1;
  options.block_size = 256;
  options.block_cache_bytes = 0;
  options.block_cache_shards = 1;
  options.bloom_bits_per_key = 0;
  options.wal_flush_interval_ms = 0;
  options.wal_flush_bytes_threshold = 0;
  options.max_levels = 2;
  options.l0_compaction_trigger = 1;
  options.l1_max_bytes = 1;
  options.level_size_multiplier = 2;
  options.max_background_threads = 1;
  options.max_background_queue_size = 1;
  EXPECT_TRUE(options.Validate().ok());
}

// 验证内存写入表容量为 0 时被拒绝，并指出对应字段。
TEST(OptionsTest, RejectsZeroMemtableSize) {
  DbOptions options;
  options.memtable_max_bytes = 0;
  ExpectInvalidOption(options, "memtable_max_bytes");
}

// 验证数据块大小为 255 或 0 时均低于 256 字节下限。
TEST(OptionsTest, RejectsBlockSizesBelowMinimum) {
  DbOptions options;
  options.block_size = 255;
  ExpectInvalidOption(options, "block_size");
  options.block_size = 0;
  ExpectInvalidOption(options, "block_size");
}

// 验证缓存分片数不能为 0。
TEST(OptionsTest, RejectsZeroCacheShards) {
  DbOptions options;
  options.block_cache_shards = 0;
  ExpectInvalidOption(options, "block_cache_shards");
}

// 验证每键 Bloom 位数的两个合法边界：0 和 64。
TEST(OptionsTest, AcceptsBloomFilterBoundaries) {
  DbOptions options;
  options.bloom_bits_per_key = 0;
  EXPECT_TRUE(options.Validate().ok());
  options.bloom_bits_per_key = 64;
  EXPECT_TRUE(options.Validate().ok());
}

// 验证每键 Bloom 位数为 65 时超出允许上限。
TEST(OptionsTest, RejectsExcessiveBloomBits) {
  DbOptions options;
  options.bloom_bits_per_key = 65;
  ExpectInvalidOption(options, "bloom_bits_per_key");
}

// 验证显式转换得到的未知 WAL 同步策略值会被拦截。
TEST(OptionsTest, RejectsUnknownWalSyncPolicy) {
  DbOptions options;
  options.wal_sync_policy = static_cast<WalSyncPolicy>(2);
  ExpectInvalidOption(options, "wal_sync_policy");
  options.wal_sync_policy = static_cast<WalSyncPolicy>(255);
  ExpectInvalidOption(options, "wal_sync_policy");
}

// 验证周期同步同时启用时间和字节触发器时配置合法。
TEST(OptionsTest, AcceptsPeriodicFlushWithBothTriggers) {
  DbOptions options;
  options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  EXPECT_TRUE(options.Validate().ok());
}

// 验证关闭时间触发器后，周期同步仍可只靠正的字节阈值触发。
TEST(OptionsTest, AcceptsPeriodicFlushWithOnlyByteThreshold) {
  DbOptions options;
  options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.wal_flush_interval_ms = 0;
  options.wal_flush_bytes_threshold = 1;
  EXPECT_TRUE(options.Validate().ok());
}

// 验证关闭字节触发器后，周期同步仍可只靠正的时间间隔触发。
TEST(OptionsTest, AcceptsPeriodicFlushWithOnlyInterval) {
  DbOptions options;
  options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.wal_flush_interval_ms = 1;
  options.wal_flush_bytes_threshold = 0;
  EXPECT_TRUE(options.Validate().ok());
}

// 验证周期同步的两个触发器同时关闭时被拒绝，消息包含两个字段名。
TEST(OptionsTest, RejectsPeriodicFlushWithoutEitherTrigger) {
  DbOptions options;
  options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.wal_flush_interval_ms = 0;
  options.wal_flush_bytes_threshold = 0;
  ExpectInvalidOption(options, "wal_flush_interval_ms");
  ExpectInvalidOption(options, "wal_flush_bytes_threshold");
}

// 验证逐次同步策略不依赖周期参数，时间和字节阈值同时为 0 也合法。
TEST(OptionsTest, SyncEveryWriteDoesNotRequirePeriodicTriggers) {
  DbOptions options;
  options.wal_sync_policy = WalSyncPolicy::kSyncEveryWrite;
  options.wal_flush_interval_ms = 0;
  options.wal_flush_bytes_threshold = 0;
  EXPECT_TRUE(options.Validate().ok());
}

// 验证总层数为 1 或 0 时均不满足至少两层的要求。
TEST(OptionsTest, RejectsTooFewLevels) {
  DbOptions options;
  options.max_levels = 1;
  ExpectInvalidOption(options, "max_levels");
  options.max_levels = 0;
  ExpectInvalidOption(options, "max_levels");
}

// 验证 L0 文件合并触发阈值不能为 0。
TEST(OptionsTest, RejectsZeroL0CompactionTrigger) {
  DbOptions options;
  options.l0_compaction_trigger = 0;
  ExpectInvalidOption(options, "l0_compaction_trigger");
}

// 验证 L1 容量基准不能为 0。
TEST(OptionsTest, RejectsZeroL1Size) {
  DbOptions options;
  options.l1_max_bytes = 0;
  ExpectInvalidOption(options, "l1_max_bytes");
}

// 验证层容量放大倍数为 1 或 0 时被拒绝。
TEST(OptionsTest, RejectsLevelMultiplierBelowMinimum) {
  DbOptions options;
  options.level_size_multiplier = 1;
  ExpectInvalidOption(options, "level_size_multiplier");
  options.level_size_multiplier = 0;
  ExpectInvalidOption(options, "level_size_multiplier");
}

// 验证后台线程数量上限不能为 0。
TEST(OptionsTest, RejectsZeroBackgroundThreads) {
  DbOptions options;
  options.max_background_threads = 0;
  ExpectInvalidOption(options, "max_background_threads");
}

// 验证后台任务队列容量不能为 0。
TEST(OptionsTest, RejectsZeroBackgroundQueueSize) {
  DbOptions options;
  options.max_background_queue_size = 0;
  ExpectInvalidOption(options, "max_background_queue_size");
}

}  // namespace
}  // namespace nexuskv
