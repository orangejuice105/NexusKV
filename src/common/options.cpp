// 实现数据库选项的合法性检查，在资源分配和后台任务启动前拦截无效配置。
// 逐项返回带字段名的 InvalidArgument，便于调用方直接定位配置错误。
// 周期 WAL 同步允许只保留一种触发方式，但时间和字节阈值不能同时关闭。
#include "nexuskv/common/options.h"

namespace nexuskv {

// const 表明校验只读选项；发现首个错误就返回，所有检查通过才返回 OK。
Status DbOptions::Validate() const {
  // 写入表必须有正容量，否则无法为内存写入提供有效的容量预算。
  if (memtable_max_bytes == 0) {
    return Status::InvalidArgument("memtable_max_bytes must be greater than 0");
  }
  // 将 256 字节作为本项目支持的数据块大小下限，过小的块在这里直接拒绝。
  if (block_size < 256) {
    return Status::InvalidArgument("block_size must be at least 256");
  }
  // 分片数必须能表示至少一个分片；缓存容量设为 0 也不改变这一配置约束。
  if (block_cache_shards == 0) {
    return Status::InvalidArgument("block_cache_shards must be greater than 0");
  }
  // 当前支持每键 0～64 位；0 是关闭过滤器的合法值，只需检查上限。
  if (bloom_bits_per_key > 64) {
    return Status::InvalidArgument("bloom_bits_per_key must be at most 64");
  }
  // enum class 仍可能通过显式转换得到未知值，因此用 default 拦截非法策略。
  switch (wal_sync_policy) {
    // 每次写入都会同步，无需周期触发器，两个周期参数都为 0 也合法。
    case WalSyncPolicy::kSyncEveryWrite:
      break;
    // 周期模式中，单个 0 表示关闭对应触发器；只按时间或只按字节触发都可用。
    // 两者同时为 0 就失去了触发同步的条件，因此这个边界组合必须拒绝。
    case WalSyncPolicy::kPeriodicFlush:
      if (wal_flush_interval_ms == 0 && wal_flush_bytes_threshold == 0) {
        return Status::InvalidArgument(
            "wal_flush_interval_ms and wal_flush_bytes_threshold cannot both "
            "be 0 for kPeriodicFlush");
      }
      break;
    default:
      return Status::InvalidArgument("wal_sync_policy is invalid");
  }
  // 分层结构至少需要 L0 和下一层，才能配置向下合并。
  if (max_levels < 2) {
    return Status::InvalidArgument("max_levels must be at least 2");
  }
  // 用正的文件数量表示 L0 合并阈值，避免零阈值让触发条件失去意义。
  if (l0_compaction_trigger == 0) {
    return Status::InvalidArgument("l0_compaction_trigger must be greater than 0");
  }
  // L1 是后续层容量的基准，基准为 0 无法形成有效的分层容量。
  if (l1_max_bytes == 0) {
    return Status::InvalidArgument("l1_max_bytes must be greater than 0");
  }
  // 倍数为 0 或 1 都无法让更深层变大，最小允许值为 2。
  if (level_size_multiplier < 2) {
    return Status::InvalidArgument("level_size_multiplier must be at least 2");
  }
  // 后台任务需要执行线程，也需要可容纳任务的队列，两项上限都须为正。
  if (max_background_threads == 0) {
    return Status::InvalidArgument("max_background_threads must be greater than 0");
  }
  if (max_background_queue_size == 0) {
    return Status::InvalidArgument(
        "max_background_queue_size must be greater than 0");
  }
  // 到达这里说明所有约束都满足；OK 状态本身不分配堆内存。
  return Status::OK();
}

}  // namespace nexuskv
