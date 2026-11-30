// 定义数据库配置、单次读取配置和单次写入配置三个层次的选项。
// 参考 LevelDB 的拆分方式：库级选项描述长期资源策略，读写选项表达本次操作意图。
// 默认值集中放在字段声明处，非法组合由 DbOptions::Validate() 统一拦截。
#ifndef NEXUSKV_COMMON_OPTIONS_H_
#define NEXUSKV_COMMON_OPTIONS_H_

#include <cstddef>
#include <cstdint>
#include <memory>

#include "nexuskv/common/status.h"

namespace nexuskv {

class FileSystem;

// WAL 是预写日志，用于恢复尚未落入数据文件的写入；同步策略决定持久化时机。
enum class WalSyncPolicy : std::uint8_t {
  // 每次写入都同步日志，优先保证写入返回时的持久性。
  kSyncEveryWrite = 0,
  // 按时间或累计字节数触发同步，以减少同步次数；最近一批写入可能尚未持久化。
  kPeriodicFlush = 1,
};

// 库级资源上限与后台工作策略通常在打开数据库时确定，避免每次读写重复传递。
struct DbOptions {
  // 库不存在时是否自动创建。
  bool create_if_missing = true;
  // 库已存在时是否报错，可用于只允许首次创建的场景。
  bool error_if_exists = false;
  // 内存写入表的容量上限（字节），用于决定何时转入刷盘流程。
  std::size_t memtable_max_bytes = 4U * 1024U * 1024U;
  // 数据文件中数据块的目标大小（字节），影响读取粒度。
  std::size_t block_size = 4U * 1024U;
  // 数据块缓存总容量（字节）；0 表示关闭缓存。
  std::size_t block_cache_bytes = 8U * 1024U * 1024U;
  // 缓存分片数，用于分散并发访问的锁竞争；必须大于 0。
  std::size_t block_cache_shards = 16;
  // Bloom 过滤器为每个键分配的位数；0 表示关闭，更多位通常减少误判。
  std::size_t bloom_bits_per_key = 10;
  // 数据库的默认 WAL 同步策略，控制持久性与同步开销的取舍。
  WalSyncPolicy wal_sync_policy = WalSyncPolicy::kSyncEveryWrite;
  // 周期同步的时间触发间隔（毫秒）；0 表示关闭这一触发条件。
  std::uint64_t wal_flush_interval_ms = 100;
  // 周期同步的累计日志字节阈值；0 表示关闭这一触发条件。
  std::size_t wal_flush_bytes_threshold = 1U * 1024U * 1024U;
  // LSM 的总层数（包含 L0）；至少保留 L0 和 L1 两层。
  std::size_t max_levels = 7;
  // L0 文件数量达到该阈值时触发合并，控制 L0 文件堆积。
  std::size_t l0_compaction_trigger = 4;
  // L1 层的容量基准（字节），作为后续层容量计算的起点。
  std::size_t l1_max_bytes = 10U * 1024U * 1024U;
  // 相邻更深层的容量放大倍数，须至少为 2，使层容量逐级增长。
  std::size_t level_size_multiplier = 10;
  // 执行刷盘、合并等后台任务的线程数量上限。
  std::size_t max_background_threads = 2;
  // 等待执行的后台任务数量上限，限制队列积压。
  std::size_t max_background_queue_size = 64;

  // 默认 nullptr 时引擎自动使用 PosixFileSystem；单测与故障测试可注入 FaultInjectionFs。
  std::shared_ptr<FileSystem> file_system = nullptr;

  // 只检查参数并返回第一个错误，不修改配置；调用方可用 Status 了解具体字段。
  Status Validate() const;
};

// 单次读取可以独立选择校验与缓存行为，无需改变整个数据库的配置。
struct ReadOptions {
  // 读取数据时是否验证校验和，用于发现存储内容损坏。
  bool verify_checksums = true;
  // 是否把本次读到的数据填入块缓存；大范围扫描可设为 false，
  // 避免大量只读一次的数据挤走常用热点块，也就是防止扫描冲刷缓存。
  bool fill_cache = true;
};

// 单次写入的持久化要求与库级策略分开，便于关键操作单独要求同步。
struct WriteOptions {
  // true 表示本次写入要求 WAL 同步持久化；false 沿用数据库的 WAL 同步策略。
  bool sync = false;
};

}  // namespace nexuskv

#endif  // NEXUSKV_COMMON_OPTIONS_H_
