// 分层合并只生成版本变更；上层负责串行分配编号、提交 MANIFEST 和发布版本。
#ifndef NEXUSKV_STORAGE_COMPACTION_H_
#define NEXUSKV_STORAGE_COMPACTION_H_

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "nexuskv/common/file_system.h"
#include "nexuskv/common/options.h"
#include "nexuskv/storage/memtable.h"
#include "nexuskv/storage/version_set.h"

namespace nexuskv {

// 保存输入表的共享引用，在合并和提交期间保护原文件不被提前回收。
struct CompactionTask {
  // 只在相邻两层间合并；两组输入分别来自源层和目标层。
  std::uint32_t input_level = 0;
  std::uint32_t output_level = 1;
  std::vector<LiveTable> input_level_files;
  std::vector<LiveTable> output_level_files;
  // 仅自动选择的非 L0 单文件无重叠任务可以直接移动。
  bool is_trivial_move = false;
};

// 成功结果可以直接交给 LogAndApply；执行失败时清空结果及本次生成的文件。
struct CompactionResult {
  // 同一次提交删除全部输入并登记全部输出，不在工作器内部修改当前版本。
  VersionEdit edit;
  // 记录完整物理路径，供上层在版本提交失败时回收尚未发布的输出。
  std::vector<std::string> created_files;
  std::uint64_t input_entries = 0;             // 实际归并读取的全部条目数。
  std::uint64_t output_entries = 0;            // 最终写出的有效条目数，包含保留的墓碑。
  std::uint64_t dropped_obsolete_versions = 0; // 同用户键被最新记录覆盖的旧版本数。
  std::uint64_t dropped_tombstones = 0;        // 已确认更深层没有潜在旧值的墓碑数。
};

// 无内部线程与可变状态；上层协调同一数据库的刷盘、合并及版本提交。
class CompactionWorker {
 public:
  // L0 优先闭环扩展重叠范围，其余层选择容量得分最高的可下移层。
  static std::optional<CompactionTask> PickCompaction(
      const Version& version, const DbOptions& options);
  // 强制重写指定层的全部文件及下一层重叠文件，不使用直接移动。
  static std::optional<CompactionTask> PickManualCompaction(
      const Version& version, std::uint32_t level);

  // 每个用户键仅保留最新版本，上层须保证不再需要这些文件的历史快照。
  // base_version 须与选取任务时一致；编号回调必须返回全库唯一的新编号。
  // 直接移动不分配编号、不访问磁盘；物理归并校验数据且不填充块缓存。
  static Status RunCompaction(
      std::shared_ptr<FileSystem> fs, const std::string& db_dir,
      const DbOptions& options, const Version& base_version,
      const CompactionTask& task,
      const std::function<std::uint64_t()>& alloc_file_number,
      CompactionResult* result,
      std::uint64_t target_output_file_bytes = 2U * 1024U * 1024U);

  // 刷盘期间 memtable 须保持不变；保留其全部内部版本与墓碑。
  // 空表或非法参数不创建文件；失败不发布元数据，并清理本次半成品。
  static Status FlushMemTableToL0(
      std::shared_ptr<FileSystem> fs, const std::string& db_dir,
      const DbOptions& options, const SkipListMemTable& memtable,
      std::uint64_t file_number, FileMetaData* out_meta);
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_STORAGE_COMPACTION_H_
