// 实现相邻层的多路归并，并把文件发布与旧文件删除交给版本管理器。
#include "nexuskv/storage/compaction.h"

#include <algorithm>
#include <cstddef>
#include <limits>
#include <queue>
#include <string_view>
#include <utility>

namespace nexuskv {
namespace {

constexpr std::uint64_t kMaxBytes = std::numeric_limits<std::uint64_t>::max();

// 容量和输出估算均使用饱和运算，避免回绕成小阈值后错误触发合并。
std::uint64_t SaturatingAdd(std::uint64_t a, std::uint64_t b) {
  return b > kMaxBytes - a ? kMaxBytes : a + b;
}

// 按用户键比较闭区间，端点相等也属于重叠，内部序号不参与范围判断。
bool Overlaps(const LiveTable& table, std::string_view smallest,
              std::string_view largest) {
  return table.meta.smallest_key.user_key() <= largest &&
         table.meta.largest_key.user_key() >= smallest;
}

// 将已选文件纳入总范围；上下界由首个文件初始化，所以空用户键也能正确扩展。
void ExtendRange(const LiveTable& table, std::string* smallest,
                 std::string* largest) {
  *smallest = std::min(*smallest, table.meta.smallest_key.user_key());
  *largest = std::max(*largest, table.meta.largest_key.user_key());
}

// 复制所有重叠文件的共享引用，保持版本原来的文件顺序。
std::vector<LiveTable> CollectOverlaps(const Version& version, std::size_t level,
                                     std::string_view smallest,
                                     std::string_view largest) {
  std::vector<LiveTable> files;
  for (const auto& table : version.FilesAtLevel(level)) {
    if (Overlaps(table, smallest, largest)) files.push_back(table);
  }
  return files;
}

// 更深层均严格按用户键范围排序；二分定位第一个最大键不小于目标的表。
bool ExistsInDeeperLevels(const Version& version, std::uint32_t output_level,
                          std::string_view user_key) {
  for (std::size_t level = static_cast<std::size_t>(output_level) + 1U;
       level < version.NumLevels(); ++level) {
    const auto& files = version.FilesAtLevel(level);
    const auto found = std::lower_bound(
        files.begin(), files.end(), user_key,
        [](const LiveTable& table, std::string_view key) {
          return table.meta.largest_key.user_key() < key;
        });
    if (found != files.end() && found->meta.smallest_key.user_key() <= user_key) {
      return true;
    }
  }
  return false;
}

// 将构建器完成后的物理大小和完整内部键边界转换成版本管理器元数据。
FileMetaData MakeMetadata(std::uint64_t number, std::uint32_t level,
                          const SstableMetadata& built) {
  return {number, level, built.file_size, built.smallest_key, built.largest_key};
}

// 拒绝耗尽或冲突的编号，避免创建输出时意外截断已有 SSTable。
// path 仅在确认原文件不存在后赋值，调用方可安全清理创建失败的半成品。
Status OpenOutputFile(FileSystem& fs, const std::string& db_dir,
                      std::uint64_t number, std::string* path,
                      std::unique_ptr<WritableFile>* file) {
  if (number < 2U || number == kMaxBytes) {
    return Status::InvalidArgument("输出 SSTable 编号非法或已耗尽");
  }
  const std::string candidate = SstableFileName(db_dir, number);
  bool exists = false;
  Status status = fs.FileExists(candidate, &exists);
  if (!status.ok()) return status;
  if (exists) return Status::InvalidArgument("输出 SSTable 编号已存在", candidate);
  *path = candidate;
  return fs.NewWritableFile(*path, file);
}

// 堆只借用迭代器；弹出后才推进，保证堆中其余元素的排序键始终稳定。
struct HeapEntry {
  SstableReader::Iterator* iter;
  std::size_t source;
};

struct HeapGreater {
  bool operator()(const HeapEntry& a, const HeapEntry& b) const {
    const int order = InternalKeyComparator::CompareEncoded(
        a.iter->encoded_key(), b.iter->encoded_key());
    // 相同内部键按输入顺序打破平局，使跨文件完全重复的记录处理稳定。
    return order != 0 ? order > 0 : a.source > b.source;
  }
};

}  // 匿名命名空间

std::optional<CompactionTask> CompactionWorker::PickCompaction(
    const Version& version, const DbOptions& options) {
  if (version.NumLevels() < 2U || !options.Validate().ok()) return std::nullopt;
  const auto& l0 = version.FilesAtLevel(0U);
  if (l0.size() >= options.l0_compaction_trigger) {
    std::string smallest = l0.back().meta.smallest_key.user_key();
    std::string largest = l0.back().meta.largest_key.user_key();
    std::vector<bool> selected(l0.size(), false);
    selected.back() = true;
    // 范围扩张可能让本轮已跳过的文件重新重叠，必须反复扫描直到收敛。
    bool changed = true;
    while (changed) {
      changed = false;
      for (std::size_t i = 0; i < l0.size(); ++i) {
        if (!selected[i] && Overlaps(l0[i], smallest, largest)) {
          selected[i] = true;
          ExtendRange(l0[i], &smallest, &largest);
          changed = true;
        }
      }
    }
    CompactionTask task;
    // 保留 L0 原来的新文件优先次序，完全相同的内部键优先采用新文件记录。
    for (std::size_t i = 0; i < l0.size(); ++i) {
      if (selected[i]) task.input_level_files.push_back(l0[i]);
    }
    task.output_level_files = CollectOverlaps(version, 1U, smallest, largest);
    return task;
  }

  std::optional<std::uint32_t> best_level;
  double best_score = 0.0;
  std::uint64_t limit = static_cast<std::uint64_t>(options.l1_max_bytes);
  const auto multiplier = static_cast<std::uint64_t>(options.level_size_multiplier);
  for (std::size_t level = 1U; level + 1U < version.NumLevels(); ++level) {
    const double score = static_cast<double>(version.LevelBytes(level)) /
                         static_cast<double>(limit);
    if (score >= 1.0 && (!best_level || score > best_score)) {
      best_level = static_cast<std::uint32_t>(level);
      best_score = score;
    }
    limit = limit > kMaxBytes / multiplier ? kMaxBytes : limit * multiplier;
  }
  if (!best_level) return std::nullopt;
  CompactionTask task;
  task.input_level = *best_level;
  task.output_level = *best_level + 1U;
  task.input_level_files.push_back(version.FilesAtLevel(*best_level).front());
  const auto& meta = task.input_level_files.front().meta;
  task.output_level_files = CollectOverlaps(
      version, task.output_level, meta.smallest_key.user_key(),
      meta.largest_key.user_key());
  task.is_trivial_move = task.output_level_files.empty();
  return task;
}

std::optional<CompactionTask> CompactionWorker::PickManualCompaction(
    const Version& version, std::uint32_t level) {
  // 先判断范围再相加，UINT32_MAX 等非法层号不会回绕到 L0。
  if (version.NumLevels() < 2U || level >= version.NumLevels() - 1U ||
      version.FileCountAtLevel(level) == 0U) return std::nullopt;
  CompactionTask task;
  task.input_level = level;
  task.output_level = level + 1U;
  task.input_level_files = version.FilesAtLevel(level);
  std::string smallest = task.input_level_files.front().meta.smallest_key.user_key();
  std::string largest = task.input_level_files.front().meta.largest_key.user_key();
  for (const auto& table : task.input_level_files) {
    ExtendRange(table, &smallest, &largest);
  }
  task.output_level_files = CollectOverlaps(version, task.output_level, smallest, largest);
  return task;
}

Status CompactionWorker::RunCompaction(
    std::shared_ptr<FileSystem> fs, const std::string& db_dir,
    const DbOptions& options, const Version& base_version,
    const CompactionTask& task,
    const std::function<std::uint64_t()>& alloc_file_number,
    CompactionResult* result, std::uint64_t target_output_file_bytes) {
  if (result == nullptr) return Status::InvalidArgument("合并结果指针为空");
  *result = CompactionResult{};
  if (base_version.NumLevels() < 2U ||
      task.input_level >= base_version.NumLevels() - 1U ||
      task.output_level != task.input_level + 1U || task.input_level_files.empty()) {
    return Status::InvalidArgument("合并层号非法或输入文件为空");
  }
  if (task.is_trivial_move && task.input_level > 0U &&
      task.input_level_files.size() == 1U && task.output_level_files.empty()) {
    const auto& meta = task.input_level_files.front().meta;
    result->edit.deleted_files.emplace_back(task.input_level, meta.file_number);
    FileMetaData moved = meta;
    moved.level = task.output_level;
    result->edit.added_files.push_back(std::move(moved));
    return Status::OK();
  }
  if (!fs || !alloc_file_number || target_output_file_bytes == 0U) {
    return Status::InvalidArgument("合并文件系统、编号回调或输出大小非法");
  }
  Status status = options.Validate();
  if (!status.ok()) return status;

  std::unique_ptr<SstableBuilder> builder;
  std::string current_path;
  std::uint64_t current_number = 0;
  std::uint64_t estimated_bytes = 0;
  // 先关闭当前句柄，再删除半成品和已完成输出；原输入始终不做任何修改。
  const auto fail = [&](const Status& error) {
    if (builder) builder->Abandon();
    builder.reset();
    if (!current_path.empty()) (void)fs->RemoveFile(current_path);
    for (const auto& path : result->created_files) (void)fs->RemoveFile(path);
    *result = CompactionResult{};
    return error;
  };
  const auto finish_output = [&]() -> Status {
    if (!builder) return Status::OK();
    SstableMetadata built;
    Status finished = builder->Finish(&built);
    if (!finished.ok()) return finished;
    result->edit.added_files.push_back(MakeMetadata(current_number, task.output_level, built));
    result->created_files.push_back(current_path);
    builder.reset();
    current_path.clear();
    estimated_bytes = 0;
    return Status::OK();
  };

  ReadOptions read_opts;
  read_opts.fill_cache = false;
  read_opts.verify_checksums = true;
  std::vector<std::unique_ptr<SstableReader::Iterator>> iterators;
  std::priority_queue<HeapEntry, std::vector<HeapEntry>, HeapGreater> heap;
  for (const auto* files : {&task.input_level_files, &task.output_level_files}) {
    for (const auto& table : *files) {
      if (!table.reader) return fail(Status::InvalidArgument("合并输入缺少读取器"));
      auto iter = table.reader->NewIterator(read_opts);
      iter->SeekToFirst();
      if (!iter->status().ok()) return fail(iter->status());
      if (iter->Valid()) heap.push({iter.get(), iterators.size()});
      iterators.push_back(std::move(iter));
    }
  }

  bool has_last_user_key = false;
  std::string last_user_key;
  const SstableBuildOptions build_opts{options.block_size, options.bloom_bits_per_key};
  while (!heap.empty()) {
    const HeapEntry entry = heap.top();
    heap.pop();
    auto* iter = entry.iter;
    const InternalKey& key = iter->key();
    ++result->input_entries;
    if (has_last_user_key && key.user_key() == last_user_key) {
      ++result->dropped_obsolete_versions;
    } else {
      // 即使最新记录是被回收的墓碑，也要记住用户键，防止输出其旧值。
      has_last_user_key = true;
      last_user_key = key.user_key();
      if (key.type() == ValueType::kDelete &&
          !ExistsInDeeperLevels(base_version, task.output_level, key.user_key())) {
        ++result->dropped_tombstones;
      } else {
        if (!builder) {
          current_number = alloc_file_number();
          std::unique_ptr<WritableFile> file;
          status = OpenOutputFile(*fs, db_dir, current_number, &current_path, &file);
          if (!status.ok()) return fail(status);
          builder = std::make_unique<SstableBuilder>(std::move(file), build_opts);
        }
        status = builder->Add(key, iter->value());
        if (!status.ok()) return fail(status);
        ++result->output_entries;
        // 估算完整内部键、值、两项长度和条目偏移；块索引及过滤器由 Finish 补齐。
        estimated_bytes = SaturatingAdd(estimated_bytes,
                                        static_cast<std::uint64_t>(iter->encoded_key().size()));
        estimated_bytes = SaturatingAdd(estimated_bytes,
                                        static_cast<std::uint64_t>(iter->value().size()));
        estimated_bytes = SaturatingAdd(estimated_bytes, 12U);
        // 每个用户键只输出一次，所以切分后的相邻表用户键范围严格不重叠。
        if (estimated_bytes >= target_output_file_bytes) {
          status = finish_output();
          if (!status.ok()) return fail(status);
        }
      }
    }
    iter->Next();
    if (!iter->status().ok()) return fail(iter->status());
    if (iter->Valid()) heap.push(entry);
  }
  status = finish_output();
  if (!status.ok()) return fail(status);
  for (const auto* files : {&task.input_level_files, &task.output_level_files}) {
    const std::uint32_t level = files == &task.input_level_files
                                    ? task.input_level : task.output_level;
    for (const auto& table : *files) {
      result->edit.deleted_files.emplace_back(level, table.meta.file_number);
    }
  }
  return Status::OK();
}

Status CompactionWorker::FlushMemTableToL0(
    std::shared_ptr<FileSystem> fs, const std::string& db_dir,
    const DbOptions& options, const SkipListMemTable& memtable,
    std::uint64_t file_number, FileMetaData* out_meta) {
  if (!fs || out_meta == nullptr || memtable.Empty()) {
    return Status::InvalidArgument("刷盘文件系统、元数据指针为空或内存表为空");
  }
  Status status = options.Validate();
  if (!status.ok()) return status;
  std::string path;
  std::unique_ptr<WritableFile> file;
  status = OpenOutputFile(*fs, db_dir, file_number, &path, &file);
  if (!status.ok()) {
    file.reset();
    if (!path.empty()) (void)fs->RemoveFile(path);
    return status;
  }
  SstableBuilder builder(std::move(file),
                         {options.block_size, options.bloom_bits_per_key});
  SkipListMemTable::Iterator iter(&memtable);
  for (iter.SeekToFirst(); iter.Valid(); iter.Next()) {
    status = builder.Add(iter.key(), iter.value());
    if (!status.ok()) break;
  }
  SstableMetadata built;
  if (status.ok()) status = builder.Finish(&built);
  if (!status.ok()) {
    builder.Abandon();
    (void)fs->RemoveFile(path);
    return status;
  }
  // Finish 已同步并关闭文件，只有此时才向调用方发布完整元数据。
  *out_meta = MakeMetadata(file_number, 0U, built);
  return Status::OK();
}

}  // 命名空间 nexuskv
