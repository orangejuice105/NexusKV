// 采用 LevelDB 的不可变 Version 思路，磁盘格式使用完整快照而非增量日志。
#include "nexuskv/storage/version_set.h"

#include <algorithm>
#include <atomic>
#include <limits>
#include <unordered_set>
#include <utility>

#include "nexuskv/common/crc32.h"

namespace nexuskv {
namespace {

// 固定八字节魔数与独立格式版本；所有整数逐字节编码为小端，避免结构体填充。
constexpr std::string_view kManifestMagic = "NXKVMAN1";
constexpr std::uint32_t kManifestVersion = 1;
constexpr std::size_t kManifestHeaderSize = 44;
constexpr std::size_t kMinimumFileMetaSize = 44;
constexpr std::uint64_t kMaxFileNumber =
    std::numeric_limits<std::uint64_t>::max();
constexpr std::uint32_t kMaxFixed32 =
    std::numeric_limits<std::uint32_t>::max();

std::string JoinPath(const std::string& dir, std::string_view name) {
  return dir + (dir.empty() || dir.back() == '/' ? "" : "/") + std::string(name);
}

std::string NumberedName(const std::string& dir, std::uint64_t number,
                         std::string_view suffix) {
  std::string digits = std::to_string(number);
  if (digits.size() < 6U) digits.insert(0U, 6U - digits.size(), '0');
  return JoinPath(dir, digits + std::string(suffix));
}

// 调用方仅传入 uint32_t/uint64_t；不依赖主机字节序或未对齐内存访问。
template <typename Integer>
void PutFixed(std::string* dst, Integer value) {
  for (std::size_t i = 0; i < sizeof(Integer); ++i) {
    dst->push_back(static_cast<char>(value & 0xffU));
    value >>= 8U;
  }
}

template <typename Integer>
bool TakeFixed(std::string_view* input, Integer* value) {
  if (input->size() < sizeof(Integer)) return false;
  *value = 0;
  for (std::size_t i = 0; i < sizeof(Integer); ++i) {
    *value |= static_cast<Integer>(static_cast<unsigned char>((*input)[i]))
              << (8U * i);
  }
  input->remove_prefix(sizeof(Integer));
  return true;
}

// 内部键以前置 uint32 长度保存，显式长度允许用户键包含零字节。
void PutKey(std::string* dst, const InternalKey& key) {
  const std::string encoded = key.Encode();
  PutFixed(dst, static_cast<std::uint32_t>(encoded.size()));
  dst->append(encoded);
}

bool TakeKey(std::string_view* input, InternalKey* key) {
  std::uint32_t size = 0;
  if (!TakeFixed(input, &size) || size > input->size()) return false;
  const Status status = InternalKey::Decode(input->substr(0U, size), key);
  if (!status.ok()) return false;
  input->remove_prefix(size);
  return true;
}

bool ValidKey(const InternalKey& key) {
  return key.seq_no() <= kMaxSequenceNumber &&
         (key.type() == ValueType::kPut || key.type() == ValueType::kDelete) &&
         key.user_key().size() <= static_cast<std::size_t>(kMaxFixed32) - 8U;
}

// 跨层移动只改变 level，其他元数据必须完全相同，才能复用原有读取器与删除器。
bool SameFile(const FileMetaData& a, const FileMetaData& b) {
  return a.file_number == b.file_number && a.file_size == b.file_size &&
         InternalKeyComparator::Compare(a.smallest_key, b.smallest_key) == 0 &&
         InternalKeyComparator::Compare(a.largest_key, b.largest_key) == 0;
}

Status ReadContents(FileSystem* fs, const std::string& path, std::string* out) {
  std::unique_ptr<SequentialFile> file;
  Status status = fs->NewSequentialFile(path, &file);
  if (!status.ok()) return status;
  out->clear();
  for (;;) {
    std::string part;
    status = file->Read(64U * 1024U, &part);
    if (!status.ok()) return status;
    if (part.empty()) return Status::OK();
    out->append(part);
  }
}

}  // 匿名命名空间

// 真正的文件句柄由删除器独占；LiveTable::reader 是共享此控制块的别名指针。
// 因此即使调用方单独复制 reader，也必须等该引用释放后才可能物理删除文件。
class FileDeleter {
 public:
  FileDeleter(std::shared_ptr<FileSystem> fs, std::string path,
              std::unique_ptr<SstableReader> reader)
      : fs_(std::move(fs)), path_(std::move(path)), reader_(std::move(reader)) {}
  ~FileDeleter() {
    reader_.reset();
    // 析构不能向调用方返回 Status；失败只会留下可在后续目录清理中处理的孤儿文件。
    if (obsolete_.load(std::memory_order_relaxed)) (void)fs_->RemoveFile(path_);
  }
  SstableReader* reader() const noexcept { return reader_.get(); }
  void MarkObsolete() noexcept {
    obsolete_.store(true, std::memory_order_relaxed);
  }

 private:
  std::shared_ptr<FileSystem> fs_;
  std::string path_;
  std::unique_ptr<SstableReader> reader_;
  std::atomic<bool> obsolete_{false};
};

std::string WalFileName(const std::string& db_dir, std::uint64_t file_number) {
  return NumberedName(db_dir, file_number, ".wal");
}
std::string SstableFileName(const std::string& db_dir, std::uint64_t file_number) {
  return NumberedName(db_dir, file_number, ".sst");
}
std::string ManifestFileName(const std::string& db_dir) {
  return JoinPath(db_dir, "MANIFEST");
}
std::string ManifestTempFileName(const std::string& db_dir) {
  return JoinPath(db_dir, "MANIFEST.tmp");
}

bool ParseNumberedFileName(std::string_view filename, std::string_view suffix,
                           std::uint64_t* number) noexcept {
  if (number == nullptr || suffix.empty() || filename.size() <= suffix.size() ||
      filename.substr(filename.size() - suffix.size()) != suffix) return false;
  const std::string_view digits = filename.substr(0U, filename.size() - suffix.size());
  std::uint64_t parsed = 0;
  for (const char digit : digits) {
    if (digit < '0' || digit > '9') return false;
    const auto value = static_cast<std::uint64_t>(digit - '0');
    if (parsed > (kMaxFileNumber - value) / 10U) return false;
    parsed = parsed * 10U + value;
  }
  *number = parsed;
  return true;
}

Version::Version(std::size_t max_levels)
    : levels_(max_levels), level_bytes_(max_levels, 0U) {}
std::size_t Version::NumLevels() const noexcept { return levels_.size(); }
const std::vector<LiveTable>& Version::FilesAtLevel(std::size_t level) const {
  return levels_.at(level);
}
std::uint64_t Version::LevelBytes(std::size_t level) const noexcept {
  return level < level_bytes_.size() ? level_bytes_[level] : 0U;
}
std::size_t Version::FileCountAtLevel(std::size_t level) const noexcept {
  return level < levels_.size() ? levels_[level].size() : 0U;
}

Status Version::Get(const ReadOptions& options, std::string_view user_key,
                    std::uint64_t snapshot_seq, LookupResult* result,
                    std::string* value) const {
  if (result == nullptr) return Status::InvalidArgument("版本查询结果指针为空");
  *result = LookupResult::kNotPresent;
  // L0 允许重叠，必须按最新文件优先逐个查找；不可见的新版本不能遮蔽历史版本。
  for (const auto& table : levels_[0]) {
    if (user_key < table.meta.smallest_key.user_key() ||
        user_key > table.meta.largest_key.user_key()) continue;
    const Status status = table.reader->Get(options, user_key, snapshot_seq, result, value);
    if (!status.ok() || *result != LookupResult::kNotPresent) return status;
  }
  // 用户键范围严格互不重叠，所以每一层至多需要访问一个 SSTable。
  for (std::size_t level = 1; level < levels_.size(); ++level) {
    const auto& files = levels_[level];
    const auto found = std::lower_bound(
        files.begin(), files.end(), user_key,
        [](const LiveTable& table, std::string_view key) {
          return table.meta.largest_key.user_key() < key;
        });
    if (found == files.end() || found->meta.smallest_key.user_key() > user_key) continue;
    const Status status = found->reader->Get(options, user_key, snapshot_seq, result, value);
    if (!status.ok() || *result != LookupResult::kNotPresent) return status;
  }
  return Status::OK();
}

VersionSet::VersionSet(std::shared_ptr<FileSystem> fs, std::string db_dir,
                       std::shared_ptr<ShardedLruCache> block_cache)
    : fs_(std::move(fs)), db_dir_(std::move(db_dir)),
      block_cache_(std::move(block_cache)) {}

Status VersionSet::ValidateVersion(Version* version, std::uint64_t next_file_number,
                                   std::uint64_t log_number,
                                   std::uint64_t last_sequence) const {
  if (next_file_number < 2U || log_number == 0U || log_number >= next_file_number ||
      last_sequence > kMaxSequenceNumber) {
    return Status::InvalidArgument("版本文件编号或序号水位非法");
  }
  std::unordered_set<std::uint64_t> numbers;
  std::uint64_t count = 0;
  for (std::size_t level = 0; level < version->levels_.size(); ++level) {
    auto& files = version->levels_[level];
    std::uint64_t bytes = 0;
    for (const auto& table : files) {
      const auto& meta = table.meta;
      if (meta.level != level || meta.file_number < 2U ||
          meta.file_number >= next_file_number || meta.file_number == log_number ||
          meta.file_size == 0U || !numbers.insert(meta.file_number).second ||
          !ValidKey(meta.smallest_key) || !ValidKey(meta.largest_key) ||
          InternalKeyComparator::Compare(meta.smallest_key, meta.largest_key) > 0) {
        return Status::InvalidArgument("SSTable 层号、编号、大小或键边界非法");
      }
      if (meta.file_size > kMaxFileNumber - bytes) {
        return Status::InvalidArgument("层文件总字节数溢出");
      }
      bytes += meta.file_size;
      if (++count > kMaxFixed32) return Status::InvalidArgument("MANIFEST 文件数溢出");
    }
    std::sort(files.begin(), files.end(), [level](const LiveTable& a, const LiveTable& b) {
      return level == 0U ? a.meta.file_number > b.meta.file_number
                        : InternalKeyComparator::Compare(a.meta.smallest_key,
                                                         b.meta.smallest_key) < 0;
    });
    if (level != 0U) {
      for (std::size_t i = 1; i < files.size(); ++i) {
        if (files[i - 1U].meta.largest_key.user_key() >= files[i].meta.smallest_key.user_key()) {
          return Status::InvalidArgument("L1 及更深层的用户键范围重叠");
        }
      }
    }
    version->level_bytes_[level] = bytes;
  }
  return Status::OK();
}

Status VersionSet::OpenTable(LiveTable* table) const {
  const std::string path = SstableFileName(db_dir_, table->meta.file_number);
  std::unique_ptr<SstableReader> reader;
  Status status = SstableReader::Open(fs_, path, &reader, true, block_cache_);
  if (!status.ok()) return status;
  if (reader->FileSize() != table->meta.file_size) {
    return Status::Corruption("SSTable 实际大小与 MANIFEST 元数据不符", path);
  }
  table->deleter_ = std::make_shared<FileDeleter>(fs_, path, std::move(reader));
  table->reader = std::shared_ptr<SstableReader>(table->deleter_, table->deleter_->reader());
  return Status::OK();
}

Status VersionSet::ReadManifest(std::size_t max_levels,
                                std::shared_ptr<Version>* version) {
  std::string contents;
  Status status = ReadContents(fs_.get(), ManifestFileName(db_dir_), &contents);
  if (!status.ok()) return status;
  if (contents.size() < kManifestHeaderSize + 4U ||
      std::string_view(contents).substr(0U, 8U) != kManifestMagic) {
    return Status::Corruption("MANIFEST 截断或魔数错误");
  }
  // 校验值覆盖魔数、头部和全部文件元数据，自身四字节不参与 CRC。
  std::string_view payload(contents.data(), contents.size() - 4U);
  std::string_view checksum(contents.data() + payload.size(), 4U);
  std::uint32_t expected_crc = 0;
  (void)TakeFixed(&checksum, &expected_crc);
  if (expected_crc != crc32::Mask(crc32::Value(payload))) {
    return Status::Corruption("MANIFEST CRC32C 校验失败");
  }
  payload.remove_prefix(8U);
  std::uint32_t format = 0, levels = 0, count = 0;
  std::uint64_t next = 0, log = 0, sequence = 0;
  if (!TakeFixed(&payload, &format) || format != kManifestVersion ||
      !TakeFixed(&payload, &next) || !TakeFixed(&payload, &log) ||
      !TakeFixed(&payload, &sequence) || !TakeFixed(&payload, &levels) ||
      !TakeFixed(&payload, &count) || levels < 2U ||
      count > payload.size() / kMinimumFileMetaSize) {
    return Status::Corruption("MANIFEST 格式版本、层数或文件计数非法");
  }
  if (levels != max_levels) {
    return Status::InvalidArgument("max_levels 与已有 MANIFEST 不一致");
  }
  std::shared_ptr<Version> recovered(new Version(max_levels));
  for (std::uint32_t i = 0; i < count; ++i) {
    LiveTable table;
    auto& meta = table.meta;
    if (!TakeFixed(&payload, &meta.level) || !TakeFixed(&payload, &meta.file_number) ||
        !TakeFixed(&payload, &meta.file_size) || !TakeKey(&payload, &meta.smallest_key) ||
        !TakeKey(&payload, &meta.largest_key) || meta.level >= levels) {
      return Status::Corruption("MANIFEST 文件元数据截断或层号非法");
    }
    recovered->levels_[meta.level].push_back(std::move(table));
  }
  if (!payload.empty()) return Status::Corruption("MANIFEST 存在多余尾部数据");
  status = ValidateVersion(recovered.get(), next, log, sequence);
  if (!status.ok()) return Status::Corruption("MANIFEST 元数据非法", status.Message());
  for (auto& files : recovered->levels_) {
    for (auto& table : files) {
      status = OpenTable(&table);
      if (!status.ok()) return status;
    }
  }
  next_file_number_ = next;
  log_number_ = log;
  last_sequence_ = sequence;
  *version = std::move(recovered);
  return Status::OK();
}

Status VersionSet::WriteManifest(const Version& version,
                                 std::uint64_t next_file_number,
                                 std::uint64_t log_number,
                                 std::uint64_t last_sequence, bool* renamed) const {
  *renamed = false;
  // Open 校验层数；LogAndApply 还经 ValidateVersion 保证计数、键长与水位均能编码。
  std::uint64_t count = 0;
  for (const auto& files : version.levels_) count += files.size();
  std::string contents(kManifestMagic);
  PutFixed(&contents, kManifestVersion);
  PutFixed(&contents, next_file_number);
  PutFixed(&contents, log_number);
  PutFixed(&contents, last_sequence);
  PutFixed(&contents, static_cast<std::uint32_t>(version.NumLevels()));
  PutFixed(&contents, static_cast<std::uint32_t>(count));
  // 单文件布局：层号(4) + 编号(8) + 大小(8) + 最小键长度/内容 + 最大键长度/内容。
  for (const auto& files : version.levels_) {
    for (const auto& table : files) {
      PutFixed(&contents, table.meta.level);
      PutFixed(&contents, table.meta.file_number);
      PutFixed(&contents, table.meta.file_size);
      PutKey(&contents, table.meta.smallest_key);
      PutKey(&contents, table.meta.largest_key);
    }
  }
  PutFixed(&contents, crc32::Mask(crc32::Value(contents)));
  const std::string temp = ManifestTempFileName(db_dir_);
  std::unique_ptr<WritableFile> file;
  Status status = fs_->NewWritableFile(temp, &file);
  if (status.ok()) {
    status = file->Append(contents);
    if (status.ok()) status = file->Sync();
    // 包括错误路径也先关闭句柄，随后才能跨平台安全移除临时文件。
    const Status close_status = file->Close();
    if (status.ok()) status = close_status;
    file.reset();
  }
  if (status.ok()) {
    status = fs_->RenameFile(temp, ManifestFileName(db_dir_));
    if (status.ok()) {
      *renamed = true;
      status = fs_->SyncDir(db_dir_);
    }
  }
  if (!status.ok()) {
    // 保留最早的真实失败；清理失败最多留下临时文件，恢复成功后会再次清理。
    (void)fs_->RemoveFile(temp);
  }
  return status;
}

Status VersionSet::Open(std::shared_ptr<FileSystem> fs, const std::string& db_dir,
                        const DbOptions& options,
                        std::shared_ptr<ShardedLruCache> block_cache,
                        std::unique_ptr<VersionSet>* out) {
  if (out == nullptr) return Status::InvalidArgument("VersionSet 输出指针为空");
  out->reset();
  if (!fs || db_dir.empty() || db_dir.find('\0') != std::string::npos) {
    return Status::InvalidArgument("VersionSet 文件系统或数据库目录非法");
  }
  Status status = options.Validate();
  if (!status.ok()) return status;
  if (options.max_levels > kMaxFixed32) {
    return Status::InvalidArgument("max_levels 超出 MANIFEST 编码范围");
  }
  bool exists = false;
  status = fs->FileExists(db_dir, &exists);
  if (!status.ok()) return status;
  if (!exists) {
    if (!options.create_if_missing) return Status::NotFound("数据库目录不存在", db_dir);
    status = fs->CreateDirIfMissing(db_dir);
    if (!status.ok()) return status;
  }
  // ListDir 也会拒绝把普通文件误当成数据库目录，并收集崩溃遗留编号。
  std::vector<std::string> entries;
  status = fs->ListDir(db_dir, &entries);
  if (!status.ok()) return status;
  status = fs->FileExists(ManifestFileName(db_dir), &exists);
  if (!status.ok()) return status;
  if (exists && options.error_if_exists) {
    return Status::InvalidArgument("数据库已经存在", db_dir);
  }
  if (!exists && !options.create_if_missing) {
    return Status::NotFound("数据库 MANIFEST 不存在", db_dir);
  }
  std::unique_ptr<VersionSet> manager(new VersionSet(fs, db_dir, std::move(block_cache)));
  std::shared_ptr<Version> version;
  if (exists) {
    status = manager->ReadManifest(options.max_levels, &version);
    if (!status.ok()) return status;
  } else {
    version = std::shared_ptr<Version>(new Version(options.max_levels));
  }
  // 已经写盘但尚未提交 MANIFEST 的文件也占用编号，绝不能直接复用其名称。
  for (const auto& entry : entries) {
    std::uint64_t number = 0;
    if (!ParseNumberedFileName(entry, ".wal", &number) &&
        !ParseNumberedFileName(entry, ".sst", &number)) continue;
    if (number == kMaxFileNumber) return Status::Corruption("目录中的文件编号已溢出");
    manager->next_file_number_ = std::max(manager->next_file_number_, number + 1U);
  }
  if (!exists) {
    bool renamed = false;
    status = manager->WriteManifest(*version, manager->next_file_number_,
                                    manager->log_number_, manager->last_sequence_, &renamed);
    if (!status.ok()) return status;
  }
  bool has_temp = false;
  status = fs->FileExists(ManifestTempFileName(db_dir), &has_temp);
  if (!status.ok()) return status;
  if (has_temp) {
    status = fs->RemoveFile(ManifestTempFileName(db_dir));
    if (!status.ok()) return status;
    status = fs->SyncDir(db_dir);
    if (!status.ok()) return status;
  }
  manager->current_ = std::move(version);
  *out = std::move(manager);
  return Status::OK();
}

Status VersionSet::LogAndApply(const VersionEdit& edit) {
  std::shared_ptr<const Version> base;
  std::uint64_t next = 0, log = 0, sequence = 0;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!manifest_status_.ok()) return manifest_status_;
    base = current_;
    next = next_file_number_;
    log = log_number_;
    sequence = last_sequence_;
  }
  // 所有水位只能推进；上层已串行协调变更，读线程不参与候选版本构造。
  if ((edit.next_file_number && *edit.next_file_number < next) ||
      (edit.log_number && *edit.log_number < log) ||
      (edit.last_sequence && *edit.last_sequence < sequence)) {
    return Status::InvalidArgument("版本水位不能倒退");
  }
  if (edit.log_number) log = *edit.log_number;
  if (edit.last_sequence) sequence = *edit.last_sequence;
  if (log == kMaxFileNumber) return Status::InvalidArgument("WAL 编号空间耗尽");
  next = std::max(next, log + 1U);
  std::shared_ptr<Version> candidate(new Version(*base));
  std::vector<LiveTable> removed;
  for (const auto& deletion : edit.deleted_files) {
    if (deletion.first >= candidate->NumLevels()) {
      return Status::InvalidArgument("删除文件的层号越界");
    }
    auto& files = candidate->levels_[deletion.first];
    const auto found = std::find_if(files.begin(), files.end(), [&](const LiveTable& table) {
      return table.meta.file_number == deletion.second;
    });
    if (found == files.end()) return Status::InvalidArgument("待删除 SSTable 不存在或重复删除");
    removed.push_back(*found);
    files.erase(found);
  }
  for (const auto& meta : edit.added_files) {
    if (meta.level >= candidate->NumLevels() || meta.file_number < 2U ||
        meta.file_number == kMaxFileNumber) {
      return Status::InvalidArgument("新增 SSTable 的层号或编号非法");
    }
    const auto retired = retired_tables_.find(meta.file_number);
    if (retired != retired_tables_.end() && !retired->second.expired()) {
      return Status::InvalidArgument("不能复用仍被旧快照引用的废弃文件编号");
    }
    LiveTable table;
    const auto moved = std::find_if(removed.begin(), removed.end(), [&](const LiveTable& old) {
      return old.meta.file_number == meta.file_number;
    });
    if (moved != removed.end()) {
      if (!SameFile(moved->meta, meta)) {
        return Status::InvalidArgument("跨层移动不能改变同编号 SSTable 的内容元数据");
      }
      table = *moved;
    }
    table.meta = meta;
    candidate->levels_[meta.level].push_back(std::move(table));
    next = std::max(next, meta.file_number + 1U);
  }
  if (edit.next_file_number) {
    if (*edit.next_file_number < next) {
      return Status::InvalidArgument("next_file_number 必须覆盖全部文件编号");
    }
    next = *edit.next_file_number;
  }
  Status status = ValidateVersion(candidate.get(), next, log, sequence);
  if (!status.ok()) return status;
  std::unordered_set<std::uint64_t> live_numbers;
  for (auto& files : candidate->levels_) {
    for (auto& table : files) {
      live_numbers.insert(table.meta.file_number);
      if (!table.reader) {
        status = OpenTable(&table);
        if (!status.ok()) return status;
      }
    }
  }
  // 预先分配登记结构，避免磁盘提交后再执行可能分配内存的容器操作。
  auto retired = retired_tables_;
  for (auto it = retired.begin(); it != retired.end();) {
    if (it->second.expired()) it = retired.erase(it);
    else ++it;
  }
  for (const auto& table : removed) {
    if (live_numbers.count(table.meta.file_number) == 0U) {
      retired[table.meta.file_number] = table.deleter_;
    }
  }
  bool renamed = false;
  status = WriteManifest(*candidate, next, log, sequence, &renamed);
  if (!status.ok()) {
    if (renamed) {
      // 目录项已经替换，普通文件系统无法保证逆向 rename 成功；禁止伪装成完全回滚。
      std::lock_guard<std::mutex> lock(mu_);
      manifest_status_ = Status::IOError("MANIFEST 已替换但目录同步失败，必须重开恢复",
                                        status.ToString());
      return manifest_status_;
    }
    return status;
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    current_ = std::move(candidate);
    next_file_number_ = next;
    log_number_ = log;
    last_sequence_ = sequence;
    retired_tables_.swap(retired);
    for (const auto& table : removed) {
      if (live_numbers.count(table.meta.file_number) == 0U) table.deleter_->MarkObsolete();
    }
  }
  // base 和 removed 在锁外销毁；无读者时立即删除，有旧读者时由其最后一次释放触发。
  return Status::OK();
}

std::shared_ptr<const Version> VersionSet::Current() const {
  std::lock_guard<std::mutex> lock(mu_);
  return current_;
}
std::uint64_t VersionSet::NewFileNumber() noexcept {
  std::lock_guard<std::mutex> lock(mu_);
  return next_file_number_ == kMaxFileNumber ? 0U : next_file_number_++;
}
std::uint64_t VersionSet::NextFileNumber() const noexcept {
  std::lock_guard<std::mutex> lock(mu_);
  return next_file_number_;
}
std::uint64_t VersionSet::LogNumber() const noexcept {
  std::lock_guard<std::mutex> lock(mu_);
  return log_number_;
}
std::uint64_t VersionSet::LastSequence() const noexcept {
  std::lock_guard<std::mutex> lock(mu_);
  return last_sequence_;
}
void VersionSet::SetLastSequence(std::uint64_t seq) noexcept {
  std::lock_guard<std::mutex> lock(mu_);
  last_sequence_ = std::max(last_sequence_, std::min(seq, kMaxSequenceNumber));
}

}  // 命名空间 nexuskv
