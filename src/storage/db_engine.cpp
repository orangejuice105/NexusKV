// 串联 WAL、跳表、版本管理和后台工作器，保证写入发布与文件回收的安全边界。
#include "nexuskv/storage/db_engine.h"

#include <algorithm>
#include <exception>
#include <queue>
#include <unordered_set>
#include <utility>

#include "nexuskv/storage/compaction.h"

namespace nexuskv {
namespace {

// 只拼接已由目录枚举或内部固定字符串取得的文件名，不解释用户键中的字节。
std::string JoinPath(const std::string& dir, const std::string& name) {
  return dir.back() == '/' ? dir + name : dir + "/" + name;
}

// VersionSet 在 rename 已成功、SyncDir 失败时返回这一明确的不可回滚错误。
// 这时磁盘 MANIFEST 可能已引用输出文件，必须保留文件，交由重开恢复判定。
bool ManifestCommitUncertain(const Status& status) {
  return status.IsIOError() &&
         status.Message().find("MANIFEST 已替换但目录同步失败") == 0U;
}

// 统一两种内部迭代器的最小操作集；每个游标只属于当前扫描线程。
// 内存表和 SST 的实际生命周期由外层读快照持有，游标无需重复保存所有权。
struct ScanCursor {
  std::unique_ptr<SkipListMemTable::Iterator> memory;
  std::unique_ptr<SstableReader::Iterator> table;

  void Seek(const InternalKey& target) {
    if (memory) {
      memory->Seek(target);
    } else {
      table->Seek(target);
    }
  }
  bool Valid() const { return memory ? memory->Valid() : table->Valid(); }
  const InternalKey& key() const { return memory ? memory->key() : table->key(); }
  std::string_view value() const {
    return memory ? memory->value() : table->value();
  }
  void Next() {
    if (memory) {
      memory->Next();
    } else {
      table->Next();
    }
  }
  Status status() const { return table ? table->status() : Status::OK(); }
};

// 堆保存游标编号；弹出后才推进该游标，保证堆内排序键不会被偷偷改变。
struct ScanGreater {
  const std::vector<ScanCursor>* cursors;
  bool operator()(std::size_t a, std::size_t b) const {
    const int order = InternalKeyComparator::Compare((*cursors)[a].key(),
                                                     (*cursors)[b].key());
    // 同一内部键优先使用活跃表、冻结表、再使用版本中的文件顺序。
    return order != 0 ? order > 0 : a > b;
  }
};

}  // 匿名命名空间

DbEngine::DbEngine(std::string db_dir, const DbOptions& options,
                   std::shared_ptr<FileSystem> fs)
    : db_dir_(std::move(db_dir)), options_(options), fs_(std::move(fs)),
      active_mem_(std::make_shared<SkipListMemTable>()) {}

DbEngine::~DbEngine() { (void)Close(); }

Status DbEngine::Open(const std::string& db_dir, const DbOptions& options,
                      std::unique_ptr<DbEngine>* out) {
  if (out == nullptr) return Status::InvalidArgument("DbEngine 输出指针为空");
  out->reset();
  Status status = options.Validate();
  if (!status.ok()) return status;
  if (db_dir.empty() || db_dir.find('\0') != std::string::npos) {
    return Status::InvalidArgument("数据库目录为空或含有空字符");
  }
  try {
    auto fs = options.file_system ? options.file_system : NewPosixFileSystem();
    std::unique_ptr<DbEngine> engine(new DbEngine(db_dir, options, std::move(fs)));
    if (options.create_if_missing) {
      status = engine->fs_->CreateDirIfMissing(db_dir);
      if (!status.ok()) return status;
    } else {
      // 禁止建库时，不能为了创建 LOCK 顺带创建缺失的数据库目录。
      bool exists = false;
      status = engine->fs_->FileExists(db_dir, &exists);
      if (!status.ok()) return status;
      if (!exists) return Status::NotFound("数据库目录不存在", db_dir);
    }
    // VersionSet::Open 也会修改 MANIFEST 和清理临时文件，必须先取得独占锁。
    status = engine->fs_->LockFile(JoinPath(db_dir, "LOCK"), &engine->dir_lock_);
    if (!status.ok()) return status;
    if (options.block_cache_bytes > 0U) {
      engine->block_cache_ = std::make_shared<ShardedLruCache>(
          options.block_cache_bytes, options.block_cache_shards);
    }
    status = VersionSet::Open(engine->fs_, db_dir, options, engine->block_cache_,
                              &engine->versions_);
    if (!status.ok()) return status;
    LoggerConfig logger_config;
    logger_config.file_path = JoinPath(db_dir, "nexuskv.log");
    status = engine->logger_.Start(logger_config);
    if (!status.ok()) return status;
    engine->bg_pool_ = std::make_unique<BoundedThreadPool>(
        options.max_background_threads, options.max_background_queue_size);
    status = engine->Recover();
    if (!status.ok()) return status;

    // 若重开时已有待合并层级，先安排恢复数据刷盘，避免合并的 MANIFEST
    // 把 SetLastSequence 推进的内存水位误当作已落入 SST 的持久化水位。
    const auto base = engine->versions_->Current();
    if (CompactionWorker::PickCompaction(*base, options) &&
        engine->durable_sequence_ < engine->recovery_sequence_) {
      std::lock_guard<std::mutex> write_lock(engine->write_mu_);
      status = engine->MakeRoomForWrite(true);
      if (!status.ok()) return status;
    }
    {
      std::lock_guard<std::mutex> lock(engine->meta_mu_);
      engine->MaybeScheduleCompactionLocked();
      if (!engine->bg_error_.ok()) return engine->bg_error_;
    }
    *out = std::move(engine);
    return Status::OK();
  } catch (const std::exception& error) {
    // 局部引擎析构会回收已经启动的日志器和工作线程，不发布半初始化实例。
    return Status::IOError("打开数据库时发生异常", error.what());
  }
}

Status DbEngine::Recover() {
  std::vector<std::string> entries;
  Status status = fs_->ListDir(db_dir_, &entries);
  if (!status.ok()) return status;
  const std::uint64_t log_number = versions_->LogNumber();
  const std::uint64_t manifest_sequence = versions_->LastSequence();
  latest_sequence_ = manifest_sequence;
  durable_sequence_ = manifest_sequence;
  std::vector<std::uint64_t> logs;
  std::unordered_set<std::uint64_t> live_tables;
  const auto version = versions_->Current();
  for (std::size_t level = 0; level < version->NumLevels(); ++level) {
    for (const auto& table : version->FilesAtLevel(level)) {
      live_tables.insert(table.meta.file_number);
    }
  }
  for (const auto& name : entries) {
    std::uint64_t number = 0;
    if (ParseNumberedFileName(name, ".wal", &number)) {
      if (number < log_number) RemoveFileWithWarning(JoinPath(db_dir_, name));
      else logs.push_back(number);
    } else if (ParseNumberedFileName(name, ".sst", &number) &&
               live_tables.count(number) == 0U) {
      // 仅在 VersionSet 已成功恢复 MANIFEST 后判定孤儿，绝不猜测有效文件。
      RemoveFileWithWarning(JoinPath(db_dir_, name));
    }
  }
  std::sort(logs.begin(), logs.end());
  logs.erase(std::unique(logs.begin(), logs.end()), logs.end());
  for (const auto number : logs) {
    status = WalReader::Recover(
        fs_, WalFileName(db_dir_, number), true, &logger_,
        [this, manifest_sequence](const WalRecord& record) -> Status {
          if (record.seq_no > kMaxSequenceNumber) {
            return Status::Corruption("WAL 序号超过内部键上限");
          }
          // 持久化水位之前的记录已经在 SST；更早 WAL 中已经重放的序号
          // 也不重复 Add，防止完全相同的内部键触发跳表唯一性断言。
          if (record.seq_no <= manifest_sequence ||
              record.seq_no <= latest_sequence_) return Status::OK();
          const ValueType type = record.type == WalRecordType::kPut
                                     ? ValueType::kPut : ValueType::kDelete;
          active_mem_->Add(record.seq_no, type, record.key, record.value);
          latest_sequence_ = record.seq_no;
          return Status::OK();
        });
    if (!status.ok()) return status;
  }
  versions_->SetLastSequence(latest_sequence_);
  recovery_sequence_ = latest_sequence_;
  current_wal_number_ = logs.empty() ? log_number : logs.back();
  status = WalWriter::Open(fs_, WalFileName(db_dir_, current_wal_number_),
                           WalOptions::FromDbOptions(options_, &logger_),
                           &wal_writer_);
  // 文件内容同步与目录项同步是两个边界；确保首次 WAL 的名称也能掉电恢复。
  if (status.ok()) status = fs_->SyncDir(db_dir_);
  return status;
}

Status DbEngine::Close() {
  std::lock_guard<std::mutex> close_lock(close_mu_);
  if (closed_) return close_status_;
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    // 必须先通知再等待写锁，让正在 Write Stall 的写者能够退出并归还写锁。
    closing_ = true;
    bg_cv_.notify_all();
  }
  std::lock_guard<std::mutex> write_lock(write_mu_);
  {
    std::unique_lock<std::mutex> lock(meta_mu_);
    bg_cv_.wait(lock, [this] {
      return !bg_flush_running_ && !bg_compaction_running_;
    });
    close_status_ = bg_error_;
  }
  if (wal_writer_) {
    const Status status = wal_writer_->Close();
    if (close_status_.ok()) close_status_ = status;
  }
  if (bg_pool_) bg_pool_->Shutdown();
  logger_.Shutdown();
  dir_lock_.reset();  // 即使 WAL 关闭报错，也允许下一实例立即接手恢复。
  closed_ = true;
  return close_status_;
}

Status DbEngine::WriteStatusLocked() const {
  if (closing_) return Status::IOError("数据库已关闭");
  return bg_error_;
}

void DbEngine::RecordBackgroundErrorLocked(const Status& status) {
  // 保留第一个错误，防止后续的连带失败掩盖真正的存储故障。
  if (!status.ok() && bg_error_.ok()) {
    bg_error_ = status;
    NEXUSKV_LOG_ERROR(logger_, status.ToString());
  }
  bg_cv_.notify_all();
}

Status DbEngine::Put(const WriteOptions& options, std::string_view key,
                     std::string_view value) {
  return WriteInternal(options, ValueType::kPut, key, value);
}

Status DbEngine::Put(std::string_view key, std::string_view value) {
  return Put(WriteOptions{}, key, value);
}

Status DbEngine::Delete(const WriteOptions& options, std::string_view key) {
  return WriteInternal(options, ValueType::kDelete, key, {});
}

Status DbEngine::Delete(std::string_view key) {
  return Delete(WriteOptions{}, key);
}

Status DbEngine::WriteInternal(const WriteOptions& options, ValueType type,
                               std::string_view key, std::string_view value) {
  std::lock_guard<std::mutex> write_lock(write_mu_);
  Status status = MakeRoomForWrite(false);
  if (!status.ok()) return status;
  std::uint64_t sequence = 0;
  std::shared_ptr<SkipListMemTable> memory;
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    status = WriteStatusLocked();
    if (!status.ok()) return status;
    if (latest_sequence_ == kMaxSequenceNumber) {
      return Status::InvalidArgument("内部键序号空间已耗尽");
    }
    sequence = latest_sequence_ + 1U;
    memory = active_mem_;
  }
  const WalRecord record{type == ValueType::kPut ? WalRecordType::kPut
                                               : WalRecordType::kDelete,
                         sequence, std::string(key), std::string(value)};
  try {
    status = wal_writer_->AppendRecord(record, options.sync);
    if (status.ok()) memory->Add(sequence, type, key, value);
  } catch (const std::exception& error) {
    // WAL 已经成功而节点分配失败时也必须停写，避免下一次重用未发布的序号。
    status = Status::IOError("写入 WAL 或内存表时发生异常", error.what());
  } catch (...) {
    status = Status::IOError("写入 WAL 或内存表时发生未知异常");
  }
  if (!status.ok()) {
    // I/O 失败可能留下完整记录或半条尾部；在重开修复之前禁止再复用此序号。
    if (!status.IsInvalidArgument()) {
      std::lock_guard<std::mutex> lock(meta_mu_);
      RecordBackgroundErrorLocked(status);
    }
    return status;
  }
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    // 发布点必须晚于 Add；取得此序号的读者一定能看到对应跳表节点。
    latest_sequence_ = sequence;
  }
  return Status::OK();
}

std::uint64_t DbEngine::AllocateFileNumber() {
  std::lock_guard<std::mutex> version_lock(version_mu_);
  return versions_->NewFileNumber();
}

Status DbEngine::MakeRoomForWrite(bool force_flush) {
  {
    std::unique_lock<std::mutex> lock(meta_mu_);
    Status status = WriteStatusLocked();
    if (!status.ok()) return status;
    // 空表自身也占用头节点内存；极小容量配置下仍不能把空表交给刷盘工作器。
    if (active_mem_->Empty() ||
        (!force_flush && active_mem_->ApproximateMemoryUsage() <
                            options_.memtable_max_bytes)) return Status::OK();
    // 仍持有写锁，只有当前写者能够切换活跃表；后台刷盘不需要写锁。
    bg_cv_.wait(lock, [this] {
      return !immutable_mem_ || !bg_error_.ok() || closing_;
    });
    status = WriteStatusLocked();
    if (!status.ok()) return status;
  }

  // 提前分配新表；旧 WAL 一旦关闭后，任一步失败都记录错误并停止后续写入，
  // 保留旧表及旧 WAL 供读取和重开恢复，不发布只有一半完成的表切换。
  auto new_memory = std::make_shared<SkipListMemTable>();
  const std::uint64_t new_number = AllocateFileNumber();
  Status status;
  std::unique_ptr<WalWriter> new_writer;
  try {
    status = new_number == 0U
                 ? Status::IOError("WAL 文件编号空间已耗尽")
                 : wal_writer_->Close();
    if (status.ok()) {
      status = WalWriter::Open(fs_, WalFileName(db_dir_, new_number),
                               WalOptions::FromDbOptions(options_, &logger_),
                               &new_writer);
    }
    if (status.ok()) status = fs_->SyncDir(db_dir_);
  } catch (const std::exception& error) {
    status = Status::IOError("轮转 WAL 时发生异常", error.what());
  } catch (...) {
    status = Status::IOError("轮转 WAL 时发生未知异常");
  }
  if (!status.ok()) {
    std::lock_guard<std::mutex> lock(meta_mu_);
    RecordBackgroundErrorLocked(status);
    return status;
  }
  wal_writer_ = std::move(new_writer);
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    immutable_mem_ = active_mem_;
    immutable_old_wal_number_ = current_wal_number_;
    immutable_new_wal_number_ = new_number;
    immutable_max_seq_ = latest_sequence_;
    current_wal_number_ = new_number;
    active_mem_ = std::move(new_memory);
    bg_flush_running_ = true;
  }
  // 阻塞提交必须放在元数据锁外，否则满队列中的任务无法完成和释放槽位。
  try {
    status = bg_pool_->SubmitBlocking([this] { BackgroundFlush(); });
  } catch (const std::exception& error) {
    status = Status::IOError("提交后台刷盘时发生异常", error.what());
  } catch (...) {
    status = Status::IOError("提交后台刷盘时发生未知异常");
  }
  if (!status.ok()) {
    std::lock_guard<std::mutex> lock(meta_mu_);
    bg_flush_running_ = false;
    RecordBackgroundErrorLocked(status);
  }
  return status;
}

void DbEngine::RemoveFileWithWarning(const std::string& path) {
  const Status status = fs_->RemoveFile(path);
  if (!status.ok()) {
    NEXUSKV_LOG_WARN(logger_, "清理文件失败，保留待重开清理: " + path +
                                 " " + status.ToString());
  }
}

void DbEngine::BackgroundFlush() {
  std::shared_ptr<SkipListMemTable> immutable;
  std::uint64_t old_wal = 0, new_wal = 0, flushed_sequence = 0;
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    immutable = immutable_mem_;
    old_wal = immutable_old_wal_number_;
    new_wal = immutable_new_wal_number_;
    flushed_sequence = immutable_max_seq_;
  }
  Status status;
  try {
    const std::uint64_t number = AllocateFileNumber();
    FileMetaData metadata;
    status = number == 0U
                 ? Status::IOError("SST 文件编号空间已耗尽")
                 : CompactionWorker::FlushMemTableToL0(
                       fs_, db_dir_, options_, *immutable, number, &metadata);
    if (status.ok()) {
      {
        std::lock_guard<std::mutex> version_lock(version_mu_);
        VersionEdit edit;
        edit.added_files.push_back(metadata);
        edit.log_number = new_wal;
        edit.last_sequence = flushed_sequence;
        status = versions_->LogAndApply(edit);
      }
      if (status.ok()) {
        // 只有 MANIFEST 完整持久化之后，旧 WAL 才失去恢复用途。
        RemoveFileWithWarning(WalFileName(db_dir_, old_wal));
      } else if (!ManifestCommitUncertain(status)) {
        RemoveFileWithWarning(SstableFileName(db_dir_, number));
      }
    }
  } catch (const std::exception& error) {
    status = Status::IOError("后台刷盘时发生异常", error.what());
  } catch (...) {
    status = Status::IOError("后台刷盘时发生未知异常");
  }
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    if (status.ok()) {
      durable_sequence_ = flushed_sequence;
      immutable_mem_.reset();
      ++flush_count_;
    } else {
      // 失败时保留冻结表，读者仍可查询这批尚未成功发布到版本中的数据。
      RecordBackgroundErrorLocked(status);
    }
    bg_flush_running_ = false;
    bg_cv_.notify_all();
    MaybeScheduleCompactionLocked();
  }
}

void DbEngine::MaybeScheduleCompactionLocked() {
  if (closing_ || !bg_error_.ok() || bg_compaction_running_ ||
      durable_sequence_ < recovery_sequence_) return;
  try {
    if (!CompactionWorker::PickCompaction(*versions_->Current(), options_)) return;
    bg_compaction_running_ = true;
    // 后台任务不能阻塞等待自己的工作队列。容量暂满时唯一可能的另一个
    // 引擎任务是已排队的刷盘；由它完成时再次调度，避免单线程池自锁。
    const Status status = bg_pool_->TrySubmit([this] { BackgroundCompaction(); });
    if (!status.ok()) {
      bg_compaction_running_ = false;
      if (!status.IsBusy()) RecordBackgroundErrorLocked(status);
      bg_cv_.notify_all();
    }
  } catch (const std::exception& error) {
    bg_compaction_running_ = false;
    RecordBackgroundErrorLocked(
        Status::IOError("调度后台合并时发生异常", error.what()));
  } catch (...) {
    bg_compaction_running_ = false;
    RecordBackgroundErrorLocked(Status::IOError("调度后台合并时发生未知异常"));
  }
}

Status DbEngine::RunAndApplyCompaction(
    const std::shared_ptr<const Version>& base, const CompactionTask& task) {
  CompactionResult result;
  Status status = CompactionWorker::RunCompaction(
      fs_, db_dir_, options_, *base, task,
      [this] { return AllocateFileNumber(); }, &result);
  if (status.ok()) {
    std::lock_guard<std::mutex> version_lock(version_mu_);
    // 刷盘可能在构建输出期间新增 L0；LogAndApply 基于最新版本增量提交，
    // 唯一合并槽位保证输入不会被另一次合并抢先删除。
    status = versions_->LogAndApply(result.edit);
  }
  if (!status.ok()) {
    if (!ManifestCommitUncertain(status)) {
      for (const auto& path : result.created_files) RemoveFileWithWarning(path);
    }
    std::lock_guard<std::mutex> lock(meta_mu_);
    RecordBackgroundErrorLocked(status);
    return status;
  }
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    ++compaction_count_;
  }
  return Status::OK();
}

void DbEngine::BackgroundCompaction() {
  Status status;
  try {
    for (;;) {
      {
        std::lock_guard<std::mutex> lock(meta_mu_);
        if (closing_ || !bg_error_.ok()) break;
      }
      const auto base = versions_->Current();
      const auto task = CompactionWorker::PickCompaction(*base, options_);
      if (!task) break;
      status = RunAndApplyCompaction(base, *task);
      if (!status.ok()) break;
      // 每轮重新选层，L0 降到 L1 后若超限，可继续完成 L1 到 L2 的级联合并。
    }
  } catch (const std::exception& error) {
    status = Status::IOError("后台合并时发生异常", error.what());
  } catch (...) {
    status = Status::IOError("后台合并时发生未知异常");
  }
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    if (!status.ok()) RecordBackgroundErrorLocked(status);
    bg_compaction_running_ = false;
    bg_cv_.notify_all();
    // 检查“上一轮发现无任务”与归还槽位之间刚完成的刷盘，避免遗漏触发。
    MaybeScheduleCompactionLocked();
  }
}

Status DbEngine::CaptureSnapshot(ReadSnapshot* snapshot) const {
  std::lock_guard<std::mutex> lock(meta_mu_);
  if (closing_) return Status::IOError("数据库已关闭");
  snapshot->active = active_mem_;
  snapshot->immutable = immutable_mem_;
  snapshot->version = versions_->Current();
  snapshot->sequence = latest_sequence_;
  return Status::OK();
}

Status DbEngine::Get(const ReadOptions& options, std::string_view key,
                     std::string* value) const {
  if (value == nullptr) return Status::InvalidArgument("Get 输出指针为空");
  ReadSnapshot snapshot;
  Status status = CaptureSnapshot(&snapshot);
  if (!status.ok()) return status;
  LookupResult result = snapshot.active->Get(key, snapshot.sequence, value);
  if (result == LookupResult::kNotPresent && snapshot.immutable) {
    result = snapshot.immutable->Get(key, snapshot.sequence, value);
  }
  if (result == LookupResult::kNotPresent) {
    status = snapshot.version->Get(options, key, snapshot.sequence, &result, value);
    if (!status.ok()) return status;
  }
  return result == LookupResult::kFound ? Status::OK()
                                       : Status::NotFound("key not found");
}

Status DbEngine::Get(std::string_view key, std::string* value) const {
  return Get(ReadOptions{}, key, value);
}

Status DbEngine::Scan(
    const ReadOptions& options, std::string_view start_key,
    std::string_view end_key, std::size_t limit,
    std::vector<std::pair<std::string, std::string>>* results) const {
  if (results == nullptr) return Status::InvalidArgument("Scan 输出指针为空");
  // 先复制边界，允许输入视图引用上一次 results 中的键，再清空输出容器。
  const std::string start(start_key);
  const std::string end(end_key);
  results->clear();
  ReadSnapshot snapshot;
  Status status = CaptureSnapshot(&snapshot);
  if (!status.ok()) return status;
  if (!end.empty() && start >= end) return Status::OK();

  std::vector<ScanCursor> cursors;
  cursors.push_back({std::make_unique<SkipListMemTable::Iterator>(
                         snapshot.active.get()), nullptr});
  if (snapshot.immutable) {
    cursors.push_back({std::make_unique<SkipListMemTable::Iterator>(
                           snapshot.immutable.get()), nullptr});
  }
  for (std::size_t level = 0; level < snapshot.version->NumLevels(); ++level) {
    for (const auto& table : snapshot.version->FilesAtLevel(level)) {
      // SST 范围是闭区间，扫描上界是开区间；端点处理不能误漏 start。
      if (table.meta.largest_key.user_key() < start ||
          (!end.empty() && table.meta.smallest_key.user_key() >= end)) continue;
      cursors.push_back({nullptr, table.reader->NewIterator(options)});
    }
  }
  std::priority_queue<std::size_t, std::vector<std::size_t>, ScanGreater> heap(
      ScanGreater{&cursors});
  const InternalKey target(start, snapshot.sequence, ValueType::kPut);
  for (std::size_t i = 0; i < cursors.size(); ++i) {
    cursors[i].Seek(target);
    status = cursors[i].status();
    if (!status.ok()) return status;
    if (cursors[i].Valid()) heap.push(i);
  }
  bool has_last_key = false;
  std::string last_key;
  while (!heap.empty()) {
    const std::size_t index = heap.top();
    heap.pop();
    auto& cursor = cursors[index];
    const InternalKey& key = cursor.key();
    if (!end.empty() && key.user_key() >= end) break;
    // 跳表迭代器可能看见并发新增节点；未来版本不能抢占同键的折叠标记。
    if (key.seq_no() <= snapshot.sequence &&
        (!has_last_key || key.user_key() != last_key)) {
      has_last_key = true;
      last_key = key.user_key();
      if (key.type() == ValueType::kPut) {
        results->emplace_back(key.user_key(), cursor.value());
        if (limit > 0U && results->size() >= limit) return Status::OK();
      }
      // 墓碑也占据最新可见版本，后续同键旧值全部跳过，避免删除数据复活。
    }
    cursor.Next();
    status = cursor.status();
    if (!status.ok()) return status;
    if (cursor.Valid()) heap.push(index);
  }
  return Status::OK();
}

Status DbEngine::Flush() {
  std::lock_guard<std::mutex> write_lock(write_mu_);
  Status status = MakeRoomForWrite(true);
  if (!status.ok()) return status;
  std::unique_lock<std::mutex> lock(meta_mu_);
  bg_cv_.wait(lock, [this] {
    return !bg_flush_running_ || closing_;
  });
  return WriteStatusLocked();
}

Status DbEngine::Compact() {
  Status status = Flush();
  if (!status.ok()) return status;
  // 手动维护期间持有写锁，让逐层清空具有明确的结束点；读者照常无锁访问。
  std::lock_guard<std::mutex> write_lock(write_mu_);
  // 补上 Flush 返回与重新取得写锁之间可能插入的写入，保证全部纳入此次维护。
  status = MakeRoomForWrite(true);
  if (!status.ok()) return status;
  {
    std::unique_lock<std::mutex> lock(meta_mu_);
    bg_cv_.wait(lock, [this] {
      return closing_ || !bg_error_.ok() ||
             (!bg_flush_running_ && !bg_compaction_running_);
    });
    status = WriteStatusLocked();
    if (!status.ok()) return status;
    // 手动执行也占用同一标记；自动调度和关闭流程都能识别这次在途合并。
    bg_compaction_running_ = true;
  }
  try {
    for (std::size_t level = 0; level + 1U < options_.max_levels; ++level) {
      for (;;) {
        {
          std::lock_guard<std::mutex> lock(meta_mu_);
          status = WriteStatusLocked();
        }
        if (!status.ok()) break;
        const auto base = versions_->Current();
        const auto task = CompactionWorker::PickManualCompaction(
            *base, static_cast<std::uint32_t>(level));
        if (!task) break;
        status = RunAndApplyCompaction(base, *task);
        if (!status.ok()) break;
      }
      if (!status.ok()) break;
    }
  } catch (const std::exception& error) {
    status = Status::IOError("手动合并时发生异常", error.what());
    std::lock_guard<std::mutex> lock(meta_mu_);
    RecordBackgroundErrorLocked(status);
  } catch (...) {
    status = Status::IOError("手动合并时发生未知异常");
    std::lock_guard<std::mutex> lock(meta_mu_);
    RecordBackgroundErrorLocked(status);
  }
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    bg_compaction_running_ = false;
    bg_cv_.notify_all();
  }
  return status;
}

DbStats DbEngine::GetStats() const {
  DbStats stats;
  std::shared_ptr<SkipListMemTable> active;
  std::shared_ptr<const Version> version;
  {
    std::lock_guard<std::mutex> lock(meta_mu_);
    active = active_mem_;
    version = versions_->Current();
    stats.last_sequence = latest_sequence_;
    stats.has_immutable_mem = immutable_mem_ != nullptr;
    stats.flush_count = flush_count_;
    stats.compaction_count = compaction_count_;
  }
  stats.active_mem_bytes =
      static_cast<std::uint64_t>(active->ApproximateMemoryUsage());
  stats.active_mem_entries = active->EntryCount();
  stats.level_file_counts.reserve(version->NumLevels());
  stats.level_bytes.reserve(version->NumLevels());
  for (std::size_t level = 0; level < version->NumLevels(); ++level) {
    stats.level_file_counts.push_back(version->FileCountAtLevel(level));
    stats.level_bytes.push_back(version->LevelBytes(level));
  }
  if (block_cache_) stats.block_cache_stats = block_cache_->GetStats();
  return stats;
}

}  // 命名空间 nexuskv
