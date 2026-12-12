// 元数据采用原子替换；日志采用带 CRC32C 的顺序帧，持久化成功才更新内存。
#include "nexuskv/raft/raft_log_store.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <limits>
#include <string_view>
#include <utility>

#include "nexuskv/common/crc32.h"

namespace nexuskv {
namespace {

constexpr std::string_view kMetaMagic("NXRMT1\0\0", 8U);
constexpr std::size_t kMetaBytes = 25U;
constexpr std::size_t kLogHeaderBytes = 8U;
constexpr std::size_t kEntryHeaderBytes = 20U;
constexpr std::size_t kRecordHeaderBytes = kLogHeaderBytes + kEntryHeaderBytes;

// 逐字节 memcpy 保证与宿主机大小端、内存对齐和结构体布局无关。
template <typename UInt>
void WriteLittleEndian(char* destination, UInt value) {
  std::uint64_t bits = value;
  for (std::size_t i = 0; i < sizeof(UInt); ++i) {
    const auto byte = static_cast<unsigned char>(bits & 0xffU);
    std::memcpy(destination + i, &byte, 1U);
    bits >>= 8U;
  }
}

template <typename UInt>
UInt ReadLittleEndian(const char* source) {
  std::uint64_t bits = 0;
  for (std::size_t i = 0; i < sizeof(UInt); ++i) {
    unsigned char byte = 0;
    std::memcpy(&byte, source + i, 1U);
    bits |= static_cast<std::uint64_t>(byte) << (i * 8U);
  }
  return static_cast<UInt>(bits);
}

// 顺序和随机读取共用补足短读的逻辑；I/O 失败不得被误判为可截断的半写。
template <typename Read>
Status ReadExactly(Read read, std::size_t length, std::string* out) {
  out->clear();
  while (out->size() < length) {
    std::string part;
    const std::size_t request = std::min(length - out->size(), std::size_t{65536U});
    Status status = read(out->size(), request, &part);
    if (!status.ok()) {
      return status;
    }
    if (part.empty() || part.size() > request) {
      return Status::IOError("Raft 文件在恢复期间发生变化或异常短读");
    }
    out->append(part);
  }
  return Status::OK();
}

Status ReadSequential(SequentialFile* file, std::size_t length, std::string* out) {
  return ReadExactly([file](std::size_t, std::size_t count, std::string* part) {
    return file->Read(count, part);
  }, length, out);
}

Status ReadAt(RandomAccessFile* file, std::uint64_t offset,
              std::size_t length, std::string* out) {
  return ReadExactly([file, offset](std::size_t consumed, std::size_t count,
                                   std::string* part) {
    return file->Read(offset + static_cast<std::uint64_t>(consumed), count, part);
  }, length, out);
}

// 坏长度也可能来自中间篡改：若其后仍有 CRC 正确且索引更大的帧，禁止当作尾部截断。
// 只在疑似半写时扫描，正常恢复保持顺序读取；扫描块重叠 27 字节以覆盖跨块帧头。
Status HasFollowingRecord(FileSystem* fs, const std::string& path,
                          std::uint64_t start, std::uint64_t file_bytes,
                          std::uint64_t expected_index, bool* found) {
  *found = false;
  std::unique_ptr<RandomAccessFile> file;
  Status status = fs->NewRandomAccessFile(path, &file);
  if (!status.ok()) {
    return status;
  }
  std::uint64_t cursor = start + 1U;
  while (file_bytes - cursor >= kRecordHeaderBytes) {
    const auto count = static_cast<std::size_t>(
        std::min<std::uint64_t>(file_bytes - cursor, 65536U));
    std::string block;
    status = ReadAt(file.get(), cursor, count, &block);
    if (!status.ok()) {
      return status;
    }
    for (std::size_t i = 0; i + kRecordHeaderBytes <= block.size(); ++i) {
      const char* const header = block.data() + i;
      const auto length = ReadLittleEndian<std::uint32_t>(header + 4U);
      const auto index = ReadLittleEndian<std::uint64_t>(header + 8U);
      const auto command_bytes = ReadLittleEndian<std::uint32_t>(header + 24U);
      const std::uint64_t offset = cursor + static_cast<std::uint64_t>(i);
      if (length < kEntryHeaderBytes ||
          command_bytes != length - kEntryHeaderBytes || index <= expected_index ||
          length > file_bytes - offset - kLogHeaderBytes) {
        continue;
      }
      std::string payload;
      status = ReadAt(file.get(), offset + kLogHeaderBytes, length, &payload);
      if (!status.ok()) {
        return status;
      }
      if (ReadLittleEndian<std::uint32_t>(header) ==
          crc32::Mask(crc32::Value(payload))) {
        *found = true;
        return Status::OK();
      }
    }
    cursor += static_cast<std::uint64_t>(block.size() - (kRecordHeaderBytes - 1U));
  }
  return Status::OK();
}

// CRC 覆盖 Index、Term、CmdLen 和 Cmd；PayloadLen 必须等于 20 + CmdLen。
std::string EncodeLogRecord(const RaftLogEntry& entry) {
  std::string bytes(kRecordHeaderBytes + entry.command.size(), '\0');
  const auto command_bytes = static_cast<std::uint32_t>(entry.command.size());
  WriteLittleEndian(bytes.data() + 4U,
                    command_bytes + static_cast<std::uint32_t>(kEntryHeaderBytes));
  WriteLittleEndian(bytes.data() + 8U, entry.index);
  WriteLittleEndian(bytes.data() + 16U, entry.term);
  WriteLittleEndian(bytes.data() + 24U, command_bytes);
  if (!entry.command.empty()) {
    std::memcpy(bytes.data() + kRecordHeaderBytes, entry.command.data(),
                entry.command.size());
  }
  WriteLittleEndian(bytes.data(), crc32::Mask(crc32::Value(
      bytes.data() + kLogHeaderBytes, bytes.size() - kLogHeaderBytes)));
  return bytes;
}

}  // 匿名命名空间

RaftLogStore::RaftLogStore(std::shared_ptr<FileSystem> fs, std::string dir)
    : fs_(std::move(fs)), dir_(std::move(dir)) {}

RaftLogStore::~RaftLogStore() { static_cast<void>(Close()); }

Status RaftLogStore::Open(std::shared_ptr<FileSystem> fs, const std::string& dir,
                          std::unique_ptr<RaftLogStore>* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("RaftLogStore 输出指针为空");
  }
  out->reset();
  if (fs == nullptr || dir.empty()) {
    return Status::InvalidArgument("RaftLogStore 文件系统为空或目录为空");
  }
  std::unique_ptr<RaftLogStore> store(new RaftLogStore(std::move(fs), dir));
  Status status = store->fs_->CreateDirIfMissing(dir);
  if (!status.ok()) {
    return status;
  }
  // 未取得锁时，临时元数据可能正在由另一个实例写入，不能清理。
  const std::string prefix = dir.back() == '/' ? dir : dir + "/";
  status = store->fs_->LockFile(prefix + "LOCK", &store->dir_lock_);
  if (!status.ok()) {
    return status;
  }
  store->meta_path_ = prefix + "raft_meta";
  store->temp_path_ = store->meta_path_ + ".tmp";
  store->log_path_ = prefix + "raft_log.wal";
  bool exists = false;
  status = store->fs_->FileExists(store->temp_path_, &exists);
  if (status.ok() && exists) {
    status = store->fs_->RemoveFile(store->temp_path_);
    if (status.ok()) {
      status = store->fs_->SyncDir(dir);
    }
  }
  if (!status.ok()) {
    return status;
  }
  bool meta_exists = false;
  status = store->RecoverMeta(&meta_exists);
  if (!status.ok()) {
    return status;
  }
  status = store->RecoverLog();
  if (!status.ok()) {
    return status;
  }
  status = store->fs_->NewAppendableFile(store->log_path_, &store->log_file_);
  if (!status.ok()) {
    return status;
  }
  // 同步恢复后的截断长度，并持久化首次创建的 WAL 目录项。
  status = store->log_file_->Sync();
  if (status.ok()) {
    status = store->fs_->SyncDir(dir);
  }
  if (status.ok() && !meta_exists) {
    status = store->SaveVoteState(0, std::nullopt);
  }
  if (!status.ok()) {
    return status;
  }
  *out = std::move(store);
  return Status::OK();
}

Status RaftLogStore::RecoverMeta(bool* exists) {
  Status status = fs_->FileExists(meta_path_, exists);
  if (!status.ok() || !*exists) {
    return status;
  }
  std::uint64_t size = 0;
  status = fs_->GetFileSize(meta_path_, &size);
  if (!status.ok()) {
    return status;
  }
  if (size != kMetaBytes) {
    return Status::Corruption("Raft 元数据长度错误", meta_path_);
  }
  std::unique_ptr<SequentialFile> file;
  status = fs_->NewSequentialFile(meta_path_, &file);
  if (!status.ok()) {
    return status;
  }
  std::string bytes;
  status = ReadSequential(file.get(), kMetaBytes, &bytes);
  if (!status.ok()) {
    return status;
  }
  const auto has_voted = ReadLittleEndian<std::uint8_t>(bytes.data() + 16U);
  const auto voted_for = ReadLittleEndian<std::uint32_t>(bytes.data() + 17U);
  if (std::string_view(bytes.data(), kMetaMagic.size()) != kMetaMagic ||
      has_voted > 1U || (has_voted == 0 && voted_for != 0) ||
      ReadLittleEndian<std::uint32_t>(bytes.data() + 21U) !=
          crc32::Mask(crc32::Value(bytes.data(), 21U))) {
    return Status::Corruption("Raft 元数据 Magic、投票标志或 CRC32C 错误", meta_path_);
  }
  current_term_ = ReadLittleEndian<std::uint64_t>(bytes.data() + 8U);
  voted_for_ = has_voted != 0 ? std::optional<std::uint32_t>(voted_for) : std::nullopt;
  return Status::OK();
}

Status RaftLogStore::RecoverLog() {
  bool exists = false;
  Status status = fs_->FileExists(log_path_, &exists);
  if (!status.ok() || !exists) {
    return status;
  }
  std::uint64_t size = 0;
  status = fs_->GetFileSize(log_path_, &size);
  if (!status.ok()) {
    return status;
  }
  std::unique_ptr<SequentialFile> file;
  status = fs_->NewSequentialFile(log_path_, &file);
  if (!status.ok()) {
    return status;
  }
  std::uint64_t offset = 0;
  while (size - offset >= kLogHeaderBytes) {
    std::string header;
    status = ReadSequential(file.get(), kLogHeaderBytes, &header);
    if (!status.ok()) {
      return status;
    }
    const auto length = ReadLittleEndian<std::uint32_t>(header.data() + 4U);
    if (length < kEntryHeaderBytes) {
      return Status::Corruption("Raft 日志负载长度非法", log_path_);
    }
    if (size - offset < kRecordHeaderBytes) {
      break;  // 固定条目头部尚未写完。
    }
    std::string fixed;
    status = ReadSequential(file.get(), kEntryHeaderBytes, &fixed);
    if (!status.ok()) {
      return status;
    }
    RaftLogEntry entry;
    entry.index = ReadLittleEndian<std::uint64_t>(fixed.data());
    entry.term = ReadLittleEndian<std::uint64_t>(fixed.data() + 8U);
    const auto command_bytes = ReadLittleEndian<std::uint32_t>(fixed.data() + 16U);
    if (command_bytes != length - kEntryHeaderBytes ||
        LastIndex() == std::numeric_limits<std::uint64_t>::max() ||
        entry.index != LastIndex() + 1U) {
      return Status::Corruption("Raft 日志长度不匹配或索引不连续", log_path_);
    }
    if (length > size - offset - kLogHeaderBytes) {
      bool following_record = false;
      status = HasFollowingRecord(fs_.get(), log_path_, offset, size,
                                   entry.index, &following_record);
      if (!status.ok()) {
        return status;
      }
      if (following_record) {
        return Status::Corruption("Raft 日志中间长度损坏", log_path_);
      }
      break;  // 长度关系正确、无后续合法帧，才允许按负载半写处理。
    }
    status = ReadSequential(file.get(), command_bytes, &entry.command);
    if (!status.ok()) {
      return status;
    }
    const auto actual_crc = crc32::Extend(crc32::Value(fixed), entry.command);
    if (ReadLittleEndian<std::uint32_t>(header.data()) != crc32::Mask(actual_crc)) {
      return Status::Corruption("Raft 日志 CRC32C 错误", log_path_);
    }
    entry_offsets_.push_back(offset);
    entries_.push_back(std::move(entry));
    offset += kLogHeaderBytes + static_cast<std::uint64_t>(length);
  }
  file.reset();
  if (offset != size) {
    status = fs_->TruncateFile(log_path_, offset);
    if (!status.ok()) {
      return status;
    }
  }
  log_bytes_ = offset;
  return Status::OK();
}

Status RaftLogStore::CheckWritable() const {
  if (log_file_ == nullptr) {
    return Status::IOError("RaftLogStore 已关闭", dir_);
  }
  return failure_;
}

Status RaftLogStore::SaveVoteState(std::uint64_t term,
                                   std::optional<std::uint32_t> voted_for) {
  Status status = CheckWritable();
  if (!status.ok()) {
    return status;
  }
  if (term < current_term_ ||
      (term == current_term_ && voted_for_.has_value() && voted_for != voted_for_)) {
    return Status::InvalidArgument("Raft 任期回退或同任期重复改票");
  }
  std::string bytes(kMetaBytes, '\0');
  std::memcpy(bytes.data(), kMetaMagic.data(), kMetaMagic.size());
  WriteLittleEndian(bytes.data() + 8U, term);
  WriteLittleEndian(bytes.data() + 16U,
                    static_cast<std::uint8_t>(voted_for.has_value()));
  WriteLittleEndian(bytes.data() + 17U, voted_for.value_or(0));
  WriteLittleEndian(bytes.data() + 21U,
                    crc32::Mask(crc32::Value(bytes.data(), 21U)));
  std::unique_ptr<WritableFile> file;
  status = fs_->NewWritableFile(temp_path_, &file);
  if (!status.ok()) {
    return status;
  }
  status = file->Append(bytes);
  if (status.ok()) {
    status = file->Sync();
  }
  const Status close_status = file->Close();
  if (status.ok()) {
    status = close_status;
  }
  if (!status.ok()) {
    return status;  // rename 前失败仅留下临时文件，旧元数据仍然有效，可直接重试。
  }
  status = fs_->RenameFile(temp_path_, meta_path_);
  if (!status.ok()) {
    return status;
  }
  status = fs_->SyncDir(dir_);
  if (!status.ok()) {
    failure_ = status;  // rename 已完成但持久性不确定，禁止旧内存继续覆盖磁盘。
    return status;
  }
  current_term_ = term;
  voted_for_ = voted_for;
  return Status::OK();
}

Status RaftLogStore::AppendEntries(const std::vector<RaftLogEntry>& entries) {
  Status status = CheckWritable();
  if (!status.ok() || entries.empty()) {
    return status;
  }
  std::uint64_t expected = LastIndex();
  std::uint64_t next_offset = log_bytes_;
  std::vector<std::uint64_t> offsets;
  offsets.reserve(entries.size());
  for (const auto& entry : entries) {
    if (expected == std::numeric_limits<std::uint64_t>::max() ||
        entry.index != expected + 1U ||
        entry.command.size() > std::numeric_limits<std::uint32_t>::max() -
                                   kEntryHeaderBytes ||
        entry.command.size() > std::numeric_limits<std::size_t>::max() -
                                   kRecordHeaderBytes) {
      return Status::InvalidArgument("Raft 日志索引不连续或命令长度超限");
    }
    const std::uint64_t record_bytes = kRecordHeaderBytes +
                                      static_cast<std::uint64_t>(entry.command.size());
    if (record_bytes > std::numeric_limits<std::uint64_t>::max() - next_offset) {
      return Status::InvalidArgument("Raft 日志文件偏移溢出");
    }
    offsets.push_back(next_offset);
    next_offset += record_bytes;
    expected = entry.index;
  }
  if (entries.size() > entries_.max_size() - entries_.size() ||
      offsets.size() > entry_offsets_.max_size() - entry_offsets_.size()) {
    return Status::InvalidArgument("Raft 日志条目数量超限");
  }
  // 写盘前按 1.5 倍扩容，避免逐条追加时反复搬移整个数组。
  // 上面已检查所需总量，这里再限制额外增长量，防止越过 max_size()。
  const auto reserve_for_append = [](auto& items, std::size_t added) {
    const auto required = items.size() + added;
    const auto capacity = items.capacity();
    if (required <= capacity) return;
    const auto growth = std::min(capacity / 2U, items.max_size() - capacity);
    items.reserve(std::max(required, capacity + growth));
  };
  std::vector<RaftLogEntry> staged(entries);
  reserve_for_append(entries_, staged.size());
  reserve_for_append(entry_offsets_, offsets.size());
  for (const auto& entry : staged) {
    status = log_file_->Append(EncodeLogRecord(entry));
    if (!status.ok()) {
      failure_ = status;
      return status;
    }
  }
  status = log_file_->Sync();
  if (!status.ok()) {
    failure_ = status;
    return status;
  }
  entries_.insert(entries_.end(), std::make_move_iterator(staged.begin()),
                   std::make_move_iterator(staged.end()));
  entry_offsets_.insert(entry_offsets_.end(), offsets.begin(), offsets.end());
  log_bytes_ = next_offset;
  return Status::OK();
}

Status RaftLogStore::TruncateSuffix(std::uint64_t from_index) {
  if (from_index == 0) {
    return Status::InvalidArgument("Raft 日志截断索引不能为零");
  }
  Status status = CheckWritable();
  if (!status.ok() || from_index > LastIndex()) {
    return status;
  }
  const auto keep_count = static_cast<std::size_t>(from_index - 1U);
  const std::uint64_t target = entry_offsets_[keep_count];
  status = log_file_->Truncate(target);
  if (status.ok()) {
    status = log_file_->Sync();
  }
  if (!status.ok()) {
    failure_ = status;
    return status;
  }
  entries_.resize(keep_count);
  entry_offsets_.resize(keep_count);
  log_bytes_ = target;
  return Status::OK();
}

std::uint64_t RaftLogStore::CurrentTerm() const noexcept { return current_term_; }

std::optional<std::uint32_t> RaftLogStore::VotedFor() const noexcept {
  return voted_for_;
}

std::uint64_t RaftLogStore::LastIndex() const noexcept {
  return entries_.empty() ? 0 : entries_.back().index;
}

std::uint64_t RaftLogStore::LastTerm() const noexcept {
  return entries_.empty() ? 0 : entries_.back().term;
}

std::uint64_t RaftLogStore::TermAt(std::uint64_t index) const noexcept {
  return index == 0 || index > LastIndex()
             ? 0 : entries_[static_cast<std::size_t>(index - 1U)].term;
}

bool RaftLogStore::GetEntry(std::uint64_t index, RaftLogEntry* out) const {
  if (out == nullptr || index == 0 || index > LastIndex()) {
    return false;
  }
  *out = entries_[static_cast<std::size_t>(index - 1U)];
  return true;
}

std::vector<RaftLogEntry> RaftLogStore::EntriesFrom(std::uint64_t start_index,
                                                  std::size_t max_count) const {
  start_index = std::max<std::uint64_t>(start_index, 1U);
  if (start_index > LastIndex()) {
    return {};
  }
  const auto begin = static_cast<std::size_t>(start_index - 1U);
  const std::size_t count = max_count == 0 ? entries_.size() - begin
      : std::min(max_count, entries_.size() - begin);
  std::vector<RaftLogEntry> result;
  result.reserve(count);
  for (std::size_t i = 0; i < count; ++i) {
    result.push_back(entries_[begin + i]);
  }
  return result;
}

Status RaftLogStore::Close() {
  Status status;
  if (log_file_) {
    status = log_file_->Close();
    log_file_.reset();
    if (!failure_.ok()) status = failure_;
  }
  // Open 在创建写句柄前也可能失败，析构时仍需归还目录锁。
  dir_lock_.reset();
  return status;
}

}  // 命名空间 nexuskv
