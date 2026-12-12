// 帧头为 CRC(4B) + 负载长度(4B)，负载为类型(1B)、序号(8B)、两个长度(各4B)。
// CRC32C 只覆盖负载；Mask 与 LevelDB 一致，物理帧布局采用本项目规定的格式。
#include "nexuskv/storage/wal.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <string_view>
#include <utility>

#include "nexuskv/common/crc32.h"
#include "nexuskv/common/logger.h"

namespace nexuskv {
namespace {

constexpr std::size_t kFrameHeaderBytes = 8;
constexpr std::size_t kPayloadHeaderBytes = 17;
constexpr std::size_t kRecordHeaderBytes = kFrameHeaderBytes + kPayloadHeaderBytes;
constexpr std::size_t kScanWindowBytes = 64U * 1024U;

// 逐字节取低八位，再用 memcpy 保存字节表示，避开对齐和严格别名限制。
// 模板只在本文件以无符号的 uint32_t、uint64_t 实例化。
template <typename UInt>
void EncodeLittleEndian(char* destination, UInt value) {
  for (std::size_t index = 0; index < sizeof(UInt); ++index) {
    const auto byte = static_cast<unsigned char>(value & static_cast<UInt>(0xffU));
    std::memcpy(destination + index, &byte, 1);
    value >>= 8U;
  }
}

template <typename UInt>
UInt DecodeLittleEndian(const char* source) {
  UInt value = 0;
  for (std::size_t index = 0; index < sizeof(UInt); ++index) {
    unsigned char byte = 0;
    std::memcpy(&byte, source + index, 1);
    value |= static_cast<UInt>(byte) << static_cast<unsigned int>(index * 8U);
  }
  return value;
}

bool IsValidType(WalRecordType type) {
  return type == WalRecordType::kDelete || type == WalRecordType::kPut;
}

// 正常重放、半写判断和后续帧扫描共用同一套固定头校验，均只需读取前 17 字节。
struct PayloadHeader {
  WalRecordType type;
  std::uint32_t key_len;
  std::uint32_t val_len;

  bool IsValid(std::uint32_t payload_len) const {
    if (payload_len < kPayloadHeaderBytes || !IsValidType(type)) {
      return false;
    }
    // 先减固定头，再减 Key，避免两个 32 位长度相加回绕。
    const std::size_t body_bytes = payload_len - kPayloadHeaderBytes;
    return key_len <= body_bytes && val_len == body_bytes - key_len;
  }
};

PayloadHeader DecodePayloadHeader(const char* payload) {
  std::uint8_t type_byte = 0;
  std::memcpy(&type_byte, payload, 1);
  return {static_cast<WalRecordType>(type_byte),
          DecodeLittleEndian<std::uint32_t>(payload + 9),
          DecodeLittleEndian<std::uint32_t>(payload + 13)};
}

Status ValidateOptions(const WalOptions& options) {
  if (options.sync_policy != WalSyncPolicy::kSyncEveryWrite &&
      options.sync_policy != WalSyncPolicy::kPeriodicFlush) {
    return Status::InvalidArgument("WAL sync policy invalid");
  }
  if (options.sync_policy == WalSyncPolicy::kPeriodicFlush &&
      options.flush_interval_ms == 0 && options.flush_bytes_threshold == 0) {
    return Status::InvalidArgument("WAL periodic flush has no trigger");
  }
  return Status::OK();
}

// 顺序读和随机读都允许短读，因此循环补足。I/O 故障不能伪装成可截断的坏尾部。
template <typename Read>
Status ReadExactly(Read read, std::size_t length,
                   const std::string& path, std::string* result) {
  result->clear();
  while (result->size() < length) {
    std::string part;
    Status status = read(result->size(), length - result->size(), &part);
    if (!status.ok()) {
      return status;
    }
    if (part.empty() || part.size() > length - result->size()) {
      return Status::IOError("WAL file changed during recovery", path);
    }
    if (result->empty()) {
      *result = std::move(part);
    } else {
      result->append(part);
    }
  }
  return Status::OK();
}

Status ReadSequential(SequentialFile* file, std::size_t length,
                      const std::string& path, std::string* result) {
  return ReadExactly([file](std::size_t, std::size_t count, std::string* part) {
    return file->Read(count, part);
  }, length, path, result);
}

Status ReadAt(RandomAccessFile* file, std::uint64_t offset, std::size_t length,
              const std::string& path, std::string* result) {
  return ReadExactly([file, offset](std::size_t consumed, std::size_t count,
                                    std::string* part) {
    return file->Read(offset + consumed, count, part);
  }, length, path, result);
}

// 帧长不在 CRC 覆盖范围内。仅在疑似坏尾部时逐字节寻找后续合法帧，不能信任坏帧的边界。
Status HasFollowingWalRecord(FileSystem* fs, const std::string& path,
                             std::uint64_t start_offset, std::uint64_t file_size,
                             bool* found) {
  *found = false;
  std::unique_ptr<RandomAccessFile> file;
  Status status = fs->NewRandomAccessFile(path, &file);
  if (!status.ok()) {
    return status;
  }
  std::uint64_t cursor = start_offset + 1U;
  while (file_size - cursor >= kRecordHeaderBytes) {
    const auto count = static_cast<std::size_t>(
        std::min<std::uint64_t>(file_size - cursor, kScanWindowBytes));
    std::string block;
    status = ReadAt(file.get(), cursor, count, path, &block);
    if (!status.ok()) {
      return status;
    }
    for (std::size_t i = 0; i + kRecordHeaderBytes <= block.size(); ++i) {
      const char* const header = block.data() + i;
      const auto length = DecodeLittleEndian<std::uint32_t>(header + 4);
      const std::uint64_t pos = cursor + i;
      const char* const payload = header + kFrameHeaderBytes;
      if (length < kPayloadHeaderBytes ||
          length > file_size - pos - kFrameHeaderBytes ||
          !DecodePayloadHeader(payload).IsValid(length)) {
        continue;
      }

      // 先利用窗口内的负载，跨窗口时分段续算 CRC，避免按可疑长度分配大块内存。
      std::size_t checked = std::min<std::size_t>(
          length, block.size() - i - kFrameHeaderBytes);
      std::uint32_t crc = crc32::Value(payload, checked);
      while (checked < length) {
        std::string part;
        const std::size_t bytes = std::min(kScanWindowBytes, length - checked);
        status = ReadAt(file.get(), pos + kFrameHeaderBytes + checked, bytes,
                        path, &part);
        if (!status.ok()) {
          return status;
        }
        crc = crc32::Extend(crc, part);
        checked += bytes;
      }
      if (crc32::Unmask(DecodeLittleEndian<std::uint32_t>(header)) == crc) {
        *found = true;
        return Status::OK();
      }
    }
    // 重叠 24 字节，保证恰好跨过窗口边界的帧头和负载固定头也能完整校验。
    cursor += block.size() - (kRecordHeaderBytes - 1U);
  }
  return Status::OK();
}

}  // namespace

WalOptions WalOptions::FromDbOptions(const DbOptions& db_options,
                                      AsyncLogger* wal_logger) {
  WalOptions options;
  options.sync_policy = db_options.wal_sync_policy;
  options.flush_interval_ms = db_options.wal_flush_interval_ms;
  options.flush_bytes_threshold = db_options.wal_flush_bytes_threshold;
  options.logger = wal_logger;
  return options;
}

WalWriter::WalWriter(std::shared_ptr<FileSystem> fs, std::string path,
                     const WalOptions& options,
                     std::unique_ptr<WritableFile> file,
                     std::uint64_t file_offset)
    : fs_(std::move(fs)),
      path_(std::move(path)),
      options_(options),
      file_(std::move(file)),
      file_offset_(file_offset),
      last_sync_time_(std::chrono::steady_clock::now()) {}

WalWriter::~WalWriter() { static_cast<void>(Close()); }

Status WalWriter::Open(std::shared_ptr<FileSystem> fs, const std::string& path,
                       const WalOptions& options,
                       std::unique_ptr<WalWriter>* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("WAL writer output is null");
  }
  out->reset();
  if (path.empty()) {
    return Status::InvalidArgument("WAL path is empty");
  }
  Status status = ValidateOptions(options);
  if (!status.ok()) {
    return status;
  }
  if (fs == nullptr) {
    fs = NewPosixFileSystem();
  }
  std::unique_ptr<WritableFile> file;
  status = fs->NewAppendableFile(path, &file);
  if (!status.ok()) {
    return status;
  }
  std::uint64_t file_size = 0;
  status = fs->GetFileSize(path, &file_size);
  if (!status.ok()) {
    static_cast<void>(file->Close());
    return status;
  }
  // 构造函数私有，不能用在 std::make_unique 的内部访问路径中。
  out->reset(new WalWriter(std::move(fs), path, options, std::move(file), file_size));
  return Status::OK();
}

Status WalWriter::AppendRecord(const WalRecord& record, bool force_sync) {
  if (file_ == nullptr) {
    return Status::IOError("WAL writer is closed", path_);
  }
  if (!failure_.ok()) {
    return failure_;
  }
  if (!IsValidType(record.type)) {
    return Status::InvalidArgument("WAL record type invalid", path_);
  }
  constexpr auto kMaxLength = std::numeric_limits<std::uint32_t>::max();
  if (record.key.size() > kMaxLength || record.value.size() > kMaxLength) {
    return Status::InvalidArgument("WAL key or value too large", path_);
  }
  // 两个字段各自合法仍可能令总负载溢出；在 uint64_t 中求和后统一检查。
  const std::uint64_t payload_bytes =
      static_cast<std::uint64_t>(kPayloadHeaderBytes) +
      static_cast<std::uint64_t>(record.key.size()) +
      static_cast<std::uint64_t>(record.value.size());
  const std::uint64_t record_bytes = kFrameHeaderBytes + payload_bytes;
  if (payload_bytes > kMaxLength ||
      record_bytes > std::numeric_limits<std::size_t>::max() ||
      record_bytes > std::numeric_limits<std::uint64_t>::max() - file_offset_) {
    return Status::InvalidArgument("WAL record length overflow", path_);
  }

  // 只分配最终序列化帧；CRC 直接借用原始 Key/Value，不额外拼接整段负载。
  std::string frame(static_cast<std::size_t>(record_bytes), '\0');
  char* const payload = frame.data() + kFrameHeaderBytes;
  const auto type_byte = static_cast<std::uint8_t>(record.type);
  std::memcpy(payload, &type_byte, 1);
  EncodeLittleEndian(payload + 1, record.seq_no);
  EncodeLittleEndian(payload + 9, static_cast<std::uint32_t>(record.key.size()));
  EncodeLittleEndian(payload + 13, static_cast<std::uint32_t>(record.value.size()));
  std::uint32_t raw_crc = crc32::Extend(0, payload, kPayloadHeaderBytes);
  raw_crc = crc32::Extend(raw_crc, record.key);
  raw_crc = crc32::Extend(raw_crc, record.value);
  EncodeLittleEndian(frame.data(), crc32::Mask(raw_crc));
  EncodeLittleEndian(frame.data() + 4, static_cast<std::uint32_t>(payload_bytes));
  std::memcpy(payload + kPayloadHeaderBytes, record.key.data(), record.key.size());
  std::memcpy(payload + kPayloadHeaderBytes + record.key.size(),
              record.value.data(), record.value.size());

  Status status = file_->Append(frame);
  if (!status.ok()) {
    failure_ = status;
    return status;
  }
  file_offset_ += record_bytes;
  // 未同步字节始终不超过本次打开后写入的总字节，已由偏移上限检查防止溢出。
  pending_sync_bytes_ += record_bytes;
  if (force_sync || options_.sync_policy == WalSyncPolicy::kSyncEveryWrite) {
    return Sync();
  }
  status = file_->Flush();
  if (!status.ok()) {
    failure_ = status;
    return status;
  }
  const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - last_sync_time_)
                              .count();
  const bool bytes_due = options_.flush_bytes_threshold > 0 &&
                         pending_sync_bytes_ >= options_.flush_bytes_threshold;
  const bool time_due = options_.flush_interval_ms > 0 && elapsed_ms >= 0 &&
                        static_cast<std::uint64_t>(elapsed_ms) >=
                            options_.flush_interval_ms;
  return bytes_due || time_due ? Sync() : Status::OK();
}

Status WalWriter::Sync() {
  if (file_ == nullptr) {
    return Status::IOError("WAL writer is closed", path_);
  }
  if (!failure_.ok()) {
    return failure_;
  }
  Status status = file_->Sync();
  if (!status.ok()) {
    failure_ = status;
    return status;
  }
  pending_sync_bytes_ = 0;
  last_sync_time_ = std::chrono::steady_clock::now();
  return Status::OK();
}

Status WalWriter::Close() {
  if (file_ == nullptr) {
    return Status::OK();
  }
  Status status = failure_;
  if (status.ok() && pending_sync_bytes_ > 0) {
    status = Sync();
  }
  // 即使同步失败也释放句柄，且优先保留首次错误，避免把根因覆盖为关闭错误。
  Status close_status = file_->Close();
  file_.reset();
  return status.ok() ? close_status : status;
}

Status WalReader::Recover(
    std::shared_ptr<FileSystem> fs, const std::string& path,
    bool truncate_corrupted_tail, AsyncLogger* logger,
    const std::function<Status(const WalRecord&)>& on_record,
    WalRecoveryStats* stats) {
  WalRecoveryStats local_stats;
  WalRecoveryStats* const recovery = stats == nullptr ? &local_stats : stats;
  *recovery = WalRecoveryStats{};
  if (path.empty() || !on_record) {
    return Status::InvalidArgument("WAL recovery path or callback invalid", path);
  }
  if (fs == nullptr) {
    fs = NewPosixFileSystem();
  }
  std::uint64_t file_size = 0;
  Status status = fs->GetFileSize(path, &file_size);
  if (!status.ok()) {
    return status;
  }
  std::unique_ptr<SequentialFile> file;
  status = fs->NewSequentialFile(path, &file);
  if (!status.ok()) {
    return status;
  }
  std::uint64_t offset = 0;
  std::uint64_t valid_offset = 0;
  while (offset < file_size) {
    const std::uint64_t remaining = file_size - offset;
    if (remaining < kFrameHeaderBytes) {
      break;  // 帧头半写，只能是当前文件尾部。
    }
    std::string header;
    status = ReadSequential(file.get(), kFrameHeaderBytes, path, &header);
    if (!status.ok()) {
      return status;
    }
    const auto masked_crc = DecodeLittleEndian<std::uint32_t>(header.data());
    const auto payload_len = DecodeLittleEndian<std::uint32_t>(header.data() + 4);
    if (payload_len < kPayloadHeaderBytes) {
      if (remaining > kFrameHeaderBytes) {
        return Status::Corruption("WAL payload length invalid", path);
      }
      break;  // 坏长度的帧头恰好到 EOF，允许按尾部损坏处理。
    }
    if (payload_len > remaining - kFrameHeaderBytes) {
      if (remaining >= kRecordHeaderBytes) {
        std::string fixed;
        status = ReadSequential(file.get(), kPayloadHeaderBytes, path, &fixed);
        if (!status.ok()) {
          return status;
        }
        if (!DecodePayloadHeader(fixed.data()).IsValid(payload_len)) {
          return Status::Corruption("WAL payload length mismatch", path);
        }
      }
      break;  // 疑似半写，退出顺序重放后还要排除后续合法帧。
    }
    std::string payload;
    status = ReadSequential(file.get(), payload_len, path, &payload);
    if (!status.ok()) {
      return status;
    }
    const PayloadHeader fixed = DecodePayloadHeader(payload.data());
    const bool valid = fixed.IsValid(payload_len) &&
                       crc32::Unmask(masked_crc) == crc32::Value(payload);
    const std::uint64_t next_offset = offset + kFrameHeaderBytes + payload_len;
    if (!valid) {
      if (next_offset < file_size) {
        return Status::Corruption("WAL middle record corrupted", path);
      }
      break;  // 坏长度也可能恰好覆盖后续整帧并落在 EOF。
    }
    WalRecord record;
    record.type = fixed.type;
    record.seq_no = DecodeLittleEndian<std::uint64_t>(payload.data() + 1);
    record.key.assign(payload.data() + kPayloadHeaderBytes, fixed.key_len);
    record.value.assign(payload.data() + kPayloadHeaderBytes + fixed.key_len,
                        fixed.val_len);
    status = on_record(record);
    if (!status.ok()) {
      return status;  // 回调失败不是磁盘损坏，不允许因此改动文件。
    }
    offset = next_offset;
    valid_offset = offset;
    recovery->valid_bytes = valid_offset;
    ++recovery->records_recovered;
  }
  if (offset == file_size) {
    return Status::OK();  // 恰好 EOF，包括空文件，不属于截断恢复。
  }
  // 长度越过 EOF 或坏记录恰好止于 EOF 时统一复核，固定头半写也不能跳过。
  if (file_size - offset >= kFrameHeaderBytes) {
    bool found = false;
    status = HasFollowingWalRecord(fs.get(), path, offset, file_size, &found);
    if (!status.ok()) {
      return status;
    }
    if (found) {
      return Status::Corruption("WAL middle record length corrupted", path);
    }
  }
  if (!truncate_corrupted_tail) {
    return Status::Corruption("WAL tail corrupted", path);
  }
  file.reset();  // 先释放读取句柄，再对损坏尾部做物理截断。
  status = fs->TruncateFile(path, valid_offset);
  if (!status.ok()) {
    return status;
  }
  recovery->truncated_tail = true;
  recovery->truncated_bytes = file_size - valid_offset;
  if (logger != nullptr) {
    logger->Log(LogLevel::kWarn,
                "WAL tail truncated: path=" + path +
                    " old_size=" + std::to_string(file_size) +
                    " valid_offset=" + std::to_string(valid_offset));
  }
  return Status::OK();
}

}  // namespace nexuskv
