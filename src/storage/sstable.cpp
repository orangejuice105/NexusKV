#include "nexuskv/storage/sstable.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>

#include "nexuskv/common/crc32.h"
#include "nexuskv/storage/block_cache.h"

namespace nexuskv {
namespace {

constexpr std::size_t kFooterSize = 48U;
constexpr std::size_t kCrcSize = 4U;
constexpr std::uint64_t kMaxBlockSize =
    std::numeric_limits<std::uint32_t>::max();

// 整数先拆成字节，再 memcpy 到字符缓冲区，完全不依赖主机端序或对齐。
template <typename UInt>
void AppendFixed(std::string* dst, UInt value) {
  std::array<unsigned char, sizeof(UInt)> bytes{};
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    bytes[i] = static_cast<unsigned char>((value >> (8U * i)) & 0xffU);
  }
  const std::size_t start = dst->size();
  dst->resize(start + bytes.size());
  std::memcpy(dst->data() + start, bytes.data(), bytes.size());
}

// 调用方先检查长度；不把未对齐的字符串存储解释成整数对象。
template <typename UInt>
UInt DecodeFixed(const char* data) noexcept {
  std::array<unsigned char, sizeof(UInt)> bytes{};
  std::memcpy(bytes.data(), data, bytes.size());
  UInt value = 0;
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    value |= static_cast<UInt>(bytes[i]) << (8U * i);
  }
  return value;
}

std::string EncodeHandle(const BlockHandle& handle) {
  std::string result;
  AppendFixed(&result, handle.offset);
  AppendFixed(&result, handle.size);
  return result;
}

BlockHandle DecodeHandle(const char* data) noexcept {
  return {DecodeFixed<std::uint64_t>(data),
          DecodeFixed<std::uint64_t>(data + 8U)};
}

// 用减法检查物理边界，避免 offset + size + 4 在损坏输入下溢出。
bool HandleFits(const BlockHandle& handle, std::uint64_t limit) noexcept {
  return handle.offset <= limit && limit - handle.offset >= kCrcSize &&
         handle.size <= limit - handle.offset - kCrcSize &&
         handle.size <= std::numeric_limits<std::size_t>::max() - kCrcSize;
}

// 追加前同时限制正文总长、条目数和变长字段，保证偏移可用 uint32 表达。
Status AppendEntry(std::string* entries, std::vector<std::uint32_t>* offsets,
                   std::string_view key, std::string_view value) {
  if (key.size() > kMaxBlockSize || value.size() > kMaxBlockSize ||
      offsets->size() >= kMaxBlockSize ||
      static_cast<std::uint64_t>(entries->size()) + 8U + key.size() +
              value.size() + (offsets->size() + 1U) * 4ULL + 4U >
          kMaxBlockSize) {
    return Status::InvalidArgument("SSTable 块或键值超过 uint32 编码范围");
  }
  offsets->push_back(static_cast<std::uint32_t>(entries->size()));
  AppendFixed(entries, static_cast<std::uint32_t>(key.size()));
  AppendFixed(entries, static_cast<std::uint32_t>(value.size()));
  entries->append(key);
  entries->append(value);
  return Status::OK();
}

std::string FinishBlock(std::string_view entries,
                        const std::vector<std::uint32_t>& offsets) {
  std::string body(entries);
  for (const std::uint32_t offset : offsets) {
    AppendFixed(&body, offset);
  }
  AppendFixed(&body, static_cast<std::uint32_t>(offsets.size()));
  return body;
}

// 以下块访问器只接受已经通过 ValidateBlock 的正文，避免在二分循环中重复解析。
std::uint32_t EntryCount(std::string_view block) noexcept {
  return DecodeFixed<std::uint32_t>(block.data() + block.size() - 4U);
}

struct EntryView {
  std::string_view key;
  std::string_view value;
};

EntryView EntryAt(std::string_view block, std::uint32_t index) noexcept {
  const std::size_t offsets_start =
      block.size() - 4U - static_cast<std::size_t>(EntryCount(block)) * 4U;
  const auto offset = DecodeFixed<std::uint32_t>(
      block.data() + offsets_start + static_cast<std::size_t>(index) * 4U);
  const char* entry = block.data() + offset;
  const auto key_size = DecodeFixed<std::uint32_t>(entry);
  const auto value_size = DecodeFixed<std::uint32_t>(entry + 4U);
  return {{entry + 8U, key_size}, {entry + 8U + key_size, value_size}};
}

// 校验偏移连续、长度精确、内部键合法且严格有序；空块只能是四字节零。
// 即使关闭 CRC，也必须完成结构校验，以免损坏偏移导致越界访问。
Status ValidateBlock(std::string_view block, bool is_index) {
  if (block.size() < 4U || block.size() > kMaxBlockSize) {
    return Status::Corruption("SSTable 块正文长度非法");
  }
  const std::uint32_t count = EntryCount(block);
  if (count > (block.size() - 4U) / 4U) {
    return Status::Corruption("SSTable 偏移数组越界");
  }
  const std::size_t offsets_start = block.size() - 4U - count * 4ULL;
  std::size_t expected_offset = 0;
  std::string_view previous;
  for (std::uint32_t i = 0; i < count; ++i) {
    const auto offset = DecodeFixed<std::uint32_t>(
        block.data() + offsets_start + static_cast<std::size_t>(i) * 4U);
    if (offset != expected_offset || offset > offsets_start ||
        offsets_start - offset < 8U) {
      return Status::Corruption("SSTable 条目偏移非法");
    }
    const char* entry = block.data() + offset;
    const auto key_size = DecodeFixed<std::uint32_t>(entry);
    const auto value_size = DecodeFixed<std::uint32_t>(entry + 4U);
    const std::size_t remaining = offsets_start - offset - 8U;
    if (key_size > remaining || value_size > remaining - key_size) {
      return Status::Corruption("SSTable 条目键值长度越界");
    }
    const std::string_view key(entry + 8U, key_size);
    ParsedInternalKey parsed;
    if (!InternalKey::DecodeFrom(key, &parsed) ||
        (i != 0U && InternalKeyComparator::CompareEncoded(previous, key) >= 0) ||
        (is_index && value_size != 16U) ||
        (!is_index && parsed.type == ValueType::kDelete && value_size != 0U)) {
      return Status::Corruption("SSTable 内部键、排序或条目值非法");
    }
    previous = key;
    expected_offset = static_cast<std::size_t>(offset) + 8U + key_size + value_size;
  }
  if (expected_offset != offsets_start) {
    return Status::Corruption("SSTable 条目区存在多余字节");
  }
  return Status::OK();
}

std::uint32_t LowerBound(std::string_view block, std::string_view target) {
  std::uint32_t left = 0;
  std::uint32_t right = EntryCount(block);
  while (left < right) {
    const std::uint32_t middle = left + (right - left) / 2U;
    if (InternalKeyComparator::CompareEncoded(EntryAt(block, middle).key,
                                             target) < 0) {
      left = middle + 1U;
    } else {
      right = middle;
    }
  }
  return left;
}

// 每次读取正文及 CRC，仅发出一次随机读；短读属于文件截断而非正常 EOF。
Status ReadBlock(const RandomAccessFile& file, const BlockHandle& handle,
                 bool verify_checksums,
                 std::shared_ptr<const std::string>* result) {
  result->reset();
  if (handle.size > std::numeric_limits<std::size_t>::max() - kCrcSize) {
    return Status::Corruption("SSTable 块长度无法表示");
  }
  auto bytes = std::make_shared<std::string>();
  const std::size_t body_size = static_cast<std::size_t>(handle.size);
  Status status = file.Read(handle.offset, body_size + kCrcSize, bytes.get());
  if (!status.ok()) {
    return status;
  }
  if (bytes->size() != body_size + kCrcSize) {
    return Status::Corruption("SSTable 块被截断");
  }
  if (verify_checksums &&
      DecodeFixed<std::uint32_t>(bytes->data() + body_size) !=
          crc32::Mask(crc32::Value(bytes->data(), body_size))) {
    return Status::Corruption("SSTable 块 CRC32C 不匹配");
  }
  bytes->resize(body_size);
  *result = std::move(bytes);
  return Status::OK();
}

}  // 匿名命名空间

SstableBuilder::SstableBuilder(std::unique_ptr<WritableFile> file,
                               const SstableBuildOptions& options)
    : file_(std::move(file)), options_(options),
      bloom_builder_(options.bloom_bits_per_key) {
  if (!file_ || options_.block_size < 256U) {
    status_ = Status::InvalidArgument("SSTable 文件不能为空且块大小不得小于 256");
  }
}

SstableBuilder::~SstableBuilder() { Abandon(); }

Status SstableBuilder::Add(const InternalKey& key, std::string_view value) {
  if (closed_) {
    return Status::InvalidArgument("SSTable 构建器已经结束");
  }
  if (!status_.ok()) {
    return status_;
  }
  if (key.seq_no() > kMaxSequenceNumber ||
      (key.type() != ValueType::kPut && key.type() != ValueType::kDelete) ||
      key.user_key().size() > kMaxBlockSize - 8U ||
      value.size() > kMaxBlockSize ||
      (key.type() == ValueType::kDelete && !value.empty()) ||
      (entry_count_ != 0U && InternalKeyComparator::Compare(last_key_, key) >= 0) ||
      entry_count_ == std::numeric_limits<std::uint64_t>::max()) {
    return Status::InvalidArgument("SSTable 键值非法、重复或未按内部键严格递增");
  }
  const std::string encoded = key.Encode();
  Status status = AppendEntry(&data_entries_, &data_offsets_, encoded, value);
  if (!status.ok()) {
    return status;
  }
  bloom_builder_.AddKey(key.user_key());
  if (entry_count_ == 0U) {
    smallest_key_ = key;
  }
  last_key_ = key;
  ++entry_count_;
  // 计入正文尾部和物理 CRC；单条超阈值记录允许独占一个较大的块。
  if (data_entries_.size() + data_offsets_.size() * 4ULL + 8U >=
      options_.block_size) {
    status_ = FlushDataBlock();
  }
  return status_;
}

Status SstableBuilder::WriteBlock(std::string_view body, BlockHandle* handle) {
  if (offset_ > std::numeric_limits<std::uint64_t>::max() - kCrcSize ||
      body.size() > std::numeric_limits<std::uint64_t>::max() - offset_ - kCrcSize) {
    return Status::InvalidArgument("SSTable 文件长度溢出");
  }
  std::string physical(body);
  AppendFixed(&physical, crc32::Mask(crc32::Value(body)));
  Status status = file_->Append(physical);
  if (status.ok()) {
    *handle = {offset_, static_cast<std::uint64_t>(body.size())};
    offset_ += physical.size();
  }
  return status;
}

Status SstableBuilder::FlushDataBlock() {
  if (data_offsets_.empty()) {
    return Status::OK();
  }
  BlockHandle handle;
  Status status = WriteBlock(FinishBlock(data_entries_, data_offsets_), &handle);
  if (status.ok()) {
    // 索引必须保存完整内部键；仅保存 user_key 会漏掉跨块的历史版本。
    status = AppendEntry(&index_entries_, &index_offsets_, last_key_.Encode(),
                         EncodeHandle(handle));
  }
  if (status.ok()) {
    data_entries_.clear();
    data_offsets_.clear();
  }
  return status;
}

Status SstableBuilder::Finish(SstableMetadata* metadata) {
  if (closed_) {
    return Status::InvalidArgument("SSTable 构建器已经结束");
  }
  closed_ = true;
  BlockHandle filter_handle;
  BlockHandle index_handle;
  if (status_.ok()) {
    status_ = FlushDataBlock();
  }
  if (status_.ok() && entry_count_ != 0U && options_.bloom_bits_per_key != 0U) {
    try {
      status_ = WriteBlock(bloom_builder_.Finish(), &filter_handle);
    } catch (const std::length_error&) {
      status_ = Status::InvalidArgument("SSTable 布隆过滤器长度溢出");
    }
  }
  if (status_.ok()) {
    status_ = WriteBlock(FinishBlock(index_entries_, index_offsets_), &index_handle);
  }
  if (status_.ok()) {
    std::string footer = EncodeHandle(index_handle) + EncodeHandle(filter_handle);
    AppendFixed(&footer, std::uint64_t{0});
    AppendFixed(&footer, kSstableMagicNumber);
    if (offset_ > std::numeric_limits<std::uint64_t>::max() - kFooterSize) {
      status_ = Status::InvalidArgument("SSTable 页脚位置溢出");
    } else {
      status_ = file_->Append(footer);
      if (status_.ok()) {
        offset_ += footer.size();
        status_ = file_->Sync();
      }
    }
  }
  // 任一步失败也关闭句柄，但优先保留最早错误，不发布半成品元数据。
  if (file_) {
    Status close_status = file_->Close();
    if (status_.ok()) {
      status_ = std::move(close_status);
    }
  }
  if (status_.ok() && metadata != nullptr) {
    *metadata = {offset_, entry_count_,
                 static_cast<std::uint64_t>(index_offsets_.size()),
                 smallest_key_, last_key_};
  }
  return status_;
}

void SstableBuilder::Abandon() noexcept {
  if (!closed_) {
    closed_ = true;
    if (file_) {
      // 析构及显式放弃均不得传播异常；正常错误无法通过 void 接口返回。
      try {
        (void)file_->Close();
      } catch (...) {
      }
    }
  }
}

std::uint64_t SstableBuilder::EntryCount() const noexcept { return entry_count_; }

Status SstableReader::Open(std::shared_ptr<FileSystem> fs, const std::string& path,
                           std::unique_ptr<SstableReader>* out,
                           bool verify_checksums,
                           std::shared_ptr<ShardedLruCache> block_cache) {
  if (out == nullptr) {
    return Status::InvalidArgument("SSTable 读取器输出指针为空");
  }
  out->reset();
  if (!fs || path.empty()) {
    return Status::InvalidArgument("SSTable 文件系统或路径为空");
  }
  std::unique_ptr<SstableReader> reader(new SstableReader());
  reader->fs_ = std::move(fs);
  Status status = reader->fs_->GetFileSize(path, &reader->file_size_);
  if (!status.ok()) {
    return status;
  }
  if (reader->file_size_ < kFooterSize) {
    return Status::Corruption("SSTable 小于固定页脚长度");
  }
  status = reader->fs_->NewRandomAccessFile(path, &reader->file_);
  if (!status.ok()) {
    return status;
  }
  const std::uint64_t footer_start = reader->file_size_ - kFooterSize;
  std::string footer;
  status = reader->file_->Read(footer_start, kFooterSize, &footer);
  if (!status.ok()) {
    return status;
  }
  if (footer.size() != kFooterSize ||
      DecodeFixed<std::uint64_t>(footer.data() + 40U) != kSstableMagicNumber ||
      DecodeFixed<std::uint64_t>(footer.data() + 32U) != 0U) {
    return Status::Corruption("SSTable 页脚截断、魔数或保留字段非法");
  }
  const BlockHandle index_handle = DecodeHandle(footer.data());
  const BlockHandle filter_handle = DecodeHandle(footer.data() + 16U);
  const bool has_filter = filter_handle.offset != 0U || filter_handle.size != 0U;
  if (!HandleFits(index_handle, footer_start) || index_handle.size < 4U ||
      index_handle.size > kMaxBlockSize ||
      index_handle.offset + index_handle.size + kCrcSize != footer_start ||
      (has_filter &&
       (!HandleFits(filter_handle, index_handle.offset) || filter_handle.size < 9U ||
        filter_handle.offset + filter_handle.size + kCrcSize != index_handle.offset))) {
    return Status::Corruption("SSTable 页脚块句柄越界或物理布局非法");
  }
  status = ReadBlock(*reader->file_, index_handle, verify_checksums,
                     &reader->index_block_);
  if (!status.ok()) {
    return status;
  }
  status = ValidateBlock(*reader->index_block_, true);
  if (!status.ok()) {
    return status;
  }
  const std::uint32_t count = EntryCount(*reader->index_block_);
  const std::uint64_t data_end = has_filter ? filter_handle.offset : index_handle.offset;
  std::uint64_t expected_offset = 0;
  for (std::uint32_t i = 0; i < count; ++i) {
    const BlockHandle handle = DecodeHandle(EntryAt(*reader->index_block_, i).value.data());
    if (!HandleFits(handle, data_end) || handle.size < 4U ||
        handle.size > kMaxBlockSize || handle.offset != expected_offset) {
      return Status::Corruption("SSTable 数据块句柄越界、重叠或不连续");
    }
    reader->data_handles_.push_back(handle);
    expected_offset = handle.offset + handle.size + kCrcSize;
  }
  if (expected_offset != data_end || (count == 0U && has_filter)) {
    return Status::Corruption("SSTable 数据区与索引不一致");
  }
  if (has_filter) {
    std::shared_ptr<const std::string> filter;
    status = ReadBlock(*reader->file_, filter_handle, verify_checksums, &filter);
    if (!status.ok()) {
      return status;
    }
    const auto probes = static_cast<unsigned char>(filter->back());
    if (probes == 0U || probes > 30U) {
      return Status::Corruption("SSTable 布隆过滤器哈希次数非法");
    }
    reader->filter_block_ = *filter;
  }
  // 仅为成功打开的读取器分配身份，索引块和过滤块始终沿用原有读取路径。
  if (block_cache != nullptr) {
    reader->block_cache_ = std::move(block_cache);
    reader->cache_id_ = reader->block_cache_->NewId();
  }
  *out = std::move(reader);
  return Status::OK();
}

std::size_t SstableReader::FindIndex(std::string_view encoded_target) const {
  return LowerBound(*index_block_, encoded_target);
}

Status SstableReader::ReadDataBlock(
    const BlockHandle& handle, const ReadOptions& options,
    std::shared_ptr<const std::string>* block_data) const {
  // fill_cache 只控制填充，扫描仍可复用已校验的热点块，命中时无需读盘。
  if (block_cache_ != nullptr) {
    auto cached = block_cache_->Lookup(cache_id_, handle.offset);
    if (cached) {
      *block_data = std::move(cached);
      return Status::OK();
    }
  }
  Status status = ReadBlock(*file_, handle, options.verify_checksums, block_data);
  if (!status.ok()) {
    return status;
  }
  status = ValidateBlock(**block_data, false);
  if (!status.ok()) {
    block_data->reset();
    return status;
  }
  const std::string_view block = **block_data;
  // 同时核对分块边界，防止结构合法但键范围被损坏的块破坏全表顺序。
  const auto position = std::lower_bound(
      data_handles_.begin(), data_handles_.end(), handle.offset,
      [](const BlockHandle& item, std::uint64_t offset) { return item.offset < offset; });
  const auto index = static_cast<std::uint32_t>(position - data_handles_.begin());
  const std::uint32_t count = EntryCount(block);
  if (position == data_handles_.end() || count == 0U ||
      EntryAt(block, count - 1U).key != EntryAt(*index_block_, index).key ||
      (index != 0U && InternalKeyComparator::CompareEncoded(
                          EntryAt(*index_block_, index - 1U).key,
                          EntryAt(block, 0U).key) >= 0)) {
    block_data->reset();
    return Status::Corruption("SSTable 数据块键范围与索引不一致");
  }
  // 完成 CRC、结构和键范围校验后才能填充，关闭 CRC 的读取不得污染共享缓存。
  if (block_cache_ != nullptr && options.fill_cache && options.verify_checksums) {
    block_cache_->Insert(cache_id_, handle.offset, *block_data);
  }
  return Status::OK();
}

Status SstableReader::Get(const ReadOptions& options, std::string_view user_key,
                          std::uint64_t snapshot_seq, LookupResult* result,
                          std::string* value) const {
  if (result == nullptr) {
    return Status::InvalidArgument("SSTable 查询结果指针为空");
  }
  *result = LookupResult::kNotPresent;
  // 过滤器和索引均常驻内存，此分支不访问文件系统。
  if (HasBloomFilter() && !BloomFilter::MayContain(user_key, filter_block_)) {
    return Status::OK();
  }
  const std::string lookup = InternalKey::EncodeLookupKey(user_key, snapshot_seq);
  const std::size_t index = FindIndex(lookup);
  if (index == data_handles_.size()) {
    return Status::OK();
  }
  std::shared_ptr<const std::string> block;
  Status status = ReadDataBlock(data_handles_[index], options, &block);
  if (!status.ok()) {
    return status;
  }
  const std::uint32_t entry_index = LowerBound(*block, lookup);
  if (entry_index == EntryCount(*block)) {
    return Status::OK();
  }
  const EntryView entry = EntryAt(*block, entry_index);
  ParsedInternalKey parsed;
  (void)InternalKey::DecodeFrom(entry.key, &parsed);
  if (parsed.user_key != user_key) {
    return Status::OK();
  }
  if (parsed.type == ValueType::kDelete) {
    *result = LookupResult::kDeleted;
    if (value != nullptr) {
      value->clear();
    }
  } else {
    *result = LookupResult::kFound;
    if (value != nullptr) {
      value->assign(entry.value);
    }
  }
  return Status::OK();
}

SstableReader::Iterator::Iterator(const SstableReader* reader,
                                 const ReadOptions& options)
    : reader_(reader), options_(options) {}

bool SstableReader::Iterator::Valid() const noexcept {
  return status_.ok() && block_ && entry_index_ < EntryCount(*block_);
}

const Status& SstableReader::Iterator::status() const noexcept { return status_; }

bool SstableReader::Iterator::LoadBlock(std::size_t index) {
  block_.reset();
  block_index_ = index;
  entry_index_ = 0;
  if (index >= reader_->data_handles_.size()) {
    return false;
  }
  status_ = reader_->ReadDataBlock(reader_->data_handles_[index], options_, &block_);
  return status_.ok();
}

void SstableReader::Iterator::UpdateKey() {
  if (Valid()) {
    status_ = InternalKey::Decode(encoded_key(), &key_);
  }
}

void SstableReader::Iterator::SeekToFirst() {
  status_ = Status::OK();
  if (LoadBlock(0U)) {
    UpdateKey();
  }
}

void SstableReader::Iterator::Seek(const InternalKey& target) {
  SeekEncoded(target.Encode());
}

void SstableReader::Iterator::SeekEncoded(std::string_view encoded_target) {
  // 先复制再释放旧块，支持把自身 encoded_key() 视图作为定位参数。
  const std::string target(encoded_target);
  block_.reset();
  status_ = Status::OK();
  ParsedInternalKey parsed;
  if (!InternalKey::DecodeFrom(target, &parsed)) {
    status_ = Status::InvalidArgument("SSTable 迭代定位需要合法内部键编码");
    return;
  }
  if (LoadBlock(reader_->FindIndex(target))) {
    entry_index_ = LowerBound(*block_, target);
    UpdateKey();
  }
}

void SstableReader::Iterator::Next() {
  if (!Valid()) {
    return;
  }
  ++entry_index_;
  if (entry_index_ == EntryCount(*block_)) {
    if (!LoadBlock(block_index_ + 1U)) {
      return;
    }
  }
  UpdateKey();
}

std::string_view SstableReader::Iterator::encoded_key() const {
  assert(Valid());
  return EntryAt(*block_, entry_index_).key;
}

const InternalKey& SstableReader::Iterator::key() const {
  assert(Valid());
  return key_;
}

ParsedInternalKey SstableReader::Iterator::parsed_key() const {
  ParsedInternalKey parsed;
  (void)InternalKey::DecodeFrom(encoded_key(), &parsed);
  return parsed;
}

std::string_view SstableReader::Iterator::value() const {
  assert(Valid());
  return EntryAt(*block_, entry_index_).value;
}

std::unique_ptr<SstableReader::Iterator> SstableReader::NewIterator(
    const ReadOptions& options) const {
  return std::unique_ptr<Iterator>(new Iterator(this, options));
}

std::uint64_t SstableReader::FileSize() const noexcept { return file_size_; }
bool SstableReader::HasBloomFilter() const noexcept { return !filter_block_.empty(); }
std::size_t SstableReader::DataBlockCount() const noexcept { return data_handles_.size(); }

}  // 命名空间 nexuskv
