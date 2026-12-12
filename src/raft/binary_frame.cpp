// 使用明确的字节顺序和 memcpy 读写，避免未对齐访问、结构体填充与严格别名问题。
#include "nexuskv/raft/binary_frame.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

#include "nexuskv/common/crc32.h"

namespace nexuskv {
namespace {

// 只实例化无符号整数；先扩为 64 位再移位，避免窄整数提升导致转换告警。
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

bool ValidMessageType(RaftMsgType type) {
  return type == RaftMsgType::kRequestVoteReq ||
         type == RaftMsgType::kRequestVoteResp ||
         type == RaftMsgType::kAppendEntriesReq ||
         type == RaftMsgType::kAppendEntriesResp;
}

// 统一负载写入器：所有长度和累计大小都先检查，再分配或追加。
class PayloadWriter {
 public:
  template <typename UInt>
  void Number(UInt value) {
    if (!valid_ || sizeof(UInt) > kRaftMaxBodyBytes - bytes_.size()) {
      valid_ = false;
      return;
    }
    char encoded[sizeof(UInt)];
    WriteLittleEndian(encoded, value);
    bytes_.append(encoded, sizeof(encoded));
  }

  void Count(std::size_t count) {
    if (count > std::numeric_limits<std::uint32_t>::max()) {
      valid_ = false;
      return;
    }
    Number(static_cast<std::uint32_t>(count));
  }

  void String(std::string_view value) {
    Count(value.size());
    if (!valid_ || value.size() > kRaftMaxBodyBytes - bytes_.size()) {
      valid_ = false;
      return;
    }
    if (!value.empty()) {
      bytes_.append(value.data(), value.size());
    }
  }

  Status Finish(std::string* out) {
    if (out == nullptr) {
      return Status::InvalidArgument("Raft 编码输出指针为空");
    }
    if (!valid_) {
      return Status::InvalidArgument("Raft 负载或长度字段超限");
    }
    *out = std::move(bytes_);
    return Status::OK();
  }

 private:
  std::string bytes_;
  bool valid_ = true;
};

// 只在确认剩余字节足够后移动游标；解码失败时不修改调用方的对象。
class PayloadReader {
 public:
  explicit PayloadReader(std::string_view data)
      : remaining_(data), valid_(data.size() <= kRaftMaxBodyBytes) {}

  template <typename UInt>
  bool Number(UInt* value) {
    if (!valid_ || remaining_.size() < sizeof(UInt)) {
      return false;
    }
    *value = ReadLittleEndian<UInt>(remaining_.data());
    remaining_.remove_prefix(sizeof(UInt));
    return true;
  }

  bool Boolean(bool* value) {
    std::uint8_t byte = 0;
    if (!Number(&byte) || byte > 1U) {
      return false;
    }
    *value = byte != 0;
    return true;
  }

  bool String(std::string* value) {
    std::uint32_t length = 0;
    if (!Number(&length) || length > remaining_.size()) {
      return false;
    }
    value->assign(remaining_.data(), length);
    remaining_.remove_prefix(length);
    return true;
  }

  // 元素数量受实际剩余字节约束，防止恶意数量在 reserve 时造成巨量分配。
  bool Count(std::uint32_t* count, std::size_t minimum_element_bytes) {
    return Number(count) && *count <= remaining_.size() / minimum_element_bytes;
  }

  bool Done() const { return valid_ && remaining_.empty(); }

 private:
  std::string_view remaining_;
  bool valid_;
};

Status BadPayload() {
  return Status::Corruption("Raft 负载截断、字段非法、超限或包含多余尾部字节");
}

}  // 匿名命名空间

Status EncodeBinaryFrame(const BinaryFrame& frame, std::string* out) {
  if (out == nullptr || !ValidMessageType(frame.type) ||
      frame.payload.size() > kRaftMaxBodyBytes) {
    return Status::InvalidArgument("Raft 帧输出、类型或负载长度非法");
  }
  // 在局部组帧，使失败不影响输出，并允许 out 指向 frame.payload。
  const std::size_t protected_bytes = kRaftFrameHeaderBytes + frame.payload.size();
  std::string encoded(protected_bytes + kRaftFrameTrailerBytes, '\0');
  WriteLittleEndian(encoded.data(), kRaftFrameMagic);
  WriteLittleEndian(encoded.data() + 4U, kRaftFrameVersion);
  WriteLittleEndian(encoded.data() + 6U, static_cast<std::uint16_t>(frame.type));
  WriteLittleEndian(encoded.data() + 8U, frame.request_id);
  WriteLittleEndian(encoded.data() + 16U,
                    static_cast<std::uint32_t>(frame.payload.size()));
  if (!frame.payload.empty()) {
    std::memcpy(encoded.data() + kRaftFrameHeaderBytes, frame.payload.data(),
                frame.payload.size());
  }
  WriteLittleEndian(encoded.data() + protected_bytes,
                    crc32::Mask(crc32::Value(encoded.data(), protected_bytes)));
  *out = std::move(encoded);
  return Status::OK();
}

BinaryFrameDecoder::BinaryFrameDecoder(std::size_t max_body_bytes)
    : max_body_bytes_(std::min(max_body_bytes, kRaftMaxBodyBytes)) {}

void BinaryFrameDecoder::Feed(std::string_view data) {
  if (!error_.empty() || data.empty()) {
    return;
  }
  // 延迟整理已消费前缀，避免粘包中的每一帧都移动后续全部数据。
  if (read_offset_ != 0 && read_offset_ >= buffer_.size() / 2U) {
    buffer_.erase(0, read_offset_);
    read_offset_ = 0;
  }
  buffer_.append(data.data(), data.size());
}

DecodeStatus BinaryFrameDecoder::Fail(std::string message,
                                      std::string* error_message) {
  error_ = std::move(message);
  if (error_message != nullptr) {
    *error_message = error_;
  }
  return DecodeStatus::kError;
}

DecodeStatus BinaryFrameDecoder::TryDecode(BinaryFrame* out,
                                           std::string* error_message) {
  if (!error_.empty()) {
    if (error_message != nullptr) {
      *error_message = error_;
    }
    return DecodeStatus::kError;
  }
  if (out == nullptr) {
    return Fail("Raft 帧解码输出指针为空", error_message);
  }
  if (error_message != nullptr) {
    error_message->clear();
  }
  const std::string_view bytes(buffer_.data() + read_offset_, BufferedBytes());
  // 字段一旦齐全就验证，不必等待整个坏帧到达后才拒绝连接。
  if (bytes.size() >= 4U &&
      ReadLittleEndian<std::uint32_t>(bytes.data()) != kRaftFrameMagic) {
    return Fail("Raft 帧 Magic 错误", error_message);
  }
  if (bytes.size() >= 6U &&
      ReadLittleEndian<std::uint16_t>(bytes.data() + 4U) != kRaftFrameVersion) {
    return Fail("Raft 帧版本错误", error_message);
  }
  if (bytes.size() >= 8U && !ValidMessageType(static_cast<RaftMsgType>(
          ReadLittleEndian<std::uint16_t>(bytes.data() + 6U)))) {
    return Fail("Raft 帧消息类型错误", error_message);
  }
  if (bytes.size() < kRaftFrameHeaderBytes) {
    return DecodeStatus::kIncomplete;
  }
  const auto body_bytes = ReadLittleEndian<std::uint32_t>(bytes.data() + 16U);
  if (body_bytes > max_body_bytes_) {
    return Fail("Raft 帧负载长度超限", error_message);
  }
  const std::size_t protected_bytes = kRaftFrameHeaderBytes + body_bytes;
  const std::size_t frame_bytes = protected_bytes + kRaftFrameTrailerBytes;
  if (bytes.size() < frame_bytes) {
    return DecodeStatus::kIncomplete;
  }
  const auto checksum = ReadLittleEndian<std::uint32_t>(bytes.data() + protected_bytes);
  if (checksum != crc32::Mask(crc32::Value(bytes.data(), protected_bytes))) {
    return Fail("Raft 帧 CRC32C 错误", error_message);
  }
  BinaryFrame decoded;
  decoded.type = static_cast<RaftMsgType>(
      ReadLittleEndian<std::uint16_t>(bytes.data() + 6U));
  decoded.request_id = ReadLittleEndian<std::uint64_t>(bytes.data() + 8U);
  decoded.payload.assign(bytes.data() + kRaftFrameHeaderBytes, body_bytes);
  *out = std::move(decoded);
  read_offset_ += frame_bytes;
  if (read_offset_ == buffer_.size()) {
    buffer_.clear();
    read_offset_ = 0;
  }
  return DecodeStatus::kOk;
}

void BinaryFrameDecoder::Reset() {
  buffer_.clear();
  read_offset_ = 0;
  error_.clear();
}

std::size_t BinaryFrameDecoder::BufferedBytes() const noexcept {
  return buffer_.size() - read_offset_;
}

Status EncodeRequestVoteArgs(const RequestVoteArgs& args, std::string* out) {
  PayloadWriter writer;
  writer.Number(args.term);
  writer.Number(args.candidate_id);
  writer.Number(args.last_log_index);
  writer.Number(args.last_log_term);
  return writer.Finish(out);
}

Status DecodeRequestVoteArgs(std::string_view data, RequestVoteArgs* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("RequestVoteArgs 输出指针为空");
  }
  PayloadReader reader(data);
  RequestVoteArgs decoded;
  if (!reader.Number(&decoded.term) || !reader.Number(&decoded.candidate_id) ||
      !reader.Number(&decoded.last_log_index) ||
      !reader.Number(&decoded.last_log_term) || !reader.Done()) {
    return BadPayload();
  }
  *out = std::move(decoded);
  return Status::OK();
}

Status EncodeRequestVoteReply(const RequestVoteReply& reply, std::string* out) {
  PayloadWriter writer;
  writer.Number(reply.term);
  writer.Number(static_cast<std::uint8_t>(reply.vote_granted));
  return writer.Finish(out);
}

Status DecodeRequestVoteReply(std::string_view data, RequestVoteReply* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("RequestVoteReply 输出指针为空");
  }
  PayloadReader reader(data);
  RequestVoteReply decoded;
  if (!reader.Number(&decoded.term) || !reader.Boolean(&decoded.vote_granted) ||
      !reader.Done()) {
    return BadPayload();
  }
  *out = decoded;
  return Status::OK();
}

Status EncodeAppendEntriesArgs(const AppendEntriesArgs& args, std::string* out) {
  PayloadWriter writer;
  writer.Number(args.term);
  writer.Number(args.leader_id);
  writer.String(args.leader_client_addr);
  writer.Number(args.prev_log_index);
  writer.Number(args.prev_log_term);
  writer.Count(args.entries.size());
  for (const auto& entry : args.entries) {
    writer.Number(entry.index);
    writer.Number(entry.term);
    writer.String(entry.command);
  }
  writer.Number(args.leader_commit);
  return writer.Finish(out);
}

Status DecodeAppendEntriesArgs(std::string_view data, AppendEntriesArgs* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("AppendEntriesArgs 输出指针为空");
  }
  PayloadReader reader(data);
  AppendEntriesArgs decoded;
  std::uint32_t count = 0;
  if (!reader.Number(&decoded.term) || !reader.Number(&decoded.leader_id) ||
      !reader.String(&decoded.leader_client_addr) ||
      !reader.Number(&decoded.prev_log_index) ||
      !reader.Number(&decoded.prev_log_term) || !reader.Count(&count, 20U)) {
    return BadPayload();
  }
  decoded.entries.reserve(count);
  for (std::uint32_t i = 0; i < count; ++i) {
    RaftLogEntry entry;
    if (!reader.Number(&entry.index) || !reader.Number(&entry.term) ||
        !reader.String(&entry.command)) {
      return BadPayload();
    }
    decoded.entries.push_back(std::move(entry));
  }
  if (!reader.Number(&decoded.leader_commit) || !reader.Done()) {
    return BadPayload();
  }
  *out = std::move(decoded);
  return Status::OK();
}

Status EncodeAppendEntriesReply(const AppendEntriesReply& reply, std::string* out) {
  PayloadWriter writer;
  writer.Number(reply.term);
  writer.Number(static_cast<std::uint8_t>(reply.success));
  writer.Number(reply.conflict_index);
  writer.Number(reply.conflict_term);
  return writer.Finish(out);
}

Status DecodeAppendEntriesReply(std::string_view data, AppendEntriesReply* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("AppendEntriesReply 输出指针为空");
  }
  PayloadReader reader(data);
  AppendEntriesReply decoded;
  if (!reader.Number(&decoded.term) || !reader.Boolean(&decoded.success) ||
      !reader.Number(&decoded.conflict_index) ||
      !reader.Number(&decoded.conflict_term) || !reader.Done()) {
    return BadPayload();
  }
  *out = decoded;
  return Status::OK();
}

Status EncodeRaftKvCommand(const RaftKvCommand& cmd, std::string* out) {
  if (cmd.type != RaftCommandType::kSet && cmd.type != RaftCommandType::kDel &&
      cmd.type != RaftCommandType::kNoop) {
    return Status::InvalidArgument("Raft KV 命令类型非法");
  }
  PayloadWriter writer;
  writer.Number(static_cast<std::uint8_t>(cmd.type));
  if (cmd.type == RaftCommandType::kSet) {
    writer.String(cmd.key);
    writer.String(cmd.value);
  } else if (cmd.type == RaftCommandType::kDel) {
    writer.Count(cmd.del_keys.size());
    for (const auto& key : cmd.del_keys) {
      writer.String(key);
    }
  }
  return writer.Finish(out);
}

Status DecodeRaftKvCommand(std::string_view data, RaftKvCommand* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("RaftKvCommand 输出指针为空");
  }
  PayloadReader reader(data);
  RaftKvCommand decoded;
  std::uint8_t type = 0;
  if (!reader.Number(&type)) {
    return BadPayload();
  }
  decoded.type = static_cast<RaftCommandType>(type);
  if (decoded.type == RaftCommandType::kSet) {
    if (!reader.String(&decoded.key) || !reader.String(&decoded.value)) {
      return BadPayload();
    }
  } else if (decoded.type == RaftCommandType::kDel) {
    std::uint32_t count = 0;
    if (!reader.Count(&count, 4U)) {
      return BadPayload();
    }
    decoded.del_keys.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
      std::string key;
      if (!reader.String(&key)) {
        return BadPayload();
      }
      decoded.del_keys.push_back(std::move(key));
    }
  } else if (decoded.type != RaftCommandType::kNoop) {
    return BadPayload();
  }
  // kNoop 没有负载，类型码之后也不得夹带任何字节。
  if (!reader.Done()) {
    return BadPayload();
  }
  *out = std::move(decoded);
  return Status::OK();
}

}  // 命名空间 nexuskv
