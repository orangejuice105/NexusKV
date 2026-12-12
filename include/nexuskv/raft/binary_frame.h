// Raft 节点间的轻量二进制帧、四种 RPC 和 KV 复制命令共用本协议入口。
#ifndef NEXUSKV_RAFT_BINARY_FRAME_H_
#define NEXUSKV_RAFT_BINARY_FRAME_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "nexuskv/common/status.h"

namespace nexuskv {

// Magic 按指定整数的小端字节表示写入；不得直接复制宿主机整数或结构体。
constexpr std::uint32_t kRaftFrameMagic = 0x4e585246U;
constexpr std::uint16_t kRaftFrameVersion = 1U;
constexpr std::size_t kRaftFrameHeaderBytes = 20U;
constexpr std::size_t kRaftFrameTrailerBytes = 4U;
constexpr std::size_t kRaftMaxBodyBytes = 16U * 1024U * 1024U;

// 消息类型只有以下四个合法值，未知值不能进入业务处理层。
enum class RaftMsgType : std::uint16_t {
  kRequestVoteReq = 1,
  kRequestVoteResp = 2,
  kAppendEntriesReq = 3,
  kAppendEntriesResp = 4,
};

// payload 是任意二进制数据，request_id 由调用方分配并用于匹配应答。
struct BinaryFrame {
  RaftMsgType type = RaftMsgType::kRequestVoteReq;
  std::uint64_t request_id = 0;
  std::string payload;
};

// 编码布局：Magic/Version/MsgType/RequestId/BodyLen/Payload/MaskedCRC32C。
// CRC 覆盖完整的 20 字节头部及负载；失败保持 out 不变，空指针非法。
Status EncodeBinaryFrame(const BinaryFrame& frame, std::string* out);

// 不完整表示仍可继续喂入；错误会锁存，只有 Reset 才能恢复解码。
enum class DecodeStatus : std::uint8_t {
  kOk = 0,
  kIncomplete = 1,
  kError = 2,
};

// 同一连接串行使用一个解码器；每次 TryDecode 最多取出一帧。
class BinaryFrameDecoder {
 public:
  // 同时支持 DecodeStatus 和 BinaryFrameDecoder::DecodeStatus 两种写法。
  using DecodeStatus = nexuskv::DecodeStatus;
  explicit BinaryFrameDecoder(std::size_t max_body_bytes = kRaftMaxBodyBytes);
  void Feed(std::string_view data);
  // 不完整或错误时保持 out 不变；错误信息在后续调用中保持一致。
  DecodeStatus TryDecode(BinaryFrame* out, std::string* error_message = nullptr);
  void Reset();
  std::size_t BufferedBytes() const noexcept;

 private:
  DecodeStatus Fail(std::string message, std::string* error_message);
  std::size_t max_body_bytes_;
  std::string buffer_;
  std::size_t read_offset_ = 0;
  std::string error_;
};

// 日志从 1 开始编号；command 保存下述 KV 命令编码后的字节串。
struct RaftLogEntry {
  std::uint64_t index = 0;
  std::uint64_t term = 0;
  std::string command;
};

// 请求投票的负载顺序：term(8)、candidate_id(4)、last_log_index(8)、last_log_term(8)。
struct RequestVoteArgs {
  std::uint64_t term = 0;
  std::uint32_t candidate_id = 0;
  std::uint64_t last_log_index = 0;
  std::uint64_t last_log_term = 0;
};

// 布尔字段统一占 1 字节，只接受 0 或 1。
struct RequestVoteReply {
  std::uint64_t term = 0;
  bool vote_granted = false;
};

// 按成员声明顺序编码；字符串使用 u32 长度前缀，条目数组使用 u32 元素数量。
// 每个条目依次编码 index(8)、term(8)、command 的长度(4)及原始字节。
struct AppendEntriesArgs {
  std::uint64_t term = 0;
  std::uint32_t leader_id = 0;
  std::string leader_client_addr;
  std::uint64_t prev_log_index = 0;
  std::uint64_t prev_log_term = 0;
  std::vector<RaftLogEntry> entries;
  std::uint64_t leader_commit = 0;
};

// 冲突索引和任期供 Leader 快速回退；零值由 Raft 状态机解释。
struct AppendEntriesReply {
  std::uint64_t term = 0;
  bool success = false;
  std::uint64_t conflict_index = 0;
  std::uint64_t conflict_term = 0;
};

enum class RaftCommandType : std::uint8_t { kSet = 1, kDel = 2, kNoop = 3 };

// SET 只编码 key/value，DEL 只编码 del_keys，内部空操作 kNoop 仅占一个类型字节。
// 字符串允许空串、零字节及任意高位字节，不使用分隔符或 C 字符串约定。
struct RaftKvCommand {
  RaftCommandType type = RaftCommandType::kSet;
  std::string key;
  std::string value;
  std::vector<std::string> del_keys;
};

// 所有负载均为小端序且不超过帧上限；失败不修改输出，空输出指针非法。
// 解码必须消费全部输入，截断、非法枚举/布尔值及额外尾字节均返回 Corruption。
Status EncodeRaftKvCommand(const RaftKvCommand& cmd, std::string* out);
Status DecodeRaftKvCommand(std::string_view data, RaftKvCommand* out);
Status EncodeRequestVoteArgs(const RequestVoteArgs& args, std::string* out);
Status DecodeRequestVoteArgs(std::string_view data, RequestVoteArgs* out);
Status EncodeRequestVoteReply(const RequestVoteReply& reply, std::string* out);
Status DecodeRequestVoteReply(std::string_view data, RequestVoteReply* out);
Status EncodeAppendEntriesArgs(const AppendEntriesArgs& args, std::string* out);
Status DecodeAppendEntriesArgs(std::string_view data, AppendEntriesArgs* out);
Status EncodeAppendEntriesReply(const AppendEntriesReply& reply, std::string* out);
Status DecodeAppendEntriesReply(std::string_view data, AppendEntriesReply* out);

}  // 命名空间 nexuskv

#endif  // NEXUSKV_RAFT_BINARY_FRAME_H_
