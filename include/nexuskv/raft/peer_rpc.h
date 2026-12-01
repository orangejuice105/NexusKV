// Raft RPC 复用通用 TCP 服务；客户端每次调用独占连接，可跨 Raft 线程并发使用。
#ifndef NEXUSKV_RAFT_PEER_RPC_H_
#define NEXUSKV_RAFT_PEER_RPC_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "nexuskv/common/status.h"
#include "nexuskv/net/tcp_server.h"
#include "nexuskv/raft/binary_frame.h"

namespace nexuskv {

struct PeerEndpoint {
  std::uint32_t node_id = 0;
  std::string host = "127.0.0.1";
  std::uint16_t raft_port = 0;
  std::string client_addr;  // Follower 的 -MOVED 重定向地址，如 127.0.0.1:6379。
};

// 不同 IO 线程可以同时调用处理器；处理器自行同步 Raft 状态，且不应阻塞 IO。
struct PeerRpcHandlers {
  std::function<RequestVoteReply(const RequestVoteArgs&)> on_request_vote;
  std::function<AppendEntriesReply(const AppendEntriesArgs&)> on_append_entries;
};

class PeerRpcServer {
 public:
  PeerRpcServer(const TcpServerOptions& tcp_options, PeerRpcHandlers handlers);
  ~PeerRpcServer();
  PeerRpcServer(const PeerRpcServer&) = delete;
  PeerRpcServer& operator=(const PeerRpcServer&) = delete;
  PeerRpcServer(PeerRpcServer&&) = delete;
  PeerRpcServer& operator=(PeerRpcServer&&) = delete;

  Status Start();
  // 与 TcpServer 相同：回调内只请求停止；析构必须在回调外，等待 IO 线程退出。
  void Stop();
  std::uint16_t ListenPort() const noexcept;

 private:
  void OnConnection(const std::shared_ptr<TcpConnection>& conn);
  void OnMessage(const std::shared_ptr<TcpConnection>& conn, std::string_view data);
  void OnClose(std::uint64_t conn_id);

  const PeerRpcHandlers handlers_;
  // 只保护表的增删查；解码器由连接所属 IO 线程串行访问，持有副本后即可解锁。
  std::mutex decoders_mu_;
  std::unordered_map<std::uint64_t, std::shared_ptr<BinaryFrameDecoder>> decoders_;
  // 必须最后声明：先停机并析构 TCP 服务，再销毁回调依赖的表、锁和处理器。
  TcpServer tcp_server_;
};

class PeerRpcClient {
 public:
  PeerRpcClient() = default;
  PeerRpcClient(const PeerRpcClient&) = delete;
  PeerRpcClient& operator=(const PeerRpcClient&) = delete;
  PeerRpcClient(PeerRpcClient&&) = delete;
  PeerRpcClient& operator=(PeerRpcClient&&) = delete;

  // reply 必须有效，且并发调用时各调用方独占自己的输入和输出对象。
  Status SendRequestVote(const PeerEndpoint& peer, const RequestVoteArgs& args,
                         RequestVoteReply* reply, std::uint64_t timeout_ms = 200);
  Status SendAppendEntries(const PeerEndpoint& peer, const AppendEntriesArgs& args,
                          AppendEntriesReply* reply, std::uint64_t timeout_ms = 200);

 private:
  Status SendRpc(const PeerEndpoint& peer, RaftMsgType req_type,
                 RaftMsgType expected_resp_type, std::string_view req_payload,
                 std::string* resp_payload, std::uint64_t timeout_ms);

  // 唯一共享可变状态；编号只需原子分配，不承担其他内存的发布职责。
  std::atomic<std::uint64_t> next_request_id_{1};
};

}  // namespace nexuskv

#endif  // NEXUSKV_RAFT_PEER_RPC_H_
