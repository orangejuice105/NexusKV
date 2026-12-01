// 服务端只组装协议和回调；客户端用非阻塞 IO 和同一个截止时间约束整次网络往返。
#include "nexuskv/raft/peer_rpc.h"

#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <limits>
#include <utility>

namespace nexuskv {
namespace {

using Clock = std::chrono::steady_clock;

// Linux 的 close 即使被 EINTR 中断也不重试，避免误关其他线程刚复用的描述符。
class ScopedFd {
 public:
  explicit ScopedFd(int fd = -1) noexcept : fd_(fd) {}
  ~ScopedFd() { Reset(); }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  int get() const noexcept { return fd_; }
  int Release() noexcept { return std::exchange(fd_, -1); }
  void Reset(int fd = -1) noexcept {
    if (fd_ >= 0) ::close(fd_);
    fd_ = fd;
  }

 private:
  int fd_;
};

Status SocketError(std::string_view operation, int error_number) {
  // 使用数值 errno，避免依赖可能共享静态缓冲区的错误文本接口。
  return Status::IOError(operation, std::to_string(error_number));
}

Status Timeout() { return Status::TimedOut("Raft RPC 超过截止时间"); }

Status ValidateRpc(const PeerEndpoint& peer, const void* output,
                   std::uint64_t timeout_ms) {
  if (peer.host.empty() || peer.raft_port == 0 || output == nullptr ||
      timeout_ms == 0) {
    return Status::InvalidArgument("Raft RPC 地址、输出指针或超时参数非法");
  }
  return Status::OK();
}

Clock::time_point MakeDeadline(std::uint64_t timeout_ms) {
  const auto now = Clock::now();
  // 先限制到时钟可表示的剩余范围，防止 uint64_t 超时转换或时间点相加溢出。
  const auto maximum_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      Clock::time_point::max() - now).count();
  const auto bounded_ms = std::min(timeout_ms, static_cast<std::uint64_t>(maximum_ms));
  return now + std::chrono::milliseconds(
      static_cast<std::chrono::milliseconds::rep>(bounded_ms));
}

Status WaitReady(int fd, short events, Clock::time_point deadline) {
  for (;;) {
    const auto now = Clock::now();
    if (now >= deadline) return Timeout();
    const auto left_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - now).count();
    // 向上取整不足 1ms 的余量，并限制 poll 的 int 参数；唤醒后重查统一截止时间。
    const int wait_ms = left_ms >= std::numeric_limits<int>::max()
                            ? std::numeric_limits<int>::max()
                            : static_cast<int>(left_ms) + 1;
    pollfd descriptor{fd, events, 0};
    const int ready = ::poll(&descriptor, 1, wait_ms);
    if (ready < 0) {
      if (errno == EINTR) continue;
      return SocketError("poll", errno);
    }
    if (ready == 0) continue;
    if (Clock::now() >= deadline) return Timeout();
    if ((descriptor.revents & POLLNVAL) != 0) {
      return Status::IOError("Raft RPC 描述符无效");
    }
    // HUP/ERR 交回 connect/send/recv 识别；尤其 HUP 时应先读完已到达的响应。
    if ((descriptor.revents & (events | POLLHUP | POLLERR)) != 0) {
      return Status::OK();
    }
  }
}

}  // namespace

PeerRpcServer::PeerRpcServer(const TcpServerOptions& tcp_options,
                             PeerRpcHandlers handlers)
    : handlers_(std::move(handlers)), tcp_server_(tcp_options) {
  tcp_server_.SetConnectionCallback(
      [this](const std::shared_ptr<TcpConnection>& conn) { OnConnection(conn); });
  tcp_server_.SetMessageCallback(
      [this](const std::shared_ptr<TcpConnection>& conn, std::string_view data) {
        OnMessage(conn, data);
      });
  tcp_server_.SetCloseCallback([this](std::uint64_t conn_id) { OnClose(conn_id); });
}

PeerRpcServer::~PeerRpcServer() { Stop(); }
Status PeerRpcServer::Start() { return tcp_server_.Start(); }
void PeerRpcServer::Stop() { tcp_server_.Stop(); }
std::uint16_t PeerRpcServer::ListenPort() const noexcept {
  return tcp_server_.ListenPort();
}

void PeerRpcServer::OnConnection(const std::shared_ptr<TcpConnection>& conn) {
  auto decoder = std::make_shared<BinaryFrameDecoder>();
  std::lock_guard<std::mutex> lock(decoders_mu_);
  decoders_.emplace(conn->id(), std::move(decoder));
}

void PeerRpcServer::OnClose(std::uint64_t conn_id) {
  std::lock_guard<std::mutex> lock(decoders_mu_);
  decoders_.erase(conn_id);
}

void PeerRpcServer::OnMessage(const std::shared_ptr<TcpConnection>& conn,
                              std::string_view data) {
  std::shared_ptr<BinaryFrameDecoder> decoder;
  {
    std::lock_guard<std::mutex> lock(decoders_mu_);
    const auto found = decoders_.find(conn->id());
    if (found != decoders_.end()) decoder = found->second;
  }
  if (!decoder) {
    conn->ForceClose();
    return;
  }
  // 表锁已释放；同一连接由单个 Reactor 串行解码，不会与其他连接互相阻塞。
  decoder->Feed(data);
  std::string batch;
  for (;;) {
    BinaryFrame request;
    const DecodeStatus decoded = decoder->TryDecode(&request);
    if (decoded == DecodeStatus::kIncomplete) break;
    if (decoded == DecodeStatus::kError) {
      conn->ForceClose();
      return;
    }
    BinaryFrame response;
    response.request_id = request.request_id;
    Status status;
    if (request.type == RaftMsgType::kRequestVoteReq && handlers_.on_request_vote) {
      RequestVoteArgs args;
      status = DecodeRequestVoteArgs(request.payload, &args);
      if (status.ok()) {
        response.type = RaftMsgType::kRequestVoteResp;
        status = EncodeRequestVoteReply(handlers_.on_request_vote(args), &response.payload);
      }
    } else if (request.type == RaftMsgType::kAppendEntriesReq &&
               handlers_.on_append_entries) {
      AppendEntriesArgs args;
      status = DecodeAppendEntriesArgs(request.payload, &args);
      if (status.ok()) {
        response.type = RaftMsgType::kAppendEntriesResp;
        status = EncodeAppendEntriesReply(handlers_.on_append_entries(args), &response.payload);
      }
    } else {
      conn->ForceClose();
      return;
    }
    std::string encoded;
    if (!status.ok() || !EncodeBinaryFrame(response, &encoded).ok()) {
      conn->ForceClose();
      return;
    }
    batch += encoded;
  }
  if (!batch.empty()) conn->Send(batch);
}

Status PeerRpcClient::SendRequestVote(const PeerEndpoint& peer,
                                      const RequestVoteArgs& args,
                                      RequestVoteReply* reply,
                                      std::uint64_t timeout_ms) {
  Status status = ValidateRpc(peer, reply, timeout_ms);
  if (!status.ok()) return status;
  std::string request_payload;
  status = EncodeRequestVoteArgs(args, &request_payload);
  if (!status.ok()) return status;
  std::string response_payload;
  status = SendRpc(peer, RaftMsgType::kRequestVoteReq, RaftMsgType::kRequestVoteResp,
                   request_payload, &response_payload, timeout_ms);
  if (!status.ok()) return status;
  return DecodeRequestVoteReply(response_payload, reply);
}

Status PeerRpcClient::SendAppendEntries(const PeerEndpoint& peer,
                                       const AppendEntriesArgs& args,
                                       AppendEntriesReply* reply,
                                       std::uint64_t timeout_ms) {
  Status status = ValidateRpc(peer, reply, timeout_ms);
  if (!status.ok()) return status;
  std::string request_payload;
  status = EncodeAppendEntriesArgs(args, &request_payload);
  if (!status.ok()) return status;
  std::string response_payload;
  status = SendRpc(peer, RaftMsgType::kAppendEntriesReq, RaftMsgType::kAppendEntriesResp,
                   request_payload, &response_payload, timeout_ms);
  if (!status.ok()) return status;
  return DecodeAppendEntriesReply(response_payload, reply);
}

Status PeerRpcClient::SendRpc(const PeerEndpoint& peer, RaftMsgType req_type,
                              RaftMsgType expected_resp_type,
                              std::string_view req_payload, std::string* resp_payload,
                              std::uint64_t timeout_ms) {
  Status status = ValidateRpc(peer, resp_payload, timeout_ms);
  if (!status.ok()) return status;
  const auto deadline = MakeDeadline(timeout_ms);
  const auto request_id = next_request_id_.fetch_add(1, std::memory_order_relaxed);
  std::string request_bytes;
  status = EncodeBinaryFrame(BinaryFrame{req_type, request_id, std::string(req_payload)},
                             &request_bytes);
  if (!status.ok()) return status;

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_protocol = IPPROTO_TCP;
  addrinfo* raw_addresses = nullptr;
  const std::string service = std::to_string(peer.raft_port);
  const int resolved = ::getaddrinfo(peer.host.c_str(), service.c_str(), &hints,
                                     &raw_addresses);
  const std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> addresses(
      raw_addresses, &::freeaddrinfo);
  // 同步 getaddrinfo 无法被 poll 中断；其耗时计入预算，返回后绝不重置截止时间。
  if (Clock::now() >= deadline) return Timeout();
  if (resolved != 0) return Status::IOError("getaddrinfo", ::gai_strerror(resolved));

  ScopedFd connected;
  Status last_error = Status::IOError("Raft RPC 没有可连接的地址");
  for (const addrinfo* address = addresses.get(); address != nullptr;
       address = address->ai_next) {
    if (Clock::now() >= deadline) return Timeout();
    ScopedFd candidate(::socket(address->ai_family,
                                 address->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC,
                                 address->ai_protocol));
    if (candidate.get() < 0) {
      last_error = SocketError("socket", errno);
      continue;
    }
    const int enabled = 1;
    if (::setsockopt(candidate.get(), IPPROTO_TCP, TCP_NODELAY, &enabled,
                     sizeof(enabled)) < 0) {
      last_error = SocketError("setsockopt TCP_NODELAY", errno);
      continue;
    }
    if (::connect(candidate.get(), address->ai_addr, address->ai_addrlen) < 0) {
      const int connect_error = errno;
      if (connect_error != EINPROGRESS && connect_error != EINTR &&
          connect_error != EALREADY) {
        last_error = SocketError("connect", connect_error);
        continue;
      }
      status = WaitReady(candidate.get(), POLLOUT, deadline);
      if (status.IsTimedOut()) return status;
      if (!status.ok()) {
        last_error = std::move(status);
        continue;
      }
      int socket_error = 0;
      socklen_t error_size = sizeof(socket_error);
      if (::getsockopt(candidate.get(), SOL_SOCKET, SO_ERROR, &socket_error,
                       &error_size) < 0) {
        last_error = SocketError("getsockopt SO_ERROR", errno);
        continue;
      }
      if (socket_error != 0) {
        last_error = SocketError("connect SO_ERROR", socket_error);
        continue;
      }
    }
    connected.Reset(candidate.Release());
    break;
  }
  if (connected.get() < 0) {
    return Clock::now() >= deadline ? Timeout() : std::move(last_error);
  }

  std::size_t sent_bytes = 0;
  while (sent_bytes < request_bytes.size()) {
    if (Clock::now() >= deadline) return Timeout();
    const auto sent = ::send(connected.get(), request_bytes.data() + sent_bytes,
                              request_bytes.size() - sent_bytes, MSG_NOSIGNAL);
    if (sent > 0) {
      sent_bytes += static_cast<std::size_t>(sent);
    } else if (sent == 0) {
      return Status::IOError("Raft RPC 发送未取得进展");
    } else {
      const int send_error = errno;
      if (send_error == EINTR) continue;
      if (send_error != EAGAIN && send_error != EWOULDBLOCK) {
        return SocketError("send", send_error);
      }
      status = WaitReady(connected.get(), POLLOUT, deadline);
      if (!status.ok()) return status;
    }
  }

  // 解码器和收发缓冲仅属于本次调用；并发调用之间不共享连接或协议状态。
  BinaryFrameDecoder decoder;
  char buffer[8192];
  for (;;) {
    if (Clock::now() >= deadline) return Timeout();
    const auto received = ::recv(connected.get(), buffer, sizeof(buffer), 0);
    if (received > 0) {
      decoder.Feed(std::string_view(buffer, static_cast<std::size_t>(received)));
      BinaryFrame response;
      std::string error;
      const DecodeStatus decoded = decoder.TryDecode(&response, &error);
      if (decoded == DecodeStatus::kError) return Status::Corruption(error);
      if (decoded == DecodeStatus::kOk) {
        if (response.type != expected_resp_type || response.request_id != request_id) {
          return Status::Corruption("Raft RPC 响应类型或请求编号不匹配");
        }
        *resp_payload = std::move(response.payload);
        return Status::OK();
      }
    } else if (received == 0) {
      return Status::IOError("Raft RPC 响应未完整，对端已关闭连接");
    } else {
      const int receive_error = errno;
      if (receive_error == EINTR) continue;
      if (receive_error != EAGAIN && receive_error != EWOULDBLOCK) {
        return SocketError("recv", receive_error);
      }
      status = WaitReady(connected.get(), POLLIN, deadline);
      if (!status.ok()) return status;
    }
  }
}

}  // namespace nexuskv
