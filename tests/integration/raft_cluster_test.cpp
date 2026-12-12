// 全部选举、复制和业务请求均走真实回环 TCP；只按状态等待，不猜测选举完成时间。
#include "nexuskv/net/resp_server.h"
#include "nexuskv/raft/raft_node.h"
#include <gtest/gtest.h>
#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>

namespace nexuskv {
namespace {
using Clock = std::chrono::steady_clock;
class ScopedFd {
 public:
  explicit ScopedFd(int fd) : fd_(fd) {}
  ~ScopedFd() { if (fd_ >= 0) ::close(fd_); }  // Linux close 不重试，防止误关复用的 fd。
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  int get() const { return fd_; }
 private:
  const int fd_;
};
void Check(int result) { if (result < 0) throw std::system_error(errno, std::generic_category()); }
std::string Bulk(std::string_view value) {
  return "$" + std::to_string(value.size()) + "\r\n" + std::string(value) + "\r\n";
}
template <typename Predicate>
bool WaitUntil(Predicate ready, int timeout_ms) {
  const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
  do {
    if (ready()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  } while (Clock::now() < deadline);
  return ready();
}
// 连接、发送、接收共用一个单调截止时间，短读、短写、EINTR 均不会重置预算。
class RespTcpClient {
 public:
  explicit RespTcpClient(std::uint16_t port, std::string_view host = "127.0.0.1")
      : fd_(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0)) {
    Check(fd_.get());
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    if (::inet_pton(AF_INET, std::string(host).c_str(), &address.sin_addr) != 1)
      throw std::runtime_error("非法回环 IPv4 地址");
    if (::connect(fd_.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
      if (errno != EINPROGRESS && errno != EINTR) Check(-1);
      Wait(POLLOUT);
      int error = 0;
      socklen_t size = sizeof(error);
      Check(::getsockopt(fd_.get(), SOL_SOCKET, SO_ERROR, &error, &size));
      if (error != 0) throw std::system_error(error, std::generic_category());
    }
  }
  std::string Request(std::initializer_list<std::string_view> args) const {
    std::string wire = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto arg : args) wire += Bulk(arg);
    Transfer(wire.data(), wire.size(), true);
    std::string reply = ReadBytes(1U);
    do { reply += ReadBytes(1U); }
    while (reply.size() < 3U || reply.compare(reply.size() - 2U, 2U, "\r\n") != 0);
    const char type = reply.front();
    if (type == '+' || type == '-' || type == ':') return reply;
    if (type != '$') throw std::runtime_error("未知 RESP 响应类型");
    std::int64_t length = 0;
    const char* const end = reply.data() + reply.size() - 2U;
    const auto parsed = std::from_chars(reply.data() + 1U, end, length);
    if (parsed.ec != std::errc{} || parsed.ptr != end || length < -1 || length > 16777216)
      throw std::runtime_error("非法 RESP 长度");
    if (length >= 0) {
      reply += ReadBytes(static_cast<std::size_t>(length) + 2U);
      if (reply.compare(reply.size() - 2U, 2U, "\r\n") != 0)
        throw std::runtime_error("非法 RESP 数据结尾");
    }
    return reply;  // 按长度读取，正文中的 NUL 和 CRLF 都是普通数据。
  }
 private:
  void Wait(short events) const {
    for (;;) {
      const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline_ - Clock::now()).count();
      if (remaining <= 0) throw std::runtime_error("RESP TCP 操作超时");
      pollfd descriptor{fd_.get(), events, 0};
      const int ready = ::poll(&descriptor, 1U, static_cast<int>(remaining));
      if (ready < 0 && errno == EINTR) continue;
      Check(ready);
      if (ready > 0) return;  // HUP/ERR 交给随后的 recv/send 或 SO_ERROR 判定。
    }
  }
  void Transfer(char* bytes, std::size_t size, bool writing) const {
    while (size > 0U) {
      Wait(writing ? POLLOUT : POLLIN);
      const auto count = writing ? ::send(fd_.get(), bytes, size, MSG_NOSIGNAL)
                                 : ::recv(fd_.get(), bytes, size, 0);
      if (count < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
      if (count < 0) Check(-1);
      if (count == 0) throw std::runtime_error("RESP 连接提前关闭");
      const auto consumed = static_cast<std::size_t>(count);
      bytes += consumed;
      size -= consumed;
    }
  }
  std::string ReadBytes(std::size_t size) const {
    std::string bytes(size, '\0');
    Transfer(bytes.data(), size, false);
    return bytes;
  }
  ScopedFd fd_;
  const Clock::time_point deadline_ = Clock::now() + std::chrono::seconds(5);
};

class ThreeNodeCluster : public ::testing::Test {
 protected:
  struct Node {
    std::unique_ptr<DbEngine> db;
    std::unique_ptr<RaftNode> raft;
    std::unique_ptr<RespServer> resp;
    std::uint16_t raft_port = 0, resp_port = 0;
  };
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() / "nexuskv-cluster-XXXXXX").string();
    const char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    root_ = created;
    // 同时保留六个占位 socket，确保本次分配的端口互不重复，然后统一关闭。
    std::array<std::unique_ptr<ScopedFd>, 6U> reservations;
    for (std::size_t index = 0U; index < reservations.size(); ++index) {
      auto& fd = reservations[index];
      fd = std::make_unique<ScopedFd>(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
      Check(fd->get());
      sockaddr_in address{};
      address.sin_family = AF_INET;
      address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      Check(::bind(fd->get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)));
      socklen_t size = sizeof(address);
      Check(::getsockname(fd->get(), reinterpret_cast<sockaddr*>(&address), &size));
      auto& node = nodes_[index / 2U];
      (index % 2U == 0U ? node.raft_port : node.resp_port) = ntohs(address.sin_port);
    }
    for (auto& fd : reservations) fd.reset();
    for (std::size_t index = 0U; index < nodes_.size(); ++index)
      ASSERT_TRUE(StartNode(index).ok()) << "启动节点 " << index;
  }
  void TearDown() override {
    for (std::size_t index = 0U; index < nodes_.size(); ++index) StopNode(index);
    if (root_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(root_, error);
    EXPECT_FALSE(error) << error.message();
  }
  std::string ClientAddress(std::size_t index) const {
    return "127.0.0.1:" + std::to_string(nodes_[index].resp_port);
  }
  Status StartNode(std::size_t index) {
    auto& node = nodes_[index];
    if (node.db || node.raft || node.resp) return Status::Busy("节点尚未停止");
    const auto directory = root_ + "/node" + std::to_string(index + 1U);
    auto status = DbEngine::Open(directory + "/db", DbOptions{}, &node.db);
    if (!status.ok()) return status;
    RaftConfig config;
    config.node_id = static_cast<std::uint32_t>(index + 1U);
    config.raft_dir = directory + "/raft";
    config.raft_port = node.raft_port;
    config.client_addr = ClientAddress(index);
    config.election_timeout_min_ms = 120;
    config.election_timeout_max_ms = 240;
    config.heartbeat_interval_ms = 35;
    config.rpc_timeout_ms = 120;
    config.rpc_io_threads = 1U;
    for (std::size_t peer = 0U; peer < nodes_.size(); ++peer)
      config.peers.push_back({static_cast<std::uint32_t>(peer + 1U), "127.0.0.1",
                              nodes_[peer].raft_port, ClientAddress(peer)});
    status = RaftNode::Open(config, node.db.get(), &node.raft);
    if (status.ok()) status = node.raft->Start();
    if (!status.ok()) return status;
    TcpServerOptions tcp;
    tcp.port = node.resp_port;
    tcp.io_threads = 1U;
    tcp.idle_timeout_ms = 0;
    node.resp = std::make_unique<RespServer>(node.db.get(), tcp, node.raft->MakeRespWriteHandler(),
                                             RespParserOptions{}, node.raft->MakeRespInfoProvider());
    return node.resp->Start();
  }
  void StopNode(std::size_t index) {
    auto& node = nodes_[index];
    // Stop 先唤醒提案，再等待 RESP 回调退出；回调排空前 Raft 对象必须仍存活。
    if (node.raft) node.raft->Stop();
    if (node.resp) node.resp->Stop();
    node.raft.reset();
    node.resp.reset();
    if (node.db) { EXPECT_TRUE(node.db->Close().ok()); node.db.reset(); }
  }
  std::size_t WaitForLeader(std::size_t excluded_idx = 3U, std::uint64_t min_term = 1U,
                            int timeout_ms = 8000) {
    std::size_t leader = nodes_.size();
    const bool ready = WaitUntil([&] {
      std::array<RaftStatus, 3U> states{};
      leader = nodes_.size();
      for (std::size_t index = 0U; index < nodes_.size(); ++index) {
        if (index == excluded_idx || !nodes_[index].raft) continue;
        states[index] = nodes_[index].raft->GetStatus();
        if (states[index].role != RaftRole::kLeader) continue;
        if (leader != nodes_.size()) return false;
        leader = index;
      }
      if (leader == nodes_.size() || states[leader].current_term < min_term) return false;
      for (std::size_t index = 0U; index < nodes_.size(); ++index) {
        if (index == excluded_idx || !nodes_[index].raft) continue;
        if (states[index].current_term != states[leader].current_term ||
            states[index].leader_id != states[leader].node_id ||
            states[index].leader_client_addr != ClientAddress(leader)) return false;
      }
      return true;  // 唯一 Leader、同任期、Follower 已获知地址，才允许业务断言。
    }, timeout_ms);
    return ready ? leader : nodes_.size();
  }
  bool WaitAllRunningApplied(std::uint64_t min_index, int timeout_ms = 8000) {
    return WaitUntil([&] {
      bool running = false;
      for (const auto& node : nodes_) {
        if (!node.raft) continue;
        running = true;
        if (node.raft->GetStatus().last_applied < min_index) return false;
      }
      return running;
    }, timeout_ms);
  }
  std::string SendResp(std::size_t index, std::initializer_list<std::string_view> args) const {
    return RespTcpClient(nodes_[index].resp_port).Request(args);
  }
  std::string root_;
  std::array<Node, 3U> nodes_;
};

TEST_F(ThreeNodeCluster, ElectsSingleLeaderAndReplicatesWritesOverRealRespTcp) {
  const auto leader = WaitForLeader();
  ASSERT_LT(leader, nodes_.size());
  const std::string binary("a\0b", 3U);
  EXPECT_EQ(SendResp(leader, {"PING"}), "+PONG\r\n");
  ASSERT_EQ(SendResp(leader, {"SET", "k1", "v1"}), "+OK\r\n");
  ASSERT_EQ(SendResp(leader, {"SET", "k2", "v2"}), "+OK\r\n");
  ASSERT_EQ(SendResp(leader, {"SET", "bin_key", binary}), "+OK\r\n");
  ASSERT_EQ(SendResp(leader, {"DEL", "k2", "missing"}), ":1\r\n");
  ASSERT_TRUE(WaitAllRunningApplied(nodes_[leader].raft->GetStatus().last_applied));
  for (std::size_t index = 0U; index < nodes_.size(); ++index) {
    // 通过真实客户端检查本节点角色及选举后获知的 Leader 地址，覆盖两个 Follower。
    const auto info = SendResp(index, {"INFO", "RAFT"});
    EXPECT_NE(info.find("\r\n# Raft\r\n"), std::string::npos) << info;
    EXPECT_NE(info.find("\r\nnode_id:" + std::to_string(index + 1U) + "\r\n"), std::string::npos);
    const auto role = index == leader ? "\r\nrole:leader\r\n" : "\r\nrole:follower\r\n";
    EXPECT_NE(info.find(role), std::string::npos) << info;
    EXPECT_NE(info.find("\r\nleader_client_addr:" + ClientAddress(leader) + "\r\n"),
              std::string::npos) << info;
    EXPECT_NE(info.find("\r\napply_error:\r\n"), std::string::npos) << info;
    EXPECT_EQ(SendResp(index, {"GET", "k1"}), Bulk("v1"));
    EXPECT_EQ(SendResp(index, {"GET", "bin_key"}), Bulk(binary));
    EXPECT_EQ(SendResp(index, {"GET", "k2"}), "$-1\r\n");
  }
}

TEST_F(ThreeNodeCluster, FollowerRedirectsWritesWithMovedToLeader) {
  const auto leader = WaitForLeader();
  ASSERT_LT(leader, nodes_.size());
  const auto follower = (leader + 1U) % nodes_.size();
  const auto moved = SendResp(follower, {"SET", "rkey", "rval"});
  ASSERT_EQ(moved, "-MOVED " + ClientAddress(leader) + "\r\n");
  EXPECT_EQ(SendResp(follower, {"DEL", "rkey"}), moved);
  const auto address = moved.substr(7U, moved.size() - 9U);
  const auto colon = address.rfind(':');
  ASSERT_NE(colon, std::string::npos);
  // 上面的精确响应断言已保证端口来自本夹具的 uint16_t 端口，转换不会截断。
  const auto port = static_cast<std::uint16_t>(std::stoul(address.substr(colon + 1U)));
  ASSERT_EQ(RespTcpClient(port, address.substr(0U, colon)).Request({"SET", "rkey", "rval"}), "+OK\r\n");
  ASSERT_TRUE(WaitAllRunningApplied(nodes_[leader].raft->GetStatus().last_applied));
  for (std::size_t index = 0U; index < nodes_.size(); ++index)
    EXPECT_EQ(SendResp(index, {"GET", "rkey"}), Bulk("rval"));
}

TEST_F(ThreeNodeCluster, KillLeaderFailoverAndOldLeaderRejoinCatchUp) {
  const auto leader1 = WaitForLeader();
  ASSERT_LT(leader1, nodes_.size());
  const auto term1 = nodes_[leader1].raft->GetStatus().current_term;
  ASSERT_EQ(SendResp(leader1, {"SET", "k_keep", "v1"}), "+OK\r\n");
  ASSERT_EQ(SendResp(leader1, {"SET", "k_del", "v2"}), "+OK\r\n");
  ASSERT_TRUE(WaitAllRunningApplied(nodes_[leader1].raft->GetStatus().last_applied));
  StopNode(leader1);
  const auto leader2 = WaitForLeader(leader1, term1 + 1U);
  ASSERT_LT(leader2, nodes_.size());
  ASSERT_NE(leader2, leader1);
  const auto term2 = nodes_[leader2].raft->GetStatus().current_term;
  ASSERT_GT(term2, term1);
  ASSERT_EQ(SendResp(leader2, {"SET", "k_keep", "v1_new"}), "+OK\r\n");
  ASSERT_EQ(SendResp(leader2, {"SET", "k_after", "v3"}), "+OK\r\n");
  ASSERT_EQ(SendResp(leader2, {"DEL", "k_del"}), ":1\r\n");
  const auto applied = nodes_[leader2].raft->GetStatus().last_applied;
  ASSERT_TRUE(WaitAllRunningApplied(applied));
  ASSERT_TRUE(StartNode(leader1).ok());  // 原目录与原端口不变，必须由持久化日志恢复。
  ASSERT_EQ(WaitForLeader(3U, term2), leader2);
  ASSERT_TRUE(WaitAllRunningApplied(applied));
  const auto rejoined = nodes_[leader1].raft->GetStatus();
  EXPECT_EQ(rejoined.role, RaftRole::kFollower);
  EXPECT_GE(rejoined.current_term, term2);
  for (std::size_t index = 0U; index < nodes_.size(); ++index) {
    EXPECT_EQ(SendResp(index, {"GET", "k_keep"}), Bulk("v1_new"));
    EXPECT_EQ(SendResp(index, {"GET", "k_after"}), Bulk("v3"));
    EXPECT_EQ(SendResp(index, {"GET", "k_del"}), "$-1\r\n");
  }
}

TEST_F(ThreeNodeCluster, FullClusterRestartConvergesLaggingNodeWithoutClientWrites) {
  const auto leader = WaitForLeader();
  ASSERT_LT(leader, nodes_.size());
  ASSERT_EQ(SendResp(leader, {"SET", "k", "v1"}), "+OK\r\n");
  ASSERT_TRUE(WaitAllRunningApplied(nodes_[leader].raft->GetStatus().last_applied));
  for (std::size_t index = 0U; index < nodes_.size(); ++index) {
    ASSERT_EQ(SendResp(index, {"GET", "k"}), Bulk("v1"));
  }

  // 让一个 Follower 停在 v1，只有仍在线的多数派拥有 v2。
  const auto lagging = (leader + 1U) % nodes_.size();
  const auto other = (leader + 2U) % nodes_.size();
  StopNode(lagging);
  ASSERT_EQ(SendResp(leader, {"SET", "k", "v2"}), "+OK\r\n");
  const auto last_write = nodes_[leader].raft->GetStatus().last_applied;
  ASSERT_TRUE(WaitAllRunningApplied(last_write));
  ASSERT_EQ(SendResp(leader, {"GET", "k"}), Bulk("v2"));
  ASSERT_EQ(SendResp(other, {"GET", "k"}), Bulk("v2"));
  StopNode(other);
  StopNode(leader);

  // 先恢复落后节点。全组重启后不再写入，必须靠新任期空操作提交旧日志。
  ASSERT_TRUE(StartNode(lagging).ok());
  ASSERT_TRUE(StartNode(other).ok());
  ASSERT_TRUE(StartNode(leader).ok());
  const auto elected = WaitForLeader();
  ASSERT_LT(elected, nodes_.size());
  ASSERT_TRUE(WaitUntil([&] {
    const auto state = nodes_[elected].raft->GetStatus();
    return state.role == RaftRole::kLeader && state.commit_index > last_write;
  }, 8000));
  ASSERT_TRUE(WaitAllRunningApplied(nodes_[elected].raft->GetStatus().commit_index));
  for (std::size_t index = 0U; index < nodes_.size(); ++index) {
    EXPECT_EQ(SendResp(index, {"GET", "k"}), Bulk("v2")) << index;
  }
}

TEST_F(ThreeNodeCluster, MinorityCannotCommitWritesWithoutQuorum) {
  const auto leader = WaitForLeader();
  ASSERT_LT(leader, nodes_.size());
  ASSERT_EQ(SendResp(leader, {"SET", "baseline", "value"}), "+OK\r\n");
  ASSERT_TRUE(WaitAllRunningApplied(nodes_[leader].raft->GetStatus().last_applied));
  for (std::size_t index = 0U; index < nodes_.size(); ++index)
    if (index != leader) StopNode(index);
  RaftKvCommand command;
  command.key = "blocked";
  command.value = "v";
  const auto status = nodes_[leader].raft->Propose(command, nullptr, nullptr, 250);
  EXPECT_TRUE(status.IsTimedOut() || status.IsBusy()) << status.ToString();
  std::string value;
  EXPECT_TRUE(nodes_[leader].db->Get("blocked", &value).IsNotFound());
  EXPECT_EQ(SendResp(leader, {"GET", "blocked"}), "$-1\r\n");
}
}  // 匿名命名空间
}  // namespace nexuskv
