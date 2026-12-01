// 使用真实回环 TCP；共享客户端和原子计数验证多 Reactor 的并发边界。
#include "nexuskv/raft/peer_rpc.h"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {
using Clock = std::chrono::steady_clock;

sockaddr_in Loopback(std::uint16_t port) {
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  return address;
}

// 测试失败提前返回时仍关闭描述符，避免后续用例受到连接泄漏影响。
class Socket {
 public:
  explicit Socket(int value = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0))
      : fd(value) { Check(fd); }
  ~Socket() { ::close(fd); }
  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;
  std::uint16_t Listen() const {
    auto address = Loopback(0);
    Check(::bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)));
    Check(::listen(fd, 8));
    socklen_t length = sizeof(address);
    Check(::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length));
    return ntohs(address.sin_port);
  }
  static void Check(int result) {
    if (result < 0) throw std::system_error(errno, std::generic_category());
  }
  const int fd;
};

// 工作线程只 accept 后持有连接，不读写；析构发出退出信号并 join，不依赖 RPC 成败。
class StalledServer {
 public:
  StalledServer() : port(listener.Listen()), worker([this] {
    pollfd ready{listener.fd, POLLIN, 0};
    while (!stop.load(std::memory_order_relaxed)) {
      if (::poll(&ready, 1, 5) <= 0) continue;
      const int accepted = ::accept4(listener.fd, nullptr, nullptr,
                                      SOCK_NONBLOCK | SOCK_CLOEXEC);
      if (accepted < 0) continue;
      const Socket connection(accepted);
      while (!stop.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      break;
    }
  }) {}
  ~StalledServer() { stop.store(true, std::memory_order_relaxed); worker.join(); }
  // 监听 socket 本身也非阻塞，避免 poll 后连接被撤回导致 accept 卡住退出。
  Socket listener{::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0)};
  const std::uint16_t port;
  std::atomic<bool> stop{false};
  std::thread worker;
};

class PeerRpcTest : public ::testing::Test {
 protected:
  void SetUp() override {
    TcpServerOptions options;
    options.port = 0;
    options.io_threads = 2;
    options.idle_timeout_ms = 0;
    PeerRpcHandlers handlers;
    handlers.on_request_vote = [this](const RequestVoteArgs& args) {
      EXPECT_EQ(args.candidate_id, vote.candidate_id);
      EXPECT_EQ(args.last_log_index, vote.last_log_index);
      EXPECT_EQ(args.last_log_term, vote.last_log_term);
      votes.fetch_add(1, std::memory_order_relaxed);
      return RequestVoteReply{args.term + 1, true};
    };
    handlers.on_append_entries = [this](const AppendEntriesArgs& args) {
      EXPECT_EQ(args.leader_id, append.leader_id);
      EXPECT_EQ(args.leader_client_addr, append.leader_client_addr);
      EXPECT_EQ(args.prev_log_index, append.prev_log_index);
      EXPECT_EQ(args.prev_log_term, append.prev_log_term);
      EXPECT_EQ(args.leader_commit, append.leader_commit);
      EXPECT_EQ(args.entries.size(), append.entries.size());
      for (std::size_t i = 0; i < args.entries.size() && i < append.entries.size(); ++i) {
        EXPECT_EQ(args.entries[i].index, append.entries[i].index);
        EXPECT_EQ(args.entries[i].term, append.entries[i].term);
        EXPECT_EQ(args.entries[i].command, append.entries[i].command);
      }
      appends.fetch_add(1, std::memory_order_relaxed);
      return AppendEntriesReply{args.term + 1, true, args.prev_log_index + 1,
                                args.prev_log_term};
    };
    server = std::make_unique<PeerRpcServer>(options, std::move(handlers));
    ASSERT_TRUE(server->Start().ok());
    peer.raft_port = server->ListenPort();
  }
  void TearDown() override { server.reset(); }
  const RequestVoteArgs vote{7, 3, 11, 6};
  const AppendEntriesArgs append{7, 3, "127.0.0.1:6379", 11, 6,
      {{12, 7, ""}, {13, 7, std::string("a\0b", 3)}, {14, 7, std::string("\0", 1)}}, 13};
  std::atomic<int> votes{0}, appends{0};
  PeerEndpoint peer;
  PeerRpcClient client;
  // 最后声明服务，使其优先析构，确保计数器和请求样本在回调退出前一直有效。
  std::unique_ptr<PeerRpcServer> server;
};

TEST_F(PeerRpcTest, RequestVoteAndAppendEntriesRoundTrip) {
  RequestVoteReply voted;
  ASSERT_TRUE(client.SendRequestVote(peer, vote, &voted).ok());
  EXPECT_EQ(voted.term, vote.term + 1);
  EXPECT_TRUE(voted.vote_granted);
  AppendEntriesReply appended;
  ASSERT_TRUE(client.SendAppendEntries(peer, append, &appended).ok());
  EXPECT_EQ(appended.term, append.term + 1);
  EXPECT_TRUE(appended.success);
  EXPECT_EQ(appended.conflict_index, 12U);
  EXPECT_EQ(appended.conflict_term, 6U);
  EXPECT_EQ(votes.load(), 1);
  EXPECT_EQ(appends.load(), 1);
}

TEST_F(PeerRpcTest, ConcurrentClientsUnderMultiReactor) {
  std::vector<std::thread> workers;
  for (int thread_index = 0; thread_index < 4; ++thread_index) {
    workers.emplace_back([this, thread_index] {
      for (int i = 0; i < 30; ++i) {
        auto request_vote = vote;
        auto request_append = append;
        request_vote.term = static_cast<std::uint64_t>(thread_index * 30 + i + 1);
        request_append.term = request_vote.term;
        RequestVoteReply voted;
        AppendEntriesReply appended;
        EXPECT_TRUE(client.SendRequestVote(peer, request_vote, &voted).ok());
        EXPECT_EQ(voted.term, request_vote.term + 1);
        EXPECT_TRUE(voted.vote_granted);
        EXPECT_TRUE(client.SendAppendEntries(peer, request_append, &appended).ok());
        EXPECT_EQ(appended.term, request_append.term + 1);
        EXPECT_TRUE(appended.success);
        EXPECT_EQ(appended.conflict_index, 12U);
        EXPECT_EQ(appended.conflict_term, 6U);
      }
    });
  }
  for (auto& worker : workers) worker.join();
  EXPECT_EQ(votes.load(), 120);
  EXPECT_EQ(appends.load(), 120);
}

TEST_F(PeerRpcTest, RejectsUnreachablePortFast) {
  PeerEndpoint unavailable;
  { const Socket reservation; unavailable.raft_port = reservation.Listen(); }
  RequestVoteReply reply;
  const auto started = Clock::now();
  const Status status = client.SendRequestVote(unavailable, vote, &reply, 100);
  EXPECT_TRUE(status.IsIOError() || status.IsTimedOut());
  EXPECT_LT(Clock::now() - started, std::chrono::milliseconds(300));
}

TEST_F(PeerRpcTest, TimesOutWhenServerStalls) {
  StalledServer stalled;
  PeerEndpoint endpoint;
  endpoint.raft_port = stalled.port;
  RequestVoteReply reply;
  const auto started = Clock::now();
  const Status status = client.SendRequestVote(endpoint, vote, &reply, 80);
  const auto elapsed = Clock::now() - started;
  EXPECT_TRUE(status.IsTimedOut()) << status.ToString();
  EXPECT_GE(elapsed, std::chrono::milliseconds(70));
  EXPECT_LT(elapsed, std::chrono::milliseconds(300));
}

TEST_F(PeerRpcTest, ClosesConnectionOnMalformedFrame) {
  const Socket raw;
  const auto address = Loopback(peer.raft_port);
  ASSERT_EQ(::connect(raw.fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);
  std::string bytes;
  ASSERT_TRUE(EncodeBinaryFrame(BinaryFrame{RaftMsgType::kRequestVoteReq, 1, ""}, &bytes).ok());
  bytes[0] = 'X';  // 只损坏 Magic，服务端必须在处理任何业务回调前关闭连接。
  std::string_view unsent(bytes);
  while (!unsent.empty()) {
    const auto sent = ::send(raw.fd, unsent.data(), unsent.size(), MSG_NOSIGNAL);
    if (sent < 0 && errno == EINTR) continue;
    ASSERT_GT(sent, 0);
    unsent.remove_prefix(static_cast<std::size_t>(sent));
  }
  pollfd ready{raw.fd, POLLIN, 0};
  ASSERT_GT(::poll(&ready, 1, 200), 0);
  char byte = '\0';
  const auto received = ::recv(raw.fd, &byte, 1, MSG_DONTWAIT);
  EXPECT_TRUE(received == 0 || (received < 0 && errno == ECONNRESET));
  EXPECT_EQ(votes.load(), 0);
  RequestVoteReply reply;
  ASSERT_TRUE(client.SendRequestVote(peer, vote, &reply).ok());
  EXPECT_EQ(reply.term, vote.term + 1);
  EXPECT_TRUE(reply.vote_granted);
}

}  // namespace
}  // namespace nexuskv
