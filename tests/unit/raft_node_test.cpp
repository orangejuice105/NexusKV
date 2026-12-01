// 小超时只用于真实选举；协议分支直接调用入口，避免依赖网络时序和长时间睡眠。
#include "nexuskv/raft/raft_node.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <system_error>
#include <thread>

namespace nexuskv {
namespace {

bool WaitFor(const std::function<bool()>& ready) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(300);
  do {
    if (ready()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  } while (std::chrono::steady_clock::now() < deadline);
  return ready();
}

RaftKvCommand Set(std::string key, std::string value) {
  RaftKvCommand cmd;
  cmd.key = std::move(key);
  cmd.value = std::move(value);
  return cmd;
}

RaftLogEntry Entry(std::uint64_t index, std::uint64_t term,
                   const std::string& key, const std::string& value) {
  std::string bytes;
  EXPECT_TRUE(EncodeRaftKvCommand(Set(key, value), &bytes).ok());
  return {index, term, bytes};
}

class RaftNodeTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() / "nexuskv-node-XXXXXX").string();
    const char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    root_ = created;
    ASSERT_TRUE(DbEngine::Open(root_ + "/db", DbOptions{}, &engine_).ok());
    config_.node_id = 1;
    config_.raft_dir = root_ + "/raft";
    config_.client_addr = "127.0.0.1:6380";
    config_.election_timeout_min_ms = 15;
    config_.election_timeout_max_ms = 25;
    config_.heartbeat_interval_ms = 5;
    config_.rpc_timeout_ms = 30;
  }
  void TearDown() override {
    // 先回收所有 Raft 线程，再销毁引擎，最后删除本用例独占的临时目录。
    node_.reset();
    engine_.reset();
    if (!root_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(root_, error);
      EXPECT_FALSE(static_cast<bool>(error)) << error.message();
    }
  }
  Status Open(bool start = false) {
    node_.reset();
    const Status status = RaftNode::Open(config_, engine_.get(), &node_);
    return status.ok() && start ? node_->Start() : status;
  }
  bool IsLeader() const { return node_->GetStatus().role == RaftRole::kLeader; }
  std::string root_;
  RaftConfig config_;
  std::unique_ptr<DbEngine> engine_;
  std::unique_ptr<RaftNode> node_;
};

TEST_F(RaftNodeTest, SingleNodeElectsItselfAndAppliesSetAndDel) {
  // 自身 peer 被过滤后仍是单节点，验证多数派公式及幂等启动。
  PeerEndpoint self;
  self.node_id = config_.node_id;
  config_.peers.push_back(self);
  ASSERT_TRUE(Open(true).ok());
  ASSERT_TRUE(node_->Start().ok());
  ASSERT_GT(node_->RaftListenPort(), 0U);
  ASSERT_TRUE(WaitFor([this] { return IsLeader(); }));
  ASSERT_TRUE(node_->Propose(Set("key", "value")).ok());
  std::string value;
  ASSERT_TRUE(engine_->Get("key", &value).ok());
  EXPECT_EQ(value, "value");
  RaftKvCommand del;
  del.type = RaftCommandType::kDel;
  del.del_keys = {"key", "key", "missing"};
  std::int64_t deleted = -1;
  ASSERT_TRUE(node_->Propose(del, &deleted).ok());
  EXPECT_EQ(deleted, 1);
  EXPECT_TRUE(engine_->Get("key", &value).IsNotFound());
  const auto handler = node_->MakeRespWriteHandler();
  std::string response;
  ASSERT_TRUE(handler(RespCommand{{"SET", "hook", "value", "SYNC"}}, &response).ok());
  EXPECT_EQ(response, "+OK\r\n");
  ASSERT_TRUE(engine_->Get("hook", &value).ok());
  EXPECT_EQ(value, "value");
  ASSERT_TRUE(handler(RespCommand{{"DEL", "hook", "hook", "missing"}}, &response).ok());
  EXPECT_EQ(response, ":1\r\n");
  EXPECT_TRUE(engine_->Get("hook", &value).IsNotFound());
  EXPECT_EQ(node_->GetStatus().last_applied, 4U);
  EXPECT_EQ(node_->GetStatus().commit_index, 4U);
  std::thread stop_one([this] { node_->Stop(); });
  std::thread stop_two([this] { node_->Stop(); });
  stop_one.join();
  stop_two.join();
  node_->Stop();
}

TEST_F(RaftNodeTest, RequestVoteEnforcesTermAndLogUpToDateRule) {
  auto faults = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
  config_.file_system = faults;
  ASSERT_TRUE(Open().ok());
  ASSERT_TRUE(node_->HandleAppendEntries(
      {3, 2, "", 0, 0, {Entry(1, 2, "a", "1"), Entry(2, 3, "b", "2")}, 0}).success);
  const auto stale = node_->HandleRequestVote({2, 2, 2, 3});
  EXPECT_FALSE(stale.vote_granted);
  EXPECT_EQ(stale.term, 3U);
  EXPECT_FALSE(node_->HandleRequestVote({3, 2, 99, 2}).vote_granted);
  faults->InjectWriteError("raft_meta");
  EXPECT_FALSE(node_->HandleRequestVote({4, 2, 2, 3}).vote_granted);
  EXPECT_EQ(node_->GetStatus().current_term, 3U);  // 落盘失败不能发布新任期。
  EXPECT_FALSE(node_->HandleRequestVote({3, 2, 2, 3}).vote_granted);
  EXPECT_FALSE(node_->GetStatus().voted_for.has_value());
  faults->ClearFaults();
  EXPECT_TRUE(node_->HandleRequestVote({3, 2, 2, 3}).vote_granted);
  EXPECT_TRUE(node_->HandleRequestVote({3, 2, 2, 3}).vote_granted);
  EXPECT_FALSE(node_->HandleRequestVote({3, 3, 2, 3}).vote_granted);
  EXPECT_FALSE(node_->HandleRequestVote({4, 3, 1, 3}).vote_granted);
  ASSERT_TRUE(Open().ok());  // 高任期即使拒绝投票，也必须持久化清空旧投票。
  EXPECT_EQ(node_->GetStatus().current_term, 4U);
  EXPECT_FALSE(node_->GetStatus().voted_for.has_value());
  EXPECT_TRUE(node_->HandleRequestVote({4, 3, 1, 4}).vote_granted);
  ASSERT_TRUE(Open().ok());
  EXPECT_EQ(node_->GetStatus().current_term, 4U);
  EXPECT_EQ(node_->GetStatus().voted_for, std::optional<std::uint32_t>{3});
  EXPECT_FALSE(node_->HandleRequestVote({4, 2, 99, 4}).vote_granted);
}

TEST_F(RaftNodeTest, AppendEntriesHandlesConflictTruncationAndCommit) {
  config_.election_timeout_min_ms = config_.election_timeout_max_ms = 10000;
  ASSERT_TRUE(Open().ok());
  ASSERT_TRUE(node_->HandleAppendEntries({4, 2, "", 0, 0,
      {Entry(1, 1, "a", "old"), Entry(2, 2, "b", "stale"),
       Entry(3, 2, "c", "stale"), Entry(4, 3, "d", "discard")}, 0}).success);
  auto reply = node_->HandleAppendEntries({4, 2, "", 6, 3, {}, 0});
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 5U);
  EXPECT_EQ(reply.conflict_term, 0U);
  reply = node_->HandleAppendEntries({4, 2, "", 3, 9, {}, 0});
  EXPECT_FALSE(reply.success);
  EXPECT_EQ(reply.conflict_index, 2U);
  EXPECT_EQ(reply.conflict_term, 2U);
  EXPECT_FALSE(node_->HandleAppendEntries(
      {4, 2, "", 1, 1, {Entry(3, 4, "b", "bad")}, 0}).success);
  EXPECT_EQ(node_->GetStatus().last_log_index, 4U);
  ASSERT_TRUE(node_->HandleAppendEntries({4, 2, "", 1, 1,
      {Entry(2, 4, "b", "new"), Entry(3, 4, "c", "new")}, 0}).success);
  EXPECT_EQ(node_->GetStatus().last_log_index, 3U);
  const AppendEntriesArgs old_prefix{4, 2, "", 0, 0, {Entry(1, 1, "a", "old")}, 3};
  ASSERT_TRUE(node_->HandleAppendEntries(old_prefix).success);
  EXPECT_EQ(node_->GetStatus().last_log_index, 3U);  // 短旧请求不能误删合法后缀。
  EXPECT_EQ(node_->GetStatus().commit_index, 1U);    // 只能提交本请求确认的前缀。
  ASSERT_TRUE(node_->Start().ok());
  ASSERT_TRUE(WaitFor([this] { return node_->GetStatus().last_applied == 1U; }));
  std::string value;
  ASSERT_TRUE(engine_->Get("a", &value).ok());
  EXPECT_EQ(value, "old");
  EXPECT_TRUE(engine_->Get("b", &value).IsNotFound());
  ASSERT_TRUE(node_->HandleAppendEntries({4, 2, "", 3, 4, {}, 3}).success);
  ASSERT_TRUE(WaitFor([this] { return node_->GetStatus().last_applied == 3U; }));
  ASSERT_TRUE(engine_->Get("b", &value).ok());
  EXPECT_EQ(value, "new");
  ASSERT_TRUE(engine_->Get("c", &value).ok());
  EXPECT_EQ(value, "new");
  EXPECT_TRUE(engine_->Get("d", &value).IsNotFound());
  EXPECT_TRUE(node_->HandleAppendEntries(old_prefix).success);
  EXPECT_EQ(node_->GetStatus().commit_index, 3U);
  EXPECT_FALSE(node_->HandleAppendEntries(
      {5, 2, "", 1, 1, {Entry(2, 5, "b", "unsafe")}, 3}).success);
}

TEST_F(RaftNodeTest, FollowerProposeReturnsBusyWithLeaderRedirectAddr) {
  ASSERT_TRUE(Open().ok());
  ASSERT_TRUE(node_->HandleAppendEntries({7, 2, "127.0.0.1:6379", 0, 0, {}, 0}).success);
  std::string redirect;
  EXPECT_TRUE(node_->Propose(Set("a", "b"), nullptr, &redirect).IsBusy());
  EXPECT_EQ(redirect, "127.0.0.1:6379");
  std::string response;
  EXPECT_TRUE(node_->MakeRespWriteHandler()(RespCommand{{"SET", "a", "b"}}, &response).IsBusy());
  EXPECT_EQ(response, "-MOVED 127.0.0.1:6379\r\n");
  std::string value;
  EXPECT_TRUE(engine_->Get("a", &value).IsNotFound());
}

TEST_F(RaftNodeTest, HigherTermInAppendEntriesStepsDownLeaderAndFailsPending) {
  ASSERT_TRUE(Open(true).ok());
  ASSERT_TRUE(WaitFor([this] { return IsLeader(); }));
  auto term = node_->GetStatus().current_term + 1U;
  ASSERT_TRUE(node_->HandleAppendEntries({term, 2, "127.0.0.1:6379", 0, 0, {}, 0}).success);
  EXPECT_EQ(node_->GetStatus().role, RaftRole::kFollower);
  EXPECT_EQ(node_->GetStatus().current_term, term);
  EXPECT_EQ(node_->GetStatus().leader_client_addr, "127.0.0.1:6379");
  node_->Stop();
  // 再用可投票但拒绝复制条目的 peer，确定性制造一个尚未提交的提案。
  PeerRpcHandlers handlers;
  handlers.on_request_vote = [](const RequestVoteArgs& args) { return RequestVoteReply{args.term, true}; };
  handlers.on_append_entries = [](const AppendEntriesArgs& args) {
    return AppendEntriesReply{args.term, args.entries.empty(), 1, 0};
  };
  TcpServerOptions options;
  options.io_threads = 0;
  options.idle_timeout_ms = 0;
  PeerRpcServer peer_server(options, std::move(handlers));
  ASSERT_TRUE(peer_server.Start().ok());
  PeerEndpoint peer;
  peer.node_id = 2;
  peer.raft_port = peer_server.ListenPort();
  config_.peers = {peer};
  ASSERT_TRUE(Open(true).ok());
  ASSERT_TRUE(WaitFor([this] { return IsLeader(); }));
  auto pending = std::async(std::launch::async, [this] {
    return node_->Propose(Set("pending", "value"), nullptr, nullptr, 300);
  });
  ASSERT_TRUE(WaitFor([this] { return node_->GetStatus().last_log_index == 1U; }));
  term = node_->GetStatus().current_term + 1U;
  ASSERT_TRUE(node_->HandleAppendEntries({term, 2, "127.0.0.1:6379", 0, 0, {}, 0}).success);
  EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)), std::future_status::ready);
  EXPECT_TRUE(pending.get().IsBusy());
  node_->Stop();  // peer_server 析构前，先收回所有可能访问它的 RPC 任务。
}

}  // namespace
}  // namespace nexuskv
