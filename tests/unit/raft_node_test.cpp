// 小超时只用于真实选举；协议分支直接调用入口，避免依赖网络时序和长时间睡眠。
#include "nexuskv/raft/raft_node.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace nexuskv {
namespace {

bool WaitFor(const std::function<bool()>& ready,
             std::chrono::milliseconds timeout = std::chrono::milliseconds(300)) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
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
  ASSERT_TRUE(WaitFor([this] { return IsLeader() && node_->GetStatus().last_applied == 1U; }));
  // 首条空操作已提交并应用，数据库的写序号和内存表仍应保持初始状态。
  EXPECT_EQ(node_->GetStatus().commit_index, 1U);
  EXPECT_TRUE(node_->GetStatus().apply_error.empty());
  EXPECT_EQ(engine_->GetStats().last_sequence, 0U);
  EXPECT_EQ(engine_->GetStats().active_mem_entries, 0U);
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
  EXPECT_EQ(node_->GetStatus().last_applied, 5U);
  EXPECT_EQ(node_->GetStatus().commit_index, 5U);
  std::thread stop_one([this] { node_->Stop(); });
  std::thread stop_two([this] { node_->Stop(); });
  stop_one.join();
  stop_two.join();
  node_->Stop();
}

TEST_F(RaftNodeTest, NoopWriteFailurePreventsLeadership) {
  // 任期和自投票可以持久化，只有新任期的第一条日志写入失败。
  auto faults = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
  config_.file_system = faults;
  ASSERT_TRUE(Open().ok());
  faults->InjectWriteError("raft_log.wal");
  ASSERT_TRUE(node_->Start().ok());
  ASSERT_TRUE(WaitFor([this] { return node_->GetStatus().current_term > 0U; }));
  const auto state = node_->GetStatus();
  EXPECT_EQ(state.role, RaftRole::kFollower);
  EXPECT_EQ(state.leader_id, 0U);
  EXPECT_EQ(state.last_log_index, 0U);
  EXPECT_EQ(state.commit_index, 0U);
  EXPECT_TRUE(node_->Propose(Set("a", "v")).IsBusy());
}

TEST_F(RaftNodeTest, ApplyFailureHaltsLastAppliedAndStepsDownLeader) {
  // 仅给状态机的 WAL 注入故障，确保 Raft 日志已经持久化并提交。
  auto faults = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
  DbOptions options;
  options.file_system = faults;
  engine_.reset();
  ASSERT_TRUE(DbEngine::Open(root_ + "/db", options, &engine_).ok());
  ASSERT_TRUE(Open(true).ok());
  ASSERT_TRUE(WaitFor([this] { return IsLeader(); }));
  faults->InjectWriteError(".wal");
  const auto result = node_->Propose(Set("a", "v"));
  ASSERT_TRUE(result.IsIOError()) << result.ToString();
  const auto failed = node_->GetStatus();
  EXPECT_EQ(failed.last_applied, 1U);
  EXPECT_EQ(failed.commit_index, 2U);
  EXPECT_LT(failed.last_applied, failed.commit_index);
  EXPECT_EQ(failed.role, RaftRole::kFollower);
  EXPECT_EQ(failed.leader_id, 0U);
  EXPECT_TRUE(failed.leader_client_addr.empty());
  EXPECT_FALSE(failed.apply_error.empty());

  // 即使底层故障解除，也不得跳过失败项、追加新提案或响应更高任期的投票。
  faults->ClearFaults();
  EXPECT_TRUE(node_->Propose(Set("b", "v")).IsIOError());
  const auto vote = node_->HandleRequestVote(
      {failed.current_term + 1U, 2U, failed.last_log_index, failed.last_log_term});
  EXPECT_FALSE(vote.vote_granted);
  EXPECT_EQ(vote.term, failed.current_term);
  EXPECT_EQ(node_->GetStatus().last_log_index, failed.last_log_index);
  EXPECT_EQ(node_->GetStatus().last_applied, failed.last_applied);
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

TEST_F(RaftNodeTest, RejectsOversizedEntryAndSplitsLargeCatchupBatches) {
  constexpr std::uint64_t kEntryCount = 128U;
  constexpr std::size_t kBatchBytes = 4U * 1024U * 1024U;
  // 预置旧任期日志。仅值就占满 16 MiB，连同键和各层头部必然超出单帧。
  {
    std::unique_ptr<RaftLogStore> store;
    ASSERT_TRUE(RaftLogStore::Open(NewPosixFileSystem(), config_.raft_dir, &store).ok());
    ASSERT_TRUE(store->SaveVoteState(1U, std::nullopt).ok());
    const std::string value(128U * 1024U, 'v');
    std::vector<RaftLogEntry> entries;
    for (std::uint64_t index = 1U; index <= kEntryCount; ++index) {
      entries.push_back(Entry(index, 1U, std::to_string(index), value));
    }
    ASSERT_TRUE(store->AppendEntries(entries).ok());
    ASSERT_TRUE(store->Close().ok());
  }

  // 对端只打开协议入口，使用独立的 Raft 目录，不启动选举和状态机线程。
  RaftConfig follower_config = config_;
  follower_config.node_id = 2U;
  follower_config.raft_dir = root_ + "/follower";
  std::unique_ptr<RaftNode> follower;
  ASSERT_TRUE(RaftNode::Open(follower_config, engine_.get(), &follower).ok());
  std::size_t batches = 0;
  bool first_append = true;
  bool saw_large_entry = false;
  PeerRpcHandlers handlers;
  handlers.on_request_vote = [&](const RequestVoteArgs& args) {
    return follower->HandleRequestVote(args);
  };
  handlers.on_append_entries = [&](const AppendEntriesArgs& args) {
    if (first_append) {
      // 对端尚无历史日志，首轮请求也应直接携带新任期的空操作，再按冲突索引回退。
      first_append = false;
      EXPECT_EQ(args.prev_log_index, kEntryCount);
      EXPECT_EQ(args.entries.size(), 1U);
      if (!args.entries.empty()) {
        EXPECT_EQ(args.entries.front().command, "\x03");
        EXPECT_EQ(args.entries.front().term, args.term);
      }
    }
    const auto reply = follower->HandleAppendEntries(args);
    if (reply.success && !args.entries.empty()) {
      ++batches;
      std::string payload;
      EXPECT_TRUE(EncodeAppendEntriesArgs(args, &payload).ok());
      if (payload.size() > kBatchBytes) {
        EXPECT_EQ(args.entries.size(), 1U);
        saw_large_entry = true;
      }
    }
    return reply;
  };
  TcpServerOptions options;
  options.io_threads = 0;  // 单个 IO 线程记录批次，Stop 回收线程后再读取统计。
  options.idle_timeout_ms = 0;
  PeerRpcServer peer_server(options, std::move(handlers));
  ASSERT_TRUE(peer_server.Start().ok());
  config_.peers = {{2U, "127.0.0.1", peer_server.ListenPort(), ""}};
  config_.rpc_timeout_ms = 5000;
  ASSERT_TRUE(Open(true).ok());
  constexpr auto kNoopIndex = kEntryCount + 1U;
  ASSERT_TRUE(WaitFor([&] {
    return node_->GetStatus().last_applied == kNoopIndex &&
           follower->GetStatus().commit_index == kNoopIndex;
  }, std::chrono::seconds(30)));

  // SET 单字节键的命令头和键共 10 字节。命令本身能编码，复制帧恰好多出一字节。
  const auto max_value = kRaftMaxBodyBytes - 44U - config_.client_addr.size() - 20U - 10U;
  const auto rejected = node_->Propose(Set("k", std::string(max_value + 1U, 'x')));
  EXPECT_TRUE(rejected.IsInvalidArgument()) << rejected.ToString();
  EXPECT_EQ(node_->GetStatus().last_log_index, kNoopIndex);

  // 单条合法大值即使超过批次预算，也必须能独占一帧完成复制。
  const auto accepted = node_->Propose(Set("large", std::string(kBatchBytes, 'y')),
                                       nullptr, nullptr, 15000);
  ASSERT_TRUE(accepted.ok()) << accepted.ToString();
  node_->Stop();
  peer_server.Stop();
  EXPECT_EQ(follower->GetStatus().last_log_index, kNoopIndex + 1U);
  EXPECT_GE(batches, 6U);  // 128 条旧日志至少分 5 批，另有一批单条大值。
  EXPECT_TRUE(saw_large_entry);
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
  config_.raft_dir = root_ + "/pending-raft";  // 隔离上一轮选举已经提交的空操作。
  ASSERT_TRUE(Open(true).ok());
  ASSERT_TRUE(WaitFor([this] { return IsLeader(); }));
  const auto base_index = node_->GetStatus().last_log_index;
  ASSERT_EQ(base_index, 1U);
  auto pending = std::async(std::launch::async, [this] {
    return node_->Propose(Set("pending", "value"), nullptr, nullptr, 300);
  });
  ASSERT_TRUE(WaitFor([this, base_index] {
    return node_->GetStatus().last_log_index == base_index + 1U;
  }));
  term = node_->GetStatus().current_term + 1U;
  ASSERT_TRUE(node_->HandleAppendEntries({term, 2, "127.0.0.1:6379", 0, 0, {}, 0}).success);
  EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(50)), std::future_status::ready);
  EXPECT_TRUE(pending.get().IsBusy());
  node_->Stop();  // peer_server 析构前，先收回所有可能访问它的 RPC 任务。
}

}  // namespace
}  // namespace nexuskv
