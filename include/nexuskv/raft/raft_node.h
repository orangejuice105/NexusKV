// Figure 2 共识核心：持久化任期/投票/日志，串行应用已提交的 KV 命令。
#ifndef NEXUSKV_RAFT_RAFT_NODE_H_
#define NEXUSKV_RAFT_RAFT_NODE_H_

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "nexuskv/common/bounded_thread_pool.h"
#include "nexuskv/common/file_system.h"
#include "nexuskv/common/status.h"
#include "nexuskv/net/command_dispatcher.h"
#include "nexuskv/raft/binary_frame.h"
#include "nexuskv/raft/peer_rpc.h"
#include "nexuskv/raft/raft_log_store.h"
#include "nexuskv/storage/db_engine.h"

namespace nexuskv {

enum class RaftRole : std::uint8_t { kFollower = 0, kCandidate = 1, kLeader = 2 };

struct RaftConfig {
  std::uint32_t node_id = 0;                // 本节点唯一 ID，必须大于零。
  std::string raft_dir;                    // 存放 raft_meta 与 raft_log.wal。
  std::string bind_host = "127.0.0.1";      // 本节点 Raft RPC 监听地址。
  std::uint16_t raft_port = 0;              // 零表示由内核分配临时端口。
  std::string client_addr;                 // 对外 RESP 地址，用于 MOVED。
  std::vector<PeerEndpoint> peers;          // 其他节点；自动跳过自身 ID。
  std::uint64_t election_timeout_min_ms = 180;
  std::uint64_t election_timeout_max_ms = 360;
  std::uint64_t heartbeat_interval_ms = 50;
  std::uint64_t rpc_timeout_ms = 150;
  std::size_t rpc_io_threads = 1;
  std::shared_ptr<FileSystem> file_system;  // 空时使用 NewPosixFileSystem()。
};

struct RaftStatus {
  std::uint32_t node_id = 0;
  RaftRole role = RaftRole::kFollower;
  std::uint64_t current_term = 0;
  std::optional<std::uint32_t> voted_for;
  std::uint32_t leader_id = 0;
  std::string leader_client_addr;
  std::uint64_t last_log_index = 0;
  std::uint64_t last_log_term = 0;
  std::uint64_t commit_index = 0;
  std::uint64_t last_applied = 0;
  std::string apply_error;  // 正常时为空，状态机停止应用时保留首次失败原因。
};

// engine 必须存活到 Stop 返回；外部调用及 RESP 回调必须在节点析构前结束。
// Open 不启动线程，RPC 入口也可在 Start 前用于协议验证；Stop 后不支持重启。
class RaftNode {
 public:
  static Status Open(const RaftConfig& config, DbEngine* engine,
                     std::unique_ptr<RaftNode>* out);
  ~RaftNode();
  RaftNode(const RaftNode&) = delete;
  RaftNode& operator=(const RaftNode&) = delete;
  RaftNode(RaftNode&&) = delete;
  RaftNode& operator=(RaftNode&&) = delete;

  Status Start();
  void Stop();
  std::uint16_t RaftListenPort() const noexcept;
  RaftStatus GetStatus() const;
  Status Propose(const RaftKvCommand& cmd, std::int64_t* deleted_count = nullptr,
                 std::string* redirect_leader_addr = nullptr,
                 std::uint64_t timeout_ms = 3000);
  WriteHandler MakeRespWriteHandler(std::uint64_t propose_timeout_ms = 3000);
  // 每次执行 INFO 时采样当前状态，服务启动后发生的选举和应用进度均可见。
  InfoProvider MakeRespInfoProvider() const;
  RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
  AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);

 private:
  using Clock = std::chrono::steady_clock;
  struct PendingProposal {
    std::uint64_t term = 0;
    bool done = false;
    Status status;
    std::int64_t deleted_count = 0;
    std::condition_variable cv;  // 和所有其他状态一样，仅配合 mu_ 使用。
  };
  struct PeerState {
    PeerEndpoint endpoint;
    std::uint64_t next_index = 1;
    std::uint64_t match_index = 0;
    bool append_in_flight = false;
    bool replication_needed = false;
    bool vote_in_flight = false;
    std::uint64_t vote_term = 0;
  };

  RaftNode(const RaftConfig& config, DbEngine* engine);
  // 所有 Locked 方法要求调用方持有 mu_；投递任务可以持锁，网络调用不可以。
  void ResetElectionDeadlineLocked();
  Status BecomeFollowerLocked(std::uint64_t term, std::uint32_t leader_id,
                              const std::string& leader_addr);
  void BeginElectionLocked();
  void BecomeLeaderLocked();
  void ScheduleVoteLocked(std::size_t peer_index);
  void ScheduleAppendLocked(std::size_t peer_index);
  void AdvanceLeaderCommitLocked();
  void FailPendingLocked(const Status& status);
  void TickerLoop();
  void ApplierLoop();
  Status ApplyCommand(const RaftLogEntry& entry, std::int64_t* deleted_count);

  const RaftConfig config_;
  DbEngine* const engine_;
  // 生命周期锁只串行化 Start/Stop 和 join；锁序只允许 lifecycle_mu_ -> mu_。
  // 工作线程和业务方法绝不取得生命周期锁；所有 join 都在 mu_ 之外执行。
  std::mutex lifecycle_mu_;
  bool shutdown_complete_ = false;  // 仅由生命周期锁保护。
  mutable std::mutex mu_;
  std::condition_variable state_cv_;
  std::condition_variable apply_cv_;
  bool started_ = false;
  bool stopped_ = false;
  RaftRole role_ = RaftRole::kFollower;
  std::uint64_t current_term_ = 0;
  std::optional<std::uint32_t> voted_for_;
  std::uint32_t leader_id_ = 0;
  std::string leader_client_addr_;
  std::uint64_t commit_index_ = 0;
  std::uint64_t last_applied_ = 0;
  Status apply_error_;  // 由 mu_ 保护，失败后锁存，禁止越过失败条目或参与选举。
  std::size_t quorum_ = 1;
  std::size_t votes_ = 0;
  std::mt19937_64 random_;
  Clock::time_point election_deadline_;
  Clock::time_point heartbeat_deadline_;
  std::vector<PeerState> peers_;
  std::map<std::uint64_t, std::shared_ptr<PendingProposal>> pending_proposals_;
  std::unique_ptr<RaftLogStore> log_store_;
  PeerRpcClient rpc_client_;
  // 资源发布后不再替换；Stop 只关闭资源，待全部调用结束后才由析构销毁。
  std::unique_ptr<BoundedThreadPool> rpc_pool_;
  std::unique_ptr<PeerRpcServer> rpc_server_;
  std::thread ticker_thread_;
  std::thread applier_thread_;
};

}  // namespace nexuskv

#endif  // NEXUSKV_RAFT_RAFT_NODE_H_
