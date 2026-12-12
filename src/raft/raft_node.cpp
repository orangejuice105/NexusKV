#include "nexuskv/raft/raft_node.h"

#include <algorithm>
#include <exception>
#include <limits>
#include <locale>
#include <set>
#include <sstream>
#include <string_view>
#include <utility>

namespace nexuskv {
namespace {
using Clock = std::chrono::steady_clock;

// 与 EncodeAppendEntriesArgs 的线格式一致。固定部分包含地址长度和条目数，
// 每条日志另含索引、任期和命令长度，均计入帧的负载预算。
constexpr std::size_t kAppendEntriesFixedBytes = 44U;
constexpr std::size_t kEntryFixedBytes = 20U;
constexpr std::size_t kMaxBatchPayloadBytes = 4U * 1024U * 1024U;

// 客户提案与新任期空操作共用落盘前检查，确保单条日志能独立装入复制帧。
Status EncodeReplicableCommand(const RaftKvCommand& cmd, std::string_view leader_addr,
                               std::string* encoded) {
  const Status status = EncodeRaftKvCommand(cmd, encoded);
  if (!status.ok()) return status;
  if (kAppendEntriesFixedBytes + leader_addr.size() + kEntryFixedBytes +
      encoded->size() > kRaftMaxBodyBytes) {
    return Status::InvalidArgument("单条 Raft 命令超过复制帧上限");
  }
  return Status::OK();
}

// GCC 11 的 libtsan 只拦截 pthread_cond_timedwait（system_clock），
// 尚未拦截 glibc 2.34+ 的 pthread_cond_clockwait（steady_clock）。
// 这里仍以 steady_clock 判定期限（防止系统时钟跳变），但每次最多按短切片
// 转换成 system_clock 调用 cv.wait_until，兼顾单调语义与 TSan 精确追踪。
template <typename Predicate>
bool WaitUntilMonotonic(std::condition_variable& cv,
                        std::unique_lock<std::mutex>& lock,
                        Clock::time_point deadline,
                        Predicate predicate) {
  while (!predicate()) {
    const auto now = Clock::now();
    if (now >= deadline) return false;
    const auto slice = std::min(
        deadline - now,
        std::chrono::duration_cast<Clock::duration>(std::chrono::milliseconds(50)));
    const auto sys_deadline =
        std::chrono::system_clock::now() +
        std::chrono::duration_cast<std::chrono::system_clock::duration>(slice);
    cv.wait_until(lock, sys_deadline);
  }
  return true;
}

// 用户输入为无符号毫秒；先饱和再转换，避免 chrono 的有符号乘法溢出。
Clock::time_point DeadlineAfter(std::uint64_t timeout_ms) {
  const auto now = Clock::now();
  const auto available = std::chrono::duration_cast<std::chrono::milliseconds>(
      Clock::time_point::max() - now).count();
  const auto bounded = std::min(timeout_ms, static_cast<std::uint64_t>(available));
  return now + std::chrono::milliseconds(
      static_cast<std::chrono::milliseconds::rep>(bounded));
}

std::string Upper(std::string_view text) {
  std::string result(text);
  for (auto& byte : result) {
    if (byte >= 'a' && byte <= 'z') byte = static_cast<char>(byte - 'a' + 'A');
  }
  return result;
}

const char* RoleName(RaftRole role) {
  switch (role) {
    case RaftRole::kFollower: return "follower";
    case RaftRole::kCandidate: return "candidate";
    case RaftRole::kLeader: return "leader";
  }
  return "unknown";
}
}  // namespace

RaftNode::RaftNode(const RaftConfig& config, DbEngine* engine)
    : config_(config), engine_(engine),
      random_(0x9e3779b97f4a7c15ULL ^
              (static_cast<std::uint64_t>(config.node_id) << 32U) ^
              static_cast<std::uint64_t>(Clock::now().time_since_epoch().count())) {}

Status RaftNode::Open(const RaftConfig& config, DbEngine* engine,
                      std::unique_ptr<RaftNode>* out) {
  if (out == nullptr) return Status::InvalidArgument("RaftNode 输出指针为空");
  out->reset();
  if (engine == nullptr || config.node_id == 0 || config.raft_dir.empty() ||
      config.election_timeout_min_ms == 0 ||
      config.election_timeout_min_ms > config.election_timeout_max_ms ||
      config.heartbeat_interval_ms == 0 || config.rpc_timeout_ms == 0) {
    return Status::InvalidArgument("RaftNode 配置或数据库指针非法");
  }
  auto node = std::unique_ptr<RaftNode>(new RaftNode(config, engine));
  std::set<std::uint32_t> ids;
  for (const auto& peer : config.peers) {
    if (peer.node_id == config.node_id) continue;
    if (peer.node_id == 0 || !ids.insert(peer.node_id).second) {
      return Status::InvalidArgument("Raft peer ID 为零或重复");
    }
    PeerState state;
    state.endpoint = peer;
    node->peers_.push_back(std::move(state));
  }
  const auto fs = config.file_system ? config.file_system : NewPosixFileSystem();
  Status status = RaftLogStore::Open(fs, config.raft_dir, &node->log_store_);
  if (!status.ok()) return status;
  node->current_term_ = node->log_store_->CurrentTerm();
  node->voted_for_ = node->log_store_->VotedFor();
  node->quorum_ = (node->peers_.size() + 1U) / 2U + 1U;
  node->ResetElectionDeadlineLocked();  // 尚未发布对象，无并发访问。
  TcpServerOptions options;
  options.host = config.bind_host;
  options.port = config.raft_port;
  options.io_threads = config.rpc_io_threads;
  options.idle_timeout_ms = 0;
  PeerRpcHandlers handlers;
  handlers.on_request_vote = [ptr = node.get()](const RequestVoteArgs& args) {
    return ptr->HandleRequestVote(args);
  };
  handlers.on_append_entries = [ptr = node.get()](const AppendEntriesArgs& args) {
    return ptr->HandleAppendEntries(args);
  };
  node->rpc_server_ = std::make_unique<PeerRpcServer>(options, std::move(handlers));
  *out = std::move(node);
  return Status::OK();
}

RaftNode::~RaftNode() { Stop(); }

Status RaftNode::Start() {
  std::unique_lock<std::mutex> lifecycle_lock(lifecycle_mu_);
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (stopped_) return Status::Busy("RaftNode 已停止");
    if (started_) return Status::OK();
  }
  // 启动中途失败也走完整停机路径，回收已经创建的线程和服务器。
  const auto fail_start = [this, &lifecycle_lock](const Status& failure) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      stopped_ = true;
    }
    lifecycle_lock.unlock();
    Stop();
    return failure;
  };
  try {
    const auto workers = std::max(std::size_t{1}, std::min(std::size_t{8}, peers_.size()));
    rpc_pool_ = std::make_unique<BoundedThreadPool>(
        workers, std::max(std::size_t{1}, peers_.size()));
    const Status status = rpc_server_->Start();
    if (!status.ok()) return fail_start(status);
    {
      std::lock_guard<std::mutex> lock(mu_);
      ResetElectionDeadlineLocked();
    }
    applier_thread_ = std::thread(&RaftNode::ApplierLoop, this);
    ticker_thread_ = std::thread(&RaftNode::TickerLoop, this);
    std::lock_guard<std::mutex> lock(mu_);
    started_ = true;
  } catch (const std::exception& error) {
    return fail_start(Status::IOError("RaftNode 启动失败", error.what()));
  }
  return Status::OK();
}

void RaftNode::Stop() {
  std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mu_);
  if (shutdown_complete_) return;
  {
    std::lock_guard<std::mutex> lock(mu_);
    stopped_ = true;
    FailPendingLocked(Status::Busy("RaftNode 已停止"));
    state_cv_.notify_all();
    apply_cv_.notify_all();
  }
  // 先拒绝新 RPC，再回收投递者和执行者，最后才关日志；join 不能持 mu_。
  if (rpc_server_) rpc_server_->Stop();
  if (ticker_thread_.joinable()) ticker_thread_.join();
  if (rpc_pool_) rpc_pool_->Shutdown();
  if (applier_thread_.joinable()) applier_thread_.join();
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (log_store_) (void)log_store_->Close();
  }
  shutdown_complete_ = true;
}

std::uint16_t RaftNode::RaftListenPort() const noexcept {
  return rpc_server_->ListenPort();
}

RaftStatus RaftNode::GetStatus() const {
  std::lock_guard<std::mutex> lock(mu_);
  return {config_.node_id, role_, current_term_, voted_for_, leader_id_,
          leader_client_addr_, log_store_->LastIndex(), log_store_->LastTerm(),
          commit_index_, last_applied_,
          apply_error_.ok() ? std::string{} : apply_error_.ToString()};
}

InfoProvider RaftNode::MakeRespInfoProvider() const {
  return [this] {
    // 同一节只取一次快照，格式化时已释放共识锁。
    auto status = GetStatus();
    // 地址和错误消息可能含有换行，避免它们在 INFO 正文中产生额外字段。
    for (auto* value : {&status.leader_client_addr, &status.apply_error}) {
      for (char& byte : *value) {
        if (byte == '\r' || byte == '\n') byte = ' ';
      }
    }
    std::ostringstream info;
    info.imbue(std::locale::classic());
    info << "# Raft\r\n"
         << "node_id:" << status.node_id << "\r\n"
         << "role:" << RoleName(status.role) << "\r\n"
         << "current_term:" << status.current_term << "\r\n"
         << "leader_id:" << status.leader_id << "\r\n"
         << "leader_client_addr:" << status.leader_client_addr << "\r\n"
         << "last_log_index:" << status.last_log_index << "\r\n"
         << "last_log_term:" << status.last_log_term << "\r\n"
         << "commit_index:" << status.commit_index << "\r\n"
         << "last_applied:" << status.last_applied << "\r\n"
         << "apply_error:" << status.apply_error << "\r\n";
    return info.str();
  };
}

void RaftNode::ResetElectionDeadlineLocked() {
  std::uniform_int_distribution<std::uint64_t> timeout(
      config_.election_timeout_min_ms, config_.election_timeout_max_ms);
  election_deadline_ = DeadlineAfter(timeout(random_));
  state_cv_.notify_all();
}

Status RaftNode::BecomeFollowerLocked(std::uint64_t term, std::uint32_t leader_id,
                                     const std::string& leader_addr) {
  if (term > current_term_) {
    // 必须先落盘再发布新任期；失败时不得清空内存投票或认可新任期。
    const Status status = log_store_->SaveVoteState(term, std::nullopt);
    if (!status.ok()) return status;
    current_term_ = term;
    voted_for_.reset();
  }
  role_ = RaftRole::kFollower;
  leader_id_ = leader_id;
  leader_client_addr_ = leader_addr;
  FailPendingLocked(Status::Busy("Leader 已变更"));
  ResetElectionDeadlineLocked();
  return Status::OK();
}

RequestVoteReply RaftNode::HandleRequestVote(const RequestVoteArgs& args) {
  std::lock_guard<std::mutex> lock(mu_);
  if (stopped_ || !apply_error_.ok() || args.term < current_term_) {
    return {current_term_, false};
  }
  if (args.term > current_term_ &&
      !BecomeFollowerLocked(args.term, 0, "").ok()) return {current_term_, false};
  const auto my_term = log_store_->LastTerm();
  const bool up_to_date = args.last_log_term > my_term ||
      (args.last_log_term == my_term && args.last_log_index >= log_store_->LastIndex());
  if (args.candidate_id == 0 || !up_to_date ||
      (voted_for_.has_value() && *voted_for_ != args.candidate_id)) {
    return {current_term_, false};
  }
  // 同任期只能投给一个候选者；允许同一候选者重试，但仍先确认持久化成功。
  const Status status = log_store_->SaveVoteState(current_term_, args.candidate_id);
  if (!status.ok()) return {current_term_, false};
  voted_for_ = args.candidate_id;
  ResetElectionDeadlineLocked();
  return {current_term_, true};
}

AppendEntriesReply RaftNode::HandleAppendEntries(const AppendEntriesArgs& args) {
  std::lock_guard<std::mutex> lock(mu_);
  if (stopped_ || args.term < current_term_) return {current_term_, false, 0, 0};
  if ((args.term > current_term_ || role_ != RaftRole::kFollower) &&
      !BecomeFollowerLocked(args.term, args.leader_id, args.leader_client_addr).ok()) {
    return {current_term_, false, 0, 0};
  }
  leader_id_ = args.leader_id;
  leader_client_addr_ = args.leader_client_addr;
  ResetElectionDeadlineLocked();
  const auto last_index = log_store_->LastIndex();
  if (args.prev_log_index > last_index) return {current_term_, false, last_index + 1U, 0};
  if (args.prev_log_index > 0 &&
      log_store_->TermAt(args.prev_log_index) != args.prev_log_term) {
    const auto conflict_term = log_store_->TermAt(args.prev_log_index);
    auto first = args.prev_log_index;
    while (first > 1U && log_store_->TermAt(first - 1U) == conflict_term) --first;
    return {current_term_, false, first, conflict_term};
  }
  auto last_new_index = args.prev_log_index;
  for (const auto& entry : args.entries) {
    if (last_new_index == std::numeric_limits<std::uint64_t>::max() ||
        entry.index != last_new_index + 1U || entry.term > args.term) {
      return {current_term_, false, 0, 0};
    }
    last_new_index = entry.index;
  }
  for (std::size_t i = 0; i < args.entries.size(); ++i) {
    const auto& entry = args.entries[i];
    const bool exists = entry.index <= last_index;
    if (exists && log_store_->TermAt(entry.index) == entry.term) continue;
    // 已提交前缀不可覆盖；只在第一处实际任期冲突时截断，短旧 RPC 不删后缀。
    if (exists && (entry.index <= commit_index_ ||
                   !log_store_->TruncateSuffix(entry.index).ok())) {
      return {current_term_, false, 0, 0};
    }
    std::vector<RaftLogEntry> remaining;
    remaining.reserve(args.entries.size() - i);
    for (; i < args.entries.size(); ++i) remaining.push_back(args.entries[i]);
    if (!log_store_->AppendEntries(remaining).ok()) return {current_term_, false, 0, 0};
    break;
  }
  // 只能提交本 RPC 已验证的前缀，且 commitIndex 必须单调，旧短 RPC 不可令其倒退。
  const auto new_commit = std::min(args.leader_commit, last_new_index);
  if (new_commit > commit_index_) {
    commit_index_ = new_commit;
    apply_cv_.notify_all();
  }
  return {current_term_, true, 0, 0};
}

void RaftNode::BeginElectionLocked() {
  if (!apply_error_.ok() || current_term_ == std::numeric_limits<std::uint64_t>::max()) {
    ResetElectionDeadlineLocked();
    return;
  }
  const auto new_term = current_term_ + 1U;
  const Status status = log_store_->SaveVoteState(new_term, config_.node_id);
  ResetElectionDeadlineLocked();
  if (!status.ok()) return;
  current_term_ = new_term;
  voted_for_ = config_.node_id;
  role_ = RaftRole::kCandidate;
  leader_id_ = 0;
  leader_client_addr_.clear();
  votes_ = 1;
  if (quorum_ == 1U) {
    BecomeLeaderLocked();
    return;
  }
  for (std::size_t i = 0; i < peers_.size(); ++i) ScheduleVoteLocked(i);
}

void RaftNode::BecomeLeaderLocked() {
  if (!apply_error_.ok()) {
    role_ = RaftRole::kFollower;
    return;
  }
  // 重启后即使没有客户写入，也要靠当前任期的日志提交此前的整个前缀。
  // 先持久化空操作再发布 Leader 身份，失败时放弃本轮选举。
  std::string noop_bytes;
  const Status encoded = EncodeReplicableCommand(
      RaftKvCommand{RaftCommandType::kNoop, {}, {}, {}}, config_.client_addr, &noop_bytes);
  const auto prev_last = log_store_->LastIndex();
  if (!encoded.ok() || prev_last == std::numeric_limits<std::uint64_t>::max() ||
      !log_store_->AppendEntries({{prev_last + 1U, current_term_, std::move(noop_bytes)}}).ok()) {
    role_ = RaftRole::kFollower;
    ResetElectionDeadlineLocked();
    return;
  }
  role_ = RaftRole::kLeader;
  leader_id_ = config_.node_id;
  leader_client_addr_ = config_.client_addr;
  for (auto& peer : peers_) {
    peer.next_index = prev_last + 1U;  // 首轮心跳直接携带空操作。
    peer.match_index = 0;
    peer.replication_needed = true;
    // 不清除旧任期的在途标记；等旧任务归还槽位后再发送，始终每 peer 至多一个。
  }
  AdvanceLeaderCommitLocked();  // 单节点已满足多数派，立即唤醒应用线程。
  heartbeat_deadline_ = Clock::now();
  state_cv_.notify_all();
}

void RaftNode::ScheduleVoteLocked(std::size_t peer_index) {
  auto& peer = peers_[peer_index];
  if (peer.vote_in_flight || peer.vote_term == current_term_) return;
  const RequestVoteArgs args{current_term_, config_.node_id,
                            log_store_->LastIndex(), log_store_->LastTerm()};
  peer.vote_in_flight = true;
  const Status submitted = rpc_pool_->TrySubmit([this, peer_index, args] {
    PeerEndpoint endpoint;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stopped_ || role_ != RaftRole::kCandidate || current_term_ != args.term) {
        peers_[peer_index].vote_in_flight = false;
        state_cv_.notify_all();
        return;
      }
      endpoint = peers_[peer_index].endpoint;
    }
    RequestVoteReply reply;
    const Status status = rpc_client_.SendRequestVote(endpoint, args, &reply,
                                                     config_.rpc_timeout_ms);
    std::lock_guard<std::mutex> lock(mu_);
    peers_[peer_index].vote_in_flight = false;
    state_cv_.notify_all();
    if (stopped_ || !status.ok()) return;
    // 即使请求属于旧选举，也必须处理更高的响应任期。
    if (reply.term > current_term_) {
      (void)BecomeFollowerLocked(reply.term, 0, "");
      return;
    }
    if (role_ == RaftRole::kCandidate && current_term_ == args.term &&
        reply.term == current_term_ && reply.vote_granted) {
      ++votes_;
      if (votes_ >= quorum_) BecomeLeaderLocked();
    }
  });
  if (submitted.ok()) peer.vote_term = current_term_;
  else peer.vote_in_flight = false;
}

void RaftNode::ScheduleAppendLocked(std::size_t peer_index) {
  auto& peer = peers_[peer_index];
  if (peer.append_in_flight || !peer.replication_needed) return;
  AppendEntriesArgs args;
  args.term = current_term_;
  args.leader_id = config_.node_id;
  args.leader_client_addr = config_.client_addr;
  args.prev_log_index = peer.next_index - 1U;
  args.prev_log_term = log_store_->TermAt(args.prev_log_index);
  // 按需逐条取日志，避免先复制整批大值。首条允许独占一个完整帧，
  // 后续条目受 4 MiB 预算限制，成功应答后从新的 next_index 继续追赶。
  constexpr auto kBatchLimit = std::min(kMaxBatchPayloadBytes, kRaftMaxBodyBytes);
  auto payload_bytes = kAppendEntriesFixedBytes + args.leader_client_addr.size();
  for (auto index = peer.next_index; args.entries.size() < 128U; ++index) {
    RaftLogEntry entry;
    if (!log_store_->GetEntry(index, &entry)) break;
    const auto entry_bytes = kEntryFixedBytes + entry.command.size();
    const auto limit = args.entries.empty() ? kRaftMaxBodyBytes : kBatchLimit;
    if (payload_bytes + entry_bytes > limit) {
      if (args.entries.empty()) {
        // 旧日志若连单条都无法复制，避免空心跳成功后原地忙循环。
        peer.replication_needed = false;
        return;
      }
      break;
    }
    payload_bytes += entry_bytes;
    args.entries.push_back(std::move(entry));
    if (payload_bytes >= kBatchLimit) break;
  }
  args.leader_commit = commit_index_;
  peer.append_in_flight = true;
  peer.replication_needed = false;
  const Status submitted = rpc_pool_->TrySubmit([this, peer_index, args = std::move(args)] {
    PeerEndpoint endpoint;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stopped_ || role_ != RaftRole::kLeader || current_term_ != args.term) {
        peers_[peer_index].append_in_flight = false;
        state_cv_.notify_all();
        return;
      }
      endpoint = peers_[peer_index].endpoint;
    }
    AppendEntriesReply reply;
    const Status status = rpc_client_.SendAppendEntries(endpoint, args, &reply,
                                                       config_.rpc_timeout_ms);
    std::lock_guard<std::mutex> lock(mu_);
    auto& progress = peers_[peer_index];
    progress.append_in_flight = false;
    state_cv_.notify_all();
    if (stopped_ || !status.ok()) return;
    if (reply.term > current_term_) {
      (void)BecomeFollowerLocked(reply.term, 0, "");
      return;
    }
    if (role_ != RaftRole::kLeader || current_term_ != args.term ||
        reply.term != current_term_) return;
    if (reply.success) {
      const auto matched = args.prev_log_index + static_cast<std::uint64_t>(args.entries.size());
      progress.match_index = std::max(progress.match_index, matched);
      progress.next_index = std::max(progress.next_index, progress.match_index + 1U);
      AdvanceLeaderCommitLocked();
      if (progress.next_index <= log_store_->LastIndex()) progress.replication_needed = true;
    } else {
      auto next = reply.conflict_index;
      if (reply.conflict_term != 0) {
        for (auto index = log_store_->LastIndex(); index > 0; --index) {
          if (log_store_->TermAt(index) == reply.conflict_term) {
            next = index + 1U;
            break;
          }
        }
      }
      next = std::max(std::uint64_t{1}, std::min(next, log_store_->LastIndex() + 1U));
      next = std::max(next, progress.match_index + 1U);
      // 已经退到 1 仍被拒绝时等下次心跳，避免磁盘故障造成无休止忙循环。
      if (next != progress.next_index) progress.replication_needed = true;
      progress.next_index = next;
    }
  });
  if (!submitted.ok()) {
    peer.append_in_flight = false;
    peer.replication_needed = true;
  }
}

void RaftNode::AdvanceLeaderCommitLocked() {
  for (auto index = log_store_->LastIndex(); index > commit_index_; --index) {
    // Figure 8：多数派中的旧任期日志不能单独决定提交，必须由当前任期条目带动。
    if (log_store_->TermAt(index) != current_term_) continue;
    std::size_t copies = 1;
    for (const auto& peer : peers_) if (peer.match_index >= index) ++copies;
    if (copies < quorum_) continue;
    commit_index_ = index;
    apply_cv_.notify_all();
    for (auto& peer : peers_) peer.replication_needed = true;
    state_cv_.notify_all();
    break;
  }
}

void RaftNode::TickerLoop() {
  std::unique_lock<std::mutex> lock(mu_);
  while (!stopped_) {
    const auto now = Clock::now();
    if (role_ == RaftRole::kLeader) {
      if (now >= heartbeat_deadline_) {
        heartbeat_deadline_ = DeadlineAfter(config_.heartbeat_interval_ms);
        for (auto& peer : peers_) peer.replication_needed = true;
      }
      for (std::size_t i = 0; i < peers_.size(); ++i) ScheduleAppendLocked(i);
    } else if (now >= election_deadline_) {
      BeginElectionLocked();
      continue;  // 单节点当选后立即进入心跳分支。
    } else if (role_ == RaftRole::kCandidate) {
      for (std::size_t i = 0; i < peers_.size(); ++i) ScheduleVoteLocked(i);
    }
      state_cv_.wait_until(lock, std::chrono::system_clock::now() + std::chrono::milliseconds(5));
  }
}

void RaftNode::FailPendingLocked(const Status& status) {
  for (const auto& item : pending_proposals_) {
    item.second->status = status;
    item.second->done = true;
    item.second->cv.notify_all();
  }
  pending_proposals_.clear();
}

Status RaftNode::ApplyCommand(const RaftLogEntry& entry, std::int64_t* deleted_count) {
  RaftKvCommand cmd;
  Status status = DecodeRaftKvCommand(entry.command, &cmd);
  if (!status.ok()) return status;
  if (cmd.type == RaftCommandType::kNoop) return Status::OK();
  if (cmd.type == RaftCommandType::kSet) return engine_->Put(WriteOptions{}, cmd.key, cmd.value);
  for (const auto& key : cmd.del_keys) {
    std::string value;
    status = engine_->Get(key, &value);
    if (status.IsNotFound()) continue;
    if (!status.ok()) return status;
    status = engine_->Delete(WriteOptions{}, key);
    if (!status.ok()) return status;
    ++*deleted_count;  // 重复键第二次已不存在，和 CommandDispatcher 的计数一致。
  }
  return Status::OK();
}

void RaftNode::ApplierLoop() {
  std::unique_lock<std::mutex> lock(mu_);
  while (true) {
    apply_cv_.wait(lock, [this] {
      return stopped_ || !apply_error_.ok() || last_applied_ < commit_index_;
    });
    if (stopped_ || !apply_error_.ok()) return;
    RaftLogEntry entry;
    if (!log_store_->GetEntry(last_applied_ + 1U, &entry)) {
      stopped_ = true;
      FailPendingLocked(Status::Corruption("已提交 Raft 日志缺失"));
      state_cv_.notify_all();
      return;
    }
    // 只有这一个线程操作状态机，先复制日志再解锁；已提交前缀不会被 RPC 截断。
    lock.unlock();
    std::int64_t deleted_count = 0;
    const Status apply_status = ApplyCommand(entry, &deleted_count);
    lock.lock();
    if (!apply_status.ok()) {
      // 已提交的命令可能只执行了一部分，不能越过它或向等待者承诺写入结果。
      // 保留最后成功应用的索引，锁存错误后退出，防止后续日志造成副本分叉。
      apply_error_ = apply_status;
      if (role_ != RaftRole::kFollower) {
        role_ = RaftRole::kFollower;
        leader_id_ = 0;
        leader_client_addr_.clear();
      }
      FailPendingLocked(Status::IOError("Raft 状态机应用失败，写入结果未定",
                                        apply_status.ToString()));
      state_cv_.notify_all();
      return;
    }
    last_applied_ = entry.index;
    const auto found = pending_proposals_.find(entry.index);
    if (found != pending_proposals_.end()) {
      const auto& proposal = found->second;
      proposal->status = proposal->term == entry.term
          ? apply_status : Status::Busy("日志被新 Leader 覆盖");
      proposal->deleted_count = deleted_count;
      proposal->done = true;
      proposal->cv.notify_all();
      pending_proposals_.erase(found);
    }
  }
}

Status RaftNode::Propose(const RaftKvCommand& cmd, std::int64_t* deleted_count,
                         std::string* redirect_leader_addr, std::uint64_t timeout_ms) {
  const auto deadline = DeadlineAfter(timeout_ms);
  if (deleted_count != nullptr) *deleted_count = 0;
  if (redirect_leader_addr != nullptr) redirect_leader_addr->clear();
  std::unique_lock<std::mutex> lock(mu_);
  const auto apply_failure = [this] {
    return Status::IOError("Raft 节点因状态机应用失败已停止服务", apply_error_.ToString());
  };
  if (!apply_error_.ok()) return apply_failure();
  // 大值编码不占用共识锁，重新加锁后须再次检查期间发生的应用失败。
  lock.unlock();
  std::string encoded;
  const Status encoded_status = EncodeReplicableCommand(cmd, config_.client_addr, &encoded);
  if (!encoded_status.ok()) return encoded_status;
  lock.lock();
  if (!apply_error_.ok()) return apply_failure();
  if (redirect_leader_addr != nullptr) *redirect_leader_addr = leader_client_addr_;
  if (stopped_ || !started_ || role_ != RaftRole::kLeader) {
    return Status::Busy("本节点不是可用 Leader");
  }
  if (log_store_->LastIndex() == std::numeric_limits<std::uint64_t>::max()) {
    return Status::IOError("Raft 日志索引耗尽");
  }
  const RaftLogEntry entry{log_store_->LastIndex() + 1U, current_term_, std::move(encoded)};
  const Status appended = log_store_->AppendEntries({entry});
  if (!appended.ok()) return appended;
  auto proposal = std::make_shared<PendingProposal>();
  proposal->term = current_term_;
  pending_proposals_.emplace(entry.index, proposal);
  for (auto& peer : peers_) peer.replication_needed = true;
  AdvanceLeaderCommitLocked();
  state_cv_.notify_all();
  if (!WaitUntilMonotonic(proposal->cv, lock, deadline, [&proposal] { return proposal->done; })) {
    // 超时只取消等待，不撤销日志；它仍可能随后被多数派提交。
    pending_proposals_.erase(entry.index);
    return Status::TimedOut("等待 Raft 提交及应用超时");
  }
  if (deleted_count != nullptr) *deleted_count = proposal->deleted_count;
  if (redirect_leader_addr != nullptr) *redirect_leader_addr = leader_client_addr_;
  return proposal->status;
}

WriteHandler RaftNode::MakeRespWriteHandler(std::uint64_t propose_timeout_ms) {
  return [this, propose_timeout_ms](const RespCommand& command, std::string* custom_resp) {
    if (custom_resp == nullptr) return Status::InvalidArgument("RESP 输出指针为空");
    const auto& args = command.args;
    RaftKvCommand cmd;
    if ((args.size() == 3U || (args.size() == 4U && Upper(args[3]) == "SYNC")) && args[0] == "SET") {
      cmd.key = args[1];
      cmd.value = args[2];
    } else if (args.size() >= 2U && args[0] == "DEL") {
      cmd.type = RaftCommandType::kDel;
      for (std::size_t i = 1; i < args.size(); ++i) cmd.del_keys.push_back(args[i]);
    } else {
      const Status status = Status::InvalidArgument("无效的 SET/DEL 写命令");
      *custom_resp = resp::EncodeError("ERR " + status.ToString());
      return status;
    }
    std::int64_t deleted_count = 0;
    std::string redirect_addr;
    const Status status = Propose(cmd, &deleted_count, &redirect_addr, propose_timeout_ms);
    if (status.ok()) {
      *custom_resp = cmd.type == RaftCommandType::kSet
          ? resp::EncodeSimpleString("OK") : resp::EncodeInteger(deleted_count);
    } else if (status.IsBusy()) {
      *custom_resp = resp::EncodeError(redirect_addr.empty()
          ? "ERR no leader elected" : "MOVED " + redirect_addr);
    } else {
      *custom_resp = resp::EncodeError("ERR " + status.ToString());
    }
    return status;
  };
}

}  // namespace nexuskv
