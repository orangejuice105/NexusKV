// 持久化 Raft Figure 2 中的 currentTerm、votedFor 和从 1 开始的日志。
#ifndef NEXUSKV_RAFT_RAFT_LOG_STORE_H_
#define NEXUSKV_RAFT_RAFT_LOG_STORE_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "nexuskv/common/file_system.h"
#include "nexuskv/raft/binary_frame.h"

namespace nexuskv {

// 同一目录只允许一个存储实例，由所属 Raft 线程串行调用全部接口。
// 所有文件操作都经过注入的 FileSystem，便于复现部分写、同步和重命名故障。
class RaftLogStore {
 public:
  RaftLogStore(const RaftLogStore&) = delete;
  RaftLogStore& operator=(const RaftLogStore&) = delete;
  RaftLogStore(RaftLogStore&&) = delete;
  RaftLogStore& operator=(RaftLogStore&&) = delete;
  ~RaftLogStore();

  // 创建并独占目录后清理临时元数据、恢复日志。目录被占用时返回 Busy。
  // 失败清空 out，fs/out 不能为空。
  // 仅尾部半写允许截断，完整记录的校验错误或不连续索引一律报 Corruption。
  static Status Open(std::shared_ptr<FileSystem> fs, const std::string& dir,
                     std::unique_ptr<RaftLogStore>* out);
  std::uint64_t CurrentTerm() const noexcept;
  std::optional<std::uint32_t> VotedFor() const noexcept;
  // 同任期已经投票后既不能改投其他节点，也不能清空投票；新任期允许重置。
  Status SaveVoteState(std::uint64_t term,
                       std::optional<std::uint32_t> voted_for);
  // 整批先校验，逐条追加，最后仅 Sync 一次；同步成功后才发布内存条目。
  Status AppendEntries(const std::vector<RaftLogEntry>& entries);
  // 删除从 from_index 开始的后缀；零索引非法，超过末尾则不做任何写入。
  Status TruncateSuffix(std::uint64_t from_index);
  std::uint64_t LastIndex() const noexcept;
  std::uint64_t LastTerm() const noexcept;
  std::uint64_t TermAt(std::uint64_t index) const noexcept;
  bool GetEntry(std::uint64_t index, RaftLogEntry* out) const;
  // start_index 为零时从 1 开始；max_count 为零时返回全部剩余条目。
  std::vector<RaftLogEntry> EntriesFrom(std::uint64_t start_index,
                                       std::size_t max_count = 0) const;
  // 关闭可重复调用；首次关闭保留此前持久化失败的原因，析构只做资源兜底。
  Status Close();

 private:
  RaftLogStore(std::shared_ptr<FileSystem> fs, std::string dir);
  Status RecoverMeta(bool* exists);
  Status RecoverLog();
  Status CheckWritable() const;

  std::shared_ptr<FileSystem> fs_;
  std::string dir_;
  std::string meta_path_;
  std::string temp_path_;
  std::string log_path_;
  std::unique_ptr<FileLock> dir_lock_;  // 恢复期间及日志写句柄存活期间均持有。
  std::unique_ptr<WritableFile> log_file_;
  std::uint64_t current_term_ = 0;
  std::optional<std::uint32_t> voted_for_;
  std::vector<RaftLogEntry> entries_;
  // 与 entries_ 一一对应，每个值指向对应 WAL 帧的 CRC 起始位置。
  std::vector<std::uint64_t> entry_offsets_;
  std::uint64_t log_bytes_ = 0;
  // WAL 写入/同步失败或元数据 rename 后同步失败时锁存，必须关闭后重开。
  Status failure_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_RAFT_RAFT_LOG_STORE_H_
