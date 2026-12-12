// 命令分发复用线程安全的存储引擎，通过回调接入复制写入和状态查询。
#ifndef NEXUSKV_NET_COMMAND_DISPATCHER_H_
#define NEXUSKV_NET_COMMAND_DISPATCHER_H_

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

#include "nexuskv/common/status.h"
#include "nexuskv/net/resp.h"

namespace nexuskv {

class DbEngine;

struct DispatchResult {
  std::string response;
  bool close_connection = false;  // 网络层发送完 response 后再关闭连接。
};

// 计数包含参数错误的调用；error_count 统计生成的错误回复，也包含重定向。
struct CommandStats {
  std::uint64_t total_commands = 0;
  std::uint64_t ping_count = 0;
  std::uint64_t get_count = 0;
  std::uint64_t set_count = 0;
  std::uint64_t del_count = 0;
  std::uint64_t scan_count = 0;
  std::uint64_t info_count = 0;
  std::uint64_t error_count = 0;
};

// 钩子接收命令名已经大写的 SET/DEL，负责完整执行，不会再回退到本地写入。
// custom_resp 可返回完整 RESP（例如 -MOVED ...）；成功 SET 可留空并默认 +OK。
// 成功 DEL 必须提供整数回复，因为只有复制层知道实际删除的键数。
using WriteHandler = std::function<Status(const RespCommand& cmd, std::string* custom_resp)>;

// 回调可被并发调用，返回含分节标题和 CRLF 行尾的 INFO 正文，RESP 封装由分发器完成。
using InfoProvider = std::function<std::string()>;

// 引擎由调用方持有，生命周期须覆盖所有 Dispatch；允许多线程共享分发器。
// 写锁还串行调用钩子，保护有状态回调，以及本地 DEL 的查询和删除组合。
// 外部直接写引擎或使用其他分发器时，不提供跨实例的 DEL 事务保证。
class CommandDispatcher {
 public:
  struct ScanCursorOptions {
    static constexpr std::size_t kMaxScanCursors = 1024U;
    static constexpr auto kScanCursorTtl = std::chrono::seconds(60);
    std::size_t max_cursors = kMaxScanCursors;  // 容量至少为 1。
    std::chrono::steady_clock::duration ttl = kScanCursorTtl;  // 非正值表示立即过期。
  };

  explicit CommandDispatcher(DbEngine* engine, WriteHandler write_handler = nullptr,
                             InfoProvider raft_info_provider = nullptr);
  CommandDispatcher(DbEngine* engine, WriteHandler write_handler, InfoProvider raft_info_provider,
                    ScanCursorOptions scan_options);
  DispatchResult Dispatch(const RespCommand& command);
  // 各字段独立原子采样；并发调用期间不承诺字段之间来自同一时间点。
  CommandStats GetStats() const noexcept;

 private:
  using ScanClock = std::chrono::steady_clock;
  struct ScanCursor {
    std::uint64_t id;
    std::string next_key;  // 下一页的闭区间起点，保留完整二进制键。
    ScanClock::time_point expires_at;
  };

  void PruneScanCursorsLocked(ScanClock::time_point now, std::size_t limit);
  bool ConsumeScanCursor(std::uint64_t id, std::string* next_key);
  std::uint64_t StoreScanCursor(std::string next_key);
  DispatchResult Error(std::string_view message);
  DispatchResult WrongArity(std::string_view name);
  DispatchResult DispatchWrite(const RespCommand& command, const std::string& name);
  DispatchResult DispatchScan(const RespCommand& command);
  DispatchResult DispatchInfo(const RespCommand& command);

  DbEngine* const engine_;
  const WriteHandler write_handler_;
  const InfoProvider raft_info_provider_;
  std::mutex write_mu_;
  // 固定 TTL 使插入顺序与过期顺序一致。表锁只保护游标，不跨越存储读取。
  const ScanCursorOptions scan_options_;
  std::mutex cursors_mu_;
  std::list<ScanCursor> cursors_;
  std::unordered_map<std::uint64_t, std::list<ScanCursor>::iterator> cursor_index_;
  std::uint64_t next_cursor_id_ = 1U;

  std::atomic<std::uint64_t> total_commands_{0};
  std::atomic<std::uint64_t> ping_count_{0};
  std::atomic<std::uint64_t> get_count_{0};
  std::atomic<std::uint64_t> set_count_{0};
  std::atomic<std::uint64_t> del_count_{0};
  std::atomic<std::uint64_t> scan_count_{0};
  std::atomic<std::uint64_t> info_count_{0};
  std::atomic<std::uint64_t> error_count_{0};
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_NET_COMMAND_DISPATCHER_H_
