// 命令分发复用线程安全的存储引擎，并为未来 Raft 写入保留完整命令钩子。
#ifndef NEXUSKV_NET_COMMAND_DISPATCHER_H_
#define NEXUSKV_NET_COMMAND_DISPATCHER_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>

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

// 引擎由调用方持有，生命周期须覆盖所有 Dispatch；允许多线程共享分发器。
// 写锁还串行调用钩子，保护有状态回调，以及本地 DEL 的查询和删除组合。
// 外部直接写引擎或使用其他分发器时，不提供跨实例的 DEL 事务保证。
class CommandDispatcher {
 public:
  explicit CommandDispatcher(DbEngine* engine, WriteHandler write_handler = nullptr);
  DispatchResult Dispatch(const RespCommand& command);
  // 各字段独立原子采样；并发调用期间不承诺字段之间来自同一时间点。
  CommandStats GetStats() const noexcept;

 private:
  DispatchResult Error(std::string_view message);
  DispatchResult WrongArity(std::string_view name);
  DispatchResult DispatchWrite(const RespCommand& command, const std::string& name);
  DispatchResult DispatchScan(const RespCommand& command);
  DispatchResult DispatchInfo(const RespCommand& command);

  DbEngine* const engine_;
  const WriteHandler write_handler_;
  std::mutex write_mu_;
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
