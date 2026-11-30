// 分发只解释协议参数，实际存储错误统一转换成不会破坏帧边界的 RESP 错误。
#include "nexuskv/net/command_dispatcher.h"

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <limits>
#include <locale>
#include <sstream>
#include <system_error>
#include <utility>
#include <vector>

#include "nexuskv/common/options.h"
#include "nexuskv/storage/db_engine.h"

namespace nexuskv {
namespace {

std::string Upper(std::string_view text) {
  std::string result(text);
  for (char& byte : result) {
    if (byte >= 'a' && byte <= 'z') byte = static_cast<char>(byte - 'a' + 'A');
  }
  return result;
}

bool ParseSize(std::string_view text, std::size_t* value) {
  if (text.empty() || text.front() < '0' || text.front() > '9') return false;
  const auto parsed = std::from_chars(text.data(), text.data() + text.size(), *value);
  return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
}

void AppendCounter(std::string_view name, std::uint64_t value, std::string* text) {
  text->append(name.data(), name.size());
  *text += ":" + std::to_string(value) + "\r\n";
}

}  // 匿名命名空间

CommandDispatcher::CommandDispatcher(DbEngine* engine, WriteHandler write_handler)
    : engine_(engine), write_handler_(std::move(write_handler)) {}

DispatchResult CommandDispatcher::Error(std::string_view message) {
  error_count_.fetch_add(1U, std::memory_order_relaxed);
  return {resp::EncodeError("ERR " + std::string(message)), false};
}

DispatchResult CommandDispatcher::WrongArity(std::string_view name) {
  return Error("wrong number of arguments for '" + std::string(name) + "' command");
}

DispatchResult CommandDispatcher::Dispatch(const RespCommand& command) {
  total_commands_.fetch_add(1U, std::memory_order_relaxed);
  const auto& args = command.args;
  if (args.empty()) return Error("empty command");
  const std::string name = Upper(args.front());
  if (name == "PING") {
    ping_count_.fetch_add(1U, std::memory_order_relaxed);
    if (args.size() > 2U) return WrongArity("ping");
    return {args.size() == 1U ? resp::EncodeSimpleString("PONG")
                              : resp::EncodeBulkString(args[1]), false};
  }
  if (name == "SET" || name == "DEL") {
    if (name == "SET") {
      set_count_.fetch_add(1U, std::memory_order_relaxed);
      if (args.size() != 3U && args.size() != 4U) return WrongArity("set");
      if (args.size() == 4U && Upper(args[3]) != "SYNC") return Error("syntax error");
    } else {
      del_count_.fetch_add(1U, std::memory_order_relaxed);
      if (args.size() < 2U) return WrongArity("del");
    }
    return DispatchWrite(command, name);
  }
  if (name == "GET") {
    get_count_.fetch_add(1U, std::memory_order_relaxed);
    if (args.size() != 2U) return WrongArity("get");
    if (engine_ == nullptr) return Error("storage engine is unavailable");
    std::string value;
    const Status status = engine_->Get(args[1], &value);
    if (status.IsNotFound()) return {resp::EncodeNullBulkString(), false};
    if (!status.ok()) return Error(status.ToString());
    return {resp::EncodeBulkString(value), false};
  }
  if (name == "SCAN") {
    scan_count_.fetch_add(1U, std::memory_order_relaxed);
    return DispatchScan(command);
  }
  if (name == "INFO") {
    info_count_.fetch_add(1U, std::memory_order_relaxed);
    return DispatchInfo(command);
  }
  // redis-cli 会探测命令文档，并发送 CLIENT SETINFO 等客户端元数据。
  if (name == "COMMAND") return {resp::EncodeArrayHeader(0U), false};
  if (name == "CLIENT") return {resp::EncodeSimpleString("OK"), false};
  if (name == "QUIT") {
    if (args.size() != 1U) return WrongArity("quit");
    return {resp::EncodeSimpleString("OK"), true};
  }
  return Error("unknown command '" + args.front() + "'");
}

DispatchResult CommandDispatcher::DispatchWrite(const RespCommand& command,
                                                const std::string& name) {
  std::lock_guard<std::mutex> lock(write_mu_);
  if (write_handler_) {
    RespCommand normalized = command;
    normalized.args[0] = name;
    std::string custom;
    const Status status = write_handler_(normalized, &custom);
    // 自定义帧优先，允许回调在返回失败状态的同时提供 MOVED 等标准错误。
    if (!custom.empty()) {
      if (!status.ok() || custom.front() == '-') error_count_.fetch_add(1U, std::memory_order_relaxed);
      return {std::move(custom), false};
    }
    if (!status.ok()) return Error(status.ToString());
    if (name == "SET") return {resp::EncodeSimpleString("OK"), false};
    return Error("write handler must provide a DEL response");
  }
  if (engine_ == nullptr) return Error("storage engine is unavailable");
  const auto& args = command.args;
  if (name == "SET") {
    WriteOptions options;
    options.sync = args.size() == 4U;
    const Status status = engine_->Put(options, args[1], args[2]);
    if (!status.ok()) return Error(status.ToString());
    return {resp::EncodeSimpleString("OK"), false};
  }
  // 引擎 Delete 即使未命中也会写墓碑，所以必须先读，再只删除存在的键。
  // 重复参数在第一次删除后即变成 NotFound，确保一个键最多计数一次。
  if (args.size() - 1U > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
    return Error("too many keys");
  }
  std::int64_t deleted = 0;
  for (std::size_t index = 1U; index < args.size(); ++index) {
    std::string value;
    Status status = engine_->Get(args[index], &value);
    if (status.IsNotFound()) continue;
    if (!status.ok()) return Error(status.ToString());
    status = engine_->Delete(args[index]);
    if (!status.ok()) return Error(status.ToString());
    ++deleted;
  }
  return {resp::EncodeInteger(deleted), false};
}

DispatchResult CommandDispatcher::DispatchScan(const RespCommand& command) {
  const auto& args = command.args;
  if (args.size() < 2U) return WrongArity("scan");
  std::size_t cursor = 0;
  if (!ParseSize(args[1], &cursor)) return Error("invalid cursor");
  std::size_t count = 10U;
  std::string prefix;
  bool has_match = false;
  bool has_count = false;
  for (std::size_t index = 2U; index < args.size();) {
    if (args.size() - index < 2U) return Error("syntax error");
    const std::string option = Upper(args[index]);
    const std::string& value = args[index + 1U];
    if (option == "COUNT" && !has_count) {
      if (!ParseSize(value, &count) || count == 0U) return Error("invalid COUNT");
      has_count = true;
    } else if (option == "MATCH" && !has_match) {
      // 本阶段只支持字面前缀加一个尾部星号；拒绝其他 glob，避免静默误匹配。
      if (value.empty() || value.back() != '*' ||
          value.find_first_of("*?[]\\") != value.size() - 1U) {
        return Error("MATCH requires a literal prefix followed by '*'");
      }
      prefix = value.substr(0U, value.size() - 1U);
      has_match = true;
    } else {
      return Error("syntax error");
    }
    index += 2U;
  }
  // 游标表示有序键序列的下一下标，采用客户端可原样传回的十进制字符串。
  // 当前引擎没有可持久保留的迭代器，每页重读此前的键；跨页不持有快照。
  // 多读一个键判定结束；所有加法在调用引擎前检查，COUNT 永不变成无限扫描的 0。
  const std::size_t maximum = std::numeric_limits<std::size_t>::max();
  if (cursor == maximum || count >= maximum - cursor) return Error("cursor or COUNT is too large");
  if (engine_ == nullptr) return Error("storage engine is unavailable");
  const std::size_t page_end = cursor + count;
  std::vector<std::pair<std::string, std::string>> rows;
  const Status status = engine_->Scan(ReadOptions{}, "", "", page_end + 1U, &rows);
  if (!status.ok()) return Error(status.ToString());
  std::vector<std::string> keys;
  const std::size_t end = std::min(page_end, rows.size());
  // MATCH 在分页后过滤，因此允许非终止页为空，符合 Redis SCAN 的遍历方式。
  for (std::size_t index = cursor; index < end; ++index) {
    if (rows[index].first.compare(0U, prefix.size(), prefix) == 0) keys.push_back(rows[index].first);
  }
  const std::string next = rows.size() > page_end ? std::to_string(page_end) : "0";
  // 外层严格为两个元素；内部数组只有键，绝不混入存储值。
  return {resp::EncodeArrayHeader(2U) + resp::EncodeBulkString(next) +
          resp::EncodeStringArray(keys), false};
}

DispatchResult CommandDispatcher::DispatchInfo(const RespCommand& command) {
  if (command.args.size() > 2U) return WrongArity("info");
  const std::string section = command.args.size() == 2U ? Upper(command.args[1]) : "ALL";
  const bool all = section == "ALL" || section == "DEFAULT";
  std::string text;
  if (all || section == "SERVER") {
    text += "# Server\r\nnexuskv_version:0.1.0\r\nresp_version:2\r\n\r\n";
  }
  if (all || section == "STORAGE") {
    if (engine_ == nullptr) return Error("storage engine is unavailable");
    const DbStats storage = engine_->GetStats();
    text += "# Storage\r\n";
    AppendCounter("last_sequence", storage.last_sequence, &text);
    AppendCounter("active_mem_bytes", storage.active_mem_bytes, &text);
    text += "level_files:";
    for (std::size_t level = 0; level < storage.level_file_counts.size(); ++level) {
      if (level != 0U) text += ',';
      text += std::to_string(storage.level_file_counts[level]);
    }
    text += "\r\n";
    AppendCounter("flush_count", storage.flush_count, &text);
    AppendCounter("compaction_count", storage.compaction_count, &text);
    std::ostringstream rate;
    rate.imbue(std::locale::classic());
    rate << storage.block_cache_stats.HitRate();
    text += "block_cache_hit_rate:" + rate.str() + "\r\n\r\n";
  }
  if (all || section == "STATS") {
    const CommandStats stats = GetStats();
    text += "# Stats\r\n";
    AppendCounter("total_commands", stats.total_commands, &text);
    AppendCounter("ping_count", stats.ping_count, &text);
    AppendCounter("get_count", stats.get_count, &text);
    AppendCounter("set_count", stats.set_count, &text);
    AppendCounter("del_count", stats.del_count, &text);
    AppendCounter("scan_count", stats.scan_count, &text);
    AppendCounter("info_count", stats.info_count, &text);
    AppendCounter("error_count", stats.error_count, &text);
  }
  return {resp::EncodeBulkString(text), false};
}

CommandStats CommandDispatcher::GetStats() const noexcept {
  // 这些计数不发布其他数据，relaxed 足以保证无数据竞争且降低热路径开销。
  return {total_commands_.load(std::memory_order_relaxed),
          ping_count_.load(std::memory_order_relaxed), get_count_.load(std::memory_order_relaxed),
          set_count_.load(std::memory_order_relaxed), del_count_.load(std::memory_order_relaxed),
          scan_count_.load(std::memory_order_relaxed), info_count_.load(std::memory_order_relaxed),
          error_count_.load(std::memory_order_relaxed)};
}

}  // 命名空间 nexuskv
