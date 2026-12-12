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

// 游标固定为 64 位，COUNT 按平台的 size_t 解析，分别检查溢出。
template <typename Integer>
bool ParseUnsigned(std::string_view text, Integer* value) {
  if (text.empty() || text.front() < '0' || text.front() > '9') return false;
  const auto parsed = std::from_chars(text.data(), text.data() + text.size(), *value);
  return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
}

// 从右向左进位并丢弃末尾的 0xff，得到字节序上紧邻整个前缀范围的开上界。
// 空前缀和全 0xff 前缀都延伸到键空间末尾，空串正是引擎的无上界标记。
std::string PrefixUpperBound(std::string_view prefix) {
  for (std::size_t size = prefix.size(); size > 0U; --size) {
    const auto byte = static_cast<unsigned char>(prefix[size - 1U]);
    if (byte < 0xffU) {
      std::string end(prefix.substr(0U, size));
      end.back() = static_cast<char>(byte + 1U);
      return end;
    }
  }
  return {};
}

DispatchResult ScanReply(std::uint64_t cursor, const std::vector<std::string>& keys) {
  return {resp::EncodeArrayHeader(2U) + resp::EncodeBulkString(std::to_string(cursor)) +
          resp::EncodeStringArray(keys), false};
}

void AppendCounter(std::string_view name, std::uint64_t value, std::string* text) {
  text->append(name.data(), name.size());
  *text += ":" + std::to_string(value) + "\r\n";
}

}  // 匿名命名空间

CommandDispatcher::CommandDispatcher(DbEngine* engine, WriteHandler write_handler,
                                     InfoProvider raft_info_provider)
    : CommandDispatcher(engine, std::move(write_handler), std::move(raft_info_provider),
                        ScanCursorOptions{}) {}

CommandDispatcher::CommandDispatcher(DbEngine* engine, WriteHandler write_handler,
                                     InfoProvider raft_info_provider, ScanCursorOptions scan_options)
    : engine_(engine), write_handler_(std::move(write_handler)),
      raft_info_provider_(std::move(raft_info_provider)),
      scan_options_{std::max(std::size_t{1}, scan_options.max_cursors),
                    std::max(ScanClock::duration::zero(), scan_options.ttl)} {}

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

void CommandDispatcher::PruneScanCursorsLocked(ScanClock::time_point now, std::size_t limit) {
  // 只需检查表头；登记新游标时，limit 会预留一个空位。
  while (!cursors_.empty() && (cursors_.front().expires_at <= now || cursors_.size() > limit)) {
    cursor_index_.erase(cursors_.front().id);
    cursors_.pop_front();
  }
}

bool CommandDispatcher::ConsumeScanCursor(std::uint64_t id, std::string* next_key) {
  std::lock_guard<std::mutex> lock(cursors_mu_);
  PruneScanCursorsLocked(ScanClock::now(), scan_options_.max_cursors);
  const auto found = cursor_index_.find(id);
  if (found == cursor_index_.end()) return false;
  // 查找与消费不可分割，同一游标被并发提交时只有一次能取得起始键。
  *next_key = std::move(found->second->next_key);
  cursors_.erase(found->second);
  cursor_index_.erase(found);
  return true;
}

std::uint64_t CommandDispatcher::StoreScanCursor(std::string next_key) {
  std::lock_guard<std::mutex> lock(cursors_mu_);
  const auto now = ScanClock::now();
  PruneScanCursorsLocked(now, scan_options_.max_cursors - 1U);
  // 即使编号回绕也跳过结束标记和表中尚未消费的编号。
  std::uint64_t id;
  do {
    id = next_cursor_id_++;
  } while (id == 0U || cursor_index_.count(id) != 0U);
  const auto latest = ScanClock::time_point::max();
  const auto expires_at = now > latest - scan_options_.ttl ? latest : now + scan_options_.ttl;
  const auto entry = cursors_.insert(cursors_.end(), {id, std::move(next_key), expires_at});
  cursor_index_.emplace(id, entry);
  return id;
}

DispatchResult CommandDispatcher::DispatchScan(const RespCommand& command) {
  const auto& args = command.args;
  if (args.size() < 2U) return WrongArity("scan");
  std::uint64_t cursor = 0;
  if (!ParseUnsigned(args[1], &cursor)) return Error("invalid cursor");
  std::size_t count = 10U;
  std::string_view prefix = "";
  bool has_match = false;
  bool has_count = false;
  for (std::size_t index = 2U; index < args.size();) {
    if (args.size() - index < 2U) return Error("syntax error");
    const std::string option = Upper(args[index]);
    const std::string& value = args[index + 1U];
    if (option == "COUNT" && !has_count) {
      // 多读一条探测下一页，禁止 count + 1 回绕到引擎的无限制标记 0。
      if (!ParseUnsigned(value, &count) || count == 0U ||
          count == std::numeric_limits<std::size_t>::max()) return Error("invalid COUNT");
      has_count = true;
    } else if (option == "MATCH" && !has_match) {
      // 本阶段只支持字面前缀加一个尾部星号；拒绝其他 glob，避免静默误匹配。
      if (value.empty() || value.back() != '*' ||
          value.find_first_of("*?[]\\") != value.size() - 1U) {
        return Error("MATCH requires a literal prefix followed by '*'");
      }
      prefix = std::string_view(value).substr(0U, value.size() - 1U);
      has_match = true;
    } else {
      return Error("syntax error");
    }
    index += 2U;
  }
  if (engine_ == nullptr) return Error("storage engine is unavailable");
  // 所有参数通过校验后才消费旧游标。续扫时即使更换 MATCH，也不会向前回退。
  std::string next_key;
  if (cursor != 0U && !ConsumeScanCursor(cursor, &next_key)) {
    return Error("invalid or expired cursor");
  }
  const std::string_view start_key = std::max(prefix, std::string_view(next_key));
  const std::string end_key = PrefixUpperBound(prefix);
  if (!end_key.empty() && start_key >= end_key) return ScanReply(0U, {});

  ReadOptions read_opts;
  read_opts.fill_cache = false;  // 避免一次性扫描挤走缓存中的热点块。
  std::vector<std::pair<std::string, std::string>> rows;
  const Status status = engine_->Scan(read_opts, start_key, end_key, count + 1U, &rows);
  if (!status.ok()) return Error(status.ToString());
  const std::size_t page_size = std::min(count, rows.size());
  std::vector<std::string> keys;
  keys.reserve(page_size);
  for (std::size_t index = 0U; index < page_size; ++index) {
    keys.push_back(std::move(rows[index].first));
  }
  // 记录首个未返回的键，已返回键被删除时，下一页的起点仍然准确。
  const auto next_cursor = rows.size() > count ? StoreScanCursor(std::move(rows[count].first)) : 0U;
  return ScanReply(next_cursor, keys);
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
  if ((all || section == "RAFT") && raft_info_provider_) {
    if (!text.empty()) text += "\r\n";  // Stats 已有行尾，再补一个 CRLF 分隔两节。
    text += raft_info_provider_();
  } else if (section == "RAFT") {
    text += "# Raft\r\nmode:standalone\r\n";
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
