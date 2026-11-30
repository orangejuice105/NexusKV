// 解析器只在结构完整时推进状态，正文始终按长度读取，不能按换行切分。
#include "nexuskv/net/resp.h"

#include <charconv>
#include <system_error>
#include <utility>

namespace nexuskv {
namespace {

// 数字头有独立的小上限，避免没有换行的恶意数字串不断占用解析缓冲。
constexpr std::size_t kMaxNumberBytes = 32U;

bool ParseSize(std::string_view text, std::size_t* value) {
  if (text.empty() || text.front() < '0' || text.front() > '9') return false;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), *value);
  return result.ec == std::errc{} && result.ptr == text.data() + text.size();
}

// 固定 ASCII 空白语义，避免 locale 和负 char 传给 cctype 带来的不确定性。
bool IsSpace(char byte) {
  return byte == ' ' || byte == '\t' || byte == '\r' || byte == '\n' ||
         byte == '\v' || byte == '\f';
}

int HexDigit(char byte) {
  if (byte >= '0' && byte <= '9') return byte - '0';
  if (byte >= 'a' && byte <= 'f') return byte - 'a' + 10;
  if (byte >= 'A' && byte <= 'F') return byte - 'A' + 10;
  return -1;
}

}  // 匿名命名空间

RespParser::RespParser(const RespParserOptions& options) : options_(options) {}

void RespParser::Feed(std::string_view data) {
  // 错误后由网络层断开或 Reset；不再为无法解析的连接积累输入。
  if (state_ != State::kFailed && !data.empty()) buffer_.append(data.data(), data.size());
}

std::size_t RespParser::BufferedBytes() const noexcept {
  return buffer_.size() - read_pos_;
}

void RespParser::Reset() {
  buffer_.clear();
  read_pos_ = 0;
  line_scan_pos_ = 0;
  state_ = State::kCommand;
  pending_.args.clear();
  expected_args_ = 0;
  bulk_bytes_ = 0;
  failure_.clear();
}

void RespParser::CompactBuffer() {
  if (read_pos_ == 0U) return;
  if (read_pos_ == buffer_.size()) {
    buffer_.clear();
  } else if (read_pos_ > buffer_.size() / 2U) {
    buffer_.erase(0U, read_pos_);
  } else {
    return;
  }
  // 状态机只保存偏移和参数副本，紧缩不会留下悬空的正文视图。
  line_scan_pos_ = line_scan_pos_ >= read_pos_ ? line_scan_pos_ - read_pos_ : 0U;
  read_pos_ = 0;
}

RespParseStatus RespParser::Fail(std::string_view message, std::string* error_message) {
  failure_.assign(message.data(), message.size());
  state_ = State::kFailed;
  if (error_message != nullptr) *error_message = failure_;
  return RespParseStatus::kError;
}

RespParseStatus RespParser::ReadLine(bool require_crlf, std::size_t limit,
                                    std::string_view* line, std::string* error_message) {
  for (; line_scan_pos_ < buffer_.size(); ++line_scan_pos_) {
    const char byte = buffer_[line_scan_pos_];
    if (require_crlf && line_scan_pos_ > read_pos_ &&
        buffer_[line_scan_pos_ - 1U] == '\r' && byte != '\n') {
      return Fail("Protocol error: expected CRLF", error_message);
    }
    if (byte == '\n') {
      std::size_t end = line_scan_pos_;
      if (end > read_pos_ && buffer_[end - 1U] == '\r') {
        --end;
      } else if (require_crlf) {
        return Fail("Protocol error: expected CRLF", error_message);
      }
      if (end - read_pos_ > limit) return Fail("Protocol error: line too long", error_message);
      *line = std::string_view(buffer_).substr(read_pos_, end - read_pos_);
      read_pos_ = line_scan_pos_ + 1U;
      line_scan_pos_ = read_pos_;
      return RespParseStatus::kOk;
    }
    const std::size_t length = line_scan_pos_ - read_pos_ + 1U;
    // 上限之后只允许暂存一个 CR，等待下一次 Feed 补齐 LF。
    if (length > limit && !(length - limit == 1U && byte == '\r')) {
      return Fail("Protocol error: line too long", error_message);
    }
  }
  return RespParseStatus::kIncomplete;
}

bool RespParser::ParseInline(std::string_view line) {
  std::size_t pos = 0;
  while (pos < line.size()) {
    while (pos < line.size() && IsSpace(line[pos])) ++pos;
    if (pos == line.size()) break;
    if (pending_.args.size() >= options_.max_args) return false;
    std::string argument;
    char quote = '\0';
    while (pos < line.size()) {
      char byte = line[pos++];
      if (quote == '\0') {
        if (IsSpace(byte)) break;
        if (byte == '"' || byte == '\'') { quote = byte; continue; }
      } else if (byte == quote) {
        quote = '\0';
        // 引号结束后必须是空白或行末，与 Redis 的 inline 分词保持一致。
        if (pos < line.size() && !IsSpace(line[pos])) return false;
        break;
      } else if (byte == '\\' && pos < line.size() &&
                 (quote == '"' || line[pos] == '\'')) {
        byte = line[pos++];
        if (quote == '"') {
          if (byte == 'x' && line.size() - pos >= 2U &&
              HexDigit(line[pos]) >= 0 && HexDigit(line[pos + 1U]) >= 0) {
            byte = static_cast<char>(HexDigit(line[pos]) * 16 + HexDigit(line[pos + 1U]));
            pos += 2U;
          } else {
            switch (byte) {
              case 'n': byte = '\n'; break;
              case 'r': byte = '\r'; break;
              case 't': byte = '\t'; break;
              case 'b': byte = '\b'; break;
              case 'a': byte = '\a'; break;
              default: break;
            }
          }
        }
      }
      argument.push_back(byte);
    }
    if (quote != '\0') return false;
    pending_.args.push_back(std::move(argument));
  }
  return true;
}

RespParseStatus RespParser::TryParse(RespCommand* out, std::string* error_message) {
  if (error_message != nullptr) error_message->clear();
  if (state_ == State::kFailed) {
    if (error_message != nullptr) *error_message = failure_;
    return RespParseStatus::kError;
  }
  if (out == nullptr) return Fail("Protocol error: null command output", error_message);
  // 每轮消费一个状态对应的结构；只在确实需要新字节时返回 kIncomplete。
  for (;;) {
    if (state_ == State::kCommand) {
      if (BufferedBytes() == 0U) { CompactBuffer(); return RespParseStatus::kIncomplete; }
      const char first = buffer_[read_pos_];
      // 这些前缀属于响应或单值帧，不能作为 Redis 命令请求使用。
      if (first == '$' || first == '+' || first == '-' || first == ':' || first == '\0') {
        return Fail("Protocol error: invalid request prefix", error_message);
      }
      if (first == '*') {
        ++read_pos_;
        state_ = State::kArrayLength;
      } else {
        state_ = State::kInline;
      }
      line_scan_pos_ = read_pos_;
    }
    if (state_ == State::kArrayLength || state_ == State::kBulkLength ||
        state_ == State::kInline) {
      std::string_view line;
      const bool is_inline = state_ == State::kInline;
      const RespParseStatus status = ReadLine(!is_inline,
          is_inline ? options_.max_inline_bytes : kMaxNumberBytes, &line, error_message);
      if (status != RespParseStatus::kOk) { CompactBuffer(); return status; }
      if (is_inline) {
        if (!ParseInline(line)) return Fail("Protocol error: invalid inline arguments", error_message);
        state_ = State::kCommand;
      } else if (state_ == State::kArrayLength) {
        if (line == "-1") {
          expected_args_ = 0;
        } else if (!ParseSize(line, &expected_args_) || expected_args_ > options_.max_args) {
          return Fail("Protocol error: invalid multibulk length", error_message);
        }
        state_ = expected_args_ == 0U ? State::kCommand : State::kBulkPrefix;
      } else {
        // 请求参数不接受 null bulk；空字符串使用 $0 表示。
        if (!ParseSize(line, &bulk_bytes_) || bulk_bytes_ > options_.max_bulk_bytes) {
          return Fail("Protocol error: invalid bulk length", error_message);
        }
        state_ = State::kBulkData;
      }
    }
    if (state_ == State::kBulkPrefix) {
      if (BufferedBytes() == 0U) { CompactBuffer(); return RespParseStatus::kIncomplete; }
      if (buffer_[read_pos_] != '$') return Fail("Protocol error: expected '$'", error_message);
      ++read_pos_;
      line_scan_pos_ = read_pos_;
      state_ = State::kBulkLength;
      continue;
    }
    if (state_ == State::kBulkData) {
      const std::size_t available = BufferedBytes();
      if (available < bulk_bytes_) { CompactBuffer(); return RespParseStatus::kIncomplete; }
      const std::size_t tail = available - bulk_bytes_;
      const std::size_t end = read_pos_ + bulk_bytes_;
      if ((tail > 0U && buffer_[end] != '\r') || (tail > 1U && buffer_[end + 1U] != '\n')) {
        return Fail("Protocol error: invalid bulk terminator", error_message);
      }
      if (tail < 2U) { CompactBuffer(); return RespParseStatus::kIncomplete; }
      pending_.args.emplace_back(buffer_.data() + read_pos_, bulk_bytes_);
      read_pos_ = end + 2U;
      state_ = pending_.args.size() == expected_args_ ? State::kCommand : State::kBulkPrefix;
    }
    if (state_ == State::kCommand && !pending_.args.empty()) {
      out->args = std::move(pending_.args);
      pending_.args.clear();
      CompactBuffer();
      return RespParseStatus::kOk;
    }
    CompactBuffer();
  }
}

namespace resp {

std::string EncodeSimpleString(std::string_view text) {
  std::string result("+");
  if (!text.empty()) result.append(text.data(), text.size());
  result += "\r\n";
  return result;
}

std::string EncodeError(std::string_view message) {
  std::string result("-");
  for (const char byte : message) result.push_back(byte == '\r' || byte == '\n' ? ' ' : byte);
  result += "\r\n";
  return result;
}

std::string EncodeInteger(std::int64_t value) { return ":" + std::to_string(value) + "\r\n"; }

std::string EncodeBulkString(std::string_view value) {
  std::string result = "$" + std::to_string(value.size()) + "\r\n";
  if (!value.empty()) result.append(value.data(), value.size());
  result += "\r\n";
  return result;
}

std::string EncodeNullBulkString() { return "$-1\r\n"; }

std::string EncodeArrayHeader(std::size_t count) { return "*" + std::to_string(count) + "\r\n"; }

std::string EncodeStringArray(const std::vector<std::string>& items) {
  std::string result = EncodeArrayHeader(items.size());
  for (const auto& item : items) result += EncodeBulkString(item);
  return result;
}

}  // 命名空间 resp
}  // 命名空间 nexuskv
