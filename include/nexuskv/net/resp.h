// RESP2 请求按连接增量解析；响应编码函数不保存共享状态。
#ifndef NEXUSKV_NET_RESP_H_
#define NEXUSKV_NET_RESP_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace nexuskv {

// 不完整输入不是错误，调用方继续 Feed 后即可从原状态恢复。
enum class RespParseStatus : std::uint8_t {
  kOk = 0,
  kIncomplete = 1,
  kError = 2,
};

struct RespCommand {
  std::vector<std::string> args;  // 第一个参数为命令名，其余参数保持原始字节。
};

struct RespParserOptions {
  std::size_t max_args = 1024U;                       // 每条命令的参数总数上限。
  std::size_t max_bulk_bytes = 16U * 1024U * 1024U;   // 单个正文的字节数上限。
  std::size_t max_inline_bytes = 64U * 1024U;         // 不含行结束符的行长度上限。
};

// 每条 TCP 连接独占一个实例；外部负责串行调用该连接的解析接口。
class RespParser {
 public:
  explicit RespParser(const RespParserOptions& options = {});
  // 追加新收到的字节，不借用调用方内存；空输入不会改变解析状态。
  void Feed(std::string_view data);
  // 仅 kOk 时改写 out；协议错误持续返回 kError，直到 Reset。
  // 空行及空数组自动跳过，可能直接继续解析后面的流水线命令。
  RespParseStatus TryParse(RespCommand* out, std::string* error_message = nullptr);
  // 丢弃半条命令、剩余输入及错误状态，恢复成一条全新连接的状态。
  void Reset();
  // 仅统计尚未消费的网络字节，不包含已保存到当前命令的参数。
  std::size_t BufferedBytes() const noexcept;

 private:
  enum class State : std::uint8_t {
    kCommand,      // 等待下一条命令的首字节。
    kArrayLength,  // 已消费星号，等待参数个数及 CRLF。
    kBulkPrefix,   // 等待下一个参数的美元符号。
    kBulkLength,   // 已消费美元符号，等待正文字节数及 CRLF。
    kBulkData,     // 按已知长度等待正文及结尾 CRLF。
    kInline,       // 等待整行，再进行空白和引号分词。
    kFailed        // 协议错误后停止接受输入，等待 Reset。
  };
  RespParseStatus ReadLine(bool require_crlf, std::size_t limit,
                           std::string_view* line, std::string* error_message);
  RespParseStatus Fail(std::string_view message, std::string* error_message);
  bool ParseInline(std::string_view line);
  void CompactBuffer();

  const RespParserOptions options_;
  std::string buffer_;
  std::size_t read_pos_ = 0;       // 下一次消费的位置。
  std::size_t line_scan_pos_ = 0;  // 下一次寻找行结束符的位置，避免重复扫描半包。
  State state_ = State::kCommand;
  RespCommand pending_;           // 半条命令已经解析出的参数。
  std::size_t expected_args_ = 0;
  std::size_t bulk_bytes_ = 0;
  std::string failure_;           // 首次协议错误，Reset 前不尝试重新同步帧。
};

namespace resp {

// 简单字符串要求 text 不包含 CR/LF；任意二进制内容应使用 BulkString。
std::string EncodeSimpleString(std::string_view text);
// 错误消息中的 CR/LF 自动替换为空格，保证只产生一个 RESP 帧。
std::string EncodeError(std::string_view message);
// 有符号整数使用十进制编码，包括 int64_t 的最小值。
std::string EncodeInteger(std::int64_t value);
// 正文按字节长度编码，支持空字符串、NUL 及 CRLF。
std::string EncodeBulkString(std::string_view value);
// 表示不存在的值，与长度为零的 BulkString 区分。
std::string EncodeNullBulkString();
// 只生成数组头，调用方随后追加恰好 count 个完整元素。
std::string EncodeArrayHeader(std::size_t count);
// 每个元素均编码为 BulkString，可用于命令请求及键列表响应。
std::string EncodeStringArray(const std::vector<std::string>& items);

}  // 命名空间 resp
}  // 命名空间 nexuskv

#endif  // NEXUSKV_NET_RESP_H_
