// 覆盖连接级分片、二进制帧及真实存储引擎上的 Redis 命令行为。
#include "nexuskv/net/command_dispatcher.h"
#include "nexuskv/net/resp.h"
#include "nexuskv/storage/db_engine.h"

#include <gtest/gtest.h>

#include <atomic>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <initializer_list>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <vector>

namespace nexuskv {
namespace {

// 用完整帧比较同时检查外层数组、游标类型及内部仅包含键的数组。
std::string ScanReply(const std::string& cursor, const std::vector<std::string>& keys) {
  return "*2\r\n" + resp::EncodeBulkString(cursor) + resp::EncodeStringArray(keys);
}

// 只从非末页取出数字游标，不推断其与行号的关系。再比较整帧，检查长度和二进制键。
std::string NextScanCursor(const std::string& reply, const std::vector<std::string>& keys) {
  const auto length_end = reply.find("\r\n", 5U);  // 跳过 "*2\r\n$"。
  if (length_end == std::string::npos) {
    ADD_FAILURE() << "缺少 SCAN 游标长度行: " << reply;
    return {};
  }
  std::uint64_t id = 0;
  const auto parsed = std::from_chars(reply.data() + length_end + 2U, reply.data() + reply.size(), id);
  EXPECT_EQ(parsed.ec, std::errc{});
  EXPECT_NE(id, 0U);
  const std::string cursor = std::to_string(id);
  EXPECT_EQ(reply, ScanReply(cursor, keys));
  return cursor;
}

// 数组请求允许空正文；只有完整请求才更新调用方的命令对象。
TEST(RespParserTest, MultiBulkAndIncompleteOutput) {
  RespParser parser;
  RespCommand command{{"unchanged"}};
  parser.Feed("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n");
  EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kIncomplete);
  EXPECT_EQ(command.args, (std::vector<std::string>{"unchanged"}));
  parser.Feed("\r\n");
  ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args, (std::vector<std::string>{"SET", "k", ""}));
  EXPECT_EQ(parser.BufferedBytes(), 0U);
}

// 正文中的 CRLF 和 NUL 都属于数据，不会提前结束参数或命令。
TEST(RespParserTest, BinaryBulkAndEncoders) {
  const std::string binary("a\r\n\0b", 5U);
  RespParser parser;
  RespCommand command;
  parser.Feed(resp::EncodeStringArray({"SET", binary, binary}));
  ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args, (std::vector<std::string>{"SET", binary, binary}));
  EXPECT_EQ(resp::EncodeBulkString(binary), std::string("$5\r\na\r\n\0b\r\n", 11U));
  EXPECT_EQ(resp::EncodeSimpleString("OK"), "+OK\r\n");
  EXPECT_EQ(resp::EncodeError("ERR a\r\nb"), "-ERR a  b\r\n");
  EXPECT_EQ(resp::EncodeInteger(std::numeric_limits<std::int64_t>::min()), ":-9223372036854775808\r\n");
  EXPECT_EQ(resp::EncodeNullBulkString(), "$-1\r\n");
  EXPECT_EQ(resp::EncodeStringArray({}), "*0\r\n");
}

// 五条命令一次到达时逐条返回，最后不残留已消费字节。
TEST(RespParserTest, FivePipelinedCommands) {
  const std::vector<std::vector<std::string>> commands{
      {"PING"}, {"SET", "a", "1"}, {"GET", "a"}, {"DEL", "a"}, {"QUIT"}};
  std::string wire;
  for (const auto& args : commands) wire += resp::EncodeStringArray(args);
  RespParser parser;
  parser.Feed(wire);
  RespCommand command;
  for (const auto& args : commands) {
    ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
    EXPECT_EQ(command.args, args);
  }
  EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kIncomplete);
  EXPECT_EQ(parser.BufferedBytes(), 0U);
}

// 每次仅喂一个字节，覆盖所有长度头、正文和结尾 CRLF 的拆分位置。
TEST(RespParserTest, OneByteAtATime) {
  const std::vector<std::string> args{"SET", std::string("k\0", 2U), "v\r\nx"};
  const std::string wire = resp::EncodeStringArray(args);
  RespParser parser;
  RespCommand command;
  for (std::size_t index = 0; index < wire.size(); ++index) {
    parser.Feed(std::string_view(wire).substr(index, 1U));
    EXPECT_EQ(parser.TryParse(&command), index + 1U == wire.size()
        ? RespParseStatus::kOk : RespParseStatus::kIncomplete) << index;
  }
  EXPECT_EQ(command.args, args);
}

// 空行及空数组自动跳过；inline 支持 LF、引号、空参数和转义。
TEST(RespParserTest, InlineAndEmptyRequests) {
  RespParser parser;
  RespCommand command;
  parser.Feed("\r\n  \n*0\r\n*-1\r\nPING\r\nSET k \"hello world\"\nPING ''\n");
  ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args, (std::vector<std::string>{"PING"}));
  ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args, (std::vector<std::string>{"SET", "k", "hello world"}));
  ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args, (std::vector<std::string>{"PING", ""}));
  parser.Feed("PING \"a\\x00\\n\"\n");
  ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args[1], std::string("a\0\n", 3U));
}

// 畸形帧会固定错误状态；后续输入不能绕过错误，Reset 才能重新使用。
TEST(RespParserTest, RejectMalformedFramesAndReset) {
  for (const auto* wire : {"*1025\r\n", "*1\r\n$16777217\r\n", "*x\r\n", "*-2\r\n",
       "*1\n", "*1\rx", "*1\r\n:4\r\n", "*1\r\n$-1\r\n", "*1\r\n$+1\r\n",
       "*1\r\n$4\r\nPINGxx", "$4\r\nPING\r\n", "PING \"unterminated\n",
       "*18446744073709551616\r\n", "*1\r\n$18446744073709551616\r\n",
       "*111111111111111111111111111111111"}) {
    SCOPED_TRACE(wire);
    RespParser parser;
    RespCommand command;
    std::string error;
    parser.Feed(wire);
    EXPECT_EQ(parser.TryParse(&command, &error), RespParseStatus::kError);
    EXPECT_FALSE(error.empty());
    parser.Feed("PING\r\n");
    EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kError);
    parser.Reset();
    parser.Feed("PING\r\n");
    EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
  }
}

// 自定义上限同时约束数组、正文和未结束的 inline；紧缩后仍能续读半行。
TEST(RespParserTest, LimitsAndLongLivedBuffer) {
  for (const auto* wire : {"*3\r\n", "*1\r\n$5\r\n", "123456789", "a b c\n"}) {
    RespParser parser(RespParserOptions{2U, 4U, 8U});
    RespCommand command;
    parser.Feed(wire);
    EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kError);
  }
  RespParser parser;
  RespCommand command;
  for (int index = 0; index < 1000; ++index) {
    parser.Feed("PING\nPI");
    ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
    EXPECT_EQ(parser.BufferedBytes(), 2U);
    EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kIncomplete);
    parser.Feed("NG\r\n");
    ASSERT_EQ(parser.TryParse(&command), RespParseStatus::kOk);
    EXPECT_EQ(command.args, (std::vector<std::string>{"PING"}));
    EXPECT_EQ(parser.BufferedBytes(), 0U);
  }
  parser.Feed("*2\r\n$3\r\nSET\r\n");
  EXPECT_EQ(parser.TryParse(&command), RespParseStatus::kIncomplete);
  parser.Reset();
  EXPECT_EQ(parser.BufferedBytes(), 0U);
  RespParser boundary(RespParserOptions{1U, 4U, 4U});
  boundary.Feed("PING\r");
  EXPECT_EQ(boundary.TryParse(&command), RespParseStatus::kIncomplete);
  boundary.Feed("\n*1\r\n$4\r\nPING\r\n");
  EXPECT_EQ(boundary.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(boundary.TryParse(&command), RespParseStatus::kOk);
  EXPECT_EQ(command.args, (std::vector<std::string>{"PING"}));
}

// 每个用例独享临时引擎，先销毁分发器和引擎，再删除整个临时目录。
class RespDispatcherTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() / "nexuskv-resp-XXXXXX").string();
    const char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    DbOptions options;
    options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
    ASSERT_TRUE(DbEngine::Open(directory_ + "/db", options, &db_).ok());
    dispatcher_ = std::make_unique<CommandDispatcher>(db_.get());
  }
  void TearDown() override {
    dispatcher_.reset();
    db_.reset();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(static_cast<bool>(error)) << error.message();
  }
  DispatchResult Run(std::initializer_list<std::string> args) {
    return dispatcher_->Dispatch(RespCommand{std::vector<std::string>(args)});
  }
  std::string directory_;
  std::unique_ptr<DbEngine> db_;
  std::unique_ptr<CommandDispatcher> dispatcher_;
};

// 混合大小写、二进制值、同步写入、缺失键及重复删除均遵循 Redis 语义。
TEST_F(RespDispatcherTest, PingSetGetAndMultiKeyDelete) {
  const std::string binary("a\0\r\nb", 5U);
  EXPECT_EQ(Run({"pInG"}).response, "+PONG\r\n");
  EXPECT_EQ(Run({"PING", binary}).response, resp::EncodeBulkString(binary));
  EXPECT_EQ(Run({"sEt", "a", binary, "sYnC"}).response, "+OK\r\n");
  EXPECT_EQ(Run({"gEt", "a"}).response, resp::EncodeBulkString(binary));
  EXPECT_EQ(Run({"GET", "absent"}).response, "$-1\r\n");
  EXPECT_EQ(Run({"SET", "b", "2"}).response, "+OK\r\n");
  EXPECT_EQ(Run({"dEl", "a", "missing", "b", "a"}).response, ":2\r\n");
  EXPECT_EQ(Run({"DEL", "a", "b"}).response, ":0\r\n");
  EXPECT_EQ(Run({"GET", "a"}).response, "$-1\r\n");
  const CommandStats stats = dispatcher_->GetStats();
  EXPECT_EQ(stats.total_commands, 9U);
  EXPECT_EQ(stats.ping_count, 2U);
  EXPECT_EQ(stats.set_count, 2U);
  EXPECT_EQ(stats.get_count, 3U);
  EXPECT_EQ(stats.del_count, 2U);
  EXPECT_EQ(stats.error_count, 0U);
}

// 在已刷盘的数据上检查分页和前缀裁剪，扫描不应把读取的数据块填入缓存。
TEST_F(RespDispatcherTest, ScanPaginationAndPrefix) {
  for (const auto* key : {"a:1", "a:2", "b:1", "b:2", "c"})
    ASSERT_EQ(Run({"SET", key, "value"}).response, "+OK\r\n");
  ASSERT_TRUE(db_->Flush().ok());
  const auto cached = db_->GetStats().block_cache_stats.entry_count;
  const auto first = NextScanCursor(Run({"SCAN", "0", "COUNT", "2"}).response, {"a:1", "a:2"});
  const auto second = NextScanCursor(Run({"SCAN", first, "COUNT", "2"}).response, {"b:1", "b:2"});
  EXPECT_NE(first, second);
  EXPECT_EQ(Run({"SCAN", second, "COUNT", "2"}).response, ScanReply("0", {"c"}));
  EXPECT_EQ(Run({"SCAN", "0", "MATCH", "b:*", "COUNT", "2"}).response,
            ScanReply("0", {"b:1", "b:2"}));
  const auto next = NextScanCursor(Run({"SCAN", "0", "COUNT", "1", "MATCH", "b:*"}).response,
                                   {"b:1"});
  EXPECT_EQ(Run({"SCAN", next, "MATCH", "b:*", "COUNT", "1"}).response, ScanReply("0", {"b:2"}));
  EXPECT_EQ(Run({"sCaN", "0", "mAtCh", "a:*"}).response, ScanReply("0", {"a:1", "a:2"}));
  EXPECT_EQ(Run({"SCAN", "0", "MATCH", "absent*"}).response, ScanReply("0", {}));
  EXPECT_EQ(dispatcher_->GetStats().scan_count, 8U);
  EXPECT_EQ(db_->GetStats().block_cache_stats.entry_count, cached);
}

// 删除已经返回的 a 会让 b 的行号前移，续扫仍应从 b 开始。
TEST_F(RespDispatcherTest, ScanDeleteDoesNotSkipExistingKeys) {
  for (const auto* key : {"a", "b", "c"})
    ASSERT_EQ(Run({"SET", key, "value"}).response, "+OK\r\n");
  const auto first = NextScanCursor(Run({"SCAN", "0", "COUNT", "1"}).response, {"a"});
  ASSERT_EQ(Run({"DEL", "a"}).response, ":1\r\n");
  const auto second = NextScanCursor(Run({"SCAN", first, "COUNT", "1"}).response, {"b"});
  EXPECT_EQ(Run({"SCAN", first}).response, "-ERR invalid or expired cursor\r\n");
  EXPECT_EQ(Run({"SCAN", second, "COUNT", "1"}).response, ScanReply("0", {"c"}));
}

TEST_F(RespDispatcherTest, ScanEdgeCasesBinaryAllFfPrefixAndExpiredCursor) {
  const std::string binary("a\0b", 3U);
  const std::string carry = "a\xff";
  const std::string ff = "\xff\xff";
  const std::vector<std::string> keys{"", binary, carry, carry + "x", "b", ff, ff + "x"};
  for (const auto& key : keys)
    ASSERT_EQ(Run({"SET", key, "value"}).response, "+OK\r\n");
  const auto first = NextScanCursor(Run({"SCAN", "0", "MATCH", "*", "COUNT", "1"}).response, {""});
  // 无效 COUNT 不消耗游标，之后仍能用包含 NUL 的起点和前缀续扫。
  const auto maximum = std::to_string(std::numeric_limits<std::size_t>::max());
  EXPECT_EQ(Run({"SCAN", first, "COUNT", maximum}).response, "-ERR invalid COUNT\r\n");
  EXPECT_EQ(Run({"SCAN", first, "MATCH", std::string("a\0*", 3U)}).response,
            ScanReply("0", {binary}));
  EXPECT_EQ(Run({"SCAN", "0", "MATCH", carry + "*"}).response, ScanReply("0", {carry, carry + "x"}));
  const auto next = NextScanCursor(Run({"SCAN", "0", "MATCH", ff + "*", "COUNT", "1"}).response,
                                   {ff});
  EXPECT_EQ(Run({"SCAN", next, "MATCH", ff + "*"}).response, ScanReply("0", {ff + "x"}));
  EXPECT_EQ(Run({"SCAN", "18446744073709551615"}).response, "-ERR invalid or expired cursor\r\n");
  EXPECT_EQ(Run({"SCAN", "18446744073709551616"}).response, "-ERR invalid cursor\r\n");

  // TTL 设为零，让真实过期路径不依赖休眠或调度时序。
  CommandDispatcher::ScanCursorOptions options;
  options.ttl = std::chrono::seconds::zero();
  const std::string section = "# Raft\r\nnode_id:7\r\nrole:leader\r\n";
  dispatcher_ = std::make_unique<CommandDispatcher>(
      db_.get(), nullptr, [section] { return section; }, options);
  const auto expired = NextScanCursor(Run({"SCAN", "0", "COUNT", "1"}).response, {""});
  EXPECT_EQ(Run({"SCAN", expired}).response, "-ERR invalid or expired cursor\r\n");

  // INFO 保留游标错误计数，并在 Stats 后追加注入的分节。单独查询只返回目标节。
  const auto info = Run({"INFO"}).response;
  EXPECT_NE(info.find("error_count:1\r\n\r\n" + section), std::string::npos);
  EXPECT_EQ(Run({"INFO", "rAfT"}).response, resp::EncodeBulkString(section));
  EXPECT_EQ(Run({"INFO", "STATS"}).response.find("# Raft"), std::string::npos);
}

// 三个未消费游标争用两个名额，只淘汰最早登记的游标。改变前缀时取剩余区间的交集。
TEST_F(RespDispatcherTest, ScanCursorEvictionAndChangedPrefix) {
  CommandDispatcher::ScanCursorOptions options;
  options.max_cursors = 2U;
  dispatcher_ = std::make_unique<CommandDispatcher>(db_.get(), nullptr, nullptr, options);
  for (const auto* key : {"a", "b", "c"})
    ASSERT_EQ(Run({"SET", key, "value"}).response, "+OK\r\n");
  const auto oldest = NextScanCursor(Run({"SCAN", "0", "COUNT", "1"}).response, {"a"});
  const auto second = NextScanCursor(Run({"SCAN", "0", "COUNT", "1"}).response, {"a"});
  const auto newest = NextScanCursor(Run({"SCAN", "0", "COUNT", "2"}).response, {"a", "b"});
  EXPECT_EQ(Run({"SCAN", oldest}).response, "-ERR invalid or expired cursor\r\n");
  EXPECT_EQ(Run({"SCAN", second, "MATCH", "c*"}).response, ScanReply("0", {"c"}));
  EXPECT_EQ(Run({"SCAN", newest, "MATCH", "b*"}).response, ScanReply("0", {}));
  EXPECT_EQ(Run({"SCAN", newest}).response, "-ERR invalid or expired cursor\r\n");
}

// 两个请求竞争同一游标，必须恰有一个能取到下一页。
TEST_F(RespDispatcherTest, ScanCursorConsumedOnceAcrossThreads) {
  ASSERT_EQ(Run({"SET", "a", "1"}).response, "+OK\r\n");
  ASSERT_EQ(Run({"SET", "b", "2"}).response, "+OK\r\n");
  const auto cursor = NextScanCursor(Run({"SCAN", "0", "COUNT", "1"}).response, {"a"});
  std::string other;
  std::thread worker([&] { other = Run({"SCAN", cursor}).response; });
  const auto local = Run({"SCAN", cursor}).response;
  worker.join();
  const auto page = ScanReply("0", {"b"});
  const std::string error = "-ERR invalid or expired cursor\r\n";
  EXPECT_TRUE((local == page && other == error) || (local == error && other == page));
}

// 错误参数不落入存储；未知命令和包含换行的命令名都只产生一个错误帧。
TEST_F(RespDispatcherTest, ArgumentErrorsAndUnknownCommand) {
  const std::vector<RespCommand> invalid{{{}}, {{"PING", "a", "b"}}, {{"SET", "k"}},
      {{"SET", "k", "v", "NX"}}, {{"GET"}}, {{"DEL"}}, {{"SCAN"}}, {{"SCAN", "-1"}},
      {{"SCAN", "0", "COUNT", "0"}}, {{"SCAN", "0", "COUNT", "x"}},
      {{"SCAN", "0", "MATCH", "a?*"}}, {{"SCAN", "0", "MATCH"}},
      {{"SCAN", "0", "COUNT", "1", "COUNT", "2"}}, {{"INFO", "a", "b"}}, {{"QUIT", "x"}}};
  for (const auto& command : invalid) EXPECT_EQ(dispatcher_->Dispatch(command).response.find("-ERR "), 0U);
  EXPECT_EQ(Run({"PING", "a", "b"}).response, "-ERR wrong number of arguments for 'ping' command\r\n");
  EXPECT_EQ(Run({"unknown"}).response, "-ERR unknown command 'unknown'\r\n");
  EXPECT_EQ(Run({"bad\r\nPING"}).response, "-ERR unknown command 'bad  PING'\r\n");
  EXPECT_EQ(dispatcher_->GetStats().error_count, invalid.size() + 3U);
  EXPECT_EQ(db_->GetStats().last_sequence, 0U);
}

// INFO 提供真实存储指标与命令统计；客户端握手和退出的帧及关闭标志正确。
TEST_F(RespDispatcherTest, InfoHandshakeAndQuit) {
  ASSERT_EQ(Run({"SET", "k", "v"}).response, "+OK\r\n");
  const std::string info = Run({"INFO"}).response;
  ASSERT_EQ(info.front(), '$');
  for (const auto* field : {"# Server\r\n", "# Storage\r\n", "# Stats\r\n", "last_sequence:1\r\n",
       "active_mem_bytes:", "level_files:", "flush_count:", "compaction_count:",
       "block_cache_hit_rate:", "set_count:1\r\n", "info_count:1\r\n"})
    EXPECT_NE(info.find(field), std::string::npos) << field;
  EXPECT_EQ(Run({"INFO", "stats"}).response.find("# Storage"), std::string::npos);
  EXPECT_EQ(info.find("# Raft"), std::string::npos);
  EXPECT_EQ(Run({"INFO", "RAFT"}).response, resp::EncodeBulkString("# Raft\r\nmode:standalone\r\n"));
  EXPECT_EQ(Run({"COMMAND"}).response, "*0\r\n");
  EXPECT_EQ(Run({"COMMAND", "DOCS"}).response, "*0\r\n");
  EXPECT_EQ(Run({"CLIENT", "SETINFO", "LIB-NAME", "redis-cli"}).response, "+OK\r\n");
  const DispatchResult quit = Run({"qUiT"});
  EXPECT_EQ(quit.response, "+OK\r\n");
  EXPECT_TRUE(quit.close_connection);
  EXPECT_FALSE(Run({"PING"}).close_connection);
}

// Raft 钩子获得大写命令并返回 MOVED，SET/DEL 都不会意外回退到本地写入。
TEST_F(RespDispatcherTest, WriteHookRedirectAndFailure) {
  std::vector<std::string> names;
  CommandDispatcher redirected(db_.get(), [&names](const RespCommand& command, std::string* reply) {
    names.push_back(command.args[0]);
    *reply = resp::EncodeError("MOVED 127.0.0.1:7000");
    return Status::OK();
  });
  for (const RespCommand& command : {RespCommand{{"set", "k", "v"}}, RespCommand{{"del", "k"}}})
    EXPECT_EQ(redirected.Dispatch(command).response, "-MOVED 127.0.0.1:7000\r\n");
  EXPECT_EQ(names, (std::vector<std::string>{"SET", "DEL"}));
  EXPECT_EQ(redirected.GetStats().error_count, 2U);
  EXPECT_EQ(db_->GetStats().last_sequence, 0U);
  CommandDispatcher failed(db_.get(), [](const RespCommand&, std::string*) { return Status::IOError("raft\r\nfailed"); });
  EXPECT_EQ(failed.Dispatch(RespCommand{{"SET", "k", "v"}}).response, "-ERR IO error: raft  failed\r\n");
  ASSERT_TRUE(db_->Close().ok());
  EXPECT_EQ(Run({"GET", "k"}).response.find("-ERR "), 0U);
  EXPECT_EQ(Run({"SET", "k", "v"}).response.find("-ERR "), 0U);
}

// 成功写入由钩子独占处理；DEL 的整数回复也必须来自复制层。
TEST_F(RespDispatcherTest, SuccessfulWriteHookOwnsReply) {
  CommandDispatcher hooked(db_.get(), [](const RespCommand& command, std::string* reply) {
    if (command.args[0] == "DEL") *reply = resp::EncodeInteger(2);
    return Status::OK();
  });
  EXPECT_EQ(hooked.Dispatch(RespCommand{{"SET", "k", "v"}}).response, "+OK\r\n");
  EXPECT_EQ(hooked.Dispatch(RespCommand{{"DEL", "a", "b"}}).response, ":2\r\n");
  EXPECT_EQ(db_->GetStats().last_sequence, 0U);
  EXPECT_EQ(hooked.GetStats().error_count, 0U);
}

// 并发删除同一个键只允许一个成功计数，原子统计在所有线程结束后精确一致。
TEST_F(RespDispatcherTest, ConcurrentDeleteAndStats) {
  ASSERT_EQ(Run({"SET", "k", "v"}).response, "+OK\r\n");
  std::atomic<unsigned int> deleted{0U};
  std::atomic<bool> valid{true};
  std::vector<std::thread> threads;
  for (int index = 0; index < 8; ++index) threads.emplace_back([this, &deleted, &valid] {
    const std::string reply = Run({"DEL", "k"}).response;
    if (reply == ":1\r\n") deleted.fetch_add(1U, std::memory_order_relaxed);
    else if (reply != ":0\r\n") valid.store(false, std::memory_order_relaxed);
  });
  for (auto& thread : threads) thread.join();
  EXPECT_TRUE(valid.load());
  EXPECT_EQ(deleted.load(), 1U);
  EXPECT_EQ(dispatcher_->GetStats().del_count, 8U);
  EXPECT_EQ(dispatcher_->GetStats().total_commands, 9U);
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
