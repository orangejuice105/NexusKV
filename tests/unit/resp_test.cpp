// 覆盖连接级分片、二进制帧及真实存储引擎上的 Redis 命令行为。
#include "nexuskv/net/command_dispatcher.h"
#include "nexuskv/net/resp.h"
#include "nexuskv/storage/db_engine.h"

#include <gtest/gtest.h>

#include <atomic>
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

// 分页完整遍历到游标 0；MATCH 在页内过滤，空结果页仍可继续遍历。
TEST_F(RespDispatcherTest, ScanPaginationAndPrefix) {
  for (const auto* key : {"a:1", "a:2", "b:1", "b:2", "c"})
    ASSERT_EQ(Run({"SET", key, "value"}).response, "+OK\r\n");
  EXPECT_EQ(Run({"SCAN", "0", "COUNT", "2"}).response, ScanReply("2", {"a:1", "a:2"}));
  EXPECT_EQ(Run({"SCAN", "2", "COUNT", "2"}).response, ScanReply("4", {"b:1", "b:2"}));
  EXPECT_EQ(Run({"SCAN", "4", "COUNT", "2"}).response, ScanReply("0", {"c"}));
  EXPECT_EQ(Run({"SCAN", "0", "MATCH", "b:*", "COUNT", "2"}).response, ScanReply("2", {}));
  EXPECT_EQ(Run({"SCAN", "2", "COUNT", "2", "MATCH", "b:*"}).response, ScanReply("4", {"b:1", "b:2"}));
  EXPECT_EQ(Run({"SCAN", "4", "MATCH", "b:*", "COUNT", "2"}).response, ScanReply("0", {}));
  EXPECT_EQ(Run({"sCaN", "0", "mAtCh", "a:*"}).response, ScanReply("0", {"a:1", "a:2"}));
  EXPECT_EQ(Run({"SCAN", "9"}).response, ScanReply("0", {}));
  EXPECT_EQ(dispatcher_->GetStats().scan_count, 8U);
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
