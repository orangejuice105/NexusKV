// 通过真实本地 TCP 检查协议、连接生命周期和多 Reactor 并发行为。
#include "nexuskv/net/resp_server.h"
#include "nexuskv/storage/db_engine.h"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {

std::string Bulk(std::string_view value) {
  return "$" + std::to_string(value.size()) + "\r\n" + std::string(value) + "\r\n";
}
std::string Wire(std::initializer_list<std::string_view> args) {
  std::string bytes = "*" + std::to_string(args.size()) + "\r\n";
  for (const auto arg : args) bytes += Bulk(arg);
  return bytes;
}

// 描述符独占所有权，所有阻塞操作设超时，并处理被信号中断的系统调用。
class Client {
 public:
  explicit Client(std::uint16_t port) : fd_(::socket(AF_INET, SOCK_STREAM, 0)) {
    Check(fd_);
    try {
      const timeval timeout{5, 0};
      const int enabled = 1;
      Check(::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)));
      Check(::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)));
      Check(::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled)));
      sockaddr_in address{};
      address.sin_family = AF_INET;
      address.sin_port = htons(port);
      address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      Check(::connect(fd_, reinterpret_cast<const sockaddr*>(&address), sizeof(address)));
    } catch (...) { ::close(fd_); throw; }
  }
  ~Client() { ::close(fd_); }
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;
  int fd() const { return fd_; }
  void Send(std::string_view bytes) const {
    while (!bytes.empty()) {
      const auto sent = ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL);
      if (sent < 0 && errno == EINTR) continue;
      if (sent < 0) throw std::system_error(errno, std::generic_category());
      if (sent == 0) throw std::runtime_error("发送未取得进展");
      bytes.remove_prefix(static_cast<std::size_t>(sent));
    }
  }
  std::string ReadBytes(std::size_t count) const {
    std::string bytes(count, '\0');
    std::size_t offset = 0U;
    while (offset < count) {
      const auto received = ::recv(fd_, bytes.data() + offset, count - offset, 0);
      if (received < 0 && errno == EINTR) continue;
      if (received < 0) throw std::system_error(errno, std::generic_category());
      if (received == 0) throw std::runtime_error("响应尚未完整，连接已关闭");
      offset += static_cast<std::size_t>(received);
    }
    return bytes;
  }
  std::string Reply() const {
    std::string frame = ReadBytes(1U);
    const char type = frame.front();
    std::string line;
    do { line += ReadBytes(1U); }
    while (line.size() < 2U || line.compare(line.size() - 2U, 2U, "\r\n") != 0);
    frame += line;
    if (type == '$' || type == '*') {
      const auto length = std::stoll(line);
      if (length >= 0 && type == '$') {
        const auto body = ReadBytes(static_cast<std::size_t>(length) + 2U);
        if (body.compare(body.size() - 2U, 2U, "\r\n") != 0)
          throw std::runtime_error("非法 BulkString 结尾");
        frame += body;
      } else if (type == '*') {
        for (long long index = 0; index < length; ++index) frame += Reply();
      }
    } else if (type != '+' && type != '-' && type != ':') {
      throw std::runtime_error("非法响应类型");
    }
    return frame;
  }
  std::string Request(std::initializer_list<std::string_view> args) const {
    Send(Wire(args));
    return Reply();
  }
  bool Closed() const {
    char byte = '\0';
    ssize_t received;
    do { received = ::recv(fd_, &byte, 1U, 0); } while (received < 0 && errno == EINTR);
    if (received < 0) throw std::system_error(errno, std::generic_category());
    return received == 0;
  }
 private:
  static void Check(int result) {
    if (result < 0) throw std::system_error(errno, std::generic_category());
  }
  const int fd_;
};

class RespServerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() /
                           "nexuskv-resp-XXXXXX").string();
    const char* created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    directory_ = created;
    tcp_.host = "127.0.0.1";
    tcp_.port = 0;
    tcp_.idle_timeout_ms = 0;
    db_.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  }
  Status Start(RespServer::WriteHandler handler = nullptr) {
    auto status = DbEngine::Open(directory_ + "/db", db_, &engine_);
    if (!status.ok()) return status;
    server_ = std::make_unique<RespServer>(engine_.get(), tcp_, std::move(handler));
    return server_->Start();
  }
  void Stop() {
    if (server_) { server_->Stop(); server_.reset(); }
    if (engine_) { EXPECT_TRUE(engine_->Close().ok()); engine_.reset(); }
  }
  void TearDown() override {
    Stop();
    if (directory_.empty()) return;
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
    EXPECT_FALSE(error) << error.message();
  }
  std::string directory_;
  DbOptions db_;
  TcpServerOptions tcp_;
  std::unique_ptr<DbEngine> engine_;
  std::unique_ptr<RespServer> server_;
};

// 基本命令检查精确响应，QUIT 排空后关闭；全新引擎与服务恢复值和删除墓碑。
TEST_F(RespServerTest, BasicRespCommandsAndPersistenceAcrossRestart) {
  ASSERT_TRUE(Start().ok());
  {
    Client client(server_->ListenPort());
    EXPECT_EQ(client.Request({"PING"}), "+PONG\r\n");
    EXPECT_EQ(client.Request({"SET", "durable", "value"}), "+OK\r\n");
    EXPECT_EQ(client.Request({"SET", "erased", "gone"}), "+OK\r\n");
    EXPECT_EQ(client.Request({"GET", "durable"}), Bulk("value"));
    EXPECT_EQ(client.Request({"DEL", "erased"}), ":1\r\n");
    EXPECT_EQ(client.Request({"GET", "erased"}), "$-1\r\n");
    EXPECT_EQ(client.Request({"SCAN", "0"}), "*2\r\n$1\r\n0\r\n*1\r\n" + Bulk("durable"));
    const auto info = client.Request({"INFO"});
    EXPECT_NE(info.find("# Server\r\n"), std::string::npos);
    EXPECT_NE(info.find("# Storage\r\n"), std::string::npos);
    EXPECT_NE(info.find("set_count:2\r\n"), std::string::npos);
    EXPECT_EQ(client.Request({"COMMAND"}), "*0\r\n");
    ASSERT_EQ(client.Request({"QUIT"}), "+OK\r\n");
    EXPECT_TRUE(client.Closed());
  }
  Stop();
  ASSERT_TRUE(Start().ok());
  Client reopened(server_->ListenPort());
  EXPECT_EQ(reopened.Request({"GET", "durable"}), Bulk("value"));
  EXPECT_EQ(reopened.Request({"GET", "erased"}), "$-1\r\n");
}

// 单次 send 粘合二十条有序命令；二进制键值的 SET 和 GET 均逐字节发送。
TEST_F(RespServerTest, PipelineAndByteByByteFragmentation) {
  ASSERT_TRUE(Start().ok());
  Client client(server_->ListenPort());
  std::string pipeline, expected;
  for (int index = 0; index < 20; ++index) {
    const auto value = "echo-" + std::to_string(index);
    pipeline += Wire({"PING", value});
    expected += Bulk(value);
  }
  ASSERT_EQ(::send(client.fd(), pipeline.data(), pipeline.size(), MSG_NOSIGNAL),
            static_cast<ssize_t>(pipeline.size()));
  EXPECT_EQ(client.ReadBytes(expected.size()), expected);
  const std::string key("key\r\n\0", 6U), value("v\r\n\0tail", 8U);
  const auto fragmented = Wire({"SET", key, value}) + Wire({"GET", key});
  for (const char byte : fragmented) client.Send(std::string_view(&byte, 1U));
  EXPECT_EQ(client.Reply(), "+OK\r\n");
  EXPECT_EQ(client.Reply(), Bulk(value));
}

// 非法长度只终止出错连接；已经存在及后来接入的正常客户端仍能工作。
TEST_F(RespServerTest, ProtocolErrorRepliesAndClosesConnection) {
  ASSERT_TRUE(Start().ok());
  Client healthy(server_->ListenPort()), broken(server_->ListenPort());
  EXPECT_EQ(healthy.Request({"PING"}), "+PONG\r\n");
  broken.Send("*1\r\n$abc\r\n");
  const auto error = broken.Reply();
  ASSERT_EQ(error.compare(0U, 5U, "-ERR "), 0);
  EXPECT_TRUE(broken.Closed());
  EXPECT_EQ(healthy.Request({"PING"}), "+PONG\r\n");
  Client newcomer(server_->ListenPort());
  EXPECT_EQ(newcomer.Request({"PING"}), "+PONG\r\n");
}

// 时间轮及时淘汰静默连接；每四十毫秒 PING 的连接跨越多个超时周期仍存活。
TEST_F(RespServerTest, IdleConnectionEvictedByTimingWheel) {
  tcp_.idle_timeout_ms = 120U;
  tcp_.wheel_tick_ms = 20U;
  ASSERT_TRUE(Start().ok());
  Client silent(server_->ListenPort()), active(server_->ListenPort());
  bool evicted = false;
  auto next = std::chrono::steady_clock::now();
  for (int tick = 0; tick < 15; ++tick) {
    next += std::chrono::milliseconds(40);
    std::this_thread::sleep_until(next);
    ASSERT_EQ(active.Request({"PING"}), "+PONG\r\n");
    if (!evicted) {
      pollfd descriptor{silent.fd(), POLLIN, 0};
      int ready;
      do { ready = ::poll(&descriptor, 1U, 0); } while (ready < 0 && errno == EINTR);
      ASSERT_GE(ready, 0);
      if (ready > 0) { ASSERT_TRUE(silent.Closed()); evicted = true; }
    }
  }
  EXPECT_TRUE(evicted);
  EXPECT_EQ(active.Request({"PING"}), "+PONG\r\n");
}

// 四个 IO Reactor 服务八个并发客户端，校验四千八百次往返及全部命令计数。
TEST_F(RespServerTest, MultiClientConcurrentLoadUnderMultiReactor) {
  tcp_.io_threads = 4U;
  ASSERT_TRUE(Start().ok());
  const auto port = server_->ListenPort();
  std::atomic<unsigned int> failures{0U};
  std::promise<void> begin;
  const auto start = begin.get_future().share();
  std::vector<std::thread> clients;
  clients.reserve(8U);
  for (int worker = 0; worker < 8; ++worker) {
    clients.emplace_back([&, worker] {
      try {
        start.wait();
        Client client(port);
        for (int index = 0; index < 200; ++index) {
          const auto key = std::to_string(worker) + ":" + std::to_string(index);
          const auto value = "value-" + key;
          if (client.Request({"SET", key, value}) != "+OK\r\n" ||
              client.Request({"GET", key}) != Bulk(value) ||
              client.Request({"DEL", key}) != ":1\r\n") { ++failures; return; }
        }
      } catch (const std::exception&) { ++failures; }
    });
  }
  begin.set_value();
  for (auto& client : clients) client.join();
  ASSERT_EQ(failures.load(), 0U);
  const auto stats = server_->GetCommandStats();
  EXPECT_EQ(stats.total_commands, 4800U);
  EXPECT_EQ(stats.set_count, 1600U);
  EXPECT_EQ(stats.get_count, 1600U);
  EXPECT_EQ(stats.del_count, 1600U);
  EXPECT_EQ(stats.ping_count + stats.scan_count + stats.info_count + stats.error_count, 0U);
  EXPECT_EQ(engine_->GetStats().last_sequence, 3200U);
  std::vector<std::pair<std::string, std::string>> rows;
  ASSERT_TRUE(engine_->Scan(ReadOptions{}, "", "", 0U, &rows).ok());
  EXPECT_TRUE(rows.empty());
}

// 模拟 Follower 通过写钩子返回精确 MOVED 帧，且禁止回退为本地写入。
TEST_F(RespServerTest, WriteHandlerRedirectHookOverTcp) {
  ASSERT_TRUE(Start([](const RespCommand& command, std::string* response) {
    if (command.args != std::vector<std::string>{"SET", "key", "value"})
      return Status::InvalidArgument("写钩子收到非预期命令");
    *response = "-MOVED 127.0.0.1:7001\r\n";
    return Status::OK();
  }).ok());
  Client client(server_->ListenPort());
  EXPECT_EQ(client.Request({"set", "key", "value"}), "-MOVED 127.0.0.1:7001\r\n");
  EXPECT_EQ(client.Request({"GET", "key"}), "$-1\r\n");
  EXPECT_EQ(server_->GetCommandStats().error_count, 1U);
  EXPECT_EQ(engine_->GetStats().last_sequence, 0U);
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
