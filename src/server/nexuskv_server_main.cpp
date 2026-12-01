// 独立入口在创建引擎和工作线程之前统一设置信号，再按依赖顺序启停。
#include <pthread.h>
#include <signal.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>

#include "nexuskv/common/options.h"
#include "nexuskv/net/resp_server.h"
#include "nexuskv/storage/db_engine.h"

namespace {

void PrintHelp() {
  std::cout << "用法: nexuskv_server [选项]\n"
            << "  --host=127.0.0.1          监听地址\n"
            << "  --port=6379               监听端口，0 表示自动分配\n"
            << "  --data-dir=./nexuskv_data  数据目录\n"
            << "  --io-threads=4            IO 线程数，0 表示复用主循环\n"
            << "  --wal-sync=every|periodic 日志同步策略，默认 every\n"
            << "  --idle-timeout-ms=60000   空闲超时，0 表示禁用\n"
            << "  --help                    显示帮助\n";
}

// 直接按目标无符号类型解析，同时拒绝负数、溢出和尾随字符。
template <typename Integer>
bool ParseUnsigned(std::string_view text, Integer* out) {
  if (text.empty() || text.front() < '0' || text.front() > '9') return false;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), *out);
  return result.ec == std::errc{} && result.ptr == text.data() + text.size();
}

bool ParseArguments(int argc, char* argv[], nexuskv::TcpServerOptions* tcp,
                    nexuskv::DbOptions* db, std::string* data_dir, bool* help) {
  for (int index = 1; index < argc; ++index) {
    const std::string_view argument(argv[index]);
    if (argument == "--help") {
      *help = true;
      return true;
    }
    const auto split = argument.find('=');
    const auto name = argument.substr(0U, split);
    const auto value = split == std::string_view::npos
                           ? std::string_view{} : argument.substr(split + 1U);
    bool valid = !value.empty();
    if (name == "--host") {
      tcp->host = std::string(value);
    } else if (name == "--port") {
      valid = ParseUnsigned(value, &tcp->port);
    } else if (name == "--data-dir") {
      *data_dir = std::string(value);
    } else if (name == "--io-threads") {
      valid = ParseUnsigned(value, &tcp->io_threads);
    } else if (name == "--idle-timeout-ms") {
      valid = ParseUnsigned(value, &tcp->idle_timeout_ms);
    } else if (name == "--wal-sync") {
      if (value == "every") db->wal_sync_policy = nexuskv::WalSyncPolicy::kSyncEveryWrite;
      else if (value == "periodic") db->wal_sync_policy = nexuskv::WalSyncPolicy::kPeriodicFlush;
      else valid = false;
    } else {
      valid = false;
    }
    if (!valid) {
      std::cerr << "无效参数: " << argument << '\n';
      return false;
    }
  }
  return true;
}

bool PrepareSignals() {
  if (::signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
    std::cerr << "忽略 SIGPIPE 失败: " << std::strerror(errno) << '\n';
    return false;
  }
  sigset_t signals;
  if (::sigemptyset(&signals) != 0 || ::sigaddset(&signals, SIGINT) != 0 ||
      ::sigaddset(&signals, SIGTERM) != 0) {
    std::cerr << "初始化信号集合失败: " << std::strerror(errno) << '\n';
    return false;
  }
  // 所有后续子线程继承屏蔽字，确保退出信号只由 TcpServer 的 signalfd 消费。
  const int error = ::pthread_sigmask(SIG_BLOCK, &signals, nullptr);
  if (error != 0) std::cerr << "屏蔽退出信号失败: " << std::strerror(error) << '\n';
  return error == 0;
}

}  // 匿名命名空间

int main(int argc, char* argv[]) {
  nexuskv::TcpServerOptions tcp;
  tcp.port = 6379;
  tcp.io_threads = 4U;
  tcp.enable_signalfd = true;
  nexuskv::DbOptions db;
  std::string data_dir = "./nexuskv_data";
  bool help = false;
  if (!ParseArguments(argc, argv, &tcp, &db, &data_dir, &help)) return 1;
  if (help) {
    PrintHelp();
    return 0;
  }
  if (!PrepareSignals()) return 1;

  std::unique_ptr<nexuskv::DbEngine> engine;
  auto status = nexuskv::DbEngine::Open(data_dir, db, &engine);
  if (!status.ok()) {
    std::cerr << "打开数据库失败: " << status.ToString() << '\n';
    return 1;
  }
  nexuskv::RespServer server(engine.get(), tcp);
  status = server.Start();
  if (!status.ok()) {
    std::cerr << "启动服务失败: " << status.ToString() << '\n';
    server.Stop();
    const auto close_status = engine->Close();
    if (!close_status.ok()) std::cerr << close_status.ToString() << '\n';
    return 1;
  }
  std::cout << "NexusKV ready: " << tcp.host << ':' << server.ListenPort()
            << " data_dir=" << data_dir << '\n' << std::flush;
  server.WaitForShutdown();
  server.Stop();
  status = engine->Close();
  if (!status.ok()) {
    std::cerr << "关闭数据库失败: " << status.ToString() << '\n';
    return 1;
  }
  return 0;
}
