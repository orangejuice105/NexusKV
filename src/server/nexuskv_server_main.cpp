// 独立入口在创建引擎和工作线程之前统一设置信号，再按依赖顺序启停。
#include <pthread.h>
#include <signal.h>

#include <array>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "nexuskv/common/options.h"
#include "nexuskv/net/resp_server.h"
#include "nexuskv/raft/raft_node.h"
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
            << "  --node-id=0              节点 ID，0 为单机，正整数启用 Raft\n"
            << "  --raft-host=<host>       Raft RPC 监听地址，默认与 --host 一致\n"
            << "  --raft-port=<uint16>     Raft RPC 端口，集群模式必须大于 0\n"
            << "  --client-addr=<host:port> 对外广播的 RESP 地址，默认 <host>:<port>\n"
            << "  --raft-dir=<path>        Raft 持久化目录，默认 <data-dir>/raft\n"
            << "  --peers=<spec>           逗号分隔，可包含自身节点；每项格式为\n"
            << "                          <node_id>:<raft_host>:<raft_port>:<client_host>:<client_port>\n"
            << "  --help                    显示帮助\n";
}

// 直接按目标无符号类型解析，同时拒绝负数、溢出和尾随字符。
template <typename Integer>
bool ParseUnsigned(std::string_view text, Integer* out) {
  if (text.empty() || text.front() < '0' || text.front() > '9') return false;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), *out);
  return result.ec == std::errc{} && result.ptr == text.data() + text.size();
}

// 每项恰好五段；拒绝空字段、零端口、溢出及末尾逗号，避免误配集群成员。
bool ParsePeers(std::string_view spec, std::vector<nexuskv::PeerEndpoint>* peers) {
  peers->clear();
  while (!spec.empty()) {
    const auto comma = spec.find(',');
    auto item = spec.substr(0U, comma);
    std::array<std::string_view, 5U> fields{};
    for (std::size_t index = 0U; index < fields.size(); ++index) {
      const auto colon = item.find(':');
      fields[index] = item.substr(0U, colon);
      if (fields[index].empty() ||
          ((index + 1U < fields.size()) != (colon != std::string_view::npos))) {
        return false;
      }
      if (colon != std::string_view::npos) item.remove_prefix(colon + 1U);
    }
    nexuskv::PeerEndpoint peer;
    std::uint16_t client_port = 0;
    if (!ParseUnsigned(fields[0], &peer.node_id) || peer.node_id == 0 ||
        !ParseUnsigned(fields[2], &peer.raft_port) || peer.raft_port == 0 ||
        !ParseUnsigned(fields[4], &client_port) || client_port == 0) return false;
    peer.host = std::string(fields[1]);
    peer.client_addr = std::string(fields[3]) + ':' + std::to_string(client_port);
    peers->push_back(peer);
    if (comma == std::string_view::npos) return true;
    spec.remove_prefix(comma + 1U);
  }
  return false;
}

bool ValidClientAddress(std::string_view address) {
  const auto colon = address.rfind(':');
  std::uint16_t port = 0;
  return colon != std::string_view::npos && colon != 0U &&
         ParseUnsigned(address.substr(colon + 1U), &port) && port > 0;
}

bool ParseArguments(int argc, char* argv[], nexuskv::TcpServerOptions* tcp,
                    nexuskv::DbOptions* db, std::string* data_dir,
                    nexuskv::RaftConfig* raft, bool* help) {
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
    } else if (name == "--node-id") {
      valid = ParseUnsigned(value, &raft->node_id);
    } else if (name == "--raft-host") {
      raft->bind_host = std::string(value);
    } else if (name == "--raft-port") {
      valid = ParseUnsigned(value, &raft->raft_port);
    } else if (name == "--client-addr") {
      raft->client_addr = std::string(value);
      valid = ValidClientAddress(value);
    } else if (name == "--raft-dir") {
      raft->raft_dir = std::string(value);
    } else if (name == "--peers") {
      valid = ParsePeers(value, &raft->peers);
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
  // 解析完才填默认值，使 --host、--data-dir 的参数顺序不影响集群配置。
  if (raft->bind_host.empty()) raft->bind_host = tcp->host;
  if (raft->client_addr.empty())
    raft->client_addr = tcp->host + ':' + std::to_string(tcp->port);
  if (raft->raft_dir.empty())
    raft->raft_dir = (std::filesystem::path(*data_dir) / "raft").string();
  if (raft->node_id > 0 && raft->raft_port == 0) {
    std::cerr << "集群模式必须指定非零 --raft-port\n";
    return false;
  }
  return true;
}

bool PrepareSignals(sigset_t* signals) {
  if (::signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
    std::cerr << "忽略 SIGPIPE 失败: " << std::strerror(errno) << '\n';
    return false;
  }
  if (::sigemptyset(signals) != 0 || ::sigaddset(signals, SIGINT) != 0 ||
      ::sigaddset(signals, SIGTERM) != 0) {
    std::cerr << "初始化信号集合失败: " << std::strerror(errno) << '\n';
    return false;
  }
  // 所有后续子线程继承屏蔽字；单机由 signalfd、集群由主线程 sigwait 接收。
  const int error = ::pthread_sigmask(SIG_BLOCK, signals, nullptr);
  if (error != 0) std::cerr << "屏蔽退出信号失败: " << std::strerror(error) << '\n';
  return error == 0;
}

}  // 匿名命名空间

int main(int argc, char* argv[]) {
  nexuskv::TcpServerOptions tcp;
  tcp.port = 6379;
  tcp.io_threads = 4U;
  nexuskv::DbOptions db;
  nexuskv::RaftConfig raft_cfg;
  raft_cfg.bind_host.clear();
  std::string data_dir = "./nexuskv_data";
  bool help = false;
  if (!ParseArguments(argc, argv, &tcp, &db, &data_dir, &raft_cfg, &help)) return 1;
  if (help) {
    PrintHelp();
    return 0;
  }
  tcp.enable_signalfd = raft_cfg.node_id == 0;
  sigset_t signals;
  if (!PrepareSignals(&signals)) return 1;

  std::unique_ptr<nexuskv::DbEngine> engine;
  auto status = nexuskv::DbEngine::Open(data_dir, db, &engine);
  if (!status.ok()) {
    std::cerr << "打开数据库失败: " << status.ToString() << '\n';
    return 1;
  }
  std::unique_ptr<nexuskv::RaftNode> raft_node;
  if (raft_cfg.node_id > 0) {
    status = nexuskv::RaftNode::Open(raft_cfg, engine.get(), &raft_node);
    if (status.ok()) status = raft_node->Start();
    if (!status.ok()) {
      std::cerr << "启动 Raft 失败: " << status.ToString() << '\n';
      if (raft_node) raft_node->Stop();
      raft_node.reset();
      const auto close_status = engine->Close();
      if (!close_status.ok()) std::cerr << close_status.ToString() << '\n';
      return 1;
    }
  }
  nexuskv::RespServer server(engine.get(), tcp,
      raft_node ? raft_node->MakeRespWriteHandler() : nexuskv::WriteHandler{}, {},
      raft_node ? raft_node->MakeRespInfoProvider() : nexuskv::InfoProvider{});
  status = server.Start();
  if (!status.ok()) {
    std::cerr << "启动服务失败: " << status.ToString() << '\n';
    if (raft_node) raft_node->Stop();
    server.Stop();
    raft_node.reset();
    const auto close_status = engine->Close();
    if (!close_status.ok()) std::cerr << close_status.ToString() << '\n';
    return 1;
  }
  std::cout << "NexusKV ready: " << tcp.host << ':' << server.ListenPort()
            << " data_dir=" << data_dir;
  if (raft_node) {
    std::cout << " mode=raft node_id=" << raft_cfg.node_id
              << " raft_port=" << raft_node->RaftListenPort();
  }
  std::cout << '\n' << std::flush;
  int exit_code = 0;
  if (raft_node) {
    // 不用 WaitForShutdown：它会先等待网络线程，可能被在途 Propose 卡住三秒。
    int received_signal = 0;
    const int error = ::sigwait(&signals, &received_signal);
    if (error != 0) {
      std::cerr << "等待退出信号失败: " << std::strerror(error) << '\n';
      exit_code = 1;
    }
  } else {
    server.WaitForShutdown();
  }
  // 先唤醒提案，再排空网络回调；网络线程全部退出后才能销毁回调捕获的节点。
  if (raft_node) raft_node->Stop();
  server.Stop();
  raft_node.reset();
  status = engine->Close();
  if (!status.ok()) {
    std::cerr << "关闭数据库失败: " << status.ToString() << '\n';
    return 1;
  }
  return exit_code;
}
