// RESP 接入只负责组装解析器、命令分发器与通用 TCP 服务，不包含传输实现。
#ifndef NEXUSKV_NET_RESP_SERVER_H_
#define NEXUSKV_NET_RESP_SERVER_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>

#include "nexuskv/net/command_dispatcher.h"
#include "nexuskv/net/resp.h"
#include "nexuskv/net/tcp_server.h"

namespace nexuskv {

// engine 和回调所引用的对象均须存活到服务停机、在途请求处理完毕。
class RespServer {
 public:
  // 直接复用 command_dispatcher.h 已有的命名空间级别别名，不重复定义签名。
  using WriteHandler = nexuskv::WriteHandler;
  using InfoProvider = nexuskv::InfoProvider;
  RespServer(DbEngine* engine, const TcpServerOptions& tcp_options = {},
             WriteHandler write_handler = nullptr,
             const RespParserOptions& parser_options = {},
             InfoProvider raft_info_provider = nullptr);
  ~RespServer();
  RespServer(const RespServer&) = delete;
  RespServer& operator=(const RespServer&) = delete;
  RespServer(RespServer&&) = delete;
  RespServer& operator=(RespServer&&) = delete;

  Status Start();
  void Stop();
  void WaitForShutdown();
  std::uint16_t ListenPort() const noexcept;
  std::size_t ActiveConnections() const noexcept;
  CommandStats GetCommandStats() const noexcept;

 private:
  void OnConnection(const std::shared_ptr<TcpConnection>& conn);
  void OnMessage(const std::shared_ptr<TcpConnection>& conn, std::string_view data);
  void OnClose(std::uint64_t conn_id);

  CommandDispatcher dispatcher_;
  const RespParserOptions parser_options_;
  // 锁只保护哈希表；查找后复制 shared_ptr，在连接所属线程独占解析器状态。
  std::mutex parsers_mu_;
  std::unordered_map<std::uint64_t, std::shared_ptr<RespParser>> parsers_;
  // 最后声明，使 TCP 服务先析构，回调依赖的表、锁及分发器仍然存活。
  TcpServer tcp_server_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_NET_RESP_SERVER_H_
