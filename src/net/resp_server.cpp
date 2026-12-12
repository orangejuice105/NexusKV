// 每条连接持有独立流式解析器，一次读取中的完整流水线命令合并回复。
#include "nexuskv/net/resp_server.h"

#include <string>
#include <utility>

namespace nexuskv {

RespServer::RespServer(DbEngine* engine, const TcpServerOptions& tcp_options,
                       WriteHandler write_handler,
                       const RespParserOptions& parser_options, InfoProvider raft_info_provider)
    : dispatcher_(engine, std::move(write_handler), std::move(raft_info_provider)),
      parser_options_(parser_options), tcp_server_(tcp_options) {
  tcp_server_.SetConnectionCallback(
      [this](const std::shared_ptr<TcpConnection>& conn) { OnConnection(conn); });
  tcp_server_.SetMessageCallback(
      [this](const std::shared_ptr<TcpConnection>& conn, std::string_view data) {
        OnMessage(conn, data);
      });
  tcp_server_.SetCloseCallback([this](std::uint64_t conn_id) { OnClose(conn_id); });
}

RespServer::~RespServer() { Stop(); }

Status RespServer::Start() { return tcp_server_.Start(); }
void RespServer::Stop() { tcp_server_.Stop(); }
void RespServer::WaitForShutdown() { tcp_server_.WaitForShutdown(); }
std::uint16_t RespServer::ListenPort() const noexcept { return tcp_server_.ListenPort(); }
std::size_t RespServer::ActiveConnections() const noexcept {
  return tcp_server_.ActiveConnections();
}
CommandStats RespServer::GetCommandStats() const noexcept { return dispatcher_.GetStats(); }

void RespServer::OnConnection(const std::shared_ptr<TcpConnection>& conn) {
  auto parser = std::make_shared<RespParser>(parser_options_);
  std::lock_guard<std::mutex> lock(parsers_mu_);
  parsers_.emplace(conn->id(), std::move(parser));
}

void RespServer::OnMessage(const std::shared_ptr<TcpConnection>& conn,
                           std::string_view data) {
  std::shared_ptr<RespParser> parser;
  {
    std::lock_guard<std::mutex> lock(parsers_mu_);
    const auto found = parsers_.find(conn->id());
    if (found != parsers_.end()) parser = found->second;
  }
  if (!parser) {
    conn->ForceClose();
    return;
  }
  // 此处已经释放表锁；不同 SubReactor 可以同时解析自己的连接并执行命令。
  parser->Feed(data);
  std::string batched_response;
  bool close_after_write = false;
  for (;;) {
    RespCommand command;
    std::string error;
    const RespParseStatus status = parser->TryParse(&command, &error);
    if (status == RespParseStatus::kIncomplete) break;
    if (status == RespParseStatus::kError) {
      // 编码器过滤错误文本中的换行，避免产生额外 RESP 帧。
      batched_response += resp::EncodeError("ERR " + error);
      close_after_write = true;
      break;
    }
    DispatchResult result = dispatcher_.Dispatch(command);
    batched_response += result.response;
    if (result.close_connection) {
      // QUIT 保留分发器给出的 +OK，并丢弃本次流水线中后续未执行命令。
      close_after_write = true;
      break;
    }
  }
  if (!batched_response.empty()) conn->Send(batched_response);
  if (close_after_write) conn->ShutdownAfterWrite();
}

void RespServer::OnClose(std::uint64_t conn_id) {
  std::lock_guard<std::mutex> lock(parsers_mu_);
  parsers_.erase(conn_id);
}

}  // 命名空间 nexuskv
