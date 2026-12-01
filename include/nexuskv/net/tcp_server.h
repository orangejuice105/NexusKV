// 通用 TCP 接入层：主循环接收连接，每条连接始终由唯一的 IO 循环处理。
#ifndef NEXUSKV_NET_TCP_SERVER_H_
#define NEXUSKV_NET_TCP_SERVER_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "nexuskv/common/status.h"

namespace nexuskv {

class EventLoop;
namespace detail {
struct TcpReactor;
struct TcpServerState;
}  // 命名空间 detail

// 配置在 Start 时校验；端口为零时，ListenPort 返回内核实际分配的端口。
struct TcpServerOptions {
  std::string host = "127.0.0.1";              // 绑定地址，支持 IPv4、IPv6 及主机名。
  std::uint16_t port = 0;                     // 零表示使用临时空闲端口。
  std::size_t io_threads = 2;                 // 零表示主循环同时承担连接 IO。
  std::uint64_t idle_timeout_ms = 60000;      // 零表示不创建空闲时间轮。
  std::uint64_t wheel_tick_ms = 1000;         // 启用空闲超时时必须大于零。
  std::size_t max_connections = 1024;         // 包含已接收但尚未完成派发的连接。
  std::size_t max_output_buffer_bytes = 16U * 1024U * 1024U;  // 慢连接积压上限。
  std::uint64_t emfile_backoff_ms = 50;       // 描述符耗尽后的接入退避；零按 1ms 处理。
  bool enable_signalfd = false;              // 独立进程开启，单元测试默认关闭。
};

// 回调中的 string_view 只在当前回调期间有效，异步使用前必须复制字节。
// 可以在外部保留连接的 shared_ptr；服务器停止后发送和关闭操作均安全地失效。
class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
 public:
  ~TcpConnection();
  TcpConnection(const TcpConnection&) = delete;
  TcpConnection& operator=(const TcpConnection&) = delete;
  TcpConnection(TcpConnection&&) = delete;
  TcpConnection& operator=(TcpConnection&&) = delete;

  std::uint64_t id() const noexcept;
  int fd() const noexcept;                  // 关闭后返回 -1，不转移描述符所有权。
  EventLoop* loop() const noexcept;         // 保留连接期间循环对象始终有效。
  void Send(std::string_view data);         // 跨线程复制后投递；所属线程优先直接发送。
  void ShutdownAfterWrite();               // 停止读取新请求，排空已有回复后关闭。
  void ForceClose();                       // 跨线程投递；所属线程立即关闭。

 private:
  friend struct detail::TcpReactor;
  friend struct detail::TcpServerState;
  struct Impl;
  explicit TcpConnection(std::unique_ptr<Impl> impl);
  // 以下方法只由所属循环调用；关闭阶段也在同一线程完成连接回收。
  void SendInLoop(std::string_view data);
  void ShutdownInLoop();
  void CloseInLoop();
  void HandleEvents(std::uint32_t events);
  void HandleRead();
  void HandleWrite();
  void UpdateInterest();
  void Touch();
  bool ArmTimeout();
  void HandleTimeout();
  std::unique_ptr<Impl> impl_;
};

// 连接回调、消息回调和关闭回调均在连接所属循环执行，不持有服务器内部锁。
// 回调设置由互斥锁保护；每条新连接取得一份回调快照，已有连接继续使用原快照。
class TcpServer {
 public:
  using ConnectionCallback = std::function<void(const std::shared_ptr<TcpConnection>&)>;
  using MessageCallback =
      std::function<void(const std::shared_ptr<TcpConnection>&, std::string_view)>;
  using CloseCallback = std::function<void(std::uint64_t conn_id)>;

  explicit TcpServer(const TcpServerOptions& options = {});
  ~TcpServer();
  TcpServer(const TcpServer&) = delete;
  TcpServer& operator=(const TcpServer&) = delete;
  TcpServer(TcpServer&&) = delete;
  TcpServer& operator=(TcpServer&&) = delete;

  void SetConnectionCallback(ConnectionCallback cb);
  void SetMessageCallback(MessageCallback cb);
  void SetCloseCallback(CloseCallback cb);
  Status Start();
  // 外部线程等待全部资源回收；在本服务器回调中调用时只发出停机请求，
  // 由主线程完成后续 join，避免等待正在执行自己的线程。析构须在回调外进行。
  void Stop();
  void WaitForShutdown();                   // 外部线程等待信号或 Stop 完成停机。
  std::uint16_t ListenPort() const noexcept;
  std::size_t ActiveConnections() const noexcept;

 private:
  std::shared_ptr<detail::TcpServerState> state_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_NET_TCP_SERVER_H_
