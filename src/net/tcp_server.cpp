// 传输、连接生命周期与协议解耦，供 RESP 及后续 Raft RPC 服务共同复用。
#include "nexuskv/net/tcp_server.h"

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <limits>
#include <mutex>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "nexuskv/net/event_loop.h"
#include "nexuskv/net/timing_wheel.h"

namespace nexuskv {
namespace {

constexpr std::uint32_t kReadEvents =
    static_cast<std::uint32_t>(EPOLLIN) | static_cast<std::uint32_t>(EPOLLRDHUP);

// 系统调用失败后立即保存 errno，避免清理操作覆盖真正的失败原因。
Status SocketError(const char* operation, int error) {
  return Status::IOError(operation,
      std::error_code(error, std::generic_category()).message());
}

// 用于启动期和监听资源的唯一所有权；Linux close 报 EINTR 时不能重试。
class ScopedFd {
 public:
  explicit ScopedFd(int fd = -1) noexcept : fd_(fd) {}
  ~ScopedFd() { Reset(); }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  ScopedFd(ScopedFd&&) = delete;
  ScopedFd& operator=(ScopedFd&&) = delete;
  int Get() const noexcept { return fd_; }
  int Release() noexcept { const int result = fd_; fd_ = -1; return result; }
  void Reset(int fd = -1) noexcept {
    if (fd_ >= 0) (void)::close(fd_);
    fd_ = fd;
  }

 private:
  int fd_;
};

// 已接入 socket 从排队到连接关闭共享同一个计数凭据，关闭只生效一次。
// 原子 fd 还允许其他线程安全读取 TcpConnection::fd()，但业务 IO 仍归所属循环。
struct ConnectionSocket {
  ConnectionSocket(int value, std::shared_ptr<std::atomic<std::size_t>> counter)
      : descriptor(value), active(std::move(counter)) {
    active->fetch_add(1U, std::memory_order_relaxed);
  }
  ~ConnectionSocket() { Close(); }
  void Close() noexcept {
    const int value = descriptor.exchange(-1, std::memory_order_acq_rel);
    if (value >= 0) {
      (void)::close(value);
      active->fetch_sub(1U, std::memory_order_relaxed);
    }
  }
  std::atomic<int> descriptor;
  const std::shared_ptr<std::atomic<std::size_t>> active;
};

}  // 匿名命名空间

namespace detail {

struct TcpRun;
// 识别本服务器的回调线程，使回调内 Stop 不会阻塞正在等待它退出的主线程。
thread_local TcpRun* current_tcp_run = nullptr;

struct CallbackSet {
  TcpServer::ConnectionCallback connection;
  TcpServer::MessageCallback message;
  TcpServer::CloseCallback close;
};

struct CallbackStore {
  std::mutex mu;
  CallbackSet callbacks;
  // 编号跨多次 Start 保持唯一；零表示 uint64 编号已经全部用尽。
  std::atomic<std::uint64_t> next_id{1U};
};

// 连接表、时间轮仅由本 Reactor 线程访问；线程退出时仍由它逐一关闭连接。
struct TcpReactor {
  std::shared_ptr<EventLoop> loop;
  std::unique_ptr<TimingWheel> wheel;
  std::unordered_map<std::uint64_t, std::shared_ptr<TcpConnection>> connections;
  std::weak_ptr<TcpRun> run;
  std::thread thread;
  void WorkerEntry(const std::shared_ptr<TcpRun>& owner);
  void CloseConnections();
};

// 一次启动拥有独立运行实例，避免旧连接或并发 Stop 干扰下一次启动。
// MainReactor 线程兼任停机协调者：先退出接入循环，再退出并 join IO 线程。
struct TcpRun : public std::enable_shared_from_this<TcpRun> {
  TcpRun(const TcpServerOptions& configuration, std::shared_ptr<CallbackStore> store)
      : options(configuration), callbacks(std::move(store)),
        active(std::make_shared<std::atomic<std::size_t>>(0U)) {}
  ~TcpRun();
  Status Initialize();
  Status CreateListener();
  Status CreateReactor(std::shared_ptr<TcpReactor>* out);
  void AcceptConnections();
  void PauseAccept();
  void ReadSignals();
  void RequestStop();
  void MainEntry();
  void FinishShutdown();
  void Wait();
  void JoinMain();
  bool Finished();

  const TcpServerOptions options;
  const std::shared_ptr<CallbackStore> callbacks;
  const std::shared_ptr<std::atomic<std::size_t>> active;
  std::shared_ptr<TcpReactor> main;
  std::vector<std::shared_ptr<TcpReactor>> workers;
  ScopedFd listener;
  ScopedFd signal_fd;
  ScopedFd spare_fd;                         // EMFILE 时暂借一个 fd 接收并拒绝排队客户端。
  std::uint16_t port = 0;                    // 发布运行实例后不再修改。
  std::size_t next_worker = 0;
  std::uint64_t backoff_timer = 0;
  bool accept_paused = false;                // 仅 MainReactor 访问。
  std::atomic<bool> stopping{false};
  // 队列任务以弱引用持有运行实例；显式追踪待派发 fd，异常退出也能全部关闭。
  std::mutex pending_mu;
  std::unordered_map<std::uint64_t, std::shared_ptr<ConnectionSocket>> pending;
  std::mutex finish_mu;
  std::condition_variable finish_cv;
  bool finished = false;
  std::mutex join_mu;                        // 多个外部 Stop 只能有一个执行 join。
  std::thread main_thread;
};

struct TcpServerState {
  explicit TcpServerState(const TcpServerOptions& configuration)
      : options(configuration), callbacks(std::make_shared<CallbackStore>()) {}
  Status Start();
  std::shared_ptr<TcpRun> Snapshot() const {
    std::lock_guard<std::mutex> lock(lifecycle_mu);
    return run;
  }
  // 友元入口在目标循环内创建连接，传输实现无需向协议层暴露构造细节。
  static void Adopt(const std::shared_ptr<TcpRun>& owner,
                    const std::shared_ptr<TcpReactor>& reactor,
                    std::uint64_t conn_id,
                    const std::shared_ptr<ConnectionSocket>& socket);

  const TcpServerOptions options;
  const std::shared_ptr<CallbackStore> callbacks;
  mutable std::mutex lifecycle_mu;           // 串行启动与运行实例发布，不跨 join 持有。
  std::shared_ptr<TcpRun> run;
};

}  // 命名空间 detail

// 发送缓冲、关闭状态及时间戳只在所属循环修改；dispatch_mu 只保护投递入口。
struct TcpConnection::Impl {
  std::uint64_t conn_id = 0;
  std::shared_ptr<ConnectionSocket> socket;
  std::shared_ptr<EventLoop> owner_loop;      // 外部保留连接时，循环对象不会悬空。
  std::weak_ptr<detail::TcpReactor> reactor;
  TcpServer::MessageCallback message_callback;
  TcpServer::CloseCallback close_callback;
  std::size_t max_output_bytes = 0;
  std::uint64_t idle_timeout_ms = 0;
  std::chrono::steady_clock::time_point last_activity = std::chrono::steady_clock::now();
  std::string output_buffer;
  std::size_t output_offset = 0;             // 避免每次部分发送都移动剩余字节。
  bool registered = false;
  bool shutting_down = false;
  bool closed = false;
  std::mutex dispatch_mu;
  bool accepts_tasks = true;                // 关闭后不再向已经退出的循环投递任务。
};

TcpConnection::TcpConnection(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
TcpConnection::~TcpConnection() = default;
std::uint64_t TcpConnection::id() const noexcept { return impl_->conn_id; }
int TcpConnection::fd() const noexcept {
  return impl_->socket->descriptor.load(std::memory_order_acquire);
}
EventLoop* TcpConnection::loop() const noexcept { return impl_->owner_loop.get(); }

void TcpConnection::Send(std::string_view data) {
  if (data.empty()) return;
  const auto self = shared_from_this();
  std::unique_lock<std::mutex> lock(impl_->dispatch_mu);
  if (!impl_->accepts_tasks) return;
  if (loop()->IsInLoopThread()) {
    lock.unlock();
    SendInLoop(data);
  } else {
    // 投递时拥有字节副本；弱引用避免 Loop 的待执行队列与连接形成引用环。
    const std::weak_ptr<TcpConnection> weak = self;
    loop()->QueueInLoop([weak, bytes = std::string(data)] {
      if (const auto conn = weak.lock()) conn->SendInLoop(bytes);
    });
  }
}

void TcpConnection::ShutdownAfterWrite() {
  const auto self = shared_from_this();
  std::unique_lock<std::mutex> lock(impl_->dispatch_mu);
  if (!impl_->accepts_tasks) return;
  if (loop()->IsInLoopThread()) {
    lock.unlock();
    ShutdownInLoop();
  } else {
    const std::weak_ptr<TcpConnection> weak = self;
    loop()->QueueInLoop([weak] {
      if (const auto conn = weak.lock()) conn->ShutdownInLoop();
    });
  }
}

void TcpConnection::ForceClose() {
  const auto self = shared_from_this();
  std::unique_lock<std::mutex> lock(impl_->dispatch_mu);
  if (!impl_->accepts_tasks) return;
  if (loop()->IsInLoopThread()) {
    lock.unlock();
    CloseInLoop();
  } else {
    const std::weak_ptr<TcpConnection> weak = self;
    loop()->QueueInLoop([weak] {
      if (const auto conn = weak.lock()) conn->CloseInLoop();
    });
  }
}

void TcpConnection::SendInLoop(std::string_view data) {
  if (impl_->closed || impl_->shutting_down || data.empty()) return;
  std::size_t sent = 0;
  if (impl_->output_buffer.empty()) {
    // MSG_NOSIGNAL 让通用 TCP 层本身也不依赖调用方忽略 SIGPIPE。
    ssize_t result = -1;
    do {
      result = ::send(fd(), data.data(),
          std::min(data.size(), static_cast<std::size_t>(std::numeric_limits<ssize_t>::max())),
          MSG_NOSIGNAL);
    } while (result < 0 && errno == EINTR);
    if (result > 0) {
      sent = static_cast<std::size_t>(result);
      Touch();
    } else if (result == 0 || (errno != EAGAIN && errno != EWOULDBLOCK)) {
      CloseInLoop();
      return;
    }
  }
  if (sent == data.size()) return;
  const std::size_t pending_bytes = impl_->output_buffer.size() - impl_->output_offset;
  const std::size_t remaining = data.size() - sent;
  // 使用减法检查上限，防止大小相加先发生无符号回绕。
  if (pending_bytes > impl_->max_output_bytes ||
      remaining > impl_->max_output_bytes - pending_bytes) {
    CloseInLoop();
    return;
  }
  if (impl_->output_offset != 0U) {
    impl_->output_buffer.erase(0U, impl_->output_offset);
    impl_->output_offset = 0;
  }
  impl_->output_buffer.append(data.data() + sent, remaining);
  UpdateInterest();
}

void TcpConnection::ShutdownInLoop() {
  if (impl_->closed) return;
  impl_->shutting_down = true;
  if (impl_->output_buffer.empty()) CloseInLoop();
  else UpdateInterest();                    // 保留 EPOLLOUT，取消后续 EPOLLIN。
}

void TcpConnection::CloseInLoop() {
  if (impl_->closed) return;
  impl_->closed = true;
  {
    std::lock_guard<std::mutex> lock(impl_->dispatch_mu);
    impl_->accepts_tasks = false;
  }
  // 先摘除内核监听和时间轮，再释放 fd，避免旧事件误用已被系统复用的编号。
  if (impl_->registered) {
    (void)loop()->RemoveFd(fd());
    impl_->registered = false;
  }
  const auto reactor = impl_->reactor.lock();
  if (reactor && reactor->wheel) (void)reactor->wheel->Remove(id());
  impl_->socket->Close();
  impl_->output_buffer.clear();
  impl_->output_offset = 0;
  if (reactor) reactor->connections.erase(id());
  try {
    if (impl_->close_callback) impl_->close_callback(id());
  } catch (...) {
    // 用户回调异常不能逃出线程入口；发出全服停机请求后继续回收资源。
    if (reactor) {
      if (const auto owner = reactor->run.lock()) owner->RequestStop();
    }
  }
}

void TcpConnection::HandleEvents(std::uint32_t events) {
  if (impl_->closed) return;
  try {
    if ((events & static_cast<std::uint32_t>(EPOLLERR)) != 0U) {
      CloseInLoop();
      return;
    }
    const std::uint32_t readable = kReadEvents | static_cast<std::uint32_t>(EPOLLHUP);
    if ((events & readable) != 0U && !impl_->shutting_down) HandleRead();
    if (!impl_->closed && (events & static_cast<std::uint32_t>(EPOLLOUT)) != 0U) {
      HandleWrite();
    }
  } catch (...) {
    CloseInLoop();
    if (const auto reactor = impl_->reactor.lock()) {
      if (const auto owner = reactor->run.lock()) owner->RequestStop();
    }
  }
}

void TcpConnection::HandleRead() {
  std::array<char, 64U * 1024U> bytes{};
  while (!impl_->closed && !impl_->shutting_down) {
    const ssize_t result = ::recv(fd(), bytes.data(), bytes.size(), 0);
    if (result > 0) {
      Touch();
      if (impl_->message_callback) {
        impl_->message_callback(shared_from_this(),
            std::string_view(bytes.data(), static_cast<std::size_t>(result)));
      }
    } else if (result == 0) {
      // 对端关闭写方向时仍应发完此前已经生成的回复。
      ShutdownInLoop();
      return;
    } else if (errno == EINTR) {
      continue;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return;
    } else {
      CloseInLoop();
      return;
    }
  }
}

void TcpConnection::HandleWrite() {
  while (impl_->output_offset < impl_->output_buffer.size()) {
    const std::size_t remaining = impl_->output_buffer.size() - impl_->output_offset;
    const ssize_t result = ::send(fd(), impl_->output_buffer.data() + impl_->output_offset,
        std::min(remaining, static_cast<std::size_t>(std::numeric_limits<ssize_t>::max())),
        MSG_NOSIGNAL);
    if (result > 0) {
      impl_->output_offset += static_cast<std::size_t>(result);
      Touch();
    } else if (result < 0 && errno == EINTR) {
      continue;
    } else if (result < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      return;
    } else {
      CloseInLoop();
      return;
    }
  }
  impl_->output_buffer.clear();
  impl_->output_offset = 0;
  if (impl_->shutting_down) CloseInLoop();
  else UpdateInterest();                    // 已发空时取消 EPOLLOUT，避免空转。
}

void TcpConnection::UpdateInterest() {
  if (impl_->closed) return;
  std::uint32_t events = impl_->shutting_down ? 0U : kReadEvents;
  if (!impl_->output_buffer.empty()) events |= static_cast<std::uint32_t>(EPOLLOUT);
  if (!loop()->UpdateFd(fd(), events).ok()) CloseInLoop();
}

void TcpConnection::Touch() {
  if (impl_->idle_timeout_ms == 0U) return;
  impl_->last_activity = std::chrono::steady_clock::now();
  if (const auto reactor = impl_->reactor.lock()) {
    if (reactor->wheel) (void)reactor->wheel->Touch(id());
  }
}

bool TcpConnection::ArmTimeout() {
  const auto reactor = impl_->reactor.lock();
  if (!reactor || !reactor->wheel) return true;
  const std::weak_ptr<TcpConnection> weak = shared_from_this();
  return reactor->wheel->Add(id(), [weak] {
    if (const auto conn = weak.lock()) conn->HandleTimeout();
  });
}

void TcpConnection::HandleTimeout() {
  if (impl_->closed) return;
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - impl_->last_activity).count();
  // timerfd 会补发积压的 Tick；结合真实单调时间复核，避免新活动被补发滴答误踢。
  if (elapsed >= 0 && static_cast<std::uint64_t>(elapsed) >= impl_->idle_timeout_ms) {
    CloseInLoop();
  } else if (!ArmTimeout()) {
    CloseInLoop();
  }
}

namespace detail {

void TcpReactor::CloseConnections() {
  while (!connections.empty()) {
    const auto conn = connections.begin()->second;  // 关闭会从表中删除，先固定生命周期。
    conn->CloseInLoop();
  }
}

void TcpReactor::WorkerEntry(const std::shared_ptr<TcpRun>& owner) {
  current_tcp_run = owner.get();
  try {
    loop->Loop();
  } catch (...) {
    owner->RequestStop();
  }
  CloseConnections();
  current_tcp_run = nullptr;
}

TcpRun::~TcpRun() {
  // 外部 Stop 已 join；若最后一份引用恰在主线程返回时释放，只分离已完成的自身。
  if (main_thread.joinable()) {
    if (main_thread.get_id() == std::this_thread::get_id()) main_thread.detach();
    else main_thread.join();
  }
}

Status TcpRun::CreateListener() {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_NUMERICSERV;
  addrinfo* addresses = nullptr;
  const std::string service = std::to_string(options.port);
  const int lookup = ::getaddrinfo(options.host.c_str(), service.c_str(), &hints, &addresses);
  if (lookup != 0) return Status::IOError("getaddrinfo", ::gai_strerror(lookup));
  const std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> guard(addresses, &::freeaddrinfo);
  Status last_error = Status::IOError("no usable listen address");
  for (const addrinfo* address = addresses; address != nullptr; address = address->ai_next) {
    ScopedFd candidate(::socket(address->ai_family,
        SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, address->ai_protocol));
    if (candidate.Get() < 0) { last_error = SocketError("socket", errno); continue; }
    const int enabled = 1;
    if (::setsockopt(candidate.Get(), SOL_SOCKET, SO_REUSEADDR,
                     &enabled, static_cast<socklen_t>(sizeof(enabled))) < 0) {
      last_error = SocketError("setsockopt SO_REUSEADDR", errno);
      continue;
    }
    if (::bind(candidate.Get(), address->ai_addr, address->ai_addrlen) < 0) {
      last_error = SocketError("bind", errno);
      continue;
    }
    if (::listen(candidate.Get(), SOMAXCONN) < 0) {
      last_error = SocketError("listen", errno);
      continue;
    }
    sockaddr_storage bound{};
    socklen_t length = static_cast<socklen_t>(sizeof(bound));
    if (::getsockname(candidate.Get(), reinterpret_cast<sockaddr*>(&bound), &length) < 0) {
      last_error = SocketError("getsockname", errno);
      continue;
    }
    if (bound.ss_family == AF_INET) {
      port = ntohs(reinterpret_cast<const sockaddr_in*>(&bound)->sin_port);
    } else if (bound.ss_family == AF_INET6) {
      port = ntohs(reinterpret_cast<const sockaddr_in6*>(&bound)->sin6_port);
    } else {
      continue;
    }
    listener.Reset(candidate.Release());
    return Status::OK();
  }
  return last_error;
}

Status TcpRun::CreateReactor(std::shared_ptr<TcpReactor>* out) {
  auto reactor = std::make_shared<TcpReactor>();
  std::unique_ptr<EventLoop> event_loop;
  Status status = EventLoop::Create(&event_loop);
  if (!status.ok()) return status;
  reactor->loop = std::shared_ptr<EventLoop>(std::move(event_loop));
  reactor->run = shared_from_this();
  if (options.idle_timeout_ms != 0U) {
    const std::uint64_t ticks = options.idle_timeout_ms / options.wheel_tick_ms +
        (options.idle_timeout_ms % options.wheel_tick_ms == 0U ? 0U : 1U);
    if (ticks >= std::numeric_limits<std::size_t>::max()) {
      return Status::InvalidArgument("idle timeout requires too many timing wheel buckets");
    }
    // 多留一个桶，消除注册时距离下个滴答不足一整周期导致的提前到期。
    reactor->wheel = std::make_unique<TimingWheel>(static_cast<std::size_t>(ticks) + 1U);
    const std::weak_ptr<TcpReactor> weak = reactor;
    status = reactor->loop->AddPeriodicTimer(options.wheel_tick_ms, [weak] {
      if (const auto owner = weak.lock()) (void)owner->wheel->Tick();
    });
    if (!status.ok()) return status;
  }
  *out = std::move(reactor);
  return Status::OK();
}

Status TcpRun::Initialize() {
  if (options.host.empty()) return Status::InvalidArgument("listen host must not be empty");
  if (options.idle_timeout_ms != 0U && options.wheel_tick_ms == 0U) {
    return Status::InvalidArgument("wheel_tick_ms must be positive when idle timeout is enabled");
  }
  Status status = CreateListener();
  if (!status.ok()) return status;
  status = CreateReactor(&main);
  if (!status.ok()) return status;
  workers.reserve(options.io_threads);
  for (std::size_t index = 0; index < options.io_threads; ++index) {
    std::shared_ptr<TcpReactor> reactor;
    status = CreateReactor(&reactor);
    if (!status.ok()) return status;
    workers.push_back(std::move(reactor));
  }
  // 保留 fd 不用于业务 IO；启动时打不开也直接返回错误，不留下半启动服务。
  spare_fd.Reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
  if (spare_fd.Get() < 0) return SocketError("open spare fd", errno);
  const std::weak_ptr<TcpRun> weak = shared_from_this();
  status = main->loop->AddFd(listener.Get(), static_cast<std::uint32_t>(EPOLLIN),
      [weak](std::uint32_t) {
        if (const auto owner = weak.lock()) owner->AcceptConnections();
      });
  if (!status.ok()) return status;
  if (options.enable_signalfd) {
    sigset_t signals{};
    (void)::sigemptyset(&signals);
    (void)::sigaddset(&signals, SIGINT);
    (void)::sigaddset(&signals, SIGTERM);
    // 独立 main 更早在创建引擎线程前屏蔽；此处保证之后创建的 Reactor 继承屏蔽。
    // 库调用者开启该选项时，同样须在创建其他业务线程前屏蔽这两个进程信号。
    const int mask_error = ::pthread_sigmask(SIG_BLOCK, &signals, nullptr);
    if (mask_error != 0) return SocketError("pthread_sigmask", mask_error);
    signal_fd.Reset(::signalfd(-1, &signals, SFD_NONBLOCK | SFD_CLOEXEC));
    if (signal_fd.Get() < 0) return SocketError("signalfd", errno);
    status = main->loop->AddFd(signal_fd.Get(), static_cast<std::uint32_t>(EPOLLIN),
        [weak](std::uint32_t) {
          if (const auto owner = weak.lock()) owner->ReadSignals();
        });
    if (!status.ok()) return status;
  }
  return Status::OK();
}

void TcpRun::AcceptConnections() {
  if (accept_paused) return;
  while (!stopping.load(std::memory_order_acquire)) {
    ScopedFd accepted(::accept4(listener.Get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
    if (accepted.Get() < 0) {
      const int error = errno;
      if (error == EINTR || error == ECONNABORTED || error == EPROTO ||
          error == ENETDOWN || error == ENOPROTOOPT || error == EHOSTDOWN ||
          error == ENONET || error == EHOSTUNREACH || error == EOPNOTSUPP ||
          error == ENETUNREACH) continue;
      if (error == EMFILE || error == ENFILE) PauseAccept();
      else if (error != EAGAIN && error != EWOULDBLOCK) RequestStop();
      return;
    }
    if (active->load(std::memory_order_relaxed) >= options.max_connections) continue;
    const int enabled = 1;
    if (::setsockopt(accepted.Get(), IPPROTO_TCP, TCP_NODELAY,
                     &enabled, static_cast<socklen_t>(sizeof(enabled))) < 0) continue;
    std::uint64_t conn_id = callbacks->next_id.load(std::memory_order_relaxed);
    for (;;) {
      if (conn_id == 0U) { RequestStop(); return; }
      const std::uint64_t successor = conn_id == std::numeric_limits<std::uint64_t>::max()
          ? 0U : conn_id + 1U;
      if (callbacks->next_id.compare_exchange_weak(conn_id, successor,
                                                  std::memory_order_relaxed)) break;
    }
    auto socket = std::make_shared<ConnectionSocket>(accepted.Get(), active);
    (void)accepted.Release();
    {
      std::lock_guard<std::mutex> lock(pending_mu);
      pending.emplace(conn_id, socket);
    }
    std::shared_ptr<TcpReactor> target = main;
    if (!workers.empty()) {
      target = workers[next_worker];
      next_worker = (next_worker + 1U) % workers.size();
    }
    const std::weak_ptr<TcpRun> weak = shared_from_this();
    const std::weak_ptr<TcpReactor> weak_target = target;
    target->loop->QueueInLoop([weak, weak_target, conn_id, socket] {
      const auto owner = weak.lock();
      const auto reactor = weak_target.lock();
      if (owner && reactor) TcpServerState::Adopt(owner, reactor, conn_id, socket);
      else socket->Close();
    });
  }
}

void TcpRun::PauseAccept() {
  // 借出预留 fd 后拒绝一个排队连接；即使系统级 ENFILE 仍无法接入，也按时退避。
  spare_fd.Reset();
  const int refused = ::accept4(listener.Get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
  if (refused >= 0) (void)::close(refused);
  spare_fd.Reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
  if (!main->loop->UpdateFd(listener.Get(), 0U).ok()) { RequestStop(); return; }
  accept_paused = true;
  const std::weak_ptr<TcpRun> weak = shared_from_this();
  const Status status = main->loop->AddPeriodicTimer(
      std::max<std::uint64_t>(1U, options.emfile_backoff_ms), [weak] {
        if (const auto owner = weak.lock()) {
          // 通过删除自身，把已有周期 timerfd 接口用作一次性退避定时器。
          const std::uint64_t timer = owner->backoff_timer;
          owner->backoff_timer = 0;
          (void)owner->main->loop->RemoveTimer(timer);
          if (!owner->stopping.load(std::memory_order_acquire)) {
            if (owner->spare_fd.Get() < 0) {
              owner->spare_fd.Reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
            }
            if (owner->main->loop->UpdateFd(owner->listener.Get(),
                  static_cast<std::uint32_t>(EPOLLIN)).ok()) owner->accept_paused = false;
            else owner->RequestStop();
          }
        }
      }, &backoff_timer);
  if (!status.ok()) RequestStop();
}

void TcpRun::ReadSignals() {
  for (;;) {
    signalfd_siginfo signal_info{};
    const ssize_t bytes = ::read(signal_fd.Get(), &signal_info, sizeof(signal_info));
    if (bytes == static_cast<ssize_t>(sizeof(signal_info))) {
      if (signal_info.ssi_signo == static_cast<std::uint32_t>(SIGINT) ||
          signal_info.ssi_signo == static_cast<std::uint32_t>(SIGTERM)) RequestStop();
    } else if (bytes < 0 && errno == EINTR) {
      continue;
    } else {
      if (bytes < 0 && errno != EAGAIN && errno != EWOULDBLOCK) RequestStop();
      return;
    }
  }
}

void TcpRun::RequestStop() {
  stopping.store(true, std::memory_order_release);
  if (main) main->loop->Quit();
}

void TcpRun::MainEntry() {
  current_tcp_run = this;
  try {
    main->loop->Loop();
  } catch (...) {
    RequestStop();
  }
  FinishShutdown();
  current_tcp_run = nullptr;
}

void TcpRun::FinishShutdown() {
  stopping.store(true, std::memory_order_release);
  // 主循环已经返回，后续不会再接收或派发 fd；这时才允许 IO 循环结束。
  for (const auto& worker : workers) worker->loop->Quit();
  for (const auto& worker : workers) {
    if (worker->thread.joinable()) worker->thread.join();
  }
  if (main) {
    main->CloseConnections();
    if (backoff_timer != 0U) {
      (void)main->loop->RemoveTimer(backoff_timer);
      backoff_timer = 0;
    }
    if (listener.Get() >= 0) (void)main->loop->RemoveFd(listener.Get());
    if (signal_fd.Get() >= 0) (void)main->loop->RemoveFd(signal_fd.Get());
  }
  {
    // 某个循环异常提前退出时，残留队列中的接入任务可能未执行，仍须回收其 fd。
    std::lock_guard<std::mutex> lock(pending_mu);
    for (const auto& entry : pending) entry.second->Close();
    pending.clear();
  }
  listener.Reset();
  signal_fd.Reset();
  spare_fd.Reset();
  {
    std::lock_guard<std::mutex> lock(finish_mu);
    finished = true;
  }
  finish_cv.notify_all();
}

void TcpRun::Wait() {
  std::unique_lock<std::mutex> lock(finish_mu);
  finish_cv.wait(lock, [this] { return finished; });
}

bool TcpRun::Finished() {
  std::lock_guard<std::mutex> lock(finish_mu);
  return finished;
}

void TcpRun::JoinMain() {
  std::lock_guard<std::mutex> lock(join_mu);
  if (main_thread.joinable()) main_thread.join();
}

Status TcpServerState::Start() {
  std::lock_guard<std::mutex> lock(lifecycle_mu);
  if (run) {
    if (!run->Finished()) return Status::Busy("TCP server is already running or stopping");
    run->JoinMain();
  }
  std::shared_ptr<TcpRun> candidate;
  try {
    candidate = std::make_shared<TcpRun>(options, callbacks);
    const Status status = candidate->Initialize();
    if (!status.ok()) return status;
    // 全部资源配置完成再创建线程；主线程最后启动，IO 线程早已可接受排队任务。
    for (const auto& worker : candidate->workers) {
      worker->thread = std::thread([owner = candidate, worker] { worker->WorkerEntry(owner); });
    }
    candidate->main_thread = std::thread([owner = candidate] { owner->MainEntry(); });
    run = candidate;
    return Status::OK();
  } catch (const std::exception& error) {
    if (candidate) {
      candidate->RequestStop();
      // 创建主线程失败时，由启动线程承担同样的停机与 join 责任。
      candidate->FinishShutdown();
    }
    return Status::IOError("start TCP server", error.what());
  }
}

void TcpServerState::Adopt(const std::shared_ptr<TcpRun>& owner,
                          const std::shared_ptr<TcpReactor>& reactor,
                          std::uint64_t conn_id,
                          const std::shared_ptr<ConnectionSocket>& socket) {
  {
    std::lock_guard<std::mutex> lock(owner->pending_mu);
    owner->pending.erase(conn_id);
  }
  if (owner->stopping.load(std::memory_order_acquire)) { socket->Close(); return; }
  std::shared_ptr<TcpConnection> conn;
  try {
    CallbackSet callbacks_snapshot;
    {
      std::lock_guard<std::mutex> lock(owner->callbacks->mu);
      callbacks_snapshot = owner->callbacks->callbacks;
    }
    auto impl = std::make_unique<TcpConnection::Impl>();
    impl->conn_id = conn_id;
    impl->socket = socket;
    impl->owner_loop = reactor->loop;
    impl->reactor = reactor;
    impl->message_callback = std::move(callbacks_snapshot.message);
    impl->close_callback = std::move(callbacks_snapshot.close);
    impl->max_output_bytes = owner->options.max_output_buffer_bytes;
    impl->idle_timeout_ms = owner->options.idle_timeout_ms;
    conn = std::shared_ptr<TcpConnection>(new TcpConnection(std::move(impl)));
    reactor->connections.emplace(conn_id, conn);
    const std::weak_ptr<TcpConnection> weak = conn;
    const Status status = reactor->loop->AddFd(conn->fd(), kReadEvents,
        [weak](std::uint32_t events) {
          if (const auto connection = weak.lock()) connection->HandleEvents(events);
        });
    if (!status.ok()) { conn->CloseInLoop(); return; }
    conn->impl_->registered = true;
    if (!conn->ArmTimeout()) { conn->CloseInLoop(); return; }
    if (callbacks_snapshot.connection) callbacks_snapshot.connection(conn);
  } catch (...) {
    if (conn) conn->CloseInLoop();
    else socket->Close();
    owner->RequestStop();
  }
}

}  // 命名空间 detail

TcpServer::TcpServer(const TcpServerOptions& options)
    : state_(std::make_shared<detail::TcpServerState>(options)) {}
TcpServer::~TcpServer() { Stop(); }

void TcpServer::SetConnectionCallback(ConnectionCallback cb) {
  std::lock_guard<std::mutex> lock(state_->callbacks->mu);
  state_->callbacks->callbacks.connection = std::move(cb);
}
void TcpServer::SetMessageCallback(MessageCallback cb) {
  std::lock_guard<std::mutex> lock(state_->callbacks->mu);
  state_->callbacks->callbacks.message = std::move(cb);
}
void TcpServer::SetCloseCallback(CloseCallback cb) {
  std::lock_guard<std::mutex> lock(state_->callbacks->mu);
  state_->callbacks->callbacks.close = std::move(cb);
}
Status TcpServer::Start() { return state_->Start(); }

void TcpServer::Stop() {
  const auto run = state_->Snapshot();
  if (!run) return;
  run->RequestStop();
  if (detail::current_tcp_run == run.get()) return;
  run->Wait();
  run->JoinMain();
}

void TcpServer::WaitForShutdown() {
  const auto run = state_->Snapshot();
  if (!run || detail::current_tcp_run == run.get()) return;
  run->Wait();
  run->JoinMain();
}

std::uint16_t TcpServer::ListenPort() const noexcept {
  const auto run = state_->Snapshot();
  return run ? run->port : 0;
}
std::size_t TcpServer::ActiveConnections() const noexcept {
  const auto run = state_->Snapshot();
  return run ? run->active->load(std::memory_order_relaxed) : 0U;
}

}  // 命名空间 nexuskv
