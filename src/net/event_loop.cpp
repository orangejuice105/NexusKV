// 内核只保存 fd；用户回调执行前先构造整批共享通道快照，隔离删除和 fd 复用。
#include "nexuskv/net/event_loop.h"

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/timerfd.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstddef>
#include <limits>
#include <system_error>
#include <utility>

namespace nexuskv {
namespace {

// 只约束正在运行的 Loop，允许在其他线程创建对象后交给目标线程启动。
thread_local EventLoop* current_loop = nullptr;

// 临时持有 timerfd，保证系统调用失败或容器分配抛异常时也不会泄漏。
class ScopedFd {
 public:
  explicit ScopedFd(int fd) noexcept : fd_(fd) {}
  ~ScopedFd() { if (fd_ >= 0) ::close(fd_); }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  ScopedFd(ScopedFd&&) = delete;
  ScopedFd& operator=(ScopedFd&&) = delete;
  int Get() const noexcept { return fd_; }
  void Release() noexcept { fd_ = -1; }

 private:
  int fd_;
};

Status SystemError(const char* operation, int error) {
  return Status::IOError(operation,
                         std::error_code(error, std::generic_category()).message());
}

}  // 匿名命名空间

struct EventLoop::Channel {
  int fd;
  std::uint32_t events;
  EventCallback callback;
  bool internal;  // 内部 fd 只允许由循环或定时器接口管理。
  bool alive = true;
};

Status EventLoop::Create(std::unique_ptr<EventLoop>* out) {
  if (out == nullptr) return Status::InvalidArgument("event loop output is null");
  std::unique_ptr<EventLoop> loop(new EventLoop());
  loop->epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
  if (loop->epoll_fd_ < 0) return SystemError("epoll_create1", errno);
  loop->wakeup_fd_ = ::eventfd(0U, EFD_NONBLOCK | EFD_CLOEXEC);
  if (loop->wakeup_fd_ < 0) return SystemError("eventfd", errno);
  EventLoop* const owner = loop.get();
  const Status status = loop->AddChannel(loop->wakeup_fd_, EPOLLIN,
      [owner](std::uint32_t) { owner->HandleWakeup(); }, true);
  if (!status.ok()) return status;
  *out = std::move(loop);
  return Status::OK();
}

EventLoop::~EventLoop() {
  // Linux 的 close 即使报告 EINTR 也不能盲目重试，否则可能误关已复用的 fd。
  for (const auto& timer : timer_fds_) ::close(timer.second);
  if (wakeup_fd_ >= 0) ::close(wakeup_fd_);
  if (epoll_fd_ >= 0) ::close(epoll_fd_);
}

Status EventLoop::CheckLoopThread() const {
  if (looping_.load(std::memory_order_acquire) && !IsInLoopThread()) {
    return Status::InvalidArgument("fd operations must run in the loop thread");
  }
  return Status::OK();
}

Status EventLoop::AddChannel(int fd, std::uint32_t events, EventCallback cb,
                            bool internal) {
  const Status thread_status = CheckLoopThread();
  if (!thread_status.ok()) return thread_status;
  if (fd < 0 || !cb) return Status::InvalidArgument("invalid fd or empty callback");
  if (channels_.find(fd) != channels_.end()) {
    return Status::InvalidArgument("fd is already registered");
  }
  auto channel = std::make_shared<Channel>(Channel{fd, events, std::move(cb), internal});
  // 先分配哈希节点再注册内核，避免分配失败后遗留没有用户态记录的监听项。
  channels_.emplace(fd, channel);
  epoll_event registration{};
  registration.events = events;
  registration.data.fd = fd;
  if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &registration) < 0) {
    const int error = errno;
    channels_.erase(fd);
    return SystemError("epoll_ctl ADD", error);
  }
  return Status::OK();
}

Status EventLoop::AddFd(int fd, std::uint32_t events, EventCallback cb) {
  return AddChannel(fd, events, std::move(cb), false);
}

Status EventLoop::UpdateFd(int fd, std::uint32_t events) {
  const Status thread_status = CheckLoopThread();
  if (!thread_status.ok()) return thread_status;
  const auto found = channels_.find(fd);
  if (fd < 0 || found == channels_.end() || found->second->internal) {
    return Status::InvalidArgument("fd is not a registered business fd");
  }
  epoll_event registration{};
  registration.events = events;
  registration.data.fd = fd;
  if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &registration) < 0) {
    return SystemError("epoll_ctl MOD", errno);
  }
  found->second->events = events;
  return Status::OK();
}

Status EventLoop::RemoveChannel(int fd) {
  const auto found = channels_.find(fd);
  if (found == channels_.end()) return Status::OK();
  found->second->alive = false;
  channels_.erase(found);
  if (::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr) < 0) {
    const int error = errno;
    // 业务侧先 close 会让内核自动摘除监听，重复摘除仍按成功处理。
    if (error != ENOENT && error != EBADF) return SystemError("epoll_ctl DEL", error);
  }
  return Status::OK();
}

Status EventLoop::RemoveFd(int fd) {
  const Status thread_status = CheckLoopThread();
  if (!thread_status.ok()) return thread_status;
  const auto found = channels_.find(fd);
  if (found == channels_.end()) return Status::OK();
  if (found->second->internal) return Status::InvalidArgument("fd is internal");
  return RemoveChannel(fd);
}

Status EventLoop::AddPeriodicTimer(std::uint64_t interval_ms, Functor cb,
                                   std::uint64_t* timer_id) {
  const Status thread_status = CheckLoopThread();
  if (!thread_status.ok()) return thread_status;
  if (interval_ms == 0U || !cb) {
    return Status::InvalidArgument("timer interval must be positive and callback must be set");
  }
  const std::uint64_t seconds = interval_ms / 1000U;
  if (seconds > static_cast<std::uint64_t>(std::numeric_limits<time_t>::max())) {
    return Status::InvalidArgument("timer interval exceeds time_t range");
  }
  if (next_timer_id_ == 0U) return Status::IOError("timer id space exhausted");
  ScopedFd timer(::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC));
  if (timer.Get() < 0) return SystemError("timerfd_create", errno);
  itimerspec specification{};
  specification.it_interval.tv_sec = static_cast<time_t>(seconds);
  specification.it_interval.tv_nsec = static_cast<long>((interval_ms % 1000U) * 1000000U);
  specification.it_value = specification.it_interval;
  if (::timerfd_settime(timer.Get(), 0, &specification, nullptr) < 0) {
    return SystemError("timerfd_settime", errno);
  }
  const std::uint64_t id = next_timer_id_++;
  timer_fds_.emplace(id, timer.Get());
  try {
    const Status status = AddChannel(timer.Get(), EPOLLIN,
        [this, id, callback = std::move(cb)](std::uint32_t) {
          HandleTimer(id, callback);
        }, true);
    if (!status.ok()) {
      timer_fds_.erase(id);
      return status;
    }
  } catch (...) {
    timer_fds_.erase(id);
    throw;
  }
  timer.Release();
  if (timer_id != nullptr) *timer_id = id;
  return Status::OK();
}

Status EventLoop::RemoveTimer(std::uint64_t timer_id) {
  const Status thread_status = CheckLoopThread();
  if (!thread_status.ok()) return thread_status;
  const auto found = timer_fds_.find(timer_id);
  if (found == timer_fds_.end()) return Status::OK();
  ScopedFd timer(found->second);
  timer_fds_.erase(found);
  return RemoveChannel(timer.Get());
}

void EventLoop::HandleTimer(std::uint64_t timer_id, const Functor& cb) {
  const auto timer = timer_fds_.find(timer_id);
  if (timer == timer_fds_.end()) return;
  const auto found = channels_.find(timer->second);
  if (found == channels_.end()) return;
  const std::shared_ptr<Channel> channel = found->second;
  std::vector<std::uint64_t> counts;
  for (;;) {
    std::uint64_t count = 0U;
    const ssize_t bytes = ::read(channel->fd, &count, sizeof(count));
    if (bytes == static_cast<ssize_t>(sizeof(count))) {
      counts.push_back(count);
    } else if (bytes < 0 && errno == EINTR) {
      continue;
    } else {
      break;  // 非阻塞读取遇到 EAGAIN 即已读尽，没有忙等。
    }
  }
  // 先读尽再回调，删除定时器后不再接触可能已经关闭并复用的 fd。
  for (const std::uint64_t count : counts) {
    for (std::uint64_t index = 0U; index < count; ++index) {
      if (!channel->alive) return;
      cb();
    }
  }
}

bool EventLoop::IsInLoopThread() const noexcept {
  std::lock_guard<std::mutex> lock(owner_mu_);
  return looping_.load(std::memory_order_acquire) &&
         loop_thread_id_ == std::this_thread::get_id();
}

void EventLoop::RunInLoop(Functor fn) {
  if (!fn) return;
  if (IsInLoopThread()) fn();
  else QueueInLoop(std::move(fn));
}

void EventLoop::QueueInLoop(Functor fn) {
  if (!fn) return;
  {
    std::lock_guard<std::mutex> lock(pending_mu_);
    pending_functors_.push_back(std::move(fn));
  }
  // 正在执行局部任务批次时再入队，必须唤醒下一轮，不能依赖新的业务事件。
  if (!IsInLoopThread() || calling_pending_.load(std::memory_order_acquire)) Wakeup();
}

void EventLoop::Wakeup() {
  const std::uint64_t value = 1U;
  while (::write(wakeup_fd_, &value, sizeof(value)) < 0) {
    if (errno != EINTR) return;  // EAGAIN 表示计数器已有唤醒，不会丢失通知。
  }
}

void EventLoop::HandleWakeup() {
  std::uint64_t value = 0U;
  for (;;) {
    const ssize_t bytes = ::read(wakeup_fd_, &value, sizeof(value));
    if (bytes == static_cast<ssize_t>(sizeof(value))) continue;
    if (bytes < 0 && errno == EINTR) continue;
    return;
  }
}

void EventLoop::DoPendingFunctors() {
  std::vector<Functor> pending;
  {
    std::lock_guard<std::mutex> lock(pending_mu_);
    pending.swap(pending_functors_);
  }
  calling_pending_.store(true, std::memory_order_release);
  try {
    for (auto& fn : pending) fn();
  } catch (...) {
    calling_pending_.store(false, std::memory_order_release);
    throw;
  }
  calling_pending_.store(false, std::memory_order_release);
}

void EventLoop::Loop() {
  {
    std::lock_guard<std::mutex> lock(owner_mu_);
    if (looping_.load(std::memory_order_acquire) || current_loop != nullptr) return;
    loop_thread_id_ = std::this_thread::get_id();
    looping_.store(true, std::memory_order_release);
    current_loop = this;
  }
  const auto reset_owner = [this] {
    std::lock_guard<std::mutex> lock(owner_mu_);
    loop_thread_id_ = std::thread::id{};
    looping_.store(false, std::memory_order_release);
    current_loop = nullptr;
  };
  try {
    std::array<epoll_event, 64U> ready{};
    std::vector<std::pair<std::shared_ptr<Channel>, std::uint32_t>> active;
    active.reserve(ready.size());
    // 不重置 quit_，因此启动前 Quit 会跳过 epoll_wait，直接排空任务退出。
    while (!quit_.load(std::memory_order_acquire)) {
      const int count = ::epoll_wait(epoll_fd_, ready.data(),
                                     static_cast<int>(ready.size()), -1);
      if (count < 0 && errno != EINTR) {
        throw std::system_error(errno, std::generic_category(), "epoll_wait");
      }
      active.clear();
      for (int index = 0; index < count; ++index) {
        const epoll_event& event = ready[static_cast<std::size_t>(index)];
        // epoll_event 在 Linux 上采用紧凑布局，先按值取出，避免绑定未对齐引用。
        const int fd = event.data.fd;
        const std::uint32_t events = event.events;
        const auto found = channels_.find(fd);
        if (found != channels_.end()) {
          active.emplace_back(found->second, events);
        }
      }
      // 不能一边查表一边执行：前一个回调可能删除后一个就绪通道并复用 fd。
      for (const auto& event : active) {
        if (event.first->alive) event.first->callback(event.second);
      }
      DoPendingFunctors();  // 不持有 pending_mu_ 执行，允许同步或嵌套投递。
    }
    // 最后一批回调还可能嵌套入队，逐批排空，避免 Quit 留下已接受的任务。
    for (;;) {
      DoPendingFunctors();
      std::lock_guard<std::mutex> lock(pending_mu_);
      if (pending_functors_.empty()) break;
    }
  } catch (...) {
    reset_owner();  // 用户回调抛异常时也要恢复线程归属，异常交给 Loop 调用方。
    throw;
  }
  reset_owner();
}

void EventLoop::Quit() {
  quit_.store(true, std::memory_order_release);
  Wakeup();
}

}  // 命名空间 nexuskv
