// Linux 事件循环：epoll 分发就绪事件，eventfd 唤醒，timerfd 提供周期时钟。
#ifndef NEXUSKV_NET_EVENT_LOOP_H_
#define NEXUSKV_NET_EVENT_LOOP_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "nexuskv/common/status.h"

namespace nexuskv {

// 沿用 Muduo 的每线程一个运行中循环模型；同一循环不能并发或递归运行。
// fd 和定时器接口在启动前串行配置，运行期间仅由循环线程调用。
// 外部线程通过 RunInLoop、QueueInLoop、Quit 和 IsInLoopThread 与循环交互。
// 析构前必须等待 Loop 返回并停止外部调用；业务 fd 的所有权始终属于调用方。
class EventLoop {
 public:
  using EventCallback = std::function<void(std::uint32_t events)>;
  using Functor = std::function<void()>;

  // 成功才改写 out；系统调用失败返回 IOError，并回收已创建的内部 fd。
  static Status Create(std::unique_ptr<EventLoop>* out);
  ~EventLoop();
  EventLoop(const EventLoop&) = delete;
  EventLoop& operator=(const EventLoop&) = delete;
  EventLoop(EventLoop&&) = delete;
  EventLoop& operator=(EventLoop&&) = delete;

  // 回调不能为空，fd 不得重复；事件掩码由 epoll_ctl 校验，允许零掩码。
  Status AddFd(int fd, std::uint32_t events, EventCallback cb);
  Status UpdateFd(int fd, std::uint32_t events);
  // 允许在回调内删除自身或同批其他 fd；未注册时返回 OK，不关闭业务 fd。
  Status RemoveFd(int fd);
  // 按累计到期次数补发回调；回调删除自身定时器后立即停止补发。
  Status AddPeriodicTimer(std::uint64_t interval_ms, Functor cb,
                          std::uint64_t* timer_id = nullptr);
  Status RemoveTimer(std::uint64_t timer_id);

  // Loop 启动前尚无所属线程，此时 RunInLoop 也先入队等待 Loop 执行。
  void RunInLoop(Functor fn);
  void QueueInLoop(Functor fn);
  // Quit 是粘性的：启动前调用也有效；退出时排空已经入队及其嵌套任务。
  void Loop();
  void Quit();
  bool IsInLoopThread() const noexcept;

 private:
  struct Channel;
  EventLoop() = default;
  Status CheckLoopThread() const;
  Status AddChannel(int fd, std::uint32_t events, EventCallback cb, bool internal);
  Status RemoveChannel(int fd);
  void Wakeup();
  void HandleWakeup();
  void HandleTimer(std::uint64_t timer_id, const Functor& cb);
  void DoPendingFunctors();

  int epoll_fd_ = -1;
  int wakeup_fd_ = -1;
  // 通道状态只由循环线程修改；分发批次额外持有 shared_ptr 延长回调寿命。
  std::unordered_map<int, std::shared_ptr<Channel>> channels_;
  std::unordered_map<std::uint64_t, int> timer_fds_;
  std::uint64_t next_timer_id_ = 1U;  // 零为耗尽标记，不复用旧定时器编号。
  std::atomic<bool> quit_{false};
  std::atomic<bool> looping_{false};
  std::atomic<bool> calling_pending_{false};
  // 线程编号不是原子对象，每一次读写都由此锁保护，包括入口和出口。
  mutable std::mutex owner_mu_;
  std::thread::id loop_thread_id_;
  std::mutex pending_mu_;
  std::vector<Functor> pending_functors_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_NET_EVENT_LOOP_H_
