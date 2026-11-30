// 提供固定工作线程和有界等待队列，供后台刷盘、合并等任务复用。
// TrySubmit 立即报告背压，SubmitBlocking/Enqueue 则等待队列空位。
#ifndef NEXUSKV_COMMON_BOUNDED_THREAD_POOL_H_
#define NEXUSKV_COMMON_BOUNDED_THREAD_POOL_H_

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "nexuskv/common/status.h"

namespace nexuskv {

class BoundedThreadPool {
 public:
  // 两个容量都必须为正；启动部分线程后失败时，也会先回收线程再重抛。
  BoundedThreadPool(std::size_t num_threads, std::size_t max_queue_size);
  ~BoundedThreadPool();
  BoundedThreadPool(const BoundedThreadPool&) = delete;
  BoundedThreadPool& operator=(const BoundedThreadPool&) = delete;
  BoundedThreadPool(BoundedThreadPool&&) = delete;
  BoundedThreadPool& operator=(BoundedThreadPool&&) = delete;

  // 队列容量只统计尚未被工作线程取走的任务，不包括正在执行的任务。
  Status TrySubmit(std::function<void()> task);
  Status SubmitBlocking(std::function<void()> task);

  // 转发引用接收函数和参数，保存为独立对象，支持 unique_ptr 等只移动参数。
  // std::ref 可显式借用外部对象；调用方负责让被借用对象活到任务完成。
  template <class F, class... Args>
  auto Enqueue(F&& f, Args&&... args) {
    auto bound_task = [func = std::forward<F>(f),
                       arguments = std::make_tuple(std::forward<Args>(args)...)]()
                          mutable -> decltype(auto) {
      // apply 展开元组；移动元组把一次性参数交给函数，decltype(auto) 保留返回引用。
      return std::apply(func, std::move(arguments));
    };
    using ReturnType = std::invoke_result_t<decltype(bound_task)&>;
    // packaged_task 把返回值或异常写入共享状态，future.get() 负责读取或重抛。
    // shared_ptr 让只可移动的 packaged_task 能装入要求可复制的 std::function。
    auto task = std::make_shared<std::packaged_task<ReturnType()>>(
        std::move(bound_task));
    std::future<ReturnType> result = task->get_future();
    const Status status = SubmitBlocking([task] { (*task)(); });
    if (!status.ok()) {
      throw std::runtime_error("BoundedThreadPool has stopped");
    }
    return result;
  }

  // 所有者线程可并发、重复调用；返回前排空任务并回收全部工作线程。
  // 任务内部不调用 Shutdown，因为任务不能等待自身执行结束。
  void Shutdown();
  // 构造后容量不变，因此这两个查询不需要锁且不会抛异常。
  std::size_t ThreadCount() const noexcept { return num_threads_; }
  std::size_t MaxQueueSize() const noexcept { return max_queue_size_; }
  std::size_t PendingTasks() const;
  bool IsStopped() const;

 private:
  void WorkerLoop();

  const std::size_t num_threads_;
  const std::size_t max_queue_size_;
  // mu_ 只保护队列和 stopped_；执行用户代码和 join 时都不持有它。
  mutable std::mutex mu_;
  std::condition_variable not_empty_cv_;
  std::condition_variable not_full_cv_;
  std::queue<std::function<void()>> tasks_;
  bool stopped_ = false;
  // 独立串行化 join，避免两个 Shutdown 同时操作同一 std::thread。
  std::mutex shutdown_mu_;
  std::vector<std::thread> workers_;
};

}  // namespace nexuskv

#endif  // NEXUSKV_COMMON_BOUNDED_THREAD_POOL_H_
