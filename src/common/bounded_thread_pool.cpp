// 复用 project1 的取任务后解锁、packaged_task 和异常时回收线程的模式，
// 增加有界队列、双条件变量背压，以及可并发调用的显式停机。
#include "nexuskv/common/bounded_thread_pool.h"

namespace nexuskv {

BoundedThreadPool::BoundedThreadPool(std::size_t num_threads,
                                   std::size_t max_queue_size)
    : num_threads_(num_threads), max_queue_size_(max_queue_size) {
  if (num_threads == 0 || max_queue_size == 0) {
    throw std::invalid_argument("thread and queue capacities must be positive");
  }
  // reserve 在线程启动前完成分配，后续 emplace_back 只需创建线程。
  workers_.reserve(num_threads_);
  try {
    for (std::size_t i = 0; i < num_threads_; ++i) {
      workers_.emplace_back(&BoundedThreadPool::WorkerLoop, this);
    }
  } catch (...) {
    // 构造失败不会调用本类析构函数，必须显式唤醒并回收已创建的线程。
    Shutdown();
    throw;
  }
}

BoundedThreadPool::~BoundedThreadPool() { Shutdown(); }

Status BoundedThreadPool::TrySubmit(std::function<void()> task) {
  if (!task) {
    return Status::InvalidArgument("task is empty");
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (stopped_) {
      return Status::InvalidArgument("thread pool is stopped");
    }
    if (tasks_.size() >= max_queue_size_) {
      return Status::Busy("thread pool queue is full");
    }
    tasks_.push(std::move(task));
  }
  not_empty_cv_.notify_one();
  return Status::OK();
}

Status BoundedThreadPool::SubmitBlocking(std::function<void()> task) {
  if (!task) {
    return Status::InvalidArgument("task is empty");
  }
  {
    std::unique_lock<std::mutex> lock(mu_);
    // 带谓词的 wait 会释放锁并处理伪唤醒；停机也必须允许等待者离开。
    not_full_cv_.wait(lock, [this] {
      return stopped_ || tasks_.size() < max_queue_size_;
    });
    if (stopped_) {
      return Status::InvalidArgument("thread pool is stopped");
    }
    tasks_.push(std::move(task));
  }
  not_empty_cv_.notify_one();
  return Status::OK();
}

void BoundedThreadPool::WorkerLoop() {
  for (;;) {
    std::function<void()> task;
    {
      std::unique_lock<std::mutex> lock(mu_);
      not_empty_cv_.wait(lock, [this] { return stopped_ || !tasks_.empty(); });
      // 停机只关闭入口，已接受的任务仍需全部取出执行。
      if (stopped_ && tasks_.empty()) {
        return;
      }
      task = std::move(tasks_.front());
      tasks_.pop();
    }
    // 空位一出现就唤醒提交者，不能等任务执行完才通知。
    not_full_cv_.notify_one();
    try {
      task();
    } catch (...) {
      // 普通 void 任务的异常止于任务边界，保留工作线程继续排空队列。
      // Enqueue 的异常已由 packaged_task 保存，交给 future.get() 重抛。
    }
  }
}

void BoundedThreadPool::Shutdown() {
  std::lock_guard<std::mutex> shutdown_lock(shutdown_mu_);
  {
    std::lock_guard<std::mutex> lock(mu_);
    stopped_ = true;
  }
  // 同时唤醒空队列上的消费者与满队列上的生产者，避免停机时相互等待。
  not_empty_cv_.notify_all();
  not_full_cv_.notify_all();
  for (auto& worker : workers_) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}

std::size_t BoundedThreadPool::PendingTasks() const {
  std::lock_guard<std::mutex> lock(mu_);
  return tasks_.size();
}

bool BoundedThreadPool::IsStopped() const {
  std::lock_guard<std::mutex> lock(mu_);
  return stopped_;
}

}  // namespace nexuskv
