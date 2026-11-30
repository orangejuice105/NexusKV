// 用条件变量固定任务执行位置，验证有界背压、停机唤醒及 future 语义。
// 所有跨线程状态均由互斥量、原子变量或 future 同步，不用 sleep 推测调度顺序。
#include "nexuskv/common/bounded_thread_pool.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {

// 单向闸门：任务报告已到达后等待 Open，测试线程据此确定工作线程已被占用。
class Gate {
 public:
  void ArriveAndWait() {
    std::unique_lock<std::mutex> lock(mu_);
    ++arrivals_;
    cv_.notify_all();
    cv_.wait(lock, [this] { return open_; });
  }
  void WaitForArrivals(std::size_t count) {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait(lock, [this, count] { return arrivals_ >= count; });
  }
  void Open() {
    std::lock_guard<std::mutex> lock(mu_);
    open_ = true;
    cv_.notify_all();
  }

 private:
  std::mutex mu_;
  std::condition_variable cv_;
  std::size_t arrivals_ = 0;
  bool open_ = false;
};

// 成员按声明逆序析构；析构体先开闸，保证断言提前返回时也能安全回收线程池。
struct PausedPool {
  Gate gate;
  BoundedThreadPool pool{1, 1};
  ~PausedPool() {
    gate.Open();
    pool.Shutdown();
  }
  Status OccupyWorker() {
    return pool.TrySubmit([this] { gate.ArriveAndWait(); });
  }
};

// 验证线程数和排队容量分别为零时均抛 invalid_argument。
TEST(BoundedThreadPoolTest, RejectsZeroCapacities) {
  EXPECT_THROW((BoundedThreadPool{0, 1}), std::invalid_argument);
  EXPECT_THROW((BoundedThreadPool{1, 0}), std::invalid_argument);
  EXPECT_THROW((BoundedThreadPool{0, 0}), std::invalid_argument);
}

// 验证只读容量、空任务拒绝，以及停机后的精确错误类型和消息。
TEST(BoundedThreadPoolTest, QueriesAndInvalidSubmissions) {
  BoundedThreadPool pool(2, 3);
  EXPECT_EQ(pool.ThreadCount(), 2U);
  EXPECT_EQ(pool.MaxQueueSize(), 3U);
  EXPECT_EQ(pool.PendingTasks(), 0U);
  EXPECT_FALSE(pool.IsStopped());
  EXPECT_TRUE(pool.TrySubmit({}).IsInvalidArgument());
  EXPECT_TRUE(pool.SubmitBlocking({}).IsInvalidArgument());
  pool.Shutdown();
  EXPECT_TRUE(pool.IsStopped());
  const Status first = pool.TrySubmit([] {});
  const Status second = pool.SubmitBlocking([] {});
  EXPECT_TRUE(first.IsInvalidArgument());
  EXPECT_TRUE(second.IsInvalidArgument());
  EXPECT_EQ(first.Message(), "thread pool is stopped");
  EXPECT_EQ(second.Message(), "thread pool is stopped");
}

// 工作线程卡在闸门、唯一队列槽位被占满后，下一次提交必须立即报告 Busy。
TEST(BoundedThreadPoolTest, TrySubmitReportsBusyExactlyAtCapacity) {
  PausedPool state;
  ASSERT_TRUE(state.OccupyWorker().ok());
  state.gate.WaitForArrivals(1);
  ASSERT_TRUE(state.pool.TrySubmit([] {}).ok());
  EXPECT_EQ(state.pool.PendingTasks(), 1U);
  const Status status = state.pool.TrySubmit([] {});
  EXPECT_TRUE(status.IsBusy());
  EXPECT_EQ(status.Message(), "thread pool queue is full");
  EXPECT_EQ(state.pool.PendingTasks(), 1U);
}

// 满队列时生产者不能完成；取走一个任务就应通知空位，即使该任务尚未执行完。
TEST(BoundedThreadPoolTest, BlockingSubmitResumesWhenWorkerPopsTask) {
  Gate second_task;
  PausedPool state;
  ASSERT_TRUE(state.OccupyWorker().ok());
  state.gate.WaitForArrivals(1);
  ASSERT_TRUE(state.pool.TrySubmit([&second_task] {
    second_task.ArriveAndWait();
  }).ok());
  std::promise<void> attempting;
  auto entered = attempting.get_future();
  std::atomic<int> executed{0};
  auto submitted = std::async(std::launch::async, [&] {
    attempting.set_value();
    return state.pool.SubmitBlocking([&] { ++executed; });
  });
  entered.get();
  // 零时长查询只检查就绪状态；实际执行位置由两道闸门确定，不依赖时间流逝。
  EXPECT_EQ(submitted.wait_for(std::chrono::seconds(0)),
            std::future_status::timeout);
  state.gate.Open();
  second_task.WaitForArrivals(1);
  // 有限等待只作为故障超时：即使漏发 not_full 通知，也先开闸再报告失败。
  const auto ready = submitted.wait_for(std::chrono::seconds(5));
  second_task.Open();
  EXPECT_EQ(ready, std::future_status::ready);
  EXPECT_TRUE(submitted.get().ok());
  state.pool.Shutdown();
  EXPECT_EQ(executed.load(), 1);
}

// 满队列上的多个提交者遇到停机全部返回错误；Shutdown 仍等待已有任务排空。
TEST(BoundedThreadPoolTest, ShutdownWakesAllBlockedSubmitters) {
  PausedPool state;
  ASSERT_TRUE(state.OccupyWorker().ok());
  state.gate.WaitForArrivals(1);
  std::atomic<int> completed{0};
  ASSERT_TRUE(state.pool.TrySubmit([&] { ++completed; }).ok());
  Gate submitters;
  std::vector<std::future<Status>> results;
  for (std::size_t i = 0; i < 4; ++i) {
    results.push_back(std::async(std::launch::async, [&] {
      submitters.ArriveAndWait();
      return state.pool.SubmitBlocking([&] { ++completed; });
    }));
  }
  submitters.WaitForArrivals(4);
  submitters.Open();
  for (auto& result : results) {
    EXPECT_EQ(result.wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
  }
  auto shutdown = std::async(std::launch::async, [&] { state.pool.Shutdown(); });
  std::vector<std::future_status> readiness;
  for (auto& result : results) {
    readiness.push_back(result.wait_for(std::chrono::seconds(5)));
  }
  // 在放行工作线程前，提交者就应被停机通知唤醒，Shutdown 自身仍未结束。
  EXPECT_EQ(shutdown.wait_for(std::chrono::seconds(0)),
            std::future_status::timeout);
  state.gate.Open();
  shutdown.get();
  for (std::size_t i = 0; i < results.size(); ++i) {
    EXPECT_EQ(readiness[i], std::future_status::ready);
    const Status status = results[i].get();
    EXPECT_TRUE(status.IsInvalidArgument());
    EXPECT_EQ(status.Message(), "thread pool is stopped");
  }
  EXPECT_EQ(completed.load(), 1);
}

// 验证普通值、void、引用、成员函数、只移动参数及只移动函数对象均可入队。
TEST(BoundedThreadPoolTest, EnqueuePreservesValuesReferencesAndMoveOnlyObjects) {
  BoundedThreadPool pool(2, 2);
  auto sum = pool.Enqueue([](int a, int b) { return a + b; }, 19, 23);
  EXPECT_EQ(sum.get(), 42);
  int value = 7;
  auto reference = pool.Enqueue([](int& number) -> int& { return number; },
                                std::ref(value));
  EXPECT_EQ(&reference.get(), &value);
  auto empty = pool.Enqueue([] {});
  empty.get();
  auto moved = pool.Enqueue([](std::unique_ptr<int> number) { return *number; },
                            std::make_unique<int>(11));
  EXPECT_EQ(moved.get(), 11);
  auto callable = pool.Enqueue([number = std::make_unique<int>(13)] {
    return *number;
  });
  EXPECT_EQ(callable.get(), 13);
  const std::vector<int> values{1, 2, 3};
  auto size = pool.Enqueue(&std::vector<int>::size, std::cref(values));
  EXPECT_EQ(size.get(), 3U);
}

// packaged_task 保留异常供 future 重抛；普通任务抛异常也不能破坏后续排空。
TEST(BoundedThreadPoolTest, ExceptionsDoNotLoseWorkersAndStoppedEnqueueThrows) {
  BoundedThreadPool pool(1, 2);
  ASSERT_TRUE(pool.TrySubmit([] { throw std::logic_error("raw task"); }).ok());
  auto failed = pool.Enqueue([]() -> int { throw std::logic_error("task error"); });
  EXPECT_THROW(failed.get(), std::logic_error);
  EXPECT_EQ(pool.Enqueue([] { return 42; }).get(), 42);
  pool.Shutdown();
  try {
    auto unexpected = pool.Enqueue([] {});
    (void)unexpected;
    FAIL() << "停机后 Enqueue 应抛出异常";
  } catch (const std::runtime_error& error) {
    EXPECT_STREQ(error.what(), "BoundedThreadPool has stopped");
  }
}

// 六个生产者同时提交，逐个检查任务恰好执行一次，适合在 TSan 下检测共享访问。
TEST(BoundedThreadPoolTest, ConcurrentProducersExecuteEveryTaskExactlyOnce) {
  constexpr std::size_t kProducers = 6;
  constexpr std::size_t kTasksPerProducer = 200;
  std::vector<std::atomic<int>> counts(kProducers * kTasksPerProducer);
  for (auto& count : counts) {
    count.store(0);
  }
  BoundedThreadPool pool(4, 7);
  Gate start;
  std::atomic<std::size_t> failures{0};
  std::vector<std::thread> producers;
  for (std::size_t producer = 0; producer < kProducers; ++producer) {
    producers.emplace_back([&, producer] {
      start.ArriveAndWait();
      for (std::size_t i = 0; i < kTasksPerProducer; ++i) {
        const auto index = producer * kTasksPerProducer + i;
        if (!pool.SubmitBlocking([&, index] { ++counts[index]; }).ok()) {
          ++failures;
        }
      }
    });
  }
  start.WaitForArrivals(kProducers);
  start.Open();
  for (auto& producer : producers) {
    producer.join();
  }
  pool.Shutdown();
  EXPECT_EQ(failures.load(), 0U);
  EXPECT_EQ(pool.PendingTasks(), 0U);
  for (const auto& count : counts) {
    EXPECT_EQ(count.load(), 1);
  }
}

// 四个调用者并发停机时只回收一次线程，且返回前已接受的任务全部执行完。
TEST(BoundedThreadPoolTest, ConcurrentShutdownDrainsQueueAndIsIdempotent) {
  std::atomic<std::size_t> completed{0};
  BoundedThreadPool pool(3, 64);
  for (std::size_t i = 0; i < 64; ++i) {
    ASSERT_TRUE(pool.SubmitBlocking([&] { ++completed; }).ok());
  }
  std::vector<std::thread> callers;
  for (std::size_t i = 0; i < 4; ++i) {
    callers.emplace_back([&] { pool.Shutdown(); });
  }
  for (auto& caller : callers) {
    caller.join();
  }
  pool.Shutdown();
  EXPECT_EQ(completed.load(), 64U);
  EXPECT_EQ(pool.PendingTasks(), 0U);
  EXPECT_TRUE(pool.IsStopped());
}

// 离开作用域会自动排空，不要求所有者显式调用 Shutdown。
TEST(BoundedThreadPoolTest, DestructorDrainsAcceptedTasks) {
  std::atomic<int> completed{0};
  {
    BoundedThreadPool pool(2, 8);
    for (int i = 0; i < 20; ++i) {
      ASSERT_TRUE(pool.SubmitBlocking([&] { ++completed; }).ok());
    }
  }
  EXPECT_EQ(completed.load(), 20);
}

}  // namespace
}  // namespace nexuskv
