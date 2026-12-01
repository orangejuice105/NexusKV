// 使用真实 Linux fd 验证分发和回调重入，跨线程数据在 join 后统一读取。
#include "nexuskv/net/event_loop.h"
#include "nexuskv/net/timing_wheel.h"

#include <fcntl.h>
#include <sys/epoll.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {

// 自动关闭业务 fd，避免断言提前返回时泄漏；非阻塞读取不会卡住失败用例。
struct Pipe {
  int fds[2] = {-1, -1};
  Pipe() {
    if (::pipe2(fds, O_NONBLOCK | O_CLOEXEC) < 0)
      throw std::system_error(errno, std::generic_category(), "pipe2");
  }
  ~Pipe() { for (const int fd : fds) if (fd >= 0) ::close(fd); }
  Pipe(const Pipe&) = delete;
  Pipe& operator=(const Pipe&) = delete;
  Pipe(Pipe&&) = delete;
  Pipe& operator=(Pipe&&) = delete;
};

// 截止定时器只负责让失败用例有界退出，不依赖 sleep 猜测线程调度。
void RunWithDeadline(EventLoop* loop) {
  bool timed_out = false;
  std::uint64_t deadline = 0U;
  ASSERT_TRUE(loop->AddPeriodicTimer(10000U, [&] {
    timed_out = true;
    loop->Quit();
  }, &deadline).ok());
  loop->Loop();
  EXPECT_TRUE(loop->RemoveTimer(deadline).ok());
  EXPECT_FALSE(timed_out);
}

// 新条目精确经过桶数次 Tick 才到期，删除、重复编号和空回调语义一致。
TEST(TimingWheelTest, ExactExpiryAndCancellation) {
  TimingWheel wheel(3U);
  int fired = 0;
  EXPECT_EQ(wheel.BucketCount(), 3U);
  ASSERT_TRUE(wheel.Add(1U, [&] { ++fired; }));
  EXPECT_FALSE(wheel.Add(1U, [] {}));
  EXPECT_FALSE(wheel.Add(2U, {}));
  ASSERT_TRUE(wheel.Add(2U, [&] { ++fired; }));
  EXPECT_TRUE(wheel.Touch(1U));
  EXPECT_TRUE(wheel.Remove(2U));
  EXPECT_FALSE(wheel.Remove(2U));
  EXPECT_EQ(wheel.Size(), 1U);
  EXPECT_EQ(wheel.Tick(), 0U);
  EXPECT_EQ(wheel.Tick(), 0U);
  EXPECT_EQ(fired, 0);
  EXPECT_EQ(wheel.Tick(), 1U);
  EXPECT_EQ(fired, 1);
  EXPECT_FALSE(wheel.Contains(1U));
  EXPECT_FALSE(wheel.Touch(1U));
  EXPECT_EQ(wheel.Size(), 0U);
}

// 跨桶 Touch 后重新等待完整一圈，旧桶轮到时不得提前淘汰条目。
TEST(TimingWheelTest, TouchRestartsFullRevolution) {
  TimingWheel wheel(3U);
  int fired = 0;
  ASSERT_TRUE(wheel.Add(7U, [&] { ++fired; }));
  EXPECT_EQ(wheel.Tick(), 0U);
  EXPECT_TRUE(wheel.Touch(7U));
  EXPECT_TRUE(wheel.Touch(7U));
  EXPECT_EQ(wheel.Tick(), 0U);
  EXPECT_EQ(wheel.Tick(), 0U);
  EXPECT_TRUE(wheel.Contains(7U));
  EXPECT_EQ(fired, 0);
  EXPECT_EQ(wheel.Tick(), 1U);
  EXPECT_EQ(fired, 1);
}

// 首个回调看到同桶条目全部摘除，可复用旧编号并删除其他桶的存活条目。
TEST(TimingWheelTest, CallbacksCanReenterAfterWholeBucketIsDetached) {
  TimingWheel wheel(2U);
  int fired = 0;
  ASSERT_TRUE(wheel.Add(1U, [&] {
    ++fired;
    EXPECT_FALSE(wheel.Contains(2U));
    EXPECT_FALSE(wheel.Remove(2U));
    EXPECT_TRUE(wheel.Remove(9U));
    EXPECT_TRUE(wheel.Add(1U, [&] { ++fired; }));
  }));
  ASSERT_TRUE(wheel.Add(2U, [&] { ++fired; EXPECT_TRUE(wheel.Touch(1U)); }));
  EXPECT_EQ(wheel.Tick(), 0U);
  ASSERT_TRUE(wheel.Add(9U, [&] { ADD_FAILURE() << "已取消条目不应到期"; }));
  EXPECT_EQ(wheel.Tick(), 2U);
  EXPECT_EQ(wheel.Size(), 1U);
  EXPECT_EQ(wheel.Tick(), 0U);
  EXPECT_EQ(wheel.Tick(), 1U);
  EXPECT_EQ(fired, 3);
}

// 零桶明确抛异常，单桶则每次 Tick 都能正确处理当前桶中的条目。
TEST(TimingWheelTest, RejectsZeroBucketsAndSupportsOneBucket) {
  EXPECT_THROW((TimingWheel{0U}), std::invalid_argument);
  TimingWheel wheel(1U);
  ASSERT_TRUE(wheel.Add(0U, [] {}));
  EXPECT_EQ(wheel.Tick(), 1U);
  EXPECT_EQ(wheel.Tick(), 0U);
}

// pipe 写端由 EPOLLIN 改为 EPOLLOUT 后才触发，随后产生读端就绪事件。
TEST(EventLoopTest, PipeDispatchUpdateAndArgumentChecks) {
  EXPECT_TRUE(EventLoop::Create(nullptr).IsInvalidArgument());
  std::unique_ptr<EventLoop> loop;
  ASSERT_TRUE(EventLoop::Create(&loop).ok());
  Pipe pipe;
  int reads = 0;
  int writes = 0;
  EXPECT_TRUE(loop->AddFd(-1, EPOLLIN, [](std::uint32_t) {}).IsInvalidArgument());
  EXPECT_TRUE(loop->AddFd(pipe.fds[0], EPOLLIN, {}).IsInvalidArgument());
  EXPECT_TRUE(loop->UpdateFd(-1, EPOLLIN).IsInvalidArgument());
  ASSERT_TRUE(loop->AddFd(pipe.fds[1], EPOLLIN, [&](std::uint32_t events) {
    EXPECT_NE(events & static_cast<std::uint32_t>(EPOLLOUT), 0U);
    ++writes;
    EXPECT_TRUE(loop->RemoveFd(pipe.fds[1]).ok());
    EXPECT_EQ(::write(pipe.fds[1], "x", 1U), 1);
  }).ok());
  EXPECT_TRUE(loop->AddFd(pipe.fds[1], EPOLLOUT, [](std::uint32_t) {}).IsInvalidArgument());
  ASSERT_TRUE(loop->UpdateFd(pipe.fds[1], EPOLLOUT).ok());
  ASSERT_TRUE(loop->AddFd(pipe.fds[0], EPOLLIN, [&](std::uint32_t events) {
    EXPECT_TRUE(loop->IsInLoopThread());
    EXPECT_NE(events & static_cast<std::uint32_t>(EPOLLIN), 0U);
    char byte = '\0';
    EXPECT_EQ(::read(pipe.fds[0], &byte, 1U), 1);
    EXPECT_EQ(byte, 'x');
    ++reads;
    EXPECT_TRUE(loop->RemoveFd(pipe.fds[0]).ok());
    loop->Quit();
  }).ok());
  RunWithDeadline(loop.get());
  EXPECT_EQ(reads, 1);
  EXPECT_EQ(writes, 1);
  EXPECT_TRUE(loop->RemoveFd(pipe.fds[0]).ok());
}

// 两个 fd 预先就绪；先分发者删除自身和对方，旧批次不能误调重新注册的 fd。
TEST(EventLoopTest, RemovingReadyChannelsKeepsCallbackAlive) {
  std::unique_ptr<EventLoop> loop;
  ASSERT_TRUE(EventLoop::Create(&loop).ok());
  Pipe first;
  Pipe second;
  int calls = 0;
  int replacements = 0;
  for (const int fd : {first.fds[0], second.fds[0]}) {
    auto lifetime = std::make_shared<int>(42);
    ASSERT_TRUE(loop->AddFd(fd, EPOLLIN, [&, lifetime](std::uint32_t) {
      ++calls;
      EXPECT_TRUE(loop->RemoveFd(first.fds[0]).ok());
      EXPECT_TRUE(loop->RemoveFd(second.fds[0]).ok());
      EXPECT_EQ(*lifetime, 42);
      EXPECT_TRUE(loop->AddFd(first.fds[0], EPOLLIN,
          [&](std::uint32_t) { ++replacements; }).ok());
      loop->Quit();
    }).ok());
  }
  ASSERT_EQ(::write(first.fds[1], "a", 1U), 1);
  ASSERT_EQ(::write(second.fds[1], "b", 1U), 1);
  RunWithDeadline(loop.get());
  EXPECT_EQ(calls, 1);
  EXPECT_EQ(replacements, 0);
  loop.reset();
  EXPECT_GE(::fcntl(first.fds[0], F_GETFD), 0);
  EXPECT_GE(::fcntl(second.fds[0], F_GETFD), 0);
}

// 四个外部生产者混用两种投递接口，每个原始任务及其嵌套任务都精确执行一次。
TEST(EventLoopTest, FourProducersExecuteTwoThousandCallbacksExactlyOnce) {
  std::unique_ptr<EventLoop> loop;
  ASSERT_TRUE(EventLoop::Create(&loop).ok());
  constexpr std::size_t kTasks = 2000U;
  std::vector<unsigned int> seen(kTasks * 2U, 0U);
  std::size_t completed = 0U;
  std::promise<void> started;
  auto ready = started.get_future();
  loop->QueueInLoop([&] {
    bool synchronous = false;
    loop->RunInLoop([&] { synchronous = true; });
    EXPECT_TRUE(synchronous);
    started.set_value();
  });
  const auto record = [&](std::size_t id) {
    EXPECT_TRUE(loop->IsInLoopThread());
    ++seen[id];
    if (++completed == seen.size()) loop->Quit();
  };
  std::thread runner([&] { RunWithDeadline(loop.get()); });
  const bool running = ready.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
  std::vector<std::thread> producers;
  if (running) {
    for (std::size_t producer = 0U; producer < 4U; ++producer) {
      producers.emplace_back([&, producer] {
        EXPECT_FALSE(loop->IsInLoopThread());
        for (std::size_t item = 0U; item < kTasks / 4U; ++item) {
          const std::size_t id = producer * (kTasks / 4U) + item;
          EventLoop::Functor fn = [&, id] {
            record(id);
            loop->QueueInLoop([&, id] { record(kTasks + id); });
          };
          if (item % 2U == 0U) loop->QueueInLoop(std::move(fn));
          else loop->RunInLoop(std::move(fn));
        }
      });
    }
  } else {
    loop->Quit();
  }
  for (auto& producer : producers) producer.join();
  runner.join();
  EXPECT_TRUE(running);
  EXPECT_FALSE(loop->IsInLoopThread());
  EXPECT_EQ(completed, kTasks * 2U);
  for (const unsigned int count : seen) EXPECT_EQ(count, 1U);
}

// 没有业务事件时嵌套入队仍可唤醒下一轮，Quit 后的最后两批任务也会排空。
TEST(EventLoopTest, NestedPendingTasksWakeAndDrainOnQuit) {
  std::unique_ptr<EventLoop> loop;
  ASSERT_TRUE(EventLoop::Create(&loop).ok());
  int calls = 0;
  loop->QueueInLoop([&] {
    ++calls;
    loop->QueueInLoop([&] {
      ++calls;
      loop->Quit();
      loop->QueueInLoop([&] { ++calls; loop->QueueInLoop([&] { ++calls; }); });
    });
  });
  RunWithDeadline(loop.get());
  EXPECT_EQ(calls, 4);
}

// timerfd 驱动时间轮淘汰；到期回调删除正在分发的定时器后不再产生 Tick。
TEST(EventLoopTest, PeriodicTimerDrivesWheelAndCanRemoveItself) {
  std::unique_ptr<EventLoop> loop;
  ASSERT_TRUE(EventLoop::Create(&loop).ok());
  EXPECT_TRUE(loop->AddPeriodicTimer(0U, [] {}).IsInvalidArgument());
  EXPECT_TRUE(loop->AddPeriodicTimer(1U, {}).IsInvalidArgument());
  TimingWheel wheel(3U);
  std::uint64_t tick_timer = 0U;
  std::uint64_t observer = 0U;
  std::uint64_t cancelled = 0U;
  std::size_t ticks = 0U;
  int cancelled_calls = 0;
  bool expired = false;
  ASSERT_TRUE(wheel.Add(1U, [&] {
    expired = true;
    EXPECT_TRUE(loop->RemoveTimer(tick_timer).ok());
  }));
  ASSERT_TRUE(loop->AddPeriodicTimer(2U, [&] { ++ticks; wheel.Tick(); }, &tick_timer).ok());
  ASSERT_TRUE(loop->AddPeriodicTimer(1U, [&] { ++cancelled_calls; }, &cancelled).ok());
  ASSERT_TRUE(loop->RemoveTimer(cancelled).ok());
  EXPECT_TRUE(loop->RemoveTimer(cancelled).ok());
  ASSERT_TRUE(loop->AddPeriodicTimer(30U, [&] {
    if (expired) loop->Quit();
  }, &observer).ok());
  RunWithDeadline(loop.get());
  EXPECT_TRUE(expired);
  EXPECT_EQ(ticks, 3U);
  EXPECT_EQ(wheel.Size(), 0U);
  EXPECT_EQ(cancelled_calls, 0);
  EXPECT_TRUE(loop->RemoveTimer(tick_timer).ok());
  EXPECT_TRUE(loop->RemoveTimer(observer).ok());
}

// 启动前重复 Quit 不得进入阻塞等待，但已入队及其嵌套回调仍须执行完。
TEST(EventLoopTest, QuitBeforeLoopReturnsImmediatelyAndDrainsPending) {
  std::unique_ptr<EventLoop> loop;
  ASSERT_TRUE(EventLoop::Create(&loop).ok());
  int calls = 0;
  loop->RunInLoop([&] { ++calls; loop->QueueInLoop([&] { ++calls; }); });
  loop->Quit();
  loop->Quit();
  const auto start = std::chrono::steady_clock::now();
  RunWithDeadline(loop.get());
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
  EXPECT_EQ(calls, 2);
  EXPECT_FALSE(loop->IsInLoopThread());
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
