// 单线程空闲超时管理：每次活动把条目移到当前桶，完整转一圈后到期。
#ifndef NEXUSKV_NET_TIMING_WHEEL_H_
#define NEXUSKV_NET_TIMING_WHEEL_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <unordered_map>
#include <vector>

namespace nexuskv {

// 所有接口由同一个线程串行调用；通常由 EventLoop 的周期定时器推进。
// 哈希定位与链表拼接使 Add、Touch、Remove 的平均时间复杂度为 O(1)。
class TimingWheel {
 public:
  using TimeoutCallback = std::function<void()>;

  // 桶数必须大于零，否则抛出 std::invalid_argument。
  explicit TimingWheel(std::size_t num_buckets);
  TimingWheel(const TimingWheel&) = delete;
  TimingWheel& operator=(const TimingWheel&) = delete;
  TimingWheel(TimingWheel&&) = delete;
  TimingWheel& operator=(TimingWheel&&) = delete;

  // 空回调或重复编号返回 false；新条目恰好经过 BucketCount 次 Tick 到期。
  bool Add(std::uint64_t id, TimeoutCallback on_timeout);
  // 续命到当前桶；已经位于当前桶时无需移动，不存在时返回 false。
  bool Touch(std::uint64_t id);
  // 取消条目但不执行回调；不存在时返回 false。
  bool Remove(std::uint64_t id);
  // 先摘除全部到期条目，再执行回调，允许回调重入操作时间轮。
  std::size_t Tick();
  bool Contains(std::uint64_t id) const noexcept;
  std::size_t Size() const noexcept;
  std::size_t BucketCount() const noexcept;

 private:
  struct Entry {
    std::uint64_t id;
    TimeoutCallback callback;
  };
  using Bucket = std::list<Entry>;
  struct Position {
    std::size_t slot;
    Bucket::iterator entry;  // splice 不使链表迭代器失效，续命无需重建索引。
  };

  const std::size_t num_buckets_;
  std::size_t current_slot_ = 0U;
  std::vector<Bucket> buckets_;
  std::unordered_map<std::uint64_t, Position> entries_;
};

}  // 命名空间 nexuskv

#endif  // NEXUSKV_NET_TIMING_WHEEL_H_
