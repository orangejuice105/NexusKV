// 桶保存条目本体，哈希表保存桶号和迭代器，避免续命和删除时线性查找。
#include "nexuskv/net/timing_wheel.h"

#include <iterator>
#include <stdexcept>
#include <utility>

namespace nexuskv {

TimingWheel::TimingWheel(std::size_t num_buckets)
    : num_buckets_(num_buckets), buckets_(num_buckets) {
  if (num_buckets_ == 0U) {
    throw std::invalid_argument("timing wheel bucket count must be positive");
  }
}

bool TimingWheel::Add(std::uint64_t id, TimeoutCallback on_timeout) {
  if (!on_timeout || entries_.find(id) != entries_.end()) return false;
  Bucket& bucket = buckets_[current_slot_];
  bucket.push_back(Entry{id, std::move(on_timeout)});
  const auto entry = std::prev(bucket.end());
  try {
    entries_.emplace(id, Position{current_slot_, entry});
  } catch (...) {
    // 哈希节点分配失败时同步回滚链表，防止留下没有索引的条目。
    bucket.erase(entry);
    throw;
  }
  return true;
}

bool TimingWheel::Touch(std::uint64_t id) {
  const auto found = entries_.find(id);
  if (found == entries_.end()) return false;
  Position& position = found->second;
  if (position.slot == current_slot_) return true;
  buckets_[current_slot_].splice(buckets_[current_slot_].end(),
                                buckets_[position.slot], position.entry);
  position.slot = current_slot_;
  return true;
}

bool TimingWheel::Remove(std::uint64_t id) {
  const auto found = entries_.find(id);
  if (found == entries_.end()) return false;
  buckets_[found->second.slot].erase(found->second.entry);
  entries_.erase(found);
  return true;
}

std::size_t TimingWheel::Tick() {
  current_slot_ = (current_slot_ + 1U) % num_buckets_;
  Bucket& expired = buckets_[current_slot_];
  std::vector<TimeoutCallback> callbacks;
  callbacks.reserve(expired.size());
  while (!expired.empty()) {
    const auto entry = expired.begin();
    callbacks.push_back(std::move(entry->callback));
    entries_.erase(entry->id);
    expired.erase(entry);
  }
  // 执行用户代码时不再持有桶迭代器；同批到期编号也已全部可以重新 Add。
  for (auto& callback : callbacks) callback();
  return callbacks.size();
}

bool TimingWheel::Contains(std::uint64_t id) const noexcept {
  return entries_.find(id) != entries_.end();
}

std::size_t TimingWheel::Size() const noexcept { return entries_.size(); }

std::size_t TimingWheel::BucketCount() const noexcept { return num_buckets_; }

}  // 命名空间 nexuskv
