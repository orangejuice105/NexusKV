#include "nexuskv/storage/memtable.h"

#include <cassert>
#include <utility>

namespace nexuskv {

// 键、值和层高构造后不再修改；只有前向指针参与并发发布。
struct SkipListMemTable::Node {
  Node(InternalKey node_key, std::string_view node_value, int node_height)
      : key(std::move(node_key)), value(node_value), height(node_height) {
    for (auto& next : next_) {
      next.store(nullptr, std::memory_order_relaxed);
    }
  }

  const InternalKey key;
  const std::string value;
  const int height;
  std::atomic<Node*> next_[kMaxHeight];
};

SkipListMemTable::SkipListMemTable(std::uint32_t seed)
    : head_(std::make_unique<Node>(InternalKey{}, std::string_view{},
                                   kMaxHeight)),
      random_state_(seed == 0U ? 0xdeadbeefU : seed),
      approximate_memory_usage_(sizeof(Node)) {}

// 独立所有权容器逐个释放节点，不递归遍历跳表，避免长链析构耗尽栈。
SkipListMemTable::~SkipListMemTable() = default;

std::uint32_t SkipListMemTable::NextRandom() noexcept {
  // 固定宽度无符号运算允许回绕，且不依赖全局随机状态。
  random_state_ ^= random_state_ << 13U;
  random_state_ ^= random_state_ >> 17U;
  random_state_ ^= random_state_ << 5U;
  return random_state_;
}

int SkipListMemTable::RandomHeight() noexcept {
  int height = 1;
  while (height < kMaxHeight && NextRandom() % kBranching == 0U) {
    ++height;
  }
  return height;
}

SkipListMemTable::Node* SkipListMemTable::FindGreaterOrEqual(
    const InternalKey& target, Node** prev) const noexcept {
  Node* current = head_.get();
  int level = max_height_.load(std::memory_order_acquire) - 1;
  for (;;) {
    Node* next = current->next_[level].load(std::memory_order_acquire);
    if (next != nullptr && InternalKeyComparator::Compare(next->key, target) < 0) {
      current = next;
    } else {
      if (prev != nullptr) {
        prev[level] = current;
      }
      if (level == 0) {
        return next;
      }
      --level;
    }
  }
}

void SkipListMemTable::Add(std::uint64_t seq_no, ValueType type,
                           std::string_view key, std::string_view value) {
  InternalKey internal_key(key, seq_no, type);
  Node* prev[kMaxHeight] = {};
  const Node* existing = FindGreaterOrEqual(internal_key, prev);
  if (existing != nullptr &&
      InternalKeyComparator::Compare(existing->key, internal_key) == 0) {
    // 对齐 LevelDB 的唯一键前提；发布后的旧节点不能就地覆写值。
    assert(false && "完整内部键不得重复写入");
    return;
  }

  const int height = RandomHeight();
  const int old_max_height = max_height_.load(std::memory_order_acquire);
  for (int level = old_max_height; level < height; ++level) {
    prev[level] = head_.get();
  }
  auto owned = std::make_unique<Node>(
      std::move(internal_key), type == ValueType::kDelete ? std::string_view{}
                                                        : value,
      height);
  Node* const node = owned.get();
  for (int level = 0; level < height; ++level) {
    // 单写者已确定前驱；这些指针在节点发布前只需普通原子初始化。
    node->next_[level].store(
        prev[level]->next_[level].load(std::memory_order_relaxed),
        std::memory_order_relaxed);
  }
  const std::size_t memory = sizeof(Node) + node->key.user_key().size() +
                             node->value.size() + sizeof(std::unique_ptr<Node>);
  // 所有可能抛异常的分配均先完成，防止发布后因容器扩容失败而释放节点。
  nodes_.push_back(std::move(owned));

  // 必须从底层向上发布；读者从任何层取得节点，都能读取完整键值和后继。
  for (int level = 0; level < height; ++level) {
    prev[level]->next_[level].store(node, std::memory_order_release);
  }
  if (height > old_max_height) {
    // 新层的头指针已经发布，之后才允许读者使用更高的搜索起点。
    max_height_.store(height, std::memory_order_release);
  }
  approximate_memory_usage_.fetch_add(memory, std::memory_order_relaxed);
  entry_count_.fetch_add(std::size_t{1}, std::memory_order_release);
}

void SkipListMemTable::Put(std::uint64_t seq_no, std::string_view key,
                           std::string_view value) {
  Add(seq_no, ValueType::kPut, key, value);
}

void SkipListMemTable::Delete(std::uint64_t seq_no, std::string_view key) {
  Add(seq_no, ValueType::kDelete, key, {});
}

LookupResult SkipListMemTable::Get(std::string_view user_key,
                                   std::uint64_t snapshot_seq,
                                   std::string* value) const {
  const std::uint64_t sequence = snapshot_seq > kMaxSequenceNumber
                                     ? kMaxSequenceNumber
                                     : snapshot_seq;
  const InternalKey lookup(user_key, sequence, ValueType::kPut);
  const Node* node = FindGreaterOrEqual(lookup, nullptr);
  if (node == nullptr || std::string_view(node->key.user_key()) != user_key) {
    return LookupResult::kNotPresent;
  }
  if (node->key.type() == ValueType::kDelete) {
    if (value != nullptr) {
      value->clear();
    }
    return LookupResult::kDeleted;
  }
  if (value != nullptr) {
    *value = node->value;
  }
  return LookupResult::kFound;
}

std::size_t SkipListMemTable::ApproximateMemoryUsage() const noexcept {
  return approximate_memory_usage_.load(std::memory_order_relaxed);
}

std::size_t SkipListMemTable::EntryCount() const noexcept {
  return entry_count_.load(std::memory_order_acquire);
}

bool SkipListMemTable::Empty() const noexcept { return EntryCount() == 0U; }

SkipListMemTable::Iterator::Iterator(const SkipListMemTable* table) noexcept
    : table_(table) {
  assert(table != nullptr);
}

bool SkipListMemTable::Iterator::Valid() const noexcept { return node_ != nullptr; }

void SkipListMemTable::Iterator::SeekToFirst() {
  node_ = table_->head_->next_[0].load(std::memory_order_acquire);
}

void SkipListMemTable::Iterator::Seek(const InternalKey& target) {
  node_ = table_->FindGreaterOrEqual(target, nullptr);
}

void SkipListMemTable::Iterator::SeekUserKey(std::string_view user_key,
                                           std::uint64_t snapshot_seq) {
  const std::uint64_t sequence = snapshot_seq > kMaxSequenceNumber
                                     ? kMaxSequenceNumber
                                     : snapshot_seq;
  Seek(InternalKey(user_key, sequence, ValueType::kPut));
}

void SkipListMemTable::Iterator::Next() {
  assert(Valid());
  node_ = node_->next_[0].load(std::memory_order_acquire);
}

const InternalKey& SkipListMemTable::Iterator::key() const {
  assert(Valid());
  return node_->key;
}

std::string_view SkipListMemTable::Iterator::user_key() const {
  return key().user_key();
}

std::uint64_t SkipListMemTable::Iterator::seq_no() const { return key().seq_no(); }

ValueType SkipListMemTable::Iterator::type() const { return key().type(); }

std::string_view SkipListMemTable::Iterator::value() const {
  assert(Valid());
  return node_->value;
}

}  // namespace nexuskv
