// 单机存储微基准：固定工作负载、独立临时目录，输出可直接归档的 Markdown。
#include "nexuskv/storage/db_engine.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <unistd.h>

namespace {
using nexuskv::DbEngine;
using nexuskv::DbOptions;
using nexuskv::ReadOptions;
using nexuskv::Status;
using nexuskv::WalSyncPolicy;
using Clock = std::chrono::steady_clock;
constexpr std::size_t kKeyBytes = 16U, kValueBytes = 128U, kScanLimit = 100U;

void Check(const Status& status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}
// mkdtemp 原子保证唯一；先析构数据库，再由目录守卫清理，包括异常退出路径。
class TempDir {
 public:
  TempDir() : path_("/tmp/nexuskv_bench_" + std::to_string(::getpid()) + "_XXXXXX") {
    if (::mkdtemp(path_.data()) == nullptr)
      throw std::system_error(errno, std::generic_category(), "mkdtemp");
  }
  ~TempDir() {
    std::error_code error;
    std::filesystem::remove_all(path_, error);
    if (error) std::cerr << "清理临时目录失败: " << path_ << ": " << error.message() << '\n';
  }
  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;
  const std::string& path() const { return path_; }

 private:
  std::string path_;
};
std::string Key(std::size_t index) {
  const auto digits = std::to_string(index);
  return std::string(kKeyBytes - digits.size(), '0') + digits;
}
std::vector<std::string> Keys(std::size_t count) {
  std::vector<std::string> keys;
  keys.reserve(count);
  for (std::size_t i = 0; i < count; ++i) keys.push_back(Key(2U * i));
  return keys;
}
DbOptions Options() {
  DbOptions options;
  // 所有数据可放入活跃表，避免不同自动刷盘时机干扰 WAL 对照。
  options.memtable_max_bytes = 64U * 1024U * 1024U;
  options.block_size = 4096U;
  options.block_cache_bytes = 0U;
  options.block_cache_shards = 16U;
  options.bloom_bits_per_key = 10U;
  options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
  options.wal_flush_bytes_threshold = 1U * 1024U * 1024U;
  options.wal_flush_interval_ms = 100U;
  return options;
}
struct Result {
  std::string name;
  std::vector<double> us;
  std::size_t bytes_per_op = kKeyBytes + kValueBytes;
  std::size_t records_per_op = 1U;
  double ms = 0.0, flush_ms = 0.0, hit_rate = -1.0;

  double Qps() const { return ms > 0.0 ? static_cast<double>(us.size()) * 1000.0 / ms : 0.0; }
  // 样本在计时结束后排序，使用最近秩定义，避免插值掩盖尾延迟。
  double P(std::size_t percent) const {
    return us[(us.size() * percent + 99U) / 100U - 1U];
  }
};
template <typename Operation, typename Verify>
Result Measure(const std::string& name, std::size_t count, Operation operation,
               Verify verify, DbEngine* flush_db = nullptr) {
  Result result;
  result.name = name;
  result.us.reserve(count);
  const auto begin = Clock::now();
  for (std::size_t i = 0; i < count; ++i) {
    const auto start = Clock::now();
    const Status status = operation(i);
    const auto end = Clock::now();
    result.us.push_back(std::chrono::duration<double, std::micro>(end - start).count());
    verify(status);  // 校验不计入单次 API 延迟，但计入总耗时。
  }
  if (flush_db != nullptr) {
    const auto start = Clock::now();
    Check(flush_db->Flush());
    result.flush_ms = std::chrono::duration<double, std::milli>(Clock::now() - start).count();
  }
  result.ms = std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
  std::sort(result.us.begin(), result.us.end());
  return result;
}

Result Write(const std::string& name, std::size_t count, const DbOptions& options) {
  TempDir directory;
  std::unique_ptr<DbEngine> db;
  Check(DbEngine::Open(directory.path(), options, &db));
  const auto keys = Keys(count);
  const std::string value(kValueBytes, 'v');
  // 周期策略末尾 Flush 计入总耗时，单独列出，分位数仅描述 Put。
  auto result = Measure(name, count,
      [&](std::size_t i) { return db->Put(keys[i], value); }, Check,
      options.wal_sync_policy == WalSyncPolicy::kPeriodicFlush ? db.get() : nullptr);
  Check(db->Close());
  return result;
}

enum class Workload { kHot, kMissing, kScan };

// 使用拒绝采样消除取模偏差，直接消费标准引擎输出，使请求序列可复现。
std::size_t Draw(std::mt19937_64& random, std::size_t bound) {
  const auto width = static_cast<std::uint64_t>(bound);
  const auto threshold = (std::uint64_t{0} - width) % width;
  std::uint64_t value = 0;
  do { value = random(); } while (value < threshold);
  return static_cast<std::size_t>(value % width);
}

Result Read(const std::string& name, DbOptions options, std::size_t rows,
            std::size_t count, std::uint64_t seed, Workload workload) {
  TempDir directory;
  std::unique_ptr<DbEngine> db;
  Check(DbEngine::Open(directory.path(), options, &db));
  const auto keys = Keys(rows);
  const std::string expected(kValueBytes, 'v');
  for (const auto& key : keys) Check(db->Put(key, expected));
  Check(db->Flush());
  Check(db->Compact());
  Check(db->Close());
  db.reset();
  // 重开清空应用块缓存与准备阶段的统计；内核页缓存保持系统原状。
  Check(DbEngine::Open(directory.path(), options, &db));

  std::mt19937_64 random(seed);
  std::vector<std::string> queries;
  queries.reserve(count);
  const auto hot = rows / 10U;
  for (std::size_t i = 0; i < count; ++i) {
    std::size_t index = 0U;
    if (workload == Workload::kHot)
      index = i % 5U != 0U ? Draw(random, hot) : hot + Draw(random, rows - hot);
    else if (workload == Workload::kMissing)
      index = Draw(random, rows - 1U);
    else
      index = Draw(random, rows - kScanLimit + 1U);
    // 偶数键存在；奇数缺失键严格位于 SST 范围内，避免范围裁剪代替 Bloom。
    queries.push_back(Key(2U * index + (workload == Workload::kMissing ? 1U : 0U)));
  }
  std::string value;
  value.reserve(kValueBytes);
  std::vector<std::pair<std::string, std::string>> scanned;
  scanned.reserve(kScanLimit);
  ReadOptions read_options;
  read_options.fill_cache = workload != Workload::kScan;
  auto result = Measure(name, count, [&](std::size_t i) {
    return workload == Workload::kScan
        ? db->Scan(read_options, queries[i], "", kScanLimit, &scanned)
        : db->Get(read_options, queries[i], &value);
  }, [&](const Status& status) {
    if (workload == Workload::kMissing) {
      if (!status.IsNotFound()) {
        Check(status);
        throw std::runtime_error("缺失键查询意外命中");
      }
    } else {
      Check(status);
      if (workload == Workload::kScan) {
        if (scanned.size() != kScanLimit) throw std::runtime_error("扫描条数不足 100");
      } else if (value != expected) {
        throw std::runtime_error("点查返回值不一致");
      }
    }
  });
  if (workload == Workload::kHot)
    result.hit_rate = db->GetStats().block_cache_stats.HitRate();
  if (workload == Workload::kMissing) result.bytes_per_op = kKeyBytes;
  if (workload == Workload::kScan) {
    result.records_per_op = kScanLimit;
    result.bytes_per_op *= kScanLimit;
  }
  Check(db->Close());
  return result;
}

void Ratio(double numerator, double denominator) {
  if (denominator > 0.0) std::cout << numerator / denominator << 'x';
  else std::cout << "n/a";
}

void Print(const std::vector<Result>& results, std::uint64_t seed, bool small) {
  std::cout << "# NexusKV storage benchmark\n\nseed=" << seed
            << ", scale=" << (small ? "small" : "default")
            << ", key=16B, value=128B, block=4096B, cache_shards=16\n\n"
            << "small 的数据量与操作数均为 default 的 1/10；Scan 每次始终返回 100 条。\n\n"
            << "MB/s 使用十进制逻辑字节数：读写为 key+value，缺失查询仅计 key，"
               "扫描计全部返回记录；不代表物理磁盘带宽。\n\n"
            << "热点请求精确 80% 落在 10% 热键；读基准经 Flush+Compact 后重开，"
               "应用缓存从空开始，内核页缓存未清除。Bloom 两组均关闭块缓存。\n\n"
            << "总耗时含采样与校验；Put 分位数不含末尾 Flush，周期写总耗时包含该 Flush。"
               "us/record 为扫描总耗时除以实际返回条数。\n\n"
            << "| Benchmark | ops | ms | ops/sec | MB/s | P50 us | P95 us | P99 us"
               " | HitRate | us/record | Final Flush ms |\n"
            << "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n"
            << std::fixed << std::setprecision(3);
  for (const auto& result : results) {
    std::cout << "| " << result.name << " | " << result.us.size() << " | " << result.ms
              << " | " << result.Qps()
              << " | " << result.Qps() * static_cast<double>(result.bytes_per_op) / 1e6
              << " | " << result.P(50U) << " | " << result.P(95U) << " | " << result.P(99U) << " | ";
    if (result.hit_rate >= 0.0) std::cout << result.hit_rate * 100.0 << '%';
    else std::cout << '-';
    std::cout << " | ";
    if (result.records_per_op == kScanLimit)
      std::cout << result.ms * 1000.0 /
          (static_cast<double>(result.us.size()) * static_cast<double>(kScanLimit));
    else std::cout << '-';
    std::cout << " | " << result.flush_ms << " |\n";
  }
  std::cout << "\n加速比：QPS 为后者/前者，延迟为前者/后者；大于 1 表示提升。\n\n"
            << "| Comparison | QPS speedup | P50 speedup | P95 speedup | P99 speedup |\n"
            << "|---|---:|---:|---:|---:|\n";
  for (std::size_t i = 0; i < 6U; i += 2U) {
    const auto& baseline = results[i];
    const auto& candidate = results[i + 1U];
    std::cout << "| " << baseline.name << " → " << candidate.name << " | ";
    Ratio(candidate.Qps(), baseline.Qps());
    for (const std::size_t percent : {50U, 95U, 99U}) {
      std::cout << " | ";
      Ratio(baseline.P(percent), candidate.P(percent));
    }
    std::cout << " |\n";
  }
}
}  // 匿名命名空间

int main(int argc, char* argv[]) {
  try {
    std::uint64_t seed = 1096U;
    bool small = false;
    for (int i = 1; i < argc; ++i) {
      const std::string_view argument(argv[i]);
      if (argument.substr(0U, 7U) == "--seed=") {
        const auto number = argument.substr(7U);
        const auto parsed = std::from_chars(number.data(), number.data() + number.size(), seed);
        if (parsed.ec != std::errc{} || parsed.ptr != number.data() + number.size())
          throw std::invalid_argument("--seed 需要无符号 64 位整数");
      } else if (argument == "--scale=small") small = true;
      else if (argument == "--scale=default") small = false;
      else throw std::invalid_argument("用法: nexuskv_storage_bench [--seed=<n>] [--scale=small|default]");
    }
    const std::size_t divisor = small ? 10U : 1U;
    auto options = Options();
    std::vector<Result> results;
    options.wal_sync_policy = WalSyncPolicy::kSyncEveryWrite;
    results.push_back(Write("Write_SyncEveryWrite", 2000U / divisor, options));
    options.wal_sync_policy = WalSyncPolicy::kPeriodicFlush;
    results.push_back(Write("Write_PeriodicFlush", 50000U / divisor, options));
    results.push_back(Read("BlockCache_OFF", options, 20000U / divisor,
                           20000U / divisor, seed, Workload::kHot));
    options.block_cache_bytes = 16U * 1024U * 1024U;
    results.push_back(Read("BlockCache_ON", options, 20000U / divisor,
                           20000U / divisor, seed, Workload::kHot));
    options.block_cache_bytes = 0U;
    options.bloom_bits_per_key = 0U;
    results.push_back(Read("BloomFilter_OFF", options, 30000U / divisor,
                           30000U / divisor, seed, Workload::kMissing));
    options.bloom_bits_per_key = 10U;
    results.push_back(Read("BloomFilter_ON", options, 30000U / divisor,
                           30000U / divisor, seed, Workload::kMissing));
    results.push_back(Read("Scan_100", options, 20000U / divisor,
                           2000U / divisor, seed, Workload::kScan));
    Print(results, seed, small);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "基准失败: " << error.what() << '\n';
    return 1;
  }
}
