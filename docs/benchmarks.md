# NexusKV 性能压测基线记录

> 本文档记录 Phase 1（单机 LSM-Tree 微基准）与 Phase 2（RESP 网络端到端压测）的真实 WSL2 实测基线，所有测试均可按固定随机种子 `1096` 与对应命令一键复现。

---

## 一、Phase 1 单机存储引擎微基准（M1.7）

### 1.1 测试环境与复现命令
- **操作系统 / 内核**：WSL2 Ubuntu 22.04（`Linux 6.6.114.1-microsoft-standard-WSL2`）
- **CPU**：`AMD Ryzen 9 7940HX with Radeon Graphics`（32 逻辑线程）
- **编译器与模式**：`g++ 11.4.0`（C++17，`Release -O3 -Werror`）
- **参数配置**：`seed=1096`、`key=16B`、`value=128B`、`block_size=4096B`、`block_cache_shards=16`
- **复现命令**：
  ```bash
  cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release -DNEXUSKV_BUILD_TESTS=OFF -DNEXUSKV_WERROR=ON
  cmake --build build-release -j"$(nproc)"
  ./build-release/nexuskv_storage_bench --seed=1096 --scale=default
  ```

### 1.2 实测指标汇总

| 测试场景 | 操作数 (ops) | 总耗时 (ms) | 吞吐 (ops/sec) | 逻辑带宽 (MB/s) | P50 (us) | P95 (us) | P99 (us) | 缓存命中率 | 备注 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `Write_SyncEveryWrite` | 2,000 | 3,228.15 | 619.55 | 0.089 | 1,210.96 | 1,674.40 | 17,186.32 | - | 每条真实 `fdatasync` |
| `Write_PeriodicFlush` | 50,000 | 157.65 | 317,149.92 | 45.670 | 1.45 | 3.58 | 5.64 | - | 1 MiB / 100 ms 批量刷盘（末尾 Flush 43.86 ms） |
| `BlockCache_OFF` | 20,000 | 190.18 | 105,164.36 | 15.144 | 9.03 | 11.25 | 14.90 | 0.00% | 80/20 热点点查，关闭应用块缓存 |
| `BlockCache_ON` | 20,000 | 15.19 | 1,317,101.46 | 189.663 | 0.32 | 0.75 | 9.99 | 96.01% | 16 MiB 16 分片 LRU 块缓存 |
| `BloomFilter_OFF` | 30,000 | 296.67 | 101,122.99 | 1.618 | 9.45 | 10.97 | 17.73 | - | 不存在键点查，关闭块缓存与布隆过滤器 |
| `BloomFilter_ON` | 30,000 | 6.91 | 4,342,709.24 | 69.483 | 0.09 | 0.13 | 9.17 | - | 10 bits/key 布隆过滤器（关闭块缓存） |
| `Scan_100` | 2,000 | 124.55 | 16,058.16 | 231.237 | 63.48 | 72.92 | 87.36 | - | 每次顺序归并 100 条（`0.623 us/record`） |

### 1.3 关键组件优化收益对比

| 对比维度 | QPS 加速比 | P50 延迟加速比 | P95 延迟加速比 | P99 延迟加速比 | 工程结论 |
| --- | ---: | ---: | ---: | ---: | --- |
| `WalSyncPolicy` (`SyncEveryWrite` → `PeriodicFlush`) | **511.90x** | **834.00x** | **468.10x** | **3047.22x** | 批量刷盘消除单次落盘 IO 瓶颈，适合高吞吐场景；金融/强一致场景切回 `SyncEveryWrite` |
| `ShardedLruCache` (`OFF` → `ON`, 16 分片) | **12.52x** | **28.13x** | **14.98x** | **1.49x** | 96.01% 热点命中率直接免除 `pread` 与 CRC32/结构校验，P50 降至 `321 ns` |
| `BloomFilter` (`OFF` → `ON`, 10 bits/key) | **42.95x** | **104.98x** | **83.74x** | **1.94x** | 拦截 ~99% 不存在键磁盘探测，P50 降至 `90 ns`；P99 反映约 1% 假阳性回盘 |

---

## 二、Phase 2 端到端 TCP RESP 网络压测基线（M2.3）

### 2.1 测试环境与复现命令
- **服务端**：`./build-release/nexuskv_server --host=127.0.0.1 --port=16379 --data-dir=<tmp> --io-threads=4 --wal-sync=periodic --idle-timeout-ms=60000`
- **客户端**：`python3 benchmarks/resp_bench.py --host=127.0.0.1 --port=16379 --clients=8 --seed=1096 --value-size=128`（8 并发线程原生 TCP RESP2 协议，支持同时用官方 `redis-cli` / `redis-benchmark` 直连）

### 2.2 `pipeline=1` vs `pipeline=16` 实测对比

| 命令 | 并发连接 | Pipeline 深度 | 总请求数 | 耗时 (ms) | 吞吐 (QPS) | P50 (ms) | P95 (ms) | P99 (ms) | Pipeline 加速比 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `PING` | 8 | 1 | 20,000 | 4,086.22 | 4,895 | 1.503 | 3.037 | 3.853 | 1.00x |
| `PING` | 8 | 16 | 40,000 | 457.09 | **87,510** | 1.314 | 2.768 | 3.715 | **17.88x** |
| `SET` (128B) | 8 | 1 | 20,000 | 4,083.13 | 4,898 | 1.498 | 3.055 | 3.965 | 1.00x |
| `SET` (128B) | 8 | 16 | 40,000 | 554.73 | **72,107** | 1.534 | 3.320 | 5.848 | **14.72x** |
| `GET` (128B) | 8 | 1 | 20,000 | 3,781.25 | 5,289 | 1.384 | 2.833 | 3.685 | 1.00x |
| `GET` (128B) | 8 | 16 | 40,000 | 478.60 | **83,576** | 1.360 | 2.940 | 3.849 | **15.80x** |

- 服务端在收到 `SIGTERM` 后经 `signalfd` 优雅刷盘退出，退出码 `0`。
- 注：客户端为纯 Python 3 线程受限于单进程 GIL，若改用原生 C 客户端（如 `redis-benchmark`）端到端 QPS 仍可显著提升。
