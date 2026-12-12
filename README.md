# NexusKV

[![CI](https://github.com/orangejuice105/NexusKV/actions/workflows/ci.yml/badge.svg)](https://github.com/orangejuice105/NexusKV/actions/workflows/ci.yml)
![C++17](https://img.shields.io/badge/C%2B%2B-17-blue.svg)
![Platform](https://img.shields.io/badge/Platform-Linux-lightgrey.svg)
![Protocol](https://img.shields.io/badge/Protocol-Redis%20RESP2-red.svg)
![Consensus](https://img.shields.io/badge/Consensus-Raft-orange.svg)

**NexusKV** 是一个基于 C++17 编写、无第三方重量级运行时依赖的**分布式持久化 Key-Value 存储引擎**。对外兼容 **Redis RESP2** 协议，底层由自研 **LSM-Tree 存储引擎**、**Multi-Reactor 网络层**与 **Raft 强一致多副本**组成，既可作为独立数据库集群部署，也可作为轻量 C++17 嵌入式存储库直接集成。

---

## 为什么做 NexusKV

在构建高吞吐持久化 KV 服务时，常见方案往往面临两难：

- **纯内存 KV（如 Redis）**：读写延迟极低，但数据容量受限于昂贵的物理内存，且默认的异步主从复制在主节点故障切换时存在丢失已确认写入的风险。
- **重型磁盘分布式 KV（如 TiKV / Kvrocks）**：通常耦合庞大的外部基础设施栈（RocksDB、Boost、gRPC、Protobuf 等），在中小规模场景或需要深度定制存储与复制链路时，编译、部署与跨层排障成本偏高。

**NexusKV** 希望用约 2 万行结构清晰、完全自包含的 C++17 代码，在**零外部运行时依赖**的前提下同时满足三个核心目标：

1. **超越内存容量的持久化写入**：以顺序写优先的 LSM-Tree 落盘，并通过 WAL 与崩溃恢复保证已确认数据不丢失。
2. **无缝接入 Redis 生态**：原生解析二进制安全 RESP2 协议与 Pipeline 流水线，无需定制客户端即可使用 `redis-cli` 或任意语言 Redis SDK 直连。
3. **强一致与自动容灾**：通过 Raft 多数派提交消除异步主从丢数隐患，支持自动选主、故障切换与防脑裂。

---

## 实际效果

- **开箱即用的单机与 3 节点集群**：支持单机高性能模式与 3 节点 Raft 强一致模式无缝切换；集群模式下向 Follower 写入将返回标准 `-MOVED <leader_host:port>` 重定向，主节点宕机后自动完成选主并持续提供写服务，旧主重启后自动降级为 Follower 并追齐缺失日志。
- **可验证的崩溃安全性**：在掉电丢失未 `fsync` 缓冲、WAL 尾部半写截断、`MANIFEST` 原子切换中断及 `SIGKILL` 强杀子进程等故障场景下，已确认写入零丢失。
- **端到端性能基线**（WSL2 Ubuntu 22.04，AMD Ryzen 9 7940HX，`g++ 11.4.0 -O3`，固定随机种子 `--seed=1096`，详见 [docs/benchmarks.md](docs/benchmarks.md)）：

| 维度 | 测试场景 | 实测吞吐 | P50 延迟 | P99 延迟 | 对比收益 |
| --- | --- | ---: | ---: | ---: | --- |
| **存储写入** | `Write_PeriodicFlush` (128B) | **317,150 ops/s** | 1.45 us | 5.64 us | 较每条 `fdatasync` 提升 **511.9x** |
| **热点点查** | `BlockCache_ON` (16 分片 LRU) | **1,317,101 ops/s** | 0.32 us | 9.99 us | 命中率 96.01%，较无缓存提升 **12.5x** |
| **穿透查询** | `BloomFilter_ON` (10 bits/key) | **4,342,709 ops/s** | 0.09 us | 9.17 us | 过滤约 99% 磁盘读，提升 **42.9x** |
| **范围扫描** | `Scan_100` (每次归并 100 条) | **16,058 scans/s** | 63.48 us | 87.36 us | 231.2 MB/s 逻辑扫描带宽 |
| **TCP 网络** | `PING` / `GET` / `SET` (8 并发, Pipeline=16) | **87.5k / 83.6k / 72.1k QPS** | 1.31 ~ 1.53 ms | 3.72 ~ 5.85 ms | 较 `pipeline=1` 提升 **14.7x ~ 17.9x** |

---

## 核心架构与关键设计

```mermaid
flowchart TB
    Client["Redis Clients (redis-cli / SDK / Pipeline)"]

    subgraph Server["nexuskv_server"]
        subgraph Net["Network & RESP2 Layer (net/)"]
            MR["MainReactor (accept4 / EMFILE Backoff)"]
            SR["SubReactor Pool (epoll / eventfd / TimingWheel)"]
            RP["Streaming RespParser + CommandDispatcher"]
            MR --> SR --> RP
        end

        subgraph Raft["Consensus Layer (raft/)"]
            RN["RaftNode (Election / Replication / ApplierLoop)"]
            RPC["PeerRpc (Reused TcpServer + 20B BinaryFrame)"]
            RLS["RaftLogStore (Atomic raft_meta + raft_log.wal)"]
            RN <--> RPC
            RN --> RLS
        end

        subgraph Storage["LSM-Tree Storage Engine (storage/)"]
            WAL["WriteAheadLog (Masked CRC32C / Dual Sync Policy)"]
            MEM["SkipListMemTable & ImmutableMemTable"]
            SST["Leveled SSTable (BloomFilter + 16-Shard LRU Cache)"]
            VER["VersionSet / Atomic MANIFEST + CompactionWorker"]
            WAL --> MEM --> SST --> VER
        end
    end

    Client <-->|"RESP2 TCP"| MR
    RP -->|"WriteHandler (Cluster SET/DEL & -MOVED)"| RN
    RP -->|"GET / SCAN / Standalone Writes"| Storage
    RN -->|"Sequential Apply on Quorum Commit"| Storage
    RPC <-->|"BinaryFrame RPC"| Peers["Peer Nodes"]
```

### 1. LSM-Tree 存储内核：顺序写、无锁读快照与安全文件回收
- **写入与崩溃恢复**：所有写入严格遵循 `WAL -> MemTable` 顺序，每条记录采用小端序编码并附 Masked CRC32C 校验；支持 `kSyncEveryWrite`（每条 `fdatasync`）与 `kPeriodicFlush`（字节/时间阈值批量刷盘）两档持久策略。数据目录在打开时获取独占 `LOCK` 文件（进程内 `st_dev/st_ino` 锁表 + 跨进程 `flock`），防止同目录并发打开破坏元数据；重启恢复时仅对确认无后续有效记录的尾部半写执行 `ftruncate` 安全截断，文件中间长度或载荷位翻转则显式报 `Corruption`，杜绝静默丢数。
- **读写分离与引用计数**：`DbEngine::Get` 与 `Scan` 仅在获取 `ReadSnapshot` 时极短暂持锁，拷贝 `active_mem_`、`immutable_mem_` 与不可变 `const Version` 的 `shared_ptr` 及快照序号后立即放锁，后续内存查找与磁盘 I/O 全程无锁。活跃跳表支持单写多读原子发布；后台 `Compaction` 原子切换 `MANIFEST` 后，旧 `SSTable` 在所有历史读者退出、引用计数归零时才物理删除。
- **读放大治理**：采用 `InternalKey(user_key, seq_no 56b, value_type 8b)` 按键升序、序号降序排列，删除以墓碑标记并在最底层 `Compaction` 物理回收防旧值复活；配合每表 `10 bits/key` 双哈希 `BloomFilter` 与 16 分片 `ShardedLruCache`，将热点读与不存在键查询压降至亚微秒级。

### 2. Multi-Reactor 网络层与解耦写通道
- **One-Loop-Per-Thread**：`MainReactor` 专职接收连接并处理 `EMFILE` 退避，轮询派发至 `SubReactor` 线程池。每条连接的读写缓冲区、流式解析器与 `timerfd` 驱动的 $O(1)$ `TimingWheel` 空闲超时均绑定在所属 I/O 线程内串行执行，避免锁竞争与跨线程关连接引发的 UAF。
- **流式二进制安全 RESP2**：`RespParser` 以有限状态机增量解析 Multi-Bulk 与 Inline 协议，按 `$len` 精确读取任意包含 `\0` 与 `\r\n` 的二进制键值，内置参数数与单帧字节上限防御 OOM DoS；`RespServer` 在单次读事件中循环消费粘包/Pipeline 命令并合并回写。
- **可插拔通道、键游标扫描与传输复用**：`CommandDispatcher` 通过 `WriteHandler` 与 `InfoProvider` 回调将写路由和状态观测（`INFO` / `INFO RAFT`）与协议层彻底解耦——单机模式直写 `DbEngine`，集群模式注入 `RaftNode` 回调；`SCAN` 使用带容量上限与 TTL 的键游标表、前缀上界裁剪与 `fill_cache=false`，避免删键跳读与全量扫描污染热点缓存；同时 Raft 内部 `PeerRpcServer` 直接复用底层 `TcpServer`，避免维护两套网络引擎。

### 3. 3 节点 Raft 共识与确定性停机
- **严格共识安全**：持久化存储 `currentTerm`、`votedFor`（`raft_meta.tmp -> Sync -> Rename -> SyncDir` 原子替换）、目录独占 `LOCK` 与 1-based 日志（`raft_log.wal`）。完整实现投票先落盘、日志最新度选举限制、MIT 6.824 冲突快速回退（`conflict_term` / `conflict_index`）、防乱序旧前缀误截断、Raft Figure 8 提交规则及新 Leader 自动提交本任期 `kNoop`（保障全集群重启后无需客户端写入即可收敛）。
- **状态机保护、分批复制与优雅停机**：节点间通过 20 字节定长头 + Masked CRC32C 轻量二进制帧通信，日志复制按条数与字节预算分批发送；已提交日志由独立单线程 `ApplierLoop` 在锁外顺序应用至 `DbEngine`，若存储应用失败则立刻锁存错误并退出 Leader 角色，绝不跳过失败条目继续推进 `last_applied`。集群进程由主线程 `sigwait` 接管退出信号，严格按 `RaftNode::Stop -> RespServer::Stop -> 销毁 Raft -> DbEngine::Close` 顺序退出，既立即唤醒在途写提案防止停机卡顿，又保证网络线程完全退出前不释放回调引用的 Raft 对象。

### 4. 故障注入与全量 Sanitizer 门禁
- 全部存储与 Raft 文件操作均收敛在 `FileSystem` 抽象接口之下；测试套件通过 `FaultInjectionFs` 确定性注入部分写、写/同步 `EIO`、重命名失败与掉电丢页缓存，并结合 `fork() + SIGKILL` 验证真实强杀恢复。
- 全部 **258 项**单元、故障注入与真实 TCP 集群集成测试在 GitHub Actions 中持续执行 **Debug (`-Werror`)**、**ASan + UBSan**、**TSan** 与 **Release (`-O3`)** 四套验证矩阵。

---

## 快速开始

### 环境要求
- Linux / WSL2，`g++ >= 11`（C++17），`cmake >= 3.16`，`make`

### 编译 Release 版本
```bash
git clone https://github.com/orangejuice105/NexusKV.git
cd NexusKV

cmake -S . -B build-release \
  -DCMAKE_BUILD_TYPE=Release \
  -DNEXUSKV_BUILD_TESTS=OFF \
  -DNEXUSKV_WERROR=ON
cmake --build build-release -j"$(nproc)"
```

### 单机模式运行与交互
```bash
./build-release/nexuskv_server \
  --host=127.0.0.1 --port=6379 --data-dir=./nexuskv_data \
  --io-threads=4 --wal-sync=periodic
```

使用 `redis-cli`（或任意 Redis 客户端）直连：
```bash
$ redis-cli -h 127.0.0.1 -p 6379
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET service:timeout 3000 SYNC
OK
127.0.0.1:6379> GET service:timeout
"3000"
127.0.0.1:6379> SCAN 0 MATCH service:* COUNT 10
1) "0"
2) 1) "service:timeout"
127.0.0.1:6379> DEL service:timeout
(integer) 1
```

### 运行 3 节点 Raft 集群

**方式一：Docker Compose 一键启动（推荐）**
```bash
docker compose -f deploy/docker-compose.yml up --build
```
容器自动构建并拉起 `node1` / `node2` / `node3`，宿主机分别暴露 RESP 端口 `6379` / `6380` / `6381` 与持久化数据卷。向 Follower 发送写命令将返回 `-MOVED 127.0.0.1:<leader_port>`，手动 `docker stop` 主节点可观察自动切主与后续写入持续成功。

**方式二：本机启动 3 进程集群**
```bash
PEERS="1:127.0.0.1:7379:127.0.0.1:6379,2:127.0.0.1:7380:127.0.0.1:6380,3:127.0.0.1:7381:127.0.0.1:6381"

./build-release/nexuskv_server --node-id=1 --host=127.0.0.1 --port=6379 \
  --raft-port=7379 --client-addr=127.0.0.1:6379 --data-dir=./data_n1 --peers="$PEERS"

./build-release/nexuskv_server --node-id=2 --host=127.0.0.1 --port=6380 \
  --raft-port=7380 --client-addr=127.0.0.1:6380 --data-dir=./data_n2 --peers="$PEERS"

./build-release/nexuskv_server --node-id=3 --host=127.0.0.1 --port=6381 \
  --raft-port=7381 --client-addr=127.0.0.1:6381 --data-dir=./data_n3 --peers="$PEERS"
```

---

## 作为嵌入式 C++17 存储库使用

除独立服务外，也可直接链接静态库 `NexusKV::nexuskv` 在进程内使用单机 LSM-Tree 引擎：

```cpp
#include <iostream>
#include <memory>
#include <string>

#include "nexuskv/storage/db_engine.h"

int main() {
  nexuskv::DbOptions options;
  options.wal_sync_policy = nexuskv::WalSyncPolicy::kSyncEveryWrite;

  std::unique_ptr<nexuskv::DbEngine> db;
  auto status = nexuskv::DbEngine::Open("./my_db", options, &db);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }

  status = db->Put("user:1001", "alice");
  std::string value;
  if (status.ok() && db->Get("user:1001", &value).ok()) {
    std::cout << value << '\n';
  }
  return db->Close().ok() ? 0 : 1;
}
```

---

## 测试、Sanitizers 与压测复现

```bash
# Debug + -Werror 全量 258 项测试
cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug -DNEXUSKV_WERROR=ON
cmake --build build-debug -j"$(nproc)"
ctest --test-dir build-debug --output-on-failure

# Release -O3 + -Werror 全量测试与压测
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release -DNEXUSKV_BUILD_TESTS=ON -DNEXUSKV_WERROR=ON
cmake --build build-release -j"$(nproc)"
ctest --test-dir build-release --output-on-failure

# ASan + UBSan 内存安全与未定义行为检查
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug \
  -DNEXUSKV_ENABLE_ASAN=ON -DNEXUSKV_ENABLE_UBSAN=ON -DNEXUSKV_WERROR=ON
cmake --build build-asan -j"$(nproc)"
ctest --test-dir build-asan --output-on-failure

# TSan 数据竞争与锁序检查（高熵 ASLR 内核下通过进程级 setarch -R 运行）
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug \
  -DNEXUSKV_ENABLE_TSAN=ON -DNEXUSKV_WERROR=ON
cmake --build build-tsan -j"$(nproc)"
setarch "$(uname -m)" -R ctest --test-dir build-tsan --output-on-failure

# 复现单机存储微基准与 TCP RESP 压测
./build-release/nexuskv_storage_bench --seed=1096 --scale=default
python3 benchmarks/resp_bench.py --host=127.0.0.1 --port=6379 --clients=8 --seed=1096
```

---

## 当前边界与非目标

为了保持内核精简与行为可预期，NexusKV 刻意限定了如下边界：

- **命令子集**：聚焦核心二进制安全 KV 操作（`PING` / `SET [SYNC]` / `GET` / `DEL` / `SCAN` / `INFO` / `COMMAND` / `CLIENT` / `QUIT`），不支持 Redis 复杂数据结构（Hash / List / ZSet / Stream）、键过期（TTL）与 Lua 脚本。
- **静态集群与日志形态**：面向固定奇数节点静态集群，暂未实现动态成员变更（Joint Consensus）、Raft Snapshot 日志压缩与多 Raft 分片水平扩展。
- **传输安全**：面向受控内网环境，暂未集成 TLS 加密与 ACL 鉴权。

---

## 文档索引

- [架构设计规范](docs/design.md) — 磁盘文件格式、并发锁序、网络协议与 Raft 契约定义
- [性能压测报告](docs/benchmarks.md) — 存储引擎微基准与 TCP RESP 端到端压测明细与复现命令
