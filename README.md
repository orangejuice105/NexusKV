# NexusKV

**NexusKV** 是一个从零构建的 **C++17 分布式持久化 LSM-Tree KV 存储引擎**，对外兼容 **Redis RESP2 协议**（支持 `redis-cli` / `redis-benchmark` 与原生 TCP 客户端直连），内部采用 **3 节点 Raft 强一致共识集群**，全栈严格对标工业界标杆设计：

- **Phase 1 存储内核（`storage/`）**：对标 **Google LevelDB / Meta RocksDB**
- **Phase 2 网络接入层（`net/`）**：对标 **Muduo Multi-Reactor** + **Apache Kvrocks / Pika**
- **Phase 3 分布式共识层（`raft/`）**：对标 **TiKV / Etcd / MIT 6.824 Raft Figure 2 & 8**

全项目 100% 源码与测试附带中文工程注释与流程图解文档，全部 **242 个单元 / 故障注入 / 真实 TCP 集成测试** 均在 `Debug (-Werror)`、`ASan + UBSan (-Werror)`、`TSan (-Werror)` 三套构建矩阵下 100% 通过。

---

## 一、整体架构

```mermaid
flowchart TB
    Client["客户端 (redis-cli / resp_bench.py / RESP2 TCP)"]

    subgraph Node["NexusKV 节点 (nexuskv_server)"]
        subgraph Net["Phase 2: Multi-Reactor + RESP2 网络层"]
            MR["MainReactor (accept4 + EMFILE 退避 + signalfd)"]
            SR["SubReactor 线程池 (epoll + eventfd + O(1) TimingWheel)"]
            RP["流式 RespParser + CommandDispatcher"]
            MR --> SR --> RP
        end

        subgraph Raft["Phase 3: Raft 分布式共识层 (集群模式)"]
            RN["RaftNode (选主 / 复制 / Figure 8 提交 / ApplierLoop)"]
            RPC["PeerRpcServer (复用 TcpServer) + PeerRpcClient (BinaryFrame + CRC32C)"]
            RLS["RaftLogStore (原子 raft_meta + 1-based raft_log.wal)"]
            RN <--> RPC
            RN --> RLS
        end

        subgraph Storage["Phase 1: 单机持久化 LSM-Tree 存储引擎"]
            WAL["WriteAheadLog (Masked CRC32C + 双刷盘策略 + 尾部半写截断)"]
            MEM["SkipListMemTable (锁自由多读 + ImmutableMemTable + Write Stall)"]
            SST["分层 SSTable (DataBlock + BloomFilter + 16 分片 ShardedLruCache)"]
            VER["VersionSet / MANIFEST (引用计数安全删旧文件 + CompactionWorker)"]
            WAL --> MEM --> SST --> VER
        end
    end

    Client <-->|"RESP2 TCP (PING/SET/GET/DEL/SCAN/INFO)"| MR
    RP -->|"集群 SET/DEL -> WriteHandler / Follower 返回 -MOVED"| RN
    RP -->|"GET/SCAN 或单机写"| Storage
    RN -->|"多数派提交后顺序 Apply"| Storage
    RPC <-->|"轻量 20B 头二进制帧 TCP"| Peers["其余 Raft 节点 (Node 2 / Node 3)"]
```

---

## 二、核心工程亮点

### Phase 1：单机持久化 LSM-Tree 存储引擎
- **LevelDB 原教旨编码**：`InternalKey(user_key, seq_no 56b, value_type 8b)`、Castagnoli `CRC32C` + `Mask/Unmask`、8 字节零堆分配成功路径 `Status`。
- **可故障注入抽象（`FileSystem` / `FaultInjectionFs`）**：支持模拟部分写、`EIO`、未 `fsync` 掉电丢缓存、`rename` 失败以及真实 `fork() + kill(SIGKILL)` 子进程强杀恢复测试。
- **高吞吐读优化**：`10 bits/key` 双哈希 `BloomFilter`、16 分片 `ShardedLruCache` 块缓存、无锁读快照（`shared_ptr` 固定活跃/冻结内存表与 `Version` 生命周期，读零阻塞写）。
- **后台刷盘与分层合并**：L0 传递重叠扩展、L1..Ln 10x 阈值评分选层、Trivial Move、K 路最小堆归并、最底层墓碑物理 GC、原子 `MANIFEST` 提交后按引用计数安全删除旧 SSTable。

### Phase 2：Multi-Reactor 网络层与 Redis RESP2 协议
- **One-Loop-Per-Thread**：`epoll_create1(EPOLL_CLOEXEC)` + `eventfd` 跨线程无锁唤醒 + `timerfd` 驱动 $O(1)$ `TimingWheel` 自动清理空闲连接。
- **工程防线**：`accept4` + `TCP_NODELAY` + `EMFILE` 退避恢复 + 慢连接输出缓冲上限保护 + 回调自删 `shared_ptr` 防 UAF + `signalfd` 优雅退出。
- **二进制安全流式 RESP2**：支持 Multi-Bulk 与 Inline 协议、任意 `\0` 二进制键值、Pipeline 批量合并回写，兼容 `PING` / `SET [SYNC]` / `GET` / `DEL` / `SCAN` / `INFO` / `COMMAND` / `CLIENT` / `QUIT`。

### Phase 3：3 节点 Raft 分布式集群
- **协议复用与零耦合**：`PeerRpcServer` 直接复用 `TcpServer`，传输 `Magic("NXRF") + Version + MsgType + RequestId + BodyLen + Payload + MaskedCRC32C` 轻量二进制帧；`RaftNode::MakeRespWriteHandler()` 无缝接入 `RespServer`。
- **严格共识安全**：持久化 `currentTerm` / `votedFor` / 1-based 日志；完整实现投票先落盘、日志最新度检查、MIT 6.824 冲突快速回退、Figure 8 仅当前任期带动提交、防短旧 RPC 误截断与 Follower `-MOVED <leader_addr>` 重定向。
- **端到端容灾验证**：自动验证 3 节点真实 TCP 复制、Follower `-MOVED`、杀主后自动重选并继续提供写服务、旧主重启自动以 Follower 追齐且零脑裂、1/3 少数派拒绝提交。

---

## 三、真实性能压测基线

测试环境：WSL2 Ubuntu 22.04、`g++ 11.4.0`（`Release -O3 -Werror`）、固定随机种子 `--seed=1096`（完整复现命令与明细见 [`docs/benchmarks.md`](docs/benchmarks.md)）。

### Phase 1 单机存储微基准（`nexuskv_storage_bench`）

| 场景 | 吞吐 (ops/sec) | P50 延迟 | P99 延迟 | 对比加速比 |
| --- | ---: | ---: | ---: | ---: |
| `Write_SyncEveryWrite` | 619.55 | 1,210.96 us | 17,186.32 us | 基线（每条真实 `fdatasync`） |
| `Write_PeriodicFlush` | **317,149.92** | **1.45 us** | **5.64 us** | **511.90x QPS** |
| `BlockCache_OFF` (80/20 热点) | 105,164.36 | 9.03 us | 14.90 us | 基线 |
| `BlockCache_ON` (16 分片 LRU) | **1,317,101.46** | **0.32 us** | **9.99 us** | **12.52x QPS**（命中率 96.01%） |
| `BloomFilter_OFF` (不存在键) | 101,122.99 | 9.45 us | 17.73 us | 基线 |
| `BloomFilter_ON` (10 bits/key) | **4,342,709.24** | **0.09 us** | **9.17 us** | **42.95x QPS** |
| `Scan_100` (每次归并 100 条) | 16,058.16 | 63.48 us | 87.36 us | 231.24 MB/s 逻辑带宽 |

### Phase 2 端到端 TCP RESP 压测（8 并发连接，`benchmarks/resp_bench.py`）

| 命令 | Pipeline=1 QPS | Pipeline=16 QPS | Pipeline=16 P99 | Pipeline 加速比 |
| --- | ---: | ---: | ---: | ---: |
| `PING` | 4,895 | **87,510** | 3.715 ms | **17.88x** |
| `SET` (128B) | 4,898 | **72,107** | 5.848 ms | **14.72x** |
| `GET` (128B) | 5,289 | **83,576** | 3.849 ms | **15.80x** |

---

## 四、编译与全套 Sanitizer 验收

依赖：Linux / WSL2、`g++ >= 11`（C++17）、`cmake >= 3.16`、`make`（GoogleTest 若本机未安装将自动拉取 `v1.14.0`）。

```bash
# 1. Debug + 严格 -Werror + 全套 242 项测试
cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug -DNEXUSKV_WERROR=ON
cmake --build build-debug -j"$(nproc)"
ctest --test-dir build-debug --output-on-failure

# 2. ASan + UBSan 内存泄漏与未定义行为检查
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug \
  -DNEXUSKV_ENABLE_ASAN=ON -DNEXUSKV_ENABLE_UBSAN=ON -DNEXUSKV_WERROR=ON
cmake --build build-asan -j"$(nproc)"
ctest --test-dir build-asan --output-on-failure

# 3. TSan 数据竞争与死锁检查（高熵 ASLR 内核下用进程级 setarch -R 运行）
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug \
  -DNEXUSKV_ENABLE_TSAN=ON -DNEXUSKV_WERROR=ON
cmake --build build-tsan -j"$(nproc)"
setarch "$(uname -m)" -R ctest --test-dir build-tsan --output-on-failure

# 4. Release (-O3) 生产二进制与微基准
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release \
  -DNEXUSKV_BUILD_TESTS=OFF -DNEXUSKV_WERROR=ON
cmake --build build-release -j"$(nproc)"
./build-release/nexuskv_storage_bench --seed=1096 --scale=default
```

---

## 五、快速运行指南

### 1. 单机模式启动
```bash
./build-release/nexuskv_server \
  --host=127.0.0.1 --port=6379 --data-dir=./nexuskv_data \
  --io-threads=4 --wal-sync=periodic
```

使用 `redis-cli` 或内置 Python 压测脚本直连：
```bash
redis-cli -h 127.0.0.1 -p 6379 SET hello nexuskv
redis-cli -h 127.0.0.1 -p 6379 GET hello
python3 benchmarks/resp_bench.py --host=127.0.0.1 --port=6379 --clients=8 --seed=1096
```

### 2. 本地启动 3 节点 Raft 集群
在 3 个终端分别运行（同一份 `--peers` 列表，各节点自动跳过自身 ID）：
```bash
PEERS="1:127.0.0.1:7379:127.0.0.1:6379,2:127.0.0.1:7380:127.0.0.1:6380,3:127.0.0.1:7381:127.0.0.1:6381"

# 节点 1
./build-release/nexuskv_server --node-id=1 --host=127.0.0.1 --port=6379 \
  --raft-port=7379 --client-addr=127.0.0.1:6379 --data-dir=./data_n1 --peers="$PEERS"

# 节点 2
./build-release/nexuskv_server --node-id=2 --host=127.0.0.1 --port=6380 \
  --raft-port=7380 --client-addr=127.0.0.1:6380 --data-dir=./data_n2 --peers="$PEERS"

# 节点 3
./build-release/nexuskv_server --node-id=3 --host=127.0.0.1 --port=6381 \
  --raft-port=7381 --client-addr=127.0.0.1:6381 --data-dir=./data_n3 --peers="$PEERS"
```

### 3. Docker Compose 一键拉起 3 节点集群
```bash
docker compose -f deploy/docker-compose.yml up --build
```
宿主机分别暴露 RESP 端口 `6379`、`6380`、`6381` 与持久化数据卷 `node1_data`~`node3_data`。

---

## 六、项目目录与学习导读地图

| 文档 | 内容说明 |
| --- | --- |
| [`docs/design.md`](docs/design.md) | 完整架构设计规范与三阶段里程碑定义 |
| [`docs/progress_log.md`](docs/progress_log.md) | M1.1a ~ M3.4 每一小步的交付清单与 WSL2 三套 Sanitizer 验收存档 |
| [`docs/benchmarks.md`](docs/benchmarks.md) | Phase 1 存储微基准与 Phase 2 TCP RESP 压测基线报告 |
| [`docs/guides/m1_1a_foundation.md`](docs/guides/m1_1a_foundation.md) | 导读：CMake、`Status`、`DbOptions`、`CRC32C` |
| [`docs/guides/m1_1bc_infra_and_fs.md`](docs/guides/m1_1bc_infra_and_fs.md) | 导读：`AsyncLogger`、`BoundedThreadPool`、`FileSystem`/`FaultInjectionFs` |
| [`docs/guides/m1_2_wal.md`](docs/guides/m1_2_wal.md) | 导读：预写日志格式、双刷盘策略与崩溃截尾恢复 |
| [`docs/guides/m1_3_memtable.md`](docs/guides/m1_3_memtable.md) | 导读：`InternalKey` 排序规则与锁自由多读 `SkipListMemTable` |
| [`docs/guides/m1_4_sstable.md`](docs/guides/m1_4_sstable.md) | 导读：`BloomFilter` 与 `SSTable` 磁盘文件结构 |
| [`docs/guides/m1_5_block_cache.md`](docs/guides/m1_5_block_cache.md) | 导读：16 分片 `ShardedLruCache` 块缓存与防热点竞争 |
| [`docs/guides/phase1_storage_engine.md`](docs/guides/phase1_storage_engine.md) | 导读：Phase 1 完整写/读/刷盘/Compaction 闭环全图 |
| [`docs/guides/phase2_network_resp.md`](docs/guides/phase2_network_resp.md) | 导读：Phase 2 Multi-Reactor + `TimingWheel` + 流式 RESP2 全图 |
| [`docs/guides/phase3_raft_cluster.md`](docs/guides/phase3_raft_cluster.md) | 导读：Phase 3 3 节点 Raft 选举、复制、`-MOVED` 与杀主切主全图 |
