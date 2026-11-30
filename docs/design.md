# NexusKV 架构设计规范

> **项目定位**：基于 **C++17 / Linux (WSL2)** 自研的、**兼容 Redis RESP 协议的分布式持久化 Key-Value 存储引擎**（LSM-Tree 存储内核 + Multi-Reactor 网络接入 + 3 节点 Raft 强一致集群）。
> **工程理念**：Spec 驱动开发、确定性故障注入、ASan/TSan/UBSan 零报错门禁、可复现的压测基线。

---

## 1. 设计目标与明确边界（Goals & Non-Goals）

### 1.1 核心目标（Goals）
1. **单机存储内核（Phase 1）**：实现经典 LevelDB/RocksDB 精简模型——`WAL` 预写日志、跳表 `MemTable`、`ImmutableMemTable`、分层有序 `SSTable`（含 `BloomFilter` 与 `ShardedLruCache`）、后台 `Compaction` 与原子 `MANIFEST` 元数据管理。
2. **崩溃恢复与故障注入闭环**：支持可配置 WAL 刷盘模式（严格 `fsync` / 批量刷盘），记录带 `CRC32` 校验；通过可注入故障的 `FileSystem` 抽象，验证写盘中断、尾部半写截断、强杀进程后的零丢失恢复。
3. **高性能网络与 Redis 生态兼容（Phase 2）**：复用升级现有 `Logger` 与有界 `ThreadPool`，将单线程 `epoll` 进化为 **Multi-Reactor + 时间轮超时管理**，解析 **Redis RESP 协议子集**，支持官方 `redis-cli` 交互与 `redis-benchmark` 压测。
4. **分布式强一致高可用（Phase 3）**：复用自研 Multi-Reactor + 轻量定长二进制帧实现 3 节点 **Raft 集群**（Leader 选举、日志复制、防脑裂、节点故障自动切换与数据一致验证）。

### 1.2 明确不做的事情（Non-Goals）
- 不实现复杂 Redis 数据结构（如 Hash / List / ZSet / Stream / Lua 脚本），专注 string KV 核心操作（`PING` / `SET` / `GET` / `DEL` / `SCAN` / `INFO`）。
- 不实现 Raft 动态成员变更（Joint Consensus），固定奇数节点静态集群。
- 不引入重量级外部框架（不依赖 RocksDB、Boost、gRPC、Protobuf），第三方测试仅使用轻量 **GoogleTest**，保证 WSL2 秒级编译与全链路自主可控。

---

## 2. 总体分层架构

```mermaid
flowchart TD
    Client["客户端 (redis-cli / redis-benchmark / 任意 Redis SDK)"]
    subgraph Network["Phase 2: 网络接入层 (Linux epoll)"]
        MainR["MainReactor (accept + signalfd)"]
        SubR["SubReactor 线程池 (eventfd + TimingWheel)"]
        Resp["RespParser (流式解析 RESP 协议)"]
        Disp["CommandDispatcher (命令路由与统计)"]
    end

    subgraph Consensus["Phase 3: 分布式一致性层 (3 节点集群)"]
        Raft["RaftNode (选举 / 心跳 / AppendEntries)"]
        PeerRpc["PeerRpcClient & Server (自研二进制帧通信)"]
        RaftLog["RaftLogStore (Term / VotedFor / Log 持久化)"]
    end

    subgraph Storage["Phase 1: 单机 LSM-Tree 存储引擎"]
        Engine["DbEngine (统一读写与锁协调)"]
        WAL["WriteAheadLog (CRC32 + 可配置 fsync)"]
        Mem["SkipListMemTable & ImmutableMemTable"]
        Cache["ShardedLruCache (分片数据块缓存)"]
        SST["L0..Ln SSTable (DataBlock + Index + BloomFilter)"]
        Comp["CompactionWorker (后台分层合并)"]
        Man["Manifest & VersionSet (原子版本元数据)"]
    end

    subgraph Common["复用与升级的基础设施"]
        Log["AsyncLogger (复用升级自 Logger)"]
        Pool["BoundedThreadPool (复用升级自 ThreadPool)"]
        FS["FileSystem & FaultInjectionFs (故障注入抽象)"]
    end

    Client --> MainR
    MainR --> SubR
    SubR --> Resp
    Resp --> Disp
    Disp --> Raft
    Disp --> Engine
    Raft --> PeerRpc
    Raft --> RaftLog
    Raft --> Engine
    Engine --> WAL
    Engine --> Mem
    Engine --> Cache
    Cache --> SST
    Mem --> Comp
    Comp --> SST
    Comp --> Man
    WAL --> FS
    SST --> FS
    Man --> FS
    Comp --> Pool
    Engine --> Log
```

---

## 3. 仓库目录结构

```text
NexusKV/
├── CMakeLists.txt                  # C++17、GoogleTest、ASan/TSan/UBSan 开关
├── .gitignore
├── .github/workflows/ci.yml        # GitHub Actions 自动编译 + 单测 + 故障测试
├── docs/
│   ├── design.md                   # 本文档（架构规范与协议契约）
│   └── benchmarks.md               # Phase 1~3 压测基线与调优记录
├── include/nexuskv/
│   ├── common/
│   │   ├── status.h                # 统一错误码与 Status 返回值
│   │   ├── options.h               # 引擎/WAL/网络/Raft 配置结构体
│   │   ├── logger.h                # 复用升级自 project2/project3 Logger
│   │   ├── bounded_thread_pool.h   # 复用升级自 project1 ThreadPool（新增有界队列背压）
│   │   ├── crc32.h                 # CRC32 校验工具
│   │   └── file_system.h           # PosixFileSystem 与 FaultInjectionFs 抽象
│   ├── storage/
│   │   ├── internal_key.h          # InternalKey (user_key + seq_no + value_type)
│   │   ├── wal.h                   # WriteAheadLog 写入与崩溃恢复读取
│   │   ├── memtable.h              # SkipListMemTable 与迭代器
│   │   ├── bloom_filter.h          # 轻量布隆过滤器
│   │   ├── block_cache.h           # ShardedLruCache 分片块缓存
│   │   ├── sstable.h               # SstableBuilder 与 SstableReader
│   │   ├── version_set.h           # Manifest 持久化与 SSTable 版本引用计数
│   │   ├── compaction.h            # CompactionWorker 后台合并策略
│   │   └── db_engine.h             # DbEngine 顶层 Put / Get / Delete / Scan 接口
│   ├── net/                        # Phase 2：Multi-Reactor + TimingWheel + RESP
│   └── raft/                       # Phase 3：BinaryFrameCodec + RaftNode
├── src/                            # 与 include/nexuskv/ 一一对应的 .cpp 实现
├── tests/
│   ├── unit/                       # GoogleTest 单元测试（每模块独立用例）
│   ├── fault/                      # 故障注入测试（半写/掉电/杀进程/杀 Leader）
│   └── integration/                # redis-cli 端到端与 3 节点集群集成测试
├── benchmarks/                     # 单机引擎微基准 + redis-benchmark 脚本
└── deploy/                         # Phase 3: Dockerfile & docker-compose.yml (3 节点)
```

---

## 4. Phase 1 深度设计：单机 LSM-Tree 存储引擎

### 4.1 内部键编码与版本模型（`InternalKey`）
- **组成**：`{ user_key (string), seq_no (uint64_t), value_type (uint8_t: kPut=1, kDelete=0) }`
- **排序规则（`InternalKeyComparator`）**：
  1. 先按 `user_key` 字典序**升序**排列；
  2. 同一个 `user_key` 下，按 `seq_no` **降序**排列（保证最新版本永远排在最前面）。
- **删除语义**：`Delete(key)` 写入 `value_type = kDelete` 的墓碑记录；读取命中墓碑返回 `Status::NotFound()`；旧值与墓碑在最底层 `Compaction` 时物理回收。

### 4.2 预写日志格式与崩溃恢复（`WriteAheadLog`）
- **单条记录二进制格式（小端序）**：
  ```text
  +------------+---------------+----------+----------+-----------+-----------+-------+---------+
  | CRC32 (4B) | PayloadLen(4B)| Type(1B) | SeqNo(8B)| KeyLen(4B)| ValLen(4B)|  Key  |  Value  |
  +------------+---------------+----------+----------+-----------+-----------+-------+---------+
  ```
- **可配置刷盘策略（`WalSyncPolicy`）**：
  - `kSyncEveryWrite`：每次写入后立即调用 `fdatasync()`；
  - `kPeriodicFlush`：按配置间隔或累计字节阈值批量 `fdatasync()`。
- **启动恢复协议**：顺序扫描未归档 WAL，验证长度与 `CRC32`；尾部半写/损坏记录经 `ftruncate()` 截断至最后合法偏移并记 `WARN` 日志；文件中间损坏显式返回 `Status::Corruption()`。
- **轮转安全边界**：旧 WAL 仅在对应 `ImmutableMemTable` 落盘 L0 `SSTable` 且 `MANIFEST` 持久化后删除。

### 4.3 内存表与并发控制
- **写入路径**：`write_mu_` 串行分配 `seq_no`、写 WAL、写 `SkipListMemTable`；达 `memtable_max_bytes` 时冻结切换并提交 `FlushImmutableTask` 至 `BoundedThreadPool`（若前一个 `immutable_mem_` 尚未刷完则触发 Write Stall 等待）。
- **读取路径**：短暂持 `meta_mu_` 拷贝 `active_mem_`、`immutable_mem_` 与 `Version` 的 `shared_ptr` 快照后立即放锁，依次查 `active_mem_` → `immutable_mem_` → `L0 SSTables`（新到旧）→ `L1..Ln SSTables`（二分定位）。

### 4.4 SSTable 磁盘结构
```text
+-------------------------------------------------------+
| DataBlock 0..N (~4 KiB: 有序 KV 列表 + Block CRC32 4B)|
| FilterBlock    (BloomFilter 位图 + 哈希函数个数 k)     |
| IndexBlock     (每块最大 InternalKey -> BlockHandle)   |
| Footer (48B)   (index_handle + filter_handle + magic) |
+-------------------------------------------------------+
```
- `BloomFilter`（默认 `10 bits/key`）跳过 99% 不存在键磁盘读；
- `ShardedLruCache`（16 分片 LRU）缓存热 `DataBlock`。

### 4.5 后台合并与故障注入
- `L0` 文件数 `>= 4` 触发 `L0 -> L1` 合并，`L1..Ln` 按 `10x` 阈值分层合并；
- 新 SSTable 全部 `fsync` + `MANIFEST` 原子更新后切换 `VersionSet`，旧文件待读引用归零后安全删除；
- `FileSystem` 抽象支持 `PosixFileSystem` 与 `FaultInjectionFs`（注入部分写、`EIO`、丢弃未 `fsync` 缓冲、重命名失败）。

---

## 5. Phase 2 概要设计：Multi-Reactor + Redis RESP 网络层

- `MainReactor`（`accept` + `signalfd` + `EMFILE` 退避）+ `SubReactor` 线程池（`epoll` + `eventfd` + `TimingWheel` 空闲超时）。
- 流式 `RespParser` 支持 `PING` / `SET` / `GET` / `DEL` / `SCAN` / `INFO`。
- 官方 `redis-cli` 联调 + `redis-benchmark` 吞吐与 P99 压测基线。

---

## 6. Phase 3 概要设计：3 节点 Raft 分布式集群

- 复用 Multi-Reactor + 轻量定长二进制帧（`Magic + Version + MsgType + RequestId + BodyLen + Payload + CRC32`）传输 `RequestVote` 与 `AppendEntries`。
- 持久化 `currentTerm`、`votedFor`、Raft 日志，多数派提交后应用至 `DbEngine`；Follower 对写请求返回 `-MOVED <leader_host:port>`。
- 提供 `deploy/docker-compose.yml` 与杀 Leader 故障切换自动化测试。

---

## 7. Phase 1 开发里程碑（M1.1 ~ M1.7）

| 里程碑 | 交付内容 | 强制验收门禁 |
| --- | --- | --- |
| **M1.1** | CMake + GTest + Sanitizers 骨架；`Status`、`Options`、`Crc32`、`AsyncLogger`、`BoundedThreadPool`、`FileSystem`/`FaultInjectionFs` | 单测全绿 + ASan/TSan/UBSan 零报错 |
| **M1.2** | `WriteAheadLog` 编码、双刷盘策略与崩溃恢复 | 故障注入：尾部半写截断恢复零丢失 + 中间损坏报 Corruption |
| **M1.3** | `InternalKey` 与 `SkipListMemTable` + 迭代器 | 随机读写删、多版本覆盖、并发读 TSan 通过 |
| **M1.4** | `BloomFilter` + `SstableBuilder` / `SstableReader` | 10 万 KV 落盘读回 100% 准确；假阳性率 <= 1.5% |
| **M1.5** | `ShardedLruCache` 16 分片块缓存接入 `SstableReader` | LRU 淘汰、多线程争抢 TSan 通过、命中率统计验证 |
| **M1.6** | `VersionSet/MANIFEST` + `CompactionWorker` + `DbEngine` 闭环 | 多次 Flush/Compaction + 强杀恢复全量准确 |
| **M1.7** | 单机读写压测脚本 + `docs/benchmarks.md` 基线文档 | 输出 BloomFilter / BlockCache / WalSyncPolicy 对比基线 |
