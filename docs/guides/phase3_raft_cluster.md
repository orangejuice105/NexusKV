# Phase 3 流程图解：3 节点 Raft 分布式集群（M3.1 ~ M3.4）

> 本文档用直观的流程图与大白话拆解 NexusKV 的分布式共识层：三台节点如何复用 Phase 2 的 Multi-Reactor 网络层完成选主、日志复制、`-MOVED` 重定向，以及在 Leader 突然宕机时如何自动切主、旧主复活后如何追平日志且绝不“脑裂”。

---

## 一、三层全栈总览：客户端、Raft 与 LSM-Tree 如何协作

```mermaid
flowchart LR
    C["客户端 redis-cli / resp_bench"] -->|"RESP2 TCP SET/GET/DEL"| R1["Node 1 RespServer"]
    C -->|"RESP2 TCP 写入 Follower"| R2["Node 2 RespServer"]

    subgraph N1["Node 1 (Leader)"]
        R1 -->|"WriteHandler 拦截 SET/DEL"| RN1["RaftNode Leader"]
        R1 -->|"GET / SCAN 直接读"| DB1["DbEngine LSM-Tree"]
        RN1 -->|"ApplierLoop 顺序回放"| DB1
        RN1 --> LS1["RaftLogStore raft_meta + raft_log.wal"]
    end

    subgraph N2["Node 2 (Follower)"]
        R2 -->|"返回 -MOVED 127.0.0.1:6379"| C
        RN2["RaftNode Follower"] -->|"ApplierLoop 顺序回放"| DB2["DbEngine LSM-Tree"]
        RN2 --> LS2["RaftLogStore"]
    end

    subgraph N3["Node 3 (Follower)"]
        RN3["RaftNode Follower"] -->|"ApplierLoop 顺序回放"| DB3["DbEngine LSM-Tree"]
        RN3 --> LS3["RaftLogStore"]
    end

    RN1 <-->|"PeerRpc BinaryFrame TCP"| RN2
    RN1 <-->|"PeerRpc BinaryFrame TCP"| RN3
    RN2 <-->|"PeerRpc BinaryFrame TCP"| RN3
```

**一句话抓重点**：
- Phase 2 的 `CommandDispatcher` 早早就预留了 `WriteHandler` 钩子，因此接入 Raft 时 **完全不需要修改 RESP 解析器和单机引擎**！
- **写请求（`SET`/`DEL`）**：在 Leader 上先走 `RaftNode::Propose` 复制到多数派再落盘应用到 `DbEngine`；在 Follower 上直接回复 `-MOVED <leader_host:port>` 引导客户端找 Leader。
- **节点间通信**：`PeerRpcServer` 直接复用 Phase 2 的 Multi-Reactor `TcpServer`，传输带 Masked CRC32C 校验的 20 字节定长头二进制帧。

---

## 二、协议与持久化布局（M3.1）

```mermaid
flowchart TD
    subgraph Frame["BinaryFrame 线上帧布局 (全小端序)"]
        F1["Magic 4B NXRF"] --> F2["Version 2B = 1"]
        F2 --> F3["MsgType 2B (1..4)"]
        F3 --> F4["RequestId 8B"]
        F4 --> F5["BodyLen 4B (<= 16MiB)"]
        F5 --> F6["Payload (RPC / RaftKvCommand)"]
        F6 --> F7["MaskedCRC32C 4B (覆盖头+负载)"]
    end

    subgraph Store["RaftLogStore 双文件持久化"]
        M1["raft_meta.tmp 写入 + Sync + Close"] --> M2["原子 Rename -> raft_meta"]
        M2 --> M3["SyncDir 落盘 currentTerm 与 votedFor"]
        W1["raft_log.wal 1-based 顺序帧"] --> W2["批量 Append 后单次 Sync"]
        W2 --> W3["冲突时 TruncateSuffix 物理截断 + Sync"]
        W3 --> W4["崩溃重启: 仅截尾部半写 / 中间篡改报 Corruption"]
    end
```

**为什么要做这么严？**
1. **`raft_meta` 原子替换**：Raft 铁律规定“**先落盘再回复**”。如果在回复投票前断电，重启后 `votedFor` 不能丢，否则同一任期投出两票就会产生双主脑裂！
2. **区分“尾部半写”与“中间篡改”**：掉电只会让最后一帧没写完（允许截尾恢复），但如果坏数据后面还有合法帧，说明中间磁盘位翻转，必须报 `Corruption` 拒绝静默丢数。

---

## 三、正常写入路径与 Follower `-MOVED` 重定向（M3.2）

```mermaid
sequenceDiagram
    participant Cli as 客户端
    participant Fol as Follower RespServer + RaftNode
    participant Ldr as Leader RespServer + RaftNode
    participant Log as Leader RaftLogStore
    participant DB as 各节点 DbEngine

    Cli->>Fol: SET k1 v1
    Fol-->>Cli: -MOVED 127.0.0.1:6379

    Cli->>Ldr: SET k1 v1
    Ldr->>Log: AppendEntries(index=N, term=T, SET k1 v1) + Sync
    par 并发复制 AppendEntries RPC
        Ldr->>Fol: AppendEntries(prev, entries=[N], leaderCommit)
        Fol-->>Ldr: Reply(success=true, term=T)
    end
    Note over Ldr: 多数派确认 (>=2/3) 且 TermAt(N) == current_term (Figure 8)
    Ldr->>Ldr: 推进 commit_index = N 并唤醒 ApplierLoop
    Ldr->>DB: Put(k1, v1) 并唤醒客户端等待
    Ldr-->>Cli: +OK
    Note over Fol: 下一次心跳携带 leaderCommit=N
    Fol->>DB: ApplierLoop 顺序 Put(k1, v1)
```

**必须记住的 3 条 Raft 安全红线（对应 `src/raft/raft_node.cpp`）**：
1. **日志最新度规则（Election Restriction）**：候选人只有当 `last_log_term` 更大，或同任期且 `last_log_index` 不小于投票人时才能拿到选票，保证新 Leader 一定拥有全部已提交日志。
2. **Figure 8 提交规则**：Leader 只能直接提交 `TermAt(N) == current_term` 且被多数派复制的日志，用当前任期的新日志间接提交旧任期日志。
3. **冲突快速回退 + 防短旧 RPC 误截断**：Follower 拒绝时返回 `conflict_term` 和该任期第一条索引 `conflict_index`，让 Leader 一次跳过整个冲突任期；且只有遇到“同索引不同任期”的真正冲突才截断后缀，乱序到达的旧前缀 RPC 绝不会破坏已有日志。

---

## 四、杀 Leader 故障切换与旧主重启追齐（M3.3 实测验证）

```mermaid
sequenceDiagram
    participant N1 as Node 1 (初代 Leader)
    participant N2 as Node 2 (Follower)
    participant N3 as Node 3 (Follower)

    Note over N1,N3: Term 1: 写入 k_keep=v1, k_del=v2 并三节点一致
    N1--xN1: 模拟宕机 StopNode / SIGTERM 杀主
    Note over N2: 120~240ms 内未收到心跳 -> 触发选举超时
    N2->>N2: currentTerm=2, SaveVoteState(2, Node2)
    N2->>N3: RequestVote(term=2, lastIdx=2, lastTerm=1)
    N3->>N3: SaveVoteState(2, Node2)
    N3-->>N2: Reply(term=2, voteGranted=true)
    Note over N2: 获得 2/3 多数派 -> 当选 Term 2 新 Leader
    Note over N2,N3: 2/3 多数派继续对外写入 k_keep=v1_new, k_after=v3, DEL k_del
    N1->>N1: 从原持久化目录重启 (term=1, lastIdx=2)
    N2->>N1: AppendEntries(term=2, prevIdx=2, entries=[3..5], leaderCommit=5)
    N1->>N1: 发现更高任期 2 -> 保持 Follower (绝无脑裂)
    N1->>N1: 追加缺失日志 [3..5] + ApplierLoop 回放至 DbEngine
    N1-->>N2: Reply(term=2, success=true)
    Note over N1,N3: 三节点 KV 状态 100% 收敛一致
```

---

## 五、自顶向下代码导读顺序（推荐阅读路线）

如果想把 Phase 3 从大框架到细节彻底吃透，推荐按以下顺序阅读（每个文件都附有详细中文注释）：
1. **入口组装**：`src/server/nexuskv_server_main.cpp`（看单机/集群如何用同一份 `RespServer` 切换，以及 `sigwait` 优雅停机顺序）
2. **协议与落盘**：`include/nexuskv/raft/binary_frame.h` → `include/nexuskv/raft/raft_log_store.h`
3. **网络通信**：`include/nexuskv/raft/peer_rpc.h` → `src/raft/peer_rpc.cpp`（看如何零改动复用 `TcpServer`）
4. **共识状态机**：`include/nexuskv/raft/raft_node.h` → `src/raft/raft_node.cpp`（重点看 `HandleRequestVote`、`HandleAppendEntries`、`AdvanceLeaderCommitLocked`、`ApplierLoop`、`Propose`）
5. **端到端验证**：`tests/integration/raft_cluster_test.cpp`（直接看 4 个真实 TCP 集群用例）
