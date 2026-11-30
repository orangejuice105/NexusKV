# NexusKV Phase 1 全景流程图解（单机持久化 LSM-Tree 存储引擎）

> 本文档串联 Phase 1 全部模块（`M1.1a` ～ `M1.7`），帮主人从顶层 `Put` / `Get` / `Scan` / 崩溃恢复 一口气看懂整个单机存储引擎如何运转。

---

## 一、Phase 1 模块依赖全景图

```mermaid
flowchart TD
    App["上层调用方 (后续 Phase 2 RESP / Phase 3 Raft)"]
    Engine["DbEngine (统一读写锁序 + 后台调度 + 恢复)"]
    WAL["WriteAheadLog (小端二进制帧 + CRC32C + 双刷盘)"]
    Mem["SkipListMemTable (无锁并发读跳表 + InternalKey)"]
    Imm["ImmutableMemTable (冻结只读表)"]
    VS["VersionSet & MANIFEST (原子快照 + RAII 引用计数删盘)"]
    Comp["CompactionWorker (K-路最小堆归并 + 墓碑安全回收)"]
    SST["SstableBuilder / SstableReader (4KiB DataBlock + Index + Footer)"]
    BF["BloomFilter (10 bits/key 拦截 ~99% 不存在键)"]
    Cache["ShardedLruCache (16 分片块缓存)"]
    FS["FileSystem / PosixFileSystem / FaultInjectionFs"]
    Pool["BoundedThreadPool (有界背压后台线程池)"]
    Log["AsyncLogger (异步批量滚动日志)"]

    App --> Engine
    Engine --> WAL
    Engine --> Mem
    Engine --> Imm
    Engine --> VS
    Engine --> Pool
    Engine --> Log
    Pool --> Comp
    Comp --> Imm
    Comp --> SST
    Comp --> VS
    VS --> SST
    SST --> BF
    SST --> Cache
    WAL --> FS
    SST --> FS
    VS --> FS
```

---

## 二、写路径全流程：`Put` / `Delete` → Write Stall → 后台 Flush & Compaction

```mermaid
flowchart TD
    In["Put(key, val) 或 Delete(key)"]
    WLock["获取 write_mu_ (保证 seq_no / WAL / MemTable 严格同序)"]
    Room{"active_mem_ >= memtable_max_bytes?"}
    Stall{"前一个 immutable_mem_ 尚未刷完?"}
    Wait["Write Stall: 在 bg_cv_ 等待后台 Flush 完成"]
    Rotate["分配新 WAL 编号 -> 关闭旧 WAL -> 打开新 WAL + SyncDir"]
    Freeze["将 active_mem_ 冻结为 immutable_mem_, 创建空 active_mem_"]
    SubFlush["提交 BackgroundFlush 到 BoundedThreadPool"]
    Seq["分配递增 seq_no = latest_sequence_ + 1"]
    WalApp["先写 WAL (按 WalSyncPolicy 或 WriteOptions.sync 刷盘)"]
    MemAdd["再写 SkipListMemTable::Add (acquire/release 无锁发布)"]
    Pub["持 meta_mu_ 发布 latest_sequence_ = seq_no -> 返回 OK"]

    In --> WLock --> Room
    Room -->|"否"| Seq
    Room -->|"是"| Stall
    Stall -->|"是"| Wait --> Rotate
    Stall -->|"否"| Rotate
    Rotate --> Freeze --> SubFlush --> Seq
    Seq --> WalApp --> MemAdd --> Pub
```

### 后台 `BackgroundFlush` 与 `BackgroundCompaction` 流水线

```mermaid
flowchart LR
    Imm["冻结的 immutable_mem_"]
    Flush["FlushMemTableToL0() 落盘 L0 SSTable + fdatasync"]
    Man1["持 version_mu_: VersionSet::LogAndApply() 原子更新 MANIFEST"]
    DelWal["安全删除旧 WAL (绝不先删再提交 MANIFEST!)"]
    Sched{"L0 >= 4 或 L1..Ln 超 10x 阈值?"}
    Merge["BackgroundCompaction: K-路最小堆归并 (fill_cache=false)"]
    GC["折叠旧版本 + 最底层安全丢弃墓碑"]
    Man2["LogAndApply() 切换新 Version, 标记旧 SSTable 为 obsolete"]
    RefZero["最后一个旧 Version 读快照释放 -> FileDeleter 自动删盘"]

    Imm --> Flush --> Man1 --> DelWal --> Sched
    Sched -->|"是"| Merge --> GC --> Man2 --> RefZero
```

---

## 三、读路径全流程：无锁一致性快照 `Get`

```mermaid
flowchart TD
    In["Get(key, &value)"]
    Snap["短暂持 meta_mu_ 拷贝 {active, immutable, version, snap_seq} 立刻放锁"]
    Q1["查 active_mem_(key, snap_seq)"]
    Q2["查 immutable_mem_(key, snap_seq)"]
    Q3["查 Version L0 (按 file_number 降序, 新文件优先)"]
    Q4["查 Version L1..Ln (每层有序不重叠, lower_bound 二分定位唯一文件)"]
    BF{"SSTable BloomFilter 命中?"}
    Cache{"16 分片 BlockCache 命中?"}
    Disk["pread 读 DataBlock + CRC32C 校验 + 块内二分"]
    Found["kPut -> 返回 OK + value"]
    NotFound["kDelete 墓碑或全层未命中 -> 返回 Status::NotFound"]

    In --> Snap --> Q1
    Q1 -->|"kFound"| Found
    Q1 -->|"kDeleted"| NotFound
    Q1 -->|"kNotPresent"| Q2
    Q2 -->|"kFound"| Found
    Q2 -->|"kDeleted"| NotFound
    Q2 -->|"kNotPresent"| Q3
    Q3 -->|"可能命中文件"| BF
    Q3 -->|"L0 未命中"| Q4 --> BF
    BF -->|"false 跳过"| NotFound
    BF -->|"true"| Cache
    Cache -->|"命中"| Found
    Cache -->|"未命中"| Disk --> Found
```

---

## 四、崩溃恢复全流程：开机重放 + 孤儿清理

```mermaid
flowchart TD
    Open["DbEngine::Open(db_dir)"]
    Man["VersionSet::Open(): 读取并验 CRC32C 恢复 MANIFEST, 清理残留 MANIFEST.tmp"]
    List["ListDir(db_dir) 扫描全部 .wal 与 .sst"]
    CleanOld["删除编号 < log_number 的已归档旧 WAL 与不在 Version 中的孤儿 SSTable"]
    Replay["按编号升序对 >= log_number 的 WAL 执行 WalReader::Recover()"]
    Tail["遇尾部半写/撕裂写 -> 截断至 valid_offset + 写 WARN 日志; 遇中间损坏 -> 返回 Corruption"]
    Dedup["跳过 <= manifest_sequence 已落盘记录, 其余重放进 active_mem_"]
    Ready["打开最新 WAL 继续服务, 若待合并则安全刷盘并触发 Compaction"]

    Open --> Man --> List --> CleanOld --> Replay --> Tail --> Dedup --> Ready
```

---

## 五、防死锁铁律（面试高频亮点）

整个 `DbEngine` 严格执行**单向嵌套锁序**：
`write_mu_` → `version_mu_` → `meta_mu_`（可跳过中间层，**严禁反向加锁**！）
- 后台 `BackgroundFlush` 与 `BackgroundCompaction` 线程**永远不拿 `write_mu_`**；
- 所有磁盘读写、SSTable 构造、K-路归并、BloomFilter/CRC32 计算全部在无锁状态下完成；
- 读线程只短暂拿 `meta_mu_` 拷贝 `shared_ptr` 快照，随后全程无锁读取跳表与 `pread` SSTable！
