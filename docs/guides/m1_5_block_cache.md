# NexusKV M1.5 流程图解（16 分片 ShardedLruCache 接入 SstableReader）

> 对应源码：`include/nexuskv/storage/block_cache.h`、`src/storage/block_cache.cpp`、`src/storage/sstable.cpp`。

---

## 一、16 分片 LRU 缓存结构（为什么分片能大幅降低锁争抢？）

```mermaid
flowchart LR
    Req["多线程请求 Lookup(cache_id, block_offset)"]
    Hash["SplitMix64 混合 cache_id 与 block_offset"]
    Mod["hash % 16 路由到目标分片"]
    S0["Shard 0: mutex + unordered_map + list(MRU..LRU)"]
    S1["Shard 1: mutex + unordered_map + list(MRU..LRU)"]
    SN["Shard 15: mutex + unordered_map + list(MRU..LRU)"]

    Req --> Hash --> Mod
    Mod --> S0
    Mod --> S1
    Mod --> SN
```

- 每个 `SstableReader` 打开时向缓存调用 `NewId()` 领取唯一 `cache_id`，确保不同文件相同 `offset` 绝不串数据。
- 缓存返回 `std::shared_ptr<const std::string>`，即便下一纳秒该块被淘汰，正在读该块的线程仍持有安全引用，零悬空指针。

---

## 二、`SstableReader::ReadDataBlock()` 缓存查/填与防扫描冲刷流程

```mermaid
flowchart TD
    In["ReadDataBlock(handle, ReadOptions)"]
    HasCache{"已配置 block_cache_?"}
    Look["block_cache_->Lookup(cache_id_, handle.offset)"]
    Hit["缓存命中! 零磁盘 I/O 直接返回 shared_ptr"]
    Disk["pread 读盘 + 校验 MaskedCRC32C + ValidateBlock 校验"]
    Fill{"fill_cache == true 且 verify_checksums == true?"}
    Ins["插入 block_cache_ (按 LRU 淘汰最久未用块)"]
    Ret["返回不可变 DataBlock 给上层二分查询"]

    In --> HasCache
    HasCache -->|"是"| Look
    Look -->|"命中"| Hit
    Look -->|"未命中"| Disk --> Fill
    HasCache -->|"否"| Disk
    Fill -->|"是"| Ins --> Ret
    Fill -->|"否 (如 Compaction/Scan 设 fill_cache=false)"| Ret
```
