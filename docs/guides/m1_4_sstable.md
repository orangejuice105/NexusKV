# NexusKV M1.4 流程图解（BloomFilter + SSTable 磁盘格式与查找）

> 对应源码：`include/nexuskv/storage/bloom_filter.h`、`src/storage/bloom_filter.cpp`、`include/nexuskv/storage/sstable.h`、`src/storage/sstable.cpp`。

---

## 一、SSTable 不可变磁盘文件布局

```text
+----------------------------------------------------------------------+
| DataBlock 0     [Entries... | Offsets(4B*M) | Count(4B) | MaskedCRC] |
| DataBlock 1     [Entries... | Offsets(4B*M) | Count(4B) | MaskedCRC] |
| ...                                                                  |
| FilterBlock     [Bloom 位图字节... | k(1B)              | MaskedCRC] | (可选)
| IndexBlock      [最大InternalKey -> BlockHandle(16B)    | MaskedCRC] |
| Footer (48B)    [index_handle(16B) | filter_handle(16B)              |
|                  | reserved(8B=0)  | magic(8B: 0x4e455855534b5601)]  |
+----------------------------------------------------------------------+
```

- 每个 Block 末尾附带 `Offsets` 偏移数组 + `Count`，读入内存后无需线性扫描，直接 $O(\log M)$ 二分定位！
- `IndexBlock` 记录每个 `DataBlock` 的**完整最大 `InternalKey`**（而非仅 `user_key`），确保同一 `user_key` 多版本跨越相邻 DataBlock 时历史快照读不会漏查。

---

## 二、`SstableReader::Get()` 点查加速流程

```mermaid
flowchart TD
    In["SstableReader::Get(user_key, snapshot_seq)"]
    BF{"开启 BloomFilter 且 MayContain(user_key) == false?"}
    Skip["直接返回 kNotPresent (零磁盘 I/O, 拦截 ~99% 不存在键!)"]
    Lookup["构造 lookup = EncodeLookupKey(user_key, snapshot_seq)"]
    Idx["在常驻内存 IndexBlock 二分定位第一个 index_key >= lookup"]
    MissIdx["越界, 返回 kNotPresent"]
    ReadB["ReadDataBlock(handle): pread 读盘 + 校验 MaskedCRC32C + 块结构"]
    Bin["在 DataBlock 内用 Offsets 二分找第一个 >= lookup 的条目"]
    Chk{"找到的条目 user_key 匹配?"}
    Type{"条目类型?"}
    Found["kPut -> 返回 kFound 并填 value"]
    Del["kDelete -> 返回 kDeleted 并清 value"]

    In --> BF
    BF -->|"false (一定不存在)"| Skip
    BF -->|"true (可能存在)"| Lookup --> Idx
    Idx -->|"超出所有块"| MissIdx
    Idx -->|"命中目标块"| ReadB --> Bin --> Chk
    Chk -->|"不匹配"| MissIdx
    Chk -->|"匹配"| Type
    Type -->|"kPut"| Found
    Type -->|"kDelete"| Del
```
