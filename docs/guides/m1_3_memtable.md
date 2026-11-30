# NexusKV M1.3 流程图解（InternalKey 多版本排序 + 无锁并发读 SkipListMemTable）

> 对应源码：`include/nexuskv/storage/internal_key.h`、`src/storage/internal_key.cpp`、`include/nexuskv/storage/memtable.h`、`src/storage/memtable.cpp`。

---

## 一、`InternalKey` 编码与排序规则（如何实现 MVCC 快照与最新优先？）

```text
+-----------------------+-----------------------------------+
|  user_key (变长字节)   |  tag (8B 小端) = (seq_no<<8)|type  |
+-----------------------+-----------------------------------+
                            高 56 位序列号         低 8 位类型 (kPut=1, kDelete=0)
```

排序规则：
1. 先按 `user_key` 字节序**升序**（`"a" < "b"`）；
2. 同一个 `user_key` 下按 64 位 `tag` **降序**（`seq_no` 越大越靠前，最新版永远排在最前面！）。

示例（同一键 `"k1"` 经历写入 10 → 覆写 20 → 删除 30）：
- 在跳表中的物理顺序：`("k1", 30, kDelete)` → `("k1", 20, kPut)` → `("k1", 10, kPut)`；
- 当读请求查 `Get("k1", snapshot_seq=25)` 时，构造查找键 `("k1", 25, kPut)`，跳表 `FindGreaterOrEqual` 会直接越过 `seq=30`，精准落在 `("k1", 20, kPut)`！
- 当读请求查 `Get("k1", snapshot_seq=100)` 时，精准落在 `("k1", 30, kDelete)`，返回 `LookupResult::kDeleted`，通知引擎立刻停止向旧层查找！

---

## 二、`SkipListMemTable` 单写多读无锁发布流程

```mermaid
flowchart TD
    Writer["单写线程 Add(seq, type, key, val)"]
    Find["FindGreaterOrEqual 记录各层前驱 prev[0..h-1]"]
    Alloc["构造不可变 Node 并先放进 nodes_ 所有权容器 (异常安全)"]
    LinkNew["初始化 node->next_[0..h-1] (relaxed)"]
    Pub["从底层 0 到 h-1 依次 release 发布 prev[i]->next_[i] = node"]
    Height["若层高增加, 最后 release 更新 max_height_"]
    Reader["多读线程 Get() / Iterator 并发无锁遍历"]
    Acq["acquire 读 max_height_ 与各层 next_[level]"]
    Safe["因节点仅追加不删除, 读线程看到的 Node 永远完整且有效"]

    Writer --> Find --> Alloc --> LinkNew --> Pub --> Height
    Pub -.->|"happens-before"| Acq
    Height -.->|"happens-before"| Acq
    Reader --> Acq --> Safe
```
