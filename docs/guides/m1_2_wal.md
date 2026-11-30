# NexusKV M1.2 流程图解（WriteAheadLog 预写日志与崩溃恢复）

> 本文件对应 M1.2 里程碑：`include/nexuskv/storage/wal.h`、`src/storage/wal.cpp`，记录 WAL 磁盘二进制帧格式、双刷盘策略与严格区分“尾部半写”和“中间损坏”的崩溃恢复状态机。

---

## 一、单条 WAL 记录磁盘二进制布局（全小端序）

```text
+---------------+---------------+----------+----------+-----------+-----------+-------+---------+
| MaskedCRC(4B) | PayloadLen(4B)| Type(1B) | SeqNo(8B)| KeyLen(4B)| ValLen(4B)|  Key  |  Value  |
+---------------+---------------+----------+----------+-----------+-----------+-------+---------+
|<------ 8B 帧头 Header ------->|<---------------- Payload (17 + KeyLen + ValLen) ------------->|
```

- `MaskedCRC` 使用分段 `crc32::Extend` 覆盖完整 `Payload` 后经 `crc32::Mask` 落盘，零整块拼接拷贝。
- 一旦写入遇到部分写/I/O 故障，`WalWriter` 会锁存 `failure_` 拒绝继续追加，防止把可截断的坏尾部变成不可恢复的中间损坏。

---

## 二、`WalWriter::AppendRecord()` 双刷盘决策流程

```mermaid
flowchart TD
    In["AppendRecord(record, force_sync)"]
    Enc["编码帧头 8B + 负载 17B + Key + Value (分段算 CRC32C + Mask)"]
    App["写入底层 WritableFile::Append()"]
    Fail["锁存 failure_ 状态并返回 IOError (禁止继续追加)"]
    Mode{"force_sync 或 kSyncEveryWrite?"}
    SyncNow["立即调用 fdatasync (Sync) 并清零 pending_sync_bytes_"]
    FlushCache["kPeriodicFlush: 先 Flush() 到页缓存并累加 pending_sync_bytes_"]
    Due{"达到字节阈值 或 超过时间间隔?"}
    Done["返回 Status::OK()"]

    In --> Enc --> App
    App -->|"失败"| Fail
    App -->|"成功"| Mode
    Mode -->|"是"| SyncNow --> Done
    Mode -->|"否"| FlushCache --> Due
    Due -->|"是"| SyncNow
    Due -->|"否"| Done
```

---

## 三、`WalReader::Recover()` 崩溃恢复与截断判据

```mermaid
flowchart TD
    Start["顺序扫描 offset = 0, valid_offset = 0"]
    Eof{"offset == file_size?"}
    Ok["精确恢复完成, 返回 OK"]
    Rem{"剩余字节 < 8 或不足 PayloadLen?"}
    ReadP["读出完整 Payload 并校验 CRC32C / Type / Key+Val 长度"]
    Valid{"记录完全合法?"}
    Emit["回调 on_record(record), 推进 valid_offset"]
    Pos{"后面是否还有更多字节 (next_offset < file_size)?"}
    MidErr["文件中间损坏! 严禁截断, 立刻返回 Status::Corruption"]
    Tail["判定为尾部半写 / 尾部撕裂写"]
    Allow{"truncate_corrupted_tail == true?"}
    Trunc["关闭读句柄 -> TruncateFile(valid_offset) -> 记录 WARN 日志 -> 返回 OK"]
    Deny["返回 Status::Corruption"]

    Start --> Eof
    Eof -->|"是"| Ok
    Eof -->|"否"| Rem
    Rem -->|"不足 (半写)"| Tail
    Rem -->|"足够"| ReadP --> Valid
    Valid -->|"合法"| Emit --> Eof
    Valid -->|"损坏"| Pos
    Pos -->|"是 (文件中间)"| MidErr
    Pos -->|"否 (正好到文件尾)"| Tail
    Tail --> Allow
    Allow -->|"是"| Trunc
    Allow -->|"否"| Deny
```
