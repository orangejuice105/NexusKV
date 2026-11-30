# NexusKV M1.1a 流程图解与新手速查（构建骨架 + Status + Options + Crc32）

> 本文档随 M1.1a 里程碑同步沉淀在仓库中，配套源码均含逐段中文注释，便于随时从整体架构回溯到代码细节。

---

## 一、全局关系图：CMake 如何装配 M1.1a？

```mermaid
flowchart LR
    Warn["nexuskv_compile_options: 严苛告警 -Wall -Wextra -Wconversion"]
    San["nexuskv_sanitizers: ASan+UBSan 或 TSan (两者互斥)"]
    Lib["libnexuskv.a 静态库: status / options / crc32"]
    GTest["GTest::gtest_main: 第三方测试框架 (不受告警污染)"]
    Tests["3 个单测程序: status_test / options_test / crc32_test"]
    CTest["ctest 运行时发现并执行 44 个用例 (PRE_TEST)"]

    Warn -->|"PRIVATE 仅约束主库"| Lib
    Warn -->|"PRIVATE 仅约束测试源码"| Tests
    San -->|"PUBLIC 自动传播"| Lib
    Lib -->|"携带头文件 + Sanitizer"| Tests
    GTest -->|"独立链接"| Tests
    Tests -->|"编译与运行解耦"| CTest
```

---

## 二、`Status`：8 字节紧凑返回值流程与内存布局

```mermaid
flowchart TD
    Call["上层调用函数返回 Status"]
    Branch{"操作是否成功?"}
    OkPath["Status::OK()"]
    OkMem["state_ = nullptr (零堆分配 / 仅占 8 字节)"]
    ErrPath["Status::NotFound(msg, msg2) 等工厂"]
    CheckLen["检查 msg + msg2 长度防溢出"]
    Alloc["一次性 new char[5 + msg_len]"]
    Fill["填 5 字节表头 + 拷入正文: 长度(4B小端) + 错误码(1B) + 文字"]
    Own["std::move 移交给 unique_ptr state_"]
    Use["调用方检查 ok() / code() / Message() / ToString()"]

    Call --> Branch
    Branch -->|"成功 (高频)"| OkPath --> OkMem --> Use
    Branch -->|"失败 (低频)"| ErrPath --> CheckLen --> Alloc --> Fill --> Own --> Use
```

```text
Status 对象本身（栈上，固定 8 字节）：
+----------------------+
| state_ (智能指针 8B)  | -----> 为 nullptr 即表示 OK
+----------------------+
           |
           v (仅出错时指向堆上一次性申请的连续字节数组)
索引:   [ 0 ][ 1 ][ 2 ][ 3 ]   [ 4 ]       [ 5 ][ 6 ][ 7 ] ...
含义:   |--- 正文长度(4B) ---| |错误码(1B)|  |--- 报错文字内容 ---|
读取:   DecodeLength(memcpy)   state_[4]    string_view(state_+5, len)
```

---

## 三、`DbOptions`：三层配置与启动安检流程

- `DbOptions`：开库时传一次的全局配置（MemTable 上限、4KiB 块大小、16 分片块缓存、10 bits/key 布隆过滤器、WAL 策略、LSM 分层与后台线程资源）。
- `ReadOptions`：单次读开关（`verify_checksums` 校验块 CRC32；`fill_cache` 可在全表扫描/合并时关闭以防冲刷热点缓存）。
- `WriteOptions`：单次写开关（`sync = true` 可对关键写强制立刻刷盘）。

```mermaid
flowchart TD
    In["传入 DbOptions"]
    C1{"基础尺寸合法? memtable>0, block>=256, shards>0, bloom<=64"}
    C2{"WAL 策略合法?"}
    C2P{"kPeriodicFlush 下: 时间间隔与字节阈值不能全为 0"}
    C3{"LSM 与后台资源合法? levels>=2, L0>0, L1>0, 倍数>=2, 线程和队列>0"}
    Bad["返回 Status::InvalidArgument (精确指出错误字段)"]
    Good["全部通过, 返回 Status::OK()"]

    In --> C1
    C1 -->|"不合法"| Bad
    C1 -->|"通过"| C2
    C2 -->|"未知枚举值"| Bad
    C2 -->|"kSyncEveryWrite"| C3
    C2 -->|"kPeriodicFlush"| C2P
    C2P -->|"两者都为 0"| Bad
    C2P -->|"至少开了一个"| C3
    C3 -->|"不合法"| Bad
    C3 -->|"通过"| Good
```

---

## 四、`Crc32`：分段流式校验与落盘 `Mask/Unmask`

```mermaid
flowchart LR
    Init["初始种子 crc = 0"]
    S1["Extend(0, Header)"]
    S2["Extend(crc1, Key)"]
    S3["Extend(crc2, Value)"]
    Raw["原始 CRC32C (Castagnoli 0x82f63b78)"]
    MaskOp["Mask(raw): 右旋 15 位 + 0xa282ead8u"]
    Disk["写入磁盘 WAL / SSTable"]

    Init --> S1 --> S2 --> S3 --> Raw --> MaskOp --> Disk
```

读盘时先 `Unmask(masked)`（减 `0xa282ead8u` 再左旋 15 位）恢复原始预期值，再与正文重算的 `Value(...)` 比对，任意 1 bit 损坏均立即可检出并返回 `Status::Corruption`。
