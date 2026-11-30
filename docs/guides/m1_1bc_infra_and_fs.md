# NexusKV M1.1b & M1.1c 流程图解（异步日志 + 有界线程池 + 故障注入文件系统）

> 本文档对应 M1.1 阶段后两块基础设施，承接自旧项目 `project1`/`project3`，并升级为面向存储引擎的工业级组件。

---

## 一、`AsyncLogger`：双通道序号刷盘与按大小滚动流程

```mermaid
flowchart LR
    Biz["业务线程调用 Log()"]
    Lock["短临界区 mu_: 过滤级别 / 检查队列上限"]
    Drop["队满直接丢弃 (dropped_count++) 不阻塞业务"]
    Push["入队并分配单调序号 submitted_seq++"]
    Bg["后台线程 WorkerLoop 批量取出 batch"]
    Rot{"写前文件大小将超 max_file_size?"}
    DoRot["RotateFiles(): 逆序搬移 .1..N 并重建空文件"]
    Write["写盘 + FlushBatch() (失败则降级输出到 std::cerr)"]
    Seq["更新 flushed_seq = batch.back().seq 并唤醒 Flush()"]

    Biz --> Lock
    Lock -->|"队列已满"| Drop
    Lock -->|"有空位"| Push --> Bg --> Rot
    Rot -->|"是"| DoRot --> Write --> Seq
    Rot -->|"否"| Write
```

---

## 二、`BoundedThreadPool`：有界队列双条件变量背压流程

```mermaid
flowchart TD
    Submit["外部提交任务"]
    Mode{"提交模式"}
    Try["TrySubmit() 非阻塞"]
    Blk["SubmitBlocking() / Enqueue() 阻塞背压"]
    Full{"队列是否已满?"}
    Busy["立即返回 Status::Busy (告诉上层限流)"]
    Wait["在 not_full_cv_ 上等待空位或停机信号"]
    Push["入队并 notify_one(not_empty_cv_)"]
    Worker["工作线程弹出任务 -> 解锁 -> notify_one(not_full_cv_) -> 执行任务"]
    Stop["Shutdown(): 置 stopped_=true 并同时唤醒 not_empty_cv_ 和 not_full_cv_"]

    Submit --> Mode
    Mode --> Try --> Full
    Full -->|"已满"| Busy
    Full -->|"未满"| Push
    Mode --> Blk --> Wait --> Push
    Push --> Worker
    Stop -.->|"防阻塞提交者死锁"| Wait
```

---

## 三、`FileSystem` 与 `FaultInjectionFs` 装饰器架构

```mermaid
flowchart TD
    Engine["上层存储模块 (WAL / SSTable / MANIFEST)"]
    Iface["FileSystem 抽象接口 (Sequential / RandomAccess / Writable)"]
    Posix["PosixFileSystem (生产实现: pread 并发无锁读 + 64KiB 写缓冲 + fdatasync)"]
    Fault["FaultInjectionFs (测试装饰器: 拦截读写/Sync/Rename + 追踪 synced_size)"]
    Disk["Linux OS Page Cache & 磁盘文件"]

    Engine --> Iface
    Iface -->|"生产环境"| Posix --> Disk
    Iface -->|"故障测试"| Fault -->|"包装转发"| Posix
    Fault -.->|"DropUnsyncedData() 模拟掉电"| Posix
```
