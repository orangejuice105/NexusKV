# NexusKV Phase 2 全景流程图解（Multi-Reactor 网络层 + Redis RESP2 接入）

> 对应源码：`include/nexuskv/net/{resp,command_dispatcher,timing_wheel,event_loop,tcp_server,resp_server}.h` 及 `src/server/nexuskv_server_main.cpp`。

---

## 一、Multi-Reactor 线程模型全景图（对标陈硕 Muduo）

```mermaid
flowchart TD
    Clients["并发客户端 (redis-cli / redis-benchmark / SDK)"]
    Main["MainReactor 线程 (EventLoop: epoll + signalfd)"]
    EMFILE{"accept4 遇到 EMFILE/ENFILE?"}
    Backoff["暂停监听 EPOLLIN, 退避 emfile_backoff_ms 后自动恢复"]
    RR["Round-Robin 轮询派发新连接 fd"]
    Sub0["SubReactor 0 (EventLoop + timerfd + TimingWheel)"]
    Sub1["SubReactor 1 (EventLoop + timerfd + TimingWheel)"]
    SubN["SubReactor N-1 (EventLoop + timerfd + TimingWheel)"]
    Disp["CommandDispatcher (并发路由 + 统计 + Raft 写钩子)"]
    DB["DbEngine (Phase 1 LSM-Tree 存储内核)"]

    Clients -->|"TCP Connect"| Main
    Main --> EMFILE
    EMFILE -->|"是"| Backoff -.-> Main
    EMFILE -->|"否"| RR
    RR -->|"QueueInLoop + eventfd 唤醒"| Sub0
    RR -->|"QueueInLoop + eventfd 唤醒"| Sub1
    RR -->|"QueueInLoop + eventfd 唤醒"| SubN
    Sub0 --> Disp
    Sub1 --> Disp
    SubN --> Disp
    Disp --> DB
```

---

## 二、单条连接上的 RESP2 流式解析、Pipeline 合并回复与空闲超时闭环

```mermaid
flowchart TD
    Read["SubReactor epoll EPOLLIN 非阻塞读取字节流"]
    Touch["TimingWheel::Touch(conn_id) O(1) splice 续命"]
    Feed["连接专属 RespParser::Feed(data)"]
    Loop{"TryParse(&cmd)"}
    Inc["kIncomplete: 等待下次 TCP 分片 (保留解析状态)"]
    Err["kError: 追加 -ERR 响应并标记 ShutdownAfterWrite"]
    Exec["CommandDispatcher::Dispatch(cmd) -> 追加至 batched_response"]
    Quit{"cmd 为 QUIT?"}
    Send["一次性 conn->Send(batched_response) 减少 write 系统调用"]
    Close["发完 output_buffer_ 后优雅关闭连接"]
    Wheel["timerfd 周期触发 TimingWheel::Tick() -> 到期静默连接自动 ForceClose"]

    Read --> Touch --> Feed --> Loop
    Loop -->|"kOk"| Exec --> Quit
    Quit -->|"否"| Loop
    Quit -->|"是"| Send --> Close
    Loop -->|"kIncomplete"| Send
    Loop -->|"kError"| Err --> Send --> Close
    Wheel -.->|"长时间无读事件"| Close
```
