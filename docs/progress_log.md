# NexusKV 里程碑施工与验收留档

> 本文档按时间顺序记录 NexusKV 每一个细化里程碑的交付内容、工业级标杆对齐点、代码 Review 拦截修复记录、WSL2 全套 Sanitizer 验收证据与 Git 提交记录，方便后续从整体到细节逐章复盘。

---

## Phase 1：单机 LSM-Tree 存储引擎

### M1.1a：构建系统骨架 + `Status` + `DbOptions` + `Crc32`
- **交付文件**：
  - 构建：`CMakeLists.txt`（C++17 无扩展、私有严格告警目标、ASan/UBSan/TSan 公共传播与 ASan/TSan 互斥门禁、GoogleTest `v1.14.0` 自动拉取、`DISCOVERY_MODE PRE_TEST`）
  - 核心源码：
    - `include/nexuskv/common/status.h`、`src/common/status.cpp`（对标 LevelDB 8 字节紧凑单指针 `std::unique_ptr<const char[]>` 布局、OK 路径零堆分配、`[[nodiscard]]`、小端 `std::memcpy` 防 UB、Copy-and-Swap 强异常安全）
    - `include/nexuskv/common/options.h`、`src/common/options.cpp`（对标 LevelDB 三层配置 `DbOptions` / `ReadOptions` / `WriteOptions` + `Validate()` 边界校验）
    - `include/nexuskv/common/crc32.h`、`src/common/crc32.cpp`（对标 LevelDB CRC32C Castagnoli `0x82f63b78u`、`constexpr` 编译期 256 项查表、分段流式 `Extend`、落盘右旋 15 位 `Mask/Unmask`）
  - 单元测试：`tests/unit/status_test.cpp`、`tests/unit/options_test.cpp`、`tests/unit/crc32_test.cpp`（共 44 个用例，全部配备中文注释）
  - 流程图解：`docs/guides/m1_1a_foundation.md`
- **Review 拦截与修正记录**：
  1. 拦截 `crc32::Mask/Unmask` 移位方向与 Google LevelDB 原版（右旋 15 位）相反的问题，修正后补齐精确旋转方向断言。
  2. 实测发现 WSL2 Linux `6.6.114.1` 高熵 ASLR 与 GCC 11.4.0 TSan 运行时地址映射冲突，将 `gtest_discover_tests` 升级为 `DISCOVERY_MODE PRE_TEST` 解耦编译与测试运行，配合进程级 `setarch x86_64 -R` 跑通。
  3. 全量补齐面向 C++ 进阶学习者的中文注释并验证零逻辑回归。
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：44/44 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：44/44 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：44/44 Passed（0 data races）
  - `ASan + TSan` 互斥门禁：CMake 配置阶段准确触发 `FATAL_ERROR` 拦截

### M1.1b：`AsyncLogger` + `BoundedThreadPool`（复用升级 `project3` / `project1`）
- **交付文件**：
  - `include/nexuskv/common/logger.h`、`src/common/logger.cpp`（升级自 `project3`：支持独立可重启实例 + `Default()` 便捷单例、全状态受 `mu_` 保护消除竞态、毫秒级 `localtime_r` 时间戳、单调序号驱动的确定性 `Flush()`、按大小滚动归档 `.1..N` 及 `0` 归档截断、写入故障自动降级 `std::cerr`、满队非阻塞丢弃计数）
  - `include/nexuskv/common/bounded_thread_pool.h`、`src/common/bounded_thread_pool.cpp`（升级自 `project1`：有界等待队列、`TrySubmit` 满队即返 `Status::Busy` 背压、`SubmitBlocking` 双条件变量阻塞等待与停机唤醒防死锁、`Enqueue` 完美转发与 `std::future` 异常传播、worker 异常隔离）
  - `CMakeLists.txt`（新增 `Threads::Threads` 公共链接并注册新单测）
  - `tests/unit/logger_test.cpp`、`tests/unit/bounded_thread_pool_test.cpp`（新增 22 个并发、背压、滚动与降级用例，全量中文注释）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：66/66 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：66/66 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：66/66 Passed（0 data races）

### M1.1c：`FileSystem` + `PosixFileSystem` + `FaultInjectionFs`
- **交付文件**：
  - `include/nexuskv/common/file_system.h`、`src/common/file_system.cpp`（对标 LevelDB `Env` / RocksDB `FaultInjectionTestFS`：三大文件抽象句柄 `SequentialFile` / `RandomAccessFile` / `WritableFile`、`PosixFileSystem` 含 `O_CLOEXEC` / `EINTR` 重试 / 64 KiB 写缓冲 / 多线程无锁 `pread` / `fdatasync` / `SyncDir`、`FaultInjectionFs` 装饰器支持按路径与调用次数注入全失败/部分写/读/Sync/Rename 故障及 `DropUnsyncedData()` 精确模拟掉电回滚未 `Sync` 缓冲）
  - `include/nexuskv/common/options.h`（为 `DbOptions` 增加 `std::shared_ptr<FileSystem> file_system` 注入点）
  - `CMakeLists.txt`（加入 `file_system.cpp` 并注册 `file_system_test`）
  - `tests/unit/file_system_test.cpp`（新增 19 个 POSIX 与故障注入/掉电模拟单测，全量中文注释）
  - 流程图解：`docs/guides/m1_1bc_infra_and_fs.md`
- **Review 拦截与修正记录**：
  1. WSL2 GCC 11 `-Werror` 捕获 `std::unique_ptr<DIR, decltype(&::closedir)>` 的 `-Wignored-attributes` 告警，已打回替换为零开销无状态删除器 `DirCloser`。
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：85/85 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：85/85 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：85/85 Passed（0 data races）

### M1.2：`WriteAheadLog` 预写日志、双刷盘策略与崩溃恢复
- **交付文件**：
  - `include/nexuskv/storage/wal.h`、`src/storage/wal.cpp`（全小端序二进制帧 `[MaskedCRC 4B | PayloadLen 4B | Type 1B | SeqNo 8B | KeyLen 4B | ValLen 4B | Key | Value]`、分段 `crc32::Extend` + `Mask`、`WalWriter` 双刷盘策略 `kSyncEveryWrite` / `kPeriodicFlush` + `force_sync` + 故障后 `failure_` 锁存防二次污染、`WalReader::Recover` 严格区分“尾部半写/尾部撕裂写截断恢复 + `WARN` 日志”与“文件中间损坏返回 `Status::Corruption`”）
  - `CMakeLists.txt`（加入 `src/storage/wal.cpp` 并注册 `wal_test` 与 `wal_fault_test`）
  - `tests/unit/wal_test.cpp`、`tests/fault/wal_fault_test.cpp`（新增 23 个单元与故障注入用例：覆盖帧头/负载头/正文三处部分写截断与重开追加、两种刷盘策略掉电模拟、单比特中间篡改拦截与 `AsyncLogger` WARN 日志验收）
  - 流程图解：`docs/guides/m1_2_wal.md`
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：108/108 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：108/108 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：108/108 Passed（0 data races）

### M1.3：`InternalKey` + `SkipListMemTable`（无锁并发读跳表与迭代器）
- **交付文件**：
  - `include/nexuskv/storage/internal_key.h`、`src/storage/internal_key.cpp`（对标 LevelDB `dbformat`：高 56 位 `seq_no` + 低 8 位 `ValueType(kDelete=0, kPut=1)` 小端打包、`InternalKeyComparator` 先按 `user_key` 升序再按 `tag` 降序、快照查找键 `EncodeLookupKey`）
  - `include/nexuskv/storage/memtable.h`、`src/storage/memtable.cpp`（对标 LevelDB 单写多读无锁读 `SkipList`：`kMaxHeight=12`、`kBranching=4`、全堆分配先于发布保异常安全、自底向上 `memory_order_release` 发布 + 读端 `memory_order_acquire`、三态查找 `LookupResult(kNotPresent/kFound/kDeleted)`、快照读与有序并发迭代器 `Iterator`）
  - `CMakeLists.txt`（加入 `internal_key.cpp` / `memtable.cpp` 并注册单测）
  - `tests/unit/internal_key_test.cpp`、`tests/unit/memtable_test.cpp`（新增 17 个用例：含 3000 次随机 Put/Delete 对照 `std::map` 黄金参考模型全量核验、8192 写 + 4 读线程无锁并发 TSan 压测）
  - 流程图解：`docs/guides/m1_3_memtable.md`
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：125/125 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：125/125 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：125/125 Passed（0 data races）

### M1.4：`BloomFilter` + `SstableBuilder` / `SstableReader`
- **交付文件**：
  - `include/nexuskv/storage/bloom_filter.h`、`src/storage/bloom_filter.cpp`（对标 LevelDB `util/bloom.cc`：Murmur-like 32 位哈希 + Kirsch-Mitzenmacher 双哈希、`[bitmap][k]` 序列化、`BloomFilterBuilder` 相邻 `user_key` 自动去重）
  - `include/nexuskv/storage/sstable.h`、`src/storage/sstable.cpp`（对标 LevelDB SSTable 磁盘结构：`DataBlock` + 可选 `FilterBlock` + `IndexBlock` + 48B 定长 `Footer`；块内附带 `Offsets` 偏移数组支持 $O(\log M)$ 二分查找；全块 Masked CRC32C 校验 + 严格块边界与有序性校验；预留 `ReadDataBlock` 单点供 M1.5 无侵入接入块缓存；并发无锁读与独立有序迭代器）
  - `CMakeLists.txt`（加入 `bloom_filter.cpp` / `sstable.cpp` 并注册单测）
  - `tests/unit/bloom_filter_test.cpp`、`tests/unit/sstable_test.cpp`（新增 21 个用例：含 10 万 KV 落盘读回与顺序迭代 100% 准确、1 万次不存在键点查实际读盘率 `<= 1.5%`、跨块同键多版本快照读、Footer/DataBlock/IndexBlock 篡改检测、4 线程并发读 TSan 压测）
  - 流程图解：`docs/guides/m1_4_sstable.md`
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：146/146 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：146/146 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：146/146 Passed（0 data races）

### M1.5：`ShardedLruCache`（16 分片块缓存接入 `SstableReader`）
- **交付文件**：
  - `include/nexuskv/storage/block_cache.h`、`src/storage/block_cache.cpp`（对标 LevelDB `ShardedLRUCache`：默认 16 分片独立互斥锁、SplitMix64 哈希路由、`(cache_id, block_offset)` 键隔离、原子 `NewId()`、防溢出容量均分与 LRU 淘汰、超大块保护、`shared_ptr<const std::string>` 淘汰防悬空、命中率/淘汰统计）
  - `include/nexuskv/storage/sstable.h`、`src/storage/sstable.cpp`（`SstableReader::Open` 兼容扩展可选 `block_cache`，在 `ReadDataBlock` 单点接入查/填缓存，严格仅在 `fill_cache && verify_checksums` 时填充以防扫描冲刷热点与未校验污染）
  - `CMakeLists.txt`（加入 `block_cache.cpp` 并注册 `block_cache_test`）
  - `tests/unit/block_cache_test.cpp`（新增 10 个用例：精确 LRU 淘汰顺序、淘汰后外部 `shared_ptr` 存活安全、8 线程并发争抢 TSan 压测、热点块 100 次查询仅读盘 1 次、`fill_cache=false` 保护热点、多 Reader 共享缓存 `cache_id` 隔离）
  - 流程图解：`docs/guides/m1_5_block_cache.md`
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：156/156 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：156/156 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：156/156 Passed（0 data races）

### M1.6a：`VersionSet` 与原子 `MANIFEST` 元数据管理
- **交付文件**：
  - `include/nexuskv/storage/version_set.h`、`src/storage/version_set.cpp`（对标 LevelDB `VersionSet`：不可变 `Version` 快照支持无锁并发 `Get`（L0 按编号降序遍历、L1..Ln 二分定位）；完整快照型 `MANIFEST` 带 8B 魔数 + Masked CRC32C，经 `MANIFEST.tmp -> Sync -> Rename -> SyncDir` 原子切换与 rename 前完整回滚；`LiveTable` 采用 `std::shared_ptr` 别名构造绑定 `FileDeleter`，保证废弃 `.sst` 文件在最后一个旧 `Version` 读引用归零时才先关句柄再物理删盘，配合 `retired_tables_` 防编号复用与跨层零拷贝移动）
  - `CMakeLists.txt`（加入 `version_set.cpp` 并注册 `version_set_test`）
  - `tests/unit/version_set_test.cpp`（新增 10 个用例：空库初始化、多层元数据重启恢复、L0/L1 查询与墓碑遮蔽、引用计数延迟删文件验收、跨层移动保盘、`FaultInjectionFs` 注入 rename 失败回滚、单比特 MANIFEST 损坏拦截）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：166/166 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：166/166 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：166/166 Passed（0 data races）

### M1.6b：`CompactionWorker` 分层多路归并引擎与 `FlushMemTableToL0`
- **交付文件**：
  - `include/nexuskv/storage/compaction.h`、`src/storage/compaction.cpp`（对标 LevelDB Leveled Compaction：L0 达阈值触发闭环重叠范围扩展；L1..Ln 按 `10x` 指数容量评分选层；非 L0 无重叠单文件支持零重写 `is_trivial_move`；K-路最小堆归并严格强制 `fill_cache=false, verify_checksums=true` 防冲刷热点缓存；自动折叠同键旧版本；安全墓碑回收（更深层无重叠才物理丢弃，否则保留防旧值复活）；输出切分与失败自动清理半成品；复用 `FlushMemTableToL0`）
  - `CMakeLists.txt`（加入 `compaction.cpp` 并注册 `compaction_test`）
  - `tests/unit/compaction_test.cpp`（新增 11 个用例：覆盖 MemTable 刷盘、L0 闭环扩展且零缓存污染、保留/回收墓碑双场景、Trivial Move、L1→L2 切分不重叠文件、写/读故障半成品清理）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：177/177 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：177/177 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：177/177 Passed（0 data races）

### M1.6c：`DbEngine` 顶层完整单机 LSM-Tree 闭环与强杀崩溃恢复
- **交付文件**：
  - `include/nexuskv/storage/db_engine.h`、`src/storage/db_engine.cpp`（严格锁序 `write_mu_ -> version_mu_ -> meta_mu_` 零死锁；串行写路径 `Put/Delete` 含 Write Stall 与安全 WAL 轮转；读路径短锁抓取一致快照 `{active_mem_, immutable_mem_, version, seq}` 后全程无锁 `Get` 与最小堆归并 `Scan`；后台 `BackgroundFlush` 坚持在 MANIFEST 持久化后才删旧 WAL；`BackgroundCompaction` 支持级联合并；启动恢复完整重放未归档 WAL 截断半写尾部、去重已落盘序号并清理旧 WAL/孤儿 SSTable）
  - `CMakeLists.txt`（加入 `db_engine.cpp` 并注册 `db_engine_test` 与 `db_engine_fault_test`）
  - `tests/unit/db_engine_test.cpp`、`tests/fault/db_engine_fault_test.cpp`（新增 11 个集成与故障恢复用例：覆盖多次 Flush + 自动/手动 Compaction 对照 `std::map` 黄金模型、BlockCache 热点加速、2 写 + 3 读/扫并发压测、`FaultInjectionFs` 掉电零丢失、尾部半写截断重开、孤儿文件清理、以及 `fork() + kill(SIGKILL)` 真强杀子进程恢复零丢失验证）
- **Review 拦截与修正记录**：
  1. 补齐 `DbEngine::Get(std::string_view key, std::string* value)` 两参数便捷重载，与 `Put`/`Delete` 接口对称。
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：188/188 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：188/188 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：188/188 Passed（0 data races，含 `SIGKILL` 强杀恢复）

### M1.7：单机微基准压测工具与 Phase 1 全景架构文档
- **交付文件**：
  - `benchmarks/storage_bench.cpp`（固定默认种子 `1096`，覆盖 `WalSyncPolicy`、`BlockCache`、`BloomFilter`、`Scan_100` 四组对比微基准，输出精确 OPS、逻辑带宽与 P50/P95/P99 微秒延迟）
  - `CMakeLists.txt`（新增 `NEXUSKV_BUILD_BENCHMARKS` 开关与 `nexuskv_storage_bench` 目标）
  - `docs/benchmarks.md`（记录 WSL2 Release `-O3` 实测基线：`PeriodicFlush` 31.7 万 ops/s 提速 511.9x；16 分片 `BlockCache` 131.7 万 ops/s 提速 12.5x、命中率 96.01%；`BloomFilter` 434.3 万 ops/s 提速 42.9x）
  - `docs/guides/phase1_storage_engine.md`（Phase 1 端到端全景流程图：模块依赖、写路径/Write Stall/后台 Flush+Compaction、无锁读快照、崩溃恢复与单向锁序铁律）
- **WSL2 独立验收结果**：
  - `Debug + -Werror` & `Release (-O3) + -Werror` 零告警编译通过，`nexuskv_storage_bench --seed=1096` 实测数据稳定可复现
  - **Phase 1（单机 LSM-Tree 存储引擎）全部 7 个里程碑圆满完成！**

---

## Phase 2：Multi-Reactor 网络接入与 Redis RESP 协议层

### M2.1：流式 `RespParser` / `RespEncoder` + `CommandDispatcher`
- **交付文件**：
  - `include/nexuskv/net/resp.h`、`src/net/resp.cpp`（对标 Redis RESP2 / Kvrocks：增量流式状态机支持 Multi-Bulk 数组与 Inline 文本命令，维护 `line_scan_pos_` 保持 $O(N)$ 防逐字节半包退化，二进制安全支持 `\r\n` 与 `\0`，上限防护防恶意大包 OOM，缓冲区自动紧缩，提供全套 RESP2 响应编码器）
  - `include/nexuskv/net/command_dispatcher.h`、`src/net/command_dispatcher.cpp`（对接 `DbEngine` 支持 `PING`、`SET [SYNC]`、`GET`、`DEL`（多键精确计数）、`SCAN`（标准 `[next_cursor, [keys...]]` + `MATCH prefix*` + `COUNT`）、`INFO`、`COMMAND`、`CLIENT`、`QUIT`，并预留 `WriteHandler` 钩子供 Phase 3 Raft 复制与 `-MOVED` 重定向）
  - `CMakeLists.txt`（加入网络源码并注册 `resp_test`）
  - `tests/unit/resp_test.cpp`（新增 14 个用例：覆盖粘包 Pipeline、逐 1 字节极端半包、二进制安全、全部命令与 `WriteHandler` 钩子并发测试）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：202/202 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：202/202 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：202/202 Passed（0 data races）

### M2.2：$O(1)$ `TimingWheel` + Linux `epoll`/`eventfd`/`timerfd` `EventLoop`
- **交付文件**：
  - `include/nexuskv/net/timing_wheel.h`、`src/net/timing_wheel.cpp`（对标 Muduo 单线程时间轮：哈希定位 + 链表 `splice` 实现 $O(1)$ `Add`/`Touch`/`Remove`，`Tick()` 先摘除到期条目再执行回调支持安全重入）
  - `include/nexuskv/net/event_loop.h`、`src/net/event_loop.cpp`（对标 Muduo One-Loop-Per-Thread：`epoll_create1(EPOLL_CLOEXEC)` + `eventfd` 跨线程无锁安全唤醒 + `timerfd` 毫秒级周期定时；每批次构造 `shared_ptr<Channel>` 快照防回调自删 UAF；紧凑 `epoll_event` 值拷贝防 UBSan 未对齐；粘性 `Quit()` 启动前调用不死锁并排空嵌套 pending 任务）
  - `CMakeLists.txt`（加入 `timing_wheel.cpp`、`event_loop.cpp` 并注册 `event_loop_test`）
  - `tests/unit/event_loop_test.cpp`（新增 10 个用例：涵盖时间轮精确到期/续命/重入、pipe 读写与回调自删防 UAF、4 生产者并发投递 2000 回调 TSan 零竞争、`timerfd` 驱动时间轮与启动前 `Quit()`）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：212/212 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：212/212 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：212/212 Passed（0 data races）

### M2.3：Multi-Reactor `TcpServer` + `RespServer` + `nexuskv_server` 与端到端压测
- **交付文件**：
  - `include/nexuskv/net/tcp_server.h`、`src/net/tcp_server.cpp`（通用可复用 Multi-Reactor 服务端：`MainReactor` `accept4(SOCK_NONBLOCK|SOCK_CLOEXEC)` + `TCP_NODELAY` + `EMFILE` 退避恢复 + `signalfd` 信号停机 + Round-Robin 派发至 `SubReactor` 线程池；每个 `SubReactor` 独占 `EventLoop` 与 `TimingWheel` 实现空闲连接自动断连；慢连接输出缓冲上限保护与优雅写后关断 `ShutdownAfterWrite`）
  - `include/nexuskv/net/resp_server.h`、`src/net/resp_server.cpp`（组装 `TcpServer` + 每连接独立 `RespParser` + `CommandDispatcher`，自动合并单次读到的 Pipeline 多命令响应并支持注入 Phase 3 Raft `WriteHandler`）
  - `src/server/nexuskv_server_main.cpp`（独立服务端进程 `nexuskv_server`，支持 `--host`/`--port`/`--data-dir`/`--io-threads`/`--wal-sync`/`--idle-timeout-ms`，`signalfd` 优雅刷盘退出）
  - `tests/integration/resp_server_test.cpp`（6 个真实回环 TCP 集成测试：重启持久化、20 命令 Pipeline 与逐 1 字节极端半包、协议错误断连、时间轮空闲踢出与保活对比、4 SubReactor 8 并发客户端 4,800 次往返压测、`-MOVED` 重定向钩子）
  - `benchmarks/resp_bench.py`（零依赖 Python 3 原生 TCP RESP2 压测脚本）
  - `docs/benchmarks.md`（追加 Phase 2 Release 实测：`pipeline=16` 下 PING 87,510 QPS / SET 72,107 QPS / GET 83,576 QPS，`SIGTERM` 优雅退出码 0）
  - 流程图解：`docs/guides/phase2_network_resp.md`
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：218/218 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：218/218 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：218/218 Passed（0 data races）
  - **Phase 2（Multi-Reactor 网络层与 Redis RESP 协议）全部里程碑圆满完成！**

---

## Phase 3：3 节点 Raft 分布式集群

### M3.1：`BinaryFrameCodec` 轻量二进制帧 + Raft RPC 编解码 + `RaftLogStore` 持久化
- **交付文件**：
  - `include/nexuskv/raft/binary_frame.h`、`src/raft/binary_frame.cpp`（20B 定长小端头部 `Magic("NXRF")/Version/MsgType/RequestId/BodyLen` + Payload + 4B Masked CRC32C；流式 `BinaryFrameDecoder` 处理粘包、逐字节半包、恶意超大长度与错误锁存；完整实现 `RequestVote`、`AppendEntries` 及二进制安全 `RaftKvCommand(SET/DEL)` 编解码）
  - `include/nexuskv/raft/raft_log_store.h`、`src/raft/raft_log_store.cpp`（对标 Raft Figure 2 三项持久状态：元数据 `raft_meta` 走 `tmp -> Sync -> Close -> Rename -> SyncDir` 原子替换且防任期回退/同任期改票；1-based `raft_log.wal` 支持批量 `Sync`、冲突后缀物理 `TruncateSuffix`、尾部半写截断恢复及中间篡改检测防静默丢数）
  - `CMakeLists.txt`（加入 `binary_frame.cpp`、`raft_log_store.cpp` 并注册 `raft_storage_test`）
  - `tests/unit/raft_storage_test.cpp`（新增 10 个用例，含 `FaultInjectionFs` 掉电与 rename 失败、逐字节半写截断、中间损坏拒绝）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：228/228 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：228/228 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：228/228 Passed（0 data races）

### M3.2：复用 Multi-Reactor 的 `PeerRpc` + MIT 6.824 / Raft Figure 2 共识核心 `RaftNode`
- **交付文件**：
  - `include/nexuskv/raft/peer_rpc.h`、`src/raft/peer_rpc.cpp`（`PeerRpcServer` 直接复用 Phase 2 `TcpServer` + 每连接独立 `BinaryFrameDecoder`；`PeerRpcClient` 非阻塞 `connect/send/recv` + `poll` 统一截止时间 + `request_id`/消息类型严格核验，线程安全无共享 socket 竞争）
  - `include/nexuskv/raft/raft_node.h`、`src/raft/raft_node.cpp`（严格实现 Raft Figure 2 & Figure 8：随机选举超时、`RequestVote` 先落盘后投票与日志最新度校验、`AppendEntries` MIT 6.824 冲突快速回退与防旧短 RPC 误删后缀、Figure 8 仅当前任期日志带动多数派提交、单线程 `ApplierLoop` 顺序回放至 `DbEngine`、以及直连 Phase 2 `RespServer` 的 `MakeRespWriteHandler()` 生成精确 `-MOVED <leader_addr>` 重定向；同步适配 GCC 11 + glibc 2.35 TSan 的 `WaitUntilMonotonic` 单调切片等待）
  - `CMakeLists.txt`（加入 `peer_rpc.cpp`、`raft_node.cpp` 并注册 `peer_rpc_test`、`raft_node_test`）
  - `tests/unit/peer_rpc_test.cpp`（5 个真实 TCP RPC 单测：往返、4 并发线程 240 次往返、拒连快速失败、对端卡死精确超时、坏帧断连）
  - `tests/unit/raft_node_test.cpp`（5 个共识状态机单测：单节点选举与 `SET`/`DEL` 应用、`FaultInjectionFs` 落盘失败拒票与日志最新度、冲突截断与短旧前缀保护、Follower `-MOVED` 重定向、高任期卸任唤醒在途提案）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：238/238 Passed（0 warnings）
  - `ASan + UBSan + -Werror`：238/238 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：238/238 Passed（0 data races）

### M3.3：`nexuskv_server` 集群 CLI 模式 + 3 节点真实 TCP Raft 集群与故障切换集成测试
- **交付文件**：
  - `src/server/nexuskv_server_main.cpp`（向后兼容单机模式，新增 `--node-id`、`--raft-host`、`--raft-port`、`--client-addr`、`--raft-dir`、`--peers` 集群参数；集群模式下主线程通过 `sigwait` 接管 `SIGINT`/`SIGTERM`，严格按 `raft_node->Stop() -> server.Stop() -> raft_node.reset() -> engine->Close()` 顺序停机，既防在途 `Propose` 阻塞退场又彻底杜绝 UAF）
  - `tests/integration/raft_cluster_test.cpp`（4 个真实回环 TCP 3 节点端到端集成测试：`ElectsSingleLeaderAndReplicatesWritesOverRealRespTcp`、`FollowerRedirectsWritesWithMovedToLeader`、`KillLeaderFailoverAndOldLeaderRejoinCatchUp` 杀 Leader 故障切换与旧 Leader 重启追齐防脑裂、`MinorityCannotCommitWritesWithoutQuorum` 1/3 少数派拒绝提交）
  - `CMakeLists.txt`（注册 `raft_cluster_test`）
- **WSL2 独立验收结果**：
  - `Debug + -Werror`：`ThreeNodeCluster` 4/4（连续重复 2 轮无抖动，累计 242/242 Passed，0 warnings）
  - `ASan + UBSan + -Werror`：`ThreeNodeCluster` 4/4 Passed（0 leaks / 0 UB）
  - `TSan + -Werror`：`ThreeNodeCluster` 4/4 Passed（0 data races）
  - **真实 3 进程 `nexuskv_server` 集群实测**：自动选主、Follower `-MOVED` 重定向、全节点同步、`SIGTERM` 杀主后自动切主与优雅退出（全部退出码 `0`）全部一次通过！

### M3.4：Docker 3 节点部署编排、GitHub Actions 三套 Sanitizer CI 与全栈文档收官
- **交付文件**：
  - `deploy/Dockerfile`（Ubuntu 22.04 多阶段 `Release -O3 -Werror` 生产镜像，最小运行时镜像 + 非 root 用户 `nexuskv`）
  - `deploy/docker-compose.yml`（3 节点 Raft 集群 `node1`/`node2`/`node3` 一键编排，独立持久化数据卷、`SIGTERM` 优雅退出、暴露 `6379`/`6380`/`6381`）
  - `.github/workflows/ci.yml`（GitHub Actions 自动化 CI：`debug-werror`、`asan-ubsan`、`tsan`、`release-smoke` 4 套矩阵全覆盖）
  - `docs/guides/phase3_raft_cluster.md`（Phase 3 全流程图解与自顶向下代码导读）
  - `README.md`（项目总览架构图、真实压测基线表、编译验收命令、单机/3 节点/Docker 快速上手与 9 篇导读地图）
- **WSL2 最终全量四矩阵验收结果**：
  - `YAML 语法校验`：`deploy/docker-compose.yml` 与 `.github/workflows/ci.yml` 均通过 `yaml.safe_load` 校验
  - `Debug + -Werror`：**242/242 Passed**（0 warnings）
  - `ASan + UBSan + -Werror`：**242/242 Passed**（0 leaks / 0 UB）
  - `TSan + -Werror`：**242/242 Passed**（0 data races）
  - `Release (-O3) + -Werror`：`nexuskv_server` 与 `nexuskv_storage_bench` 零告警编通，`--seed=1096 --scale=small` 冒烟实测通过
  - **NexusKV（Phase 1 + Phase 2 + Phase 3）全部 18 次里程碑提交圆满收官！**
