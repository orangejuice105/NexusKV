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
