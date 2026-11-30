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
