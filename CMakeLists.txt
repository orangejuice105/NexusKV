# 配置公共基础设施的 C++17 静态库、单元测试与可选运行时检查。
# 告警和 Sanitizer 参数分别封装成接口目标，让依赖关系决定参数的传播范围。
# 测试优先使用本机 GTest，并在运行测试时发现用例，保持构建职责清晰。
cmake_minimum_required(VERSION 3.16)
project(NexusKV VERSION 0.1.0 LANGUAGES CXX)

# 固定使用标准 C++17，并关闭编译器扩展，便于在不同编译器间保持一致。
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(NEXUSKV_BUILD_TESTS "Build NexusKV unit tests" ON)
option(NEXUSKV_BUILD_BENCHMARKS "Build NexusKV benchmarks" ON)
option(NEXUSKV_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(NEXUSKV_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(NEXUSKV_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(NEXUSKV_WERROR "Treat NexusKV compiler warnings as errors" OFF)

# ASan 检查内存访问，TSan 检查线程竞争；两者的插桩和运行时机制不兼容，
# 不能放在同一个可执行文件中，因此在配置阶段就拒绝同时开启。
if(NEXUSKV_ENABLE_ASAN AND NEXUSKV_ENABLE_TSAN)
  message(FATAL_ERROR "AddressSanitizer and ThreadSanitizer cannot be enabled together")
endif()

# INTERFACE 目标只携带编译要求，不生成库文件；谁链接它，谁接收这些告警。
# 避免使用全局告警选项，否则 -Werror 等要求也会落到第三方 GTest 源码上。
# 主库和本项目测试显式链接此目标，GTest 自身的构建不会被这些告警污染。
add_library(nexuskv_compile_options INTERFACE)
target_compile_options(nexuskv_compile_options INTERFACE
  -Wall
  -Wextra
  -Wpedantic
  -Wconversion
  -Wsign-conversion
  -Wshadow
  -Wnon-virtual-dtor
)
if(NEXUSKV_WERROR)
  target_compile_options(nexuskv_compile_options INTERFACE -Werror)
endif()

# Sanitizer 既要在编译时插入检查，也要在链接时带上对应运行库。
# 单独封装后可通过主库 PUBLIC 传播给使用方，确保最终测试程序正确链接。
add_library(nexuskv_sanitizers INTERFACE)
if(NEXUSKV_ENABLE_ASAN OR NEXUSKV_ENABLE_UBSAN OR NEXUSKV_ENABLE_TSAN)
  # 调试信息和保留的栈帧指针帮助 Sanitizer 报出可读的调用栈。
  set(nexuskv_sanitizer_options -g -fno-omit-frame-pointer)
  if(NEXUSKV_ENABLE_ASAN)
    list(APPEND nexuskv_sanitizer_options -fsanitize=address)
  endif()
  if(NEXUSKV_ENABLE_UBSAN)
    list(APPEND nexuskv_sanitizer_options
      -fsanitize=undefined -fno-sanitize-recover=all)
  endif()
  if(NEXUSKV_ENABLE_TSAN)
    list(APPEND nexuskv_sanitizer_options -fsanitize=thread)
  endif()
  target_compile_options(nexuskv_sanitizers INTERFACE ${nexuskv_sanitizer_options})
  target_link_options(nexuskv_sanitizers INTERFACE ${nexuskv_sanitizer_options})
endif()

# STATIC 将公共组件打包为静态库；命名空间别名给使用方一个稳定的链接名称。
find_package(Threads REQUIRED)
add_library(nexuskv STATIC
  src/common/status.cpp
  src/common/options.cpp
  src/common/crc32.cpp
  src/common/logger.cpp
  src/common/bounded_thread_pool.cpp
  src/common/file_system.cpp
  src/storage/wal.cpp
  src/storage/internal_key.cpp
  src/storage/memtable.cpp
  src/storage/bloom_filter.cpp
  src/storage/block_cache.cpp
  src/storage/sstable.cpp
  src/storage/version_set.cpp
  src/storage/compaction.cpp
  src/storage/db_engine.cpp
  src/net/resp.cpp
  src/net/command_dispatcher.cpp
  src/net/timing_wheel.cpp
  src/net/event_loop.cpp
  src/net/tcp_server.cpp
  src/net/resp_server.cpp
  src/raft/binary_frame.cpp
  src/raft/peer_rpc.cpp
  src/raft/raft_log_store.cpp
  src/raft/raft_node.cpp
)
add_library(NexusKV::nexuskv ALIAS nexuskv)
target_compile_features(nexuskv PUBLIC cxx_std_17)
target_include_directories(nexuskv PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
# PUBLIC 是主库及其使用方都需要的要求；PRIVATE 只约束主库自身的编译。
target_link_libraries(nexuskv
  PUBLIC nexuskv_sanitizers Threads::Threads
  PRIVATE nexuskv_compile_options
)

# 独立服务进程复用网络层与存储引擎，并继承统一告警和运行时检查参数。
add_executable(nexuskv_server src/server/nexuskv_server_main.cpp)
target_link_libraries(nexuskv_server PRIVATE
  nexuskv nexuskv_compile_options)

# 微基准独立于单元测试，关闭测试时也可单独构建。
if(NEXUSKV_BUILD_BENCHMARKS)
  add_executable(nexuskv_storage_bench benchmarks/storage_bench.cpp)
  target_link_libraries(nexuskv_storage_bench PRIVATE
    nexuskv nexuskv_compile_options)
endif()

if(NEXUSKV_BUILD_TESTS)
  include(CTest)
  include(GoogleTest)
  # 优先复用本机安装；找不到时再拉取固定版本，避免依赖随上游变动。
  find_package(GTest QUIET)
  if(NOT GTest_FOUND)
    include(FetchContent)
    set(INSTALL_GTEST OFF CACHE BOOL "Disable GoogleTest installation" FORCE)
    set(BUILD_GMOCK OFF CACHE BOOL "Disable GoogleMock" FORCE)
    set(gtest_force_shared_crt ON CACHE BOOL "Use the shared MSVC runtime" FORCE)
    FetchContent_Declare(googletest
      GIT_REPOSITORY https://github.com/google/googletest.git
      GIT_TAG v1.14.0
      GIT_SHALLOW TRUE
    )
    FetchContent_MakeAvailable(googletest)
  endif()

  # 统一各测试程序的链接方式，后续添加用例文件时无需重复配置。
  function(nexuskv_add_unit_test target_name source_file)
    add_executable(${target_name} ${source_file})
    target_link_libraries(${target_name} PRIVATE
      nexuskv nexuskv_compile_options GTest::gtest_main)
    # PRE_TEST 把运行测试程序以枚举用例的步骤推迟到 CTest 执行前。
    # 构建阶段只需编译和链接，避免测试运行环境或 Sanitizer 启动问题阻断构建。
    gtest_discover_tests(${target_name} DISCOVERY_MODE PRE_TEST)
  endfunction()

  nexuskv_add_unit_test(status_test tests/unit/status_test.cpp)
  nexuskv_add_unit_test(options_test tests/unit/options_test.cpp)
  nexuskv_add_unit_test(crc32_test tests/unit/crc32_test.cpp)
  nexuskv_add_unit_test(logger_test tests/unit/logger_test.cpp)
  nexuskv_add_unit_test(bounded_thread_pool_test tests/unit/bounded_thread_pool_test.cpp)
  nexuskv_add_unit_test(file_system_test tests/unit/file_system_test.cpp)
  nexuskv_add_unit_test(wal_test tests/unit/wal_test.cpp)
  nexuskv_add_unit_test(internal_key_test tests/unit/internal_key_test.cpp)
  nexuskv_add_unit_test(memtable_test tests/unit/memtable_test.cpp)
  nexuskv_add_unit_test(bloom_filter_test tests/unit/bloom_filter_test.cpp)
  nexuskv_add_unit_test(block_cache_test tests/unit/block_cache_test.cpp)
  nexuskv_add_unit_test(sstable_test tests/unit/sstable_test.cpp)
  nexuskv_add_unit_test(version_set_test tests/unit/version_set_test.cpp)
  nexuskv_add_unit_test(compaction_test tests/unit/compaction_test.cpp)
  nexuskv_add_unit_test(db_engine_test tests/unit/db_engine_test.cpp)
  nexuskv_add_unit_test(resp_test tests/unit/resp_test.cpp)
  nexuskv_add_unit_test(raft_storage_test tests/unit/raft_storage_test.cpp)
  nexuskv_add_unit_test(peer_rpc_test tests/unit/peer_rpc_test.cpp)
  nexuskv_add_unit_test(raft_node_test tests/unit/raft_node_test.cpp)
  nexuskv_add_unit_test(event_loop_test tests/unit/event_loop_test.cpp)
  # 真实 TCP 集成测试复用统一链接、告警和 Sanitizer 配置。
  nexuskv_add_unit_test(resp_server_test tests/integration/resp_server_test.cpp)
  nexuskv_add_unit_test(raft_cluster_test tests/integration/raft_cluster_test.cpp)
  nexuskv_add_unit_test(wal_fault_test tests/fault/wal_fault_test.cpp)
  nexuskv_add_unit_test(db_engine_fault_test tests/fault/db_engine_fault_test.cpp)
endif()
