// 为 WAL、MANIFEST 和 SSTable 提供统一文件接口，并支持确定性的故障与掉电测试。
// 文件句柄独占其资源；顺序读写由调用方串行使用，随机读允许多线程同时调用。
#ifndef NEXUSKV_COMMON_FILE_SYSTEM_H_
#define NEXUSKV_COMMON_FILE_SYSTEM_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "nexuskv/common/status.h"

namespace nexuskv {

// 顺序读取恢复日志，Read 和 Skip 共用当前文件偏移。
class SequentialFile {
 public:
  SequentialFile(const SequentialFile&) = delete;
  SequentialFile& operator=(const SequentialFile&) = delete;
  SequentialFile(SequentialFile&&) = delete;
  SequentialFile& operator=(SequentialFile&&) = delete;
  virtual ~SequentialFile();

  // 先清空结果，再读取至多 n 字节；EOF 返回 OK 和空串，空指针返回 InvalidArgument。
  virtual Status Read(std::size_t n, std::string* result) = 0;
  // 从当前位置向前跳过 n 字节，允许越过文件末尾。
  virtual Status Skip(std::uint64_t n) = 0;

 protected:
  SequentialFile() = default;
};

// 使用独立偏移读取 SSTable，不修改共享偏移；同一句柄的 Read 必须并发安全。
class RandomAccessFile {
 public:
  RandomAccessFile(const RandomAccessFile&) = delete;
  RandomAccessFile& operator=(const RandomAccessFile&) = delete;
  RandomAccessFile(RandomAccessFile&&) = delete;
  RandomAccessFile& operator=(RandomAccessFile&&) = delete;
  virtual ~RandomAccessFile();

  // 先清空结果；不足 n 字节或 EOF 仍返回 OK，空指针返回 InvalidArgument。
  // 各线程应使用各自的 result，且调用期间不得销毁句柄。
  virtual Status Read(std::uint64_t offset, std::size_t n,
                      std::string* result) const = 0;

 protected:
  RandomAccessFile() = default;
};

// 顺序追加句柄；Flush 只进入页缓存，Sync 才建立持久化边界。
class WritableFile {
 public:
  WritableFile(const WritableFile&) = delete;
  WritableFile& operator=(const WritableFile&) = delete;
  WritableFile(WritableFile&&) = delete;
  WritableFile& operator=(WritableFile&&) = delete;
  virtual ~WritableFile();

  virtual Status Append(std::string_view data) = 0;
  virtual Status Flush() = 0;
  // 先 Flush，再把文件内容及恢复文件长度所需的元数据同步到设备。
  virtual Status Sync() = 0;
  // 先 Flush，再调整长度（允许扩展），并把写入偏移定位到新的末尾。
  virtual Status Truncate(std::uint64_t size) = 0;
  // 先 Flush 再释放句柄；重复关闭返回 OK，关闭后其他操作返回 IOError。
  virtual Status Close() = 0;

 protected:
  WritableFile() = default;
};

// 独占锁的生命周期由句柄控制。释放时保留锁文件，避免其他实例锁住不同的 inode。
class FileLock {
 public:
  FileLock(const FileLock&) = delete;
  FileLock& operator=(const FileLock&) = delete;
  FileLock(FileLock&&) = delete;
  FileLock& operator=(FileLock&&) = delete;
  virtual ~FileLock();

 protected:
  FileLock() = default;
};

// 文件系统自身允许并发调用；创建失败时清空输出句柄，所有空输出指针均非法。
class FileSystem {
 public:
  FileSystem() = default;
  FileSystem(const FileSystem&) = delete;
  FileSystem& operator=(const FileSystem&) = delete;
  FileSystem(FileSystem&&) = delete;
  FileSystem& operator=(FileSystem&&) = delete;
  virtual ~FileSystem();

  virtual Status NewSequentialFile(const std::string& path,
                                 std::unique_ptr<SequentialFile>* result) = 0;
  virtual Status NewRandomAccessFile(
      const std::string& path, std::unique_ptr<RandomAccessFile>* result) = 0;
  // 创建或清空文件，权限为 0644（仍受进程 umask 限制）。
  virtual Status NewWritableFile(const std::string& path,
                               std::unique_ptr<WritableFile>* result) = 0;
  // 创建或追加文件，通过 O_APPEND 保证每次系统写入从末尾开始。
  virtual Status NewAppendableFile(const std::string& path,
                                 std::unique_ptr<WritableFile>* result) = 0;
  // 打开或创建锁文件，已有持有者时立即返回 Busy；销毁句柄即解锁。
  virtual Status LockFile(const std::string& path,
                          std::unique_ptr<FileLock>* result) = 0;
  // 路径不存在时返回 OK，并设置 exists=false；其他查询错误返回 IOError。
  virtual Status FileExists(const std::string& path, bool* exists) = 0;
  virtual Status GetFileSize(const std::string& path, std::uint64_t* size) = 0;
  // 递归创建目录，已有目录视为成功；遇到普通文件则返回 IOError。
  virtual Status CreateDirIfMissing(const std::string& dir) = 0;
  // 仅返回直接子项的名称，排除 . 和 ..，按字典序排列。
  virtual Status ListDir(const std::string& dir,
                         std::vector<std::string>* entries) = 0;
  virtual Status RemoveFile(const std::string& path) = 0;
  // 原子替换目标路径；目录项持久化仍需调用 SyncDir。
  virtual Status RenameFile(const std::string& src, const std::string& dst) = 0;
  virtual Status SyncDir(const std::string& dir) = 0;
  // 直接修改磁盘长度；调用方须自行协调同一路径上的普通写句柄。
  virtual Status TruncateFile(const std::string& path, std::uint64_t size) = 0;
};

// Linux/POSIX 实现：随机读使用 pread，顺序写使用 64 KiB 用户态缓冲。
class PosixFileSystem final : public FileSystem {
 public:
  Status NewSequentialFile(const std::string& path,
                           std::unique_ptr<SequentialFile>* result) override;
  Status NewRandomAccessFile(
      const std::string& path,
      std::unique_ptr<RandomAccessFile>* result) override;
  Status NewWritableFile(const std::string& path,
                         std::unique_ptr<WritableFile>* result) override;
  Status NewAppendableFile(const std::string& path,
                           std::unique_ptr<WritableFile>* result) override;
  Status LockFile(const std::string& path,
                  std::unique_ptr<FileLock>* result) override;
  Status FileExists(const std::string& path, bool* exists) override;
  Status GetFileSize(const std::string& path, std::uint64_t* size) override;
  Status CreateDirIfMissing(const std::string& dir) override;
  Status ListDir(const std::string& dir,
                 std::vector<std::string>* entries) override;
  Status RemoveFile(const std::string& path) override;
  Status RenameFile(const std::string& src, const std::string& dst) override;
  Status SyncDir(const std::string& dir) override;
  Status TruncateFile(const std::string& path, std::uint64_t size) override;
};

// 每次返回独立实例，同一进程内的所有实例共用锁文件登记表。
std::shared_ptr<FileSystem> NewPosixFileSystem();

// 包装任意文件系统；所有规则、计数、写句柄和持久化长度均受同一把 mu_ 保护。
// 同一路径的写入由单个顺序写句柄负责；应通过本装饰器执行被追踪文件的变更。
class FaultInjectionFs final : public FileSystem {
 public:
  explicit FaultInjectionFs(std::shared_ptr<FileSystem> base);
  ~FaultInjectionFs() override;

  // 每次注册新增一条规则；只统计命中路径的对应操作，先放行 trigger_after_calls 次。
  // 达到阈值后持续报错，直到 ClearFaults；空子串匹配所有路径。
  // 部分写会先真实追加至多指定字节并 Flush，再返回注入的 IOError。
  void InjectWriteError(std::string path_substr,
                        std::size_t trigger_after_calls = 0,
                        std::size_t max_bytes_before_fail = 0);
  void InjectReadError(std::string path_substr,
                       std::size_t trigger_after_calls = 0);
  void InjectSyncError(std::string path_substr,
                       std::size_t trigger_after_calls = 0);
  // 源路径或目标路径命中均算一次匹配调用。
  void InjectRenameError(std::string path_substr,
                         std::size_t trigger_after_calls = 0);
  // 只清除故障规则，保留已经记录的 Sync 边界。
  void ClearFaults();
  // 模拟掉电：排出活动句柄缓冲后物理截断到 synced_size，并重置活动写偏移，
  // 防止随后 Close/析构把丢弃的数据重新写回；已关闭文件同样参与截断。
  // 新建/清空文件的初始边界为 0，首次追踪追加文件时以已有长度为边界。
  // 只模拟文件内容丢失，不模拟未 SyncDir 的目录项丢失。
  Status DropUnsyncedData();

  Status NewSequentialFile(const std::string& path,
                           std::unique_ptr<SequentialFile>* result) override;
  Status NewRandomAccessFile(
      const std::string& path,
      std::unique_ptr<RandomAccessFile>* result) override;
  Status NewWritableFile(const std::string& path,
                         std::unique_ptr<WritableFile>* result) override;
  Status NewAppendableFile(const std::string& path,
                           std::unique_ptr<WritableFile>* result) override;
  Status LockFile(const std::string& path,
                  std::unique_ptr<FileLock>* result) override;
  Status FileExists(const std::string& path, bool* exists) override;
  Status GetFileSize(const std::string& path, std::uint64_t* size) override;
  Status CreateDirIfMissing(const std::string& dir) override;
  Status ListDir(const std::string& dir,
                 std::vector<std::string>* entries) override;
  Status RemoveFile(const std::string& path) override;
  Status RenameFile(const std::string& src, const std::string& dst) override;
  Status SyncDir(const std::string& dir) override;
  Status TruncateFile(const std::string& path, std::uint64_t size) override;

 private:
  // 共享状态延长到底层句柄销毁，避免文件句柄比装饰器活得更久时悬空访问。
  struct State;
  class SequentialFileWrapper;
  class RandomAccessFileWrapper;
  class WritableFileWrapper;
  Status OpenWritable(const std::string& path, bool append,
                      std::unique_ptr<WritableFile>* result);
  std::shared_ptr<State> state_;
};

}  // namespace nexuskv

#endif  // NEXUSKV_COMMON_FILE_SYSTEM_H_
