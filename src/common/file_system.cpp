// POSIX 文件操作与可注入故障的装饰器实现；所有错误保留操作及路径上下文。
#include "nexuskv/common/file_system.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <system_error>
#include <utility>

#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

namespace nexuskv {

SequentialFile::~SequentialFile() = default;
RandomAccessFile::~RandomAccessFile() = default;
WritableFile::~WritableFile() = default;
FileLock::~FileLock() = default;
FileSystem::~FileSystem() = default;

namespace {

struct DirCloser {
  void operator()(DIR* dir) const noexcept {
    if (dir != nullptr) {
      (void)::closedir(dir);
    }
  }
};

constexpr std::size_t kBufferSize = 64U * 1024U;
constexpr std::uint64_t kMaxOffset =
    static_cast<std::uint64_t>(std::numeric_limits<off_t>::max());

// errno 必须在其他库调用之前保存；error_code 使用线程安全的系统错误消息转换。
Status PosixError(const std::string& context, int error) {
  return Status::IOError(context,
                         std::error_code(error, std::generic_category()).message());
}

// 仅对尚未完成的系统调用重试；短读、短写由各自循环累计实际传输量。
template <typename Operation>
auto RetryEintr(Operation&& operation) -> decltype(operation()) {
  decltype(operation()) value;
  do {
    value = operation();
  } while (value == -1 && errno == EINTR);
  return value;
}

// fd 以 RAII 兜底，覆盖构造句柄时分配内存失败和所有中途返回路径。
class OwnedFd {
 public:
  explicit OwnedFd(int fd) : fd_(fd) {}
  OwnedFd(const OwnedFd&) = delete;
  OwnedFd& operator=(const OwnedFd&) = delete;
  OwnedFd(OwnedFd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
  OwnedFd& operator=(OwnedFd&&) = delete;
  ~OwnedFd() {
    if (fd_ >= 0) {
      (void)::close(fd_);
    }
  }
  int get() const { return fd_; }
  int Close() {
    const int descriptor = std::exchange(fd_, -1);
    // Linux 即使 close 返回 EINTR 也已释放 fd；重试可能误关其他线程复用的 fd。
    return descriptor < 0 ? 0 : ::close(descriptor);
  }

 private:
  int fd_;
};

int OpenFile(const std::string& path, int flags) {
  return RetryEintr([&] { return ::open(path.c_str(), flags | O_CLOEXEC, 0644); });
}

// 所有 POSIX 文件系统实例共用一张表。用打开后的设备号和 inode 识别路径别名。
using LockId = std::pair<dev_t, ino_t>;
std::mutex file_lock_mu;
std::set<LockId> locked_files;

class PosixFileLock final : public FileLock {
 public:
  // 调用者已持有 file_lock_mu 和内核锁。登记失败时由 OwnedFd 关闭描述符并解锁。
  PosixFileLock(OwnedFd fd, LockId id) : fd_(std::move(fd)), id_(id) {
    locked_files.insert(id_);
  }
  ~PosixFileLock() override {
    std::lock_guard<std::mutex> lock(file_lock_mu);
    locked_files.erase(id_);
    // fork 后父子共享打开的文件描述。子进程只能关闭继承的副本，不能解除父进程的锁。
    if (::getpid() == owner_) {
      (void)RetryEintr([this] { return ::flock(fd_.get(), LOCK_UN); });
    }
    (void)fd_.Close();
  }

 private:
  OwnedFd fd_;
  const LockId id_;
  const pid_t owner_ = ::getpid();
};

// 分块读取，避免调用方请求极大 n 时先分配 n 字节；错误时保留已经读到的前缀。
Status ReadFile(int fd, const std::string& path, std::uint64_t offset,
                std::size_t n, bool positional, std::string* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("Read result is null", path);
  }
  result->clear();
  std::array<char, kBufferSize> buffer{};
  while (result->size() < n) {
    std::size_t count = std::min(n - result->size(), buffer.size());
    if (positional) {
      // 超出 off_t 的偏移必在可表示文件范围外，按 EOF 处理，禁止窄化回绕。
      if (offset > kMaxOffset) {
        break;
      }
      count = static_cast<std::size_t>(std::min<std::uint64_t>(
          static_cast<std::uint64_t>(count), kMaxOffset - offset + 1U));
    }
    const ssize_t bytes = RetryEintr([&] {
      return positional
                 ? ::pread(fd, buffer.data(), count, static_cast<off_t>(offset))
                 : ::read(fd, buffer.data(), count);
    });
    if (bytes < 0) {
      return PosixError("read " + path, errno);
    }
    if (bytes == 0) {
      break;
    }
    const auto transferred = static_cast<std::size_t>(bytes);
    result->append(buffer.data(), transferred);
    if (positional) {
      offset += static_cast<std::uint64_t>(transferred);
    }
  }
  return Status::OK();
}

class PosixSequentialFile final : public SequentialFile {
 public:
  PosixSequentialFile(std::string path, OwnedFd fd)
      : path_(std::move(path)), fd_(std::move(fd)) {}
  Status Read(std::size_t n, std::string* result) override {
    return ReadFile(fd_.get(), path_, 0, n, false, result);
  }
  Status Skip(std::uint64_t n) override {
    const off_t current = RetryEintr([&] { return ::lseek(fd_.get(), 0, SEEK_CUR); });
    if (current < 0) {
      return PosixError("seek " + path_, errno);
    }
    if (n > kMaxOffset - static_cast<std::uint64_t>(current)) {
      return Status::InvalidArgument("Skip offset exceeds off_t", path_);
    }
    const auto target = static_cast<off_t>(static_cast<std::uint64_t>(current) + n);
    if (RetryEintr([&] { return ::lseek(fd_.get(), target, SEEK_SET); }) < 0) {
      return PosixError("seek " + path_, errno);
    }
    return Status::OK();
  }

 private:
  const std::string path_;
  OwnedFd fd_;
};

class PosixRandomAccessFile final : public RandomAccessFile {
 public:
  PosixRandomAccessFile(std::string path, OwnedFd fd)
      : path_(std::move(path)), fd_(std::move(fd)) {}
  Status Read(std::uint64_t offset, std::size_t n,
              std::string* result) const override {
    // 只有局部缓冲会改变；pread 不修改 fd 的共享偏移，因此无需读锁。
    return ReadFile(fd_.get(), path_, offset, n, true, result);
  }

 private:
  const std::string path_;
  OwnedFd fd_;
};

class PosixWritableFile final : public WritableFile {
 public:
  PosixWritableFile(std::string path, OwnedFd fd)
      : path_(std::move(path)), fd_(std::move(fd)) {}
  ~PosixWritableFile() override { (void)Close(); }

  Status Append(std::string_view data) override {
    if (fd_.get() < 0) {
      return Closed();
    }
    // 小块先填缓冲；放不下时先合并冲刷，剩余大块直接写，避免额外复制。
    const std::size_t copied = std::min(data.size(), buffer_.size() - used_);
    if (copied > 0) {
      std::memcpy(buffer_.data() + used_, data.data(), copied);
      used_ += copied;
      data.remove_prefix(copied);
    }
    if (data.empty()) {
      return Status::OK();
    }
    Status status = Flush();
    if (!status.ok()) {
      return status;
    }
    if (data.size() >= buffer_.size()) {
      std::size_t written = 0;
      return WriteAll(data, &written);
    }
    std::memcpy(buffer_.data(), data.data(), data.size());
    used_ = data.size();
    return Status::OK();
  }

  Status Flush() override {
    if (fd_.get() < 0) {
      return Closed();
    }
    std::size_t written = 0;
    Status status = WriteAll(std::string_view(buffer_.data(), used_), &written);
    // 发生短写后报错时只保留未写出的尾部，后续 Flush 不会重复已写字节。
    used_ -= written;
    if (used_ > 0 && written > 0) {
      std::memmove(buffer_.data(), buffer_.data() + written, used_);
    }
    return status;
  }

  Status Sync() override {
    Status status = Flush();
    if (!status.ok()) {
      return status;
    }
    if (RetryEintr([&] { return ::fdatasync(fd_.get()); }) < 0) {
      return PosixError("fdatasync " + path_, errno);
    }
    return Status::OK();
  }

  Status Truncate(std::uint64_t size) override {
    if (size > kMaxOffset) {
      return Status::InvalidArgument("Truncate size exceeds off_t", path_);
    }
    Status status = Flush();
    if (!status.ok()) {
      return status;
    }
    const auto length = static_cast<off_t>(size);
    if (RetryEintr([&] { return ::ftruncate(fd_.get(), length); }) < 0) {
      return PosixError("ftruncate " + path_, errno);
    }
    if (RetryEintr([&] { return ::lseek(fd_.get(), 0, SEEK_END); }) < 0) {
      return PosixError("seek end " + path_, errno);
    }
    return Status::OK();
  }

  Status Close() override {
    if (fd_.get() < 0) {
      return Status::OK();
    }
    Status status = Flush();
    const int closed = fd_.Close();
    const int close_error = errno;
    used_ = 0;
    // Flush 失败也必须关闭；优先保留首先发生的错误供调用方诊断。
    if (!status.ok()) {
      return status;
    }
    return closed < 0 ? PosixError("close " + path_, close_error) : Status::OK();
  }

 private:
  Status Closed() const { return Status::IOError("file is closed", path_); }
  Status WriteAll(std::string_view data, std::size_t* written) {
    *written = 0;
    while (*written < data.size()) {
      const std::size_t count = std::min(
          data.size() - *written,
          static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
      const ssize_t bytes = RetryEintr(
          [&] { return ::write(fd_.get(), data.data() + *written, count); });
      if (bytes < 0) {
        return PosixError("write " + path_, errno);
      }
      if (bytes == 0) {
        return Status::IOError("write made no progress", path_);
      }
      *written += static_cast<std::size_t>(bytes);
    }
    return Status::OK();
  }

  const std::string path_;
  OwnedFd fd_;
  std::array<char, kBufferSize> buffer_{};
  std::size_t used_ = 0;
};

Status OpenWritableFile(const std::string& path, int flags,
                        std::unique_ptr<WritableFile>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("writable result is null", path);
  }
  result->reset();
  OwnedFd fd(OpenFile(path, flags));
  if (fd.get() < 0) {
    return PosixError("open " + path, errno);
  }
  *result = std::make_unique<PosixWritableFile>(path, std::move(fd));
  return Status::OK();
}

}  // namespace

Status PosixFileSystem::NewSequentialFile(
    const std::string& path, std::unique_ptr<SequentialFile>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("sequential result is null", path);
  }
  result->reset();
  OwnedFd fd(OpenFile(path, O_RDONLY));
  if (fd.get() < 0) {
    return PosixError("open " + path, errno);
  }
  *result = std::make_unique<PosixSequentialFile>(path, std::move(fd));
  return Status::OK();
}

Status PosixFileSystem::NewRandomAccessFile(
    const std::string& path, std::unique_ptr<RandomAccessFile>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("random access result is null", path);
  }
  result->reset();
  OwnedFd fd(OpenFile(path, O_RDONLY));
  if (fd.get() < 0) {
    return PosixError("open " + path, errno);
  }
  *result = std::make_unique<PosixRandomAccessFile>(path, std::move(fd));
  return Status::OK();
}

Status PosixFileSystem::NewWritableFile(
    const std::string& path, std::unique_ptr<WritableFile>* result) {
  return OpenWritableFile(path, O_CREAT | O_WRONLY | O_TRUNC, result);
}

Status PosixFileSystem::NewAppendableFile(
    const std::string& path, std::unique_ptr<WritableFile>* result) {
  return OpenWritableFile(path, O_CREAT | O_WRONLY | O_APPEND, result);
}

Status PosixFileSystem::LockFile(const std::string& path,
                                 std::unique_ptr<FileLock>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("锁句柄输出指针为空", path);
  }
  // 旧句柄的析构也要获取 file_lock_mu，必须在进入临界区前释放。
  result->reset();
  OwnedFd fd(OpenFile(path, O_CREAT | O_RDWR));
  if (fd.get() < 0) {
    return PosixError("open " + path, errno);
  }
  struct stat info {};
  if (RetryEintr([&] { return ::fstat(fd.get(), &info); }) < 0) {
    return PosixError("fstat " + path, errno);
  }
  const LockId id{info.st_dev, info.st_ino};
  std::lock_guard<std::mutex> lock(file_lock_mu);
  if (locked_files.count(id) != 0U) {
    return Status::Busy("目录已被同进程其他实例锁定", path);
  }
  if (RetryEintr([&] { return ::flock(fd.get(), LOCK_EX | LOCK_NB); }) < 0) {
    const int error = errno;
    if (error == EWOULDBLOCK || error == EAGAIN) {
      return Status::Busy("目录已被其他进程锁定", path);
    }
    return PosixError("flock " + path, error);
  }
  *result = std::make_unique<PosixFileLock>(std::move(fd), id);
  return Status::OK();
}

Status PosixFileSystem::FileExists(const std::string& path, bool* exists) {
  if (exists == nullptr) {
    return Status::InvalidArgument("exists result is null", path);
  }
  *exists = false;
  struct stat info {};
  if (RetryEintr([&] { return ::stat(path.c_str(), &info); }) == 0) {
    *exists = true;
    return Status::OK();
  }
  const int error = errno;
  return error == ENOENT || error == ENOTDIR ? Status::OK()
                                           : PosixError("stat " + path, error);
}

Status PosixFileSystem::GetFileSize(const std::string& path, std::uint64_t* size) {
  if (size == nullptr) {
    return Status::InvalidArgument("size result is null", path);
  }
  *size = 0;
  struct stat info {};
  if (RetryEintr([&] { return ::stat(path.c_str(), &info); }) < 0) {
    return PosixError("stat " + path, errno);
  }
  if (info.st_size < 0) {
    return Status::IOError("negative file size", path);
  }
  *size = static_cast<std::uint64_t>(info.st_size);
  return Status::OK();
}

Status PosixFileSystem::CreateDirIfMissing(const std::string& dir) {
  // 按路径分量 mkdir，保留 .. 和符号链接的实际解析语义，且逐次处理 EINTR。
  if (dir.empty()) {
    return Status::IOError("empty directory path");
  }
  std::filesystem::path current;
  for (const auto& component : std::filesystem::path(dir)) {
    current /= component;
    if (RetryEintr([&] { return ::mkdir(current.c_str(), 0755); }) == 0) {
      continue;
    }
    const int error = errno;
    if (error != EEXIST) {
      return PosixError("mkdir " + current.string(), error);
    }
    struct stat info {};
    if (RetryEintr([&] { return ::stat(current.c_str(), &info); }) < 0) {
      return PosixError("stat directory " + current.string(), errno);
    }
    if (!S_ISDIR(info.st_mode)) {
      return Status::IOError("path is not a directory", current.string());
    }
  }
  return Status::OK();
}

Status PosixFileSystem::ListDir(const std::string& dir,
                               std::vector<std::string>* entries) {
  if (entries == nullptr) {
    return Status::InvalidArgument("directory entries result is null", dir);
  }
  entries->clear();
  DIR* raw_directory;
  do {
    raw_directory = ::opendir(dir.c_str());
  } while (raw_directory == nullptr && errno == EINTR);
  if (raw_directory == nullptr) {
    return PosixError("opendir " + dir, errno);
  }
  std::unique_ptr<DIR, DirCloser> directory(raw_directory);
  while (true) {
    errno = 0;
    const dirent* entry = ::readdir(directory.get());
    if (entry == nullptr) {
      const int error = errno;
      if (error == EINTR) {
        continue;
      }
      if (error != 0) {
        entries->clear();
        return PosixError("readdir " + dir, error);
      }
      break;
    }
    const std::string name(entry->d_name);
    if (name != "." && name != "..") {
      entries->push_back(name);
    }
  }
  std::sort(entries->begin(), entries->end());
  if (::closedir(directory.release()) < 0) {
    return PosixError("closedir " + dir, errno);
  }
  return Status::OK();
}

Status PosixFileSystem::RemoveFile(const std::string& path) {
  return RetryEintr([&] { return ::unlink(path.c_str()); }) < 0
             ? PosixError("unlink " + path, errno)
             : Status::OK();
}

Status PosixFileSystem::RenameFile(const std::string& src, const std::string& dst) {
  return RetryEintr([&] { return ::rename(src.c_str(), dst.c_str()); }) < 0
             ? PosixError("rename " + src + " -> " + dst, errno)
             : Status::OK();
}

Status PosixFileSystem::SyncDir(const std::string& dir) {
  OwnedFd fd(OpenFile(dir, O_RDONLY | O_DIRECTORY));
  if (fd.get() < 0) {
    return PosixError("open directory " + dir, errno);
  }
  Status status = Status::OK();
  if (RetryEintr([&] { return ::fsync(fd.get()); }) < 0) {
    status = PosixError("fsync directory " + dir, errno);
  }
  const int closed = fd.Close();
  const int close_error = errno;
  if (!status.ok()) {
    return status;
  }
  return closed < 0 ? PosixError("close directory " + dir, close_error)
                    : Status::OK();
}

Status PosixFileSystem::TruncateFile(const std::string& path, std::uint64_t size) {
  if (size > kMaxOffset) {
    return Status::InvalidArgument("TruncateFile size exceeds off_t", path);
  }
  return RetryEintr(
             [&] { return ::truncate(path.c_str(), static_cast<off_t>(size)); }) < 0
             ? PosixError("truncate " + path, errno)
             : Status::OK();
}

std::shared_ptr<FileSystem> NewPosixFileSystem() {
  return std::make_shared<PosixFileSystem>();
}

// 下列字段只允许在 mu_ 内访问，包括底层句柄；弱引用防止追踪表与写句柄成环。
struct FaultInjectionFs::State {
  struct Rule {
    std::string substring;
    std::size_t remaining;
    std::size_t partial_bytes = 0;
  };
  struct Handle;
  struct FileState {
    std::string path;
    std::uint64_t size = 0;
    std::uint64_t synced_size = 0;
    bool dirty = false;
    bool linked = true;
    std::vector<std::weak_ptr<Handle>> handles;
  };
  struct Handle {
    std::unique_ptr<WritableFile> file;
    std::shared_ptr<FileState> tracked;
    bool closed = false;
  };

  explicit State(std::shared_ptr<FileSystem> base) : base_(std::move(base)) {}

  // 每条规则各自计数；多个规则同时触发时取注册顺序最早的一条。
  static const Rule* Match(std::vector<Rule>& rules, const std::string& path,
                           const std::string* other_path = nullptr) {
    const Rule* matched = nullptr;
    for (auto& rule : rules) {
      if (path.find(rule.substring) == std::string::npos &&
          (other_path == nullptr ||
           other_path->find(rule.substring) == std::string::npos)) {
        continue;
      }
      if (rule.remaining > 0) {
        --rule.remaining;
      } else if (matched == nullptr) {
        matched = &rule;
      }
    }
    return matched;
  }

  // 截断不能把新扩展的零字节视为已同步；收缩时降低原来的持久化上限。
  static void RecordTruncate(FileState& tracked, std::uint64_t size) {
    tracked.size = size;
    tracked.synced_size = std::min(tracked.synced_size, size);
    tracked.dirty = tracked.size != tracked.synced_size;
  }

  std::mutex mu_;
  std::shared_ptr<FileSystem> base_;
  std::vector<Rule> write_rules;
  std::vector<Rule> read_rules;
  std::vector<Rule> sync_rules;
  std::vector<Rule> rename_rules;
  std::map<std::string, std::shared_ptr<FileState>> files;
};

class FaultInjectionFs::SequentialFileWrapper final : public SequentialFile {
 public:
  SequentialFileWrapper(std::shared_ptr<State> state, std::string path,
                        std::unique_ptr<SequentialFile> file)
      : state_(std::move(state)), path_(std::move(path)), file_(std::move(file)) {}
  Status Read(std::size_t n, std::string* result) override {
    if (result == nullptr) {
      return Status::InvalidArgument("Read result is null", path_);
    }
    result->clear();
    std::lock_guard<std::mutex> lock(state_->mu_);
    if (State::Match(state_->read_rules, path_) != nullptr) {
      return Status::IOError("injected read error", path_);
    }
    return file_->Read(n, result);
  }
  Status Skip(std::uint64_t n) override {
    std::lock_guard<std::mutex> lock(state_->mu_);
    return file_->Skip(n);
  }

 private:
  std::shared_ptr<State> state_;
  const std::string path_;
  std::unique_ptr<SequentialFile> file_;
};

class FaultInjectionFs::RandomAccessFileWrapper final : public RandomAccessFile {
 public:
  RandomAccessFileWrapper(std::shared_ptr<State> state, std::string path,
                          std::unique_ptr<RandomAccessFile> file)
      : state_(std::move(state)), path_(std::move(path)), file_(std::move(file)) {}
  Status Read(std::uint64_t offset, std::size_t n,
              std::string* result) const override {
    if (result == nullptr) {
      return Status::InvalidArgument("Read result is null", path_);
    }
    result->clear();
    std::lock_guard<std::mutex> lock(state_->mu_);
    if (State::Match(state_->read_rules, path_) != nullptr) {
      return Status::IOError("injected read error", path_);
    }
    return file_->Read(offset, n, result);
  }

 private:
  std::shared_ptr<State> state_;
  const std::string path_;
  std::unique_ptr<RandomAccessFile> file_;
};

class FaultInjectionFs::WritableFileWrapper final : public WritableFile {
 public:
  WritableFileWrapper(std::shared_ptr<State> state, std::shared_ptr<State::Handle> handle)
      : state_(std::move(state)), handle_(std::move(handle)) {}
  ~WritableFileWrapper() override { (void)Close(); }

  Status Append(std::string_view data) override {
    std::lock_guard<std::mutex> lock(state_->mu_);
    if (handle_->closed) {
      return Closed();
    }
    auto& tracked = *handle_->tracked;
    const auto* rule = State::Match(state_->write_rules, tracked.path);
    if (rule != nullptr && rule->partial_bytes == 0) {
      return Status::IOError("injected write error", tracked.path);
    }
    const auto count = rule == nullptr ? data.size()
                                       : std::min(data.size(), rule->partial_bytes);
    if (static_cast<std::uint64_t>(count) > kMaxOffset - tracked.size) {
      return Status::InvalidArgument("Append size exceeds off_t", tracked.path);
    }
    // 即使底层发生真实的部分写错误，也必须把该文件纳入掉电回滚。
    tracked.dirty = true;
    Status status = handle_->file->Append(data.substr(0, count));
    if (!status.ok()) {
      return status;
    }
    tracked.size += static_cast<std::uint64_t>(count);
    if (rule != nullptr) {
      status = handle_->file->Flush();
      if (!status.ok()) {
        return status;
      }
      return Status::IOError("injected partial write error", tracked.path);
    }
    return Status::OK();
  }

  Status Flush() override {
    std::lock_guard<std::mutex> lock(state_->mu_);
    return handle_->closed ? Closed() : handle_->file->Flush();
  }

  Status Sync() override {
    std::lock_guard<std::mutex> lock(state_->mu_);
    if (handle_->closed) {
      return Closed();
    }
    auto& tracked = *handle_->tracked;
    if (State::Match(state_->sync_rules, tracked.path) != nullptr) {
      return Status::IOError("injected sync error", tracked.path);
    }
    Status status = handle_->file->Sync();
    if (!status.ok()) {
      return status;
    }
    if (tracked.linked) {
      // 采用实际大小，包含底层真实部分写后再次成功 Sync 的字节。
      status = state_->base_->GetFileSize(tracked.path, &tracked.size);
      if (!status.ok()) {
        return status;
      }
    }
    tracked.synced_size = tracked.size;
    tracked.dirty = false;
    return Status::OK();
  }

  Status Truncate(std::uint64_t size) override {
    std::lock_guard<std::mutex> lock(state_->mu_);
    if (handle_->closed) {
      return Closed();
    }
    Status status = handle_->file->Truncate(size);
    if (status.ok()) {
      State::RecordTruncate(*handle_->tracked, size);
    }
    return status;
  }

  Status Close() override {
    std::lock_guard<std::mutex> lock(state_->mu_);
    if (handle_->closed) {
      return Status::OK();
    }
    Status status = handle_->file->Close();
    handle_->closed = true;
    // 锁内销毁底层句柄，避免析构兜底写入与 DropUnsyncedData 并发。
    handle_->file.reset();
    return status;
  }

 private:
  Status Closed() const {
    return Status::IOError("file is closed", handle_->tracked->path);
  }
  std::shared_ptr<State> state_;
  std::shared_ptr<State::Handle> handle_;
};

FaultInjectionFs::FaultInjectionFs(std::shared_ptr<FileSystem> base)
    : state_(std::make_shared<State>(base ? std::move(base) : NewPosixFileSystem())) {}
FaultInjectionFs::~FaultInjectionFs() = default;

void FaultInjectionFs::InjectWriteError(std::string path_substr,
                                      std::size_t trigger_after_calls,
                                      std::size_t max_bytes_before_fail) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  state_->write_rules.push_back(
      {std::move(path_substr), trigger_after_calls, max_bytes_before_fail});
}

void FaultInjectionFs::InjectReadError(std::string path_substr,
                                     std::size_t trigger_after_calls) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  state_->read_rules.push_back({std::move(path_substr), trigger_after_calls, 0});
}

void FaultInjectionFs::InjectSyncError(std::string path_substr,
                                     std::size_t trigger_after_calls) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  state_->sync_rules.push_back({std::move(path_substr), trigger_after_calls, 0});
}

void FaultInjectionFs::InjectRenameError(std::string path_substr,
                                       std::size_t trigger_after_calls) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  state_->rename_rules.push_back({std::move(path_substr), trigger_after_calls, 0});
}

void FaultInjectionFs::ClearFaults() {
  std::lock_guard<std::mutex> lock(state_->mu_);
  state_->write_rules.clear();
  state_->read_rules.clear();
  state_->sync_rules.clear();
  state_->rename_rules.clear();
}

Status FaultInjectionFs::NewSequentialFile(
    const std::string& path, std::unique_ptr<SequentialFile>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("sequential result is null", path);
  }
  // 在加锁前销毁旧输出；它本身也可能是需要同一把锁的装饰器句柄。
  result->reset();
  std::lock_guard<std::mutex> lock(state_->mu_);
  std::unique_ptr<SequentialFile> file;
  Status status = state_->base_->NewSequentialFile(path, &file);
  if (status.ok()) {
    *result = std::make_unique<SequentialFileWrapper>(state_, path, std::move(file));
  }
  return status;
}

Status FaultInjectionFs::NewRandomAccessFile(
    const std::string& path, std::unique_ptr<RandomAccessFile>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("random access result is null", path);
  }
  result->reset();
  std::lock_guard<std::mutex> lock(state_->mu_);
  std::unique_ptr<RandomAccessFile> file;
  Status status = state_->base_->NewRandomAccessFile(path, &file);
  if (status.ok()) {
    *result = std::make_unique<RandomAccessFileWrapper>(state_, path, std::move(file));
  }
  return status;
}

Status FaultInjectionFs::OpenWritable(
    const std::string& path, bool append, std::unique_ptr<WritableFile>* result) {
  if (result == nullptr) {
    return Status::InvalidArgument("writable result is null", path);
  }
  result->reset();
  std::lock_guard<std::mutex> lock(state_->mu_);
  std::unique_ptr<WritableFile> file;
  Status status = append ? state_->base_->NewAppendableFile(path, &file)
                         : state_->base_->NewWritableFile(path, &file);
  if (!status.ok()) {
    return status;
  }
  std::uint64_t size = 0;
  if (append) {
    status = state_->base_->GetFileSize(path, &size);
    if (!status.ok()) {
      return status;
    }
  }
  auto found = state_->files.find(path);
  std::shared_ptr<State::FileState> tracked;
  if (append && found != state_->files.end()) {
    // 重新打开不能把此前本装饰器写入但未 Sync 的尾部提升为已持久化数据。
    tracked = found->second;
  } else {
    if (found != state_->files.end()) {
      found->second->linked = false;
    }
    tracked = std::make_shared<State::FileState>();
    tracked->path = path;
    tracked->size = size;
    tracked->synced_size = size;
    state_->files[path] = tracked;
  }
  auto handle = std::make_shared<State::Handle>();
  handle->file = std::move(file);
  handle->tracked = tracked;
  // 移除过期弱引用，使反复打开同一 WAL 的追踪开销保持有界。
  auto& handles = tracked->handles;
  handles.erase(std::remove_if(handles.begin(), handles.end(),
                               [](const auto& weak) { return weak.expired(); }),
                handles.end());
  handles.push_back(handle);
  *result = std::make_unique<WritableFileWrapper>(state_, std::move(handle));
  return Status::OK();
}

Status FaultInjectionFs::NewWritableFile(
    const std::string& path, std::unique_ptr<WritableFile>* result) {
  return OpenWritable(path, false, result);
}

Status FaultInjectionFs::NewAppendableFile(
    const std::string& path, std::unique_ptr<WritableFile>* result) {
  return OpenWritable(path, true, result);
}

Status FaultInjectionFs::LockFile(const std::string& path,
                                  std::unique_ptr<FileLock>* result) {
  // 锁不参与写入计数或掉电回滚，直接沿用底层文件系统的互斥语义。
  return state_->base_->LockFile(path, result);
}

Status FaultInjectionFs::FileExists(const std::string& path, bool* exists) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  return state_->base_->FileExists(path, exists);
}

Status FaultInjectionFs::GetFileSize(const std::string& path, std::uint64_t* size) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  return state_->base_->GetFileSize(path, size);
}

Status FaultInjectionFs::CreateDirIfMissing(const std::string& dir) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  return state_->base_->CreateDirIfMissing(dir);
}

Status FaultInjectionFs::ListDir(const std::string& dir,
                               std::vector<std::string>* entries) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  return state_->base_->ListDir(dir, entries);
}

Status FaultInjectionFs::RemoveFile(const std::string& path) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  Status status = state_->base_->RemoveFile(path);
  if (status.ok()) {
    const auto found = state_->files.find(path);
    if (found != state_->files.end()) {
      // 已打开但被 unlink 的句柄仍合法，后续操作不能污染同路径新文件的记录。
      found->second->linked = false;
      state_->files.erase(found);
    }
  }
  return status;
}

Status FaultInjectionFs::RenameFile(const std::string& src, const std::string& dst) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  if (State::Match(state_->rename_rules, src, &dst) != nullptr) {
    return Status::IOError("injected rename error", src + " -> " + dst);
  }
  Status status = state_->base_->RenameFile(src, dst);
  if (!status.ok() || src == dst) {
    return status;
  }
  const auto target = state_->files.find(dst);
  if (target != state_->files.end()) {
    target->second->linked = false;
    state_->files.erase(target);
  }
  const auto source = state_->files.find(src);
  if (source != state_->files.end()) {
    auto tracked = source->second;
    state_->files.erase(source);
    tracked->path = dst;
    state_->files[dst] = std::move(tracked);
  }
  return status;
}

Status FaultInjectionFs::SyncDir(const std::string& dir) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  return state_->base_->SyncDir(dir);
}

Status FaultInjectionFs::TruncateFile(const std::string& path, std::uint64_t size) {
  std::lock_guard<std::mutex> lock(state_->mu_);
  const auto found = state_->files.find(path);
  if (found != state_->files.end()) {
    // 先排空活动句柄，避免其缓冲在路径截断之后恢复被删除的尾部。
    for (const auto& weak : found->second->handles) {
      const auto handle = weak.lock();
      if (handle && !handle->closed) {
        Status status = handle->file->Flush();
        if (!status.ok()) {
          return status;
        }
      }
    }
  }
  Status status = state_->base_->TruncateFile(path, size);
  if (!status.ok()) {
    return status;
  }
  if (found != state_->files.end()) {
    State::RecordTruncate(*found->second, size);
    for (const auto& weak : found->second->handles) {
      const auto handle = weak.lock();
      if (handle && !handle->closed) {
        status = handle->file->Truncate(size);
        if (!status.ok()) {
          return status;
        }
      }
    }
  }
  return Status::OK();
}

Status FaultInjectionFs::DropUnsyncedData() {
  std::lock_guard<std::mutex> lock(state_->mu_);
  for (const auto& entry : state_->files) {
    auto& tracked = *entry.second;
    if (!tracked.dirty) {
      continue;
    }
    bool exists = false;
    Status status = state_->base_->FileExists(tracked.path, &exists);
    if (!status.ok()) {
      return status;
    }
    if (!exists) {
      continue;
    }
    // 底层接口没有“丢弃缓冲”操作，因此先 Flush 再截断，整个过程由锁串行化。
    // 不经本装饰器的 Sync，因而不会推进 synced_size，也不受注入规则干扰。
    for (const auto& weak : tracked.handles) {
      const auto handle = weak.lock();
      if (handle && !handle->closed) {
        status = handle->file->Flush();
        if (!status.ok()) {
          return status;
        }
      }
    }
    status = state_->base_->TruncateFile(tracked.path, tracked.synced_size);
    if (!status.ok()) {
      return status;
    }
    for (const auto& weak : tracked.handles) {
      const auto handle = weak.lock();
      if (handle && !handle->closed) {
        status = handle->file->Truncate(tracked.synced_size);
        if (!status.ok()) {
          return status;
        }
      }
    }
    tracked.size = tracked.synced_size;
    tracked.dirty = false;
  }
  return Status::OK();
}

}  // namespace nexuskv
