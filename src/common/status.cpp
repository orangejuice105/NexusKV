// 实现 Status 的错误缓冲区编码、消息读取及复制、移动所需的值语义。
// 成功状态不申请内存；错误状态将长度、错误码和消息紧凑放在同一块堆内存中。
// 小端逐字节编码与 Copy-and-Swap 兼顾可移植性和异常发生时的状态完整性。
#include "nexuskv/common/status.h"

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>

namespace nexuskv {
namespace {

// 匿名命名空间把布局细节限制在本文件内；头部由 4 字节长度和 1 字节错误码组成。
constexpr std::size_t kHeaderSize = 5;
// 长度既要装得进 uint32_t，连同头部也要装得进 size_t，取两者限制的较小值。
constexpr std::size_t kMaxMessageLength =
    std::min(static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max()),
             std::numeric_limits<std::size_t>::max() - kHeaderSize);

// 低字节先写，固定使用小端布局，结果不依赖本机字节序。
// 先拆成字节再 memcpy，避免把任意 char* 强转为 uint32_t* 后产生未对齐访问或严格别名 UB。
// noexcept 说明这里只做位运算和字节复制，不会抛出异常。
void EncodeLength(char* destination, std::uint32_t length) noexcept {
  const std::uint8_t bytes[4] = {
      static_cast<std::uint8_t>(length),
      static_cast<std::uint8_t>(length >> 8U),
      static_cast<std::uint8_t>(length >> 16U),
      static_cast<std::uint8_t>(length >> 24U),
  };
  std::memcpy(destination, bytes, sizeof(bytes));
}

// 与编码对称：memcpy 读出各字节再移位组合，避免未对齐和别名访问的未定义行为。
// 先转成 uint32_t 再左移，确保高位字节也在无符号 32 位类型中运算。
std::uint32_t DecodeLength(const char* source) noexcept {
  std::uint8_t bytes[4];
  std::memcpy(bytes, source, sizeof(bytes));
  return static_cast<std::uint32_t>(bytes[0]) |
         (static_cast<std::uint32_t>(bytes[1]) << 8U) |
         (static_cast<std::uint32_t>(bytes[2]) << 16U) |
         (static_cast<std::uint32_t>(bytes[3]) << 24U);
}

}  // namespace

// string_view 入参不拥有数据；在这里一次分配并复制，让 Status 不依赖调用方字符串的寿命。
// 缓冲区布局：[0..3]长度 [4]错误码 [5..]消息；常见 64 位平台上对象本身只存 8 字节指针。
Status::Status(Code code, std::string_view msg, std::string_view msg2) {
  // 先检查再相加；用“上限减去已用长度”比较，避免长度相加本身先溢出。
  if (msg.size() > kMaxMessageLength ||
      msg2.size() > kMaxMessageLength - msg.size()) {
    throw std::length_error("Status message exceeds the length limit");
  }
  std::size_t message_length = msg.size() + msg2.size();
  // 只有第二段非空才需要两个分隔字节，即使第一段为空也按同一规则拼接。
  if (!msg2.empty()) {
    if (message_length > kMaxMessageLength - 2) {
      throw std::length_error("Status message exceeds the length limit");
    }
    message_length += 2;
  }

  // 先由可写的 unique_ptr 管理构建中的数组，写完后再移交给只读的 state_。
  // 临时智能指针负责自动释放内存，使所有权始终清楚。
  std::unique_ptr<char[]> state(new char[kHeaderSize + message_length]);
  EncodeLength(state.get(), static_cast<std::uint32_t>(message_length));
  const auto code_byte = static_cast<std::uint8_t>(code);
  std::memcpy(state.get() + 4, &code_byte, sizeof(code_byte));
  char* message = state.get() + kHeaderSize;
  // 默认空 string_view 的 data() 可以是 nullptr；空消息直接跳过复制，
  // 避免调用 memcpy(nullptr, 0) 一类不满足指针有效性要求的零长度复制。
  if (!msg.empty()) {
    std::memcpy(message, msg.data(), msg.size());
  }
  if (!msg2.empty()) {
    message += msg.size();
    std::memcpy(message, ": ", 2);
    std::memcpy(message + 2, msg2.data(), msg2.size());
  }
  // std::move 允许转移数组所有权，不复制字节；转移后的临时指针变为空。
  state_ = std::move(state);
}

// unique_ptr 本身禁止共享式复制；这里显式深拷贝，使两个 Status 的消息独立。
// 复制 OK 时保留默认空指针，仍然不发生堆分配。
Status::Status(const Status& other) {
  if (other.state_ != nullptr) {
    const std::size_t state_size =
        kHeaderSize + static_cast<std::size_t>(DecodeLength(other.state_.get()));
    std::unique_ptr<char[]> state(new char[state_size]);
    std::memcpy(state.get(), other.state_.get(), state_size);
    state_ = std::move(state);
  }
}

// Copy-and-Swap：先复制到临时对象，再交换指针；分配失败时原对象保持原样，
// 这就是强异常安全保证。交换后由临时对象析构释放旧消息；地址比较跳过自赋值。
Status& Status::operator=(const Status& other) {
  if (this != &other) {
    Status copy(other);
    state_.swap(copy.state_);
  }
  return *this;
}

// 返回默认对象即可表达成功，整个 OK() 路径零堆分配。
Status Status::OK() noexcept { return Status(); }

// 具名工厂只负责选定错误码，消息拼接和内存管理统一交给私有构造函数。
Status Status::NotFound(std::string_view msg, std::string_view msg2) {
  return Status(Code::kNotFound, msg, msg2);
}

Status Status::Corruption(std::string_view msg, std::string_view msg2) {
  return Status(Code::kCorruption, msg, msg2);
}

Status Status::NotSupported(std::string_view msg, std::string_view msg2) {
  return Status(Code::kNotSupported, msg, msg2);
}

Status Status::InvalidArgument(std::string_view msg, std::string_view msg2) {
  return Status(Code::kInvalidArgument, msg, msg2);
}

Status Status::IOError(std::string_view msg, std::string_view msg2) {
  return Status(Code::kIOError, msg, msg2);
}

Status Status::Busy(std::string_view msg, std::string_view msg2) {
  return Status(Code::kBusy, msg, msg2);
}

Status Status::TimedOut(std::string_view msg, std::string_view msg2) {
  return Status(Code::kTimedOut, msg, msg2);
}

// 空指针直接对应 kOk；错误状态从头部第 4 字节恢复显式的一字节错误码。
Status::Code Status::code() const noexcept {
  if (ok()) {
    return Code::kOk;
  }
  std::uint8_t code_byte;
  std::memcpy(&code_byte, state_.get() + 4, sizeof(code_byte));
  return static_cast<Code>(code_byte);
}

// 直接借用消息区并携带长度，既免复制，也能保留消息内部的 '\0' 字节。
std::string_view Status::Message() const noexcept {
  if (ok()) {
    return {};
  }
  const std::size_t message_length = DecodeLength(state_.get());
  // 无消息时直接返回空视图，无需让调用方处理只含头部的缓冲区位置。
  if (message_length == 0) {
    return {};
  }
  return std::string_view(state_.get() + kHeaderSize, message_length);
}

// 按错误码选择日志前缀；只有消息非空才追加分隔符，避免输出多余的“: ”。
std::string Status::ToString() const {
  std::string result;
  switch (code()) {
    case Code::kOk:
      return "OK";
    case Code::kNotFound:
      result = "NotFound";
      break;
    case Code::kCorruption:
      result = "Corruption";
      break;
    case Code::kNotSupported:
      result = "NotSupported";
      break;
    case Code::kInvalidArgument:
      result = "Invalid argument";
      break;
    case Code::kIOError:
      result = "IO error";
      break;
    case Code::kBusy:
      result = "Busy";
      break;
    case Code::kTimedOut:
      result = "Timed out";
      break;
  }
  const std::string_view message = Message();
  if (!message.empty()) {
    result.append(": ");
    result.append(message.data(), message.size());
  }
  return result;
}

}  // namespace nexuskv
