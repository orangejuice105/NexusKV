// 定义公共操作结果 Status，用错误码和可选消息表达失败原因。
// 沿用 LevelDB 的紧凑设计：成功只保存空指针，失败时才分配消息缓冲区。
// 同时提供值语义的复制与移动，便于把结果直接作为函数返回值。
#ifndef NEXUSKV_COMMON_STATUS_H_
#define NEXUSKV_COMMON_STATUS_H_

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace nexuskv {

// [[nodiscard]] 提醒调用方检查返回的 Status，避免把失败结果无意中丢弃。
// 这是编译期诊断提示；是否成功仍由 ok() 和各个错误判断函数表达。
class [[nodiscard]] Status {
 public:
  // enum class 避免枚举名泄漏到外层作用域；uint8_t 让错误码固定占一个字节。
  enum class Code : std::uint8_t {
    kOk = 0,
    kNotFound = 1,
    kCorruption = 2,
    kNotSupported = 3,
    kInvalidArgument = 4,
    kIOError = 5,
    kBusy = 6,
    kTimedOut = 7,
  };

  // 默认构造就是 OK，不分配堆内存；noexcept 表示该操作承诺不抛出异常。
  // 复制需要为错误消息另建缓冲区；移动只转移所有权，因此可声明 noexcept。
  Status() noexcept = default;
  Status(const Status& other);
  Status& operator=(const Status& other);
  Status(Status&& other) noexcept = default;
  Status& operator=(Status&& other) noexcept = default;
  ~Status() = default;

  // 具名工厂让调用处直接表达失败类型，而不用手动组合错误码。
  // string_view 只借用传入的字节，避免先构造临时 string；工厂内部再保存消息副本。
  // msg2 非空时按“msg: msg2”拼接，适合补充文件名、键名等上下文。
  static Status OK() noexcept;
  static Status NotFound(std::string_view msg, std::string_view msg2 = {});
  static Status Corruption(std::string_view msg, std::string_view msg2 = {});
  static Status NotSupported(std::string_view msg, std::string_view msg2 = {});
  static Status InvalidArgument(std::string_view msg, std::string_view msg2 = {});
  static Status IOError(std::string_view msg, std::string_view msg2 = {});
  static Status Busy(std::string_view msg, std::string_view msg2 = {});
  static Status TimedOut(std::string_view msg, std::string_view msg2 = {});

  // 高频成功路径只比较指针；这些只读查询无需分配内存，也不会抛异常。
  bool ok() const noexcept { return state_ == nullptr; }
  Code code() const noexcept;
  bool IsNotFound() const noexcept { return code() == Code::kNotFound; }
  bool IsCorruption() const noexcept { return code() == Code::kCorruption; }
  bool IsNotSupported() const noexcept { return code() == Code::kNotSupported; }
  bool IsInvalidArgument() const noexcept {
    return code() == Code::kInvalidArgument;
  }
  bool IsIOError() const noexcept { return code() == Code::kIOError; }
  bool IsBusy() const noexcept { return code() == Code::kBusy; }
  bool IsTimedOut() const noexcept { return code() == Code::kTimedOut; }
  // 返回缓冲区上的只读视图，不复制消息；使用期间须保持本对象及消息存储有效。
  std::string_view Message() const noexcept;
  // 面向日志生成“错误类型: 消息”的独立字符串，这一步可能发生内存分配。
  std::string ToString() const;

 private:
  Status(Code code, std::string_view msg, std::string_view msg2);

  // 常见 64 位平台上的对象布局（共 8 字节）：[state_ 指针]。
  // 指针为空表示 OK，成功路径零堆分配；失败时指向 5 + 消息长度个字节：
  // state_ -> [0..3]长度（小端 uint32_t） [4]错误码 [5..]消息（无需结尾 '\0'）。
  // unique_ptr<const char[]> 独占整个数组并自动 delete[]；const 使建成的内容只读。
  std::unique_ptr<const char[]> state_;
};

}  // namespace nexuskv

#endif  // NEXUSKV_COMMON_STATUS_H_
