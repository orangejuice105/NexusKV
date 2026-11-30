// 验证 Status 的成功与错误语义、消息边界，以及复制和移动后的所有权。
// 用统一的错误工厂表覆盖全部错误类型，避免不同错误分支的行为出现偏差。
// 编译期断言同时固定单指针大小和不抛异常的构造、移动约定。
#include "nexuskv/common/status.h"

#include <array>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include <gtest/gtest.h>

namespace nexuskv {
namespace {

// static_assert 在编译时检查设计约束；这里无需等到运行测试才发现布局或异常约定变化。
static_assert(sizeof(Status) == sizeof(void*));
static_assert(std::is_nothrow_default_constructible_v<Status>);
static_assert(std::is_nothrow_move_constructible_v<Status>);
static_assert(std::is_nothrow_move_assignable_v<Status>);

// 函数指针把签名相同的具名工厂放进一张表，同一组检查即可遍历全部错误类型。
using Factory = Status (*)(std::string_view, std::string_view);

// 每项绑定错误码、工厂与日志前缀，保证构造结果和对外显示可以一一核对。
struct ErrorCase {
  Status::Code code;
  Factory factory;
  std::string_view prefix;
};

constexpr std::array<ErrorCase, 7> kErrorCases{{
    {Status::Code::kNotFound, &Status::NotFound, "NotFound"},
    {Status::Code::kCorruption, &Status::Corruption, "Corruption"},
    {Status::Code::kNotSupported, &Status::NotSupported, "NotSupported"},
    {Status::Code::kInvalidArgument, &Status::InvalidArgument, "Invalid argument"},
    {Status::Code::kIOError, &Status::IOError, "IO error"},
    {Status::Code::kBusy, &Status::Busy, "Busy"},
    {Status::Code::kTimedOut, &Status::TimedOut, "Timed out"},
}};

// 同时核对错误码和所有 IsXxx 谓词，防止某个便捷判断误认其他错误类型。
void ExpectCode(const Status& status, Status::Code code) {
  EXPECT_EQ(status.code(), code);
  EXPECT_EQ(status.ok(), code == Status::Code::kOk);
  EXPECT_EQ(status.IsNotFound(), code == Status::Code::kNotFound);
  EXPECT_EQ(status.IsCorruption(), code == Status::Code::kCorruption);
  EXPECT_EQ(status.IsNotSupported(), code == Status::Code::kNotSupported);
  EXPECT_EQ(status.IsInvalidArgument(), code == Status::Code::kInvalidArgument);
  EXPECT_EQ(status.IsIOError(), code == Status::Code::kIOError);
  EXPECT_EQ(status.IsBusy(), code == Status::Code::kBusy);
  EXPECT_EQ(status.IsTimedOut(), code == Status::Code::kTimedOut);
}

// 验证默认构造与 OK() 工厂都生成成功状态、空消息和相同的文本表示。
TEST(StatusTest, DefaultConstructionAndOkFactory) {
  const Status default_status;
  const Status factory_status = Status::OK();
  for (const Status* status : {&default_status, &factory_status}) {
    ExpectCode(*status, Status::Code::kOk);
    EXPECT_TRUE(status->Message().empty());
    EXPECT_EQ(status->ToString(), "OK");
  }
}

// 验证全部错误工厂的错误码、判断函数和带消息的文本输出保持一致。
TEST(StatusTest, ErrorFactoriesAndPredicates) {
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    const Status status = error.factory("message", {});
    ExpectCode(status, error.code);
    EXPECT_EQ(status.Message(), "message");
    EXPECT_EQ(status.ToString(), std::string(error.prefix) + ": message");
  }
}

// 验证省略第二段消息时，各错误工厂只保留传入的第一段内容。
TEST(StatusTest, DefaultSecondMessageIsEmpty) {
  EXPECT_EQ(Status::NotFound("key").Message(), "key");
  EXPECT_EQ(Status::Corruption("block").Message(), "block");
  EXPECT_EQ(Status::NotSupported("feature").Message(), "feature");
  EXPECT_EQ(Status::InvalidArgument("option").Message(), "option");
  EXPECT_EQ(Status::IOError("file").Message(), "file");
  EXPECT_EQ(Status::Busy("queue").Message(), "queue");
  EXPECT_EQ(Status::TimedOut("deadline").Message(), "deadline");
}

// 验证双消息拼接、仅第二段非空及两段全空的边界，并检查空消息错误的复制。
TEST(StatusTest, MessageJoiningAndEmptyMessages) {
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    const Status joined = error.factory("first", "second");
    EXPECT_EQ(joined.Message(), "first: second");
    EXPECT_EQ(joined.ToString(), std::string(error.prefix) + ": first: second");

    const Status only_second = error.factory({}, "second");
    EXPECT_EQ(only_second.Message(), ": second");
    EXPECT_EQ(only_second.ToString(), std::string(error.prefix) + ": : second");

    const Status empty = error.factory({}, {});
    ExpectCode(empty, error.code);
    EXPECT_TRUE(empty.Message().empty());
    EXPECT_EQ(empty.ToString(), error.prefix);

    const Status empty_copy(empty);
    ExpectCode(empty_copy, error.code);
    EXPECT_TRUE(empty_copy.Message().empty());
    EXPECT_EQ(empty_copy.ToString(), error.prefix);
  }
}

// 验证消息拥有独立副本，且原字符串改变后仍完整保留内嵌的空字符。
TEST(StatusTest, MessagesOwnTheirBytesAndPreserveEmbeddedNulls) {
  std::string first("a\0b", 3);
  std::string second("c\0d", 3);
  const std::string expected = first + ": " + second;
  const Status status = Status::IOError(first, second);
  first.assign("changed");
  second.clear();
  EXPECT_EQ(status.Message(), std::string_view(expected));
  EXPECT_EQ(status.ToString(), std::string("IO error: ") + expected);
}

// 验证超过 65535 字节的消息在长度编码、读取与复制后仍然完整。
TEST(StatusTest, MultiByteMessageLengthSurvivesCopying) {
  const std::string message(65537, 'x');
  const Status status = Status::Corruption(message);
  const Status copy(status);
  EXPECT_EQ(status.Message().size(), message.size());
  EXPECT_EQ(status.Message(), std::string_view(message));
  EXPECT_EQ(copy.Message(), std::string_view(message));
}

// 验证复制构造为错误消息建立独立存储，且成功状态也可正确复制。
TEST(StatusTest, CopyConstructionIsDeep) {
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    Status original = error.factory("retained", {});
    const Status copy(original);
    EXPECT_NE(copy.Message().data(), original.Message().data());
    original = Status::OK();
    ExpectCode(copy, error.code);
    EXPECT_EQ(copy.Message(), "retained");
  }
  const Status ok;
  const Status copy(ok);
  ExpectCode(copy, Status::Code::kOk);
}

// 验证复制赋值能替换成功或错误状态、返回自身引用，并可再赋值回成功。
TEST(StatusTest, CopyAssignmentReplacesOkAndErrorDestinations) {
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    Status original = error.factory("retained", {});
    Status target;
    EXPECT_EQ(&(target = original), &target);
    ExpectCode(target, error.code);
    EXPECT_NE(target.Message().data(), original.Message().data());

    target = Status::Busy("old message");
    target = original;
    EXPECT_NE(target.Message().data(), original.Message().data());
    original = Status::OK();
    ExpectCode(target, error.code);
    EXPECT_EQ(target.Message(), "retained");

    const Status ok;
    target = ok;
    ExpectCode(target, Status::Code::kOk);
    EXPECT_TRUE(target.Message().empty());
    EXPECT_EQ(target.ToString(), "OK");
    target = ok;
    ExpectCode(target, Status::Code::kOk);
  }
}

// 验证成功和错误状态通过别名进行自复制赋值后都保持原有内容。
TEST(StatusTest, SelfCopyAssignmentPreservesState) {
  Status ok;
  const Status& ok_alias = ok;
  ok = ok_alias;
  ExpectCode(ok, Status::Code::kOk);
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    Status status = error.factory("retained", {});
    const Status& alias = status;
    status = alias;
    ExpectCode(status, error.code);
    EXPECT_EQ(status.Message(), "retained");
  }
}

// 验证移动构造复用原消息地址、保留错误内容，并让源对象回到成功状态。
TEST(StatusTest, MoveConstructionTransfersState) {
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    Status original = error.factory("moved", {});
    const char* message = original.Message().data();
    const Status moved(std::move(original));
    ExpectCode(moved, error.code);
    EXPECT_EQ(moved.Message(), "moved");
    EXPECT_EQ(moved.Message().data(), message);
    ExpectCode(original, Status::Code::kOk);
  }
  Status ok;
  const Status moved(std::move(ok));
  ExpectCode(moved, Status::Code::kOk);
}

// 验证移动赋值释放目标旧状态并接管原消息，也能用成功状态清除错误。
TEST(StatusTest, MoveAssignmentReplacesExistingState) {
  for (const auto& error : kErrorCases) {
    SCOPED_TRACE(error.prefix);
    Status original = error.factory("moved", {});
    const char* message = original.Message().data();
    Status target = Status::IOError("old message");
    EXPECT_EQ(&(target = std::move(original)), &target);
    ExpectCode(target, error.code);
    EXPECT_EQ(target.Message(), "moved");
    EXPECT_EQ(target.Message().data(), message);
    ExpectCode(original, Status::Code::kOk);

    Status ok;
    target = std::move(ok);
    ExpectCode(target, Status::Code::kOk);
    EXPECT_TRUE(target.Message().empty());
  }
}

}  // namespace
}  // namespace nexuskv
