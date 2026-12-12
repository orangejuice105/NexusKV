// 覆盖线上二进制协议和 Raft 持久状态，所有落盘操作经由可注入故障的文件系统。
#include "nexuskv/raft/binary_frame.h"
#include "nexuskv/raft/raft_log_store.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace nexuskv {
namespace {

// 重新编码验证全部有效字段，并逐个长度检查截断和额外尾字节。
template <typename T>
void CheckCodec(const T& input, Status (*encode)(const T&, std::string*),
                Status (*decode)(std::string_view, T*)) {
  std::string bytes, rebuilt;
  T decoded;
  ASSERT_TRUE(encode(input, &bytes).ok());
  ASSERT_TRUE(decode(bytes, &decoded).ok());
  ASSERT_TRUE(encode(decoded, &rebuilt).ok());
  EXPECT_EQ(bytes, rebuilt);
  for (std::size_t n = 0; n < bytes.size(); ++n) {
    SCOPED_TRACE(n);
    EXPECT_TRUE(decode(std::string_view(bytes).substr(0, n), &decoded).IsCorruption());
  }
  EXPECT_TRUE(decode(bytes + "x", &decoded).IsCorruption());
}

void ExpectEntries(const std::vector<RaftLogEntry>& actual,
                   const std::vector<RaftLogEntry>& expected) {
  ASSERT_EQ(actual.size(), expected.size());
  for (std::size_t i = 0; i < actual.size(); ++i) {
    EXPECT_EQ(actual[i].index, expected[i].index);
    EXPECT_EQ(actual[i].term, expected[i].term);
    EXPECT_EQ(actual[i].command, expected[i].command);
  }
}

class RaftStorageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern = (std::filesystem::temp_directory_path() /
                           "nexuskv-raft-XXXXXX").string();
    char* const created = ::mkdtemp(pattern.data());
    ASSERT_NE(created, nullptr);
    root_ = created;
    dir_ = root_ + "/nested";
    fs_ = std::make_shared<FaultInjectionFs>(NewPosixFileSystem());
  }
  void TearDown() override {
    store_.reset();
    fs_.reset();
    if (!root_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(root_, error);
      EXPECT_FALSE(static_cast<bool>(error)) << error.message();
    }
  }
  Status Reopen() {
    if (store_) {
      const Status status = store_->Close();
      store_.reset();
      if (!status.ok()) { return status; }
    }
    return RaftLogStore::Open(fs_, dir_, &store_);
  }
  Status ReadWal(std::string* bytes) {
    std::uint64_t size = 0;
    Status status = fs_->GetFileSize(dir_ + "/raft_log.wal", &size);
    if (!status.ok()) { return status; }
    std::unique_ptr<RandomAccessFile> file;
    status = fs_->NewRandomAccessFile(dir_ + "/raft_log.wal", &file);
    return status.ok() ? file->Read(0, static_cast<std::size_t>(size), bytes) : status;
  }
  Status WriteWal(std::string_view bytes) {
    std::unique_ptr<WritableFile> file;
    Status status = fs_->NewWritableFile(dir_ + "/raft_log.wal", &file);
    if (!status.ok()) { return status; }
    status = file->Append(bytes);
    if (status.ok()) { status = file->Sync(); }
    const Status closed = file->Close();
    return status.ok() ? closed : status;
  }
  std::string root_, dir_;
  std::shared_ptr<FaultInjectionFs> fs_;
  std::unique_ptr<RaftLogStore> store_;
};

// 四种类型既能一次处理粘包，也能逐字节处理半包，二进制负载保持原样。
TEST(BinaryFrameTest, CoalescedAndBytewiseRoundTrips) {
  std::vector<BinaryFrame> frames;
  std::string wire;
  for (const auto type : {RaftMsgType::kRequestVoteReq, RaftMsgType::kRequestVoteResp,
                         RaftMsgType::kAppendEntriesReq, RaftMsgType::kAppendEntriesResp}) {
    frames.push_back({type, 0x0102030405060708ULL, std::string("a\0\xff", 3)});
    std::string part;
    ASSERT_TRUE(EncodeBinaryFrame(frames.back(), &part).ok());
    EXPECT_EQ(part.substr(0, 6), std::string("\x46\x52\x58\x4e\x01\x00", 6));
    EXPECT_EQ(part.substr(8, 8), std::string("\x08\x07\x06\x05\x04\x03\x02\x01", 8));
    wire += part;
  }
  BinaryFrameDecoder decoder;
  BinaryFrame out;
  decoder.Feed(wire);
  for (const auto& frame : frames) {
    ASSERT_EQ(decoder.TryDecode(&out), DecodeStatus::kOk);
    EXPECT_EQ(out.type, frame.type);
    EXPECT_EQ(out.request_id, frame.request_id);
    EXPECT_EQ(out.payload, frame.payload);
  }
  EXPECT_EQ(decoder.BufferedBytes(), 0U);
  EXPECT_EQ(decoder.TryDecode(&out), DecodeStatus::kIncomplete);
  std::size_t decoded = 0;
  for (std::size_t i = 0; i < wire.size(); ++i) {
    decoder.Feed(std::string_view(wire).substr(i, 1));
    const auto status = decoder.TryDecode(&out);
    if (status == DecodeStatus::kOk) { ++decoded; EXPECT_EQ(out.payload, frames[0].payload); }
    else { EXPECT_EQ(status, DecodeStatus::kIncomplete); }
  }
  EXPECT_EQ(decoded, frames.size());
  EXPECT_EQ(decoder.BufferedBytes(), 0U);
}

// Magic、版本、类型、超限长度和 CRC 的错误均锁存，Reset 后才能恢复。
TEST(BinaryFrameTest, RejectsCorruptionAndLatchesUntilReset) {
  BinaryFrame frame{RaftMsgType::kRequestVoteReq, 42, "abc"}, out;
  std::string wire;
  ASSERT_TRUE(EncodeBinaryFrame(frame, &wire).ok());
  for (const std::size_t offset : std::vector<std::size_t>{0U, 4U, 6U, 19U, wire.size() - 1U}) {
    BinaryFrameDecoder decoder;
    std::string bad = wire, error, repeated;
    bad[offset] = static_cast<char>(bad[offset] ^ (offset == 19U ? 127 : 1));
    decoder.Feed(bad);
    EXPECT_EQ(decoder.TryDecode(&out, &error), DecodeStatus::kError);
    decoder.Feed(wire);
    EXPECT_EQ(decoder.TryDecode(&out, &repeated), DecodeStatus::kError);
    EXPECT_FALSE(error.empty()); EXPECT_EQ(error, repeated);
    decoder.Reset(); decoder.Feed(wire);
    EXPECT_EQ(decoder.TryDecode(&out), DecodeStatus::kOk);
  }
  frame.type = static_cast<RaftMsgType>(0);
  EXPECT_TRUE(EncodeBinaryFrame(frame, &wire).IsInvalidArgument());
  frame.type = RaftMsgType::kRequestVoteReq;
  frame.payload.assign(kRaftMaxBodyBytes + 1U, 'x');
  EXPECT_TRUE(EncodeBinaryFrame(frame, &wire).IsInvalidArgument());
}

// 四种 RPC、空心跳和二进制条目全部往返，并拒绝非法布尔值与恶意数组数量。
TEST(RaftRpcTest, RoundTripsAndRejectsMalformedPayloads) {
  CheckCodec(RequestVoteArgs{9, 3, 7, 8}, EncodeRequestVoteArgs, DecodeRequestVoteArgs);
  CheckCodec(RequestVoteReply{9, true}, EncodeRequestVoteReply, DecodeRequestVoteReply);
  CheckCodec(AppendEntriesReply{9, false, 4, 8}, EncodeAppendEntriesReply, DecodeAppendEntriesReply);
  CheckCodec(AppendEntriesArgs{9, 2, "127.0.0.1:6379", 1, 8,
      {{2, 9, std::string("x\0y", 3)}, {3, 9, ""}}, 2}, EncodeAppendEntriesArgs, DecodeAppendEntriesArgs);
  CheckCodec(AppendEntriesArgs{}, EncodeAppendEntriesArgs, DecodeAppendEntriesArgs);
  std::string bytes;
  RequestVoteReply vote;
  ASSERT_TRUE(EncodeRequestVoteReply(vote, &bytes).ok());
  bytes[8] = 2; EXPECT_TRUE(DecodeRequestVoteReply(bytes, &vote).IsCorruption());
  AppendEntriesReply reply;
  ASSERT_TRUE(EncodeAppendEntriesReply(reply, &bytes).ok());
  bytes[8] = 2; EXPECT_TRUE(DecodeAppendEntriesReply(bytes, &reply).IsCorruption());
  AppendEntriesArgs args;
  ASSERT_TRUE(EncodeAppendEntriesArgs(args, &bytes).ok());
  bytes[32] = static_cast<char>(0xffU);
  EXPECT_TRUE(DecodeAppendEntriesArgs(bytes, &args).IsCorruption());
}

// SET/DEL 支持空键及含零字节的键值，未知命令类型和伪造数量不得通过。
TEST(RaftRpcTest, BinaryKvCommandsRoundTripAndRejectBadTypes) {
  CheckCodec(RaftKvCommand{RaftCommandType::kSet, std::string("k\0", 2),
      std::string("\xff\0v", 3), {}}, EncodeRaftKvCommand, DecodeRaftKvCommand);
  CheckCodec(RaftKvCommand{RaftCommandType::kDel, "", "", {"", std::string("k\0", 2), "k2"}},
      EncodeRaftKvCommand, DecodeRaftKvCommand);
  RaftKvCommand cmd;
  EXPECT_TRUE(DecodeRaftKvCommand(std::string("\0", 1), &cmd).IsCorruption());
  EXPECT_TRUE(DecodeRaftKvCommand(std::string("\x02\xff\xff\xff\xff", 5), &cmd).IsCorruption());
  cmd.type = static_cast<RaftCommandType>(4);
  std::string bytes;
  EXPECT_TRUE(EncodeRaftKvCommand(cmd, &bytes).IsInvalidArgument());
}

// 内部空操作只占一字节，解码时也必须严格消费全部输入。
TEST(RaftRpcTest, NoopRoundTripsAndRejectsTrailingBytes) {
  const RaftKvCommand noop{RaftCommandType::kNoop, {}, {}, {}};
  std::string bytes;
  ASSERT_TRUE(EncodeRaftKvCommand(noop, &bytes).ok());
  ASSERT_EQ(bytes, std::string("\x03", 1U));
  RaftKvCommand decoded;
  ASSERT_TRUE(DecodeRaftKvCommand(bytes, &decoded).ok());
  EXPECT_EQ(decoded.type, RaftCommandType::kNoop);
  EXPECT_TRUE(DecodeRaftKvCommand(bytes + "x", &decoded).IsCorruption());
}

// 抢锁失败的实例不能清理当前实例的临时文件。Close 后即使原对象还在也能重开。
TEST_F(RaftStorageTest, RejectsDoubleOpenOnSameRaftDir) {
  ASSERT_TRUE(Reopen().ok());
  ASSERT_TRUE(store_->AppendEntries({{1, 2, "keep"}}).ok());
  const std::string temp = dir_ + "/raft_meta.tmp";
  std::unique_ptr<WritableFile> pending;
  ASSERT_TRUE(fs_->NewWritableFile(temp, &pending).ok());
  ASSERT_TRUE(pending->Close().ok());

  std::unique_ptr<RaftLogStore> other;
  const Status status = RaftLogStore::Open(fs_, dir_, &other);
  ASSERT_TRUE(status.IsBusy()) << status.ToString();
  EXPECT_EQ(other, nullptr);
  bool exists = false;
  ASSERT_TRUE(fs_->FileExists(temp, &exists).ok());
  EXPECT_TRUE(exists);

  ASSERT_TRUE(store_->Close().ok());
  ASSERT_TRUE(RaftLogStore::Open(fs_, dir_, &other).ok());
  ASSERT_TRUE(fs_->FileExists(temp, &exists).ok());
  EXPECT_FALSE(exists);
  ExpectEntries(other->EntriesFrom(1), {{1, 2, "keep"}});
}

// 投票跨重启保存，同任期禁止改票或清空，新任期可以清空后重新投票。
TEST_F(RaftStorageTest, PersistsVoteAndPreventsDoubleVoting) {
  ASSERT_TRUE(Reopen().ok());
  EXPECT_EQ(store_->CurrentTerm(), 0U); EXPECT_FALSE(store_->VotedFor().has_value());
  ASSERT_TRUE(store_->SaveVoteState(3, 2U).ok());
  ASSERT_TRUE(Reopen().ok());
  EXPECT_EQ(store_->CurrentTerm(), 3U); EXPECT_EQ(store_->VotedFor().value_or(99U), 2U);
  EXPECT_TRUE(store_->SaveVoteState(3, 1U).IsInvalidArgument());
  EXPECT_TRUE(store_->SaveVoteState(3, std::nullopt).IsInvalidArgument());
  EXPECT_TRUE(store_->SaveVoteState(2, std::nullopt).IsInvalidArgument());
  ASSERT_TRUE(store_->SaveVoteState(4, std::nullopt).ok());
  ASSERT_TRUE(Reopen().ok()); EXPECT_FALSE(store_->VotedFor().has_value());
  ASSERT_TRUE(store_->SaveVoteState(4, 0U).ok());
  ASSERT_TRUE(Reopen().ok()); EXPECT_EQ(store_->VotedFor().value_or(99U), 0U);
}

// 多批日志经过同步后掉电仍完整，索引、任期、命令和查询边界全部恢复一致。
TEST_F(RaftStorageTest, MultipleBatchesSurvivePowerLossAndRestart) {
  ASSERT_TRUE(Reopen().ok());
  const std::vector<RaftLogEntry> expected{{1, 2, "a"}, {2, 3, std::string("b\0c", 3)}, {3, 3, ""}};
  EXPECT_EQ(store_->LastIndex(), 0U); EXPECT_EQ(store_->LastTerm(), 0U);
  ASSERT_TRUE(store_->AppendEntries({expected[0], expected[1]}).ok());
  ASSERT_TRUE(store_->AppendEntries({expected[2]}).ok());
  ASSERT_TRUE(fs_->DropUnsyncedData().ok()); ASSERT_TRUE(Reopen().ok());
  ExpectEntries(store_->EntriesFrom(1), expected);
  ExpectEntries(store_->EntriesFrom(2, 1), {expected[1]});
  EXPECT_EQ(store_->LastIndex(), 3U); EXPECT_EQ(store_->LastTerm(), 3U);
  EXPECT_EQ(store_->TermAt(0), 0U); EXPECT_EQ(store_->TermAt(2), 3U); EXPECT_EQ(store_->TermAt(4), 0U);
  RaftLogEntry entry;
  EXPECT_FALSE(store_->GetEntry(0, &entry)); EXPECT_FALSE(store_->GetEntry(4, &entry));
  ASSERT_TRUE(store_->GetEntry(2, &entry)); EXPECT_EQ(entry.command, expected[1].command);
  EXPECT_TRUE(store_->EntriesFrom(4).empty());
  EXPECT_TRUE(store_->AppendEntries({{4, 3, "x"}, {6, 3, "bad"}}).IsInvalidArgument());
  ASSERT_TRUE(Reopen().ok()); ExpectEntries(store_->EntriesFrom(1), expected);
}

// 每次只追加一条，反复跨过容量边界，检查扩容前后的内存日志和重开后的磁盘日志。
TEST_F(RaftStorageTest, RepeatedSingleAppendsSurviveReopen) {
  ASSERT_TRUE(Reopen().ok());
  std::vector<RaftLogEntry> expected;
  for (std::uint64_t index = 1U; index <= 200U; ++index) {
    expected.push_back({index, 1U, "value-" + std::to_string(index)});
    ASSERT_TRUE(store_->AppendEntries({expected.back()}).ok()) << index;
  }
  ExpectEntries(store_->EntriesFrom(1U), expected);
  ASSERT_TRUE(Reopen().ok());
  ExpectEntries(store_->EntriesFrom(1U), expected);
}

// 冲突后缀截断后追加新任期日志，重启后必须逐字段一致；也验证清空整个日志。
TEST_F(RaftStorageTest, TruncatesConflictAndReplacesSuffixDurably) {
  ASSERT_TRUE(Reopen().ok());
  ASSERT_TRUE(store_->AppendEntries({{1, 1, "keep"}, {2, 1, "old"}, {3, 1, "old2"}}).ok());
  EXPECT_TRUE(store_->TruncateSuffix(0).IsInvalidArgument());
  ASSERT_TRUE(store_->TruncateSuffix(10).ok()); EXPECT_EQ(store_->LastIndex(), 3U);
  ASSERT_TRUE(store_->TruncateSuffix(2).ok()); EXPECT_EQ(store_->LastIndex(), 1U);
  ASSERT_TRUE(store_->AppendEntries({{2, 5, "new"}, {3, 5, std::string("n\0", 2)}}).ok());
  ASSERT_TRUE(Reopen().ok());
  ExpectEntries(store_->EntriesFrom(1), {{1, 1, "keep"}, {2, 5, "new"}, {3, 5, std::string("n\0", 2)}});
  ASSERT_TRUE(store_->TruncateSuffix(1).ok()); ASSERT_TRUE(Reopen().ok());
  EXPECT_EQ(store_->LastIndex(), 0U); EXPECT_EQ(store_->LastTerm(), 0U);
  ASSERT_TRUE(store_->AppendEntries({{1, 6, "fresh"}}).ok()); ASSERT_TRUE(Reopen().ok());
  ExpectEntries(store_->EntriesFrom(1), {{1, 6, "fresh"}});
}

// 遍历最后一帧的全部半写位置，恢复必须物理截尾并允许重新追加完整记录。
TEST_F(RaftStorageTest, RecoversEveryPartialTailPosition) {
  ASSERT_TRUE(Reopen().ok());
  ASSERT_TRUE(store_->AppendEntries({{1, 2, "keep"}, {2, 2, "partial"}}).ok());
  ASSERT_TRUE(store_->Close().ok()); store_.reset();
  std::string complete; ASSERT_TRUE(ReadWal(&complete).ok());
  const std::size_t prefix = 28U + 4U;
  for (std::size_t n = prefix; n < complete.size(); ++n) {
    SCOPED_TRACE(n);
    ASSERT_TRUE(WriteWal(std::string_view(complete).substr(0, n)).ok());
    ASSERT_TRUE(Reopen().ok()); ExpectEntries(store_->EntriesFrom(1), {{1, 2, "keep"}});
    std::uint64_t size = 0;
    ASSERT_TRUE(fs_->GetFileSize(dir_ + "/raft_log.wal", &size).ok()); EXPECT_EQ(size, prefix);
    ASSERT_TRUE(store_->Close().ok()); store_.reset();
  }
  ASSERT_TRUE(Reopen().ok()); ASSERT_TRUE(store_->AppendEntries({{2, 3, "replacement"}}).ok());
  ASSERT_TRUE(Reopen().ok()); ExpectEntries(store_->EntriesFrom(1), {{1, 2, "keep"}, {2, 3, "replacement"}});
}

// 中间记录的命令或长度被篡改必须报损坏，不能截断并静默丢失后续合法记录。
TEST_F(RaftStorageTest, RejectsMiddleCorruptionWithoutTruncation) {
  ASSERT_TRUE(Reopen().ok());
  ASSERT_TRUE(store_->AppendEntries({{1, 1, "first"}, {2, 1, "second"}}).ok());
  ASSERT_TRUE(store_->Close().ok()); store_.reset();
  std::string good; ASSERT_TRUE(ReadWal(&good).ok());
  for (const std::size_t offset : {std::size_t{28}, std::size_t{4}}) {
    std::string bad = good; bad[offset] = static_cast<char>(bad[offset] ^ 0x40);
    ASSERT_TRUE(WriteWal(bad).ok()); EXPECT_TRUE(Reopen().IsCorruption()); EXPECT_EQ(store_, nullptr);
    std::string after; ASSERT_TRUE(ReadWal(&after).ok()); EXPECT_EQ(after, bad);
  }
}

// rename 失败保留旧元数据和内存；重启清理已同步但未发布的临时文件。
TEST_F(RaftStorageTest, RenameFailureKeepsPreviousVoteState) {
  ASSERT_TRUE(Reopen().ok()); ASSERT_TRUE(store_->SaveVoteState(7, 2U).ok());
  fs_->InjectRenameError("raft_meta");
  EXPECT_TRUE(store_->SaveVoteState(8, 1U).IsIOError());
  EXPECT_EQ(store_->CurrentTerm(), 7U); EXPECT_EQ(store_->VotedFor().value_or(99U), 2U);
  fs_->ClearFaults(); ASSERT_TRUE(fs_->DropUnsyncedData().ok()); ASSERT_TRUE(Reopen().ok());
  EXPECT_EQ(store_->CurrentTerm(), 7U); EXPECT_EQ(store_->VotedFor().value_or(99U), 2U);
  bool exists = true;
  ASSERT_TRUE(fs_->FileExists(dir_ + "/raft_meta.tmp", &exists).ok()); EXPECT_FALSE(exists);
  ASSERT_TRUE(store_->SaveVoteState(8, std::nullopt).ok()); ASSERT_TRUE(Reopen().ok());
  EXPECT_EQ(store_->CurrentTerm(), 8U); EXPECT_FALSE(store_->VotedFor().has_value());
}

}  // 匿名命名空间
}  // 命名空间 nexuskv
