/**
 * @file reactor_connection_pipeline_test.cpp
 * @brief Replies to pipelined requests: bytes, order, and how they are gathered into sends
 */

#include <dlfcn.h>
#include <sys/socket.h>

#include <atomic>
#include <cerrno>
#include <functional>
#include <mutex>
#include <vector>

#include "query/query_parser.h"
#include "reactor_connection_fixture.h"
#include "utils/error.h"

namespace {

struct SendCall {
  bool gathered;
  ssize_t bytes;
};

/// The sends and reads this program makes on one descriptor, recorded by the definitions below.
struct SocketLog {
  std::atomic<int> fd{-1};
  std::atomic<int> reads{0};
  std::mutex mutex;
  std::vector<SendCall> calls;

  static SocketLog& Instance() {
    static SocketLog log;
    return log;
  }

  void Watch(int watched_fd) {
    std::lock_guard<std::mutex> lock(mutex);
    calls.clear();
    reads = 0;
    fd = watched_fd;
  }

  void Record(int sending_fd, bool gathered, ssize_t bytes) {
    if (sending_fd != fd) {
      return;
    }
    const int saved_errno = errno;
    {
      std::lock_guard<std::mutex> lock(mutex);
      calls.push_back({gathered, bytes});
    }
    errno = saved_errno;
  }

  std::vector<SendCall> Calls() {
    std::lock_guard<std::mutex> lock(mutex);
    return calls;
  }
};

}  // namespace

// The server is linked statically, so its calls resolve to these instead of the C library.
extern "C" ssize_t send(int fd, const void* data, size_t size, int flags) {
  static const auto next = reinterpret_cast<decltype(&::send)>(::dlsym(RTLD_NEXT, "send"));
  const ssize_t sent = next(fd, data, size, flags);
  SocketLog::Instance().Record(fd, /*gathered=*/false, sent);
  return sent;
}

extern "C" ssize_t recv(int fd, void* data, size_t size, int flags) {
  static const auto next = reinterpret_cast<decltype(&::recv)>(::dlsym(RTLD_NEXT, "recv"));
  const ssize_t received = next(fd, data, size, flags);
  // Counted after the read: a test that has seen the count may send what the next read is to find.
  if (fd == SocketLog::Instance().fd) {
    ++SocketLog::Instance().reads;
  }
  return received;
}

extern "C" ssize_t sendmsg(int fd, const msghdr* message, int flags) {
  static const auto next = reinterpret_cast<decltype(&::sendmsg)>(::dlsym(RTLD_NEXT, "sendmsg"));
  const ssize_t sent = next(fd, message, flags);
  SocketLog::Instance().Record(fd, /*gathered=*/true, sent);
  return sent;
}

namespace mygramdb::server {
namespace {

/// Answers GET with its key and padding, after running a per-key hook.
class LookupHandler final : public CommandHandler {
 public:
  using Hook = std::function<void(const std::string& key)>;
  LookupHandler(HandlerContext& context, size_t padding, Hook hook)
      : CommandHandler(context), padding_(padding), hook_(std::move(hook)) {}

  static std::string Reply(const std::string& key, size_t padding) {
    return "OK DOC " + key + " " + std::string(padding, 'p');
  }

  std::string Handle(const query::Query& query, ConnectionContext& /*conn_ctx*/) override {
    if (hook_) {
      hook_(query.primary_key);
    }
    return Reply(query.primary_key, padding_);
  }

 private:
  size_t padding_;
  Hook hook_;
};

std::string Requests(int count) {
  std::string requests;
  for (int i = 0; i < count; ++i) {
    requests += "GET test k" + std::to_string(i) + "\r\n";
  }
  return requests;
}

std::string Replies(int count, size_t padding) {
  std::string replies;
  for (int i = 0; i < count; ++i) {
    replies += LookupHandler::Reply("k" + std::to_string(i), padding) + "\r\n";
  }
  return replies;
}

class ReactorConnectionPipelineTest : public ReactorConnectionTest {
 protected:
  /// Replace the connection with one on a fresh socket pair.
  void Reconnect(IoReactor* reactor = nullptr,
                 size_t max_write_queue_bytes = ReactorConnection::kDefaultMaxWriteQueueBytes,
                 std::shared_ptr<ReactorMemoryBudget> budget = nullptr) {
    conn_.reset();
    ::close(peer_fd_);
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    peer_fd_ = fds[0];
    rc_fd_ = fds[1];
    SetNonBlocking(rc_fd_);
    // The default on macOS is 8 KiB, less than the requests and replies a test leaves unread.
    const int buffer_bytes = 256 * 1024;
    for (const int fd : fds) {
      ASSERT_EQ(::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buffer_bytes, sizeof(buffer_bytes)), 0);
      ASSERT_EQ(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buffer_bytes, sizeof(buffer_bytes)), 0);
    }
    conn_ = ReactorConnection::Create(rc_fd_, reactor, harness_.dispatcher.get(), pool_.get(), nullptr,
                                      max_write_queue_bytes, std::move(budget));
  }

  void HandleLookups(size_t padding, LookupHandler::Hook hook = nullptr) {
    handler_ = std::make_unique<LookupHandler>(*harness_.hctx, padding, std::move(hook));
    harness_.dispatcher->RegisterHandler(query::QueryType::GET, handler_.get());
  }

  /// Queue @p count lookups at once and return the sends that carried the replies.
  std::vector<SendCall> SendsForLookups(int count, size_t padding) {
    Reconnect();
    HandleLookups(padding);
    SocketLog::Instance().Watch(rc_fd_);
    WriteAll(peer_fd_, Requests(count));
    EXPECT_TRUE(conn_->OnReadable());
    EXPECT_TRUE(WaitForDrainTaskToFinish(*conn_));
    EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(count, padding));
    return SocketLog::Instance().Calls();
  }

  void TearDown() override {
    while (conn_ != nullptr && conn_->HasInFlightRequest()) {
      std::this_thread::yield();
    }
    SocketLog::Instance().Watch(-1);
    ReactorConnectionTest::TearDown();
  }

  std::unique_ptr<LookupHandler> handler_;
};

TEST_F(ReactorConnectionPipelineTest, SingleReplyLeavesInOnePlainSend) {
  const auto sends = SendsForLookups(1, 8);
  ASSERT_EQ(sends.size(), 1U);
  EXPECT_FALSE(sends[0].gathered) << "a gathered send costs more and has nothing to gather";
}

TEST_F(ReactorConnectionPipelineTest, TwoRepliesLeaveInOneGatheredSend) {
  const auto sends = SendsForLookups(2, 8);
  ASSERT_EQ(sends.size(), 1U);
  EXPECT_TRUE(sends[0].gathered);
}

TEST_F(ReactorConnectionPipelineTest, RepliesToPipelinedLookupsShareSends) {
  const auto sends = SendsForLookups(40, 8);
  EXPECT_EQ(sends.size(), 3U);
  for (const auto& send : sends) {
    EXPECT_TRUE(send.gathered);
  }
}

TEST_F(ReactorConnectionPipelineTest, LargeRepliesAreNotAccumulated) {
  constexpr size_t kPadding = 10 * 1024;
  const auto sends = SendsForLookups(6, kPadding);
  EXPECT_FALSE(sends.empty());
  for (const auto& send : sends) {
    EXPECT_LE(send.bytes, static_cast<ssize_t>(ReactorConnection::kMaxHeldReplyBytes + kPadding));
  }
}

/// The read event is level-triggered, so whatever a short read leaves behind raises the next one.
TEST_F(ReactorConnectionPipelineTest, RequestInTwoSegmentsTakesOneReadEach) {
  IoReactor reactor(ReactorConfig{});
  ASSERT_TRUE(reactor.Start());
  Reconnect(&reactor);
  HandleLookups(0);
  SocketLog& log = SocketLog::Instance();
  log.Watch(rc_fd_);
  ASSERT_TRUE(reactor.Register(conn_));

  WriteAll(peer_fd_, "GET test k0\r\nGET te");
  ASSERT_TRUE(WaitReadable(peer_fd_, 5000));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(1, 0));
  EXPECT_EQ(log.reads, 1);

  WriteAll(peer_fd_, "st k1\r");
  while (log.reads < 2) {
    std::this_thread::yield();
  }
  WriteAll(peer_fd_, "\n");
  ASSERT_TRUE(WaitReadable(peer_fd_, 5000));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), LookupHandler::Reply("k1", 0) + "\r\n");
  EXPECT_EQ(log.reads, 3);

  // The end of the stream raises an event of its own.
  ASSERT_EQ(::shutdown(peer_fd_, SHUT_WR), 0);
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (reactor.ConnectionCount() != 0 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  EXPECT_EQ(reactor.ConnectionCount(), 0U);
  reactor.Stop();
}

TEST_F(ReactorConnectionPipelineTest, ReplyIsNotHeldBehindAnotherCommand) {
  HandleLookups(0);
  std::promise<void> entered;
  auto entered_future = entered.get_future();
  std::promise<void> release;
  GatedCommandHandler gated(*harness_.hctx, GatedHandlerBehavior::kReturn, entered, release.get_future().share());
  PromiseReleaseGuard release_guard(release);
  release_guard.WaitForDrain(*conn_);
  harness_.dispatcher->RegisterHandler(query::QueryType::INFO, &gated);

  WriteAll(peer_fd_, "GET test k0\r\nGET test k1\r\nINFO\r\nGET test k2\r\n");
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(2, 0)) << "finished replies must leave before the next command runs";

  release_guard.Release();
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), "OK gated response\r\nOK DOC k2 \r\n");
}

TEST_F(ReactorConnectionPipelineTest, ImmediateCloseMidBatchDeliversFinishedReplies) {
  HandleLookups(0, [this](const std::string& key) {
    if (key == "k3") {
      (void)conn_->OnError();
    }
  });
  WriteAll(peer_fd_, Requests(6));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(3, 0));
}

TEST_F(ReactorConnectionPipelineTest, ErrorCloseMidBatchFollowsFinishedReplies) {
  HandleLookups(0, [this](const std::string& key) {
    if (key == "k3") {
      (void)conn_->SendReadOverflowErrorForTest("request too large", mygram::utils::ErrorCode::kNetworkInvalidRequest);
    }
  });
  WriteAll(peer_fd_, Requests(6));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(3, 0) + "ERROR 6007 request too large\r\n");
}

TEST_F(ReactorConnectionPipelineTest, ThrowingLookupMidBatchFollowsFinishedReplies) {
  HandleLookups(0, [](const std::string& key) {
    if (key == "k3") {
      throw std::runtime_error("injected");
    }
  });
  WriteAll(peer_fd_, Requests(6));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  const std::string received = ReceiveAvailable(peer_fd_);
  const std::string finished = Replies(3, 0);
  ASSERT_EQ(received.substr(0, finished.size()), finished);
  const std::string error = received.substr(finished.size());
  EXPECT_EQ(error.rfind("ERROR ", 0), 0U) << error;
  EXPECT_NE(error.find("internal server error\r\n"), std::string::npos) << error;
}

TEST_F(ReactorConnectionPipelineTest, HalfCloseBehindTheBatchDeliversEveryReply) {
  HandleLookups(0);
  WriteAll(peer_fd_, Requests(20));
  ASSERT_EQ(::shutdown(peer_fd_, SHUT_WR), 0);
  while (!conn_->HasReadEof()) {
    (void)conn_->OnReadable();
  }
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(20, 0));
}

TEST_F(ReactorConnectionPipelineTest, HeldRepliesDoNotTripTheWriteQueueLimit) {
  constexpr size_t kPadding = 40;
  Reconnect(nullptr, /*max_write_queue_bytes=*/80);
  HandleLookups(kPadding);
  WriteAll(peer_fd_, Requests(20));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(20, kPadding));
}

TEST_F(ReactorConnectionPipelineTest, HeldRepliesDoNotExhaustTheSharedBudget) {
  constexpr int kCount = 20;
  constexpr size_t kPadding = 500;
  // Room for the queued requests and one reply, not for two.
  const size_t request_bytes = Requests(kCount).size() + kCount * ReactorConnection::kQueueEntryOverheadBytes;
  auto budget = std::make_shared<ReactorMemoryBudget>(request_bytes + 900);
  Reconnect(nullptr, ReactorConnection::kDefaultMaxWriteQueueBytes, budget);
  HandleLookups(kPadding);
  WriteAll(peer_fd_, Requests(kCount));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(kCount, kPadding));
  EXPECT_EQ(budget->UsedBytes(), 0U);
}

/// Live reactor, a reader slower than the server, and enough frames to pause reads.
TEST_F(ReactorConnectionPipelineTest, SlowReaderReceivesEveryReplyInOrder) {
  constexpr int kCount = 4000;
  constexpr size_t kPadding = 900;
  IoReactor reactor(ReactorConfig{});
  ASSERT_TRUE(reactor.Start());
  Reconnect(&reactor);
  int send_buffer_bytes = 8 * 1024;
  ASSERT_EQ(::setsockopt(rc_fd_, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);
  std::atomic<bool> saw_pause{false};
  HandleLookups(kPadding, [this, &saw_pause](const std::string& /*key*/) {
    if (conn_->ReadPausedForTest()) {
      saw_pause = true;
    }
  });
  ASSERT_TRUE(reactor.Register(conn_));

  std::thread writer([this]() {
    const std::string requests = Requests(kCount);
    for (size_t sent = 0; sent < requests.size();) {
      const ssize_t n = ::send(peer_fd_, requests.data() + sent, requests.size() - sent, 0);
      if (n <= 0) {
        return;
      }
      sent += static_cast<size_t>(n);
    }
  });
  const std::string expected = Replies(kCount, kPadding);
  std::string received;
  char buffer[1500];
  while (received.size() < expected.size() && WaitReadable(peer_fd_, 5000)) {
    const ssize_t n = ::recv(peer_fd_, buffer, sizeof(buffer), 0);
    if (n <= 0) {
      break;
    }
    received.append(buffer, static_cast<size_t>(n));
    if (received.size() % 7 == 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
  }
  writer.join();
  EXPECT_TRUE(received == expected) << "received " << received.size() << " of " << expected.size() << " bytes";
  EXPECT_TRUE(saw_pause) << "the run must cross the pause watermark";
  EXPECT_TRUE(WaitForDrainTaskToFinish(*conn_));
  // The peer can read the last bytes before the event loop has accounted for them.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (conn_->PendingWriteBytes() != 0 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  EXPECT_EQ(conn_->PendingWriteBytes(), 0U);
  reactor.Stop();
}

/// A connection whose peer never stops sending must not keep a worker from the others.
TEST_F(ReactorConnectionPipelineTest, BusyConnectionYieldsTheWorker) {
  pool_ = std::make_unique<ThreadPool>(1, 100);
  Reconnect();
  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  SetNonBlocking(fds[1]);
  auto other = ReactorConnection::Create(fds[1], nullptr, harness_.dispatcher.get(), pool_.get());
  constexpr int kGiveUp = 5000;
  int served_before_other = 0;
  bool other_served = false;
  HandleLookups(0, [&](const std::string& key) {
    if (key == "other") {
      other_served = true;
      return;
    }
    if (served_before_other == 0) {
      WriteAll(fds[0], "GET test other\r\n");
      EXPECT_TRUE(other->OnReadable());
    }
    if (!other_served && ++served_before_other < kGiveUp) {
      WriteAll(peer_fd_, "GET test busy\r\n");
      EXPECT_TRUE(conn_->OnReadable());
      (void)ReceiveAvailable(peer_fd_);
    }
  });
  WriteAll(peer_fd_, "GET test busy\r\n");
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  ASSERT_TRUE(WaitForDrainTaskToFinish(*other));
  EXPECT_TRUE(other_served);
  EXPECT_LT(served_before_other, kGiveUp) << "the other connection waited for the whole busy run";
  ::close(fds[0]);
}

/// Holds the only worker so that every request is queued before the first turn starts.
class ReactorConnectionTurnTest : public ReactorConnectionPipelineTest {
 protected:
  void SetUp() override {
    ReactorConnectionPipelineTest::SetUp();
    pool_ = std::make_unique<ThreadPool>(1, 100);
    Reconnect();
    ASSERT_TRUE(pool_->Submit([release = release_.get_future().share()]() { release.wait(); }));
  }

  void QueueRequests(int count) {
    WriteAll(peer_fd_, Requests(count));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!conn_->ReadPausedForTest() && conn_->PendingFrameCountForTest() < static_cast<size_t>(count) &&
           std::chrono::steady_clock::now() < deadline) {
      ASSERT_TRUE(conn_->OnReadable());
    }
  }

  void CloseBetweenTurns(const std::function<void()>& close, const std::string& expected_tail) {
    HandleLookups(0);
    QueueRequests(40);
    // Runs after the first turn: the drain task rejoins the queue behind it.
    ASSERT_TRUE(pool_->Submit(close));
    release_.set_value();
    ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
    EXPECT_TRUE(conn_->IsClosing());
    EXPECT_EQ(ReceiveAvailable(peer_fd_),
              Replies(static_cast<int>(ReactorConnection::kDrainFrameBudget), 0) + expected_tail);
  }

  std::promise<void> release_;
};

TEST_F(ReactorConnectionTurnTest, OrderIsKeptWhenTurnsEndWhileReadsArePaused) {
  constexpr int kCount = static_cast<int>(ReactorConnection::kPendingFramesHighWatermark) + 100;
  std::vector<std::string> paused_keys;
  HandleLookups(0, [&](const std::string& key) {
    if (conn_->ReadPausedForTest()) {
      paused_keys.push_back(key);
    }
  });
  QueueRequests(kCount);
  ASSERT_TRUE(conn_->ReadPausedForTest());
  release_.set_value();
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  // Frames left in the socket when reads paused arrive on the next event.
  while (conn_->PendingFrameCountForTest() == 0 && WaitReadable(rc_fd_, 0)) {
    ASSERT_TRUE(conn_->OnReadable());
    ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  }
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(kCount, 0));
  EXPECT_GT(paused_keys.size(), 2 * ReactorConnection::kDrainFrameBudget) << "turns must end while reads are paused";
}

TEST_F(ReactorConnectionTurnTest, ImmediateCloseBetweenTurnsAnswersNothingMore) {
  CloseBetweenTurns([this]() { (void)conn_->OnError(); }, "");
}

TEST_F(ReactorConnectionTurnTest, ErrorCloseBetweenTurnsFollowsTheFirstTurn) {
  CloseBetweenTurns(
      [this]() {
        (void)conn_->SendReadOverflowErrorForTest("request too large",
                                                  mygram::utils::ErrorCode::kNetworkInvalidRequest);
      },
      "ERROR 6007 request too large\r\n");
}

TEST_F(ReactorConnectionTurnTest, FullPoolLeavesTheTurnWithTheWorker) {
  release_.set_value();
  pool_ = std::make_unique<ThreadPool>(1, 1);
  Reconnect();
  bool filled = false;
  HandleLookups(0, [&](const std::string& key) {
    if (key == "k0") {
      filled = pool_->Submit([]() {});
    }
  });
  WriteAll(peer_fd_, Requests(40));
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
  EXPECT_TRUE(filled);
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_EQ(ReceiveAvailable(peer_fd_), Replies(40, 0));
}

}  // namespace
}  // namespace mygramdb::server
