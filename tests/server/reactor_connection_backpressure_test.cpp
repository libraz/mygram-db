/**
 * @file reactor_connection_backpressure_test.cpp
 * @brief Unit tests of the pending frame limits and the shared memory budget of ReactorConnection
 */

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>

#include "reactor_connection_fixture.h"
#include "server/handlers/command_handler.h"
#include "server/io_reactor.h"
#include "server/reactor_connection.h"
#include "server/request_dispatcher.h"
#include "server/server_types.h"
#include "server/thread_pool.h"

using namespace mygramdb::server;
using namespace mygramdb::index;
using namespace mygramdb::storage;

TEST_F(ReactorConnectionNoDispatcherTest, PendingFrameAdmissionIsBoundedBeforeAllocation) {
  std::string payload;
  payload.reserve((ReactorConnection::kMaxPendingFrames + 1) * 3);
  for (size_t i = 0; i < ReactorConnection::kMaxPendingFrames + 1; ++i) {
    payload += "x\r\n";
  }

  size_t enqueued = 0;
  EXPECT_TRUE(conn_->AppendReadBytesForTest(payload, enqueued));
  EXPECT_EQ(enqueued, ReactorConnection::kPendingFramesHighWatermark);
  EXPECT_EQ(conn_->PendingFrameCountForTest(), ReactorConnection::kPendingFramesHighWatermark);
  EXPECT_LE(conn_->PendingFrameBytesForTest(), ReactorConnection::kMaxPendingFrameBytes);
  EXPECT_TRUE(conn_->ReadPausedForTest());
}

TEST_F(ReactorConnectionNoDispatcherTest, PendingFrameWatermarksPauseAndResumeReads) {
  std::string payload;
  for (size_t i = 0; i < ReactorConnection::kPendingFramesHighWatermark; ++i) {
    payload += "x\r\n";
  }

  size_t enqueued = 0;
  ASSERT_TRUE(conn_->AppendReadBytesForTest(payload, enqueued));
  EXPECT_TRUE(conn_->ReadPausedForTest());
  EXPECT_EQ(enqueued, ReactorConnection::kPendingFramesHighWatermark);

  conn_->DrainPendingFramesForTest(ReactorConnection::kPendingFramesHighWatermark -
                                   ReactorConnection::kPendingFramesLowWatermark);
  EXPECT_FALSE(conn_->ReadPausedForTest());
  EXPECT_EQ(conn_->PendingFrameCountForTest(), ReactorConnection::kPendingFramesLowWatermark);
}

TEST(ReactorConnectionBackpressureTest, ConfiguredHighWatermarkBackpressuresSingleBurstWithoutClosing) {
  auto conn = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                        ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                        /*max_pending_frames=*/8, /*max_pending_frame_bytes=*/4096);

  std::string payload;
  for (size_t i = 0; i < 20; ++i) {
    payload += "x\r\n";
  }

  size_t enqueued = 0;
  EXPECT_TRUE(conn->AppendReadBytesForTest(payload, enqueued));
  EXPECT_EQ(enqueued, 6U);
  EXPECT_EQ(conn->PendingFrameCountForTest(), 6U);
  EXPECT_TRUE(conn->ReadPausedForTest());
  EXPECT_GT(conn->ReadBufferSizeForTest(), 0U);
  EXPECT_FALSE(conn->IsClosing());

  // Each low-watermark drain refills from the already-received suffix rather
  // than treating the legitimate burst as a fatal queue overflow.
  for (int iteration = 0; iteration < 10 && conn->ReadPausedForTest(); ++iteration) {
    conn->DrainPendingFramesForTest(3);
    EXPECT_FALSE(conn->IsClosing());
    EXPECT_LE(conn->PendingFrameCountForTest(), 6U);
  }
  EXPECT_FALSE(conn->ReadPausedForTest());
  EXPECT_EQ(conn->ReadBufferSizeForTest(), 0U);
}

TEST(ReactorConnectionBackpressureTest, PausedDrainAndAppendSerializeReadBufferAccess) {
  // The two threads model the event loop appending received bytes while the
  // drain worker walks the same buffer looking for frame terminators. Both run
  // long enough, and start close enough together, that their critical sections
  // genuinely overlap: a test where the threads run back to back would pass
  // under ThreadSanitizer whether or not the accesses are serialized.
  constexpr int kIterations = 2000;
  // Appended chunks carry no terminator, so the unframed tail keeps growing and
  // the appending thread reallocates it repeatedly. That is the access the
  // scanning thread must never observe half-done.
  constexpr size_t kChunkBytes = 64;
  const std::string chunk(kChunkBytes, 'y');

  auto conn = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                        ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                        /*max_pending_frames=*/8, /*max_pending_frame_bytes=*/4096);
  std::string initial_frames;
  for (size_t i = 0; i < 20; ++i) {
    initial_frames += "x\r\n";
  }
  size_t initial_enqueued = 0;
  ASSERT_TRUE(conn->AppendReadBytesForTest(initial_frames, initial_enqueued));
  ASSERT_TRUE(conn->ReadPausedForTest());

  std::atomic<bool> start{false};
  std::atomic<bool> appending_done{false};
  std::atomic<bool> append_succeeded{true};
  std::thread drainer([&]() {
    while (!start.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    while (!appending_done.load(std::memory_order_acquire)) {
      conn->DrainPendingFramesForTest(2);
    }
    // Sweep up whatever the appender queued after the last observation, so the
    // final counts do not depend on how the two loops interleaved.
    for (int iteration = 0; iteration < kIterations; ++iteration) {
      conn->DrainPendingFramesForTest(2);
    }
  });
  std::thread appender([&]() {
    while (!start.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    for (int iteration = 0; iteration < kIterations; ++iteration) {
      size_t enqueued = 0;
      if (!conn->AppendReadBytesForTest(chunk, enqueued)) {
        append_succeeded.store(false, std::memory_order_release);
        break;
      }
    }
    appending_done.store(true, std::memory_order_release);
  });
  start.store(true, std::memory_order_release);
  drainer.join();
  appender.join();

  EXPECT_TRUE(append_succeeded.load(std::memory_order_acquire));
  // Byte-exact rather than bounded: an append that lands in a buffer another
  // thread is reallocating is lost silently, which is a dropped request rather
  // than a crash. The drain loop consumes the terminated frames seeded above
  // and nothing terminates the appended chunks, so exactly those must remain.
  EXPECT_EQ(conn->ReadBufferSizeForTest(), static_cast<size_t>(kIterations) * kChunkBytes)
      << "appended bytes went missing while the buffer was being scanned";
  EXPECT_EQ(conn->PendingFrameCountForTest(), 0U);
  EXPECT_FALSE(conn->IsClosing());
}

// A frame that fits the pending-byte cap but not the room left behind earlier
// frames waits in the read buffer; only a frame larger than the cap is refused.
TEST(ReactorConnectionBackpressureTest, FrameWithoutRoomPausesReadsInsteadOfClosing) {
  constexpr size_t kMiB = ReactorConnection::kMaxReadBufferBytes;
  auto conn = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                        ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                        /*max_pending_frames=*/8, /*max_pending_frame_bytes=*/kMiB + kMiB / 2);

  // The waiting frame has the maximum length, so the bytes behind it would
  // exceed the unframed-tail limit if it were counted as part of that tail.
  const std::string suffix(100, 'z');
  size_t enqueued = 0;
  EXPECT_EQ(conn->AppendReadBytesStatusForTest(
                std::string(600 * 1024, 'x') + "\r\n" + std::string(kMiB, 'y') + "\r\n" + suffix, enqueued),
            ReactorConnection::ReadAppendStatus::kOk);
  EXPECT_EQ(enqueued, 1U);
  EXPECT_TRUE(conn->ReadPausedForTest());

  conn->DrainPendingFramesForTest(1);
  EXPECT_EQ(conn->PendingFrameCountForTest(), 1U);
  EXPECT_EQ(conn->PendingFrameBytesForTest(), kMiB);
  EXPECT_EQ(conn->ReadBufferSizeForTest(), suffix.size());
  EXPECT_FALSE(conn->ReadPausedForTest());
}

TEST(ReactorConnectionBackpressureTest, FrameLargerThanTheWholeByteCapIsRefused) {
  auto conn = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                        ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                        /*max_pending_frames=*/8, /*max_pending_frame_bytes=*/4096);
  size_t enqueued = 0;
  EXPECT_EQ(conn->AppendReadBytesStatusForTest("x\r\n" + std::string(4097, 'y') + "\r\n", enqueued),
            ReactorConnection::ReadAppendStatus::kFrameQueueOverflow);

  auto exact = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                         ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                         /*max_pending_frames=*/8, /*max_pending_frame_bytes=*/4096);
  enqueued = 0;
  EXPECT_EQ(exact->AppendReadBytesStatusForTest(std::string(4096, 'y') + "\r\n", enqueued),
            ReactorConnection::ReadAppendStatus::kOk);
  EXPECT_EQ(enqueued, 1U);
}

/// Answers every query with its table name, so responses can be matched to requests.
class TableEchoHandler final : public CommandHandler {
 public:
  explicit TableEchoHandler(HandlerContext& context) : CommandHandler(context) {}

  std::string Handle(const mygramdb::query::Query& query, ConnectionContext& /*conn_ctx*/) override {
    return "OK " + query.table;
  }
};

/// A connection on the platform's own multiplexer, a 4 KiB pending-byte cap,
/// and a worker held back until the reads have paused.
class PendingByteCapTest : public ReactorConnectionTest {
 protected:
  static constexpr int kFrames = 12;

  void SetUp() override {
    ReactorConnectionTest::SetUp();
    conn_.reset();
    ::close(peer_fd_);
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    peer_fd_ = fds[0];

    echo_ = std::make_unique<TableEchoHandler>(*harness_.hctx);
    harness_.dispatcher->RegisterHandler(mygramdb::query::QueryType::COUNT, echo_.get());
    pool_ = std::make_unique<ThreadPool>(1, 0);
    auto gate = release_.get_future().share();
    ASSERT_TRUE(pool_->Submit([gate] { gate.wait(); }));

    reactor_ = std::make_unique<IoReactor>(ReactorConfig{});
    ASSERT_TRUE(reactor_->Start());
    conn_ = ReactorConnection::Create(fds[1], reactor_.get(), harness_.dispatcher.get(), pool_.get(), nullptr,
                                      ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                      /*max_pending_frames=*/64, /*max_pending_frame_bytes=*/4096);
    ASSERT_TRUE(reactor_->Register(conn_));

    std::string payload;
    for (int i = 0; i < kFrames; ++i) {
      const std::string table = "t" + std::to_string(i);
      payload += "COUNT " + table + " " + std::string(1400, 'a') + "\r\n";
      expected_ += "OK " + table + "\r\n";
    }
    // The worker is held until this write returns, so the part the server
    // leaves unread at the pause must fit the socket buffer (8 KiB on macOS).
    const int send_buffer_bytes = static_cast<int>(payload.size() * 2);
    ASSERT_EQ(::setsockopt(peer_fd_, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);
    WriteAll(peer_fd_, payload);
    ASSERT_TRUE(WaitUntil([this] { return conn_->ReadPausedForTest() || conn_->IsClosing(); }));
    ASSERT_FALSE(conn_->IsClosing()) << "a frame that fits the cap closed the connection";
  }

  void TearDown() override {
    ReleaseWorker();
    if (reactor_) {
      reactor_->Stop();
    }
    pool_.reset();
    ReactorConnectionTest::TearDown();
    reactor_.reset();
  }

  void ReleaseWorker() {
    if (!released_) {
      released_ = true;
      release_.set_value();
    }
  }

  static bool WaitUntil(const std::function<bool()>& condition) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!condition()) {
      if (std::chrono::steady_clock::now() >= deadline) {
        return false;
      }
      std::this_thread::yield();
    }
    return true;
  }

  std::string ReceiveExpected() {
    std::string received;
    while (received.size() < expected_.size() && WaitReadable(peer_fd_)) {
      const std::string chunk = ReceiveAvailable(peer_fd_);
      if (chunk.empty()) {
        break;
      }
      received += chunk;
    }
    return received;
  }

  std::unique_ptr<TableEchoHandler> echo_;
  std::unique_ptr<IoReactor> reactor_;
  std::promise<void> release_;
  bool released_ = false;
  std::string expected_;
};

TEST_F(PendingByteCapTest, PipelineIsAnsweredInOrderAndReadsResume) {
  ReleaseWorker();
  EXPECT_EQ(ReceiveExpected(), expected_);
  EXPECT_TRUE(WaitUntil([this] { return !conn_->ReadPausedForTest(); }));

  // The connection still serves requests that arrive after the pause.
  WriteAll(peer_fd_, "COUNT after a\r\n");
  ASSERT_TRUE(WaitReadable(peer_fd_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), "OK after\r\n");
  EXPECT_EQ(reactor_->ConnectionCount(), 1U);
}

TEST_F(PendingByteCapTest, HalfCloseDuringThePauseStillAnswersThenCloses) {
  ASSERT_EQ(::shutdown(peer_fd_, SHUT_WR), 0);
  ReleaseWorker();
  EXPECT_EQ(ReceiveExpected(), expected_);
  EXPECT_TRUE(WaitUntil([this] { return reactor_->ConnectionCount() == 0; }));
}

TEST_F(PendingByteCapTest, PeerCloseDuringThePauseReleasesTheConnection) {
  ::close(peer_fd_);
  peer_fd_ = -1;
  ReleaseWorker();
  EXPECT_TRUE(WaitUntil([this] { return reactor_->ConnectionCount() == 0; }));
}

TEST(ReactorConnectionBudgetTest, SharedPendingFrameBudgetRejectsAggregateAcrossConnections) {
  auto budget = std::make_shared<ReactorMemoryBudget>(10);
  auto first = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                         ReactorConnection::kDefaultMaxWriteQueueBytes, budget);
  auto second = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                          ReactorConnection::kDefaultMaxWriteQueueBytes, budget);

  size_t first_enqueued = 0;
  EXPECT_TRUE(first->AppendReadBytesForTest("123456", first_enqueued));
  EXPECT_EQ(first_enqueued, 0U);
  EXPECT_EQ(first->ReadBufferSizeForTest(), 6U);
  EXPECT_EQ(budget->UsedBytes(), 6U);

  size_t second_enqueued = 0;
  EXPECT_FALSE(second->AppendReadBytesForTest("78901", second_enqueued));
  EXPECT_EQ(second_enqueued, 0U);
  EXPECT_EQ(second->ReadBufferSizeForTest(), 0U);
  EXPECT_EQ(second->PendingFrameCountForTest(), 0U);
  EXPECT_EQ(budget->UsedBytes(), 6U);

  first.reset();
  EXPECT_EQ(budget->UsedBytes(), 0U);
}

TEST(ReactorConnectionBudgetTest, EmptyFramesConsumeQueueEntryOverhead) {
  constexpr size_t kBudgetLimit = ReactorConnection::kQueueEntryOverheadBytes + 2;
  auto budget = std::make_shared<ReactorMemoryBudget>(kBudgetLimit);
  auto first = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                         ReactorConnection::kDefaultMaxWriteQueueBytes, budget);
  auto second = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                          ReactorConnection::kDefaultMaxWriteQueueBytes, budget);

  size_t first_enqueued = 0;
  EXPECT_TRUE(first->AppendReadBytesForTest("\r\n", first_enqueued));
  EXPECT_EQ(first_enqueued, 1U);
  EXPECT_EQ(first->PendingFrameCountForTest(), 1U);
  EXPECT_EQ(budget->UsedBytes(), ReactorConnection::kQueueEntryOverheadBytes);

  size_t second_enqueued = 0;
  EXPECT_FALSE(second->AppendReadBytesForTest("\r\n", second_enqueued));
  EXPECT_EQ(second_enqueued, 0U);
  EXPECT_EQ(second->PendingFrameCountForTest(), 0U);
  EXPECT_EQ(second->ReadBufferSizeForTest(), 2U);
  EXPECT_EQ(budget->UsedBytes(), kBudgetLimit);

  second.reset();
  EXPECT_EQ(budget->UsedBytes(), ReactorConnection::kQueueEntryOverheadBytes);
  first->DrainPendingFramesForTest(1);
  EXPECT_EQ(budget->UsedBytes(), 0U);
}

TEST(ReactorConnectionBudgetTest, FrameExtractionTransfersBudgetAndRetainsIncompleteTail) {
  constexpr size_t kFrameCharge = 3 + ReactorConnection::kQueueEntryOverheadBytes;
  constexpr size_t kTailBytes = 4;
  auto budget = std::make_shared<ReactorMemoryBudget>(80);
  auto conn = ReactorConnection::Create(-1, nullptr, nullptr, nullptr, nullptr,
                                        ReactorConnection::kDefaultMaxWriteQueueBytes, budget);

  size_t enqueued = 0;
  EXPECT_TRUE(conn->AppendReadBytesForTest("abc\r\ntail", enqueued));
  EXPECT_EQ(enqueued, 1U);
  EXPECT_EQ(conn->PendingFrameCountForTest(), 1U);
  EXPECT_EQ(conn->ReadBufferSizeForTest(), kTailBytes);
  EXPECT_EQ(budget->UsedBytes(), kFrameCharge + kTailBytes);

  conn->DrainPendingFramesForTest(1);
  EXPECT_EQ(budget->UsedBytes(), kTailBytes);
  conn.reset();
  EXPECT_EQ(budget->UsedBytes(), 0U);
}

TEST_F(ReactorConnectionNoDispatcherTest, SharedWriteBudgetRejectsBeforeQueueAllocation) {
  conn_.reset();
  ::close(peer_fd_);
  peer_fd_ = -1;
  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);
  auto budget = std::make_shared<ReactorMemoryBudget>(4);
  conn_ = ReactorConnection::Create(rc_fd_, nullptr, nullptr, nullptr, nullptr,
                                    ReactorConnection::kDefaultMaxWriteQueueBytes, budget);

  EXPECT_FALSE(conn_->EnqueueResponse("hello"));
  EXPECT_TRUE(conn_->IsClosing());
  EXPECT_EQ(conn_->WriteQueueDepthForTest(), 0U);
  EXPECT_EQ(budget->UsedBytes(), 0U);
}
