/**
 * @file reactor_connection_test.cpp
 * @brief Unit tests for ReactorConnection .
 *
 * Test harness uses a socketpair(AF_UNIX, SOCK_STREAM) so the test controls
 * one end and ReactorConnection owns the other.  The RC-owned fd is put into
 * O_NONBLOCK before calling OnReadable() to mimic what IoReactor::Register
 * does in production.
 *
 * Two fixtures are used:
 *   - ReactorConnectionNoDispatcherTest: dispatcher=nullptr, pool=nullptr.
 *     Safe only for tests that never produce a complete frame (EAGAIN,
 *     partial-frame, overflow, OnError, OnWritable, FdClosed).
 *   - ReactorConnectionTest: real RequestDispatcher + real ThreadPool.
 *     Used for all tests that involve frame parsing or drain tasks.
 */

#include "server/reactor_connection.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// Dispatcher harness dependencies (same pattern as request_dispatcher_test.cpp)
#include "index/index.h"
#include "server/handlers/search_handler.h"
#include "server/io_reactor.h"
#include "server/request_dispatcher.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/table_catalog.h"
#include "server/thread_pool.h"
#include "storage/document_store.h"

// Deterministic multiplexer so a real IoReactor can back EnqueueResponse's
// ArmWrite/Unregister bookkeeping without a live poll thread racing the
// test's own direct OnReadable()/OnWritable() calls.
#include "mock_event_multiplexer.h"
#include "support/handler_context.h"

using namespace mygramdb::server;
using namespace mygramdb::index;
using namespace mygramdb::storage;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Put fd into O_NONBLOCK.
static void SetNonBlocking(int fd) {
  int flags = ::fcntl(fd, F_GETFL, 0);
  ASSERT_NE(flags, -1);
  ASSERT_NE(::fcntl(fd, F_SETFL, flags | O_NONBLOCK), -1);
}

/// Write all bytes to fd; fails the test on short-write.
static void WriteAll(int fd, const std::string& data) {
  ssize_t written = ::write(fd, data.data(), data.size());
  ASSERT_EQ(static_cast<size_t>(written), data.size())
      << "WriteAll short write: errno=" << errno << " " << std::strerror(errno);
}

/// Poll fd for readability with a timeout; returns true if ready.
static bool WaitReadable(int fd, int timeout_ms = 2000) {
  struct pollfd pfd {};
  pfd.fd = fd;
  pfd.events = POLLIN | POLLHUP;
  return ::poll(&pfd, 1, timeout_ms) > 0;
}

static std::string ReceiveAvailable(int fd) {
  std::string received;
  char buffer[4096];
  while (true) {
    const ssize_t n = ::recv(fd, buffer, sizeof(buffer), MSG_DONTWAIT);
    if (n > 0) {
      received.append(buffer, static_cast<size_t>(n));
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    break;
  }
  return received;
}

struct ReadOverflowResult {
  bool detected = false;
  bool keep_registered = false;
};

/// Feed @p tail through OnReadable until the connection publishes a terminal
/// close. The peer is made nonblocking so the test can alternate socket writes
/// with event-loop reads instead of relying on the socketpair's send-buffer size.
static ReadOverflowResult DriveReadOverflow(ReactorConnection& conn, int peer_fd, const std::string& tail) {
  const int flags = ::fcntl(peer_fd, F_GETFL, 0);
  if (flags < 0 || ::fcntl(peer_fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    return {};
  }

  size_t written = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    if (written < tail.size()) {
      const ssize_t n = ::write(peer_fd, tail.data() + written, tail.size() - written);
      if (n > 0) {
        written += static_cast<size_t>(n);
      } else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
        return {};
      }
    }

    const bool keep_registered = conn.OnReadable();
    if (conn.IsClosing()) {
      return {/*detected=*/true, keep_registered};
    }
    std::this_thread::yield();
  }
  return {};
}

/// Feed a real oversized, unterminated frame through OnReadable.
static ReadOverflowResult DriveReadOverflow(ReactorConnection& conn, int peer_fd) {
  return DriveReadOverflow(conn, peer_fd, std::string(ReactorConnection::kMaxReadBufferBytes + 1, 'x'));
}

static bool WaitForDrainTaskToFinish(const ReactorConnection& conn) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    if (!conn.HasInFlightRequest()) {
      return true;
    }
    std::this_thread::yield();
  }
  return !conn.HasInFlightRequest();
}

class PromiseReleaseGuard {
 public:
  explicit PromiseReleaseGuard(std::promise<void>& promise) : promise_(promise) {}
  ~PromiseReleaseGuard() {
    Release();
    if (completion_future_.valid()) {
      completion_future_.wait();
    }
    if (drain_conn_ != nullptr) {
      while (drain_conn_->HasInFlightRequest()) {
        std::this_thread::yield();
      }
    }
  }

  void Release() {
    if (!released_) {
      promise_.set_value();
      released_ = true;
    }
  }

  void WaitForDrain(const ReactorConnection& conn) { drain_conn_ = &conn; }
  void WaitFor(std::shared_future<void> completion) { completion_future_ = std::move(completion); }

 private:
  std::promise<void>& promise_;
  bool released_ = false;
  const ReactorConnection* drain_conn_ = nullptr;
  std::shared_future<void> completion_future_;
};

// ---------------------------------------------------------------------------
// Helper: build a minimal RequestDispatcher (no table registered).
// Unrecognised commands return an ERROR response which is fine for drain tests.
// ---------------------------------------------------------------------------

struct DispatcherHarness {
  std::unordered_map<std::string, TableContext*> table_contexts;
  std::unique_ptr<ServerStats> stats;
  std::unique_ptr<TableCatalog> catalog;
  std::atomic<bool> dump_load{false};
  std::atomic<bool> dump_save{false};
  std::atomic<bool> optimization{false};
  std::atomic<bool> repl_paused{false};
  std::unique_ptr<HandlerContext> hctx;
  std::unique_ptr<RequestDispatcher> dispatcher;

  void Build() {
    stats = std::make_unique<ServerStats>();
    catalog = std::make_unique<TableCatalog>(table_contexts);
    hctx = std::make_unique<HandlerContext>(
        mygramdb::testing::MakeHandlerContext(*stats, nullptr, "", dump_load, dump_save, optimization, repl_paused));
    hctx->table_catalog = catalog.get();
    ServerConfig cfg;
    cfg.default_limit = 100;
    cfg.max_query_length = 10000;
    dispatcher = std::make_unique<RequestDispatcher>(*hctx, cfg);
  }
};

class ThrowingCommandHandler final : public CommandHandler {
 public:
  explicit ThrowingCommandHandler(HandlerContext& context) : CommandHandler(context) {}

  std::string Handle(const mygramdb::query::Query& /*query*/, ConnectionContext& /*conn_ctx*/) override {
    throw std::runtime_error("injected handler exception");
  }
};

enum class GatedHandlerBehavior { kReturn, kThrowStd, kThrowNonStd };

class GatedCommandHandler final : public CommandHandler {
 public:
  GatedCommandHandler(HandlerContext& context, GatedHandlerBehavior behavior, std::promise<void>& entered,
                      std::shared_future<void> release)
      : CommandHandler(context), behavior_(behavior), entered_(entered), release_(std::move(release)) {}

  std::string Handle(const mygramdb::query::Query& /*query*/, ConnectionContext& /*conn_ctx*/) override {
    entered_.set_value();
    release_.wait();
    switch (behavior_) {
      case GatedHandlerBehavior::kReturn:
        return "OK gated response";
      case GatedHandlerBehavior::kThrowStd:
        throw std::runtime_error("injected gated std exception");
      case GatedHandlerBehavior::kThrowNonStd:
        throw 42;
    }
    return {};
  }

 private:
  GatedHandlerBehavior behavior_;
  std::promise<void>& entered_;
  std::shared_future<void> release_;
};

// ---------------------------------------------------------------------------
// Fixture A: real dispatcher + real pool — used for frame-parsing & drain tests
// ---------------------------------------------------------------------------

class ReactorConnectionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    harness_.Build();

    pool_ = std::make_unique<ThreadPool>(4, 100);

    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    peer_fd_ = fds[0];
    rc_fd_ = fds[1];
    SetNonBlocking(rc_fd_);

    conn_ = ReactorConnection::Create(rc_fd_, /*reactor=*/nullptr, harness_.dispatcher.get(), pool_.get());
  }

  void TearDown() override {
    conn_.reset();
    if (peer_fd_ >= 0) {
      ::close(peer_fd_);
      peer_fd_ = -1;
    }
    pool_.reset();  // drain before destroying dispatcher
  }

  void ExpectReadOverflowDuringGatedHandler(GatedHandlerBehavior behavior) {
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future().share();
    GatedCommandHandler gated_handler(*harness_.hctx, behavior, entered, std::move(release_future));
    PromiseReleaseGuard release_guard(release);
    release_guard.WaitForDrain(*conn_);
    harness_.dispatcher->RegisterHandler(mygramdb::query::QueryType::INFO, &gated_handler);

    WriteAll(peer_fd_, "INFO\r\n");
    ASSERT_TRUE(conn_->OnReadable());
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(2)), std::future_status::ready)
        << "handler did not reach its gate";

    const ReadOverflowResult overflow = DriveReadOverflow(*conn_, peer_fd_);
    ASSERT_TRUE(overflow.detected) << "OnReadable did not publish terminal overflow";
    EXPECT_FALSE(overflow.keep_registered)
        << "an empty write queue should let the event loop unregister after sending the error";
    EXPECT_TRUE(conn_->IsClosing());
    ASSERT_TRUE(WaitReadable(peer_fd_));
    EXPECT_EQ(ReceiveAvailable(peer_fd_), "ERROR 6007 request too large\r\n");

    release_guard.Release();
    ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_)) << "gated drain task did not finish";
    EXPECT_TRUE(ReceiveAvailable(peer_fd_).empty())
        << "the in-flight handler must not append a response or a second error after terminal close";
  }

  int peer_fd_ = -1;
  int rc_fd_ = -1;
  DispatcherHarness harness_;
  std::unique_ptr<ThreadPool> pool_;
  std::shared_ptr<ReactorConnection> conn_;
};

// ---------------------------------------------------------------------------
// Fixture B: no dispatcher, no pool — safe only for tests that never enqueue
// a complete frame (overflow, OnError, OnWritable, FdClosed, partial-frame,
// EAGAIN with no data written, peer-close with no frames).
// ---------------------------------------------------------------------------

class ReactorConnectionNoDispatcherTest : public ::testing::Test {
 protected:
  void SetUp() override {
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    peer_fd_ = fds[0];
    rc_fd_ = fds[1];
    SetNonBlocking(rc_fd_);

    conn_ = ReactorConnection::Create(rc_fd_, /*reactor=*/nullptr,
                                      /*dispatcher=*/nullptr, /*pool=*/nullptr);
  }

  void TearDown() override {
    conn_.reset();
    if (peer_fd_ >= 0) {
      ::close(peer_fd_);
      peer_fd_ = -1;
    }
  }

  int peer_fd_ = -1;
  int rc_fd_ = -1;
  std::shared_ptr<ReactorConnection> conn_;
};

TEST_F(ReactorConnectionNoDispatcherTest, UnixPeerGetsStableRateLimitIdentity) {
  EXPECT_EQ(conn_->ClientIdentityForTest(), "unix");
}

// ---------------------------------------------------------------------------
// Stubs
// ---------------------------------------------------------------------------

// SKIP — non-blocking write queue not yet implemented.
// TEST(..., QueueCapRejectsOversizedWrite) {}

// SKIP — no EnqueueResponse method.
// TEST(..., EnqueueResponseFailsWhenClosing) {}

// ---------------------------------------------------------------------------
// Test 3: OnReadableParsesSingleFrame
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionTest, OnReadableParsesSingleFrame) {
  WriteAll(peer_fd_, "INFO\r\n");
  EXPECT_TRUE(conn_->OnReadable());
  // PendingFrameCountForTest() is 0 or 1 depending on whether the drain task
  // has already consumed the frame.  Both are correct; verify a response
  // arrives to prove the frame was parsed and dispatched.
  EXPECT_TRUE(WaitReadable(peer_fd_, 2000)) << "Expected response after single frame";
}

TEST_F(ReactorConnectionTest, ThrowingHandlerReturnsErrorAndDoesNotWedgeDrainSlot) {
  ThrowingCommandHandler throwing_handler(*harness_.hctx);
  harness_.dispatcher->RegisterHandler(mygramdb::query::QueryType::INFO, &throwing_handler);

  WriteAll(peer_fd_, "INFO\r\n");
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitReadable(peer_fd_, 2000));

  char response[128] = {};
  const ssize_t received = ::read(peer_fd_, response, sizeof(response));
  ASSERT_GT(received, 0);
  EXPECT_NE(std::string_view(response, static_cast<size_t>(received)).find("ERROR 5 internal server error"),
            std::string_view::npos);

  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!conn_->IsClosing() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_TRUE(conn_->IsClosing());
  EXPECT_FALSE(conn_->OnReadable()) << "the connection must close instead of leaving drain_scheduled_ wedged";
}

// A stricter variant: check count immediately after OnReadable before the
// drain task can run.  We use a zero-thread pool so no drain task executes.

TEST_F(ReactorConnectionNoDispatcherTest, OnReadableParsesSingleFrameCountBeforeDrain) {
  WriteAll(peer_fd_, "INFO\r\n");
  EXPECT_FALSE(conn_->OnReadable());
  EXPECT_TRUE(conn_->IsClosing());
}

TEST_F(ReactorConnectionNoDispatcherTest, OnReadableSkipsManyLoneCRsLinearly) {
  std::string input;
  input.reserve(8192);
  for (size_t i = 0; i < 2048; ++i) {
    input += 'x';
    input += '\r';
  }
  input += "INFO\r\n";

  WriteAll(peer_fd_, input);
  EXPECT_FALSE(conn_->OnReadable());
  EXPECT_TRUE(conn_->IsClosing());
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 1u);
}

TEST_F(ReactorConnectionNoDispatcherTest, IncompleteReadBufferRetainsScanProgressAcrossAppends) {
  size_t enqueued = 0;
  ASSERT_TRUE(conn_->AppendReadBytesForTest("first", enqueued));
  EXPECT_EQ(enqueued, 0U);
  EXPECT_EQ(conn_->ReadScanStartForTest(), 5U);

  ASSERT_TRUE(conn_->AppendReadBytesForTest(" second\r", enqueued));
  EXPECT_EQ(enqueued, 0U);
  EXPECT_EQ(conn_->ReadScanStartForTest(), conn_->ReadBufferSizeForTest() - 1U)
      << "the trailing CR must be revisited when its LF arrives";

  ASSERT_TRUE(conn_->AppendReadBytesForTest("\n", enqueued));
  EXPECT_EQ(enqueued, 1U);
  EXPECT_EQ(conn_->ReadBufferSizeForTest(), 0U);
  EXPECT_EQ(conn_->ReadScanStartForTest(), 0U);
}

// ---------------------------------------------------------------------------
// Test 4: OnReadableParsesMultipleFramesPerRead
// (Use real dispatcher; drain may run immediately but ordering is preserved)
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionTest, OnReadableParsesMultipleFramesPerRead) {
  WriteAll(peer_fd_, "A\r\nB\r\nC\r\n");
  EXPECT_TRUE(conn_->OnReadable());
  // Three responses should arrive at the peer.
  int responses = 0;
  std::string received;
  for (int attempt = 0; attempt < 50 && responses < 3; ++attempt) {
    if (!WaitReadable(peer_fd_, 200)) {
      continue;
    }
    char buf[256] = {};
    ssize_t n = ::recv(peer_fd_, buf, sizeof(buf) - 1, 0);
    if (n <= 0)
      break;
    received.append(buf, static_cast<size_t>(n));
    size_t pos = 0;
    responses = 0;
    while ((pos = received.find("\r\n", pos)) != std::string::npos) {
      ++responses;
      pos += 2;
    }
  }
  EXPECT_EQ(responses, 3);
}

// ---------------------------------------------------------------------------
// Test 5: OnReadableHandlesPartialFrame
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionTest, OnReadableHandlesPartialFrame) {
  // Partial frame — no delimiter yet; ScheduleDrainTask is never called.
  WriteAll(peer_fd_, "CM");
  EXPECT_TRUE(conn_->OnReadable());
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 0u);

  // Complete the frame.
  WriteAll(peer_fd_, "D\r\n");
  EXPECT_TRUE(conn_->OnReadable());
  // Frame count may be 0 if drain task ran immediately; response proves it parsed.
  bool got_response = WaitReadable(peer_fd_, 2000);
  EXPECT_TRUE(got_response) << "Expected a response for the completed CMD frame";
}

// ---------------------------------------------------------------------------
// Test 6: OnReadableHandlesEagainGracefully
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnReadableHandlesEagainGracefully) {
  // No data written; recv will return EAGAIN immediately (nonblocking socket).
  EXPECT_TRUE(conn_->OnReadable());
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 0u);
}

// ---------------------------------------------------------------------------
// Test 7: OnReadableReturnsFalseOnPeerClose
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnReadableReturnsFalseOnPeerClose) {
  ::close(peer_fd_);
  peer_fd_ = -1;
  // Peer closed with no frames buffered → returns false.
  EXPECT_FALSE(conn_->OnReadable());
}

// ---------------------------------------------------------------------------
// Test 8: OnReadableRespectsMaxReadBuffer
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnReadableRespectsMaxReadBuffer) {
  // This test verifies that accumulating more than kMaxReadBufferBytes causes
  // OnReadable to return false and set closing_.
  //
  // Strategy: run the writer and reader concurrently.  The writer continuously
  // feeds data (nonblocking) while the reader calls OnReadable() in a loop
  // until it returns false (overflow detected) or a timeout elapses.
  //
  // The kernel socketpair buffer (~128 KiB on macOS) is smaller than 1 MiB, so
  // neither side can finish alone; they must cooperate.
  const size_t total = ReactorConnection::kMaxReadBufferBytes + 1;
  const size_t chunk = 4096;
  std::atomic<bool> writer_done{false};

  std::thread writer([this, total, chunk, &writer_done]() {
    std::string buf(chunk, 'X');
    int flags = ::fcntl(peer_fd_, F_GETFL, 0);
    (void)::fcntl(peer_fd_, F_SETFL, flags | O_NONBLOCK);
    size_t written = 0;
    while (written < total) {
      size_t to_write = std::min(chunk, total - written);
      ssize_t n = ::write(peer_fd_, buf.data(), to_write);
      if (n > 0) {
        written += static_cast<size_t>(n);
      } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      } else {
        break;  // rc_ closed — overflow was triggered
      }
    }
    writer_done.store(true);
  });

  // Call OnReadable repeatedly.  Each call drains until EAGAIN, accumulating
  // bytes in read_buf_.  Eventually read_buf_ exceeds kMaxReadBufferBytes and
  // OnReadable returns false.
  bool overflow_detected = false;
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    if (!conn_->OnReadable()) {
      overflow_detected = true;
      break;
    }
  }

  EXPECT_TRUE(overflow_detected) << "OnReadable never returned false for overflow";
  EXPECT_TRUE(conn_->IsClosing());

  writer.join();

  char response[128]{};
  ssize_t n = ::recv(peer_fd_, response, sizeof(response) - 1, 0);
  ASSERT_GT(n, 0) << "Expected request-too-large error response";
  EXPECT_NE(std::string(response, static_cast<size_t>(n)).find("ERROR 6007 request too large"), std::string::npos);
}

TEST_F(ReactorConnectionNoDispatcherTest, ReadBufferCapAppliesOnlyToUnframedTail) {
  std::string frame(600 * 1024, 'X');
  frame.append("\r\n");
  const std::string payload = frame + frame;

  size_t enqueued = 0;
  EXPECT_TRUE(conn_->AppendReadBytesForTest(payload, enqueued))
      << "Complete pipelined frames must not trip the reactor read-buffer cap";

  EXPECT_EQ(enqueued, 2U);
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 2U);
  EXPECT_EQ(conn_->ReadBufferSizeForTest(), 0U);
}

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

TEST_F(ReactorConnectionNoDispatcherTest, OversizedCompletedFrameIsRejectedBeforeQueueAllocation) {
  std::string payload(ReactorConnection::kMaxReadBufferBytes + 1, 'x');
  payload += "\r\n";

  size_t enqueued = 0;
  EXPECT_FALSE(conn_->AppendReadBytesForTest(payload, enqueued));
  EXPECT_EQ(enqueued, 0U);
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 0U);
  EXPECT_EQ(conn_->PendingFrameBytesForTest(), 0U);
}

// recv() may end anywhere, so a frame of exactly the maximum size must be
// admitted whether or not its delimiter straddles two reads.
TEST_F(ReactorConnectionNoDispatcherTest, MaximumFrameIsAdmittedWhenDelimiterStraddlesReads) {
  size_t enqueued = 0;
  EXPECT_EQ(
      conn_->AppendReadBytesStatusForTest(std::string(ReactorConnection::kMaxReadBufferBytes, 'x') + "\r", enqueued),
      ReactorConnection::ReadAppendStatus::kOk);
  EXPECT_EQ(conn_->AppendReadBytesStatusForTest("\n", enqueued), ReactorConnection::ReadAppendStatus::kOk);
  EXPECT_EQ(enqueued, 1U);
  EXPECT_EQ(conn_->PendingFrameBytesForTest(), ReactorConnection::kMaxReadBufferBytes);
}

TEST_F(ReactorConnectionNoDispatcherTest, OversizedFrameWithDelimiterInSameChunkIsRequestTooLarge) {
  std::string payload(ReactorConnection::kMaxReadBufferBytes + 100, 'x');
  payload += "\r\n";

  size_t enqueued = 0;
  EXPECT_EQ(conn_->AppendReadBytesStatusForTest(payload, enqueued),
            ReactorConnection::ReadAppendStatus::kReadBufferOverflow)
      << "an oversized frame is a request-size rejection, not a pending-queue overflow";
  EXPECT_EQ(enqueued, 0U);
}

TEST_F(ReactorConnectionNoDispatcherTest, OversizedTerminatedFrameSendsRequestTooLarge) {
  std::string payload(ReactorConnection::kMaxReadBufferBytes + 100, 'x');
  payload += "\r\n";

  const ReadOverflowResult overflow = DriveReadOverflow(*conn_, peer_fd_, payload);
  ASSERT_TRUE(overflow.detected) << "OnReadable did not publish terminal overflow";
  ASSERT_TRUE(WaitReadable(peer_fd_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), "ERROR 6007 request too large\r\n");
}

TEST_F(ReactorConnectionNoDispatcherTest, ReadOverflowDoesNotInlineErrorAheadOfPendingWriteQueue) {
  EXPECT_TRUE(conn_->ShouldSendReadOverflowErrorForTest());

  ASSERT_FALSE(conn_->EnqueueResponse(std::string(256 * 1024, 'A')));
  ASSERT_TRUE(conn_->IsClosing());
  ASSERT_GT(conn_->WriteQueueDepthForTest(), 0U);

  EXPECT_FALSE(conn_->ShouldSendReadOverflowErrorForTest())
      << "read overflow must not send ERROR ahead of already queued response";
}

TEST_F(ReactorConnectionNoDispatcherTest, ReadOverflowPublishesClosingBeforeConcurrentEnqueue) {
  std::promise<void> entered;
  auto entered_future = entered.get_future();
  std::promise<void> release;
  auto release_future = release.get_future().share();
  std::promise<void> enqueue_attempted;
  auto enqueue_attempted_future = enqueue_attempted.get_future();
  std::future<bool> error_sender;
  std::future<bool> response_sender;
  PromiseReleaseGuard release_guard(release);

  error_sender = std::async(std::launch::async, [this, &entered, release_future]() {
    return conn_->SendReadOverflowErrorForTest("request too large", mygram::utils::ErrorCode::kNetworkInvalidRequest,
                                               [&entered, release_future]() {
                                                 entered.set_value();
                                                 release_future.wait();
                                               });
  });
  EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(1)), std::future_status::ready);
  if (entered_future.wait_for(std::chrono::seconds(0)) == std::future_status::ready) {
    EXPECT_TRUE(conn_->IsClosing()) << "terminal state must be visible before the error send proceeds";
  }

  response_sender = std::async(std::launch::async, [this, &enqueue_attempted]() {
    enqueue_attempted.set_value();
    return conn_->EnqueueResponse("OK response");
  });
  EXPECT_EQ(enqueue_attempted_future.wait_for(std::chrono::seconds(1)), std::future_status::ready)
      << "concurrent response sender did not reach the enqueue call";

  release_guard.Release();
  EXPECT_TRUE(error_sender.get());
  EXPECT_FALSE(response_sender.get()) << "a response after terminal close must be rejected";

  ASSERT_TRUE(WaitReadable(peer_fd_));
  EXPECT_EQ(ReceiveAvailable(peer_fd_), "ERROR 6007 request too large\r\n");
}

TEST_F(ReactorConnectionTest, ReadOverflowSuppressesLaterGatedHandlerResponse) {
  ExpectReadOverflowDuringGatedHandler(GatedHandlerBehavior::kReturn);
}

TEST_F(ReactorConnectionTest, ReadOverflowSuppressesLaterGatedStandardExceptionError) {
  ExpectReadOverflowDuringGatedHandler(GatedHandlerBehavior::kThrowStd);
}

TEST_F(ReactorConnectionTest, ReadOverflowSuppressesLaterGatedUnknownExceptionError) {
  ExpectReadOverflowDuringGatedHandler(GatedHandlerBehavior::kThrowNonStd);
}

TEST_F(ReactorConnectionTest, ThreadPoolQueueExhaustionSendsServerBusyBeforeClosing) {
  conn_.reset();
  ::close(peer_fd_);
  peer_fd_ = -1;
  pool_.reset();

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);

  pool_ = std::make_unique<ThreadPool>(1, 1);
  auto worker_started = std::make_shared<std::promise<void>>();
  auto worker_started_future = worker_started->get_future();
  auto release_worker = std::make_shared<std::promise<void>>();
  auto release_worker_future = release_worker->get_future().share();
  PromiseReleaseGuard release_guard(*release_worker);

  ASSERT_TRUE(pool_->Submit([worker_started, release_worker_future]() {
    worker_started->set_value();
    release_worker_future.wait();
  }));
  ASSERT_EQ(worker_started_future.wait_for(std::chrono::seconds(1)), std::future_status::ready);
  ASSERT_TRUE(pool_->Submit([] {})) << "fill the only queued task slot";

  ServerStats stats;
  conn_ = ReactorConnection::Create(rc_fd_, nullptr, harness_.dispatcher.get(), pool_.get(), &stats);
  WriteAll(peer_fd_, "INFO\r\n");
  EXPECT_FALSE(conn_->OnReadable());
  EXPECT_TRUE(conn_->IsClosing());

  const std::string expected = "ERROR 6030 SERVER_BUSY Server is too busy, please try again later\r\n";
  std::string received;
  while (received.size() < expected.size() && WaitReadable(peer_fd_, 1000)) {
    char response[128]{};
    const ssize_t n = ::recv(peer_fd_, response, sizeof(response), 0);
    if (n <= 0) {
      break;
    }
    received.append(response, static_cast<size_t>(n));
  }
  EXPECT_EQ(received, expected);
  EXPECT_EQ(stats.GetRequestsDeniedPoolFullTcp(), 1U);

  release_guard.Release();
}

// Same pool-exhaustion trigger as above, but with a response already queued
// and write interest armed before the SERVER_BUSY frame is appended behind
// it. IoReactor::DispatchEvent unregisters unconditionally on a false return
// from OnReadable, so OnReadable/ScheduleDrainTask must report "keep me
// registered" whenever CloseWithServerBusy leaves anything in write_queue_ —
// otherwise the queued responses are discarded before OnWritable ever gets a
// chance to drain them.
TEST_F(ReactorConnectionTest, ThreadPoolExhaustionWithArmedWriteQueueDoesNotDiscardServerBusy) {
  conn_.reset();
  ::close(peer_fd_);
  peer_fd_ = -1;
  pool_.reset();

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);

  // A real reactor backed by a deterministic mock multiplexer: ArmWrite and
  // Unregister need a live, started IoReactor, but nothing is ever injected
  // into the mock, so its poll thread never dispatches on this connection —
  // only the test's own direct OnReadable()/OnWritable() calls do.
  IoReactor reactor(ReactorConfig{});
  reactor.SetMultiplexerFactoryForTest([]() { return std::make_unique<reactor::MockEventMultiplexer>(); });
  ASSERT_TRUE(reactor.Start());

  pool_ = std::make_unique<ThreadPool>(1, 1);
  auto worker_started = std::make_shared<std::promise<void>>();
  auto worker_started_future = worker_started->get_future();
  auto release_worker = std::make_shared<std::promise<void>>();
  auto release_worker_future = release_worker->get_future().share();
  PromiseReleaseGuard release_guard(*release_worker);

  ASSERT_TRUE(pool_->Submit([worker_started, release_worker_future]() {
    worker_started->set_value();
    release_worker_future.wait();
  }));
  ASSERT_EQ(worker_started_future.wait_for(std::chrono::seconds(1)), std::future_status::ready);
  ASSERT_TRUE(pool_->Submit([] {})) << "fill the only queued task slot";

  ServerStats stats;
  conn_ = ReactorConnection::Create(rc_fd_, &reactor, harness_.dispatcher.get(), pool_.get(), &stats);
  ASSERT_TRUE(reactor.Register(conn_));

  // Larger than the socketpair's kernel send buffer, so the inline drain
  // inside EnqueueResponse leaves residue and arms write interest instead of
  // completing synchronously.
  const std::string filler(1024 * 1024, 'A');
  ASSERT_TRUE(conn_->EnqueueResponse(filler));
  ASSERT_TRUE(conn_->WriteArmedForTest());
  ASSERT_GT(conn_->WriteQueueDepthForTest(), 0U);

  WriteAll(peer_fd_, "INFO\r\n");
  const bool keep = conn_->OnReadable();
  EXPECT_TRUE(keep) << "a response already queued for send must not be discarded by unregistering "
                       "the connection while the thread pool is full";
  EXPECT_TRUE(conn_->IsClosing());
  EXPECT_GT(conn_->WriteQueueDepthForTest(), 0U) << "SERVER_BUSY must still be queued, not dropped";
  EXPECT_EQ(stats.GetRequestsDeniedPoolFullTcp(), 1U);

  // Mirror IoReactor::DispatchEvent's own decision: it only unregisters on a
  // false return.
  if (!keep) {
    reactor.Unregister(rc_fd_, conn_.get());
  }
  EXPECT_EQ(reactor.ConnectionCount(), 1U) << "connection must stay registered until the queue drains";

  release_guard.Release();

  // Drive the drain exactly as a real writable event would: read whatever
  // the peer has received so far, then give the connection another chance to
  // flush, until OnWritable reports the queue is fully drained.
  std::string received;
  const std::string expected_tail = "ERROR 6030 SERVER_BUSY Server is too busy, please try again later\r\n";
  bool fully_drained = false;
  for (int iteration = 0; iteration < 200 && !fully_drained; ++iteration) {
    char buf[64 * 1024];
    const ssize_t n = ::recv(peer_fd_, buf, sizeof(buf), MSG_DONTWAIT);
    if (n > 0) {
      received.append(buf, static_cast<size_t>(n));
    }
    fully_drained = !conn_->OnWritable();
  }
  // OnWritable's own last send() can hand the kernel bytes that outrace the
  // recv() call earlier in the same iteration; sweep once more for them.
  while (WaitReadable(peer_fd_, 200)) {
    char buf[64 * 1024];
    const ssize_t n = ::recv(peer_fd_, buf, sizeof(buf), MSG_DONTWAIT);
    if (n <= 0) {
      break;
    }
    received.append(buf, static_cast<size_t>(n));
  }

  EXPECT_TRUE(fully_drained) << "OnWritable never reported the write queue as fully drained";
  EXPECT_EQ(conn_->WriteQueueDepthForTest(), 0U);
  ASSERT_GE(received.size(), expected_tail.size());
  EXPECT_EQ(received.substr(received.size() - expected_tail.size()), expected_tail)
      << "SERVER_BUSY response must reach the peer intact instead of being discarded";

  reactor.Unregister(rc_fd_, conn_.get());
  conn_.reset();
}

TEST_F(ReactorConnectionTest, ReadOverflowKeepsQueuedResponseRegisteredUntilDrainFinishes) {
  conn_.reset();
  ::close(peer_fd_);
  peer_fd_ = -1;
  pool_.reset();

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);
  int send_buffer_bytes = 64 * 1024;
  ASSERT_EQ(::setsockopt(rc_fd_, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);

  IoReactor reactor(ReactorConfig{});
  reactor.SetMultiplexerFactoryForTest([]() { return std::make_unique<reactor::MockEventMultiplexer>(); });
  ASSERT_TRUE(reactor.Start());

  pool_ = std::make_unique<ThreadPool>(1, 0);
  auto worker_started = std::make_shared<std::promise<void>>();
  auto worker_started_future = worker_started->get_future();
  auto release_worker = std::make_shared<std::promise<void>>();
  auto release_worker_future = release_worker->get_future().share();
  PromiseReleaseGuard release_guard(*release_worker);

  ASSERT_TRUE(pool_->Submit([worker_started, release_worker_future]() {
    worker_started->set_value();
    release_worker_future.wait();
  }));
  ASSERT_EQ(worker_started_future.wait_for(std::chrono::seconds(2)), std::future_status::ready);

  conn_ = ReactorConnection::Create(rc_fd_, &reactor, harness_.dispatcher.get(), pool_.get());
  ASSERT_TRUE(reactor.Register(conn_));

  const std::string filler(1024 * 1024, 'F');
  ASSERT_TRUE(conn_->EnqueueResponse(filler));
  ASSERT_TRUE(conn_->WriteArmedForTest());
  ASSERT_GT(conn_->WriteQueueDepthForTest(), 0U);

  WriteAll(peer_fd_, "INFO\r\n");
  const bool drain_submitted = conn_->OnReadable();

  auto drain_finished = std::make_shared<std::promise<void>>();
  auto drain_finished_future = drain_finished->get_future().share();
  release_guard.WaitFor(drain_finished_future);
  ASSERT_TRUE(pool_->Submit([drain_finished]() { drain_finished->set_value(); }))
      << "single-worker sentinel must run after the queued DrainTask";
  ASSERT_TRUE(drain_submitted) << "the queued drain task should retain its single worker slot";

  const ReadOverflowResult overflow = DriveReadOverflow(*conn_, peer_fd_);
  ASSERT_TRUE(overflow.detected) << "OnReadable did not publish terminal overflow";
  EXPECT_TRUE(overflow.keep_registered) << "the accepted response remains queued and must drain before close";
  EXPECT_TRUE(conn_->IsClosing());
  EXPECT_GT(conn_->WriteQueueDepthForTest(), 0U);
  EXPECT_EQ(reactor.ConnectionCount(), 1U);

  // The worker is released only after overflow publication. FIFO execution in
  // this one-worker pool makes the sentinel prove DrainTask's tail has run.
  release_guard.Release();
  ASSERT_EQ(drain_finished_future.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_EQ(reactor.ConnectionCount(), 1U)
      << "DrainTask must leave a graceful terminal queue registered for OnWritable";
  EXPECT_GT(conn_->WriteQueueDepthForTest(), 0U);

  bool fully_drained = false;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  std::string received;
  while (!fully_drained && std::chrono::steady_clock::now() < deadline) {
    received += ReceiveAvailable(peer_fd_);
    fully_drained = !conn_->OnWritable();
    std::this_thread::yield();
  }
  received += ReceiveAvailable(peer_fd_);
  EXPECT_TRUE(fully_drained) << "OnWritable never finished the accepted write queue";
  EXPECT_EQ(conn_->WriteQueueDepthForTest(), 0U);
  EXPECT_EQ(received, filler + "\r\n")
      << "overflow must not splice an ERROR ahead of or after an already accepted response";

  reactor.Unregister(rc_fd_, conn_.get());
  EXPECT_EQ(reactor.ConnectionCount(), 0U);
}

// The drain worker refills the pending queue from the buffered suffix once it
// falls to the low watermark. A frame that cannot be admitted at that point
// must be answered with the same best-effort error the event loop would send.
TEST_F(ReactorConnectionTest, DrainSideFrameOverflowSendsServerBusyBeforeClose) {
  conn_.reset();
  ::close(peer_fd_);
  peer_fd_ = -1;

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);

  // High watermark 6 frames, low watermark 4, per-connection cap 64 bytes.
  conn_ = ReactorConnection::Create(rc_fd_, nullptr, harness_.dispatcher.get(), pool_.get(), nullptr,
                                    ReactorConnection::kDefaultMaxWriteQueueBytes, nullptr,
                                    /*max_pending_frames=*/8, /*max_pending_frame_bytes=*/64);

  // Six small frames reach the high watermark; the 100-byte frame behind
  // them stays buffered and only overflows when the drain worker extracts it.
  std::string payload;
  for (int i = 0; i < 6; ++i) {
    payload += "x\r\n";
  }
  payload += std::string(100, 'y') + "\r\n";
  WriteAll(peer_fd_, payload);

  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_)) << "drain task did not finish";
  EXPECT_TRUE(conn_->IsClosing());

  std::string received;
  while (WaitReadable(peer_fd_, 200)) {
    const std::string chunk = ReceiveAvailable(peer_fd_);
    if (chunk.empty()) {
      break;
    }
    received += chunk;
  }
  const std::string expected_tail = "ERROR 6030 server busy\r\n";
  ASSERT_GE(received.size(), expected_tail.size()) << received;
  EXPECT_EQ(received.substr(received.size() - expected_tail.size()), expected_tail)
      << "drain-side overflow closed without the best-effort error frame: " << received;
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

TEST_F(ReactorConnectionNoDispatcherTest, EnqueueResponseOverflowSetsClosing) {
  conn_.reset();
  if (peer_fd_ >= 0) {
    ::close(peer_fd_);
    peer_fd_ = -1;
  }

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);
  conn_ = ReactorConnection::Create(rc_fd_, /*reactor=*/nullptr, /*dispatcher=*/nullptr, /*pool=*/nullptr,
                                    /*stats=*/nullptr, /*max_write_queue_bytes=*/4);

  EXPECT_FALSE(conn_->EnqueueResponse("hello"));
  EXPECT_TRUE(conn_->IsClosing());
}

TEST_F(ReactorConnectionNoDispatcherTest, WriteQueueCapFailureDoesNotDrainAfterImmediateClose) {
  conn_.reset();
  ::close(peer_fd_);
  peer_fd_ = -1;

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  peer_fd_ = fds[0];
  rc_fd_ = fds[1];
  SetNonBlocking(rc_fd_);
  int send_buffer_bytes = 4096;
  ASSERT_EQ(::setsockopt(rc_fd_, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);

  IoReactor reactor(ReactorConfig{});
  reactor.SetMultiplexerFactoryForTest([]() { return std::make_unique<reactor::MockEventMultiplexer>(); });
  ASSERT_TRUE(reactor.Start());

  constexpr size_t kMaxWriteQueueBytes = 128 * 1024;
  conn_ = ReactorConnection::Create(rc_fd_, &reactor, nullptr, nullptr, nullptr, kMaxWriteQueueBytes);
  ASSERT_TRUE(reactor.Register(conn_));

  ASSERT_TRUE(conn_->EnqueueResponse(std::string(kMaxWriteQueueBytes - 2, 'Q')));
  ASSERT_TRUE(conn_->WriteArmedForTest());
  ASSERT_GT(conn_->WriteQueueDepthForTest(), 0U);

  EXPECT_FALSE(conn_->EnqueueResponse(std::string(kMaxWriteQueueBytes, 'X')));
  ASSERT_TRUE(conn_->IsClosing());
  ASSERT_GT(conn_->WriteQueueDepthForTest(), 0U);

  const std::string already_sent = ReceiveAvailable(peer_fd_);
  ASSERT_FALSE(already_sent.empty()) << "the initial enqueue must have made partial send progress";
  EXPECT_FALSE(conn_->OnWritable()) << "an immediate close must bypass the residual write queue";
  EXPECT_TRUE(ReceiveAvailable(peer_fd_).empty()) << "OnWritable must not send queued bytes after hard close";

  reactor.Unregister(rc_fd_, conn_.get());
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

// ---------------------------------------------------------------------------
// Test 9: OnErrorSetsClosing
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnErrorSetsClosing) {
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_FALSE(conn_->OnError());
  EXPECT_TRUE(conn_->IsClosing());
}

// ---------------------------------------------------------------------------
// Test 10: OnWritableReturnsTrueInPhase2
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnWritableReturnsTrueInPhase2) {
  EXPECT_TRUE(conn_->OnWritable());
}

// ---------------------------------------------------------------------------
// Test 11: FdClosedOnDestruction
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, FdClosedOnDestruction) {
  conn_.reset();

  struct pollfd pfd {};
  pfd.fd = peer_fd_;
  pfd.events = POLLIN | POLLHUP;
  int rc = ::poll(&pfd, 1, 1000);
  ASSERT_GT(rc, 0) << "poll timed out waiting for EOF";

  char tmp[4];
  ssize_t n = ::recv(peer_fd_, tmp, sizeof(tmp), 0);
  EXPECT_EQ(n, 0) << "Expected EOF (0), got " << n;
}

TEST_F(ReactorConnectionNoDispatcherTest, ReleaseFdPreventsCloseOnDestruction) {
  const int released_fd = conn_->ReleaseFd();
  ASSERT_EQ(released_fd, rc_fd_);
  rc_fd_ = -1;

  conn_.reset();

  struct pollfd pfd {};
  pfd.fd = peer_fd_;
  pfd.events = POLLIN | POLLHUP;
  int rc = ::poll(&pfd, 1, 50);
  EXPECT_EQ(rc, 0) << "released fd should remain open after ReactorConnection destruction";

  ASSERT_EQ(::close(released_fd), 0);

  rc = ::poll(&pfd, 1, 1000);
  ASSERT_GT(rc, 0) << "poll timed out waiting for EOF after closing released fd";

  char tmp[4];
  ssize_t n = ::recv(peer_fd_, tmp, sizeof(tmp), 0);
  EXPECT_EQ(n, 0) << "Expected EOF (0), got " << n;
}

// ---------------------------------------------------------------------------
// Test 12 (SKIP): DestroyClosesSocketOnlyOnce
// The `closed_` bool guard in the destructor prevents double-close.
// Observable double-close requires injecting ::close — rely on ASan in
// sanitizer CI builds to catch EBADF at runtime.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// DrainTask Test 13: DrainTaskDispatchesAndSends
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionTest, DrainTaskDispatchesAndSends) {
  WriteAll(peer_fd_, "INFO\r\n");
  ASSERT_TRUE(conn_->OnReadable());

  ASSERT_TRUE(WaitReadable(peer_fd_, 3000)) << "Timed out waiting for response";

  char buf[256] = {};
  ssize_t n = ::recv(peer_fd_, buf, sizeof(buf) - 1, 0);
  ASSERT_GT(n, 0);
  std::string response(buf, static_cast<size_t>(n));
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") == 0) << "Unexpected response: " << response;
}

// ---------------------------------------------------------------------------
// DrainTask Test 14: DrainTaskOrderingPreserved
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionTest, DrainTaskOrderingPreserved) {
  constexpr int kFrames = 5;
  std::string payload;
  for (int i = 0; i < kFrames; ++i) {
    payload += "INFO\r\n";
  }
  WriteAll(peer_fd_, payload);
  ASSERT_TRUE(conn_->OnReadable());

  std::string received;
  received.reserve(512);
  int responses = 0;
  for (int attempt = 0; attempt < 100 && responses < kFrames; ++attempt) {
    if (!WaitReadable(peer_fd_, 200)) {
      continue;
    }
    char buf[1024] = {};
    ssize_t n = ::recv(peer_fd_, buf, sizeof(buf) - 1, 0);
    if (n <= 0)
      break;
    received.append(buf, static_cast<size_t>(n));
    size_t pos = 0;
    responses = 0;
    while ((pos = received.find("\r\n", pos)) != std::string::npos) {
      ++responses;
      pos += 2;
    }
  }
  EXPECT_EQ(responses, kFrames) << "Expected " << kFrames << " responses, got " << responses
                                << "\nReceived: " << received;
}

// SKIP — DrainTaskReschedulesAfterEmptyCheck: deterministic triggering of the
// reschedule window requires injecting artificial delays between queue-empty
// check and drain_scheduled_ CAS; covered by TSan stress runs.

// ---------------------------------------------------------------------------
// EofWithFrameDispatchedDoesNotDropResponse
//
// Race covered:
//   1. peer half-closes (recv()==0 → read_eof_=true).
//   2. A concurrent DrainTask pushes a response into write_queue_ while
//      OnReadable's tail check decides whether to close.
//
// The empty-queue test holds both frame_mutex_ and write_mutex_ simultaneously, so the
// drain task's response push is either fully observed (close suppressed)
// or fully invisible (drain task hasn't dispatched yet, but pending_frames_
// is non-empty so close is suppressed via the first condition).
//
// This test sends a frame, half-closes the write side from the peer, and
// asserts the response always arrives on the peer fd.
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionTest, EofWithFrameDispatchedDoesNotDropResponse) {
  // Send a frame and immediately close the write side of the peer to set
  // read_eof_ on the next OnReadable.
  WriteAll(peer_fd_, "INFO\r\n");
  ASSERT_EQ(::shutdown(peer_fd_, SHUT_WR), 0) << "peer shutdown failed: " << std::strerror(errno);

  // First OnReadable drains the pending bytes, schedules the drain task,
  // and observes recv()==0 → sets read_eof_. It may return false only when
  // the drain task has already finished and flushed the response, so the
  // return value is not asserted; the response reaching the peer is.
  (void)conn_->OnReadable();

  // The drain task dispatches the frame and enqueues a response. Wait for
  // it to arrive on the peer fd. If the race triggers, this read
  // either times out (response dropped) or sees only EOF.
  ASSERT_TRUE(WaitReadable(peer_fd_, 3000)) << "Response was dropped — close decision raced with drain task";
  char buf[256] = {};
  ssize_t n = ::recv(peer_fd_, buf, sizeof(buf) - 1, 0);
  ASSERT_GT(n, 0) << "Expected response bytes, got n=" << n << " errno=" << errno;
  std::string response(buf, static_cast<size_t>(n));
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") == 0) << "Unexpected response: " << response;
}

// A finishing drain task releases its slot before it decides whether to close.
// The peer's last request can arrive together with EOF in between, and the
// close must then be left to the drain task that request scheduled.
TEST_F(ReactorConnectionNoDispatcherTest, PeerEofDoesNotCloseWhileARequestIsOutstanding) {
  ASSERT_EQ(::shutdown(peer_fd_, SHUT_WR), 0);
  conn_->SetDrainScheduledForTest(true);
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_TRUE(conn_->HasReadEof());

  EXPECT_FALSE(conn_->CloseIfPeerFinishedForTest()) << "a scheduled drain task still owns the close";
  EXPECT_FALSE(conn_->IsClosing());

  conn_->SetDrainScheduledForTest(false);
  size_t enqueued = 0;
  ASSERT_TRUE(conn_->AppendReadBytesForTest("INFO\r\n", enqueued));
  ASSERT_EQ(enqueued, 1U);
  EXPECT_FALSE(conn_->CloseIfPeerFinishedForTest()) << "a queued request has not been answered";
  EXPECT_FALSE(conn_->IsClosing());

  conn_->DrainPendingFramesForTest(1);
  EXPECT_TRUE(conn_->CloseIfPeerFinishedForTest());
  EXPECT_TRUE(conn_->IsClosing());
}

// A request still queued when the connection starts closing has nobody left to
// read its response, so it must not run.
TEST_F(ReactorConnectionTest, ClosingConnectionDoesNotDispatchQueuedRequest) {
  std::promise<void> entered;
  auto entered_future = entered.get_future();
  std::promise<void> release;
  GatedCommandHandler gated_handler(*harness_.hctx, GatedHandlerBehavior::kReturn, entered,
                                    release.get_future().share());
  PromiseReleaseGuard release_guard(release);
  release_guard.WaitForDrain(*conn_);
  harness_.dispatcher->RegisterHandler(mygramdb::query::QueryType::INFO, &gated_handler);

  WriteAll(peer_fd_, "INFO\r\nINFO\r\n");
  ASSERT_TRUE(conn_->OnReadable());
  ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  ASSERT_EQ(conn_->PendingFrameCountForTest(), 1U);

  conn_->OnError();
  ASSERT_TRUE(conn_->IsClosing());
  release_guard.Release();
  ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));

  EXPECT_EQ(harness_.stats->GetTotalRequests(), 1U) << "the queued request ran on a closing connection";
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 1U);
}

// When the pool is full the SERVER_BUSY frame is best effort. If the write
// queue or the shared budget has no room for it, only that frame may be lost:
// the responses accepted earlier still reach the peer before the close.
class ServerBusyRefusalTest : public ::testing::TestWithParam<bool> {};

TEST_P(ServerBusyRefusalTest, AcceptedResponsesAreDeliveredWhenBusyFrameDoesNotFit) {
  const bool exhaust_shared_budget = GetParam();
  constexpr size_t kLimitBytes = 128 * 1024;
  constexpr size_t kTerminatorBytes = 2;
  // Room for the request below but not for the larger SERVER_BUSY frame.
  constexpr size_t kSpareBudgetBytes = 100;

  DispatcherHarness harness;
  harness.Build();
  ThreadPool pool(1, 1);
  std::promise<void> worker_started;
  std::promise<void> release_worker;
  auto release_future = release_worker.get_future().share();
  PromiseReleaseGuard release_guard(release_worker);
  ASSERT_TRUE(pool.Submit([&worker_started, release_future]() {
    worker_started.set_value();
    release_future.wait();
  }));
  ASSERT_EQ(worker_started.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
  ASSERT_TRUE(pool.Submit([] {})) << "fill the only queued task slot";

  int fds[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
  const int peer_fd = fds[0];
  const int server_fd = fds[1];
  SetNonBlocking(server_fd);
  int send_buffer_bytes = 4096;
  ASSERT_EQ(::setsockopt(server_fd, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);

  IoReactor reactor(ReactorConfig{});
  reactor.SetMultiplexerFactoryForTest([]() { return std::make_unique<reactor::MockEventMultiplexer>(); });
  ASSERT_TRUE(reactor.Start());

  auto budget = std::make_shared<ReactorMemoryBudget>(exhaust_shared_budget ? kLimitBytes : 16 * kLimitBytes);
  auto conn = ReactorConnection::Create(server_fd, &reactor, harness.dispatcher.get(), &pool, nullptr,
                                        exhaust_shared_budget ? 16 * kLimitBytes : kLimitBytes, budget);
  ASSERT_TRUE(reactor.Register(conn));

  const std::string first(100 * 1024, 'A');
  ASSERT_TRUE(conn->EnqueueResponse(first));
  ASSERT_TRUE(conn->WriteArmedForTest());
  // The queue is armed, so the second response stays queued in full.
  const size_t second_bytes =
      exhaust_shared_budget
          ? kLimitBytes - budget->UsedBytes() - ReactorConnection::kQueueEntryOverheadBytes - kSpareBudgetBytes
          : kLimitBytes - conn->PendingWriteBytes();
  const std::string second(second_bytes - kTerminatorBytes, 'B');
  ASSERT_TRUE(conn->EnqueueResponse(second));

  WriteAll(peer_fd, "INFO\r\n");
  EXPECT_TRUE(conn->OnReadable()) << "accepted responses must keep the connection registered";
  EXPECT_TRUE(conn->IsClosing());
  EXPECT_EQ(reactor.ConnectionCount(), 1U);

  std::string received;
  bool fully_drained = false;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!fully_drained && std::chrono::steady_clock::now() < deadline) {
    received += ReceiveAvailable(peer_fd);
    fully_drained = !conn->OnWritable();
  }
  received += ReceiveAvailable(peer_fd);
  EXPECT_TRUE(fully_drained);
  EXPECT_EQ(conn->WriteQueueDepthForTest(), 0U);
  EXPECT_TRUE(received == first + "\r\n" + second + "\r\n") << "received " << received.size() << " bytes";

  release_guard.Release();
  reactor.Unregister(server_fd, conn.get());
  conn.reset();
  ::close(peer_fd);
}

INSTANTIATE_TEST_SUITE_P(Limits, ServerBusyRefusalTest, ::testing::Bool(), [](const auto& param_info) {
  return param_info.param ? std::string("SharedBudget") : std::string("ConnectionCap");
});
