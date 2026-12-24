/**
 * @file reactor_connection_test.cpp
 * @brief Unit tests for ReactorConnection .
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
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// Dispatcher harness dependencies (same pattern as request_dispatcher_test.cpp)
#include "index/index.h"
#include "server/handlers/search_handler.h"
#include "server/io_reactor.h"
#include "server/request_dispatcher.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "storage/document_store.h"

// Deterministic multiplexer so a real IoReactor can back EnqueueResponse's
// ArmWrite/Unregister bookkeeping without a live poll thread racing the
// test's own direct OnReadable()/OnWritable() calls.
#include "mock_event_multiplexer.h"
#include "reactor_connection_fixture.h"

using namespace mygramdb::server;
using namespace mygramdb::index;
using namespace mygramdb::storage;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Helper: build a minimal RequestDispatcher (no table registered).
// Unrecognised commands return an ERROR response which is fine for drain tests.
// ---------------------------------------------------------------------------

class ThrowingCommandHandler final : public CommandHandler {
 public:
  explicit ThrowingCommandHandler(HandlerContext& context) : CommandHandler(context) {}

  std::string Handle(const mygramdb::query::Query& /*query*/, ConnectionContext& /*conn_ctx*/) override {
    throw std::runtime_error("injected handler exception");
  }
};

// ---------------------------------------------------------------------------
// Fixture A: real dispatcher + real pool — used for frame-parsing & drain tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Fixture B: no dispatcher, no pool — safe only for tests that never enqueue
// a complete frame (overflow, OnError, OnWritable, FdClosed, partial-frame,
// EAGAIN with no data written, peer-close with no frames).
// ---------------------------------------------------------------------------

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

  std::thread writer([this, chunk, &writer_done]() {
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

// ---------------------------------------------------------------------------
// Test 9: OnErrorSetsClosing
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnErrorSetsClosing) {
  EXPECT_FALSE(conn_->IsClosing());
  EXPECT_FALSE(conn_->OnError());
  EXPECT_TRUE(conn_->IsClosing());
}

// ---------------------------------------------------------------------------
// Test 10: OnWritableWithNothingQueuedKeepsTheConnection
// ---------------------------------------------------------------------------

TEST_F(ReactorConnectionNoDispatcherTest, OnWritableWithNothingQueuedKeepsTheConnection) {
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

  // The first OnReadable takes the request and schedules the drain task, the
  // second one observes recv()==0 → sets read_eof_. It may return false only
  // when the drain task has already finished and flushed the response, so the
  // return value is not asserted; the response reaching the peer is.
  while (!conn_->HasReadEof()) {
    (void)conn_->OnReadable();
  }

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
