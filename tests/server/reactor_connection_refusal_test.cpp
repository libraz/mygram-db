/**
 * @file reactor_connection_refusal_test.cpp
 * @brief Unit tests of how ReactorConnection refuses requests and reports the refusal
 */

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

#include "mock_event_multiplexer.h"
#include "reactor_connection_fixture.h"
#include "server/handlers/command_handler.h"
#include "server/io_reactor.h"
#include "server/reactor_connection.h"
#include "server/server_stats.h"
#include "server/thread_pool.h"

using namespace mygramdb::server;
using namespace mygramdb::index;
using namespace mygramdb::storage;

TEST_F(ReactorConnectionNoDispatcherTest, OversizedCompletedFrameIsRejectedBeforeQueueAllocation) {
  std::string payload(ReactorConnection::kMaxReadBufferBytes + 1, 'x');
  payload += "\r\n";

  size_t enqueued = 0;
  EXPECT_FALSE(conn_->AppendReadBytesForTest(payload, enqueued));
  EXPECT_EQ(enqueued, 0U);
  EXPECT_EQ(conn_->PendingFrameCountForTest(), 0U);
  EXPECT_EQ(conn_->PendingFrameBytesForTest(), 0U);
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
  EXPECT_TRUE(received == filler + "\r\nERROR 6007 request too large\r\n")
      << "the error must follow the accepted response; received " << received.size() << " bytes ending in "
      << received.substr(received.size() - std::min<size_t>(received.size(), 64));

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

// Every error close goes through the same path: the error is queued behind the
// replies already accepted, and the connection closes once both are sent.
enum class ErrorCloseCause { kOversizedRequest, kFrameQueueOverflow, kInterestUpdateFailure, kHandlerException };

struct ErrorCloseCase {
  const char* name;
  ErrorCloseCause cause;
  const char* wire_error;
};

class ErrorCloseTest : public ::testing::TestWithParam<ErrorCloseCase> {
 protected:
  static constexpr size_t kMaxFrameBytes = 64;
  static constexpr size_t kWriteCapBytes = 256 * 1024;

  void SetUp() override {
    int fds[2] = {-1, -1};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds), 0);
    peer_fd_ = fds[0];
    server_fd_ = fds[1];
    SetNonBlocking(server_fd_);
    int send_buffer_bytes = 4096;
    ASSERT_EQ(::setsockopt(server_fd_, SOL_SOCKET, SO_SNDBUF, &send_buffer_bytes, sizeof(send_buffer_bytes)), 0);
    reactor_.SetMultiplexerFactoryForTest([this]() {
      auto mux = std::make_unique<reactor::MockEventMultiplexer>();
      mux_ = mux.get();
      return mux;
    });
    ASSERT_TRUE(reactor_.Start());
    // One pending frame reaches the high watermark, which pauses reads.
    const size_t max_pending_frames = GetParam().cause == ErrorCloseCause::kInterestUpdateFailure ? 1 : 8;
    const size_t max_frame_bytes = GetParam().cause == ErrorCloseCause::kFrameQueueOverflow
                                       ? kMaxFrameBytes
                                       : ReactorConnection::kMaxPendingFrameBytes;
    conn_ = ReactorConnection::Create(server_fd_, &reactor_, harness_.dispatcher.get(), &pool_, nullptr, kWriteCapBytes,
                                      nullptr, max_pending_frames, max_frame_bytes);
    ASSERT_TRUE(reactor_.Register(conn_));
  }

  void TearDown() override {
    pool_.Shutdown();
    if (conn_ != nullptr) {
      reactor_.Unregister(server_fd_, conn_.get());
      conn_.reset();
    }
    reactor_.Stop();
    ::close(peer_fd_);
  }

  /// Queue a reply the socket cannot take whole, so write interest is armed.
  std::string QueueUnsentReply(size_t bytes) {
    std::string reply(bytes, 'R');
    EXPECT_TRUE(conn_->EnqueueResponse(reply));
    EXPECT_GT(conn_->WriteQueueDepthForTest(), 0U);
    return reply + "\r\n";
  }

  void Provoke() {
    switch (GetParam().cause) {
      case ErrorCloseCause::kOversizedRequest: {
        const ReadOverflowResult overflow = DriveReadOverflow(*conn_, peer_fd_);
        ASSERT_TRUE(overflow.detected);
        EXPECT_TRUE(overflow.keep_registered);
        break;
      }
      case ErrorCloseCause::kFrameQueueOverflow:
        WriteAll(peer_fd_, std::string(kMaxFrameBytes + 1, 'y') + "\r\n");
        EXPECT_TRUE(conn_->OnReadable());
        break;
      case ErrorCloseCause::kInterestUpdateFailure:
        mux_->FailNextModify();
        WriteAll(peer_fd_, "INFO\r\n");
        EXPECT_TRUE(conn_->OnReadable());
        break;
      case ErrorCloseCause::kHandlerException:
        harness_.dispatcher->RegisterHandler(mygramdb::query::QueryType::INFO, &throwing_handler_);
        WriteAll(peer_fd_, "INFO\r\n");
        ASSERT_TRUE(conn_->OnReadable());
        ASSERT_TRUE(WaitForDrainTaskToFinish(*conn_));
        break;
    }
    pool_.Shutdown();  // the drain task's own close decision must be over
    EXPECT_TRUE(conn_->IsClosing());
    EXPECT_EQ(reactor_.ConnectionCount(), 1U) << "the unsent reply must keep the connection registered";
  }

  std::string DrainToPeer() {
    std::string received;
    bool drained = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!drained && std::chrono::steady_clock::now() < deadline) {
      received += ReceiveAvailable(peer_fd_);
      drained = !conn_->OnWritable();
    }
    EXPECT_TRUE(drained) << "OnWritable never asked for the close";
    return received + ReceiveAvailable(peer_fd_);
  }

  class ThrowingHandler final : public CommandHandler {
   public:
    using CommandHandler::CommandHandler;
    std::string Handle(const mygramdb::query::Query& /*query*/, ConnectionContext& /*conn_ctx*/) override {
      throw std::runtime_error("injected handler exception");
    }
  };

  struct BuiltHarness : DispatcherHarness {
    BuiltHarness() { Build(); }
  };

  BuiltHarness harness_;
  ThrowingHandler throwing_handler_{*harness_.hctx};
  ThreadPool pool_{1, 8};
  IoReactor reactor_{ReactorConfig{}};
  reactor::MockEventMultiplexer* mux_ = nullptr;
  int peer_fd_ = -1;
  int server_fd_ = -1;
  std::shared_ptr<ReactorConnection> conn_;
};

TEST_P(ErrorCloseTest, ErrorFollowsTheUnsentReply) {
  const std::string reply = QueueUnsentReply(100 * 1024);
  ASSERT_NO_FATAL_FAILURE(Provoke());
  const std::string received = DrainToPeer();
  EXPECT_TRUE(received == reply + GetParam().wire_error)
      << "received " << received.size() << " bytes ending in "
      << received.substr(received.size() - std::min<size_t>(received.size(), 64));
}

TEST_P(ErrorCloseTest, OnlyTheErrorIsDroppedWhenTheWriteQueueIsFull) {
  std::string replies = QueueUnsentReply(100 * 1024);
  // Write interest is armed, so this reply stays queued and fills the cap.
  replies += QueueUnsentReply(kWriteCapBytes - conn_->PendingWriteBytes() - 2);
  ASSERT_NO_FATAL_FAILURE(Provoke());
  const std::string received = DrainToPeer();
  EXPECT_TRUE(received == replies) << "received " << received.size() << " bytes, expected " << replies.size();
}

INSTANTIATE_TEST_SUITE_P(
    Causes, ErrorCloseTest,
    ::testing::Values(
        ErrorCloseCase{"OversizedRequest", ErrorCloseCause::kOversizedRequest, "ERROR 6007 request too large\r\n"},
        ErrorCloseCase{"FrameQueueOverflow", ErrorCloseCause::kFrameQueueOverflow, "ERROR 6030 server busy\r\n"},
        ErrorCloseCase{"InterestUpdateFailure", ErrorCloseCause::kInterestUpdateFailure,
                       "ERROR 6019 event multiplexer modify failed\r\n"},
        ErrorCloseCase{"HandlerException", ErrorCloseCause::kHandlerException, "ERROR 5 Internal server error\r\n"}),
    [](const auto& param_info) { return std::string(param_info.param.name); });
