/**
 * @file reactor_connection_fixture.h
 * @brief Shared fixtures of the ReactorConnection tests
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

#pragma once

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>

#include "server/handlers/command_handler.h"
#include "server/io_reactor.h"
#include "server/reactor_connection.h"
#include "server/request_dispatcher.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "server/table_catalog.h"
#include "server/thread_pool.h"
#include "support/handler_context.h"

namespace mygramdb::server {

/// Put fd into O_NONBLOCK.
inline void SetNonBlocking(int fd) {
  int flags = ::fcntl(fd, F_GETFL, 0);
  ASSERT_NE(flags, -1);
  ASSERT_NE(::fcntl(fd, F_SETFL, flags | O_NONBLOCK), -1);
}

/// Write all bytes to fd; fails the test on short-write.
inline void WriteAll(int fd, const std::string& data) {
  ssize_t written = ::write(fd, data.data(), data.size());
  ASSERT_EQ(static_cast<size_t>(written), data.size())
      << "WriteAll short write: errno=" << errno << " " << std::strerror(errno);
}

/// Poll fd for readability with a timeout; returns true if ready.
inline bool WaitReadable(int fd, int timeout_ms = 2000) {
  struct pollfd pfd {};
  pfd.fd = fd;
  pfd.events = POLLIN | POLLHUP;
  return ::poll(&pfd, 1, timeout_ms) > 0;
}

inline std::string ReceiveAvailable(int fd) {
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
inline ReadOverflowResult DriveReadOverflow(ReactorConnection& conn, int peer_fd, const std::string& tail) {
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
inline ReadOverflowResult DriveReadOverflow(ReactorConnection& conn, int peer_fd) {
  return DriveReadOverflow(conn, peer_fd, std::string(ReactorConnection::kMaxReadBufferBytes + 1, 'x'));
}

inline bool WaitForDrainTaskToFinish(const ReactorConnection& conn) {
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

}  // namespace mygramdb::server
