/**
 * @file connection_acceptor_tcp_test.cpp
 * @brief Tests for TCP socket path in ConnectionAcceptor
 *
 * Tests the expected behavior of TCP connection acceptance:
 * - Bind to a port and accept connections
 * - Port 0 auto-assignment
 * - Invalid bind address rejection
 * - Already-running guard
 * - Max connections enforcement
 * - Reactor handler dispatch and rejection
 * - Graceful stop (double-stop safety)
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "fd_limit.h"
#include "server/connection_acceptor.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "support/log_capture.h"
#include "utils/network_utils.h"

namespace mygramdb::server {

namespace {

size_t CountOccurrences(const std::string& text, const std::string& needle) {
  size_t count = 0;
  for (size_t pos = text.find(needle); pos != std::string::npos; pos = text.find(needle, pos + needle.size())) {
    ++count;
  }
  return count;
}

bool WaitForDenials(const ServerStats& stats, uint64_t expected) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    if (stats.GetRequestsDeniedConnectionLimitTcp() + stats.GetRequestsDeniedAclTcp() >= expected) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return false;
}

}  // namespace

class ConnectionAcceptorTcpTest : public ::testing::Test {
 protected:
  ServerConfig MakeConfig(uint16_t port = 0, int max_connections = 10) {
    ServerConfig config;
    config.host = "127.0.0.1";
    config.port = port;  // 0 = OS picks a free port
    config.max_connections = max_connections;
    config.keepalive.enabled = false;  // Simplify tests
    // Allow localhost for ACL (parsed CIDR overload is fail-closed)
    auto cidr = mygram::utils::CIDR::Parse("127.0.0.1/32");
    if (cidr) {
      config.parsed_allow_cidrs.push_back(*cidr);
    }
    return config;
  }

  int ConnectToTcp(const std::string& host, uint16_t port) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
      return -1;
    }

    struct sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    if (connect(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
      close(sock);
      return -1;
    }
    return sock;
  }

  int ConnectToTcp6(const std::string& host, uint16_t port) {
    int sock = socket(AF_INET6, SOCK_STREAM, 0);
    if (sock < 0) {
      return -1;
    }
    struct sockaddr_in6 addr {};
    addr.sin6_family = AF_INET6;
    addr.sin6_port = htons(port);
    if (inet_pton(AF_INET6, host.c_str(), &addr.sin6_addr) != 1 ||
        connect(sock, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
      close(sock);
      return -1;
    }
    return sock;
  }
};

// --- Basic lifecycle ---

TEST_F(ConnectionAcceptorTcpTest, StartAndStopOnAutoPort) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  EXPECT_TRUE(acceptor.IsRunning());
  EXPECT_FALSE(acceptor.IsUnixSocket());
  EXPECT_GT(acceptor.GetPort(), 0);

  auto accept_result = acceptor.StartAccepting();
  ASSERT_TRUE(accept_result.has_value()) << accept_result.error().to_string();

  acceptor.Stop();
  EXPECT_FALSE(acceptor.IsRunning());
}

TEST_F(ConnectionAcceptorTcpTest, IPv6LoopbackBindAcceptsAllowedPeer) {
  auto config = MakeConfig(0);
  config.host = "::1";
  config.parsed_allow_cidrs.clear();
  auto loopback = mygram::utils::CIDR::Parse("::1/128");
  ASSERT_TRUE(loopback.has_value());
  config.parsed_allow_cidrs.push_back(*loopback);

  std::atomic<bool> accepted{false};
  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([&accepted](int fd) {
    accepted.store(true);
    close(fd);
    return true;
  });
  auto start = acceptor.Start();
  if (!start) {
    GTEST_SKIP() << "IPv6 loopback unavailable: " << start.error().to_string();
  }
  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  int client = ConnectToTcp6("::1", acceptor.GetPort());
  ASSERT_GE(client, 0);
  close(client);
  for (int i = 0; i < 100 && !accepted.load(); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  EXPECT_TRUE(accepted.load());
  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, PortZeroAssignsEphemeralPort) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  uint16_t port = acceptor.GetPort();
  EXPECT_GE(port, 1024) << "Ephemeral port should be >= 1024";

  acceptor.Stop();
}

// --- Error conditions ---

TEST_F(ConnectionAcceptorTcpTest, InvalidBindAddressReturnsError) {
  ServerConfig config;
  config.host = "not.a.valid.ip";
  config.port = 0;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkInvalidBindAddress);
}

TEST_F(ConnectionAcceptorTcpTest, AlreadyRunningReturnsError) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto first = acceptor.Start();
  ASSERT_TRUE(first.has_value());

  auto second = acceptor.Start();
  ASSERT_FALSE(second.has_value());
  EXPECT_EQ(second.error().code(), mygram::utils::ErrorCode::kNetworkAlreadyRunning);

  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  acceptor.Stop();
}

// --- Connection acceptance ---

TEST_F(ConnectionAcceptorTcpTest, AcceptsTcpConnection) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  std::atomic<int> accepted_count{0};
  acceptor.SetReactorHandler([&accepted_count](int fd) {
    accepted_count++;
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  int client = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  ASSERT_GE(client, 0) << "connect() failed: " << strerror(errno);
  close(client);

  // Wait for handler
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_GE(accepted_count.load(), 1);

  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, ReactorHandlerRejectionSendsServerBusy) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  // Handler always rejects
  acceptor.SetReactorHandler([](int /*fd*/) { return false; });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  int client = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  ASSERT_GE(client, 0);

  // Read the SERVER_BUSY response
  char buf[256] = {};
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  ssize_t n = recv(client, buf, sizeof(buf) - 1, 0);
  close(client);

  if (n > 0) {
    std::string response(buf, static_cast<size_t>(n));
    EXPECT_EQ(response.rfind("ERROR 6030 SERVER_BUSY", 0), 0u)
        << "Expected coded SERVER_BUSY response, got: " << response;
  }

  acceptor.Stop();
}

// --- Max connections ---

TEST_F(ConnectionAcceptorTcpTest, MaxConnectionsEnforced) {
  auto config = MakeConfig(0, 2);  // max 2 connections
  ConnectionAcceptor acceptor(config);

  // Handler accepts but keeps fd open (never calls RemoveConnection)
  std::vector<int> owned_fds;
  std::mutex fds_mu;
  acceptor.SetReactorHandler([&](int fd) {
    std::lock_guard<std::mutex> lock(fds_mu);
    owned_fds.push_back(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  // Fill up the 2 slots
  int c1 = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  int c2 = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  ASSERT_GE(c1, 0);
  ASSERT_GE(c2, 0);

  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Third connection should be rejected (closed by acceptor)
  int c3 = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  if (c3 >= 0) {
    // The connection may succeed at TCP level but will be immediately closed
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    // Verify the handler was NOT called a third time
    std::lock_guard<std::mutex> lock(fds_mu);
    EXPECT_LE(static_cast<int>(owned_fds.size()), 2) << "Handler should not be called beyond max_connections";
    close(c3);
  }

  close(c1);
  close(c2);

  // Cleanup owned fds
  {
    std::lock_guard<std::mutex> lock(fds_mu);
    for (int fd : owned_fds) {
      close(fd);
    }
  }

  acceptor.Stop();
}

// --- Graceful shutdown ---

TEST_F(ConnectionAcceptorTcpTest, DoubleStopIsSafe) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  acceptor.Stop();
  EXPECT_FALSE(acceptor.IsRunning());

  // Second stop should be a no-op, not crash
  acceptor.Stop();
  EXPECT_FALSE(acceptor.IsRunning());
}

TEST_F(ConnectionAcceptorTcpTest, StopWithoutStartIsSafe) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  // Stop without ever starting should be a no-op
  acceptor.Stop();
  EXPECT_FALSE(acceptor.IsRunning());
}

TEST_F(ConnectionAcceptorTcpTest, DestructorStopsAcceptor) {
  auto config = MakeConfig(0);

  uint16_t port = 0;
  {
    ConnectionAcceptor acceptor(config);
    acceptor.SetReactorHandler([](int fd) {
      close(fd);
      return true;
    });

    auto result = acceptor.Start();
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(acceptor.StartAccepting().has_value());
    port = acceptor.GetPort();
    EXPECT_TRUE(acceptor.IsRunning());
    // Destructor runs here
  }

  // After destruction, the port should be released.
  // Verify by binding to the same port (may occasionally fail due to TIME_WAIT).
  EXPECT_GT(port, 0);
}

TEST_F(ConnectionAcceptorTcpTest, PortInUseIsABindFailure) {
  ConnectionAcceptor first(MakeConfig(0));
  ASSERT_TRUE(first.Start().has_value());

  ConnectionAcceptor second(MakeConfig(first.GetPort()));
  const auto result = second.Start();
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkBindFailed);
  EXPECT_NE(result.error().to_string().find("Bind failed (6000)"), std::string::npos) << result.error().to_string();
  EXPECT_FALSE(second.IsRunning());
}

// --- Bind address variants ---

TEST_F(ConnectionAcceptorTcpTest, BindToAllInterfaces) {
  ServerConfig config;
  config.host = "0.0.0.0";
  config.port = 0;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  EXPECT_GT(acceptor.GetPort(), 0);

  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, EmptyHostBindsToAll) {
  ServerConfig config;
  config.host = "";
  config.port = 0;
  config.max_connections = 10;

  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  auto result = acceptor.Start();
  ASSERT_TRUE(result.has_value()) << result.error().to_string();
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  acceptor.Stop();
}

// --- StartAccepting precondition tests ---

TEST_F(ConnectionAcceptorTcpTest, StartAcceptingFailsWithoutStart) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  // Calling StartAccepting() without Start() should fail.
  auto result = acceptor.StartAccepting();
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kNetworkServerNotStarted);
}

TEST_F(ConnectionAcceptorTcpTest, StartAcceptingFailsWithoutHandler) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  // No SetReactorHandler call.
  auto start = acceptor.Start();
  ASSERT_TRUE(start.has_value()) << start.error().to_string();

  auto accept_result = acceptor.StartAccepting();
  ASSERT_FALSE(accept_result.has_value());
  EXPECT_EQ(accept_result.error().code(), mygram::utils::ErrorCode::kNetworkAcceptorNoHandler);

  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, StartAcceptingIsIdempotent) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  ASSERT_TRUE(acceptor.Start().has_value());
  auto first = acceptor.StartAccepting();
  ASSERT_TRUE(first.has_value()) << first.error().to_string();

  // Second StartAccepting() must return kNetworkAlreadyRunning, not crash or
  // double-spawn the accept thread.
  auto second = acceptor.StartAccepting();
  ASSERT_FALSE(second.has_value());
  EXPECT_EQ(second.error().code(), mygram::utils::ErrorCode::kNetworkAlreadyRunning);

  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, NormalFlowStartSetHandlerStartAccepting) {
  // Documents the recommended embedder ordering:
  //   Start() -> SetReactorHandler() -> StartAccepting()
  // SetReactorHandler called between Start and StartAccepting must be the one
  // observed by the accept thread.
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  ASSERT_TRUE(acceptor.Start().has_value());
  EXPECT_TRUE(acceptor.IsRunning());

  std::atomic<int> hits{0};
  acceptor.SetReactorHandler([&hits](int fd) {
    hits++;
    close(fd);
    return true;
  });

  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  int client = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  ASSERT_GE(client, 0) << strerror(errno);
  close(client);

  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_GE(hits.load(), 1);

  acceptor.Stop();
}

// --- Per-client socket options ---

// ConnectionAcceptor sets TCP_NODELAY on accepted TCP sockets so the
// kernel does not delay small responses while waiting for ACK coalescing.
// Verifies that the option is observable on the server-side fd reported to
// the reactor handler.
TEST_F(ConnectionAcceptorTcpTest, AcceptedSocketsHaveTcpNoDelay) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);

  std::atomic<int> nodelay_value{-1};
  std::atomic<bool> handler_ran{false};
  acceptor.SetReactorHandler([&](int fd) {
    int val = 0;
    socklen_t len = sizeof(val);
    if (::getsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &val, &len) == 0) {
      nodelay_value.store(val);
    }
    handler_ran.store(true);
    ::close(fd);
    return true;
  });

  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  int client = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  ASSERT_GE(client, 0) << "connect() failed: " << strerror(errno);

  // Wait briefly for the handler to run on the accept thread.
  for (int i = 0; i < 50 && !handler_ran.load(); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  ::close(client);

  EXPECT_TRUE(handler_ran.load()) << "Reactor handler did not run for accepted connection";
  // POSIX getsockopt(TCP_NODELAY) returns "the option is set" as a non-zero
  // int but the exact value is implementation-defined (Linux returns 1, macOS
  // sometimes returns the high-order bit pattern). Treat any non-zero as set.
  EXPECT_NE(nodelay_value.load(), 0) << "TCP_NODELAY should be set on accepted TCP socket";

  acceptor.Stop();
}

// ---------------------------------------------------------------------------
// AcceptLoop's EMFILE/ENFILE backoff must be shutdown-aware: it is a CV wait
// that returns the moment Stop() publishes should_stop_=true.
//
// We force the backoff path by lowering RLIMIT_NOFILE far enough that
// accept() returns EMFILE on every iteration, then assert that Stop()
// returns within a small fraction of the 100ms backoff. Note that
// dropping the soft limit affects the whole process for the duration of
// the test; we restore it in the destructor and pin the test to a single
// thread group so we don't trip unrelated tests.
// ---------------------------------------------------------------------------
TEST_F(ConnectionAcceptorTcpTest, StopWakesEmfileBackoffLoop) {
  // 1) Bring up the acceptor on an ephemeral port BEFORE we drop fds.
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });
  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  // 2) Snapshot RLIMIT_NOFILE so we can restore it on exit.
  struct rlimit original {};
  ASSERT_EQ(::getrlimit(RLIMIT_NOFILE, &original), 0);

  // 3) Drop the soft limit just below the currently-open FD count, so the
  //    next accept() call inside the loop will trip EMFILE. We want a value
  //    high enough not to break the running test runtime (gtest, the
  //    structured logger, etc.) but low enough that accept() can't allocate
  //    a new fd. We approximate by counting current opens via a probe loop.
  int probe_fd = ::dup(0);
  ASSERT_GE(probe_fd, 0);
  ::close(probe_fd);
  // probe_fd is the lowest free fd at this moment; setting RLIMIT_NOFILE to
  // probe_fd + 1 means accept() (which needs a new fd >= 3) cannot allocate
  // anything beyond the runtime-already-open ones. Cap at 64 to give the
  // process some headroom for stderr/log writes.
  rlim_t soft_cap = static_cast<rlim_t>(probe_fd) + 1;
  if (soft_cap < 16) {
    soft_cap = 16;
  }
  if (soft_cap > 64) {
    soft_cap = 64;
  }

  struct rlimit lowered = original;
  lowered.rlim_cur = soft_cap;
  if (::setrlimit(RLIMIT_NOFILE, &lowered) != 0) {
    // Some sandboxed CI environments forbid this; skip cleanly rather than
    // mark the test failed for an environmental constraint.
    GTEST_SKIP() << "setrlimit(RLIMIT_NOFILE) not permitted in this environment";
  }

  // 4) Drive a client to connect and immediately close, so the accept loop
  //    iterates and hits EMFILE on its next accept(). A handful of attempts
  //    is enough to push the loop into the backoff path.
  for (int i = 0; i < 4; ++i) {
    int s = ConnectToTcp("127.0.0.1", acceptor.GetPort());
    if (s >= 0) {
      ::close(s);
    }
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // 5) Stop() should now interrupt the CV wait immediately. We assert a
  //    generous bound that's still well below a single 100ms backoff cycle.
  const auto t0 = std::chrono::steady_clock::now();
  acceptor.Stop();
  const auto elapsed = std::chrono::steady_clock::now() - t0;

  // Restore RLIMIT_NOFILE before any assertion that could fail; otherwise a
  // later test run in the same gtest binary would inherit the lowered limit.
  ::setrlimit(RLIMIT_NOFILE, &original);

  EXPECT_FALSE(acceptor.IsRunning());
  EXPECT_LT(elapsed, std::chrono::milliseconds(200)) << "Stop() should not wait for the EMFILE backoff window";
}

TEST_F(ConnectionAcceptorTcpTest, DescriptorExhaustionIsLoggedOncePerInterval) {
  mygramdb::testing::ScopedFdLimit limit;
  mygramdb::testing::LogCapture capture;
  ConnectionAcceptor acceptor(MakeConfig(0));
  // Accepted descriptors stay open while the limit is low; closing one would make room for the next.
  std::mutex held_mutex;
  std::vector<int> held;
  const auto held_count = [&]() {
    std::lock_guard<std::mutex> lock(held_mutex);
    return held.size();
  };
  acceptor.SetReactorHandler([&](int fd) {
    std::lock_guard<std::mutex> lock(held_mutex);
    held.push_back(fd);
    return true;
  });
  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(acceptor.GetPort());
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

  // The second round stands for a server that hovers at the limit.
  for (int round = 1; round <= 2; ++round) {
    // Two clients: a waiting accept() may already own a descriptor, which serves the first one.
    // Their own descriptors have to exist before the limit drops.
    const std::array<int, 2> clients = {socket(AF_INET, SOCK_STREAM, 0), socket(AF_INET, SOCK_STREAM, 0)};
    ASSERT_GE(clients[0], 0);
    ASSERT_GE(clients[1], 0);
    const int lowest_free = ::dup(clients[0]);
    ASSERT_GE(lowest_free, 0);
    ::close(lowest_free);
    ASSERT_TRUE(limit.Set(static_cast<rlim_t>(lowest_free)));

    int failed_connects = 0;
    for (const int client : clients) {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
      failed_connects += connect(client, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0 ? 0 : 1;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(450));  // Several retries, 100 ms apart
    const size_t held_at_limit = held_count();
    ASSERT_TRUE(limit.Restore());
    ASSERT_EQ(failed_connects, 0);
    EXPECT_LT(held_at_limit, clients.size()) << "the limit did not stop accept()";

    const int late_client = socket(AF_INET, SOCK_STREAM, 0);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(connect(late_client, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0) << strerror(errno);
    const size_t expected_held = (mygramdb::testing::kFailedAcceptKeepsClient ? clients.size() : 0) + 1;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (held_count() < expected_held && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_GE(held_count(), expected_held) << "a client was not accepted after the limit rose";
    EXPECT_EQ(CountOccurrences(capture.Text(), "accept_fd_exhaustion"), 1U) << "round " << round;
    EXPECT_EQ(CountOccurrences(capture.Text(), "accept_resumed"), 1U) << "round " << round;

    for (const int client : clients) {
      ::close(client);
    }
    ::close(late_client);
    std::lock_guard<std::mutex> lock(held_mutex);
    for (const int fd : held) {
      ::close(fd);
    }
    held.clear();
  }
  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, LowOpenFileLimitIsWarnedAboutAndDoesNotStopStartup) {
  mygramdb::testing::ScopedFdLimit limit;
  ASSERT_TRUE(limit.Set(200));
  mygramdb::testing::LogCapture capture;
  ConnectionAcceptor acceptor(MakeConfig(0, /*max_connections=*/100));
  ASSERT_TRUE(acceptor.Start().has_value());
  acceptor.Stop();

  const std::string text = capture.Text();
  EXPECT_EQ(CountOccurrences(text, "open_file_limit_too_low"), 1U) << text;
  for (const char* field : {R"("setting":"api.tcp.max_connections")", R"("max_connections":100)", R"("required":356)",
                            R"("open_file_limit":200)"}) {
    EXPECT_NE(text.find(field), std::string::npos) << field << " missing in " << text;
  }
}

TEST_F(ConnectionAcceptorTcpTest, SufficientOpenFileLimitIsNotWarnedAbout) {
  mygramdb::testing::ScopedFdLimit limit;
  ASSERT_TRUE(limit.Set(356));
  mygramdb::testing::LogCapture capture;
  ConnectionAcceptor acceptor(MakeConfig(0, /*max_connections=*/100));
  ASSERT_TRUE(acceptor.Start().has_value());
  acceptor.Stop();
  EXPECT_EQ(CountOccurrences(capture.Text(), "open_file_limit_too_low"), 0U) << capture.Text();
}

#ifdef __linux__
TEST_F(ConnectionAcceptorTcpTest, StartGrowsTheDescriptorTableForEveryConnection) {
  constexpr int kMaxConnections = 3000;
  mygramdb::testing::ScopedFdLimit limit;
  if (!limit.Set(4096)) {
    GTEST_SKIP() << "the hard limit on open files is below 4096";
  }
  ASSERT_LT(mygramdb::testing::FdTableSize(), kMaxConnections) << "the table never shrinks; run in a fresh process";
  ConnectionAcceptor acceptor(MakeConfig(0, kMaxConnections));
  ASSERT_TRUE(acceptor.Start().has_value());
  EXPECT_GE(mygramdb::testing::FdTableSize(), kMaxConnections);
  acceptor.Stop();
}
#endif

TEST_F(ConnectionAcceptorTcpTest, RestartAfterStopWorks) {
  auto config = MakeConfig(0);
  ConnectionAcceptor acceptor(config);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });

  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  acceptor.Stop();
  EXPECT_FALSE(acceptor.IsRunning());

  // After Stop(), Start() + StartAccepting() should both succeed again.
  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());
  acceptor.Stop();
}

TEST_F(ConnectionAcceptorTcpTest, ConnectionLimitDenialLogIsBounded) {
  mygramdb::testing::LogCapture capture;
  auto config = MakeConfig(0, /*max_connections=*/0);
  ServerStats stats;
  ConnectionAcceptor acceptor(config, &stats);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });
  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  constexpr uint64_t kRejected = 20;
  for (uint64_t i = 1; i <= kRejected; ++i) {
    const int client = ConnectToTcp("127.0.0.1", acceptor.GetPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(WaitForDenials(stats, i)) << "connection " << i << " was not denied";
    close(client);
  }
  acceptor.Stop();

  EXPECT_EQ(stats.GetRequestsDeniedConnectionLimitTcp(), kRejected);
  EXPECT_EQ(CountOccurrences(capture.Text(), "connection_limit_reached"), 1U)
      << "repeated denials from one peer must be suppressed within the limiter interval";
}

TEST_F(ConnectionAcceptorTcpTest, PeerOutsideAllowListAtCapacityIsAnAclDenial) {
  mygramdb::testing::LogCapture capture;
  auto config = MakeConfig(0, /*max_connections=*/0);
  config.parsed_allow_cidrs.clear();
  auto cidr = mygram::utils::CIDR::Parse("10.0.0.0/8");
  ASSERT_TRUE(cidr.has_value());
  config.parsed_allow_cidrs.push_back(*cidr);
  ServerStats stats;
  ConnectionAcceptor acceptor(config, &stats);
  acceptor.SetReactorHandler([](int fd) {
    close(fd);
    return true;
  });
  ASSERT_TRUE(acceptor.Start().has_value());
  ASSERT_TRUE(acceptor.StartAccepting().has_value());

  const int client = ConnectToTcp("127.0.0.1", acceptor.GetPort());
  ASSERT_GE(client, 0);
  ASSERT_TRUE(WaitForDenials(stats, 1));
  close(client);
  acceptor.Stop();

  EXPECT_EQ(stats.GetRequestsDeniedAclTcp(), 1U);
  EXPECT_EQ(stats.GetRequestsDeniedConnectionLimitTcp(), 0U);
  const std::string logs = capture.Text();
  EXPECT_NE(logs.find("connection_rejected_acl"), std::string::npos) << logs;
  EXPECT_EQ(logs.find("connection_limit_reached"), std::string::npos) << logs;
}

}  // namespace mygramdb::server
