/**
 * @file http_server_test.cpp
 * @brief Tests for HttpServer startup and bind-failure handling
 */

#include "server/http_server.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <httplib.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <future>
#include <map>
#include <nlohmann/json.hpp>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "server/socket_utils.h"
#include "server/tcp_server.h"  // For TableContext definition
#include "storage/document_store.h"
#include "support/deterministic_gate.h"
#include "support/log_capture.h"
#include "support/network_test_utils.h"

namespace mygramdb {
namespace server {

namespace {

/// The descriptor of this process that listens on @p port, or -1.
int FindListeningDescriptor(int port) {
  constexpr int kMaxScannedDescriptor = 1024;
  for (int fd = 0; fd < kMaxScannedDescriptor; ++fd) {
    sockaddr_in addr{};
    socklen_t addr_len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &addr_len) != 0 || addr.sin_family != AF_INET ||
        ntohs(addr.sin_port) != port) {
      continue;
    }
    // A connection accepted on the port has a peer. SO_ACCEPTCONN cannot be read on macOS.
    addr_len = sizeof(addr);
    if (::getpeername(fd, reinterpret_cast<sockaddr*>(&addr), &addr_len) != 0) {
      return fd;
    }
  }
  return -1;
}

/// The descriptor of this process that a client on @p client_port is connected to, or -1.
int FindAcceptedDescriptor(int client_port) {
  constexpr int kMaxScannedDescriptor = 1024;
  for (int fd = 0; fd < kMaxScannedDescriptor; ++fd) {
    sockaddr_in addr{};
    socklen_t addr_len = sizeof(addr);
    if (::getpeername(fd, reinterpret_cast<sockaddr*>(&addr), &addr_len) == 0 && addr.sin_family == AF_INET &&
        ntohs(addr.sin_port) == client_port) {
      return fd;
    }
  }
  return -1;
}

/// Make every later accept() on @p listener fail with an error that no retry can clear.
bool BreakListener(int listener, int port) {
  const int other = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
  if (other < 0) {
    return false;
  }
  const bool replaced = ::dup2(other, listener) == listener;
  ::close(other);
  // On Linux an accept() already waiting keeps the old listener until a client arrives.
  const int client = ::socket(AF_INET, SOCK_STREAM, 0);
  if (client < 0) {
    return false;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(port));
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  (void)::connect(client, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr));
  ::close(client);
  return replaced;
}

/// A client that sends a request body one byte at a time.
class SlowBodyClient {
 public:
  explicit SlowBodyClient(int port) : fd_(::socket(AF_INET, SOCK_STREAM, 0)) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    connected_ = ::connect(fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0;
  }
  ~SlowBodyClient() { ::close(fd_); }
  SlowBodyClient(const SlowBodyClient&) = delete;
  SlowBodyClient& operator=(const SlowBodyClient&) = delete;

  bool Connected() const { return connected_; }

  bool Send(std::string_view data) const {
#ifdef MSG_NOSIGNAL
    constexpr int kFlags = MSG_NOSIGNAL;
#else
    constexpr int kFlags = 0;
#endif
    return ::send(fd_, data.data(), data.size(), kFlags) == static_cast<ssize_t>(data.size());
  }

  bool SendHeaders(size_t content_length) const {
    return Send(
        "POST /tables/test/count HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: " +
        std::to_string(content_length) + "\r\n\r\n");
  }

  /// Send @p body a byte every @p gap until the server answers. Returns the bytes sent.
  size_t Drip(std::string_view body, std::chrono::milliseconds gap) const {
    for (size_t sent = 0; sent < body.size(); ++sent) {
      if (Answered(gap) || !Send(body.substr(sent, 1))) {
        return sent;
      }
    }
    return body.size();
  }

  bool Answered(std::chrono::milliseconds wait) const {
    pollfd poll_fd{fd_, POLLIN, 0};
    return ::poll(&poll_fd, 1, static_cast<int>(wait.count())) > 0;
  }

  std::string Receive() const {
    char buffer[1024];
    const ssize_t received = Answered(std::chrono::seconds(5)) ? ::recv(fd_, buffer, sizeof(buffer), 0) : 0;
    return received > 0 ? std::string(buffer, static_cast<size_t>(received)) : std::string();
  }

 private:
  int fd_;
  bool connected_ = false;
};

// 200 bytes at this gap take 2 s, and no single gap comes near the read timeout.
constexpr size_t kSlowBodyBytes = 200;
constexpr std::chrono::milliseconds kSlowBodyGap{10};

}  // namespace

class HttpServerStartupTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create minimal table context
    auto index = std::make_unique<index::Index>(1);
    auto doc_store = std::make_unique<storage::DocumentStore>();
    auto doc_id = doc_store->AddDocument("doc_1", {});
    index->AddDocument(*doc_id, "test document");

    table_context_.name = "test";
    table_context_.config.ngram_size = 1;
    table_context_.index = std::move(index);
    table_context_.doc_store = std::move(doc_store);
    table_contexts_["test"] = &table_context_;

    config_ = std::make_unique<config::Config>();
  }

  HttpServerConfig MakeConfig(int port = 0) {
    HttpServerConfig cfg;
    cfg.bind = "127.0.0.1";
    cfg.port = port == 0 ? testing::FindAvailableLoopbackPort() : port;
    cfg.allow_cidrs = {"127.0.0.1/32"};
    return cfg;
  }

  TableContext table_context_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
};

/**
 * @brief Verify that starting on a valid port succeeds without sleep-based polling
 */
TEST_F(HttpServerStartupTest, StartOnValidPortSucceeds) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());

  auto result = server.Start();
  ASSERT_TRUE(result.has_value()) << "Start() should succeed on an available port";
  EXPECT_TRUE(server.IsRunning());

  // Verify the server actually accepts connections
  httplib::Client client("127.0.0.1", cfg.port);
  auto res = client.Get("/health");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  server.Stop();
  EXPECT_FALSE(server.IsRunning());
}

TEST_F(HttpServerStartupTest, MissingConfigurationUsesTheSharedDependencyError) {
  const auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, nullptr);
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);
  const auto response = client.Get("/config");
  ASSERT_TRUE(response);
  EXPECT_EQ(response->status, 503) << response->body;
  const auto body = nlohmann::json::parse(response->body);
  EXPECT_EQ(body["error"], "Server configuration is not available");
  EXPECT_EQ(body["error_code"], 6026);

  server.Stop();
}

/**
 * @brief Verify that starting on a port already in use returns an error (no crash or hang)
 *
 * Uses a raw socket bound to port 0 (OS-assigned ephemeral port) with
 * SO_REUSEADDR disabled to exclusively occupy a known-free port, then
 * attempts to start HttpServer on the same port. Letting the OS pick the
 * port avoids collisions with other concurrent tests in parallel ctest runs.
 */
TEST_F(HttpServerStartupTest, StartOnOccupiedPortReturnsError) {
  // Occupy a port with a raw socket (without SO_REUSEADDR)
  int sock_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(sock_fd, 0) << "Failed to create socket";

  // Explicitly disable SO_REUSEADDR so httplib cannot share the port
  int opt_off = 0;
  ::setsockopt(sock_fd, SOL_SOCKET, SO_REUSEADDR, &opt_off, sizeof(opt_off));
#ifdef SO_REUSEPORT
  ::setsockopt(sock_fd, SOL_SOCKET, SO_REUSEPORT, &opt_off, sizeof(opt_off));
#endif

  struct sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(0);  // Let the OS pick a free port to avoid collisions

  int bind_result = ::bind(sock_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
  ASSERT_EQ(bind_result, 0) << "Failed to bind raw socket to ephemeral port";
  ASSERT_EQ(::listen(sock_fd, 1), 0) << "Failed to listen on raw socket";

  // Read back the OS-assigned port number
  struct sockaddr_in actual_addr {};
  socklen_t addr_len = sizeof(actual_addr);
  ASSERT_EQ(::getsockname(sock_fd, reinterpret_cast<struct sockaddr*>(&actual_addr), &addr_len), 0)
      << "Failed to read back bound port";
  uint16_t occupied_port = ntohs(actual_addr.sin_port);
  ASSERT_GT(occupied_port, 0) << "OS did not assign a port";

  // Now attempt to start HttpServer on the same port
  auto cfg = MakeConfig(occupied_port);
  HttpServer server(cfg, table_contexts_, config_.get());
  auto result = server.Start();

  // Should fail with an error, not crash or hang
  ASSERT_FALSE(result.has_value()) << "Server should fail to bind to occupied port " << occupied_port;
  EXPECT_FALSE(server.IsRunning());

  // Verify error message mentions the bind failure
  const auto& error = result.error();
  EXPECT_EQ(error.code(), mygram::utils::ErrorCode::kNetworkBindFailed);
  EXPECT_NE(error.to_string().find("Bind failed (6000)"), std::string::npos) << error.to_string();
  EXPECT_TRUE(error.message().find("Failed to bind") != std::string::npos)
      << "Error should mention bind failure, got: " << error.message();

  ::close(sock_fd);
}

/**
 * @brief Bind-failure path returns within milliseconds and leaves the server
 *        in a fresh state ready for reuse.
 *
 * bind_to_port runs synchronously on the calling thread, so the failure path
 * returns with no thread to join.
 *
 * The assertion is on wall-clock time: a synchronous bind to an occupied
 * port returns in microseconds; a join deadlock would block the destructor
 * for tens of seconds.
 */
TEST_F(HttpServerStartupTest, BindFailureReturnsPromptly) {
  // Occupy a port so the second Start() has to fail bind.
  int sock_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(sock_fd, 0);
  int opt_off = 0;
  ::setsockopt(sock_fd, SOL_SOCKET, SO_REUSEADDR, &opt_off, sizeof(opt_off));
#ifdef SO_REUSEPORT
  ::setsockopt(sock_fd, SOL_SOCKET, SO_REUSEPORT, &opt_off, sizeof(opt_off));
#endif
  struct sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(::bind(sock_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(::listen(sock_fd, 1), 0);

  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(::getsockname(sock_fd, reinterpret_cast<struct sockaddr*>(&addr), &addr_len), 0);
  const uint16_t occupied_port = ntohs(addr.sin_port);
  ASSERT_GT(occupied_port, 0);
  auto cfg = MakeConfig(occupied_port);

  // Start() runs on a second thread, where the growth would wait for the kernel.
  socket_utils::GrowDescriptorTable(cfg.max_connections);

  // Wrap Start() in a future so we can assert on completion time without
  // letting a deadlock hang the test process.
  auto start_done = std::async(std::launch::async, [&]() {
    HttpServer server(cfg, table_contexts_, config_.get());
    auto result = server.Start();
    return result.has_value();
  });

  // Synchronous bind should return well under a second on any reasonable
  // platform; a stall manifests as a wait_for hit.
  auto status = start_done.wait_for(std::chrono::seconds(2));
  ASSERT_EQ(status, std::future_status::ready) << "Start() did not return promptly on bind failure";
  EXPECT_FALSE(start_done.get()) << "Start() unexpectedly succeeded on occupied port";

  ::close(sock_fd);
}

/**
 * @brief Verify that double-start returns an appropriate error
 */
TEST_F(HttpServerStartupTest, DoubleStartReturnsError) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());

  auto result1 = server.Start();
  ASSERT_TRUE(result1.has_value());

  auto result2 = server.Start();
  ASSERT_FALSE(result2.has_value()) << "Double-start should return an error";

  server.Stop();
}

TEST_F(HttpServerStartupTest, StopJoinsThreadEvenIfRunningFlagWasClearedInternally) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());

  auto result = server.Start();
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(server.IsRunning());

  server.ForceRunningFalseForTesting();
  server.Stop();

  EXPECT_FALSE(server.IsRunning());
}

TEST_F(HttpServerStartupTest, StopDuringStartingWaitsAndLeavesNoListener) {
  // Start() runs on a second thread, where the growth would wait for the kernel.
  socket_utils::GrowDescriptorTable(HttpServerConfig{}.max_connections);
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());

  constexpr int kRaceRepetitions = 100;
  for (int repetition = 0; repetition < kRaceRepetitions; ++repetition) {
    mygramdb::testing::DeterministicGate start_gate;
    server.SetAfterStartingHookForTesting([&]() { start_gate.ArriveAndWait(); });

    auto start_future = std::async(std::launch::async, [&]() { return server.Start(); });
    ASSERT_TRUE(start_gate.WaitUntilArrived(std::chrono::seconds(2))) << repetition;

    auto stop_future = std::async(std::launch::async, [&]() { server.Stop(); });
    EXPECT_EQ(stop_future.wait_for(std::chrono::milliseconds(1)), std::future_status::timeout) << repetition;

    start_gate.Release();
    ASSERT_TRUE(start_future.get().has_value()) << repetition;
    ASSERT_EQ(stop_future.wait_for(std::chrono::seconds(2)), std::future_status::ready) << repetition;
    stop_future.get();
    EXPECT_FALSE(server.IsRunning()) << repetition;
  }

  // A leaked listener would make this immediate restart fail to bind.
  server.SetAfterStartingHookForTesting({});
  ASSERT_TRUE(server.Start().has_value());
  server.Stop();
}

TEST_F(HttpServerStartupTest, AbnormalListenerExitIsReapedBeforeRestart) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  server.ForceListenerExitForTesting();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (server.IsRunning() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  ASSERT_FALSE(server.IsRunning());

  // Start must join the exited thread instead of overwriting it.
  ASSERT_TRUE(server.Start().has_value());
  EXPECT_TRUE(server.IsRunning());
  server.Stop();
}

TEST_F(HttpServerStartupTest, ListenerFailureIsLoggedAndTheServerCanRestart) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());
  const int listener = FindListeningDescriptor(cfg.port);
  ASSERT_GE(listener, 0);

  {
    mygramdb::testing::LogCapture capture;
    ASSERT_TRUE(BreakListener(listener, cfg.port));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (server.IsRunning() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_FALSE(server.IsRunning());
    const std::string text = capture.Text();
    EXPECT_NE(text.find("http_server_listener_exited"), std::string::npos) << text;
    EXPECT_NE(text.find(std::to_string(cfg.port)), std::string::npos) << text;
  }

  ASSERT_TRUE(server.Start().has_value());
  EXPECT_TRUE(server.IsRunning());

  mygramdb::testing::LogCapture capture;
  server.Stop();
  EXPECT_EQ(capture.Text().find("http_server_listener_exited"), std::string::npos)
      << "a requested stop is not a listener failure";
}

TEST_F(HttpServerStartupTest, ConcurrentStopsJoinExactlyOnce) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  std::vector<std::future<void>> stops;
  for (int i = 0; i < 8; ++i) {
    stops.push_back(std::async(std::launch::async, [&]() { server.Stop(); }));
  }
  for (auto& stop : stops) {
    ASSERT_EQ(stop.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    stop.get();
  }
  EXPECT_FALSE(server.IsRunning());
  ASSERT_TRUE(server.Start().has_value());
  server.Stop();
}

/**
 * @brief Concurrent Start() calls must serialize through a single CAS, with
 *        at most one success.
 *
 * Start() gates on compare_exchange_strong, so two threads cannot both pass
 * the gate and race the spawning of the server thread. This test
 * spawns N threads that all call Start() at the same time and asserts that
 * exactly one succeeds while the rest receive the "already running" error.
 */
TEST_F(HttpServerStartupTest, ConcurrentStartCallsNoRace) {
  // Start() runs on a second thread, where the growth would wait for the kernel.
  socket_utils::GrowDescriptorTable(HttpServerConfig{}.max_connections);
  constexpr int kThreadCount = 8;

  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());

  // Synchronize all worker threads on a barrier so they collide on the CAS
  // as tightly as possible.
  std::atomic<int> ready_count{0};
  std::atomic<bool> go{false};
  std::vector<std::future<bool>> futures;
  futures.reserve(kThreadCount);

  for (int i = 0; i < kThreadCount; ++i) {
    futures.push_back(std::async(std::launch::async, [&server, &ready_count, &go]() {
      ready_count.fetch_add(1, std::memory_order_release);
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      auto r = server.Start();
      return r.has_value();
    }));
  }

  // Wait for all threads to be parked at the barrier, then release them.
  while (ready_count.load(std::memory_order_acquire) < kThreadCount) {
    std::this_thread::yield();
  }
  go.store(true, std::memory_order_release);

  int success_count = 0;
  int already_running_count = 0;
  for (auto& f : futures) {
    if (f.get()) {
      ++success_count;
    } else {
      ++already_running_count;
    }
  }

  EXPECT_EQ(success_count, 1) << "Exactly one Start() should win the CAS";
  EXPECT_EQ(already_running_count, kThreadCount - 1) << "All other Start() calls should report already-running";
  EXPECT_TRUE(server.IsRunning());

  // Sanity: server is actually responsive after the race resolves.
  httplib::Client client("127.0.0.1", cfg.port);
  auto res = client.Get("/health");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  server.Stop();
  EXPECT_FALSE(server.IsRunning());
}

/// As on the TCP surface: the end of a large reply must not wait for the client's delayed ACK.
TEST_F(HttpServerStartupTest, AcceptedSocketsHaveTcpNoDelay) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);
  client.set_keep_alive(true);
  ASSERT_TRUE(client.Get("/health/live"));

  sockaddr_in local{};
  socklen_t local_len = sizeof(local);
  ASSERT_EQ(::getsockname(client.socket(), reinterpret_cast<sockaddr*>(&local), &local_len), 0);
  const int accepted = FindAcceptedDescriptor(ntohs(local.sin_port));
  ASSERT_GE(accepted, 0) << "the kept-alive connection has no server side in this process";

  int no_delay = 0;
  socklen_t option_len = sizeof(no_delay);
  ASSERT_EQ(::getsockopt(accepted, IPPROTO_TCP, TCP_NODELAY, &no_delay, &option_len), 0);
  EXPECT_NE(no_delay, 0);

  server.Stop();
}

/**
 * @brief HttpServer caps request body size with `set_payload_max_length`.
 *
 * Configuring `max_body_bytes = 1024` and POSTing a 2 KiB body must elicit
 * a 4xx response from cpp-httplib, NOT crash and NOT route into the search
 * handler. cpp-httplib returns 413 Payload Too Large for this case.
 */
TEST_F(HttpServerStartupTest, RejectsBodyExceedingMaxSize) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  cfg.max_body_bytes = 1024;  // 1 KiB cap

  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);

  // Build a 2 KiB JSON-shaped body. The actual content does not need to be
  // valid JSON because the server should reject it before parsing.
  std::string padding(2048, 'x');
  std::string body = R"({"q":")" + padding + R"("})";
  ASSERT_GT(body.size(), cfg.max_body_bytes);

  auto res = client.Post("/tables/test/search", body, "application/json");
  ASSERT_TRUE(res) << "POST failed at the network layer";
  EXPECT_EQ(res->status, 413) << "Expected 413 Payload Too Large for body > max_body_bytes";

  server.Stop();
}

/**
 * @brief GET /{table}/:primary_key resolves the table exactly as SEARCH/COUNT do.
 *
 * No character set is imposed on the table name, so `te$st` is an ordinary
 * unknown table: ResolveHttpTableContext is shared, so GET answers 404 for it
 * just like SEARCH.
 */
TEST_F(HttpServerStartupTest, HandleGetReportsUnknownTableWithPunctuation) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);

  auto res = client.Get("/tables/te$st/42");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404) << "Unknown table should produce 404, got " << res->status;

  server.Stop();
}

/**
 * @brief Bodies at or below the cap are still accepted.
 *
 * Companion to RejectsBodyExceedingMaxSize: confirms the cap doesn't break
 * normal traffic. A small valid body should be processed normally (the
 * search itself may yield 0 or N results depending on the test fixture, but
 * the response status must NOT be 413).
 */
TEST_F(HttpServerStartupTest, AcceptsBodyWithinMaxSize) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  cfg.max_body_bytes = 1024;

  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);
  std::string body = R"({"q":"test"})";
  ASSERT_LE(body.size(), cfg.max_body_bytes);

  auto res = client.Post("/tables/test/search", body, "application/json");
  ASSERT_TRUE(res);
  EXPECT_NE(res->status, 413) << "Body within cap should not be rejected as too large";

  server.Stop();
}

/**
 * @brief HttpServerConfig::FromConfig must propagate the
 *        api.http.read_timeout_sec / write_timeout_sec values from the
 *        parsed Config struct into the HttpServerConfig used by HttpServer.
 *
 * This test verifies the wiring all the way from Config
 * to HttpServerConfig (HttpServer itself applies the values to httplib via
 * set_read_timeout / set_write_timeout, which is unit-tested at httplib's
 * own layer).
 */
TEST_F(HttpServerStartupTest, FromConfigPropagatesHttpTimeouts) {
  config::Config cfg;
  cfg.api.http.read_timeout_sec = 17;
  cfg.api.http.write_timeout_sec = 23;

  HttpServerConfig hc = HttpServerConfig::FromConfig(cfg);
  EXPECT_EQ(hc.read_timeout_sec, 17);
  EXPECT_EQ(hc.write_timeout_sec, 23);
}

/**
 * @brief Companion to FromConfigPropagatesHttpTimeouts: 0 / negative values
 *        are treated as "not configured" so an operator opting out by
 *        omitting the key keeps the struct default instead of disabling
 *        timeouts entirely.
 */
TEST_F(HttpServerStartupTest, FromConfigIgnoresNonPositiveTimeouts) {
  config::Config cfg;
  cfg.api.http.read_timeout_sec = 0;
  cfg.api.http.write_timeout_sec = -1;

  HttpServerConfig hc = HttpServerConfig::FromConfig(cfg);
  EXPECT_EQ(hc.read_timeout_sec, config::defaults::kHttpTimeoutSec);
  EXPECT_EQ(hc.write_timeout_sec, config::defaults::kHttpTimeoutSec);
}

/**
 * @brief `api.http.max_body_bytes: 0` reaches HttpServer as the no-limit
 *        sentinel rather than being read as an unset key.
 *
 * The configuration layer already substitutes the 16 MiB default for an absent
 * key, so a 0 arriving at FromConfig is always deliberate.
 */
TEST_F(HttpServerStartupTest, FromConfigPropagatesUnlimitedBodySentinel) {
  config::Config cfg;
  cfg.api.http.max_body_bytes = 0;
  EXPECT_EQ(HttpServerConfig::FromConfig(cfg).max_body_bytes, 0U);

  cfg.api.http.max_body_bytes = 4096;
  EXPECT_EQ(HttpServerConfig::FromConfig(cfg).max_body_bytes, 4096U);

  config::Config defaults;
  EXPECT_EQ(HttpServerConfig::FromConfig(defaults).max_body_bytes, defaults::kHttpDefaultMaxBodyBytes);
}

/**
 * @brief With the no-limit sentinel configured, a body past the 16 MiB default
 *        is not rejected with 413.
 */
TEST_F(HttpServerStartupTest, UnlimitedBodySentinelAcceptsOversizedPayload) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  cfg.max_body_bytes = 0;

  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);
  client.set_read_timeout(30, 0);
  client.set_write_timeout(30, 0);

  // Padded with spaces, which parse fast enough for the time limit above under a sanitizer.
  const std::string body = R"({"q":"x"})" + std::string(defaults::kHttpDefaultMaxBodyBytes, ' ');
  auto res = client.Post("/tables/test/search", body, "application/json");
  ASSERT_TRUE(res) << "POST failed at the network layer";
  EXPECT_EQ(res->status, 200) << res->body;

  server.Stop();
}

TEST_F(HttpServerStartupTest, SlowBodyIsEndedAtItsTotalLimit) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  server.SetBodyReadLimitForTesting(std::chrono::milliseconds(100));
  ASSERT_TRUE(server.Start().has_value());

  const SlowBodyClient client(cfg.port);
  ASSERT_TRUE(client.Connected());
  ASSERT_TRUE(client.SendHeaders(kSlowBodyBytes));
  EXPECT_LT(client.Drip(std::string(kSlowBodyBytes, ' '), kSlowBodyGap), kSlowBodyBytes);
  const std::string response = client.Receive();
  EXPECT_EQ(response.rfind("HTTP/1.1 400", 0), 0U) << response;
  EXPECT_NE(response.find("Connection: close"), std::string::npos) << response;

  server.Stop();
}

TEST_F(HttpServerStartupTest, StopDoesNotWaitForASlowBody) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  const SlowBodyClient client(cfg.port);
  ASSERT_TRUE(client.Connected());
  ASSERT_TRUE(client.SendHeaders(kSlowBodyBytes));
  // The first bytes put the worker into the body before the stop.
  ASSERT_EQ(client.Drip("     ", kSlowBodyGap), 5U);
  auto sent = std::async(std::launch::async,
                         [&client]() { return client.Drip(std::string(kSlowBodyBytes - 5, ' '), kSlowBodyGap); });
  server.Stop();
  EXPECT_LT(sent.get(), kSlowBodyBytes - 5);
}

TEST_F(HttpServerStartupTest, BodyInPiecesWithinItsTotalLimitIsServed) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  server.SetBodyReadLimitForTesting(std::chrono::seconds(5));
  ASSERT_TRUE(server.Start().has_value());

  constexpr std::string_view kBody = R"({"q":"test"})";
  const SlowBodyClient plain(cfg.port);
  ASSERT_TRUE(plain.Connected());
  ASSERT_TRUE(plain.SendHeaders(kBody.size()));
  ASSERT_EQ(plain.Drip(kBody, kSlowBodyGap), kBody.size());
  const std::string response = plain.Receive();
  EXPECT_EQ(response.rfind("HTTP/1.1 200", 0), 0U) << response;

  const SlowBodyClient chunked(cfg.port);
  ASSERT_TRUE(chunked.Connected());
  ASSERT_TRUE(
      chunked.Send("POST /tables/test/count HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
                   "Transfer-Encoding: chunked\r\n\r\n"));
  constexpr std::string_view kChunks = "5\r\n{\"q\":\r\n7\r\n\"test\"}\r\n0\r\n\r\n";
  ASSERT_EQ(chunked.Drip(kChunks, kSlowBodyGap), kChunks.size());
  const std::string chunked_response = chunked.Receive();
  EXPECT_EQ(chunked_response.rfind("HTTP/1.1 200", 0), 0U) << chunked_response;

  server.Stop();
}

TEST_F(HttpServerStartupTest, FormBodiesGetTheContentTypeError) {
  auto cfg = MakeConfig();
  ASSERT_GT(cfg.port, 0);
  HttpServer server(cfg, table_contexts_, config_.get());
  ASSERT_TRUE(server.Start().has_value());

  httplib::Client client("127.0.0.1", cfg.port);
  const std::string multipart = "--edge\r\nContent-Disposition: form-data; name=\"q\"\r\n\r\ntest\r\n--edge--\r\n";
  const std::vector<std::pair<std::string, std::string>> forms = {
      {"multipart/form-data; boundary=edge", multipart},
      {"application/x-www-form-urlencoded", "q=test"},
      {"application/x-www-form-urlencoded", "q=" + std::string(10000, 'x')},
  };
  for (const auto& [content_type, body] : forms) {
    SCOPED_TRACE(content_type + " " + std::to_string(body.size()));
    const auto response = client.Post("/tables/test/count", body, content_type);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 415);
    const auto reply = nlohmann::json::parse(response->body, nullptr, /*allow_exceptions=*/false);
    ASSERT_TRUE(reply.is_object()) << response->body;
    EXPECT_EQ(reply.value("error_code", 0), static_cast<int>(mygram::utils::ErrorCode::kNetworkInvalidRequest));
  }

  server.Stop();
}

/**
 * @brief The status of every error code, including codes no enumerator uses yet
 */
TEST(HttpStatusMappingTest, EveryErrorCodeHasItsDocumentedStatus) {
  using mygram::utils::ErrorCode;
  const std::map<ErrorCode, int> documented = {
      {ErrorCode::kInvalidArgument, 400},    {ErrorCode::kNotImplemented, 400},
      {ErrorCode::kInternalError, 500},      {ErrorCode::kPermissionDenied, 403},
      {ErrorCode::kNotFound, 404},           {ErrorCode::kIndexDocumentNotFound, 404},
      {ErrorCode::kTableNotFound, 404},      {ErrorCode::kServerInitMissingDependency, 503},
      {ErrorCode::kServerShuttingDown, 503}, {ErrorCode::kServerLoading, 503},
      {ErrorCode::kServerNotReady, 503},     {ErrorCode::kServerBusy, 503},
  };
  constexpr int kLastCode = 8999;
  for (int number = 1; number <= kLastCode; ++number) {
    const auto code = static_cast<ErrorCode>(number);
    int expected = 500;
    if (const auto entry = documented.find(code); entry != documented.end()) {
      expected = entry->second;
    } else if (number >= 3000 && number <= 4999) {
      expected = 400;
    }

    httplib::Response response;
    HttpServer::SendErrorForTesting(response, mygram::utils::MakeError(code, "message"));
    ASSERT_EQ(response.status, expected) << "error code " << number;
    ASSERT_EQ(nlohmann::json::parse(response.body).at("error_code"), number);
  }
}

}  // namespace server
}  // namespace mygramdb
