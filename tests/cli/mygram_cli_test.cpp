/**
 * @file mygram_cli_test.cpp
 * @brief Tests for mygram-cli helpers, response parsing, and configuration.
 *
 * The CLI source is monolithic (single file with an anonymous namespace and
 * main()). To exercise the internal helpers we include the source file
 * directly with main() renamed to avoid linker conflicts. Formatting and
 * exit-status helpers are exercised through MygramClient's public API.
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

// Rename main() to avoid clashing with gtest's main.
#define main cli_main
#include "cli/mygram-cli.cpp"  // NOLINT(bugprone-suspicious-include)
#undef main

using mygram::utils::ToUpper;

#include "support/network_test_utils.h"
#include "support/socket_wait.h"

namespace {

// The mock servers below send a canned response to the CLI-under-test on a
// fresh accept()ed connection. cli_main() (renamed main(), where mygram-cli
// ignores SIGPIPE process-wide) is never invoked by these tests, so an
// unguarded send() to a client that has already closed or errored out would
// raise SIGPIPE and kill this whole test binary rather than just failing
// the one assertion.
#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

constexpr std::string_view kNeedsOperatorReasonLine = "readiness_reason: Initial load failed and needs operator action";

struct LoopbackListener {
  int fd = -1;
  uint16_t port = 0;
};

/// Listen on an ephemeral loopback port; fd is -1 on failure.
LoopbackListener OpenLoopbackListener(int backlog) {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return {};
  }
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t address_size = sizeof(address);
  if (bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 || listen(fd, backlog) != 0 ||
      getsockname(fd, reinterpret_cast<sockaddr*>(&address), &address_size) != 0) {
    close(fd);
    return {};
  }
  return {fd, ntohs(address.sin_port)};
}

/// Keep a send() to a peer that already closed from raising SIGPIPE where MSG_NOSIGNAL is missing.
void SuppressSigpipe([[maybe_unused]] int fd) {
#ifdef SO_NOSIGPIPE
  int nosigpipe = 1;
  (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &nosigpipe, sizeof(nosigpipe));
#endif
}

/**
 * @brief RAII helper to capture stdout into a string.
 */
class StdoutCapture {
 public:
  StdoutCapture() { old_buf_ = std::cout.rdbuf(capture_.rdbuf()); }
  ~StdoutCapture() { std::cout.rdbuf(old_buf_); }

  StdoutCapture(const StdoutCapture&) = delete;
  StdoutCapture& operator=(const StdoutCapture&) = delete;
  StdoutCapture(StdoutCapture&&) = delete;
  StdoutCapture& operator=(StdoutCapture&&) = delete;

  [[nodiscard]] std::string GetOutput() const { return capture_.str(); }

 private:
  std::ostringstream capture_;
  std::streambuf* old_buf_{nullptr};
};

class StderrCapture {
 public:
  StderrCapture() { old_buf_ = std::cerr.rdbuf(capture_.rdbuf()); }
  ~StderrCapture() { std::cerr.rdbuf(old_buf_); }

  StderrCapture(const StderrCapture&) = delete;
  StderrCapture& operator=(const StderrCapture&) = delete;
  StderrCapture(StderrCapture&&) = delete;
  StderrCapture& operator=(StderrCapture&&) = delete;

  [[nodiscard]] std::string GetOutput() const { return capture_.str(); }

 private:
  std::ostringstream capture_;
  std::streambuf* old_buf_{nullptr};
};

class StdinRedirect {
 public:
  explicit StdinRedirect(std::string input) : input_(std::move(input)) { old_buf_ = std::cin.rdbuf(input_.rdbuf()); }
  ~StdinRedirect() { std::cin.rdbuf(old_buf_); }

  StdinRedirect(const StdinRedirect&) = delete;
  StdinRedirect& operator=(const StdinRedirect&) = delete;
  StdinRedirect(StdinRedirect&&) = delete;
  StdinRedirect& operator=(StdinRedirect&&) = delete;

 private:
  std::istringstream input_;
  std::streambuf* old_buf_{nullptr};
};

// =============================================================================
// Config defaults
// =============================================================================

class CliConfigTest : public ::testing::Test {};

TEST_F(CliConfigTest, DefaultValues) {
  Config config;
  EXPECT_EQ(config.host, "127.0.0.1");
  EXPECT_EQ(config.port, 11016);
  EXPECT_TRUE(config.interactive);
  EXPECT_FALSE(config.wait_ready);
  EXPECT_EQ(config.retry_count, 0);
  EXPECT_EQ(config.retry_interval, 3);
  EXPECT_FALSE(config.retry_count_explicit);
  EXPECT_EQ(config.timeout_ms, kInteractiveTimeoutMs);
  EXPECT_EQ(config.connect_timeout_ms, kInteractiveTimeoutMs);
  EXPECT_EQ(config.dump_save_timeout_ms, kLongOperationTimeoutMs);
  EXPECT_EQ(config.dump_load_timeout_ms, kLongOperationTimeoutMs);
  EXPECT_EQ(config.dump_verify_timeout_ms, kLongOperationTimeoutMs);
  EXPECT_EQ(config.optimize_timeout_ms, kLongOperationTimeoutMs);
  EXPECT_TRUE(config.socket_path.empty());
}

TEST_F(CliConfigTest, InteractiveBannerAndPromptUseStderr) {
  Config config;
  MygramClient client(config);
  StdinRedirect input("exit\n");
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;

  EXPECT_EQ(client.RunInteractive(), 0);

  EXPECT_TRUE(stdout_capture.GetOutput().empty());
  const std::string diagnostics = stderr_capture.GetOutput();
  EXPECT_NE(diagnostics.find("mygram-cli 127.0.0.1:11016"), std::string::npos);
  EXPECT_NE(diagnostics.find("127.0.0.1:11016>"), std::string::npos);
  EXPECT_NE(diagnostics.find("Bye!"), std::string::npos);
}

// =============================================================================
// Constants
// =============================================================================

class CliConstantsTest : public ::testing::Test {};

TEST_F(CliConstantsTest, PrefixLengthsMatchProtocol) {
  // Sanity: each prefix offset corresponds to the documented response prefix.
  EXPECT_EQ(kErrorPrefixLength, std::string("ERROR ").length());
  EXPECT_EQ(kOkSavedPrefixLength, std::string("OK SAVED ").length());
  EXPECT_EQ(kOkLoadedPrefixLength, std::string("OK LOADED ").length());
}

TEST_F(CliConstantsTest, WaitReadyRetryableResponses) {
  struct TestCase {
    const char* response;
    bool expected;
  };
  constexpr std::array<TestCase, 13> cases = {{
      {"ERROR 6028 Server is loading, please try again later", true},
      {"ERROR 6029 Replication is not running", true},
      {"ERROR 4000 Server is loading", false},
      {"ERROR 7005 Server-defined error must not look like a local timeout", false},
      {"ERROR Server is loading, please try again later", true},
      {"(error) status not_ready", true},
      {"ERROR Replication is not running", true},
      {"(error) SERVER_DISCONNECTED: Server closed", true},
      {"(error) SERVER_TIMEOUT: Server did not respond", true},
      {"OK INFO\r\nstatus: ready\r\nEND", false},
      {"OK RESULTS 1 SERVER_DISCONNECTED SERVER_TIMEOUT NOT_READY", false},
      // INFO reports readiness as a field, not an ERROR frame, so it is
      // retryable even though the response carries no error code.
      {"OK INFO\r\nversion: 1.0\r\nreadiness: not_ready\r\nEND", true},
      {"OK INFO\r\nversion: 1.0\r\nreadiness: ready\r\nEND", false},
  }};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.response);
    EXPECT_EQ(IsWaitReadyRetryableResponse(test_case.response), test_case.expected);
  }
}

TEST_F(CliConstantsTest, ConnectionFailureClassificationUsesErrorCodes) {
  using mygram::utils::ErrorCode;
  constexpr std::array<std::pair<ErrorCode, bool>, 8> cases = {{
      {ErrorCode::kClientNotConnected, true},
      {ErrorCode::kClientConnectionFailed, true},
      {ErrorCode::kClientSendFailed, true},
      {ErrorCode::kClientReceiveFailed, true},
      {ErrorCode::kClientTimeout, true},
      {ErrorCode::kClientConnectionClosed, true},
      {ErrorCode::kClientCommandFailed, false},
      {ErrorCode::kIndexNotFound, false},
  }};
  for (const auto& [code, expected] : cases) {
    SCOPED_TRACE(static_cast<int>(code));
    EXPECT_EQ(IsConnectionFailureCode(code), expected);
  }
}

TEST_F(CliConstantsTest, WaitReadyReconnectsAfterDroppedConnection) {
  const LoopbackListener loopback = OpenLoopbackListener(2);
  ASSERT_GE(loopback.fd, 0);
  const int listener = loopback.fd;

  std::atomic<int> served{0};
  mygramdb::testing::SocketWait wait;
  std::thread server([&] {
    for (int connection_index = 0; connection_index < 2; ++connection_index) {
      if (!wait.Readable(listener)) {
        return;
      }
      int connection = accept(listener, nullptr, nullptr);
      if (connection < 0) {
        return;
      }
      SuppressSigpipe(connection);
      std::array<char, 256> request{};
      (void)recv(connection, request.data(), request.size(), 0);
      if (connection_index == 1) {
        constexpr std::string_view response = "OK INFO\r\nstatus: ready\r\nEND\r\n";
        (void)send(connection, response.data(), response.size(), kSendFlags);
      }
      close(connection);
      served.fetch_add(1);
    }
  });

  Config config;
  config.host = "127.0.0.1";
  config.port = loopback.port;
  config.wait_ready = true;
  config.retry_count = 1;
  config.retry_interval = 0;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());
  EXPECT_EQ(client.RunSingleCommand("INFO"), 0);

  wait.Stop();
  server.join();
  close(listener);
  EXPECT_EQ(served.load(), 2);
}

/// Accepts connections until closed, reads one request on each and drops it without a reply.
class DroppingServer {
 public:
  DroppingServer() : loopback_(OpenLoopbackListener(4)), thread_([this] { Serve(); }) {}
  ~DroppingServer() { Stop(); }
  DroppingServer(const DroppingServer&) = delete;
  DroppingServer& operator=(const DroppingServer&) = delete;
  DroppingServer(DroppingServer&&) = delete;
  DroppingServer& operator=(DroppingServer&&) = delete;

  [[nodiscard]] uint16_t port() const { return loopback_.port; }

  /// Stop accepting and return the requests received so far.
  std::vector<std::string> Stop() {
    if (thread_.joinable()) {
      wait_.Stop();
      thread_.join();
      close(loopback_.fd);
    }
    return requests_;
  }

 private:
  void Serve() {
    while (wait_.Readable(loopback_.fd)) {
      const int connection = accept(loopback_.fd, nullptr, nullptr);
      if (connection < 0) {
        return;
      }
      std::array<char, 256> buffer{};
      const ssize_t size = wait_.Readable(connection) ? recv(connection, buffer.data(), buffer.size(), 0) : 0;
      if (size > 0) {
        requests_.emplace_back(buffer.data(), static_cast<size_t>(size));
      }
      close(connection);
    }
  }

  LoopbackListener loopback_;
  mygramdb::testing::SocketWait wait_;
  std::vector<std::string> requests_;
  std::thread thread_;
};

TEST_F(CliConstantsTest, WaitReadyResendsOnlyCommandsThatAreSafeToRepeat) {
  const std::vector<std::pair<std::string, size_t>> expected_sends = {
      {"INFO", 3},   {"dump status", 3}, {"SEARCH t x", 3},       {"REPLICATION STATUS", 3}, {"DUMP LOAD a.dmp", 1},
      {"SYNC t", 1}, {"OPTIMIZE", 1},    {"REPLICATION STOP", 1}, {"SET a = 1", 1},          {"CACHE CLEAR", 1}};
  for (const auto& [command, sends] : expected_sends) {
    DroppingServer server;
    Config config;
    config.port = server.port();
    config.wait_ready = true;
    config.retry_count = 2;
    config.retry_interval = 0;
    MygramClient client(config);
    ASSERT_TRUE(client.Connect());
    StderrCapture capture;
    EXPECT_EQ(client.RunSingleCommand(command), 1) << command;
    EXPECT_EQ(server.Stop().size(), sends) << command;
  }
}

TEST_F(CliConstantsTest, InteractiveSessionFailsWhenTheConnectionIsLost) {
  DroppingServer server;
  Config config;
  config.port = server.port();
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());
  StdinRedirect input("INFO\nexit\n");
  StderrCapture capture;
  EXPECT_EQ(client.RunInteractive(), 1);
  EXPECT_NE(capture.GetOutput().find("Connection to server lost"), std::string::npos);
}

/// Serves one connection: each request line gets the reply the callback returns, until the client closes.
class ReplyingServer {
 public:
  explicit ReplyingServer(std::function<std::string(const std::string&)> reply)
      : loopback_(OpenLoopbackListener(1)), reply_(std::move(reply)), thread_([this] { Serve(); }) {}
  ~ReplyingServer() { Join(); }
  ReplyingServer(const ReplyingServer&) = delete;
  ReplyingServer& operator=(const ReplyingServer&) = delete;
  ReplyingServer(ReplyingServer&&) = delete;
  ReplyingServer& operator=(ReplyingServer&&) = delete;

  [[nodiscard]] uint16_t port() const { return loopback_.port; }

  /// End the server and return the requests that arrived until then.
  std::vector<std::string> Join() {
    if (thread_.joinable()) {
      wait_.Stop();
      thread_.join();
      close(loopback_.fd);
    }
    return requests_;
  }

 private:
  void Serve() {
    if (!wait_.Readable(loopback_.fd)) {
      return;
    }
    const int connection = accept(loopback_.fd, nullptr, nullptr);
    if (connection < 0) {
      return;
    }
    SuppressSigpipe(connection);
    std::array<char, 256> buffer{};
    ssize_t size = 0;
    while (wait_.Readable(connection) && (size = recv(connection, buffer.data(), buffer.size(), 0)) > 0) {
      requests_.emplace_back(buffer.data(), static_cast<size_t>(size));
      const std::string reply = reply_(requests_.back());
      for (size_t sent = 0; sent < reply.size();) {
        const ssize_t written = send(connection, reply.data() + sent, reply.size() - sent, kSendFlags);
        if (written <= 0) {
          break;
        }
        sent += static_cast<size_t>(written);
      }
    }
    close(connection);
  }

  LoopbackListener loopback_;
  std::function<std::string(const std::string&)> reply_;
  mygramdb::testing::SocketWait wait_;
  std::vector<std::string> requests_;
  std::thread thread_;
};

TEST_F(CliConstantsTest, HelperServersEndWithoutAClient) {
  DroppingServer dropping;
  EXPECT_TRUE(dropping.Stop().empty());
  ReplyingServer replying([](const std::string&) { return std::string(); });
  EXPECT_TRUE(replying.Join().empty());
}

TEST_F(CliConstantsTest, InteractiveSessionSurvivesADumpSaveThatOutlastsItsTimeout) {
  ReplyingServer server([](const std::string& request) -> std::string {
    if (request.rfind("DUMP SAVE", 0) == 0) {
      return "OK DUMP_STARTED a.dmp\r\n";
    }
    if (request.rfind("DUMP STATUS", 0) == 0) {
      return "OK DUMP_STATUS\r\nstatus: SAVING\r\nfilepath: a.dmp\r\nEND\r\n";
    }
    return "OK COUNT 7\r\n";
  });
  std::string output;
  std::string diagnostics;
  int status = -1;
  {
    Config config;
    config.port = server.port();
    config.dump_save_timeout_ms = 50;
    MygramClient client(config);
    ASSERT_TRUE(client.Connect());
    StdinRedirect input("DUMP SAVE a.dmp\nCOUNT t x\nexit\n");
    StdoutCapture stdout_capture;
    StderrCapture stderr_capture;
    status = client.RunInteractive();
    output = stdout_capture.GetOutput();
    diagnostics = stderr_capture.GetOutput();
  }
  EXPECT_EQ(server.Join().back(), "COUNT t x\r\n");
  EXPECT_EQ(status, 0);
  EXPECT_NE(output.find('7'), std::string::npos) << output;
  EXPECT_NE(diagnostics.find("SERVER_TIMEOUT"), std::string::npos) << diagnostics;
  EXPECT_EQ(diagnostics.find("Connection to server lost"), std::string::npos) << diagnostics;
}

TEST_F(CliConstantsTest, InteractiveSessionFailsWhenAnOversizedReplyEndsTheConnection) {
  ReplyingServer server(
      [](const std::string&) { return std::string(mygramdb::client::ClientConfig{}.max_response_bytes + 1, 'x'); });
  std::string diagnostics;
  int status = -1;
  {
    Config config;
    config.port = server.port();
    MygramClient client(config);
    ASSERT_TRUE(client.Connect());
    StdinRedirect input("INFO\nexit\n");
    StderrCapture capture;
    status = client.RunInteractive();
    diagnostics = capture.GetOutput();
  }
  EXPECT_EQ(status, 1);
  EXPECT_NE(diagnostics.find("max_response_bytes"), std::string::npos) << diagnostics;
  EXPECT_NE(diagnostics.find("Connection to server lost"), std::string::npos) << diagnostics;
}

/// A stdout that refuses every byte, as a full disk or a closed pipe does.
class FailingStdout {
 public:
  FailingStdout() : old_buf_(std::cout.rdbuf(&refusing_)) {}
  ~FailingStdout() { std::cout.rdbuf(old_buf_); }
  FailingStdout(const FailingStdout&) = delete;
  FailingStdout& operator=(const FailingStdout&) = delete;
  FailingStdout(FailingStdout&&) = delete;
  FailingStdout& operator=(FailingStdout&&) = delete;

 private:
  // The base class accepts nothing.
  struct Refusing : std::streambuf {};
  Refusing refusing_;
  std::streambuf* old_buf_;
};

TEST_F(CliConstantsTest, OutputThatCannotBeWrittenFailsTheCommand) {
  const auto expect_failure = [](std::vector<std::string> args) {
    std::vector<char*> argv;
    argv.reserve(args.size());
    for (auto& arg : args) {
      argv.push_back(arg.data());
    }
    const FailingStdout failing;
    const StderrCapture capture;
    EXPECT_EQ(cli_main(static_cast<int>(argv.size()), argv.data()), 1);
    EXPECT_NE(capture.GetOutput().find("standard output"), std::string::npos) << capture.GetOutput();
  };
  const auto count = [](const std::string&) -> std::string { return "OK COUNT 7\r\n"; };
  {
    SCOPED_TRACE("single command");
    const ReplyingServer server(count);
    expect_failure({"mygram-cli", "-p", std::to_string(server.port()), "COUNT", "t", "x"});
  }
  {
    SCOPED_TRACE("interactive");
    const ReplyingServer server(count);
    const StdinRedirect input("COUNT t x\nexit\n");
    expect_failure({"mygram-cli", "-p", std::to_string(server.port())});
  }
  {
    SCOPED_TRACE("version");
    expect_failure({"mygram-cli", "--version"});
  }
}

TEST_F(CliConstantsTest, InteractiveLinesAreCleanedLikeArguments) {
  DroppingServer server;
  Config config;
  config.port = server.port();
  {
    MygramClient client(config);
    ASSERT_TRUE(client.Connect());
    StdinRedirect input("SEARCH\tt\x7F x\x01\n");
    StderrCapture capture;
    (void)client.RunInteractive();
  }
  EXPECT_EQ(server.Stop(), (std::vector<std::string>{"SEARCH t x\r\n"}));
}

TEST_F(CliConstantsTest, WaitReadyDoesNotRetryAnUnusableEndpoint) {
  Config config;
  config.socket_path = std::string(4096, 'x');
  config.wait_ready = true;
  config.retry_count = 3;
  config.retry_interval = 0;
  MygramClient client(config);
  StderrCapture capture;
  EXPECT_FALSE(client.Connect());
  EXPECT_EQ(capture.GetOutput().find("Retrying"), std::string::npos) << capture.GetOutput();
}

TEST_F(CliConstantsTest, LargestRetryCountStillConnectsOnce) {
  DroppingServer server;
  Config config;
  config.port = server.port();
  config.retry_count = std::numeric_limits<int>::max();
  MygramClient client(config);
  EXPECT_TRUE(client.Connect());
}

TEST_F(CliConstantsTest, WaitReadyFailsWhenRetriesRunOutWhileNotReady) {
  const LoopbackListener loopback = OpenLoopbackListener(1);
  ASSERT_GE(loopback.fd, 0);
  const int listener = loopback.fd;

  constexpr int kAttempts = 2;
  std::atomic<int> served{0};
  std::thread server([&] {
    int connection = accept(listener, nullptr, nullptr);
    if (connection < 0) {
      return;
    }
    SuppressSigpipe(connection);
    for (int attempt = 0; attempt < kAttempts; ++attempt) {
      std::array<char, 256> request{};
      if (recv(connection, request.data(), request.size(), 0) <= 0) {
        break;
      }
      constexpr std::string_view response = "OK INFO\r\nreadiness: not_ready\r\nEND\r\n";
      (void)send(connection, response.data(), response.size(), kSendFlags);
      served.fetch_add(1);
    }
    close(connection);
  });

  Config config;
  config.host = "127.0.0.1";
  config.port = loopback.port;
  config.wait_ready = true;
  config.retry_count = kAttempts - 1;
  config.retry_interval = 0;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;
  EXPECT_EQ(client.RunSingleCommand("INFO"), kExitFailure);

  server.join();
  close(listener);
  EXPECT_EQ(served.load(), kAttempts);
  EXPECT_NE(stderr_capture.GetOutput().find("did not become ready"), std::string::npos);
}

void ExpectWaitReadyExchange(Config config, const std::string& command, std::array<std::string_view, 2> replies,
                             int expected_exit, size_t expected_requests) {
  const LoopbackListener loopback = OpenLoopbackListener(1);
  ASSERT_GE(loopback.fd, 0);
  const int listener = loopback.fd;

  config.port = loopback.port;
  config.timeout_ms = 1000;
  config.connect_timeout_ms = 1000;
  config.retry_interval = 0;
  MygramClient client(config);
  const bool connected = client.Connect();
  if (!connected) {
    close(listener);
  }
  ASSERT_TRUE(connected);

  size_t served = 0;
  std::thread server([&] {
    const int connection = accept(listener, nullptr, nullptr);
    if (connection < 0) {
      return;
    }
    timeval receive_timeout{};
    receive_timeout.tv_sec = 1;
    (void)setsockopt(connection, SOL_SOCKET, SO_RCVTIMEO, &receive_timeout, sizeof(receive_timeout));
    SuppressSigpipe(connection);
    for (const auto reply : replies) {
      char byte = '\0';
      while (recv(connection, &byte, 1, 0) == 1 && byte != '\n') {
      }
      if (byte != '\n' ||
          send(connection, reply.data(), reply.size(), kSendFlags) != static_cast<ssize_t>(reply.size())) {
        break;
      }
      ++served;
    }
    close(connection);
  });

  const int exit_code = client.RunSingleCommand(command);
  client.Disconnect();
  server.join();
  close(listener);
  EXPECT_EQ(exit_code, expected_exit);
  EXPECT_EQ(served, expected_requests);
}

TEST_F(CliConstantsTest, WaitReadyNeedsOperatorStopsAfterFirstInfoReply) {
  Config config;
  config.wait_ready = true;
  config.retry_count = 1;
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;

  const std::string first_reply =
      "OK INFO\r\nreadiness: not_ready\r\n" + std::string(kNeedsOperatorReasonLine) + "\r\nEND\r\n";
  ExpectWaitReadyExchange(config, "INFO", {first_reply, "OK INFO\r\nreadiness: ready\r\nEND\r\n"}, kExitFailure, 1);

  EXPECT_NE(stdout_capture.GetOutput().find(kNeedsOperatorReasonLine), std::string::npos);
  EXPECT_EQ(stderr_capture.GetOutput().find("retrying in"), std::string::npos);
}

TEST_F(CliConstantsTest, WaitReadyNeedsOperatorDoesNotAffectSearchRetriesOrSnippets) {
  Config config;
  config.wait_ready = true;
  config.retry_count = 1;
  StdoutCapture stdout_capture;

  const std::string snippet_reply = "OK RESULTS 1\r\n42\t" + std::string(kNeedsOperatorReasonLine) + "\r\n\r\n";
  ExpectWaitReadyExchange(
      config, "SEARCH articles load HIGHLIGHT",
      {"ERROR 6029 Table 'articles' has no initial data yet, please try again later\r\n", snippet_reply}, kExitSuccess,
      2);

  EXPECT_NE(stdout_capture.GetOutput().find(kNeedsOperatorReasonLine), std::string::npos);
}

TEST_F(CliConstantsTest, WaitReadyNeedsOperatorRequiresAnExactReasonLine) {
  EXPECT_TRUE(IsWaitReadyRetryableResponse("OK INFO\r\nreadiness: not_ready\r\n" +
                                           std::string(kNeedsOperatorReasonLine) + " later\r\nEND"));
  EXPECT_TRUE(
      IsWaitReadyRetryableResponse("OK INFO\r\nreadiness: not_ready\r\n"
                                   "readiness_reason: Initial load failed and will be retried\r\nEND"));
}

TEST_F(CliConstantsTest, WaitReadySingleProbeFailsOnNotReadyInfo) {
  char program[] = "mygram-cli";
  char wait_ready[] = "--wait-ready";
  char retry[] = "--retry";
  char zero[] = "0";
  char info[] = "INFO";
  std::array<char*, 5> argv = {program, wait_ready, retry, zero, info};
  const auto parsed = ParseArguments(static_cast<int>(argv.size()), argv.data());
  ASSERT_FALSE(parsed.exit_now);
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;

  ExpectWaitReadyExchange(
      parsed.config, "INFO",
      {"OK INFO\r\nreadiness: not_ready\r\nreadiness_reason: Initial load is in progress\r\nEND\r\n",
       "OK INFO\r\nreadiness: ready\r\nEND\r\n"},
      kExitFailure, 1);

  EXPECT_NE(stderr_capture.GetOutput().find("Server did not become ready after 1 attempts"), std::string::npos);
}

TEST_F(CliConstantsTest, ConnectionRefusedHintListsStartupAndEndpointCauses) {
  // Nothing is bound to the port, so connect() is refused rather than timing out.
  const uint16_t refused_port = mygramdb::testing::FindAvailableLoopbackPort();
  ASSERT_NE(refused_port, 0);

  Config config;
  config.port = refused_port;
  config.connect_timeout_ms = 1000;
  MygramClient client(config);
  StderrCapture capture;
  EXPECT_FALSE(client.Connect());

  const auto diagnostics = capture.GetOutput();
  EXPECT_NE(diagnostics.find("1. MygramDB server is not running"), std::string::npos);
  EXPECT_NE(diagnostics.find("lsof -i -P | grep LISTEN | grep " + std::to_string(refused_port)), std::string::npos);
  EXPECT_NE(diagnostics.find("2. Wrong address or port (check config.yaml - default port is 11016)"),
            std::string::npos);
  EXPECT_NE(diagnostics.find("3. Server has just started and is not yet listening; while it restores a dump it does\n"
                             "     listen, and answers commands with a loading error"),
            std::string::npos);
  for (const auto obsolete : {"still initializing", "10-30 minutes", "after initialization completes"}) {
    EXPECT_EQ(diagnostics.find(obsolete), std::string::npos);
  }
}

TEST_F(CliConstantsTest, WaitReadyRetriesNameResolutionFailures) {
  Config config;
  config.host = "invalid.invalid";
  config.wait_ready = true;
  config.retry_count = 2;
  config.retry_interval = 0;
  MygramClient client(config);
  StderrCapture stderr_capture;

  EXPECT_FALSE(client.Connect());

  const std::string diagnostics = stderr_capture.GetOutput();
  size_t retry_messages = 0;
  size_t offset = 0;
  constexpr std::string_view kRetryMessage = "Retrying in";
  while ((offset = diagnostics.find(kRetryMessage, offset)) != std::string::npos) {
    ++retry_messages;
    offset += kRetryMessage.size();
  }
  EXPECT_EQ(retry_messages, 2U);
  EXPECT_NE(diagnostics.find("Hostname resolution failed"), std::string::npos);
}

// =============================================================================
// String helpers
// =============================================================================

class CliStringHelperTest : public ::testing::Test {};

TEST_F(CliStringHelperTest, ToUpperBasic) {
  EXPECT_EQ(ToUpper("search"), "SEARCH");
  EXPECT_EQ(ToUpper("Search"), "SEARCH");
  EXPECT_EQ(ToUpper("SEARCH"), "SEARCH");
  EXPECT_EQ(ToUpper(""), "");
}

TEST_F(CliStringHelperTest, TrimWhitespace) {
  EXPECT_EQ(TrimAsciiWhitespace("  hello  "), "hello");
  EXPECT_EQ(TrimAsciiWhitespace("\t\nhello\r\n"), "hello");
  EXPECT_EQ(TrimAsciiWhitespace("hello"), "hello");
  EXPECT_EQ(TrimAsciiWhitespace("   "), "");
  EXPECT_EQ(TrimAsciiWhitespace(""), "");
  EXPECT_EQ(TrimAsciiWhitespace("hello world"), "hello world");
}

TEST_F(CliStringHelperTest, NormalizeCrlfReplacesAllOccurrences) {
  EXPECT_EQ(NormalizeCrlf("a\r\nb\r\nc"), "a\nb\nc");
  EXPECT_EQ(NormalizeCrlf("\r\n"), "\n");
  EXPECT_EQ(NormalizeCrlf(""), "");
  EXPECT_EQ(NormalizeCrlf("no crlf here"), "no crlf here");
  // Lone \r or \n untouched
  EXPECT_EQ(NormalizeCrlf("a\rb\nc"), "a\rb\nc");
}

TEST_F(CliStringHelperTest, StripTrailingEndMarker) {
  EXPECT_EQ(StripTrailingEndMarker("foo\nEND"), "foo");
  EXPECT_EQ(StripTrailingEndMarker("foo\nEND\n"), "foo");
  EXPECT_EQ(StripTrailingEndMarker("foo\nEND\r\n"), "foo");
  EXPECT_EQ(StripTrailingEndMarker("END"), "");
  // Don't strip "END" mid-line / not at line start
  EXPECT_EQ(StripTrailingEndMarker("FRIEND"), "FRIEND");
  EXPECT_EQ(StripTrailingEndMarker("FRIEND\n"), "FRIEND");
  // Empty / no-op
  EXPECT_EQ(StripTrailingEndMarker(""), "");
  EXPECT_EQ(StripTrailingEndMarker("no marker"), "no marker");
}

TEST_F(CliStringHelperTest, JoinArgsForCommand) {
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "hello"}), "SEARCH articles hello");
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "hello world"}), "SEARCH articles hello world");
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "(golang OR python)", "AND", "tutorial"}),
            "SEARCH articles (golang OR python) AND tutorial");
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "\"hello world\""}), "SEARCH articles \"hello world\"");
  EXPECT_EQ(JoinArgsForCommand({"INFO\r\nSHUTDOWN"}), "INFOSHUTDOWN");
  // A tab separates words like a space instead of merging them.
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "hello\tworld"}), "SEARCH articles hello world");
  EXPECT_EQ(JoinArgsForCommand({}), "");
  EXPECT_EQ(JoinArgsForCommand({"INFO"}), "INFO");
}

TEST_F(CliStringHelperTest, ParsesDumpSaveFilepath) {
  ASSERT_TRUE(ParseDumpSaveFilepath("DUMP SAVE").has_value());
  EXPECT_TRUE(ParseDumpSaveFilepath("DUMP SAVE")->empty());
  // Like the server parser, the last non-empty token is the path.
  EXPECT_EQ(ParseDumpSaveFilepath("dump save /tmp/a b.dmp"), "b.dmp");
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE /tmp/a.dmp "")"), "/tmp/a.dmp");
  // A flag is left to the server, which rejects it.
  EXPECT_FALSE(ParseDumpSaveFilepath("DUMP SAVE --with-stats /tmp/a.dmp").has_value());
  EXPECT_FALSE(ParseDumpSaveFilepath(R"(DUMP SAVE "-x")").has_value());
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE "/tmp/a b.dmp")"), "/tmp/a b.dmp");
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE '/tmp/a b.dmp')"), "/tmp/a b.dmp");
  EXPECT_FALSE(ParseDumpSaveFilepath("DUMP STATUS").has_value());
  EXPECT_FALSE(ParseDumpSaveFilepath("DUMP SAVER /tmp/a.dmp").has_value());
  // Keywords match like the server's dispatch: any case, any whitespace between them.
  EXPECT_EQ(ParseDumpSaveFilepath("dump  save /tmp/a.dmp"), "/tmp/a.dmp");
  EXPECT_EQ(ParseDumpSaveFilepath("Dump\xE3\x80\x80Save /tmp/a.dmp"), "/tmp/a.dmp");
  // A quoted path decodes with the server tokenizer's escape set.
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE "/tmp/a\"b\\c.dmp")"), "/tmp/a\"b\\c.dmp");
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE '/tmp/it\'s.dmp')"), "/tmp/it's.dmp");
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE "/tmp/a\tb\x41.dmp")"), "/tmp/a\tbA.dmp");
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE "/tmp/\xZZ\q.dmp")"), "/tmp/xZZq.dmp");
  // Outside quotes a backslash is a literal byte.
  EXPECT_EQ(ParseDumpSaveFilepath(R"(DUMP SAVE C:\dumps\a.dmp)"), R"(C:\dumps\a.dmp)");
  // The server rejects an unterminated quote, so the line must reach it as typed.
  EXPECT_FALSE(ParseDumpSaveFilepath(R"(DUMP SAVE "/tmp/a.dmp)").has_value());
  EXPECT_FALSE(ParseDumpSaveFilepath("DUMP SAVE '").has_value());
}

TEST_F(CliStringHelperTest, HelpMatchesImplementedRuntimeSyntax) {
  StdoutCapture capture;
  MygramClient::PrintHelp();

  std::string output = capture.GetOutput();
  EXPECT_NE(output.find("SET <variable> = <value>"), std::string::npos);
  EXPECT_NE(output.find("SHOW VARIABLES [LIKE <pattern>]"), std::string::npos);
  EXPECT_NE(output.find("SEARCH <db.table> [<text>]"), std::string::npos);
  EXPECT_NE(output.find("COUNT <db.table> [<text>]"), std::string::npos);
  EXPECT_NE(output.find("GET <db.table> <primary_key>"), std::string::npos);
  EXPECT_NE(output.find("SYNC <db.table>|STOP [db.table]|STATUS"), std::string::npos);
  EXPECT_NE(output.find("FACET <db.table> <column> [text]"), std::string::npos);
  EXPECT_EQ(output.find("SYNC START"), std::string::npos);
  EXPECT_EQ(output.find("FACET <db.table> <column> [WHERE"), std::string::npos);
}

TEST_F(CliStringHelperTest, HelpAndUsageStateCommandsAreSentVerbatim) {
  StdoutCapture capture;
  MygramClient::PrintHelp();
  PrintUsage("mygram-cli");

  const std::string output = capture.GetOutput();
  EXPECT_NE(output.find("Commands are sent to the server verbatim"), std::string::npos);
  EXPECT_NE(output.find("COMMAND is sent to the server verbatim"), std::string::npos);
}

TEST_F(CliStringHelperTest, HelpListsEverySearchClauseTheServerAccepts) {
  StdoutCapture capture;
  MygramClient::PrintHelp();

  // Discovering the protocol through the CLI must not make a clause the parser
  // accepts look like an HTTP-only feature.
  const std::string output = capture.GetOutput();
  for (const auto* clause : {"AND", "OR", "NOT", "FILTER", "SORT", "LIMIT", "OFFSET", "HIGHLIGHT", "FUZZY"}) {
    EXPECT_NE(output.find(clause), std::string::npos) << "SEARCH clause missing from help: " << clause;
  }
}

TEST_F(CliStringHelperTest, HelpListsEveryFacetClauseTheServerAccepts) {
  StdoutCapture capture;
  MygramClient::PrintHelp();

  const std::string output = capture.GetOutput();
  const size_t begin = output.find("  FACET ");
  ASSERT_NE(begin, std::string::npos);
  const size_t end = output.find("Compute facet counts", begin);
  ASSERT_NE(end, std::string::npos);
  const std::string facet = output.substr(begin, end - begin);
  for (const auto* clause : {"AND", "NOT", "FILTER", "LIMIT", "OFFSET"}) {
    EXPECT_NE(facet.find(clause), std::string::npos) << "FACET clause missing from help: " << clause;
  }
}

// =============================================================================
// Port parsing (closes the gap where the old code silently truncated)
// =============================================================================

class CliPortParsingTest : public ::testing::Test {};

TEST_F(CliPortParsingTest, ParsesValidPorts) {
  EXPECT_TRUE(ParsePort("1").ok);
  EXPECT_EQ(ParsePort("1").port, 1);
  EXPECT_TRUE(ParsePort("11016").ok);
  EXPECT_EQ(ParsePort("11016").port, 11016);
  EXPECT_TRUE(ParsePort("65535").ok);
  EXPECT_EQ(ParsePort("65535").port, 65535);
}

TEST_F(CliPortParsingTest, RejectsOutOfRange) {
  EXPECT_FALSE(ParsePort("0").ok);
  EXPECT_FALSE(ParsePort("-1").ok);
  EXPECT_FALSE(ParsePort("65536").ok);
  EXPECT_FALSE(ParsePort("70000").ok);
  EXPECT_FALSE(ParsePort("99999").ok);
}

TEST_F(CliPortParsingTest, RejectsNonNumeric) {
  EXPECT_FALSE(ParsePort("").ok);
  EXPECT_FALSE(ParsePort("abc").ok);
  EXPECT_FALSE(ParsePort("80abc").ok);
  EXPECT_FALSE(ParsePort("80 ").ok);
}

TEST_F(CliPortParsingTest, ErrorMessageNonEmpty) {
  EXPECT_FALSE(ParsePort("foo").error.empty());
  EXPECT_FALSE(ParsePort("70000").error.empty());
}

// =============================================================================
// PrintResponse — SEARCH responses
// =============================================================================

class CliPrintResponseTest : public ::testing::Test {};

TEST_F(CliPrintResponseTest, SearchResponseWithResults) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 42 101 102 103");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("42 results"), std::string::npos);
  EXPECT_NE(output.find("showing 3"), std::string::npos);
  EXPECT_NE(output.find("1) 101"), std::string::npos);
  EXPECT_NE(output.find("2) 102"), std::string::npos);
  EXPECT_NE(output.find("3) 103"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SearchResponseZeroResults) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 0");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("0 results"), std::string::npos);
  EXPECT_EQ(output.find("showing"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SearchResponseSingleResult) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 1 42");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("1 results"), std::string::npos);
  EXPECT_NE(output.find("showing 1"), std::string::npos);
  EXPECT_NE(output.find("1) 42"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SearchResponseWithDebugInfo) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 5 1 2 3 4 5\r\n\r\n# DEBUG\r\ntime: 1ms");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("5 results"), std::string::npos);
  EXPECT_NE(output.find("# DEBUG"), std::string::npos);
  EXPECT_NE(output.find("time: 1ms"), std::string::npos);
  // Debug should be normalized to LF, not contain literal "\r\n"
  EXPECT_EQ(output.find("\\r\\n"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SearchResponseLargeCount) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 1000000 1 2 3 4 5 6 7 8 9 10");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("1000000 results"), std::string::npos);
  EXPECT_NE(output.find("showing 10"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SearchResponseWithHighlights) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 2\r\npk1\thello <em>world</em>\r\npk2\tsecond snippet");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("2 results"), std::string::npos);
  EXPECT_NE(output.find("showing 2"), std::string::npos);
  EXPECT_NE(output.find("1) pk1"), std::string::npos);
  EXPECT_NE(output.find("hello <em>world</em>"), std::string::npos);
  EXPECT_NE(output.find("2) pk2"), std::string::npos);
  EXPECT_NE(output.find("second snippet"), std::string::npos);
  EXPECT_EQ(output.find('\r'), std::string::npos);
}

/**
 * @brief A primary key containing whitespace arrives quoted per spec §11.1
 * (matching QuoteWireToken), and ParseWireToken decodes it to the single key
 * "a b" rather than splitting it into two ids.
 */
TEST_F(CliPrintResponseTest, SearchResponseDecodesQuotedPrimaryKeyWithSpace) {
  StdoutCapture capture;
  PrintResponse(R"(OK RESULTS 2 "a b" plain)");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("2 results"), std::string::npos);
  EXPECT_NE(output.find("showing 2"), std::string::npos);
  EXPECT_NE(output.find("1) a b"), std::string::npos);
  EXPECT_NE(output.find("2) plain"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SearchResponseWithHighlightsDecodesQuotedPrimaryKey) {
  StdoutCapture capture;
  PrintResponse("OK RESULTS 1\r\n\"a b\"\thello <em>world</em>");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("1) a b"), std::string::npos);
  EXPECT_NE(output.find("hello <em>world</em>"), std::string::npos);
}

// =============================================================================
// PrintResponse — COUNT responses
// =============================================================================

TEST_F(CliPrintResponseTest, CountResponse) {
  StdoutCapture capture;
  PrintResponse("OK COUNT 256");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("(integer) 256"), std::string::npos);
}

TEST_F(CliPrintResponseTest, CountResponseZero) {
  StdoutCapture capture;
  PrintResponse("OK COUNT 0");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("(integer) 0"), std::string::npos);
}

TEST_F(CliPrintResponseTest, CountResponseWithDebugInfo) {
  StdoutCapture capture;
  PrintResponse("OK COUNT 100\r\n\r\n# DEBUG\r\nindex_scan: 2ms");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("(integer) 100"), std::string::npos);
  EXPECT_NE(output.find("# DEBUG"), std::string::npos);
  EXPECT_NE(output.find("index_scan: 2ms"), std::string::npos);
}

// =============================================================================
// PrintResponse — GET responses
// =============================================================================

TEST_F(CliPrintResponseTest, DocResponseStripsOkPrefix) {
  StdoutCapture capture;
  PrintResponse("OK DOC 42 title=hello author=world");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("DOC 42 title=hello author=world"), std::string::npos);
  EXPECT_EQ(output.find("OK "), std::string::npos);
}

TEST_F(CliPrintResponseTest, DocResponseUnescapesQuotedStringFilterValues) {
  StdoutCapture capture;
  PrintResponse(R"(OK DOC 42 display_name="Alice Smith" label="a \"quoted\" path\\name")");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find(R"(DOC 42 display_name=Alice Smith label=a "quoted" path\name)"), std::string::npos);
  EXPECT_EQ(output.find(R"(display_name="Alice Smith")"), std::string::npos);
  EXPECT_EQ(output.find(R"(\")"), std::string::npos);
}

TEST_F(CliPrintResponseTest, DocResponseUnescapesServerEscapeSequences) {
  StdoutCapture capture;
  PrintResponse(R"(OK DOC 42 text="line1\nline2" tab="a\tb" carriage="a\rb" hex="A\x21B")");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("text=line1\nline2"), std::string::npos);
  EXPECT_NE(output.find("tab=a\tb"), std::string::npos);
  EXPECT_NE(output.find("carriage=a\rb"), std::string::npos);
  EXPECT_NE(output.find("hex=A!B"), std::string::npos);
  EXPECT_EQ(output.find(R"(\x21)"), std::string::npos);
}

TEST_F(CliPrintResponseTest, DocResponseDecodesAQuotedPrimaryKey) {
  StdoutCapture capture;
  PrintResponse(R"(OK DOC "a b=" title="c d")");
  PrintResponse(R"(OK DOC "k=\"v\"" n=1)");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("DOC a b= title=c d\n"), std::string::npos) << output;
  EXPECT_NE(output.find("DOC k=\"v\" n=1\n"), std::string::npos) << output;
}

TEST_F(CliPrintResponseTest, DocResponseShowsMalformedQuotedValueAsReceived) {
  StdoutCapture capture;
  PrintResponse(R"(OK DOC 42 ok="a b" bad="x\xZZ")");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find(R"(ok=a b bad="x\xZZ")"), std::string::npos) << output;
}

// =============================================================================
// PrintResponse — INFO / REPLICATION (multi-line, CRLF normalization,
// trailing-END stripping)
// =============================================================================

TEST_F(CliPrintResponseTest, InfoResponseNormalizesAndStripsEnd) {
  StdoutCapture capture;
  PrintResponse("OK INFO\r\n\r\n# Server\r\nversion: 1.0\r\ntables: articles\r\nEND");
  std::string output = capture.GetOutput();

  // No CRLF leaks into the visible output
  EXPECT_EQ(output.find('\r'), std::string::npos);
  // Section header / fields preserved
  EXPECT_NE(output.find("# Server"), std::string::npos);
  EXPECT_NE(output.find("version: 1.0"), std::string::npos);
  EXPECT_NE(output.find("tables: articles"), std::string::npos);
  // Trailing END marker stripped
  EXPECT_EQ(output.find("END"), std::string::npos);
}

TEST_F(CliPrintResponseTest, ReplicationStatusResponseNormalizesCrlf) {
  // This is the case that was completely broken in the old CLI: it searched
  // for literal "\\r\\n" / replaced with literal "\\n" — neither matched.
  StdoutCapture capture;
  PrintResponse("OK REPLICATION\r\nstatus: running\r\ncurrent_gtid: abc-def\r\nEND");
  std::string output = capture.GetOutput();

  // No raw CR characters in output, no literal "\r\n", no "\\n"
  EXPECT_EQ(output.find('\r'), std::string::npos);
  EXPECT_EQ(output.find("\\r\\n"), std::string::npos);
  EXPECT_EQ(output.find("\\n"), std::string::npos);
  // Real fields visible on their own lines
  EXPECT_NE(output.find("status: running"), std::string::npos);
  EXPECT_NE(output.find("current_gtid: abc-def"), std::string::npos);
  // Trailing END marker stripped
  EXPECT_EQ(output.find("END"), std::string::npos);
}

TEST_F(CliPrintResponseTest, ReplicationStoppedShortForm) {
  StdoutCapture capture;
  PrintResponse("OK REPLICATION_STOPPED");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Replication stopped successfully"), std::string::npos);
}

TEST_F(CliPrintResponseTest, ReplicationStartedShortForm) {
  StdoutCapture capture;
  PrintResponse("OK REPLICATION_STARTED");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Replication started successfully"), std::string::npos);
}

// =============================================================================
// PrintResponse — CONFIG / FACET / CACHE / SYNC / DUMP / OPTIMIZED / +OK
// =============================================================================

// CONFIG SHOW emits "+OK\r\n<body>\r\n\r\n" (handled by the +OK branch); the
// server never emits a literal "OK CONFIG" prefix, so there is no
// dedicated PrintResponse case to test here.

TEST_F(CliPrintResponseTest, CacheStatsResponseNormalizesAndStripsEnd) {
  StdoutCapture capture;
  PrintResponse("OK CACHE_STATS\r\n\r\n# Cache\r\nenabled: true\r\ntotal_queries: 100\r\nEND");
  std::string output = capture.GetOutput();

  EXPECT_EQ(output.find('\r'), std::string::npos);
  EXPECT_NE(output.find("# Cache"), std::string::npos);
  EXPECT_NE(output.find("enabled: true"), std::string::npos);
  EXPECT_NE(output.find("total_queries: 100"), std::string::npos);
  EXPECT_EQ(output.find("END"), std::string::npos);
}

TEST_F(CliPrintResponseTest, CacheClearedShortForm) {
  StdoutCapture capture;
  PrintResponse("OK CACHE_CLEARED");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("CACHE_CLEARED"), std::string::npos);
  EXPECT_EQ(output.find("OK CACHE_CLEARED"), std::string::npos);  // "OK " stripped
}

TEST_F(CliPrintResponseTest, CacheEnabledShortForm) {
  StdoutCapture capture;
  PrintResponse("OK CACHE_ENABLED");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("CACHE_ENABLED"), std::string::npos);
}

TEST_F(CliPrintResponseTest, CacheDisabledShortForm) {
  StdoutCapture capture;
  PrintResponse("OK CACHE_DISABLED");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("CACHE_DISABLED"), std::string::npos);
}

TEST_F(CliPrintResponseTest, FacetResponseShowsValueLines) {
  StdoutCapture capture;
  PrintResponse("OK FACET 2\r\nhello\t10\r\nworld\t5\r\n");
  std::string output = capture.GetOutput();

  EXPECT_EQ(output.find('\r'), std::string::npos);
  // First line: "FACET 2" (with "OK " stripped)
  EXPECT_NE(output.find("FACET 2"), std::string::npos);
  EXPECT_NE(output.find("hello\t10"), std::string::npos);
  EXPECT_NE(output.find("world\t5"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SyncStartedShortForm) {
  StdoutCapture capture;
  PrintResponse("OK SYNC STARTED table=foo");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("SYNC STARTED"), std::string::npos);
  EXPECT_NE(output.find("table=foo"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SyncStatusMultiLineStripsStatusAndEnd) {
  StdoutCapture capture;
  PrintResponse("OK SYNC_STATUS\r\nstatus=IDLE\r\nactive_jobs=0\r\nEND");
  std::string output = capture.GetOutput();

  EXPECT_EQ(output.find('\r'), std::string::npos);
  EXPECT_EQ(output.find("OK SYNC_STATUS"), std::string::npos);
  EXPECT_EQ(output.find("END"), std::string::npos);
  EXPECT_NE(output.find("status=IDLE"), std::string::npos);
  EXPECT_NE(output.find("active_jobs=0"), std::string::npos);
}

TEST_F(CliPrintResponseTest, DumpStartedShortForm) {
  StdoutCapture capture;
  PrintResponse("OK DUMP_STARTED /tmp/dump.bin");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("DUMP_STARTED /tmp/dump.bin"), std::string::npos);
}

TEST_F(CliPrintResponseTest, DumpInfoMultiLine) {
  StdoutCapture capture;
  PrintResponse("OK DUMP_INFO /tmp/dump.bin\r\nversion: 2\r\ntables: 5\r\nfile_size: 12345\r\nEND");
  std::string output = capture.GetOutput();

  EXPECT_EQ(output.find('\r'), std::string::npos);
  EXPECT_NE(output.find("DUMP_INFO /tmp/dump.bin"), std::string::npos);
  EXPECT_NE(output.find("version: 2"), std::string::npos);
  EXPECT_NE(output.find("file_size: 12345"), std::string::npos);
  EXPECT_EQ(output.find("END"), std::string::npos);
}

TEST_F(CliPrintResponseTest, OptimizedShortForm) {
  StdoutCapture capture;
  PrintResponse("OK OPTIMIZED terms=100 delta=5");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("OPTIMIZED terms=100"), std::string::npos);
  EXPECT_EQ(output.find("OK OPTIMIZED"), std::string::npos);  // "OK " stripped
}

TEST_F(CliPrintResponseTest, PlusOkSimpleOk) {
  StdoutCapture capture;
  PrintResponse("+OK Variable 'foo' set to 'bar'");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Variable 'foo' set to 'bar'"), std::string::npos);
  EXPECT_EQ(output.find("+OK"), std::string::npos);
}

TEST_F(CliPrintResponseTest, PlusOkBareOk) {
  StdoutCapture capture;
  PrintResponse("+OK");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("OK"), std::string::npos);
  EXPECT_EQ(output.find("+OK"), std::string::npos);
}

TEST_F(CliPrintResponseTest, PlusOkWithCrlfBody) {
  StdoutCapture capture;
  PrintResponse("+OK\r\nrow1\r\nrow2");
  std::string output = capture.GetOutput();

  EXPECT_EQ(output.find('\r'), std::string::npos);
  EXPECT_NE(output.find("row1"), std::string::npos);
  EXPECT_NE(output.find("row2"), std::string::npos);
}

// =============================================================================
// PrintResponse — DEBUG / SAVE / LOAD
// =============================================================================

TEST_F(CliPrintResponseTest, DebugOnResponse) {
  StdoutCapture capture;
  PrintResponse("OK DEBUG_ON");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Debug mode enabled"), std::string::npos);
}

TEST_F(CliPrintResponseTest, DebugOffResponse) {
  StdoutCapture capture;
  PrintResponse("OK DEBUG_OFF");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Debug mode disabled"), std::string::npos);
}

TEST_F(CliPrintResponseTest, SaveResponse) {
  StdoutCapture capture;
  PrintResponse("OK SAVED /data/snapshot.bin");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Snapshot saved to: /data/snapshot.bin"), std::string::npos);
}

TEST_F(CliPrintResponseTest, LoadResponse) {
  StdoutCapture capture;
  PrintResponse("OK LOADED /data/snapshot.bin");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("Snapshot loaded from: /data/snapshot.bin"), std::string::npos);
}

// =============================================================================
// PrintResponse — ERROR / fallback
// =============================================================================

TEST_F(CliPrintResponseTest, ErrorResponse) {
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;
  PrintResponse("ERROR Unknown command");

  EXPECT_TRUE(stdout_capture.GetOutput().empty());
  EXPECT_NE(stderr_capture.GetOutput().find("(error) Unknown command"), std::string::npos);
}

TEST_F(CliPrintResponseTest, ErrorResponseWithCode) {
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;
  PrintResponse("ERROR 3001 Invalid query syntax");

  EXPECT_TRUE(stdout_capture.GetOutput().empty());
  EXPECT_NE(stderr_capture.GetOutput().find("(error) 3001 Invalid query syntax"), std::string::npos);
}

TEST_F(CliPrintResponseTest, ClientErrorGoesToStderr) {
  StdoutCapture stdout_capture;
  StderrCapture stderr_capture;
  PrintResponse("(error) SERVER_TIMEOUT: request timed out");

  EXPECT_TRUE(stdout_capture.GetOutput().empty());
  EXPECT_NE(stderr_capture.GetOutput().find("SERVER_TIMEOUT"), std::string::npos);
}

TEST_F(CliPrintResponseTest, UnknownResponseFallbackNormalizesCrlf) {
  StdoutCapture capture;
  PrintResponse("SOMETHING UNEXPECTED\r\nWITH MULTIPLE LINES");
  std::string output = capture.GetOutput();

  EXPECT_NE(output.find("SOMETHING UNEXPECTED"), std::string::npos);
  EXPECT_NE(output.find("WITH MULTIPLE LINES"), std::string::npos);
  EXPECT_EQ(output.find('\r'), std::string::npos);
}

TEST_F(CliPrintResponseTest, EmptyResponseDoesNotCrash) {
  StdoutCapture capture;
  PrintResponse("");
  std::string output = capture.GetOutput();

  EXPECT_EQ(output, "\n");
}

// =============================================================================
// Single-command exit status
// =============================================================================

class CliSingleCommandExitStatusTest : public ::testing::Test {};

TEST_F(CliSingleCommandExitStatusTest, SuccessResponsesExitZero) {
  EXPECT_EQ(ExitCodeForSingleCommandResponse("OK COUNT 1"), 0);
  EXPECT_EQ(ExitCodeForSingleCommandResponse("+OK Variable 'foo' set to 'bar'"), 0);
}

TEST_F(CliSingleCommandExitStatusTest, ServerErrorsExitNonZero) {
  EXPECT_EQ(ExitCodeForSingleCommandResponse("ERROR Unknown table"), 1);
  EXPECT_EQ(ExitCodeForSingleCommandResponse("ERROR SERVER_BUSY Server is too busy"), 1);
}

TEST_F(CliSingleCommandExitStatusTest, ClientErrorsExitNonZero) {
  EXPECT_EQ(ExitCodeForSingleCommandResponse("(error) Not connected"), 1);
  EXPECT_EQ(ExitCodeForSingleCommandResponse("(error) SERVER_DISCONNECTED: Server closed"), 1);
  EXPECT_EQ(ExitCodeForSingleCommandResponse("(error) SERVER_TIMEOUT: Server did not respond"), 1);
}

TEST_F(CliSingleCommandExitStatusTest, PayloadContainingDisconnectWordsStillExitsZero) {
  EXPECT_EQ(ExitCodeForSingleCommandResponse("OK DOC 1 note=\"SERVER_DISCONNECTED\""), 0);
  EXPECT_EQ(ExitCodeForSingleCommandResponse("OK RESULTS 1 SERVER_TIMEOUT"), 0);
}

TEST_F(CliSingleCommandExitStatusTest, DumpSaveWaitsForCompletion) {
  const LoopbackListener loopback = OpenLoopbackListener(1);
  ASSERT_GE(loopback.fd, 0);
  const int listener = loopback.fd;

  Config config;
  config.host = "127.0.0.1";
  config.port = loopback.port;
  config.timeout_ms = 1000;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  std::vector<std::string> requests;
  std::thread server([&]() {
    const int connection = accept(listener, nullptr, nullptr);
    if (connection >= 0) {
      timeval receive_timeout{};
      receive_timeout.tv_sec = 1;
      (void)setsockopt(connection, SOL_SOCKET, SO_RCVTIMEO, &receive_timeout, sizeof(receive_timeout));
      SuppressSigpipe(connection);
      constexpr std::array<std::string_view, 2> responses = {
          "OK DUMP_STARTED /tmp/cli-dump.dmp\r\n",
          "OK DUMP_STATUS\r\nstatus: COMPLETED\r\nfilepath: /tmp/cli-dump.dmp\r\nresult_filepath: "
          "/tmp/cli-dump.dmp\r\nEND\r\n",
      };
      for (const auto response : responses) {
        std::array<char, 256> request{};
        const auto received = recv(connection, request.data(), request.size(), 0);
        if (received <= 0) {
          break;
        }
        requests.emplace_back(request.data(), static_cast<size_t>(received));
        if (send(connection, response.data(), response.size(), kSendFlags) <= 0) {
          break;
        }
      }
      close(connection);
    }
    close(listener);
  });

  StdoutCapture capture;
  const int exit_code = client.RunSingleCommand("DUMP SAVE /tmp/cli-dump.dmp");
  server.join();

  EXPECT_EQ(exit_code, 0);
  EXPECT_NE(capture.GetOutput().find("Snapshot saved to: /tmp/cli-dump.dmp"), std::string::npos);
  ASSERT_EQ(requests.size(), 2U);
  EXPECT_EQ(requests[0], "DUMP SAVE /tmp/cli-dump.dmp\r\n");
  EXPECT_EQ(requests[1], "DUMP STATUS\r\n");
}

/**
 * @brief DUMP SAVE dispatches through client_->Save() (a typed call) rather
 * than the raw passthrough. SendCommand() rebuilds the wire form
 * "ERROR <code> <message>" for any error code below the client-code range, so
 * --wait-ready retries a server ERROR 6028 here like any other command's.
 */
TEST_F(CliSingleCommandExitStatusTest, DumpSaveErrorRetriesUnderWaitReady) {
  const LoopbackListener loopback = OpenLoopbackListener(1);
  ASSERT_GE(loopback.fd, 0);
  const int listener = loopback.fd;

  Config config;
  config.host = "127.0.0.1";
  config.port = loopback.port;
  config.timeout_ms = 1000;
  config.wait_ready = true;
  config.retry_count = 1;
  config.retry_interval = 0;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  std::vector<std::string> requests;
  std::thread server([&]() {
    const int connection = accept(listener, nullptr, nullptr);
    if (connection >= 0) {
      timeval receive_timeout{};
      receive_timeout.tv_sec = 1;
      (void)setsockopt(connection, SOL_SOCKET, SO_RCVTIMEO, &receive_timeout, sizeof(receive_timeout));
      SuppressSigpipe(connection);
      constexpr std::array<std::string_view, 2> responses = {
          "ERROR 6028 Server is loading, please try again later\r\n",
          "OK SAVED /tmp/cli-dump-retry.dmp\r\n",
      };
      for (const auto response : responses) {
        std::array<char, 256> request{};
        const auto received = recv(connection, request.data(), request.size(), 0);
        if (received <= 0) {
          break;
        }
        requests.emplace_back(request.data(), static_cast<size_t>(received));
        if (send(connection, response.data(), response.size(), kSendFlags) <= 0) {
          break;
        }
      }
      close(connection);
    }
    close(listener);
  });

  StdoutCapture capture;
  const int exit_code = client.RunSingleCommand("DUMP SAVE /tmp/cli-dump-retry.dmp");
  server.join();

  EXPECT_EQ(exit_code, 0);
  EXPECT_NE(capture.GetOutput().find("Snapshot saved to: /tmp/cli-dump-retry.dmp"), std::string::npos);
  ASSERT_EQ(requests.size(), 2U);
  EXPECT_EQ(requests[0], "DUMP SAVE /tmp/cli-dump-retry.dmp\r\n");
  EXPECT_EQ(requests[1], "DUMP SAVE /tmp/cli-dump-retry.dmp\r\n");
}

// =============================================================================
// Argument parsing simulation
// =============================================================================

class CliArgumentParsingTest : public ::testing::Test {};

TEST_F(CliArgumentParsingTest, NoArgsDefaultsToInteractive) {
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
  char arg0[] = "mygram-cli";
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays)
  char* argv[] = {arg0};

  ParseResult result = ParseArguments(1, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_TRUE(result.config.interactive);
  EXPECT_EQ(result.config.host, "127.0.0.1");
  EXPECT_EQ(result.config.port, 11016);
  EXPECT_TRUE(result.command_args.empty());
}

TEST_F(CliArgumentParsingTest, HostAndPortFlags) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-h";
  char arg2[] = "example.com";
  char arg3[] = "-p";
  char arg4[] = "12345";
  char* argv[] = {arg0, arg1, arg2, arg3, arg4};

  ParseResult result = ParseArguments(5, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_EQ(result.config.host, "example.com");
  EXPECT_EQ(result.config.port, 12345);
  EXPECT_TRUE(result.config.interactive);
}

TEST_F(CliArgumentParsingTest, RejectsOutOfRangePort) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-p";
  char arg2[] = "70000";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, RejectsNonNumericPort) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-p";
  char arg2[] = "abc";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, RejectsZeroPort) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-p";
  char arg2[] = "0";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, RejectsNegativePort) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-p";
  char arg2[] = "-5";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, RejectsTrailingGarbageInPort) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-p";
  char arg2[] = "80abc";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, MissingPortArgument) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-p";
  char* argv[] = {arg0, arg1};

  ParseResult result = ParseArguments(2, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, MissingHostArgument) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-h";
  char* argv[] = {arg0, arg1};

  ParseResult result = ParseArguments(2, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, SocketPathFlag) {
  char arg0[] = "mygram-cli";
  char arg1[] = "-s";
  char arg2[] = "/tmp/mygramdb.sock";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_EQ(result.config.socket_path, "/tmp/mygramdb.sock");
  EXPECT_TRUE(result.config.interactive);
}

TEST_F(CliArgumentParsingTest, RetryFlagAccepted) {
  char arg0[] = "mygram-cli";
  char arg1[] = "--retry";
  char arg2[] = "5";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_EQ(result.config.retry_count, 5);
}

TEST_F(CliArgumentParsingTest, TimeoutFlagsConfigureRequestAndConnectionDeadlines) {
  char arg0[] = "mygram-cli";
  char arg1[] = "--timeout";
  char arg2[] = "750";
  char arg3[] = "--connect-timeout";
  char arg4[] = "125";
  char* argv[] = {arg0, arg1, arg2, arg3, arg4};

  ParseResult result = ParseArguments(5, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_EQ(result.config.timeout_ms, 750U);
  EXPECT_EQ(result.config.connect_timeout_ms, 125U);
  EXPECT_EQ(result.config.dump_save_timeout_ms, 750U);
  EXPECT_EQ(result.config.dump_load_timeout_ms, 750U);
  EXPECT_EQ(result.config.dump_verify_timeout_ms, 750U);
  EXPECT_EQ(result.config.optimize_timeout_ms, 750U);
}

TEST_F(CliArgumentParsingTest, TimeoutFlagsRejectMissingZeroAndInvalidValues) {
  char arg0[] = "mygram-cli";
  char timeout[] = "--timeout";
  char connect_timeout[] = "--connect-timeout";
  char zero[] = "0";
  char invalid[] = "invalid";

  char* missing_timeout[] = {arg0, timeout};
  EXPECT_TRUE(ParseArguments(2, missing_timeout).exit_now);
  char* zero_timeout[] = {arg0, timeout, zero};
  EXPECT_TRUE(ParseArguments(3, zero_timeout).exit_now);
  char* missing_connect_timeout[] = {arg0, connect_timeout};
  EXPECT_TRUE(ParseArguments(2, missing_connect_timeout).exit_now);
  char* invalid_connect_timeout[] = {arg0, connect_timeout, invalid};
  EXPECT_TRUE(ParseArguments(3, invalid_connect_timeout).exit_now);
}

TEST_F(CliArgumentParsingTest, RetryFlagRejectsNegative) {
  char arg0[] = "mygram-cli";
  char arg1[] = "--retry";
  char arg2[] = "-1";
  char* argv[] = {arg0, arg1, arg2};

  ParseResult result = ParseArguments(3, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}

TEST_F(CliArgumentParsingTest, WaitReadyFlag) {
  char arg0[] = "mygram-cli";
  char arg1[] = "--wait-ready";
  char* argv[] = {arg0, arg1};

  ParseResult result = ParseArguments(2, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_TRUE(result.config.wait_ready);
  EXPECT_EQ(result.config.retry_count, 100);
}

TEST_F(CliArgumentParsingTest, WaitReadyRespectsExplicitRetryIndependentOfArgumentOrder) {
  char arg0[] = "mygram-cli";
  char wait_ready[] = "--wait-ready";
  char retry[] = "--retry";
  char retry_count[] = "5";

  char* wait_then_retry[] = {arg0, wait_ready, retry, retry_count};
  ParseResult result1 = ParseArguments(4, wait_then_retry);
  EXPECT_FALSE(result1.exit_now);
  EXPECT_TRUE(result1.config.wait_ready);
  EXPECT_EQ(result1.config.retry_count, 5);
  EXPECT_TRUE(result1.config.retry_count_explicit);

  char* retry_then_wait[] = {arg0, retry, retry_count, wait_ready};
  ParseResult result2 = ParseArguments(4, retry_then_wait);
  EXPECT_FALSE(result2.exit_now);
  EXPECT_TRUE(result2.config.wait_ready);
  EXPECT_EQ(result2.config.retry_count, 5);
  EXPECT_TRUE(result2.config.retry_count_explicit);
}

TEST_F(CliArgumentParsingTest, RetryIntervalFlagAcceptsZeroAndRejectsInvalidValues) {
  char arg0[] = "mygram-cli";
  char retry_interval[] = "--retry-interval";
  char zero[] = "0";
  char negative[] = "-1";

  char* valid[] = {arg0, retry_interval, zero};
  ParseResult valid_result = ParseArguments(3, valid);
  EXPECT_FALSE(valid_result.exit_now);
  EXPECT_EQ(valid_result.config.retry_interval, 0);

  char* missing[] = {arg0, retry_interval};
  EXPECT_TRUE(ParseArguments(2, missing).exit_now);
  char* invalid[] = {arg0, retry_interval, negative};
  EXPECT_TRUE(ParseArguments(3, invalid).exit_now);
}

TEST_F(CliArgumentParsingTest, SingleCommandModeSetsInteractiveFalse) {
  char arg0[] = "mygram-cli";
  char arg1[] = "SEARCH";
  char arg2[] = "articles";
  char arg3[] = "hello";
  char* argv[] = {arg0, arg1, arg2, arg3};

  ParseResult result = ParseArguments(4, argv);
  EXPECT_FALSE(result.exit_now);
  EXPECT_FALSE(result.config.interactive);
  ASSERT_EQ(result.command_args.size(), 3U);
  EXPECT_EQ(result.command_args[0], "SEARCH");
  EXPECT_EQ(result.command_args[1], "articles");
  EXPECT_EQ(result.command_args[2], "hello");
}

TEST_F(CliArgumentParsingTest, HelpFlagExits) {
  char arg0[] = "mygram-cli";
  char arg1[] = "--help";
  char* argv[] = {arg0, arg1};

  StdoutCapture capture;
  ParseResult result = ParseArguments(2, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 0);
  // Help text should mention key options
  std::string output = capture.GetOutput();
  EXPECT_NE(output.find("-h HOST"), std::string::npos);
  EXPECT_NE(output.find("-p PORT"), std::string::npos);
  EXPECT_NE(output.find("--retry"), std::string::npos);
  EXPECT_NE(output.find("--retry-interval"), std::string::npos);
  EXPECT_NE(output.find("--wait-ready"), std::string::npos);
  EXPECT_NE(output.find("--timeout"), std::string::npos);
  EXPECT_NE(output.find("--connect-timeout"), std::string::npos);
  EXPECT_NE(output.find("SEARCH app.articles hello"), std::string::npos);
}

TEST_F(CliArgumentParsingTest, VersionFlagExits) {
  char arg0[] = "mygram-cli";
  char arg1[] = "--version";
  char* argv[] = {arg0, arg1};

  StdoutCapture capture;
  ParseResult result = ParseArguments(2, argv);
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 0);
  EXPECT_NE(capture.GetOutput().find("mygram-cli"), std::string::npos);
}

// =============================================================================
// Single-command-mode argument joining preserves boolean expression text.
// =============================================================================

class CliJoinArgsTest : public ::testing::Test {};

TEST_F(CliJoinArgsTest, PreservesSimpleArgs) {
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "hello", "world"}), "SEARCH articles hello world");
}

TEST_F(CliJoinArgsTest, PreservesSpaceContainingExpressionArgs) {
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "hello world"}), "SEARCH articles hello world");
}

TEST_F(CliJoinArgsTest, PreservesEmbeddedQuotes) {
  EXPECT_EQ(JoinArgsForCommand({"SEARCH", "articles", "say \"hi\""}), "SEARCH articles say \"hi\"");
}

}  // namespace

TEST_F(CliArgumentParsingTest, RejectsEmptySocketPath) {
  // An empty path would silently fall back to TCP.
  std::array<std::string, 4> args = {"mygram-cli", "-s", "", "INFO"};
  std::array<char*, 4> argv = {args[0].data(), args[1].data(), args[2].data(), args[3].data()};
  StderrCapture capture;
  const auto result = ParseArguments(static_cast<int>(argv.size()), argv.data());
  EXPECT_TRUE(result.exit_now);
  EXPECT_EQ(result.exit_code, 1);
}
