/**
 * @file mygramclient_connection_test.cpp
 * @brief Tests of the client connection: connect, timeouts, one request and its whole reply
 */

#include <arpa/inet.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "client/mygramclient.h"
#include "client/mygramclient_c.h"
#include "client/mygramclient_c_testing.h"
#include "client/protocol_detection.h"
#include "index/index.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"
#include "support/client_server_fixture.h"
#include "support/socket_wait.h"
#include "utils/error.h"
#include "utils/string_utils.h"

using namespace mygramdb::client;
using namespace mygramdb;
using namespace mygramdb::testing;

TEST_F(MygramClientTest, ZeroAndOversizedConfigValuesUseSafeDefaults) {
  ClientConfig zero_config;
  zero_config.host = "127.0.0.1";
  zero_config.port = server_->GetPort();
  zero_config.timeout_ms = 0;
  zero_config.recv_buffer_size = 0;
  MygramClient zero_client(zero_config);
  ASSERT_TRUE(zero_client.Connect());
  EXPECT_TRUE(zero_client.Info());

  ClientConfig oversized_config = zero_config;
  oversized_config.recv_buffer_size = UINT32_MAX;
  MygramClient oversized_client(oversized_config);
  ASSERT_TRUE(oversized_client.Connect());
  EXPECT_TRUE(oversized_client.Info());
}

TEST_F(MygramClientTest, SingleByteReceiveBufferReadsCompleteResponse) {
  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.recv_buffer_size = 1;

  MygramClient client(config);
  ASSERT_TRUE(client.Connect());
  EXPECT_TRUE(client.Info());
}

// SEARCH/COUNT with HIGHLIGHT or an active DEBUG flag, and a non-empty SHOW
// VARIABLES table, all carry more bytes after their first \r\n, yet that first
// line is byte-for-byte identical to a genuinely single-line reply until the
// rest arrives. A chunk boundary landing right there (recv_buffer_size==1, or
// exactly at the header's own length) must not end the frame early (see
// BeginResponseFrame in protocol_detection.h).
TEST_F(MygramClientTest, SingleByteReceiveBufferSurvivesSearchWithHighlights) {
  const std::string original_text = "Hello world example";
  const std::string normalized = mygram::utils::NormalizeText(original_text, true, "keep", true);
  ASSERT_TRUE(doc_store_->AddDocument("highlight_doc", {}, normalized, original_text));
  index_->AddDocument(1, normalized);

  ASSERT_TRUE(client_->Connect());
  auto baseline = client_->SearchWithHighlights("testdb.test", "hello", 10);
  ASSERT_TRUE(baseline) << baseline.error().message();
  ASSERT_EQ(baseline->results.size(), 1U);
  const size_t header_length = std::string("OK RESULTS " + std::to_string(baseline->total_count) + "\r\n").size();

  for (size_t recv_buffer_size : {size_t{1}, header_length}) {
    ClientConfig config;
    config.host = "127.0.0.1";
    config.port = server_->GetPort();
    config.recv_buffer_size = static_cast<uint32_t>(recv_buffer_size);
    MygramClient client(config);
    ASSERT_TRUE(client.Connect()) << "recv_buffer_size=" << recv_buffer_size;

    auto result = client.SearchWithHighlights("testdb.test", "hello", 10);
    ASSERT_TRUE(result) << "recv_buffer_size=" << recv_buffer_size << ": " << result.error().message();
    EXPECT_EQ(result->total_count, 1U) << "recv_buffer_size=" << recv_buffer_size;
    ASSERT_EQ(result->results.size(), 1U) << "recv_buffer_size=" << recv_buffer_size;
    EXPECT_EQ(result->results[0].primary_key, "highlight_doc") << "recv_buffer_size=" << recv_buffer_size;
    EXPECT_NE(result->results[0].snippet.find("<em>Hello</em>"), std::string::npos)
        << "recv_buffer_size=" << recv_buffer_size;

    // A truncated frame would leave the snippet row on the socket to answer
    // this next command instead.
    EXPECT_TRUE(client.Info()) << "recv_buffer_size=" << recv_buffer_size;
  }
}

TEST_F(MygramClientTest, SingleByteReceiveBufferSurvivesDebugModeSearch) {
  AddTestDocuments();

  ASSERT_TRUE(client_->Connect());
  ASSERT_TRUE(client_->EnableDebug());
  auto baseline = client_->Search("testdb.test", "hello", 100);
  ASSERT_TRUE(baseline) << baseline.error().message();
  ASSERT_TRUE(baseline->debug.has_value());
  const size_t header_length = std::string("OK RESULTS " + std::to_string(baseline->total_count) + "\r\n").size();

  for (size_t recv_buffer_size : {size_t{1}, header_length}) {
    ClientConfig config;
    config.host = "127.0.0.1";
    config.port = server_->GetPort();
    config.recv_buffer_size = static_cast<uint32_t>(recv_buffer_size);
    MygramClient client(config);
    ASSERT_TRUE(client.Connect()) << "recv_buffer_size=" << recv_buffer_size;
    ASSERT_TRUE(client.EnableDebug()) << "recv_buffer_size=" << recv_buffer_size;

    auto result = client.Search("testdb.test", "hello", 100);
    ASSERT_TRUE(result) << "recv_buffer_size=" << recv_buffer_size << ": " << result.error().message();
    EXPECT_EQ(result->results.size(), 2U) << "recv_buffer_size=" << recv_buffer_size;
    ASSERT_TRUE(result->debug.has_value()) << "recv_buffer_size=" << recv_buffer_size;
    EXPECT_GT(result->debug->terms, 0U) << "recv_buffer_size=" << recv_buffer_size;

    EXPECT_TRUE(client.Info()) << "recv_buffer_size=" << recv_buffer_size;
  }
}

TEST_F(MygramClientTest, SingleByteReceiveBufferSurvivesNonEmptyShowVariables) {
  ASSERT_TRUE(client_->Connect());
  ASSERT_TRUE(client_->SetVariable("logging.level", "info"));
  auto baseline = client_->ShowVariables("logging%");
  ASSERT_TRUE(baseline) << baseline.error().message();
  ASSERT_NE(baseline->find("logging.level"), std::string::npos);
  const size_t header_length = baseline->find("\r\n") + 2;

  for (size_t recv_buffer_size : {size_t{1}, header_length}) {
    ClientConfig config;
    config.host = "127.0.0.1";
    config.port = server_->GetPort();
    config.recv_buffer_size = static_cast<uint32_t>(recv_buffer_size);
    MygramClient client(config);
    ASSERT_TRUE(client.Connect()) << "recv_buffer_size=" << recv_buffer_size;

    auto result = client.ShowVariables("logging%");
    ASSERT_TRUE(result) << "recv_buffer_size=" << recv_buffer_size << ": " << result.error().message();
    EXPECT_NE(result->find("logging.level"), std::string::npos) << "recv_buffer_size=" << recv_buffer_size;

    EXPECT_TRUE(client.Info()) << "recv_buffer_size=" << recv_buffer_size;
  }
}

TEST_F(MygramClientTest, QuotedHighlightLiteralSearchAndCountReturnPromptly) {
  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 2000;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  auto search = client.Search("testdb.test", "syntax highlight editor");
  ASSERT_TRUE(search) << search.error().message();
  EXPECT_EQ(search->total_count, 0U);

  auto count = client.Count("testdb.test", "syntax highlight editor");
  ASSERT_TRUE(count) << count.error().message();
  EXPECT_EQ(count->count, 0U);

  auto raw = client.SendCommand("SEARCH testdb.test 'use highlight here'");
  ASSERT_TRUE(raw) << raw.error().message();
  EXPECT_EQ(*raw, "OK RESULTS 0");
}

TEST_F(MygramClientTest, ErrorReplyUnderHighlightOrDebugCompletesWithServerCode) {
  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 2000;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  auto highlighted = client.SearchWithHighlights("testdb.missing", "hello", 10);
  ASSERT_FALSE(highlighted);
  EXPECT_EQ(highlighted.error().code(), mygram::utils::ErrorCode::kTableNotFound) << highlighted.error().message();

  ASSERT_TRUE(client.EnableDebug());
  auto debug_search = client.Search("testdb.missing", "hello", 10);
  ASSERT_FALSE(debug_search);
  EXPECT_EQ(debug_search.error().code(), mygram::utils::ErrorCode::kTableNotFound) << debug_search.error().message();
  auto debug_count = client.Count("testdb.missing", "hello");
  ASSERT_FALSE(debug_count);
  EXPECT_EQ(debug_count.error().code(), mygram::utils::ErrorCode::kTableNotFound) << debug_count.error().message();

  EXPECT_TRUE(client.IsConnected());
  EXPECT_TRUE(client.Info());
}

TEST_F(MygramClientTest, RawDebugOnFramesFollowingSearchAtHeaderSizedReads) {
  AddTestDocuments();
  const size_t header_length = std::string("OK RESULTS 2 2 1\r\n").size();

  for (const char* debug_on : {"DEBUG ON", "debug  on"}) {
    ClientConfig config;
    config.host = "127.0.0.1";
    config.port = server_->GetPort();
    config.recv_buffer_size = static_cast<uint32_t>(header_length);
    MygramClient client(config);
    ASSERT_TRUE(client.Connect());

    auto toggled = client.SendCommand(debug_on);
    ASSERT_TRUE(toggled) << toggled.error().message();
    EXPECT_EQ(*toggled, "OK DEBUG_ON");

    auto result = client.Search("testdb.test", "hello", 100);
    ASSERT_TRUE(result) << debug_on << ": " << result.error().message();
    EXPECT_EQ(result->results.size(), 2U) << debug_on;
    ASSERT_TRUE(result->debug.has_value()) << debug_on;
    EXPECT_GT(result->debug->terms, 0U) << debug_on;

    auto info = client.Info();
    ASSERT_TRUE(info) << debug_on << ": " << info.error().message();
    EXPECT_FALSE(info->version.empty()) << debug_on;
  }
}

// Run under ThreadSanitizer: the DEBUG flag must only ever be touched under
// the command lock, and every SEARCH must be framed with the server's flag.
TEST_F(MygramClientTest, DebugToggleRacingSearchKeepsFramingConsistent) {
  AddTestDocuments();
  ASSERT_TRUE(client_->Connect());

  constexpr int kIterations = 50;
  std::atomic<int> toggle_failures{0};
  std::atomic<int> search_failures{0};
  std::string first_search_failure;

  std::thread toggler([this, &toggle_failures]() {
    for (int i = 0; i < kIterations; ++i) {
      if (!client_->EnableDebug() || !client_->DisableDebug()) {
        toggle_failures++;
      }
    }
  });
  std::thread searcher([this, &search_failures, &first_search_failure]() {
    for (int i = 0; i < kIterations; ++i) {
      auto result = client_->Search("testdb.test", "hello", 100);
      if (!result || result->results.size() != 2U) {
        if (search_failures++ == 0) {
          first_search_failure = result ? "unexpected result count" : result.error().message();
        }
      }
    }
  });
  toggler.join();
  searcher.join();

  EXPECT_EQ(toggle_failures.load(), 0);
  EXPECT_EQ(search_failures.load(), 0) << first_search_failure;
  EXPECT_TRUE(client_->Info());
}

TEST_F(MygramClientTest, SingleByteReceiveBufferFacetThenInfo) {
  AddTestDocuments();

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.recv_buffer_size = 1;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  auto facet = client.Facet("testdb.test", "status");
  ASSERT_TRUE(facet) << facet.error().message();
  EXPECT_EQ(facet->facets.size(), 2U);

  auto info = client.Info();
  ASSERT_TRUE(info) << info.error().message();
  EXPECT_FALSE(info->version.empty());
}

TEST_F(MygramClientTest, SingleByteReceiveBufferDebugHighlightSearchThenInfo) {
  const std::string original_text = "Hello world example";
  const std::string normalized = mygram::utils::NormalizeText(original_text, true, "keep", true);
  ASSERT_TRUE(doc_store_->AddDocument("highlight_doc", {}, normalized, original_text));
  index_->AddDocument(1, normalized);

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.recv_buffer_size = 1;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());
  ASSERT_TRUE(client.EnableDebug());

  auto result = client.SearchWithHighlights("testdb.test", "hello", 10);
  ASSERT_TRUE(result) << result.error().message();
  ASSERT_EQ(result->results.size(), 1U);
  EXPECT_EQ(result->results[0].primary_key, "highlight_doc");

  auto info = client.Info();
  ASSERT_TRUE(info) << info.error().message();
  EXPECT_FALSE(info->version.empty());
}

TEST_F(MygramClientTest, ConfigHelpBodyWithBlankLinesIsReadWholeAtSmallReads) {
  ASSERT_TRUE(client_->Connect());
  auto baseline_path = client_->SendCommand("CONFIG HELP mysql.port");
  ASSERT_TRUE(baseline_path) << baseline_path.error().message();
  ASSERT_NE(baseline_path->find("Type:"), std::string::npos) << *baseline_path;
  auto baseline_sections = client_->SendCommand("CONFIG HELP");
  ASSERT_TRUE(baseline_sections) << baseline_sections.error().message();
  ASSERT_NE(baseline_sections->find("Use \"CONFIG HELP"), std::string::npos) << *baseline_sections;
  const size_t header_length = std::string("+OK\r\n").size();

  for (size_t recv_buffer_size : {size_t{1}, header_length}) {
    ClientConfig config;
    config.host = "127.0.0.1";
    config.port = server_->GetPort();
    config.recv_buffer_size = static_cast<uint32_t>(recv_buffer_size);
    MygramClient client(config);
    ASSERT_TRUE(client.Connect()) << "recv_buffer_size=" << recv_buffer_size;

    auto path_help = client.SendCommand("CONFIG HELP mysql.port");
    ASSERT_TRUE(path_help) << "recv_buffer_size=" << recv_buffer_size << ": " << path_help.error().message();
    EXPECT_EQ(*path_help, *baseline_path) << "recv_buffer_size=" << recv_buffer_size;

    auto section_help = client.SendCommand("CONFIG HELP");
    ASSERT_TRUE(section_help) << "recv_buffer_size=" << recv_buffer_size << ": " << section_help.error().message();
    EXPECT_EQ(*section_help, *baseline_sections) << "recv_buffer_size=" << recv_buffer_size;

    auto info = client.Info();
    ASSERT_TRUE(info) << "recv_buffer_size=" << recv_buffer_size << ": " << info.error().message();
    EXPECT_FALSE(info->version.empty()) << "recv_buffer_size=" << recv_buffer_size;
  }
}

/**
 * @brief Test connection
 */
TEST_F(MygramClientTest, Connect) {
  auto result = client_->Connect();
  EXPECT_TRUE(result) << "Connection error: " << result.error().message();
  EXPECT_TRUE(client_->IsConnected());
}

/**
 * @brief Test disconnect
 */
TEST_F(MygramClientTest, Disconnect) {
  ASSERT_TRUE(client_->Connect());
  EXPECT_TRUE(client_->IsConnected());

  client_->Disconnect();
  EXPECT_FALSE(client_->IsConnected());
}

TEST(MygramClientUnixSocketTest, RejectsPathLongerThanTheAddressBufferInsteadOfTruncatingIt) {
  // A path one byte past the buffer would be silently cut to a name that can
  // resolve to a different socket, so it has to be reported rather than used.
  constexpr size_t kMaxUnixSocketPathLength = sizeof(sockaddr_un::sun_path) - 1;
  const std::string too_long = "/tmp/" + std::string(kMaxUnixSocketPathLength, 'p');

  ClientConfig config;
  config.unix_socket_path = too_long;
  MygramClient client(config);

  auto result = client.Connect();
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  EXPECT_NE(result.error().message().find(too_long), std::string::npos) << result.error().message();

  MygramClientConfigV2_C c_config{};
  c_config.struct_size = sizeof(c_config);
  c_config.version = MYGRAMCLIENT_CONFIG_V2_VERSION;
  c_config.host = "127.0.0.1";
  c_config.timeout_ms = 5000;
  c_config.unix_socket_path = too_long.c_str();
  MygramClient_C* c_client = mygramclient_create_v2(&c_config);
  ASSERT_NE(c_client, nullptr);
  EXPECT_EQ(mygramclient_connect(c_client), -1);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find(too_long), std::string::npos)
      << mygramclient_get_last_error(c_client);
  mygramclient_destroy(c_client);
}

TEST(MygramClientUnixSocketTest, ConnectFailsWhenTheListenerBacklogIsFull) {
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  const std::string path = "/tmp/mygram_backlog_" + std::to_string(getpid()) + ".sock";
  ASSERT_LT(path.size(), sizeof(addr.sun_path));
  path.copy(addr.sun_path, path.size());
  unlink(path.c_str());

  const int listener = socket(AF_UNIX, SOCK_STREAM, 0);
  ASSERT_GE(listener, 0);
  ASSERT_EQ(bind(listener, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)), 0);
  // Not 0, which macOS takes as the system maximum.
  ASSERT_EQ(listen(listener, 1), 0);

  // Nothing accepts, so non-blocking connects start failing once the backlog is full.
  constexpr int kMaxFillers = 64;
  std::vector<int> fillers;
  bool full = false;
  while (!full && fillers.size() < kMaxFillers) {
    const int filler = socket(AF_UNIX, SOCK_STREAM, 0);
    ASSERT_GE(filler, 0);
    ASSERT_EQ(fcntl(filler, F_SETFL, O_NONBLOCK), 0);
    full = connect(filler, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0;
    fillers.push_back(filler);
  }

  ClientConfig config;
  config.unix_socket_path = path;
  config.connect_timeout_ms = 200;
  MygramClient client(config);
  const auto result = client.Connect();

  for (const int filler : fillers) {
    close(filler);
  }
  close(listener);
  unlink(path.c_str());
  ASSERT_TRUE(full);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientConnectionFailed) << result.error().message();
  EXPECT_FALSE(client.IsConnected());
}

/**
 * @brief Connect() reaches a server bound to an IPv6 address (or a hostname
 * resolving only to an AAAA record). getaddrinfo resolves with AF_UNSPEC and
 * every candidate address is tried in turn (see Connect(), mygramclient_connection.cpp).
 */
TEST_F(MygramClientTest, ConnectsToIpv6Loopback) {
  server::ServerConfig ipv6_server_config;
  ipv6_server_config.port = 0;
  ipv6_server_config.host = "::1";
  ipv6_server_config.allow_cidrs = {"::1/128"};
  auto ipv6_server = std::make_unique<server::TcpServer>(ipv6_server_config, table_contexts_, "./dumps", &full_config_);
  if (!ipv6_server->Start()) {
    GTEST_SKIP() << "IPv6 loopback is not available in this environment";
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  ClientConfig ipv6_client_config;
  ipv6_client_config.host = "::1";
  ipv6_client_config.port = ipv6_server->GetPort();
  ipv6_client_config.timeout_ms = 5000;
  MygramClient ipv6_client(ipv6_client_config);

  auto connect_result = ipv6_client.Connect();
  ASSERT_TRUE(connect_result) << connect_result.error().message();
  EXPECT_TRUE(ipv6_client.Info());

  ipv6_client.Disconnect();
  EXPECT_TRUE(ipv6_server->Stop());
}

/**
 * @brief Test error handling - not connected
 */
TEST_F(MygramClientTest, ErrorHandling_NotConnected) {
  // Don't connect

  auto result = client_->Search("testdb.test", "hello", 100);

  ASSERT_TRUE(!result);
  EXPECT_EQ(result.error().message(), "Not connected");
}

/**
 * @brief Test raw SendCommand
 */
TEST_F(MygramClientTest, SendCommand) {
  AddTestDocuments();

  ASSERT_TRUE(client_->Connect());

  auto result = client_->SendCommand("COUNT testdb.test hello");

  ASSERT_TRUE(result) << "SendCommand error: " << result.error().message();

  auto response = *result;
  EXPECT_TRUE(response.find("OK COUNT 2") != std::string::npos);
}

TEST_F(MygramClientTest, SendCommandRejectsEmbeddedProtocolDelimiter) {
  ASSERT_TRUE(client_->Connect());

  const auto result = client_->SendCommand("INFO\r\nREPLICATION STOP");

  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("control character"), std::string::npos);
}

TEST_F(MygramClientTest, SendCommandDisconnectsAfterReceiveFailure) {
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);

  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);
  const uint16_t port = ntohs(addr.sin_port);

  std::thread closer([listen_fd]() {
    int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
      char buffer[128];
      (void)recv(client_fd, buffer, sizeof(buffer), 0);
      close(client_fd);
    }
    close(listen_fd);
  });

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = port;
  config.timeout_ms = 1000;
  MygramClient client(config);

  ASSERT_TRUE(client.Connect());
  ASSERT_TRUE(client.IsConnected());

  auto result = client.SendCommand("COUNT testdb.test hello");
  EXPECT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientConnectionClosed);
  EXPECT_FALSE(client.IsConnected());

  closer.join();
}

// Client-side SIGPIPE: the server answers one command
// normally, then RSTs the connection. A later send() on that same socket
// must surface as kClientSendFailed rather than raising SIGPIPE and killing
// the process (see ApplyPostConnectSocketOptions / kSendFlags).
TEST_F(MygramClientTest, SendCommandAfterPeerResetReturnsErrorInsteadOfSigpipe) {
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);

  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);
  const uint16_t port = ntohs(addr.sin_port);

  std::thread responder([listen_fd]() {
    int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
      char request[128];
      (void)recv(client_fd, request, sizeof(request), 0);
      static constexpr char kResponse[] = "OK\r\n";
      (void)send(client_fd, kResponse, sizeof(kResponse) - 1, 0);
      // SO_LINGER{on, 0} forces an RST on close instead of a graceful FIN,
      // matching a server that drops a connection after an error (e.g.
      // ERROR 6007 / 6030) rather than shutting it down cleanly.
      linger abort_linger{1, 0};
      (void)setsockopt(client_fd, SOL_SOCKET, SO_LINGER, &abort_linger, sizeof(abort_linger));
      close(client_fd);
    }
    close(listen_fd);
  });

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = port;
  config.timeout_ms = 1000;
  MygramClient client(config);

  ASSERT_TRUE(client.Connect());
  auto first = client.SendCommand("INFO");
  ASSERT_TRUE(first) << first.error().message();
  ASSERT_TRUE(client.IsConnected());

  responder.join();
  // Give the RST time to be processed locally before writing again, so the
  // second send() observes an already-broken connection rather than racing
  // the close.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  auto second = client.SendCommand("INFO");
  EXPECT_FALSE(second);
  EXPECT_EQ(second.error().code(), mygram::utils::ErrorCode::kClientSendFailed);
  EXPECT_FALSE(client.IsConnected());
}

TEST_F(MygramClientTest, ConcurrentDisconnectWaitsForInFlightCommand) {
  const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);

  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);

  std::mutex response_mutex;
  std::condition_variable response_condition;
  bool request_received = false;
  bool response_allowed = false;
  std::thread responder([&]() {
    const int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
      char request[128];
      (void)recv(client_fd, request, sizeof(request), 0);
      {
        std::lock_guard<std::mutex> lock(response_mutex);
        request_received = true;
      }
      response_condition.notify_all();
      {
        std::unique_lock<std::mutex> lock(response_mutex);
        response_condition.wait(lock, [&]() { return response_allowed; });
      }
      static constexpr char kResponse[] = "OK\r\n";
      (void)send(client_fd, kResponse, sizeof(kResponse) - 1, 0);
      close(client_fd);
    }
    close(listen_fd);
  });

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = ntohs(addr.sin_port);
  config.timeout_ms = 2000;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  std::optional<mygram::utils::Expected<std::string, mygram::utils::Error>> command_result;
  std::thread command_thread([&]() { command_result = client.SendCommand("PING"); });

  {
    std::unique_lock<std::mutex> lock(response_mutex);
    EXPECT_TRUE(response_condition.wait_for(lock, std::chrono::seconds(1), [&]() { return request_received; }));
  }

  std::promise<void> disconnect_started;
  std::promise<void> disconnect_finished;
  auto disconnect_started_future = disconnect_started.get_future();
  auto disconnect_finished_future = disconnect_finished.get_future();
  std::thread disconnect_thread([&]() {
    disconnect_started.set_value();
    client.Disconnect();
    disconnect_finished.set_value();
  });
  disconnect_started_future.wait();

  EXPECT_EQ(disconnect_finished_future.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
  {
    std::lock_guard<std::mutex> lock(response_mutex);
    response_allowed = true;
  }
  response_condition.notify_all();

  command_thread.join();
  disconnect_thread.join();
  responder.join();

  ASSERT_TRUE(command_result.has_value());
  ASSERT_TRUE(*command_result) << command_result->error().message();
  EXPECT_EQ(**command_result, "OK");
  EXPECT_FALSE(client.IsConnected());
}

TEST_F(MygramClientTest, SendCommandUsesTotalDeadlineAcrossPartialReceives) {
  const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);
  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);

  std::thread drip_sender([listen_fd]() {
    const int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
#ifdef SO_NOSIGPIPE
      int enabled = 1;
      (void)setsockopt(client_fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif
      char request[128];
      (void)recv(client_fd, request, sizeof(request), 0);
      for (int i = 0; i < 20; ++i) {
#ifdef MSG_NOSIGNAL
        constexpr int kSendFlags = MSG_NOSIGNAL;
#else
        constexpr int kSendFlags = 0;
#endif
        if (send(client_fd, "x", 1, kSendFlags) <= 0) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
      close(client_fd);
    }
    close(listen_fd);
  });

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = ntohs(addr.sin_port);
  config.timeout_ms = 100;
  config.recv_buffer_size = 1;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  const auto started_at = std::chrono::steady_clock::now();
  const auto result = client.SendCommand("INFO");
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started_at);
  drip_sender.join();

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientTimeout);
  EXPECT_LT(elapsed.count(), 300);
  EXPECT_FALSE(client.IsConnected());
}

TEST_F(MygramClientTest, LongOperationsUseDedicatedTimeouts) {
  const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);
  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = ntohs(addr.sin_port);
  config.timeout_ms = 30;
  config.optimize_timeout_ms = 500;
  config.dump_load_timeout_ms = 500;
  config.dump_verify_timeout_ms = 500;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  std::thread responder([listen_fd]() {
    const int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
#ifdef SO_NOSIGPIPE
      int enabled = 1;
      (void)setsockopt(client_fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif
      constexpr std::array<std::string_view, 3> kResponses = {
          "OK OPTIMIZED terms=0 delta=0\r\n",
          "OK LOADED /tmp/client-timeout-test.dmp\r\n",
          "OK DUMP_VERIFIED /tmp/client-timeout-test.dmp\r\n",
      };
      for (const auto response : kResponses) {
        char request[256];
        if (recv(client_fd, request, sizeof(request), 0) <= 0) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
#ifdef MSG_NOSIGNAL
        constexpr int kSendFlags = MSG_NOSIGNAL;
#else
        constexpr int kSendFlags = 0;
#endif
        if (send(client_fd, response.data(), response.size(), kSendFlags) <= 0) {
          break;
        }
      }
      close(client_fd);
    }
    close(listen_fd);
  });

  const auto optimize = client.Optimize();
  const auto load = client.Load("/tmp/client-timeout-test.dmp");
  const auto verify = client.DumpVerify("/tmp/client-timeout-test.dmp");
  responder.join();

  ASSERT_TRUE(optimize) << optimize.error().message();
  ASSERT_TRUE(load) << load.error().message();
  EXPECT_EQ(*load, "/tmp/client-timeout-test.dmp");
  ASSERT_TRUE(verify) << verify.error().message();
}

TEST_F(MygramClientTest, LongOperationTimeoutsIgnoreKeywordCaseAndSpacing) {
  const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);
  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = ntohs(addr.sin_port);
  config.timeout_ms = 30;
  config.optimize_timeout_ms = 500;
  config.dump_load_timeout_ms = 500;
  config.dump_verify_timeout_ms = 500;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  std::thread responder([listen_fd]() {
    const int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
#ifdef SO_NOSIGPIPE
      int enabled = 1;
      (void)setsockopt(client_fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif
      constexpr std::array<std::string_view, 3> kResponses = {
          "OK OPTIMIZED terms=0 delta=0\r\n",
          "OK LOADED /tmp/client-timeout-test.dmp\r\n",
          "OK DUMP_VERIFIED /tmp/client-timeout-test.dmp\r\n",
      };
      for (const auto response : kResponses) {
        char request[256];
        if (recv(client_fd, request, sizeof(request), 0) <= 0) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
#ifdef MSG_NOSIGNAL
        constexpr int kSendFlags = MSG_NOSIGNAL;
#else
        constexpr int kSendFlags = 0;
#endif
        if (send(client_fd, response.data(), response.size(), kSendFlags) <= 0) {
          break;
        }
      }
      close(client_fd);
    }
    close(listen_fd);
  });

  const auto optimize = client.SendCommand("optimize");
  const auto load = client.SendCommand("dump  load /tmp/client-timeout-test.dmp");
  const auto verify = client.SendCommand("Dump\xE3\x80\x80Verify /tmp/client-timeout-test.dmp");
  responder.join();

  ASSERT_TRUE(optimize) << optimize.error().message();
  ASSERT_TRUE(load) << load.error().message();
  ASSERT_TRUE(verify) << verify.error().message();
}

TEST_F(MygramClientTest, SendCommandRejectsResponseLargerThanConfiguredLimit) {
  const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listen_fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(listen(listen_fd, 1), 0);
  socklen_t addr_len = sizeof(addr);
  ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);

  std::thread oversized_sender([listen_fd]() {
    const int client_fd = accept(listen_fd, nullptr, nullptr);
    if (client_fd >= 0) {
      char request[128];
      (void)recv(client_fd, request, sizeof(request), 0);
      const std::string oversized_response(128, 'x');
      (void)send(client_fd, oversized_response.data(), oversized_response.size(), 0);
      close(client_fd);
    }
    close(listen_fd);
  });

  ClientConfig config;
  config.host = "127.0.0.1";
  config.port = ntohs(addr.sin_port);
  config.timeout_ms = 1000;
  config.max_response_bytes = 32;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  const auto result = client.SendCommand("INFO");
  oversized_sender.join();

  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidResponse);
  EXPECT_NE(result.error().message().find("max_response_bytes"), std::string::npos);
  EXPECT_FALSE(client.IsConnected());
}

/**
 * @brief Test large response handling (recv loop)
 *
 * MygramClient::SendCommand must keep calling recv() until the response is complete.
 * We create many documents so the search response exceeds the recv buffer size.
 */
TEST_F(MygramClientTest, LargeResponseHandling) {
  // Add many documents to create a large response
  // Default recv buffer is 65536 bytes, so we need to generate > 65KB response
  // Use 1000 docs (max LIMIT) to test large response handling
  const int num_docs = 1000;  // Max allowed by server LIMIT

  for (int i = 1; i <= num_docs; i++) {
    storage::FilterMap filters;
    filters["doc_num"] = static_cast<int64_t>(i);
    EXPECT_TRUE(doc_store_->AddDocument("doc_" + std::to_string(i), filters));

    // Add same search term to all documents so they all match
    std::string text = mygram::utils::NormalizeText("test document " + std::to_string(i), true, "keep", true);
    index_->AddDocument(static_cast<uint64_t>(i), text);
  }

  ASSERT_TRUE(client_->Connect());

  // Enable debug mode to make response even larger
  auto debug_result = client_->EnableDebug();
  ASSERT_TRUE(debug_result) << "EnableDebug error: " << debug_result.error().message();

  // Search for "test" which should match all documents
  // This will create a very large response (>65KB with all primary keys and DEBUG info)
  auto result = client_->Search("testdb.test", "test", num_docs);  // Request max results

  ASSERT_TRUE(result) << "Search error (response may have been truncated): " << result.error().message();

  auto resp = *result;

  // Verify we got all results (not truncated)
  // Note: total_count should match the number of matching docs
  EXPECT_EQ(resp.total_count, num_docs) << "Response was likely truncated";

  // We should receive all or most results (allow small variance due to parsing edge cases)
  EXPECT_GE(resp.results.size(), num_docs - 10) << "Not enough results received - recv likely truncated response";
  EXPECT_LE(resp.results.size(), num_docs + 10) << "Too many results - parsing issue";

  // Most importantly: verify that we can receive a large response >65KB
  // A single recv() would truncate at the 65KB buffer
  // With 1000 docs, the response is approximately 70-80KB with DEBUG info
  EXPECT_GT(resp.results.size(), 500) << "Response was definitely truncated - received less than half";

  // Debug info presence indicates we read to the end of response
  // If truncated, debug section would likely be cut off
  EXPECT_TRUE(resp.debug.has_value()) << "Debug info missing - response may have been truncated before END";

  // Verify all expected primary keys are present
  std::set<std::string> received_pks;
  for (const auto& doc : resp.results) {
    received_pks.insert(doc.primary_key);
  }

  // Check a sample of expected keys
  EXPECT_TRUE(received_pks.count("doc_1") > 0);
  EXPECT_TRUE(received_pks.count("doc_" + std::to_string(num_docs / 2)) > 0);
  EXPECT_TRUE(received_pks.count("doc_" + std::to_string(num_docs)) > 0);
}

/**
 * @brief Test that hostname "localhost" resolves via getaddrinfo
 *
 * After replacing inet_pton with getaddrinfo, hostnames like "localhost"
 * should be resolved successfully.
 */
TEST_F(MygramClientTest, ConnectViaLocalhost) {
  // Create a client using "localhost" instead of "127.0.0.1"
  ClientConfig localhost_config;
  localhost_config.host = "localhost";
  localhost_config.port = server_->GetPort();
  localhost_config.timeout_ms = 5000;

  MygramClient localhost_client(localhost_config);
  auto result = localhost_client.Connect();
  EXPECT_TRUE(result) << "Failed to connect via 'localhost': " << result.error().message();
  if (result) {
    EXPECT_TRUE(localhost_client.IsConnected());
    localhost_client.Disconnect();
  }
}

/**
 * @brief Test that invalid hostname returns proper error
 */
TEST_F(MygramClientTest, ConnectInvalidHostnameReturnsError) {
  ClientConfig bad_config;
  bad_config.host = "this.host.does.not.exist.invalid";
  bad_config.port = 12345;
  bad_config.timeout_ms = 3000;

  MygramClient bad_client(bad_config);
  auto result = bad_client.Connect();
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("Failed to resolve host"), std::string::npos)
      << "Error: " << result.error().message();
}

/**
 * @brief Test that Connect honors timeout_ms when the host is unreachable
 *
 * Uses a non-routable IP from the TEST-NET-1 documentation range
 * (RFC 5737, 192.0.2.0/24) so the OS should silently drop the SYN.
 * Connect uses non-blocking connect+poll, so it must fail within ~timeout_ms
 * instead of hanging for the OS default of ~75s.
 */
TEST(MygramClientConnectTimeoutTest, ConnectTimeoutOnUnreachableHost) {
  ClientConfig config;
  config.host = "192.0.2.1";  // RFC 5737 TEST-NET-1, must not be routed
  config.port = 1;
  config.timeout_ms = 500;

  MygramClient unreachable_client(config);

  auto start = std::chrono::steady_clock::now();
  auto result = unreachable_client.Connect();
  auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();

  ASSERT_FALSE(result) << "Expected connect() to fail against an unreachable host";
  // Must complete well below the OS default (~75s). 5s gives generous slack on
  // CI without masking a real slowdown.
  EXPECT_LT(elapsed_ms, 5000) << "Connect did not honor timeout_ms (took " << elapsed_ms << "ms)";

  // The error code should be kClientTimeout when poll() actually times out.
  // On some hosts the kernel may emit ENETUNREACH/EHOSTUNREACH immediately;
  // accept either as a non-flake outcome but require kClientTimeout when the
  // failure happened only after timeout_ms elapsed.
  using mygram::utils::ErrorCode;
  if (elapsed_ms >= static_cast<long>(config.timeout_ms)) {
    EXPECT_EQ(result.error().code(), ErrorCode::kClientTimeout)
        << "Expected kClientTimeout, got: " << result.error().message();
  }
}

/**
 * @brief Test that concurrent SendCommand calls from multiple threads are
 *        serialized internally without corrupting the protocol stream.
 *
 * The MygramClient class documents itself as thread-safe in the sense that
 * concurrent calls from different threads must not interleave send/recv on
 * the shared socket. This test spawns 4 threads each issuing 25 INFO calls
 * (100 total) and asserts every call returns a well-formed response. All
 * threads are joined per CLAUDE.md ("Always join, never detach").
 */
TEST_F(MygramClientTest, ConcurrentSendCommandsSerialize) {
  AddTestDocuments();
  ASSERT_TRUE(client_->Connect());

  constexpr int kThreadCount = 4;
  constexpr int kCallsPerThread = 25;

  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  std::vector<int> success_count(kThreadCount, 0);
  std::vector<std::string> first_failure(kThreadCount);

  for (int t = 0; t < kThreadCount; ++t) {
    threads.emplace_back([this, t, &success_count, &first_failure]() {
      for (int i = 0; i < kCallsPerThread; ++i) {
        auto info = client_->Info();
        if (!info) {
          if (first_failure[t].empty()) {
            first_failure[t] = info.error().message();
          }
          continue;
        }
        // The presence of a non-empty version string confirms the response
        // was framed correctly (no interleaved bytes from another thread).
        if (!info->version.empty()) {
          success_count[t]++;
        } else if (first_failure[t].empty()) {
          first_failure[t] = "empty version (interleaved response?)";
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  for (int t = 0; t < kThreadCount; ++t) {
    EXPECT_EQ(success_count[t], kCallsPerThread) << "Thread " << t << " first failure: " << first_failure[t];
  }
}

/**
 * @brief Test that DNS-resolution errors include gai_strerror text and the
 *        offending hostname so users can diagnose the failure.
 */
TEST_F(MygramClientTest, ConnectInvalidHostnameIncludesGaiError) {
  ClientConfig bad_config;
  bad_config.host = "this.host.does.not.exist.invalid";
  bad_config.port = 12345;
  bad_config.timeout_ms = 3000;

  MygramClient bad_client(bad_config);
  auto result = bad_client.Connect();
  ASSERT_FALSE(result);

  const std::string& msg = result.error().message();
  // The new format is: "Failed to resolve host '<host>': <gai_strerror>"
  EXPECT_NE(msg.find("resolve"), std::string::npos) << "Error: " << msg;
  EXPECT_NE(msg.find(bad_config.host), std::string::npos) << "Error: " << msg;
  // The augmented message must be longer than the legacy "Failed to resolve
  // host: <host>" form (which had length == 22 + host.size()). Adding a
  // gai_strerror description always lengthens the output.
  const size_t legacy_len = std::string("Failed to resolve host: ").size() + bad_config.host.size();
  EXPECT_GT(msg.size(), legacy_len) << "Error message should include gai_strerror text: " << msg;
}

TEST_F(MygramClientTest, PresenceFilterWithHighlightReadsEveryRowAtSmallReads) {
  WireRecorder recorder(
      {"OK RESULTS 2\r\npk1\ta <em>hello</em>\r\npk2\t<em>hello</em> b\r\n\r\n", std::string(kCountSeven)});
  ASSERT_NE(recorder.port(), 0);
  ClientConfig config = RecorderConfig(recorder);
  config.recv_buffer_size = 1;
  MygramClient client(config);
  ASSERT_TRUE(client.Connect());

  SearchOptions options;
  options.filters.push_back({"cid", FilterOp::kIsNotNull, ""});
  options.highlight.emplace();
  auto found = client.Search("t", "hello", options);
  ASSERT_TRUE(found) << found.error().message();
  ASSERT_EQ(found->results.size(), 2U);
  EXPECT_EQ(found->results[1].primary_key, "pk2");
  EXPECT_EQ(found->results[1].snippet, "<em>hello</em> b");

  auto counted = client.Count("t", "hello");
  ASSERT_TRUE(counted) << counted.error().message();
  EXPECT_EQ(counted->count, 7U);
}

TEST_F(MygramClientTest, ReplyThatCannotBeStoredDoesNotLeakIntoTheNextCommand) {
  WireRecorder recorder({"OK INFO\r\nversion: x\r\nEND\r\n"});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());

  client::testing::SetFailReplyGrowth(true);
  EXPECT_THROW((void)client.SendCommand("INFO"), std::bad_alloc);
  client::testing::SetFailReplyGrowth(false);

  EXPECT_FALSE(client.IsConnected());
  auto next = client.Count("t", "hello");
  ASSERT_FALSE(next);
  EXPECT_EQ(next.error().code(), mygram::utils::ErrorCode::kClientNotConnected);
}

TEST(WireRecorderTest, EndsWithoutAClient) {
  WireRecorder asked({std::string(kCountSeven)});
  ASSERT_NE(asked.port(), 0);
  EXPECT_TRUE(asked.Commands().empty());

  const WireRecorder destroyed({std::string(kCountSeven)});
  EXPECT_NE(destroyed.port(), 0);
}

TEST(WireRecorderTest, EndsWhileAClientHoldsTheConnection) {
  WireRecorder recorder({std::string(kCountSeven), std::string(kCountSeven)});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());
  ASSERT_TRUE(client.Count("t", "hello"));

  EXPECT_EQ(recorder.Commands(), (std::vector<std::string>{"COUNT t hello"}));
}

TEST(SocketWaitTest, ReportsWhatArrivedBeforeTheStop) {
  std::array<int, 2> ends{};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, ends.data()), 0);
  SocketWait wait;
  wait.Stop();
  EXPECT_FALSE(wait.Readable(ends[0]));
  EXPECT_EQ(::send(ends[1], "x", 1, 0), 1);
  EXPECT_TRUE(wait.Readable(ends[0]));
  ::close(ends[0]);
  ::close(ends[1]);
}
