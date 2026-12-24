/**
 * @file mygramclient_c_test.cpp
 * @brief Tests of the C API: handle, errors and administration
 */

#include "client/mygramclient_c.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "client/mygramclient_c_testing.h"
#include "index/index.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"
#include "support/client_server_fixture.h"
#include "utils/error.h"

using namespace mygramdb::client;
using namespace mygramdb;
using namespace mygramdb::testing;

TEST_F(MygramClientTest, CApiV2SupportsUnixSocketAndShorterKnownStruct) {
  AddTestDocuments();
  const auto socket_path =
      std::filesystem::temp_directory_path() / ("mygramclient_c_v2_" + std::to_string(::getpid()) + ".sock");
  server::ServerConfig uds_config;
  uds_config.unix_socket_path = socket_path.string();
  uds_config.port = 0;
  auto uds_server = std::make_unique<server::TcpServer>(uds_config, table_contexts_);
  ASSERT_TRUE(uds_server->Start());

  MygramClientConfigV2_C config{};
  config.struct_size = sizeof(config);
  config.version = MYGRAMCLIENT_CONFIG_V2_VERSION;
  config.host = "invalid.invalid";
  config.timeout_ms = 5000;
  config.unix_socket_path = socket_path.c_str();
  config.dump_save_timeout_ms = 700000;
  MygramClient_C* uds_client = mygramclient_create_v2(&config);
  ASSERT_NE(uds_client, nullptr);
  ASSERT_EQ(mygramclient_connect(uds_client), 0) << mygramclient_get_last_error(uds_client);
  mygramclient_destroy(uds_client);
  ASSERT_TRUE(uds_server->Stop());

  MygramClientConfigV2_C short_config{};
  short_config.struct_size = offsetof(MygramClientConfigV2_C, unix_socket_path);
  short_config.version = MYGRAMCLIENT_CONFIG_V2_VERSION;
  short_config.host = "127.0.0.1";
  short_config.port = server_->GetPort();
  short_config.timeout_ms = 5000;
  short_config.unix_socket_path = "/must/be/ignored/by/older/size";
  MygramClient_C* tcp_client = mygramclient_create_v2(&short_config);
  ASSERT_NE(tcp_client, nullptr);
  ASSERT_EQ(mygramclient_connect(tcp_client), 0) << mygramclient_get_last_error(tcp_client);
  mygramclient_destroy(tcp_client);
}

TEST(MygramClientCApiV2Test, RejectsStructSizeOnlyPrefixWithoutReadingPastAllocation) {
  alignas(uint32_t) std::array<std::byte, sizeof(uint32_t)> storage{};
  const uint32_t caller_size = sizeof(uint32_t);
  std::memcpy(storage.data(), &caller_size, sizeof(caller_size));
  const auto* short_config = reinterpret_cast<const MygramClientConfigV2_C*>(storage.data());
  EXPECT_EQ(mygramclient_create_v2(short_config), nullptr);
}

TEST(MygramClientCApiV2Test, RejectsUnsupportedConfigVersion) {
  MygramClientConfigV2_C config{};
  config.struct_size = sizeof(config);
  config.version = MYGRAMCLIENT_CONFIG_V2_VERSION + 1;
  config.host = "127.0.0.1";
  EXPECT_EQ(mygramclient_create_v2(&config), nullptr);
}

/**
 * @brief Test C API mygramclient_send_command
 */
TEST_F(MygramClientTest, CApiSendCommand) {
  AddTestDocuments();

  // Create C API client
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  // Connect
  int connect_result = mygramclient_connect(c_client);
  ASSERT_EQ(connect_result, 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  // Test send_command with COUNT
  char* response = nullptr;
  int result = mygramclient_send_command(c_client, "COUNT testdb.test hello", &response);
  ASSERT_EQ(result, 0) << "SendCommand error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK COUNT 2") != std::string::npos);
  mygramclient_free_string(response);

  // Test send_command with INFO
  response = nullptr;
  result = mygramclient_send_command(c_client, "INFO", &response);
  ASSERT_EQ(result, 0) << "SendCommand error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK INFO") != std::string::npos);
  mygramclient_free_string(response);

  // Test send_command with invalid command
  response = nullptr;
  result = mygramclient_send_command(c_client, "INVALID_COMMAND", &response);
  ASSERT_EQ(result, 0);  // Command sent successfully, but response is ERROR
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("ERROR") != std::string::npos);
  mygramclient_free_string(response);

  response = nullptr;
  result = mygramclient_send_command(c_client, "INFO\r\nREPLICATION STOP", &response);
  EXPECT_EQ(result, -1);
  EXPECT_EQ(response, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("control character"), std::string::npos);

  // Cleanup
  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiGetPreservesStringFilterValuesWithSpaces) {
  storage::FilterMap filters;
  filters["display_name"] = std::string("Alice Smith");
  EXPECT_TRUE(doc_store_->AddDocument("space_doc", filters));
  index_->AddDocument(1, "hello");

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramDocument_C* doc = nullptr;
  ASSERT_EQ(mygramclient_get(c_client, "testdb.test", "space_doc", &doc), 0)
      << "Get error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(doc, nullptr);
  ASSERT_STREQ(doc->primary_key, "space_doc");
  ASSERT_EQ(doc->field_count, 1u);
  EXPECT_STREQ(doc->field_keys[0], "display_name");
  EXPECT_STREQ(doc->field_values[0], "Alice Smith");

  mygramclient_free_document(doc);
  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSaveAndLoadUseDumpCommands) {
  AddTestDocuments();
  std::filesystem::create_directories("dumps");

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  const std::string dump_name =
      "c_api_save_load_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".dmp";

  char* saved_path = nullptr;
  ASSERT_EQ(mygramclient_save(c_client, dump_name.c_str(), &saved_path), 0)
      << "Save error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(saved_path, nullptr);
  std::string saved_path_str(saved_path);
  EXPECT_NE(saved_path_str.find(dump_name), std::string::npos);
  mygramclient_free_string(saved_path);

  char* dump_response = nullptr;
  ASSERT_EQ(mygramclient_dump_info(c_client, saved_path_str.c_str(), &dump_response), 0)
      << "DUMP INFO error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(dump_response, nullptr);
  EXPECT_TRUE(std::string(dump_response).find("OK DUMP_INFO") == 0) << dump_response;
  mygramclient_free_string(dump_response);

  dump_response = nullptr;
  ASSERT_EQ(mygramclient_dump_verify(c_client, saved_path_str.c_str(), &dump_response), 0)
      << "DUMP VERIFY error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(dump_response, nullptr);
  EXPECT_TRUE(std::string(dump_response).find("OK DUMP_VERIFIED") == 0) << dump_response;
  mygramclient_free_string(dump_response);

  index_->Clear();
  doc_store_->Clear();

  char* loaded_path = nullptr;
  ASSERT_EQ(mygramclient_load(c_client, saved_path_str.c_str(), &loaded_path), 0)
      << "Load error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(loaded_path, nullptr);
  EXPECT_NE(std::string(loaded_path).find(dump_name), std::string::npos);
  mygramclient_free_string(loaded_path);

  char* response = nullptr;
  ASSERT_EQ(mygramclient_send_command(c_client, "COUNT testdb.test hello", &response), 0)
      << "COUNT error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK COUNT 2") == 0) << response;
  mygramclient_free_string(response);

  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiTypedAdminWrappersUseProtocolCommands) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  EXPECT_EQ(mygramclient_is_connected(c_client), 0);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);
  EXPECT_EQ(mygramclient_is_connected(c_client), 1);

  MygramServerInfo_C* info = nullptr;
  ASSERT_EQ(mygramclient_info(c_client, &info), 0) << "INFO error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(info, nullptr);
  EXPECT_NE(info->version, nullptr);
  ASSERT_EQ(info->table_count, 1u);
  ASSERT_NE(info->tables, nullptr);
  EXPECT_NE(info->tables[0], nullptr);
  EXPECT_STREQ(info->tables[0], "testdb.test");
  mygramclient_free_server_info(info);
  mygramclient_free_server_info(nullptr);

  char* config_response = nullptr;
  ASSERT_EQ(mygramclient_get_config(c_client, &config_response), 0)
      << "CONFIG error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(config_response, nullptr);
  EXPECT_NE(std::string(config_response).find("test"), std::string::npos);
  mygramclient_free_string(config_response);

  ASSERT_EQ(mygramclient_debug_on(c_client), 0) << "DEBUG ON error: " << mygramclient_get_last_error(c_client);
  ASSERT_EQ(mygramclient_debug_off(c_client), 0) << "DEBUG OFF error: " << mygramclient_get_last_error(c_client);

  ASSERT_EQ(mygramclient_set_variable(c_client, "logging.level", "info"), 0)
      << "SET error: " << mygramclient_get_last_error(c_client);

  char* response = nullptr;
  ASSERT_EQ(mygramclient_show_variables(c_client, "logging%", &response), 0)
      << "SHOW VARIABLES error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_NE(std::string(response).find("logging.level"), std::string::npos);
  mygramclient_free_string(response);

  response = nullptr;
  ASSERT_EQ(mygramclient_cache_stats(c_client, &response), 0)
      << "CACHE STATS error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK CACHE_STATS") == 0) << response;
  mygramclient_free_string(response);

  ASSERT_EQ(mygramclient_cache_disable(c_client), 0)
      << "CACHE DISABLE error: " << mygramclient_get_last_error(c_client);
  ASSERT_EQ(mygramclient_cache_enable(c_client), 0) << "CACHE ENABLE error: " << mygramclient_get_last_error(c_client);
  ASSERT_EQ(mygramclient_cache_clear(c_client, "testdb.test"), 0)
      << "CACHE CLEAR error: " << mygramclient_get_last_error(c_client);

  response = nullptr;
  ASSERT_EQ(mygramclient_optimize(c_client, "testdb.test", &response), 0)
      << "OPTIMIZE error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK OPTIMIZED") == 0) << response;
  mygramclient_free_string(response);

  response = nullptr;
  ASSERT_EQ(mygramclient_dump_status(c_client, &response), 0)
      << "DUMP STATUS error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK DUMP_STATUS") == 0) << response;
  mygramclient_free_string(response);

  response = nullptr;
  ASSERT_EQ(mygramclient_sync_status(c_client, &response), 0)
      << "SYNC STATUS error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK SYNC_STATUS") == 0) << response;
  mygramclient_free_string(response);

  response = nullptr;
  ASSERT_EQ(mygramclient_sync(c_client, "testdb.test", &response), 0)
      << "SYNC error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(response, nullptr);
  EXPECT_TRUE(std::string(response).find("OK SYNC") == 0) << response;
  mygramclient_free_string(response);

  response = nullptr;
  const int sync_stop_result = mygramclient_sync_stop(c_client, "testdb.test", &response);
  if (sync_stop_result == 0) {
    ASSERT_NE(response, nullptr);
    EXPECT_TRUE(std::string(response).find("OK SYNC") == 0) << response;
    mygramclient_free_string(response);
  } else {
    // SYNC runs asynchronously and may finish before this request when the
    // configured MySQL endpoint is unavailable. The protocol wrapper still
    // exercised SYNC STOP; only that specific completed-operation response is
    // valid here.
    EXPECT_EQ(sync_stop_result, -1);
    EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("No active SYNC operation"), std::string::npos);
  }

  EXPECT_EQ(mygramclient_replication_stop(c_client), -1);
  EXPECT_STRNE(mygramclient_get_last_error(c_client), "");
  EXPECT_EQ(mygramclient_replication_start(c_client), -1);
  EXPECT_STRNE(mygramclient_get_last_error(c_client), "");

  mygramclient_disconnect(c_client);
  EXPECT_EQ(mygramclient_is_connected(c_client), 0);
  mygramclient_destroy(c_client);
  EXPECT_EQ(mygramclient_is_connected(nullptr), 0);
}

/**
 * @brief Test C API mygramclient_send_command - error cases
 */
TEST_F(MygramClientTest, CApiSendCommandErrors) {
  // Test with NULL client
  char* response = nullptr;
  int result = mygramclient_send_command(nullptr, "INFO", &response);
  EXPECT_EQ(result, -1);

  // Create C API client but don't connect
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  // Test send_command without connection
  response = nullptr;
  result = mygramclient_send_command(c_client, "INFO", &response);
  EXPECT_EQ(result, -1);  // Should fail - not connected
  EXPECT_EQ(response, nullptr);

  // Test with NULL command
  result = mygramclient_send_command(c_client, nullptr, &response);
  EXPECT_EQ(result, -1);

  // Test with NULL response pointer
  result = mygramclient_send_command(c_client, "INFO", nullptr);
  EXPECT_EQ(result, -1);

  mygramclient_destroy(c_client);
}

/// A reply that never becomes whole gives the C caller an error, no partial text and a closed connection.
TEST_F(MygramClientCApiTest, IncompleteReplyIsAnErrorAndClosesTheConnection) {
  struct Case {
    const char* name;
    std::string reply;
    uint64_t max_response_bytes;
    mygram::utils::ErrorCode expected;
  };
  const std::array<Case, 3> cases = {{
      {"closed inside a body line", "OK INFO\r\nversion: 1\r\nuptime_sec", 0,
       mygram::utils::ErrorCode::kClientConnectionClosed},
      {"closed between two body lines", "OK INFO\r\nversion: 1\r\n", 0,
       mygram::utils::ErrorCode::kClientConnectionClosed},
      {"larger than max_response_bytes", "OK INFO\r\n" + std::string(128, 'x') + "\r\nEND\r\n", 32,
       mygram::utils::ErrorCode::kClientInvalidResponse},
  }};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.name);
    const int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(listen_fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t addr_len = sizeof(addr);
    ASSERT_EQ(bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    ASSERT_EQ(listen(listen_fd, 1), 0);
    ASSERT_EQ(getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len), 0);

    MygramClientConfigV2_C config{};
    config.struct_size = sizeof(config);
    config.version = MYGRAMCLIENT_CONFIG_V2_VERSION;
    config.host = "127.0.0.1";
    config.port = ntohs(addr.sin_port);
    config.timeout_ms = 5000;
    config.max_response_bytes = test_case.max_response_bytes;
    MygramClient_C* client = mygramclient_create_v2(&config);
    ASSERT_NE(client, nullptr);
    ASSERT_EQ(mygramclient_connect(client), 0);

    std::thread server([&] {
      const int client_fd = accept(listen_fd, nullptr, nullptr);
      std::array<char, 128> request{};
      (void)recv(client_fd, request.data(), request.size(), 0);
      (void)send(client_fd, test_case.reply.data(), test_case.reply.size(), 0);
      close(client_fd);
    });

    char unset = 0;
    char* response = &unset;
    EXPECT_EQ(mygramclient_send_command(client, "INFO", &response), -1);
    server.join();
    close(listen_fd);

    EXPECT_EQ(response, nullptr);
    EXPECT_EQ(mygramclient_get_last_error_code(client), static_cast<int>(test_case.expected));
    EXPECT_EQ(mygramclient_is_connected(client), 0);
    EXPECT_EQ(mygramclient_send_command(client, "INFO", &response), -1);
    EXPECT_EQ(mygramclient_get_last_error_code(client),
              static_cast<int>(mygram::utils::ErrorCode::kClientNotConnected));
    mygramclient_destroy(client);
  }
}

TEST_F(MygramClientTest, CApiLastErrorCodeReturnsNumericClientCode) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client), 0);

  MygramSearchResult_C* result = nullptr;
  int rc = mygramclient_search_advanced(c_client, "testdb.test", "hello", 10, 0, nullptr, 1, nullptr, 0, nullptr,
                                        nullptr, 0, nullptr, 1, &result);
  EXPECT_EQ(rc, -1);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client), 7009);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("and_terms"), std::string::npos);

  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiInvalidArgumentsInitializeOutputsAndSetError) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  auto* search = reinterpret_cast<MygramSearchResult_C*>(static_cast<uintptr_t>(1));
  EXPECT_EQ(mygramclient_search(c_client, nullptr, "hello", 10, 0, &search), -1);
  EXPECT_EQ(search, nullptr);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client),
            static_cast<int>(mygram::utils::ErrorCode::kClientInvalidArgument));

  uint64_t count = 42;
  EXPECT_EQ(mygramclient_count(c_client, nullptr, "hello", &count), -1);
  EXPECT_EQ(count, 0U);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client),
            static_cast<int>(mygram::utils::ErrorCode::kClientInvalidArgument));

  char* response = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
  EXPECT_EQ(mygramclient_send_command(c_client, nullptr, &response), -1);
  EXPECT_EQ(response, nullptr);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client),
            static_cast<int>(mygram::utils::ErrorCode::kClientInvalidArgument));
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiGetAndInfoReportCStringAllocationFailure) {
  AddTestDocuments();
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0);

  MygramDocument_C* doc = reinterpret_cast<MygramDocument_C*>(static_cast<uintptr_t>(1));
  client::testing::SetCStringAllocationFailureCountdown(0);
  const int get_result = mygramclient_get(c_client, "testdb.test", "1", &doc);
  client::testing::SetCStringAllocationFailureCountdown(-1);
  EXPECT_EQ(get_result, -1);
  EXPECT_EQ(doc, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("allocation"), std::string::npos);

  MygramServerInfo_C* info = reinterpret_cast<MygramServerInfo_C*>(static_cast<uintptr_t>(1));
  client::testing::SetCStringAllocationFailureCountdown(0);
  const int info_result = mygramclient_info(c_client, &info);
  client::testing::SetCStringAllocationFailureCountdown(-1);
  EXPECT_EQ(info_result, -1);
  EXPECT_EQ(info, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("allocation"), std::string::npos);

  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiExceptionBarrierReturnsSafeValuesForEveryResultShape) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  auto* search = reinterpret_cast<MygramSearchResult_C*>(static_cast<uintptr_t>(1));
  uint64_t count = 42;
  char* response = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
  auto* parsed = reinterpret_cast<MygramParsedExpression_C*>(static_cast<uintptr_t>(1));
  char* converted = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
  char* parse_diagnostic = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
  char* convert_diagnostic = reinterpret_cast<char*>(static_cast<uintptr_t>(1));

  client::testing::SetThrowOnCApiEntry(true);
  const int connect_result = mygramclient_connect(c_client);
  const int connected_result = mygramclient_is_connected(c_client);
  const int search_result = mygramclient_search(c_client, "testdb.test", "hello", 10, 0, &search);
  const int count_result = mygramclient_count(c_client, "testdb.test", "hello", &count);
  const int command_result = mygramclient_send_command(c_client, "INFO", &response);
  const int parse_result = mygramclient_parse_search_expression("hello", &parsed);
  const int convert_result = mygramclient_convert_search_expression("hello", &converted);
  const int parse_ex_result = mygramclient_parse_search_expression_ex("hello", &parsed, &parse_diagnostic);
  const int convert_ex_result = mygramclient_convert_search_expression_ex("hello", &converted, &convert_diagnostic);
  const char* guarded_error = mygramclient_get_last_error(c_client);
  const int guarded_error_code = mygramclient_get_last_error_code(c_client);
  MygramClient_C* guarded_create = mygramclient_create(&config);
  mygramclient_disconnect(c_client);
  mygramclient_free_string(nullptr);
  mygramclient_free_parsed_expression(nullptr);
  client::testing::SetThrowOnCApiEntry(false);

  EXPECT_EQ(connect_result, -1);
  EXPECT_EQ(connected_result, 0);
  EXPECT_EQ(search_result, -1);
  EXPECT_EQ(search, nullptr);
  EXPECT_EQ(count_result, -1);
  EXPECT_EQ(count, 0U);
  EXPECT_EQ(command_result, -1);
  EXPECT_EQ(response, nullptr);
  EXPECT_EQ(parse_result, -1);
  EXPECT_EQ(parsed, nullptr);
  EXPECT_EQ(convert_result, -1);
  EXPECT_EQ(converted, nullptr);
  EXPECT_EQ(parse_ex_result, -1);
  EXPECT_EQ(parse_diagnostic, nullptr);
  EXPECT_EQ(convert_ex_result, -1);
  EXPECT_EQ(convert_diagnostic, nullptr);
  EXPECT_STREQ(guarded_error, "C API exception");
  EXPECT_EQ(guarded_error_code, static_cast<int>(mygram::utils::ErrorCode::kClientCommandFailed));
  EXPECT_EQ(guarded_create, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("injected C API exception"), std::string::npos);

  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiLastErrorSnapshotIsThreadSafe) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  constexpr int kThreads = 8;
  constexpr int kIterations = 200;
  std::atomic<bool> start{false};
  std::atomic<int> failures{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int thread_index = 0; thread_index < kThreads; ++thread_index) {
    threads.emplace_back([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int iteration = 0; iteration < kIterations; ++iteration) {
        char* output = reinterpret_cast<char*>(static_cast<uintptr_t>(1));
        if (mygramclient_send_command(c_client, nullptr, &output) != -1 || output != nullptr) {
          failures.fetch_add(1, std::memory_order_relaxed);
        }
        const char* snapshot = mygramclient_get_last_error(c_client);
        std::this_thread::yield();
        if (snapshot == nullptr || std::strlen(snapshot) == 0 || mygramclient_get_last_error_code(c_client) == 0) {
          failures.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  start.store(true, std::memory_order_release);
  for (auto& thread : threads) {
    thread.join();
  }
  EXPECT_EQ(failures.load(), 0);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSuccessfulTypedCallsClearLastError) {
  AddTestDocuments();

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramSearchResult_C* invalid_search = nullptr;
  EXPECT_EQ(mygramclient_search_advanced(c_client, "testdb.test", "hello", 10, 0,
                                         /*and_terms=*/nullptr, /*and_count=*/1,
                                         /*not_terms=*/nullptr, /*not_count=*/0,
                                         /*filter_keys=*/nullptr, /*filter_values=*/nullptr,
                                         /*filter_count=*/0, nullptr, 1, &invalid_search),
            -1);
  EXPECT_NE(mygramclient_get_last_error_code(c_client), 0);
  EXPECT_STRNE(mygramclient_get_last_error(c_client), "");

  uint64_t count = 0;
  ASSERT_EQ(mygramclient_count(c_client, "testdb.test", "hello", &count), 0)
      << "Count error: " << mygramclient_get_last_error(c_client);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client), 0);
  EXPECT_STREQ(mygramclient_get_last_error(c_client), "");

  MygramDocument_C* doc = nullptr;
  ASSERT_EQ(mygramclient_get(c_client, "testdb.test", "1", &doc), 0)
      << "Get error: " << mygramclient_get_last_error(c_client);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client), 0);
  EXPECT_STREQ(mygramclient_get_last_error(c_client), "");
  mygramclient_free_document(doc);

  char* response = nullptr;
  ASSERT_EQ(mygramclient_send_command(c_client, "INFO", &response), 0)
      << "SendCommand error: " << mygramclient_get_last_error(c_client);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client), 0);
  EXPECT_STREQ(mygramclient_get_last_error(c_client), "");
  mygramclient_free_string(response);

  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

/**
 * @brief Test C API mygramclient_replication_status round-trip
 *
 * The test fixture starts the server without a binlog reader, so the C API
 * must surface the "not_configured" status with running == 0 and a
 * non-empty status string. Memory must round-trip cleanly through the
 * dedicated free function.
 */
TEST_F(MygramClientTest, CApiReplicationStatus) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramReplicationStatus_C* status = nullptr;
  int rc = mygramclient_replication_status(c_client, &status);
  ASSERT_EQ(rc, 0) << "replication_status error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(status, nullptr);

  // status_str must be populated (e.g. "not_configured" in the test fixture).
  ASSERT_NE(status->status_str, nullptr);
  EXPECT_GT(std::strlen(status->status_str), 0u);
  // gtid is allowed to be empty when replication is not configured.
  ASSERT_NE(status->gtid, nullptr);
  // running is 0 or 1.
  EXPECT_TRUE(status->running == 0 || status->running == 1);

  mygramclient_free_replication_status(status);

  // NULL-safety: free of nullptr must be a no-op.
  mygramclient_free_replication_status(nullptr);

  // NULL-input guards.
  EXPECT_EQ(mygramclient_replication_status(nullptr, &status), -1);
  EXPECT_EQ(mygramclient_replication_status(c_client, nullptr), -1);

  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientCApiTest, SharedHandleErrorStateIsPerHandleLastWriterWins) {
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = 1;
  MygramClient_C* client = mygramclient_create(&config);
  ASSERT_NE(client, nullptr);

  MygramSearchResult_C* result = nullptr;
  std::thread first([&] { EXPECT_NE(mygramclient_search(client, "t", "q", 10, 0, &result), 0); });
  first.join();
  const std::string first_error = mygramclient_get_last_error(client);
  ASSERT_FALSE(first_error.empty());

  std::thread second([&] { EXPECT_NE(mygramclient_search(client, nullptr, "q", 10, 0, &result), 0); });
  second.join();

  // The documented contract: the state is the handle's, not the thread's.
  EXPECT_NE(std::string(mygramclient_get_last_error(client)), first_error);
  EXPECT_EQ(mygramclient_get_last_error_code(client),
            static_cast<int>(mygram::utils::ErrorCode::kClientInvalidArgument));
  mygramclient_destroy(client);
}
