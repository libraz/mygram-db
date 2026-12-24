/**
 * @file mygramclient_c_search_test.cpp
 * @brief Tests of SEARCH, COUNT and FACET through the C API
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "client/mygramclient_c.h"
#include "index/index.h"
#include "server/tcp_server.h"
#include "storage/document_store.h"
#include "support/client_server_fixture.h"
#include "utils/error.h"
#include "utils/string_utils.h"

using namespace mygramdb::client;
using namespace mygramdb;
using namespace mygramdb::testing;

TEST_F(MygramClientTest, CApiSearchRawPreservesGroupedBooleanExpression) {
  AddGroupedBooleanTestDocuments();

  MygramClientConfig_C config{};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << mygramclient_get_last_error(c_client);

  MygramSearchResult_C* result = nullptr;
  ASSERT_EQ(mygramclient_search_raw(c_client, "testdb.test", "alpha AND (xqz OR jkv)", 100, 0, &result), 0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->total_count, 2U);
  ASSERT_EQ(result->count, 2U);
  ASSERT_NE(result->primary_keys, nullptr);
  EXPECT_NE(result->primary_keys[0], nullptr);
  mygramclient_free_search_result(result);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSearchRawWithHighlightsPreservesGroupedBooleanExpression) {
  AddGroupedBooleanTestDocuments();

  MygramClientConfig_C config{};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << mygramclient_get_last_error(c_client);

  MygramSearchResultWithHighlights_C* highlighted = nullptr;
  ASSERT_EQ(
      mygramclient_search_raw_with_highlights(c_client, "testdb.test", "alpha AND (xqz OR jkv)", 100, 0, &highlighted),
      0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(highlighted, nullptr);
  EXPECT_EQ(highlighted->total_count, 2U);
  ASSERT_EQ(highlighted->count, 2U);
  ASSERT_NE(highlighted->primary_keys, nullptr);
  ASSERT_NE(highlighted->snippets, nullptr);
  EXPECT_NE(highlighted->primary_keys[0], nullptr);
  EXPECT_NE(highlighted->snippets[0], nullptr);
  mygramclient_free_search_result_with_highlights(highlighted);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSearchAndCountAcceptDatabaseQualifiedTableName) {
  client_.reset();
  EXPECT_TRUE(server_->Stop());
  server_.reset();

  table_context_.config.name = "test";
  table_context_.config.database = "testdb";
  table_contexts_.clear();
  table_contexts_["testdb.test"] = &table_context_;
  full_config_.tables.clear();
  full_config_.tables.push_back(table_context_.config);

  server::ServerConfig server_config;
  server_config.port = 0;
  server_config.host = "127.0.0.1";
  server_config.allow_cidrs = {"127.0.0.1/32"};
  server_ = std::make_unique<server::TcpServer>(server_config, table_contexts_, "./dumps", &full_config_);
  ASSERT_TRUE(server_->Start());
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  AddTestDocuments();

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramSearchResult_C* search_result = nullptr;
  ASSERT_EQ(mygramclient_search(c_client, "testdb.test", "hello", 100, 0, &search_result), 0)
      << "Search error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(search_result, nullptr);
  EXPECT_EQ(search_result->total_count, 2u);
  EXPECT_EQ(search_result->count, 2u);

  mygramclient_free_search_result(search_result);

  uint64_t count = 0;
  ASSERT_EQ(mygramclient_count(c_client, "testdb.test", "hello", &count), 0)
      << "Count error: " << mygramclient_get_last_error(c_client);
  EXPECT_EQ(count, 2u);

  // Single-database config: the bare name resolves to the unique testdb.test
  // and returns the same results as the qualified form.
  MygramSearchResult_C* bare_search_result = nullptr;
  EXPECT_EQ(mygramclient_search(c_client, "test", "hello", 100, 0, &bare_search_result), 0)
      << "Search error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(bare_search_result, nullptr);
  EXPECT_EQ(bare_search_result->total_count, 2u);
  EXPECT_EQ(bare_search_result->count, 2u);

  mygramclient_free_search_result(bare_search_result);

  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSearchWithHighlightsReturnsSnippets) {
  const std::string original_text = "Hello ＷＯＲＬＤ example";
  const std::string text = mygram::utils::NormalizeText(original_text, true, "keep", true);
  ASSERT_TRUE(doc_store_->AddDocument("highlight_doc", {}, text, original_text));
  index_->AddDocument(1, text);

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramSearchResultWithHighlights_C* search_result = nullptr;
  int result = mygramclient_search_with_highlights(c_client, "testdb.test", "hello", 10, 0, &search_result);
  ASSERT_EQ(result, 0) << "Search error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(search_result, nullptr);
  EXPECT_EQ(search_result->total_count, 1u);
  ASSERT_EQ(search_result->count, 1u);
  ASSERT_NE(search_result->primary_keys, nullptr);
  ASSERT_NE(search_result->snippets, nullptr);
  EXPECT_STREQ(search_result->primary_keys[0], "highlight_doc");
  EXPECT_NE(std::string(search_result->snippets[0]).find("<em>Hello</em>"), std::string::npos);
  EXPECT_NE(std::string(search_result->snippets[0]).find("ＷＯＲＬＤ"), std::string::npos);

  mygramclient_free_search_result_with_highlights(search_result);
  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSearchWithHighlightsAdvancedSupportsFilters) {
  const std::string text1 = mygram::utils::NormalizeText("Hello world example", true, "keep", true);
  const std::string text2 = mygram::utils::NormalizeText("Hello draft example", true, "keep", true);

  storage::FilterMap filters_active;
  filters_active["status"] = std::string("active");
  storage::FilterMap filters_inactive;
  filters_inactive["status"] = std::string("inactive");

  ASSERT_TRUE(doc_store_->AddDocument("highlight_active", filters_active, text1));
  index_->AddDocument(1, text1);
  ASSERT_TRUE(doc_store_->AddDocument("highlight_inactive", filters_inactive, text2));
  index_->AddDocument(2, text2);

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  const char* and_terms[] = {"world"};
  const char* filter_keys[] = {"status"};
  const char* filter_values[] = {"active"};
  MygramSearchResultWithHighlights_C* search_result = nullptr;
  int result =
      mygramclient_search_with_highlights_advanced(c_client, "testdb.test", "hello", 10, 0, and_terms, 1, nullptr, 0,
                                                   filter_keys, filter_values, 1, nullptr, 1, &search_result);
  ASSERT_EQ(result, 0) << "Search error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(search_result, nullptr);
  EXPECT_EQ(search_result->total_count, 1u);
  ASSERT_EQ(search_result->count, 1u);
  EXPECT_STREQ(search_result->primary_keys[0], "highlight_active");
  EXPECT_NE(std::string(search_result->snippets[0]).find("<em>hello</em>"), std::string::npos);

  mygramclient_free_search_result_with_highlights(search_result);
  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiTypedSearchOptionsExposeCompleteSurface) {
  AddTestDocuments();
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0);

  MygramFilter_C filter{"status", MYGRAM_FILTER_NE, "inactive"};
  MygramSearchOptions_C options = {};
  options.struct_size = sizeof(options);
  options.limit = 1;
  options.filters = &filter;
  options.filter_count = 1;
  options.sort_desc = 1;
  options.fuzzy_distance = 1;
  options.highlight = 1;
  options.highlight_open_tag = "<mark>";
  options.highlight_close_tag = "</mark>";
  options.highlight_snippet_length = 128;
  options.highlight_max_fragments = 2;
  options.query_mode = MYGRAM_QUERY_BOOLEAN;

  MygramSearchResultWithHighlights_C* result = nullptr;
  ASSERT_EQ(mygramclient_search_with_options(c_client, "testdb.test", "(hello OR news)", &options, &result), 0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->count, 1U);
  EXPECT_EQ(result->total_count, 2U);
  mygramclient_free_search_result_with_highlights(result);

  options.query_mode = static_cast<MygramQueryMode_C>(99);
  result = nullptr;
  EXPECT_EQ(mygramclient_search_with_options(c_client, "testdb.test", "hello", &options, &result), -1);
  EXPECT_EQ(result, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("query_mode"), std::string::npos);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSearchOptionsAcceptsLegacyPrefixSize) {
  AddTestDocuments();
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0);

  struct LegacySearchOptions {
    uint32_t struct_size;
    uint32_t limit;
    uint32_t offset;
  } legacy_options = {sizeof(LegacySearchOptions), 1, 0};

  MygramSearchResultWithHighlights_C* result = nullptr;
  ASSERT_EQ(mygramclient_search_with_options(c_client, "testdb.test", "hello",
                                             reinterpret_cast<const MygramSearchOptions_C*>(&legacy_options), &result),
            0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->count, 1U);
  EXPECT_EQ(result->total_count, 2U);

  mygramclient_free_search_result_with_highlights(result);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiFacetReturnsValueCounts) {
  AddTestDocuments();

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramFacetResult_C* facet_result = nullptr;
  int result = mygramclient_facet(c_client, "testdb.test", "status", "hello", 0, &facet_result);
  ASSERT_EQ(result, 0) << "Facet error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(facet_result, nullptr);
  ASSERT_EQ(facet_result->count, 1u);
  ASSERT_NE(facet_result->values, nullptr);
  ASSERT_NE(facet_result->counts, nullptr);
  EXPECT_EQ(facet_result->total_count, 1u);
  EXPECT_STREQ(facet_result->values[0], "active");
  EXPECT_EQ(facet_result->counts[0], 2u);

  mygramclient_free_facet_result(facet_result);

  facet_result = nullptr;
  ASSERT_EQ(mygramclient_facet_paged(c_client, "testdb.test", "status", "", 1, 1, &facet_result), 0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(facet_result, nullptr);
  ASSERT_EQ(facet_result->count, 1u);
  EXPECT_EQ(facet_result->total_count, 2u);
  EXPECT_STREQ(facet_result->values[0], "inactive");
  EXPECT_EQ(facet_result->counts[0], 1u);
  mygramclient_free_facet_result(facet_result);

  facet_result = nullptr;
  result = mygramclient_facet(c_client, "testdb.test", "missing_column", "hello", 0, &facet_result);
  EXPECT_EQ(result, -1);
  EXPECT_EQ(facet_result, nullptr);
  EXPECT_EQ(mygramclient_get_last_error_code(c_client), static_cast<int>(mygram::utils::ErrorCode::kIndexNotFound));

  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiFacetAdvancedCoversFiltersAndArrayContracts) {
  AddTestDocuments();

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << mygramclient_get_last_error(c_client);

  const char* not_terms[] = {"x"};
  const char* filter_keys[] = {"status"};
  const char* filter_values[] = {"inactive"};
  MygramFacetResult_C* result = nullptr;
  ASSERT_EQ(mygramclient_facet_advanced(c_client, "testdb.test", "status", "w", 0, nullptr, 0, not_terms, 1,
                                        filter_keys, filter_values, 1, &result),
            0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->count, 1u);
  EXPECT_EQ(result->total_count, 1u);
  EXPECT_STREQ(result->values[0], "inactive");
  EXPECT_EQ(result->counts[0], 1u);
  mygramclient_free_facet_result(result);

  result = nullptr;
  ASSERT_EQ(mygramclient_facet_advanced_paged(c_client, "testdb.test", "status", "", 1, 1, nullptr, 0, nullptr, 0,
                                              nullptr, nullptr, 0, &result),
            0)
      << mygramclient_get_last_error(c_client);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->count, 1u);
  EXPECT_EQ(result->total_count, 2u);
  EXPECT_STREQ(result->values[0], "inactive");
  mygramclient_free_facet_result(result);

  result = reinterpret_cast<MygramFacetResult_C*>(static_cast<uintptr_t>(1));
  EXPECT_EQ(mygramclient_facet_advanced(c_client, "testdb.test", "status", "w", 0, nullptr, 1, nullptr, 0, nullptr,
                                        nullptr, 0, &result),
            -1);
  EXPECT_EQ(result, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("and_terms"), std::string::npos);

  result = reinterpret_cast<MygramFacetResult_C*>(static_cast<uintptr_t>(1));
  EXPECT_EQ(mygramclient_facet_advanced(c_client, "testdb.test", "status", "w", 0, nullptr, 0, nullptr, 1, nullptr,
                                        nullptr, 0, &result),
            -1);
  EXPECT_EQ(result, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("not_terms"), std::string::npos);

  result = reinterpret_cast<MygramFacetResult_C*>(static_cast<uintptr_t>(1));
  EXPECT_EQ(mygramclient_facet_advanced(c_client, "testdb.test", "status", "w", 0, nullptr, 0, nullptr, 0, nullptr,
                                        nullptr, 1, &result),
            -1);
  EXPECT_EQ(result, nullptr);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("filter"), std::string::npos);

  mygramclient_destroy(c_client);
}

TEST_F(MygramClientTest, CApiSearchEmptyResultSucceeds) {
  AddTestDocuments();

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client), 0) << "Connect error: " << mygramclient_get_last_error(c_client);

  MygramSearchResult_C* search_result = nullptr;
  int result = mygramclient_search(c_client, "testdb.test", "nomatch_empty_capi", 100, 0, &search_result);
  ASSERT_EQ(result, 0) << "Search error: " << mygramclient_get_last_error(c_client);
  ASSERT_NE(search_result, nullptr);
  EXPECT_EQ(search_result->count, 0u);
  EXPECT_EQ(search_result->total_count, 0u);
  EXPECT_EQ(search_result->primary_keys, nullptr);

  mygramclient_free_search_result(search_result);
  mygramclient_disconnect(c_client);
  mygramclient_destroy(c_client);
}

/**
 * @brief Test C API search NULL terms guard
 *
 * Calling search_advanced with and_count > 0 but and_terms == nullptr (or the
 * same pattern for not / filter) must return -1 with a descriptive error.
 */
TEST_F(MygramClientTest, CApiSearchNullTermsCrashGuard) {
  // Create a C API client (no need to connect — validation runs first).
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = server_->GetPort();
  config.timeout_ms = 5000;
  config.recv_buffer_size = 65536;

  MygramClient_C* c_client = mygramclient_create(&config);
  ASSERT_NE(c_client, nullptr);

  MygramSearchResult_C* search_result = nullptr;

  // and_count > 0 but and_terms == nullptr
  int rc = mygramclient_search_advanced(c_client, "testdb.test", "hello", 100, 0,
                                        /*and_terms=*/nullptr, /*and_count=*/3,
                                        /*not_terms=*/nullptr, /*not_count=*/0,
                                        /*filter_keys=*/nullptr, /*filter_values=*/nullptr,
                                        /*filter_count=*/0, /*sort_column=*/nullptr,
                                        /*sort_desc=*/1, &search_result);
  EXPECT_EQ(rc, -1);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("and_terms"), std::string::npos);
  EXPECT_EQ(search_result, nullptr);

  // not_count > 0 but not_terms == nullptr
  search_result = nullptr;
  rc = mygramclient_search_advanced(c_client, "testdb.test", "hello", 100, 0,
                                    /*and_terms=*/nullptr, /*and_count=*/0,
                                    /*not_terms=*/nullptr, /*not_count=*/2,
                                    /*filter_keys=*/nullptr, /*filter_values=*/nullptr,
                                    /*filter_count=*/0, /*sort_column=*/nullptr,
                                    /*sort_desc=*/1, &search_result);
  EXPECT_EQ(rc, -1);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("not_terms"), std::string::npos);
  EXPECT_EQ(search_result, nullptr);

  // filter_count > 0 but filter_keys / filter_values == nullptr
  search_result = nullptr;
  rc = mygramclient_search_advanced(c_client, "testdb.test", "hello", 100, 0,
                                    /*and_terms=*/nullptr, /*and_count=*/0,
                                    /*not_terms=*/nullptr, /*not_count=*/0,
                                    /*filter_keys=*/nullptr, /*filter_values=*/nullptr,
                                    /*filter_count=*/1, /*sort_column=*/nullptr,
                                    /*sort_desc=*/1, &search_result);
  EXPECT_EQ(rc, -1);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("filter"), std::string::npos);
  EXPECT_EQ(search_result, nullptr);

  // Same checks for count_advanced
  uint64_t count_out = 0;
  rc = mygramclient_count_advanced(c_client, "testdb.test", "hello",
                                   /*and_terms=*/nullptr, /*and_count=*/3,
                                   /*not_terms=*/nullptr, /*not_count=*/0,
                                   /*filter_keys=*/nullptr, /*filter_values=*/nullptr,
                                   /*filter_count=*/0, &count_out);
  EXPECT_EQ(rc, -1);
  EXPECT_NE(std::string(mygramclient_get_last_error(c_client)).find("and_terms"), std::string::npos);

  mygramclient_destroy(c_client);
}

TEST_F(MygramClientCApiTest, ZeroInitializedSearchOptionsSortLikeDefaultSearch) {
  const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(listener, 0);

  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  ASSERT_EQ(::bind(listener, reinterpret_cast<const sockaddr*>(&address), sizeof(address)), 0);
  ASSERT_EQ(::listen(listener, 1), 0);
  socklen_t address_length = sizeof(address);
  ASSERT_EQ(::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &address_length), 0);

  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = ntohs(address.sin_port);
  config.timeout_ms = 2000;
  MygramClient_C* client = mygramclient_create(&config);
  ASSERT_NE(client, nullptr);
  ASSERT_EQ(mygramclient_connect(client), 0);

  constexpr size_t kCommandCount = 3;
  std::vector<std::string> commands;
  std::thread server_thread([&] {
    const int connection = ::accept(listener, nullptr, nullptr);
    if (connection < 0) {
      return;
    }
    constexpr std::string_view kResponse = "OK RESULTS 0\r\n\r\n";
    while (commands.size() < kCommandCount) {
      std::string command;
      std::array<char, 256> buffer{};
      while (command.find("\r\n") == std::string::npos) {
        const ssize_t received = ::recv(connection, buffer.data(), buffer.size(), 0);
        if (received <= 0) {
          break;
        }
        command.append(buffer.data(), static_cast<size_t>(received));
      }
      if (command.find("\r\n") == std::string::npos) {
        break;
      }
      command.resize(command.find("\r\n") + 2);
      commands.push_back(std::move(command));
      if (::send(connection, kResponse.data(), kResponse.size(), 0) != static_cast<ssize_t>(kResponse.size())) {
        break;
      }
    }
    ::close(connection);
  });

  MygramSearchResult_C* plain = nullptr;
  EXPECT_EQ(mygramclient_search(client, "t", "q", 10, 0, &plain), 0) << mygramclient_get_last_error(client);
  mygramclient_free_search_result(plain);

  MygramSearchOptions_C options = {};
  options.struct_size = sizeof(options);
  options.limit = 10;
  MygramSearchResultWithHighlights_C* typed = nullptr;
  EXPECT_EQ(mygramclient_search_with_options(client, "t", "q", &options, &typed), 0)
      << mygramclient_get_last_error(client);
  mygramclient_free_search_result_with_highlights(typed);

  options.sort_desc = -1;
  typed = nullptr;
  EXPECT_EQ(mygramclient_search_with_options(client, "t", "q", &options, &typed), 0)
      << mygramclient_get_last_error(client);
  mygramclient_free_search_result_with_highlights(typed);

  mygramclient_disconnect(client);
  server_thread.join();
  mygramclient_destroy(client);
  ::close(listener);

  ASSERT_EQ(commands.size(), kCommandCount);
  EXPECT_EQ(commands[1], commands[0]);
  EXPECT_EQ(commands[0].find("SORT ASC"), std::string::npos) << commands[0];
  EXPECT_NE(commands[2].find("SORT ASC"), std::string::npos) << commands[2];
}

TEST_F(MygramClientCApiTest, CountWithOptionsSendsMatchAllAndIsNullWithoutTokens) {
  WireRecorder recorder({std::string(kCountSeven), std::string(kCountSeven), std::string(kCountSeven),
                         std::string(kCountSeven), std::string(kEmptyResults)});
  ASSERT_NE(recorder.port(), 0);
  MygramClientConfig_C config = {};
  config.host = "127.0.0.1";
  config.port = recorder.port();
  config.timeout_ms = 2000;
  MygramClient_C* client = mygramclient_create(&config);
  ASSERT_NE(client, nullptr);
  ASSERT_EQ(mygramclient_connect(client), 0);

  const MygramFilter_C null_filters[] = {{"cid", MYGRAM_FILTER_IS_NULL, nullptr}, {"score", MYGRAM_FILTER_GTE, "5"}};
  MygramCountOptions_C options = {};
  options.struct_size = sizeof(options);
  options.query_mode = MYGRAM_QUERY_MATCH_ALL;
  options.filters = null_filters;
  options.filter_count = 2;
  uint64_t count = 0;
  ASSERT_EQ(mygramclient_count_with_options(client, "t", nullptr, &options, &count), 0)
      << mygramclient_get_last_error(client);
  EXPECT_EQ(count, 7U);

  // A caller built against the first two fields only.
  struct PrefixCountOptions {
    uint32_t struct_size;
    MygramQueryMode_C query_mode;
  } prefix = {sizeof(PrefixCountOptions), MYGRAM_QUERY_MATCH_ALL};
  ASSERT_EQ(
      mygramclient_count_with_options(client, "t", "", reinterpret_cast<const MygramCountOptions_C*>(&prefix), &count),
      0)
      << mygramclient_get_last_error(client);

  const char* and_terms[] = {"a", "b"};
  MygramCountOptions_C terms_only = {};
  terms_only.struct_size = sizeof(terms_only);
  terms_only.query_mode = MYGRAM_QUERY_MATCH_ALL;
  terms_only.and_terms = and_terms;
  terms_only.and_count = 2;
  ASSERT_EQ(mygramclient_count_with_options(client, "t", nullptr, &terms_only, &count), 0)
      << mygramclient_get_last_error(client);

  // The legacy entry point delegates to the typed one.
  const char* filter_keys[] = {"status"};
  const char* filter_values[] = {"active"};
  ASSERT_EQ(
      mygramclient_count_advanced(client, "t", "hello", nullptr, 0, nullptr, 0, filter_keys, filter_values, 1, &count),
      0)
      << mygramclient_get_last_error(client);

  // Rejected before send.
  MygramCountOptions_C literal = {};
  literal.struct_size = sizeof(literal);
  literal.query_mode = MYGRAM_QUERY_LITERAL;
  EXPECT_EQ(mygramclient_count_with_options(client, "t", nullptr, &literal, &count), -1);
  EXPECT_EQ(mygramclient_count_with_options(client, "t", " ", &literal, &count), -1);
  EXPECT_EQ(mygramclient_get_last_error_code(client),
            static_cast<int>(mygram::utils::ErrorCode::kClientInvalidArgument));
  MygramCountOptions_C too_small = options;
  too_small.struct_size = sizeof(uint32_t);
  EXPECT_EQ(mygramclient_count_with_options(client, "t", nullptr, &too_small, &count), -1);
  MygramCountOptions_C bad_mode = options;
  bad_mode.query_mode = static_cast<MygramQueryMode_C>(99);
  EXPECT_EQ(mygramclient_count_with_options(client, "t", nullptr, &bad_mode, &count), -1);
  const MygramFilter_C valued_null[] = {{"cid", MYGRAM_FILTER_IS_NULL, "x"}};
  MygramCountOptions_C with_value = options;
  with_value.filters = valued_null;
  with_value.filter_count = 1;
  EXPECT_EQ(mygramclient_count_with_options(client, "t", nullptr, &with_value, &count), -1);
  const MygramFilter_C missing_value[] = {{"cid", MYGRAM_FILTER_EQ, nullptr}};
  MygramCountOptions_C eq_without_value = options;
  eq_without_value.filters = missing_value;
  eq_without_value.filter_count = 1;
  EXPECT_EQ(mygramclient_count_with_options(client, "t", nullptr, &eq_without_value, &count), -1);
  EXPECT_EQ(count, 0U);

  // search_with_options takes the same mode and operators.
  const MygramFilter_C present[] = {{"cid", MYGRAM_FILTER_IS_NOT_NULL, ""}};
  MygramSearchOptions_C search = {};
  search.struct_size = sizeof(search);
  search.limit = 5;
  search.filters = present;
  search.filter_count = 1;
  search.query_mode = MYGRAM_QUERY_MATCH_ALL;
  MygramSearchResultWithHighlights_C* result = nullptr;
  ASSERT_EQ(mygramclient_search_with_options(client, "t", nullptr, &search, &result), 0)
      << mygramclient_get_last_error(client);
  mygramclient_free_search_result_with_highlights(result);

  mygramclient_disconnect(client);
  mygramclient_destroy(client);
  EXPECT_EQ(
      recorder.Commands(),
      (std::vector<std::string>{"COUNT t FILTER cid IS NULL FILTER score >= 5", "COUNT t", "COUNT t AND a AND b",
                                "COUNT t hello FILTER status = active", "SEARCH t FILTER cid IS NOT NULL LIMIT 5"}));
}
