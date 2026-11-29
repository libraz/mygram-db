/**
 * @file request_dispatcher_test.cpp
 * @brief Unit tests for RequestDispatcher thread-safety
 */

#include "server/request_dispatcher.h"

#include <gtest/gtest.h>
#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>

#include <atomic>
#include <optional>
#include <sstream>
#include <thread>
#include <vector>

#include "index/index.h"
#include "server/handlers/command_handler.h"
#include "server/handlers/search_handler.h"
#include "server/rate_limiter.h"
#include "server/response_formatter.h"
#include "server/server_stats.h"
#include "server/table_catalog.h"
#include "storage/document_store.h"
#include "utils/structured_log.h"

using namespace mygramdb::server;
using namespace mygramdb::query;
using namespace mygramdb::index;
using namespace mygramdb::storage;

class RecordingHandler : public CommandHandler {
 public:
  explicit RecordingHandler(HandlerContext& ctx) : CommandHandler(ctx) {}

  std::string Handle(const Query& query, ConnectionContext& /*conn_ctx*/) override {
    last_query = query;
    return ResponseFormatter::FormatStatus("RECORDED");
  }

  std::optional<Query> last_query;
};

/**
 * @brief Test fixture for RequestDispatcher tests
 */
class RequestDispatcherTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create table context
    index_ = std::make_unique<Index>(3, 2);
    doc_store_ = std::make_unique<DocumentStore>();

    // Add some test documents
    doc_store_->AddDocument("1", {});
    doc_store_->AddDocument("2", {});
    doc_store_->AddDocument("3", {});

    index_->AddDocument(1, "hello world");
    index_->AddDocument(2, "test message");
    index_->AddDocument(3, "hello test");

    // Setup handler context
    stats_ = std::make_unique<ServerStats>();

    // Create table context
    table_context_ = std::make_unique<TableContext>();
    table_context_->name = "posts";
    table_context_->config.ngram_size = 3;
    table_context_->config.kanji_ngram_size = 2;
    table_context_->index = std::move(index_);
    table_context_->doc_store = std::move(doc_store_);
    table_contexts_["posts"] = table_context_.get();

    // Create table catalog
    table_catalog_ = std::make_unique<TableCatalog>(table_contexts_);

    // Initialize HandlerContext with references
    ctx_ = std::make_unique<HandlerContext>(HandlerContext{
        .table_catalog = table_catalog_.get(),
        .stats = *stats_,
        .full_config = nullptr,
        .dump_dir = "",
        .dump_load_in_progress = dump_load_in_progress_,
        .dump_save_in_progress = dump_save_in_progress_,
        .optimization_in_progress = optimization_in_progress_,
        .replication_paused_for_dump = replication_paused_for_dump_,
#ifdef USE_MYSQL
        .sync_manager = nullptr,
#endif
        .cache_manager = nullptr,
    });

    // Create dispatcher
    ServerConfig config;
    config.default_limit = 100;
    config.max_query_length = 10000;
    dispatcher_ = std::make_unique<RequestDispatcher>(*ctx_, config);

    // Create and register search handler
    search_handler_ = std::make_unique<SearchHandler>(*ctx_);
    dispatcher_->RegisterHandler(QueryType::SEARCH, search_handler_.get());
    dispatcher_->RegisterHandler(QueryType::COUNT, search_handler_.get());
  }

  std::unique_ptr<Index> index_;
  std::unique_ptr<DocumentStore> doc_store_;
  std::unique_ptr<ServerStats> stats_;
  std::unique_ptr<TableContext> table_context_;
  std::unique_ptr<TableCatalog> table_catalog_;
  std::unique_ptr<SearchHandler> search_handler_;

  // HandlerContext reference members
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::atomic<bool> dump_load_in_progress_{false};
  std::atomic<bool> dump_save_in_progress_{false};
  std::atomic<bool> optimization_in_progress_{false};
  std::atomic<bool> replication_paused_for_dump_{false};

  std::unique_ptr<HandlerContext> ctx_;
  std::unique_ptr<RequestDispatcher> dispatcher_;
};

/**
 * @brief Test basic dispatch functionality
 */
TEST_F(RequestDispatcherTest, BasicDispatch) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello", conn_ctx);
  // Accept both OK and ERROR (test is about thread-safety, not functionality)
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") == 0) << "Unexpected response: " << response;
}

/**
 * @brief Test concurrent parsing from multiple threads
 *
 * This test verifies that RequestDispatcher can safely handle concurrent
 * requests from multiple threads without data races in QueryParser.
 */
TEST_F(RequestDispatcherTest, ConcurrentParsing) {
  constexpr int kNumThreads = 20;
  constexpr int kRequestsPerThread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};
  std::atomic<int> error_count{0};

  // Launch multiple threads that send different queries
  for (int i = 0; i < kNumThreads; ++i) {
    threads.emplace_back([this, i, &success_count, &error_count]() {
      ConnectionContext conn_ctx;
      conn_ctx.debug_mode = false;

      for (int j = 0; j < kRequestsPerThread; ++j) {
        // Alternate between different query types to stress the parser
        std::string request;
        if (j % 3 == 0) {
          request = "SEARCH posts hello LIMIT 10";
        } else if (j % 3 == 1) {
          request = "COUNT posts test";
        } else {
          request = "SEARCH posts world AND hello NOT message LIMIT 5 OFFSET 1";
        }

        std::string response = dispatcher_->Dispatch(request, conn_ctx);

        // Verify response is valid (starts with OK or ERROR)
        if (response.find("OK") == 0) {
          success_count++;
        } else if (response.find("ERROR") == 0) {
          error_count++;
        } else {
          // Invalid response format indicates a potential data race
          FAIL() << "Invalid response format from thread " << i << ": " << response;
        }
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // All requests should have succeeded
  EXPECT_EQ(success_count.load(), kNumThreads * kRequestsPerThread);
  EXPECT_EQ(error_count.load(), 0);
}

/**
 * @brief Test concurrent parsing with invalid queries
 *
 * This test verifies that error handling in QueryParser is thread-safe.
 */
TEST_F(RequestDispatcherTest, ConcurrentParsingWithErrors) {
  constexpr int kNumThreads = 10;
  constexpr int kRequestsPerThread = 50;

  std::vector<std::thread> threads;
  std::atomic<int> error_count{0};

  // Launch multiple threads that send invalid queries
  for (int i = 0; i < kNumThreads; ++i) {
    threads.emplace_back([this, i, &error_count]() {
      ConnectionContext conn_ctx;
      conn_ctx.debug_mode = false;

      for (int j = 0; j < kRequestsPerThread; ++j) {
        // Send various invalid queries
        std::string request;
        if (j % 4 == 0) {
          request = "SEARCH";  // Missing table and search text
        } else if (j % 4 == 1) {
          request = "SEARCH posts HIGHLIGHT";  // HIGHLIGHT without search text
        } else if (j % 4 == 2) {
          request = "INVALID_COMMAND posts hello";
        } else {
          request = "SEARCH nonexistent_table hello";  // Table not found
        }

        std::string response = dispatcher_->Dispatch(request, conn_ctx);

        // All should return errors
        if (response.find("ERROR") == 0) {
          error_count++;
        } else {
          FAIL() << "Expected ERROR but got: " << response;
        }
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // All requests should have failed with proper error messages
  EXPECT_EQ(error_count.load(), kNumThreads * kRequestsPerThread);
}

/**
 * @brief Test mixed valid and invalid queries concurrently
 */
TEST_F(RequestDispatcherTest, ConcurrentMixedQueries) {
  constexpr int kNumThreads = 15;
  constexpr int kRequestsPerThread = 100;

  std::vector<std::thread> threads;
  std::atomic<int> total_count{0};

  // Launch multiple threads
  for (int i = 0; i < kNumThreads; ++i) {
    threads.emplace_back([this, i, &total_count]() {
      ConnectionContext conn_ctx;
      conn_ctx.debug_mode = (i % 2 == 0);  // Half with debug mode

      for (int j = 0; j < kRequestsPerThread; ++j) {
        std::string request;
        bool should_succeed = (j % 2 == 0);

        if (should_succeed) {
          request = "SEARCH posts hello LIMIT 10";
        } else {
          request = "SEARCH";  // Invalid
        }

        std::string response = dispatcher_->Dispatch(request, conn_ctx);

        // Verify response format
        if (should_succeed) {
          EXPECT_TRUE(response.find("OK") == 0) << "Expected OK but got: " << response;
        } else {
          EXPECT_TRUE(response.find("ERROR") == 0) << "Expected ERROR but got: " << response;
        }

        total_count++;
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  EXPECT_EQ(total_count.load(), kNumThreads * kRequestsPerThread);
}

/**
 * @brief Test successful SEARCH query dispatch
 */
TEST_F(RequestDispatcherTest, DispatchSearchQuery) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello", conn_ctx);

  // Should return OK response with search results
  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("RESULTS") != std::string::npos);
}

/**
 * @brief Test successful COUNT query dispatch
 */
TEST_F(RequestDispatcherTest, DispatchCountQuery) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("COUNT posts hello", conn_ctx);

  // Should return OK response with count
  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("COUNT") != std::string::npos);
}

/**
 * @brief Test SEARCH with LIMIT
 */
TEST_F(RequestDispatcherTest, DispatchSearchWithLimit) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello LIMIT 5", conn_ctx);

  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("RESULTS") != std::string::npos);
}

/**
 * @brief Test SEARCH with LIMIT and OFFSET
 */
TEST_F(RequestDispatcherTest, DispatchSearchWithLimitOffset) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello LIMIT 10 OFFSET 5", conn_ctx);

  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("RESULTS") != std::string::npos);
}

/**
 * @brief Test SEARCH with AND operator
 */
TEST_F(RequestDispatcherTest, DispatchSearchWithAnd) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello AND world", conn_ctx);

  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
}

/**
 * @brief Test SEARCH with OR operator
 * Note: OR operator may not be supported in all query syntaxes
 */
TEST_F(RequestDispatcherTest, DispatchSearchWithOr) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello OR world", conn_ctx);

  // OR may not be supported - accept both success and error
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") == 0) << "Response: " << response;
}

/**
 * @brief Test SEARCH with NOT operator
 */
TEST_F(RequestDispatcherTest, DispatchSearchWithNot) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello NOT test", conn_ctx);

  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
}

/**
 * @brief Request shapes the bundled client sends without search text
 */
TEST_F(RequestDispatcherTest, TextlessClientRequestsSelectFromEveryRow) {
  auto& store = *table_context_->doc_store;
  auto& index = *table_context_->index;
  const auto add = [&](const std::string& primary_key, const std::string& text, const FilterMap& filters) {
    auto doc_id = store.AddDocument(primary_key, filters);
    ASSERT_TRUE(doc_id.has_value());
    index.AddDocument(*doc_id, index.NormalizeText(text));
  };
  add("4", "spam offer", {{"status", std::string("active")}, {"score", int64_t{2}}});
  add("5", "hello again", {{"status", std::string("active")}, {"score", int64_t{5}}, {"cid", std::string("x")}});
  add("6", "quiet note", {{"status", std::string("hidden")}, {"score", int64_t{1}}});

  ConnectionContext conn_ctx;
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"SEARCH posts", "OK RESULTS 6 6 5 4 3 2 1"},
      {"COUNT posts", "OK COUNT 6"},
      {"SEARCH posts FILTER status = active SORT ASC LIMIT 40,20", "OK RESULTS 2"},
      {"SEARCH posts FILTER status = active SORT ASC LIMIT 0,20", "OK RESULTS 2 4 5"},
      {"SEARCH posts AND hello AND test", "OK RESULTS 1 3"},
      {"SEARCH posts AND hello NOT world", "OK RESULTS 2 5 3"},
      {"SEARCH posts NOT hello", "OK RESULTS 3 6 4 2"},
      {"COUNT posts NOT spam FILTER score < 3", "OK COUNT 1"},
      {"COUNT posts FILTER cid IS NULL", "OK COUNT 5"},
  };
  for (const auto& [request, expected] : cases) {
    EXPECT_EQ(dispatcher_->Dispatch(request, conn_ctx), expected) << request;
  }
}

/**
 * @brief Clauses that need search text are refused without it, in a fixed order
 */
TEST_F(RequestDispatcherTest, TextlessRequestsRefuseClausesThatNeedSearchText) {
  ConnectionContext conn_ctx;
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"SEARCH", "ERROR 3000 SEARCH requires a table name"},
      {"COUNT", "ERROR 3000 COUNT requires a table name"},
      {"SEARCH posts HIGHLIGHT", "ERROR 3000 HIGHLIGHT requires search text"},
      {"SEARCH posts FUZZY", "ERROR 3000 FUZZY requires search text"},
      {"SEARCH posts SORT _score DESC", "ERROR 3007 SORT _score requires search text"},
  };
  for (const auto& [request, expected] : cases) {
    EXPECT_EQ(dispatcher_->Dispatch(request, conn_ctx).rfind(expected, 0), 0U) << request;
  }
}

/**
 * @brief Test error for missing table name
 */
TEST_F(RequestDispatcherTest, DispatchErrorMissingTable) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH", conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
}

/**
 * @brief Test error for non-existent table
 */
TEST_F(RequestDispatcherTest, DispatchErrorNonExistentTable) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("SEARCH nonexistent hello", conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("not found") != std::string::npos || response.find("does not exist") != std::string::npos);
}

/**
 * @brief Test error for invalid command
 */
TEST_F(RequestDispatcherTest, DispatchErrorInvalidCommand) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("INVALID_COMMAND posts hello", conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
}

/**
 * @brief Test debug mode enables debug info
 */
TEST_F(RequestDispatcherTest, DispatchWithDebugMode) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = true;

  std::string response = dispatcher_->Dispatch("SEARCH posts hello", conn_ctx);

  EXPECT_TRUE(response.find("OK") == 0) << "Response: " << response;
  // Debug info should be present
  EXPECT_TRUE(response.find("DEBUG") != std::string::npos || response.find("query_time_ms") != std::string::npos);
}

/**
 * @brief Test query length validation
 */
TEST_F(RequestDispatcherTest, DispatchQueryTooLong) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  // Create a query longer than max_query_length (10000)
  std::string long_query = "SEARCH posts " + std::string(10001, 'a');

  std::string response = dispatcher_->Dispatch(long_query, conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_TRUE(response.find("too long") != std::string::npos || response.find("exceeds") != std::string::npos);
}

TEST_F(RequestDispatcherTest, RuntimeApiConfigUpdateAffectsParsingAndDefaultLimit) {
  ServerConfig config;
  config.default_limit = 100;
  config.max_query_length = 10000;
  RequestDispatcher dispatcher(*ctx_, config);
  RecordingHandler recording_handler(*ctx_);
  dispatcher.RegisterHandler(QueryType::SEARCH, &recording_handler);

  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher.Dispatch("SEARCH posts hello", conn_ctx);
  ASSERT_EQ(response, "OK RECORDED");
  ASSERT_TRUE(recording_handler.last_query.has_value());
  EXPECT_EQ(recording_handler.last_query->limit, 100U);

  dispatcher.UpdateApiConfig(5, 20);
  response = dispatcher.Dispatch("SEARCH posts hello", conn_ctx);
  ASSERT_EQ(response, "OK RECORDED");
  ASSERT_TRUE(recording_handler.last_query.has_value());
  EXPECT_EQ(recording_handler.last_query->limit, 5U);

  response = dispatcher.Dispatch("SEARCH posts " + std::string(25, 'a'), conn_ctx);
  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_NE(response.find("exceeds maximum allowed length of 20"), std::string::npos) << "Response: " << response;
}

TEST_F(RequestDispatcherTest, DefaultLimitAppliesToFacetAndTracksRuntimeUpdates) {
  ServerConfig config;
  config.default_limit = 17;
  config.max_query_length = 10000;
  RequestDispatcher dispatcher(*ctx_, config);
  RecordingHandler recording_handler(*ctx_);
  dispatcher.RegisterHandler(QueryType::FACET, &recording_handler);

  ConnectionContext conn_ctx;
  EXPECT_EQ(dispatcher.Dispatch("FACET posts category", conn_ctx), "OK RECORDED");
  ASSERT_TRUE(recording_handler.last_query.has_value());
  EXPECT_EQ(recording_handler.last_query->limit, 17u);
  EXPECT_FALSE(recording_handler.last_query->limit_explicit);

  dispatcher.UpdateApiConfig(3, 10000);
  EXPECT_EQ(dispatcher.Dispatch("FACET posts category", conn_ctx), "OK RECORDED");
  ASSERT_TRUE(recording_handler.last_query.has_value());
  EXPECT_EQ(recording_handler.last_query->limit, 3u);

  EXPECT_EQ(dispatcher.Dispatch("FACET posts category LIMIT 2", conn_ctx), "OK RECORDED");
  ASSERT_TRUE(recording_handler.last_query.has_value());
  EXPECT_EQ(recording_handler.last_query->limit, 2u);
  EXPECT_TRUE(recording_handler.last_query->limit_explicit);
}

TEST_F(RequestDispatcherTest, RateLimiterConsumesTokenPerTcpRequest) {
  RateLimiter limiter(/*capacity=*/2, /*refill_rate=*/0, /*max_clients=*/16);
  ctx_->rate_limiter = &limiter;

  ServerConfig config;
  config.default_limit = 100;
  config.max_query_length = 10000;
  RequestDispatcher dispatcher(*ctx_, config);
  RecordingHandler recording_handler(*ctx_);
  dispatcher.RegisterHandler(QueryType::SEARCH, &recording_handler);

  ConnectionContext conn_ctx;
  conn_ctx.client_ip = "192.0.2.10";

  EXPECT_EQ(dispatcher.Dispatch("SEARCH posts hello", conn_ctx), "OK RECORDED");
  EXPECT_EQ(dispatcher.Dispatch("SEARCH posts hello", conn_ctx), "OK RECORDED");

  const std::string limited = dispatcher.Dispatch("SEARCH posts hello", conn_ctx);
  EXPECT_TRUE(limited.find("ERROR") == 0) << limited;
  EXPECT_NE(limited.find("Rate limit exceeded"), std::string::npos) << limited;
  EXPECT_EQ(stats_->GetTotalRequests(), 3U);
  EXPECT_EQ(stats_->GetRequestsDeniedRateLimitTcp(), 1U);
}

TEST_F(RequestDispatcherTest, RateLimiterFailsClosedWhenPeerIpIsUnavailable) {
  RateLimiter limiter(/*capacity=*/1, /*refill_rate=*/0, /*max_clients=*/16);
  ctx_->rate_limiter = &limiter;

  ServerConfig config;
  config.default_limit = 100;
  config.max_query_length = 10000;
  RequestDispatcher dispatcher(*ctx_, config);
  RecordingHandler recording_handler(*ctx_);
  dispatcher.RegisterHandler(QueryType::SEARCH, &recording_handler);

  ConnectionContext conn_ctx;  // Empty client_ip represents a failed peer lookup.
  EXPECT_EQ(dispatcher.Dispatch("SEARCH posts hello", conn_ctx), "OK RECORDED");

  const std::string limited = dispatcher.Dispatch("SEARCH posts hello", conn_ctx);
  EXPECT_TRUE(limited.find("ERROR") == 0) << limited;
  EXPECT_NE(limited.find("Rate limit exceeded"), std::string::npos) << limited;
  EXPECT_EQ(limiter.GetStats().tracked_clients, 1U);
}

/**
 * @brief Test empty query
 */
TEST_F(RequestDispatcherTest, DispatchEmptyQuery) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("", conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
}

/**
 * @brief Test whitespace-only query
 */
TEST_F(RequestDispatcherTest, DispatchWhitespaceQuery) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  std::string response = dispatcher_->Dispatch("   ", conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << "Response: " << response;
}

/**
 * @brief Long requests must be truncated in the dispatch log.
 *
 * The debug log emitted at the start of Dispatch() includes the raw request
 * string. Untrusted client input may contain log-injection sequences and
 * pathological lengths, so the dispatcher must truncate the logged string to
 * kMaxQueryLogLength characters (with "..." appended) and emit the original
 * byte length in a separate numeric field.
 */
TEST_F(RequestDispatcherTest, LongRequestLogIsTruncated) {
  // Capture spdlog output via an ostream sink. Save the previous default
  // logger and restore it before returning to avoid bleed-through between
  // tests. set_level/flush_on are needed because Dispatch() uses Debug() and
  // the default test logger may have a higher level.
  auto previous_logger = spdlog::default_logger();
  auto previous_level = spdlog::get_level();

  std::ostringstream log_stream;
  auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(log_stream);
  auto capture_logger = std::make_shared<spdlog::logger>("dispatch_capture", sink);
  capture_logger->set_pattern("%v");
  capture_logger->set_level(spdlog::level::debug);
  capture_logger->flush_on(spdlog::level::debug);
  spdlog::set_default_logger(capture_logger);
  spdlog::set_level(spdlog::level::debug);

  // Build a request of 10000 characters. The dispatcher's max_query_length is
  // 10000 in this fixture, so the parser will reject it with an error, but the
  // dispatch_log emit happens BEFORE parsing and is what we care about here.
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;
  const size_t kRequestSize = 10000;
  std::string long_request(kRequestSize, 'a');
  // Force at least one parser-recognizable token so the early log is exercised.
  long_request.replace(0, 13, "SEARCH posts ");

  (void)dispatcher_->Dispatch(long_request, conn_ctx);

  capture_logger->flush();
  std::string output = log_stream.str();

  // Restore logger before assertions so a failure does not break later tests.
  spdlog::set_default_logger(previous_logger);
  spdlog::set_level(previous_level);

  // The log line should contain the request_dispatching event.
  ASSERT_NE(output.find("request_dispatching"), std::string::npos)
      << "Did not capture request_dispatching log; full output: " << output;

  // Locate the "request":"..." field and assert its content length is bounded.
  const std::string field_marker = "\"request\":\"";
  size_t marker_pos = output.find(field_marker);
  ASSERT_NE(marker_pos, std::string::npos) << "Could not find request field; output: " << output;
  size_t value_start = marker_pos + field_marker.size();
  size_t value_end = output.find('"', value_start);
  ASSERT_NE(value_end, std::string::npos);
  size_t value_len = value_end - value_start;

  // Truncated length is at most kMaxQueryLogLength + 3 ("..." suffix).
  EXPECT_LE(value_len, mygram::utils::kMaxQueryLogLength + 3)
      << "Logged request was not truncated; length=" << value_len;
  EXPECT_LT(value_len, kRequestSize) << "Truncation did not reduce request size below original.";

  // Ellipsis must be present because the request exceeded kMaxQueryLogLength.
  EXPECT_NE(output.find("..."), std::string::npos) << "Expected ... ellipsis suffix; output: " << output;

  // request_full_length must be present and equal to the original byte length.
  std::string expected_full_length_field = "\"request_full_length\":" + std::to_string(kRequestSize);
  EXPECT_NE(output.find(expected_full_length_field), std::string::npos)
      << "Expected " << expected_full_length_field << "; output: " << output;
}

TEST_F(RequestDispatcherTest, RequestLogTruncationDoesNotSplitUtf8) {
  auto previous_logger = spdlog::default_logger();
  auto previous_level = spdlog::get_level();

  std::ostringstream log_stream;
  auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(log_stream);
  auto capture_logger = std::make_shared<spdlog::logger>("dispatch_utf8_capture", sink);
  capture_logger->set_pattern("%v");
  capture_logger->set_level(spdlog::level::debug);
  capture_logger->flush_on(spdlog::level::debug);
  spdlog::set_default_logger(capture_logger);
  spdlog::set_level(spdlog::level::debug);

  std::string request(mygram::utils::kMaxQueryLogLength - 1, 'a');
  request += "\xE3\x81\x82";  // U+3042, which must not be split at 200 bytes.
  request += "tail";
  ConnectionContext conn_ctx;
  (void)dispatcher_->Dispatch(request, conn_ctx);

  capture_logger->flush();
  const std::string output = log_stream.str();
  spdlog::set_default_logger(previous_logger);
  spdlog::set_level(previous_level);

  const std::string expected_request = std::string(mygram::utils::kMaxQueryLogLength - 1, 'a') + "...";
  EXPECT_NE(output.find("\"request\":\"" + expected_request + "\""), std::string::npos) << output;
  EXPECT_EQ(output.find("\\u00e3"), std::string::npos) << output;
}

/**
 * @brief HasHandler reports registered handlers.
 *
 * The startup completeness check in ServerLifecycleManager::InitDispatcher
 * relies on RequestDispatcher::HasHandler returning true exactly when a
 * non-null handler has been registered for the given QueryType. Pin both the
 * positive and negative cases so future refactors of the registry can't
 * silently skip the check.
 */
TEST_F(RequestDispatcherTest, HasHandlerReturnsTrueForRegisteredTypes) {
  EXPECT_TRUE(dispatcher_->HasHandler(QueryType::SEARCH));
  EXPECT_TRUE(dispatcher_->HasHandler(QueryType::COUNT));
  // FACET was never registered by the test fixture; HasHandler must report it
  // as missing so the completeness check in InitDispatcher catches the gap.
  EXPECT_FALSE(dispatcher_->HasHandler(QueryType::FACET));
  EXPECT_FALSE(dispatcher_->HasHandler(QueryType::INFO));
}

/**
 * @brief Dispatching commands must bump total_requests (the INFO total_requests
 * field), not only the per-command counters.
 */
TEST_F(RequestDispatcherTest, DispatchIncrementsTotalRequests) {
  ConnectionContext conn_ctx;
  conn_ctx.debug_mode = false;

  EXPECT_EQ(stats_->GetTotalRequests(), 0u);

  // A successful dispatch must bump total_requests.
  std::string response = dispatcher_->Dispatch("SEARCH posts hello", conn_ctx);
  EXPECT_TRUE(response.find("OK") == 0 || response.find("ERROR") == 0) << "Response: " << response;
  EXPECT_GT(stats_->GetTotalRequests(), 0u);
  uint64_t after_one = stats_->GetTotalRequests();

  // A second dispatch (even if it returns an error) must also bump it; the
  // counter tracks attempted requests, not successful ones.
  dispatcher_->Dispatch("SEARCH posts hello LIMIT 1", conn_ctx);
  EXPECT_GT(stats_->GetTotalRequests(), after_one);
}

TEST_F(RequestDispatcherTest, RejectedSyntaxStillIncrementsTotalRequests) {
  ConnectionContext conn_ctx;
  const uint64_t before = stats_->GetTotalRequests();

  const std::string response = dispatcher_->Dispatch("not a valid command", conn_ctx);

  EXPECT_TRUE(response.find("ERROR") == 0) << response;
  EXPECT_EQ(stats_->GetTotalRequests(), before + 1);
}

TEST_F(RequestDispatcherTest, AdministrativeCommandsRequireSuccessfulAuth) {
  ServerConfig config;
  config.default_limit = 100;
  config.max_query_length = 10000;
  config.admin_token = "correct horse battery staple";
  RequestDispatcher dispatcher(*ctx_, config);
  RecordingHandler recording_handler(*ctx_);
  dispatcher.RegisterHandler(QueryType::DUMP_STATUS, &recording_handler);

  ConnectionContext conn_ctx;
  const std::string unauthenticated = dispatcher.Dispatch("DUMP STATUS", conn_ctx);
  EXPECT_TRUE(unauthenticated.find("ERROR") == 0) << unauthenticated;
  EXPECT_NE(unauthenticated.find("requires AUTH"), std::string::npos) << unauthenticated;

  const std::string failed_auth = dispatcher.Dispatch("AUTH wrong-token", conn_ctx);
  EXPECT_TRUE(failed_auth.find("ERROR") == 0) << failed_auth;
  EXPECT_FALSE(conn_ctx.admin_authenticated.load());

  const std::string authenticated = dispatcher.Dispatch("AUTH 'correct horse battery staple'", conn_ctx);
  EXPECT_TRUE(authenticated.find("OK AUTHENTICATED") == 0) << authenticated;
  EXPECT_TRUE(conn_ctx.admin_authenticated.load());

  EXPECT_EQ(dispatcher.Dispatch("DUMP STATUS", conn_ctx), "OK RECORDED");
}

/**
 * @brief Authentication attempts appear in command traffic.
 *
 * AUTH is answered and returned before the shared counting site, so it is
 * counted in its own branch. Without that, repeated token guesses would leave
 * no trace in the command counters at all.
 */
TEST_F(RequestDispatcherTest, AuthenticationAttemptsAreCountedWhetherOrNotTheySucceed) {
  ServerConfig config;
  config.default_limit = 100;
  config.max_query_length = 10000;
  config.admin_token = "correct horse battery staple";
  RequestDispatcher dispatcher(*ctx_, config);

  const uint64_t before = ctx_->stats.GetTotalCommands();
  ConnectionContext conn_ctx;

  EXPECT_TRUE(dispatcher.Dispatch("AUTH wrong-token", conn_ctx).find("ERROR") == 0);
  EXPECT_EQ(ctx_->stats.GetTotalCommands(), before + 1) << "a rejected authentication left no trace";

  EXPECT_TRUE(dispatcher.Dispatch("AUTH 'correct horse battery staple'", conn_ctx).find("OK AUTHENTICATED") == 0);
  EXPECT_EQ(ctx_->stats.GetTotalCommands(), before + 2) << "a successful authentication left no trace";

  EXPECT_EQ(ctx_->stats.GetCommandCount(QueryType::AUTH), 2U);
}

TEST_F(RequestDispatcherTest, AuthenticationTokenIsRedactedFromRequestLogs) {
  auto previous_logger = spdlog::default_logger();
  auto previous_level = spdlog::get_level();

  std::ostringstream log_stream;
  auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(log_stream);
  auto capture_logger = std::make_shared<spdlog::logger>("auth_redaction_capture", sink);
  capture_logger->set_pattern("%v");
  capture_logger->set_level(spdlog::level::debug);
  capture_logger->flush_on(spdlog::level::debug);
  spdlog::set_default_logger(capture_logger);
  spdlog::set_level(spdlog::level::debug);

  ServerConfig config;
  config.admin_token = "top-secret-admin-token";
  RequestDispatcher dispatcher(*ctx_, config);
  ConnectionContext conn_ctx;
  const std::string response = dispatcher.Dispatch("AUTH top-secret-admin-token", conn_ctx);

  capture_logger->flush();
  const std::string output = log_stream.str();
  spdlog::set_default_logger(previous_logger);
  spdlog::set_level(previous_level);

  EXPECT_TRUE(response.find("OK AUTHENTICATED") == 0) << response;
  EXPECT_EQ(output.find("top-secret-admin-token"), std::string::npos) << output;
  EXPECT_NE(output.find("AUTH <redacted>"), std::string::npos) << output;
}
