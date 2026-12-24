/**
 * @file http_tcp_consistency_test.cpp
 * @brief Cross-protocol consistency tests for the HTTP and TCP search paths
 *
 * Both the HTTP and TCP search handlers should produce equivalent result
 * counts because they share the same search_pipeline::ExecuteFullPipeline
 * implementation. This file pins that contract by querying both endpoints
 * against the same in-memory table and asserting that the result/count
 * matches.
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <nlohmann/json.hpp>
#include <sstream>
#include <thread>
#include <vector>

#include "client/mygramclient.h"
#include "client/mygramclient_c.h"
#include "config/config.h"
#include "http_tcp_consistency_fixture.h"
#include "index/index.h"
#include "server/http_server.h"
#include "server/response_formatter.h"
#include "server/tcp_server.h"
#include "support/network_test_utils.h"
#include "tcp_server_test_helpers.h"

using json = nlohmann::json;

namespace mygramdb {
namespace index {

/// Index grants this name access to its optimization hook.
class OptimizeConcurrencyTest {
 public:
  static void SetPublishHook(Index& index, std::function<void()> hook) {
    index.before_batch_optimization_publish_hook_for_test_ = std::move(hook);
  }
};

}  // namespace index

namespace server {

namespace {

std::string RepeatUtf8(std::string_view character, size_t count) {
  std::string text;
  text.reserve(character.size() * count);
  for (size_t i = 0; i < count; ++i) {
    text.append(character);
  }
  return text;
}

// Map the "<pk>\t<snippet>" body lines of a highlighted SEARCH frame.
std::map<std::string, std::string> ParseTcpHighlightSnippets(const std::string& response) {
  std::istringstream stream(response);
  std::string header;
  std::getline(stream, header);

  std::map<std::string, std::string> snippets;
  std::string line;
  while (std::getline(stream, line)) {
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }
    const auto tab_pos = line.find('\t');
    if (tab_pos == std::string::npos) {
      continue;
    }
    snippets.emplace(line.substr(0, tab_pos), line.substr(tab_pos + 1));
  }
  return snippets;
}

std::map<std::string, std::string> HttpHighlightSnippets(const std::string& body) {
  const json parsed = json::parse(body);
  std::map<std::string, std::string> snippets;
  for (const auto& result : parsed["results"]) {
    snippets.emplace(result["primary_key"].get<std::string>(), result["highlight"].get<std::string>());
  }
  return snippets;
}

}  // namespace

#ifdef USE_MYSQL
TEST_F(HttpTcpConsistencyTest, TcpInfoReplicationFieldsRequireAuthenticationOnTheLiveConnection) {
  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_port_;
  client::MygramClient client(client_config);
  ASSERT_TRUE(client.Connect());

  const auto unauthenticated = client.SendCommand("INFO");
  ASSERT_TRUE(unauthenticated);
  EXPECT_NE(unauthenticated->find("OK INFO"), std::string::npos) << *unauthenticated;
  EXPECT_EQ(unauthenticated->find("replication_"), std::string::npos) << *unauthenticated;

  const auto authenticated = client.SendCommand("AUTH maintenance-secret");
  ASSERT_TRUE(authenticated);
  EXPECT_EQ(*authenticated, "OK AUTHENTICATED");

  const auto info = client.SendCommand("INFO");
  ASSERT_TRUE(info);
  EXPECT_NE(info->find("replication_gtid: uuid:1-42"), std::string::npos) << *info;
  EXPECT_NE(info->find("replication_events: 4321"), std::string::npos) << *info;
  EXPECT_NE(info->find("replication_inserts_applied:"), std::string::npos) << *info;
}
#endif

TEST_F(HttpTcpConsistencyTest, HttpOptimizeUsesSharedMaintenanceHandler) {
  httplib::Client client("127.0.0.1", http_port_);
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};

  auto all_tables = client.Post("/optimize", headers, "{}", "application/json");
  ASSERT_TRUE(all_tables);
  ASSERT_EQ(all_tables->status, 200) << all_tables->body;
  auto all_body = json::parse(all_tables->body);
  EXPECT_EQ(all_body["status"], "ok");
  EXPECT_NE(all_body["result"].get<std::string>().find("OPTIMIZED tables=1"), std::string::npos);

  auto one_table = client.Post("/optimize", headers, R"({"table":"app.articles"})", "application/json; charset=utf-8");
  ASSERT_TRUE(one_table);
  ASSERT_EQ(one_table->status, 200) << one_table->body;
  auto one_body = json::parse(one_table->body);
  EXPECT_NE(one_body["result"].get<std::string>().find("OPTIMIZED tables=1"), std::string::npos);

  EXPECT_EQ(http_server_->GetStats().GetCommandCount(query::QueryType::OPTIMIZE), 2U);
}

// A refusal that holds for every table is reported before the table is looked up.
TEST_F(HttpTcpConsistencyTest, OptimizeReportsABusyServerBeforeAnUnknownTable) {
  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_port_;
  client::MygramClient tcp_client(client_config);
  ASSERT_TRUE(tcp_client.Connect());
  ASSERT_TRUE(tcp_client.SendCommand("AUTH maintenance-secret"));

  httplib::Client http_client("127.0.0.1", http_port_);
  const httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};

  const auto expect_same_fault = [&](mygram::utils::ErrorCode code, int http_status) {
    const auto tcp_response = tcp_client.SendCommand("OPTIMIZE app.missing");
    ASSERT_TRUE(tcp_response);
    EXPECT_EQ(ParseTcpErrorCode(*tcp_response), static_cast<int>(code)) << *tcp_response;
    auto response = http_client.Post("/optimize", headers, R"({"table":"app.missing"})", "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, http_status) << response->body;
    EXPECT_EQ(json::parse(response->body)["error_code"], static_cast<int>(code)) << response->body;
  };

  {
    SCOPED_TRACE("dump load in progress");
    tcp_server_->GetDumpLoadInProgressFlag()->store(true);
    expect_same_fault(mygram::utils::ErrorCode::kServerBusy, 503);
    tcp_server_->GetDumpLoadInProgressFlag()->store(false);
  }
  {
    SCOPED_TRACE("another long operation in progress");
    const auto dump = tcp_server_->GetOperationCoordinator()->Acquire(LongOperation::kDumpSave, "save dump", "a.dmp");
    ASSERT_TRUE(dump);
    expect_same_fault(mygram::utils::ErrorCode::kServerBusy, 503);
  }
  {
    SCOPED_TRACE("SYNC in progress");
    const auto sync = tcp_server_->GetOperationCoordinator()->Acquire(LongOperation::kSync, "start SYNC", "articles");
    ASSERT_TRUE(sync);
    expect_same_fault(mygram::utils::ErrorCode::kSyncAlreadyInProgress, 503);
  }
  SCOPED_TRACE("idle");
  expect_same_fault(mygram::utils::ErrorCode::kTableNotFound, 404);
}

// HTTP asks the handler before judging the table, and passes a 6030 refusal through as 503.
/// Shuts the servers down while the first of several batches of an OPTIMIZE is held.
class OptimizeShutdownTest : public HttpTcpConsistencyTest {
 protected:
  static constexpr std::chrono::seconds kWaitLimit{10};

  void SetUp() override {
    HttpTcpConsistencyTest::SetUp();
    if (IsSkipped() || HasFatalFailure()) {
      return;
    }
    // Every two-character term over this alphabet is more than one batch.
    const std::string alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
    index::DocId doc_id = 1000;
    for (const char first : alphabet) {
      for (const char second : alphabet) {
        table_ctx_.index->AddDocument(doc_id++, std::string{first, second});
      }
    }
    index::OptimizeConcurrencyTest::SetPublishHook(*table_ctx_.index, [this] {
      if (batches_.fetch_add(1) == 0) {
        held_.set_value();
        released_.wait_for(kWaitLimit);
      }
    });
  }

  void TearDown() override {
    ReleaseBatch();
    HttpTcpConsistencyTest::TearDown();
  }

  void ReleaseBatch() {
    if (!released_once_) {
      released_once_ = true;
      release_.set_value();
    }
  }

  /// Starts the shutdown the way the application orders it.
  std::future<bool> BeginShutdown() {
    return std::async(std::launch::async, [this] {
      tcp_server_->BeginShutdown();
      http_server_->Stop();
      return tcp_server_->Stop().has_value();
    });
  }

  bool WaitUntilOperationsAreRefused() {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto acquired = tcp_server_->GetOperationCoordinator()->Acquire(LongOperation::kOptimize, "optimize");
      if (!acquired && acquired.error().code() == mygram::utils::ErrorCode::kServerShuttingDown) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
  }

  std::string OptimizeOverTcp() {
    client::ClientConfig client_config;
    client_config.host = "127.0.0.1";
    client_config.port = tcp_port_;
    client_config.timeout_ms = 15000;
    client::MygramClient client(client_config);
    if (!client.Connect() || !client.SendCommand("AUTH maintenance-secret")) {
      return "not connected";
    }
    const auto response = client.SendCommand("OPTIMIZE app.articles");
    return response ? *response : response.error().to_string();
  }

  httplib::Result OptimizeOverHttp() {
    httplib::Client client("127.0.0.1", http_port_);
    client.set_read_timeout(15);
    return client.Post("/optimize", {{"Authorization", "Bearer maintenance-secret"}}, R"({"table":"app.articles"})",
                       "application/json");
  }

  static constexpr const char* kCancelledMessage =
      "Optimization of 'app.articles' was cancelled: server is shutting down";

  std::atomic<int> batches_{0};
  std::promise<void> held_;
  std::promise<void> release_;
  std::shared_future<void> released_{release_.get_future().share()};
  bool released_once_ = false;
};

TEST_F(OptimizeShutdownTest, TcpRefusesNewOperationsWhileTheHttpServerStops) {
  auto running = std::async(std::launch::async, [this] { return OptimizeOverHttp(); });
  ASSERT_EQ(held_.get_future().wait_for(kWaitLimit), std::future_status::ready);
  auto stopped = BeginShutdown();

  EXPECT_TRUE(WaitUntilOperationsAreRefused());
  EXPECT_EQ(stopped.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
  EXPECT_EQ(OptimizeOverTcp(), "ERROR 6027 Cannot optimize for 'app.articles': server is shutting down");

  ReleaseBatch();
  EXPECT_TRUE(stopped.get());
}

TEST_F(OptimizeShutdownTest, HttpOptimizeEndsAfterTheCurrentBatch) {
  auto running = std::async(std::launch::async, [this] { return OptimizeOverHttp(); });
  ASSERT_EQ(held_.get_future().wait_for(kWaitLimit), std::future_status::ready);
  auto stopped = BeginShutdown();
  EXPECT_TRUE(WaitUntilOperationsAreRefused());
  ReleaseBatch();

  const auto response = running.get();
  EXPECT_TRUE(stopped.get());
  ASSERT_TRUE(response) << httplib::to_string(response.error());
  EXPECT_EQ(response->status, 503) << response->body;
  const auto body = json::parse(response->body);
  EXPECT_EQ(body.value("error_code", 0), static_cast<int>(mygram::utils::ErrorCode::kServerShuttingDown));
  EXPECT_EQ(body.value("error", ""), kCancelledMessage);
  EXPECT_EQ(batches_.load(), 1);
}

TEST_F(OptimizeShutdownTest, TcpOptimizeEndsAfterTheCurrentBatch) {
  auto running = std::async(std::launch::async, [this] { return OptimizeOverTcp(); });
  ASSERT_EQ(held_.get_future().wait_for(kWaitLimit), std::future_status::ready);
  auto stopped = BeginShutdown();
  EXPECT_TRUE(WaitUntilOperationsAreRefused());
  ReleaseBatch();

  EXPECT_EQ(running.get(), std::string("ERROR 6027 ") + kCancelledMessage);
  EXPECT_TRUE(stopped.get());
  EXPECT_EQ(batches_.load(), 1);
}

TEST_F(HttpTcpConsistencyTest, HttpOptimizePassesARefusalThroughForAnUnknownTable) {
  std::string requested_table;
  http_server_->SetOptimizeCallback([&requested_table](const std::string& table) {
    requested_table = table;
    return ResponseFormatter::FormatError("Memory critically low. Cannot start optimization: ",
                                          mygram::utils::ErrorCode::kServerBusy);
  });

  httplib::Client client("127.0.0.1", http_port_);
  const httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto response = client.Post("/optimize", headers, R"({"table":"app.missing"})", "application/json");
  ASSERT_TRUE(response);
  EXPECT_EQ(response->status, 503) << response->body;
  EXPECT_EQ(json::parse(response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kServerBusy))
      << response->body;
  EXPECT_EQ(requested_table, "app.missing");
}

// A table without its index does not heal by waiting, so it is not a 503.
TEST_F(HttpTcpConsistencyTest, OptimizeReportsATableWithoutAnIndexAlikeOnBothSurfaces) {
  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_port_;
  client::MygramClient tcp_client(client_config);
  ASSERT_TRUE(tcp_client.Connect());
  ASSERT_TRUE(tcp_client.SendCommand("AUTH maintenance-secret"));
  table_ctx_.index.reset();

  const auto tcp_response = tcp_client.SendCommand("OPTIMIZE app.articles");
  ASSERT_TRUE(tcp_response);
  EXPECT_EQ(*tcp_response, "ERROR 5 Index or document store not available for table: app.articles");

  httplib::Client http_client("127.0.0.1", http_port_);
  const httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto response = http_client.Post("/optimize", headers, R"({"table":"app.articles"})", "application/json");
  ASSERT_TRUE(response);
  EXPECT_EQ(response->status, 500) << response->body;
  const auto body = json::parse(response->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kInternalError));
  EXPECT_EQ(body["error"], "Index or document store not available for table: app.articles");
}

// An empty name is a fault in the request, not a command and not "all tables".
TEST_F(HttpTcpConsistencyTest, OptimizeRejectsAnEmptyTableNameWithoutCountingACommand) {
  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_port_;
  client::MygramClient tcp_client(client_config);
  ASSERT_TRUE(tcp_client.Connect());
  ASSERT_TRUE(tcp_client.SendCommand("AUTH maintenance-secret"));
  tcp_server_->GetDumpLoadInProgressFlag()->store(true);
  // AUTH shares the counter OPTIMIZE is reported under.
  const uint64_t tcp_before = tcp_server_->GetStats().GetCommandCount(query::QueryType::OPTIMIZE);

  const auto tcp_response = tcp_client.SendCommand("OPTIMIZE \"\"");
  ASSERT_TRUE(tcp_response);
  EXPECT_EQ(ParseTcpErrorCode(*tcp_response), static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
      << *tcp_response;

  httplib::Client http_client("127.0.0.1", http_port_);
  const httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto response = http_client.Post("/optimize", headers, R"({"table":""})", "application/json");
  ASSERT_TRUE(response);
  EXPECT_EQ(response->status, 404) << response->body;
  EXPECT_EQ(json::parse(response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
      << response->body;

  EXPECT_EQ(tcp_server_->GetStats().GetCommandCount(query::QueryType::OPTIMIZE), tcp_before);
  EXPECT_EQ(http_server_->GetStats().GetCommandCount(query::QueryType::OPTIMIZE), 0U);
  tcp_server_->GetDumpLoadInProgressFlag()->store(false);
}

TEST_F(HttpTcpConsistencyTest, HttpOptimizePreservesCodedCallbackError) {
  http_server_->SetOptimizeCallback([](const std::string&) {
    return ResponseFormatter::FormatError(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "Optimization failed"));
  });

  httplib::Client client("127.0.0.1", http_port_);
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto response = client.Post("/optimize", headers, "{}", "application/json");

  ASSERT_TRUE(response);
  ASSERT_EQ(response->status, 500);
  auto body = json::parse(response->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kInternalError));
  EXPECT_EQ(body["error"], "Optimization failed");

  // A result that is no frame at all is the same kind of fault.
  http_server_->SetOptimizeCallback([](const std::string&) { return std::string("garbage"); });
  response = client.Post("/optimize", headers, "{}", "application/json");
  ASSERT_TRUE(response);
  ASSERT_EQ(response->status, 500);
  body = json::parse(response->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kInternalError));
  EXPECT_EQ(body["error"], "garbage");
}

TEST_F(HttpTcpConsistencyTest, ErrorCodesMatchAcrossProtocols) {
  httplib::Client client("127.0.0.1", http_port_);

  // An unknown table is the same fault whichever surface reports it.
  const auto tcp_missing = SendTcpRequest(tcp_port_, "SEARCH app.missing machine");
  EXPECT_EQ(ParseTcpErrorCode(tcp_missing), static_cast<int>(mygram::utils::ErrorCode::kTableNotFound)) << tcp_missing;
  auto http_missing = client.Post("/tables/app.missing/search", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(http_missing);
  ASSERT_EQ(http_missing->status, 404) << http_missing->body;
  EXPECT_EQ(json::parse(http_missing->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kTableNotFound));

  // So is an administrative request that carries no credentials.
  const auto tcp_unauthenticated = SendTcpRequest(tcp_port_, "OPTIMIZE");
  EXPECT_EQ(ParseTcpErrorCode(tcp_unauthenticated), static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied))
      << tcp_unauthenticated;
  auto http_unauthorized = client.Post("/optimize", "{}", "application/json");
  ASSERT_TRUE(http_unauthorized);
  ASSERT_EQ(http_unauthorized->status, 401) << http_unauthorized->body;
  EXPECT_EQ(json::parse(http_unauthorized->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied));
}

TEST_F(HttpTcpConsistencyTest, ScoreSortRejectionCodesMatchAcrossProtocols) {
  httplib::Client client("127.0.0.1", http_port_);
  json request;
  request["q"] = "machine";
  request["sort"] = {{"column", "_score"}, {"order", "DESC"}};

  // BM25 is disabled in this fixture's configuration.
  const auto tcp_bm25_disabled = SendTcpRequest(tcp_port_, "SEARCH app.articles machine SORT _score DESC");
  EXPECT_EQ(ParseTcpErrorCode(tcp_bm25_disabled), static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidSort))
      << tcp_bm25_disabled;
  auto http_bm25_disabled = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_bm25_disabled);
  EXPECT_EQ(json::parse(http_bm25_disabled->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidSort))
      << http_bm25_disabled->body;

  // With BM25 enabled, scoring still needs the stored normalized text.
  config_->bm25.enable = true;
  table_ctx_.doc_store->SetStoreTexts(false);

  const auto tcp_no_text = SendTcpRequest(tcp_port_, "SEARCH app.articles machine SORT _score DESC");
  EXPECT_EQ(ParseTcpErrorCode(tcp_no_text), static_cast<int>(mygram::utils::ErrorCode::kNotImplemented)) << tcp_no_text;
  auto http_no_text = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_no_text);
  EXPECT_EQ(json::parse(http_no_text->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kNotImplemented))
      << http_no_text->body;
}

TEST_F(HttpTcpConsistencyTest, HttpRequestErrorsNameTheirCause) {
  httplib::Client client("127.0.0.1", http_port_);

  struct RejectedRequest {
    const char* body;
    const char* content_type;
    mygram::utils::ErrorCode expected;
  };
  const std::array<RejectedRequest, 5> cases = {{
      {R"({"q":"machine","limit":0})", "application/json", mygram::utils::ErrorCode::kQueryInvalidLimit},
      {R"({"q":"machine","offset":-1})", "application/json", mygram::utils::ErrorCode::kQueryInvalidOffset},
      {R"({"q":"machine","filters":[]})", "application/json", mygram::utils::ErrorCode::kQueryInvalidFilter},
      {"{not json", "application/json", mygram::utils::ErrorCode::kQuerySyntaxError},
      {R"({"q":"machine"})", "text/plain", mygram::utils::ErrorCode::kNetworkInvalidRequest},
  }};

  for (const auto& rejected : cases) {
    auto response = client.Post("/tables/app.articles/search", rejected.body, rejected.content_type);
    ASSERT_TRUE(response) << rejected.body;
    const auto body = json::parse(response->body);
    EXPECT_EQ(body["error_code"], static_cast<int>(rejected.expected)) << response->body;
  }
}

TEST_F(HttpTcpConsistencyTest, WhitespaceOnlyQueryTextIsRejectedLikeEmptyText) {
  httplib::Client client("127.0.0.1", http_port_);
  // Empty, ASCII spaces and tab, and U+3000 IDEOGRAPHIC SPACE.
  const std::array<std::string, 3> blanks = {"", "   ", " \t\xE3\x80\x80"};
  const std::array<std::string, 3> routes = {"/tables/app.articles/search", "/tables/app.articles/count",
                                             "/tables/app.articles/facet"};
  const std::array<std::string, 2> modes = {"literal", "boolean"};

  for (const auto& route : routes) {
    for (const auto& mode : modes) {
      for (const auto& blank : blanks) {
        json request;
        request["q"] = blank;
        request["mode"] = mode;
        if (route.find("/facet") != std::string::npos) {
          request["column"] = "category";
        }
        auto response = client.Post(route, request.dump(), "application/json");
        ASSERT_TRUE(response) << route;
        EXPECT_EQ(response->status, 400) << route << " " << mode << " " << response->body;
        const auto body = json::parse(response->body);
        EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << response->body;
        EXPECT_NE(response->body.find("Field 'q' must be non-empty"), std::string::npos) << response->body;
      }
    }
  }

  // TCP refuses quoted empty text with the same code.
  const auto tcp_empty = SendTcpRequest(tcp_port_, "SEARCH app.articles \"\"");
  EXPECT_EQ(ParseTcpErrorCode(tcp_empty), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << tcp_empty;
}

TEST_F(HttpTcpConsistencyTest, TextlessSearchAndCountMatchAcrossSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);
  struct Case {
    std::string tcp_clauses;
    json http_fields;
  };
  const std::vector<Case> cases = {
      {"", json::object()},
      {"FILTER category = ai", {{"filters", {{"category", "ai"}}}}},
      {"FILTER no_such_column IS NULL LIMIT 3", {{"filters", {{"no_such_column", {{"op", "IS NULL"}}}}}, {"limit", 3}}},
      {"FILTER category != misc SORT id ASC",
       {{"filters", {{"category", {{"op", "!="}, {"value", "misc"}}}}},
        {"sort", {{"column", "id"}, {"order", "ASC"}}}}},
      {"SORT status ASC LIMIT 2,3", {{"sort", {{"column", "status"}, {"order", "ASC"}}}, {"offset", 2}, {"limit", 3}}},
  };

  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.tcp_clauses);
    std::string tcp_search = "SEARCH app.articles";
    if (!test_case.tcp_clauses.empty()) {
      tcp_search += " " + test_case.tcp_clauses;
    }
    const auto tcp_response = SendTcpRequest(tcp_port_, tcp_search);
    auto http_response = client.Post("/tables/app.articles/search", test_case.http_fields.dump(), "application/json");
    ASSERT_TRUE(http_response);
    ASSERT_EQ(http_response->status, 200) << http_response->body;
    const json http_body = json::parse(http_response->body);
    EXPECT_EQ(http_body["count"].get<size_t>(), ParseTcpCount(tcp_response, "RESULTS")) << tcp_response;
    EXPECT_EQ(HttpSearchPrimaryKeys(http_response->body), ParseTcpSearchPrimaryKeys(tcp_response))
        << tcp_response << " " << http_response->body;
  }

  for (const auto& test_case : cases) {
    if (test_case.http_fields.contains("sort") || test_case.http_fields.contains("limit")) {
      continue;
    }
    SCOPED_TRACE(test_case.tcp_clauses);
    std::string tcp_count = "COUNT app.articles";
    if (!test_case.tcp_clauses.empty()) {
      tcp_count += " " + test_case.tcp_clauses;
    }
    const auto tcp_response = SendTcpRequest(tcp_port_, tcp_count);
    auto http_response = client.Post("/tables/app.articles/count", test_case.http_fields.dump(), "application/json");
    ASSERT_TRUE(http_response);
    ASSERT_EQ(http_response->status, 200) << http_response->body;
    EXPECT_EQ(json::parse(http_response->body)["count"].get<size_t>(), ParseTcpCount(tcp_response, "COUNT"))
        << tcp_response;
  }
}

TEST_F(HttpTcpConsistencyTest, TextlessRefusalsMatchAcrossSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);
  struct Case {
    std::string tcp_clauses;
    json http_fields;
    bool same_message;
  };
  // The last case carries two faults and both surfaces report the LIMIT one; its wording differs per surface.
  const std::vector<Case> cases = {
      {"HIGHLIGHT TAG <b> </b>", {{"highlight", {{"open_tag", "<b>"}, {"close_tag", "</b>"}}}}, true},
      {"FUZZY 1", {{"fuzzy", 1}}, true},
      {"SORT _score DESC", {{"sort", {{"column", "_score"}, {"order", "DESC"}}}}, true},
      {"LIMIT 0 HIGHLIGHT", {{"limit", 0}, {"highlight", json::object()}}, false},
  };

  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.tcp_clauses);
    const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles " + test_case.tcp_clauses);
    const int tcp_code = ParseTcpErrorCode(tcp_response);
    ASSERT_GT(tcp_code, 0) << tcp_response;
    const std::string prefix = "ERROR " + std::to_string(tcp_code) + " ";
    std::string tcp_message = tcp_response.substr(prefix.size());
    tcp_message = tcp_message.substr(0, tcp_message.find("\r\n"));

    auto http_response = client.Post("/tables/app.articles/search", test_case.http_fields.dump(), "application/json");
    ASSERT_TRUE(http_response);
    EXPECT_EQ(http_response->status, 400) << http_response->body;
    const json http_body = json::parse(http_response->body);
    EXPECT_EQ(http_body["error_code"], tcp_code) << http_response->body;
    if (test_case.same_message) {
      EXPECT_EQ(http_body["error"], tcp_message) << http_response->body;
    }
  }
}

/// Both surfaces gate an uninitialized table the same way, through the hooks
/// the TCP server hands to the HTTP server.
class UninitializedTableParity : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();
    table_ctx_.name = "articles";
    table_ctx_.config.name = "articles";
    table_ctx_.config.database = "app";
    table_ctx_.config.ngram_size = 2;
    table_ctx_.config.primary_key = "id";
    table_ctx_.index = std::make_unique<index::Index>(2);
    table_ctx_.doc_store = std::make_unique<storage::DocumentStore>();
    auto doc_id = table_ctx_.doc_store->AddDocument("doc_1", {}, "machine learning");
    ASSERT_TRUE(doc_id.has_value());
    table_ctx_.index->AddDocument(*doc_id, table_ctx_.index->NormalizeText("machine learning"));
    table_contexts_["app.articles"] = &table_ctx_;

    config_ = std::make_unique<config::Config>();
    config_->api.http.enable = true;
    config_->api.default_limit = 10;
    config_->tables.push_back(table_ctx_.config);

    if (second_database_) {
      other_ctx_.name = "notes";
      other_ctx_.config.name = "notes";
      other_ctx_.config.database = "archive";
      other_ctx_.config.ngram_size = 2;
      other_ctx_.config.primary_key = "id";
      other_ctx_.index = std::make_unique<index::Index>(2);
      other_ctx_.doc_store = std::make_unique<storage::DocumentStore>();
      table_contexts_["archive.notes"] = &other_ctx_;
      config_->tables.push_back(other_ctx_.config);
    }

    InitialDataHooks hooks;
    hooks.is_ready = [this]() { return initialized_.load(); };
    hooks.is_table_initialized = [this](const std::string&) { return initialized_.load(); };

    ServerConfig tcp_cfg;
    tcp_cfg.host = "127.0.0.1";
    tcp_cfg.port = 0;
    tcp_cfg.allow_cidrs = {"127.0.0.1/32"};
    tcp_server_ = std::make_unique<TcpServer>(tcp_cfg, table_contexts_, "./dumps", config_.get(), nullptr, hooks);
    ASSERT_TRUE(tcp_server_->Start());
    tcp_port_ = tcp_server_->GetPort();

    const uint16_t http_port = testing::FindAvailableLoopbackPort();
    ASSERT_GT(http_port, 0);
    HttpServerConfig http_cfg;
    http_cfg.bind = "127.0.0.1";
    http_cfg.port = http_port;
    http_cfg.allow_cidrs = {"127.0.0.1/32"};
    http_server_ = std::make_unique<HttpServer>(http_cfg, table_contexts_, config_.get(), nullptr);
    tcp_server_->AttachTo(*http_server_);
    ASSERT_TRUE(http_server_->Start());
    http_port_ = http_server_->GetPort();
  }

  void TearDown() override {
    if (tcp_server_ && tcp_server_->IsRunning()) {
      EXPECT_TRUE(tcp_server_->Stop());
    }
    if (http_server_ && http_server_->IsRunning()) {
      http_server_->Stop();
    }
  }

  static constexpr const char* kMessage = "Table 'app.articles' has no initial data yet, please try again later";
  /// Set by a derived fixture's constructor to add `archive.notes`, so bare names need qualifying.
  bool second_database_ = false;
  std::atomic<bool> initialized_{false};
  TableContext table_ctx_;
  TableContext other_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

TEST_F(UninitializedTableParity, BothSurfacesRejectWithTheSameCodeAndMessage) {
  const int not_ready = static_cast<int>(mygram::utils::ErrorCode::kServerNotReady);
  httplib::Client client("127.0.0.1", http_port_);

  for (const char* command : {"SEARCH app.articles machine", "COUNT app.articles machine", "GET app.articles doc_1",
                              "FACET app.articles category"}) {
    const auto response = SendTcpRequest(tcp_port_, command);
    EXPECT_EQ(ParseTcpErrorCode(response), not_ready) << command << ": " << response;
    EXPECT_NE(response.find(kMessage), std::string::npos) << command << ": " << response;
  }

  const std::vector<httplib::Result> http_results = [&] {
    std::vector<httplib::Result> results;
    results.push_back(client.Post("/tables/app.articles/search", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Post("/tables/app.articles/count", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Get("/tables/app.articles/doc_1"));
    results.push_back(client.Post("/tables/app.articles/facet", R"({"column":"category"})", "application/json"));
    return results;
  }();
  for (const auto& res : http_results) {
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 503) << res->body;
    const auto body = json::parse(res->body);
    EXPECT_EQ(body["error_code"], not_ready) << res->body;
    EXPECT_NE(body.dump().find(kMessage), std::string::npos) << res->body;
  }
}

TEST_F(UninitializedTableParity, BothSurfacesServeOnceInitialized) {
  initialized_.store(true);
  const auto tcp_response = SendTcpRequest(tcp_port_, "COUNT app.articles machine");
  EXPECT_EQ(tcp_response.rfind("OK", 0), 0U) << tcp_response;
  httplib::Client client("127.0.0.1", http_port_);
  auto res = client.Post("/tables/app.articles/count", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200) << res->body;
}

TEST_F(UninitializedTableParity, InfoCarriesTheSameReasonAsHealth) {
  const auto info = SendTcpRequest(tcp_port_, "INFO", true);
  httplib::Client client("127.0.0.1", http_port_);
  auto res = client.Get("/health/ready");
  ASSERT_TRUE(res);
  const std::string reason = json::parse(res->body)["reason"];
  EXPECT_NE(info.find("readiness: not_ready\r\nreadiness_reason: " + reason + "\r\n"), std::string::npos) << info;
}

/// The same uninitialized table in a configuration spanning two databases.
class UninitializedMultiDatabaseParity : public UninitializedTableParity {
 protected:
  UninitializedMultiDatabaseParity() { second_database_ = true; }
};

// Table resolution outranks the initial-data gate on both surfaces: a bare
// name the catalog could resolve uniquely is still refused as bare.
TEST_F(UninitializedMultiDatabaseParity, BareNameIsRefusedBeforeTheInitialDataGateOnBothSurfaces) {
  const int table_not_found = static_cast<int>(mygram::utils::ErrorCode::kTableNotFound);
  constexpr const char* kBareName = "Bare table names are not supported; use <database>.<table>: articles";
  httplib::Client client("127.0.0.1", http_port_);

  for (const char* command :
       {"SEARCH articles machine", "COUNT articles machine", "GET articles doc_1", "FACET articles category"}) {
    const auto response = SendTcpRequest(tcp_port_, command);
    EXPECT_EQ(ParseTcpErrorCode(response), table_not_found) << command << ": " << response;
    EXPECT_NE(response.find(kBareName), std::string::npos) << command << ": " << response;
  }

  const std::vector<httplib::Result> http_results = [&] {
    std::vector<httplib::Result> results;
    results.push_back(client.Post("/tables/articles/search", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Post("/tables/articles/count", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Get("/tables/articles/doc_1"));
    results.push_back(client.Post("/tables/articles/facet", R"({"column":"category"})", "application/json"));
    return results;
  }();
  for (const auto& res : http_results) {
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404) << res->body;
    const auto body = json::parse(res->body);
    EXPECT_EQ(body["error_code"], table_not_found) << res->body;
    EXPECT_NE(body["error"].get<std::string>().find(kBareName), std::string::npos) << res->body;
  }

  // The qualified name still reaches the initial-data gate on both surfaces.
  const auto tcp_qualified = SendTcpRequest(tcp_port_, "COUNT app.articles machine");
  EXPECT_NE(tcp_qualified.find(kMessage), std::string::npos) << tcp_qualified;
  auto http_qualified = client.Post("/tables/app.articles/count", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(http_qualified);
  EXPECT_EQ(http_qualified->status, 503) << http_qualified->body;
}

TEST(HttpTcpErrorRenderingTest, BothSurfacesCarryTheErrorContext) {
  const auto error = mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLConnectionFailed,
                                              "Failed to connect to MySQL", "db.internal:3306");

  const std::string tcp_frame = ResponseFormatter::FormatError(error);
  EXPECT_NE(tcp_frame.find("db.internal:3306"), std::string::npos) << tcp_frame;

  httplib::Response res;
  HttpServer::SendErrorForTesting(res, 503, error);
  const auto body = json::parse(res.body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kMySQLConnectionFailed));
  EXPECT_NE(body["error"].get<std::string>().find("db.internal:3306"), std::string::npos)
      << "HTTP dropped the identifying detail the TCP frame carries: " << res.body;
}

TEST_F(HttpTcpConsistencyTest, HttpOptimizeValidatesPayloadAndAdminToken) {
  httplib::Client client("127.0.0.1", http_port_);
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};

  auto invalid_type = client.Post("/optimize", headers, R"({"table":42})", "application/json");
  ASSERT_TRUE(invalid_type);
  EXPECT_EQ(invalid_type->status, 400);

  auto missing_table = client.Post("/optimize", headers, R"({"table":"missing"})", "application/json");
  ASSERT_TRUE(missing_table);
  EXPECT_EQ(missing_table->status, 404);

  auto unauthorized = client.Post("/optimize", "{}", "application/json");
  ASSERT_TRUE(unauthorized);
  EXPECT_EQ(unauthorized->status, 401);
  EXPECT_EQ(unauthorized->get_header_value("WWW-Authenticate"), "Bearer");

  auto authorized = client.Post("/optimize", headers, "{}", "application/json");
  ASSERT_TRUE(authorized);
  EXPECT_EQ(authorized->status, 200) << authorized->body;
}

TEST_F(HttpTcpConsistencyTest, SearchHitCountMatches) {
  // "machine" should match doc_1 and doc_2 -- expect identical totals.
  auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles machine");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  // SEARCH responses use "OK RESULTS <count> <pk1> <pk2> ...".
  size_t tcp_count = ParseTcpCount(tcp_response, "RESULTS");

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = "machine";
  auto http_res = http_client.Post("/tables/app.articles/search", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;
  json http_body = json::parse(http_res->body);
  size_t http_count = http_body["count"].get<size_t>();

  EXPECT_EQ(tcp_count, http_count) << "TCP count " << tcp_count << " != HTTP count " << http_count
                                   << "; tcp_response=" << tcp_response << " http_body=" << http_res->body;
  EXPECT_GT(tcp_count, 0u);
}

TEST_F(HttpTcpConsistencyTest, LiteralQueriesMatchAcrossHttpTcpCppAndCClients) {
  client::ClientConfig cpp_config;
  cpp_config.host = "127.0.0.1";
  cpp_config.port = tcp_port_;
  cpp_config.timeout_ms = 2000;
  client::MygramClient cpp_client(cpp_config);
  ASSERT_TRUE(cpp_client.Connect());

  MygramClientConfig_C c_config{};
  c_config.host = "127.0.0.1";
  c_config.port = tcp_port_;
  c_config.timeout_ms = 2000;
  c_config.recv_buffer_size = 64 * 1024;
  std::unique_ptr<MygramClient_C, decltype(&mygramclient_destroy)> c_client(mygramclient_create(&c_config),
                                                                            mygramclient_destroy);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client.get()), 0) << mygramclient_get_last_error(c_client.get());

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  const std::vector<std::string> queries = {
      "machine", "COVID-19", "C++", "foo@example.com", "alpha AND beta",
  };
  for (const auto& query : queries) {
    SCOPED_TRACE(query);

    auto tcp_primary_keys =
        ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, "SEARCH app.articles " + QuoteLiteral(query)));
    SortPrimaryKeys(tcp_primary_keys);

    json request_body;
    request_body["q"] = query;
    request_body["limit"] = 100;
    auto http_result = http_client.Post("/tables/app.articles/search", request_body.dump(), "application/json");
    ASSERT_NE(http_result, nullptr);
    ASSERT_EQ(http_result->status, 200) << http_result->body;
    std::vector<std::string> http_primary_keys;
    const json http_body = json::parse(http_result->body);
    for (const auto& result : http_body["results"]) {
      http_primary_keys.push_back(result["primary_key"].get<std::string>());
    }
    SortPrimaryKeys(http_primary_keys);

    auto cpp_result = cpp_client.Search("app.articles", query, 100);
    ASSERT_TRUE(cpp_result) << cpp_result.error().message();
    std::vector<std::string> cpp_primary_keys;
    for (const auto& result : cpp_result->results) {
      cpp_primary_keys.push_back(result.primary_key);
    }
    SortPrimaryKeys(cpp_primary_keys);

    MygramSearchResult_C* raw_c_result = nullptr;
    ASSERT_EQ(mygramclient_search(c_client.get(), "app.articles", query.c_str(), 100, 0, &raw_c_result), 0)
        << mygramclient_get_last_error(c_client.get());
    std::unique_ptr<MygramSearchResult_C, decltype(&mygramclient_free_search_result)> c_result(
        raw_c_result, mygramclient_free_search_result);
    std::vector<std::string> c_primary_keys;
    for (size_t index = 0; index < c_result->count; ++index) {
      c_primary_keys.emplace_back(c_result->primary_keys[index]);
    }
    SortPrimaryKeys(c_primary_keys);

    EXPECT_EQ(http_primary_keys, tcp_primary_keys) << "http_body=" << http_result->body;
    EXPECT_EQ(cpp_primary_keys, tcp_primary_keys);
    EXPECT_EQ(c_primary_keys, tcp_primary_keys);

    // A pinned, non-empty key set per query -- not just cross-surface
    // equality, which is satisfied trivially if every surface returns
    // empty. This is what actually catches a broken literal/quoting path
    // (e.g. one surface splitting "COVID-19" into tokens instead of
    // matching it as a literal phrase, or dropping "+"/"@" as punctuation).
    static const std::map<std::string, std::vector<std::string>> kExpectedKeys = {
        {"machine", {"doc_1", "doc_2"}}, {"COVID-19", {"doc_5"}},       {"C++", {"doc_6"}},
        {"foo@example.com", {"doc_7"}},  {"alpha AND beta", {"doc_8"}},
    };
    auto expected = kExpectedKeys.at(query);
    SortPrimaryKeys(expected);
    EXPECT_EQ(tcp_primary_keys, expected);
  }
}

TEST_F(HttpTcpConsistencyTest, BooleanQueriesMatchAcrossHttpTcpCppAndCClients) {
  client::ClientConfig cpp_config;
  cpp_config.host = "127.0.0.1";
  cpp_config.port = tcp_port_;
  cpp_config.timeout_ms = 2000;
  client::MygramClient cpp_client(cpp_config);
  ASSERT_TRUE(cpp_client.Connect());

  MygramClientConfig_C c_config{};
  c_config.host = "127.0.0.1";
  c_config.port = tcp_port_;
  c_config.timeout_ms = 2000;
  c_config.recv_buffer_size = 64 * 1024;
  std::unique_ptr<MygramClient_C, decltype(&mygramclient_destroy)> c_client(mygramclient_create(&c_config),
                                                                            mygramclient_destroy);
  ASSERT_NE(c_client, nullptr);
  ASSERT_EQ(mygramclient_connect(c_client.get()), 0) << mygramclient_get_last_error(c_client.get());

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  const std::vector<std::string> expressions = {"alpha OR beta", "alpha or beta", "alpha Or beta", "NOT beta"};
  for (const auto& expression : expressions) {
    SCOPED_TRACE(expression);
    auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, "SEARCH app.articles " + expression));
    SortPrimaryKeys(tcp_primary_keys);

    json request_body;
    request_body["q"] = expression;
    request_body["mode"] = "boolean";
    request_body["limit"] = 100;
    auto http_result = http_client.Post("/tables/app.articles/search", request_body.dump(), "application/json");
    ASSERT_NE(http_result, nullptr);
    ASSERT_EQ(http_result->status, 200) << http_result->body;
    std::vector<std::string> http_primary_keys;
    const json http_body = json::parse(http_result->body);
    for (const auto& result : http_body["results"]) {
      http_primary_keys.push_back(result["primary_key"].get<std::string>());
    }
    SortPrimaryKeys(http_primary_keys);

    auto cpp_result = cpp_client.SearchRaw("app.articles", expression, 100);
    ASSERT_TRUE(cpp_result) << cpp_result.error().message();
    std::vector<std::string> cpp_primary_keys;
    for (const auto& result : cpp_result->results) {
      cpp_primary_keys.push_back(result.primary_key);
    }
    SortPrimaryKeys(cpp_primary_keys);

    MygramSearchResult_C* raw_c_result = nullptr;
    ASSERT_EQ(mygramclient_search_raw(c_client.get(), "app.articles", expression.c_str(), 100, 0, &raw_c_result), 0)
        << mygramclient_get_last_error(c_client.get());
    std::unique_ptr<MygramSearchResult_C, decltype(&mygramclient_free_search_result)> c_result(
        raw_c_result, mygramclient_free_search_result);
    std::vector<std::string> c_primary_keys;
    for (size_t index = 0; index < c_result->count; ++index) {
      c_primary_keys.emplace_back(c_result->primary_keys[index]);
    }
    SortPrimaryKeys(c_primary_keys);

    EXPECT_EQ(http_primary_keys, tcp_primary_keys) << "http_body=" << http_result->body;
    EXPECT_EQ(cpp_primary_keys, tcp_primary_keys);
    EXPECT_EQ(c_primary_keys, tcp_primary_keys);
  }
}

TEST_F(HttpTcpConsistencyTest, SearchDefaultOrderAndLimitMatches) {
  auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles machine LIMIT 1");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(tcp_response);
  ASSERT_EQ(tcp_primary_keys.size(), 1U) << "tcp_response=" << tcp_response;

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = "machine";
  req_body["limit"] = 1;
  auto http_res = http_client.Post("/tables/app.articles/search", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;

  json http_body = json::parse(http_res->body);
  ASSERT_EQ(http_body["results"].size(), 1U);
  EXPECT_EQ(http_body["results"][0]["primary_key"].get<std::string>(), tcp_primary_keys[0])
      << "tcp_response=" << tcp_response << " http_body=" << http_res->body;
}

TEST_F(HttpTcpConsistencyTest, QuotedBooleanKeywordPhraseMatches) {
  auto tcp_response = SendTcpRequest(tcp_port_, R"(SEARCH app.articles "machine OR unrelated")");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  ASSERT_EQ(tcp_response.rfind("OK RESULTS", 0), 0U) << "tcp_response=" << tcp_response;
  size_t tcp_count = ParseTcpCount(tcp_response, "RESULTS");

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = R"("machine OR unrelated")";
  auto http_res = http_client.Post("/tables/app.articles/search", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;

  json http_body = json::parse(http_res->body);
  size_t http_count = http_body["count"].get<size_t>();

  EXPECT_EQ(tcp_count, 0u) << "tcp_response=" << tcp_response;
  EXPECT_EQ(http_count, tcp_count) << "tcp_response=" << tcp_response << " http_body=" << http_res->body;
}

TEST_F(HttpTcpConsistencyTest, SearchLargeResultTopNOrderAndLimitMatches) {
  for (int i = 0; i < 80; ++i) {
    auto id = table_ctx_.doc_store->AddDocument("bulk_" + std::to_string(i), {});
    ASSERT_TRUE(id);
    table_ctx_.index->AddDocument(*id, "bulk indexed topic");
  }

  auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles bulk LIMIT 5");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(tcp_response);
  ASSERT_EQ(tcp_primary_keys.size(), 5U) << "tcp_response=" << tcp_response;

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = "bulk";
  req_body["limit"] = 5;
  auto http_res = http_client.Post("/tables/app.articles/search", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;

  json http_body = json::parse(http_res->body);
  EXPECT_EQ(http_body["count"].get<size_t>(), 80u);
  ASSERT_EQ(http_body["results"].size(), 5U);
  for (size_t i = 0; i < tcp_primary_keys.size(); ++i) {
    EXPECT_EQ(http_body["results"][i]["primary_key"].get<std::string>(), tcp_primary_keys[i])
        << "tcp_response=" << tcp_response << " http_body=" << http_res->body;
  }
}

TEST_F(HttpTcpConsistencyTest, FuzzySearchPreservesResultsAcrossTcpAndHttp) {
  auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles machime FUZZY 1 LIMIT 1");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  EXPECT_EQ(ParseTcpCount(tcp_response, "RESULTS"), 2U) << "tcp_response=" << tcp_response;
  auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(tcp_response);
  ASSERT_EQ(tcp_primary_keys, (std::vector<std::string>{"doc_2"})) << "tcp_response=" << tcp_response;

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = "machime";
  req_body["fuzzy"] = 1;
  req_body["limit"] = 1;
  auto http_res = http_client.Post("/tables/app.articles/search", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;

  json http_body = json::parse(http_res->body);
  ASSERT_EQ(http_body["count"].get<size_t>(), 2U);
  ASSERT_EQ(http_body["results"].size(), 1U);
  EXPECT_EQ(http_body["results"][0]["primary_key"].get<std::string>(), tcp_primary_keys[0])
      << "tcp_response=" << tcp_response << " http_body=" << http_res->body;
}

TEST_F(HttpTcpConsistencyTest, BooleanNotSearchAndCountPreserveResultsAcrossTcpAndHttp) {
  const std::string expression = "machine AND (NOT production)";
  auto tcp_search = SendTcpRequest(tcp_port_, "SEARCH app.articles " + expression + " LIMIT 1");
  ASSERT_FALSE(tcp_search.empty()) << "TCP server returned empty response";
  EXPECT_EQ(ParseTcpCount(tcp_search, "RESULTS"), 1U) << "tcp_response=" << tcp_search;
  auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(tcp_search);
  ASSERT_EQ(tcp_primary_keys, (std::vector<std::string>{"doc_1"})) << "tcp_response=" << tcp_search;

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json search_body;
  search_body["q"] = expression;
  search_body["mode"] = "boolean";
  search_body["limit"] = 1;
  auto http_search = http_client.Post("/tables/app.articles/search", search_body.dump(), "application/json");
  ASSERT_TRUE(http_search != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_search->status, 200) << "HTTP body: " << http_search->body;

  json http_search_body = json::parse(http_search->body);
  ASSERT_EQ(http_search_body["count"].get<size_t>(), 1U);
  ASSERT_EQ(http_search_body["results"].size(), 1U);
  EXPECT_EQ(http_search_body["results"][0]["primary_key"].get<std::string>(), tcp_primary_keys[0])
      << "tcp_response=" << tcp_search << " http_body=" << http_search->body;

  auto tcp_count_response = SendTcpRequest(tcp_port_, "COUNT app.articles " + expression);
  ASSERT_FALSE(tcp_count_response.empty()) << "TCP server returned empty response";
  const size_t tcp_count = ParseTcpCount(tcp_count_response, "COUNT");
  EXPECT_EQ(tcp_count, 1U) << "tcp_response=" << tcp_count_response;

  json count_body;
  count_body["q"] = expression;
  count_body["mode"] = "boolean";
  auto http_count = http_client.Post("/tables/app.articles/count", count_body.dump(), "application/json");
  ASSERT_TRUE(http_count != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_count->status, 200) << "HTTP body: " << http_count->body;
  EXPECT_EQ(json::parse(http_count->body)["count"].get<size_t>(), tcp_count);
}

TEST_F(HttpTcpConsistencyTest, LiteralIsDefaultAndBooleanModeIsExplicit) {
  const std::string input = "machine AND production";
  auto tcp_literal = SendTcpRequest(tcp_port_, "SEARCH app.articles \"" + input + "\"");
  ASSERT_FALSE(tcp_literal.empty());

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json literal_body;
  literal_body["q"] = input;
  auto http_literal = http_client.Post("/tables/app.articles/search", literal_body.dump(), "application/json");
  ASSERT_TRUE(http_literal != nullptr);
  ASSERT_EQ(http_literal->status, 200) << http_literal->body;
  EXPECT_EQ(json::parse(http_literal->body)["count"].get<size_t>(), ParseTcpCount(tcp_literal, "RESULTS"));

  auto tcp_boolean = SendTcpRequest(tcp_port_, "SEARCH app.articles " + input);
  ASSERT_FALSE(tcp_boolean.empty());
  json boolean_body;
  boolean_body["q"] = input;
  boolean_body["mode"] = "boolean";
  auto http_boolean = http_client.Post("/tables/app.articles/search", boolean_body.dump(), "application/json");
  ASSERT_TRUE(http_boolean != nullptr);
  ASSERT_EQ(http_boolean->status, 200) << http_boolean->body;
  EXPECT_EQ(json::parse(http_boolean->body)["count"].get<size_t>(), ParseTcpCount(tcp_boolean, "RESULTS"));
  EXPECT_GT(ParseTcpCount(tcp_boolean, "RESULTS"), ParseTcpCount(tcp_literal, "RESULTS"));
}

TEST_F(HttpTcpConsistencyTest, LiteralQuotingOfSpecialCharactersMatchesAcrossSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);

  // Text carrying the characters the command grammar quotes with must survive
  // both surfaces as a literal phrase rather than becoming extra tokens.
  const std::array<const char*, 3> texts = {R"(say "hi")", R"(back\slash)", R"(a "quoted" \ tail)"};
  for (const auto* text : texts) {
    const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles " + QuoteLiteral(text));
    ASSERT_FALSE(tcp_response.empty()) << text;
    EXPECT_EQ(ParseTcpErrorCode(tcp_response), -1) << tcp_response;

    json request;
    request["q"] = text;
    auto http_response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
    ASSERT_TRUE(http_response) << text;
    ASSERT_EQ(http_response->status, 200) << http_response->body;
    EXPECT_EQ(json::parse(http_response->body)["count"].get<size_t>(), ParseTcpCount(tcp_response, "RESULTS")) << text;
  }
}

TEST_F(HttpTcpConsistencyTest, FilterConditionRulesMatchAcrossSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);

  // A column outside the shared grammar.
  const auto tcp_column = SendTcpRequest(tcp_port_, R"(SEARCH app.articles machine FILTER "bad col" = ai)");
  EXPECT_EQ(ParseTcpErrorCode(tcp_column), static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidFilter))
      << tcp_column;
  json bad_column;
  bad_column["q"] = "machine";
  bad_column["filters"]["bad col"] = "ai";
  auto http_column = client.Post("/tables/app.articles/search", bad_column.dump(), "application/json");
  ASSERT_TRUE(http_column);
  EXPECT_EQ(json::parse(http_column->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidFilter))
      << http_column->body;

  // A value one byte past the shared cap.
  const std::string oversize_value(query::QueryParser::kMaxFilterValueLength + 1, 'a');
  const auto tcp_value = SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER category = " + oversize_value);
  EXPECT_EQ(ParseTcpErrorCode(tcp_value), static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidFilter)) << tcp_value;
  json oversize;
  oversize["q"] = "machine";
  oversize["filters"]["category"] = oversize_value;
  auto http_value = client.Post("/tables/app.articles/search", oversize.dump(), "application/json");
  ASSERT_TRUE(http_value);
  EXPECT_EQ(json::parse(http_value->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidFilter))
      << http_value->body;
}

TEST_F(HttpTcpConsistencyTest, SortOrderKeywordCaseIsIgnoredOnBothSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);

  const auto tcp_upper = SendTcpRequest(tcp_port_, "SEARCH app.articles learning SORT id ASC");
  const auto tcp_lower = SendTcpRequest(tcp_port_, "SEARCH app.articles learning SORT id asc");
  const auto upper_keys = ParseTcpSearchPrimaryKeys(tcp_upper);
  ASSERT_FALSE(upper_keys.empty()) << tcp_upper;
  EXPECT_EQ(ParseTcpSearchPrimaryKeys(tcp_lower), upper_keys) << tcp_lower;

  for (const auto* order : {"ASC", "asc"}) {
    json request;
    request["q"] = "learning";
    request["sort"] = {{"column", "id"}, {"order", order}};
    auto response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
    ASSERT_TRUE(response) << order;
    ASSERT_EQ(response->status, 200) << response->body;
    EXPECT_EQ(HttpSearchPrimaryKeys(response->body), upper_keys) << response->body;
  }
}

TEST_F(HttpTcpConsistencyTest, HighlightSnippetsMatchAcrossSurfaces) {
  const auto tcp_response =
      SendTcpRequest(tcp_port_, "SEARCH app.articles learning HIGHLIGHT TAG <b> </b>", /*multiline_response=*/true);
  const auto tcp_snippets = ParseTcpHighlightSnippets(tcp_response);
  ASSERT_FALSE(tcp_snippets.empty()) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  json request;
  request["q"] = "learning";
  request["highlight"] = {{"open_tag", "<b>"}, {"close_tag", "</b>"}};
  auto http_response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;

  EXPECT_EQ(HttpHighlightSnippets(http_response->body), tcp_snippets) << http_response->body;
}

TEST_F(HttpTcpConsistencyTest, GetByPrimaryKeyMatches) {
  auto tcp_response = SendTcpRequest(tcp_port_, "GET app.articles doc_1");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  EXPECT_EQ(tcp_response.rfind("OK DOC doc_1", 0), 0U) << "tcp_response=" << tcp_response;

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  auto http_res = http_client.Get("/tables/app.articles/doc_1");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;

  json http_body = json::parse(http_res->body);
  EXPECT_EQ(http_body["primary_key"].get<std::string>(), "doc_1") << "http_body=" << http_res->body;
}

TEST_F(HttpTcpConsistencyTest, CountMatches) {
  auto tcp_response = SendTcpRequest(tcp_port_, "COUNT app.articles learning");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  size_t tcp_count = ParseTcpCount(tcp_response, "COUNT");

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = "learning";
  auto http_res = http_client.Post("/tables/app.articles/count", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;
  json http_body = json::parse(http_res->body);
  size_t http_count = http_body["count"].get<size_t>();

  EXPECT_EQ(tcp_count, http_count) << "TCP count " << tcp_count << " != HTTP count " << http_count;
  EXPECT_GT(tcp_count, 0u);
}

TEST_F(HttpTcpConsistencyTest, FacetMatches) {
  auto tcp_response = SendTcpRequest(tcp_port_, "FACET app.articles category learning");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  ASSERT_EQ(tcp_response.rfind("OK FACET", 0), 0U) << "tcp_response=" << tcp_response;
  auto tcp_facets = ParseTcpFacetValues(tcp_response);

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["column"] = "category";
  req_body["q"] = "learning";
  auto http_res = http_client.Post("/tables/app.articles/facet", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr) << "HTTP request returned null";
  ASSERT_EQ(http_res->status, 200) << "HTTP body: " << http_res->body;

  json http_body = json::parse(http_res->body);
  std::vector<std::pair<std::string, uint64_t>> http_facets;
  for (const auto& facet : http_body["facets"]) {
    http_facets.emplace_back(facet["value"].get<std::string>(), facet["count"].get<uint64_t>());
  }

  EXPECT_EQ(tcp_facets, http_facets) << "tcp_response=" << tcp_response << " http_body=" << http_res->body;
  ASSERT_EQ(http_facets.size(), 1u);
  EXPECT_EQ(http_facets[0].first, "ai");
  EXPECT_EQ(http_facets[0].second, 2u);
}

TEST_F(HttpTcpConsistencyTest, FacetOffsetAndLimitMatch) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "FACET app.articles category OFFSET 1 LIMIT 1");
  ASSERT_EQ(tcp_response.rfind("OK FACET 1 3", 0), 0U) << tcp_response;
  const auto tcp_facets = ParseTcpFacetValues(tcp_response);

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  const json request = {{"column", "category"}, {"offset", 1}, {"limit", 1}};
  auto http_res = http_client.Post("/tables/app.articles/facet", request.dump(), "application/json");
  ASSERT_TRUE(http_res);
  ASSERT_EQ(http_res->status, 200) << http_res->body;
  const auto body = json::parse(http_res->body);

  std::vector<std::pair<std::string, uint64_t>> http_facets;
  for (const auto& facet : body["facets"]) {
    http_facets.emplace_back(facet["value"].get<std::string>(), facet["count"].get<uint64_t>());
  }
  EXPECT_EQ(tcp_facets, http_facets);
  EXPECT_EQ(http_facets.size(), 1U);
  EXPECT_EQ(body["count"], 1U);
  EXPECT_EQ(body["total_count"], 3U);
}

TEST_F(HttpTcpConsistencyTest, HttpFacetUsesConfiguredDefaultLimit) {
  http_server_->UpdateApiConfig(/*default_limit=*/1, /*max_query_length=*/10000);

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  const json request = {{"column", "category"}};
  auto http_res = http_client.Post("/tables/app.articles/facet", request.dump(), "application/json");

  ASSERT_TRUE(http_res);
  ASSERT_EQ(http_res->status, 200) << http_res->body;
  const auto body = json::parse(http_res->body);
  EXPECT_EQ(body["count"].get<size_t>(), 1u);
  ASSERT_EQ(body["facets"].size(), 1u);
}

TEST_F(HttpTcpConsistencyTest, NoMatchReturnsZeroOnBothPaths) {
  auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles xyznotfoundabc");
  ASSERT_FALSE(tcp_response.empty()) << "TCP server returned empty response";
  size_t tcp_count = ParseTcpCount(tcp_response, "RESULTS");

  httplib::Client http_client("http://127.0.0.1:" + std::to_string(http_port_));
  json req_body;
  req_body["q"] = "xyznotfoundabc";
  auto http_res = http_client.Post("/tables/app.articles/search", req_body.dump(), "application/json");
  ASSERT_TRUE(http_res != nullptr);
  ASSERT_EQ(http_res->status, 200);
  json http_body = json::parse(http_res->body);
  size_t http_count = http_body["count"].get<size_t>();

  EXPECT_EQ(tcp_count, 0u);
  EXPECT_EQ(http_count, 0u);
}

// A table whose primary key is not called "id" while an ordinary column is.
// Both surfaces must resolve the sort column the client named, and both must
// offer the same shorthand for ordering by the primary key.
class HttpTcpAlternatePrimaryKeyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    auto index = std::make_unique<index::Index>(2);
    auto doc_store = std::make_unique<storage::DocumentStore>();

    // The "id" column runs opposite to the primary key, so the two orderings
    // are distinguishable.
    for (const auto& [primary_key, id_value] :
         std::vector<std::pair<std::string, std::string>>{{"article_1", "c"}, {"article_2", "b"}, {"article_3", "a"}}) {
      storage::FilterMap filters;
      filters["id"] = id_value;
      auto doc_id = doc_store->AddDocument(primary_key, filters, "shared topic");
      ASSERT_TRUE(doc_id.has_value());
      index->AddDocument(*doc_id, "shared topic");
    }

    table_ctx_.name = "papers";
    table_ctx_.config.name = "papers";
    table_ctx_.config.database = "app";
    table_ctx_.config.ngram_size = 2;
    table_ctx_.config.primary_key = "article_id";
    table_ctx_.index = std::move(index);
    table_ctx_.doc_store = std::move(doc_store);
    table_contexts_["app.papers"] = &table_ctx_;

    config_ = std::make_unique<config::Config>();
    config_->api.default_limit = 10;
    config_->tables.push_back(table_ctx_.config);

    ASSERT_TRUE(StartSurfacePair(table_contexts_, *config_, tcp_server_, http_server_, tcp_port_, http_port_));
  }

  void TearDown() override { StopSurfacePair(tcp_server_.get(), http_server_.get()); }

  TableContext table_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

TEST_F(HttpTcpAlternatePrimaryKeyTest, NamedSortColumnResolvesIdenticallyOnBothSurfaces) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.papers shared SORT id ASC LIMIT 10");
  ASSERT_EQ(tcp_response.rfind("OK RESULTS", 0), 0U) << tcp_response;
  const auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(tcp_response);
  ASSERT_EQ(tcp_primary_keys, (std::vector<std::string>{"article_3", "article_2", "article_1"})) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  const json request = {{"q", "shared"}, {"limit", 10}, {"sort", {{"column", "id"}, {"order", "asc"}}}};
  auto http_response = client.Post("/tables/app.papers/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  EXPECT_EQ(HttpSearchPrimaryKeys(http_response->body), tcp_primary_keys) << http_response->body;
}

TEST_F(HttpTcpAlternatePrimaryKeyTest, PrimaryKeyShorthandMatchesTheTcpForm) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.papers shared SORT ASC LIMIT 10");
  ASSERT_EQ(tcp_response.rfind("OK RESULTS", 0), 0U) << tcp_response;
  const auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(tcp_response);
  ASSERT_EQ(tcp_primary_keys, (std::vector<std::string>{"article_1", "article_2", "article_3"})) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  const json request = {{"q", "shared"}, {"limit", 10}, {"sort", {{"order", "asc"}}}};
  auto http_response = client.Post("/tables/app.papers/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  EXPECT_EQ(HttpSearchPrimaryKeys(http_response->body), tcp_primary_keys) << http_response->body;
}

// Table names the config accepts but the command grammar would split on:
// whitespace, `$` and an ideographic space. Both surfaces must resolve each to
// the same table and search the text the client sent.
class HttpTcpAwkwardTableNamesTest : public ::testing::Test {
 protected:
  struct TableSpec {
    std::string key;
    std::string url_name;
    std::string primary_key;
    std::string text;
  };

  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    specs_ = {
        {"app.my table", "app.my%20table", "spaced_1", "alpha beta"},
        {"app.price$", "app.price%24", "dollar_1", "alpha gamma"},
        {"app.wide\xE3\x80\x80name", "app.wide%E3%80%80name", "wide_1", "alpha delta"},
    };
    config_ = std::make_unique<config::Config>();
    config_->api.default_limit = 10;
    contexts_.resize(specs_.size());
    for (size_t i = 0; i < specs_.size(); ++i) {
      auto index = std::make_unique<index::Index>(2);
      auto doc_store = std::make_unique<storage::DocumentStore>();
      storage::FilterMap filters;
      filters["kind"] = std::string("note");
      auto doc_id = doc_store->AddDocument(specs_[i].primary_key, filters, specs_[i].text);
      ASSERT_TRUE(doc_id.has_value());
      index->AddDocument(*doc_id, index->NormalizeText(specs_[i].text));

      contexts_[i].name = specs_[i].key.substr(specs_[i].key.find('.') + 1);
      contexts_[i].config.name = contexts_[i].name;
      contexts_[i].config.database = "app";
      contexts_[i].config.ngram_size = 2;
      contexts_[i].config.primary_key = "id";
      contexts_[i].index = std::move(index);
      contexts_[i].doc_store = std::move(doc_store);
      table_contexts_[specs_[i].key] = &contexts_[i];
      config_->tables.push_back(contexts_[i].config);
    }

    ASSERT_TRUE(StartSurfacePair(table_contexts_, *config_, tcp_server_, http_server_, tcp_port_, http_port_));
  }

  void TearDown() override { StopSurfacePair(tcp_server_.get(), http_server_.get()); }

  std::vector<TableSpec> specs_;
  std::deque<TableContext> contexts_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

TEST_F(HttpTcpAwkwardTableNamesTest, SearchAndCountResolveTheSameTableOnBothSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);
  for (const auto& spec : specs_) {
    SCOPED_TRACE(spec.key);

    const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH " + QuoteLiteral(spec.key) + " alpha");
    const auto tcp_keys = ParseTcpSearchPrimaryKeys(tcp_response);
    ASSERT_EQ(tcp_keys, (std::vector<std::string>{spec.primary_key})) << tcp_response;

    auto search = client.Post("/tables/" + spec.url_name + "/search", R"({"q":"alpha"})", "application/json");
    ASSERT_TRUE(search);
    ASSERT_EQ(search->status, 200) << search->body;
    EXPECT_EQ(HttpSearchPrimaryKeys(search->body), tcp_keys) << search->body;

    auto count =
        client.Post("/tables/" + spec.url_name + "/count", R"({"q":"alpha","mode":"boolean"})", "application/json");
    ASSERT_TRUE(count);
    ASSERT_EQ(count->status, 200) << count->body;
    EXPECT_EQ(json::parse(count->body)["count"].get<size_t>(),
              ParseTcpCount(SendTcpRequest(tcp_port_, "COUNT " + QuoteLiteral(spec.key) + " alpha"), "COUNT"))
        << count->body;

    auto facet =
        client.Post("/tables/" + spec.url_name + "/facet", R"({"q":"alpha","column":"kind"})", "application/json");
    ASSERT_TRUE(facet);
    ASSERT_EQ(facet->status, 200) << facet->body;
    EXPECT_EQ(json::parse(facet->body)["facets"].size(), 1U) << facet->body;
  }
}

TEST_F(HttpTcpAwkwardTableNamesTest, TextIsSearchedInTheNamedTableOnly) {
  httplib::Client client("127.0.0.1", http_port_);
  const auto& wide = specs_[2];

  auto hit = client.Post("/tables/" + wide.url_name + "/search", R"({"q":"delta"})", "application/json");
  ASSERT_TRUE(hit);
  ASSERT_EQ(hit->status, 200) << hit->body;
  EXPECT_EQ(HttpSearchPrimaryKeys(hit->body), (std::vector<std::string>{wide.primary_key})) << hit->body;

  auto miss = client.Post("/tables/" + specs_[0].url_name + "/search", R"({"q":"delta"})", "application/json");
  ASSERT_TRUE(miss);
  ASSERT_EQ(miss->status, 200) << miss->body;
  EXPECT_EQ(json::parse(miss->body)["count"].get<size_t>(), 0U) << miss->body;
}

// api.max_query_length is documented in characters, so the same query must be
// accepted or rejected identically whatever encoding it uses, on both surfaces.
class HttpTcpQueryLengthTest : public ::testing::Test {
 protected:
  static constexpr int kMaxQueryLength = 128;

  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    auto index = std::make_unique<index::Index>(2);
    auto doc_store = std::make_unique<storage::DocumentStore>();
    auto doc_id = doc_store->AddDocument("doc_1", {}, "machine learning models");
    ASSERT_TRUE(doc_id.has_value());
    index->AddDocument(*doc_id, "machine learning models");

    table_ctx_.name = "articles";
    table_ctx_.config.name = "articles";
    table_ctx_.config.database = "app";
    table_ctx_.config.ngram_size = 2;
    table_ctx_.config.primary_key = "id";
    table_ctx_.index = std::move(index);
    table_ctx_.doc_store = std::move(doc_store);
    table_contexts_["app.articles"] = &table_ctx_;

    config_ = std::make_unique<config::Config>();
    config_->api.default_limit = 10;
    config_->api.max_query_length = kMaxQueryLength;
    config_->tables.push_back(table_ctx_.config);

    ASSERT_TRUE(StartSurfacePair(table_contexts_, *config_, tcp_server_, http_server_, tcp_port_, http_port_));
  }

  void TearDown() override { StopSurfacePair(tcp_server_.get(), http_server_.get()); }

  TableContext table_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

TEST_F(HttpTcpQueryLengthTest, QueryLengthLimitCountsCharactersOnBothSurfaces) {
  const std::string within_limit = RepeatUtf8("あ", kMaxQueryLength);
  const std::string over_limit = RepeatUtf8("あ", kMaxQueryLength + 1);

  httplib::Client client("127.0.0.1", http_port_);

  const auto tcp_accepted = SendTcpRequest(tcp_port_, "SEARCH app.articles " + QuoteLiteral(within_limit));
  EXPECT_EQ(tcp_accepted.rfind("OK RESULTS", 0), 0U) << tcp_accepted;
  const json accepted_request = {{"q", within_limit}};
  auto http_accepted = client.Post("/tables/app.articles/search", accepted_request.dump(), "application/json");
  ASSERT_TRUE(http_accepted);
  EXPECT_EQ(http_accepted->status, 200) << http_accepted->body;

  const auto tcp_rejected = SendTcpRequest(tcp_port_, "SEARCH app.articles " + QuoteLiteral(over_limit));
  EXPECT_EQ(ParseTcpErrorCode(tcp_rejected), static_cast<int>(mygram::utils::ErrorCode::kQueryTooLong)) << tcp_rejected;
  const json rejected_request = {{"q", over_limit}};
  auto http_rejected = client.Post("/tables/app.articles/search", rejected_request.dump(), "application/json");
  ASSERT_TRUE(http_rejected);
  const auto rejected_body = json::parse(http_rejected->body);
  EXPECT_EQ(rejected_body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQueryTooLong))
      << http_rejected->body;
  // A single length check on each surface, reporting the assembled expression.
  EXPECT_NE(rejected_body["error"].get<std::string>().find("Query expression length (" +
                                                           std::to_string(kMaxQueryLength + 1) + ")"),
            std::string::npos)
      << http_rejected->body;
}

// A table set spread over two databases, so the bare-name rule can be
// reached: it only applies when a bare name cannot be resolved unambiguously.
class HttpTcpMultiDatabaseTest : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    for (auto* entry : {&first_, &second_}) {
      auto index = std::make_unique<index::Index>(2);
      auto doc_store = std::make_unique<storage::DocumentStore>();
      auto doc_id = doc_store->AddDocument("doc_1", {}, "shared topic");
      EXPECT_TRUE(doc_id.has_value());
      index->AddDocument(*doc_id, "shared topic");
      entry->index = std::move(index);
      entry->doc_store = std::move(doc_store);
    }

    first_.name = "articles";
    first_.config.name = "articles";
    first_.config.database = "app";
    first_.config.ngram_size = 2;
    first_.config.primary_key = "id";
    second_.name = "articles";
    second_.config.name = "articles";
    second_.config.database = "archive";
    second_.config.ngram_size = 2;
    second_.config.primary_key = "id";

    table_contexts_["app.articles"] = &first_;
    table_contexts_["archive.articles"] = &second_;

    config_ = std::make_unique<config::Config>();
    config_->api.default_limit = 10;
    config_->tables.push_back(first_.config);
    config_->tables.push_back(second_.config);

    ASSERT_TRUE(StartSurfacePair(table_contexts_, *config_, tcp_server_, http_server_, tcp_port_, http_port_));
  }

  void TearDown() override { StopSurfacePair(tcp_server_.get(), http_server_.get()); }

  TableContext first_;
  TableContext second_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

// Both surfaces report a missing-table error for an ambiguous bare name.
TEST_F(HttpTcpMultiDatabaseTest, ABareTableNameUsesTheSharedErrorCode) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH articles shared");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
      << tcp_response;
  EXPECT_NE(tcp_response.find("Bare table names are not supported"), std::string::npos) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response = client.Post("/tables/articles/search", R"({"q":"shared"})", "application/json");
  ASSERT_TRUE(http_response);
  EXPECT_EQ(http_response->status, 404) << http_response->body;
  const auto body = json::parse(http_response->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kTableNotFound)) << http_response->body;
  EXPECT_NE(body["error"].get<std::string>().find("Bare table names are not supported"), std::string::npos)
      << http_response->body;

  // A qualified name resolves on both surfaces.
  const auto tcp_qualified = SendTcpRequest(tcp_port_, "SEARCH app.articles shared");
  EXPECT_EQ(tcp_qualified.rfind("OK RESULTS", 0), 0U) << tcp_qualified;
  auto http_qualified = client.Post("/tables/app.articles/search", R"({"q":"shared"})", "application/json");
  ASSERT_TRUE(http_qualified);
  EXPECT_EQ(http_qualified->status, 200) << http_qualified->body;
}

}  // namespace server
}  // namespace mygramdb
