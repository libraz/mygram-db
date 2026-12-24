/**
 * @file http_tcp_optimize_test.cpp
 * @brief Cross-protocol tests of OPTIMIZE and POST /optimize
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <nlohmann/json.hpp>
#include <thread>

#include "client/mygramclient.h"
#include "http_tcp_consistency_fixture.h"
#include "index/index.h"
#include "server/http_server.h"
#include "server/response_formatter.h"
#include "server/tcp_server.h"

using json = nlohmann::json;

namespace mygramdb::index {

/// Index grants this name access to its optimization hook.
class OptimizeConcurrencyTest {
 public:
  static void SetPublishHook(Index& index, std::function<void()> hook) {
    index.before_batch_optimization_publish_hook_for_test_ = std::move(hook);
  }
};

}  // namespace mygramdb::index

namespace mygramdb {
namespace server {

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

}  // namespace server
}  // namespace mygramdb
