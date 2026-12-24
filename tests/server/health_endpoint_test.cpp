/**
 * @file health_endpoint_test.cpp
 * @brief Test health check endpoints for monitoring and orchestration
 *
 * This test verifies that:
 * 1. /health/live always returns 200 OK (liveness probe)
 * 2. /health/ready returns appropriate status based on server state (readiness probe)
 * 3. /health/detail provides detailed component status (monitoring)
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <chrono>
#include <functional>
#include <iostream>
#include <nlohmann/json.hpp>
#include <string>
#include <thread>
#include <utility>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/index.h"
#include "mysql/binlog_reader_interface.h"
#include "server/http_server.h"
#include "server/server_types.h"
#include "server/socket_utils.h"
#include "storage/document_store.h"
#include "support/initial_load_reasons.h"
#include "support/network_test_utils.h"

using json = nlohmann::json;

namespace mygramdb::server {

class HealthFakeBinlogReader final : public mysql::IBinlogReader {
 public:
  mygram::utils::Expected<void, mygram::utils::Error> Start() override {
    running_.store(true, std::memory_order_release);
    return {};
  }

  void Stop() override { running_.store(false, std::memory_order_release); }

  bool IsRunning() const override { return running_.load(std::memory_order_acquire); }
  bool IsStarting() const override { return starting_.load(std::memory_order_acquire); }
  std::string GetCurrentGTID() const override { return "uuid:1"; }
  void SetCurrentGTID(const std::string&) override {}
  std::string GetLastError() const override { return ""; }
  uint64_t GetProcessedEvents() const override { return 7; }
  size_t GetQueueSize() const override { return 0; }
  uint64_t GetCRCErrors() const override { return 3; }
  bool HasSchemaIncompatibleError() const override { return false; }
  mygram::utils::ErrorCode GetLastErrorCode() const override { return mygram::utils::ErrorCode::kSuccess; }
  int64_t GetLastAppliedUnixTime() const override { return 1722840000; }
  int64_t GetSecondsSinceLastApplied() const override { return 42; }

  void SetRunning(bool running) { running_.store(running, std::memory_order_release); }
  void SetStarting(bool starting) { starting_.store(starting, std::memory_order_release); }

 private:
  std::atomic<bool> running_{true};
  std::atomic<bool> starting_{false};
};

class HealthEndpointTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Once a component has started a thread, the growth inside Start() would wait for the kernel.
    socket_utils::GrowDescriptorTable(HttpServerConfig{}.max_connections);
    // Create minimal table context
    table_ctx_.name = "test_table";
    table_ctx_.index = std::make_unique<index::Index>(2);  // bigram
    table_ctx_.doc_store = std::make_unique<storage::DocumentStore>();

    table_contexts_["test_table"] = &table_ctx_;

    port_ = testing::FindAvailableLoopbackPort();
    ASSERT_GT(port_, 0);

    // Configure HTTP server with an isolated loopback port.
    HttpServerConfig http_config;
    http_config.bind = "127.0.0.1";
    http_config.port = port_;
    http_config.read_timeout_sec = 5;
    http_config.write_timeout_sec = 5;
    http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

    // Create server with loading flag
    loading_ = false;
    initial_data_ready_ = true;
    config::CacheConfig cache_config;
    cache_config.enabled = false;
    cache_manager_ = std::make_unique<cache::CacheManager>(cache_config, cache::NgramConfigMap{});
    InitialDataHooks initial_data;
    initial_data.is_ready = [this]() { return initial_data_ready_.load(); };
    initial_data.load_phase = [this]() { return load_phase_.load(); };
    server_ = std::make_unique<HttpServer>(http_config, table_contexts_, nullptr, &binlog_reader_, cache_manager_.get(),
                                           &loading_, nullptr, nullptr, &replication_paused_for_dump_, nullptr,
                                           std::function<bool(const std::string&)>{}, std::function<bool()>{},
                                           std::move(initial_data));

    // Start server
    ASSERT_TRUE(server_->Start());

    base_url_ = "http://127.0.0.1:" + std::to_string(port_);

    // Wait for server to be actually ready by polling health endpoint
    WaitForServerReady();
  }

  void WaitForServerReady() {
    httplib::Client client(base_url_);
    client.set_connection_timeout(2);
    client.set_read_timeout(2, 0);

    const int max_attempts = 50;  // 5 seconds total (50 * 100ms)
    for (int attempt = 0; attempt < max_attempts; ++attempt) {
      auto res = client.Get("/health/live");
      if (res && res->status == 200) {
        // Server is ready, wait a bit more for full initialization
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    FAIL() << "Server did not become ready within timeout";
  }

  void TearDown() override {
    if (server_) {
      server_->Stop();
    }
  }

  TableContext table_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<cache::CacheManager> cache_manager_;
  std::unique_ptr<HttpServer> server_;
  HealthFakeBinlogReader binlog_reader_;
  std::atomic<bool> loading_;
  std::atomic<bool> replication_paused_for_dump_{false};
  std::atomic<bool> initial_data_ready_{true};
  std::atomic<InitialLoadPhase> load_phase_{InitialLoadPhase::kNotStarted};
  int port_{0};
  std::string base_url_;
};

/**
 * @brief Test /health/live endpoint (liveness probe)
 *
 * Liveness probe should ALWAYS return 200 OK to indicate the process is running.
 * This is used by orchestrators (Kubernetes, Docker) to detect deadlocks.
 */
TEST_F(HealthEndpointTest, LivenessProbeAlwaysReturns200) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  // Test 1: Should return 200 OK when server is ready
  auto res = client.Get("/health/live");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Liveness probe should return 200 OK";

  // Verify JSON response
  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "alive");
  EXPECT_TRUE(response.contains("timestamp"));

  // Test 2: Should still return 200 OK even when loading
  loading_ = true;
  res = client.Get("/health/live");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Liveness probe should return 200 OK even during loading";

  auto response2 = json::parse(res->body);
  EXPECT_EQ(response2["status"], "alive");
}

/**
 * @brief Test /health/ready endpoint (readiness probe)
 *
 * Readiness probe returns:
 * - 200 OK when server is ready to accept traffic
 * - 503 Service Unavailable when server is loading or has errors
 */
TEST_F(HealthEndpointTest, ReadinessProbeReflectsServerState) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  // Test 1: Should return 200 OK when server is ready (loading=false)
  loading_ = false;
  auto res = client.Get("/health/ready");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Readiness probe should return 200 OK when ready";

  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "ready");
  EXPECT_FALSE(response.value("loading", true)) << "loading should be false";

  // Test 2: Should return 503 when server is loading
  loading_ = true;
  res = client.Get("/health/ready");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 503) << "Readiness probe should return 503 when loading";

  auto response2 = json::parse(res->body);
  EXPECT_EQ(response2["status"], "not_ready");
  EXPECT_TRUE(response2.value("loading", false)) << "loading should be true";
  EXPECT_EQ(response2["reason"], "Server is loading");
}

TEST_F(HealthEndpointTest, ReadinessRejectsUninitializedManualSnapshotMode) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  loading_ = false;
  initial_data_ready_.store(false, std::memory_order_release);
  auto res = client.Get("/health/ready");

  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 503);
  const auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "not_ready");
  EXPECT_FALSE(response.value("data_initialized", true));
  EXPECT_EQ(response["reason"], "Initial data has not been loaded");

  initial_data_ready_.store(true, std::memory_order_release);
  res = client.Get("/health/ready");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

class HealthInitialLoadReason : public HealthEndpointTest {};

TEST_F(HealthInitialLoadReason, ReasonFollowsTheLoadPhase) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);
  initial_data_ready_.store(false);

  for (const auto& [phase, reason] : testing::kInitialLoadPhaseReasons) {
    load_phase_.store(phase);
    auto res = client.Get("/health/ready");
    ASSERT_TRUE(res) << "Request failed";
    EXPECT_EQ(res->status, 503);
    EXPECT_EQ(json::parse(res->body)["reason"], std::string(reason));
  }
}

TEST_F(HealthInitialLoadReason, DetailReasonFollowsTheLoadPhase) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);
  initial_data_ready_.store(false);

  for (const auto& [phase, reason] : testing::kInitialLoadPhaseReasons) {
    load_phase_.store(phase);
    auto res = client.Get("/health/detail");
    ASSERT_TRUE(res) << "Request failed";
    EXPECT_EQ(res->status, 200);
    const auto body = json::parse(res->body);
    EXPECT_EQ(body["status"], "degraded");
    EXPECT_EQ(body["reason"], std::string(reason));
  }
}

TEST_F(HealthInitialLoadReason, LoadPhaseIsIgnoredOnceDataIsReady) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);
  load_phase_.store(InitialLoadPhase::kNeedsOperator);
  auto res = client.Get("/health/ready");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200);
}

/**
 * @brief Readiness should fail when configured replication is stopped.
 */
TEST_F(HealthEndpointTest, ReadinessProbeReflectsReplicationState) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  loading_ = false;
  binlog_reader_.SetRunning(false);

  auto res = client.Get("/health/ready");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 503) << "Readiness probe should return 503 when replication is stopped";

  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "not_ready");
  EXPECT_FALSE(response.value("loading", true));
  EXPECT_FALSE(response.value("replication_running", true));
  EXPECT_EQ(response["reason"], "Replication is not running");
}

TEST_F(HealthEndpointTest, ReadinessRemainsReadyWhileReplicationIsStarting) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  binlog_reader_.SetRunning(false);
  binlog_reader_.SetStarting(true);

  auto ready = client.Get("/health/ready");
  ASSERT_TRUE(ready);
  EXPECT_EQ(ready->status, 200);
  const auto ready_body = json::parse(ready->body);
  EXPECT_EQ(ready_body["status"], "ready");
  EXPECT_TRUE(ready_body["replication_starting"]);

  auto detail = client.Get("/health/detail");
  ASSERT_TRUE(detail);
  EXPECT_EQ(detail->status, 200);
  const auto detail_body = json::parse(detail->body);
  EXPECT_EQ(detail_body["status"], "healthy");
  EXPECT_EQ(detail_body["components"]["binlog"]["status"], "starting");
  EXPECT_TRUE(detail_body["components"]["binlog"]["starting"]);

  binlog_reader_.SetStarting(false);
}

TEST_F(HealthEndpointTest, ReadinessRemainsReadyWhenReplicationPausedForDump) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  loading_ = false;
  binlog_reader_.SetRunning(false);
  replication_paused_for_dump_.store(true, std::memory_order_release);

  auto res = client.Get("/health/ready");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Readiness probe should stay ready during dump-induced replication pause";

  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "ready");
  EXPECT_TRUE(response.value("replication_paused_for_dump", false));
}

/**
 * @brief Test /health/detail endpoint (detailed health check)
 *
 * Detail endpoint returns comprehensive component status for monitoring.
 */
TEST_F(HealthEndpointTest, DetailedHealthReturnsComponentStatus) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  loading_ = false;
  auto res = client.Get("/health/detail");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Detail endpoint should return 200 OK";

  auto response = json::parse(res->body);

  // Verify overall status
  EXPECT_TRUE(response.contains("status"));
  EXPECT_TRUE(response.contains("timestamp"));
  EXPECT_TRUE(response.contains("uptime_seconds"));

  // Verify components section
  EXPECT_TRUE(response.contains("components"));
  auto& components = response["components"];

  // Verify server component
  EXPECT_TRUE(components.contains("server"));
  EXPECT_EQ(components["server"]["status"], "ready");
  EXPECT_FALSE(components["server"]["loading"]);

  // Verify index component
  EXPECT_TRUE(components.contains("index"));
  EXPECT_EQ(components["index"]["status"], "ok");
  EXPECT_TRUE(components["index"].contains("total_terms"));
  EXPECT_TRUE(components["index"].contains("total_documents"));

  ASSERT_TRUE(components.contains("binlog"));
  EXPECT_EQ(components["binlog"]["status"], "connected");
  EXPECT_TRUE(components["binlog"]["running"]);
  EXPECT_EQ(components["binlog"]["crc_errors"], 3);
  EXPECT_EQ(components["binlog"]["last_error_code"], 0);
  EXPECT_EQ(components["binlog"]["last_applied_unixtime"], 1722840000);
  EXPECT_EQ(components["binlog"]["seconds_since_last_applied"], 42);
}

/**
 * @brief Test detailed health when server is loading
 */
TEST_F(HealthEndpointTest, DetailedHealthDuringLoading) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  loading_ = true;
  auto res = client.Get("/health/detail");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Detail endpoint should return 200 OK even during loading";

  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "degraded");

  auto& components = response["components"];
  EXPECT_EQ(components["server"]["status"], "loading");
  EXPECT_TRUE(components["server"]["loading"]);
}

/**
 * @brief Detailed health should degrade when configured replication is stopped.
 */
TEST_F(HealthEndpointTest, DetailedHealthReflectsReplicationStopped) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  loading_ = false;
  binlog_reader_.SetRunning(false);

  auto res = client.Get("/health/detail");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Detail endpoint should return 200 OK even when degraded";

  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "degraded");

  auto& components = response["components"];
  ASSERT_TRUE(components.contains("binlog"));
  EXPECT_EQ(components["binlog"]["status"], "disconnected");
  EXPECT_FALSE(components["binlog"]["running"]);
}

/**
 * @brief Test legacy /health endpoint still works
 */
TEST_F(HealthEndpointTest, LegacyHealthEndpointWorks) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  auto res = client.Get("/health");
  ASSERT_TRUE(res) << "Request failed";
  EXPECT_EQ(res->status, 200) << "Legacy /health should still work";

  auto response = json::parse(res->body);
  EXPECT_EQ(response["status"], "ok");
  EXPECT_TRUE(response.contains("timestamp"));
}

/**
 * @brief Test multiple concurrent health check requests
 */
TEST_F(HealthEndpointTest, ConcurrentHealthChecks) {
  const int num_requests = 50;
  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};
  std::atomic<int> timeout_count{0};
  std::atomic<int> connection_failed_count{0};
  std::atomic<int> other_error_count{0};

  for (int i = 0; i < num_requests; ++i) {
    threads.emplace_back([&, i]() {
      httplib::Client thread_client(base_url_);
      thread_client.set_connection_timeout(10);  // Increase timeout for CI environments
      thread_client.set_read_timeout(10, 0);
      thread_client.set_write_timeout(10, 0);
      thread_client.set_keep_alive(false);  // Disable keep-alive to avoid connection pool issues

      std::string endpoint = (i % 3 == 0) ? "/health/live" : (i % 3 == 1) ? "/health/ready" : "/health/detail";
      auto res = thread_client.Get(endpoint.c_str());

      if (res && res->status == 200) {
        success_count++;
      } else if (!res) {
        // Connection or timeout failure
        connection_failed_count++;
      } else {
        // Got response but not 200
        other_error_count++;
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // Log failure details for debugging
  if (success_count < num_requests * 0.9) {
    std::cerr << "Concurrent test failures:\n"
              << "  Success: " << success_count << "/" << num_requests << "\n"
              << "  Connection failures: " << connection_failed_count << "\n"
              << "  Timeouts: " << timeout_count << "\n"
              << "  Other errors: " << other_error_count << std::endl;
  }

  // Most requests should succeed (allowing some failures due to timing)
#ifdef __APPLE__
  // macOS network stack is more sensitive to concurrent connections, allow lower threshold
  EXPECT_GE(success_count, num_requests * 0.8) << "At least 80% of concurrent requests should succeed on macOS";
#else
  EXPECT_GT(success_count, num_requests * 0.9) << "At least 90% of concurrent requests should succeed";
#endif
}

/**
 * @brief Health endpoints must NOT be counted in total_requests.
 *
 * Orchestrators (Kubernetes liveness/readiness, load balancers) hit the /health
 * routes at high frequency. Counting probes in total_requests distorts the QPS view
 * of actual application traffic, so HandleHealth/HandleHealthLive/
 * HandleHealthReady/HandleHealthDetail intentionally skip RecordRequest().
 *
 * Counting probes would inflate total_requests by the probe rate.
 */
TEST_F(HealthEndpointTest, HealthChecksAreNotCountedInTotalRequests) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);

  const uint64_t before = server_->GetTotalRequests();

  // Make many health check requests against every health endpoint.
  for (int i = 0; i < 10; ++i) {
    client.Get("/health");
    client.Get("/health/live");
    client.Get("/health/ready");
    client.Get("/health/detail");
  }

  const uint64_t after = server_->GetTotalRequests();
  EXPECT_EQ(after, before) << "Health probes must not bump total_requests; observed delta=" << (after - before);
}

TEST_F(HealthEndpointTest, DetailedHealthReportsDisabledCache) {
  httplib::Client client(base_url_);
  client.set_connection_timeout(5);
  auto res = client.Get("/health/detail");

  ASSERT_TRUE(res) << "Request failed";
  ASSERT_EQ(res->status, 200);
  auto response = json::parse(res->body);
  auto& components = response["components"];
  ASSERT_TRUE(components.contains("cache"));
  EXPECT_EQ(components["cache"]["status"], "disabled");
  EXPECT_FALSE(components["cache"]["enabled"]);
  EXPECT_DOUBLE_EQ(components["cache"]["hit_rate"].get<double>(), 0.0);
}

}  // namespace mygramdb::server
