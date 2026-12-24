/**
 * @file http_server_stats_test.cpp
 * @brief HTTP server tests of the request and command counters
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <chrono>
#include <memory>
#include <nlohmann/json.hpp>
#include <thread>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/http_server.h"
#include "server/server_stats.h"
#include "server/tcp_server.h"  // For TableContext definition
#include "storage/document_store.h"
#include "support/network_test_utils.h"

using json = nlohmann::json;

namespace mygramdb {
namespace server {

/**
 * @brief Test HTTP /info and /metrics reflect TCP server statistics
 */
TEST(HttpServerIntegrationTest, InfoAndMetricsReflectTcpStats) {
  // Create table context
  TableContext table_context;
  table_context.name = "test";
  table_context.config.ngram_size = 1;
  table_context.index = std::make_unique<index::Index>(1);
  table_context.doc_store = std::make_unique<storage::DocumentStore>();

  // Add test documents
  auto doc_id = table_context.doc_store->AddDocument("test_doc", {});
  table_context.index->AddDocument(*doc_id, "test content");

  std::unordered_map<std::string, TableContext*> table_contexts;
  table_contexts["test"] = &table_context;

  // Create config
  config::Config full_config;
  full_config.api.default_limit = 100;
  full_config.api.max_query_length = 10000;

  // Start TCP server
  const uint16_t tcp_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(tcp_port, 0);
  ServerConfig tcp_config;
  tcp_config.host = "127.0.0.1";
  tcp_config.port = tcp_port;
  tcp_config.default_limit = 100;

  TcpServer tcp_server(tcp_config, table_contexts, "./dumps", &full_config, nullptr);
  ASSERT_TRUE(tcp_server.Start());

  // Wait for TCP server to fully start
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // Simulate TCP operations by directly calling methods that increment stats
  // (instead of trying to use HTTP client for TCP protocol)
  // In real scenario, TCP commands increment stats through RequestDispatcher
  // For this test, we'll manually increment to simulate activity
  for (int i = 0; i < 6; ++i) {
    tcp_server.GetMutableStats()->IncrementRequests();
    tcp_server.GetMutableStats()->IncrementCommand(query::QueryType::SEARCH);
  }

  // Start HTTP server WITH tcp_stats pointer
  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

  HttpServer http_server(http_config, table_contexts, &full_config, nullptr, nullptr, nullptr,
                         tcp_server.GetMutableStats());  // Pass TCP stats!
  ASSERT_TRUE(http_server.Start());
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  httplib::Client http_client("127.0.0.1", http_port);
  http_client.set_read_timeout(std::chrono::seconds(5));

  // Get /info via HTTP
  auto http_info_res = http_client.Get("/info");
  ASSERT_TRUE(http_info_res) << "HTTP /info request failed";
  EXPECT_EQ(http_info_res->status, 200);

  auto info_body = json::parse(http_info_res->body);

  // The total_commands_processed should reflect TCP commands (5 SEARCH + 1 INFO = 6)
  // NOT be 0!
  ASSERT_TRUE(info_body.contains("total_commands_processed"));
  EXPECT_GE(info_body["total_commands_processed"].get<int>(), 6)
      << "HTTP /info should reflect TCP statistics. Got total_commands_processed="
      << info_body["total_commands_processed"];

  // Get /metrics via HTTP (Prometheus format)
  auto http_metrics_res = http_client.Get("/metrics");
  ASSERT_TRUE(http_metrics_res) << "HTTP /metrics request failed";
  EXPECT_EQ(http_metrics_res->status, 200);

  // Metrics should contain mygramdb_server_commands_total and it should be >= 6
  std::string metrics_body = http_metrics_res->body;

  EXPECT_NE(metrics_body.find("mygramdb_server_commands_total"), std::string::npos)
      << "Metrics should contain server_commands_total";

  // Find the metric value line (not the HELP or TYPE lines)
  // Format: "mygramdb_server_commands_total 6\n"
  size_t pos = 0;
  while ((pos = metrics_body.find("mygramdb_server_commands_total", pos)) != std::string::npos) {
    // Check if this is the value line (not HELP or TYPE)
    size_t line_start = metrics_body.rfind('\n', pos);
    if (line_start == std::string::npos) {
      line_start = 0;
    } else {
      line_start++;
    }

    // Check if line starts with "mygramdb_server_commands_total " (not "# HELP" or "# TYPE")
    if (metrics_body.substr(line_start, 2) != "# ") {
      // This is the value line!
      auto value_start = pos + std::string("mygramdb_server_commands_total ").length();
      auto value_end = metrics_body.find('\n', value_start);
      if (value_end != std::string::npos) {
        auto value_str = metrics_body.substr(value_start, value_end - value_start);
        // Trim whitespace
        value_str.erase(0, value_str.find_first_not_of(" \t\r"));
        value_str.erase(value_str.find_last_not_of(" \t\r\n") + 1);

        if (!value_str.empty() && std::isdigit(value_str[0])) {
          int commands_processed = std::stoi(value_str);
          EXPECT_GE(commands_processed, 6)
              << "Metrics should show >= 6 commands processed from TCP server, got: " << commands_processed;
          break;
        }
      }
    }
    pos++;
  }

  http_server.Stop();
  EXPECT_TRUE(tcp_server.Stop());
}

// ============================================================================
// RecordRequest unification: every HTTP handler increments the same stats
// instance (tcp_stats_ when provided, otherwise stats_). This guards against
// the previous inconsistency where /info had its own branch and /search,
// /count, /health* always wrote to stats_ even when tcp_stats_ was non-null.
// ============================================================================

TEST(HttpServerStatsTest, HttpHandlersIncrementHttpOnlyStatsWhenNoTcpStats) {
  // No tcp_stats supplied -> RecordRequest() must increment HttpServer::stats_.
  std::unordered_map<std::string, TableContext*> table_contexts;
  TableContext ctx;
  ctx.name = "test";
  ctx.config.ngram_size = 1;
  ctx.index = std::make_unique<index::Index>(1);
  ctx.doc_store = std::make_unique<storage::DocumentStore>();
  auto doc_id = ctx.doc_store->AddDocument("doc-1", {});
  ctx.index->AddDocument(*doc_id, "alpha");
  table_contexts["test"] = &ctx;

  config::Config full_config;
  full_config.api.default_limit = 100;
  full_config.api.max_query_length = 10000;

  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};

  HttpServer http_server(http_config, table_contexts, &full_config, nullptr, nullptr, nullptr,
                         /*tcp_stats=*/nullptr);
  ASSERT_TRUE(http_server.Start());
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  uint64_t baseline = http_server.GetTotalRequests();

  httplib::Client client("127.0.0.1", http_port);
  client.set_read_timeout(std::chrono::seconds(5));

  ASSERT_TRUE(client.Get("/info"));

  json search_body;
  search_body["q"] = "alpha";
  ASSERT_TRUE(client.Post("/tables/test/search", search_body.dump(), "application/json"));

  json count_body;
  count_body["q"] = "alpha";
  ASSERT_TRUE(client.Post("/tables/test/count", count_body.dump(), "application/json"));

  // Allow async request bookkeeping a brief moment to settle.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  uint64_t after = http_server.GetTotalRequests();
  EXPECT_GE(after - baseline, 3U) << "info + search + count must each call RecordRequest()";

  auto stats = http_server.GetStats().GetStatistics();
  EXPECT_GE(stats.cmd_info, 1U);
  EXPECT_GE(stats.cmd_search, 1U);
  EXPECT_GE(stats.cmd_count, 1U);
  EXPECT_GE(stats.total_commands_processed, 3U);

  auto metrics = client.Get("/metrics");
  ASSERT_TRUE(metrics);
  EXPECT_EQ(metrics->status, 200);
  EXPECT_NE(metrics->body.find("mygramdb_command_total{command=\"info\"}"), std::string::npos);
  EXPECT_NE(metrics->body.find("mygramdb_command_total{command=\"search\"}"), std::string::npos);
  EXPECT_NE(metrics->body.find("mygramdb_command_total{command=\"count\"}"), std::string::npos);

  http_server.Stop();
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

TEST(HttpServerStatsTest, HttpHandlersIncrementTcpStatsWhenProvided) {
  // tcp_stats supplied -> every handler (search/count/info/health*) must
  // route IncrementRequests() to tcp_stats_. The effective-statistics accessor
  // GetTotalRequests() reads through to the effective (tcp_stats_) source so
  // both accessors agree on the same counter — this prevents /info from
  // appearing to "lose" requests when callers query GetTotalRequests()
  // directly.
  std::unordered_map<std::string, TableContext*> table_contexts;
  TableContext ctx;
  ctx.name = "test";
  ctx.config.ngram_size = 1;
  ctx.index = std::make_unique<index::Index>(1);
  ctx.doc_store = std::make_unique<storage::DocumentStore>();
  auto doc_id = ctx.doc_store->AddDocument("doc-1", {});
  ctx.index->AddDocument(*doc_id, "beta");
  table_contexts["test"] = &ctx;

  config::Config full_config;
  full_config.api.default_limit = 100;
  full_config.api.max_query_length = 10000;

  ServerStats tcp_stats;
  uint64_t tcp_baseline = tcp_stats.GetTotalRequests();

  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};

  HttpServer http_server(http_config, table_contexts, &full_config, nullptr, nullptr, nullptr, &tcp_stats);
  ASSERT_TRUE(http_server.Start());
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  uint64_t http_baseline = http_server.GetTotalRequests();

  httplib::Client client("127.0.0.1", http_port);
  client.set_read_timeout(std::chrono::seconds(5));

  // /info historically routed to tcp_stats; verify it still does.
  ASSERT_TRUE(client.Get("/info"));

  // /search and /count used to always hit stats_, ignoring tcp_stats. After
  // unification they must update tcp_stats too.
  json search_body;
  search_body["q"] = "beta";
  ASSERT_TRUE(client.Post("/tables/test/search", search_body.dump(), "application/json"));

  json count_body;
  count_body["q"] = "beta";
  ASSERT_TRUE(client.Post("/tables/test/count", count_body.dump(), "application/json"));

  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  uint64_t tcp_after = tcp_stats.GetTotalRequests();
  uint64_t http_after = http_server.GetTotalRequests();

  EXPECT_GE(tcp_after - tcp_baseline, 3U)
      << "All HTTP handlers must increment tcp_stats when provided (info + search + count)";
  auto stats = tcp_stats.GetStatistics();
  EXPECT_GE(stats.cmd_info, 1U);
  EXPECT_GE(stats.cmd_search, 1U);
  EXPECT_GE(stats.cmd_count, 1U);
  // Effective stats reconciliation: GetTotalRequests() must reflect the same
  // counter that RecordRequest() incremented. With tcp_stats injected, that
  // is tcp_stats; the formerly-dead local stats_ is no longer exposed via
  // the public accessor.
  EXPECT_EQ(http_after - http_baseline, tcp_after - tcp_baseline)
      << "GetTotalRequests() must read from the effective stats source (tcp_stats when provided)";

  http_server.Stop();
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

TEST(HttpServerStatsTest, GetCommandStatsCountRoutedRequests) {
  std::unordered_map<std::string, TableContext*> table_contexts;
  TableContext ctx;
  ctx.name = "test";
  ctx.config.ngram_size = 1;
  ctx.index = std::make_unique<index::Index>(1);
  ctx.doc_store = std::make_unique<storage::DocumentStore>();
  auto doc_id = ctx.doc_store->AddDocument("doc-1", {});
  ASSERT_TRUE(doc_id.has_value());
  table_contexts["test"] = &ctx;

  config::Config full_config;
  full_config.api.default_limit = 100;
  full_config.api.max_query_length = 10000;

  const uint16_t port = testing::FindAvailableLoopbackPort();
  ASSERT_NE(port, 0);

  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = port;
  http_config.allow_cidrs = {"127.0.0.1/32"};

  HttpServer http_server(http_config, table_contexts, &full_config);
  ASSERT_TRUE(http_server.Start());
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  httplib::Client client("127.0.0.1", port);
  client.set_read_timeout(std::chrono::seconds(5));

  const auto baseline = http_server.GetStats().GetStatistics();

  // A routed GET counts the command once the table/route resolves, regardless
  // of whether the document is found. A 404 (missing document) still reaches a
  // valid table route, so it increments cmd_get just like SEARCH/COUNT/FACET.
  auto missing = client.Get("/tables/test/missing");
  ASSERT_TRUE(missing);
  EXPECT_EQ(missing->status, 404);

  auto after_missing = http_server.GetStats().GetStatistics();
  EXPECT_EQ(after_missing.cmd_get, baseline.cmd_get + 1);
  EXPECT_GE(after_missing.total_requests, baseline.total_requests + 1);

  auto found = client.Get("/tables/test/doc-1");
  ASSERT_TRUE(found);
  EXPECT_EQ(found->status, 200);

  auto after_found = http_server.GetStats().GetStatistics();
  EXPECT_EQ(after_found.cmd_get, baseline.cmd_get + 2);

  http_server.Stop();
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
}

/**
 * @test HttpServer::GetStats() reflects the effective stats source.
 *
 * Constructing HttpServer with `tcp_stats` makes that instance the canonical
 * counter sink — RecordRequest() routes there, and GetStats()/GetTotalRequests()
 * must read from the same place. Without this guarantee, /info reports a
 * different total than direct GetTotalRequests() calls (the old "dead stats_"
 * behavior).
 */
TEST(HttpServerStatsTest, EffectiveStatsTracksConfiguredSource) {
  std::unordered_map<std::string, TableContext*> table_contexts;
  ServerStats tcp_stats;

  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  // This pure-accessor test never starts a listener.
  http_config.port = 0;
  http_config.allow_cidrs = {"127.0.0.1/32"};

  config::Config full_config;
  full_config.api.default_limit = 100;
  full_config.api.max_query_length = 10000;

  HttpServer http_server(http_config, table_contexts, &full_config, nullptr, nullptr, nullptr, &tcp_stats);

  // Direct increments to the injected tcp_stats must be visible through the
  // HTTP server's accessor — the common case for ServerLifecycleManager,
  // which feeds the same ServerStats to TcpServer and HttpServer.
  uint64_t baseline = http_server.GetTotalRequests();
  tcp_stats.IncrementRequests();
  tcp_stats.IncrementRequests();

  EXPECT_EQ(http_server.GetTotalRequests() - baseline, 2U);
  EXPECT_EQ(&http_server.GetStats(), &tcp_stats)
      << "GetStats() must return the injected tcp_stats reference, not the dead local stats_";
}

}  // namespace server
}  // namespace mygramdb
