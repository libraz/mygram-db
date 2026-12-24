/**
 * @file prometheus_formatter_test.cpp
 * @brief Tests of the Prometheus metrics text
 */

#include <gtest/gtest.h>

#include <future>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>

#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "config/config.h"
#include "index/index.h"
#include "response_formatter_fixture.h"
#include "server/response_formatter.h"
#include "server/server_stats.h"
#include "server/statistics_service.h"
#include "server/tcp_server.h"
#include "server/thread_pool.h"
#include "storage/document_store.h"
#include "support/cache_insert.h"

using namespace mygramdb::server;
using namespace mygramdb;

#ifdef USE_MYSQL
TEST_F(ResponseFormatterTest, FormatPrometheusMetricsExposesReplicationDiagnostics) {
  AggregatedMetrics metrics;
  ServerStats stats;
  MockResponseBinlogReader reader;
  reader.running = false;
  reader.crc_errors = 4;
  reader.schema_incompatible = true;
  reader.last_error_code = mygram::utils::ErrorCode::kMySQLInvalidSchema;
  reader.last_error = "schema changed";
  reader.last_applied_unixtime = 1722840000;
  reader.seconds_since_last_applied = 42;
  stats.RecordDumpSuccess();
  stats.IncrementDumpFailureManual();
  stats.IncrementDumpFailureAuto();
  stats.IncrementRequestsDeniedRateLimitTcp();
  stats.IncrementRequestsDeniedAclHttp();
  stats.IncrementRequestsDeniedConnectionLimitTcp();
  stats.IncrementRequestsDeniedPoolFullTcp();

  const std::string response = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, &reader);

  EXPECT_NE(response.find("mygramdb_replication_state{state=\"failed\"} 1"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_replication_crc_errors_total 4"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_replication_schema_incompatible 1"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_replication_last_error_code 2012"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_replication_last_applied_unixtime 1722840000"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_replication_seconds_since_last_applied 42"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_dump_last_success_timestamp_seconds "), std::string::npos);
  EXPECT_NE(response.find("mygramdb_dump_failures_total{trigger=\"manual\"} 1"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_dump_failures_total{trigger=\"auto\"} 1"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_requests_denied_total{reason=\"rate_limit\",surface=\"tcp\"} 1"),
            std::string::npos);
  EXPECT_NE(response.find("mygramdb_requests_denied_total{reason=\"acl\",surface=\"http\"} 1"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_requests_denied_total{reason=\"connection_limit\",surface=\"tcp\"} 1"),
            std::string::npos);
  EXPECT_NE(response.find("mygramdb_requests_denied_total{reason=\"pool_full\",surface=\"tcp\"} 1"), std::string::npos);
}
#endif

/**
 * @brief Test Prometheus metrics response
 */
TEST_F(ResponseFormatterTest, FormatPrometheusMetrics) {
  ServerStats stats;

  // Aggregate metrics
  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  std::string response = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr);

  // Should contain Prometheus format metrics
  EXPECT_TRUE(response.find("#") != std::string::npos);  // Prometheus comments
  EXPECT_TRUE(response.find("mygramdb_") != std::string::npos || response.find("mygram_") != std::string::npos);
}

TEST_F(ResponseFormatterTest, FormatPrometheusMetricsEscapesTableLabelValues) {
  TableContext special_table;
  special_table.name = "line\nbad\\name\"quote";
  special_table.config.ngram_size = 1;
  special_table.index = std::make_unique<index::Index>(1);
  special_table.doc_store = std::make_unique<storage::DocumentStore>();

  std::unordered_map<std::string, TableContext*> contexts;
  contexts[special_table.name] = &special_table;

  ServerStats stats;
  auto metrics = StatisticsService::AggregateMetrics(contexts);

  std::string response = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr);

  EXPECT_NE(response.find("table=\"line\\nbad\\\\name\\\"quote\""), std::string::npos);
  EXPECT_EQ(response.find("table=\"line\nbad"), std::string::npos)
      << "Prometheus label values must not contain raw newlines";
  EXPECT_EQ(response.find("table=\"line\\nbad\\name\"quote\""), std::string::npos)
      << "Prometheus label values must escape backslash and quote";
}

/**
 * @brief Test Prometheus metrics with cache manager
 */
TEST_F(ResponseFormatterTest, FormatPrometheusMetricsWithCache) {
  ServerStats stats;

  // Create cache manager
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 100 * 1024 * 1024;
  cache::NgramConfigMap ngram_configs;
  for (const auto& [name, ctx] : table_contexts_) {
    ngram_configs[name] =
        cache::NgramConfig{ctx->config.ngram_size, ctx->config.kanji_ngram_size, ctx->config.cross_boundary_ngrams};
  }
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  // Aggregate metrics
  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  std::string response = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr, &cache_manager);

  // Should contain cache-specific Prometheus metrics
  EXPECT_TRUE(response.find("mygramdb_cache_hits_total") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_memory_bytes") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_memory_bytes{type=\"invalidation_queue\"}") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_entries") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_evictions_total") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_invalidations_total") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_hit_rate") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_misses_total") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_insert_rejections_total") != std::string::npos);
  EXPECT_TRUE(response.find("reason=\"memory_budget\"") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_stale_entry_removals_total") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_decompression_failures_total") != std::string::npos);
  EXPECT_TRUE(response.find("mygramdb_cache_stale_lru_entries_total") != std::string::npos);
}

TEST_F(ResponseFormatterTest, FormatPrometheusMetricsRetainsCacheSeriesWhenDisabled) {
  ServerStats stats;

  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 100 * 1024 * 1024;
  cache::NgramConfigMap ngram_configs;
  for (const auto& [name, ctx] : table_contexts_) {
    ngram_configs[name] =
        cache::NgramConfig{ctx->config.ngram_size, ctx->config.kanji_ngram_size, ctx->config.cross_boundary_ngrams};
  }
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));
  cache_manager.Disable();
  ASSERT_FALSE(cache_manager.IsEnabled());

  const auto metrics = StatisticsService::AggregateMetrics(table_contexts_);
  const std::string response = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr, &cache_manager);

  EXPECT_NE(response.find("mygramdb_cache_hits_total 0"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_cache_misses_total{reason=\"not_found\"} 0"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_cache_entries 0"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_cache_memory_bytes{type=\"cache\"} 0"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_cache_evictions_total 0"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_cache_invalidations_total{phase=\"immediate\"} 0"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_cache_hit_rate 0.0000"), std::string::npos);
}

TEST_F(ResponseFormatterTest, FormatPrometheusMetricsExposesThreadPoolSaturation) {
  ServerStats stats;
  ThreadPool pool(1, 7);
  std::promise<void> worker_started;
  std::promise<void> release_promise;
  const std::shared_future<void> release_worker = release_promise.get_future().share();

  ASSERT_TRUE(pool.Submit([&worker_started, release_worker]() {
    worker_started.set_value();
    release_worker.wait();
  }));
  worker_started.get_future().wait();
  ASSERT_TRUE(pool.Submit([] {}));
  ASSERT_EQ(pool.GetQueueSize(), 1U);

  const auto metrics = StatisticsService::AggregateMetrics(table_contexts_);
  const std::string response = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr, nullptr, &pool);

  EXPECT_NE(response.find("mygramdb_thread_pool_queue_depth 1"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_thread_pool_queue_capacity 7"), std::string::npos);
  EXPECT_NE(response.find("mygramdb_thread_pool_workers 1"), std::string::npos);

  release_promise.set_value();
  pool.Shutdown();
}
