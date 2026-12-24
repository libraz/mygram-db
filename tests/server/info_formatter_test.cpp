/**
 * @file info_formatter_test.cpp
 * @brief Tests of the INFO reply
 */

#include <gtest/gtest.h>

#include <string>
#include <unordered_map>
#include <utility>

#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "config/config.h"
#include "response_formatter_fixture.h"
#include "server/response_formatter.h"
#include "server/server_stats.h"
#include "server/statistics_service.h"
#include "server/tcp_server.h"

using namespace mygramdb::server;
using namespace mygramdb;

/**
 * @brief Test INFO response without cache manager (cache disabled)
 */
TEST_F(ResponseFormatterTest, FormatInfoResponseNoCacheManager) {
  ServerStats stats;

  // Aggregate metrics
  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  std::string response = ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, nullptr);

  // Should contain cache section with disabled status
  EXPECT_TRUE(response.find("# Cache") != std::string::npos);
  EXPECT_TRUE(response.find("cache_enabled: 0") != std::string::npos);

  // Should not contain cache statistics when disabled
  EXPECT_TRUE(response.find("cache_hits:") == std::string::npos);
  EXPECT_TRUE(response.find("cache_misses:") == std::string::npos);
}

TEST_F(ResponseFormatterTest, FormatInfoResponseExposesDataInitializationAndReadiness) {
  ServerStats stats;
  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  ReadinessInputs missing_data;
  missing_data.data_initialized = false;
  const std::string not_ready = ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, nullptr,
                                                                      EvaluateReadiness(missing_data));
  EXPECT_NE(not_ready.find("data_initialized: false\r\n"), std::string::npos);
  EXPECT_NE(not_ready.find("readiness: not_ready\r\n"), std::string::npos);

  const std::string ready = ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, nullptr,
                                                                  EvaluateReadiness(ReadinessInputs{}));
  EXPECT_NE(ready.find("data_initialized: true\r\n"), std::string::npos);
  EXPECT_NE(ready.find("readiness: ready\r\n"), std::string::npos);
}

TEST(ReadinessReasonLine, FollowsReadinessOnlyWhenNotReady) {
  ServerStats stats;
  std::unordered_map<std::string, TableContext*> no_tables;
  const AggregatedMetrics metrics;

  ReadinessInputs loading;
  loading.data_initialized = false;
  loading.load_phase = InitialLoadPhase::kInProgress;
  const std::string not_ready =
      ResponseFormatter::FormatInfoResponse(metrics, stats, no_tables, nullptr, nullptr, EvaluateReadiness(loading));
  EXPECT_NE(not_ready.find("readiness: not_ready\r\nreadiness_reason: Initial load is in progress\r\n"),
            std::string::npos)
      << not_ready;

  const std::string ready = ResponseFormatter::FormatInfoResponse(metrics, stats, no_tables, nullptr, nullptr,
                                                                  EvaluateReadiness(ReadinessInputs{}));
  EXPECT_EQ(ready.find("readiness_reason"), std::string::npos) << ready;
}

TEST(ReadinessReasonLine, CarriesTheSameReasonAsTheVerdict) {
  ServerStats stats;
  std::unordered_map<std::string, TableContext*> no_tables;
  const AggregatedMetrics metrics;

  ReadinessInputs syncing;
  syncing.sync_in_progress = true;
  const ReadinessVerdict verdict = EvaluateReadiness(syncing);
  const std::string info = ResponseFormatter::FormatInfoResponse(metrics, stats, no_tables, nullptr, nullptr, verdict);
  EXPECT_NE(info.find("readiness_reason: " + verdict.reason + "\r\n"), std::string::npos) << info;
}

/**
 * @brief Test INFO response with cache manager enabled
 */
TEST_F(ResponseFormatterTest, FormatInfoResponseWithCacheManager) {
  ServerStats stats;

  // Create cache manager
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 100 * 1024 * 1024;
  cache_config.min_query_cost_ms = 1.0;

  cache::NgramConfigMap ngram_configs;
  for (const auto& [name, ctx] : table_contexts_) {
    ngram_configs[name] =
        cache::NgramConfig{ctx->config.ngram_size, ctx->config.kanji_ngram_size, ctx->config.cross_boundary_ngrams};
  }
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));

  // Aggregate metrics
  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  std::string response =
      ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, &cache_manager);

  // Should contain cache section with enabled status
  EXPECT_TRUE(response.find("# Cache") != std::string::npos);
  EXPECT_TRUE(response.find("cache_enabled: 1") != std::string::npos);

  // Should contain all cache statistics fields
  EXPECT_TRUE(response.find("cache_hits: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_misses: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_misses_not_found: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_misses_invalidated: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_total_queries: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_hit_rate: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_current_entries: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_memory_bytes: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_memory_human: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_accounted_memory_bytes: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_invalidation_queue_memory_bytes: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_invalidation_index_memory_bytes: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_rejection_oversize: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_rejection_duplicate: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_decompression_failures: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_stale_lru_entries: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_evictions: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_invalidations_immediate: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_invalidations_deferred: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_invalidations_batches: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_avg_hit_latency_ms: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_avg_miss_latency_ms: ") != std::string::npos);
  EXPECT_TRUE(response.find("cache_total_time_saved_ms: ") != std::string::npos);
}

/**
 * @brief Test INFO response with cache manager but disabled
 */
TEST_F(ResponseFormatterTest, FormatInfoResponseWithCacheManagerDisabled) {
  ServerStats stats;

  // Create cache manager but disabled
  config::CacheConfig cache_config;
  cache_config.enabled = false;
  cache_config.max_memory_bytes = 100 * 1024 * 1024;

  cache::NgramConfigMap ngram_configs;
  for (const auto& [name, ctx] : table_contexts_) {
    ngram_configs[name] =
        cache::NgramConfig{ctx->config.ngram_size, ctx->config.kanji_ngram_size, ctx->config.cross_boundary_ngrams};
  }
  cache::CacheManager cache_manager(cache_config, std::move(ngram_configs));
  cache_manager.Disable();

  // Aggregate metrics
  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  std::string response =
      ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, &cache_manager);

  // Should contain cache section with disabled status
  EXPECT_TRUE(response.find("# Cache") != std::string::npos);
  EXPECT_TRUE(response.find("cache_enabled: 0") != std::string::npos);

  // Should not contain detailed statistics when disabled
  EXPECT_TRUE(response.find("cache_hits:") == std::string::npos);
}

TEST_F(ResponseFormatterTest, FormatInfoAndPrometheusExposeTextNormalizationFailures) {
  mygram::utils::ResetTextNormalizationFailureCountForTesting();
  const std::string invalid_utf8(1, static_cast<char>(0xFF));
  EXPECT_TRUE(mygram::utils::NormalizeText(invalid_utf8).empty());

  ServerStats stats;
  const auto metrics = StatisticsService::AggregateMetrics(table_contexts_);
  const std::string info = ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, nullptr);
  const std::string prometheus = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr, nullptr);

  EXPECT_NE(info.find("text_normalization_failures: 1"), std::string::npos) << info;
  EXPECT_NE(prometheus.find("mygramdb_text_normalization_failures_total 1"), std::string::npos) << prometheus;
  mygram::utils::ResetTextNormalizationFailureCountForTesting();
}

TEST_F(ResponseFormatterTest, FormatInfoAndPrometheusExposeOtherAndUnknownCommandCounters) {
  ServerStats stats;
  stats.IncrementCommand(query::QueryType::FACET);
  stats.IncrementCommand(query::QueryType::UNKNOWN);

  auto metrics = StatisticsService::AggregateMetrics(table_contexts_);

  std::string info = ResponseFormatter::FormatInfoResponse(metrics, stats, table_contexts_, nullptr, nullptr);
  EXPECT_NE(info.find("cmd_other: 1"), std::string::npos) << info;
  EXPECT_NE(info.find("cmd_unknown: 1"), std::string::npos) << info;

  std::string prometheus = ResponseFormatter::FormatPrometheusMetrics(metrics, stats, nullptr);
  EXPECT_NE(prometheus.find("mygramdb_command_total{command=\"other\"} 1"), std::string::npos) << prometheus;
  EXPECT_NE(prometheus.find("mygramdb_command_total{command=\"unknown\"} 1"), std::string::npos) << prometheus;
}
