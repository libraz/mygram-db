/**
 * @file cache_metrics_test.cpp
 * @brief Tests for cache performance metrics
 *
 * Validates that cache statistics (hit rate, invalidations, evictions, etc.)
 * are properly tracked and exposed for production monitoring.
 */

#include <gtest/gtest.h>

#include <atomic>
#include <thread>
#include <vector>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "cache/cache_types.h"
#include "cache/query_cache.h"
#include "config/config.h"
#include "query/query_normalizer.h"
#include "support/cache_insert.h"

namespace mygramdb::cache {

using mygramdb::testing::InsertCacheEntry;

class CacheMetricsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    NgramConfig ngram_config{};
    ngram_config.ngram_size = 2;
    ngram_config.kanji_ngram_size = 1;
    ngram_config.cross_boundary_ngrams = true;
    ngram_configs_["test_table"] = ngram_config;

    // Create cache config
    cache_config_.enabled = true;
    cache_config_.max_memory_bytes = 1024 * 1024;  // 1MB
    cache_config_.min_query_cost_ms = 0.0;         // Cache everything for testing
  }

  NgramConfigMap ngram_configs_;
  config::CacheConfig cache_config_;
};

// Test: Cache statistics are initialized to zero
TEST_F(CacheMetricsTest, InitialStatistics) {
  CacheManager manager(cache_config_, ngram_configs_);
  auto stats = manager.GetStatistics();

  EXPECT_EQ(stats.total_queries, 0);
  EXPECT_EQ(stats.cache_hits, 0);
  EXPECT_EQ(stats.cache_misses, 0);
  EXPECT_EQ(stats.cache_misses_not_found, 0);
  EXPECT_EQ(stats.cache_misses_invalidated, 0);
  EXPECT_EQ(stats.invalidations_immediate, 0);
  EXPECT_EQ(stats.invalidations_deferred, 0);
  EXPECT_EQ(stats.invalidations_batches, 0);
  EXPECT_EQ(stats.current_entries, 0);
  EXPECT_EQ(stats.current_memory_bytes, 0);
  EXPECT_EQ(stats.evictions, 0);
}

// Test: Hit rate calculation
TEST_F(CacheMetricsTest, HitRateCalculation) {
  CacheManager manager(cache_config_, ngram_configs_);

  // Initially hit rate should be 0
  auto stats = manager.GetStatistics();
  EXPECT_DOUBLE_EQ(stats.HitRate(), 0.0);

  // After some hits and misses, hit rate should be calculated correctly
  // Note: We can't easily inject hits/misses without more infrastructure,
  // so we just verify the calculation logic
  CacheStatisticsSnapshot test_stats;
  test_stats.total_queries = 100;
  test_stats.cache_hits = 75;
  test_stats.cache_misses = 25;

  EXPECT_DOUBLE_EQ(test_stats.HitRate(), 0.75);  // 75% hit rate
}

// Test: Average latency calculations
TEST_F(CacheMetricsTest, LatencyCalculations) {
  CacheStatisticsSnapshot stats;

  // Test with no queries
  EXPECT_DOUBLE_EQ(stats.AverageCacheHitLatency(), 0.0);
  EXPECT_DOUBLE_EQ(stats.AverageCacheMissLatency(), 0.0);

  // Test with some queries
  stats.cache_hits = 10;
  stats.total_cache_hit_time_ms = 50.0;                   // 50ms total for 10 hits
  EXPECT_DOUBLE_EQ(stats.AverageCacheHitLatency(), 5.0);  // 5ms average

  stats.cache_misses = 5;
  stats.total_cache_miss_time_ms = 100.0;                   // 100ms total for 5 misses
  EXPECT_DOUBLE_EQ(stats.AverageCacheMissLatency(), 20.0);  // 20ms average
}

// Test: Statistics read during lookups never run backwards, and no lookup is lost from them
TEST_F(CacheMetricsTest, StatisticsReadDuringLookups) {
  constexpr int kLookupThreads = 4;
  constexpr int kLookupsPerThread = 2000;
  QueryCache cache(1024 * 1024, 0.0);
  const auto cached = CacheKeyGenerator::Generate("cached");
  const auto absent = CacheKeyGenerator::Generate("absent");
  CacheMetadata metadata;
  metadata.key = cached;
  metadata.table = "test_table";
  ASSERT_TRUE(cache.Insert(cached, {1, 2, 3}, metadata, 1.0));

  std::atomic<bool> done{false};
  int backward_steps = 0;
  std::thread reader([&]() {
    CacheStatisticsSnapshot last;
    while (!done) {
      const auto now = cache.GetStatistics();
      if (now.total_queries < last.total_queries || now.cache_hits < last.cache_hits ||
          now.cache_misses < last.cache_misses) {
        ++backward_steps;
      }
      last = now;
    }
  });
  std::vector<std::thread> lookups;
  for (int thread = 0; thread < kLookupThreads; ++thread) {
    lookups.emplace_back([&]() {
      for (int i = 0; i < kLookupsPerThread; ++i) {
        (void)cache.Lookup(i % 2 == 0 ? cached : absent);
      }
    });
  }
  for (auto& thread : lookups) {
    thread.join();
  }
  done = true;
  reader.join();

  EXPECT_EQ(backward_steps, 0);
  const auto stats = cache.GetStatistics();
  constexpr uint64_t kLookups = kLookupThreads * kLookupsPerThread;
  EXPECT_EQ(stats.total_queries, kLookups);
  EXPECT_EQ(stats.cache_hits, kLookups / 2);
  EXPECT_EQ(stats.cache_misses, kLookups / 2);
}

// Test: Metrics can be retrieved from QueryCache directly
TEST_F(CacheMetricsTest, QueryCacheStatistics) {
  QueryCache cache(1024 * 1024, 0.0);  // 1MB, cache everything
  auto stats = cache.GetStatistics();

  // Initial state
  EXPECT_EQ(stats.total_queries, 0);
  EXPECT_EQ(stats.cache_hits, 0);
  EXPECT_EQ(stats.cache_misses, 0);
  EXPECT_EQ(stats.current_entries, 0);
  EXPECT_EQ(stats.evictions, 0);
}

// Test: Hit rate edge cases
TEST_F(CacheMetricsTest, HitRateEdgeCases) {
  CacheStatisticsSnapshot stats;

  // No queries - hit rate should be 0
  EXPECT_DOUBLE_EQ(stats.HitRate(), 0.0);

  // All hits
  stats.total_queries = 100;
  stats.cache_hits = 100;
  stats.cache_misses = 0;
  EXPECT_DOUBLE_EQ(stats.HitRate(), 1.0);  // 100%

  // All misses
  stats.total_queries = 100;
  stats.cache_hits = 0;
  stats.cache_misses = 100;
  EXPECT_DOUBLE_EQ(stats.HitRate(), 0.0);  // 0%
}

// Test: InvalidationManager memory is reflected in statistics
TEST_F(CacheMetricsTest, InvalidationIndexMemoryInStatistics) {
  CacheManager manager(cache_config_, ngram_configs_);

  // Insert a cache entry to generate invalidation tracking data
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test_table";
  query.search_text = "golang";
  const std::string normalized = QueryNormalizer::Normalize(query);
  const CacheKey key = CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;

  std::vector<DocId> result = {1, 2, 3};
  std::vector<std::string> ngrams = {"ang", "gol", "lan", "ola"};

  InsertCacheEntry(manager, query, result, ngrams, 10.0);

  auto stats = manager.GetStatistics();
  // InvalidationManager should report non-zero memory usage after tracking an entry
  EXPECT_GT(stats.invalidation_index_memory_bytes, 0);
}

TEST_F(CacheMetricsTest, PendingInvalidationQueueMemoryIsIncludedInAccountedTotal) {
  cache_config_.invalidation.batch_size = 1000;
  cache_config_.invalidation.max_delay_ms = 60000;
  cache_config_.invalidation.max_queue_size = 1;
  CacheManager manager(cache_config_, ngram_configs_);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test_table";
  query.search_text = "golang";
  const std::string normalized = QueryNormalizer::Normalize(query);
  const CacheKey key = CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;
  ASSERT_TRUE(InsertCacheEntry(manager, query, {1, 2, 3}, {"go", "ol"}, 1.0));

  manager.Invalidate("test_table", "", "golang");
  const auto stats = manager.GetStatistics();

  EXPECT_GT(stats.invalidation_queue_memory_bytes, 0U);
  EXPECT_GE(stats.accounted_memory_bytes,
            stats.invalidation_index_memory_bytes + stats.invalidation_queue_memory_bytes);
}

}  // namespace mygramdb::cache
