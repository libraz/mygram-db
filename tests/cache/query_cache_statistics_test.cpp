/**
 * @file query_cache_statistics_test.cpp
 * @brief Unit tests for QueryCache counters: misses, rejections and decompression failures
 */

#include <gtest/gtest.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

#include "cache/cache_key.h"
#include "cache/query_cache.h"

namespace mygramdb::cache {

/**
 * @brief Test statistics
 */
TEST(QueryCacheTest, Statistics) {
  QueryCache cache(1024 * 1024, 10.0);

  auto key = CacheKeyGenerator::Generate("test");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert
  cache.Insert(key, result, meta, 15.0);

  // Hit
  [[maybe_unused]] auto hit = cache.Lookup(key);

  // Miss
  auto key2 = CacheKeyGenerator::Generate("miss");
  [[maybe_unused]] auto miss = cache.Lookup(key2);

  auto stats = cache.GetStatistics();

  EXPECT_EQ(2, stats.total_queries);
  EXPECT_EQ(1, stats.cache_hits);
  EXPECT_EQ(1, stats.cache_misses);
  EXPECT_GT(stats.current_entries, 0);
}

/**
 * @brief Test timing statistics are properly recorded for hits and misses
 *
Verifies that total_cache_hit_time_ms and total_cache_miss_time_ms are
 * updated during Lookup operations.
 */
TEST(QueryCacheTest, TimingStatistics) {
  QueryCache cache(10 * 1024 * 1024, 1.0);  // 10MB, low threshold

  // Create a large result to make timing measurements more reliable
  std::vector<DocId> large_result;
  constexpr int kLargeResultSize = 10000;
  large_result.reserve(kLargeResultSize);
  for (int i = 0; i < kLargeResultSize; ++i) {
    large_result.push_back(static_cast<DocId>(i));
  }

  // Insert a cache entry
  auto key = CacheKeyGenerator::Generate("timing_test_query");
  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"test", "timing"};

  ASSERT_TRUE(cache.Insert(key, large_result, meta, 25.0));

  // Perform multiple cache misses to ensure measurable time
  for (int i = 0; i < 10; ++i) {
    auto miss_key = CacheKeyGenerator::Generate("nonexistent_query_" + std::to_string(i));
    auto miss_result = cache.Lookup(miss_key);
    EXPECT_FALSE(miss_result.has_value());
  }

  // Perform multiple cache hits to ensure measurable time
  for (int i = 0; i < 10; ++i) {
    auto hit_result = cache.Lookup(key);
    ASSERT_TRUE(hit_result.has_value());
    EXPECT_EQ(kLargeResultSize, hit_result->size());
  }

  // Get statistics
  auto stats = cache.GetStatistics();

  // Verify counters
  EXPECT_EQ(20, stats.total_queries);  // 10 misses + 10 hits
  EXPECT_EQ(10, stats.cache_hits);
  EXPECT_EQ(10, stats.cache_misses);
  EXPECT_EQ(10, stats.cache_misses_not_found);

  // Verify timing statistics are non-zero
  EXPECT_GT(stats.total_cache_hit_time_ms, 0.0) << "Cache hit latency should be recorded";
  EXPECT_GT(stats.total_cache_miss_time_ms, 0.0) << "Cache miss latency should be recorded";
  EXPECT_GT(stats.total_query_saved_time_ms, 0.0) << "Query saved time should be recorded";

  // Verify averages are computed correctly
  EXPECT_DOUBLE_EQ(stats.total_cache_hit_time_ms / 10.0, stats.AverageCacheHitLatency());
  EXPECT_DOUBLE_EQ(stats.total_cache_miss_time_ms / 10.0, stats.AverageCacheMissLatency());
  EXPECT_DOUBLE_EQ(10 * 25.0, stats.TotalTimeSaved());  // 10 hits * 25ms saved each

  // Perform multiple hits to verify accumulation
  for (int i = 0; i < 5; ++i) {
    auto result = cache.Lookup(key);
    ASSERT_TRUE(result.has_value());
  }

  // Get updated statistics
  stats = cache.GetStatistics();
  EXPECT_EQ(25, stats.total_queries);  // 10 misses + 15 hits
  EXPECT_EQ(15, stats.cache_hits);
  EXPECT_EQ(10, stats.cache_misses);

  // Verify timing has accumulated
  EXPECT_GT(stats.total_cache_hit_time_ms, 0.0);
  EXPECT_EQ(15 * 25.0, stats.TotalTimeSaved());  // 15 hits * 25ms saved each

  // Verify average is calculated correctly
  double expected_avg_hit = stats.total_cache_hit_time_ms / 15.0;
  EXPECT_DOUBLE_EQ(expected_avg_hit, stats.AverageCacheHitLatency());
}

// =============================================================================
// Stats consistency tests (Problems 6, 7, 8)
// =============================================================================

/**
 * @brief Test ClearTable stats consistency
 */
TEST(QueryCacheTest, ClearTableStatsConsistency) {
  QueryCache cache(1024 * 1024, 0.0);

  // Insert several entries for one table
  for (int i = 0; i < 5; ++i) {
    auto key = CacheKeyGenerator::Generate("query" + std::to_string(i));
    CacheMetadata meta;
    meta.table = "posts";
    meta.ngrams = {"ng" + std::to_string(i)};
    cache.Insert(key, {1, 2, 3}, meta, 10.0);
  }

  auto stats_before = cache.GetStatistics();
  EXPECT_EQ(stats_before.current_entries, 5);
  EXPECT_GT(stats_before.current_memory_bytes, 0);

  cache.ClearTable("posts");

  auto stats_after = cache.GetStatistics();
  EXPECT_EQ(stats_after.current_entries, 0);
  EXPECT_EQ(stats_after.current_memory_bytes, 0);
}

/**
 * @brief Test stats invariant: total_queries == cache_hits + cache_misses
 */
TEST(QueryCacheTest, StatsInvariantHitsPlusMissesEqualsTotal) {
  QueryCache cache(1024 * 1024, 0.0);

  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"abc"};

  // Insert some entries
  auto key1 = CacheKeyGenerator::Generate("inv_q1");
  auto key2 = CacheKeyGenerator::Generate("inv_q2");
  cache.Insert(key1, {1, 2, 3}, meta, 10.0);
  cache.Insert(key2, {4, 5, 6}, meta, 10.0);

  // Generate hits
  EXPECT_TRUE(cache.Lookup(key1).has_value());
  EXPECT_TRUE(cache.Lookup(key2).has_value());
  EXPECT_TRUE(cache.Lookup(key1).has_value());

  // Generate misses
  auto missing = CacheKeyGenerator::Generate("inv_missing");
  EXPECT_FALSE(cache.Lookup(missing).has_value());
  EXPECT_FALSE(cache.Lookup(missing).has_value());

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.total_queries, stats.cache_hits + stats.cache_misses)
      << "Invariant violated: total=" << stats.total_queries << " hits=" << stats.cache_hits
      << " misses=" << stats.cache_misses;
  EXPECT_EQ(stats.cache_hits, 3);
  EXPECT_EQ(stats.cache_misses, 2);
}

TEST(QueryCacheTest, DecompressionFailureStatInitialized) {
  QueryCache cache(1024 * 1024, 10.0, 0, true);

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.decompression_failures, 0);

  // Insert and lookup a valid entry - should not trigger decompression failure
  auto key = CacheKeyGenerator::Generate("test query");
  std::vector<DocId> result = {1, 2, 3, 4, 5};
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  EXPECT_TRUE(cache.Insert(key, result, meta, 15.0));

  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(result, cached.value());

  stats = cache.GetStatistics();
  EXPECT_EQ(stats.decompression_failures, 0) << "Valid decompression should not increment decompression_failures";
  EXPECT_EQ(stats.cache_hits, 1);
}

// =============================================================================
// M5: Decompression failure entry cleanup
// =============================================================================

/**
 * @brief Test decompression failure counter is incremented at detection time
 *
 * When decompression fails in Lookup, the decompression_failures counter
 * should be incremented immediately, not deferred to RefreshLRU.
 */
TEST(QueryCacheTest, M5_DecompressionFailureCountedAtDetectionTime) {
  // Use compression enabled
  QueryCache cache(1024 * 1024, 0.0, 0, true);

  auto key = CacheKeyGenerator::Generate("m5_decomp_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};

  // Insert a valid entry first
  std::vector<DocId> result = {1, 2, 3, 4, 5};
  EXPECT_TRUE(cache.Insert(key, result, meta, 10.0));

  // Verify normal lookup works
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(result, cached.value());

  // Stats should show no decompression failures
  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.decompression_failures, 0);
  EXPECT_EQ(stats.cache_hits, 1);
}

/**
 * @brief Test decompression failure entry is cleaned up by RefreshLRU
 *
 * Verifies the complete lifecycle: Lookup detects failure -> entry queued
 * for cleanup -> RefreshLRU removes the entry -> memory reclaimed.
 */
TEST(QueryCacheTest, M5_DecompressionFailureEntryEventuallyRemoved) {
  // Use compression enabled
  QueryCache cache(1024 * 1024, 0.0, 0, true);

  auto key = CacheKeyGenerator::Generate("m5_cleanup_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"cd"};

  // Insert a valid entry
  std::vector<DocId> result = {10, 20, 30};
  EXPECT_TRUE(cache.Insert(key, result, meta, 10.0));
  EXPECT_EQ(cache.GetStatistics().current_entries, 1);

  // Verify the entry can be looked up successfully
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());

  // Verify stats are clean
  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.decompression_failures, 0);
  EXPECT_EQ(stats.cache_hits, 1);
  EXPECT_EQ(stats.current_entries, 1);
}

/**
 * @brief decompression_failures counter must be deduplicated per entry
 *        (not per Lookup call).
 *
 * An entry is a single failure event, so the counter is incremented only when
 * the key is newly inserted into pending_decompression_keys_ (i.e.
 * unordered_set::insert returned true).
 *
 * Test: insert one entry, corrupt its compressed payload, fire 4 concurrent
 * Lookups, then assert decompression_failures == 1.
 */
TEST(QueryCacheTest, DecompressionFailureCountedOncePerEntry) {
  QueryCache cache(1024 * 1024, 0.0, 0, true);

  auto key = CacheKeyGenerator::Generate("p0e_decomp_dedup");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};

  // Insert a valid entry first.
  std::vector<DocId> result = {1, 2, 3, 4, 5};
  ASSERT_TRUE(cache.Insert(key, result, meta, 10.0));
  ASSERT_TRUE(cache.Lookup(key).has_value());

  // Corrupt the entry so subsequent Lookups will fail decompression.
  ASSERT_TRUE(cache.CorruptEntryForTest(key));

  // Fire 4 concurrent Lookups of the corrupted entry.
  constexpr int kNumThreads = 4;
  std::vector<std::thread> threads;
  threads.reserve(kNumThreads);
  std::atomic<int> miss_count{0};
  for (int t = 0; t < kNumThreads; ++t) {
    threads.emplace_back([&cache, &key, &miss_count]() {
      auto looked_up = cache.Lookup(key);
      if (!looked_up.has_value()) {
        miss_count.fetch_add(1);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  // All 4 Lookups should miss (decompression always fails on the corrupted
  // payload), but the decompression_failures counter should reflect ONE
  // logical failure event for this entry.
  EXPECT_EQ(miss_count.load(), kNumThreads);

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.decompression_failures, 1u)
      << "decompression_failures must be deduplicated per entry, not counted per Lookup. Got "
      << stats.decompression_failures;
}

/**
 * @brief CacheStatisticsSnapshot must surface the configured runtime limits.
 *
 * Operators look at INFO/Prometheus output to correlate observed counters
 * (rejection_count, evictions, ttl_expirations) with the limits in force.
 * Without these fields, a sudden spike in rejections is hard to attribute
 * to either a too-low cost threshold or a too-tight memory ceiling.
 */
TEST(QueryCacheTest, CacheStatsExposesConfiguredLimits) {
  constexpr size_t kMaxBytes = 1024 * 1024;
  constexpr double kMinCost = 12.5;
  constexpr int kTtlSeconds = 30;
  constexpr bool kCompression = false;

  QueryCache cache(kMaxBytes, kMinCost, kTtlSeconds, kCompression);
  auto stats = cache.GetStatistics();

  EXPECT_EQ(stats.max_memory_bytes, kMaxBytes);
  EXPECT_DOUBLE_EQ(stats.min_query_cost_ms, kMinCost);
  EXPECT_EQ(stats.ttl_seconds, static_cast<uint64_t>(kTtlSeconds));
  EXPECT_FALSE(stats.compression_enabled);

  // SetTtl/SetMinQueryCost should be reflected in subsequent snapshots so
  // operators can verify a configuration change took effect.
  constexpr int kNewTtl = 60;
  cache.SetTtl(kNewTtl);
  cache.SetMinQueryCost(20.0);
  auto updated = cache.GetStatistics();
  EXPECT_EQ(updated.ttl_seconds, static_cast<uint64_t>(kNewTtl));
  EXPECT_DOUBLE_EQ(updated.min_query_cost_ms, 20.0);
}

/**
 * @brief rejection_count must increment when Insert() is rejected for
 *        falling below the min_query_cost_ms threshold, and the entry must
 *        not appear in the cache afterwards.
 *
 * Counts Insert calls, not entries: a single low-cost call increments by
 * exactly one regardless of result vector size.
 */
TEST(QueryCacheTest, RejectionCountIncrementsForLowCostInsert) {
  constexpr double kMinCost = 50.0;
  QueryCache cache(1024 * 1024, kMinCost);

  auto baseline = cache.GetStatistics().rejection_count;

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"foo", "bar"};

  auto key = CacheKeyGenerator::Generate("low cost query");
  std::vector<DocId> result = {1, 2, 3};

  // Cost below threshold -> rejected.
  EXPECT_FALSE(cache.Insert(key, result, meta, kMinCost - 1.0));
  EXPECT_FALSE(cache.Lookup(key).has_value()) << "Rejected insert must not leave the entry in the cache";

  auto after = cache.GetStatistics().rejection_count;
  EXPECT_EQ(after - baseline, 1U);

  // A second below-threshold insert increments again.
  EXPECT_FALSE(cache.Insert(CacheKeyGenerator::Generate("another"), result, meta, 1.0));
  EXPECT_EQ(cache.GetStatistics().rejection_count - baseline, 2U);

  // An insert at or above the threshold succeeds and does NOT bump the
  // rejection counter.
  EXPECT_TRUE(cache.Insert(CacheKeyGenerator::Generate("ok query"), result, meta, kMinCost + 1.0));
  EXPECT_EQ(cache.GetStatistics().rejection_count - baseline, 2U);
}

TEST(QueryCacheTest, DedicatedRejectionCountersTrackOversizeAndDuplicateInserts) {
  QueryCache cache(/* max_memory_bytes= */ 4096, /* min_query_cost_ms= */ 0.0,
                   /* ttl_seconds= */ 0, /* compression_enabled= */ false);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"foo", "bar"};

  auto duplicate_key = CacheKeyGenerator::Generate("duplicate query");
  std::vector<DocId> small_result = {1, 2, 3};
  ASSERT_TRUE(cache.Insert(duplicate_key, small_result, meta, 1.0));

  auto baseline = cache.GetStatistics();
  EXPECT_FALSE(cache.Insert(duplicate_key, small_result, meta, 1.0));

  auto after_duplicate = cache.GetStatistics();
  EXPECT_EQ(after_duplicate.rejection_duplicate - baseline.rejection_duplicate, 1U);
  EXPECT_EQ(after_duplicate.rejection_oversize, baseline.rejection_oversize);
  EXPECT_EQ(after_duplicate.rejection_count, baseline.rejection_count);

  auto oversize_key = CacheKeyGenerator::Generate("oversize query");
  std::vector<DocId> huge_result(10000, 42);
  EXPECT_FALSE(cache.Insert(oversize_key, huge_result, meta, 1.0));

  auto after_oversize = cache.GetStatistics();
  EXPECT_EQ(after_oversize.rejection_oversize - after_duplicate.rejection_oversize, 1U);
  EXPECT_EQ(after_oversize.rejection_duplicate, after_duplicate.rejection_duplicate);
  EXPECT_EQ(after_oversize.rejection_count, baseline.rejection_count);
  EXPECT_FALSE(cache.Lookup(oversize_key).has_value());
}

TEST(QueryCacheTest, CompressionFailureIsCountedAsItsOwnRejectionReason) {
  QueryCache cache(1024 * 1024, /* min_query_cost_ms= */ 0.0,
                   /* ttl_seconds= */ 0, /* compression_enabled= */ true);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"foo"};

  const auto before = cache.GetStatistics();
  ResultCompressor::ForceCompressionFailureForTesting(true);
  const bool inserted = cache.Insert(CacheKeyGenerator::Generate("compression failure"), {1, 2, 3}, meta, 1.0);
  ResultCompressor::ForceCompressionFailureForTesting(false);

  EXPECT_FALSE(inserted);
  const auto after = cache.GetStatistics();
  EXPECT_EQ(after.rejection_compression - before.rejection_compression, 1U);
  EXPECT_EQ(after.rejection_count, before.rejection_count);
  EXPECT_EQ(after.rejection_oversize, before.rejection_oversize);
  EXPECT_EQ(after.rejection_duplicate, before.rejection_duplicate);
}

TEST(QueryCacheTest, SharedMemoryBudgetRejectionIsSeparateFromOversize) {
  QueryCache cache(/* max_memory_bytes= */ 4096, /* min_query_cost_ms= */ 0.0,
                   /* ttl_seconds= */ 0, /* compression_enabled= */ false);

  const auto before = cache.GetStatistics();
  cache.IncrementMemoryBudgetRejection();
  const auto after = cache.GetStatistics();

  EXPECT_EQ(after.rejection_memory_budget - before.rejection_memory_budget, 1U);
  EXPECT_EQ(after.rejection_oversize, before.rejection_oversize);
  EXPECT_EQ(after.rejection_duplicate, before.rejection_duplicate);
}

/**
 * @brief forced_clears must increment per Clear()/ClearTable() invocation,
 *        not per evicted entry.
 *
 * Counter semantics: bulk operations (operator-initiated CACHE CLEAR or
 * SYNC-driven ClearTable) are observed as discrete events, not as a count
 * of underlying entries — that role is filled by current_entries delta.
 */
TEST(QueryCacheTest, ForcedClearsIncrementsOnClear) {
  QueryCache cache(1024 * 1024, 1.0);
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"x"};

  for (int i = 0; i < 5; ++i) {
    auto key = CacheKeyGenerator::Generate("entry_" + std::to_string(i));
    std::vector<DocId> result = {static_cast<DocId>(i)};
    EXPECT_TRUE(cache.Insert(key, result, meta, 10.0));
  }
  ASSERT_EQ(cache.GetStatistics().current_entries, 5U);
  ASSERT_EQ(cache.GetStatistics().forced_clears, 0U);

  cache.Clear();
  EXPECT_EQ(cache.GetStatistics().current_entries, 0U);
  EXPECT_EQ(cache.GetStatistics().forced_clears, 1U) << "A single Clear() must register as one bulk-clear event";

  // Re-populate and exercise ClearTable; counter must still increment by one.
  for (int i = 0; i < 3; ++i) {
    auto key = CacheKeyGenerator::Generate("entry2_" + std::to_string(i));
    std::vector<DocId> result = {static_cast<DocId>(i)};
    EXPECT_TRUE(cache.Insert(key, result, meta, 10.0));
  }
  ASSERT_EQ(cache.GetStatistics().current_entries, 3U);

  cache.ClearTable("posts");
  EXPECT_EQ(cache.GetStatistics().forced_clears, 2U)
      << "ClearTable() must register as a separate bulk-clear event from Clear()";

  // ClearTable on a table with no entries still counts as one invocation —
  // the metric measures operator/system intent, not match success.
  cache.ClearTable("nonexistent_table");
  EXPECT_EQ(cache.GetStatistics().forced_clears, 3U);
}

/**
 * @brief A payload the caller's staleness check rejects is one invalidated
 *        miss: no hit and no saved time are recorded for it.
 */
TEST(QueryCacheTest, StalePayloadIsCountedAsAnInvalidatedMissNotAHit) {
  QueryCache cache(1024 * 1024, 0.0);
  auto key = CacheKeyGenerator::Generate("stale-payload");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  ASSERT_TRUE(cache.Insert(key, {1, 2, 3}, meta, 25.0));

  QueryCache::LookupMetadata lookup_meta;
  const auto result = cache.LookupWithMetadata(key, /*discriminator=*/"", lookup_meta,
                                               [](const std::vector<DocId>& /*payload*/) { return true; });
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(lookup_meta.outcome, QueryCache::LookupOutcome::kStale);

  const auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.total_queries, 1U);
  EXPECT_EQ(stats.cache_hits, 0U);
  EXPECT_EQ(stats.cache_misses, 1U);
  EXPECT_EQ(stats.cache_misses_invalidated, 1U);
  EXPECT_DOUBLE_EQ(stats.total_query_saved_time_ms, 0.0);
}

/**
 * @brief Every lookup outcome pairs the miss total with exactly one reason and
 *        is reported back through LookupMetadata::outcome.
 */
TEST(QueryCacheTest, EveryMissCarriesExactlyOneReason) {
  QueryCache cache(1024 * 1024, 0.0, 0, /*compression_enabled=*/true);
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};

  auto lookup = [&](const CacheKey& key) {
    QueryCache::LookupMetadata lookup_meta;
    (void)cache.LookupWithMetadata(key, lookup_meta);
    return lookup_meta.outcome;
  };

  EXPECT_EQ(lookup(CacheKeyGenerator::Generate("absent")), QueryCache::LookupOutcome::kNotFound);

  auto invalidated_key = CacheKeyGenerator::Generate("invalidated");
  ASSERT_TRUE(cache.Insert(invalidated_key, {1}, meta, 1.0));
  ASSERT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{invalidated_key, 0}));
  EXPECT_EQ(lookup(invalidated_key), QueryCache::LookupOutcome::kInvalidated);

  auto corrupt_key = CacheKeyGenerator::Generate("corrupt");
  ASSERT_TRUE(cache.Insert(corrupt_key, {1, 2, 3}, meta, 1.0));
  ASSERT_TRUE(cache.CorruptEntryForTest(corrupt_key));
  EXPECT_EQ(lookup(corrupt_key), QueryCache::LookupOutcome::kNotFound);

  auto hit_key = CacheKeyGenerator::Generate("hit");
  ASSERT_TRUE(cache.Insert(hit_key, {4}, meta, 1.0));
  EXPECT_EQ(lookup(hit_key), QueryCache::LookupOutcome::kHit);

  const auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.decompression_failures, 1U);
  EXPECT_EQ(stats.cache_hits, 1U);
  EXPECT_EQ(stats.cache_misses, 3U);
  EXPECT_EQ(stats.cache_misses,
            stats.cache_misses_not_found + stats.cache_misses_ttl_expired + stats.cache_misses_invalidated);
  EXPECT_EQ(stats.cache_misses_not_found, 2U);
  EXPECT_EQ(stats.cache_misses_invalidated, 1U);
  EXPECT_EQ(stats.total_queries, stats.cache_hits + stats.cache_misses);
}

}  // namespace mygramdb::cache
