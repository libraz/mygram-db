/**
 * @file cache_manager_budget_test.cpp
 * @brief Tests of the memory budget that cached results share with the invalidation index
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#if defined(__APPLE__)
#include <mach/mach.h>
#elif defined(__linux__)
#include <unistd.h>

#include <fstream>
#endif

#include "cache/cache_manager.h"
#include "cache_test_fixtures.h"
#include "config/config.h"
#include "query/query_parser.h"
#include "support/cache_insert.h"

namespace mygramdb::cache {

using mygramdb::testing::InsertCacheEntry;

namespace {

constexpr bool IsAddressSanitizerBuild() {
#if defined(__has_feature)
#if __has_feature(address_sanitizer)
  return true;
#endif
#endif
#if defined(__SANITIZE_ADDRESS__)
  return true;
#else
  return false;
#endif
}

std::optional<size_t> CurrentResidentBytes() {
#if defined(__APPLE__)
  mach_task_basic_info_data_t info{};
  mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
  if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO, reinterpret_cast<task_info_t>(&info), &count) != KERN_SUCCESS) {
    return std::nullopt;
  }
  return static_cast<size_t>(info.resident_size);
#elif defined(__linux__)
  std::ifstream statm("/proc/self/statm");
  size_t total_pages = 0;
  size_t resident_pages = 0;
  if (!(statm >> total_pages >> resident_pages)) {
    return std::nullopt;
  }
  const long page_size = ::sysconf(_SC_PAGESIZE);
  if (page_size <= 0) {
    return std::nullopt;
  }
  return resident_pages * static_cast<size_t>(page_size);
#else
  return std::nullopt;
#endif
}

std::vector<std::string> CreateBudgetTestNgrams(int entry_id) {
  std::vector<std::string> ngrams;
  ngrams.reserve(64);
  for (int n = 0; n < 64; ++n) {
    ngrams.push_back("budget_" + std::to_string(entry_id) + "_ngram_" + std::to_string(n) + std::string(64, 'x'));
  }
  return ngrams;
}

}  // namespace

TEST(CacheManagerTest, PendingBudgetRejectionDoesNotEvictResidentAndCountsOnce) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 16 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));
  const auto resident_query = CreateQuery("posts", "resident query");
  ASSERT_TRUE(InsertCacheEntry(mgr, resident_query, {1, 2}, {"res"}, 15.0, 3, 2, true));

  auto pending_query = CreateQuery("posts", "large pending query");
  std::vector<std::string> ngrams;
  ngrams.reserve(256);
  for (size_t index = 0; index < 256; ++index) {
    ngrams.push_back("pending_" + std::to_string(index) + std::string(256, 'x'));
  }
  EXPECT_FALSE(mgr.BeginInsert(pending_query, ngrams, 3, 2, true).has_value());

  const auto resident = mgr.Lookup(resident_query);
  ASSERT_TRUE(resident.has_value());
  EXPECT_EQ(resident.value(), (std::vector<DocId>{1, 2}));
  const auto stats = mgr.GetStatistics();
  EXPECT_EQ(stats.rejection_memory_budget, 1U);
  EXPECT_EQ(stats.rejection_count, 0U);
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 1U);
}

TEST(CacheManagerTest, SharedMemoryBudgetIncludesInvalidationAndContainerOverhead) {
  const auto rss_before = CurrentResidentBytes();
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 64 * 1024;
  config.min_query_cost_ms = 0.0;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  int successful_inserts = 0;
  for (int i = 0; i < 500; ++i) {
    auto query = CreateQuery("posts", "memory_budget_" + std::to_string(i));
    std::vector<std::string> ngrams;
    ngrams.reserve(64);
    for (int n = 0; n < 64; ++n) {
      ngrams.push_back("ngram_" + std::to_string(i) + "_" + std::to_string(n));
    }
    const std::vector<DocId> result = {static_cast<DocId>(i)};
    if (InsertCacheEntry(mgr, query, result, ngrams, 1.0, 3, 2, true)) {
      ++successful_inserts;
      EXPECT_EQ(mgr.Lookup(query), result) << "successful insertion was not retained at iteration " << i;
    }
    const auto stats = mgr.GetStatistics();
    EXPECT_LE(stats.accounted_memory_bytes, stats.max_memory_bytes)
        << "shared cache budget exceeded after insertion " << i;
  }
  EXPECT_GT(successful_inserts, 0);

  const auto final_stats = mgr.GetStatistics();
  EXPECT_GT(final_stats.evictions, 0U);
  EXPECT_LT(final_stats.current_entries, 500U);
  const auto rss_after = CurrentResidentBytes();
  // ASan's allocator quarantine and shadow-memory commits dominate process
  // RSS at this scale. The shared accounted budget remains asserted above;
  // compare physical RSS only in a production-style allocator build.
  if (!IsAddressSanitizerBuild() && rss_before.has_value() && rss_after.has_value()) {
    constexpr size_t kAllocatorAndMeasurementTolerance = 8 * 1024 * 1024;
    const size_t rss_growth = *rss_after > *rss_before ? *rss_after - *rss_before : 0;
    EXPECT_LE(rss_growth, config.max_memory_bytes + kAllocatorAndMeasurementTolerance)
        << "cache RSS growth exceeded the shared budget plus allocator tolerance";
  }
}

TEST(CacheManagerTest, SharedBudgetEvictionPreservesEachFittingLatestInsert) {
  config::CacheConfig reference_config;
  reference_config.enabled = true;
  reference_config.max_memory_bytes = 16 * 1024 * 1024;
  reference_config.min_query_cost_ms = 0.0;
  reference_config.eviction_batch_size = 10;

  const auto first_ngrams = CreateBudgetTestNgrams(0);
  const auto second_ngrams = CreateBudgetTestNgrams(1);
  const auto first_query = CreateQuery("posts", "small_budget_first");
  const auto second_query = CreateQuery("posts", "small_budget_second");
  const std::vector<DocId> first_result = {100, 101};
  const std::vector<DocId> second_result = {200, 201};

  CacheManager reference(reference_config, CreateTestNgramConfigs(3, 2));
  ASSERT_TRUE(InsertCacheEntry(reference, first_query, first_result, first_ngrams, 1.0, 3, 2, true));
  const auto one_entry_stats = reference.GetStatistics();
  ASSERT_TRUE(InsertCacheEntry(reference, second_query, second_result, second_ngrams, 1.0, 3, 2, true));
  const auto two_entry_stats = reference.GetStatistics();

  const size_t cache_only_two_entry_bytes = two_entry_stats.accounted_memory_bytes -
                                            two_entry_stats.invalidation_index_memory_bytes -
                                            two_entry_stats.invalidation_queue_memory_bytes;
  const size_t minimum_budget =
      std::max(static_cast<size_t>(one_entry_stats.accounted_memory_bytes), cache_only_two_entry_bytes);
  ASSERT_LT(minimum_budget, two_entry_stats.accounted_memory_bytes)
      << "the fixture must distinguish the shared two-entry footprint from cache-only memory";

  config::CacheConfig small_config = reference_config;
  small_config.max_memory_bytes = minimum_budget + (two_entry_stats.accounted_memory_bytes - minimum_budget) / 2;
  ASSERT_GT(small_config.max_memory_bytes, one_entry_stats.accounted_memory_bytes);
  ASSERT_LT(small_config.max_memory_bytes, two_entry_stats.accounted_memory_bytes);

  CacheManager mgr(small_config, CreateTestNgramConfigs(3, 2));
  for (int i = 0; i < 10; ++i) {
    const auto query = CreateQuery("posts", "small_budget_" + std::to_string(i));
    const auto result = std::vector<DocId>{static_cast<DocId>(i * 10), static_cast<DocId>(i * 10 + 1)};
    const auto ngrams = CreateBudgetTestNgrams(i);
    ASSERT_TRUE(InsertCacheEntry(mgr, query, result, ngrams, 1.0, 3, 2, true)) << "entry " << i;
    EXPECT_EQ(mgr.Lookup(query), result) << "latest fitting insertion was lost at iteration " << i;
    const auto stats = mgr.GetStatistics();
    EXPECT_LE(stats.accounted_memory_bytes, stats.max_memory_bytes);
  }
  EXPECT_GT(mgr.GetStatistics().evictions, 0U);
}

TEST(CacheManagerTest, SharedBudgetRejectionRollsBackInvalidationRegistration) {
  config::CacheConfig reference_config;
  reference_config.enabled = true;
  reference_config.max_memory_bytes = 16 * 1024 * 1024;
  reference_config.min_query_cost_ms = 0.0;

  const auto query = CreateQuery("posts", "shared_budget_too_large");
  const auto result = std::vector<DocId>{1, 2, 3};
  const auto ngrams = CreateBudgetTestNgrams(42);
  CacheManager reference(reference_config, CreateTestNgramConfigs(3, 2));
  ASSERT_TRUE(InsertCacheEntry(reference, query, result, ngrams, 1.0, 3, 2, true));
  const auto reference_stats = reference.GetStatistics();
  const size_t cache_only_bytes = reference_stats.accounted_memory_bytes -
                                  reference_stats.invalidation_index_memory_bytes -
                                  reference_stats.invalidation_queue_memory_bytes;
  ASSERT_GT(reference_stats.invalidation_index_memory_bytes, 0U);
  ASSERT_LT(cache_only_bytes, reference_stats.accounted_memory_bytes);

  config::CacheConfig constrained_config = reference_config;
  constrained_config.max_memory_bytes =
      cache_only_bytes + (reference_stats.accounted_memory_bytes - cache_only_bytes) / 2;
  ASSERT_GT(constrained_config.max_memory_bytes, cache_only_bytes);
  ASSERT_LT(constrained_config.max_memory_bytes, reference_stats.accounted_memory_bytes);

  CacheManager mgr(constrained_config, CreateTestNgramConfigs(3, 2));
  EXPECT_FALSE(InsertCacheEntry(mgr, query, result, ngrams, 1.0, 3, 2, true));
  EXPECT_FALSE(mgr.Lookup(query).has_value());
  const auto stats = mgr.GetStatistics();
  EXPECT_EQ(stats.current_entries, 0U);
  EXPECT_EQ(stats.invalidation_index_memory_bytes, 0U);
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_EQ(stats.rejection_memory_budget, 1U);
  EXPECT_EQ(stats.invalidations_deferred, 0U);
  EXPECT_EQ(stats.stale_entry_removals, 0U);
  EXPECT_LE(stats.accounted_memory_bytes, stats.max_memory_bytes);
}

TEST(CacheManagerTest, PendingBudgetRollbackDoesNotCountAsDeferredInvalidation) {
  config::CacheConfig reference_config;
  reference_config.enabled = true;
  reference_config.max_memory_bytes = 32 * 1024 * 1024;
  reference_config.min_query_cost_ms = 0.0;
  reference_config.compression_enabled = false;

  const auto query = CreateQuery("posts", "pending_budget_rollback");
  const auto ngrams = CreateBudgetTestNgrams(73);
  std::vector<DocId> result;
  result.reserve(1024);
  for (DocId id = 1; id <= 1024; ++id) {
    result.push_back(id);
  }

  CacheManager reference(reference_config, CreateTestNgramConfigs(3, 2));
  auto reference_pending = reference.BeginInsert(query, ngrams, 3, 2, true);
  ASSERT_TRUE(reference_pending.has_value());
  const auto pending_stats = reference.GetStatistics();
  const size_t pending_accounted_bytes = pending_stats.accounted_memory_bytes;
  reference_pending.reset();

  ASSERT_TRUE(InsertCacheEntry(reference, query, result, ngrams, 1.0, 3, 2, true));
  const auto resident_stats = reference.GetStatistics();
  const size_t cache_only_bytes = resident_stats.accounted_memory_bytes -
                                  resident_stats.invalidation_index_memory_bytes -
                                  resident_stats.invalidation_queue_memory_bytes;
  const size_t minimum_admission_ceiling = std::max(pending_accounted_bytes, cache_only_bytes) + 16;
  ASSERT_LT(minimum_admission_ceiling, resident_stats.accounted_memory_bytes);

  config::CacheConfig constrained_config = reference_config;
  constrained_config.max_memory_bytes = minimum_admission_ceiling;
  CacheManager mgr(constrained_config, CreateTestNgramConfigs(3, 2));
  // An empty queue's bucket array is not zero bytes on every standard library.
  const size_t idle_queue_bytes = mgr.GetStatistics().invalidation_queue_memory_bytes;
  auto pending = mgr.BeginInsert(query, ngrams, 3, 2, true);
  ASSERT_TRUE(pending.has_value());
  EXPECT_FALSE(mgr.InsertIfPending(std::move(*pending), query, result, 1.0));

  const auto stats = mgr.GetStatistics();
  EXPECT_EQ(stats.current_entries, 0U);
  EXPECT_EQ(stats.invalidation_index_memory_bytes, 0U);
  EXPECT_EQ(stats.invalidation_queue_memory_bytes, idle_queue_bytes);
  EXPECT_EQ(stats.invalidations_deferred, 0U);
  EXPECT_EQ(stats.stale_entry_removals, 0U);
  EXPECT_EQ(stats.rejection_memory_budget, 1U);
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_FALSE(mgr.Lookup(query).has_value());
  EXPECT_LE(stats.accounted_memory_bytes, stats.max_memory_bytes);
}

/**
 * @brief Memory-pressure eviction removes a whole batch in one pass, not
 * one entry at a time.
 *
 * CacheManager::Insert's budget loop calls QueryCache::EvictBatch, which
 * removes at least cache.eviction_batch_size entries (or empties the cache)
 * before returning -- so the very first insert that triggers eviction must
 * already show at least that many evictions, not just one.
 */
TEST(CacheManagerTest, MemoryPressureEvictsAtLeastEvictionBatchSizeEntriesPerPass) {
  config::CacheConfig config;
  config.enabled = true;
  config.eviction_batch_size = 5;
  config.min_query_cost_ms = 0.0;
  config.max_memory_bytes = 8 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const std::vector<std::string> small_ngrams = {"ab", "bc", "cd"};

  auto stats = mgr.GetStatistics();
  int i = 0;
  while (stats.evictions == 0 && i < 10000) {
    auto query = CreateQuery("posts", "batch_evict_" + std::to_string(i));
    InsertCacheEntry(mgr, query, {static_cast<DocId>(i)}, small_ngrams, 1.0, 3, 2, true);
    stats = mgr.GetStatistics();
    ++i;
  }
  ASSERT_GT(stats.evictions, 0U) << "expected eviction to start within the fill loop";

  // The pass that first triggered eviction must have removed at least
  // eviction_batch_size entries in that single Insert call, not one.
  EXPECT_GE(stats.evictions, static_cast<uint64_t>(config.eviction_batch_size));
}

}  // namespace mygramdb::cache
