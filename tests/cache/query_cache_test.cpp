/**
 * @file query_cache_test.cpp
 * @brief Unit tests for QueryCache - LRU eviction and thread safety
 */

#include "cache/query_cache.h"

#include <gtest/gtest.h>

#include <thread>
#include <vector>

#include "cache/cache_key.h"
#include "query/query_parser.h"
#include "support/cache_eviction.h"

namespace mygramdb::cache {

/**
 * @brief Test basic insert and lookup
 */
TEST(QueryCacheTest, BasicInsertLookup) {
  QueryCache cache(1024 * 1024, 10.0);  // 1MB

  auto key = CacheKeyGenerator::Generate("test query");
  std::vector<DocId> result = {1, 2, 3, 4, 5};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert (cost must be >= min_query_cost_ms which is 10.0)
  EXPECT_TRUE(cache.Insert(key, result, meta, 15.0));

  // Lookup
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(result, cached.value());
}

/**
 * @brief An empty result with compression off must not memcpy null pointers.
 *
 * An empty std::vector's data() is permitted to be null, and Insert/Lookup's
 * uncompressed path used to memcpy with that null pointer even though the
 * length is zero, which UBSan flags regardless of the zero length.
 */
TEST(QueryCacheTest, EmptyResultRoundTripsWithoutCompression) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0, /*compression_enabled=*/false);

  auto key = CacheKeyGenerator::Generate("empty result query");
  std::vector<DocId> result;

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  ASSERT_TRUE(cache.Insert(key, result, meta, 15.0));

  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_TRUE(cached->empty());
}

TEST(QueryCacheTest, BackgroundWorkerCanBeStartedAfterCallbacksAreInstalled) {
  QueryCache cache(1024 * 1024, 0.0, 0, true, 1, false);
  EXPECT_FALSE(cache.IsBackgroundWorkerRunning());

  std::atomic<size_t> callback_count{0};
  cache.SetEvictionCallback(
      mygramdb::testing::ForEachEvicted([&callback_count](const CacheEntryIdentity&) { callback_count.fetch_add(1); }));
  auto start_result = cache.StartBackgroundWorker();

  ASSERT_TRUE(start_result) << start_result.error().to_string();
  EXPECT_TRUE(cache.IsBackgroundWorkerRunning());
  EXPECT_EQ(callback_count.load(), 0U);
}

TEST(QueryCacheTest, BackgroundWorkerStartFailureReportsTheCacheWorkerCode) {
  QueryCache cache(1024 * 1024, 0.0, 0, true, 1, false);
  ASSERT_TRUE(cache.StartBackgroundWorker());

  // A caller that cannot get the maintenance worker must be able to branch on
  // the cache worker code rather than on whatever the shared worker reports.
  auto second_start = cache.StartBackgroundWorker();
  ASSERT_FALSE(second_start);
  EXPECT_EQ(second_start.error().code(), mygram::utils::ErrorCode::kCacheWorkerStartFailed);
}

TEST(QueryCacheTest, DigestCollisionDoesNotReturnAnotherQueryResult) {
  QueryCache cache(1024 * 1024, 0.0, 0, false);
  const CacheKey colliding_digest(0x1234, 0x5678);
  CacheMetadata metadata;
  metadata.key = colliding_digest;
  metadata.cache_discriminator = "SEARCH app.articles alpha";

  ASSERT_TRUE(cache.Insert(colliding_digest, {7, 11}, metadata, 1.0));
  EXPECT_EQ(cache.Lookup(colliding_digest, metadata.cache_discriminator), (std::optional<std::vector<DocId>>{{7, 11}}));
  EXPECT_FALSE(cache.Lookup(colliding_digest, "SEARCH app.articles beta").has_value());
}

TEST(QueryCacheTest, RefreshPurgesInvalidatedEntrySoSameKeyCanBeRecached) {
  QueryCache cache(1024 * 1024, 0.0);
  const auto key = CacheKeyGenerator::Generate("invalidated-recache");
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"inv"};
  ASSERT_TRUE(cache.Insert(key, {1, 2, 3}, metadata, 1.0));
  ASSERT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{key, 0}));
  EXPECT_FALSE(cache.Lookup(key).has_value());

  for (int attempt = 0; attempt < 20 && cache.GetStatistics().current_entries != 0; ++attempt) {
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
  }

  EXPECT_EQ(cache.GetStatistics().current_entries, 0U);
  EXPECT_TRUE(cache.Insert(key, {4, 5}, metadata, 1.0));
  auto recached = cache.Lookup(key);
  ASSERT_TRUE(recached.has_value());
  EXPECT_EQ(*recached, (std::vector<DocId>{4, 5}));
}

/**
 * @brief Test lookup miss
 */
TEST(QueryCacheTest, LookupMiss) {
  QueryCache cache(1024 * 1024, 10.0);

  auto key = CacheKeyGenerator::Generate("nonexistent");
  auto cached = cache.Lookup(key);

  EXPECT_FALSE(cached.has_value());
}

/**
 * @brief Test invalidation flag
 */
TEST(QueryCacheTest, Invalidation) {
  QueryCache cache(1024 * 1024, 10.0);

  auto key = CacheKeyGenerator::Generate("test");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  cache.Insert(key, result, meta, 15.0);

  // Mark as invalidated
  EXPECT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{key, 0}));

  // Lookup should return nullopt for invalidated entry
  auto cached = cache.Lookup(key);
  EXPECT_FALSE(cached.has_value());
}

/**
 * @brief Test erase
 */
TEST(QueryCacheTest, Erase) {
  QueryCache cache(1024 * 1024, 10.0);

  auto key = CacheKeyGenerator::Generate("test");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  cache.Insert(key, result, meta, 15.0);

  // Erase
  EXPECT_TRUE(cache.Erase(CacheEntryIdentity{key, 0}));

  // Should not be found
  EXPECT_FALSE(cache.Lookup(key).has_value());

  // Erase non-existent key
  EXPECT_FALSE(cache.Erase(CacheEntryIdentity{key, 0}));
}

/**
 * @brief Test clear
 */
TEST(QueryCacheTest, Clear) {
  QueryCache cache(1024 * 1024, 10.0);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");

  std::vector<DocId> result = {1, 2, 3};

  cache.Insert(key1, result, meta, 15.0);
  cache.Insert(key2, result, meta, 15.0);

  // Clear all
  cache.Clear();

  // Both should be gone
  EXPECT_FALSE(cache.Lookup(key1).has_value());
  EXPECT_FALSE(cache.Lookup(key2).has_value());
}

/**
 * @brief Test concurrent access - multiple threads reading and writing
 */
TEST(QueryCacheTest, ConcurrentAccess) {
  QueryCache cache(10 * 1024 * 1024, 10.0);  // 10MB

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  const int num_threads = 10;
  const int operations_per_thread = 100;

  std::vector<std::thread> threads;

  // Launch multiple threads
  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&cache, &meta, t]() {
      for (int i = 0; i < operations_per_thread; ++i) {
        std::string query = "query_" + std::to_string(t) + "_" + std::to_string(i);
        auto key = CacheKeyGenerator::Generate(query);
        std::vector<DocId> result = {static_cast<DocId>(i)};

        // Insert
        cache.Insert(key, result, meta, 15.0);

        // Lookup
        [[maybe_unused]] auto cached = cache.Lookup(key);

        // Sometimes invalidate
        if (i % 10 == 0) {
          cache.MarkInvalidated(CacheEntryIdentity{key, 0});
        }
      }
    });
  }

  // Wait for all threads
  for (auto& thread : threads) {
    thread.join();
  }

  // Cache should still be functional
  auto stats = cache.GetStatistics();
  EXPECT_GT(stats.total_queries, 0);
  EXPECT_GT(stats.cache_hits, 0);
}

/**
 * @brief Test memory limit enforcement
 */
TEST(QueryCacheTest, MemoryLimit) {
  // Small cache (2KB) - enough for a couple large entries
  QueryCache cache(2000, 10.0);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  std::vector<DocId> large_result;
  for (int i = 0; i < 100; ++i) {
    large_result.push_back(static_cast<DocId>(i));
  }

  // Try to insert multiple large entries (should trigger evictions)
  for (int i = 0; i < 10; ++i) {
    auto key = CacheKeyGenerator::Generate("query" + std::to_string(i));
    cache.Insert(key, large_result, meta, 15.0);
  }

  auto stats = cache.GetStatistics();

  // Should have evicted some entries to stay within memory limit
  EXPECT_LT(stats.current_memory_bytes, 2500);  // Allow small overhead

  // Should have some evictions
  EXPECT_GT(stats.evictions, 0);
}

/**
 * @brief Test invalidated entry doesn't count toward hits
 */
TEST(QueryCacheTest, InvalidatedNoHit) {
  QueryCache cache(1024 * 1024, 10.0);

  auto key = CacheKeyGenerator::Generate("test");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  cache.Insert(key, result, meta, 15.0);
  cache.MarkInvalidated(CacheEntryIdentity{key, 0});

  // Lookup invalidated entry
  [[maybe_unused]] auto lookup_result = cache.Lookup(key);

  auto stats = cache.GetStatistics();

  // Should count as miss, not hit
  EXPECT_EQ(1, stats.total_queries);
  EXPECT_EQ(0, stats.cache_hits);
  EXPECT_EQ(1, stats.cache_misses);
  EXPECT_EQ(1, stats.cache_misses_invalidated);
}

/**
 * @brief Test concurrent lookup and erase to detect use-after-free
 *
 * This test attempts to trigger a use-after-free if
 * QueryCache::Lookup released the lock before accessing entry.query_cost_ms.
 * Multiple threads perform lookups while other threads aggressively erase entries.
 */
TEST(QueryCacheTest, ConcurrentLookupAndErase) {
  QueryCache cache(10 * 1024 * 1024, 1.0);  // 10MB, low threshold

  // Insert multiple entries
  constexpr int kNumEntries = 100;
  std::vector<CacheKey> keys;
  keys.reserve(kNumEntries);

  for (int i = 0; i < kNumEntries; ++i) {
    auto key = CacheKeyGenerator::Generate("query_" + std::to_string(i));
    keys.push_back(key);

    std::vector<DocId> result;
    for (int j = 0; j < 100; ++j) {
      result.push_back(static_cast<DocId>(i * 100 + j));
    }

    CacheMetadata meta;
    meta.table = "test";
    meta.ngrams = {"test"};

    cache.Insert(key, result, meta, 10.0);
  }

  std::atomic<bool> stop{false};
  std::atomic<int> lookup_count{0};
  std::atomic<int> erase_count{0};

  // Lookup threads - continuously lookup entries
  auto lookup_func = [&]() {
    while (!stop) {
      for (const auto& key : keys) {
        auto result = cache.Lookup(key);
        lookup_count++;
        // Small delay to increase chance of race condition
        std::this_thread::yield();
      }
    }
  };

  // Erase threads - continuously erase and re-insert entries
  auto erase_func = [&]() {
    int idx = 0;
    while (!stop) {
      const auto& key = keys[idx % kNumEntries];

      // Erase entry
      cache.Erase(CacheEntryIdentity{key, 0});
      erase_count++;

      // Re-insert to keep entries available for lookup
      std::vector<DocId> result;
      for (int j = 0; j < 100; ++j) {
        result.push_back(static_cast<DocId>((idx % kNumEntries) * 100 + j));
      }

      CacheMetadata meta;
      meta.table = "test";
      meta.ngrams = {"test"};
      cache.Insert(key, result, meta, 10.0);

      idx++;
      std::this_thread::yield();
    }
  };

  // Start threads
  constexpr int kNumLookupThreads = 4;
  constexpr int kNumEraseThreads = 2;
  std::vector<std::thread> threads;

  for (int i = 0; i < kNumLookupThreads; ++i) {
    threads.emplace_back(lookup_func);
  }
  for (int i = 0; i < kNumEraseThreads; ++i) {
    threads.emplace_back(erase_func);
  }

  // Run for a short duration
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  stop = true;

  // Wait for all threads
  for (auto& thread : threads) {
    thread.join();
  }

  // Verify operations completed without crashes
  EXPECT_GT(lookup_count.load(), 0);
  EXPECT_GT(erase_count.load(), 0);

  // Verify statistics are consistent
  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.cache_hits + stats.cache_misses, stats.total_queries);
}

/**
 * @brief Test memory accounting consistency (Insert uses same calculation as Erase)
 *
 * Insert and Erase must use the same size measure, otherwise total_memory_bytes_
 * would underflow or accumulate errors over time.
 */
TEST(QueryCacheTest, MemoryAccountingConsistency) {
  QueryCache cache(10 * 1024 * 1024, 1.0);  // 10MB

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"test", "memory"};

  // Insert and erase multiple entries
  constexpr int kNumIterations = 100;
  for (int i = 0; i < kNumIterations; ++i) {
    auto key = CacheKeyGenerator::Generate("query_" + std::to_string(i));

    // Create a result with varying size to ensure different compression ratios
    std::vector<DocId> result;
    for (int j = 0; j < (i % 50 + 10); ++j) {
      result.push_back(static_cast<DocId>(i * 100 + j));
    }

    // Insert
    ASSERT_TRUE(cache.Insert(key, result, meta, 10.0));

    // Verify memory increased
    auto stats_after_insert = cache.GetStatistics();
    EXPECT_GT(stats_after_insert.current_memory_bytes, 0);

    // Erase
    ASSERT_TRUE(cache.Erase(CacheEntryIdentity{key, 0}));

    // Verify memory decreased back to near zero (some overhead may remain)
    auto stats_after_erase = cache.GetStatistics();
    EXPECT_EQ(0, stats_after_erase.current_entries);
  }

  // After all insert/erase cycles, memory should be exactly 0
  auto final_stats = cache.GetStatistics();
  EXPECT_EQ(0, final_stats.current_memory_bytes)
      << "Memory accounting is inconsistent - total_memory_bytes_ should be 0 after all entries are erased";
  EXPECT_EQ(0, final_stats.current_entries);
}

/**
 * @brief Test the lock upgrade race condition
 *
 * Verifies that when an entry is evicted and re-inserted during a Lookup operation,
 * the metadata update is correctly handled (using created_at timestamp verification).
 */
TEST(QueryCacheTest, LockUpgradeRaceCondition) {
  QueryCache cache(10 * 1024, 10.0);  // 10KB cache to allow for test data

  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  std::vector<DocId> result1 = {1, 2, 3};
  std::vector<DocId> result2 = {4, 5, 6};

  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"q1"};

  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"q2"};

  // Insert first entry
  ASSERT_TRUE(cache.Insert(key1, result1, meta1, 15.0));

  std::atomic<bool> lookup_started{false};
  std::atomic<bool> eviction_done{false};
  std::vector<DocId> lookup_result;

  // Thread 1: Lookup (triggers lock upgrade)
  std::thread lookup_thread([&]() {
    lookup_started = true;
    // This lookup should complete safely even if entry is evicted
    auto result = cache.Lookup(key1);
    if (eviction_done.load()) {
      // Entry might have been evicted, result might be nullopt
      lookup_result = result.value_or(std::vector<DocId>{});
    } else {
      lookup_result = result.value_or(result1);
    }
  });

  // Thread 2: Force eviction by inserting large entry
  std::thread evict_thread([&]() {
    // Wait for lookup to start
    while (!lookup_started.load()) {
      std::this_thread::yield();
    }

    // Insert entry large enough to evict key1
    std::vector<DocId> large_result(200, 999);
    ASSERT_TRUE(cache.Insert(key2, large_result, meta2, 20.0));
    eviction_done = true;
  });

  lookup_thread.join();
  evict_thread.join();

  // Test passes if no crash or assertion failure occurred
  // The lookup should have either:
  // 1. Returned the original result before eviction
  // 2. Returned empty result after eviction
  // Both are acceptable as long as no data corruption or crash occurs
}

/**
 * @brief Test concurrent lookups don't corrupt metadata due to lock upgrade
 */
TEST(QueryCacheTest, ConcurrentLookupsNoMetadataCorruption) {
  QueryCache cache(10 * 1024 * 1024, 10.0);  // 10MB
  const int num_threads = 10;
  const int num_lookups = 100;

  auto key = CacheKeyGenerator::Generate("concurrent_query");
  std::vector<DocId> result = {1, 2, 3, 4, 5};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"con", "cur"};

  // Insert initial entry
  ASSERT_TRUE(cache.Insert(key, result, meta, 15.0));

  // Multiple threads perform concurrent lookups
  std::vector<std::thread> threads;
  std::atomic<int> successful_lookups{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&]() {
      for (int i = 0; i < num_lookups; ++i) {
        auto cached = cache.Lookup(key);
        if (cached.has_value() && cached.value() == result) {
          successful_lookups++;
        }
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All lookups should have succeeded (no data corruption)
  EXPECT_EQ(num_threads * num_lookups, successful_lookups.load());

  // Verify statistics are consistent
  auto stats = cache.GetStatistics();
  EXPECT_GT(stats.cache_hits, 0);
  EXPECT_EQ(1, stats.current_entries);
}

/**
 * @brief Test that stats_.total_queries is accurately counted under concurrent access
 * stats_.total_queries is incremented under the mutex
 */
TEST(QueryCacheTest, ConcurrentQueryCountAccuracy) {
  QueryCache cache(10 * 1024 * 1024, 10.0);  // 10MB

  // Insert some test data
  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  std::vector<DocId> result1 = {1, 2, 3};
  std::vector<DocId> result2 = {4, 5, 6};

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"tes", "est"};

  cache.Insert(key1, result1, meta, 15.0);
  cache.Insert(key2, result2, meta, 15.0);

  // Concurrent lookups from multiple threads
  const int num_threads = 10;
  const int lookups_per_thread = 1000;
  std::vector<std::thread> threads;

  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back([&cache, &key1, &key2]() {
      for (int j = 0; j < lookups_per_thread; ++j) {
        // Alternate between two keys
        auto key = (j % 2 == 0) ? key1 : key2;
        [[maybe_unused]] auto result = cache.Lookup(key);
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // Verify total_queries is exactly what we expect
  auto stats = cache.GetStatistics();
  EXPECT_EQ(num_threads * lookups_per_thread, stats.total_queries);

  // All queries should be cache hits
  EXPECT_EQ(num_threads * lookups_per_thread, stats.cache_hits);
  EXPECT_EQ(0, stats.cache_misses);
}

/**
 * @brief Test ABA problem mitigation during lock upgrade
 *
 * This test verifies that the QueryCache correctly handles the ABA problem
 * during lock upgrade from shared_lock to unique_lock.
 *
 * Scenario:
 * 1. Thread 1: Lookup finds entry, holds shared_lock
 * 2. Thread 1: Releases shared_lock to upgrade
 * 3. Thread 2: Evicts the entry and inserts new entry with same key
 * 4. Thread 1: Acquires unique_lock, should detect entry changed
 *
 * The check uses pointer address comparison instead of timestamp comparison
 * to detect if the entry has been replaced.
 */
TEST(QueryCacheTest, ABAProofLockUpgrade) {
  // Small cache to trigger eviction easily
  QueryCache cache(100, 1.0);  // 100 bytes, min cost 1ms

  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  auto key3 = CacheKeyGenerator::Generate("query3");

  std::vector<DocId> result1 = {1, 2, 3};
  std::vector<DocId> result2 = {4, 5, 6};
  std::vector<DocId> result3 = {7, 8, 9};

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"tes", "est"};

  // Insert first entry
  cache.Insert(key1, result1, meta, 5.0);

  // Create a scenario where ABA could occur
  std::atomic<bool> thread2_replaced_entry{false};
  std::atomic<int> thread1_access_count{0};

  std::thread t1([&]() {
    // Lookup (this will try to upgrade lock)
    auto cached = cache.Lookup(key1);
    if (cached.has_value()) {
      thread1_access_count++;
    }
  });

  std::thread t2([&]() {
    // Wait a bit to let t1 acquire shared lock
    std::this_thread::sleep_for(std::chrono::milliseconds(10));

    // Force eviction by inserting large entries
    cache.Insert(key2, result2, meta, 5.0);
    cache.Insert(key3, result3, meta, 5.0);

    // Try to insert key1 again (simulating ABA)
    cache.Insert(key1, result1, meta, 5.0);
    thread2_replaced_entry = true;
  });

  t1.join();
  t2.join();

  // The test passes if no crash occurs
  // The pointer address check prevents touching the wrong entry
  EXPECT_TRUE(thread2_replaced_entry.load());

  // Verify cache is in consistent state
  auto stats = cache.GetStatistics();
  EXPECT_GE(stats.total_queries, 1);
}

/**
 * @brief Test concurrent lookup and eviction race condition
 *
 * This test verifies that concurrent lookups and evictions don't cause
 * use-after-free or incorrect LRU updates due to the ABA problem.
 */
TEST(QueryCacheTest, ConcurrentLookupEvictionABA) {
  QueryCache cache(200, 1.0);  // Small cache

  auto key = CacheKeyGenerator::Generate("test_key");
  std::vector<DocId> result = {1, 2, 3, 4, 5};

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"tes", "est"};

  // Insert initial entry
  cache.Insert(key, result, meta, 5.0);

  std::atomic<int> successful_lookups{0};
  std::atomic<int> failed_lookups{0};
  std::atomic<bool> stop{false};

  // Thread 1: Continuous lookups
  std::thread lookup_thread([&]() {
    while (!stop.load()) {
      auto cached = cache.Lookup(key);
      if (cached.has_value()) {
        successful_lookups++;
      } else {
        failed_lookups++;
      }
      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
  });

  // Thread 2: Continuous insert/evict to trigger ABA
  std::thread evict_thread([&]() {
    int counter = 0;
    while (!stop.load()) {
      // Insert other entries to trigger eviction
      auto temp_key = CacheKeyGenerator::Generate("temp_" + std::to_string(counter++));
      std::vector<DocId> temp_result = {100, 200, 300};
      cache.Insert(temp_key, temp_result, meta, 5.0);

      // Re-insert original key
      cache.Insert(key, result, meta, 5.0);

      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
  });

  // Run for 100ms
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  stop = true;

  lookup_thread.join();
  evict_thread.join();

  // Verify no crashes occurred and some operations succeeded
  EXPECT_GT(successful_lookups.load() + failed_lookups.load(), 0);

  // Cache should be in consistent state
  auto stats = cache.GetStatistics();
  EXPECT_GE(stats.total_queries, 1);
}

// =============================================================================
// Lock upgrade performance optimization
// =============================================================================
// Lookup() should not require lock upgrade (shared -> exclusive) for LRU update.
// Instead, use atomic access count and background LRU refresh.
// =============================================================================

/**
 * @test Verify concurrent lookups don't block each other due to lock upgrade
 *
 * Atomic access count update allows full reader concurrency (no lock upgrade per hit).
 */
TEST(QueryCacheTest, Bug0070_ConcurrentLookupsNoLockUpgrade) {
  QueryCache cache(10 * 1024 * 1024, 1.0);  // 10MB

  auto key = CacheKeyGenerator::Generate("concurrent_test");
  std::vector<DocId> result;
  for (int i = 0; i < 1000; ++i) {
    result.push_back(static_cast<DocId>(i));
  }

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"tes", "est"};

  // Insert entry
  ASSERT_TRUE(cache.Insert(key, result, meta, 10.0));

  // High concurrency lookup test
  const int num_threads = 16;
  const int lookups_per_thread = 1000;
  std::atomic<int> successful_lookups{0};
  std::atomic<bool> start{false};
  std::vector<std::thread> threads;

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&]() {
      // Wait for all threads to be ready
      while (!start.load()) {
        std::this_thread::yield();
      }

      for (int i = 0; i < lookups_per_thread; ++i) {
        auto cached = cache.Lookup(key);
        if (cached.has_value() && cached.value().size() == 1000) {
          successful_lookups++;
        }
      }
    });
  }

  // Start all threads simultaneously
  start = true;

  auto start_time = std::chrono::high_resolution_clock::now();

  for (auto& thread : threads) {
    thread.join();
  }

  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration_ms = std::chrono::duration<double, std::milli>(end_time - start_time).count();

  // All lookups should succeed
  EXPECT_EQ(num_threads * lookups_per_thread, successful_lookups.load());

  // Verify timing - with lock upgrade removed, this should complete quickly
  // 16 threads * 1000 lookups should complete in reasonable time (< 5 seconds)
  EXPECT_LT(duration_ms, 5000.0) << "Concurrent lookups taking too long, possible lock contention";

  // Statistics should be accurate
  auto stats = cache.GetStatistics();
  EXPECT_EQ(num_threads * lookups_per_thread, stats.cache_hits);
}

// =============================================================================
// MemoryUsage accuracy tests
// =============================================================================

/**
 * @brief Test MemoryUsage includes compressed data, ngrams, table, and filters
 */
TEST(QueryCacheTest, MemoryUsageAccuracy) {
  CacheEntry entry;
  entry.compressed = std::make_shared<const std::vector<uint8_t>>(100, 0x42);
  entry.metadata.table = "test_table";
  entry.metadata.ngrams = {"abc", "bcd", "cde"};
  entry.metadata.filters = {{"col1", query::FilterOp::EQ, "val1"}};

  size_t usage = entry.MemoryUsage();

  // Must be larger than just sizeof(CacheEntry) + compressed
  EXPECT_GT(usage, sizeof(CacheEntry) + 100);

  // Must include table string
  EXPECT_GE(usage, sizeof(CacheEntry) + sizeof(std::vector<uint8_t>) + entry.compressed->capacity() +
                       entry.metadata.table.capacity());
}

/**
 * @brief Test MemoryUsage grows with many ngrams
 */
TEST(QueryCacheTest, MemoryUsageWithManyNgrams) {
  CacheEntry entry_few;
  entry_few.compressed = std::make_shared<const std::vector<uint8_t>>(50, 0x00);
  entry_few.metadata.table = "t";
  entry_few.metadata.ngrams = {"aa", "bb"};

  CacheEntry entry_many;
  entry_many.compressed = std::make_shared<const std::vector<uint8_t>>(50, 0x00);
  entry_many.metadata.table = "t";
  for (int i = 0; i < 100; ++i) {
    entry_many.metadata.ngrams.push_back("ng" + std::to_string(i));
  }

  EXPECT_GT(entry_many.MemoryUsage(), entry_few.MemoryUsage());
}

/**
 * @brief Test MemoryUsage of empty entry
 */
TEST(QueryCacheTest, MemoryUsageEmptyEntry) {
  CacheEntry entry;
  size_t usage = entry.MemoryUsage();

  // Should at least be sizeof(CacheEntry) (no heap allocations)
  EXPECT_GE(usage, sizeof(CacheEntry));
}

/**
 * @brief Test that decompression_failures stat is properly tracked
 *
 * Verifies that the decompression_failures counter is initialized to 0
 * and is included in the statistics snapshot. A full decompression failure
 * test would require injecting corrupted compressed data into a cache entry,
 * which requires internal access (such entries are cleaned up
 * by RefreshLRU via pending_decompression_keys_).
 */
TEST(QueryCacheTest, LargeConfiguredBudgetDoesNotPreallocateHashBucketsAtStartup) {
  constexpr size_t kEightGiB = 8ULL * 1024 * 1024 * 1024;
  QueryCache cache(kEightGiB, 0.0, 3600, true, 10, false);

  // An empty cache should retain only tiny baseline container state. The
  // constructor must not reserve buckets from the configured ceiling (8 GiB
  // would otherwise reserve ~33 million buckets, roughly 536 MiB).
  EXPECT_LT(cache.MemoryUsage(), 1024U * 1024U);
}

/**
 * @brief Test that lookup returns correct data after shared_ptr compressed change
 *
 * Storing compressed data as shared_ptr<const vector<uint8_t>> does not affect lookup results.
 */
TEST(QueryCacheTest, SharedPtrCompressedLookupCorrectness) {
  QueryCache cache(1024 * 1024, 0.0);

  // Test with various result sizes
  for (int size = 1; size <= 100; size += 10) {
    auto key = CacheKeyGenerator::Generate("shared_ptr_test_" + std::to_string(size));
    std::vector<DocId> original_result;
    for (int i = 0; i < size; ++i) {
      original_result.push_back(static_cast<DocId>(i * 7 + 3));
    }

    CacheMetadata meta;
    meta.table = "test";
    meta.ngrams = {"sp"};

    ASSERT_TRUE(cache.Insert(key, original_result, meta, 10.0));

    auto cached = cache.Lookup(key);
    ASSERT_TRUE(cached.has_value());
    EXPECT_EQ(original_result, cached.value()) << "Lookup should return identical data for size=" << size;
  }
}

// =============================================================================
// Concurrent SetMinQueryCost / SetTtl with Lookup / Insert
// =============================================================================

/**
 * @brief Test SetMinQueryCost and SetTtl can be called concurrently with
 *        Lookup and Insert without data races
 *
 * This is a smoke test: if TSan is enabled it would catch any race on
 * the atomic fields (min_query_cost_ms_, ttl_seconds_).
 */
TEST(QueryCacheTest, ConcurrentSetMinQueryCostAndSetTtlWithLookupInsert) {
  QueryCache cache(10 * 1024 * 1024, 10.0);  // 10MB

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Pre-populate some entries
  for (int i = 0; i < 50; ++i) {
    auto key = CacheKeyGenerator::Generate("preload_" + std::to_string(i));
    std::vector<DocId> result = {static_cast<DocId>(i)};
    cache.Insert(key, result, meta, 15.0);
  }

  std::atomic<bool> stop{false};
  std::vector<std::thread> threads;

  // Thread group 1: SetMinQueryCost with different values
  for (int t = 0; t < 2; ++t) {
    threads.emplace_back([&cache, &stop, t]() {
      int i = 0;
      while (!stop.load()) {
        double cost = 1.0 + static_cast<double>((i + t) % 50);
        cache.SetMinQueryCost(cost);
        // Read it back to exercise the load path
        [[maybe_unused]] double current = cache.GetMinQueryCost();
        ++i;
        std::this_thread::yield();
      }
    });
  }

  // Thread group 2: SetTtl with different values
  for (int t = 0; t < 2; ++t) {
    threads.emplace_back([&cache, &stop, t]() {
      int i = 0;
      while (!stop.load()) {
        int ttl = (i + t) % 10;
        cache.SetTtl(ttl);
        [[maybe_unused]] int current = cache.GetTtl();
        ++i;
        std::this_thread::yield();
      }
    });
  }

  // Thread group 3: Lookup
  for (int t = 0; t < 3; ++t) {
    threads.emplace_back([&cache, &stop, t]() {
      int i = 0;
      while (!stop.load()) {
        auto key = CacheKeyGenerator::Generate("preload_" + std::to_string((i + t) % 50));
        [[maybe_unused]] auto result = cache.Lookup(key);
        ++i;
        std::this_thread::yield();
      }
    });
  }

  // Thread group 4: Insert
  for (int t = 0; t < 3; ++t) {
    threads.emplace_back([&cache, &meta, &stop, t]() {
      int i = 0;
      while (!stop.load()) {
        auto key = CacheKeyGenerator::Generate("insert_" + std::to_string(t) + "_" + std::to_string(i));
        std::vector<DocId> result = {static_cast<DocId>(i)};
        cache.Insert(key, result, meta, 15.0);
        ++i;
        std::this_thread::yield();
      }
    });
  }

  // Run for 200ms
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  stop = true;

  for (auto& thread : threads) {
    thread.join();
  }

  // If we reach here without crash or TSan report, the test passes
  auto stats = cache.GetStatistics();
  EXPECT_GT(stats.total_queries, 0);
}

// =============================================================================
// QueryCache compression-disabled path coverage
//
// All other tests in this file exercise the LZ4-compressed code path
// (compression_enabled = true is the default). The fixture below pins
// compression off so the uncompressed memcpy path in Insert/Lookup/MemoryUsage
// is also covered. Operators sometimes disable compression to trade memory
// for CPU on read-heavy workloads, so this path needs explicit tests.
// =============================================================================

class QueryCacheNoCompressionTest : public ::testing::Test {
 protected:
  // 1 MiB cap, no minimum cost gate (so trivially-cheap inserts succeed),
  // no TTL, compression disabled.
  QueryCache cache_{1024UL * 1024UL, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0,
                    /*compression_enabled=*/false};

  static CacheMetadata MakeMeta() {
    CacheMetadata meta;
    meta.table = "posts";
    meta.ngrams = {"abc", "bcd"};
    return meta;
  }
};

TEST_F(QueryCacheNoCompressionTest, InsertAndLookupRoundtripsWithoutCompression) {
  auto key = CacheKeyGenerator::Generate("nc_roundtrip");
  std::vector<DocId> result = {1, 2, 3, 4, 5, 6, 7, 8};
  ASSERT_TRUE(cache_.Insert(key, result, MakeMeta(), 5.0));

  auto cached = cache_.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(*cached, result);
  EXPECT_FALSE(cache_.IsCompressionEnabled());
}

TEST_F(QueryCacheNoCompressionTest, MarkInvalidatedWorksWithoutCompression) {
  auto key = CacheKeyGenerator::Generate("nc_invalidate");
  std::vector<DocId> result = {10, 20, 30};
  ASSERT_TRUE(cache_.Insert(key, result, MakeMeta(), 5.0));

  EXPECT_TRUE(cache_.MarkInvalidated(CacheEntryIdentity{key, 0}));
  EXPECT_FALSE(cache_.Lookup(key).has_value());
}

TEST_F(QueryCacheNoCompressionTest, EraseWorksWithoutCompression) {
  auto key = CacheKeyGenerator::Generate("nc_erase");
  std::vector<DocId> result = {100, 200, 300};
  ASSERT_TRUE(cache_.Insert(key, result, MakeMeta(), 5.0));

  EXPECT_TRUE(cache_.Erase(CacheEntryIdentity{key, 0}));
  EXPECT_FALSE(cache_.Lookup(key).has_value());
  EXPECT_FALSE(cache_.Erase(CacheEntryIdentity{key, 0})) << "Erasing a missing key must return false";
}

TEST_F(QueryCacheNoCompressionTest, MemoryAccountingMatchesUncompressedSize) {
  // With compression disabled, the cached "compressed" buffer is the raw
  // DocId bytes. So the total memory accounted for the entry must include
  // sizeof(DocId) * result.size() at minimum.
  auto key = CacheKeyGenerator::Generate("nc_memory");
  std::vector<DocId> result;
  constexpr size_t kSize = 256;
  result.reserve(kSize);
  for (size_t i = 0; i < kSize; ++i) {
    result.push_back(static_cast<DocId>(i));
  }

  const auto before = cache_.GetStatistics().current_memory_bytes;
  ASSERT_TRUE(cache_.Insert(key, result, MakeMeta(), 5.0));
  const auto after = cache_.GetStatistics().current_memory_bytes;

  // The delta must be at least the uncompressed payload (raw DocId bytes).
  // It may exceed it because metadata strings/ngrams add overhead.
  EXPECT_GE(after - before, kSize * sizeof(DocId));
}

TEST_F(QueryCacheNoCompressionTest, LookupOfMissingEntryReturnsMissNotFound) {
  auto missing = CacheKeyGenerator::Generate("nc_never_inserted");
  const auto before = cache_.GetStatistics();
  EXPECT_FALSE(cache_.Lookup(missing).has_value());
  const auto after = cache_.GetStatistics();
  EXPECT_GT(after.cache_misses, before.cache_misses);
  EXPECT_GT(after.cache_misses_not_found, before.cache_misses_not_found);
}

// =============================================================================
// cache_map_ rehash safety
// =============================================================================

/**
 * @brief Incremental bucket growth preserves all entries.
 *
 * QueryCache deliberately does not reserve buckets from the configured byte
 * ceiling at construction. The shared mutex must therefore make ordinary
 * unordered_map growth safe while the working set fills incrementally.
 */
TEST(QueryCacheTest, IncrementalBucketGrowthPreservesStableInsertSequence) {
  QueryCache cache(/*max_memory_bytes=*/4 * 1024 * 1024, /*min_query_cost_ms=*/0.0);

  // Insert one entry before growing through several normal rehash points.
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};
  ASSERT_TRUE(cache.Insert(CacheKeyGenerator::Generate("warmup"), {1}, meta, 1.0));

  // We can't read bucket_count() directly (cache_map_ is private), but we
  // can verify functional correctness: 1024 inserts must all succeed and
  // all 1024 keys must remain looked-up-able afterwards. If a rehash
  // invalidated outstanding iterators, concurrent Lookups during
  // these inserts would crash; here we keep it single-threaded to focus on
  // the structural invariant. The Concurrent* tests cover the multi-thread
  // case.
  constexpr int kInserts = 1024;
  std::vector<CacheKey> keys;
  keys.reserve(kInserts);
  for (int i = 0; i < kInserts; ++i) {
    auto key = CacheKeyGenerator::Generate("cr5_" + std::to_string(i));
    CacheMetadata m;
    m.table = "posts";
    m.ngrams = {"abc"};
    ASSERT_TRUE(cache.Insert(key, {static_cast<DocId>(i)}, m, 1.0)) << "insert " << i << " failed";
    keys.push_back(key);
  }

  // All inserted keys must still be retrievable. If rehash had invalidated
  // iterators in flight (it cannot under the shared_mutex contract, but the
  // test guards that invariant), some lookups
  // would either miss or crash.
  for (size_t i = 0; i < keys.size(); ++i) {
    auto found = cache.Lookup(keys[i]);
    ASSERT_TRUE(found.has_value()) << "key " << i << " missing";
    ASSERT_EQ(found->size(), 1U);
    EXPECT_EQ(found->at(0), static_cast<DocId>(i));
  }

  // Stats sanity: current_entries should be exactly kInserts + 1 (warmup).
  const auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.current_entries, static_cast<uint64_t>(kInserts + 1));
}

TEST(QueryCacheTest, StaleEntryIdentityCannotInvalidateOrEraseReinsertedValue) {
  QueryCache cache(1024 * 1024, 0.0);
  const auto key = CacheKeyGenerator::Generate("generation_aba");

  CacheMetadata first;
  first.table = "posts";
  first.entry_generation = 11;
  ASSERT_TRUE(cache.Insert(key, {1}, first, 1.0));
  const CacheEntryIdentity stale{key, first.entry_generation};
  ASSERT_TRUE(cache.EraseWithoutCallback(stale));

  CacheMetadata second = first;
  second.entry_generation = 12;
  ASSERT_TRUE(cache.Insert(key, {2}, second, 1.0));

  EXPECT_FALSE(cache.MarkInvalidated(stale));
  EXPECT_FALSE(cache.EraseWithoutCallback(stale));
  const auto result = cache.Lookup(key);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, std::vector<DocId>({2}));
}

// =============================================================================
// Memory accounting overhead
// =============================================================================

/**
 * @brief MemoryUsage includes the shared_ptr control block overhead.
 *
 * With make_shared, libstdc++/libc++ allocate one additional control block
 * (~16-24 B) per entry. The reported usage must exceed the payload-only lower
 * bound by kSharedPtrControlBlockOverhead (24).
 */
TEST(QueryCacheTest, MemoryUsageIncludesSharedPtrControlBlockOverhead) {
  CacheEntry entry;
  entry.compressed = std::make_shared<const std::vector<uint8_t>>(64, 0xAB);
  entry.metadata.table = "t";
  entry.metadata.ngrams = {"abc"};

  // Lower bound without the shared_ptr control block:
  size_t old_lower_bound = sizeof(CacheEntry) + sizeof(std::vector<uint8_t>) + entry.compressed->capacity() +
                           entry.metadata.table.capacity() + entry.metadata.ngrams.capacity() * sizeof(std::string);
  for (const auto& ngram : entry.metadata.ngrams) {
    old_lower_bound += ngram.capacity();
  }

  EXPECT_GE(entry.MemoryUsage(), old_lower_bound + 24)
      << "MemoryUsage must include shared_ptr control block overhead (~24 bytes)";
}

/**
 * @brief PreparePayload applies the cost threshold, InsertPrepared the
 *        residency check, and a prepared payload round-trips.
 */
TEST(QueryCacheTest, PreparedPayloadMatchesInsert) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/5.0);
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  const auto key = CacheKeyGenerator::Generate("prepared");
  const std::vector<DocId> result = {3, 1, 4, 1, 5};

  EXPECT_FALSE(cache.PreparePayload(result, /*query_cost_ms=*/1.0).has_value());
  EXPECT_EQ(cache.GetStatistics().rejection_count, 1U);

  auto payload = cache.PreparePayload(result, 10.0);
  ASSERT_TRUE(payload.has_value());
  ASSERT_TRUE(cache.InsertPrepared(key, std::move(*payload), meta, 10.0));
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(*cached, result);

  auto duplicate = cache.PreparePayload(result, 10.0);
  ASSERT_TRUE(duplicate.has_value());
  EXPECT_FALSE(cache.InsertPrepared(key, std::move(*duplicate), meta, 10.0));
  EXPECT_EQ(cache.GetStatistics().rejection_duplicate, 1U);
}

}  // namespace mygramdb::cache
