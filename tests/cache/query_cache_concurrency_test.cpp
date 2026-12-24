/**
 * @file query_cache_concurrency_test.cpp
 * @brief Unit tests for QueryCache under concurrent lookups, inserts and removals
 */

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "cache/cache_key.h"
#include "cache/query_cache.h"

namespace mygramdb::cache {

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

}  // namespace mygramdb::cache
