/**
 * @file query_cache_ttl_test.cpp
 * @brief Unit tests for the time to live of QueryCache entries
 */

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "cache/cache_key.h"
#include "cache/query_cache.h"

namespace mygramdb::cache {

/**
 * @brief Test TTL-based expiration (basic)
 */
TEST(QueryCacheTest, TTLBasicExpiration) {
  // Create cache with 2-second TTL
  QueryCache cache(1024 * 1024, 10.0, 2);  // 1MB, min_cost=10ms, ttl=2s

  auto key = CacheKeyGenerator::Generate("test query");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert entry
  EXPECT_TRUE(cache.Insert(key, result, meta, 15.0));

  // Immediate lookup should succeed
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(result, cached.value());

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::seconds(3));

  // Lookup should fail (expired)
  auto cached_after_ttl = cache.Lookup(key);
  EXPECT_FALSE(cached_after_ttl.has_value());

  // Statistics should show cache miss
  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.cache_misses, 1);  // The expired lookup
}

/**
 * @brief Test TTL disabled (0 = no expiration)
 */
TEST(QueryCacheTest, TTLDisabled) {
  // Create cache with TTL=0 (disabled)
  QueryCache cache(1024 * 1024, 10.0, 0);

  auto key = CacheKeyGenerator::Generate("test query");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert entry
  EXPECT_TRUE(cache.Insert(key, result, meta, 15.0));

  // Wait for a few seconds
  std::this_thread::sleep_for(std::chrono::seconds(2));

  // Lookup should still succeed (no expiration)
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(result, cached.value());
}

/**
 * @brief Test TTL runtime update with SetTtl
 */
TEST(QueryCacheTest, TTLRuntimeUpdate) {
  // Create cache with no TTL
  QueryCache cache(1024 * 1024, 10.0, 0);

  auto key = CacheKeyGenerator::Generate("test query");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert entry
  EXPECT_TRUE(cache.Insert(key, result, meta, 15.0));

  // Immediate lookup should succeed
  auto cached1 = cache.Lookup(key);
  ASSERT_TRUE(cached1.has_value());

  // Enable TTL with very short duration (1 second)
  cache.SetTtl(1);

  // Wait for new TTL to expire
  std::this_thread::sleep_for(std::chrono::seconds(2));

  // Lookup should now fail (expired with new TTL)
  auto cached2 = cache.Lookup(key);
  EXPECT_FALSE(cached2.has_value());

  // Verify we can read TTL setting
  EXPECT_EQ(cache.GetTtl(), 1);
}

/**
 * @brief Test LookupWithMetadata respects TTL
 */
TEST(QueryCacheTest, TTLWithMetadataLookup) {
  QueryCache cache(1024 * 1024, 10.0, 1);  // 1 second TTL

  auto key = CacheKeyGenerator::Generate("test query");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert entry
  EXPECT_TRUE(cache.Insert(key, result, meta, 15.0));

  // Immediate lookup with metadata should succeed
  QueryCache::LookupMetadata lookup_meta;
  auto cached1 = cache.LookupWithMetadata(key, lookup_meta);
  ASSERT_TRUE(cached1.has_value());
  EXPECT_EQ(result, cached1.value());
  EXPECT_DOUBLE_EQ(lookup_meta.query_cost_ms, 15.0);

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::seconds(2));

  // Lookup with metadata should also fail (expired)
  QueryCache::LookupMetadata lookup_meta2;
  auto cached2 = cache.LookupWithMetadata(key, lookup_meta2);
  EXPECT_FALSE(cached2.has_value());
}

/**
 * @brief Test multiple entries with different ages and TTL
 */
TEST(QueryCacheTest, TTLMultipleEntriesExpiration) {
  QueryCache cache(1024 * 1024, 10.0, 2);  // 2 second TTL

  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  std::vector<DocId> result1 = {1, 2};
  std::vector<DocId> result2 = {3, 4};

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"que"};

  // Insert first entry
  EXPECT_TRUE(cache.Insert(key1, result1, meta, 15.0));

  // Wait 1 second
  std::this_thread::sleep_for(std::chrono::seconds(1));

  // Insert second entry (younger)
  EXPECT_TRUE(cache.Insert(key2, result2, meta, 15.0));

  // Wait another 1.2 seconds (total: first=2.2s, second=1.2s)
  std::this_thread::sleep_for(std::chrono::milliseconds(1200));

  // First entry should be expired (age > 2s)
  auto cached1 = cache.Lookup(key1);
  EXPECT_FALSE(cached1.has_value());

  // Second entry should still be valid (age < 2s)
  auto cached2 = cache.Lookup(key2);
  EXPECT_TRUE(cached2.has_value());  // Should still be valid
}

// =============================================================================
// TTL expired entry cleanup tests
// =============================================================================

/**
 * @brief Test TTL expired entries are cleaned up after Lookup detects them
 */
TEST(QueryCacheTest, TTLExpiredEntryCleanedUp) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  auto key = CacheKeyGenerator::Generate("ttl_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  cache.Insert(key, {1, 2, 3}, meta, 10.0);

  EXPECT_EQ(cache.GetStatistics().current_entries, 1);

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));

  // Lookup should detect expiry
  auto result = cache.Lookup(key);
  EXPECT_FALSE(result.has_value());

  // Wait for RefreshLRU to process the expired key
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Entry should be cleaned up and memory reclaimed
  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.current_entries, 0);
  EXPECT_EQ(stats.current_memory_bytes, 0);
}

/**
 * @brief Test TTL expired entries don't return results
 */
TEST(QueryCacheTest, TTLExpiredEntryNotReturned) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  auto key = CacheKeyGenerator::Generate("ttl_miss");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"cd"};
  cache.Insert(key, {10, 20}, meta, 10.0);

  // Before TTL: should hit
  auto result1 = cache.Lookup(key);
  EXPECT_TRUE(result1.has_value());

  // Wait for TTL
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));

  // After TTL: should miss
  auto result2 = cache.Lookup(key);
  EXPECT_FALSE(result2.has_value());
}

/**
 * @brief stats_.current_memory_bytes must be updated immediately when entries
 *        are removed, not deferred to the end of RefreshLRU.
 *
 * RemoveEntryLocked (called by RefreshLRU when draining TTL-expired keys
 * detected at Lookup time) stores stats_.current_memory_bytes itself, so
 * GetStatistics() never returns stale (higher) values.
 *
 * Test scenario: insert N entries with TTL=1s, sleep past TTL, then trigger
 * a Lookup that queues the keys into pending_expired_keys_. After RefreshLRU
 * drains them and removes them via RemoveEntryLocked, the stats must reflect
 * 0 bytes immediately — not after some additional grace window.
 */
TEST(QueryCacheTest, TTLExpiredEntryRemovalUpdatesStatsImmediately) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};

  std::vector<CacheKey> keys;
  constexpr int kNumEntries = 3;
  for (int i = 0; i < kNumEntries; ++i) {
    auto key = CacheKeyGenerator::Generate("p0h_expire_" + std::to_string(i));
    cache.Insert(key, {1, 2, 3}, meta, 10.0);
    keys.push_back(key);
  }
  ASSERT_EQ(cache.GetStatistics().current_entries, kNumEntries);
  ASSERT_GT(cache.GetStatistics().current_memory_bytes, 0u);

  // Sleep past TTL.
  std::this_thread::sleep_for(std::chrono::milliseconds(1200));

  // Lookup all keys: this enqueues them into pending_expired_keys_.
  for (const auto& key : keys) {
    auto result = cache.Lookup(key);
    EXPECT_FALSE(result.has_value());
  }

  // Wait for RefreshLRU (100ms cycle) to drain the pending set and remove
  // the entries. Two cycles = 200ms is comfortably more than enough.
  std::this_thread::sleep_for(std::chrono::milliseconds(250));

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.current_entries, 0u);
  // RemoveEntryLocked updates current_memory_bytes inline, so no stale value
  // is visible even if Lookup races with RefreshLRU.
  EXPECT_EQ(stats.current_memory_bytes, 0u)
      << "current_memory_bytes must be synced inside RemoveEntryLocked, not deferred to the end of RefreshLRU";
}

/**
 * @brief Test memory is reclaimed after TTL expiry
 */
TEST(QueryCacheTest, TTLExpiredMemoryReclaimed) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  // Insert multiple entries
  for (int i = 0; i < 10; ++i) {
    auto key = CacheKeyGenerator::Generate("mem_ttl_" + std::to_string(i));
    CacheMetadata meta;
    meta.table = "t";
    meta.ngrams = {"ng" + std::to_string(i)};
    cache.Insert(key, {1, 2, 3, 4, 5}, meta, 10.0);
  }

  auto stats_before = cache.GetStatistics();
  EXPECT_EQ(stats_before.current_entries, 10);
  uint64_t mem_before = stats_before.current_memory_bytes;

  // Wait for TTL to expire + RefreshLRU to clean up
  std::this_thread::sleep_for(std::chrono::milliseconds(1300));

  auto stats_after = cache.GetStatistics();
  EXPECT_EQ(stats_after.current_entries, 0);
  EXPECT_LT(stats_after.current_memory_bytes, mem_before);
}

/**
 * @brief Test TTL expiration uses ttl_expirations counter (not evictions)
 */
TEST(QueryCacheTest, TTLExpirationStats) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"abc"};

  // Insert entries
  for (int i = 0; i < 5; ++i) {
    auto key = CacheKeyGenerator::Generate("ttl_stat_" + std::to_string(i));
    cache.Insert(key, {1, 2, 3}, meta, 10.0);
  }

  auto stats_before = cache.GetStatistics();
  EXPECT_EQ(stats_before.current_entries, 5);
  EXPECT_EQ(stats_before.evictions, 0);
  EXPECT_EQ(stats_before.ttl_expirations, 0);

  // Wait for TTL to expire + RefreshLRU to clean up
  std::this_thread::sleep_for(std::chrono::milliseconds(1300));

  auto stats_after = cache.GetStatistics();
  EXPECT_EQ(stats_after.current_entries, 0);
  EXPECT_EQ(stats_after.ttl_expirations, 5);
  EXPECT_EQ(stats_after.evictions, 0) << "TTL expirations should not increment evictions counter";

  // Verify invariant still holds
  EXPECT_EQ(stats_after.total_queries, stats_after.cache_hits + stats_after.cache_misses);
}

// =============================================================================
// M4: TTL expiration statistics accuracy
// =============================================================================

/**
 * @brief Test TTL expiration is counted immediately when Lookup detects it
 *
 * ttl_expirations is incremented at Lookup detection time, not when RefreshLRU
 * later removes the entry.
 */
TEST(QueryCacheTest, M4_TTLExpirationCountedAtLookupTime) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  auto key = CacheKeyGenerator::Generate("m4_ttl_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  cache.Insert(key, {1, 2, 3}, meta, 10.0);

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));

  // Lookup should detect expiration and increment ttl_expirations immediately
  auto result = cache.Lookup(key);
  EXPECT_FALSE(result.has_value());

  // Check stats immediately after Lookup (before RefreshLRU processes it)
  auto stats = cache.GetStatistics();
  EXPECT_GE(stats.ttl_expirations, 1) << "M4: ttl_expirations should be incremented at Lookup detection time";
  EXPECT_EQ(stats.cache_misses, 1);
}

/**
 * @brief Test TTL expiration via LookupWithMetadata also counts stats
 */
TEST(QueryCacheTest, M4_TTLExpirationCountedAtLookupWithMetadataTime) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  auto key = CacheKeyGenerator::Generate("m4_ttl_meta_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"cd"};
  cache.Insert(key, {4, 5, 6}, meta, 10.0);

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));

  // LookupWithMetadata should also detect and count expiration
  QueryCache::LookupMetadata lookup_meta;
  auto result = cache.LookupWithMetadata(key, lookup_meta);
  EXPECT_FALSE(result.has_value());

  auto stats = cache.GetStatistics();
  EXPECT_GE(stats.ttl_expirations, 1) << "M4: LookupWithMetadata should also increment ttl_expirations";
}

/**
 * @brief Test no double-counting of TTL expirations between Lookup and RefreshLRU
 *
 * When Lookup detects a TTL expiration and RefreshLRU later removes the entry,
 * the ttl_expirations counter should not be incremented twice for the same entry.
 */
TEST(QueryCacheTest, M4_TTLExpirationNoDoubleCounting) {
  QueryCache cache(1024 * 1024, 0.0, 1);  // 1 second TTL

  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ef"};

  // Insert 3 entries
  auto key1 = CacheKeyGenerator::Generate("m4_dc_1");
  auto key2 = CacheKeyGenerator::Generate("m4_dc_2");
  auto key3 = CacheKeyGenerator::Generate("m4_dc_3");
  cache.Insert(key1, {1}, meta, 10.0);
  cache.Insert(key2, {2}, meta, 10.0);
  cache.Insert(key3, {3}, meta, 10.0);

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));

  // Lookup key1 and key2 (detected by Lookup, counted immediately). Looking
  // the same expired entry up again must not count it again.
  for (int i = 0; i < 3; ++i) {
    EXPECT_FALSE(cache.Lookup(key1).has_value());
  }
  EXPECT_FALSE(cache.Lookup(key2).has_value());

  // Wait for RefreshLRU to remove all 3 entries
  // key1 and key2: removed via kTTLExpiredAlreadyCounted (no re-count)
  // key3: removed via kTTLExpired (counted by RefreshLRU scan)
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.ttl_expirations, 3) << "Each expired entry should be counted exactly once: "
                                      << "2 by Lookup + 1 by RefreshLRU scan = 3 total";
  EXPECT_EQ(stats.current_entries, 0);
}

/**
 * @brief Test TTL-expired entries increment cache_misses_ttl_expired (not cache_misses_not_found)
 *
 * They are counted in the dedicated cache_misses_ttl_expired counter rather
 * than cache_misses_not_found.
 *
 * Note: The background RefreshLRU thread may remove the entry before Lookup runs,
 * causing a not_found miss instead. We use a longer TTL and check immediately
 * after expiry to minimize this race.
 */
TEST(QueryCacheTest, TTLExpiredIncrementsTTLExpiredCounter) {
  QueryCache cache(1024 * 1024, 0.0, 2);  // 2 second TTL

  auto key = CacheKeyGenerator::Generate("ttl_counter_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  cache.Insert(key, {1, 2, 3}, meta, 10.0);

  // Verify entry exists
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());

  // Wait for TTL to expire but not too long (RefreshLRU runs every 100ms)
  std::this_thread::sleep_for(std::chrono::milliseconds(2050));

  // Lookup expired entry - if Lookup detects TTL expiry, it increments
  // cache_misses_ttl_expired. If RefreshLRU already removed it, it's cache_misses_not_found.
  auto result = cache.Lookup(key);
  EXPECT_FALSE(result.has_value());

  auto stats = cache.GetStatistics();
  // Either path is a miss; the key point is that TTL-detected misses
  // go to cache_misses_ttl_expired (not cache_misses_not_found)
  EXPECT_EQ(stats.cache_misses, 1);  // Only the second Lookup is a miss
  EXPECT_GE(stats.cache_misses_ttl_expired + stats.cache_misses_not_found, 1)
      << "Expired entry should be counted as either TTL-expired or not-found";
  // If the entry was still in the map at Lookup time, it should be TTL-expired
  if (stats.cache_misses_ttl_expired > 0) {
    EXPECT_EQ(stats.cache_misses_not_found, 0)
        << "When Lookup detects TTL expiry, it should NOT increment cache_misses_not_found";
  }
}

/**
 * @brief Test that LookupWithMetadata also uses TTL-expired counter
 */
TEST(QueryCacheTest, TTLExpiredWithMetadataIncrementsTTLExpiredCounter) {
  QueryCache cache(1024 * 1024, 0.0, 2);  // 2 second TTL

  auto key = CacheKeyGenerator::Generate("ttl_meta_counter_test");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"cd"};
  cache.Insert(key, {4, 5, 6}, meta, 10.0);

  // Verify entry exists
  auto cached = cache.Lookup(key);
  ASSERT_TRUE(cached.has_value());

  // Wait for TTL to expire
  std::this_thread::sleep_for(std::chrono::milliseconds(2050));

  QueryCache::LookupMetadata lookup_meta;
  auto result = cache.LookupWithMetadata(key, lookup_meta);
  EXPECT_FALSE(result.has_value());

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.cache_misses, 1);  // Only the LookupWithMetadata miss
  if (stats.cache_misses_ttl_expired > 0) {
    EXPECT_EQ(stats.cache_misses_not_found, 0)
        << "When LookupWithMetadata detects TTL expiry, it should NOT increment cache_misses_not_found";
  }
}

/**
 * @brief An expired entry the full pending set cannot hold is counted once,
 *        by the RefreshLRU scan, not by the lookup that observed it as well.
 */
TEST(QueryCacheTest, TTLExpirationCountedOnceWhenPendingSetIsFull) {
  // Matches QueryCache::kMaxPendingKeys.
  constexpr size_t kPendingKeyCap = 10000;
  constexpr size_t kEntryCount = kPendingKeyCap + 1;
  QueryCache cache(64 * 1024 * 1024, 0.0, /*ttl_seconds=*/1, /*compression_enabled=*/true,
                   /*eviction_batch_size=*/1, /*start_background_worker=*/false);

  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  std::vector<CacheKey> keys;
  keys.reserve(kEntryCount);
  for (size_t i = 0; i < kEntryCount; ++i) {
    keys.push_back(CacheKeyGenerator::Generate("ttl-cap-" + std::to_string(i)));
    ASSERT_TRUE(cache.Insert(keys.back(), {static_cast<DocId>(i)}, meta, 1.0));
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(1100));
  for (const auto& key : keys) {
    EXPECT_FALSE(cache.Lookup(key).has_value());
  }
  EXPECT_EQ(cache.GetStatistics().ttl_expirations, kPendingKeyCap);

  for (int pass = 0; pass < 4 && cache.GetStatistics().current_entries > 0; ++pass) {
    cache.RefreshLRUForTesting();
  }
  const auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.current_entries, 0U);
  EXPECT_EQ(stats.ttl_expirations, kEntryCount);
  EXPECT_EQ(stats.cache_misses_ttl_expired, kEntryCount);
}

}  // namespace mygramdb::cache
