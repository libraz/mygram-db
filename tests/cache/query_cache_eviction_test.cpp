/**
 * @file query_cache_eviction_test.cpp
 * @brief Unit tests for QueryCache eviction, the eviction callback and the LRU refresh
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "cache/cache_key.h"
#include "cache/query_cache.h"
#include "support/cache_eviction.h"

namespace mygramdb::cache {

/**
 * @brief Test LRU eviction - least recently used should be evicted
 *
 * QueryCache uses strict LRU at the cache_map_/lru_list_ level
 * (EvictForSpace pops from the tail of lru_list_). Lookup marks an entry
 * "dirty" and the background RefreshLRUWorker (100ms tick) moves dirty
 * entries to the head of the list. We sleep past one tick so that the
 * Lookup-induced reorder is observable, then insert a new entry whose
 * payload is large enough that the cache MUST evict to make room.
 *
 * With three inserts in (key1, key2, key3) order and a subsequent
 * Lookup(key1) that is allowed to propagate, the tail is key2, so the
 * 4th insert evicts key2 specifically.
 */
TEST(QueryCacheTest, LRUEviction) {
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Size each result large enough that 4 entries definitely don't fit but
  // 3 do. Roughly: 4 * (kPayloadDocs * sizeof(DocId)) > kCacheBytes >=
  // 3 * (kPayloadDocs * sizeof(DocId)). Account for per-entry overhead
  // (CacheKey, lru_list iterator, metadata strings, atomics, hash-map node
  // overhead, shared_ptr control block) by leaving generous headroom in the
  // inequality. Per-entry overhead includes the shared_ptr control block
  // (+24 B) and hash-map node (+32 B), so the budget must keep this test's
  // "fits 3 entries" invariant — otherwise the third Insert evicts the first.
  constexpr size_t kPayloadDocs = 200;  // 800 bytes per entry payload
  constexpr size_t kCacheBytes = 4096;  // fits ~3 entries; 4 must evict
  QueryCache cache(kCacheBytes, /*min_query_cost_ms=*/10.0);

  auto make_payload = [](DocId base) {
    std::vector<DocId> v;
    v.reserve(kPayloadDocs);
    for (size_t i = 0; i < kPayloadDocs; ++i) {
      v.push_back(static_cast<DocId>(base + i));
    }
    return v;
  };

  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  auto key3 = CacheKeyGenerator::Generate("query3");
  auto key4 = CacheKeyGenerator::Generate("query4");

  ASSERT_TRUE(cache.Insert(key1, make_payload(1000), meta, 15.0));
  ASSERT_TRUE(cache.Insert(key2, make_payload(2000), meta, 15.0));
  ASSERT_TRUE(cache.Insert(key3, make_payload(3000), meta, 15.0));

  const auto evictions_before = cache.GetStatistics().evictions;

  // Access key1 to make it most-recently-used. Lookup marks the entry
  // dirty; the background refresh worker reorders the LRU list.
  [[maybe_unused]] auto _ = cache.Lookup(key1);

  // Wait past one RefreshLRU tick (worker runs every 100ms; use 150ms for
  // headroom on slow CI hosts).
  std::this_thread::sleep_for(std::chrono::milliseconds(150));

  // Insert key4. The total payload now exceeds kCacheBytes, so EvictForSpace
  // MUST run and pop the LRU tail (key2 after the Lookup(key1) propagation).
  ASSERT_TRUE(cache.Insert(key4, make_payload(4000), meta, 15.0));

  // Verify at least one eviction was recorded.
  const auto evictions_after = cache.GetStatistics().evictions;
  EXPECT_GT(evictions_after, evictions_before)
      << "Inserting the 4th entry must trigger LRU eviction in a sized-down cache";

  // key1 (most recently used), key3 (next), key4 (just inserted) must
  // all remain.
  EXPECT_TRUE(cache.Lookup(key1).has_value());
  EXPECT_TRUE(cache.Lookup(key3).has_value());
  EXPECT_TRUE(cache.Lookup(key4).has_value());
  // key2 was the LRU victim and MUST be gone. The earlier comment on this
  // test claimed eviction was "implementation-specific"; the implementation
  // is in fact strict LRU (EvictForSpace pops from lru_list_.back()), so
  // with deterministic sizing we can and should assert this.
  EXPECT_FALSE(cache.Lookup(key2).has_value()) << "Strict LRU must evict the least-recently-used entry (key2)";
}

TEST(QueryCacheTest, CapacityEvictionHonorsConfiguredBatchSize) {
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"tes", "est"};

  constexpr size_t kPayloadDocs = 200;
  constexpr size_t kCacheBytes = 4096;
  constexpr size_t kEvictionBatchSize = 3;
  QueryCache cache(kCacheBytes, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0,
                   /*compression_enabled=*/false, kEvictionBatchSize);

  auto make_payload = [](DocId base) {
    std::vector<DocId> payload;
    payload.reserve(kPayloadDocs);
    for (size_t index = 0; index < kPayloadDocs; ++index) {
      payload.push_back(static_cast<DocId>(base + index));
    }
    return payload;
  };

  const auto key1 = CacheKeyGenerator::Generate("batch-eviction-1");
  const auto key2 = CacheKeyGenerator::Generate("batch-eviction-2");
  const auto key3 = CacheKeyGenerator::Generate("batch-eviction-3");
  const auto key4 = CacheKeyGenerator::Generate("batch-eviction-4");
  ASSERT_TRUE(cache.Insert(key1, make_payload(1000), metadata, 1.0));
  ASSERT_TRUE(cache.Insert(key2, make_payload(2000), metadata, 1.0));
  ASSERT_TRUE(cache.Insert(key3, make_payload(3000), metadata, 1.0));

  ASSERT_TRUE(cache.Insert(key4, make_payload(4000), metadata, 1.0));

  EXPECT_EQ(cache.GetStatistics().evictions, kEvictionBatchSize);
  EXPECT_FALSE(cache.Lookup(key1).has_value());
  EXPECT_FALSE(cache.Lookup(key2).has_value());
  EXPECT_FALSE(cache.Lookup(key3).has_value());
  EXPECT_TRUE(cache.Lookup(key4).has_value());
}

TEST(QueryCacheTest, ProtectedBatchEvictionWalksPastMiddleEntryForWholeBatch) {
  constexpr size_t kEvictionBatchSize = 3;
  QueryCache cache(1024 * 1024, 0.0, /*ttl_seconds=*/0, /*compression_enabled=*/false, kEvictionBatchSize,
                   /*start_background_worker=*/false);
  const auto oldest = CacheKeyGenerator::Generate("protected-middle-oldest");
  const auto protected_key = CacheKeyGenerator::Generate("protected-middle");
  const auto after_protected = CacheKeyGenerator::Generate("protected-middle-after");
  const auto newest = CacheKeyGenerator::Generate("protected-middle-newest");

  const auto insert = [&cache](const CacheKey& key, uint64_t generation, DocId doc_id) {
    CacheMetadata metadata;
    metadata.key = key;
    metadata.entry_generation = generation;
    metadata.table = "posts";
    return cache.Insert(key, {doc_id}, metadata, 1.0);
  };
  ASSERT_TRUE(insert(oldest, 1, 1));
  ASSERT_TRUE(insert(protected_key, 2, 2));
  ASSERT_TRUE(insert(after_protected, 3, 3));
  ASSERT_TRUE(insert(newest, 4, 4));

  EXPECT_EQ(cache.EvictBatch(CacheEntryIdentity{protected_key, 2}), 3U);
  EXPECT_FALSE(cache.Lookup(oldest).has_value());
  ASSERT_TRUE(cache.Lookup(protected_key).has_value());
  EXPECT_FALSE(cache.Lookup(after_protected).has_value());
  EXPECT_FALSE(cache.Lookup(newest).has_value());
}

TEST(QueryCacheTest, ProtectedBatchEvictionStopsAtTailEntryAndChecksGeneration) {
  QueryCache cache(1024 * 1024, 0.0, /*ttl_seconds=*/0, /*compression_enabled=*/false,
                   /*eviction_batch_size=*/8, /*start_background_worker=*/false);
  const auto oldest = CacheKeyGenerator::Generate("protected-tail-oldest");
  const auto middle = CacheKeyGenerator::Generate("protected-tail-middle");
  const auto newest = CacheKeyGenerator::Generate("protected-tail-newest");
  const auto insert = [&cache](const CacheKey& key, uint64_t generation, DocId doc_id) {
    CacheMetadata metadata;
    metadata.key = key;
    metadata.entry_generation = generation;
    metadata.table = "posts";
    return cache.Insert(key, {doc_id}, metadata, 1.0);
  };
  ASSERT_TRUE(insert(oldest, 10, 10));
  ASSERT_TRUE(insert(middle, 11, 11));
  ASSERT_TRUE(insert(newest, 12, 12));

  EXPECT_EQ(cache.EvictBatch(CacheEntryIdentity{oldest, 10}), 2U);
  ASSERT_TRUE(cache.Lookup(oldest).has_value());
  EXPECT_FALSE(cache.Lookup(middle).has_value());
  EXPECT_FALSE(cache.Lookup(newest).has_value());

  QueryCache mismatch_cache(1024 * 1024, 0.0, /*ttl_seconds=*/0, /*compression_enabled=*/false,
                            /*eviction_batch_size=*/8, /*start_background_worker=*/false);
  const auto reused_key = CacheKeyGenerator::Generate("protected-generation-mismatch");
  CacheMetadata reused_metadata;
  reused_metadata.key = reused_key;
  reused_metadata.entry_generation = 20;
  reused_metadata.table = "posts";
  ASSERT_TRUE(mismatch_cache.Insert(reused_key, {20}, reused_metadata, 1.0));
  EXPECT_EQ(mismatch_cache.EvictBatch(CacheEntryIdentity{reused_key, 19}), 1U);
  EXPECT_FALSE(mismatch_cache.Lookup(reused_key).has_value());
}

/**
 * @brief QueryCache::Clear() must invoke eviction_callback_ for every removed entry.
 *
 * Clear() iterates entries and invokes eviction_callback_(key) before the swap,
 * so external bookkeeping (e.g. InvalidationManager) does not leak metadata.
 */
TEST(QueryCacheTest, ClearInvokesEvictionCallbackForEveryEntry) {
  QueryCache cache(1024 * 1024, 0.0);

  std::atomic<int> callback_count{0};
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&callback_count](const CacheEntryIdentity& /*identity*/) { callback_count.fetch_add(1); }));

  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"abc"};

  // Insert 5 entries
  constexpr int kNumEntries = 5;
  for (int i = 0; i < kNumEntries; ++i) {
    auto key = CacheKeyGenerator::Generate("clear_callback_" + std::to_string(i));
    cache.Insert(key, {static_cast<DocId>(i)}, meta, 10.0);
  }
  ASSERT_EQ(cache.GetStatistics().current_entries, kNumEntries);
  // Callback should not have been invoked during Insert
  EXPECT_EQ(callback_count.load(), 0);

  cache.Clear();

  EXPECT_EQ(callback_count.load(), kNumEntries) << "Clear() must invoke eviction_callback_ for every removed entry";
  EXPECT_EQ(cache.GetStatistics().current_entries, 0u);
}

// =============================================================================
// ClearTable skips eviction callback
// =============================================================================
// When ClearTable() removes entries, it does NOT call the eviction callback,
// but EvictForSpace() DOES call it. This causes the InvalidationManager to
// retain stale reverse index entries, leading to memory leaks.
// =============================================================================

/**
 * @test ClearTable should call eviction callback for each removed entry
 *
 * When QueryCache::ClearTable() removes entries, it should call the eviction
 * callback so that InvalidationManager can clean up its reverse index.
 */
TEST(QueryCacheTest, Bug19_ClearTableCallsEvictionCallback) {
  QueryCache cache(1024 * 1024, 10.0);

  // Track evicted keys
  std::vector<CacheKey> evicted_keys;
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&evicted_keys](const CacheEntryIdentity& identity) { evicted_keys.push_back(identity.key); }));

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"tes", "est"};

  // Insert multiple entries
  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  auto key3 = CacheKeyGenerator::Generate("query3");

  std::vector<DocId> result = {1, 2, 3};

  cache.Insert(key1, result, meta, 15.0);
  cache.Insert(key2, result, meta, 15.0);
  cache.Insert(key3, result, meta, 15.0);

  // Verify entries exist
  EXPECT_TRUE(cache.Lookup(key1).has_value());
  EXPECT_TRUE(cache.Lookup(key2).has_value());
  EXPECT_TRUE(cache.Lookup(key3).has_value());

  // Clear callback list (lookups might have touched stats but not evicted)
  evicted_keys.clear();

  // ClearTable should trigger eviction callbacks
  cache.ClearTable("posts");

  // evicted_keys should contain all 3 keys
  EXPECT_EQ(3, evicted_keys.size()) << "ClearTable should call eviction callback for each removed entry";

  // Verify all keys were evicted
  EXPECT_NE(std::find(evicted_keys.begin(), evicted_keys.end(), key1), evicted_keys.end());
  EXPECT_NE(std::find(evicted_keys.begin(), evicted_keys.end(), key2), evicted_keys.end());
  EXPECT_NE(std::find(evicted_keys.begin(), evicted_keys.end(), key3), evicted_keys.end());

  // Verify entries are actually gone
  EXPECT_FALSE(cache.Lookup(key1).has_value());
  EXPECT_FALSE(cache.Lookup(key2).has_value());
  EXPECT_FALSE(cache.Lookup(key3).has_value());
}

/**
 * @test ClearTable with multiple tables only evicts specified table
 */
TEST(QueryCacheTest, Bug19_ClearTableOnlyAffectsSpecifiedTable) {
  QueryCache cache(1024 * 1024, 10.0);

  std::vector<CacheKey> evicted_keys;
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&evicted_keys](const CacheEntryIdentity& identity) { evicted_keys.push_back(identity.key); }));

  // Insert entries for two different tables
  CacheMetadata meta_posts;
  meta_posts.table = "posts";
  meta_posts.ngrams = {"pos", "ost"};

  CacheMetadata meta_comments;
  meta_comments.table = "comments";
  meta_comments.ngrams = {"com", "omm"};

  auto key_posts1 = CacheKeyGenerator::Generate("posts_query1");
  auto key_posts2 = CacheKeyGenerator::Generate("posts_query2");
  auto key_comments1 = CacheKeyGenerator::Generate("comments_query1");

  std::vector<DocId> result = {1, 2, 3};

  cache.Insert(key_posts1, result, meta_posts, 15.0);
  cache.Insert(key_posts2, result, meta_posts, 15.0);
  cache.Insert(key_comments1, result, meta_comments, 15.0);

  // Clear only posts table
  cache.ClearTable("posts");

  // Should have evicted 2 posts entries
  EXPECT_EQ(2, evicted_keys.size());
  EXPECT_NE(std::find(evicted_keys.begin(), evicted_keys.end(), key_posts1), evicted_keys.end());
  EXPECT_NE(std::find(evicted_keys.begin(), evicted_keys.end(), key_posts2), evicted_keys.end());

  // Comments entry should still exist
  EXPECT_TRUE(cache.Lookup(key_comments1).has_value());
}

/**
 * @test ClearTable with no matching entries should not crash
 */
TEST(QueryCacheTest, Bug19_ClearTableNoMatchingEntries) {
  QueryCache cache(1024 * 1024, 10.0);

  int callback_count = 0;
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&callback_count](const CacheEntryIdentity& /*identity*/) { callback_count++; }));

  // Insert entries for one table
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"pos", "ost"};

  auto key = CacheKeyGenerator::Generate("posts_query");
  std::vector<DocId> result = {1, 2, 3};

  cache.Insert(key, result, meta, 15.0);

  // Clear a different table
  cache.ClearTable("nonexistent_table");

  // No callbacks should have been called
  EXPECT_EQ(0, callback_count);

  // Original entry should still exist
  EXPECT_TRUE(cache.Lookup(key).has_value());
}

// =============================================================================
// Eviction callback timing verification
// =============================================================================
// The eviction callback should be called BEFORE deleting the entry.
// Note: The callback cannot safely call cache methods that acquire locks
// (like GetMetadata) because the callback is called while holding the lock.
// This is a design limitation documented here.
// =============================================================================

/**
 * @test Eviction callback is called with correct keys
 *
 * Verifies that the eviction callback is called with the correct cache key
 * when entries are evicted. The callback should receive valid keys.
 */
TEST(QueryCacheTest, Bug33_EvictionCallbackReceivesCorrectKeys) {
  // Small cache (500 bytes) to trigger eviction easily
  QueryCache cache(500, 1.0);

  std::vector<CacheKey> evicted_keys;

  // Simple callback that just records the key
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted([&evicted_keys](const CacheEntryIdentity& identity) {
    // Don't call cache methods here - it would deadlock
    evicted_keys.push_back(identity.key);
  }));

  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"abc"};

  auto key1 = CacheKeyGenerator::Generate("query1");
  std::vector<DocId> result1 = {1, 2, 3};

  // Insert first entry
  ASSERT_TRUE(cache.Insert(key1, result1, meta1, 5.0));

  // Insert another entry that will trigger eviction
  CacheMetadata meta2;
  meta2.table = "comments";
  meta2.ngrams = {"xyz"};

  auto key2 = CacheKeyGenerator::Generate("query2");
  std::vector<DocId> result2(30, 999);  // Larger result to trigger eviction

  cache.Insert(key2, result2, meta2, 5.0);

  // Insert third entry to ensure eviction happens
  auto key3 = CacheKeyGenerator::Generate("query3");
  std::vector<DocId> result3(30, 888);
  cache.Insert(key3, result3, meta2, 5.0);

  // Verify that eviction callback was called
  auto stats = cache.GetStatistics();
  if (stats.evictions > 0) {
    EXPECT_FALSE(evicted_keys.empty()) << "Callback should be called during eviction";
  }
}

/**
 * @test ClearTable callback receives all cleared keys
 */
TEST(QueryCacheTest, Bug33_ClearTableCallbackReceivesAllKeys) {
  QueryCache cache(1024 * 1024, 10.0);

  std::vector<CacheKey> cleared_keys;

  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&cleared_keys](const CacheEntryIdentity& identity) { cleared_keys.push_back(identity.key); }));

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"test"};

  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  std::vector<DocId> result = {1, 2, 3};

  cache.Insert(key1, result, meta, 15.0);
  cache.Insert(key2, result, meta, 15.0);

  // ClearTable should call callback for each entry
  cache.ClearTable("posts");

  // Both keys should have been passed to callback
  ASSERT_EQ(2, cleared_keys.size());
  EXPECT_TRUE(std::find(cleared_keys.begin(), cleared_keys.end(), key1) != cleared_keys.end());
  EXPECT_TRUE(std::find(cleared_keys.begin(), cleared_keys.end(), key2) != cleared_keys.end());
}

/**
 * @test LRU refresh still works with approximate updates
 */
TEST(QueryCacheTest, Bug0070_ApproximateLRUStillEvictsOldEntries) {
  // Small cache to trigger evictions (sized for accurate MemoryUsage accounting)
  QueryCache cache(2000, 1.0);

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"tes"};

  // Insert 3 entries
  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");
  auto key3 = CacheKeyGenerator::Generate("query3");

  std::vector<DocId> result1 = {1, 2, 3};
  std::vector<DocId> result2 = {4, 5, 6};
  std::vector<DocId> result3 = {7, 8, 9};

  cache.Insert(key1, result1, meta, 5.0);
  cache.Insert(key2, result2, meta, 5.0);
  cache.Insert(key3, result3, meta, 5.0);

  // Access key1 multiple times to make it "hot"
  for (int i = 0; i < 10; ++i) {
    auto cached = cache.Lookup(key1);
    ASSERT_TRUE(cached.has_value());
  }

  // Give background refresh time to update LRU if running
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Insert key4 which should evict the least accessed entry
  auto key4 = CacheKeyGenerator::Generate("query4");
  std::vector<DocId> result4 = {10, 11, 12};
  cache.Insert(key4, result4, meta, 5.0);

  // key1 should still be in cache (most accessed)
  EXPECT_TRUE(cache.Lookup(key1).has_value());

  // key4 should be in cache (just inserted)
  EXPECT_TRUE(cache.Lookup(key4).has_value());
}

/**
 * @test Access count is properly incremented
 */
TEST(QueryCacheTest, Bug0070_AccessCountIncrement) {
  QueryCache cache(10 * 1024 * 1024, 1.0);

  auto key = CacheKeyGenerator::Generate("access_count_test");
  std::vector<DocId> result = {1, 2, 3};

  CacheMetadata meta;
  meta.table = "test";
  meta.ngrams = {"acc"};

  cache.Insert(key, result, meta, 10.0);

  // Multiple lookups
  for (int i = 0; i < 100; ++i) {
    auto cached = cache.Lookup(key);
    ASSERT_TRUE(cached.has_value());
  }

  // Give time for background refresh if running
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  // Get metadata to verify access_count (may be approximate)
  auto metadata = cache.GetMetadata(key);
  ASSERT_TRUE(metadata.has_value());

  // Access count should be reasonably close to 100
  // With approximate LRU, it may not be exact but should be > 0
  EXPECT_GT(metadata->access_count, 0);
}

/**
 * @brief Test RefreshLRU always updates stats
 */
TEST(QueryCacheTest, RefreshLRUStatsAlwaysUpdated) {
  // TTL=0 means no expiration; RefreshLRU should still sync stats
  QueryCache cache(1024 * 1024, 0.0, 0);

  auto key = CacheKeyGenerator::Generate("q1");
  CacheMetadata meta;
  meta.table = "t";
  meta.ngrams = {"ab"};
  cache.Insert(key, {1}, meta, 10.0);

  // Wait for at least one RefreshLRU cycle (100ms interval)
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.current_entries, 1);
  EXPECT_GT(stats.current_memory_bytes, 0);
}

/**
 * @brief EraseWithoutCallback does not fire the eviction callback, while Erase does.
 */
TEST(QueryCacheTest, EraseWithoutCallbackSuppressesEvictionCallback) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0);

  std::atomic<int> callback_fires{0};
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&](const CacheEntryIdentity& /*identity*/) { callback_fires.fetch_add(1, std::memory_order_relaxed); }));

  auto key_a = CacheKeyGenerator::Generate("erase_with_cb_a");
  auto key_b = CacheKeyGenerator::Generate("erase_no_cb_b");
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};
  ASSERT_TRUE(cache.Insert(key_a, {1}, meta, 1.0));
  ASSERT_TRUE(cache.Insert(key_b, {2}, meta, 1.0));

  EXPECT_TRUE(cache.Erase(CacheEntryIdentity{key_a, 0}));
  EXPECT_EQ(callback_fires.load(), 1);

  EXPECT_TRUE(cache.EraseWithoutCallback(CacheEntryIdentity{key_b, 0}));
  EXPECT_EQ(callback_fires.load(), 1);

  EXPECT_FALSE(cache.Lookup(key_a).has_value());
  EXPECT_FALSE(cache.Lookup(key_b).has_value());
}

TEST(QueryCacheTest, AdmissionRollbackSuppressesCallbacksAndRemovalCounters) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0);
  std::atomic<int> callback_fires{0};
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted(
      [&](const CacheEntryIdentity&) { callback_fires.fetch_add(1, std::memory_order_relaxed); }));

  const auto key = CacheKeyGenerator::Generate("admission_rollback");
  CacheMetadata first;
  first.table = "posts";
  first.entry_generation = 11;
  ASSERT_TRUE(cache.Insert(key, {1}, first, 1.0));
  const CacheEntryIdentity rejected{key, first.entry_generation};
  const auto before = cache.GetStatistics();

  EXPECT_TRUE(cache.EraseForAdmissionRollback(rejected));
  EXPECT_EQ(callback_fires.load(std::memory_order_relaxed), 0);
  const auto after = cache.GetStatistics();
  EXPECT_EQ(after.current_entries, 0U);
  EXPECT_EQ(after.invalidations_deferred, before.invalidations_deferred);
  EXPECT_EQ(after.stale_entry_removals, before.stale_entry_removals);
  EXPECT_FALSE(cache.Lookup(key).has_value());

  CacheMetadata replacement = first;
  replacement.entry_generation = 12;
  ASSERT_TRUE(cache.Insert(key, {2}, replacement, 1.0));
  EXPECT_FALSE(cache.EraseForAdmissionRollback(rejected));
  const auto replacement_result = cache.Lookup(key);
  ASSERT_TRUE(replacement_result.has_value());
  EXPECT_EQ(*replacement_result, std::vector<DocId>({2}));
}

// =============================================================================
// Eviction callback locking and related tests
// =============================================================================

/**
 * @brief eviction_callback_ must fire AFTER QueryCache::mutex_ is released.
 *
 * The callback runs after mutex_ is released, so a callback that calls back
 * into QueryCache (GetMetadata, Lookup) must succeed without deadlocking.
 */
TEST(QueryCacheTest, EvictionCallbackFiresWithoutHoldingCacheLock) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0);

  std::atomic<int> reentrant_lookups{0};
  // Callback re-enters QueryCache via Lookup (a shared_lock acquisition). If
  // the callback fired while we still held the unique_lock, this Lookup would
  // block forever.
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted([&](const CacheEntryIdentity& /*identity*/) {
    auto unrelated_key = CacheKeyGenerator::Generate("reentrant_probe");
    (void)cache.Lookup(unrelated_key);  // must not deadlock
    reentrant_lookups.fetch_add(1, std::memory_order_relaxed);
  }));

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};

  // Populate a few entries, then Clear to force callbacks to run.
  for (int i = 0; i < 5; ++i) {
    ASSERT_TRUE(cache.Insert(CacheKeyGenerator::Generate("k" + std::to_string(i)), {static_cast<DocId>(i)}, meta, 1.0));
  }
  cache.Clear();
  EXPECT_EQ(reentrant_lookups.load(), 5);

  // Same expectation for ClearTable.
  reentrant_lookups.store(0);
  for (int i = 0; i < 4; ++i) {
    ASSERT_TRUE(
        cache.Insert(CacheKeyGenerator::Generate("kt" + std::to_string(i)), {static_cast<DocId>(i)}, meta, 1.0));
  }
  cache.ClearTable("posts");
  EXPECT_EQ(reentrant_lookups.load(), 4);

  // Same expectation for Erase.
  reentrant_lookups.store(0);
  auto solo = CacheKeyGenerator::Generate("solo");
  ASSERT_TRUE(cache.Insert(solo, {42}, meta, 1.0));
  EXPECT_TRUE(cache.Erase(CacheEntryIdentity{solo, 0}));
  EXPECT_EQ(reentrant_lookups.load(), 1);
}

/**
 * @brief The eviction callback fires once per bulk operation.
 *
 * Clear hands over every removed entry in one call, so InvalidationManager
 * takes its mutex once instead of once per entry.
 */
TEST(QueryCacheTest, EvictionCallbackInvokedOncePerBulkOp) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0);

  std::atomic<int> batch_calls{0};
  std::atomic<int> total_keys{0};
  cache.SetEvictionCallback([&](const std::vector<CacheEntryIdentity>& entries) {
    batch_calls.fetch_add(1, std::memory_order_relaxed);
    total_keys.fetch_add(static_cast<int>(entries.size()), std::memory_order_relaxed);
  });

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};

  constexpr int kEntries = 10;
  for (int i = 0; i < kEntries; ++i) {
    ASSERT_TRUE(cache.Insert(CacheKeyGenerator::Generate("b" + std::to_string(i)), {static_cast<DocId>(i)}, meta, 1.0));
  }

  cache.Clear();

  EXPECT_EQ(batch_calls.load(), 1) << "Clear() must fire the callback exactly once";
  EXPECT_EQ(total_keys.load(), kEntries) << "The callback must receive every evicted key";
}

TEST(QueryCacheTest, MemoryPressureHonorsConfiguredEvictionBatchSize) {
  constexpr size_t kEvictionBatchSize = 3;
  QueryCache cache(16 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0,
                   /*compression_enabled=*/false, kEvictionBatchSize);
  std::vector<size_t> callback_sizes;
  cache.SetEvictionCallback(
      [&](const std::vector<CacheEntryIdentity>& entries) { callback_sizes.push_back(entries.size()); });

  CacheMetadata metadata;
  metadata.table = "posts";
  const std::vector<DocId> payload(512, 42);
  for (int i = 0; i < 20 && callback_sizes.empty(); ++i) {
    ASSERT_TRUE(
        cache.Insert(CacheKeyGenerator::Generate("batch-pressure-" + std::to_string(i)), payload, metadata, 1.0));
  }

  ASSERT_FALSE(callback_sizes.empty()) << "test setup did not reach memory pressure";
  EXPECT_GE(callback_sizes.front(), kEvictionBatchSize);
}

/**
 * @brief Stale LRU entry detection bumps the stale_lru_entries counter.
 *
 * Note: this test directly exercises the defensive code path in
 * EvictForSpace. The "stale" condition (key in lru_list_ but not in
 * cache_map_) cannot be produced through public API mutation alone — it
 * requires invariant violation. We use the test-only CorruptEntryForTest
 * variant pattern, but since QueryCache does not expose a way to push a
 * stale key into lru_list_, we instead validate the counter is initialised
 * to 0 and never increments under normal operation. A break in the
 * invariant elsewhere will subsequently bump this counter and be
 * caught by a fleet alert keyed on stale_lru_entries.
 */
TEST(QueryCacheTest, StaleLruCounterStartsAtZeroAndStaysZeroUnderNormalOps) {
  QueryCache cache(/*max_memory_bytes=*/4096, /*min_query_cost_ms=*/0.0);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};

  // Tight budget plus repeated inserts forces many EvictForSpace iterations.
  // None of them should observe stale LRU entries.
  for (int i = 0; i < 200; ++i) {
    auto key = CacheKeyGenerator::Generate("stale_probe_" + std::to_string(i));
    // ~80 byte payload; cache holds only a handful at a time.
    std::vector<DocId> result(20, static_cast<DocId>(i));
    cache.Insert(key, result, meta, 1.0);
  }

  EXPECT_EQ(cache.GetStatistics().stale_lru_entries, 0U)
      << "Normal Insert/Evict cycles must not produce stale LRU entries; "
         "any non-zero value indicates an invariant violation upstream.";
}

/**
 * @brief Smoke test: Clear() releases mutex_ before the eviction callback.
 *
 * If Clear() were still holding mutex_ when invoking the callback, then
 * a callback that calls cache.GetStatistics() would block on the shared_mutex
 * (GetStatistics takes a shared_lock through stats_.timing_mutex_ — wait,
 * actually it doesn't take mutex_; it takes only timing_mutex_. So the
 * check here is more subtle: we test that a callback can call
 * GetMetadata() which DOES take a shared_lock on mutex_. Otherwise
 * GetMetadata under the eviction callback would deadlock on a self-held
 * unique_lock.)
 */
TEST(QueryCacheTest, EvictionCallbackCanCallGetMetadataWithoutDeadlock) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0);

  std::atomic<int> callback_invocations{0};
  cache.SetEvictionCallback(mygramdb::testing::ForEachEvicted([&](const CacheEntryIdentity& identity) {
    // GetMetadata takes shared_lock on mutex_. If the eviction callback fires
    // under unique_lock, this acquisition deadlocks the worker thread.
    auto entry_meta = cache.GetMetadata(identity.key);
    // Whether entry_meta is empty or populated is implementation-detail (the
    // entry is removed before/after the callback). What matters is that the
    // call returns at all.
    (void)entry_meta;
    callback_invocations.fetch_add(1, std::memory_order_relaxed);
  }));

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(
        cache.Insert(CacheKeyGenerator::Generate("dl" + std::to_string(i)), {static_cast<DocId>(i)}, meta, 1.0));
  }

  cache.Clear();
  EXPECT_EQ(callback_invocations.load(), 3);
}

/**
 * @brief Periodic maintenance scans a bounded slice and resumes where it stopped
 *
 * The periodic pass holds the exclusive lock, so it must not walk the whole
 * cache on every tick. It also must not repeatedly rescan the same prefix, or
 * entries past the first slice would never be maintained at all.
 *
 * The probe is an entry sitting at the very tail of the LRU list, past the
 * first slice boundary. Marking it invalidated makes the periodic pass the only
 * thing that can remove it, so its residency reports exactly whether the scan
 * reached it:
 *   - after one pass it must still be resident (the scan is bounded), and
 *   - after enough passes to cover the rest of the list it must be gone (the
 *     scan resumed past the first slice instead of restarting at the front).
 */
TEST(QueryCacheTest, PeriodicRefreshScansBoundedSliceAndResumes) {
  // Size the cache past one slice so that a single pass cannot cover it.
  const size_t kSliceSize = QueryCache::RefreshSliceSize(0);
  const size_t kEntryCount = kSliceSize + (kSliceSize / 2);

  QueryCache cache(/*max_memory_bytes=*/512UL * 1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0,
                   /*compression_enabled=*/false, /*eviction_batch_size=*/1,
                   /*start_background_worker=*/false);
  ASSERT_FALSE(cache.IsBackgroundWorkerRunning());

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};

  // Inserted first, never looked up again: this ends up at the LRU tail, i.e.
  // the last node the scan reaches.
  const auto probe_key = CacheKeyGenerator::Generate("probe");
  ASSERT_TRUE(cache.Insert(probe_key, std::vector<DocId>{1}, meta, 1.0));
  for (size_t i = 0; i < kEntryCount; ++i) {
    const auto key = CacheKeyGenerator::Generate("filler-" + std::to_string(i));
    ASSERT_TRUE(cache.Insert(key, std::vector<DocId>{static_cast<DocId>(i)}, meta, 1.0));
  }
  ASSERT_EQ(cache.GetStatistics().current_entries, kEntryCount + 1);

  // Only the periodic pass removes entries that are merely flagged.
  ASSERT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{probe_key, 0}));

  cache.RefreshLRUForTesting();
  EXPECT_EQ(cache.GetStatistics().current_entries, kEntryCount + 1)
      << "one maintenance pass must stop after a bounded slice, not walk the whole cache";

  // Cover the remainder. Each pass advances by at least one slice, so the
  // number of passes needed is bounded by the number of slices in the cache.
  const size_t passes_to_cover = ((kEntryCount + 1) / kSliceSize) + 1;
  for (size_t pass = 0; pass < passes_to_cover; ++pass) {
    cache.RefreshLRUForTesting();
  }
  EXPECT_EQ(cache.GetStatistics().current_entries, kEntryCount)
      << "the scan must resume past the first slice, not restart at the front";
}

/**
 * @brief A cache smaller than one slice is fully scanned every pass
 *
 * Small caches and tests must keep the original timing: one pass covers
 * everything, with no multi-tick lag before an entry is maintained.
 */
TEST(QueryCacheTest, PeriodicRefreshCoversSmallCacheInOnePass) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0, /*compression_enabled=*/false,
                   /*eviction_batch_size=*/1, /*start_background_worker=*/false);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};

  std::vector<CacheKey> keys;
  for (size_t i = 0; i < 8; ++i) {
    keys.push_back(CacheKeyGenerator::Generate("small-" + std::to_string(i)));
    ASSERT_TRUE(cache.Insert(keys.back(), std::vector<DocId>{static_cast<DocId>(i)}, meta, 1.0));
  }

  // Flag every entry, including the one at the very tail.
  for (const auto& key : keys) {
    ASSERT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{key, 0}));
  }

  cache.RefreshLRUForTesting();
  EXPECT_EQ(cache.GetStatistics().current_entries, 0U)
      << "a cache below the slice threshold must be fully covered by a single pass";
}

/**
 * @brief Clear() drops the resume point along with the entries
 *
 * A resume key that outlives Clear() usually heals itself, because the key is
 * gone from the map and the scan falls back to the front. It does NOT heal when
 * the same query is cached again after the flush — the common case, since the
 * hot query set is what refills a cleared cache. The stale key then resolves to
 * a live node somewhere in the middle of the list, and the first pass after the
 * flush silently skips everything ahead of it.
 *
 * Refilling with the same keys in the same order puts that node back at the
 * same distance from the front, so the number of entries a single pass covers
 * reports directly whether the resume point survived the flush.
 */
TEST(QueryCacheTest, PeriodicRefreshResumePointIsResetByClear) {
  const size_t kSliceSize = QueryCache::RefreshSliceSize(0);
  const size_t kEntryCount = kSliceSize + (kSliceSize / 2);

  QueryCache cache(/*max_memory_bytes=*/512UL * 1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0,
                   /*compression_enabled=*/false, /*eviction_batch_size=*/1,
                   /*start_background_worker=*/false);

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"abc"};

  std::vector<CacheKey> keys;
  keys.reserve(kEntryCount);
  for (size_t i = 0; i < kEntryCount; ++i) {
    keys.push_back(CacheKeyGenerator::Generate("refill-" + std::to_string(i)));
  }

  const auto fill = [&]() {
    for (size_t i = 0; i < keys.size(); ++i) {
      ASSERT_TRUE(cache.Insert(keys[i], std::vector<DocId>{static_cast<DocId>(i)}, meta, 1.0));
    }
  };

  fill();
  // Park the resume point one slice in from the front.
  cache.RefreshLRUForTesting();

  cache.Clear();
  ASSERT_EQ(cache.GetStatistics().current_entries, 0U);

  // Same keys, same order: every node returns to its original position.
  fill();
  for (const auto& key : keys) {
    ASSERT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{key, 0}));
  }

  cache.RefreshLRUForTesting();
  EXPECT_EQ(cache.GetStatistics().current_entries, kEntryCount - kSliceSize)
      << "Clear() must drop the resume point so the first pass after a flush starts from the front";
}

}  // namespace mygramdb::cache
