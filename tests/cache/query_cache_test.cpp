/**
 * @file query_cache_test.cpp
 * @brief Unit tests for QueryCache - lookup, removal, payloads and memory accounting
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
