/**
 * @file cache_admission_test.cpp
 * @brief Admission when residents hold the memory budget or the key itself
 */

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cache/cache_key.h"
#include "cache/query_cache.h"
#include "config/config.h"

namespace mygramdb::cache {
namespace {

CacheMetadata PostsMetadata(uint64_t generation) {
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"foo"};
  metadata.entry_generation = generation;
  return metadata;
}

}  // namespace

TEST(CacheAdmissionTest, InvalidatedResidentIsReplaced) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0, /*compression_enabled=*/true);
  std::vector<CacheEntryIdentity> evicted;
  cache.SetIdentityEvictionCallback([&](const CacheEntryIdentity& identity) { evicted.push_back(identity); });
  const auto key = CacheKeyGenerator::Generate("invalidated");
  ASSERT_TRUE(cache.Insert(key, {1}, PostsMetadata(1), 1.0));
  ASSERT_TRUE(cache.MarkInvalidated({key, 1}));

  ASSERT_TRUE(cache.Insert(key, {2}, PostsMetadata(2), 1.0));

  const auto current = cache.Lookup(key);
  ASSERT_TRUE(current.has_value());
  EXPECT_EQ(*current, (std::vector<DocId>{2}));
  ASSERT_EQ(evicted.size(), 1U);
  EXPECT_EQ(evicted.front().generation, 1U);
  const auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.current_entries, 1U);
  EXPECT_EQ(stats.invalidations_deferred, 1U);
  EXPECT_EQ(stats.rejection_duplicate, 0U);
}

TEST(CacheAdmissionTest, UndecodableResidentIsReplaced) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0, /*compression_enabled=*/true);
  const auto key = CacheKeyGenerator::Generate("undecodable");
  ASSERT_TRUE(cache.Insert(key, {1}, PostsMetadata(1), 1.0));
  ASSERT_TRUE(cache.CorruptEntryForTest(key));
  ASSERT_FALSE(cache.Lookup(key).has_value());

  ASSERT_TRUE(cache.Insert(key, {2}, PostsMetadata(2), 1.0));

  const auto current = cache.Lookup(key);
  ASSERT_TRUE(current.has_value());
  EXPECT_EQ(*current, (std::vector<DocId>{2}));
  EXPECT_EQ(cache.GetStatistics().decompression_failures, 1U);
}

TEST(CacheAdmissionTest, ExpiredResidentIsReplacedAndCountedOnce) {
  for (const bool looked_up_first : {false, true}) {
    SCOPED_TRACE(looked_up_first ? "expiry seen by a lookup" : "expiry seen by the insert");
    QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/1, /*compression_enabled=*/true,
                     /*eviction_batch_size=*/10, /*start_background_worker=*/false);
    const auto key = CacheKeyGenerator::Generate("expired");
    ASSERT_TRUE(cache.Insert(key, {1}, PostsMetadata(1), 1.0));
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    if (looked_up_first) {
      ASSERT_FALSE(cache.Lookup(key).has_value());
    }

    ASSERT_TRUE(cache.Insert(key, {2}, PostsMetadata(2), 1.0));

    cache.RefreshLRUForTesting();
    const auto current = cache.Lookup(key);
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(*current, (std::vector<DocId>{2}));
    EXPECT_EQ(cache.GetStatistics().ttl_expirations, 1U);
  }
}

}  // namespace mygramdb::cache
