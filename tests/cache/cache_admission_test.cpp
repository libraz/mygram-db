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
#include "cache/cache_manager.h"
#include "cache/query_cache.h"
#include "config/config.h"
#include "query/query_normalizer.h"
#include "query/query_parser.h"
#include "support/cache_eviction.h"

namespace mygramdb::cache {
namespace {

query::Query CanonicalQuery(const std::string& search_text) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "posts";
  query.search_text = search_text;
  query.limit = 100;
  const std::string normalized = QueryNormalizer::Normalize(query);
  const CacheKey key = CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;
  return query;
}

std::vector<std::string> LongNgrams(int query_id) {
  std::vector<std::string> ngrams;
  for (int n = 0; n < 64; ++n) {
    ngrams.push_back("q" + std::to_string(query_id) + "_" + std::to_string(n) + std::string(64, 'x'));
  }
  return ngrams;
}

CacheMetadata PostsMetadata(uint64_t generation) {
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"foo"};
  metadata.entry_generation = generation;
  return metadata;
}

}  // namespace

TEST(CacheAdmissionTest, FullCacheKeepsAdmittingThroughPendingInserts) {
  // The space left when the cache fills depends on the budget; sweeping it covers
  // gaps too small for a pending registration as well as larger ones.
  for (size_t budget = 256 * 1024; budget < 288 * 1024; budget += 1024) {
    SCOPED_TRACE(budget);
    config::CacheConfig config;
    config.enabled = true;
    config.max_memory_bytes = budget;
    config.min_query_cost_ms = 0.0;
    config.ttl_seconds = 0;
    CacheManager manager(config, {{"posts", NgramConfig{3, 2, true}}});

    for (int id = 0; id < 60; ++id) {
      const auto query = CanonicalQuery("query " + std::to_string(id));
      auto pending = manager.BeginInsert(query, LongNgrams(id), 3, 2, true);
      ASSERT_TRUE(pending.has_value()) << "query " << id << " was refused instead of evicting the oldest entries";
      ASSERT_TRUE(manager.InsertIfPending(std::move(*pending), query, {1, 2, 3}, 1.0)) << "query " << id;
      ASSERT_TRUE(manager.Lookup(query).has_value()) << "query " << id;
    }

    const auto stats = manager.GetStatistics();
    EXPECT_GT(stats.evictions, 0U);
    EXPECT_EQ(stats.rejection_memory_budget, 0U);
    EXPECT_LE(stats.accounted_memory_bytes, stats.max_memory_bytes);
  }
}

TEST(CacheAdmissionTest, InvalidatedResidentIsReplaced) {
  QueryCache cache(1024 * 1024, /*min_query_cost_ms=*/0.0, /*ttl_seconds=*/0, /*compression_enabled=*/true);
  std::vector<CacheEntryIdentity> evicted;
  cache.SetEvictionCallback(
      mygramdb::testing::ForEachEvicted([&](const CacheEntryIdentity& identity) { evicted.push_back(identity); }));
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

TEST(CacheAdmissionTest, EntryInvalidatedAgainBeforeItIsErasedCountsOnce) {
  QueryCache cache(1024 * 1024, 0.0, /*ttl_seconds=*/0, /*compression_enabled=*/true, 1,
                   /*start_background_worker=*/false);
  const auto key = CacheKeyGenerator::Generate("written_twice");
  ASSERT_TRUE(cache.Insert(key, {1}, PostsMetadata(1), 1.0));

  // Two row events reach the entry before the deferred erase does.
  EXPECT_TRUE(cache.MarkInvalidated({key, 1}));
  EXPECT_TRUE(cache.MarkInvalidated({key, 1}));
  EXPECT_TRUE(cache.EraseWithoutCallback({key, 1}));

  const auto stats = cache.GetStatistics();
  EXPECT_EQ(stats.invalidations_immediate, 1U);
  EXPECT_EQ(stats.invalidations_deferred, 1U);
}

TEST(CacheAdmissionTest, ResultComputedBeforeADisabledWindowIsNotAdmittedAfterIt) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 1024 * 1024;
  config.min_query_cost_ms = 0.0;
  CacheManager manager(config, {});
  const auto query = CanonicalQuery("foo");
  auto pending = manager.BeginInsert(query, {"foo"}, 3, 2, true, false);
  ASSERT_TRUE(pending.has_value());

  // The mutation is not recorded while disabled; Disable itself drops the pending insert.
  manager.Disable();
  manager.Invalidate("posts", "", "foo", false);
  ASSERT_TRUE(manager.Enable());

  EXPECT_FALSE(manager.InsertIfPending(std::move(*pending), query, {1}, 10.0));
  EXPECT_FALSE(manager.Lookup(query).has_value());
}

}  // namespace mygramdb::cache
