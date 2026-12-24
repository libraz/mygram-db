/**
 * @file cache_manager_pending_test.cpp
 * @brief Tests of CacheManager inserts that wait between BeginInsert and their commit
 */

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "cache_test_fixtures.h"
#include "config/config.h"
#include "query/query_normalizer.h"
#include "query/query_parser.h"
#include "support/cache_insert.h"
#include "support/deterministic_gate.h"
#include "utils/fd_guard.h"

namespace mygramdb::cache {

using mygramdb::testing::InsertCacheEntry;

void RefreshCanonicalCacheKey(query::Query& query) {
  const std::string normalized = QueryNormalizer::Normalize(query);
  const CacheKey key = CacheKeyGenerator::Generate(normalized);
  query.cache_key = std::make_pair(key.hash_high, key.hash_low);
  query.cache_key_discriminator = normalized;
  query.cache_key_is_canonical = true;
}

TEST(CacheManagerTest, PendingInsertAllowsUnrelatedNgramMutation) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "golang");
  auto pending = mgr.BeginInsert(query, {"gol", "ola", "lan", "ang"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_GT(mgr.GetStatistics().invalidation_index_memory_bytes, 0U);

  // The table changed, but this text cannot affect the query's
  // registered ngrams, so precise admission remains safe.
  mgr.Invalidate("posts", "", "unrelated text");
  const std::vector<DocId> result = {1, 2, 3};
  EXPECT_TRUE(mgr.InsertIfPending(std::move(*pending), query, result, 15.0));
  EXPECT_EQ(mgr.Lookup(query), std::optional<std::vector<DocId>>(result));
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 1U);
}

TEST(CacheManagerTest, PendingInsertAllowsTheSameTextInAnotherTable) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "golang");
  auto pending = mgr.BeginInsert(query, {"gol", "ola", "lan", "ang"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());
  mgr.Invalidate("comments", "", "golang");

  const std::vector<DocId> result = {1, 2, 3};
  EXPECT_TRUE(mgr.InsertIfPending(std::move(*pending), query, result, 15.0));
  EXPECT_EQ(mgr.Lookup(query), std::optional<std::vector<DocId>>(result));
}

TEST(CacheManagerTest, PendingInsertRejectsRelatedMutationAndCountsOnce) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "golang");
  auto pending = mgr.BeginInsert(query, {"gol", "ola", "lan", "ang"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());
  EXPECT_GT(mgr.GetStatistics().invalidation_index_memory_bytes, 0U);
  mgr.Invalidate("posts", "", "golang");

  EXPECT_FALSE(mgr.InsertIfPending(std::move(*pending), query, {1, 2, 3}, 15.0));
  const auto stats = mgr.GetStatistics();
  EXPECT_EQ(stats.rejection_count, 1U);
  EXPECT_EQ(stats.rejection_memory_budget, 0U);
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_FALSE(mgr.Lookup(query).has_value());
}

TEST(CacheManagerTest, PendingInsertRejectsDifferentCanonicalDiscriminator) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "canonical ownership");
  auto pending = mgr.BeginInsert(query, {"can"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());
  auto mismatched_query = query;
  mismatched_query.cache_key_discriminator.append("different query");

  EXPECT_FALSE(mgr.InsertIfPending(std::move(*pending), mismatched_query, {1}, 15.0));
  EXPECT_EQ(mgr.GetStatistics().rejection_count, 0U);
  EXPECT_EQ(mgr.GetStatistics().invalidation_index_memory_bytes, 0U);
  EXPECT_FALSE(mgr.Lookup(query).has_value());
}

TEST(CacheManagerTest, PendingInsertTracksFilterAndNotSemantics) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  auto query = CreateQuery("posts", "golang");
  query.filters = {{"status", query::FilterOp::EQ, "published"}};
  query.not_terms = {"draft"};
  query.and_terms = {"database"};
  RefreshCanonicalCacheKey(query);
  auto pending = mgr.BeginInsert(query, {"gol", "ola"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());

  // Filter changes and broad text-sensitive semantics are both registered
  // before execution finishes, even though the changed text has no matching
  // query ngram.
  mgr.Invalidate("posts", "", "", true);
  EXPECT_FALSE(mgr.InsertIfPending(std::move(*pending), query, {1}, 15.0));
  EXPECT_EQ(mgr.GetStatistics().rejection_count, 1U);
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
}

TEST(CacheManagerTest, PendingInsertHonorsFuzzyBooleanAndVerificationTextSensitivity) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto rejects_after_unrelated_mutation = [&](query::Query query) {
    RefreshCanonicalCacheKey(query);
    auto pending = mgr.BeginInsert(query, {"zzz"}, 3, 2, true, true);
    EXPECT_TRUE(pending.has_value());
    if (!pending.has_value()) {
      return false;
    }
    mgr.Invalidate("posts", "", "unrelated mutation");
    return !mgr.InsertIfPending(std::move(*pending), query, {1}, 15.0);
  };

  auto fuzzy_query = CreateQuery("posts", "fuzzy pending");
  fuzzy_query.fuzzy_max_distance = 1;
  EXPECT_TRUE(rejects_after_unrelated_mutation(fuzzy_query));

  auto boolean_query = CreateQuery("posts", "boolean pending");
  boolean_query.and_terms = {"database"};
  EXPECT_TRUE(rejects_after_unrelated_mutation(boolean_query));

  // The boolean indicates short verification or another execution mode whose
  // exact result can change when text changes outside the query ngrams.
  const auto verified_query = CreateQuery("posts", "verified pending");
  EXPECT_TRUE(rejects_after_unrelated_mutation(verified_query));
  EXPECT_EQ(mgr.GetStatistics().rejection_count, 3U);
}

TEST(CacheManagerTest, MultiplePendingGenerationsForOneKeyCancelIndependently) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "same-key pending");
  auto older = mgr.BeginInsert(query, {"key"}, 3, 2, true);
  auto newer = mgr.BeginInsert(query, {"key"}, 3, 2, true);
  ASSERT_TRUE(older.has_value());
  ASSERT_TRUE(newer.has_value());
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);

  older.reset();
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_TRUE(mgr.InsertIfPending(std::move(*newer), query, {7, 8}, 15.0));
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 1U);
  const auto cached = mgr.Lookup(query);
  ASSERT_TRUE(cached.has_value());
  EXPECT_EQ(cached.value(), (std::vector<DocId>{7, 8}));
}

TEST(CacheManagerTest, PendingCommitSerializesWithMutationAfterPayloadInsert) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "ordered commit");
  auto pending = mgr.BeginInsert(query, {"ord", "rde", "der"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());

  mygramdb::testing::DeterministicGate payload_inserted;
  mgr.SetAfterQueryCacheInsertHookForTest([&] { payload_inserted.ArriveAndWait(); });
  auto commit =
      std::async(std::launch::async, [&] { return mgr.InsertIfPending(std::move(*pending), query, {10}, 15.0); });
  auto release_gate_on_exit = mygramdb::utils::ScopeGuard([&] { payload_inserted.Release(); });
  ASSERT_TRUE(payload_inserted.WaitUntilArrived(std::chrono::seconds(2)));

  std::promise<void> invalidation_started;
  auto invalidation = std::async(std::launch::async, [&] {
    invalidation_started.set_value();
    mgr.Invalidate("posts", "", "ordered");
  });
  invalidation_started.get_future().wait();
  payload_inserted.Release();

  EXPECT_TRUE(commit.get());
  invalidation.get();
  EXPECT_FALSE(mgr.Lookup(query).has_value());
  mgr.SetAfterQueryCacheInsertHookForTest({});
}

TEST(CacheManagerTest, PendingInsertClearDisableCancelAndOwnerDestructionAreSafe) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  auto query = CreateQuery("posts", "pending lifecycle");

  {
    CacheManager mgr(config, CreateTestNgramConfigs(3, 2));
    auto cancelled = mgr.BeginInsert(query, {"pen"}, 3, 2, true);
    ASSERT_TRUE(cancelled.has_value());
    cancelled.reset();
    EXPECT_EQ(mgr.GetStatistics().rejection_count, 0U);
    EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
    EXPECT_EQ(mgr.GetStatistics().invalidation_index_memory_bytes, 0U);

    auto cleared = mgr.BeginInsert(query, {"pen"}, 3, 2, true);
    ASSERT_TRUE(cleared.has_value());
    mgr.Clear();
    EXPECT_FALSE(mgr.InsertIfPending(std::move(*cleared), query, {1}, 15.0));
    EXPECT_EQ(mgr.GetStatistics().rejection_count, 1U);

    auto disabled = mgr.BeginInsert(query, {"pen"}, 3, 2, true);
    ASSERT_TRUE(disabled.has_value());
    mgr.Disable();
    EXPECT_FALSE(mgr.InsertIfPending(std::move(*disabled), query, {1}, 15.0));
    EXPECT_EQ(mgr.GetStatistics().rejection_count, 2U);
  }

  std::optional<CacheManager::PendingInsert> outliving_token;
  {
    CacheManager mgr(config, CreateTestNgramConfigs(3, 2));
    outliving_token = mgr.BeginInsert(query, {"pen"}, 3, 2, true);
    ASSERT_TRUE(outliving_token.has_value());
  }
  outliving_token.reset();
}

TEST(CacheManagerTest, PendingPromotionExceptionRollsBackPayloadAndMetadata) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  const auto query = CreateQuery("posts", "promotion allocation failure");
  auto pending = mgr.BeginInsert(query, {"pro", "rom"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());

  mgr.SetBeforeResidentIdentityInsertHookForTest([] { throw std::bad_alloc(); });
  EXPECT_THROW(mgr.InsertIfPending(std::move(*pending), query, {1, 2}, 15.0), std::bad_alloc);
  EXPECT_EQ(mgr.GetStatistics().current_entries, 0U);
  EXPECT_EQ(mgr.GetStatistics().invalidations_deferred, 0U);
  EXPECT_EQ(mgr.GetStatistics().stale_entry_removals, 0U);
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_EQ(mgr.GetStatistics().invalidation_index_memory_bytes, 0U);

  mgr.SetBeforeResidentIdentityInsertHookForTest({});
}

TEST(CacheManagerTest, EmptyTextMutationInvalidatesTopLevelNotResidentAndPendingEntries) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 10 * 1024 * 1024;
  CacheManager mgr(config, CreateTestNgramConfigs(3, 2));

  auto query = CreateQuery("posts", "positive search");
  query.not_terms = {"excluded"};
  RefreshCanonicalCacheKey(query);
  ASSERT_TRUE(InsertCacheEntry(mgr, query, {1, 2}, {"pos", "osi"}, 15.0, 3, 2, true));
  auto pending = mgr.BeginInsert(query, {"pos", "osi"}, 3, 2, true);
  ASSERT_TRUE(pending.has_value());

  mgr.Invalidate("posts", "", "");
  EXPECT_FALSE(mgr.Lookup(query).has_value());
  EXPECT_FALSE(mgr.InsertIfPending(std::move(*pending), query, {3, 4}, 15.0));
  EXPECT_EQ(mgr.GetStatistics().rejection_count, 1U);

  const auto cleanup_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (mgr.GetTrackedInvalidationEntries() != 0U && std::chrono::steady_clock::now() < cleanup_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(mgr.GetTrackedInvalidationEntries(), 0U);
  EXPECT_EQ(mgr.GetStatistics().invalidation_index_memory_bytes, 0U);
}

}  // namespace mygramdb::cache
