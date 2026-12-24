/**
 * @file invalidation_manager_test.cpp
 * @brief Unit tests for InvalidationManager - critical ngram-based invalidation logic
 */

#include "cache/invalidation_manager.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <new>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cache/cache_key.h"
#include "cache/query_cache.h"
#include "query/query_parser.h"
#include "support/cache_registration.h"

namespace mygramdb::cache {
namespace {

/** Runs the identity sweep and projects the invalidated identities onto their cache keys. */
template <typename... Args>
std::unordered_set<CacheKey> InvalidatedKeys(InvalidationManager& mgr, Args&&... args) {
  std::unordered_set<CacheKey> keys;
  for (const auto& identity : mgr.InvalidateAffectedEntryIdentities(std::forward<Args>(args)...)) {
    keys.insert(identity.key);
  }
  return keys;
}

}  // namespace

/**
 * @brief Test basic registration and tracking
 */
TEST(InvalidationManagerTest, BasicRegistration) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Create cache keys for different queries
  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");

  // Register cache entries with their ngrams
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"hel", "ell", "llo"};  // "hello"
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"wor", "orl", "rld"};  // "world"
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Invalidate entries containing "hel"
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "help", 3, 2);

  // Only key1 should be invalidated (contains "hel")
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_FALSE(invalidated.find(key2) != invalidated.end());
}

TEST(InvalidationManagerTest, EmptyTableSkipsInvalidationAndLaterRegistrationIsObserved) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  const auto before_registration = mgr.InvalidateAffectedEntryIdentities("posts", "old text", "hello", 3, 2);
  EXPECT_TRUE(before_registration.empty());

  const auto posts_key = CacheKeyGenerator::Generate("posts-hello");
  CacheMetadata posts_metadata;
  posts_metadata.table = "posts";
  posts_metadata.ngrams = {"hel", "ell", "llo"};
  mygramdb::testing::RegisterResidentEntry(mgr, posts_key, posts_metadata);

  const auto comments_key = CacheKeyGenerator::Generate("comments-hello");
  CacheMetadata comments_metadata = posts_metadata;
  comments_metadata.table = "comments";
  mygramdb::testing::RegisterResidentEntry(mgr, comments_key, comments_metadata);

  const auto affected = InvalidatedKeys(mgr, "posts", "", "hello", 3, 2);
  ASSERT_EQ(affected.size(), 1U);
  EXPECT_TRUE(affected.find(posts_key) != affected.end());
  EXPECT_FALSE(affected.find(comments_key) != affected.end());
}

TEST(InvalidationManagerTest, MemoryEstimateUpdatesIncrementally) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto key = CacheKeyGenerator::Generate("estimated-memory");
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"hel", "ell", "llo"};
  metadata.ngram_size = 3;
  metadata.kanji_ngram_size = 1;

  EXPECT_EQ(mgr.MemoryUsage(), 0U);
  mygramdb::testing::RegisterResidentEntry(mgr, key, metadata);
  const size_t estimate = mgr.MemoryUsage();
  EXPECT_GT(estimate, 0U);
  EXPECT_GT(mgr.DiagnosticMemoryUsage(), 0U);

  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});
  EXPECT_EQ(mgr.MemoryUsage(), 0U);
}

TEST(InvalidationManagerTest, RegistrationExceptionRollsBackPartialReverseIndexes) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto key = CacheKeyGenerator::Generate("registration-rollback");
  const CacheEntryIdentity identity{key, 17};
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"hel", "ell"};
  metadata.ngram_size = 3;
  metadata.has_not_terms = true;

  size_t registration_steps = 0;
  mgr.SetAfterRegistrationStepHookForTest([&] {
    if (++registration_steps == 2) {
      throw std::bad_alloc();
    }
  });
  EXPECT_THROW(mgr.RegisterPendingCacheEntry(identity, metadata), std::bad_alloc);
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedNgramCount("posts"), 0U);
  EXPECT_EQ(mgr.MemoryUsage(), 0U);

  // Fail after every index, including the n-gram-settings count, has been
  // mutated. Rollback must remove them all.
  registration_steps = 0;
  mgr.SetAfterRegistrationStepHookForTest([&] {
    if (++registration_steps == 6) {
      throw std::bad_alloc();
    }
  });
  EXPECT_THROW(mgr.RegisterPendingCacheEntry(identity, metadata), std::bad_alloc);
  EXPECT_EQ(registration_steps, 6U);
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedNgramCount("posts"), 0U);
  EXPECT_EQ(mgr.MemoryUsage(), 0U);

  mgr.SetAfterRegistrationStepHookForTest({});
  mygramdb::testing::RegisterResidentEntry(mgr, key, metadata);
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
  EXPECT_EQ(mgr.GetTrackedNgramCount("posts"), 2U);
  EXPECT_GT(mgr.MemoryUsage(), 0U);
}

TEST(InvalidationManagerTest, FailedPendingRegistrationPreservesExistingSettingsReference) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  const auto resident_key = CacheKeyGenerator::Generate("settings-resident");
  CacheMetadata resident_metadata;
  resident_metadata.table = "posts";
  resident_metadata.ngrams = {"ab", "bc"};
  resident_metadata.ngram_size = 2;
  resident_metadata.kanji_ngram_size = 1;
  resident_metadata.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, resident_key, resident_metadata);
  const size_t resident_memory = mgr.MemoryUsage();

  const auto failed_identity = CacheEntryIdentity{CacheKeyGenerator::Generate("settings-pending"), 29};
  CacheMetadata pending_metadata;
  pending_metadata.table = "posts";
  pending_metadata.ngrams = {"xy", "yz"};
  pending_metadata.ngram_size = resident_metadata.ngram_size;
  pending_metadata.kanji_ngram_size = resident_metadata.kanji_ngram_size;
  pending_metadata.cross_boundary_ngrams = resident_metadata.cross_boundary_ngrams;

  size_t registration_steps = 0;
  mgr.SetAfterRegistrationStepHookForTest([&] {
    if (++registration_steps == 1) {
      throw std::bad_alloc();
    }
  });
  EXPECT_THROW(mgr.RegisterPendingCacheEntry(failed_identity, pending_metadata), std::bad_alloc);
  EXPECT_EQ(registration_steps, 1U);
  mgr.SetAfterRegistrationStepHookForTest({});

  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedNgramCount("posts"), 2U);
  EXPECT_EQ(mgr.MemoryUsage(), resident_memory);

  // With a new trigram setting, the surviving bigram resident is found only
  // if its historical-settings reference count was not decremented by the
  // failed pending registration's rollback.
  const auto affected = InvalidatedKeys(mgr, "posts", "abc", "abd", 3, 1, true);
  EXPECT_EQ(affected.size(), 1U);
  EXPECT_NE(affected.find(resident_key), affected.end());
}

TEST(InvalidationManagerTest, PromotionAllocationFailureLeavesRegistrationPending) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto key = CacheKeyGenerator::Generate("promotion-rollback");
  const CacheEntryIdentity identity{key, 23};
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"pro", "rom"};
  metadata.cache_discriminator = "canonical query";
  metadata.ngram_size = 3;

  ASSERT_TRUE(mgr.RegisterPendingCacheEntry(identity, metadata));
  const size_t pending_memory = mgr.MemoryUsage();
  mgr.SetBeforeResidentIdentityInsertHookForTest([] { throw std::bad_alloc(); });
  EXPECT_THROW(mgr.PromotePendingCacheEntry(identity, metadata.cache_discriminator), std::bad_alloc);
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 1U);
  EXPECT_EQ(mgr.MemoryUsage(), pending_memory);

  mgr.SetBeforeResidentIdentityInsertHookForTest({});
  EXPECT_EQ(mgr.PromotePendingCacheEntry(identity, metadata.cache_discriminator),
            InvalidationManager::PendingRegistrationStatus::kValid);
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 0U);
}

/**
 * @brief Test precise invalidation - only affected queries should be invalidated
 */
TEST(InvalidationManagerTest, PreciseInvalidation) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query 1: "golang programming"
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"gol", "ola", "lan", "ang", "pro", "rog", "ogr", "gra", "ram", "amm", "mmi", "min", "ing"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query 2: "python tutorial"
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"pyt", "yth", "tho", "hon", "tut", "uto", "tor", "ori", "ria", "ial"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Query 3: "golang tutorial"
  auto key3 = CacheKeyGenerator::Generate("query3");
  CacheMetadata meta3;
  meta3.table = "posts";
  meta3.ngrams = {"gol", "ola", "lan", "ang", "tut", "uto", "tor", "ori", "ria", "ial"};
  mygramdb::testing::RegisterResidentEntry(mgr, key3, meta3);

  // INSERT new document with "golang tips"
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "golang tips", 3, 2);

  // Should invalidate key1 and key3 (both contain "gol", "ola", "lan", "ang")
  // Should NOT invalidate key2 (no overlap with "golang")
  EXPECT_EQ(2, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_FALSE(invalidated.find(key2) != invalidated.end());
  EXPECT_TRUE(invalidated.find(key3) != invalidated.end());
}

TEST(InvalidationManagerTest, TextSensitiveEntryInvalidatesWhenNgramSetIsUnchanged) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  auto sensitive_key = CacheKeyGenerator::Generate("sensitive");
  CacheMetadata sensitive;
  sensitive.table = "posts";
  sensitive.ngrams = {"ab", "ba"};
  sensitive.ngram_size = 2;
  sensitive.invalidate_on_any_text_change = true;
  mygramdb::testing::RegisterResidentEntry(mgr, sensitive_key, sensitive);

  auto ngram_only_key = CacheKeyGenerator::Generate("ngram-only");
  CacheMetadata ngram_only = sensitive;
  ngram_only.invalidate_on_any_text_change = false;
  mygramdb::testing::RegisterResidentEntry(mgr, ngram_only_key, ngram_only);

  auto invalidated = InvalidatedKeys(mgr, "posts", "aba", "ababa", 2, 0, false);

  EXPECT_TRUE(invalidated.find(sensitive_key) != invalidated.end());
  EXPECT_FALSE(invalidated.find(ngram_only_key) != invalidated.end());
}

/**
 * @brief Test UPDATE invalidation - both old and new text affect queries
 */
TEST(InvalidationManagerTest, UpdateInvalidation) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "rust"
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"rus", "ust"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "golang"
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"gol", "ola", "lan", "ang"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // UPDATE: change "rust programming" to "golang programming"
  // This affects both queries: key1 (old text) and key2 (new text)
  auto invalidated = InvalidatedKeys(mgr, "posts", "rust programming", "golang programming", 3, 2);

  // Both should be invalidated
  EXPECT_EQ(2, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test DELETE invalidation - only old text affects queries
 */
TEST(InvalidationManagerTest, DeleteInvalidation) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "docker"
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"doc", "ock", "cke", "ker"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "kubernetes"
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"kub", "ube", "ber", "ern", "rne", "net", "ete", "tes"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // DELETE document with "docker tutorial"
  auto invalidated = InvalidatedKeys(mgr, "posts", "docker tutorial", "", 3, 2);

  // Only key1 should be invalidated
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_FALSE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test table isolation - changes to one table don't affect others
 */
TEST(InvalidationManagerTest, TableIsolation) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "posts" table
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"gol", "ola", "lan", "ang"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "comments" table with same ngrams
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "comments";
  meta2.ngrams = {"gol", "ola", "lan", "ang"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // INSERT into "posts" table
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "golang", 3, 2);

  // Only posts table query should be invalidated
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_FALSE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test no false positives - queries with no overlap should not be invalidated
 */
TEST(InvalidationManagerTest, NoFalsePositives) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "javascript"
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"jav", "ava", "vas", "asc", "scr", "cri", "rip", "ipt"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "typescript"
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"typ", "ype", "pes", "esc", "scr", "cri", "rip", "ipt"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // INSERT "golang" - completely different ngrams
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "golang tutorial", 3, 2);

  // Neither should be invalidated
  EXPECT_EQ(0, invalidated.size());
}

/**
 * @brief Test partial overlap - only exact ngram matches invalidate
 */
TEST(InvalidationManagerTest, PartialOverlap) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "test"
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"tes", "est"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "testing"
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"tes", "est", "sti", "tin", "ing"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // INSERT "tes" - only 1 ngram overlap with "test", 1 ngram overlap with "testing"
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "tes", 3, 2);

  // Both should be invalidated (both contain "tes")
  EXPECT_EQ(2, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test unregister - ensure entries are properly removed
 */
TEST(InvalidationManagerTest, Unregister) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"gol", "ola", "lan", "ang"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Unregister the entry
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key1, 0});

  // Now invalidation should not affect the unregistered entry
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "golang", 3, 2);

  EXPECT_EQ(0, invalidated.size());
}

/**
 * @brief Test kanji/CJK ngram handling (different ngram size)
 */
TEST(InvalidationManagerTest, KanjiNgrams) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query with Japanese text (using 2-gram for CJK)
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  // Simulating "日本語" with 2-grams: "日本", "本語"
  meta1.ngrams = {"日本", "本語"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query with different Japanese text
  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  // "中国語" with 2-grams: "中国", "国語"
  meta2.ngrams = {"中国", "国語"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // INSERT "本語勉強" (contains "本語")
  // Using kanji_ngram_size=2 for CJK characters
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "本語勉強", 3, 2);

  // Only key1 should be invalidated (contains "本語")
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_FALSE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test multiple queries with same ngrams
 */
TEST(InvalidationManagerTest, MultipleQueriesSameNgrams) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Both queries search for "golang"
  auto key1 = CacheKeyGenerator::Generate("query1");
  auto key2 = CacheKeyGenerator::Generate("query2");

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"gol", "ola", "lan", "ang"};

  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta);
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta);

  // INSERT new golang post
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "golang tips", 3, 2);

  // Both queries should be invalidated
  EXPECT_EQ(2, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test that ClearTable() does not deadlock
 *
 * Verifies that ClearTable() uses internal unlocked helper to avoid deadlock
 * when calling UnregisterCacheEntry() while holding the mutex.
 */
TEST(InvalidationManagerTest, ClearTableNoDeadlock) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  const int num_entries = 100;
  std::vector<CacheKey> keys;

  // Register many cache entries for the same table
  for (int i = 0; i < num_entries; ++i) {
    auto key = CacheKeyGenerator::Generate("query" + std::to_string(i));
    keys.push_back(key);

    CacheMetadata meta;
    meta.table = "posts";
    meta.ngrams = {"ngram" + std::to_string(i)};

    mygramdb::testing::RegisterResidentEntry(mgr, key, meta);
  }

  // Verify entries are registered
  EXPECT_EQ(static_cast<size_t>(num_entries), mgr.GetTrackedEntryCount());

  // ClearTable should complete without deadlock
  mgr.ClearTable("posts");

  // All entries should be removed
  EXPECT_EQ(0, mgr.GetTrackedEntryCount());
  EXPECT_EQ(0, mgr.GetTrackedNgramCount("posts"));
}

/**
 * @brief Test concurrent ClearTable() calls don't cause deadlock
 */
TEST(InvalidationManagerTest, ConcurrentClearTableNoDeadlock) {
  QueryCache cache(10 * 1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  const int num_threads = 5;
  const int entries_per_table = 50;

  // Register entries for multiple tables
  for (int t = 0; t < num_threads; ++t) {
    std::string table = "table" + std::to_string(t);
    for (int i = 0; i < entries_per_table; ++i) {
      auto key = CacheKeyGenerator::Generate(table + "_query" + std::to_string(i));
      CacheMetadata meta;
      meta.table = table;
      meta.ngrams = {"ng" + std::to_string(i)};
      mygramdb::testing::RegisterResidentEntry(mgr, key, meta);
    }
  }

  // Concurrent ClearTable calls for different tables
  std::vector<std::thread> threads;
  std::atomic<int> successful_clears{0};

  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&, t]() {
      std::string table = "table" + std::to_string(t);
      try {
        mgr.ClearTable(table);
        successful_clears++;
      } catch (...) {
        // Should not throw
      }
    });
  }

  for (auto& thread : threads) {
    thread.join();
  }

  // All clears should succeed
  EXPECT_EQ(num_threads, successful_clears.load());

  // All entries should be removed
  EXPECT_EQ(0, mgr.GetTrackedEntryCount());
}

// =============================================================================
// InvalidationManager metadata leak when re-registering cache entry
// =============================================================================

/**
 * @brief Test that re-registering a cache entry cleans up stale reverse index entries
 *
 * When a cache entry is re-registered with different ngrams, the old ngrams
 * in the reverse index are not cleaned up, causing a memory leak.
 */
TEST(InvalidationManagerTest, Bug17_ReRegisterCacheEntryCleansUpStaleNgrams) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");

  // Register with ngrams {"aaa", "bbb"}
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"aaa", "bbb"};
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta1);

  EXPECT_EQ(1, mgr.GetTrackedEntryCount());
  EXPECT_EQ(2, mgr.GetTrackedNgramCount("posts"));  // aaa, bbb

  // Re-register same key with different ngrams {"bbb", "ccc"}
  // (bbb is shared, aaa is removed, ccc is added)
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"bbb", "ccc"};
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta2);

  // Entry count should still be 1
  EXPECT_EQ(1, mgr.GetTrackedEntryCount());

  // Only bbb and ccc remain in the reverse index
  EXPECT_EQ(2, mgr.GetTrackedNgramCount("posts")) << "Stale ngram 'aaa' should be removed from reverse index";

  // Verify invalidation works correctly with new ngrams
  auto invalidated_aaa = InvalidatedKeys(mgr, "posts", "", "aaa", 3, 2);
  EXPECT_EQ(0, invalidated_aaa.size()) << "Should not invalidate on old ngram 'aaa'";

  auto invalidated_ccc = InvalidatedKeys(mgr, "posts", "", "ccc", 3, 2);
  EXPECT_EQ(1, invalidated_ccc.size()) << "Should invalidate on new ngram 'ccc'";
}

TEST(InvalidationManagerTest, StaleGenerationUnregisterPreservesReregisteredMetadata) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto key = CacheKeyGenerator::Generate("generation_metadata_aba");

  CacheMetadata first;
  first.table = "posts";
  first.ngrams = {"old"};
  first.entry_generation = 21;
  mygramdb::testing::RegisterResidentEntry(mgr, key, first);

  CacheMetadata second = first;
  second.ngrams = {"new"};
  second.entry_generation = 22;
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, first.entry_generation});
  mygramdb::testing::RegisterResidentEntry(mgr, key, second);

  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, first.entry_generation});
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
  const auto affected = mgr.InvalidateAffectedEntryIdentities("posts", "", "new", 3, 2);
  EXPECT_TRUE(affected.find(CacheEntryIdentity{key, second.entry_generation}) != affected.end());
}

TEST(InvalidationManagerTest, PendingGenerationCoexistsWithResidentAndIsInvalidatedByIdentity) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto key = CacheKeyGenerator::Generate("pending_resident_same_key");

  CacheMetadata resident;
  resident.table = "posts";
  resident.ngrams = {"gol"};
  resident.ngram_size = 3;
  resident.entry_generation = 41;
  mygramdb::testing::RegisterResidentEntry(mgr, key, resident);

  CacheMetadata pending = resident;
  pending.entry_generation = 42;
  pending.cache_discriminator = "canonical query";
  pending.filters = {{"status", query::FilterOp::EQ, "published"}};
  const CacheEntryIdentity pending_identity{key, pending.entry_generation};
  ASSERT_TRUE(mgr.RegisterPendingCacheEntry(pending_identity, pending));
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 1U);

  const auto affected = mgr.InvalidateAffectedEntryIdentities("posts", "", "gol", 3, 2);
  EXPECT_EQ(affected.size(), 1U);
  EXPECT_TRUE(affected.find(CacheEntryIdentity{key, resident.entry_generation}) != affected.end());
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 1U);
  EXPECT_EQ(mgr.PromotePendingCacheEntry(pending_identity, "canonical query"),
            InvalidationManager::PendingRegistrationStatus::kInvalidated);

  // Cleanup of the old resident cannot remove the distinct in-flight
  // registration for the same logical key.
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, resident.entry_generation});
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 1U);

  mgr.ClearTable("posts");
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 0U);
  EXPECT_EQ(mgr.MemoryUsage(), 0U);
}

TEST(InvalidationManagerTest, PromotionReplacesAnOlderGenerationStillAwaitingItsUnregistration) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto key = CacheKeyGenerator::Generate("recomputed_query");

  CacheMetadata removed;
  removed.table = "posts";
  removed.ngrams = {"gol"};
  removed.ngram_size = 3;
  removed.entry_generation = 51;
  mygramdb::testing::RegisterResidentEntry(mgr, key, removed);

  // The payload of generation 51 is erased before its registration, so a
  // recomputed result can be admitted between the two steps.
  CacheMetadata recomputed = removed;
  recomputed.entry_generation = 52;
  mygramdb::testing::RegisterResidentEntry(mgr, key, recomputed);

  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, removed.entry_generation});
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
  EXPECT_EQ(mgr.GetTrackedPendingEntryCount(), 0U);
  const auto affected = mgr.InvalidateAffectedEntryIdentities("posts", "", "gol", 3, 2);
  EXPECT_EQ(affected, (std::unordered_set<CacheEntryIdentity>{CacheEntryIdentity{key, recomputed.entry_generation}}));

  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, recomputed.entry_generation});
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
  EXPECT_EQ(mgr.MemoryUsage(), 0U);
}

/**
 * @brief Test re-registration with completely different ngrams
 */
TEST(InvalidationManagerTest, Bug17_ReRegisterCompletelyDifferentNgrams) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");

  // Register with ngrams {"xxx", "yyy", "zzz"}
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"xxx", "yyy", "zzz"};
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta1);

  EXPECT_EQ(3, mgr.GetTrackedNgramCount("posts"));

  // Re-register with completely different ngrams {"aaa", "bbb"}
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"aaa", "bbb"};
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta2);

  // Only the two new ngrams remain
  EXPECT_EQ(2, mgr.GetTrackedNgramCount("posts")) << "All old ngrams should be cleaned up";

  // Verify old ngrams don't cause invalidation
  auto invalidated_xxx = InvalidatedKeys(mgr, "posts", "", "xxx", 3, 2);
  EXPECT_EQ(0, invalidated_xxx.size()) << "Old ngram 'xxx' should not cause invalidation";
}

/**
 * @brief Test re-registration preserves table cleanup
 */
TEST(InvalidationManagerTest, Bug17_ReRegisterDifferentTable) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");

  // Register in table "table1"
  CacheMetadata meta1;
  meta1.table = "table1";
  meta1.ngrams = {"aaa", "bbb"};
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta1);

  EXPECT_EQ(2, mgr.GetTrackedNgramCount("table1"));
  EXPECT_EQ(0, mgr.GetTrackedNgramCount("table2"));

  // Re-register in table "table2"
  CacheMetadata meta2;
  meta2.table = "table2";
  meta2.ngrams = {"ccc", "ddd"};
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta2);

  // table1 should be empty, table2 should have the new ngrams
  EXPECT_EQ(0, mgr.GetTrackedNgramCount("table1")) << "Old table's ngrams should be cleaned up";
  EXPECT_EQ(2, mgr.GetTrackedNgramCount("table2"));
}

// =============================================================================
// Cache invalidation uses symmetric difference
// =============================================================================
// The concern is that symmetric difference might miss invalidations where
// unchanged ngrams are involved. However, analysis shows symmetric difference
// is correct because:
// - Unchanged ngrams mean the document still matches those queries
// - Only changed ngrams affect query result validity
// =============================================================================

/**
 * @test Verify symmetric difference handles partial updates correctly
 *
 * When text is updated and some ngrams remain unchanged, caches for those
 * unchanged ngrams should NOT be invalidated (the document still matches).
 */
TEST(InvalidationManagerTest, Bug18_PartialUpdateUnchangedNgramsNotInvalidated) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "hello" (will be in both old and new text)
  auto key1 = CacheKeyGenerator::Generate("query_hello");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"hel", "ell", "llo"};  // ngrams for "hello"
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "world" (only in old text)
  auto key2 = CacheKeyGenerator::Generate("query_world");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"wor", "orl", "rld"};  // ngrams for "world"
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Query for "earth" (only in new text)
  auto key3 = CacheKeyGenerator::Generate("query_earth");
  CacheMetadata meta3;
  meta3.table = "posts";
  meta3.ngrams = {"ear", "art", "rth"};  // ngrams for "earth"
  mygramdb::testing::RegisterResidentEntry(mgr, key3, meta3);

  // UPDATE: "hello world" -> "hello earth"
  // "hello" ngrams unchanged, "world" removed, "earth" added
  auto invalidated = InvalidatedKeys(mgr, "posts", "hello world", "hello earth", 3, 2);

  // key1 (hello) should NOT be invalidated - document still matches
  EXPECT_EQ(invalidated.find(key1), invalidated.end()) << "Unchanged ngrams should not cause invalidation";

  // key2 (world) SHOULD be invalidated - removed from document
  EXPECT_NE(invalidated.find(key2), invalidated.end()) << "Removed ngrams should cause invalidation";

  // key3 (earth) SHOULD be invalidated - new match
  EXPECT_NE(invalidated.find(key3), invalidated.end()) << "Added ngrams should cause invalidation";

  // Exactly 2 invalidations (world and earth, not hello)
  EXPECT_EQ(2, invalidated.size()) << "Should invalidate exactly 2 caches (changed ngrams only)";
}

/**
 * @test Verify no invalidation when text is identical
 *
 * When old and new text are the same, no caches should be invalidated.
 */
TEST(InvalidationManagerTest, Bug18_IdenticalTextNoInvalidation) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"hel", "ell", "llo"};
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta);

  // UPDATE with identical text (no actual change)
  auto invalidated = InvalidatedKeys(mgr, "posts", "hello", "hello", 3, 2);

  // No invalidation should occur
  EXPECT_EQ(0, invalidated.size()) << "Identical text should not cause any invalidation";
}

/**
 * @test Verify complete text replacement invalidates correctly
 */
TEST(InvalidationManagerTest, Bug18_CompleteTextReplacementInvalidatesAll) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  // Query for "rust"
  auto key1 = CacheKeyGenerator::Generate("query_rust");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"rus", "ust"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Query for "golang"
  auto key2 = CacheKeyGenerator::Generate("query_golang");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"gol", "ola", "lan", "ang"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Complete replacement: "rust" -> "golang" (no overlap)
  auto invalidated = InvalidatedKeys(mgr, "posts", "rust", "golang", 3, 2);

  // Both should be invalidated (old text removed, new text added)
  EXPECT_EQ(2, invalidated.size());
  EXPECT_NE(invalidated.find(key1), invalidated.end());
  EXPECT_NE(invalidated.find(key2), invalidated.end());
}

// =============================================================================
// InvalidationMetadata minimal storage tests
// =============================================================================

/**
 * @brief Test that InvalidationManager stores only table + ngrams (minimal metadata)
 */
TEST(InvalidationManagerTest, MetadataStorageMinimal) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"hel", "ell", "llo"};
  meta.filters = {{"col", query::FilterOp::EQ, "val"}};
  meta.access_count = 42;  // Should NOT be stored in InvalidationManager
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta);

  EXPECT_EQ(1, mgr.GetTrackedEntryCount());
  EXPECT_EQ(3, mgr.GetTrackedNgramCount("posts"));

  // Verify invalidation still works correctly
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello", 3, 2);
  EXPECT_GE(invalidated.size(), 1);
}

/**
 * @brief Test register/unregister memory consistency
 */
TEST(InvalidationManagerTest, RegisterUnregisterMemoryConsistency) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  size_t base_mem = mgr.MemoryUsage();

  auto key = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"aaa", "bbb", "ccc"};
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta);

  size_t after_register = mgr.MemoryUsage();
  EXPECT_GT(after_register, base_mem);

  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});

  size_t after_unregister = mgr.MemoryUsage();
  // Memory may not return exactly to base due to bucket retention,
  // but tracked entry count should be zero
  EXPECT_EQ(0, mgr.GetTrackedEntryCount());
  EXPECT_LE(after_unregister, after_register);
}

// =============================================================================
// MemoryUsage tests
// =============================================================================

/**
 * @brief Test memory usage grows with entries
 */
TEST(InvalidationManagerTest, MemoryUsageGrowsWithEntries) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  size_t mem0 = mgr.MemoryUsage();

  for (int i = 0; i < 10; ++i) {
    auto key = CacheKeyGenerator::Generate("q" + std::to_string(i));
    CacheMetadata meta;
    meta.table = "t";
    meta.ngrams = {"ng" + std::to_string(i)};
    mygramdb::testing::RegisterResidentEntry(mgr, key, meta);
  }

  size_t mem10 = mgr.MemoryUsage();
  EXPECT_GT(mem10, mem0);
}

/**
 * @brief Test memory usage decreases on unregister
 */
TEST(InvalidationManagerTest, MemoryUsageDecreasesOnUnregister) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr(&cache);

  std::vector<CacheKey> keys;
  for (int i = 0; i < 20; ++i) {
    auto key = CacheKeyGenerator::Generate("q" + std::to_string(i));
    keys.push_back(key);
    CacheMetadata meta;
    meta.table = "t";
    meta.ngrams = {"ng" + std::to_string(i), "xg" + std::to_string(i)};
    mygramdb::testing::RegisterResidentEntry(mgr, key, meta);
  }

  size_t mem_full = mgr.MemoryUsage();

  // Remove half
  for (int i = 0; i < 10; ++i) {
    mgr.UnregisterCacheEntry(CacheEntryIdentity{keys[static_cast<size_t>(i)], 0});
  }

  size_t mem_half = mgr.MemoryUsage();
  EXPECT_LT(mem_half, mem_full);
}

/**
 * @brief Test entries with more ngrams use more memory
 */
TEST(InvalidationManagerTest, MemoryUsageReflectsNgramCount) {
  QueryCache cache(1024 * 1024, 10.0);
  InvalidationManager mgr1(&cache);
  InvalidationManager mgr2(&cache);

  // mgr1: few ngrams
  auto key1 = CacheKeyGenerator::Generate("q1");
  CacheMetadata meta1;
  meta1.table = "t";
  meta1.ngrams = {"a", "b"};
  mygramdb::testing::RegisterResidentEntry(mgr1, key1, meta1);

  // mgr2: many ngrams
  auto key2 = CacheKeyGenerator::Generate("q2");
  CacheMetadata meta2;
  meta2.table = "t";
  for (int i = 0; i < 50; ++i) {
    meta2.ngrams.push_back("ngram_" + std::to_string(i));
  }
  mygramdb::testing::RegisterResidentEntry(mgr2, key2, meta2);

  EXPECT_GT(mgr2.MemoryUsage(), mgr1.MemoryUsage());
}

// =============================================================================
// IsCJK consistency - Hiragana/Katakana invalidation
// =============================================================================

/**
 * @brief Test that Hiragana text invalidation works correctly
 *
 * Verifies that N-gram generation for cache invalidation uses the same
 * CJK classification as indexing (Hiragana = non-CJK = ascii_ngram_size).
 */
TEST(InvalidationManagerTest, HiraganaTextInvalidation) {
  QueryCache cache(1024 * 1024, 0.0);  // min_query_cost=0 to allow all inserts
  InvalidationManager mgr(&cache);

  // Register a cache entry with bigram ngrams for hiragana text "あいうえお"
  // Using ascii_ngram_size=2, kanji_ngram_size=1 (hiragana uses ascii_ngram_size)
  auto key1 = CacheKeyGenerator::Generate("hiragana_query");
  CacheMetadata meta1;
  meta1.table = "posts";
  // Hiragana bigrams: "あい", "いう", "うえ", "えお"
  meta1.ngrams = {"あい", "いう", "うえ", "えお"};
  std::sort(meta1.ngrams.begin(), meta1.ngrams.end());
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Invalidate with hiragana text - the changed text should yield the same bigrams
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "あいうえお", 2, 1);

  // Cache entry should be invalidated because N-grams match
  EXPECT_GE(invalidated.size(), 1) << "Hiragana text should invalidate matching cache entries";
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
}

/**
 * @brief Test that Katakana text invalidation works correctly
 */
TEST(InvalidationManagerTest, KatakanaTextInvalidation) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  auto key1 = CacheKeyGenerator::Generate("katakana_query");
  CacheMetadata meta1;
  meta1.table = "posts";
  // Katakana bigrams: "アイ", "イウ", "ウエ", "エオ"
  meta1.ngrams = {"アイ", "イウ", "ウエ", "エオ"};
  std::sort(meta1.ngrams.begin(), meta1.ngrams.end());
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  auto invalidated = InvalidatedKeys(mgr, "posts", "", "アイウエオ", 2, 1);

  EXPECT_GE(invalidated.size(), 1) << "Katakana text should invalidate matching cache entries";
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
}

/**
 * @brief Test mixed CJK (Kanji) + Hiragana text invalidation
 *
 * "東京の空" has:
 * - Kanji: 東, 京, 空 (kanji_ngram_size=1 -> unigrams "東", "京", "空")
 * - Hiragana: の (ascii_ngram_size=2 -> but single char, no bigram possible alone)
 * - Cross-boundary ngrams may be generated
 */
TEST(InvalidationManagerTest, MixedCJKHiraganaInvalidation) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  auto key1 = CacheKeyGenerator::Generate("mixed_query");
  CacheMetadata meta1;
  meta1.table = "posts";
  // Register with unigrams for kanji characters
  meta1.ngrams = {"東", "京", "空"};
  std::sort(meta1.ngrams.begin(), meta1.ngrams.end());
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Invalidate with the mixed text
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "東京の空", 2, 1);

  // Should invalidate because kanji unigrams match
  EXPECT_GE(invalidated.size(), 1) << "Mixed CJK+Hiragana should invalidate via kanji unigrams";
}

// =============================================================================
// C2: N-gram config change invalidation consistency
// =============================================================================

/**
 * @brief Test that ngram settings are stored in InvalidationMetadata
 *
 * When cache entries are created with specific ngram settings, those settings
 * should be preserved so that invalidation can use them if the config changes.
 */
TEST(InvalidationManagerTest, NgramSettingsStoredInMetadata) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");

  CacheMetadata meta;
  meta.table = "posts";
  meta.ngrams = {"he", "el", "ll", "lo"};  // bigrams from "hello"
  meta.ngram_size = 2;
  meta.kanji_ngram_size = 1;
  meta.cross_boundary_ngrams = false;
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta);

  EXPECT_EQ(1, mgr.GetTrackedEntryCount());
  EXPECT_EQ(4, mgr.GetTrackedNgramCount("posts"));
}

/**
 * @brief Test invalidation with changed ngram_size finds entries created with old settings
 *
 * Scenario: Cache entry was created with ngram_size=2 (bigrams).
 * Config is then changed to ngram_size=3 (trigrams).
 * When invalidation occurs with the new config, it should still find and
 * invalidate entries whose reverse index was built with the old bigram settings.
 */
TEST(InvalidationManagerTest, C2_ConfigChangeInvalidatesOldEntries) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Register cache entry created with ngram_size=2 (bigrams)
  auto key1 = CacheKeyGenerator::Generate("query_bigram");
  CacheMetadata meta1;
  meta1.table = "posts";
  // Bigrams for "hello": "he", "el", "ll", "lo"
  meta1.ngrams = {"el", "he", "ll", "lo"};
  meta1.ngram_size = 2;
  meta1.kanji_ngram_size = 1;
  meta1.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Now config changes to ngram_size=3. Invalidation is called with new settings.
  // INSERT "hello world" - trigrams would be: "hel", "ell", "llo", "wor", "orl", "rld"
  // With bigrams (old settings): "he", "el", "ll", "lo", "wo", "or", "rl", "ld"
  // The reverse index has bigrams, so trigram-based lookup would miss them.
  // Historical settings (ngram_size=2) are also checked.
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello world", 3, 1, true);

  // key1 should be invalidated because historical bigram generation finds "he", "el", etc.
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end())
      << "C2: Entry created with old ngram_size should be invalidated after config change";
}

/**
 * @brief Test invalidation with multiple historical ngram settings
 *
 * Entries created with different ngram settings should all be properly
 * invalidated when the config has changed.
 */
TEST(InvalidationManagerTest, C2_MultipleHistoricalSettings) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Entry 1: created with ngram_size=2
  auto key1 = CacheKeyGenerator::Generate("query_bigram");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"el", "he", "ll", "lo"};  // bigrams for "hello"
  meta1.ngram_size = 2;
  meta1.kanji_ngram_size = 1;
  meta1.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Entry 2: created with ngram_size=3 (maybe after a first config change)
  auto key2 = CacheKeyGenerator::Generate("query_trigram");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"ell", "hel", "llo"};  // trigrams for "hello"
  meta2.ngram_size = 3;
  meta2.kanji_ngram_size = 1;
  meta2.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Now config changes to ngram_size=4. Invalidation with new settings.
  // 4-grams for "hello": "hell", "ello"
  // Neither matches bigrams nor trigrams directly. But with historical settings,
  // bigrams and trigrams are also generated and matched.
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello", 4, 1, true);

  EXPECT_EQ(2, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end()) << "C2: Bigram entry should be invalidated";
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end()) << "C2: Trigram entry should be invalidated";
}

/**
 * @brief Test that entries with current settings still work normally
 *
 * When all entries use the same ngram settings as the current config,
 * invalidation works as it does without historical tracking.
 */
TEST(InvalidationManagerTest, C2_CurrentSettingsNoRegression) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Entry with ngram_size=3 matching current config
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"gol", "ola", "lan", "ang"};
  meta1.ngram_size = 3;
  meta1.kanji_ngram_size = 2;
  meta1.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Invalidation with same settings
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "golang tips", 3, 2, true);

  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
}

/**
 * @brief Test that entries with zero ngram_size (legacy) are handled gracefully
 *
 * Legacy entries have ngram_size=0. They should not
 * trigger historical settings lookup (treated as "unknown/current").
 */
TEST(InvalidationManagerTest, C2_LegacyZeroNgramSizeHandled) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Legacy entry with ngram_size=0 (not set)
  auto key1 = CacheKeyGenerator::Generate("query_legacy");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"hel", "ell", "llo"};
  // ngram_size defaults to 0 (legacy behavior)
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Invalidation with current settings should work via direct ngram match
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello", 3, 2, true);

  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
}

// =============================================================================
// Filter-only changes don't invalidate cache
// =============================================================================

/**
 * @brief Test that filter change invalidates entries with filters when text is unchanged
 *
 * When only filter columns change (text unchanged), cache entries with filter
 * conditions should be invalidated because their results may differ.
 */
TEST(InvalidationManagerTest, FilterChangeInvalidatesFilteredEntries) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Entry with filters (simulated by setting has_filters via CacheMetadata)
  auto key1 = CacheKeyGenerator::Generate("query_with_filter");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"hel", "ell", "llo"};
  meta1.filters = {{"status", query::FilterOp::EQ, "1"}};  // Has filters
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Entry without filters
  auto key2 = CacheKeyGenerator::Generate("query_no_filter");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"hel", "ell", "llo"};
  // No filters
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Filter-only change: same text, filter_columns_changed=true
  auto invalidated = InvalidatedKeys(mgr, "posts", "hello", "hello", 3, 2, true, true);

  // Only the entry with filters should be invalidated
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end())
      << "Entry with filters should be invalidated on filter-only change";
  EXPECT_FALSE(invalidated.find(key2) != invalidated.end())
      << "Entry without filters should NOT be invalidated on filter-only change";
}

/**
 * @brief Test that filter change does not invalidate entries without filters
 */
TEST(InvalidationManagerTest, FilterChangeDoesNotInvalidateUnfilteredEntries) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Only entries without filters
  auto key1 = CacheKeyGenerator::Generate("query1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"hel", "ell", "llo"};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  auto key2 = CacheKeyGenerator::Generate("query2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"wor", "orl", "rld"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Filter-only change with identical text
  auto invalidated = InvalidatedKeys(mgr, "posts", "hello", "hello", 3, 2, true, true);

  // No entries should be invalidated (none have filters)
  EXPECT_EQ(0, invalidated.size()) << "Entries without filters should not be invalidated on filter-only change";
}

/**
 * @brief Test that text change with filter change uses normal ngram invalidation
 *
 * When both text and filters change, normal ngram-based invalidation handles
 * the text part, and filter_columns_changed is additive (only matters when
 * changed_ngrams is empty).
 */
TEST(InvalidationManagerTest, TextChangeWithFilterChangeUsesNormalInvalidation) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Entry for "hello"
  auto key1 = CacheKeyGenerator::Generate("query_hello");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"hel", "ell", "llo"};
  meta1.filters = {{"status", query::FilterOp::EQ, "1"}};
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Entry for "world" without filters
  auto key2 = CacheKeyGenerator::Generate("query_world");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"wor", "orl", "rld"};
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Text changes from "hello" to "world" AND filters changed
  auto invalidated = InvalidatedKeys(mgr, "posts", "hello", "world", 3, 2, true, true);

  // Both should be invalidated via normal ngram-based invalidation
  EXPECT_EQ(2, invalidated.size());
  EXPECT_TRUE(invalidated.find(key1) != invalidated.end());
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end());
}

// =============================================================================
// table_ngram_settings_ auxiliary index consistency
// =============================================================================

/**
 * @brief Test that historical settings lookup is consistent after register/unregister cycles
 *
 * Verifies that config change invalidation via the refcounted
 * table_ngram_settings_ lookup still works after entries are unregistered.
 */
TEST(InvalidationManagerTest, P1_2_HistoricalSettingsAfterUnregister) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Register two entries with ngram_size=2 (old config)
  auto key1 = CacheKeyGenerator::Generate("q_bigram1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"he", "el", "ll", "lo"};
  meta1.ngram_size = 2;
  meta1.kanji_ngram_size = 1;
  meta1.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  auto key2 = CacheKeyGenerator::Generate("q_bigram2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"wo", "or", "rl", "ld"};
  meta2.ngram_size = 2;
  meta2.kanji_ngram_size = 1;
  meta2.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Unregister one entry - should decrement refcount but keep settings tracked
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key1, 0});

  // Invalidation with new config (ngram_size=3) should still find key2
  // because historical settings (ngram_size=2) are still tracked
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "world", 3, 1, true);

  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end()) << "Historical settings should survive partial unregister";
}

/**
 * @brief Test that historical settings are removed when all entries with those settings are gone
 */
TEST(InvalidationManagerTest, P1_2_HistoricalSettingsFullyRemoved) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Register one entry with ngram_size=2
  auto key1 = CacheKeyGenerator::Generate("q_bigram");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"he", "el"};
  meta1.ngram_size = 2;
  meta1.kanji_ngram_size = 1;
  meta1.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  // Register one entry with current ngram_size=3
  auto key2 = CacheKeyGenerator::Generate("q_trigram");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"hel", "ell"};
  meta2.ngram_size = 3;
  meta2.kanji_ngram_size = 1;
  meta2.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Unregister the bigram entry
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key1, 0});

  // Now only trigram entries exist. Invalidation with ngram_size=3 should
  // NOT generate historical bigrams (no entries with old settings remain).
  // This verifies the refcount properly drops to 0 and the setting is removed.
  // key2 should still be found via direct trigram match.
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello", 3, 1, true);

  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key2) != invalidated.end());
}

/**
 * @brief Test table_ngram_settings_ consistency through re-registration
 *
 * When a cache entry is re-registered with different ngram settings,
 * the old settings refcount should be decremented and new settings incremented.
 */
TEST(InvalidationManagerTest, P1_2_ReRegisterWithDifferentSettings) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  auto key = CacheKeyGenerator::Generate("query1");

  // Register with ngram_size=2
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"he", "el"};
  meta1.ngram_size = 2;
  meta1.kanji_ngram_size = 1;
  meta1.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta1);

  // Re-register same key with ngram_size=3
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"hel", "ell"};
  meta2.ngram_size = 3;
  meta2.kanji_ngram_size = 1;
  meta2.cross_boundary_ngrams = true;
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});
  mygramdb::testing::RegisterResidentEntry(mgr, key, meta2);

  // Invalidation with ngram_size=4 should NOT look up historical ngram_size=2
  // (it was replaced by ngram_size=3). Only ngram_size=3 should be historical.
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello", 4, 1, true);

  // key should be found via historical trigram generation
  EXPECT_EQ(1, invalidated.size());
  EXPECT_TRUE(invalidated.find(key) != invalidated.end());
}

/**
 * @brief Test table_ngram_settings_ consistency through ClearTable
 */
TEST(InvalidationManagerTest, P1_2_ClearTableCleansSettings) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Register entries with different settings for "posts"
  auto key1 = CacheKeyGenerator::Generate("q1");
  CacheMetadata meta1;
  meta1.table = "posts";
  meta1.ngrams = {"he", "el"};
  meta1.ngram_size = 2;
  meta1.kanji_ngram_size = 1;
  mygramdb::testing::RegisterResidentEntry(mgr, key1, meta1);

  auto key2 = CacheKeyGenerator::Generate("q2");
  CacheMetadata meta2;
  meta2.table = "posts";
  meta2.ngrams = {"hel", "ell"};
  meta2.ngram_size = 3;
  meta2.kanji_ngram_size = 1;
  mygramdb::testing::RegisterResidentEntry(mgr, key2, meta2);

  // Register entry for different table
  auto key3 = CacheKeyGenerator::Generate("q3");
  CacheMetadata meta3;
  meta3.table = "comments";
  meta3.ngrams = {"abc"};
  meta3.ngram_size = 2;
  meta3.kanji_ngram_size = 1;
  mygramdb::testing::RegisterResidentEntry(mgr, key3, meta3);

  // Clear only "posts" table
  mgr.ClearTable("posts");

  EXPECT_EQ(1, mgr.GetTrackedEntryCount());  // Only comments entry remains

  // Invalidation on posts should find nothing (no historical settings)
  auto invalidated = InvalidatedKeys(mgr, "posts", "", "hello", 3, 1, true);
  EXPECT_EQ(0, invalidated.size());

  // Comments entry should still work
  auto invalidated2 = InvalidatedKeys(mgr, "comments", "", "abc", 3, 1, true);
  EXPECT_EQ(1, invalidated2.size());
}

// =============================================================================
// Filter invalidation when text also changes
// =============================================================================

/**
 * @brief Test that filter-bearing entries are invalidated even when text also changes
 *
 * When both filter columns AND text change simultaneously, filter-bearing
 * cache entries must still be invalidated.
 */
TEST(InvalidationManagerTest, C8_FilterInvalidationNotBypassedWhenTextAlsoChanges) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Entry with filters but ngrams that do NOT overlap with the text change
  auto key_filter = CacheKeyGenerator::Generate("query_filter_only");
  CacheMetadata meta_filter;
  meta_filter.table = "posts";
  meta_filter.ngrams = {"zzz", "yyy"};  // No overlap with "hello" or "world"
  meta_filter.filters = {{"status", query::FilterOp::EQ, "active"}};
  mygramdb::testing::RegisterResidentEntry(mgr, key_filter, meta_filter);

  // Entry without filters
  auto key_no_filter = CacheKeyGenerator::Generate("query_no_filter");
  CacheMetadata meta_no_filter;
  meta_no_filter.table = "posts";
  meta_no_filter.ngrams = {"zzz", "yyy"};
  // No filters
  mygramdb::testing::RegisterResidentEntry(mgr, key_no_filter, meta_no_filter);

  // Both text AND filter columns changed: "hello" -> "world" with filter_columns_changed=true
  // changed_ngrams is NOT empty (text changed)
  auto invalidated = InvalidatedKeys(mgr, "posts", "hello", "world", 3, 2, true, true);

  // The filter-bearing entry should be invalidated even though changed_ngrams is non-empty
  EXPECT_TRUE(invalidated.find(key_filter) != invalidated.end())
      << "Filter-bearing entry must be invalidated when both text and filters change";

  // The no-filter entry should NOT be invalidated (no ngram overlap, no filters)
  EXPECT_FALSE(invalidated.find(key_no_filter) != invalidated.end())
      << "Entry without filters should not be invalidated by filter change alone";
}

// =============================================================================
// ClearTable uses table -> cache_keys reverse index for O(k) cost
// =============================================================================

/**
 * @brief Verify ClearTable correctly removes only the target table's entries
 *        when many tables share the manager.
 *
 * The performance improvement (O(k) instead of O(N)) is verified by reading
 * the algorithm in invalidation_manager.cpp; this test guards the functional
 * contract that must hold under either implementation: clearing one table out
 * of many leaves the others completely untouched.
 */
TEST(InvalidationManagerTest, ClearTableScalesWithTableSizeNotTotalSize) {
  QueryCache cache(64 * 1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  constexpr int kNumTables = 10;
  constexpr int kEntriesPerTable = 1000;
  constexpr int kTotalEntries = kNumTables * kEntriesPerTable;

  // Register kEntriesPerTable entries across kNumTables tables.
  for (int t = 0; t < kNumTables; ++t) {
    std::string table = "t" + std::to_string(t);
    for (int i = 0; i < kEntriesPerTable; ++i) {
      auto key = CacheKeyGenerator::Generate(table + "_q" + std::to_string(i));
      CacheMetadata meta;
      meta.table = table;
      meta.ngrams = {"ng" + std::to_string(i)};
      mygramdb::testing::RegisterResidentEntry(mgr, key, meta);
    }
  }

  ASSERT_EQ(static_cast<size_t>(kTotalEntries), mgr.GetTrackedEntryCount());

  // Clear one table; only its entries should disappear.
  mgr.ClearTable("t1");

  EXPECT_EQ(static_cast<size_t>(kTotalEntries - kEntriesPerTable), mgr.GetTrackedEntryCount())
      << "ClearTable must remove exactly the cleared table's entries";
  EXPECT_EQ(0, mgr.GetTrackedNgramCount("t1")) << "Cleared table must have no ngrams left";

  // Other tables must remain fully intact.
  for (int t = 0; t < kNumTables; ++t) {
    if (t == 1) {
      continue;
    }
    std::string table = "t" + std::to_string(t);
    EXPECT_EQ(static_cast<size_t>(kEntriesPerTable), mgr.GetTrackedNgramCount(table))
        << "Untouched table " << table << " must retain all its ngrams";
  }
}

/**
 * @brief Verify the table -> cache_keys reverse index is updated by
 *        ClearTable so subsequent invalidations against that table find
 *        zero entries.
 */
TEST(InvalidationManagerTest, ClearTableUpdatesReverseIndex) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Two tables; we only clear one.
  for (int i = 0; i < 50; ++i) {
    auto key_t1 = CacheKeyGenerator::Generate("t1_q" + std::to_string(i));
    CacheMetadata meta_t1;
    meta_t1.table = "t1";
    meta_t1.ngrams = {"hel", "ell", "llo"};  // overlap with "hello"
    mygramdb::testing::RegisterResidentEntry(mgr, key_t1, meta_t1);

    auto key_t2 = CacheKeyGenerator::Generate("t2_q" + std::to_string(i));
    CacheMetadata meta_t2;
    meta_t2.table = "t2";
    meta_t2.ngrams = {"hel", "ell", "llo"};
    mygramdb::testing::RegisterResidentEntry(mgr, key_t2, meta_t2);
  }

  // Sanity: invalidating t1 with "hello" hits all 50 entries.
  auto pre_clear = InvalidatedKeys(mgr, "t1", "", "hello", 3, 2);
  EXPECT_EQ(50, pre_clear.size());

  mgr.ClearTable("t1");

  // After ClearTable, no t1 entries should exist in the reverse index.
  auto post_clear = InvalidatedKeys(mgr, "t1", "", "hello", 3, 2);
  EXPECT_EQ(0, post_clear.size()) << "ClearTable must remove t1 entries from the reverse index";

  // t2 should be unaffected.
  auto t2_invalidated = InvalidatedKeys(mgr, "t2", "", "hello", 3, 2);
  EXPECT_EQ(50, t2_invalidated.size()) << "ClearTable on t1 must not touch t2";
}

// =============================================================================
// Filter invalidation scoping and related tests
// =============================================================================

/**
 * @brief UnregisterCacheEntryIdentities removes a batch under a single mutex
 *        acquisition and is functionally equivalent to the per-identity path.
 */
TEST(InvalidationManagerTest, UnregisterCacheEntryIdentitiesRemovesBatch) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  std::vector<CacheKey> keys;
  for (int i = 0; i < 20; ++i) {
    CacheMetadata meta;
    meta.table = "batch_test";
    meta.ngrams = {"abc", "bcd"};
    auto key = CacheKeyGenerator::Generate("batch_q" + std::to_string(i));
    mygramdb::testing::RegisterResidentEntry(mgr, key, meta);
    keys.push_back(key);
  }
  ASSERT_EQ(mgr.GetTrackedEntryCount(), 20U);

  const auto identities_of = [](std::vector<CacheKey>::const_iterator first,
                                std::vector<CacheKey>::const_iterator last) {
    std::vector<CacheEntryIdentity> identities;
    for (; first != last; ++first) {
      identities.push_back(CacheEntryIdentity{*first, 0});
    }
    return identities;
  };

  // Batch unregister of half the entries.
  mgr.UnregisterCacheEntryIdentities(identities_of(keys.begin(), keys.begin() + 10));
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 10U);

  // Empty batch is a no-op.
  mgr.UnregisterCacheEntryIdentities({});
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 10U);

  // Duplicates are tolerated (idempotent on missing identities after the first removal).
  auto second_half_with_dup = identities_of(keys.begin() + 10, keys.end());
  second_half_with_dup.push_back(CacheEntryIdentity{keys[10], 0});
  mgr.UnregisterCacheEntryIdentities(second_half_with_dup);
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);

  // Unknown identities are tolerated.
  mgr.UnregisterCacheEntryIdentities({CacheEntryIdentity{CacheKeyGenerator::Generate("never_registered"), 0}});
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
}

/**
 * @brief filter_columns_changed invalidation only walks entries that
 *        belong to the affected table. Entries on OTHER tables that happen to
 *        have filters must not be touched, and the cost must scale with the
 *        affected table's size, not the global cache size.
 */
TEST(InvalidationManagerTest, FilterColumnsChangedRestrictedToTargetTable) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  // Mix of tables and filter/no-filter entries.
  CacheMetadata meta_t1_filter;
  meta_t1_filter.table = "t1";
  meta_t1_filter.ngrams = {"abc"};
  meta_t1_filter.filters = {{"col1", query::FilterOp::EQ, "v"}};

  CacheMetadata meta_t1_nofilter;
  meta_t1_nofilter.table = "t1";
  meta_t1_nofilter.ngrams = {"def"};
  // no filters

  CacheMetadata meta_t2_filter;
  meta_t2_filter.table = "t2";
  meta_t2_filter.ngrams = {"ghi"};
  meta_t2_filter.filters = {{"col2", query::FilterOp::EQ, "w"}};

  std::vector<CacheKey> t1_filter_keys;
  for (int i = 0; i < 10; ++i) {
    auto key = CacheKeyGenerator::Generate("t1_f_" + std::to_string(i));
    mygramdb::testing::RegisterResidentEntry(mgr, key, meta_t1_filter);
    t1_filter_keys.push_back(key);
  }

  std::vector<CacheKey> t1_nofilter_keys;
  for (int i = 0; i < 10; ++i) {
    auto key = CacheKeyGenerator::Generate("t1_nf_" + std::to_string(i));
    mygramdb::testing::RegisterResidentEntry(mgr, key, meta_t1_nofilter);
    t1_nofilter_keys.push_back(key);
  }

  std::vector<CacheKey> t2_filter_keys;
  for (int i = 0; i < 10; ++i) {
    auto key = CacheKeyGenerator::Generate("t2_f_" + std::to_string(i));
    mygramdb::testing::RegisterResidentEntry(mgr, key, meta_t2_filter);
    t2_filter_keys.push_back(key);
  }

  // filter_columns_changed=true on t1: must invalidate only the 10 t1+filter
  // entries. t1 entries without filters and t2 entries (regardless of
  // filters) must NOT be invalidated.
  auto invalidated = InvalidatedKeys(mgr, "t1", "", "", 3, 2,
                                     /*cross_boundary_ngrams=*/true,
                                     /*filter_columns_changed=*/true);
  EXPECT_EQ(invalidated.size(), 10U);
  for (const auto& key : t1_filter_keys) {
    EXPECT_TRUE(invalidated.find(key) != invalidated.end()) << "t1 filtered entry must be invalidated";
  }
  for (const auto& key : t1_nofilter_keys) {
    EXPECT_FALSE(invalidated.find(key) != invalidated.end()) << "t1 unfiltered entry must NOT be invalidated";
  }
  for (const auto& key : t2_filter_keys) {
    EXPECT_FALSE(invalidated.find(key) != invalidated.end()) << "t2 entries must never be touched by t1 invalidation";
  }
}

namespace {

/** Registers one filtered and one text-sensitive entry on @p table. */
struct SweepFixture {
  CacheKey filtered_key;
  CacheKey text_sensitive_key;
  CacheKey plain_key;

  static SweepFixture Register(InvalidationManager& mgr, const std::string& table, const std::string& prefix) {
    SweepFixture fixture;

    CacheMetadata base;
    base.table = table;
    base.ngrams = {"zzz"};  // never produced by the texts used below
    base.ngram_size = 3;
    base.kanji_ngram_size = 2;

    fixture.filtered_key = CacheKeyGenerator::Generate(prefix + "-filtered");
    CacheMetadata filtered = base;
    filtered.filters = {{"status", query::FilterOp::EQ, "1"}};
    mygramdb::testing::RegisterResidentEntry(mgr, fixture.filtered_key, filtered);

    fixture.text_sensitive_key = CacheKeyGenerator::Generate(prefix + "-text-sensitive");
    CacheMetadata text_sensitive = base;
    text_sensitive.invalidate_on_any_text_change = true;
    mygramdb::testing::RegisterResidentEntry(mgr, fixture.text_sensitive_key, text_sensitive);

    fixture.plain_key = CacheKeyGenerator::Generate(prefix + "-plain");
    mygramdb::testing::RegisterResidentEntry(mgr, fixture.plain_key, base);

    return fixture;
  }
};

/** Runs both non-ngram sweeps at once and returns everything they invalidated. */
std::unordered_set<CacheKey> SweepFilterAndTextChange(InvalidationManager& mgr, const std::string& table) {
  return InvalidatedKeys(mgr, table, "aaa", "bbb", 3, 2,
                         /*cross_boundary_ngrams=*/true,
                         /*filter_columns_changed=*/true);
}

}  // namespace

/**
 * @test Unregistering an entry removes it from the non-ngram sweep indexes
 *
 * The filter-change and any-text-change sweeps are driven by dedicated reverse
 * indexes. If unregistration only cleaned up the general table index, an evicted
 * key would keep being reported as invalidated forever.
 */
TEST(InvalidationManagerTest, UnregisterRemovesEntryFromNonNgramSweepIndexes) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto fixture = SweepFixture::Register(mgr, "posts", "unreg");

  auto before = SweepFilterAndTextChange(mgr, "posts");
  ASSERT_TRUE(before.find(fixture.filtered_key) != before.end());
  ASSERT_TRUE(before.find(fixture.text_sensitive_key) != before.end());
  EXPECT_FALSE(before.find(fixture.plain_key) != before.end())
      << "an entry with neither filters nor text sensitivity must not be swept";

  mgr.UnregisterCacheEntry(CacheEntryIdentity{fixture.filtered_key, 0});
  mgr.UnregisterCacheEntry(CacheEntryIdentity{fixture.text_sensitive_key, 0});

  auto after = SweepFilterAndTextChange(mgr, "posts");
  EXPECT_TRUE(after.empty()) << "unregistered keys must not be reported by either sweep";
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 1U);
}

/**
 * @test Batch unregistration keeps the sweep indexes consistent
 */
TEST(InvalidationManagerTest, BatchUnregisterRemovesEntriesFromNonNgramSweepIndexes) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto fixture = SweepFixture::Register(mgr, "posts", "batch-unreg");

  mgr.UnregisterCacheEntryIdentities({CacheEntryIdentity{fixture.filtered_key, 0},
                                      CacheEntryIdentity{fixture.text_sensitive_key, 0},
                                      CacheEntryIdentity{fixture.plain_key, 0}});

  auto after = SweepFilterAndTextChange(mgr, "posts");
  EXPECT_TRUE(after.empty());
  EXPECT_EQ(mgr.GetTrackedEntryCount(), 0U);
}

/**
 * @test ClearTable drops the sweep indexes for that table only
 */
TEST(InvalidationManagerTest, ClearTableDropsNonNgramSweepIndexesForThatTableOnly) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  const auto posts = SweepFixture::Register(mgr, "posts", "ct-posts");
  const auto comments = SweepFixture::Register(mgr, "comments", "ct-comments");

  mgr.ClearTable("posts");

  auto posts_after = SweepFilterAndTextChange(mgr, "posts");
  EXPECT_TRUE(posts_after.empty()) << "ClearTable must purge the cleared table from both sweep indexes";

  auto comments_after = SweepFilterAndTextChange(mgr, "comments");
  EXPECT_TRUE(comments_after.find(comments.filtered_key) != comments_after.end())
      << "ClearTable on one table must not disturb another table's sweep indexes";
  EXPECT_TRUE(comments_after.find(comments.text_sensitive_key) != comments_after.end());
  EXPECT_FALSE(comments_after.find(posts.filtered_key) != comments_after.end());
}

/**
 * @test Clear() empties the sweep indexes
 */
TEST(InvalidationManagerTest, ClearEmptiesNonNgramSweepIndexes) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  SweepFixture::Register(mgr, "posts", "clear-posts");
  SweepFixture::Register(mgr, "comments", "clear-comments");

  mgr.Clear();

  EXPECT_TRUE(SweepFilterAndTextChange(mgr, "posts").empty());
  EXPECT_TRUE(SweepFilterAndTextChange(mgr, "comments").empty());
  EXPECT_EQ(mgr.MemoryUsage(), 0U);
}

/**
 * @test Re-registering a key with the sweep flags cleared drops it from the indexes
 *
 * Re-registration reuses the same cache key, so a stale membership left in
 * either sweep index would keep invalidating an entry whose query no longer has
 * filters or text sensitivity.
 */
TEST(InvalidationManagerTest, ReRegisterWithClearedFlagsLeavesNonNgramSweepIndexes) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  const auto key = CacheKeyGenerator::Generate("re-register");
  CacheMetadata sensitive;
  sensitive.table = "posts";
  sensitive.ngrams = {"zzz"};
  sensitive.ngram_size = 3;
  sensitive.kanji_ngram_size = 2;
  sensitive.filters = {{"status", query::FilterOp::EQ, "1"}};
  sensitive.invalidate_on_any_text_change = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key, sensitive);

  auto before = SweepFilterAndTextChange(mgr, "posts");
  ASSERT_TRUE(before.find(key) != before.end());

  CacheMetadata plain = sensitive;
  plain.filters.clear();
  plain.invalidate_on_any_text_change = false;
  mgr.UnregisterCacheEntry(CacheEntryIdentity{key, 0});
  mygramdb::testing::RegisterResidentEntry(mgr, key, plain);

  auto after = SweepFilterAndTextChange(mgr, "posts");
  EXPECT_TRUE(after.empty()) << "re-registration must drop stale sweep-index memberships";
}

// Changed n-grams supplied ahead of the call are used as-is, so a caller can
// extract them before entering its own critical section.
TEST(InvalidationManagerTest, PrecomputedChangedNgramsAreUsedWithoutReextraction) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  const auto key = CacheKeyGenerator::Generate("precomputed");
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"zzz"};
  metadata.ngram_size = 3;
  metadata.kanji_ngram_size = 2;
  metadata.cross_boundary_ngrams = true;
  mygramdb::testing::RegisterResidentEntry(mgr, key, metadata);

  // Identical texts change no n-gram, so only the supplied set can match.
  const ChangedNgrams precomputed{{NgramSetting{3, 2, true}, {"zzz"}}};
  const auto invalidated = InvalidatedKeys(mgr, "posts", "same text", "same text", 3, 2, true, false, &precomputed);
  EXPECT_EQ(invalidated, (std::unordered_set<CacheKey>{key}));
}

// A setting registered after the precompute is still extracted, so an entry
// using it is not missed.
TEST(InvalidationManagerTest, SettingMissingFromPrecomputedNgramsIsExtracted) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);

  const auto key = CacheKeyGenerator::Generate("late-setting");
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"ab"};
  metadata.ngram_size = 2;
  metadata.kanji_ngram_size = 1;
  metadata.cross_boundary_ngrams = false;
  mygramdb::testing::RegisterResidentEntry(mgr, key, metadata);

  const ChangedNgrams precomputed{{NgramSetting{3, 2, true}, {}}};
  const auto invalidated = InvalidatedKeys(mgr, "posts", "", "ab", 3, 2, true, false, &precomputed);
  EXPECT_EQ(invalidated, (std::unordered_set<CacheKey>{key}));
}

TEST(InvalidationManagerTest, PrecomputeCoversCurrentAndRegisteredSettings) {
  QueryCache cache(1024 * 1024, 0.0);
  InvalidationManager mgr(&cache);
  EXPECT_TRUE(mgr.PrecomputeChangedNgrams("posts", "", "abc", 3, 2, true).empty());

  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"ab"};
  metadata.ngram_size = 2;
  metadata.kanji_ngram_size = 1;
  metadata.cross_boundary_ngrams = false;
  mygramdb::testing::RegisterResidentEntry(mgr, CacheKeyGenerator::Generate("registered"), metadata);

  const auto changed = mgr.PrecomputeChangedNgrams("posts", "", "abc", 3, 2, true);
  ASSERT_EQ(changed.size(), 2U);
  const auto& current = changed.at(NgramSetting{3, 2, true});
  const auto& registered = changed.at(NgramSetting{2, 1, false});
  EXPECT_NE(std::find(current.begin(), current.end(), "abc"), current.end());
  EXPECT_NE(std::find(registered.begin(), registered.end(), "ab"), registered.end());
}

}  // namespace mygramdb::cache
