/**
 * @file cache_allocation_failure_test.cpp
 * @brief Running out of memory while a result is stored leaves the cache consistent
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cache/cache_entry.h"
#include "cache/cache_key.h"
#include "cache/cache_manager.h"
#include "cache/query_cache.h"
#include "cache_test_fixtures.h"
#include "config/config.h"
#include "config/runtime_variable_manager.h"
#include "index/index.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace {

/// Allocations this thread may still make before exactly one fails; negative never fails.
thread_local int64_t t_allowance = -1;

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
[[gnu::noinline]] void* operator new(std::size_t size) {
  if (t_allowance >= 0 && t_allowance-- == 0) {
    throw std::bad_alloc();
  }
  void* memory = std::malloc(size == 0 ? 1 : size);
  if (memory == nullptr) {
    throw std::bad_alloc();
  }
  return memory;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
[[gnu::noinline]] void* operator new(std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
  try {
    return ::operator new(size);
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* memory) noexcept {
  std::free(memory);
}

[[gnu::noinline]] void operator delete(void* memory, std::size_t /*size*/) noexcept {
  std::free(memory);
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)

namespace mygramdb::cache {
namespace {

/// Runs @p action with its allocation number @p failing refused. Returns whether the action got that far.
template <typename Action>
bool RunWithFailingAllocation(int64_t failing, Action&& action) {
  t_allowance = failing;
  try {
    action();
  } catch (const std::bad_alloc&) {
    // What it left behind is what the tests look at.
  }
  const bool reached = t_allowance < 0;
  t_allowance = -1;
  return reached;
}

CacheMetadata PostsMetadata(uint64_t generation) {
  CacheMetadata metadata;
  metadata.table = "posts";
  metadata.ngrams = {"foo"};
  metadata.entry_generation = generation;
  return metadata;
}

}  // namespace

TEST(CacheAllocationFailureTest, AStoredResultIsAlwaysInvalidatedByARowChange) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 1024 * 1024;
  config.min_query_cost_ms = 0.0;
  config.ttl_seconds = 0;
  const auto query = CreateQuery("posts", "foobar");

  int64_t failing = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    CacheManager manager(config, CreateTestNgramConfigs());
    auto pending = manager.BeginInsert(query, {"foo", "oob", "oba", "bar"}, 3, 2, true);
    ASSERT_TRUE(pending.has_value());
    reached = RunWithFailingAllocation(failing,
                                       [&] { manager.InsertIfPending(std::move(*pending), query, {1, 2, 3}, 10.0); });
    pending.reset();

    manager.Invalidate("posts", "", "foobar", false);
    EXPECT_FALSE(manager.Lookup(query).has_value()) << "the result outlived its registration";
  }
  EXPECT_GT(failing, 10);
}

TEST(CacheAllocationFailureTest, AStoreThatRunsOutOfMemoryIsGivenUpWithoutAnException) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 1024 * 1024;
  config.min_query_cost_ms = 0.0;
  config.ttl_seconds = 0;
  const auto query = CreateQuery("posts", "foobar");
  const std::vector<std::string> ngrams = {"foo", "oob", "oba", "bar"};
  const std::vector<DocId> result = {1, 2, 3};

  for (const bool at_begin : {true, false}) {
    SCOPED_TRACE(at_begin ? "begin" : "insert");
    int64_t failing = 0;
    size_t given_up = 0;
    for (bool reached = true; reached; ++failing) {
      SCOPED_TRACE(failing);
      CacheManager manager(config, CreateTestNgramConfigs());
      std::optional<CacheManager::PendingInsert> pending;
      bool stored = false;
      if (!at_begin) {
        pending = manager.BeginInsert(query, ngrams, 3, 2, true);
        ASSERT_TRUE(pending.has_value());
      }

      t_allowance = failing;
      try {
        if (at_begin) {
          pending = manager.BeginInsert(query, ngrams, 3, 2, true);
        } else {
          stored = manager.InsertIfPending(std::move(*pending), query, result, 10.0);
        }
      } catch (const std::bad_alloc&) {
        ADD_FAILURE() << "the search that has its result would fail with the store";
      }
      reached = t_allowance < 0;
      t_allowance = -1;

      if (at_begin ? !pending.has_value() : !stored) {
        ++given_up;
        const auto stats = manager.GetStatistics();
        EXPECT_FALSE(manager.Lookup(query).has_value());
        EXPECT_EQ(stats.current_entries, 0U);
        EXPECT_EQ(stats.current_memory_bytes, 0U);
        EXPECT_EQ(stats.invalidation_index_memory_bytes, 0U);
        EXPECT_EQ(manager.GetTrackedInvalidationEntries(), 0U);
      }
    }
    EXPECT_GT(given_up, 5U);
  }
}

TEST(CacheAllocationFailureTest, ASearchIsAnsweredWhenItsStoreRunsOutOfMemory) {
  config::CacheConfig cache_config;
  cache_config.enabled = true;
  cache_config.max_memory_bytes = 1024 * 1024;
  cache_config.min_query_cost_ms = 0.0;
  cache_config.ttl_seconds = 0;
  const config::Config config;
  index::Index index(3, 2);
  storage::DocumentStore store;
  const std::string text = "foobar";
  const auto doc_id = store.AddDocument("1", {}, text);
  ASSERT_TRUE(doc_id.has_value());
  index.AddDocument(*doc_id, text);
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "posts";
  query.search_text = text;
  query.limit = 100;

  // One letter per refused allocation: the search failed (F), or was answered and its result stored (S) or not (N).
  std::string outcomes;
  int64_t failing = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    CacheManager manager(cache_config, CreateTestNgramConfigs());
    server::search_pipeline::FullPipelineParams params;
    params.current_index = &index;
    params.current_doc_store = &store;
    params.full_config = &config;
    params.cache_manager = &manager;
    params.ngram_size = 3;
    params.kanji_ngram_size = 2;
    std::vector<DocId> results;
    reached = RunWithFailingAllocation(failing, [&] {
      auto output = server::search_pipeline::ExecuteFullPipeline(query, params);
      if (output.has_value()) {
        results = std::move(output->results);
      }
    });
    if (results.empty()) {
      outcomes += 'F';
      continue;
    }
    EXPECT_EQ(results, std::vector<DocId>{*doc_id});
    const bool stored = manager.GetStatistics().current_entries == 1;
    outcomes += stored ? 'S' : 'N';
    EXPECT_EQ(manager.GetTrackedInvalidationEntries(), stored ? 1U : 0U);
  }

  // The search itself allocates between the registration and the insert, so its failures separate the two.
  const size_t last_failed = outcomes.rfind('F');
  ASSERT_NE(last_failed, std::string::npos) << outcomes;
  EXPECT_LT(outcomes.find('N'), last_failed) << "refused while the registration is made: " << outcomes;
  EXPECT_NE(outcomes.find('N', last_failed), std::string::npos) << "refused while the result is stored: " << outcomes;
}

TEST(CacheAllocationFailureTest, AFailedInsertLeavesNoTraceAndCanBeRepeated) {
  const CacheKey key = CacheKeyGenerator::Generate("repeated");
  // An emptied cache keeps its hash table arrays, so "nothing left behind" is what a clean insert leaves.
  size_t emptied_bytes = 0;
  {
    QueryCache cache(1024 * 1024, 0.0);
    ASSERT_TRUE(cache.Insert(key, {1, 2, 3}, PostsMetadata(1), 10.0));
    cache.ClearTable("posts");
    emptied_bytes = cache.MemoryUsage();
  }

  int64_t failing = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    QueryCache cache(1024 * 1024, 0.0);
    bool inserted = false;
    reached =
        RunWithFailingAllocation(failing, [&] { inserted = cache.Insert(key, {1, 2, 3}, PostsMetadata(1), 10.0); });
    if (!inserted) {
      const auto stats = cache.GetStatistics();
      EXPECT_EQ(stats.current_entries, 0U);
      EXPECT_EQ(stats.current_memory_bytes, 0U);
      EXPECT_FALSE(cache.Lookup(key).has_value());
      EXPECT_LE(cache.MemoryUsage(), emptied_bytes);
      ASSERT_TRUE(cache.Insert(key, {1, 2, 3}, PostsMetadata(2), 10.0));
    }
    EXPECT_TRUE(cache.Lookup(key).has_value());
    cache.ClearTable("posts");
    EXPECT_EQ(cache.GetStatistics().current_entries, 0U);
    EXPECT_EQ(cache.MemoryUsage(), emptied_bytes);
  }
  EXPECT_GT(failing, 5);
}

TEST(CacheAllocationFailureTest, EveryEvictedEntryIsReportedWhenTheInsertFails) {
  constexpr size_t kBudget = 4096;
  int64_t failing = 0;
  size_t failures_after_eviction = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    QueryCache cache(kBudget, 0.0);
    size_t reported = 0;
    cache.SetEvictionCallback(
        [&reported](const std::vector<CacheEntryIdentity>& entries) { reported += entries.size(); });
    uint64_t stored = 0;
    while (reported == 0) {
      ++stored;
      ASSERT_TRUE(
          cache.Insert(CacheKeyGenerator::Generate(std::to_string(stored)), {1, 2, 3}, PostsMetadata(stored), 10.0));
    }

    // The cache is full now: some of the next inserts evict again, and each of them may fail.
    for (int next = 0; next < 4; ++next) {
      const uint64_t evicted_before = cache.GetStatistics().evictions;
      const uint64_t generation = ++stored;
      const CacheKey key = CacheKeyGenerator::Generate(std::to_string(generation));
      bool inserted = false;
      const bool failed = RunWithFailingAllocation(
          failing, [&] { inserted = cache.Insert(key, {1, 2, 3}, PostsMetadata(generation), 10.0); });
      reached = next == 0 ? failed : (reached || failed);
      if (!inserted && cache.GetStatistics().evictions > evicted_before) {
        ++failures_after_eviction;
      }
      EXPECT_EQ(reported, cache.GetStatistics().evictions) << "an evicted entry keeps its registration";
    }
  }
  EXPECT_GT(failures_after_eviction, 0U) << "no insert failed after it had evicted";
}

TEST(CacheAllocationFailureTest, EveryEvictedEntryIsReportedWhenABatchFails) {
  constexpr size_t kBatchSize = 8;
  int64_t failing = 0;
  size_t cut_short = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    QueryCache cache(1024 * 1024, 0.0, 0, true, kBatchSize);
    size_t reported = 0;
    cache.SetEvictionCallback(
        [&reported](const std::vector<CacheEntryIdentity>& entries) { reported += entries.size(); });
    for (uint64_t id = 1; id <= kBatchSize; ++id) {
      ASSERT_TRUE(cache.Insert(CacheKeyGenerator::Generate(std::to_string(id)), {1, 2, 3}, PostsMetadata(id), 10.0));
    }
    reached = RunWithFailingAllocation(failing, [&] { cache.EvictBatch(std::nullopt); });
    const uint64_t evicted = cache.GetStatistics().evictions;
    EXPECT_EQ(reported, evicted) << "an evicted entry keeps its registration";
    cut_short += evicted > 0 && evicted < kBatchSize ? 1 : 0;
  }
  EXPECT_GT(cut_short, 0U) << "no batch failed after its first eviction";
}

TEST(CacheAllocationFailureTest, AnEntryStaysInTheLruListWhenAMaintenancePassFails) {
  constexpr size_t kEntries = 8;
  int64_t failing = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    QueryCache cache(1024 * 1024, 0.0, 0, true, kEntries, /*start_background_worker=*/false);
    for (uint64_t id = 1; id <= kEntries; ++id) {
      const CacheKey key = CacheKeyGenerator::Generate(std::to_string(id));
      ASSERT_TRUE(cache.Insert(key, {1, 2, 3}, PostsMetadata(id), 10.0));
      ASSERT_TRUE(cache.Lookup(key).has_value());
    }
    reached = RunWithFailingAllocation(failing, [&] { cache.RefreshLRUForTesting(); });
    EXPECT_EQ(cache.EvictBatch(std::nullopt), kEntries) << "an entry the list has lost can never be evicted";
  }
}

TEST(CacheAllocationFailureTest, EveryClearedEntryIsReportedWhenATableClearFails) {
  constexpr size_t kEntries = 9;
  int64_t failing = 0;
  size_t cut_short = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    QueryCache cache(1024 * 1024, 0.0, 0, true, 1, /*start_background_worker=*/false);
    size_t reported = 0;
    cache.SetEvictionCallback(
        [&reported](const std::vector<CacheEntryIdentity>& entries) { reported += entries.size(); });
    for (uint64_t id = 1; id <= kEntries; ++id) {
      ASSERT_TRUE(cache.Insert(CacheKeyGenerator::Generate(std::to_string(id)), {1, 2, 3}, PostsMetadata(id), 10.0));
    }
    reached = RunWithFailingAllocation(failing, [&] { cache.ClearTable("posts"); });
    const size_t left = cache.GetStatistics().current_entries;
    EXPECT_EQ(reported, kEntries - left) << "a cleared entry keeps its registration";
    cut_short += left > 0 && left < kEntries ? 1 : 0;
  }
  EXPECT_GT(cut_short, 0U) << "no clear failed after its first removal";
}

TEST(CacheAllocationFailureTest, EveryPurgedEntryIsReportedWhenAMaintenancePassFails) {
  constexpr size_t kEntries = 8;
  int64_t failing = 0;
  size_t cut_short = 0;
  for (bool reached = true; reached; ++failing) {
    SCOPED_TRACE(failing);
    QueryCache cache(1024 * 1024, 0.0, 0, true, 1, /*start_background_worker=*/false);
    size_t reported = 0;
    cache.SetEvictionCallback(
        [&reported](const std::vector<CacheEntryIdentity>& entries) { reported += entries.size(); });
    for (uint64_t id = 1; id <= kEntries; ++id) {
      const CacheKey key = CacheKeyGenerator::Generate(std::to_string(id));
      ASSERT_TRUE(cache.Insert(key, {1, 2, 3}, PostsMetadata(id), 10.0));
      ASSERT_TRUE(cache.MarkInvalidated(CacheEntryIdentity{key, id}));
    }
    reached = RunWithFailingAllocation(failing, [&] { cache.RefreshLRUForTesting(); });
    const size_t left = cache.GetStatistics().current_entries;
    EXPECT_EQ(reported, kEntries - left) << "a purged entry keeps its registration";
    cut_short += left > 0 && left < kEntries ? 1 : 0;
  }
  EXPECT_GT(cut_short, 0U) << "no pass failed after its first removal";
}

TEST(CacheAllocationFailureTest, AFullClearNeedsNoMemory) {
  config::CacheConfig config;
  config.enabled = true;
  config.max_memory_bytes = 1024 * 1024;
  config.min_query_cost_ms = 0.0;
  config.ttl_seconds = 0;
  // The worker leaves the invalidated entry in the queue, so switching off has it to work through.
  config.invalidation.max_delay_ms = 600000;
  const auto kept = CreateQuery("posts", "foobar");
  const auto invalidated = CreateQuery("posts", "xyzzy");

  for (const bool switch_off : {true, false}) {
    SCOPED_TRACE(switch_off ? "switched off" : "cleared");
    int64_t failing = 0;
    for (bool reached = true; reached; ++failing) {
      SCOPED_TRACE(failing);
      CacheManager manager(config, CreateTestNgramConfigs());
      auto pending = manager.BeginInsert(kept, {"foo", "oob", "oba", "bar"}, 3, 2, true);
      ASSERT_TRUE(pending.has_value());
      ASSERT_TRUE(manager.InsertIfPending(std::move(*pending), kept, {1, 2, 3}, 10.0));
      pending = manager.BeginInsert(invalidated, {"xyz", "yzz", "zzy"}, 3, 2, true);
      ASSERT_TRUE(pending.has_value());
      ASSERT_TRUE(manager.InsertIfPending(std::move(*pending), invalidated, {4}, 10.0));
      manager.Invalidate("posts", "", "xyzzy", false);
      ASSERT_GT(manager.GetStatistics().invalidation_queue_memory_bytes, 0U);

      bool done = false;
      reached = RunWithFailingAllocation(failing, [&] {
        switch_off ? manager.Disable() : manager.Clear();
        done = true;
      });
      EXPECT_TRUE(done) << "it gave up for lack of memory";
      EXPECT_EQ(manager.IsEnabled(), !switch_off);
      EXPECT_EQ(manager.GetStatistics().current_entries, 0U);
      EXPECT_EQ(manager.GetTrackedInvalidationEntries(), 0U);

      // A row change the switched-off cache does not see must not leave an old result to serve.
      manager.Invalidate("posts", "", "foobar", false);
      ASSERT_TRUE(manager.Enable());
      EXPECT_FALSE(manager.Lookup(kept).has_value()) << "a result from before the row change is served";
    }
  }
}

TEST(CacheAllocationFailureTest, ASetThatRunsOutOfMemoryHasChangedNothing) {
  using Assignments = std::vector<std::pair<std::string, std::string>>;
  config::Config config;
  config.replication.enable = false;
  config.cache.enabled = true;
  config.cache.max_memory_bytes = 64 * 1024 * 1024;
  config.tables.emplace_back();
  config.tables[0].name = "posts";

  for (const Assignments& assignments :
       {Assignments{{"cache.enabled", "false"}}, Assignments{{"api.default_limit", "7"}, {"cache.ttl_seconds", "9"}}}) {
    const std::string& name = assignments[0].first;
    SCOPED_TRACE(name);
    // The first SET of a process sets up more than the later ones; keep that out of the sweep.
    auto first = config::RuntimeVariableManager::Create(config);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE((*first)->SetVariables(assignments).has_value());

    int64_t failing = 0;
    size_t failed = 0;
    for (bool reached = true; reached; ++failing) {
      SCOPED_TRACE(failing);
      CacheManager cache(config.cache, CreateTestNgramConfigs());
      auto manager = config::RuntimeVariableManager::Create(config);
      ASSERT_TRUE(manager.has_value());
      (*manager)->SetCacheManager(&cache);
      const auto before = (*manager)->GetVariable(name);
      ASSERT_TRUE(before.has_value());

      bool done = false;
      reached = RunWithFailingAllocation(failing, [&] { done = (*manager)->SetVariables(assignments).has_value(); });
      const auto after = (*manager)->GetVariable(name);
      ASSERT_TRUE(after.has_value());
      EXPECT_EQ(done, *after != *before) << "the answer does not say what the SET did";
      EXPECT_EQ(*(*manager)->GetVariable("cache.enabled") == "true", cache.IsEnabled());
      failed += done ? 0 : 1;
    }
    EXPECT_GT(failed, 5U);
    EXPECT_LT(failed + 1, static_cast<size_t>(failing)) << "no allocation was refused after the change";
  }
}

}  // namespace mygramdb::cache
