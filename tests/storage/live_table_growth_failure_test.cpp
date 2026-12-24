/**
 * @file live_table_growth_failure_test.cpp
 * @brief A live table that cannot grow ends the process; any other failed allocation only fails the operation
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <gtest/gtest.h>
#include <spdlog/sinks/stdout_sinks.h>
#include <spdlog/spdlog.h>

#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "index/index.h"
#include "storage/document_store.h"
#include "support/address_sanitizer.h"

namespace {

/// Allocations of [t_smallest, t_largest] bytes are counted; the one at t_refuse_at is refused.
thread_local size_t t_smallest = std::numeric_limits<size_t>::max();
thread_local size_t t_largest = 0;
thread_local int64_t t_refuse_at = -1;
thread_local int64_t t_seen = 0;
/// After the first refusal, every allocation is refused.
thread_local bool t_every_refusal = false;
thread_local bool t_exhausted = false;

bool RefuseAllocation(size_t size) {
  if (t_exhausted) {
    return true;
  }
  const bool refuse = size >= t_smallest && size <= t_largest && t_seen++ == t_refuse_at;
  t_exhausted = refuse && t_every_refusal;
  return refuse;
}

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
// Not inlined: GCC would see malloc() behind operator new, or free() on its pointer, and warn of a mismatch.
[[gnu::noinline]] void* operator new(std::size_t size) {
  void* memory = RefuseAllocation(size) ? nullptr : std::malloc(size == 0 ? 1 : size);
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

[[gnu::noinline]] void operator delete(void* memory) noexcept {
  std::free(memory);
}

[[gnu::noinline]] void operator delete(void* memory, std::size_t /*size*/) noexcept {
  std::free(memory);
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)

namespace mygramdb::storage {
namespace {

constexpr size_t kAnySize = std::numeric_limits<size_t>::max();
/// Every table allocation of the tests is larger, everything else smaller.
constexpr size_t kTableBytes = 1000;
/// The line itself, then the same text in the server log.
constexpr const char* kDeathLine =
    "mygramdb: fatal: could not enlarge an in-memory index or document table.*"
    "table_growth_failed.*could not enlarge an in-memory index or document table";

/// Runs @p work with allocation number @p refuse_at of the given sizes refused.
/// @return How many allocations of these sizes it asked for
int64_t RunRefusing(size_t smallest, size_t largest, int64_t refuse_at, const std::function<void()>& work) {
  t_seen = 0;
  t_refuse_at = refuse_at;
  t_smallest = smallest;
  t_largest = largest;
  try {
    work();
  } catch (const std::bad_alloc&) {
    // The operation failed.
  }
  t_smallest = kAnySize;
  t_largest = 0;
  return t_seen;
}

int64_t CountTableAllocations(const std::function<void()>& work) {
  return RunRefusing(kTableBytes, kAnySize, -1, work);
}

/// Entries at which a table grows with the next one.
size_t EntriesOfAFullTable() {
  absl::flat_hash_map<DocId, std::string> table;
  constexpr size_t kLargeEnough = 40;
  while (table.size() < kLargeEnough || CountTableAllocations([&table] { table.reserve(table.size() + 1); }) == 0) {
    table.emplace(static_cast<DocId>(table.size() + 1), "");
  }
  return table.size();
}

class LiveTableGrowthDeathTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previous_logger_ = spdlog::default_logger();
    spdlog::set_default_logger(
        std::make_shared<spdlog::logger>("server", std::make_shared<spdlog::sinks::stderr_sink_mt>()));
  }
  void TearDown() override { spdlog::set_default_logger(previous_logger_); }

  static FilterMap ColumnOfItsOwn(size_t number) {
    FilterMap filters;
    filters.emplace("column" + std::to_string(number), static_cast<int64_t>(number));
    return filters;
  }

  /// A store in which every table is full.
  static std::unique_ptr<DocumentStore> FullStore() {
    auto store = std::make_unique<DocumentStore>();
    const size_t entries = EntriesOfAFullTable();
    for (size_t i = 0; i < entries; ++i) {
      EXPECT_TRUE(store->AddDocument("pk" + std::to_string(1000 + i), ColumnOfItsOwn(i), "text", "Text").has_value());
    }
    return store;
  }

  /// The first @p growths table allocations of @p work end the process when refused.
  static void ExpectDeathAtEachGrowth(int64_t growths, const std::function<void()>& work) {
    for (int64_t growth = 0; growth < growths; ++growth) {
      SCOPED_TRACE("growth " + std::to_string(growth));
      EXPECT_EXIT(
          {
            RunRefusing(kTableBytes, kAnySize, growth, work);
            std::exit(0);
          },
          ::testing::KilledBySignal(SIGABRT), kDeathLine);
    }
  }

  std::shared_ptr<spdlog::logger> previous_logger_;
};

TEST_F(LiveTableGrowthDeathTest, InsertedDocument) {
  const auto twin = FullStore();
  const FilterMap filters = ColumnOfItsOwn(5000);
  const auto insert = [&filters](DocumentStore& store) {
    static_cast<void>(store.AddDocument("pk5000", filters, "text", "Text"));
  };
  // Both key tables, filters, columns and both texts; the filter index grows aside and comes after them.
  constexpr int64_t kGrowths = 6;
  ASSERT_GE(CountTableAllocations([&] { insert(*twin); }), kGrowths);
  const auto store = FullStore();
  ExpectDeathAtEachGrowth(kGrowths, [&] { insert(*store); });
}

TEST_F(LiveTableGrowthDeathTest, UpdatedDocumentThatHadNeitherFiltersNorText) {
  const auto store_with_bare_document = [] {
    auto store = FullStore();
    EXPECT_TRUE(store->AddDocument("pk5000").has_value());
    return store;
  };
  const FilterMap filters = ColumnOfItsOwn(5000);
  const auto update = [&filters](DocumentStore& store) {
    static_cast<void>(store.UpdateDocument(*store.GetDocId("pk5000"), filters, "text", "Text"));
  };
  constexpr int64_t kGrowths = 4;
  const auto twin = store_with_bare_document();
  ASSERT_GE(CountTableAllocations([&] { update(*twin); }), kGrowths);
  const auto store = store_with_bare_document();
  ExpectDeathAtEachGrowth(kGrowths, [&] { update(*store); });
}

TEST_F(LiveTableGrowthDeathTest, EndsWithItsLineWhenNoMemoryIsLeftForTheLog) {
  const auto store = FullStore();
  const auto insert_without_any_memory = [&store] {
    t_every_refusal = true;
    RunRefusing(kTableBytes, kAnySize, 0, [&store] { static_cast<void>(store->AddDocument("pk5000")); });
    std::exit(0);
  };
  EXPECT_EXIT(insert_without_any_memory(), ::testing::KilledBySignal(SIGABRT),
              "mygramdb: fatal: could not enlarge an in-memory index or document table");
}

TEST_F(LiveTableGrowthDeathTest, NewTermOfTheIndex) {
  const auto full_index = [] {
    auto index = std::make_unique<index::Index>(1);
    const size_t entries = EntriesOfAFullTable();
    for (size_t i = 0; i < entries; ++i) {
      index->AddDocument(1, std::string(1, static_cast<char>('!' + i)));
    }
    return index;
  };
  const auto add = [](index::Index& index) { index.AddDocument(2, "~"); };
  const auto add_batch = [](index::Index& index) { index.AddDocumentBatch({{2, "~"}}); };
  for (const std::function<void(index::Index&)>& operation :
       {std::function<void(index::Index&)>(add), std::function<void(index::Index&)>(add_batch)}) {
    const auto twin = full_index();
    ASSERT_EQ(CountTableAllocations([&] { operation(*twin); }), 1);
    const auto index = full_index();
    ExpectDeathAtEachGrowth(1, [&] { operation(*index); });
  }
}

/// Allocations as large as a table of LiveTableCostTest.
int64_t CountLargeTableAllocations(const std::function<void()>& work) {
  constexpr size_t kLargeTableBytes = 100000;
  return RunRefusing(kLargeTableBytes, kAnySize, -1, work);
}

/// A full table with deleted rows may double once; rebuilding it for every row that comes back is quadratic.
class LiveTableCostTest : public ::testing::Test {
 protected:
  static constexpr size_t kFullTable = 7168;  // 7/8 of 8192
  static constexpr size_t kPairs = 200;

  void SetUp() override {
    for (size_t i = 0; i < kFullTable; ++i) {
      ASSERT_TRUE(store_.AddDocument("pk" + std::to_string(100000 + i), {}, "text", "Text").has_value());
    }
  }

  DocumentStore store_;
};

TEST_F(LiveTableCostTest, DeletedAndInsertedRowsDoNotRebuildAFullTable) {
  if (mygramdb::testing::IsAddressSanitizerBuild()) {
    GTEST_SKIP() << "Under AddressSanitizer the hash table rebuilds itself on random insertions, so its allocations "
                    "cannot be counted";
  }
  const int64_t allocations = CountLargeTableAllocations([this] {
    for (size_t i = 0; i < kPairs; ++i) {
      ASSERT_TRUE(store_.RemoveDocument(static_cast<DocId>(i + 1)));
      ASSERT_TRUE(store_.AddDocument("pk" + std::to_string(200000 + i), {}, "text", "Text").has_value());
    }
  });
  // Both key tables and both texts.
  EXPECT_LE(allocations, 4);
}

TEST_F(LiveTableCostTest, ClearedAndRefilledTextsDoNotRebuildAFullTable) {
  if (mygramdb::testing::IsAddressSanitizerBuild()) {
    GTEST_SKIP() << "Under AddressSanitizer the hash table rebuilds itself on random insertions, so its allocations "
                    "cannot be counted";
  }
  const int64_t allocations = CountLargeTableAllocations([this] {
    for (size_t i = 0; i < kPairs; ++i) {
      const auto doc_id = static_cast<DocId>(i + 1);
      ASSERT_TRUE(store_.UpdateDocument(doc_id, {}, "", "").has_value());
      ASSERT_TRUE(store_.UpdateDocument(doc_id, {}, "text", "Text").has_value());
    }
  });
  EXPECT_LE(allocations, 2);
}

// Every other allocation of the same insert and update, the growth of the filter index included.
TEST(LiveTableGrowthTest, AnyOtherRefusedAllocationOnlyFailsTheOperation) {
  if (mygramdb::testing::IsAddressSanitizerBuild()) {
    GTEST_SKIP() << "Under AddressSanitizer the hash table rebuilds itself on insertion, so a refused allocation falls "
                    "inside a live table";
  }
  FilterMap filters;
  filters.emplace("status", std::string(100, 's'));
  const std::string key(100, 'k');
  const std::string text(100, 't');
  for (const bool is_update : {false, true}) {
    SCOPED_TRACE(is_update ? "update" : "insert");
    int failed = 0;
    for (int64_t position = 0;; ++position) {
      SCOPED_TRACE("allocation " + std::to_string(position));
      DocumentStore store;
      // Leaves room in every table.
      for (int i = 0; i < 8; ++i) {
        ASSERT_TRUE(store.AddDocument("pk" + std::to_string(i), filters, "text", "Text").has_value());
      }
      ASSERT_TRUE(store.AddDocument("bare").has_value());
      const DocId bare = *store.GetDocId("bare");
      bool done = false;
      const int64_t seen = RunRefusing(1, kAnySize, position, [&] {
        done = is_update ? store.UpdateDocument(bare, filters, text, text).has_value()
                         : store.AddDocument(key, filters, text, text).has_value();
      });
      // The log line after a finished insert can fail too, so the row counts, not the answer.
      EXPECT_EQ(store.Size(), store.GetDocId(key).has_value() ? 10U : 9U);
      EXPECT_TRUE(!done || is_update || store.GetDocId(key).has_value());
      EXPECT_TRUE(store.GetDocId("pk0").has_value());
      if (seen <= position) {
        EXPECT_TRUE(done);
        break;
      }
      failed += done ? 0 : 1;
      if (!done) {
        const auto again = is_update ? store.UpdateDocument(bare, filters, text, text).has_value()
                                     : store.AddDocument(key, filters, text, text).has_value();
        EXPECT_TRUE(again);
      }
    }
    EXPECT_GT(failed, 0);
  }
}

}  // namespace
}  // namespace mygramdb::storage
