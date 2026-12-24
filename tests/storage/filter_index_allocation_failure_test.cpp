/**
 * @file filter_index_allocation_failure_test.cpp
 * @brief What the filter index does when a bitmap allocation fails.
 *
 * A filter answers which documents a value selects, so an allocation failure
 * that goes unreported does not degrade the answer -- it changes it, and the
 * caller cannot tell the difference between "no document has this value" and
 * "the index could not record the document that does".
 *
 * Roaring bitmaps allocate through their own hook rather than operator new,
 * which lets this binary fail exactly the allocations the filter index makes
 * while leaving every other allocation in the process alone. The switch lives
 * here, not in the production code.
 */

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <limits>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "storage/document_store.h"
#include "storage/filter_index.h"
#include "support/address_sanitizer.h"
#include "support/filter_index_test_access.h"
#include "support/roaring_alloc_hook.h"
#include "utils/roaring_bitmap_ptr.h"

namespace {

thread_local bool g_fail_cpp_allocations = false;

/// C++ allocations still allowed before exactly one fails; negative disables the countdown.
thread_local int64_t g_cpp_allowance = -1;

void* AllocateCppMemory(size_t size, size_t alignment) noexcept {
  if (g_fail_cpp_allocations) {
    return nullptr;
  }
  if (g_cpp_allowance == 0) {
    g_cpp_allowance = -1;
    return nullptr;
  }
  if (g_cpp_allowance > 0) {
    --g_cpp_allowance;
  }
  if (alignment <= alignof(std::max_align_t)) {
    return std::malloc(size == 0 ? 1 : size);
  }
  void* ptr = nullptr;
  return posix_memalign(&ptr, alignment, size == 0 ? 1 : size) == 0 ? ptr : nullptr;
}

}  // namespace

[[gnu::noinline]] void* operator new(size_t size) {
  if (void* ptr = AllocateCppMemory(size, alignof(std::max_align_t)); ptr != nullptr) {
    return ptr;
  }
  throw std::bad_alloc();
}

[[gnu::noinline]] void* operator new[](size_t size) {
  return ::operator new(size);
}

[[gnu::noinline]] void* operator new(size_t size, const std::nothrow_t&) noexcept {
  return AllocateCppMemory(size, alignof(std::max_align_t));
}

[[gnu::noinline]] void* operator new[](size_t size, const std::nothrow_t& tag) noexcept {
  return ::operator new(size, tag);
}

[[gnu::noinline]] void* operator new(size_t size, std::align_val_t alignment) {
  if (void* ptr = AllocateCppMemory(size, static_cast<size_t>(alignment)); ptr != nullptr) {
    return ptr;
  }
  throw std::bad_alloc();
}

[[gnu::noinline]] void* operator new[](size_t size, std::align_val_t alignment) {
  return ::operator new(size, alignment);
}

[[gnu::noinline]] void* operator new(size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
  return AllocateCppMemory(size, static_cast<size_t>(alignment));
}

[[gnu::noinline]] void* operator new[](size_t size, std::align_val_t alignment, const std::nothrow_t& tag) noexcept {
  return ::operator new(size, alignment, tag);
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* ptr) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete[](void* ptr) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete(void* ptr, size_t) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete[](void* ptr, size_t) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete(void* ptr, const std::nothrow_t&) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete[](void* ptr, const std::nothrow_t&) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete(void* ptr, std::align_val_t) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete[](void* ptr, std::align_val_t) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete(void* ptr, size_t, std::align_val_t) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete[](void* ptr, size_t, std::align_val_t) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete(void* ptr, std::align_val_t, const std::nothrow_t&) noexcept {
  std::free(ptr);
}
[[gnu::noinline]] void operator delete[](void* ptr, std::align_val_t, const std::nothrow_t&) noexcept {
  std::free(ptr);
}

namespace mygramdb::storage {

namespace {

using mygramdb::testing::FailingRoaringAllocations;
using mygramdb::testing::RoaringAllocationHook;

class FilterIndexAllocationFailureTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { RoaringAllocationHook::Install(); }

  /// Doc ids selected by (column, value); empty when the value is not indexed.
  static std::vector<DocId> Selected(const FilterIndex& index, std::string_view column, const FilterValue& value) {
    std::vector<DocId> doc_ids;
    index.CollectEqDocIds(column, FilterIndex::SerializeFilterValue(value), doc_ids);
    return doc_ids;
  }

  /// Whether (column, value) has an entry at all, regardless of what it selects.
  static bool Indexed(const FilterIndex& index, std::string_view column, const FilterValue& value) {
    std::vector<DocId> doc_ids;
    return index.CollectEqDocIds(column, FilterIndex::SerializeFilterValue(value), doc_ids);
  }

  /// Doc ids storing a non-NULL value in @p column.
  static std::vector<DocId> Present(const FilterIndex& index, const std::string& column) {
    auto bitmap = mygram::utils::MakeEmptyRoaring();
    EXPECT_TRUE(index.OrPresentBitmapInto(column, bitmap.get()));
    return mygram::utils::RoaringToVector(*bitmap);
  }
};

/**
 * @brief A document the index could not record must not read as "not present".
 *
 * This is the whole contract: whatever the index cannot do, the caller has to
 * be able to see. Dropping the document and returning normally makes the index
 * disagree with the data with nothing to show for it.
 */
TEST_F(FilterIndexAllocationFailureTest, AddDocumentReportsWhatItCouldNotIndex) {
  FilterIndex index;
  const FilterMap filters{{"category", FilterValue{std::string("tech")}}};

  Expected<void, Error> added;
  {
    FailingRoaringAllocations fail_next(0);
    added = index.AddDocument(1, filters);
  }

  ASSERT_FALSE(added.has_value()) << "the document was dropped from the index without the caller being told";
  EXPECT_EQ(added.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_FALSE(Indexed(index, "category", FilterValue{std::string("tech")}));
}

/**
 * @brief A document is indexed under all of its values or under none of them.
 *
 * Failing on one column while another one stands would leave the document
 * selectable by one filter and invisible to another, which is a state no caller
 * can reason about. Rolling back must also leave every other document alone.
 *
 * NULL values are counted as live columns but allocate nothing, so the one
 * value that does allocate is where the memory runs out, wherever the map
 * happens to visit it.
 */
TEST_F(FilterIndexAllocationFailureTest, AddDocumentRollsBackTheColumnsItAlreadyApplied) {
  FilterIndex index;
  const FilterMap filters{{"created_at", FilterValue{std::monostate{}}},
                          {"deleted_at", FilterValue{std::monostate{}}},
                          {"region", FilterValue{std::string("east")}}};

  Expected<void, Error> added;
  {
    FailingRoaringAllocations fail_new_values(0);
    added = index.AddDocument(1, filters);
  }

  ASSERT_FALSE(added.has_value());
  EXPECT_FALSE(Indexed(index, "region", FilterValue{std::string("east")}));
  EXPECT_FALSE(index.HasColumn("created_at")) << "a column the document was rolled out of is still counted";
  EXPECT_FALSE(index.HasColumn("deleted_at"));
  EXPECT_FALSE(index.HasColumn("region"));
  EXPECT_TRUE(FilterIndexTestAccess::Entries(index).empty()) << "the rolled-back document left entries behind";
}

/**
 * @brief An update that cannot be applied leaves the previous values in place.
 *
 * The document keeps answering the filter it answered before. What must not
 * happen is the old values being taken away in exchange for nothing.
 */
TEST_F(FilterIndexAllocationFailureTest, UpdateDocumentKeepsThePreviousValuesWhenTheNewOnesFail) {
  FilterIndex index;
  const FilterMap old_filters{{"category", FilterValue{std::string("tech")}}};
  const FilterMap new_filters{{"category", FilterValue{std::string("news")}}};
  ASSERT_TRUE(index.AddDocument(1, old_filters));

  Expected<void, Error> updated;
  {
    FailingRoaringAllocations fail_all(0);
    updated = index.UpdateDocument(1, old_filters, new_filters);
  }

  ASSERT_FALSE(updated.has_value());
  EXPECT_FALSE(Indexed(index, "category", FilterValue{std::string("news")}));
  EXPECT_EQ(Selected(index, "category", FilterValue{std::string("tech")}), std::vector<DocId>{1})
      << "the document lost the values it had in exchange for values that were never applied";
}

TEST_F(FilterIndexAllocationFailureTest, UpdateIsAllOldOrAllNewAcrossAllocationFailurePoints) {
  const FilterMap old_filters{{"a", FilterValue{std::string("old-a")}},
                              {"b", FilterValue{std::string("old-b")}},
                              {"removed_null", FilterValue{std::monostate{}}},
                              {"stable", FilterValue{std::string("keep")}}};
  const FilterMap new_filters{{"a", FilterValue{std::string("new-a")}},
                              {"c", FilterValue{std::string("new-c")}},
                              {"added_null", FilterValue{std::monostate{}}},
                              {"stable", FilterValue{std::string("keep")}}};
  const FilterValue old_a{std::string("old-a")};
  const FilterValue new_a{std::string("new-a")};
  const FilterValue old_b{std::string("old-b")};
  const FilterValue new_c{std::string("new-c")};
  const FilterValue stable{std::string("keep")};

  bool observed_failure = false;
  bool observed_success = false;
  // Three new bitmaps (new-a, new-c, presence of c) at three allocations each.
  for (int64_t allowance = 0; allowance <= 12; ++allowance) {
    FilterIndex index;
    ASSERT_TRUE(index.AddDocument(1, old_filters));
    const auto old_entries = FilterIndexTestAccess::Entries(index);

    Expected<void, Error> updated;
    {
      FailingRoaringAllocations fail_after(allowance);
      updated = index.UpdateDocument(1, old_filters, new_filters);
    }

    if (updated) {
      observed_success = true;
      EXPECT_FALSE(Indexed(index, "a", old_a));
      EXPECT_EQ(Selected(index, "a", new_a), (std::vector<DocId>{1}));
      EXPECT_FALSE(index.HasColumn("b"));
      EXPECT_TRUE(index.HasColumn("c"));
      EXPECT_FALSE(index.HasColumn("removed_null"));
      EXPECT_TRUE(index.HasColumn("added_null"));
    } else {
      observed_failure = true;
      EXPECT_EQ(Selected(index, "a", old_a), (std::vector<DocId>{1}));
      EXPECT_FALSE(Indexed(index, "a", new_a));
      EXPECT_EQ(Selected(index, "b", old_b), (std::vector<DocId>{1}));
      EXPECT_FALSE(Indexed(index, "c", new_c));
      EXPECT_TRUE(index.HasColumn("removed_null"));
      EXPECT_FALSE(index.HasColumn("added_null"));
      EXPECT_EQ(FilterIndexTestAccess::Entries(index), old_entries);
    }
    EXPECT_EQ(Selected(index, "stable", stable), (std::vector<DocId>{1}));
    EXPECT_EQ(index.GetColumnValueCounts("a").size(), 1U);
    EXPECT_EQ(index.GetColumnValueCounts("stable").size(), 1U);
  }
  EXPECT_TRUE(observed_failure);
  EXPECT_TRUE(observed_success);
}

/**
 * @brief Presence changes with the values, all or nothing: a NULL becoming a value and a value becoming NULL.
 */
TEST_F(FilterIndexAllocationFailureTest, PresenceChangesWithTheValuesAcrossAllocationFailurePoints) {
  const FilterMap old_filters{{"gains", FilterValue{std::monostate{}}}, {"loses", FilterValue{int64_t{7}}}};
  const FilterMap new_filters{{"gains", FilterValue{int64_t{5}}}, {"loses", FilterValue{std::monostate{}}}};

  bool observed_failure = false;
  bool observed_success = false;
  // "gains" needs a new value bitmap and a new presence bitmap, three allocations each.
  for (int64_t allowance = 0; allowance <= 8; ++allowance) {
    FilterIndex index;
    ASSERT_TRUE(index.AddDocument(1, old_filters));
    const auto old_entries = FilterIndexTestAccess::Entries(index);

    Expected<void, Error> updated;
    {
      FailingRoaringAllocations fail_after(allowance);
      updated = index.UpdateDocument(1, old_filters, new_filters);
    }

    if (updated) {
      observed_success = true;
      EXPECT_EQ(Present(index, "gains"), (std::vector<DocId>{1}));
      EXPECT_EQ(Present(index, "loses"), (std::vector<DocId>{}));
      EXPECT_EQ(Selected(index, "gains", FilterValue{int64_t{5}}), (std::vector<DocId>{1}));
      EXPECT_FALSE(Indexed(index, "loses", FilterValue{int64_t{7}}));
    } else {
      observed_failure = true;
      EXPECT_EQ(Present(index, "gains"), (std::vector<DocId>{}));
      EXPECT_EQ(Present(index, "loses"), (std::vector<DocId>{1}));
      EXPECT_EQ(FilterIndexTestAccess::Entries(index), old_entries);
    }
    EXPECT_TRUE(index.HasColumn("gains"));
    EXPECT_TRUE(index.HasColumn("loses"));
  }
  EXPECT_TRUE(observed_failure);
  EXPECT_TRUE(observed_success);
}

/**
 * @brief A new column whose value entry cannot be inserted leaves no trace.
 *
 * The value-map node is the last C++ allocation of the write, made after the
 * column entry and the reference-count placeholder were inserted, so failing
 * each allocation in turn reaches the rollback of both.
 */
TEST_F(FilterIndexAllocationFailureTest, NewColumnRollsBackWhenAnyCppAllocationFails) {
  const FilterMap existing{{"kept", FilterValue{int64_t{1}}}};
  const FilterMap fresh{{"fresh", FilterValue{std::string("v")}}};

  constexpr int64_t kUnlimited = int64_t{1} << 40U;
  int64_t needed = 0;
  {
    FilterIndex index;
    ASSERT_TRUE(index.AddDocument(1, existing));
    g_cpp_allowance = kUnlimited;
    const auto added = index.AddDocument(2, fresh);
    needed = kUnlimited - g_cpp_allowance;
    g_cpp_allowance = -1;
    ASSERT_TRUE(added);
  }
  ASSERT_GT(needed, 0);

  for (int64_t allowance = 0; allowance < needed; ++allowance) {
    FilterIndex index;
    ASSERT_TRUE(index.AddDocument(1, existing));
    const auto old_entries = FilterIndexTestAccess::Entries(index);

    g_cpp_allowance = allowance;
    const auto added = index.AddDocument(2, fresh);
    g_cpp_allowance = -1;

    ASSERT_FALSE(added) << "allowance " << allowance;
    EXPECT_EQ(added.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
    EXPECT_EQ(FilterIndexTestAccess::Entries(index), old_entries) << "allowance " << allowance;
    EXPECT_FALSE(index.HasColumn("fresh"));
    EXPECT_EQ(Present(index, "fresh"), (std::vector<DocId>{}));
    EXPECT_FALSE(Indexed(index, "fresh", FilterValue{std::string("v")}));

    ASSERT_TRUE(index.AddDocument(2, fresh));
    EXPECT_EQ(Present(index, "fresh"), (std::vector<DocId>{2}));
  }
}

/**
 * @brief Filling an index at once either indexes every document or leaves the index empty.
 */
TEST_F(FilterIndexAllocationFailureTest, AddAllLeavesTheIndexEmptyWhenAnyAllocationFails) {
  const std::vector<std::string> names{"a long enough name to be allocated", "n"};
  std::vector<DocumentFilterValues> stored(3);
  std::vector<std::pair<DocId, const DocumentFilterValues*>> documents;
  for (size_t i = 0; i < stored.size(); ++i) {
    stored[i].entries = {{0, FilterValue{std::string(40, static_cast<char>('a' + i))}}, {1, FilterValue{int64_t{1}}}};
    documents.emplace_back(static_cast<DocId>(i * 70'000 + 1), &stored[i]);
  }

  constexpr int64_t kUnlimited = int64_t{1} << 40U;
  int64_t cpp_needed = 0;
  {
    FilterIndex index;
    g_cpp_allowance = kUnlimited;
    const auto filled = index.AddAll(names, documents);
    cpp_needed = kUnlimited - g_cpp_allowance;
    g_cpp_allowance = -1;
    ASSERT_TRUE(filled);
  }
  ASSERT_GT(cpp_needed, 0);

  const auto expect_empty_then_fill = [&](FilterIndex& index, const Expected<void, Error>& filled, int64_t allowance) {
    ASSERT_FALSE(filled) << "allowance " << allowance;
    EXPECT_EQ(filled.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
    EXPECT_TRUE(FilterIndexTestAccess::Entries(index).empty()) << "allowance " << allowance;
    ASSERT_TRUE(index.AddAll(names, documents));
    EXPECT_EQ(Present(index, "n"), (std::vector<DocId>{1, 70'001, 140'001}));
  };
  // Under AddressSanitizer the tree replaces its leaf on every insertion; a failure there leaks its empty root.
  const int64_t cpp_failures = mygramdb::testing::IsAddressSanitizerBuild() ? 0 : cpp_needed;
  for (int64_t allowance = 0; allowance < cpp_failures; ++allowance) {
    FilterIndex index;
    g_cpp_allowance = allowance;
    const auto filled = index.AddAll(names, documents);
    g_cpp_allowance = -1;
    expect_empty_then_fill(index, filled, allowance);
  }
  bool succeeded = false;
  for (int64_t allowance = 0; !succeeded; ++allowance) {
    FilterIndex index;
    Expected<void, Error> filled;
    {
      FailingRoaringAllocations fail_after(allowance);
      filled = index.AddAll(names, documents);
    }
    succeeded = filled.has_value();
    if (!succeeded) {
      expect_empty_then_fill(index, filled, allowance);
    } else {
      EXPECT_GT(allowance, 0);
    }
  }
}

/**
 * @brief A range read that cannot allocate a working bitmap reports it instead of answering short.
 */
TEST_F(FilterIndexAllocationFailureTest, RangeReadReportsAWorkingBitmapItCannotAllocate) {
  FilterIndex index;
  for (DocId doc_id = 1; doc_id <= 10; ++doc_id) {
    ASSERT_TRUE(index.AddDocument(doc_id, {{"c", FilterValue{static_cast<int64_t>(doc_id)}}}));
  }
  // One value taken away from the presence bitmap, three taken away, two united.
  for (const char* operand : {"2", "4", "9"}) {
    SCOPED_TRACE(operand);
    auto destination = mygram::utils::MakeEmptyRoaring();
    Expected<void, Error> result;
    {
      FailingRoaringAllocations fail_all(0);
      result = index.OrRangeBitmapInto("c", RangeOp::kGreaterOrEqual, operand, destination.get());
    }
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kInternalError);
    EXPECT_TRUE(roaring_bitmap_is_empty(destination.get()));
  }
}

TEST_F(FilterIndexAllocationFailureTest, EqualityReadReportsAWorkingBitmapItCannotAllocate) {
  FilterIndex index;
  ASSERT_TRUE(index.AddDocument(1, {{"c", FilterValue{int64_t{5}}}}));
  ASSERT_TRUE(index.AddDocument(2, {{"c", FilterValue{uint64_t{5}}}}));
  auto destination = mygram::utils::MakeEmptyRoaring();
  Expected<void, Error> result;
  {
    FailingRoaringAllocations fail_all(0);
    result = index.OrEqualBitmapInto("c", "5", destination.get());
  }
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kInternalError);
  EXPECT_TRUE(roaring_bitmap_is_empty(destination.get()));
}

TEST_F(FilterIndexAllocationFailureTest, ExistingBitmapHighKeyGrowthIsPreparedBeforeRemoval) {
  const FilterMap old_target{{"category", FilterValue{std::string("old")}}};
  const FilterMap target{{"category", FilterValue{std::string("target")}}};

  for (int64_t allowance = 0; allowance <= 3; ++allowance) {
    FilterIndex index;
    ASSERT_TRUE(index.AddDocument(1, target));
    ASSERT_TRUE(index.AddDocument(70000, old_target));

    Expected<void, Error> updated;
    {
      FailingRoaringAllocations fail_after(allowance);
      updated = index.UpdateDocument(70000, old_target, target);
    }

    if (allowance < 3) {
      ASSERT_FALSE(updated);
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("old")}), (std::vector<DocId>{70000}));
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("target")}), (std::vector<DocId>{1}));
    } else {
      ASSERT_TRUE(updated);
      EXPECT_FALSE(Indexed(index, "category", FilterValue{std::string("old")}));
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("target")}), (std::vector<DocId>{1, 70000}));
    }
  }
}

TEST_F(FilterIndexAllocationFailureTest, ArrayGrowthFailureLeavesOldMembershipUntouched) {
  const FilterMap old_filters{{"category", FilterValue{std::string("old")}}};
  const FilterMap target{{"category", FilterValue{std::string("target")}}};

  for (int64_t allowance = 0; allowance <= 2; ++allowance) {
    FilterIndex index;
    for (DocId doc_id = 1; doc_id <= 4; ++doc_id) {
      ASSERT_TRUE(index.AddDocument(doc_id, target));
    }
    ASSERT_TRUE(index.AddDocument(5, old_filters));

    Expected<void, Error> updated;
    {
      FailingRoaringAllocations fail_after(allowance);
      updated = index.UpdateDocument(5, old_filters, target);
    }

    if (allowance < 2) {
      ASSERT_FALSE(updated);
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("old")}), (std::vector<DocId>{5}));
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("target")}), (std::vector<DocId>{1, 2, 3, 4}));
    } else {
      ASSERT_TRUE(updated);
      EXPECT_FALSE(Indexed(index, "category", FilterValue{std::string("old")}));
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("target")}), (std::vector<DocId>{1, 2, 3, 4, 5}));
    }
  }
}

TEST_F(FilterIndexAllocationFailureTest, SparseAddsStayInArrayContainerUntilCapacityIsExceeded) {
  const FilterMap filters{{"category", FilterValue{std::string("sparse")}}};
  FilterIndex index;
  ASSERT_TRUE(index.AddDocument(1, filters));
  ASSERT_TRUE(index.AddDocument(2, filters));
  const size_t memory_after_array_growth = index.MemoryUsage();

  // The first growth gives the array spare capacity; filling that capacity must not promote it.
  ASSERT_TRUE(index.AddDocument(3, filters));
  EXPECT_LT(index.MemoryUsage(), memory_after_array_growth + 4096U);
  for (DocId doc_id = 4; doc_id <= 16; ++doc_id) {
    ASSERT_TRUE(index.AddDocument(doc_id, filters));
  }

  EXPECT_EQ(Selected(index, "category", FilterValue{std::string("sparse")}).size(), 16U);
}

TEST_F(FilterIndexAllocationFailureTest, ArrayToBitsetPromotionFailureIsAtomic) {
  const FilterMap old_filters{{"category", FilterValue{std::string("old")}}};
  const FilterMap target{{"category", FilterValue{std::string("target")}}};

  for (int64_t allowance = 0; allowance <= 2; ++allowance) {
    FilterIndex index;
    for (DocId doc_id = 1; doc_id <= 4096; ++doc_id) {
      ASSERT_TRUE(index.AddDocument(doc_id, target));
    }
    ASSERT_TRUE(index.AddDocument(4097, old_filters));

    Expected<void, Error> updated;
    {
      FailingRoaringAllocations fail_after(allowance);
      updated = index.UpdateDocument(4097, old_filters, target);
    }

    if (allowance < 2) {
      ASSERT_FALSE(updated);
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("old")}), (std::vector<DocId>{4097}));
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("target")}).size(), 4096U);
    } else {
      ASSERT_TRUE(updated);
      EXPECT_FALSE(Indexed(index, "category", FilterValue{std::string("old")}));
      EXPECT_EQ(Selected(index, "category", FilterValue{std::string("target")}).size(), 4097U);
    }
  }
}

TEST_F(FilterIndexAllocationFailureTest, RemovalWorksWhenEveryRoaringAllocationFails) {
  const FilterMap filters{{"category", FilterValue{std::string("target")}}};
  FilterIndex index;
  for (DocId doc_id = 1; doc_id <= 4097; ++doc_id) {
    ASSERT_TRUE(index.AddDocument(doc_id, filters));
  }

  {
    FailingRoaringAllocations fail_all(0);
    index.RemoveDocument(1, filters);
    EXPECT_EQ(index.GetColumnValueCounts("category").front().second, 4096U);
    for (DocId doc_id = 2; doc_id <= 4097; ++doc_id) {
      index.RemoveDocument(doc_id, filters);
    }
  }

  EXPECT_FALSE(index.HasColumn("category"));
  EXPECT_FALSE(Indexed(index, "category", FilterValue{std::string("target")}));
}

TEST_F(FilterIndexAllocationFailureTest, RemovalNeedsNoCppAllocationAndSurvivesRoaringFailure) {
  const FilterMap filters{
      {"nullable", std::monostate{}},
      {"boolean", true},
      {"int8", int8_t{-7}},
      {"uint8", uint8_t{250}},
      {"int16", int16_t{-1024}},
      {"uint16", uint16_t{4096}},
      {"int32", int32_t{-100000}},
      {"uint32", uint32_t{4000000000U}},
      {"int64", int64_t{-1234567890}},
      {"uint64", uint64_t{12345678901ULL}},
      {"time", TimeValue{123456}},
      {"text", std::string(128, 'v')},
      {"double", 3.25},
      {"positive_zero", 0.0},
      {"negative_zero", -0.0},
      {"nan", std::numeric_limits<double>::quiet_NaN()},
  };

  EXPECT_EXIT(
      {
        FilterIndex index;
        if (!index.AddDocument(1, filters)) {
          std::_Exit(20);
        }

        {
          FailingRoaringAllocations fail_roaring(0);
          g_fail_cpp_allocations = true;
          index.RemoveDocument(1, filters);
          g_fail_cpp_allocations = false;
        }

        for (const auto& [column, value] : filters) {
          if (index.HasColumn(column)) {
            std::_Exit(21);
          }
          if (!std::holds_alternative<std::monostate>(value)) {
            const std::string serialized = FilterIndex::SerializeFilterValue(value);
            std::vector<DocId> selected;
            if (index.CollectEqDocIds(column, serialized, selected)) {
              std::_Exit(22);
            }
          }
        }
        std::_Exit(0);
      },
      ::testing::ExitedWithCode(0), "");
}

TEST_F(FilterIndexAllocationFailureTest, RemovalMatchesSerializedSignedZeroAndNaNKeys) {
  FilterIndex index;
  const FilterMap positive_zero{{"measure", FilterValue{0.0}}};
  const FilterMap negative_zero{{"measure", FilterValue{-0.0}}};
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const FilterMap nan_filter{{"measure", FilterValue{nan}}};
  ASSERT_TRUE(index.AddDocument(1, positive_zero));
  ASSERT_TRUE(index.AddDocument(2, negative_zero));
  ASSERT_TRUE(index.AddDocument(3, nan_filter));

  index.RemoveDocument(2, negative_zero);
  index.RemoveDocument(3, nan_filter);

  EXPECT_EQ(Selected(index, "measure", FilterValue{0.0}), (std::vector<DocId>{1}));
  EXPECT_FALSE(Indexed(index, "measure", FilterValue{-0.0}));
  EXPECT_FALSE(Indexed(index, "measure", FilterValue{nan}));
}

TEST_F(FilterIndexAllocationFailureTest, SameSerializedValueIsANoOpAndSignedZeroRemainsDistinct) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const FilterMap nan_filters{{"measure", FilterValue{nan}}};
  FilterIndex index;
  ASSERT_TRUE(index.AddDocument(1, nan_filters));
  {
    FailingRoaringAllocations fail_all(0);
    EXPECT_TRUE(index.UpdateDocument(1, nan_filters, nan_filters));
  }

  const FilterMap positive_zero{{"measure", FilterValue{0.0}}};
  const FilterMap negative_zero{{"measure", FilterValue{-0.0}}};
  ASSERT_TRUE(index.AddDocument(2, positive_zero));
  Expected<void, Error> updated;
  {
    FailingRoaringAllocations fail_all(0);
    updated = index.UpdateDocument(2, positive_zero, negative_zero);
  }
  ASSERT_FALSE(updated);
  EXPECT_EQ(Selected(index, "measure", FilterValue{0.0}), (std::vector<DocId>{2}));
  EXPECT_FALSE(Indexed(index, "measure", FilterValue{-0.0}));

  ASSERT_TRUE(index.UpdateDocument(2, positive_zero, negative_zero));
  EXPECT_FALSE(Indexed(index, "measure", FilterValue{0.0}));
  EXPECT_EQ(Selected(index, "measure", FilterValue{-0.0}), (std::vector<DocId>{2}));
}

/**
 * @brief The store and its filter index must not disagree about a document.
 *
 * A successful AddDocument means the document is searchable. If the filter
 * bitmap behind it could not be built, the store must not claim the document
 * is there.
 */
TEST_F(FilterIndexAllocationFailureTest, StoreDoesNotHoldADocumentItsFilterIndexIsMissing) {
  DocumentStore store;
  const FilterMap filters{{"category", FilterValue{std::string("tech")}}};

  Expected<DocId, Error> added = MakeUnexpected(MakeError(mygram::utils::ErrorCode::kUnknown, "unset", ""));
  {
    FailingRoaringAllocations fail_next(0);
    added = store.AddDocument("pk-1", filters, "tech", "tech");
  }

  ASSERT_FALSE(added.has_value()) << "the store reported the document as added while its filter selects nothing";
  EXPECT_FALSE(store.GetDocId("pk-1").has_value()) << "the store kept a document whose filters it failed to index";
  EXPECT_TRUE(store.FilterByValue("category", FilterValue{std::string("tech")}).empty());
}

TEST_F(FilterIndexAllocationFailureTest, StoreUpdateFailureRetainsFiltersPrimaryKeyAndText) {
  DocumentStore store;
  const FilterMap old_filters{{"category", FilterValue{std::string("old")}}};
  const FilterMap new_filters{{"category", FilterValue{std::string("new")}}};
  const auto added = store.AddDocument("pk-1", old_filters, "old normalized", "old original");
  ASSERT_TRUE(added);

  Expected<bool, Error> updated = false;
  {
    FailingRoaringAllocations fail_all(0);
    updated = store.UpdateDocument(*added, new_filters, "new normalized", "new original");
  }

  ASSERT_FALSE(updated);
  const auto document = store.GetDocument(*added);
  ASSERT_TRUE(document.has_value());
  EXPECT_EQ(document->filters, old_filters);
  EXPECT_EQ(store.GetDocId("pk-1"), *added);
  EXPECT_EQ(store.GetPrimaryKey(*added), std::optional<std::string>("pk-1"));
  EXPECT_EQ(store.GetNormalizedText(*added), std::optional<std::string>("old normalized"));
  EXPECT_EQ(store.GetOriginalText(*added), std::optional<std::string>("old original"));
  EXPECT_EQ(store.FilterByValue("category", FilterValue{std::string("old")}), (std::vector<DocId>{*added}));
  EXPECT_TRUE(store.FilterByValue("category", FilterValue{std::string("new")}).empty());
}

/**
 * @brief A batch stops at the document it cannot index rather than skipping it.
 *
 * The documents the batch did take stay indexed, and the one it could not take
 * is in neither the store nor the index.
 */
TEST_F(FilterIndexAllocationFailureTest, BatchAddStopsAtTheDocumentItCannotIndex) {
  // pk-2 needs a bitmap for a new value, so some allowance admits pk-1 and runs
  // out on pk-2. Raising the allowance from zero finds it without assuming how
  // many allocations pk-1 itself takes.
  std::vector<DocumentStore::DocumentItem> documents;
  documents.push_back({"pk-1", {{"category", FilterValue{std::monostate{}}}}, "one", "one"});
  documents.push_back({"pk-2", {{"category", FilterValue{std::string("news")}}}, "two", "two"});

  constexpr int64_t kMaxAllowance = 64;
  bool stopped_after_first = false;
  bool batch_succeeded = false;
  for (int64_t allowance = 0; allowance <= kMaxAllowance && !batch_succeeded; ++allowance) {
    DocumentStore store;
    Expected<std::vector<DocId>, Error> added =
        MakeUnexpected(MakeError(mygram::utils::ErrorCode::kUnknown, "unset", ""));
    {
      FailingRoaringAllocations fail_after(allowance);
      added = store.AddDocumentBatch(documents);
    }
    if (added.has_value()) {
      batch_succeeded = true;
      continue;
    }

    EXPECT_FALSE(store.GetDocId("pk-2").has_value()) << "allowance " << allowance;
    EXPECT_TRUE(store.FilterByValue("category", FilterValue{std::string("news")}).empty()) << "allowance " << allowance;
    const auto pk1 = store.GetDocId("pk-1");
    if (pk1.has_value()) {
      stopped_after_first = true;
      EXPECT_EQ(store.FilterByValue("category", FilterValue{std::monostate{}}), (std::vector<DocId>{*pk1}))
          << "allowance " << allowance;
    } else {
      EXPECT_EQ(store.Size(), 0U) << "the batch skipped pk-1 and kept a later document, allowance " << allowance;
    }
  }

  EXPECT_TRUE(batch_succeeded) << "the batch never succeeded within " << kMaxAllowance << " allocations";
  EXPECT_TRUE(stopped_after_first) << "no allowance admitted pk-1 and then ran out on pk-2";
}

/**
 * @brief A document is either wholly stored and indexed or not there at all,
 *        whichever C++ allocation of the insertion fails.
 *
 * The store starts with room in every hash table: a table whose own growth
 * fails is unusable, which no caller can recover from.
 */
TEST_F(FilterIndexAllocationFailureTest, StoreAddIsAllOrNothingAcrossCppAllocationFailures) {
  if (mygramdb::testing::IsAddressSanitizerBuild()) {
    GTEST_SKIP() << "Under AddressSanitizer the hash table rebuilds itself on insertion, so a refused allocation falls "
                    "inside a live table";
  }
  const FilterMap filters{{"fresh", FilterValue{std::string("a filter value beyond the small-string buffer")}}};
  const std::string normalized = "normalized text beyond the small-string buffer";
  const std::string original = "Original Text Beyond The Small-String Buffer";
  const std::vector<DocumentStore::DocumentItem> batch_items{
      {"a primary key beyond the small-string buffer", filters, normalized, original}};

  const auto add = [&](DocumentStore& store, bool batch) {
    try {
      if (batch) {
        (void)store.AddDocumentBatch(batch_items);
      } else {
        (void)store.AddDocument("a primary key beyond the small-string buffer", filters, normalized, original);
      }
    } catch (const std::bad_alloc&) {
      // Raised outside the insertion itself; the store must still be in step.
    }
  };

  const auto seed = [](DocumentStore& store) {
    const FilterMap columns{{"c1", FilterValue{int64_t{1}}},
                            {"c2", FilterValue{int64_t{1}}},
                            {"c3", FilterValue{int64_t{1}}},
                            {"c4", FilterValue{int64_t{1}}}};
    for (int doc = 1; doc <= 4; ++doc) {
      ASSERT_TRUE(store.AddDocument("seed-" + std::to_string(doc), columns, "seed", "Seed"));
    }
  };

  constexpr int64_t kUnlimited = int64_t{1} << 40U;
  for (const bool batch : {false, true}) {
    int64_t needed = 0;
    {
      DocumentStore store;
      seed(store);
      g_cpp_allowance = kUnlimited;
      add(store, batch);
      needed = kUnlimited - g_cpp_allowance;
      g_cpp_allowance = -1;
    }
    ASSERT_GT(needed, 0);

    int rolled_back = 0;
    for (int64_t allowance = 0; allowance < needed; ++allowance) {
      SCOPED_TRACE(::testing::Message() << "batch " << batch << " allowance " << allowance);
      DocumentStore store;
      seed(store);
      g_cpp_allowance = allowance;
      add(store, batch);
      g_cpp_allowance = -1;

      const auto counts = store.GetFilterIndex()->GetColumnValueCounts("fresh");
      const auto stored = store.GetDocId("a primary key beyond the small-string buffer");
      if (stored.has_value()) {
        EXPECT_EQ(counts.size(), 1U);
        EXPECT_EQ(store.GetAllDocIds(), (std::vector<DocId>{1, 2, 3, 4, *stored}));
        EXPECT_EQ(store.GetNormalizedText(*stored), std::optional<std::string>(normalized));
        EXPECT_EQ(store.GetOriginalText(*stored), std::optional<std::string>(original));
        const auto document = store.GetDocument(*stored);
        ASSERT_TRUE(document.has_value());
        EXPECT_EQ(document->filters, filters);
        continue;
      }
      ++rolled_back;
      EXPECT_TRUE(counts.empty()) << "a document that is not stored is still counted by facets";
      EXPECT_EQ(store.Size(), 4U);
      EXPECT_EQ(store.GetAllDocIds(), (std::vector<DocId>{1, 2, 3, 4}));

      add(store, batch);
      const auto retried = store.GetDocId("a primary key beyond the small-string buffer");
      ASSERT_TRUE(retried.has_value());
      EXPECT_EQ(store.GetNormalizedText(*retried), std::optional<std::string>(normalized));
      EXPECT_EQ(store.GetFilterIndex()->GetColumnValueCounts("fresh").size(), 1U);
    }
    EXPECT_GT(rolled_back, 0);
  }
}

/**
 * @brief A read that cannot copy a string filter value throws, so callers that
 *        answer an allocation failure with an error get to do so.
 */
TEST_F(FilterIndexAllocationFailureTest, StoreReadsThrowWhenAFilterValueCannotBeCopied) {
  const FilterValue value{std::string("a filter value beyond the small-string buffer")};
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("1", {{"category", value}}));
  const std::vector<DocId> doc_ids{1};
  const std::vector<std::string> columns{"category"};

  std::vector<std::pair<std::string, std::function<void()>>> reads{
      {"GetFilterValue", [&] { EXPECT_EQ(store.GetFilterValue(1, "category"), value); }},
      {"GetFilterValuesBatch", [&] { EXPECT_EQ(store.GetFilterValuesBatch(doc_ids, columns[0]).at(0), value); }},
      {"GetFilterValuesBatchMultiColumn",
       [&] { EXPECT_EQ(store.GetFilterValuesBatchMultiColumn(doc_ids, columns).at(0).at(0), value); }}};
  // Under AddressSanitizer moving a hash table rebuilds it, so the last allocation is made by a noexcept move.
  if (!mygramdb::testing::IsAddressSanitizerBuild()) {
    reads.emplace_back("GetDocument", [&] { EXPECT_EQ(store.GetDocument(1)->filters.at("category"), value); });
  }
  for (const auto& [name, read] : reads) {
    SCOPED_TRACE(name);
    constexpr int64_t kUnlimited = int64_t{1} << 40U;
    g_cpp_allowance = kUnlimited;
    read();
    const int64_t needed = kUnlimited - g_cpp_allowance;
    g_cpp_allowance = -1;
    ASSERT_GT(needed, 0);

    // The value's own characters are the last allocation of every read.
    g_cpp_allowance = needed - 1;
    EXPECT_THROW(read(), std::bad_alloc);
    g_cpp_allowance = -1;
  }
}

TEST_F(FilterIndexAllocationFailureTest, FailedClearLeavesTheStoreAsItWas) {
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("1", {{"status", int64_t{1}}}));
  ASSERT_TRUE(store.AddDocument("2", {{"status", int64_t{1}}}));

  g_cpp_allowance = 0;
  bool threw = false;
  try {
    store.Clear();
  } catch (const std::bad_alloc&) {
    threw = true;
  }
  g_cpp_allowance = -1;

  ASSERT_TRUE(threw);
  EXPECT_EQ(store.Size(), 2U);
  EXPECT_EQ(store.GetAllDocIds(), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(store.GetDocId("1"), std::optional<DocId>(1));
  EXPECT_EQ(store.GetFilterValue(2, "status"), std::optional<FilterValue>(int64_t{1}));

  store.Clear();
  EXPECT_EQ(store.Size(), 0U);
  EXPECT_TRUE(store.GetAllDocIds().empty());
}

}  // namespace
}  // namespace mygramdb::storage
