/**
 * @file search_pipeline_filter_matrix_test.cpp
 * @brief The bitmap filter path selects exactly the rows the per-document path selects
 *
 * Exhaustive cross product of operator x stored type x operand class x NULL
 * presence x candidate shape. The reference is always ApplyFilters, run per
 * document over the same candidates.
 */

#include <gtest/gtest.h>
#include <roaring/memory.h>
#include <roaring/roaring.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {
namespace {

using storage::DocId;
using storage::FilterValue;

constexpr const char* kColumn = "col";
/// Enough rows that the candidate subset stays above kRangeBitmapMinCandidates.
constexpr size_t kRowCount = 5000;
constexpr size_t kSmallShapeSize = 64;

constexpr query::FilterOp kAllOps[] = {query::FilterOp::EQ,      query::FilterOp::NE,         query::FilterOp::GT,
                                       query::FilterOp::GTE,     query::FilterOp::LT,         query::FilterOp::LTE,
                                       query::FilterOp::IS_NULL, query::FilterOp::IS_NOT_NULL};

enum class NullPresence { kNone, kSome, kAll, kUnconfigured };
constexpr NullPresence kAllNullPresences[] = {NullPresence::kNone, NullPresence::kSome, NullPresence::kAll,
                                              NullPresence::kUnconfigured};

const char* NullPresenceName(NullPresence presence) {
  switch (presence) {
    case NullPresence::kNone:
      return "no NULL";
    case NullPresence::kSome:
      return "some NULL";
    case NullPresence::kAll:
      return "all NULL";
    case NullPresence::kUnconfigured:
      return "unconfigured";
  }
  return "";
}

/// Operand literals per class; an empty list means the class does not apply to the type.
struct OperandClasses {
  std::vector<std::string> existing;
  std::vector<std::string> absent_in_range;
  std::vector<std::string> below_min;
  std::vector<std::string> above_max;
  std::vector<std::string> beyond_storage_width;
  std::vector<std::string> uninterpretable;
  std::vector<std::string> non_finite;
};

struct StoredType {
  std::string name;
  std::vector<FilterValue> values;
  OperandClasses operands;
};

std::vector<StoredType> AllStoredTypes() {
  constexpr auto kI64Min = std::numeric_limits<int64_t>::min();
  constexpr auto kI64Max = std::numeric_limits<int64_t>::max();
  constexpr auto kU64Max = std::numeric_limits<uint64_t>::max();
  return {
      {"bool", {FilterValue{false}, FilterValue{true}}, {{"1", "0", "true"}, {}, {"-1"}, {"2"}, {}, {"abc"}, {}}},
      {"int8",
       {FilterValue{int8_t{-100}}, FilterValue{int8_t{-1}}, FilterValue{int8_t{0}}, FilterValue{int8_t{5}},
        FilterValue{int8_t{100}}},
       {{"5", "-1"}, {"3"}, {"-120"}, {"120"}, {"1000", "-1000"}, {"abc", "5x"}, {}}},
      {"uint8",
       {FilterValue{uint8_t{1}}, FilterValue{uint8_t{5}}, FilterValue{uint8_t{200}}},
       {{"5"}, {"3"}, {"0", "-1"}, {"250"}, {"1000"}, {"abc"}, {}}},
      {"int16",
       {FilterValue{int16_t{-30000}}, FilterValue{int16_t{-1}}, FilterValue{int16_t{0}}, FilterValue{int16_t{5}},
        FilterValue{int16_t{30000}}},
       {{"5"}, {"3"}, {"-30001"}, {"30001"}, {"100000", "-100000"}, {"abc"}, {}}},
      {"uint16",
       {FilterValue{uint16_t{1}}, FilterValue{uint16_t{5}}, FilterValue{uint16_t{60000}}},
       {{"5"}, {"3"}, {"0", "-1"}, {"60001"}, {"100000"}, {"abc"}, {}}},
      {"int32",
       {FilterValue{int32_t{-2000000000}}, FilterValue{int32_t{-1}}, FilterValue{int32_t{0}}, FilterValue{int32_t{5}},
        FilterValue{int32_t{2000000000}}},
       {{"5"}, {"3"}, {"-2000000001"}, {"2000000001"}, {"10000000000", "-10000000000"}, {"abc"}, {}}},
      {"uint32",
       {FilterValue{uint32_t{1}}, FilterValue{uint32_t{5}}, FilterValue{uint32_t{4000000000U}}},
       {{"5"}, {"3"}, {"0", "-1"}, {"4000000001"}, {"10000000000"}, {"abc"}, {}}},
      {"int64",
       {FilterValue{int64_t{kI64Min + 1}}, FilterValue{int64_t{-1}}, FilterValue{int64_t{0}}, FilterValue{int64_t{5}},
        FilterValue{int64_t{kI64Max - 1}}},
       {{"5"}, {"3"}, {std::to_string(kI64Min)}, {std::to_string(kI64Max)}, {std::to_string(kU64Max)}, {"abc"}, {}}},
      {"uint64",
       {FilterValue{uint64_t{1}}, FilterValue{uint64_t{5}}, FilterValue{uint64_t{kU64Max - 1}}},
       {{"5"}, {"3"}, {"0", "-1"}, {std::to_string(kU64Max)}, {}, {"abc"}, {}}},
      {"time",
       {FilterValue{storage::TimeValue{-3600}}, FilterValue{storage::TimeValue{0}}, FilterValue{storage::TimeValue{5}},
        FilterValue{storage::TimeValue{3600}}},
       {{"5", "-3600"}, {"3"}, {"-4000"}, {"4000"}, {}, {"abc", "01:00:00"}, {}}},
      {"string",
       {FilterValue{std::string("apple")}, FilterValue{std::string("banana")}, FilterValue{std::string("cherry")}},
       {{"banana"}, {"b"}, {"", "a"}, {"zzz"}, {}, {}, {}}},
      {"double",
       {FilterValue{-1.5}, FilterValue{-0.0}, FilterValue{2.5}, FilterValue{100.25}},
       {{"2.5", "0"}, {"1"}, {"-10"}, {"1000"}, {}, {"abc"}, {"nan", "inf", "-inf"}}},
  };
}

/// Every (class, literal) pair that applies to @p type.
std::vector<std::pair<const char*, std::string>> OperandLiterals(const OperandClasses& classes) {
  std::vector<std::pair<const char*, std::string>> literals;
  auto append = [&literals](const char* name, const std::vector<std::string>& values) {
    for (const auto& value : values) {
      literals.emplace_back(name, value);
    }
  };
  append("existing", classes.existing);
  append("absent in range", classes.absent_in_range);
  append("below min", classes.below_min);
  append("above max", classes.above_max);
  append("beyond storage width", classes.beyond_storage_width);
  append("uninterpretable", classes.uninterpretable);
  append("non-finite", classes.non_finite);
  return literals;
}

/// A store whose filter column cycles through @p values, plus the candidate subsets.
struct Corpus {
  std::unique_ptr<storage::DocumentStore> doc_store = std::make_unique<storage::DocumentStore>();
  std::vector<DocId> large;  ///< At least kRangeBitmapMinCandidates rows
  std::vector<DocId> small;  ///< Fewer than kRangeBitmapMinCandidates rows
};

Corpus BuildCorpus(const std::vector<FilterValue>& values, NullPresence presence) {
  Corpus corpus;
  for (size_t row = 0; row < kRowCount; ++row) {
    storage::FilterMap filters{{"other", FilterValue{int32_t{static_cast<int32_t>(row % 3)}}}};
    switch (presence) {
      case NullPresence::kNone:
        filters[kColumn] = values[row % values.size()];
        break;
      case NullPresence::kSome:
        // Explicit NULL, omitted column and stored values all interleave.
        if (row % 5 == 1) {
          filters[kColumn] = FilterValue{};
        } else if (row % 5 != 3) {
          filters[kColumn] = values[row % values.size()];
        }
        break;
      case NullPresence::kAll:
        filters[kColumn] = FilterValue{};
        break;
      case NullPresence::kUnconfigured:
        break;
    }
    auto doc_id = corpus.doc_store->AddDocument("pk" + std::to_string(row), filters, "text");
    EXPECT_TRUE(doc_id.has_value());
    // Leave gaps so the candidate set is a strict subset of the store.
    if (row % 7 != 3) {
      corpus.large.push_back(*doc_id);
    }
  }
  corpus.small.assign(corpus.large.begin(), corpus.large.begin() + kSmallShapeSize);
  EXPECT_GE(corpus.large.size(), kRangeBitmapMinCandidates);
  return corpus;
}

std::vector<DocId> ToVector(const roaring_bitmap_t* bitmap) {
  std::vector<DocId> doc_ids(roaring_bitmap_get_cardinality(bitmap));
  roaring_bitmap_to_uint32_array(bitmap, doc_ids.data());
  return doc_ids;
}

std::vector<DocId> ViaRoaring(const std::vector<DocId>& candidates, const std::vector<query::FilterCondition>& filters,
                              storage::DocumentStore* doc_store) {
  auto filtered = FilterBitmapCandidates(mygram::utils::MakeRoaringFromVector(candidates), filters, doc_store);
  EXPECT_TRUE(filtered.has_value());
  return filtered.has_value() ? ToVector(filtered->get()) : std::vector<DocId>{};
}

/// Compares every candidate shape against the per-document path for one filter set.
void ExpectAllShapesMatchPerDocument(Corpus& corpus, const std::vector<query::FilterCondition>& filters) {
  auto* doc_store = corpus.doc_store.get();
  const auto large_reference = ApplyFilters(corpus.large, filters, doc_store);
  {
    SCOPED_TRACE("roaring candidates");
    EXPECT_EQ(ViaRoaring(corpus.large, filters, doc_store), large_reference);
  }
  {
    SCOPED_TRACE("vector candidates >= kRangeBitmapMinCandidates");
    EXPECT_EQ(ApplyFiltersWithBitmap(corpus.large, filters, doc_store), large_reference);
  }
  {
    SCOPED_TRACE("vector candidates < kRangeBitmapMinCandidates");
    EXPECT_EQ(ApplyFiltersWithBitmap(corpus.small, filters, doc_store), ApplyFilters(corpus.small, filters, doc_store));
  }
}

class SearchPipelineFilterMatrixTest : public ::testing::TestWithParam<StoredType> {};

TEST_P(SearchPipelineFilterMatrixTest, BitmapPathMatchesPerDocumentPath) {
  const StoredType& type = GetParam();
  const auto literals = OperandLiterals(type.operands);
  for (NullPresence presence : kAllNullPresences) {
    SCOPED_TRACE(NullPresenceName(presence));
    Corpus corpus = BuildCorpus(type.values, presence);
    // The store must hold exactly the presence pattern, or every cell compares empty sets.
    const auto present =
        ApplyFilters(corpus.large, {{kColumn, query::FilterOp::IS_NOT_NULL, ""}}, corpus.doc_store.get());
    if (presence == NullPresence::kNone) {
      ASSERT_EQ(present.size(), corpus.large.size());
    } else if (presence == NullPresence::kSome) {
      ASSERT_GT(present.size(), 0U);
      ASSERT_LT(present.size(), corpus.large.size());
    } else {
      ASSERT_TRUE(present.empty());
    }
    for (query::FilterOp op : kAllOps) {
      if (!query::FilterOpTakesValue(op)) {
        SCOPED_TRACE(query::FilterOpToString(op));
        ExpectAllShapesMatchPerDocument(corpus, {{kColumn, op, ""}});
        continue;
      }
      for (const auto& [class_name, literal] : literals) {
        SCOPED_TRACE(std::string(query::FilterOpToString(op)) + " '" + literal + "' (" + class_name + ")");
        ExpectAllShapesMatchPerDocument(corpus, {{kColumn, op, literal}});
      }
    }
  }
}

INSTANTIATE_TEST_SUITE_P(EveryStoredType, SearchPipelineFilterMatrixTest, ::testing::ValuesIn(AllStoredTypes()),
                         [](const ::testing::TestParamInfo<StoredType>& info) { return info.param.name; });

/// One column holding several type tags at once, including a NaN double.
TEST(SearchPipelineFilterMatrixMixedTagTest, BitmapPathMatchesPerDocumentPath) {
  const std::vector<FilterValue> values = {FilterValue{int32_t{5}},
                                           FilterValue{int64_t{-7}},
                                           FilterValue{std::string("5")},
                                           FilterValue{std::string("abc")},
                                           FilterValue{std::numeric_limits<double>::quiet_NaN()},
                                           FilterValue{2.5},
                                           FilterValue{uint8_t{200}}};
  Corpus corpus = BuildCorpus(values, NullPresence::kSome);
  for (query::FilterOp op : kAllOps) {
    if (!query::FilterOpTakesValue(op)) {
      SCOPED_TRACE(query::FilterOpToString(op));
      ExpectAllShapesMatchPerDocument(corpus, {{kColumn, op, ""}});
      continue;
    }
    for (const std::string literal : {"5", "-7", "2.5", "abc", "nan", "200", "", "-1000"}) {
      SCOPED_TRACE(std::string(query::FilterOpToString(op)) + " '" + literal + "'");
      ExpectAllShapesMatchPerDocument(corpus, {{kColumn, op, literal}});
    }
  }
}

/// Equality on doubles is bit-exact while ordering is numeric, so -0.0 is not `= 0` but is `>= 0`.
TEST(SearchPipelineFilterMatrixNegativeZeroTest, EqualityIsBitExactAndOrderingIsNumeric) {
  Corpus corpus = BuildCorpus({FilterValue{-0.0}, FilterValue{1.0}}, NullPresence::kNone);
  auto* doc_store = corpus.doc_store.get();
  const auto negative_zero_rows = ApplyFilters(corpus.large, {{kColumn, query::FilterOp::LT, "0.5"}}, doc_store);
  const auto one_rows = ApplyFilters(corpus.large, {{kColumn, query::FilterOp::GT, "0.5"}}, doc_store);
  ASSERT_FALSE(negative_zero_rows.empty());
  ASSERT_EQ(negative_zero_rows.size() + one_rows.size(), corpus.large.size());

  const std::vector<std::pair<query::FilterOp, std::vector<DocId>>> cases = {{query::FilterOp::EQ, {}},
                                                                             {query::FilterOp::NE, corpus.large},
                                                                             {query::FilterOp::GTE, corpus.large},
                                                                             {query::FilterOp::LTE, negative_zero_rows},
                                                                             {query::FilterOp::GT, one_rows},
                                                                             {query::FilterOp::LT, {}}};
  for (const auto& [op, expected] : cases) {
    SCOPED_TRACE(query::FilterOpToString(op));
    const std::vector<query::FilterCondition> filters = {{kColumn, op, "0"}};
    EXPECT_EQ(ApplyFilters(corpus.large, filters, doc_store), expected);
    ExpectAllShapesMatchPerDocument(corpus, filters);
  }
}

// Roaring allocation hook. CRoaring null-checks the allocation of a bitmap itself but
// dereferences a failed container allocation, so only bitmap allocations are failed.

std::atomic<int64_t> g_allowed_allocations{-1};
std::atomic<int64_t> g_remaining_failures{-1};
std::atomic<int64_t> g_injected_failures{0};

bool AllocationShouldFail(size_t size) {
  if (size != sizeof(roaring_bitmap_t)) {
    return false;
  }
  int64_t allowed = g_allowed_allocations.load(std::memory_order_relaxed);
  if (allowed < 0) {
    return false;
  }
  if (allowed > 0) {
    g_allowed_allocations.fetch_sub(1, std::memory_order_relaxed);
    return false;
  }
  int64_t remaining = g_remaining_failures.load(std::memory_order_relaxed);
  if (remaining == 0) {
    return false;
  }
  if (remaining > 0) {
    g_remaining_failures.fetch_sub(1, std::memory_order_relaxed);
  }
  g_injected_failures.fetch_add(1, std::memory_order_relaxed);
  return true;
}

void* HookedMalloc(size_t size) {
  return AllocationShouldFail(size) ? nullptr : std::malloc(size);
}
void* HookedCalloc(size_t count, size_t size) {
  return std::calloc(count, size);
}
void* HookedRealloc(void* ptr, size_t size) {
  return std::realloc(ptr, size);
}
void HookedFree(void* ptr) {
  std::free(ptr);
}
void* HookedAlignedMalloc(size_t alignment, size_t size) {
  void* ptr = nullptr;
  return posix_memalign(&ptr, alignment, size) == 0 ? ptr : nullptr;
}
void HookedAlignedFree(void* ptr) {
  std::free(ptr);
}

/// Lets @p allowed bitmap allocations through, then fails the next @p failures
/// (negative: all) until the guard goes out of scope.
class FailingRoaringAllocations {
 public:
  explicit FailingRoaringAllocations(int64_t allowed, int64_t failures = -1) {
    g_injected_failures.store(0, std::memory_order_relaxed);
    g_remaining_failures.store(failures, std::memory_order_relaxed);
    g_allowed_allocations.store(allowed, std::memory_order_relaxed);
  }
  ~FailingRoaringAllocations() { g_allowed_allocations.store(-1, std::memory_order_relaxed); }

  FailingRoaringAllocations(const FailingRoaringAllocations&) = delete;
  FailingRoaringAllocations& operator=(const FailingRoaringAllocations&) = delete;
  FailingRoaringAllocations(FailingRoaringAllocations&&) = delete;
  FailingRoaringAllocations& operator=(FailingRoaringAllocations&&) = delete;

  static int64_t Injected() { return g_injected_failures.load(std::memory_order_relaxed); }
  static int64_t Remaining() { return g_allowed_allocations.load(std::memory_order_relaxed); }
};

class SearchPipelineFilterMatrixFallbackTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    roaring_memory_t hooks{};
    hooks.malloc = HookedMalloc;
    hooks.realloc = HookedRealloc;
    hooks.calloc = HookedCalloc;
    hooks.free = HookedFree;
    hooks.aligned_malloc = HookedAlignedMalloc;
    hooks.aligned_free = HookedAlignedFree;
    roaring_init_memory_hook(hooks);
  }

  /// Range, presence and equality filters over one int32 column holding -3, 4 and 9.
  /// `> 0` selects two values and leaves one, so the range read copies the single
  /// excluded bitmap (roaring_bitmap_or_many of one input) and subtracts it from presence.
  const std::vector<query::FilterCondition> filters_ = {{kColumn, query::FilterOp::GT, "0"},
                                                        {kColumn, query::FilterOp::IS_NOT_NULL, ""},
                                                        {"other", query::FilterOp::NE, "1"}};

  static Corpus BuildFallbackCorpus() {
    return BuildCorpus({FilterValue{int32_t{-3}}, FilterValue{int32_t{4}}, FilterValue{int32_t{9}}},
                       NullPresence::kSome);
  }

  /// Bitmap allocations one call makes when nothing fails.
  template <typename Call>
  static int64_t CountBitmapAllocations(Call&& call) {
    constexpr int64_t kUnlimited = std::numeric_limits<int32_t>::max();
    FailingRoaringAllocations counting(kUnlimited);
    call();
    return kUnlimited - FailingRoaringAllocations::Remaining();
  }
};

/// Bitmap allocations of the filter evaluation, in order. CRoaring reports a failure of
/// roaring_bitmap_create / roaring_bitmap_copy; roaring_bitmap_andnot dereferences its own
/// failed result, so that position is never failed.
enum FilterBitmapAllocation : int64_t {
  kRangeSelection,     // IntersectFiltersInto: empty bitmap for `> 0`
  kRangeExcludedCopy,  // OrRangeBitmapInto: or_many of the one excluded value bitmap
  kRangeAndNot,        // OrRangeBitmapInto: present minus excluded (not reported)
  kPresenceSelection,  // IntersectFiltersInto: empty bitmap for IS NOT NULL
  kEqualityUnion,      // BuildTypeUnionBitmap for `other != 1`
  kFilterBitmapAllocationCount,
};
constexpr FilterBitmapAllocation kReportedFilterAllocations[] = {kRangeSelection, kRangeExcludedCopy,
                                                                 kPresenceSelection, kEqualityUnion};

/// A reported bitmap allocation failure at any filter call site, inside or outside
/// Or*BitmapInto, leaves the rows identical to the per-document path.
TEST_F(SearchPipelineFilterMatrixFallbackTest, ReportedAllocationFailureFallsBackToIdenticalRows) {
  Corpus corpus = BuildFallbackCorpus();
  auto* doc_store = corpus.doc_store.get();
  const auto reference = ApplyFilters(corpus.large, filters_, doc_store);
  ASSERT_FALSE(reference.empty());

  // The vector entry point first builds the candidate bitmap, which is reported as well.
  ASSERT_EQ(CountBitmapAllocations([&] { ApplyFiltersWithBitmap(corpus.large, filters_, doc_store); }),
            1 + kFilterBitmapAllocationCount);
  std::vector<int64_t> vector_positions = {0};
  for (auto site : kReportedFilterAllocations) {
    vector_positions.push_back(1 + site);
  }
  for (int64_t position : vector_positions) {
    SCOPED_TRACE("vector candidates, failed bitmap allocation " + std::to_string(position));
    std::vector<DocId> filtered;
    {
      FailingRoaringAllocations failing(position, 1);
      filtered = ApplyFiltersWithBitmap(corpus.large, filters_, doc_store);
      EXPECT_EQ(FailingRoaringAllocations::Injected(), 1);
    }
    EXPECT_EQ(filtered, reference);
  }

  for (auto site : kReportedFilterAllocations) {
    SCOPED_TRACE("roaring candidates, failed bitmap allocation " + std::to_string(site));
    auto candidates = mygram::utils::MakeRoaringFromVector(corpus.large);
    ASSERT_NE(candidates, nullptr);
    bool succeeded = false;
    std::vector<DocId> filtered;
    {
      // One failure: the per-document retry can still allocate its result.
      FailingRoaringAllocations failing(site, 1);
      auto result = FilterBitmapCandidates(std::move(candidates), filters_, doc_store);
      EXPECT_EQ(FailingRoaringAllocations::Injected(), 1);
      succeeded = result.has_value();
      if (succeeded) {
        filtered = ToVector(result->get());
      }
    }
    ASSERT_TRUE(succeeded);
    EXPECT_EQ(filtered, reference);
  }
}

TEST_F(SearchPipelineFilterMatrixFallbackTest, RetryThatCannotAllocateReportsInternalError) {
  Corpus corpus = BuildFallbackCorpus();
  auto candidates = mygram::utils::MakeRoaringFromVector(corpus.large);
  ASSERT_NE(candidates, nullptr);
  bool failed_with_internal_error = false;
  {
    // The range selection fails first, then the retry's result bitmap.
    FailingRoaringAllocations failing(kRangeSelection);
    auto result = FilterBitmapCandidates(std::move(candidates), filters_, corpus.doc_store.get());
    EXPECT_EQ(FailingRoaringAllocations::Injected(), 2);
    failed_with_internal_error =
        !result.has_value() && result.error().code() == mygram::utils::ErrorCode::kInternalError;
  }
  EXPECT_TRUE(failed_with_internal_error);
}

}  // namespace
}  // namespace mygramdb::server::search_pipeline
