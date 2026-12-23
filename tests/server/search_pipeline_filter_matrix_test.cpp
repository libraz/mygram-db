/**
 * @file search_pipeline_filter_matrix_test.cpp
 * @brief The bitmap filter path selects exactly the rows the per-document path selects
 *
 * Exhaustive cross product of operator x stored type x operand class x NULL
 * presence x candidate shape. The reference is always ApplyFilters, run per
 * document over the same candidates.
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "support/roaring_alloc_hook.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {
namespace {

using mygramdb::testing::FailingRoaringAllocations;
using mygramdb::testing::RoaringAllocationHook;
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

/// An operand literal and the text appended to its trace.
struct LabelledLiteral {
  std::string literal;
  std::string label;
};

/// Every literal of @p classes, labelled with its class.
std::vector<LabelledLiteral> OperandLiterals(const OperandClasses& classes) {
  std::vector<LabelledLiteral> literals;
  auto append = [&literals](const char* name, const std::vector<std::string>& values) {
    for (const auto& value : values) {
      literals.push_back({value, std::string(" (") + name + ")"});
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

using mygram::utils::RoaringToVector;

std::vector<DocId> ViaRoaring(const std::vector<DocId>& candidates, const std::vector<query::FilterCondition>& filters,
                              storage::DocumentStore* doc_store) {
  auto filtered = FilterBitmapCandidates(mygram::utils::MakeRoaringFromVector(candidates), filters, doc_store);
  EXPECT_TRUE(filtered.has_value());
  return filtered.has_value() ? RoaringToVector(**filtered) : std::vector<DocId>{};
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

/// Checks @p op over every literal, or once without a value when @p op takes none.
void ExpectOperatorMatchesPerDocument(Corpus& corpus, query::FilterOp op,
                                      const std::vector<LabelledLiteral>& literals) {
  if (!query::FilterOpTakesValue(op)) {
    SCOPED_TRACE(query::FilterOpToString(op));
    ExpectAllShapesMatchPerDocument(corpus, {{kColumn, op, ""}});
    return;
  }
  for (const auto& [literal, label] : literals) {
    SCOPED_TRACE(std::string(query::FilterOpToString(op)) + " '" + literal + "'" + label);
    ExpectAllShapesMatchPerDocument(corpus, {{kColumn, op, literal}});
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
      ExpectOperatorMatchesPerDocument(corpus, op, literals);
    }
  }
}

/// Ordering conditions after point conditions that leave fewer than, and at least, kRangeBitmapMinCandidates rows.
TEST_P(SearchPipelineFilterMatrixTest, RangeAfterPointConditionsMatchesPerDocumentPath) {
  const StoredType& type = GetParam();
  Corpus corpus = BuildCorpus(type.values, NullPresence::kSome);
  auto* doc_store = corpus.doc_store.get();
  const query::FilterCondition below{"other", query::FilterOp::EQ, "1"};
  const query::FilterCondition above{"other", query::FilterOp::NE, "9"};
  ASSERT_LT(ApplyFilters(corpus.large, {below}, doc_store).size(), kRangeBitmapMinCandidates);
  ASSERT_GE(ApplyFilters(corpus.large, {above}, doc_store).size(), kRangeBitmapMinCandidates);

  for (const auto& [shape, point] :
       {std::pair{"survivors below threshold", below}, std::pair{"survivors above threshold", above}}) {
    SCOPED_TRACE(shape);
    for (query::FilterOp op : {query::FilterOp::GT, query::FilterOp::GTE, query::FilterOp::LT, query::FilterOp::LTE}) {
      for (const auto& [literal, label] : OperandLiterals(type.operands)) {
        SCOPED_TRACE(std::string(query::FilterOpToString(op)) + " '" + literal + "'" + label);
        const query::FilterCondition range{kColumn, op, literal};
        ExpectAllShapesMatchPerDocument(corpus, {range, point});
        ExpectAllShapesMatchPerDocument(corpus, {point, range});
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
  std::vector<LabelledLiteral> literals;
  for (const char* literal : {"5", "-7", "2.5", "abc", "nan", "200", "", "-1000"}) {
    literals.push_back({literal, ""});
  }
  for (query::FilterOp op : kAllOps) {
    ExpectOperatorMatchesPerDocument(corpus, op, literals);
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

/// `-0` is the integer zero whatever the signedness of the column.
TEST(SearchPipelineFilterMatrixNegativeZeroTest, IntegerColumnsTakeItAsZero) {
  for (const auto& [zero, one] : {std::pair{FilterValue{uint32_t{0}}, FilterValue{uint32_t{1}}},
                                  std::pair{FilterValue{int32_t{0}}, FilterValue{int32_t{1}}}}) {
    SCOPED_TRACE(zero.index());
    Corpus corpus = BuildCorpus({zero, one}, NullPresence::kNone);
    auto* doc_store = corpus.doc_store.get();
    const auto zero_rows = ApplyFilters(corpus.large, {{kColumn, query::FilterOp::LT, "1"}}, doc_store);
    const auto one_rows = ApplyFilters(corpus.large, {{kColumn, query::FilterOp::GTE, "1"}}, doc_store);
    ASSERT_FALSE(zero_rows.empty());
    ASSERT_FALSE(one_rows.empty());

    const std::vector<query::FilterCondition> equal = {{kColumn, query::FilterOp::EQ, "-0"}};
    const std::vector<query::FilterCondition> not_equal = {{kColumn, query::FilterOp::NE, "-0"}};
    EXPECT_EQ(ApplyFilters(corpus.large, equal, doc_store), zero_rows);
    EXPECT_EQ(ApplyFilters(corpus.large, not_equal, doc_store), one_rows);
    ExpectAllShapesMatchPerDocument(corpus, equal);
    ExpectAllShapesMatchPerDocument(corpus, not_equal);
  }
}

/// One number stored under a signed and an unsigned type is one value to = and !=.
TEST(SearchPipelineFilterMatrixMixedTagTest, EqualityComparesIntegersAcrossSignedness) {
  Corpus corpus =
      BuildCorpus({FilterValue{int64_t{5}}, FilterValue{uint64_t{5}}, FilterValue{int64_t{6}}}, NullPresence::kNone);
  auto* doc_store = corpus.doc_store.get();
  const auto five_rows = ApplyFilters(corpus.large, {{kColumn, query::FilterOp::LT, "6"}}, doc_store);
  const auto six_rows = ApplyFilters(corpus.large, {{kColumn, query::FilterOp::GTE, "6"}}, doc_store);
  ASSERT_GT(five_rows.size(), six_rows.size());

  const std::vector<query::FilterCondition> equal = {{kColumn, query::FilterOp::EQ, "5"}};
  const std::vector<query::FilterCondition> not_equal = {{kColumn, query::FilterOp::NE, "5"}};
  EXPECT_EQ(ApplyFilters(corpus.large, equal, doc_store), five_rows);
  EXPECT_EQ(ApplyFilters(corpus.large, not_equal, doc_store), six_rows);
  ExpectAllShapesMatchPerDocument(corpus, equal);
  ExpectAllShapesMatchPerDocument(corpus, not_equal);
}

// CRoaring null-checks the allocation of a bitmap itself but dereferences a failed
// container allocation, so only bitmap allocations are failed.
bool IsBitmapAllocation(size_t size) {
  return size == sizeof(roaring_bitmap_t);
}

/// One filter set, the bitmap allocations its evaluation makes in order, and which of them
/// CRoaring reports. roaring_bitmap_andnot dereferences its own failed result, so that
/// position is never failed.
struct FallbackCase {
  const char* name;
  NullPresence presence;
  std::vector<query::FilterCondition> filters;
  int64_t allocation_count;
  std::vector<int64_t> reported;
};

// Range on bitmaps: every candidate survives IS NOT NULL, so `> 0` then reads a range bitmap.
enum RangeBitmapAllocation : int64_t {
  kBitmapPresenceSelection,  // IntersectFiltersInto: empty bitmap for IS NOT NULL
  kBitmapRangeSelection,     // IntersectFiltersInto: empty bitmap for `> 0`
  kBitmapRangeExcludedCopy,  // OrRangeBitmapInto: or_many of the one excluded value bitmap
  kBitmapRangeAndNot,        // OrRangeBitmapInto: present minus excluded (not reported)
  kRangeBitmapAllocationCount,
};

// Range per document: fewer than kRangeBitmapMinCandidates rows survive IS NOT NULL and
// `other != 1`, so `> 0` is probed per row and allocates no bitmap.
enum PerDocumentRangeAllocation : int64_t {
  kPerDocumentPresenceSelection,  // IntersectFiltersInto: empty bitmap for IS NOT NULL
  kPerDocumentEqualitySelection,  // IntersectFiltersInto: empty bitmap for `other != 1`
  kPerDocumentRangeAllocationCount,
};

/// Over one int32 column holding -3, 4 and 9, `> 0` selects two values and leaves one, so the
/// range bitmap copies the single excluded bitmap and subtracts it from presence.
FallbackCase RangeOnBitmapCase() {
  return {"range on bitmaps",
          NullPresence::kNone,
          {{kColumn, query::FilterOp::GT, "0"}, {kColumn, query::FilterOp::IS_NOT_NULL, ""}},
          kRangeBitmapAllocationCount,
          {kBitmapPresenceSelection, kBitmapRangeSelection, kBitmapRangeExcludedCopy}};
}

FallbackCase RangePerDocumentCase() {
  return {"range per document",
          NullPresence::kSome,
          {{kColumn, query::FilterOp::GT, "0"},
           {kColumn, query::FilterOp::IS_NOT_NULL, ""},
           {"other", query::FilterOp::NE, "1"}},
          kPerDocumentRangeAllocationCount,
          {kPerDocumentPresenceSelection, kPerDocumentEqualitySelection}};
}

class SearchPipelineFilterMatrixFallbackTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { RoaringAllocationHook::Install(IsBitmapAllocation); }

  static Corpus BuildFallbackCorpus(NullPresence presence) {
    return BuildCorpus({FilterValue{int32_t{-3}}, FilterValue{int32_t{4}}, FilterValue{int32_t{9}}}, presence);
  }

  /// Bitmap allocations one call makes when nothing fails.
  template <typename Call>
  static int64_t CountBitmapAllocations(Call&& call) {
    constexpr int64_t kUnlimited = std::numeric_limits<int32_t>::max();
    FailingRoaringAllocations counting(kUnlimited);
    call();
    return FailingRoaringAllocations::Allowed();
  }
};

/// Each entry takes the range path the surviving candidate count selects, and a reported
/// bitmap allocation failure at any filter call site leaves the rows identical to the
/// per-document path.
TEST_F(SearchPipelineFilterMatrixFallbackTest, ReportedAllocationFailureFallsBackToIdenticalRows) {
  for (const FallbackCase& fallback : {RangeOnBitmapCase(), RangePerDocumentCase()}) {
    SCOPED_TRACE(fallback.name);
    Corpus corpus = BuildFallbackCorpus(fallback.presence);
    auto* doc_store = corpus.doc_store.get();
    const auto& filters = fallback.filters;
    const auto reference = ApplyFilters(corpus.large, filters, doc_store);
    ASSERT_FALSE(reference.empty());

    // The vector entry point first builds the candidate bitmap, which is reported as well.
    ASSERT_EQ(CountBitmapAllocations([&] { ApplyFiltersWithBitmap(corpus.large, filters, doc_store); }),
              1 + fallback.allocation_count);
    ASSERT_EQ(
        CountBitmapAllocations([&] {
          EXPECT_TRUE(FilterBitmapCandidates(mygram::utils::MakeRoaringFromVector(corpus.large), filters, doc_store));
        }),
        1 + fallback.allocation_count);

    std::vector<int64_t> vector_positions = {0};
    for (int64_t site : fallback.reported) {
      vector_positions.push_back(1 + site);
    }
    for (int64_t position : vector_positions) {
      SCOPED_TRACE("vector candidates, failed bitmap allocation " + std::to_string(position));
      std::vector<DocId> filtered;
      {
        FailingRoaringAllocations failing(position, 1);
        filtered = ApplyFiltersWithBitmap(corpus.large, filters, doc_store);
        EXPECT_EQ(FailingRoaringAllocations::Injected(), 1);
      }
      EXPECT_EQ(filtered, reference);
    }

    for (int64_t site : fallback.reported) {
      SCOPED_TRACE("roaring candidates, failed bitmap allocation " + std::to_string(site));
      auto candidates = mygram::utils::MakeRoaringFromVector(corpus.large);
      ASSERT_NE(candidates, nullptr);
      bool succeeded = false;
      std::vector<DocId> filtered;
      {
        // One failure: the per-document retry can still allocate its result.
        FailingRoaringAllocations failing(site, 1);
        auto result = FilterBitmapCandidates(std::move(candidates), filters, doc_store);
        EXPECT_EQ(FailingRoaringAllocations::Injected(), 1);
        succeeded = result.has_value();
        if (succeeded) {
          filtered = RoaringToVector(**result);
        }
      }
      ASSERT_TRUE(succeeded);
      EXPECT_EQ(filtered, reference);
    }
  }
}

TEST_F(SearchPipelineFilterMatrixFallbackTest, RetryThatCannotAllocateReportsInternalError) {
  const FallbackCase fallback = RangeOnBitmapCase();
  Corpus corpus = BuildFallbackCorpus(fallback.presence);
  auto candidates = mygram::utils::MakeRoaringFromVector(corpus.large);
  ASSERT_NE(candidates, nullptr);
  bool failed_with_internal_error = false;
  {
    // The range selection fails first, then the retry's result bitmap.
    FailingRoaringAllocations failing(kBitmapRangeSelection);
    auto result = FilterBitmapCandidates(std::move(candidates), fallback.filters, corpus.doc_store.get());
    EXPECT_EQ(FailingRoaringAllocations::Injected(), 2);
    failed_with_internal_error =
        !result.has_value() && result.error().code() == mygram::utils::ErrorCode::kInternalError;
  }
  EXPECT_TRUE(failed_with_internal_error);
}

}  // namespace
}  // namespace mygramdb::server::search_pipeline
