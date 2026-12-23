/**
 * @file filter_index_facet_test.cpp
 * @brief Unit tests for FilterIndex facet API (GetColumnValueCounts,
 *        GetColumnValueCountsFiltered, DeserializeToDisplayString)
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <cstdint>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "query/query_parser.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "storage/document_store_internal.h"
#include "storage/filter_index.h"
#include "utils/endian_utils.h"
#include "utils/roaring_bitmap_ptr.h"

using namespace mygramdb::storage;

class FilterIndexFacetTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Doc 1: category="news", status="active"
    FilterMap f1;
    f1["category"] = std::string("news");
    f1["status"] = std::string("active");
    ASSERT_TRUE(filter_index_.AddDocument(1, f1));

    // Doc 2: category="sports", status="active"
    FilterMap f2;
    f2["category"] = std::string("sports");
    f2["status"] = std::string("active");
    ASSERT_TRUE(filter_index_.AddDocument(2, f2));

    // Doc 3: category="news", status="inactive"
    FilterMap f3;
    f3["category"] = std::string("news");
    f3["status"] = std::string("inactive");
    ASSERT_TRUE(filter_index_.AddDocument(3, f3));

    // Doc 4: category="tech", status="active"
    FilterMap f4;
    f4["category"] = std::string("tech");
    f4["status"] = std::string("active");
    ASSERT_TRUE(filter_index_.AddDocument(4, f4));

    // Doc 5: category="news", status="active"
    FilterMap f5;
    f5["category"] = std::string("news");
    f5["status"] = std::string("active");
    ASSERT_TRUE(filter_index_.AddDocument(5, f5));
  }

  FilterIndex filter_index_;
};

// Helper: find count for a given deserialized display string in facet results
static uint64_t FindCount(const std::vector<std::pair<std::string, uint64_t>>& counts,
                          const std::string& display_value) {
  for (const auto& [serialized, count] : counts) {
    if (FilterIndex::DeserializeToDisplayString(serialized) == display_value) {
      return count;
    }
  }
  return 0;
}

// --- GetColumnValueCounts tests ---

TEST_F(FilterIndexFacetTest, GetColumnValueCounts_ReturnsAllValues) {
  auto counts = filter_index_.GetColumnValueCounts("category");
  ASSERT_EQ(counts.size(), 3);

  EXPECT_EQ(FindCount(counts, "news"), 3);
  EXPECT_EQ(FindCount(counts, "sports"), 1);
  EXPECT_EQ(FindCount(counts, "tech"), 1);
}

TEST_F(FilterIndexFacetTest, GetColumnValueCounts_SortedByCountDescending) {
  auto counts = filter_index_.GetColumnValueCounts("category");
  ASSERT_GE(counts.size(), 2);

  // First entry should have the highest count
  for (size_t i = 1; i < counts.size(); ++i) {
    EXPECT_GE(counts[i - 1].second, counts[i].second)
        << "Entry at index " << (i - 1) << " (count=" << counts[i - 1].second << ") should be >= entry at index " << i
        << " (count=" << counts[i].second << ")";
  }
}

TEST_F(FilterIndexFacetTest, GetColumnValueCounts_EmptyColumn) {
  auto counts = filter_index_.GetColumnValueCounts("nonexistent");
  EXPECT_TRUE(counts.empty());
}

// --- GetColumnValueCountsFiltered tests ---

TEST_F(FilterIndexFacetTest, GetColumnValueCountsFiltered_RestrictsToBitmap) {
  // Bitmap contains docs {1, 2, 3} — excludes doc 4 (tech) and doc 5 (news)
  roaring_bitmap_t* bm = roaring_bitmap_create();
  roaring_bitmap_add(bm, 1);
  roaring_bitmap_add(bm, 2);
  roaring_bitmap_add(bm, 3);

  auto counts = filter_index_.GetColumnValueCountsFiltered("category", bm);
  roaring_bitmap_free(bm);

  // news: docs 1,3 -> 2; sports: doc 2 -> 1; tech: excluded
  ASSERT_EQ(counts.size(), 2);
  EXPECT_EQ(FindCount(counts, "news"), 2);
  EXPECT_EQ(FindCount(counts, "sports"), 1);
  EXPECT_EQ(FindCount(counts, "tech"), 0);  // Not present at all
}

TEST_F(FilterIndexFacetTest, GetColumnValueCountsFiltered_ZeroCountExcluded) {
  // Bitmap contains only doc 4 (tech)
  roaring_bitmap_t* bm = roaring_bitmap_create();
  roaring_bitmap_add(bm, 4);

  auto counts = filter_index_.GetColumnValueCountsFiltered("category", bm);
  roaring_bitmap_free(bm);

  // Only tech should appear
  ASSERT_EQ(counts.size(), 1);
  EXPECT_EQ(FindCount(counts, "tech"), 1);
  EXPECT_EQ(FindCount(counts, "news"), 0);
  EXPECT_EQ(FindCount(counts, "sports"), 0);
}

TEST_F(FilterIndexFacetTest, GetColumnValueCountsFiltered_NullBitmapFallsBack) {
  auto counts_filtered = filter_index_.GetColumnValueCountsFiltered("category", nullptr);
  auto counts_all = filter_index_.GetColumnValueCounts("category");

  ASSERT_EQ(counts_filtered.size(), counts_all.size());

  // Both should have the same entries (sorted by count desc, so order matches)
  for (size_t i = 0; i < counts_all.size(); ++i) {
    EXPECT_EQ(counts_filtered[i].first, counts_all[i].first);
    EXPECT_EQ(counts_filtered[i].second, counts_all[i].second);
  }
}

// --- DeserializeToDisplayString tests ---

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_StringType) {
  std::string serialized = FilterIndex::SerializeFilterValue(FilterValue{std::string("hello")});
  std::string display = FilterIndex::DeserializeToDisplayString(serialized);
  EXPECT_EQ(display, "hello");
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_BoolType) {
  std::string ser_true = FilterIndex::SerializeFilterValue(FilterValue{true});
  std::string ser_false = FilterIndex::SerializeFilterValue(FilterValue{false});
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(ser_true), "true");
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(ser_false), "false");
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_Int32Type) {
  std::string serialized = FilterIndex::SerializeFilterValue(FilterValue{int32_t(42)});
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(serialized), "42");
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_Int64Type) {
  std::string serialized = FilterIndex::SerializeFilterValue(FilterValue{int64_t(-100)});
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(serialized), "-100");
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_Uint64Type) {
  std::string serialized = FilterIndex::SerializeFilterValue(FilterValue{uint64_t(12345)});
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(serialized), "12345");
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_DoubleType) {
  std::string serialized = FilterIndex::SerializeFilterValue(FilterValue{double(3.14)});
  std::string display = FilterIndex::DeserializeToDisplayString(serialized);
  EXPECT_TRUE(display.find("3.14") == 0) << "Expected display to start with '3.14', got: " << display;
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_NullType) {
  std::string serialized = FilterIndex::SerializeFilterValue(FilterValue{std::monostate{}});
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(serialized), "NULL");
}

TEST_F(FilterIndexFacetTest, DeserializeToDisplayString_EmptyString) {
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(""), "NULL");
}

// DeserializeToDisplayString for double is locale-independent
TEST_F(FilterIndexFacetTest, DeserializeDoubleLocaleIndependent) {
  // Verify that decimal point is always '.' not ','
  FilterValue double_val = 3.14;
  std::string serialized = FilterIndex::SerializeFilterValue(double_val);
  std::string display = FilterIndex::DeserializeToDisplayString(serialized);
  EXPECT_EQ(display.find(','), std::string::npos)
      << "Display should not contain ',' as decimal separator, got: " << display;
  EXPECT_NE(display.find('.'), std::string::npos)
      << "Display should contain '.' as decimal separator, got: " << display;
  // Check specific value
  EXPECT_EQ(display, "3.14");
}

TEST_F(FilterIndexFacetTest, DeserializeDoubleWholeNumber) {
  FilterValue double_val = 42.0;
  std::string serialized = FilterIndex::SerializeFilterValue(double_val);
  std::string display = FilterIndex::DeserializeToDisplayString(serialized);
  // to_chars produces "42" for 42.0 (minimal representation)
  EXPECT_EQ(display, "42");
}

// =============================================================================
// Facet + pre-filtered bitmap: no double-application of exclusion (m-16)
// =============================================================================
// When a search pipeline has already removed documents (via NOT or column
// filters), the result bitmap passed to GetColumnValueCountsFiltered should
// yield correct counts. Applying the exclusion again on the bitmap before
// passing it would incorrectly reduce counts further.
//
// This tests the correct pattern: exclude documents from the bitmap ONCE,
// then pass the bitmap to GetColumnValueCountsFiltered.
// =============================================================================

TEST_F(FilterIndexFacetTest, FilteredFacetAfterNotExclusion) {
  // Scenario: user searches with NOT status="inactive"
  // Docs 1,2,4,5 have status="active", doc 3 has status="inactive"
  // After NOT filter, the result set should be {1, 2, 4, 5}

  // Build result bitmap excluding doc 3 (simulating NOT filter applied once)
  roaring_bitmap_t* bm = roaring_bitmap_create();
  roaring_bitmap_add(bm, 1);
  roaring_bitmap_add(bm, 2);
  roaring_bitmap_add(bm, 4);
  roaring_bitmap_add(bm, 5);

  auto counts = filter_index_.GetColumnValueCountsFiltered("category", bm);
  roaring_bitmap_free(bm);

  // news: docs 1,5 -> 2; sports: doc 2 -> 1; tech: doc 4 -> 1
  ASSERT_EQ(counts.size(), 3);
  EXPECT_EQ(FindCount(counts, "news"), 2);
  EXPECT_EQ(FindCount(counts, "sports"), 1);
  EXPECT_EQ(FindCount(counts, "tech"), 1);
}

TEST_F(FilterIndexFacetTest, FilteredFacetAfterColumnFilter) {
  // Scenario: user filters by status="active"
  // Active docs: 1, 2, 4, 5
  // The pipeline has already filtered to these docs; facet on "category"

  roaring_bitmap_t* bm = roaring_bitmap_create();
  roaring_bitmap_add(bm, 1);
  roaring_bitmap_add(bm, 2);
  roaring_bitmap_add(bm, 4);
  roaring_bitmap_add(bm, 5);

  auto counts = filter_index_.GetColumnValueCountsFiltered("category", bm);
  roaring_bitmap_free(bm);

  // Same as above: news=2, sports=1, tech=1
  EXPECT_EQ(FindCount(counts, "news"), 2);
  EXPECT_EQ(FindCount(counts, "sports"), 1);
  EXPECT_EQ(FindCount(counts, "tech"), 1);
}

TEST_F(FilterIndexFacetTest, FilteredFacetIdempotentWithSameBitmap) {
  // Verify that calling GetColumnValueCountsFiltered twice with the same
  // bitmap produces identical results (no internal state mutation)
  roaring_bitmap_t* bm = roaring_bitmap_create();
  roaring_bitmap_add(bm, 1);
  roaring_bitmap_add(bm, 2);
  roaring_bitmap_add(bm, 3);

  auto counts1 = filter_index_.GetColumnValueCountsFiltered("category", bm);
  auto counts2 = filter_index_.GetColumnValueCountsFiltered("category", bm);
  roaring_bitmap_free(bm);

  ASSERT_EQ(counts1.size(), counts2.size());
  for (size_t i = 0; i < counts1.size(); ++i) {
    EXPECT_EQ(counts1[i].first, counts2[i].first);
    EXPECT_EQ(counts1[i].second, counts2[i].second);
  }
}

// --- Tie order ---

namespace {

// Two documents per value for the even indices, one for the odd, so many values tie.
void FillTiedFacetIndex(FilterIndex& index, const std::vector<int>& insertion_order) {
  DocId next_doc = 1;
  for (int value : insertion_order) {
    const int copies = value % 2 == 0 ? 2 : 1;
    for (int copy = 0; copy < copies; ++copy) {
      FilterMap filters;
      filters["tag"] = std::string("tag-") + std::to_string(value);
      EXPECT_TRUE(index.AddDocument(next_doc++, filters));
    }
  }
}

}  // namespace

TEST(FilterIndexFacetTieOrderTest, EqualCountsAreOrderedByValueWhateverTheInsertionOrder) {
  std::vector<int> ascending;
  for (int i = 0; i < 64; ++i) {
    ascending.push_back(i);
  }
  std::vector<int> descending(ascending.rbegin(), ascending.rend());

  FilterIndex ascending_index;
  FilterIndex descending_index;
  FillTiedFacetIndex(ascending_index, ascending);
  FillTiedFacetIndex(descending_index, descending);
  const auto from_ascending = ascending_index.GetColumnValueCounts("tag");
  const auto from_descending = descending_index.GetColumnValueCounts("tag");

  ASSERT_EQ(from_ascending.size(), 64U);
  EXPECT_EQ(from_ascending, from_descending);
  for (size_t i = 1; i < from_ascending.size(); ++i) {
    const auto& previous = from_ascending[i - 1];
    const auto& current = from_ascending[i];
    ASSERT_GE(previous.second, current.second);
    if (previous.second == current.second) {
      EXPECT_LT(previous.first, current.first) << "tied counts must be ordered by serialized value";
    }
  }
}

TEST(FilterIndexFacetTieOrderTest, OffsetPagesOverTiedCountsAreDisjointAndCoverEveryValue) {
  std::vector<int> order;
  for (int i = 0; i < 64; ++i) {
    order.push_back((i * 37) % 64);
  }
  FilterIndex index;
  FillTiedFacetIndex(index, order);

  roaring_bitmap_t* all_docs = roaring_bitmap_create();
  roaring_bitmap_add_range(all_docs, 1, 200);
  const auto full = index.GetColumnValueCountsFiltered("tag", all_docs);

  constexpr size_t kPageSize = 7;
  std::vector<std::string> paged;
  for (size_t offset = 0; offset < full.size(); offset += kPageSize) {
    // Each page re-reads the index, as consecutive FACET requests do.
    const auto page = index.GetColumnValueCountsFiltered("tag", all_docs);
    for (size_t i = offset; i < std::min(offset + kPageSize, page.size()); ++i) {
      paged.push_back(page[i].first);
    }
  }
  roaring_bitmap_free(all_docs);

  std::vector<std::string> expected;
  for (const auto& entry : full) {
    expected.push_back(entry.first);
  }
  EXPECT_EQ(paged, expected);
  std::sort(paged.begin(), paged.end());
  EXPECT_EQ(std::adjacent_find(paged.begin(), paged.end()), paged.end()) << "a value appeared on two pages";
  EXPECT_EQ(paged.size(), 64U);
}

// --- One integer column stored under two types ---

template <typename T>
void AppendLittleEndian(std::string& out, T value) {
  const T encoded = mygram::utils::ToLittleEndian(value);
  out.append(reinterpret_cast<const char*>(&encoded), sizeof(encoded));
}

void AppendSized(std::string& out, std::string_view text) {
  AppendLittleEndian(out, static_cast<uint32_t>(text.size()));
  out.append(text);
}

/**
 * @brief A store restored from a version 2 payload and then written to.
 *
 * Releases up to v1.8.1 stored a TIMESTAMP as uint64_t; ingest stores int64_t.
 */
class MixedIntegerTypesTest : public ::testing::Test {
 protected:
  static constexpr uint64_t kEpoch = 1700000000;

  void SetUp() override {
    std::string payload = "MGDS";
    AppendLittleEndian<uint32_t>(payload, 2);  // version
    AppendLittleEndian<uint32_t>(payload, 2);  // next_doc_id
    AppendSized(payload, "");                  // GTID
    AppendLittleEndian<uint64_t>(payload, 1);  // document count
    AppendLittleEndian<uint32_t>(payload, 1);  // DocID
    AppendSized(payload, "restored");
    AppendLittleEndian<uint32_t>(payload, 1);  // filter count
    AppendSized(payload, "created_at");
    payload.push_back(static_cast<char>(internal::kTypeIndexUInt64));
    AppendLittleEndian<uint64_t>(payload, kEpoch);
    AppendSized(payload, "text");
    std::istringstream stream(payload);
    ASSERT_TRUE(store_.LoadFromStream(stream, nullptr));

    const auto ingested = ConvertFilterValue("2023-11-14 22:13:20", false, "timestamp");
    ASSERT_TRUE(ingested.has_value());
    ASSERT_TRUE(store_.AddDocument("ingested", {{"created_at", *ingested}}));
    ASSERT_NE(store_.GetFilterValue(1, "created_at")->index(), store_.GetFilterValue(2, "created_at")->index());
  }

  std::vector<DocId> Range(RangeOp op, std::string_view operand) const {
    auto bitmap = mygram::utils::MakeEmptyRoaring();
    EXPECT_TRUE(store_.GetFilterIndex()->OrRangeBitmapInto("created_at", op, operand, bitmap.get()));
    return mygram::utils::RoaringToVector(*bitmap);
  }

  DocumentStore store_;
};

TEST_F(MixedIntegerTypesTest, FacetCountsOneValueOnce) {
  const auto index = store_.GetFilterIndex();
  const auto counts = index->GetColumnValueCounts("created_at");
  ASSERT_EQ(counts.size(), 1U);
  EXPECT_EQ(FilterIndex::DeserializeToDisplayString(counts[0].first), "1700000000");
  EXPECT_EQ(counts[0].second, 2U);

  auto both = mygram::utils::MakeEmptyRoaring();
  roaring_bitmap_add_range(both.get(), 1, 3);
  EXPECT_EQ(index->GetColumnValueCountsFiltered("created_at", both.get()), counts);

  auto restored_only = mygram::utils::MakeEmptyRoaring();
  roaring_bitmap_add(restored_only.get(), 1);
  const auto filtered = index->GetColumnValueCountsFiltered("created_at", restored_only.get());
  ASSERT_EQ(filtered.size(), 1U);
  EXPECT_EQ(filtered[0].second, 1U);
}

TEST_F(MixedIntegerTypesTest, RangeComparesByNumericValue) {
  EXPECT_EQ(Range(RangeOp::kGreater, "-86400"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(Range(RangeOp::kLess, "-86400"), (std::vector<DocId>{}));
  EXPECT_EQ(Range(RangeOp::kGreaterOrEqual, "1700000000"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(Range(RangeOp::kLess, "18446744073709551615"), (std::vector<DocId>{1, 2}));
}

TEST_F(MixedIntegerTypesTest, EqualityAndNullConditionsCoverBothTypes) {
  const auto apply = [&](mygramdb::query::FilterOp op, const std::string& value) {
    return mygramdb::server::search_pipeline::ApplyFilters({1, 2}, {{"created_at", op, value}}, &store_);
  };
  using mygramdb::query::FilterOp;
  EXPECT_EQ(apply(FilterOp::EQ, "1700000000"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(apply(FilterOp::NE, "1700000000"), (std::vector<DocId>{}));
  EXPECT_EQ(apply(FilterOp::NE, "1700000001"), (std::vector<DocId>{1, 2}));
  EXPECT_EQ(apply(FilterOp::IS_NULL, ""), (std::vector<DocId>{}));
}

TEST_F(MixedIntegerTypesTest, PresenceCoversBothTypes) {
  auto present = mygram::utils::MakeEmptyRoaring();
  ASSERT_TRUE(store_.GetFilterIndex()->OrPresentBitmapInto("created_at", present.get()));
  EXPECT_EQ(mygram::utils::RoaringToVector(*present), (std::vector<DocId>{1, 2}));
}
