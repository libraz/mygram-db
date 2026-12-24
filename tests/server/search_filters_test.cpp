/**
 * @file search_filters_test.cpp
 * @brief Tests of column filters: operators, NULL, literals, and equal rows on the bitmap and per-document paths
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "query/query_parser.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

// --- EQ operator ---

TEST_F(SearchPipelineFilterTest, FilterEqIntegerMatch) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "1"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Docs 0 and 2 have status=1
  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0], doc_ids_[0]);
  EXPECT_EQ(result[1], doc_ids_[2]);
}

TEST_F(SearchPipelineFilterTest, FilterEqStringMatch) {
  std::vector<query::FilterCondition> filters = {{"name", query::FilterOp::EQ, "bob"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  ASSERT_EQ(result.size(), 1);
  EXPECT_EQ(result[0], doc_ids_[1]);
}

TEST_F(SearchPipelineFilterTest, FilterEqNoMatch) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "99"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  EXPECT_TRUE(result.empty());
}

// --- NE operator ---

TEST_F(SearchPipelineFilterTest, FilterNeExcludesMatching) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::NE, "1"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Doc 1 has status=2, Doc 3 has NULL (NULL != anything is true)
  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0], doc_ids_[1]);
  EXPECT_EQ(result[1], doc_ids_[3]);
}

// --- GT / GTE / LT / LTE operators ---

TEST_F(SearchPipelineFilterTest, FilterGtDouble) {
  std::vector<query::FilterCondition> filters = {{"score", query::FilterOp::GT, "80.0"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Doc 0: 85.5 > 80 = yes, Doc 1: 92 > 80 = yes, Doc 2: 78 > 80 = no
  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0], doc_ids_[0]);
  EXPECT_EQ(result[1], doc_ids_[1]);
}

TEST_F(SearchPipelineFilterTest, FilterGteDouble) {
  std::vector<query::FilterCondition> filters = {{"score", query::FilterOp::GTE, "85.5"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Doc 0: 85.5 >= 85.5 = yes, Doc 1: 92 >= 85.5 = yes
  ASSERT_EQ(result.size(), 2);
}

TEST_F(SearchPipelineFilterTest, FilterLtInteger) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::LT, "2"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Doc 0: 1 < 2 = yes, Doc 2: 1 < 2 = yes
  ASSERT_EQ(result.size(), 2);
}

TEST_F(SearchPipelineFilterTest, FilterLteInteger) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::LTE, "1"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Doc 0 and Doc 2 have status=1
  ASSERT_EQ(result.size(), 2);
}

// --- Multiple filters (AND) ---

TEST_F(SearchPipelineFilterTest, MultipleFiltersAnd) {
  std::vector<query::FilterCondition> filters = {
      {"status", query::FilterOp::EQ, "1"},
      {"score", query::FilterOp::GT, "80.0"},
  };

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // Doc 0: status=1 AND score=85.5>80 = yes
  // Doc 2: status=1 AND score=78<80 = no
  ASSERT_EQ(result.size(), 1);
  EXPECT_EQ(result[0], doc_ids_[0]);
}

// --- NULL value handling ---

TEST_F(SearchPipelineFilterTest, NullValueFailsEqFilter) {
  // Doc 3 has no "status" filter value (NULL)
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "1"}};

  auto result = ApplyFilters({doc_ids_[3]}, filters, doc_store_.get());
  EXPECT_TRUE(result.empty());
}

TEST_F(SearchPipelineFilterTest, NullValuePassesNeFilter) {
  // NULL != anything is true
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::NE, "1"}};

  auto result = ApplyFilters({doc_ids_[3]}, filters, doc_store_.get());
  ASSERT_EQ(result.size(), 1);
  EXPECT_EQ(result[0], doc_ids_[3]);
}

// --- String comparison ---

TEST_F(SearchPipelineFilterTest, FilterGtString) {
  std::vector<query::FilterCondition> filters = {{"name", query::FilterOp::GT, "bob"}};

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  // "charlie" > "bob" = yes, "alice" > "bob" = no
  ASSERT_EQ(result.size(), 1);
  EXPECT_EQ(result[0], doc_ids_[2]);
}

// --- Empty input ---

TEST_F(SearchPipelineFilterTest, EmptyResultsReturnsEmpty) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "1"}};

  auto result = ApplyFilters({}, filters, doc_store_.get());
  EXPECT_TRUE(result.empty());
}

TEST_F(SearchPipelineFilterTest, NoFiltersReturnsAll) {
  std::vector<query::FilterCondition> filters;

  auto result = ApplyFilters(doc_ids_, filters, doc_store_.get());
  EXPECT_EQ(result.size(), doc_ids_.size());
}

// --- Chunked evaluation (bounded lock/memory per DocumentStore chunk) ---

// A GT/GE/LT/LE filter always falls back from the bitmap-accelerated EQ/NE
// path to ApplyFilters, which fetches and evaluates filter values in bounded
// chunks (DocumentStore::kSelectedNormalizedTextChunkSize) instead of one
// batch call for the whole candidate set. A candidate count spanning several
// chunk boundaries must still produce exactly the same matches a single
// unchunked pass would.
TEST(SearchPipelineFilterChunkingTest, RangeFilterMatchesAcrossMultipleChunkBoundaries) {
  auto doc_store = std::make_unique<storage::DocumentStore>();
  constexpr size_t kDocCount = 2500;  // Spans chunks [0,1024), [1024,2048), [2048,2500).
  static_assert(kDocCount > 2 * storage::DocumentStore::kSelectedNormalizedTextChunkSize,
                "test must exercise at least three chunks");

  std::vector<storage::DocId> doc_ids;
  doc_ids.reserve(kDocCount);
  for (size_t i = 0; i < kDocCount; ++i) {
    auto id =
        doc_store->AddDocument("pk" + std::to_string(i), {{"score", storage::FilterValue{static_cast<int64_t>(i)}}});
    ASSERT_TRUE(id.has_value());
    doc_ids.push_back(*id);
  }

  std::vector<query::FilterCondition> filters = {{"score", query::FilterOp::GT, "2000"}};
  auto result = ApplyFilters(doc_ids, filters, doc_store.get());

  // Indices 2001..2499 match: 499 documents, straddling the 2048 chunk edge.
  ASSERT_EQ(result.size(), kDocCount - 2001);
  for (size_t i = 0; i < result.size(); ++i) {
    EXPECT_EQ(result[i], doc_ids[2001 + i]);
  }
}

// =============================================================================
// ApplyFiltersWithBitmap vs ApplyFilters parity test
// =============================================================================
// Both code paths (bitmap fast path for EQ/NE, per-document fallback for range
// operators) should produce identical results when given the same inputs.
// =============================================================================

class SearchPipelineFilterParityTest : public ::testing::Test {
 protected:
  void SetUp() override {
    doc_store_ = std::make_unique<storage::DocumentStore>();

    // Add documents with filter columns that exercise various value patterns
    // Doc 0: status=1, category="tech", score=85.5
    auto d0 = doc_store_->AddDocument("pk0",
                                      {{"status", storage::FilterValue{int64_t{1}}},
                                       {"category", storage::FilterValue{std::string("tech")}},
                                       {"score", storage::FilterValue{85.5}}},
                                      "text zero");
    ASSERT_TRUE(d0.has_value());
    doc_ids_.push_back(d0.value());

    // Doc 1: status=2, category="sports", score=92.0
    auto d1 = doc_store_->AddDocument("pk1",
                                      {{"status", storage::FilterValue{int64_t{2}}},
                                       {"category", storage::FilterValue{std::string("sports")}},
                                       {"score", storage::FilterValue{92.0}}},
                                      "text one");
    ASSERT_TRUE(d1.has_value());
    doc_ids_.push_back(d1.value());

    // Doc 2: status=1, category="tech", score=78.0
    auto d2 = doc_store_->AddDocument("pk2",
                                      {{"status", storage::FilterValue{int64_t{1}}},
                                       {"category", storage::FilterValue{std::string("tech")}},
                                       {"score", storage::FilterValue{78.0}}},
                                      "text two");
    ASSERT_TRUE(d2.has_value());
    doc_ids_.push_back(d2.value());

    // Doc 3: status=3, category="music", score=60.0
    auto d3 = doc_store_->AddDocument("pk3",
                                      {{"status", storage::FilterValue{int64_t{3}}},
                                       {"category", storage::FilterValue{std::string("music")}},
                                       {"score", storage::FilterValue{60.0}}},
                                      "text three");
    ASSERT_TRUE(d3.has_value());
    doc_ids_.push_back(d3.value());

    // Doc 4: no filters (NULL values)
    auto d4 = doc_store_->AddDocument("pk4", {}, "text four");
    ASSERT_TRUE(d4.has_value());
    doc_ids_.push_back(d4.value());
  }

  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::vector<storage::DocId> doc_ids_;
};

TEST_F(SearchPipelineFilterParityTest, EqFilterBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "1"}};

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  for (size_t i = 0; i < bitmap_result.size(); ++i) {
    EXPECT_EQ(bitmap_result[i], fallback_result[i]);
  }
  // Both should find docs 0 and 2
  EXPECT_EQ(bitmap_result.size(), 2);
}

TEST_F(SearchPipelineFilterParityTest, NeFilterBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::NE, "1"}};

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  for (size_t i = 0; i < bitmap_result.size(); ++i) {
    EXPECT_EQ(bitmap_result[i], fallback_result[i]);
  }
}

TEST_F(SearchPipelineFilterParityTest, EqStringFilterBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters = {{"category", query::FilterOp::EQ, "tech"}};

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  for (size_t i = 0; i < bitmap_result.size(); ++i) {
    EXPECT_EQ(bitmap_result[i], fallback_result[i]);
  }
  // Both should find docs 0 and 2
  EXPECT_EQ(bitmap_result.size(), 2);
}

TEST_F(SearchPipelineFilterParityTest, FilterColumnResolvesCaseInsensitively) {
  std::vector<query::FilterCondition> filters = {{"CATEGORY", query::FilterOp::EQ, "tech"}};

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  EXPECT_EQ(bitmap_result, fallback_result);
  ASSERT_EQ(bitmap_result.size(), 2);
  EXPECT_EQ(bitmap_result[0], doc_ids_[0]);
  EXPECT_EQ(bitmap_result[1], doc_ids_[2]);
}

TEST_F(SearchPipelineFilterParityTest, MultipleEqFiltersBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters = {
      {"status", query::FilterOp::EQ, "1"},
      {"category", query::FilterOp::EQ, "tech"},
  };

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  for (size_t i = 0; i < bitmap_result.size(); ++i) {
    EXPECT_EQ(bitmap_result[i], fallback_result[i]);
  }
}

TEST_F(SearchPipelineFilterParityTest, NoMatchFilterBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "999"}};

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  EXPECT_TRUE(bitmap_result.empty());
  EXPECT_TRUE(fallback_result.empty());
}

TEST_F(SearchPipelineFilterParityTest, EmptyInputBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "1"}};

  auto bitmap_result = ApplyFiltersWithBitmap({}, filters, doc_store_.get());
  auto fallback_result = ApplyFilters({}, filters, doc_store_.get());

  EXPECT_TRUE(bitmap_result.empty());
  EXPECT_TRUE(fallback_result.empty());
}

TEST_F(SearchPipelineFilterParityTest, NoFiltersBitmapMatchesFallback) {
  std::vector<query::FilterCondition> filters;

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  EXPECT_EQ(bitmap_result.size(), doc_ids_.size());
}

TEST_F(SearchPipelineFilterParityTest, NullDocFilterBitmapMatchesFallback) {
  // Filter on doc with NULL values (doc 4 has no filters)
  std::vector<query::FilterCondition> filters = {{"status", query::FilterOp::EQ, "1"}};

  // Test with only the NULL-value doc
  std::vector<storage::DocId> null_doc = {doc_ids_[4]};
  auto bitmap_result = ApplyFiltersWithBitmap(null_doc, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(null_doc, filters, doc_store_.get());

  EXPECT_TRUE(bitmap_result.empty());
  EXPECT_TRUE(fallback_result.empty());
}

// =============================================================================
// ApplyFiltersWithBitmap falls back to per-document for range operators
// =============================================================================

TEST_F(SearchPipelineFilterParityTest, MixedEqAndRangeFiltersBitmapMatchesFallback) {
  // ApplyFiltersWithBitmap uses bitmap for EQ, falls back for GT
  // ApplyFilters uses per-document for everything
  // Both should produce the same result
  std::vector<query::FilterCondition> filters = {
      {"status", query::FilterOp::EQ, "1"},
      {"score", query::FilterOp::GT, "80.0"},
  };

  auto bitmap_result = ApplyFiltersWithBitmap(doc_ids_, filters, doc_store_.get());
  auto fallback_result = ApplyFilters(doc_ids_, filters, doc_store_.get());

  ASSERT_EQ(bitmap_result.size(), fallback_result.size());
  for (size_t i = 0; i < bitmap_result.size(); ++i) {
    EXPECT_EQ(bitmap_result[i], fallback_result[i]);
  }
  // Only doc 0: status=1 AND score=85.5>80
  EXPECT_EQ(bitmap_result.size(), 1);
}

// =============================================================================
// Query filter literals are converted like stored values, on both paths
// =============================================================================

class SearchPipelineFilterLiteralTest : public ::testing::Test {
 protected:
  void SetUp() override {
    doc_store_ = std::make_unique<storage::DocumentStore>();
    auto d0 = doc_store_->AddDocument("pk0",
                                      {{"flag", storage::FilterValue{true}},
                                       {"n", storage::FilterValue{int64_t{5}}},
                                       {"u", storage::FilterValue{uint32_t{5}}},
                                       {"d", storage::FilterValue{1.5}}},
                                      "text zero");
    auto d1 = doc_store_->AddDocument("pk1",
                                      {{"flag", storage::FilterValue{false}},
                                       {"n", storage::FilterValue{int64_t{-3}}},
                                       {"u", storage::FilterValue{uint32_t{0}}},
                                       {"d", storage::FilterValue{2.5}}},
                                      "text one");
    auto d2 = doc_store_->AddDocument("pk2", {}, "text two");
    ASSERT_TRUE(d0.has_value());
    ASSERT_TRUE(d1.has_value());
    ASSERT_TRUE(d2.has_value());
    doc_ids_ = {*d0, *d1, *d2};
  }

  std::vector<storage::DocId> Bitmap(const std::string& column, query::FilterOp op, const std::string& value) {
    return ApplyFiltersWithBitmap(doc_ids_, {{column, op, value}}, doc_store_.get());
  }

  std::vector<storage::DocId> Fallback(const std::string& column, query::FilterOp op, const std::string& value) {
    return ApplyFilters(doc_ids_, {{column, op, value}}, doc_store_.get());
  }

  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::vector<storage::DocId> doc_ids_;
};

TEST_F(SearchPipelineFilterLiteralTest, EveryLiteralGivesTheSameRowsOnBitmapAndFallbackPaths) {
  const std::vector<std::string> literals = {"TRUE", "True", "true", "1",  "0", "FALSE", "yes",
                                             "2",    "",     "abc",  "-1", "5", "1.5",   "nan"};
  for (const std::string column : {"flag", "n", "u", "d"}) {
    for (const auto op : {query::FilterOp::EQ, query::FilterOp::NE}) {
      for (const auto& literal : literals) {
        EXPECT_EQ(Bitmap(column, op, literal), Fallback(column, op, literal))
            << column << " " << query::FilterOpToString(op) << " '" << literal << "'";
      }
    }
  }
}

TEST_F(SearchPipelineFilterLiteralTest, BooleanLiteralIsCaseInsensitive) {
  for (const std::string literal : {"TRUE", "True", "true", "1"}) {
    EXPECT_EQ(Bitmap("flag", query::FilterOp::EQ, literal), (std::vector<storage::DocId>{doc_ids_[0]})) << literal;
    EXPECT_EQ(Fallback("flag", query::FilterOp::EQ, literal), (std::vector<storage::DocId>{doc_ids_[0]})) << literal;
  }
  EXPECT_EQ(Bitmap("flag", query::FilterOp::EQ, "FALSE"), (std::vector<storage::DocId>{doc_ids_[1]}));
  EXPECT_EQ(Fallback("flag", query::FilterOp::EQ, "FALSE"), (std::vector<storage::DocId>{doc_ids_[1]}));
}

TEST_F(SearchPipelineFilterLiteralTest, UnconvertibleLiteralMatchesNothingUnderEqAndKeepsEveryCandidateUnderNe) {
  const std::vector<storage::DocId> none;
  for (const std::string column : {"flag", "n", "u", "d"}) {
    for (const std::string literal : {"yes", "abc", "2x"}) {
      EXPECT_EQ(Bitmap(column, query::FilterOp::EQ, literal), none) << column << " " << literal;
      EXPECT_EQ(Fallback(column, query::FilterOp::EQ, literal), none) << column << " " << literal;
      EXPECT_EQ(Bitmap(column, query::FilterOp::NE, literal), doc_ids_) << column << " " << literal;
      EXPECT_EQ(Fallback(column, query::FilterOp::NE, literal), doc_ids_) << column << " " << literal;
    }
  }
  // A negative literal cannot be an unsigned value
  EXPECT_EQ(Bitmap("u", query::FilterOp::NE, "-1"), doc_ids_);
  EXPECT_EQ(Fallback("u", query::FilterOp::NE, "-1"), doc_ids_);
}

TEST_F(SearchPipelineFilterLiteralTest, AddingAnOrderingConditionNeverAddsRows) {
  // An ordering operator moves the whole request onto the fallback path; the
  // rows must be those the bitmap path gave for the equality conditions alone.
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"flag", "yes"}, {"flag", "TRUE"}, {"n", "abc"}, {"u", "-1"}, {"d", "nan"}};
  for (const auto& [column, literal] : cases) {
    for (const auto op : {query::FilterOp::EQ, query::FilterOp::NE}) {
      const auto alone = Bitmap(column, op, literal);
      const auto combined = ApplyFiltersWithBitmap(
          doc_ids_, {{column, op, literal}, {"n", query::FilterOp::GT, "-100"}}, doc_store_.get());
      for (const auto doc_id : combined) {
        EXPECT_NE(std::find(alone.begin(), alone.end(), doc_id), alone.end()) << column << " '" << literal << "'";
      }
    }
  }
  EXPECT_EQ(ApplyFiltersWithBitmap(doc_ids_, {{"flag", query::FilterOp::NE, "yes"}, {"n", query::FilterOp::GT, "0"}},
                                   doc_store_.get()),
            (std::vector<storage::DocId>{doc_ids_[0]}));
  EXPECT_EQ(ApplyFiltersWithBitmap(doc_ids_, {{"flag", query::FilterOp::EQ, "TRUE"}, {"n", query::FilterOp::GT, "0"}},
                                   doc_store_.get()),
            (std::vector<storage::DocId>{doc_ids_[0]}));
}

}  // namespace mygramdb::server::search_pipeline
