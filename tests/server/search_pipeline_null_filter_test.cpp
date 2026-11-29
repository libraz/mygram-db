/**
 * @file search_pipeline_null_filter_test.cpp
 * @brief IS NULL / IS NOT NULL match rows by whether a stored value exists
 *
 * A row has no stored value when MySQL sent NULL, when ingestion could not
 * convert the value and left it out, or when the column is not a configured
 * filter column at all.
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {

class SearchPipelineNullFilterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    doc_store_ = std::make_unique<storage::DocumentStore>();
    with_value_ =
        Add("pk0", {{"cid", storage::FilterValue{std::string("a")}}, {"rank", storage::FilterValue{int64_t{5}}}});
    explicit_null_ = Add("pk1", {{"cid", storage::FilterValue{}}, {"rank", storage::FilterValue{int64_t{1}}}});
    // Ingestion leaves out a value it cannot convert, exactly like an absent column.
    omitted_ = Add("pk2", {{"rank", storage::FilterValue{int64_t{9}}}});
    other_value_ = Add("pk3", {{"cid", storage::FilterValue{std::string("b")}}});
    all_ = {with_value_, explicit_null_, omitted_, other_value_};
  }

  storage::DocId Add(const std::string& primary_key, const storage::FilterMap& filters) {
    auto doc_id = doc_store_->AddDocument(primary_key, filters, "text " + primary_key);
    EXPECT_TRUE(doc_id.has_value());
    return *doc_id;
  }

  /// Both entry points must route null tests through the per-document path and agree.
  std::vector<storage::DocId> Filter(const std::vector<query::FilterCondition>& filters) {
    auto direct = ApplyFilters(all_, filters, doc_store_.get());
    EXPECT_EQ(ApplyFiltersWithBitmap(all_, filters, doc_store_.get()), direct);
    return direct;
  }

  std::unique_ptr<storage::DocumentStore> doc_store_;
  storage::DocId with_value_ = 0;
  storage::DocId explicit_null_ = 0;
  storage::DocId omitted_ = 0;
  storage::DocId other_value_ = 0;
  std::vector<storage::DocId> all_;
};

TEST_F(SearchPipelineNullFilterTest, IsNullMatchesNullAndOmittedValues) {
  EXPECT_EQ(Filter({{"cid", query::FilterOp::IS_NULL, ""}}), (std::vector<storage::DocId>{explicit_null_, omitted_}));
}

TEST_F(SearchPipelineNullFilterTest, IsNotNullMatchesStoredValues) {
  EXPECT_EQ(Filter({{"cid", query::FilterOp::IS_NOT_NULL, ""}}),
            (std::vector<storage::DocId>{with_value_, other_value_}));
}

TEST_F(SearchPipelineNullFilterTest, UnconfiguredColumnIsNullForEveryRow) {
  EXPECT_EQ(Filter({{"no_such_column", query::FilterOp::IS_NULL, ""}}), all_);
  EXPECT_TRUE(Filter({{"no_such_column", query::FilterOp::IS_NOT_NULL, ""}}).empty());
}

TEST_F(SearchPipelineNullFilterTest, CombinesWithEqualityAndRangeFilters) {
  EXPECT_EQ(Filter({{"cid", query::FilterOp::IS_NOT_NULL, ""}, {"cid", query::FilterOp::EQ, "a"}}),
            (std::vector<storage::DocId>{with_value_}));
  EXPECT_EQ(Filter({{"cid", query::FilterOp::IS_NULL, ""}, {"rank", query::FilterOp::GT, "3"}}),
            (std::vector<storage::DocId>{omitted_}));
  EXPECT_EQ(Filter({{"rank", query::FilterOp::IS_NULL, ""}, {"cid", query::FilterOp::NE, "a"}}),
            (std::vector<storage::DocId>{other_value_}));
}

TEST_F(SearchPipelineNullFilterTest, IsNullAndIsNotNullPartitionTheRows) {
  for (const std::string column : {"cid", "rank", "no_such_column"}) {
    SCOPED_TRACE(column);
    auto nulls = Filter({{column, query::FilterOp::IS_NULL, ""}});
    auto non_nulls = Filter({{column, query::FilterOp::IS_NOT_NULL, ""}});
    EXPECT_EQ(nulls.size() + non_nulls.size(), all_.size());
    for (storage::DocId doc_id : nulls) {
      EXPECT_EQ(std::find(non_nulls.begin(), non_nulls.end(), doc_id), non_nulls.end());
    }
  }
}

TEST_F(SearchPipelineNullFilterTest, NotEqualStillMatchesNullRows) {
  EXPECT_EQ(Filter({{"cid", query::FilterOp::NE, "a"}}),
            (std::vector<storage::DocId>{explicit_null_, omitted_, other_value_}));
}

namespace {

/// Enough rows for the bitmap path: value, explicit NULL and omitted cycle per row.
std::vector<storage::DocId> AddBitmapScaleRows(storage::DocumentStore& doc_store, std::vector<storage::DocId>& nulls,
                                               std::vector<storage::DocId>& non_nulls) {
  std::vector<storage::DocId> all;
  for (size_t row = 0; row < kRangeBitmapMinCandidates + 300; ++row) {
    storage::FilterMap filters;
    if (row % 3 == 0) {
      filters["cid"] = storage::FilterValue{static_cast<int64_t>(row)};
    } else if (row % 3 == 1) {
      filters["cid"] = storage::FilterValue{};
    }
    auto doc_id = doc_store.AddDocument("bulk" + std::to_string(row), filters, "text");
    EXPECT_TRUE(doc_id.has_value());
    all.push_back(*doc_id);
    (row % 3 == 0 ? non_nulls : nulls).push_back(*doc_id);
  }
  return all;
}

std::vector<storage::DocId> FilterRoaring(const std::vector<storage::DocId>& candidates,
                                          const std::vector<query::FilterCondition>& filters,
                                          storage::DocumentStore* doc_store) {
  auto filtered = FilterBitmapCandidates(mygram::utils::MakeRoaringFromVector(candidates), filters, doc_store);
  EXPECT_TRUE(filtered.has_value());
  if (!filtered.has_value()) {
    return {};
  }
  std::vector<storage::DocId> doc_ids(roaring_bitmap_get_cardinality(filtered->get()));
  roaring_bitmap_to_uint32_array(filtered->get(), doc_ids.data());
  return doc_ids;
}

}  // namespace

TEST_F(SearchPipelineNullFilterTest, BitmapPathsSplitRowsByStoredValue) {
  storage::DocumentStore doc_store;
  std::vector<storage::DocId> nulls;
  std::vector<storage::DocId> non_nulls;
  const auto all = AddBitmapScaleRows(doc_store, nulls, non_nulls);
  const std::vector<query::FilterCondition> is_null = {{"cid", query::FilterOp::IS_NULL, ""}};
  const std::vector<query::FilterCondition> is_not_null = {{"cid", query::FilterOp::IS_NOT_NULL, ""}};

  EXPECT_EQ(ApplyFiltersWithBitmap(all, is_null, &doc_store), nulls);
  EXPECT_EQ(ApplyFiltersWithBitmap(all, is_not_null, &doc_store), non_nulls);
  EXPECT_EQ(FilterRoaring(all, is_null, &doc_store), nulls);
  EXPECT_EQ(FilterRoaring(all, is_not_null, &doc_store), non_nulls);
}

TEST_F(SearchPipelineNullFilterTest, BitmapPathsTreatUnconfiguredColumnAsNull) {
  storage::DocumentStore doc_store;
  std::vector<storage::DocId> nulls;
  std::vector<storage::DocId> non_nulls;
  const auto all = AddBitmapScaleRows(doc_store, nulls, non_nulls);
  const std::vector<query::FilterCondition> is_null = {{"no_such_column", query::FilterOp::IS_NULL, ""}};
  const std::vector<query::FilterCondition> is_not_null = {{"no_such_column", query::FilterOp::IS_NOT_NULL, ""}};

  EXPECT_EQ(ApplyFiltersWithBitmap(all, is_null, &doc_store), all);
  EXPECT_TRUE(ApplyFiltersWithBitmap(all, is_not_null, &doc_store).empty());
  EXPECT_EQ(FilterRoaring(all, is_null, &doc_store), all);
  EXPECT_TRUE(FilterRoaring(all, is_not_null, &doc_store).empty());
}

TEST_F(SearchPipelineNullFilterTest, BitmapPathsCombineNullTestsWithRanges) {
  storage::DocumentStore doc_store;
  std::vector<storage::DocId> nulls;
  std::vector<storage::DocId> non_nulls;
  const auto all = AddBitmapScaleRows(doc_store, nulls, non_nulls);
  const std::vector<query::FilterCondition> filters = {{"cid", query::FilterOp::IS_NOT_NULL, ""},
                                                       {"cid", query::FilterOp::GTE, "3000"}};
  const auto reference = ApplyFilters(all, filters, &doc_store);
  ASSERT_FALSE(reference.empty());
  EXPECT_EQ(ApplyFiltersWithBitmap(all, filters, &doc_store), reference);
  EXPECT_EQ(FilterRoaring(all, filters, &doc_store), reference);
}

}  // namespace mygramdb::server::search_pipeline
