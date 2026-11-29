/**
 * @file search_pipeline_null_filter_test.cpp
 * @brief IS NULL / IS NOT NULL match rows by whether a stored value exists
 *
 * A row has no stored value when MySQL sent NULL, when ingestion could not
 * convert the value and left it out, or when the column is not a configured
 * filter column at all.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "server/search_pipeline.h"
#include "storage/document_store.h"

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

}  // namespace mygramdb::server::search_pipeline
