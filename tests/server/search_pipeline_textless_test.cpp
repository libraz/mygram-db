/**
 * @file search_pipeline_textless_test.cpp
 * @brief SEARCH and COUNT without search text select every live row
 *
 * Such a query is answered as a bitmap: the live set, less the NOT-term
 * matches, narrowed by the filters and intersected with a later live set. It
 * bypasses the query cache, pages in primary-key order without sorting rows
 * already in order, and FACET shares the same path.
 */

#include <gtest/gtest.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/result_sorter.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"
#include "storage/filter_index.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {
namespace {

constexpr int kNgramSize = 2;

std::vector<storage::DocId> ToVector(const roaring_bitmap_t& bitmap) {
  std::vector<storage::DocId> doc_ids(static_cast<size_t>(roaring_bitmap_get_cardinality(&bitmap)));
  roaring_bitmap_to_uint32_array(&bitmap, doc_ids.data());
  return doc_ids;
}

class SearchPipelineTextlessTest : public ::testing::Test {
 protected:
  void SetUp() override {
    index_ = std::make_unique<index::Index>(kNgramSize);
    doc_store_ = std::make_unique<storage::DocumentStore>();
    const auto text = [](const char* value) { return storage::FilterValue{std::string(value)}; };
    alpha_ = Add("1", "alpha news", {{"status", text("active")}, {"score", int64_t{1}}, {"cid", text("a")}});
    spam_ = Add("2", "beta spam", {{"status", text("active")}, {"score", int64_t{5}}});
    report_ = Add("3", "gamma report", {{"status", text("hidden")}, {"score", int64_t{2}}, {"cid", text("b")}});
    // Not an all-digit key: a primary-key order exception.
    lettered_ = Add("x9", "delta spam", {{"status", text("active")}, {"score", int64_t{3}}});
    digest_ = Add("10", "alpha digest", {{"status", text("active")}, {"score", int64_t{4}}, {"cid", text("c")}});
    // All-digit but below an earlier key: also an exception.
    late_ = Add("4", "omega report", {{"status", text("hidden")}});
    all_ = {alpha_, spam_, report_, lettered_, digest_, late_};
  }

  storage::DocId Add(const std::string& primary_key, const std::string& text,
                     const std::vector<std::pair<std::string, storage::FilterValue>>& filters) {
    storage::FilterMap filter_map;
    for (const auto& [column, value] : filters) {
      filter_map[column] = value;
    }
    const std::string normalized = index_->NormalizeText(text);
    auto doc_id = doc_store_->AddDocument(primary_key, filter_map, normalized, text);
    EXPECT_TRUE(doc_id.has_value());
    index_->AddDocument(*doc_id, normalized);
    return *doc_id;
  }

  FullPipelineParams MakeParams() {
    FullPipelineParams params;
    params.current_index = index_.get();
    params.current_doc_store = doc_store_.get();
    params.full_config = &config_;
    params.ngram_size = kNgramSize;
    params.primary_key_column = "id";
    return params;
  }

  RelevanceSortParams MakeSortParams() {
    RelevanceSortParams params;
    params.index = index_.get();
    params.doc_store = doc_store_.get();
    params.full_config = &config_;
    params.ngram_size = kNgramSize;
    return params;
  }

  static query::Query MakeQuery(query::QueryType type = query::QueryType::SEARCH) {
    query::Query query;
    query.type = type;
    query.table = "test";
    query.limit = 100;
    return query;
  }

  FullPipelineOutput Run(const query::Query& query) {
    auto output = ExecuteFullPipeline(query, MakeParams());
    EXPECT_TRUE(output.has_value()) << (output ? std::string{} : output.error().message());
    return output ? std::move(*output) : FullPipelineOutput{};
  }

  std::vector<storage::DocId> Matches(const query::Query& query) {
    auto output = Run(query);
    EXPECT_NE(output.match_set, nullptr);
    if (output.match_set == nullptr) {
      return {};
    }
    EXPECT_TRUE(output.results.empty());
    EXPECT_EQ(output.total_matched, roaring_bitmap_get_cardinality(output.match_set.get()));
    return ToVector(*output.match_set);
  }

  /// The page the generic sorter gives for the same matches.
  std::vector<storage::DocId> GenericPage(const query::Query& query, std::vector<storage::DocId> matches) {
    auto page = query::ResultSorter::SortAndPaginate(matches, *doc_store_, query, "id");
    EXPECT_TRUE(page.has_value());
    return page.value_or(std::vector<storage::DocId>{});
  }

  std::vector<storage::DocId> Page(const query::Query& query, FullPipelineOutput& output) {
    auto page = SortAndPaginateResults(query, output, MakeSortParams(), "id");
    EXPECT_TRUE(page.has_value()) << (page ? std::string{} : page.error().message());
    return page.value_or(std::vector<storage::DocId>{});
  }

  config::Config config_;
  std::unique_ptr<index::Index> index_;
  std::unique_ptr<storage::DocumentStore> doc_store_;
  storage::DocId alpha_ = 0;
  storage::DocId spam_ = 0;
  storage::DocId report_ = 0;
  storage::DocId lettered_ = 0;
  storage::DocId digest_ = 0;
  storage::DocId late_ = 0;
  std::vector<storage::DocId> all_;
};

TEST_F(SearchPipelineTextlessTest, NoClausesSelectsEveryLiveRow) {
  ASSERT_TRUE(doc_store_->RemoveDocument(report_));
  auto output = Run(MakeQuery());
  ASSERT_NE(output.match_set, nullptr);
  EXPECT_EQ(ToVector(*output.match_set), (std::vector<storage::DocId>{alpha_, spam_, lettered_, digest_, late_}));
  EXPECT_EQ(output.total_matched, 5U);
  EXPECT_TRUE(output.results.empty());
  EXPECT_TRUE(output.all_search_terms.empty());
  EXPECT_TRUE(output.term_infos.empty());
  EXPECT_NE(output.pk_order_exceptions, nullptr);
  EXPECT_FALSE(output.cache_hit);
  EXPECT_EQ(output.path_taken, PipelinePath::REGULAR);
}

TEST_F(SearchPipelineTextlessTest, NotTermsAreSubtracted) {
  auto query = MakeQuery();
  query.not_terms = {"spam"};
  EXPECT_EQ(Matches(query), (std::vector<storage::DocId>{alpha_, report_, digest_, late_}));
  query.not_terms = {"spam", "alpha"};
  EXPECT_EQ(Matches(query), (std::vector<storage::DocId>{report_, late_}));
}

TEST_F(SearchPipelineTextlessTest, FiltersNarrowTheRows) {
  auto query = MakeQuery();
  query.filters = {{"status", query::FilterOp::EQ, "active"}};
  EXPECT_EQ(Matches(query), (std::vector<storage::DocId>{alpha_, spam_, lettered_, digest_}));
  query.filters = {{"score", query::FilterOp::LT, "3"}};
  EXPECT_EQ(Matches(query), (std::vector<storage::DocId>{alpha_, report_}));
  query.filters = {{"cid", query::FilterOp::IS_NULL, ""}};
  EXPECT_EQ(Matches(query), (std::vector<storage::DocId>{spam_, lettered_, late_}));
  query.filters = {{"cid", query::FilterOp::IS_NOT_NULL, ""}, {"status", query::FilterOp::NE, "hidden"}};
  EXPECT_EQ(Matches(query), (std::vector<storage::DocId>{alpha_, digest_}));
}

TEST_F(SearchPipelineTextlessTest, StageCountsDescribeEachNarrowing) {
  auto query = MakeQuery(query::QueryType::COUNT);
  query.not_terms = {"spam"};
  query.filters = {{"score", query::FilterOp::LT, "3"}};
  auto output = Run(query);
  EXPECT_EQ(output.total_candidates, all_.size());
  EXPECT_EQ(output.after_intersection, all_.size());
  EXPECT_EQ(output.after_not, 4U);
  EXPECT_EQ(output.after_filters, 2U);
  EXPECT_EQ(output.total_matched, 2U);
}

TEST_F(SearchPipelineTextlessTest, AndTermsWithoutSearchTextTakeTheTextPath) {
  auto query = MakeQuery();
  query.and_terms = {"alpha"};
  query.not_terms = {"news"};
  auto output = Run(query);
  EXPECT_EQ(output.match_set, nullptr);
  EXPECT_EQ(output.results, (std::vector<storage::DocId>{digest_}));
  EXPECT_EQ(output.total_matched, 1U);
}

TEST_F(SearchPipelineTextlessTest, TextPathReportsItsResultCount) {
  auto query = MakeQuery();
  query.search_text = "report";
  auto output = Run(query);
  EXPECT_EQ(output.match_set, nullptr);
  EXPECT_EQ(output.total_matched, output.results.size());
  EXPECT_EQ(output.total_matched, 2U);
}

TEST_F(SearchPipelineTextlessTest, CanonicalKeyIsReportedDeterministicallyAndSeparatesFilters) {
  auto bare = Run(MakeQuery());
  auto again = Run(MakeQuery());
  auto filtered_query = MakeQuery();
  filtered_query.filters = {{"status", query::FilterOp::EQ, "active"}};
  auto filtered = Run(filtered_query);

  ASSERT_TRUE(bare.canonical_cache_key.has_value());
  ASSERT_TRUE(filtered.canonical_cache_key.has_value());
  EXPECT_EQ(bare.canonical_cache_key, again.canonical_cache_key);
  EXPECT_NE(bare.canonical_cache_key, filtered.canonical_cache_key);
  EXPECT_EQ(bare.cache_miss_reason, CacheMissReason::kDisabled);
  EXPECT_EQ(BuildCanonicalCacheQuery(MakeQuery(), MakeParams()).cache_key, bare.canonical_cache_key);
}

TEST_F(SearchPipelineTextlessTest, PrimaryKeyOrderPagesMatchTheGenericSorter) {
  for (const bool explicit_sort : {false, true}) {
    for (const auto order : {query::SortOrder::DESC, query::SortOrder::ASC}) {
      if (!explicit_sort && order == query::SortOrder::ASC) {
        continue;
      }
      for (const uint32_t offset : {0U, 1U, 4U, 7U}) {
        for (const uint32_t limit : {1U, 3U, 100U}) {
          SCOPED_TRACE(std::to_string(explicit_sort) + " " + std::to_string(static_cast<int>(order)) + " " +
                       std::to_string(offset) + "," + std::to_string(limit));
          auto query = MakeQuery();
          if (explicit_sort) {
            query.order_by = query::OrderByClause{"ID", order};
          }
          query.offset = offset;
          query.limit = limit;
          auto output = Run(query);
          ASSERT_NE(output.match_set, nullptr);
          const auto matches = ToVector(*output.match_set);
          EXPECT_EQ(Page(query, output), GenericPage(query, matches));
        }
      }
    }
  }
}

TEST_F(SearchPipelineTextlessTest, ColumnSortMaterializesTheMatchSet) {
  auto query = MakeQuery();
  query.filters = {{"score", query::FilterOp::IS_NOT_NULL, ""}};
  query.order_by = query::OrderByClause{"score", query::SortOrder::DESC};
  query.limit = 3;
  auto output = Run(query);
  ASSERT_NE(output.match_set, nullptr);
  const auto matches = ToVector(*output.match_set);
  EXPECT_EQ(Page(query, output), (std::vector<storage::DocId>{spam_, digest_, lettered_}));
  // The column sort reorders the materialized rows in place.
  EXPECT_TRUE(std::is_permutation(output.results.begin(), output.results.end(), matches.begin(), matches.end()));
}

TEST_F(SearchPipelineTextlessTest, TextResultsPageInPrimaryKeyOrderToo) {
  auto query = MakeQuery();
  query.search_text = "spam";
  query.limit = 1;
  auto output = Run(query);
  const auto matches = output.results;
  ASSERT_EQ(matches.size(), 2U);
  EXPECT_EQ(Page(query, output), GenericPage(query, matches));
  EXPECT_NE(output.pk_order_exceptions, nullptr);
}

TEST_F(SearchPipelineTextlessTest, EmptyMatchSetPagesToNothing) {
  auto query = MakeQuery();
  query.filters = {{"status", query::FilterOp::EQ, "absent"}};
  auto output = Run(query);
  EXPECT_EQ(output.total_matched, 0U);
  EXPECT_TRUE(Page(query, output).empty());
  query.order_by = query::OrderByClause{"score", query::SortOrder::ASC};
  auto by_score = Run(query);
  EXPECT_TRUE(Page(query, by_score).empty());
}

// A row deleted after the first live snapshot has no filter values left, so it
// would satisfy IS NULL; the later live intersection must drop it.
TEST_F(SearchPipelineTextlessTest, ConcurrentDeletesNeverSurfaceAsNullMatches) {
  constexpr int kRows = 2000;
  std::vector<storage::DocId> doomed;
  doomed.reserve(kRows);
  for (int row = 0; row < kRows; ++row) {
    doomed.push_back(Add(std::to_string(1000 + row), "filler row", {{"cid", std::string("set")}}));
  }

  std::atomic<bool> done{false};
  std::thread deleter([&]() {
    for (const auto doc_id : doomed) {
      doc_store_->RemoveDocument(doc_id);
    }
    done.store(true);
  });

  auto query = MakeQuery(query::QueryType::COUNT);
  query.filters = {{"cid", query::FilterOp::IS_NULL, ""}};
  const std::vector<storage::DocId> expected = {spam_, lettered_, late_};
  int runs = 0;
  while (!done.load() || runs == 0) {
    EXPECT_EQ(Matches(query), expected);
    ++runs;
  }
  deleter.join();
  EXPECT_EQ(Matches(query), expected);
}

// ---------------------------------------------------------------------------
// FACET shares the path
// ---------------------------------------------------------------------------

class SearchPipelineTextlessFacetTest : public SearchPipelineTextlessTest {
 protected:
  FacetPipelineOutput Facet(const query::Query& query) {
    FacetPipelineParams params;
    params.search = MakeParams();
    auto output = ExecuteFacetPipeline(query, params);
    EXPECT_TRUE(output.has_value()) << (output ? std::string{} : output.error().message());
    return output ? std::move(*output) : FacetPipelineOutput{};
  }

  /// FACET as computed before it shared the text-less path.
  std::pair<size_t, std::vector<std::pair<std::string, uint64_t>>> VectorFacet(const query::Query& query) {
    auto rows = doc_store_->GetAllDocIds();
    rows = ApplyNotFilter(rows, query.not_terms, index_.get(), doc_store_.get(), kNgramSize, 0, false);
    rows = ApplyFiltersWithBitmap(rows, query.filters, doc_store_.get());
    if (rows.empty()) {
      return {0, {}};
    }
    auto bitmap = mygram::utils::MakeRoaringFromVector(rows);
    return {rows.size(), doc_store_->GetFilterIndex()->GetColumnValueCountsFiltered(query.facet_column, bitmap.get())};
  }

  static query::Query FacetQuery() {
    auto query = MakeQuery(query::QueryType::FACET);
    query.facet_column = "status";
    return query;
  }
};

TEST_F(SearchPipelineTextlessFacetTest, NotTermsAndFiltersGiveTheSameFacetAsBefore) {
  std::vector<query::Query> queries;
  auto with_not = FacetQuery();
  with_not.not_terms = {"spam"};
  queries.push_back(with_not);
  auto with_filter = FacetQuery();
  with_filter.filters = {{"score", query::FilterOp::GTE, "2"}};
  queries.push_back(with_filter);
  auto with_both = FacetQuery();
  with_both.not_terms = {"report"};
  with_both.filters = {{"cid", query::FilterOp::IS_NULL, ""}};
  queries.push_back(with_both);
  auto matching_nothing = FacetQuery();
  matching_nothing.filters = {{"status", query::FilterOp::EQ, "absent"}};
  queries.push_back(matching_nothing);

  for (size_t i = 0; i < queries.size(); ++i) {
    SCOPED_TRACE(i);
    const auto expected = VectorFacet(queries[i]);
    const auto facet = Facet(queries[i]);
    EXPECT_EQ(facet.matched_documents, expected.first);
    EXPECT_EQ(facet.value_counts, expected.second);
    EXPECT_EQ(facet.total_values, expected.second.size());
  }
}

TEST_F(SearchPipelineTextlessFacetTest, NoClausesStillCountsTheWholeColumn) {
  const auto facet = Facet(FacetQuery());
  EXPECT_EQ(facet.matched_documents, all_.size());
  EXPECT_EQ(facet.value_counts, doc_store_->GetFilterIndex()->GetColumnValueCounts("status"));
}

}  // namespace
}  // namespace mygramdb::server::search_pipeline
