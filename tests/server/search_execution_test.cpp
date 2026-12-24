/**
 * @file search_execution_test.cpp
 * @brief Tests of the execution steps: fuzzy search, early exit and text verification
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

// --- PostFilterByText ---

TEST_F(SearchPipelineFilterTest, PostFilterByTextMatchesSubstring) {
  std::vector<std::string> terms = {"cats"};

  auto result = PostFilterByText(doc_ids_, terms, doc_store_.get());
  // Doc 0: "alice likes cats" = yes
  // Doc 1: "bob likes dogs" = no
  // Doc 2: "charlie likes cats and dogs" = yes
  // Doc 3: "empty filters document" = no
  ASSERT_EQ(result.size(), 2);
  EXPECT_EQ(result[0], doc_ids_[0]);
  EXPECT_EQ(result[1], doc_ids_[2]);
}

TEST_F(SearchPipelineFilterTest, PostFilterByTextMultipleTerms) {
  std::vector<std::string> terms = {"cats", "dogs"};

  auto result = PostFilterByText(doc_ids_, terms, doc_store_.get());
  // Only Doc 2: "charlie likes cats and dogs" contains both
  ASSERT_EQ(result.size(), 1);
  EXPECT_EQ(result[0], doc_ids_[2]);
}

TEST_F(SearchPipelineFilterTest, PostFilterByTextEmptyCandidates) {
  std::vector<std::string> terms = {"cats"};

  auto result = PostFilterByText({}, terms, doc_store_.get());
  EXPECT_TRUE(result.empty());
}

// =============================================================================
// ExecuteWithFuzzy: empty n-gram detection (m-17)
// =============================================================================
// When a search term produces no n-grams (e.g., single character with bigram
// indexing), ExecuteWithFuzzy must set empty_term_detected = true and return
// empty results, rather than proceeding with an empty n-gram list that would
// match all documents or crash.
// =============================================================================

class SearchPipelineFuzzyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    index_ = std::make_unique<index::Index>();
    doc_store_ = std::make_unique<storage::DocumentStore>();

    // Add documents with text long enough to produce n-grams
    auto d0 = doc_store_->AddDocument("pk0", {}, "hello world");
    ASSERT_TRUE(d0.has_value());
    index_->AddDocument(d0.value(), "hello world");

    auto d1 = doc_store_->AddDocument("pk1", {}, "fuzzy search test");
    ASSERT_TRUE(d1.has_value());
    index_->AddDocument(d1.value(), "fuzzy search test");
  }

  std::unique_ptr<index::Index> index_;
  std::unique_ptr<storage::DocumentStore> doc_store_;
};

TEST_F(SearchPipelineFuzzyTest, EmptyNgramsSetEmptyTermDetected) {
  // A term with empty n-grams should trigger empty_term_detected
  std::vector<SearchTermInfo> term_infos;
  term_infos.push_back({/* ngrams= */ {}, /* estimated_size= */ 0});

  query::Query query;
  std::vector<std::string> all_terms = {"x"};

  auto result = ExecuteWithFuzzy(query, term_infos, all_terms, /* max_distance= */ 1, index_.get(), doc_store_.get(),
                                 /* full_config= */ nullptr,
                                 /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                 /* cross_boundary= */ true);

  EXPECT_TRUE(result.empty_term_detected);
  EXPECT_TRUE(result.results.empty());
}

TEST_F(SearchPipelineFuzzyTest, EmptyNgramsAmongMultipleTermsSetsEmptyTermDetected) {
  // If one of multiple terms has empty n-grams, the whole query should
  // report empty_term_detected
  std::vector<SearchTermInfo> term_infos;
  term_infos.push_back({{"he", "el", "ll", "lo"}, 2});                // valid term
  term_infos.push_back({/* ngrams= */ {}, /* estimated_size= */ 0});  // empty

  query::Query query;
  std::vector<std::string> all_terms = {"hello", "x"};

  auto result = ExecuteWithFuzzy(query, term_infos, all_terms, /* max_distance= */ 1, index_.get(), doc_store_.get(),
                                 /* full_config= */ nullptr,
                                 /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                 /* cross_boundary= */ true);

  EXPECT_TRUE(result.empty_term_detected);
  EXPECT_TRUE(result.results.empty());
}

/**
 * @brief A term too short for n-gram generation must fall back to the same
 * substring search the non-fuzzy path uses, not be treated as unmatchable.
 *
 * Unlike the previous two tests, this term_info's normalized_term is
 * non-empty: it represents a real, searchable short term (e.g. "x"), not a
 * genuinely empty one. ExecuteWithFuzzy must find it via SearchTermDocuments'
 * substring fallback so FUZZY's result set stays a superset of what the
 * non-fuzzy path would find for the same query.
 */
TEST_F(SearchPipelineFuzzyTest, ShortTermFallsBackToSubstringSearchInsteadOfEmptyTermDetected) {
  auto short_doc = doc_store_->AddDocument("pk_short", {}, "marker x here");
  ASSERT_TRUE(short_doc.has_value());
  index_->AddDocument(*short_doc, "marker x here");

  std::vector<SearchTermInfo> term_infos;
  term_infos.push_back({/* ngrams= */ {}, /* estimated_size= */ 0, /* term_doc_freq= */ 0,
                        /* normalized_term= */ "x"});

  query::Query query;
  std::vector<std::string> all_terms = {"x"};

  auto result = ExecuteWithFuzzy(query, term_infos, all_terms, /* max_distance= */ 1, index_.get(), doc_store_.get(),
                                 /* full_config= */ nullptr,
                                 /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                 /* cross_boundary= */ true);

  EXPECT_FALSE(result.empty_term_detected);
  EXPECT_EQ(result.results, (std::vector<storage::DocId>{*short_doc}));
}

TEST_F(SearchPipelineFuzzyTest, EmptyTermInfosSetEmptyTermDetected) {
  // No terms at all should also trigger empty_term_detected
  std::vector<SearchTermInfo> term_infos;
  query::Query query;
  std::vector<std::string> all_terms;

  auto result = ExecuteWithFuzzy(query, term_infos, all_terms, /* max_distance= */ 1, index_.get(), doc_store_.get(),
                                 /* full_config= */ nullptr,
                                 /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                 /* cross_boundary= */ true);

  EXPECT_TRUE(result.empty_term_detected);
  EXPECT_TRUE(result.results.empty());
}

// =============================================================================
// Execute: max() sentinel triggers empty_term_detected
// =============================================================================
// When GenerateTermInfos produces a term with no n-grams (e.g., empty search
// term after normalization), min_size stays at std::numeric_limits<size_t>::max().
// Execute() must detect this sentinel and set empty_term_detected = true,
// because the intersection result is guaranteed to be empty.
// =============================================================================

TEST_F(SearchPipelineFuzzyTest, ExecuteMaxSentinelTriggersEmptyTermDetected) {
  // Simulate a term_info where no n-grams were generated (min_size stays at max())
  std::vector<SearchTermInfo> term_infos;
  term_infos.push_back({/* ngrams= */ {}, std::numeric_limits<size_t>::max()});

  query::Query query;
  std::vector<std::string> all_terms = {"x"};

  auto result = Execute(query, term_infos, all_terms, index_.get(), doc_store_.get(),
                        /* full_config= */ nullptr,
                        /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                        /* cross_boundary= */ true, /* filter_threshold= */ 100);

  EXPECT_TRUE(result.empty_term_detected);
  EXPECT_TRUE(result.results.empty());
}

TEST_F(SearchPipelineFuzzyTest, ExecuteMaxSentinelAmongValidTermsTriggersEmptyTermDetected) {
  // If one of multiple terms has max() sentinel, the entire query should
  // report empty_term_detected (AND semantics: empty intersection)
  std::vector<SearchTermInfo> term_infos;
  term_infos.push_back({{"he", "el", "ll", "lo"}, 2});                           // valid term
  term_infos.push_back({/* ngrams= */ {}, std::numeric_limits<size_t>::max()});  // max sentinel

  query::Query query;
  std::vector<std::string> all_terms = {"hello", "x"};

  auto result = Execute(query, term_infos, all_terms, index_.get(), doc_store_.get(),
                        /* full_config= */ nullptr,
                        /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                        /* cross_boundary= */ true, /* filter_threshold= */ 100);

  EXPECT_TRUE(result.empty_term_detected);
  EXPECT_TRUE(result.results.empty());
}

TEST_F(SearchPipelineFuzzyTest, ExecuteZeroEstimatedSizeTriggersEmptyTermDetected) {
  // estimated_size == 0 means no posting list found for an n-gram
  std::vector<SearchTermInfo> term_infos;
  term_infos.push_back({{"zz"}, 0});

  query::Query query;
  std::vector<std::string> all_terms = {"zz"};

  auto result = Execute(query, term_infos, all_terms, index_.get(), doc_store_.get(),
                        /* full_config= */ nullptr,
                        /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                        /* cross_boundary= */ true, /* filter_threshold= */ 100);

  EXPECT_TRUE(result.empty_term_detected);
  EXPECT_TRUE(result.results.empty());
}

// =============================================================================
// Execute: NOT filter and column filters are applied within pipeline (m-16)
// =============================================================================
// This validates that Execute() applies NOT terms and column filters internally,
// so callers (like FacetHandler) must NOT re-apply them when using Execute().
// Re-applying them after Execute() would double-filter and remove too many
// documents.
// =============================================================================

TEST_F(SearchPipelineFuzzyTest, ExecuteAppliesNotFilterInternally) {
  // Add a document that will be excluded by NOT
  auto d2 = doc_store_->AddDocument("pk2", {{"status", storage::FilterValue{int64_t{1}}}}, "excluded hello world");
  ASSERT_TRUE(d2.has_value());
  index_->AddDocument(d2.value(), "excluded hello world");

  // Search for "hello" NOT "excluded"
  auto term_infos = GenerateTermInfos({"hello"}, index_.get(), 2, 1, true);
  std::sort(term_infos.begin(), term_infos.end(),
            [](const SearchTermInfo& a, const SearchTermInfo& b) { return a.estimated_size < b.estimated_size; });

  query::Query query;
  query.not_terms = {"excluded"};
  std::vector<std::string> all_terms = {"hello"};

  auto result = Execute(query, term_infos, all_terms, index_.get(), doc_store_.get(), /* full_config= */ nullptr,
                        /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                        /* cross_boundary= */ true, /* filter_threshold= */ 100);

  // "hello world" (doc 0) should remain; "excluded hello world" (doc 2) removed
  EXPECT_FALSE(result.empty_term_detected);
  ASSERT_EQ(result.results.size(), 1);

  // Verify the NOT filter was applied inside Execute -- applying it again
  // should not change the results (no double-filtering)
  auto double_filtered = ApplyNotFilter(result.results, query.not_terms, index_.get(), doc_store_.get(), 2, 1, true);
  EXPECT_EQ(double_filtered.size(), result.results.size())
      << "NOT filter was not applied inside Execute(); applying it again "
         "changed the result set (double filtering)";
}

TEST_F(SearchPipelineFuzzyTest, ExecuteAppliesColumnFiltersInternally) {
  // Add documents with filter values
  auto d2 = doc_store_->AddDocument("pk2", {{"status", storage::FilterValue{int64_t{1}}}}, "status one hello");
  ASSERT_TRUE(d2.has_value());
  index_->AddDocument(d2.value(), "status one hello");

  auto d3 = doc_store_->AddDocument("pk3", {{"status", storage::FilterValue{int64_t{2}}}}, "status two hello");
  ASSERT_TRUE(d3.has_value());
  index_->AddDocument(d3.value(), "status two hello");

  // Search for "hello" with FILTER status=1
  auto term_infos = GenerateTermInfos({"hello"}, index_.get(), 2, 1, true);
  std::sort(term_infos.begin(), term_infos.end(),
            [](const SearchTermInfo& a, const SearchTermInfo& b) { return a.estimated_size < b.estimated_size; });

  query::Query query;
  query.filters = {{"status", query::FilterOp::EQ, "1"}};
  std::vector<std::string> all_terms = {"hello"};

  auto result = Execute(query, term_infos, all_terms, index_.get(), doc_store_.get(), /* full_config= */ nullptr,
                        /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                        /* cross_boundary= */ true, /* filter_threshold= */ 100);

  EXPECT_FALSE(result.empty_term_detected);

  // Verify that applying filters again produces the same result (no double-filter)
  auto double_filtered = ApplyFilters(result.results, query.filters, doc_store_.get());
  EXPECT_EQ(double_filtered.size(), result.results.size())
      << "Column filters were not applied inside Execute(); applying them again "
         "changed the result set (double filtering)";
}

TEST_F(FullPipelineTest, FuzzySearchPath) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learnig";  // Intentional typo (distance=1 from "learning")
  query.fuzzy_max_distance = 1;
  query.limit = 100;

  config::Config config;
  config.memory.verify_text = "all";

  auto params = MakeParams();
  params.full_config = &config;
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  // Fuzzy search should find docs containing "learning" (edit distance 1 from "learnig")
  EXPECT_GE(output->results.size(), 1);
}

/**
 * @brief The candidate threshold allows for the n-grams an ASCII edit destroys
 *
 * "hallo" is one edit from "hello" and shares two of its four bigrams. With
 * kanji_ngram_size below ngram_size the threshold must still follow the ASCII
 * n-gram length, on the flat and the boolean path.
 */
TEST(SearchPipelineFuzzyThresholdTest, AsciiSubstitutionIsFoundWhenKanjiNgramsAreShorter) {
  index::Index index(/*ngram_size=*/2, /*kanji_ngram_size=*/1);
  storage::DocumentStore doc_store;
  const auto fuzzy_match = doc_store.AddDocument("1", {}, "hallo");
  const auto unrelated = doc_store.AddDocument("2", {}, "wrong");
  ASSERT_TRUE(fuzzy_match.has_value());
  ASSERT_TRUE(unrelated.has_value());
  index.AddDocument(*fuzzy_match, "hallo");
  index.AddDocument(*unrelated, "wrong");

  config::Config config;
  config.memory.verify_text = "all";
  FullPipelineParams params;
  params.current_index = &index;
  params.current_doc_store = &doc_store;
  params.full_config = &config;
  params.ngram_size = 2;
  params.kanji_ngram_size = 1;
  params.cross_boundary_ngrams = true;

  for (const char* search_text : {"hello", "hello OR hello"}) {
    SCOPED_TRACE(search_text);
    query::Query query;
    query.type = query::QueryType::SEARCH;
    query.table = "test";
    query.search_text = search_text;
    query.fuzzy_max_distance = 1;
    query.limit = 100;
    const auto output = ExecuteFullPipeline(query, params);
    ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
    EXPECT_EQ(output->results, (std::vector<storage::DocId>{*fuzzy_match}));
  }
}

TEST_F(FullPipelineTest, FuzzyCjkSearchVerifiesContinuousTextByCodepointWindow) {
  auto cjk_doc = doc_store_->AddDocument("pk_cjk", {}, "私は東京都に住む");
  ASSERT_TRUE(cjk_doc.has_value());
  index_->AddDocument(*cjk_doc, "私は東京都に住む");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "東京市";
  query.fuzzy_max_distance = 1;
  query.limit = 100;

  config::Config config;
  config.memory.verify_text = "all";

  auto params = MakeParams();
  params.kanji_ngram_size = 1;
  params.full_config = &config;
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*cjk_doc}));
}

/**
 * @brief The hybrid-fragment guard must accept a candidate that only
 * fuzzy-matches, not just an exact substring match.
 *
 * "東京x" mixes CJK (kanji_ngram_size=1) and ASCII (ngram_size=2): the
 * trailing single ASCII char never fits a 2-gram, so
 * EnforceExactTextForHybridFragments engages. The stored document has
 * "東京y" (one substitution from the query, edit distance 1) rather than an
 * exact "東京x" match. An exact-only matcher would reject it even though
 * FUZZY's own n-gram/threshold matching accepted it as a candidate.
 */
TEST_F(FullPipelineTest, FuzzyHybridFragmentGuardAcceptsFuzzyMatchNotJustExactSubstring) {
  auto cjk_doc = doc_store_->AddDocument("pk_cjk_fuzzy", {}, "私は東京yに住む");
  ASSERT_TRUE(cjk_doc.has_value());
  index_->AddDocument(*cjk_doc, "私は東京yに住む");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "東京x";
  query.fuzzy_max_distance = 1;
  query.limit = 100;

  config::Config config;
  config.memory.verify_text = "all";

  auto params = MakeParams();
  params.kanji_ngram_size = 1;
  params.full_config = &config;
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*cjk_doc}));
}

}  // namespace mygramdb::server::search_pipeline
