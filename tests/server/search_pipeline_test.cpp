/**
 * @file search_pipeline_test.cpp
 * @brief Tests of the full pipeline: terms, exclusions, errors and the parameters built for it
 */

#include "server/search_pipeline.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/bm25_scorer.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "search_pipeline_fixture.h"
#include "server/server_types.h"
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

TEST(SearchPipelineBM25Test, GenerateTermInfosSkipsDocumentFrequencyByDefault) {
  index::Index index(/* ngram_size= */ 2, /* kanji_ngram_size= */ 1);
  index.AddDocument(1, "abc");
  index.AddDocument(2, "abq");
  index.AddDocument(3, "xbc");

  auto term_infos = GenerateTermInfos({"abc"}, &index, /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                      /* cross_boundary_ngrams= */ true);

  ASSERT_EQ(term_infos.size(), 1);
  EXPECT_EQ(term_infos[0].ngrams, (std::vector<std::string>{"ab", "bc"}));
  EXPECT_EQ(term_infos[0].estimated_size, 2u);
  EXPECT_EQ(term_infos[0].term_doc_freq, 0u);
  EXPECT_FALSE(term_infos[0].term_doc_freq_computed);
  EXPECT_EQ(term_infos[0].normalized_term, "abc");
}

TEST(SearchPipelineBM25Test, GenerateTermInfosUsesVerifiedTermDocumentFrequencyWhenRequested) {
  index::Index index(/* ngram_size= */ 2, /* kanji_ngram_size= */ 1);
  storage::DocumentStore doc_store;
  auto exact = doc_store.AddDocument("1", {}, "abc");
  auto false_positive = doc_store.AddDocument("2", {}, "abxxbc");
  ASSERT_TRUE(exact.has_value());
  ASSERT_TRUE(false_positive.has_value());
  index.AddDocument(*exact, "abc");
  index.AddDocument(*false_positive, "abxxbc");

  auto term_infos = GenerateTermInfos({"abc"}, &index, /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                      /* cross_boundary_ngrams= */ true,
                                      /*compute_term_doc_freq=*/true, &doc_store);

  ASSERT_EQ(term_infos.size(), 1);
  EXPECT_EQ(term_infos[0].ngrams, (std::vector<std::string>{"ab", "bc"}));
  EXPECT_EQ(term_infos[0].estimated_size, 2u);
  EXPECT_EQ(term_infos[0].term_doc_freq, 1u);
  EXPECT_TRUE(term_infos[0].term_doc_freq_computed);
  EXPECT_EQ(term_infos[0].normalized_term, "abc");
}

TEST(SearchPipelineBM25Test, TermDocumentFrequencyStaysPairedWithNormalizedTermAfterSorting) {
  index::Index index(/* ngram_size= */ 2, /* kanji_ngram_size= */ 1);
  storage::DocumentStore doc_store;
  auto first = doc_store.AddDocument("1", {}, "rare common");
  auto second = doc_store.AddDocument("2", {}, "common only");
  auto third = doc_store.AddDocument("3", {}, "common extra");
  ASSERT_TRUE(first.has_value());
  ASSERT_TRUE(second.has_value());
  ASSERT_TRUE(third.has_value());
  index.AddDocument(*first, "rare common");
  index.AddDocument(*second, "common only");
  index.AddDocument(*third, "common extra");

  auto term_infos = GenerateTermInfos({"common", "rare"}, &index, /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                      /* cross_boundary_ngrams= */ true,
                                      /*compute_term_doc_freq=*/true, &doc_store);
  std::sort(term_infos.begin(), term_infos.end(), [](const SearchTermInfo& lhs, const SearchTermInfo& rhs) {
    return lhs.estimated_size < rhs.estimated_size;
  });

  ASSERT_EQ(term_infos.size(), 2);
  ASSERT_EQ(term_infos[0].normalized_term, "rare");
  EXPECT_EQ(term_infos[0].term_doc_freq, 1u);
  EXPECT_TRUE(term_infos[0].term_doc_freq_computed);
  ASSERT_EQ(term_infos[1].normalized_term, "common");
  EXPECT_EQ(term_infos[1].term_doc_freq, 3u);
  EXPECT_TRUE(term_infos[1].term_doc_freq_computed);
}

TEST(SearchPipelineBM25Test, CjkDocumentFrequencyExcludesUnorderedUnigramCandidates) {
  index::Index index(/* ngram_size= */ 2, /* kanji_ngram_size= */ 1);
  storage::DocumentStore doc_store;
  auto exact = doc_store.AddDocument("1", {}, "東京");
  auto false_positive = doc_store.AddDocument("2", {}, "東西京");
  ASSERT_TRUE(exact.has_value());
  ASSERT_TRUE(false_positive.has_value());
  index.AddDocument(*exact, "東京");
  index.AddDocument(*false_positive, "東西京");

  auto term_infos = GenerateTermInfos({"東京"}, &index, /* ngram_size= */ 2, /* kanji_ngram_size= */ 1,
                                      /* cross_boundary_ngrams= */ true,
                                      /*compute_term_doc_freq=*/true, &doc_store);

  ASSERT_EQ(term_infos.size(), 1);
  EXPECT_EQ(term_infos[0].term_doc_freq, 1U);
  EXPECT_TRUE(term_infos[0].term_doc_freq_computed);
}

/**
 * @brief A term shorter than the n-gram size is scored with its real frequency
 *
 * Such a term is answered by a substring scan. A frequency of zero would give
 * it the highest IDF in the corpus, however common it is.
 */
TEST(SearchPipelineBM25Test, TermShorterThanNgramSizeCountsTheDocumentsItMatches) {
  index::Index index(/* ngram_size= */ 2);
  storage::DocumentStore doc_store;
  for (const auto& [primary_key, text] :
       std::vector<std::pair<std::string, std::string>>{{"1", "x common"}, {"2", "x other"}, {"3", "plain"}}) {
    const auto doc_id = doc_store.AddDocument(primary_key, {}, text);
    ASSERT_TRUE(doc_id.has_value());
    index.AddDocument(*doc_id, text);
  }

  const auto term_infos = GenerateTermInfos({"x"}, &index, /* ngram_size= */ 2, /* kanji_ngram_size= */ 0,
                                            /* cross_boundary_ngrams= */ true,
                                            /*compute_term_doc_freq=*/true, &doc_store);

  ASSERT_EQ(term_infos.size(), 1U);
  ASSERT_TRUE(term_infos[0].ngrams.empty());
  EXPECT_EQ(term_infos[0].term_doc_freq, 2U);
  EXPECT_TRUE(term_infos[0].term_doc_freq_computed);
  ASSERT_NE(term_infos[0].scanned_docs, nullptr) << "the search would scan the texts a second time";
  EXPECT_EQ(term_infos[0].scanned_docs->size(), 2U);
}

TEST(SearchPipelineBM25Test, SynonymExpansionDoesNotComputeUnusedVariantDocumentFrequency) {
  index::Index index(/* ngram_size= */ 2, /* kanji_ngram_size= */ 1);
  index.AddDocument(1, "car handbook");
  index.AddDocument(2, "automobile handbook");
  auto synonyms = MakeSynonymDictionary({{"car", "automobile"}});
  ASSERT_NE(synonyms, nullptr);

  auto groups = ExpandTermsWithSynonyms({"car"}, synonyms.get(), &index, /* ngram_size= */ 2,
                                        /* kanji_ngram_size= */ 1, /* cross_boundary_ngrams= */ true);

  ASSERT_EQ(groups.size(), 1U);
  ASSERT_EQ(groups[0].variants.size(), 2U);
  for (const auto& variant : groups[0].variants) {
    EXPECT_GT(variant.estimated_size, 0U);
    EXPECT_EQ(variant.term_doc_freq, 0U);
    EXPECT_FALSE(variant.term_doc_freq_computed);
  }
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

// =============================================================================
// ExecuteFullPipeline tests - unified pipeline used by both TCP and HTTP
// =============================================================================

TEST_F(FullPipelineTest, BasicSearch) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  EXPECT_TRUE((output.has_value() ? std::string{} : output.error().message()).empty());
  EXPECT_FALSE(output->cache_hit);
  // "learning" appears in doc1 and doc2
  EXPECT_EQ(output->results.size(), 2);
  EXPECT_EQ(output->all_search_terms.size(), 1);
  EXPECT_EQ(output->all_search_terms[0], "learning");
}

TEST_F(FullPipelineTest, ReportsRealFunnelCountsIncludingZeroStages) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.and_terms = {"machine"};
  query.not_terms = {"basics"};
  query.filters.push_back({"status", query::FilterOp::EQ, "1"});

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_TRUE(output.has_value()) << (output ? "" : output.error().message());
  // Terms are size-ordered, so the selective "machine" posting list is the
  // first candidate set even though it appears in and_terms.
  EXPECT_EQ(output->total_candidates, 1U);
  EXPECT_EQ(output->after_intersection, 1U);
  EXPECT_EQ(output->after_not, 0U);
  EXPECT_EQ(output->after_filters, 0U);
  EXPECT_TRUE(output->results.empty());
}

TEST_F(FullPipelineTest, SharedFacetPipelineRechecksLoadingAfterSnapshot) {
  query::Query query;
  query.type = query::QueryType::FACET;
  query.table = "test";
  query.facet_column = "status";

  FacetPipelineParams params;
  params.search = MakeParams();
  params.load_in_progress = []() { return true; };
  auto output = ExecuteFacetPipeline(query, params);

  ASSERT_FALSE(output.has_value());
  EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kServerLoading);
}

TEST_F(FullPipelineTest, SingleTermNgramAndReproducibilityIsExplicitPerExecutionPath) {
  auto cjk_only = doc_store_->AddDocument("pk4", {}, "京都");
  auto mixed_match = doc_store_->AddDocument("pk5", {}, "京タワー");
  ASSERT_TRUE(cjk_only.has_value());
  ASSERT_TRUE(mixed_match.has_value());
  index_->AddDocument(*cjk_only, "京都");
  index_->AddDocument(*mixed_match, "京タワー");

  struct TestCase {
    const char* name;
    query::Query query;
    int kanji_ngram_size;
    bool cross_boundary_ngrams;
    bool expected;
  };

  query::Query plain;
  plain.type = query::QueryType::SEARCH;
  plain.table = "test";
  plain.search_text = "learning";
  plain.limit = 1;

  query::Query fuzzy = plain;
  fuzzy.search_text = "learnig";
  fuzzy.fuzzy_max_distance = 1;

  query::Query boolean_not = plain;
  boolean_not.search_text = "learning AND (NOT deep)";

  query::Query hybrid = plain;
  hybrid.search_text = "京タ";

  const std::vector<TestCase> cases = {
      {"plain", plain, 0, false, true},
      {"fuzzy", fuzzy, 0, false, false},
      {"boolean_not", boolean_not, 0, false, false},
      {"hybrid_fragment", hybrid, 1, false, false},
  };

  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.name);
    auto params = MakeParams();
    params.kanji_ngram_size = test_case.kanji_ngram_size;
    params.cross_boundary_ngrams = test_case.cross_boundary_ngrams;

    auto output = ExecuteFullPipeline(test_case.query, params);

    ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
    EXPECT_EQ(output->semantics_reproducible_by_single_term_ngram_and, test_case.expected);
  }
}

TEST_F(FullPipelineTest, InvalidUtf8SearchTextReturnsQueryError) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = std::string("bad\xC3\x28", 5);
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_FALSE(output.has_value());
  EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kQueryInvalidToken);
  EXPECT_NE(output.error().message().find("Invalid UTF-8"), std::string::npos);
}

TEST_F(FullPipelineTest, InvalidUtf8AndTermReturnsQueryError) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.and_terms = {std::string("bad\xC3\x28", 5)};
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_FALSE(output.has_value());
  EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kQueryInvalidToken);
  EXPECT_NE(output.error().message().find("Invalid UTF-8"), std::string::npos);
}

TEST_F(FullPipelineTest, InvalidBooleanExpressionPreservesTypedParseError) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning AND (";

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_FALSE(output.has_value());
  EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kQueryExpressionParseError);
  EXPECT_NE(output.error().message().find("Invalid boolean search expression"), std::string::npos);
}

TEST_F(FullPipelineTest, SearchWithFilters) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;
  query.filters.push_back({"status", query::FilterOp::EQ, "1"});

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  // Both learning docs have status=1
  EXPECT_EQ(output->results.size(), 2);
}

TEST_F(FullPipelineTest, BooleanTopLevelOrReturnsUnion) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "basics OR cats";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[0], doc_ids_[2]}));
}

TEST_F(FullPipelineTest, BooleanTermsUseFuzzySemantics) {
  auto golang_doc = doc_store_->AddDocument("pk_golang", {}, "golang tutorial");
  auto python_doc = doc_store_->AddDocument("pk_python", {}, "python tutorial");
  ASSERT_TRUE(golang_doc.has_value());
  ASSERT_TRUE(python_doc.has_value());
  index_->AddDocument(*golang_doc, "golang tutorial");
  index_->AddDocument(*python_doc, "python tutorial");

  config::Config config;
  config.memory.verify_text = "all";
  auto params = MakeParams();
  params.full_config = &config;

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "goleng OR python";
  query.fuzzy_max_distance = 1;
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->path_taken, PipelinePath::FUZZY);
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*golang_doc, *python_doc}));
}

TEST_F(FullPipelineTest, BooleanTermsAndNotNodesUseSynonymSemantics) {
  auto automobile_doc = doc_store_->AddDocument("pk_auto", {}, "vehicle automobile");
  auto bicycle_doc = doc_store_->AddDocument("pk_bike", {}, "vehicle bicycle");
  auto cat_doc = doc_store_->AddDocument("pk_cat_syn", {}, "cat handbook");
  ASSERT_TRUE(automobile_doc.has_value());
  ASSERT_TRUE(bicycle_doc.has_value());
  ASSERT_TRUE(cat_doc.has_value());
  index_->AddDocument(*automobile_doc, "vehicle automobile");
  index_->AddDocument(*bicycle_doc, "vehicle bicycle");
  index_->AddDocument(*cat_doc, "cat handbook");

  auto synonyms = MakeSynonymDictionary({{"car", "automobile"}, {"cat", "feline"}});
  ASSERT_NE(synonyms, nullptr);
  config::Config config;
  config.memory.verify_text = "all";
  auto params = MakeParams();
  params.synonym_dict = synonyms.get();
  params.full_config = &config;

  query::Query positive;
  positive.type = query::QueryType::SEARCH;
  positive.table = "test";
  positive.search_text = "car OR feline";
  positive.limit = 100;
  auto positive_output = ExecuteFullPipeline(positive, params);
  ASSERT_TRUE(positive_output.has_value())
      << (positive_output.has_value() ? std::string{} : positive_output.error().message());
  EXPECT_EQ(positive_output->path_taken, PipelinePath::SYNONYM);
  EXPECT_EQ(positive_output->results, (std::vector<storage::DocId>{doc_ids_[2], *automobile_doc, *cat_doc}));

  query::Query boolean_not = positive;
  boolean_not.search_text = "vehicle AND NOT car";
  auto boolean_not_output = ExecuteFullPipeline(boolean_not, params);
  ASSERT_TRUE(boolean_not_output.has_value())
      << (boolean_not_output.has_value() ? std::string{} : boolean_not_output.error().message());
  EXPECT_EQ(boolean_not_output->results, (std::vector<storage::DocId>{*bicycle_doc}));
}

TEST_F(FullPipelineTest, ExplicitNotTermsExcludeEverySynonymVariant) {
  auto automobile_doc = doc_store_->AddDocument("pk_auto_not", {}, "vehicle automobile");
  auto bicycle_doc = doc_store_->AddDocument("pk_bike_not", {}, "vehicle bicycle");
  ASSERT_TRUE(automobile_doc.has_value());
  ASSERT_TRUE(bicycle_doc.has_value());
  index_->AddDocument(*automobile_doc, "vehicle automobile");
  index_->AddDocument(*bicycle_doc, "vehicle bicycle");

  auto synonyms = MakeSynonymDictionary({{"car", "automobile"}});
  ASSERT_NE(synonyms, nullptr);
  auto params = MakeParams();
  params.synonym_dict = synonyms.get();

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "vehicle";
  query.not_terms = {"car"};
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*bicycle_doc}));
}

TEST_F(FullPipelineTest, BooleanOperandsAcceptAsciiPunctuation) {
  auto email_doc = doc_store_->AddDocument("pk_email", {}, "contact foo@example.com");
  auto version_doc = doc_store_->AddDocument("pk_version", {}, "release v1.2");
  ASSERT_TRUE(email_doc.has_value());
  ASSERT_TRUE(version_doc.has_value());
  index_->AddDocument(*email_doc, "contact foo@example.com");
  index_->AddDocument(*version_doc, "release v1.2");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "foo@example.com OR v1.2";
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*email_doc, *version_doc}));
}

TEST_F(FullPipelineTest, ParserQuotedBooleanPhraseDoesNotBecomeOrExpression) {
  query::QueryParser parser;
  auto parsed = parser.Parse(R"(SEARCH test "basics OR cats" LIMIT 100)");
  ASSERT_TRUE(parsed) << parsed.error().message();

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(*parsed, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_TRUE(output->results.empty());
}

TEST_F(FullPipelineTest, ParserQuotedPhraseWithBooleanWordSearchesLiteralPhrase) {
  auto phrase_doc = doc_store_->AddDocument("pk_phrase", {}, "classic rock and roll history");
  ASSERT_TRUE(phrase_doc.has_value());
  index_->AddDocument(*phrase_doc, "classic rock and roll history");

  query::QueryParser parser;
  auto parsed = parser.Parse(R"(SEARCH test "rock and roll" LIMIT 100)");
  ASSERT_TRUE(parsed) << parsed.error().message();

  auto output = ExecuteFullPipeline(*parsed, MakeParams());

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*phrase_doc}));
}

TEST_F(FullPipelineTest, LeadingGroupIsBooleanSyntax) {
  const auto run = [&](const std::string& command) {
    query::QueryParser parser;
    auto parsed = parser.Parse(command);
    EXPECT_TRUE(parsed.has_value()) << command;
    auto output = ExecuteFullPipeline(*parsed, MakeParams());
    EXPECT_TRUE(output.has_value()) << command;
    return output ? output->results : std::vector<storage::DocId>{};
  };
  const auto literal = doc_store_->AddDocument("pk_literal", {}, "see (learning) here");
  ASSERT_TRUE(literal.has_value());
  index_->AddDocument(*literal, "see (learning) here");

  const auto plain = run("SEARCH test learning LIMIT 100");
  ASSERT_GT(plain.size(), 1U);
  EXPECT_EQ(run("SEARCH test (learning) LIMIT 100"), plain);
  EXPECT_EQ(run("SEARCH test \"(learning)\" LIMIT 100"), (std::vector<storage::DocId>{*literal}));

  EXPECT_EQ(run("SEARCH test (machine) AND learning LIMIT 100"), run("SEARCH test learning AND (machine) LIMIT 100"));
  EXPECT_EQ(run("SEARCH test (learning machine) LIMIT 100"), run("SEARCH test learning AND machine LIMIT 100"));
  EXPECT_FALSE(run("SEARCH test (learning machine) LIMIT 100").empty());
}

TEST_F(FullPipelineTest, ParenthesisInsideATermStaysLiteral) {
  const auto call = doc_store_->AddDocument("pk_call", {}, "int main() returns");
  ASSERT_TRUE(call.has_value());
  index_->AddDocument(*call, "int main() returns");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.limit = 100;
  for (const char* text : {"main()", "main() OR absentword"}) {
    query.search_text = text;
    auto output = ExecuteFullPipeline(query, MakeParams());
    ASSERT_TRUE(output.has_value()) << text << ": " << output.error().message();
    EXPECT_EQ(output->results, (std::vector<storage::DocId>{*call})) << text;
  }
}

TEST_F(FullPipelineTest, UnreadableBooleanExpressionIsAnErrorAndUnreadableTextIsLiteral) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.limit = 100;
  for (const char* text : {"alpha OR beta\x01", "\x01 alpha OR beta", "alpha OR beta's"}) {
    query.search_text = text;
    auto output = ExecuteFullPipeline(query, MakeParams());
    ASSERT_FALSE(output.has_value()) << text;
    EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kQueryExpressionParseError) << text;
  }
  for (const char* text : {"alpha\x01 beta", "it's fine"}) {
    query.search_text = text;
    EXPECT_TRUE(ExecuteFullPipeline(query, MakeParams()).has_value()) << text;
  }
}

TEST_F(FullPipelineTest, LowercaseBooleanWordsEnableBooleanMode) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "basics or cats";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[0], doc_ids_[2]}));
}

TEST_F(FullPipelineTest, DuplicateBooleanTermsPreserveScoringShapeAfterMetadataDeduplication) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning OR learning";
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[0], doc_ids_[1]}));
  ASSERT_EQ(output->all_search_terms, (std::vector<std::string>{"learning", "learning"}));
  ASSERT_EQ(output->term_infos.size(), 2U);
  EXPECT_EQ(output->term_infos[0].normalized_term, output->term_infos[1].normalized_term);
  EXPECT_EQ(output->term_infos[0].ngrams, output->term_infos[1].ngrams);
  EXPECT_EQ(output->term_infos[0].estimated_size, output->term_infos[1].estimated_size);
}

TEST_F(FullPipelineTest, BooleanParenthesizedOrAndLegacyAndClause) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "(basics OR cats)";
  query.and_terms = {"old"};
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[2]}));
}

TEST_F(FullPipelineTest, BooleanTopLevelOrWithPostfixNot) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "basics OR cats NOT old";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[0]}));
}

TEST_F(FullPipelineTest, BooleanNotTermExcludedFromScoringTerms) {
  auto plain_doc = doc_store_->AddDocument("pk_alpha_plain", {}, "alpha");
  auto not_text_doc = doc_store_->AddDocument("pk_alpha_not_text", {}, "alpha x x x x");
  ASSERT_TRUE(plain_doc.has_value());
  ASSERT_TRUE(not_text_doc.has_value());
  index_->AddDocument(*plain_doc, "alpha");
  index_->AddDocument(*not_text_doc, "alpha x x x x");
  doc_store_->SetNormalizedText(*plain_doc, "alpha");
  doc_store_->SetNormalizedText(*not_text_doc, "alpha x x x x");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha AND NOT x";
  query.limit = 100;
  query.order_by = query::OrderByClause{"_score", query::SortOrder::DESC};

  config::Config config;
  config.bm25.enable = true;
  auto params = MakeParams();
  params.full_config = &config;
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  ASSERT_EQ(output->results, (std::vector<storage::DocId>{*plain_doc}));
  ASSERT_EQ(output->all_search_terms.size(), 1);
  EXPECT_EQ(output->all_search_terms[0], "alpha");

  std::vector<std::string> normalized_terms;
  std::vector<uint64_t> term_dfs;
  for (const auto& term_info : output->term_infos) {
    EXPECT_TRUE(term_info.term_doc_freq_computed);
    normalized_terms.push_back(term_info.normalized_term);
    term_dfs.push_back(term_info.term_doc_freq);
  }

  const index::BM25Params bm25_params{1.2, 0.0};
  const auto scored = index::BM25Scorer::ScoreDocuments(output->results, normalized_terms, term_dfs, *doc_store_,
                                                        doc_store_->GetAllDocIds().size(), 1.0, bm25_params);
  ASSERT_TRUE(scored.has_value()) << scored.error().message();
  ASSERT_EQ(scored->size(), 1);
  EXPECT_GT((*scored)[0].score, 0.0);
}

TEST_F(FullPipelineTest, BooleanVerifyTextHonorsOrBranches) {
  auto false_positive = doc_store_->AddDocument("pk_false", {}, "abzzba");
  ASSERT_TRUE(false_positive.has_value());
  index_->AddDocument(*false_positive, "abzzba");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "abab OR cats";
  query.limit = 100;

  config::Config config;
  config.memory.verify_text = "all";
  auto params = MakeParams();
  params.full_config = &config;
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[2]}));
}

/**
 * @brief A term shorter than the n-gram size is not an early exit
 *
 * It can never gain n-grams, and its entry is registered for invalidation on
 * any text change, so its result is cacheable. Treating it as an early exit is
 * what made every repeat of a short-term query rescan the whole corpus.
 */
TEST_F(FullPipelineTest, BooleanShortTermResultIsNotTreatedAsEarlyExit) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning AND x";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_TRUE(output->results.empty());
  EXPECT_FALSE(output->empty_term_detected);
}

TEST_F(FullPipelineTest, ShortTermWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "x";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_FALSE(output.has_value());
  EXPECT_NE((output.has_value() ? std::string{} : output.error().message()).find("too short for n-gram search"),
            std::string::npos);
}

TEST_F(FullPipelineTest, BooleanShortNotWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning AND NOT x";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_FALSE(output.has_value());
  EXPECT_NE((output.has_value() ? std::string{} : output.error().message()).find("too short for n-gram search"),
            std::string::npos);
}

TEST_F(FullPipelineTest, LegacyShortNotTermWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.not_terms = {"x"};
  query.limit = 100;

  ExpectShortTermError(ExecuteFullPipeline(query, MakeParams()));
}

TEST_F(FullPipelineTest, FuzzyShortNotTermWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.not_terms = {"x"};
  query.fuzzy_max_distance = 1;
  query.limit = 100;

  ExpectShortTermError(ExecuteFullPipeline(query, MakeParams()));
}

TEST_F(FullPipelineTest, SynonymShortNotTermWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);
  auto synonyms = MakeSynonymDictionary({{"car", "automobile"}});
  ASSERT_NE(synonyms, nullptr);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.not_terms = {"x"};
  query.limit = 100;

  auto params = MakeParams();
  params.synonym_dict = synonyms.get();
  ExpectShortTermError(ExecuteFullPipeline(query, params));
}

TEST_F(FullPipelineTest, BooleanLegacyShortNotTermWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning OR cats";
  query.not_terms = {"x"};
  query.limit = 100;

  ExpectShortTermError(ExecuteFullPipeline(query, MakeParams()));
}

TEST_F(FullPipelineTest, FacetWithOnlyShortNotTermWithoutStoredTextReturnsExplicitError) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::FACET;
  query.table = "test";
  query.facet_column = "status";
  query.not_terms = {"x"};

  FacetPipelineParams params;
  params.search = MakeParams();
  auto output = ExecuteFacetPipeline(query, params);

  ASSERT_FALSE(output.has_value());
  EXPECT_EQ(output.error().code(), mygram::utils::ErrorCode::kIndexNotFound);
}

TEST_F(FullPipelineTest, NotTermWithNgramCoverageDoesNotNeedStoredText) {
  doc_store_->SetStoreTexts(false);

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.not_terms = {"deep"};
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());
  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
}

TEST_F(FullPipelineTest, MixedScriptBoundaryFragmentRequiresExactTextMatch) {
  auto cjk_only = doc_store_->AddDocument("pk_kyoto", {}, "京都");
  auto mixed_match = doc_store_->AddDocument("pk_kyo_tower", {}, "京タワー");
  ASSERT_TRUE(cjk_only.has_value());
  ASSERT_TRUE(mixed_match.has_value());
  index_->AddDocument(*cjk_only, "京都");
  index_->AddDocument(*mixed_match, "京タワー");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "京タ";
  query.limit = 100;

  auto params = MakeParams();
  params.kanji_ngram_size = 1;
  params.cross_boundary_ngrams = false;
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*mixed_match}));
}

TEST_F(FullPipelineTest, SearchWithNotTerms) {
  // "learning" is in doc1 ("machine learning basics") and doc2 ("deep learning
  // techniques"); only doc2 also holds "deep".
  {
    query::Query base_query;
    base_query.type = query::QueryType::SEARCH;
    base_query.table = "test";
    base_query.search_text = "learning";
    base_query.limit = 100;
    auto params = MakeParams();
    auto base_output = ExecuteFullPipeline(base_query, params);
    ASSERT_TRUE(base_output.has_value());
    EXPECT_EQ(base_output->results, (std::vector<storage::DocId>{doc_ids_[0], doc_ids_[1]}));
  }

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.not_terms.push_back("deep");
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{doc_ids_[0]}));
  EXPECT_EQ(output->after_intersection, 2U);
  EXPECT_EQ(output->after_not, 1U);
}

TEST_F(FullPipelineTest, NotFilterDoesNotPoolNgramsAcrossTerms) {
  auto plain_doc = doc_store_->AddDocument("pk_plain", {}, "alpha plain");
  auto dog_doc = doc_store_->AddDocument("pk_dog", {}, "alpha dog");
  auto dolphin_doc = doc_store_->AddDocument("pk_dolphin", {}, "alpha dolphin");
  auto fog_doc = doc_store_->AddDocument("pk_fog", {}, "alpha fog");
  ASSERT_TRUE(plain_doc.has_value());
  ASSERT_TRUE(dog_doc.has_value());
  ASSERT_TRUE(dolphin_doc.has_value());
  ASSERT_TRUE(fog_doc.has_value());

  index_->AddDocument(*plain_doc, "alpha plain");
  index_->AddDocument(*dog_doc, "alpha dog");
  index_->AddDocument(*dolphin_doc, "alpha dolphin");
  index_->AddDocument(*fog_doc, "alpha fog");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.not_terms = {"dolphin", "fog"};
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_NE(std::find(output->results.begin(), output->results.end(), *plain_doc), output->results.end());
  EXPECT_NE(std::find(output->results.begin(), output->results.end(), *dog_doc), output->results.end());
  EXPECT_EQ(std::find(output->results.begin(), output->results.end(), *dolphin_doc), output->results.end());
  EXPECT_EQ(std::find(output->results.begin(), output->results.end(), *fog_doc), output->results.end());
}

TEST_F(FullPipelineTest, SearchWithAndTerms) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.and_terms.push_back("machine");
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  // Only doc1 has both "learning" and "machine"
  EXPECT_EQ(output->results.size(), 1);
  EXPECT_EQ(output->all_search_terms.size(), 2);
}

TEST_F(FullPipelineTest, NullIndexReturnsError) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";

  auto params = MakeParams();
  params.current_index = nullptr;
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_FALSE(output.has_value());
  EXPECT_FALSE((output.has_value() ? std::string{} : output.error().message()).empty());
}

TEST_F(FullPipelineTest, NullDocStoreReturnsError) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";

  auto params = MakeParams();
  params.current_doc_store = nullptr;
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_FALSE(output.has_value());
  EXPECT_FALSE((output.has_value() ? std::string{} : output.error().message()).empty());
}

TEST_F(FullPipelineTest, EmptySearchTextReturnsEmpty) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  EXPECT_TRUE(output->results.empty());
}

TEST_F(FullPipelineTest, NoMatchReturnsEmpty) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "zzzznonexistent";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  EXPECT_TRUE(output->results.empty());
}

TEST_F(FullPipelineTest, ShortTermFallsBackToSubstringSearch) {
  auto single_char_doc = doc_store_->AddDocument("pk_single_char", {}, "a marker");
  ASSERT_TRUE(single_char_doc.has_value());
  index_->AddDocument(*single_char_doc, "a marker");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "a";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_FALSE(output->empty_term_detected);
  EXPECT_NE(std::find(output->results.begin(), output->results.end(), *single_char_doc), output->results.end());
}

TEST_F(FullPipelineTest, ShortAndTermFallsBackToSubstringSearch) {
  auto target_doc = doc_store_->AddDocument("pk_short_and", {}, "learning x");
  ASSERT_TRUE(target_doc.has_value());
  index_->AddDocument(*target_doc, "learning x");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.and_terms = {"x"};
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_FALSE(output->empty_term_detected);
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*target_doc}));
}

TEST_F(FullPipelineTest, ShortNotTermUsesSubstringFallback) {
  auto excluded = doc_store_->AddDocument("pk_short_not", {}, "learning x");
  auto retained = doc_store_->AddDocument("pk_short_not_keep", {}, "learning y");
  ASSERT_TRUE(excluded.has_value());
  ASSERT_TRUE(retained.has_value());
  index_->AddDocument(*excluded, "learning x");
  index_->AddDocument(*retained, "learning y");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.not_terms = {"x"};
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(std::find(output->results.begin(), output->results.end(), *excluded), output->results.end());
  EXPECT_NE(std::find(output->results.begin(), output->results.end(), *retained), output->results.end());
}

TEST_F(FullPipelineTest, BooleanExpressionWithShortLegacyAndTermUsesSubstringFallback) {
  auto learning_x = doc_store_->AddDocument("pk_bool_short_learning", {}, "learning x");
  auto cats_x = doc_store_->AddDocument("pk_bool_short_cats", {}, "cats x");
  ASSERT_TRUE(learning_x.has_value());
  ASSERT_TRUE(cats_x.has_value());
  index_->AddDocument(*learning_x, "learning x");
  index_->AddDocument(*cats_x, "cats x");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning OR cats";
  query.and_terms = {"x"};
  query.limit = 100;

  auto output = ExecuteFullPipeline(query, MakeParams());

  ASSERT_TRUE(output.has_value()) << (output.has_value() ? std::string{} : output.error().message());
  EXPECT_EQ(output->results, (std::vector<storage::DocId>{*learning_x, *cats_x}));
}

TEST_F(FullPipelineTest, ShortSynonymVariantUsesSubstringFallback) {
  auto target = doc_store_->AddDocument("pk_short_synonym", {}, "x marker");
  ASSERT_TRUE(target.has_value());
  index_->AddDocument(*target, "x marker");

  SynonymTermGroup group;
  group.normalized_terms = {"x"};
  group.variants.push_back(SearchTermInfo{{}, std::numeric_limits<size_t>::max(), 0, "x", false});

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "x";
  query.limit = 100;

  auto result = ExecuteWithSynonyms(query, {group}, index_.get(), doc_store_.get(), nullptr, 2, 0, false);

  EXPECT_FALSE(result.empty_term_detected);
  EXPECT_EQ(result.results, (std::vector<storage::DocId>{*target}));
}

TEST_F(FullPipelineTest, VerifyTextFilterApplied) {
  // Enable verify_text and check that false positives are filtered
  config::Config config;
  config.memory.verify_text = "all";

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  params.full_config = &config;
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  // With verify_text=all, results should still include docs that actually contain "learning"
  EXPECT_EQ(output->results.size(), 2);
}

TEST(SearchTopNOptimizationTest, SkipsWhenVerifyTextIsRequired) {
  index::Index index(2);
  storage::DocumentStore doc_store;

  auto doc1 = doc_store.AddDocument("1", {}, "abzzba");
  auto doc2 = doc_store.AddDocument("2", {}, "abab");
  ASSERT_TRUE(doc1.has_value());
  ASSERT_TRUE(doc2.has_value());
  index.AddDocument(*doc1, "abzzba");
  index.AddDocument(*doc2, "abab");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "abab";
  query.limit = 1;

  auto term_infos = GenerateTermInfos({query.search_text}, &index, 2, 0, false);
  auto results = index.SearchAnd(term_infos[0].ngrams);

  config::Config config;
  config.memory.verify_text = "all";

  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/false, "id", results);

  EXPECT_TRUE(topn.considered);
  EXPECT_FALSE(topn.applicable);
}

TEST(SearchTopNOptimizationTest, ShortTermPreservesSubstringResults) {
  index::Index index(2);
  storage::DocumentStore doc_store;
  auto doc = doc_store.AddDocument("1", {}, "x marker");
  ASSERT_TRUE(doc.has_value());
  index.AddDocument(*doc, "x marker");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "x";
  query.limit = 1;

  auto term_infos = GenerateTermInfos({query.search_text}, &index, 2, 0, false);
  std::vector<storage::DocId> results{*doc};
  config::Config config;
  config.memory.verify_text = "off";

  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/false, "id", results);

  EXPECT_FALSE(topn.considered);
  EXPECT_EQ(results, (std::vector<storage::DocId>{*doc}));
}

TEST(SearchTopNOptimizationTest, SkipsWhenPrimaryKeyDocIdOrderIsUnknown) {
  index::Index index(2);
  storage::DocumentStore doc_store;

  auto doc1 = doc_store.AddDocument("pk1", {}, "alpha");
  auto doc2 = doc_store.AddDocument("pk2", {}, "alpha");
  ASSERT_TRUE(doc1.has_value());
  ASSERT_TRUE(doc2.has_value());
  index.AddDocument(*doc1, "alpha");
  index.AddDocument(*doc2, "alpha");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.limit = 1;

  auto term_infos = GenerateTermInfos({query.search_text}, &index, 2, 0, false);
  auto results = index.SearchAnd(term_infos[0].ngrams);

  config::Config config;
  config.memory.verify_text = "off";

  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/true,
                                          /*cache_hit=*/false, "id", results);

  EXPECT_TRUE(topn.considered);
  EXPECT_FALSE(topn.applicable);
}

TEST(SearchTopNOptimizationTest, ExplicitSemanticsFlagPreservesPostFilteredResults) {
  index::Index index(2);
  storage::DocumentStore doc_store;

  std::vector<storage::DocId> doc_ids;
  for (int i = 1; i <= 4; ++i) {
    auto doc_id = doc_store.AddDocument(std::to_string(i), {}, "alpha");
    ASSERT_TRUE(doc_id.has_value());
    index.AddDocument(*doc_id, "alpha");
    doc_ids.push_back(*doc_id);
  }
  ASSERT_TRUE(doc_store.IsPrimaryKeyDocIdOrderValid());

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.limit = 1;

  auto term_infos = GenerateTermInfos({query.search_text}, &index, 2, 0, false);
  std::vector<storage::DocId> post_filtered_results{doc_ids.front()};
  const auto expected = post_filtered_results;

  config::Config config;
  config.memory.verify_text = "off";
  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/false, "id", post_filtered_results);

  EXPECT_TRUE(topn.considered);
  EXPECT_FALSE(topn.applicable);
  EXPECT_FALSE(topn.optimized);
  EXPECT_EQ(post_filtered_results, expected);
}

/**
 * @brief The optimized path must derive the page from the same intersection
 * already computed, not query the index a second time.
 *
 * `results` is passed in as the full, ascending-sorted intersection the
 * caller already paid for (matching what Execute() hands this function in
 * production), and a document is added to the index strictly after that
 * read. A second SearchAnd call inside the optimization would see the new
 * document and could return it (never counted in total_results) while
 * total_results itself still reflects the older read -- an inconsistency
 * between the reported total and the returned page. Deriving the page by
 * slicing the already-computed `results` instead cannot observe the
 * mutation. order_by is left unset (default DESC on primary key), so the
 * returned page must be the top `limit` DocIds of the ORIGINAL set, in
 * descending order.
 */
TEST(SearchTopNOptimizationTest, OptimizedPathDoesNotObserveIndexMutationsAfterTheInitialRead) {
  index::Index index(2);
  storage::DocumentStore doc_store;

  std::vector<storage::DocId> doc_ids;
  for (int i = 1; i <= 10; ++i) {
    auto doc_id = doc_store.AddDocument(std::to_string(i), {}, "alpha");
    ASSERT_TRUE(doc_id.has_value());
    index.AddDocument(*doc_id, "alpha");
    doc_ids.push_back(*doc_id);
  }
  ASSERT_TRUE(doc_store.IsPrimaryKeyDocIdOrderValid());

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.limit = 2;

  auto term_infos = GenerateTermInfos({query.search_text}, &index, 2, 0, false);
  std::vector<storage::DocId> results = doc_ids;  // the point-in-time read total_results below reflects

  // Mutate strictly after that read.
  auto extra_doc = doc_store.AddDocument("11", {}, "alpha");
  ASSERT_TRUE(extra_doc.has_value());
  index.AddDocument(*extra_doc, "alpha");

  config::Config config;
  config.memory.verify_text = "off";
  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/true,
                                          /*cache_hit=*/false, "id", results);

  EXPECT_TRUE(topn.considered);
  EXPECT_TRUE(topn.applicable);
  EXPECT_TRUE(topn.optimized);
  EXPECT_TRUE(topn.reverse);
  EXPECT_EQ(topn.total_results, 10U);  // the read `results` reflects, not the later mutation
  EXPECT_EQ(results, (std::vector<storage::DocId>{doc_ids[9], doc_ids[8]}));  // not extra_doc
}

/**
 * @brief A cache hit for a single-term, PK-order query must take the same
 * slice path a miss would, instead of falling through to a full re-sort.
 *
 * ExecuteFullPipeline's cache-hit branch never populates term_infos or
 * semantics_reproducible_by_single_term_ngram_and (both stay at their
 * defaults: empty and false), so this function's cache-hit eligibility must
 * be derived from query shape alone -- exactly what this test exercises.
 */
TEST(SearchTopNOptimizationTest, CacheHitSingleTermQueryTakesTheSameSliceAMissWould) {
  index::Index index(2);
  storage::DocumentStore doc_store;

  std::vector<storage::DocId> doc_ids;
  for (int i = 1; i <= 10; ++i) {
    auto doc_id = doc_store.AddDocument(std::to_string(i), {}, "alpha");
    ASSERT_TRUE(doc_id.has_value());
    index.AddDocument(*doc_id, "alpha");
    doc_ids.push_back(*doc_id);
  }
  ASSERT_TRUE(doc_store.IsPrimaryKeyDocIdOrderValid());

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.limit = 2;

  // Matches what a real cache hit hands this function: no term_infos, the
  // reconstructed scoring term list, and the flag at its unset default.
  std::vector<SearchTermInfo> empty_term_infos;
  std::vector<storage::DocId> results = doc_ids;

  config::Config config;
  config.memory.verify_text = "off";
  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, empty_term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/true, "id", results);

  EXPECT_TRUE(topn.considered);
  EXPECT_TRUE(topn.applicable);
  EXPECT_TRUE(topn.optimized);
  EXPECT_TRUE(topn.reverse);
  EXPECT_FALSE(topn.single_ngram);  // cosmetic only; no term_infos to report it from
  EXPECT_EQ(topn.total_results, 10U);
  EXPECT_EQ(results, (std::vector<storage::DocId>{doc_ids[9], doc_ids[8]}));
}

TEST(SearchTopNOptimizationTest, CacheHitFuzzyQueryIsNotEligibleForTheSlice) {
  index::Index index(2);
  storage::DocumentStore doc_store;
  auto doc_id = doc_store.AddDocument("1", {}, "alpha");
  ASSERT_TRUE(doc_id.has_value());
  index.AddDocument(*doc_id, "alpha");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.fuzzy_max_distance = 1;
  query.limit = 2;

  std::vector<SearchTermInfo> empty_term_infos;
  std::vector<storage::DocId> results{*doc_id};
  const auto expected = results;

  config::Config config;
  config.memory.verify_text = "off";
  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, empty_term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/true, "id", results);

  EXPECT_FALSE(topn.applicable) << "a fuzzy query's cached result set is not a plain ngram-AND intersection";
  EXPECT_EQ(results, expected);
}

TEST(SearchTopNOptimizationTest, CacheHitWithSynonymDictConfiguredIsNotEligibleForTheSlice) {
  index::Index index(2);
  storage::DocumentStore doc_store;
  auto doc_id = doc_store.AddDocument("1", {}, "alpha");
  ASSERT_TRUE(doc_id.has_value());
  index.AddDocument(*doc_id, "alpha");

  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "alpha";
  query.limit = 2;

  auto synonym_dict = MakeSynonymDictionary({{"alpha", "beta"}});
  ASSERT_NE(synonym_dict, nullptr);

  std::vector<SearchTermInfo> empty_term_infos;
  std::vector<storage::DocId> results{*doc_id};
  const auto expected = results;

  config::Config config;
  config.memory.verify_text = "off";
  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, empty_term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/true, "id", results, synonym_dict.get());

  EXPECT_FALSE(topn.applicable) << "a synonym-configured table's cached result set is not a single-term ngram-AND";
  EXPECT_EQ(results, expected);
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

TEST_F(FullPipelineTest, QueryTimeMsPopulated) {
  query::Query query;
  query.type = query::QueryType::SEARCH;
  query.table = "test";
  query.search_text = "learning";
  query.limit = 100;

  auto params = MakeParams();
  auto output = ExecuteFullPipeline(query, params);

  EXPECT_TRUE(output.has_value());
  EXPECT_GE(output->query_time_ms, 0.0);
}

// =============================================================================
// BuildPipelineParamsFromContext tests - shared helper used by HTTP and TCP
// =============================================================================

class BuildPipelineParamsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    table_context_.name = "articles";
    table_context_.config.ngram_size = 3;
    table_context_.config.kanji_ngram_size = 2;
    table_context_.config.cross_boundary_ngrams = true;
    table_context_.config.primary_key = "uuid";
    table_context_.index = std::make_unique<index::Index>(3);
    table_context_.doc_store = std::make_unique<storage::DocumentStore>();
  }

  TableContext table_context_;
};

TEST_F(BuildPipelineParamsTest, ProjectsTableContextFieldsOntoParams) {
  // Sanity check that all per-table fields land where the pipeline expects.
  auto params = BuildPipelineParamsFromContext(table_context_, /*full_config=*/nullptr,
                                               /*cache_manager=*/nullptr,
                                               /*filter_threshold=*/4096,
                                               /*attach_bm25_stats=*/false);

  EXPECT_EQ(params.current_index, table_context_.index.get());
  EXPECT_EQ(params.current_doc_store, table_context_.doc_store.get());
  EXPECT_EQ(params.ngram_size, 3);
  EXPECT_EQ(params.kanji_ngram_size, 2);
  EXPECT_TRUE(params.cross_boundary_ngrams);
  EXPECT_EQ(params.filter_threshold, 4096u);
  EXPECT_EQ(params.primary_key_column, "uuid");
  // BM25 stats opt-in flag false -> nullptr.
  EXPECT_EQ(params.bm25_stats, nullptr);
  // Empty/null synonym dictionary -> not wired up.
  EXPECT_EQ(params.synonym_dict, nullptr);
}

TEST_F(BuildPipelineParamsTest, BuildPipelineParamsHonorsBm25StatsArgument) {
  // attach_bm25_stats=true should wire the per-table stats; false should not.
  // This is the difference between SEARCH (attaches) and COUNT (does not).
  auto params_with = BuildPipelineParamsFromContext(table_context_, /*full_config=*/nullptr,
                                                    /*cache_manager=*/nullptr,
                                                    /*filter_threshold=*/1000,
                                                    /*attach_bm25_stats=*/true);
  EXPECT_EQ(params_with.bm25_stats, &table_context_.bm25_stats);

  auto params_without = BuildPipelineParamsFromContext(table_context_, /*full_config=*/nullptr,
                                                       /*cache_manager=*/nullptr,
                                                       /*filter_threshold=*/1000,
                                                       /*attach_bm25_stats=*/false);
  EXPECT_EQ(params_without.bm25_stats, nullptr);
}

TEST_F(BuildPipelineParamsTest, EmptySynonymDictionaryIsNotWired) {
  // An empty SynonymDictionary should NOT cause the pipeline to walk the
  // synonym path. The helper enforces this; if it ever wires an empty
  // dictionary again, ExecuteFullPipeline would silently degrade to the
  // synonym path on every query.
  table_context_.synonym_dict = std::make_unique<query::SynonymDictionary>();
  ASSERT_TRUE(table_context_.synonym_dict->IsEmpty());

  auto params = BuildPipelineParamsFromContext(table_context_, /*full_config=*/nullptr,
                                               /*cache_manager=*/nullptr,
                                               /*filter_threshold=*/1000,
                                               /*attach_bm25_stats=*/true);
  EXPECT_EQ(params.synonym_dict, nullptr);
}

// ===========================================================================
// Relevance sort: term / document-frequency pairing
// ===========================================================================

/**
 * @brief Scoring inputs whose term_infos no longer line up with all_search_terms.
 *
 * term_infos are ordered by posting-list size and a cache hit supplies them
 * directly, so index i of term_infos is not index i of all_search_terms. An
 * entry carrying no normalized term must therefore leave both the term vector
 * and the document-frequency vector, never be resolved positionally against
 * the other sequence.
 */
class RelevanceSortTermPairingTest : public ::testing::Test {
 protected:
  static constexpr uint64_t kCorpusDocCount = 1000;

  void SetUp() override {
    index_ = std::make_unique<index::Index>(2);
    doc_store_ = std::make_unique<storage::DocumentStore>();

    // "alpha" is repeated so that its term frequency dominates the score once a
    // high IDF is (incorrectly) attached to it; "beta" occurs once.
    AddDocument("pk_alpha", "alpha alpha alpha alpha");
    AddDocument("pk_beta", "beta");

    bm25_stats_.doc_count.store(kCorpusDocCount, std::memory_order_relaxed);
    bm25_stats_.total_doc_length.store(kCorpusDocCount * 10, std::memory_order_relaxed);

    config_.bm25.enable = true;
    // Length normalization off: the pairing under test is the IDF input, and a
    // length term would blur the two rankings this fixture distinguishes.
    config_.bm25.b = 0.0;
  }

  void AddDocument(const std::string& primary_key, const std::string& text) {
    auto doc_id = doc_store_->AddDocument(primary_key, {}, text);
    ASSERT_TRUE(doc_id.has_value());
    index_->AddDocument(*doc_id, text);
    doc_store_->SetNormalizedText(*doc_id, text);
    doc_ids_.push_back(*doc_id);
  }

  RelevanceSortParams MakeParams() {
    RelevanceSortParams params;
    params.index = index_.get();
    params.doc_store = doc_store_.get();
    params.full_config = &config_;
    params.bm25_stats = &bm25_stats_;
    params.ngram_size = 2;
    return params;
  }

  static query::Query MakeScoreQuery() {
    query::Query query;
    query.type = query::QueryType::SEARCH;
    query.table = "test";
    query.limit = 10;
    query.order_by = query::OrderByClause{"_score", query::SortOrder::DESC};
    return query;
  }

  static SearchTermInfo MakeTermInfo(std::string normalized_term, uint64_t term_doc_freq) {
    SearchTermInfo term_info;
    term_info.normalized_term = std::move(normalized_term);
    term_info.term_doc_freq = term_doc_freq;
    term_info.term_doc_freq_computed = true;
    return term_info;
  }

  std::unique_ptr<index::Index> index_;
  std::unique_ptr<storage::DocumentStore> doc_store_;
  std::vector<storage::DocId> doc_ids_;
  BM25Stats bm25_stats_;
  config::Config config_;
};

TEST_F(RelevanceSortTermPairingTest, TermWithoutNormalizedTextLeavesBothScoringVectors) {
  const std::vector<std::string> all_search_terms{"alpha"};
  std::vector<SearchTermInfo> term_infos{MakeTermInfo("alpha", 1), MakeTermInfo("", 2)};

  auto ordered = ScoreAndSortByRelevance(MakeScoreQuery(), doc_ids_, all_search_terms, term_infos, MakeParams());

  ASSERT_TRUE(ordered.has_value()) << (ordered.has_value() ? std::string{} : ordered.error().to_string());
  EXPECT_EQ(ordered->size(), doc_ids_.size());
}

TEST_F(RelevanceSortTermPairingTest, ReorderedTermInfosKeepEachTermWithItsOwnDocumentFrequency) {
  const std::vector<std::string> all_search_terms{"alpha", "beta"};
  // Position 0 carries no normalized term; resolving it against
  // all_search_terms[0] would score "alpha" with the rare-term IDF that
  // belongs to another entry and rank the alpha-heavy document first.
  std::vector<SearchTermInfo> term_infos{MakeTermInfo("", 1), MakeTermInfo("beta", 1),
                                         MakeTermInfo("alpha", kCorpusDocCount - 1)};

  auto ordered = ScoreAndSortByRelevance(MakeScoreQuery(), doc_ids_, all_search_terms, term_infos, MakeParams());

  ASSERT_TRUE(ordered.has_value()) << (ordered.has_value() ? std::string{} : ordered.error().to_string());
  ASSERT_EQ(ordered->size(), 2U);
  auto beta_doc = doc_store_->GetDocId("pk_beta");
  ASSERT_TRUE(beta_doc.has_value());
  EXPECT_EQ((*ordered)[0], *beta_doc) << "the rare term's document frequency must stay with the rare term";
}

TEST(GenerateHighlightSnippetsTest, FuzzyQueryDoesNotHighlightSynonymsItDidNotMatch) {
  index::Index index(2);
  storage::DocumentStore doc_store;
  const auto doc = doc_store.AddDocument("1", {}, "car automobile");
  ASSERT_TRUE(doc.has_value());
  const auto synonyms = MakeSynonymDictionary({{"car", "automobile"}});
  ASSERT_NE(synonyms, nullptr);

  query::Query query;
  query.search_text = "car";
  query.highlight.emplace();
  EXPECT_EQ(GenerateHighlightSnippets(query, {"car"}, {*doc}, &index, &doc_store, synonyms.get()),
            (std::vector<std::string>{"<em>car</em> <em>automobile</em>"}));

  query.fuzzy_max_distance = 1;
  EXPECT_EQ(GenerateHighlightSnippets(query, {"car"}, {*doc}, &index, &doc_store, synonyms.get()),
            (std::vector<std::string>{"<em>car</em> automobile"}));
}

// GetOriginalTextBatch and GetNormalizedTextBatch both copy full text
// upfront; normalized text is only read below when a page document's
// original text is absent. This test pins the three per-document branches
// (original present; original absent, normalized present; both absent)
// still produce the same snippets after fetching normalized text for just
// the subset missing an original, instead of the whole page.
TEST(GenerateHighlightSnippetsTest, FetchesNormalizedTextOnlyForDocumentsMissingOriginal) {
  auto doc_store = std::make_unique<storage::DocumentStore>();
  auto index = std::make_unique<index::Index>(2);

  // Doc 0: original text present -- normalized text must never be consulted.
  auto id0 = doc_store->AddDocument("pk0", {}, "cat", "cat original");
  ASSERT_TRUE(id0.has_value());
  // Doc 1: original text absent, falls back to normalized text.
  auto id1 = doc_store->AddDocument("pk1", {}, "cat normalized", "");
  ASSERT_TRUE(id1.has_value());
  // Doc 2: neither original nor normalized text stored.
  auto id2 = doc_store->AddDocument("pk2", {}, "", "");
  ASSERT_TRUE(id2.has_value());

  const std::vector<storage::DocId> page{*id0, *id1, *id2};
  const std::vector<std::string> all_search_terms{"cat"};
  query::Query query;
  query.highlight.emplace();

  auto snippets = GenerateHighlightSnippets(query, all_search_terms, page, index.get(), doc_store.get(), nullptr);

  ASSERT_EQ(snippets.size(), 3U);
  EXPECT_NE(snippets[0].find("cat"), std::string::npos) << "doc 0 must highlight from its original text";
  EXPECT_NE(snippets[1].find("cat"), std::string::npos) << "doc 1 must fall back to normalized text";
  EXPECT_TRUE(snippets[2].empty()) << "doc 2 has neither text and must produce an empty snippet";
}

}  // namespace mygramdb::server::search_pipeline
