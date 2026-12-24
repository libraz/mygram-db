/**
 * @file search_ordering_test.cpp
 * @brief Tests of the top-N shortcut and of relevance order
 */

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "server/server_types.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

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

  auto doc1 = doc_store.AddDocument("pk2", {}, "alpha");
  auto doc2 = doc_store.AddDocument("pk1", {}, "alpha");
  ASSERT_TRUE(doc1.has_value());
  ASSERT_TRUE(doc2.has_value());
  ASSERT_FALSE(doc_store.IsPrimaryKeyDocIdOrderValid());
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

TEST(SearchTopNOptimizationTest, SlicesThePageWhenTextPrimaryKeysArriveInOrder) {
  index::Index index(2);
  storage::DocumentStore doc_store;

  auto doc1 = doc_store.AddDocument("pk1", {}, "alpha");
  auto doc2 = doc_store.AddDocument("pk2", {}, "alpha");
  ASSERT_TRUE(doc1.has_value());
  ASSERT_TRUE(doc2.has_value());
  ASSERT_TRUE(doc_store.IsPrimaryKeyDocIdOrderValid());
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

  EXPECT_TRUE(topn.applicable);
  EXPECT_TRUE(topn.optimized);
  EXPECT_EQ(topn.total_results, 2U);
  EXPECT_EQ(results, (std::vector<storage::DocId>{*doc2}));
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
  const std::vector<storage::DocId> expected{doc_ids.front()};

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
  const std::vector<storage::DocId> expected{*doc_id};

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
  const std::vector<storage::DocId> expected{*doc_id};

  config::Config config;
  config.memory.verify_text = "off";
  auto topn = ApplySearchTopNOptimization(query, &index, &doc_store, &config, empty_term_infos, {query.search_text},
                                          /*semantics_reproducible_by_single_term_ngram_and=*/false,
                                          /*cache_hit=*/true, "id", results, synonym_dict.get());

  EXPECT_FALSE(topn.applicable) << "a synonym-configured table's cached result set is not a single-term ngram-AND";
  EXPECT_EQ(results, expected);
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

}  // namespace mygramdb::server::search_pipeline
