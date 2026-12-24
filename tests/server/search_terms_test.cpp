/**
 * @file search_terms_test.cpp
 * @brief Tests of term information and its document frequencies
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "index/index.h"
#include "query/synonym_dictionary.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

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

}  // namespace mygramdb::server::search_pipeline
