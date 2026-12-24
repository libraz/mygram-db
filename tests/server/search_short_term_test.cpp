/**
 * @file search_short_term_test.cpp
 * @brief Tests of terms too short to form an n-gram
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <string>
#include <vector>

#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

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

}  // namespace mygramdb::server::search_pipeline
