/**
 * @file search_boolean_pipeline_test.cpp
 * @brief Tests of AND, OR, NOT and parentheses in the full search pipeline
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

#include "config/config.h"
#include "index/bm25_scorer.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "search_pipeline_fixture.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {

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

}  // namespace mygramdb::server::search_pipeline
