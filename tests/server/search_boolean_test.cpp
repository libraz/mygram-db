/**
 * @file search_boolean_test.cpp
 * @brief What boolean expressions select when they run through the search pipeline
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "index/index.h"
#include "server/search_pipeline.h"
#include "storage/document_store.h"

namespace mygramdb::server::search_pipeline {
namespace {

/// Documents numbered from 1 in the order of their texts, and the expressions run over them.
class ExpressionCorpus {
 public:
  ExpressionCorpus(int ngram_size, int kanji_ngram_size, const std::vector<std::string>& texts)
      : ngram_size_(ngram_size), kanji_ngram_size_(kanji_ngram_size), index_(ngram_size, kanji_ngram_size) {
    for (const auto& text : texts) {
      const std::string normalized = index_.NormalizeText(text);
      const auto doc_id = doc_store_.AddDocument(std::to_string(++count_), {}, normalized);
      EXPECT_TRUE(doc_id.has_value());
      index_.AddDocument(*doc_id, normalized);
    }
  }

  std::vector<std::string> Matches(const std::string& expression) {
    query::Query query;
    query.type = query::QueryType::SEARCH;
    query.table = "test";
    query.search_text = expression;
    query.limit = 100;

    FullPipelineParams params;
    params.current_index = &index_;
    params.current_doc_store = &doc_store_;
    params.ngram_size = ngram_size_;
    params.kanji_ngram_size = kanji_ngram_size_;
    params.cross_boundary_ngrams = index_.GetCrossBoundaryNgrams();

    const auto output = ExecuteFullPipeline(query, params);
    EXPECT_TRUE(output.has_value()) << expression;
    std::vector<std::string> keys;
    if (output.has_value()) {
      for (const auto doc_id : output->results) {
        keys.push_back(doc_store_.GetPrimaryKey(doc_id).value_or("missing"));
      }
    }
    return keys;
  }

 private:
  int ngram_size_;
  int kanji_ngram_size_;
  int count_ = 0;
  index::Index index_;
  storage::DocumentStore doc_store_;
};

using Keys = std::vector<std::string>;

}  // namespace

TEST(SearchBooleanExpressionTest, OperatorsCombineTheMatchesOfTheirTerms) {
  ExpressionCorpus three(1, 1, {"abc", "bcd", "cde"});
  EXPECT_EQ(three.Matches("b"), Keys({"1", "2"}));
  EXPECT_EQ(three.Matches("a AND b"), Keys({"1"}));
  EXPECT_EQ(three.Matches("a OR e"), Keys({"1", "3"}));
  EXPECT_EQ(three.Matches("NOT a"), Keys({"2", "3"}));

  ExpressionCorpus grouped(1, 1, {"abc", "abd", "cde", "xyz"});
  EXPECT_EQ(grouped.Matches("(a OR c) AND b"), Keys({"1", "2"}));

  ExpressionCorpus negated(1, 1, {"ab", "ac", "bc", "de"});
  EXPECT_EQ(negated.Matches("NOT a AND NOT b"), Keys({"4"}));
}

TEST(SearchBooleanExpressionTest, TermShorterThanAnNgramMatchesAsSubstring) {
  ExpressionCorpus corpus(2, 2, {"a", "ab", "abc"});
  EXPECT_EQ(corpus.Matches("a"), Keys({"1", "2", "3"}));
  EXPECT_EQ(corpus.Matches("a OR ab"), Keys({"1", "2", "3"}));
  EXPECT_EQ(corpus.Matches("(a OR abc) AND ab"), Keys({"2", "3"}));
  EXPECT_EQ(corpus.Matches("a AND ab"), Keys({"2", "3"}));
  EXPECT_EQ(corpus.Matches("NOT a"), Keys());
}

TEST(SearchBooleanExpressionTest, JapaneseAndMixedTermsUseTheNgramSizesOfTheIndex) {
  ExpressionCorpus corpus(2, 1, {"二次創作", "東方Project", "艦これ", "test"});
  EXPECT_EQ(corpus.Matches("二次"), Keys({"1"}));
  EXPECT_EQ(corpus.Matches("東方"), Keys({"2"}));
  EXPECT_EQ(corpus.Matches("艦これ"), Keys({"3"}));
  EXPECT_EQ(corpus.Matches("test"), Keys({"4"}));
  EXPECT_EQ(corpus.Matches("東方 OR test"), Keys({"2", "4"}));
  EXPECT_EQ(corpus.Matches("pr"), Keys({"2"}));
  EXPECT_EQ(corpus.Matches("東方 AND pr"), Keys({"2"}));
}

TEST(SearchBooleanExpressionTest, TermsAreNormalizedLikeTheIndexedText) {
  ExpressionCorpus corpus(2, 1, {"Test", "テスト", "ﾃｽﾄ"});
  EXPECT_EQ(corpus.Matches("test"), Keys({"1"}));
  EXPECT_EQ(corpus.Matches("テスト"), Keys({"2", "3"}));
  EXPECT_EQ(corpus.Matches("ﾃｽﾄ"), Keys({"2", "3"}));
  EXPECT_EQ(corpus.Matches("TEST OR ﾃｽﾄ"), Keys({"1", "2", "3"}));
}

}  // namespace mygramdb::server::search_pipeline
