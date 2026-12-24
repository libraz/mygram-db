/**
 * @file query_parser_fuzzy_test.cpp
 * @brief Tests of the FUZZY clause
 */

#include <gtest/gtest.h>

#include <string>

#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

// ============================================================
// FUZZY clause tests
// ============================================================

TEST(QueryParserFuzzyTest, FuzzyBasic) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 1);
}

TEST(QueryParserFuzzyTest, FuzzyWithDistance1) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY 1");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 1);
}

TEST(QueryParserFuzzyTest, FuzzyWithDistance2) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY 2");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 2);
}

TEST(QueryParserFuzzyTest, FuzzyInvalidDistance3) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY 3");
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("FUZZY distance must be 1 or 2"), std::string::npos);
}

TEST(QueryParserFuzzyTest, FuzzyInvalidDistance0) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY 0");
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("FUZZY distance must be 1 or 2"), std::string::npos);
}

TEST(QueryParserFuzzyTest, NoFuzzyByDefault) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\"");
  ASSERT_TRUE(result.has_value());
  EXPECT_FALSE(result->fuzzy_max_distance.has_value());
}

TEST(QueryParserFuzzyTest, FuzzyWithOtherClauses) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY 1 FILTER status = active LIMIT 10");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 1);
  EXPECT_FALSE(result->filters.empty());
  EXPECT_EQ(result->limit, 10);
}

TEST(QueryParserFuzzyTest, FuzzyRecognizesLowercaseFollowingClause) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t hello FUZZY limit 10");

  ASSERT_TRUE(result.has_value()) << result.error().message();
  ASSERT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 1u);
  EXPECT_EQ(result->limit, 10u);
  EXPECT_TRUE(result->limit_explicit);
}

TEST(QueryParserFuzzyTest, FuzzyWithHighlight) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY 2 HIGHLIGHT");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 2);
  EXPECT_TRUE(result->highlight.has_value());
}

TEST(QueryParserFuzzyTest, FuzzyAfterAnd) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" AND \"other\" FUZZY 1");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->fuzzy_max_distance.has_value());
  EXPECT_EQ(*result->fuzzy_max_distance, 1);
  EXPECT_EQ(result->and_terms.size(), 1);
  EXPECT_EQ(result->and_terms[0], "other");
}

TEST(QueryParserFuzzyTest, FuzzyInvalidNonNumeric) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH t \"term\" FUZZY abc");
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("FUZZY distance must be 1 or 2"), std::string::npos);
  EXPECT_NE(result.error().message().find("abc"), std::string::npos);
}

// from_chars instead of stoi - non-numeric after FUZZY is an error
TEST(QueryParserFuzzyTest, FuzzyNonNumericIsError) {
  // Non-numeric token after FUZZY should not be consumed as a number.
  // "nonsense" is not a valid keyword, so parser should error.
  QueryParser parser;
  auto result = parser.Parse("SEARCH t hello FUZZY nonsense");
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("FUZZY distance must be 1 or 2"), std::string::npos);
  EXPECT_NE(result.error().message().find("nonsense"), std::string::npos);
}
