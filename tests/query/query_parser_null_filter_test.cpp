/**
 * @file query_parser_null_filter_test.cpp
 * @brief Tests of IS NULL and IS NOT NULL in a FILTER clause
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

// --- IS NULL / IS NOT NULL ---

TEST(QueryParserNullFilterTest, AcceptsIsNullAndIsNotNullInAnyCase) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH t hello FILTER a IS NULL FILTER b is not null FILTER c Is Not Null LIMIT 5");
  ASSERT_TRUE(query) << query.error().message();
  ASSERT_EQ(query->filters.size(), 3U);
  EXPECT_EQ(query->filters[0].column, "a");
  EXPECT_EQ(query->filters[0].op, FilterOp::IS_NULL);
  EXPECT_TRUE(query->filters[0].value.empty());
  EXPECT_EQ(query->filters[1].op, FilterOp::IS_NOT_NULL);
  EXPECT_EQ(query->filters[2].op, FilterOp::IS_NOT_NULL);
  EXPECT_TRUE(query->filters[2].value.empty());
  EXPECT_EQ(query->limit, 5U);
}

TEST(QueryParserNullFilterTest, MixesWithValueFilters) {
  QueryParser parser;
  auto query = parser.Parse("COUNT t hello FILTER a IS NULL FILTER b >= 3 FILTER c=x");
  ASSERT_TRUE(query) << query.error().message();
  ASSERT_EQ(query->filters.size(), 3U);
  EXPECT_EQ(query->filters[1].op, FilterOp::GTE);
  EXPECT_EQ(query->filters[1].value, "3");
  EXPECT_EQ(query->filters[2].op, FilterOp::EQ);
  EXPECT_EQ(query->filters[2].value, "x");
}

TEST(QueryParserNullFilterTest, IsAtEndOfLineKeepsTheArityError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH t hello FILTER c IS");
  ASSERT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidFilter);
  EXPECT_EQ(query.error().message(), "FILTER requires column, operator, and value");
}

TEST(QueryParserNullFilterTest, MalformedIsFormsAreInvalidOperatorIs) {
  const std::vector<std::string> tails = {
      "FILTER c IS NOT",           "FILTER c IS FOO",           "FILTER c IS NOT FOO",   R"(FILTER c IS "NULL")",
      R"(FILTER c IS "NOT" NULL)", R"(FILTER c IS NOT "NULL")", R"(FILTER c "IS" NULL)", "FILTER c IS LIMIT 5",
  };
  for (const auto& tail : tails) {
    SCOPED_TRACE(tail);
    QueryParser parser;
    auto query = parser.Parse("SEARCH t hello " + tail);
    ASSERT_FALSE(query);
    EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidFilter);
    EXPECT_EQ(query.error().message(), "Invalid filter operator: IS");
  }
}

TEST(QueryParserNullFilterTest, OperatorSpelledAsOneTokenIsRejected) {
  QueryParser parser;
  auto joined = parser.Parse("SEARCH t hello FILTER c ISNULL LIMIT 5");
  ASSERT_FALSE(joined);
  EXPECT_EQ(joined.error().message(), "Invalid filter operator: ISNULL");

  auto quoted = parser.Parse(R"(SEARCH t hello FILTER c "IS NULL" LIMIT 5)");
  ASSERT_FALSE(quoted);
  EXPECT_EQ(quoted.error().message(), "Invalid filter operator: IS NULL");
}

TEST(QueryParserNullFilterTest, TokenAfterIsNullIsTheNextClause) {
  QueryParser parser;
  auto ok = parser.Parse("SEARCH t hello FILTER c IS NOT NULL SORT id ASC");
  ASSERT_TRUE(ok) << ok.error().message();
  EXPECT_EQ(ok->filters.size(), 1U);
  ASSERT_TRUE(ok->order_by.has_value());

  auto stray = parser.Parse("SEARCH t hello FILTER c IS NULL 1");
  EXPECT_FALSE(stray);
}

TEST(QueryParserNullFilterTest, CountsTowardTheFilterLimit) {
  std::string at_limit = "SEARCH t hello";
  for (int i = 0; i < 64; ++i) {
    at_limit += " FILTER c" + std::to_string(i) + " IS NULL";
  }
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // isolate the condition count from the length limit
  EXPECT_TRUE(parser.Parse(at_limit));
  auto over = parser.Parse(at_limit + " FILTER c64 IS NOT NULL");
  ASSERT_FALSE(over);
  EXPECT_NE(over.error().message().find("Too many FILTER conditions"), std::string::npos);
}

TEST(QueryParserNullFilterTest, ParseFilterOpAcceptsOnlySingleSpacedWords) {
  EXPECT_EQ(QueryParser::ParseFilterOp("IS NULL"), FilterOp::IS_NULL);
  EXPECT_EQ(QueryParser::ParseFilterOp("is null"), FilterOp::IS_NULL);
  EXPECT_EQ(QueryParser::ParseFilterOp("IS NOT NULL"), FilterOp::IS_NOT_NULL);
  EXPECT_EQ(QueryParser::ParseFilterOp("Is Not Null"), FilterOp::IS_NOT_NULL);
  for (const char* rejected : {"IS  NULL", " IS NULL", "IS NULL ", "ISNULL", "IS", "IS NOT", "IS\tNULL", "NOT NULL"}) {
    SCOPED_TRACE(rejected);
    EXPECT_FALSE(QueryParser::ParseFilterOp(rejected).has_value());
  }
}

TEST(QueryParserNullFilterTest, OperatorNamesAndValueRequirement) {
  EXPECT_EQ(FilterOpToString(FilterOp::IS_NULL), "IS NULL");
  EXPECT_EQ(FilterOpToString(FilterOp::IS_NOT_NULL), "IS NOT NULL");
  EXPECT_FALSE(FilterOpTakesValue(FilterOp::IS_NULL));
  EXPECT_FALSE(FilterOpTakesValue(FilterOp::IS_NOT_NULL));
  for (FilterOp op : {FilterOp::EQ, FilterOp::NE, FilterOp::GT, FilterOp::GTE, FilterOp::LT, FilterOp::LTE}) {
    EXPECT_TRUE(FilterOpTakesValue(op));
  }
}
