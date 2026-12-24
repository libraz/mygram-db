/**
 * @file query_parser_filter_test.cpp
 * @brief Tests of the FILTER clause
 */

#include <gtest/gtest.h>

#include <string>

#include "query/query_parser.h"
#include "query_parser_test_helpers.h"

using namespace mygramdb::query;
using namespace mygram::utils;

/**
 * @brief Test SEARCH with filter
 */
TEST(QueryParserTest, SearchWithFilter) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].op, FilterOp::EQ);
  EXPECT_EQ(query->filters[0].value, "1");
}

TEST(QueryParserTest, SearchRespectsFilterContributionToLength) {
  QueryParser parser;
  std::string filter_value(150, 'b');
  auto query = parser.Parse("SEARCH articles short FILTER status = " + filter_value);

  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryTooLong);
}

/**
 * @brief Test COUNT with filter
 */
TEST(QueryParserTest, CountWithFilter) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].op, FilterOp::EQ);
}

/**
 * @brief Test filter operators
 */
TEST(QueryParserTest, FilterOperators) {
  QueryParser parser;

  // EQ
  auto query1 = parser.Parse("SEARCH articles hello FILTER status = 1");
  ASSERT_TRUE(query1);
  EXPECT_EQ(query1->filters[0].op, FilterOp::EQ);

  // NE
  auto query2 = parser.Parse("SEARCH articles hello FILTER status != 1");
  ASSERT_TRUE(query2);
  EXPECT_EQ(query2->filters[0].op, FilterOp::NE);

  // SQL-style NE
  auto query2b = parser.Parse("SEARCH articles hello FILTER status <> 1");
  ASSERT_TRUE(query2b);
  EXPECT_EQ(query2b->filters[0].op, FilterOp::NE);

  // GT
  auto query3 = parser.Parse("SEARCH articles hello FILTER status > 1");
  ASSERT_TRUE(query3);
  EXPECT_EQ(query3->filters[0].op, FilterOp::GT);

  // GTE
  auto query4 = parser.Parse("SEARCH articles hello FILTER status >= 1");
  ASSERT_TRUE(query4);
  EXPECT_EQ(query4->filters[0].op, FilterOp::GTE);

  // LT
  auto query5 = parser.Parse("SEARCH articles hello FILTER status < 1");
  ASSERT_TRUE(query5);
  EXPECT_EQ(query5->filters[0].op, FilterOp::LT);

  // LTE
  auto query6 = parser.Parse("SEARCH articles hello FILTER status <= 1");
  ASSERT_TRUE(query6);
  EXPECT_EQ(query6->filters[0].op, FilterOp::LTE);
}

TEST(QueryParserTest, FilterOpToStringUsesCanonicalOperators) {
  EXPECT_EQ(FilterOpToString(FilterOp::EQ), "=");
  EXPECT_EQ(FilterOpToString(FilterOp::NE), "!=");
  EXPECT_EQ(FilterOpToString(FilterOp::GT), ">");
  EXPECT_EQ(FilterOpToString(FilterOp::GTE), ">=");
  EXPECT_EQ(FilterOpToString(FilterOp::LT), "<");
  EXPECT_EQ(FilterOpToString(FilterOp::LTE), "<=");
}

TEST(QueryParserTest, FilterWithoutSpacesEquals) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status=1");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
  EXPECT_EQ(query->filters[0].op, FilterOp::EQ);
  EXPECT_EQ(query->filters[0].value, "1");
}

TEST(QueryParserTest, FilterWithoutSpacesNotEqualSqlStylePreservesColumnCase) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER createdAt<>100");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "createdAt");
  EXPECT_EQ(query->filters[0].op, FilterOp::NE);
  EXPECT_EQ(query->filters[0].value, "100");
}

TEST(QueryParserTest, FilterPreservesColumnCase) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER createdAt >= 100");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "createdAt");
  EXPECT_EQ(query->filters[0].op, FilterOp::GTE);
  EXPECT_EQ(query->filters[0].value, "100");
}

TEST(QueryParserTest, FilterWithoutSpacesGreaterEqual) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER score>=42");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "score");
  EXPECT_EQ(query->filters[0].op, FilterOp::GTE);
  EXPECT_EQ(query->filters[0].value, "42");
}

TEST(QueryParserTest, FilterAttachedOperatorWithSeparateValue) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status= 1");

  ASSERT_TRUE(query);
  ASSERT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].value, "1");
}

/**
 * @brief Test invalid filter format
 */
TEST(QueryParserTest, InvalidFilterFormat) {
  QueryParser parser;

  auto query1 = parser.Parse("SEARCH articles hello FILTER status");
  EXPECT_FALSE(query1);

  auto query2 = parser.Parse("SEARCH articles hello FILTER status =");
  EXPECT_FALSE(query2);
}

/**
 * @brief Test invalid filter operator
 */
TEST(QueryParserTest, InvalidFilterOperator) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status ~~ 1");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("operator"), std::string::npos);
}

TEST(QueryParserTest, InvalidCompoundFilterRejectsOperatorPrefixedValue) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello FILTER price=>5");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidFilter);
}

TEST(QueryParserTest, FilterRejectsOperatorPrefixedValueWhenSeparated) {
  QueryParser parser;

  auto query = parser.Parse("SEARCH articles hello FILTER price = >5");
  EXPECT_FALSE(query);
  EXPECT_EQ(query.error().code(), ErrorCode::kQueryInvalidFilter);
}

/**
 * @brief Test SEARCH with NOT and FILTER
 */
TEST(QueryParserTest, SearchWithNotAndFilter) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello NOT world FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "world");
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->filters[0].column, "status");
}

/**
 * @brief Test COUNT with NOT and FILTER
 */
TEST(QueryParserTest, CountWithNotAndFilter) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello NOT world FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->filters.size(), 1);
}

TEST(QueryParserTest, FilterColumnNameTooLong) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Disable query length limit for this test
  std::string long_column(129, 'x');
  auto query = parser.Parse("SEARCH articles hello FILTER " + long_column + " = 1");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Invalid filter column"), std::string::npos);
}

TEST(QueryParserTest, FilterValueTooLong) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Disable query length limit for this test
  std::string long_value(1025, 'y');
  auto query = parser.Parse("SEARCH articles hello FILTER status = " + long_value);

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("value exceeds maximum length"), std::string::npos);
}

TEST(QueryParserTest, OperatorPrefixedFilterValueIsNamedInEveryForm) {
  const std::string message = "FILTER value must not start with an operator character";
  ExpectParseError("SEARCH t term FILTER price=>5", ErrorCode::kQueryInvalidFilter, message);
  ExpectParseError("SEARCH t term FILTER a==5", ErrorCode::kQueryInvalidFilter, message);
  ExpectParseError("SEARCH t term FILTER price= >5", ErrorCode::kQueryInvalidFilter, message);
  ExpectParseError("SEARCH t term FILTER price = >5", ErrorCode::kQueryInvalidFilter, message);
}
