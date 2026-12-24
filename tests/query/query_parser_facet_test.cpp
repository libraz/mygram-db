/**
 * @file query_parser_facet_test.cpp
 * @brief Tests of the FACET command
 */

#include <gtest/gtest.h>

#include <string>

#include "config/config.h"
#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

// ============================================================
// FACET command tests
// ============================================================

TEST(QueryParserFacetTest, FacetBasic) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->table, "t");
  EXPECT_EQ(result->facet_column, "column");
  EXPECT_TRUE(result->search_text.empty());
}

TEST(QueryParserFacetTest, FacetPreservesColumnCase) {
  QueryParser parser;
  auto result = parser.Parse("FACET t categoryName");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->facet_column, "categoryName");
}

TEST(QueryParserFacetTest, FacetWithSearch) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column \"hello\"");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->table, "t");
  EXPECT_EQ(result->facet_column, "column");
  EXPECT_EQ(result->search_text, "hello");
}

TEST(QueryParserFacetTest, FacetWithFilter) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column FILTER status = active");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->facet_column, "column");
  EXPECT_EQ(result->filters.size(), 1);
  EXPECT_EQ(result->filters[0].column, "status");
  EXPECT_EQ(result->filters[0].op, FilterOp::EQ);
  EXPECT_EQ(result->filters[0].value, "active");
}

TEST(QueryParserFacetTest, FacetWithLimit) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column LIMIT 5");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->limit, 5);
  EXPECT_TRUE(result->limit_explicit);
}

TEST(QueryParserFacetTest, FacetRejectsNonAsciiColumn) {
  QueryParser parser;
  auto result = parser.Parse("FACET t 状態");

  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Invalid facet column"), std::string::npos);
}

TEST(QueryParserFacetTest, FacetRejectsLimitAboveMaximum) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column LIMIT " + std::to_string(mygramdb::config::defaults::kMaxLimit + 1));

  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("LIMIT exceeds maximum"), std::string::npos);
}

TEST(QueryParserFacetTest, FacetMissingColumn) {
  QueryParser parser;
  auto result = parser.Parse("FACET t");
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserFacetTest, FacetMissingTable) {
  QueryParser parser;
  auto result = parser.Parse("FACET");
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserFacetTest, FacetWithSearchAndFilter) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column \"hello\" FILTER status = active LIMIT 10");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->table, "t");
  EXPECT_EQ(result->facet_column, "column");
  EXPECT_EQ(result->search_text, "hello");
  EXPECT_EQ(result->filters.size(), 1);
  EXPECT_EQ(result->filters[0].column, "status");
  EXPECT_EQ(result->filters[0].value, "active");
  EXPECT_EQ(result->limit, 10);
  EXPECT_TRUE(result->limit_explicit);
}

TEST(QueryParserFacetTest, FacetWithAndNot) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column \"hello\" AND \"world\" NOT \"bad\"");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->search_text, "hello");
  EXPECT_EQ(result->and_terms.size(), 1);
  EXPECT_EQ(result->and_terms[0], "world");
  EXPECT_EQ(result->not_terms.size(), 1);
  EXPECT_EQ(result->not_terms[0], "bad");
}

TEST(QueryParserFacetTest, FacetWithTopLevelOrKeepsBooleanExpressionInSearchText) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column hello OR world FILTER status = active");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->type, QueryType::FACET);
  EXPECT_EQ(result->search_text, "hello OR world");
  ASSERT_EQ(result->filters.size(), 1);
  EXPECT_EQ(result->filters[0].column, "status");
  EXPECT_EQ(result->filters[0].value, "active");
}

TEST(QueryParserFacetTest, FacetOrderByReturnsSortHint) {
  QueryParser parser;
  auto result = parser.Parse("FACET t column hello ORDER BY created_at");
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Use SORT instead"), std::string::npos);
}

// DESIGN-2: facet_column length validation
TEST(QueryParserFacetTest, FacetColumnNameTooLong) {
  QueryParser parser;
  std::string long_name(200, 'x');
  auto result = parser.Parse("FACET t " + long_name);
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Invalid facet column"), std::string::npos);
}
