/**
 * @file query_parser_sort_test.cpp
 * @brief Tests of the SORT clause
 */

#include <gtest/gtest.h>

#include <string>

#include "query/query_parser.h"
#include "query_parser_test_helpers.h"

using namespace mygramdb::query;
using namespace mygram::utils;

// SORT Tests (formerly ORDER BY)
TEST(QueryParserTest, SearchWithSortDesc) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at DESC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "created_at");
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
  EXPECT_EQ(query->limit, 10);
}

TEST(QueryParserTest, SearchWithSortPreservesColumnCase) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT createdAt DESC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "createdAt");
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
}

TEST(QueryParserTest, SearchWithSortAsc) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at ASC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "created_at");
  EXPECT_EQ(query->order_by->order, SortOrder::ASC);
}

TEST(QueryParserTest, SearchWithSortDefaultDesc) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "created_at");
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);  // Default
}

TEST(QueryParserTest, SearchWithSortByColumn) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT BY created_at ASC");

  ASSERT_TRUE(query.has_value());
  ASSERT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "created_at");
  EXPECT_EQ(query->order_by->order, SortOrder::ASC);
}

TEST(QueryParserTest, SearchRejectsSortByWithoutColumn) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT BY");

  EXPECT_FALSE(query.has_value());
  EXPECT_NE(query.error().message().find("SORT BY requires a column name"), std::string::npos);
}

TEST(QueryParserTest, SearchWithSortPrimaryKey) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT id DESC");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "id");
  EXPECT_FALSE(query->order_by->IsPrimaryKey());  // id is a column name, not empty
}

TEST(QueryParserTest, SearchWithSortCaseInsensitive) {
  QueryParser parser;
  auto query1 = parser.Parse("SEARCH articles hello sort created_at asc");
  auto query2 = parser.Parse("SEARCH articles hello SoRt score DeSc");

  ASSERT_TRUE(query1);
  EXPECT_EQ(query1->type, QueryType::SEARCH);
  EXPECT_TRUE(query1->order_by.has_value());
  EXPECT_EQ(query1->order_by->order, SortOrder::ASC);

  ASSERT_TRUE(query2);
  EXPECT_EQ(query2->type, QueryType::SEARCH);
  EXPECT_TRUE(query2->order_by.has_value());
  EXPECT_EQ(query2->order_by->order, SortOrder::DESC);
}

TEST(QueryParserTest, SearchWithSortAndFilter) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status = published SORT created_at DESC LIMIT 20");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "created_at");
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
  EXPECT_EQ(query->limit, 20);
}

TEST(QueryParserTest, SearchComplexWithSort) {
  QueryParser parser;
  auto query = parser.Parse(
      "SEARCH articles golang AND tutorial NOT beginner FILTER status = 1 SORT score DESC "
      "LIMIT 10 OFFSET 20");

  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "golang");
  EXPECT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "score");
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
  EXPECT_EQ(query->limit, 10);
  EXPECT_EQ(query->offset, 20);
}

TEST(QueryParserTest, SortWithoutColumn) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("column name"), std::string::npos);
}

/**
 * @brief Test SORT ASC shorthand (primary key)
 */
TEST(QueryParserTest, SearchWithSortAscShorthand) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT ASC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello");
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "");  // Empty = primary key
  EXPECT_TRUE(query->order_by->IsPrimaryKey());
  EXPECT_EQ(query->order_by->order, SortOrder::ASC);
  EXPECT_EQ(query->limit, 10);
}

/**
 * @brief Test SORT DESC shorthand (primary key)
 */
TEST(QueryParserTest, SearchWithSortDescShorthand) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT DESC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "");  // Empty = primary key
  EXPECT_TRUE(query->order_by->IsPrimaryKey());
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
}

/**
 * @brief Test SORT DESC shorthand with filters
 */
TEST(QueryParserTest, SearchWithSortDescShorthandAndFilter) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello FILTER status = 1 SORT DESC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_TRUE(query->order_by->IsPrimaryKey());
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
}

TEST(QueryParserTest, SearchWithoutSort) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_FALSE(query->order_by.has_value());  // No SORT specified
}

TEST(QueryParserTest, SearchWithTopLevelOrAndSort) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads golang OR python SORT DESC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "threads");
  EXPECT_EQ(query->search_text, "golang OR python");
  EXPECT_TRUE(query->and_terms.empty());
  EXPECT_TRUE(query->not_terms.empty());
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
  EXPECT_EQ(query->limit, 10);
}

/**
 * @brief Test SORT with nested parentheses and quoted phrase
 */
TEST(QueryParserTest, SearchWithComplexExpressionAndSort) {
  QueryParser parser;
  auto query =
      parser.Parse(R"(SEARCH posts ((mysql OR postgresql) AND "hello world") NOT sqlite SORT score ASC LIMIT 20)");

  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "posts");
  // The entire complex expression up to NOT (quotes are removed by tokenizer)
  EXPECT_EQ(query->search_text, "((mysql OR postgresql) AND hello world)");
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "sqlite");
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->column, "score");
  EXPECT_EQ(query->order_by->order, SortOrder::ASC);
  EXPECT_EQ(query->limit, 20);
}

/**
 * @brief Test ORDER BY is rejected with helpful error message
 */
TEST(QueryParserTest, OrderByRejectedWithHelpfulError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello ORDER BY created_at DESC");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("ORDER BY is not supported"), std::string::npos);
  EXPECT_NE(query.error().message().find("Use SORT instead"), std::string::npos);
}

/**
 * @brief Test COUNT with ORDER BY (should suggest SORT)
 */
TEST(QueryParserTest, CountWithOrderByError) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello ORDER BY created_at");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("ORDER BY is not supported"), std::string::npos);
  EXPECT_NE(query.error().message().find("Use SORT instead"), std::string::npos);
}

/**
 * @brief Test COUNT with SORT (should clarify not supported)
 */
TEST(QueryParserTest, CountWithSortError) {
  QueryParser parser;
  auto query = parser.Parse("COUNT articles hello SORT created_at");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("COUNT does not support SORT"), std::string::npos);
  EXPECT_NE(query.error().message().find("Use SEARCH"), std::string::npos);
}

/**
 * @brief Test SORT with comma-separated columns
 */
TEST(QueryParserTest, SortMultipleColumnsCommaError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at,updated_at");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Multiple column sorting is not supported"), std::string::npos);
}

/**
 * @brief Test SORT with multiple columns (SORT col1 ASC col2 DESC)
 */
TEST(QueryParserTest, SortMultipleColumnsSpacedError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at ASC updated_at DESC");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Multiple column sorting is not supported"), std::string::npos);
}

/**
 * @brief Test SORT with multiple columns without order
 */
TEST(QueryParserTest, SortMultipleColumnsNoOrderError) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at updated_at");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Multiple column sorting is not supported"), std::string::npos);
}

TEST(QueryParserTest, SortAllowsLowercaseFollowingClauseKeyword) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles hello SORT created_at DESC highlight");

  ASSERT_TRUE(query) << query.error().message();
  ASSERT_TRUE(query->order_by.has_value());
  EXPECT_TRUE(query->highlight.has_value());
}

TEST(QueryParserTest, SearchRejectsNonAsciiFilterAndSortColumns) {
  QueryParser parser;

  auto filter = parser.Parse("SEARCH articles hello FILTER 状態 = active");
  EXPECT_FALSE(filter.has_value());
  EXPECT_NE(filter.error().message().find("Invalid filter column"), std::string::npos);

  auto sort = parser.Parse("SEARCH articles hello SORT 状態");
  EXPECT_FALSE(sort.has_value());
  EXPECT_NE(sort.error().message().find("Invalid sort column"), std::string::npos);
}

TEST(QueryParserTest, QuotedSortKeywordsNameColumns) {
  EXPECT_EQ(ParseOk("SEARCH t term SORT \"desc\"").order_by->column, "desc");
  EXPECT_EQ(ParseOk("SEARCH t term SORT \"by\" ASC").order_by->column, "by");
  const Query both = ParseOk("SEARCH t term SORT BY \"asc\" ASC");
  EXPECT_EQ(both.order_by->column, "asc");
  EXPECT_EQ(both.order_by->order, SortOrder::ASC);
  EXPECT_TRUE(ParseOk("SEARCH t term SORT desc").order_by->column.empty());
  ExpectParseError("SEARCH t term SORT price \"asc\"", ErrorCode::kQueryInvalidSort,
                   "Multiple column sorting is not supported. Hint: Sort by a single column only. Use "
                   "application-level sorting for complex requirements.");
}
