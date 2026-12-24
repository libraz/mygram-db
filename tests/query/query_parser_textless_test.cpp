/**
 * @file query_parser_textless_test.cpp
 * @brief Tests of SEARCH and COUNT without search text
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "query/query_parser.h"
#include "query_parser_test_helpers.h"

using namespace mygramdb::query;
using namespace mygram::utils;

// =============================================================================
// SEARCH and COUNT without search text
// =============================================================================

TEST(QueryParserTextlessTest, TableAloneSelectsEveryRow) {
  for (const std::string command : {"SEARCH", "COUNT"}) {
    const auto query = ParseOk(command + " t");
    EXPECT_EQ(query.type, command == "SEARCH" ? QueryType::SEARCH : QueryType::COUNT);
    EXPECT_EQ(query.table, "t");
    EXPECT_TRUE(query.search_text.empty());
    EXPECT_TRUE(query.and_terms.empty());
    EXPECT_TRUE(query.not_terms.empty());
    EXPECT_TRUE(query.filters.empty());
  }
}

TEST(QueryParserTextlessTest, ClientWireStringsParse) {
  auto listing = ParseOk("SEARCH t FILTER status = active SORT ASC LIMIT 40,20");
  EXPECT_TRUE(listing.search_text.empty());
  ASSERT_EQ(listing.filters.size(), 1U);
  EXPECT_EQ(listing.filters[0].column, "status");
  ASSERT_TRUE(listing.order_by.has_value());
  EXPECT_TRUE(listing.order_by->IsPrimaryKey());
  EXPECT_EQ(listing.order_by->order, SortOrder::ASC);
  EXPECT_EQ(listing.offset, 40U);
  EXPECT_EQ(listing.limit, 20U);

  auto and_only = ParseOk("SEARCH t AND a AND b");
  EXPECT_TRUE(and_only.search_text.empty());
  EXPECT_EQ(and_only.and_terms, (std::vector<std::string>{"a", "b"}));

  auto and_not = ParseOk("SEARCH t AND a NOT x");
  EXPECT_TRUE(and_not.search_text.empty());
  EXPECT_EQ(and_not.and_terms, (std::vector<std::string>{"a"}));
  EXPECT_EQ(and_not.not_terms, (std::vector<std::string>{"x"}));

  // A leading NOT is a boolean expression, not a NOT clause.
  auto leading_not = ParseOk("SEARCH t NOT x");
  EXPECT_EQ(leading_not.search_text, "NOT x");
  EXPECT_TRUE(leading_not.not_terms.empty());

  auto count_not = ParseOk("COUNT t NOT spam FILTER score < 3");
  EXPECT_EQ(count_not.search_text, "NOT spam");
  ASSERT_EQ(count_not.filters.size(), 1U);
  EXPECT_EQ(count_not.filters[0].op, FilterOp::LT);

  auto count_null = ParseOk("COUNT t FILTER cid IS NULL");
  EXPECT_TRUE(count_null.search_text.empty());
  ASSERT_EQ(count_null.filters.size(), 1U);
  EXPECT_EQ(count_null.filters[0].op, FilterOp::IS_NULL);

  auto filter_then_not = ParseOk("SEARCH t FILTER a = 1 NOT x");
  EXPECT_TRUE(filter_then_not.search_text.empty());
  EXPECT_EQ(filter_then_not.not_terms, (std::vector<std::string>{"x"}));
}

TEST(QueryParserTextlessTest, BoundaryInputsKeepTheirMeaning) {
  ExpectParseError("SEARCH t \"\"", ErrorCode::kQuerySyntaxError, "SEARCH requires non-empty search text");
  ExpectParseError("COUNT t \"\"", ErrorCode::kQuerySyntaxError, "COUNT requires non-empty search text");
  EXPECT_EQ(ParseOk("SEARCH t \" \"").search_text, " ");
  EXPECT_EQ(ParseOk("SEARCH t *").search_text, "*");
  EXPECT_EQ(ParseOk("SEARCH t a").search_text, "a");
  EXPECT_EQ(ParseOk("SEARCH t (a OR b)").search_text, "(a OR b)");
  ExpectParseError("SEARCH t AND", ErrorCode::kQuerySyntaxError, "AND requires a term");
  ExpectParseError("SEARCH t FACET", ErrorCode::kQuerySyntaxError, "Unknown keyword: FACET");
  ExpectParseError("SEARCH t FILTER", ErrorCode::kQueryInvalidFilter, "FILTER requires column, operator, and value");
  ExpectParseError("SEARCH t LIMIT", ErrorCode::kQueryInvalidLimit, "LIMIT requires a number or offset,count");
  ExpectParseError("SEARCH t SORT", ErrorCode::kQueryInvalidSort, "SORT requires a column name or ASC/DESC");
  ExpectParseError("COUNT t LIMIT 5", ErrorCode::kQuerySyntaxError, "COUNT only supports AND, NOT and FILTER clauses");
  ExpectParseError("COUNT t SORT id", ErrorCode::kQuerySyntaxError,
                   "COUNT does not support SORT clause. Use SEARCH if you need sorted results.");
}

TEST(QueryParserTextlessTest, ClausesNeedingSearchTextAreRefusedInOrder) {
  const std::string highlight = "HIGHLIGHT requires search text";
  const std::string fuzzy = "FUZZY requires search text";
  const std::string score = "SORT _score requires search text";
  ExpectParseError("SEARCH t HIGHLIGHT", ErrorCode::kQuerySyntaxError, highlight);
  ExpectParseError("SEARCH t FUZZY", ErrorCode::kQuerySyntaxError, fuzzy);
  ExpectParseError("SEARCH t SORT _score DESC", ErrorCode::kQueryInvalidSort, score);
  ExpectParseError("SEARCH t SORT _score DESC FUZZY 1 HIGHLIGHT", ErrorCode::kQuerySyntaxError, highlight);
  ExpectParseError("SEARCH t FUZZY HIGHLIGHT", ErrorCode::kQuerySyntaxError, highlight);
  ExpectParseError("SEARCH t SORT _score HIGHLIGHT", ErrorCode::kQuerySyntaxError, highlight);
  ExpectParseError("SEARCH t SORT _score FUZZY", ErrorCode::kQuerySyntaxError, fuzzy);
  // Ahead of the term-count and limit checks.
  std::string many_not_terms = "SEARCH t HIGHLIGHT";
  for (size_t i = 0; i <= QueryParser::kMaxTermCount; ++i) {
    many_not_terms += " NOT n" + std::to_string(i);
  }
  ExpectParseError(many_not_terms, ErrorCode::kQuerySyntaxError, highlight);
  ExpectParseError("SEARCH t FUZZY LIMIT 1001", ErrorCode::kQuerySyntaxError, fuzzy);
  // With search text, or AND terms standing in for it, the clauses are accepted.
  EXPECT_TRUE(ParseOk("SEARCH t AND a HIGHLIGHT FUZZY SORT _score").highlight.has_value());
  EXPECT_TRUE(ParseOk("SEARCH t a HIGHLIGHT FUZZY SORT _score").fuzzy_max_distance.has_value());
}
