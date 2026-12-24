/**
 * @file query_parser_parentheses_test.cpp
 * @brief Tests of parentheses in the search text
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "query/query_parser.h"
#include "query_parser_test_helpers.h"

using namespace mygramdb::query;
using namespace mygram::utils;

/**
 * @brief Test SORT with parenthesized search expression (no quotes needed!)
 *
 * The parser now tracks parentheses depth, so OR inside parentheses
 * is not interpreted as a keyword
 */
TEST(QueryParserTest, SearchWithParenthesesAndSort) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads (golang OR python) AND tutorial SORT DESC LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "threads");
  // Parenthesized expression is extracted as search_text
  EXPECT_EQ(query->search_text, "(golang OR python)");
  // AND after closing paren is recognized as keyword
  EXPECT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->and_terms[0], "tutorial");
  EXPECT_TRUE(query->order_by.has_value());
  EXPECT_EQ(query->order_by->order, SortOrder::DESC);
  EXPECT_TRUE(query->order_by->IsPrimaryKey());
  EXPECT_EQ(query->limit, 10);
}

/**
 * @brief Test COUNT with parentheses
 */
TEST(QueryParserTest, CountWithParentheses) {
  QueryParser parser;
  auto query = parser.Parse("COUNT threads (golang OR python) FILTER status = 1");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::COUNT);
  EXPECT_EQ(query->table, "threads");
  EXPECT_EQ(query->search_text, "(golang OR python)");
  EXPECT_EQ(query->filters.size(), 1);
}

// ============================================================================
// Syntax Error Tests
// ============================================================================

/**
 * @brief Test SEARCH with unclosed parenthesis
 */
TEST(QueryParserTest, SearchUnclosedParenthesis) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads (golang OR python LIMIT 10");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unclosed parenthesis"), std::string::npos);
}

/**
 * @brief Test SEARCH with unmatched closing parenthesis
 */
TEST(QueryParserTest, SearchUnmatchedClosingParenthesis) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads golang OR python) LIMIT 10");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unmatched closing parenthesis"), std::string::npos);
}

/**
 * @brief Test SEARCH with multiple unclosed parentheses
 */
TEST(QueryParserTest, SearchMultipleUnclosedParentheses) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads ((golang OR python) AND (rust ORDER BY id DESC");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unclosed parenthesis"), std::string::npos);
}

/**
 * @brief Test SEARCH with nested parentheses - one unclosed
 */
TEST(QueryParserTest, SearchNestedUnclosedParenthesis) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads ((golang OR python) AND rust LIMIT 10");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unclosed parenthesis"), std::string::npos);
}

/**
 * @brief Test SEARCH with quoted string containing unbalanced parentheses
 *
 * Quote provenance must keep the parenthesis literal rather than feeding it
 * into expression-balance validation.
 */
TEST(QueryParserTest, SearchQuotedParentheses) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH threads "hello (world" LIMIT 10)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->search_text, "hello (world");
  EXPECT_EQ(query->search_expression, "\"hello (world\"");
  EXPECT_TRUE(query->limit_explicit);
}

/**
 * @brief Test SEARCH where a quoted phrase ends with an opening parenthesis
 *
 * The space-eliding heuristic applies to grammar parentheses only, so a literal
 * '(' at the end of a phrase must not swallow the space before the next token.
 */
TEST(QueryParserTest, SearchQuotedPhraseEndingWithOpenParenKeepsFollowingSpace) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH threads "ends with (" more)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->search_text, "ends with ( more");
}

/**
 * @brief Test SEARCH where a quoted phrase starts with a closing parenthesis
 */
TEST(QueryParserTest, SearchQuotedPhraseStartingWithCloseParenKeepsPrecedingSpace) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH threads more ") starts with")");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->search_text, "more ) starts with");
}

/**
 * @brief Test COUNT with unclosed parenthesis
 */
TEST(QueryParserTest, CountUnclosedParenthesis) {
  QueryParser parser;
  auto query = parser.Parse("COUNT threads (golang OR python");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unclosed parenthesis"), std::string::npos);
}

/**
 * @brief Test COUNT with unmatched closing parenthesis
 */
TEST(QueryParserTest, CountUnmatchedClosingParenthesis) {
  QueryParser parser;
  auto query = parser.Parse("COUNT threads golang OR python)");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unmatched closing parenthesis"), std::string::npos);
}

/**
 * @brief Test SEARCH with complex nested parentheses - properly balanced
 */
TEST(QueryParserTest, SearchComplexNestedParenthesesBalanced) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH threads ((golang OR python) AND (rust OR cpp)) LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "((golang OR python) AND (rust OR cpp))");
}

// =============================================================================
// CountParensInToken (detail namespace) tests
// =============================================================================

/**
 * @brief Test CountParensInToken with no parentheses
 */
TEST(CountParensInTokenTest, NoParentheses) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("hello");
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken with empty string
 */
TEST(CountParensInTokenTest, EmptyString) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("");
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken with simple balanced parentheses
 */
TEST(CountParensInTokenTest, SimpleBalanced) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("(hello)");
  EXPECT_EQ(open, 1);
  EXPECT_EQ(close, 1);
}

/**
 * @brief Test CountParensInToken with nested parentheses
 */
TEST(CountParensInTokenTest, NestedParentheses) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("((a))");
  EXPECT_EQ(open, 2);
  EXPECT_EQ(close, 2);
}

/**
 * @brief Test CountParensInToken ignores parentheses inside double quotes
 */
TEST(CountParensInTokenTest, DoubleQuotedParensIgnored) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("\"(hello)\"");
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken ignores parentheses inside single quotes
 */
TEST(CountParensInTokenTest, SingleQuotedParensIgnored) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("'(hello)'");
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken with mixed quoted and unquoted parentheses
 */
TEST(CountParensInTokenTest, MixedQuotedAndUnquoted) {
  // ( outside quote, ")" inside quote, "(" inside quote, then bare (
  auto [open, close] = mygramdb::query::detail::CountParensInToken("(\")(\"(");
  EXPECT_EQ(open, 2);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken with double-backslash before quote
 */
TEST(CountParensInTokenTest, DoubleBackslashBeforeQuote) {
  // \\\\" means backslash is escaped, quote should toggle
  // Input: \\"( — the \\ is an escaped backslash, " starts a quote, ( is inside
  // Actually, token = R"(\\\"()" with double backslash before quote means
  // the backslash is escaped and the quote IS significant
  auto [open, close] = mygramdb::query::detail::CountParensInToken(R"(\\"()");
  // \\ = escaped backslash, " = opens quote, ( = inside quote, no open parens counted
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken with only open parentheses
 */
TEST(CountParensInTokenTest, OnlyOpenParens) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("((");
  EXPECT_EQ(open, 2);
  EXPECT_EQ(close, 0);
}

/**
 * @brief Test CountParensInToken with only close parentheses
 */
TEST(CountParensInTokenTest, OnlyCloseParens) {
  auto [open, close] = mygramdb::query::detail::CountParensInToken("))");
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 2);
}

/**
 * @brief Test CountParensInToken with escaped quotes (backslash does not end quote)
 */
TEST(CountParensInTokenTest, EscapedQuoteDoesNotEndQuoteState) {
  // "\\\"(" - the \" is escaped, so the quote is not closed; ( is still inside quotes
  auto [open, close] = mygramdb::query::detail::CountParensInToken("\"\\\"(\"");
  EXPECT_EQ(open, 0);
  EXPECT_EQ(close, 0);
}

TEST(QueryParserTest, FilterValueParenthesesAreNotTreatedAsSearchExpressionSyntax) {
  QueryParser parser;

  auto closing = parser.Parse("SEARCH t hello FILTER title = smile:)");
  ASSERT_TRUE(closing.has_value()) << closing.error().message();
  ASSERT_EQ(closing->filters.size(), 1u);
  EXPECT_EQ(closing->filters[0].value, "smile:)");

  auto opening = parser.Parse("SEARCH t hello FILTER title = smile:(");
  ASSERT_TRUE(opening.has_value()) << opening.error().message();
  ASSERT_EQ(opening->filters.size(), 1u);
  EXPECT_EQ(opening->filters[0].value, "smile:(");
}

// A group starts with a token that begins with an unquoted parenthesis; "main()" is an ordinary term.
TEST(QueryParserTest, ParenthesisInsideATermIsNotAGroupedOperand) {
  const Query call = ParseOk("SEARCH t printf AND main()");
  EXPECT_EQ(call.search_text, "printf");
  EXPECT_EQ(call.and_terms, (std::vector<std::string>{"main()"}));

  const Query argument = ParseOk("SEARCH t b NOT f(x)");
  EXPECT_EQ(argument.search_text, "b");
  EXPECT_EQ(argument.not_terms, (std::vector<std::string>{"f(x)"}));

  const Query group = ParseOk("SEARCH t b AND (f OR x)");
  EXPECT_EQ(group.search_text, "b AND (f OR x)");
  EXPECT_TRUE(group.and_terms.empty());
}
