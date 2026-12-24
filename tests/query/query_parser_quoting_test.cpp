/**
 * @file query_parser_quoting_test.cpp
 * @brief Tests of quotes, escapes and the splitting into tokens
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

/**
 * @brief A quoted "not" after AND is the literal term, not the NOT clause.
 *
 * ParseAnd folds `AND NOT <term>` into a standalone NOT clause so the client
 * expression converter's exclusion syntax works, but that fold must not
 * fire when the token was quoted -- a client explicitly asking for the
 * literal word "not" must get an AND term, not an accidental exclusion of
 * whatever token follows.
 */
TEST(QueryParserTest, QuotedNotAfterAndIsALiteralTermNotTheNotClause) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles required AND "not")");

  ASSERT_TRUE(query.has_value()) << query.error().message();
  EXPECT_TRUE(query->not_terms.empty());
  ASSERT_EQ(query->and_terms.size(), 1U);
  EXPECT_EQ(query->and_terms.front(), "not");
}

/**
 * @brief A quoted clause keyword after a completed clause is a syntax
 * error, not a silently misdispatched clause.
 *
 * Once ParseAnd consumes its one term, the dispatch loop resumes matching
 * clause keywords; a quoted token here can never be valid clause syntax on
 * its own, but it must fail as an unrecognized token rather than being
 * misread as e.g. the FILTER clause because its text happens to match.
 */
TEST(QueryParserTest, QuotedClauseKeywordAfterCompletedClauseIsRejected) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles alpha AND beta "FILTER" col = val)");

  EXPECT_FALSE(query.has_value());
}

TEST(QueryParserTest, GetDecodesReversiblyEscapedPrimaryKey) {
  QueryParser parser;
  auto query = parser.Parse(R"(GET articles "a b\tc\x01")");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::GET);
  EXPECT_EQ(query->primary_key, std::string("a b\tc") + '\x01');
}

TEST(QueryParserTest, QuotedReservedWordsRemainLiteralSearchText) {
  const std::vector<std::string> reserved = {"FILTER", "AND",       "NOT",   "SORT",  "LIMIT",
                                             "OFFSET", "HIGHLIGHT", "FUZZY", "FACET", "ORDER"};
  for (const auto& word : reserved) {
    QueryParser parser;
    auto parsed = parser.Parse("SEARCH articles \"" + word + "\"");
    ASSERT_TRUE(parsed) << word << ": " << parsed.error().message();
    EXPECT_EQ(parsed->search_text, word);
    EXPECT_EQ(parsed->search_expression, "\"" + word + "\"");
    EXPECT_TRUE(parsed->and_terms.empty());
    EXPECT_TRUE(parsed->not_terms.empty());
    EXPECT_TRUE(parsed->filters.empty());
  }
}

TEST(QueryParserTest, QuotedBooleanWordDoesNotBecomeLegacyClause) {
  QueryParser parser;
  auto parsed = parser.Parse("SEARCH articles \"AND\" tutorial");
  ASSERT_TRUE(parsed) << parsed.error().message();
  EXPECT_EQ(parsed->search_text, "AND tutorial");
  EXPECT_EQ(parsed->search_expression, "\"AND\" tutorial");
  EXPECT_TRUE(parsed->and_terms.empty());
}

/**
 * @brief Test quoted string with double quotes
 */
TEST(QueryParserTest, QuotedStringDouble) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "hello world" LIMIT 10)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello world");
  EXPECT_EQ(query->limit, 10);
}

/**
 * @brief Test quoted string with single quotes
 */
TEST(QueryParserTest, QuotedStringSingle) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles 'hello world' LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello world");
  EXPECT_EQ(query->limit, 10);
}

/**
 * @brief Test quoted string with mixed quotes
 */
TEST(QueryParserTest, QuotedStringMixed) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "it's working" LIMIT 10)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "it's working");
}

TEST(QueryParserTest, QuotedBooleanKeywordPhrasePreservesBoundaryForAst) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "hello OR world" LIMIT 10)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "hello OR world");
  EXPECT_EQ(query->search_expression, R"("hello OR world")");
  EXPECT_EQ(query->limit, 10);
}

TEST(QueryParserTest, QuotedPhraseWithBooleanWordKeepsLiteralFlatText) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "rock and roll")");

  ASSERT_TRUE(query) << query.error().message();
  EXPECT_EQ(query->search_text, "rock and roll");
  EXPECT_EQ(query->search_expression, R"("rock and roll")");
}

/**
 * @brief Test unclosed double quote
 */
TEST(QueryParserTest, UnclosedDoubleQuote) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "hello world LIMIT 10)");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unclosed quote"), std::string::npos);
}

/**
 * @brief Test unclosed single quote
 */
TEST(QueryParserTest, UnclosedSingleQuote) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles 'hello world LIMIT 10");

  EXPECT_FALSE(query);
  EXPECT_NE(query.error().message().find("Unclosed quote"), std::string::npos);
}

/**
 * @brief Test escaped quote inside quoted string
 */
TEST(QueryParserTest, EscapedQuoteInString) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "hello \"world\"" LIMIT 10)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "hello \"world\"");
}

/**
 * @brief Test escaped backslash
 */
TEST(QueryParserTest, EscapedBackslash) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "hello\\world" LIMIT 10)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "hello\\world");
}

TEST(QueryParserTest, UnquotedBackslashesArePreservedLiterally) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles C:\path\to)");

  ASSERT_TRUE(query.has_value());
  EXPECT_EQ(query->search_text, R"(C:\path\to)");
  EXPECT_EQ(query->search_expression, R"(C:\path\to)");
}

/**
 * @brief Test empty quoted string
 */
TEST(QueryParserTest, EmptyQuotedString) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "" LIMIT 10)");

  // Empty quoted string results in UNKNOWN type due to missing args
  EXPECT_FALSE(query);
  EXPECT_FALSE(query.error().message().empty());
}

/**
 * @brief Test Japanese quoted string
 */
TEST(QueryParserTest, JapaneseQuotedString) {
  QueryParser parser;
  auto query = parser.Parse("SEARCH articles \"漫画 アニメ\" LIMIT 10");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "漫画 アニメ");
}

/**
 * @brief Test complex query with quoted string, AND, NOT, and FILTER
 */
TEST(QueryParserTest, ComplexQueryWithQuotesAndNot) {
  QueryParser parser;
  auto query = parser.Parse(R"(SEARCH articles "hello world" AND test NOT bad FILTER status = 1 LIMIT 50 OFFSET 100)");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->search_text, "hello world");
  EXPECT_EQ(query->and_terms.size(), 1);
  EXPECT_EQ(query->and_terms[0], "test");
  EXPECT_EQ(query->not_terms.size(), 1);
  EXPECT_EQ(query->not_terms[0], "bad");
  EXPECT_EQ(query->filters.size(), 1);
  EXPECT_EQ(query->limit, 50);
  EXPECT_EQ(query->offset, 100);
}

// =============================================================================
// Unicode whitespace tokenization tests
// =============================================================================

/**
 * @brief Test tokenization with full-width space (U+3000)
 */
TEST(QueryParserTest, TokenizeFullWidthSpace) {
  QueryParser parser;
  // U+3000 (Ideographic Space) = 0xE3 0x80 0x80
  auto query = parser.Parse("SEARCH articles hello\xE3\x80\x80world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  // Full-width space should separate tokens, so "hello" becomes search_text
  // and "world" may become an additional term depending on parser behavior
  // At minimum, the search text should not contain the raw full-width space bytes
  EXPECT_EQ(query->search_text, "hello world");
}

/**
 * @brief Test tokenization with No-Break Space (U+00A0)
 */
TEST(QueryParserTest, TokenizeNoBreakSpace) {
  QueryParser parser;
  // U+00A0 (No-Break Space) = 0xC2 0xA0
  auto query = parser.Parse("SEARCH articles hello\xC2\xA0world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello world");
}

/**
 * @brief Test tokenization with Em Space (U+2003)
 */
TEST(QueryParserTest, TokenizeEmSpace) {
  QueryParser parser;
  // U+2003 (Em Space) = 0xE2 0x80 0x83
  auto query = parser.Parse("SEARCH articles hello\xE2\x80\x83world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello world");
}

/**
 * @brief Test tokenization with Ogham Space Mark (U+1680)
 */
TEST(QueryParserTest, TokenizeOghamSpaceMark) {
  QueryParser parser;
  // U+1680 (Ogham Space Mark) = 0xE1 0x9A 0x80
  auto query = parser.Parse("SEARCH articles hello\xE1\x9A\x80world");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, QueryType::SEARCH);
  EXPECT_EQ(query->table, "articles");
  EXPECT_EQ(query->search_text, "hello world");
}
