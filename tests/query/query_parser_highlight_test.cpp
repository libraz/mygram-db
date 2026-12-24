/**
 * @file query_parser_highlight_test.cpp
 * @brief Tests of the HIGHLIGHT clause
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "query/query_parser.h"

using namespace mygramdb::query;
using namespace mygram::utils;

// ============================================================
// HIGHLIGHT clause tests
// ============================================================

TEST(QueryParserHighlightTest, HighlightBasic) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->highlight->open_tag, "<em>");
  EXPECT_EQ(result->highlight->close_tag, "</em>");
  EXPECT_EQ(result->highlight->snippet_length, 100);
  EXPECT_EQ(result->highlight->max_fragments, 3);
}

TEST(QueryParserHighlightTest, HighlightWithCustomTags) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT TAG <b> </b>");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->highlight->open_tag, "<b>");
  EXPECT_EQ(result->highlight->close_tag, "</b>");
}

TEST(QueryParserHighlightTest, HighlightWithSnippetLen) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT SNIPPET_LEN 200");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->highlight->snippet_length, 200);
}

TEST(QueryParserHighlightTest, HighlightWithMaxFragments) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT MAX_FRAGMENTS 5");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->highlight->max_fragments, 5);
}

TEST(QueryParserHighlightTest, HighlightWithAllOptions) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT TAG <mark> </mark> SNIPPET_LEN 50 MAX_FRAGMENTS 2");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->highlight->open_tag, "<mark>");
  EXPECT_EQ(result->highlight->close_tag, "</mark>");
  EXPECT_EQ(result->highlight->snippet_length, 50);
  EXPECT_EQ(result->highlight->max_fragments, 2);
}

TEST(QueryParserHighlightTest, HighlightWithOtherClauses) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello AND world HIGHLIGHT LIMIT 10");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->and_terms.size(), 1);
  EXPECT_EQ(result->and_terms[0], "world");
  EXPECT_EQ(result->limit, 10);
}

TEST(QueryParserHighlightTest, HighlightAfterSort) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello SORT _score DESC HIGHLIGHT");
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->highlight.has_value());
  EXPECT_TRUE(result->order_by.has_value());
  EXPECT_TRUE(result->order_by->IsScoreSort());
}

TEST(QueryParserHighlightTest, NoHighlightByDefault) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello");
  ASSERT_TRUE(result.has_value());
  EXPECT_FALSE(result->highlight.has_value());
}

TEST(QueryParserHighlightTest, HighlightInvalidSnippetLen) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT SNIPPET_LEN 0");
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserHighlightTest, HighlightInvalidMaxFragments) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT MAX_FRAGMENTS 0");
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserHighlightTest, HighlightTagMissingArgs) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT TAG <b>");
  EXPECT_FALSE(result.has_value());
}

TEST(QueryParserHighlightTest, HighlightTagAcceptsMaximumLength) {
  QueryParser parser;
  parser.SetMaxQueryLength(0);  // Isolate the per-tag boundary from the total expression limit.
  const std::string maximum_length_tag(QueryParser::kMaxHighlightTagLength, 'a');
  const auto result =
      parser.Parse("SEARCH articles hello HIGHLIGHT TAG " + maximum_length_tag + " " + maximum_length_tag);
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->highlight.has_value());
  EXPECT_EQ(result->highlight->open_tag, maximum_length_tag);
  EXPECT_EQ(result->highlight->close_tag, maximum_length_tag);
}

TEST(QueryParserHighlightTest, HighlightTagRejectsOversizedOpenOrCloseTag) {
  QueryParser parser;
  const std::string oversized_tag(QueryParser::kMaxHighlightTagLength + 1, 'a');

  const auto oversized_open = parser.Parse("SEARCH articles hello HIGHLIGHT TAG " + oversized_tag + " </b>");
  EXPECT_FALSE(oversized_open.has_value());
  EXPECT_NE(oversized_open.error().message().find("open tag"), std::string::npos);

  const auto oversized_close = parser.Parse("SEARCH articles hello HIGHLIGHT TAG <b> " + oversized_tag);
  EXPECT_FALSE(oversized_close.has_value());
  EXPECT_NE(oversized_close.error().message().find("close tag"), std::string::npos);
}

/**
 * @test HIGHLIGHT SNIPPET_LEN with floating point value is rejected
 *
 * std::from_chars requires the entire string to be a valid integer.
 * "10.5" is not a valid uint32_t, so it is rejected with an error.
 */
TEST(QueryParserHighlightTest, HighlightSnippetLenRejectsFloat) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT SNIPPET_LEN 10.5");
  EXPECT_FALSE(result.has_value());
}

/**
 * @test HIGHLIGHT MAX_FRAGMENTS with floating point value is rejected
 */
TEST(QueryParserHighlightTest, HighlightMaxFragmentsRejectsFloat) {
  QueryParser parser;
  auto result = parser.Parse("SEARCH articles hello HIGHLIGHT MAX_FRAGMENTS 3.7");
  EXPECT_FALSE(result.has_value());
}
