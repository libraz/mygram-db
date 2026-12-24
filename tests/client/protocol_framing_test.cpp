/**
 * @file protocol_framing_test.cpp
 * @brief Unit tests for the framing of replies and the quoting of request words
 */

#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "client/protocol_detection.h"
#include "client/search_expression.h"
#include "client/wire_quoting.h"
#include "query/query_ast.h"

using namespace mygramdb::client;
using namespace mygramdb;

// =============================================================================
// Unit tests for the response-frame detector (protocol_detection.h)
// =============================================================================

using mygramdb::client::detail::BeginResponseFrame;
using mygramdb::client::detail::IsResponseComplete;
using mygramdb::client::detail::TokenizeRequest;

namespace {

/// Feed @p wire to a fresh frame for @p command one byte at a time and return
/// how many bytes had arrived when the frame first reported complete.
size_t BytesUntilComplete(std::string_view command, std::string_view wire, bool debug_mode = false) {
  auto state = BeginResponseFrame(command, debug_mode);
  std::string received;
  for (char byte : wire) {
    received += byte;
    if (IsResponseComplete(received, state)) {
      return received.size();
    }
  }
  return std::string::npos;
}

/// A wire frame must complete exactly at its last byte under every split:
/// byte by byte, and as a single read.
void ExpectExactFrame(std::string_view command, std::string_view wire, bool debug_mode = false) {
  EXPECT_EQ(BytesUntilComplete(command, wire, debug_mode), wire.size()) << command << " / " << wire;
  auto state = BeginResponseFrame(command, debug_mode);
  EXPECT_TRUE(IsResponseComplete(wire, state)) << command << " / " << wire;
}

}  // namespace

TEST(ResponseFrameTest, SingleLineRepliesEndAtFirstCrlf) {
  ExpectExactFrame("SEARCH t hello", "OK RESULTS 5 pk1 pk2\r\n");
  ExpectExactFrame("COUNT t hello", "OK COUNT 42\r\n");
  ExpectExactFrame("GET t pk1", "OK DOC pk1 status=active\r\n");
  ExpectExactFrame("DUMP LOAD /tmp/x", "OK LOADED /path/to/dump\r\n");
  ExpectExactFrame("REPLICATION STOP", "OK REPLICATION_STOPPED\r\n");
  ExpectExactFrame("DEBUG ON", "OK DEBUG_ON\r\n");
  ExpectExactFrame("SEARCH t hello", "ERROR 4007 Table not found: t\r\n");
}

TEST(ResponseFrameTest, IncompleteWithoutCrlf) {
  auto state = BeginResponseFrame("INFO", false);
  EXPECT_FALSE(IsResponseComplete("", state));
  EXPECT_FALSE(IsResponseComplete("OK INFO", state));
  EXPECT_FALSE(IsResponseComplete("OK INFO\r", state));
}

TEST(ResponseFrameTest, ErrorEndsEveryFramingMode) {
  constexpr std::string_view kError = "ERROR 4007 Table not found: t\r\n";
  ExpectExactFrame("SEARCH t hello HIGHLIGHT", kError);
  ExpectExactFrame("SEARCH t hello HIGHLIGHT", kError, /*debug_mode=*/true);
  ExpectExactFrame("SEARCH t hello", kError, /*debug_mode=*/true);
  ExpectExactFrame("COUNT t hello", kError, /*debug_mode=*/true);
  ExpectExactFrame("FACET t status", kError);
  ExpectExactFrame("CONFIG HELP nope", "ERROR 8 Configuration path not found: nope\r\n");
  ExpectExactFrame("INFO", "ERROR 6030 server busy\r\n");
}

TEST(ResponseFrameTest, QuotedHighlightLiteralDoesNotExpectHighlightRows) {
  ExpectExactFrame("SEARCH t \"syntax highlight editor\"", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t 'highlight'", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t \"a \\\" HIGHLIGHT\"", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo FILTER tag = \"highlight\"", "OK RESULTS 0\r\n");
  ExpectExactFrame("COUNT t \"syntax highlight editor\"", "OK COUNT 0\r\n");
  ExpectExactFrame("COUNT t highlight", "OK COUNT 0\r\n");
}

TEST(ResponseFrameTest, HighlightRowsEndAtTrailingBlankLine) {
  ExpectExactFrame("SEARCH t hello HIGHLIGHT", "OK RESULTS 1\r\npk1\thello <em>world</em>\r\n\r\n");
  ExpectExactFrame("search t hello highlight snippet_len 10", "OK RESULTS 1\r\npk1\tx\r\n\r\n");
  ExpectExactFrame("SEARCH t hello LIMIT 5 HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  // Primary keys on the header line mean the server did not highlight.
  ExpectExactFrame("SEARCH t hello HIGHLIGHT", "OK RESULTS 2 pk1 pk2\r\n");
}

TEST(ResponseFrameTest, HighlightOutsideClausePositionIsAnOperand) {
  // AND, NOT, FILTER and SORT consume HIGHLIGHT as their operand.
  ExpectExactFrame("SEARCH t foo AND highlight", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo AND NOT highlight", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo NOT highlight", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo FILTER tag = highlight", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo FILTER tag= highlight", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo FILTER highlight = \"x\"", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo SORT highlight DESC", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t foo SORT BY highlight", "OK RESULTS 0\r\n");
  // Inside a Boolean search text HIGHLIGHT only counts at depth 0.
  ExpectExactFrame("SEARCH t ( foo OR highlight )", "OK RESULTS 0\r\n");
}

TEST(ResponseFrameTest, HighlightClauseAfterOtherClauses) {
  ExpectExactFrame("SEARCH t foo AND highlight HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo FILTER tag = highlight HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo FILTER tag=x highlight", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo SORT highlight DESC HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo SORT ASC highlight", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo FUZZY highlight", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo FUZZY 2 LIMIT 5 OFFSET 1 highlight", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo OR bar HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
}

TEST(ResponseFrameTest, QuotedSortOperandIsAColumnAndNotAKeyword) {
  ExpectExactFrame("SEARCH t foo SORT \"by\" DESC HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo SORT \"asc\" DESC HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t foo SORT BY \"desc\" ASC HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
}

TEST(ResponseFrameTest, OnlyALeadingParenthesisOpensAGroupAfterAnOperator) {
  // "main()" is an ordinary term, so the second AND still starts a clause.
  ExpectExactFrame("SEARCH t a AND main() AND highlight", "OK RESULTS 0\r\n");
  ExpectExactFrame("SEARCH t a AND main() AND b HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
  ExpectExactFrame("SEARCH t a AND (b OR c) HIGHLIGHT", "OK RESULTS 0\r\n\r\n");
}

TEST(ResponseFrameTest, EveryFilterFormLeavesTheNextClauseInPosition) {
  const std::vector<std::string> filters = {
      "cid IS NULL", "cid is null",  "cid IS NOT NULL", "cid is not null", "cid = 1",        "cid != 1",  "cid >= 1",
      "cid <= 1",    "cid > 1",      "cid < 1",         "cid=1",           "cid= 1",         "cid >=1 2", "cid = null",
      "cid = is",    "cid = \"IS\"", "is IS NOT NULL",  "null IS NULL",    "cid = highlight"};
  const std::vector<std::string> clauses_before_highlight = {
      "",          " SORT cid DESC",          " SORT ASC",       " LIMIT 5", " LIMIT 1,5",
      " OFFSET 2", " FILTER tag IS NOT NULL", " FILTER tag = x", " NOT y"};
  constexpr std::string_view kRows = "OK RESULTS 2\r\npk1\ta <em>x</em>\r\npk2\tb\r\n\r\n";
  for (const auto& filter : filters) {
    for (const auto& clause : clauses_before_highlight) {
      const std::string request = "SEARCH t x FILTER " + filter + clause;
      ExpectExactFrame(request + " HIGHLIGHT", kRows);
      ExpectExactFrame(request, "OK RESULTS 2 pk1 pk2\r\n");
      ExpectExactFrame(request, "OK RESULTS 0\r\n");
    }
  }
}

TEST(ResponseFrameTest, DebugBlockEndsAtItsClosingBlankLine) {
  ExpectExactFrame("SEARCH t hello", "OK RESULTS 2 2 1\r\n\r\n# DEBUG\r\nquery_time: 1.0ms\r\ncache: miss\r\n\r\n",
                   /*debug_mode=*/true);
  ExpectExactFrame("COUNT t hello", "OK COUNT 42\r\n\r\n# DEBUG\r\nquery_time: 2.0ms\r\ncache: miss\r\n\r\n",
                   /*debug_mode=*/true);
}

TEST(ResponseFrameTest, HighlightWithDebugEndsAtThirdBlankLine) {
  ExpectExactFrame(
      "SEARCH t hello HIGHLIGHT",
      "OK RESULTS 1\r\npk1\tsnip\r\n\r\n# DEBUG\r\nquery_time: 1.0ms\r\nhighlight: on\r\ncache: miss\r\n\r\n\r\n",
      /*debug_mode=*/true);
  ExpectExactFrame("SEARCH t hello HIGHLIGHT", "OK RESULTS 0\r\n\r\n# DEBUG\r\ncache: miss\r\n\r\n\r\n",
                   /*debug_mode=*/true);
}

TEST(ResponseFrameTest, FacetEndsAfterBodyBlankLineAndTransportCrlf) {
  ExpectExactFrame("FACET t status", "OK FACET 2 2\r\nval1\t10\r\nval2\t5\r\n\r\n\r\n");
  ExpectExactFrame("FACET t status", "OK FACET 0 0\r\n\r\n\r\n");
  ExpectExactFrame("FACET t status", "OK FACET 1 1\r\n#x\t3\r\n# query_time_ms: 1.0\r\n\r\n\r\n", /*debug_mode=*/true);
}

// A header without the distinct-value total ends at the first blank line; a
// CRLF after it is skipped by the next frame as leftover.
TEST(ResponseFrameTest, LegacyFacetHeaderEndsAtFirstBlankLine) {
  ExpectExactFrame("FACET t status", "OK FACET 1\r\nlegacy\t7\r\n\r\n");
  ExpectExactFrame("FACET t status", "OK FACET 0\r\n\r\n");
}

TEST(ResponseFrameTest, LeadingBlankLineFromPreviousReplyIsSkipped) {
  ExpectExactFrame("COUNT t hello", "\r\nOK COUNT 3\r\n");
  ExpectExactFrame("INFO", "\r\nOK INFO\r\n\r\n# Server\r\nversion: 1.0\r\nEND\r\n");

  auto state = BeginResponseFrame("COUNT t hello", false);
  ASSERT_TRUE(IsResponseComplete("\r\nOK COUNT 3\r\n", state));
  EXPECT_EQ(state.frame_start, 2U);
}

TEST(ResponseFrameTest, EndMarkerMustBeAWholeLine) {
  ExpectExactFrame("INFO",
                   "OK INFO\r\n\r\n# Server\r\nversion: 1.0\r\n\r\n# Clients\r\nconnected_clients: 1\r\nEND\r\n");
  ExpectExactFrame("REPLICATION STATUS", "OK REPLICATION\r\nstatus: running\r\nlast_error: xEND\r\nEND\r\n");
  ExpectExactFrame("CACHE STATS", "OK CACHE_STATS\r\n\r\n# Cache\r\nenabled: true\r\nEND\r\n");
  ExpectExactFrame("DUMP INFO /tmp/snap.bin", "OK DUMP_INFO /tmp/snap.bin\r\nversion: 2\r\nEND\r\n");
  ExpectExactFrame("DUMP STATUS", "OK DUMP_STATUS\r\nstatus: IDLE\r\nEND\r\n");
}

TEST(ResponseFrameTest, SyncStatusIncludesBlankLineAfterEnd) {
  ExpectExactFrame("SYNC STATUS",
                   "OK SYNC_STATUS\r\nstatus=IDLE message=\"No sync operation performed\"\r\nEND\r\n\r\n");
  ExpectExactFrame("SYNC STATUS", "OK SYNC_STATUS\r\ntable=users status=IN_PROGRESS\r\nEND\r\n\r\n");
}

TEST(ResponseFrameTest, ConfigHelpBodyKeepsItsInternalBlankLine) {
  ExpectExactFrame("CONFIG HELP mysql.port",
                   "+OK\r\nmysql.port\r\n\r\nType: integer\r\nDefault: 3306\r\nDescription: MySQL port\r\n\r\n");
  ExpectExactFrame("config  help",
                   "+OK\r\nAvailable configuration sections:\r\n  mysql - MySQL\r\n\r\n"
                   "Use \"CONFIG HELP <section>\" for detailed information.\r\n\r\n");
}

TEST(ResponseFrameTest, PlusOkBodiesEndAtFirstBlankLine) {
  ExpectExactFrame("CONFIG", "+OK\r\nmysql:\r\n  host: localhost\r\n\r\n");
  ExpectExactFrame("CONFIG SHOW tables", "+OK\r\n\r\n\r\n");
  ExpectExactFrame("CONFIG VERIFY a.yaml",
                   "+OK\r\nConfiguration is valid\r\n  Tables: 1 (t)\r\n  MySQL: h:3306\r\n\r\n");
  ExpectExactFrame("SET a = b", "+OK Variable 'a' set to 'b'\r\n\r\n");
  ExpectExactFrame("SHOW VARIABLES LIKE 'x%'", "+OK 0 rows\r\n\r\n");
  ExpectExactFrame("SHOW VARIABLES",
                   "+------+\r\n| Variable_name | Value | Mutable |\r\n+------+\r\n| a | b | YES |\r\n+------+\r\n"
                   "1 row in set\r\n\r\n");
}

TEST(ResponseFrameTest, TokenizeRequestFollowsServerSplittingRules) {
  const auto tokens = TokenizeRequest("dump\xE3\x80\x80load  'a b'\"c\"d\xC2\xA0\"e\\\" f\"");
  ASSERT_EQ(tokens.size(), 6U);
  EXPECT_EQ(tokens[0].text, "dump");
  EXPECT_EQ(tokens[1].text, "load");
  EXPECT_EQ(tokens[2].text, "a b");
  EXPECT_TRUE(tokens[2].quoted);
  EXPECT_EQ(tokens[3].text, "c");
  EXPECT_TRUE(tokens[3].quoted);
  EXPECT_EQ(tokens[4].text, "d");
  EXPECT_FALSE(tokens[4].quoted);
  EXPECT_EQ(tokens[5].text, "e\\\" f");
  EXPECT_TRUE(tokens[5].quoted);
}

TEST(SearchExpressionAstRoundTripTest, NegatedNestedGroupKeepsItsScope) {
  auto converted = ConvertSearchExpression("(a -(b c))");
  ASSERT_TRUE(converted) << converted.error().message();

  query::QueryASTParser parser;
  auto actual = parser.Parse(*converted);
  ASSERT_NE(actual, nullptr) << *converted << ": " << parser.GetError();
  auto expected = parser.Parse("a AND NOT (b AND c)");
  ASSERT_NE(expected, nullptr) << parser.GetError();
  EXPECT_EQ(actual->ToString(), expected->ToString()) << *converted;
}

// =============================================================================
// Unit tests for NeedsWireQuoting / QuoteWireToken (shared quoting decision)
// =============================================================================

using mygramdb::client::detail::IsUnicodeWhitespace;
using mygramdb::client::detail::NeedsWireQuoting;
using mygramdb::client::detail::QuoteWireToken;

TEST(WireQuotingTest, PlainAsciiTermNeedsNoQuoting) {
  EXPECT_FALSE(NeedsWireQuoting("hello"));
  EXPECT_EQ(QuoteWireToken("hello"), "hello");
}

TEST(WireQuotingTest, EmptyStringIsAlwaysQuoted) {
  EXPECT_TRUE(NeedsWireQuoting(""));
  EXPECT_EQ(QuoteWireToken(""), "\"\"");
}

TEST(WireQuotingTest, ReservedKeywordsAreQuotedCaseInsensitively) {
  for (const char* keyword :
       {"AND", "and", "Or", "NOT", "Filter", "SORT", "limit", "OFFSET", "Highlight", "fuzzy", "FACET", "order"}) {
    EXPECT_TRUE(NeedsWireQuoting(keyword)) << keyword;
    const std::string quoted = QuoteWireToken(keyword);
    EXPECT_EQ(quoted, "\"" + std::string(keyword) + "\"") << keyword;
  }
  // A keyword-looking term is only quoted on an exact match.
  EXPECT_FALSE(NeedsWireQuoting("order_id"));
  EXPECT_FALSE(NeedsWireQuoting("android"));
}

TEST(WireQuotingTest, AsciiSpecialCharactersAreQuoted) {
  for (const char* value :
       {"has space", "has\ttab", "has\"quote", "has'quote", "has\\backslash", "has(paren", "has)paren"}) {
    EXPECT_TRUE(NeedsWireQuoting(value)) << value;
  }
}

/**
 * @brief The client's argument quoting treats every Unicode whitespace code
 * point the server tokenizer splits on outside quotes (spec/tcp-commands.md
 * §2) as needing quotes; NeedsWireQuoting backs both via IsUnicodeWhitespace.
 */
TEST(WireQuotingTest, UnicodeWhitespaceIsQuoted) {
  const std::vector<std::string_view> whitespace = {
      " ",
      "\t",
      "\n",
      "\v",
      "\f",
      "\r",            // ASCII White_Space
      "\xC2\x85",      // U+0085 NEXT LINE
      "\xC2\xA0",      // U+00A0 NO-BREAK SPACE
      "\xE1\x9A\x80",  // U+1680 OGHAM SPACE MARK
      "\xE2\x80\x80",
      "\xE2\x80\x81",
      "\xE2\x80\x82",
      "\xE2\x80\x83",
      "\xE2\x80\x84",
      "\xE2\x80\x85",
      "\xE2\x80\x86",
      "\xE2\x80\x87",
      "\xE2\x80\x88",
      "\xE2\x80\x89",
      "\xE2\x80\x8A",  // U+2000-U+200A
      "\xE2\x80\xA8",  // U+2028 LINE SEPARATOR
      "\xE2\x80\xA9",  // U+2029 PARAGRAPH SEPARATOR
      "\xE2\x80\xAF",  // U+202F NARROW NO-BREAK SPACE
      "\xE2\x81\x9F",  // U+205F MEDIUM MATHEMATICAL SPACE
      "\xE3\x80\x80",  // U+3000 IDEOGRAPHIC SPACE
  };

  for (size_t i = 0; i < whitespace.size(); ++i) {
    SCOPED_TRACE(i);
    EXPECT_TRUE(IsUnicodeWhitespace(whitespace[i], 0));
    std::string value = "tokyo";
    value.append(whitespace[i]);
    value += "tower";
    EXPECT_TRUE(NeedsWireQuoting(value));
  }

  // U+200B ZERO WIDTH SPACE is not Unicode White_Space and does not split the
  // server's request tokens.
  constexpr std::string_view kZeroWidthSpace = "\xE2\x80\x8B";
  EXPECT_FALSE(IsUnicodeWhitespace(kZeroWidthSpace, 0));
  EXPECT_FALSE(
      NeedsWireQuoting("tokyo\xE2\x80\x8B"
                       "tower"));
}

TEST(WireQuotingTest, QuoteWireTokenEscapesEmbeddedQuoteAndBackslash) {
  EXPECT_EQ(QuoteWireToken(R"(say "hi")"), R"("say \"hi\"")");
  EXPECT_EQ(QuoteWireToken(R"(back\slash)"), R"("back\\slash")");
}

TEST(WireQuotingTest, QuoteWireTokenEscapesControlCharactersReversibly) {
  // \r, \n, \t get the short mnemonic; other control bytes get \xHH -- never
  // silently dropped, so a primary key round-trips through GET byte-for-byte
  // (see QuoteWireToken's use for GET).
  EXPECT_EQ(QuoteWireToken("a\r\n\tb"), R"("a\r\n\tb")");
  EXPECT_EQ(QuoteWireToken(std::string("a\x01"
                                       "b",
                                       3)),
            "\"a\\x01b\"");
}
