/**
 * @file mygramclient_validation_test.cpp
 * @brief Tests of the input the client refuses before anything is sent
 */

#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/mygramclient.h"
#include "client/wire_quoting.h"
#include "support/client_server_fixture.h"
#include "utils/error.h"

using namespace mygramdb::client;
using namespace mygramdb;
using namespace mygramdb::testing;

TEST_F(MygramClientTest, RejectsControlCharactersInQuery) {
  ASSERT_TRUE(client_->Connect());

  auto result = client_->Search("testdb.test", "hello\nworld", 100);

  ASSERT_TRUE(!result);
  const auto& err = result.error();
  EXPECT_NE(err.message().find("control character"), std::string::npos);
}

TEST_F(MygramClientTest, RejectsControlCharactersInFilters) {
  ASSERT_TRUE(client_->Connect());

  std::vector<std::pair<std::string, std::string>> filters = {{"status", "active\r\n"}};
  auto result = client_->Search("testdb.test", "hello", 100, 0, {}, {}, filters);

  ASSERT_TRUE(!result);
  const auto& err = result.error();
  EXPECT_NE(err.message().find("filter value"), std::string::npos);
}

/**
 * @brief Test that control characters in search queries never reach the wire
 *
 * The ValidateNoControlCharacters check runs before QuoteWireToken, so this
 * tests that the validation layer rejects control characters.
 */
TEST_F(MygramClientTest, EscapeQueryStringStripsControlCharacters) {
  AddTestDocuments();
  ASSERT_TRUE(client_->Connect());

  // The client-side ValidateNoControlCharacters should reject queries with control chars
  auto result = client_->Search("testdb.test", "hello\x01world", 100);
  ASSERT_FALSE(result) << "Expected error for control character in query";
  EXPECT_NE(result.error().message().find("control character"), std::string::npos);
}

/**
 * @brief Test that Search rejects whitespace in the table identifier
 */
TEST_F(MygramClientTest, RejectsWhitespaceInTable) {
  ASSERT_TRUE(client_->Connect());

  auto result = client_->Search("my table", "hello", 100);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  EXPECT_NE(result.error().message().find("whitespace"), std::string::npos) << "Error: " << result.error().message();
}

/**
 * @brief Test that Search rejects an empty table identifier
 */
TEST_F(MygramClientTest, RejectsEmptyTable) {
  ASSERT_TRUE(client_->Connect());

  auto result = client_->Search("", "hello", 100);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  EXPECT_NE(result.error().message().find("empty"), std::string::npos) << "Error: " << result.error().message();
}

/**
 * @brief Test that Search rejects whitespace in the SORT column identifier
 */
TEST_F(MygramClientTest, RejectsWhitespaceInSortColumn) {
  ASSERT_TRUE(client_->Connect());

  auto result = client_->Search("testdb.test", "hello", 100, 0, {}, {}, {}, "bad column");
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  EXPECT_NE(result.error().message().find("whitespace"), std::string::npos) << "Error: " << result.error().message();
}

/**
 * @brief Test that Search rejects whitespace in a filter key
 */
TEST_F(MygramClientTest, RejectsWhitespaceInFilterKey) {
  ASSERT_TRUE(client_->Connect());

  std::vector<std::pair<std::string, std::string>> filters = {{"bad key", "value"}};
  auto result = client_->Search("testdb.test", "hello", 100, 0, {}, {}, filters);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  EXPECT_NE(result.error().message().find("whitespace"), std::string::npos) << "Error: " << result.error().message();
}

TEST_F(MygramClientTest, RejectsProtocolDelimitersInBareIdentifiers) {
  ASSERT_TRUE(client_->Connect());

  const auto table_result = client_->Search("testdb.\"test", "hello", 100);
  ASSERT_FALSE(table_result);
  EXPECT_EQ(table_result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  EXPECT_NE(table_result.error().message().find("protocol delimiter"), std::string::npos);

  SearchOptions options;
  options.sort_column = "created\\at";
  const auto sort_result = client_->Search("testdb.test", "hello", options);
  ASSERT_FALSE(sort_result);
  EXPECT_EQ(sort_result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);

  options = {};
  options.filters.push_back({"status' FILTER injected", FilterOp::kEqual, "active"});
  const auto filter_result = client_->Search("testdb.test", "hello", options);
  ASSERT_FALSE(filter_result);
  EXPECT_EQ(filter_result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);

  const auto facet_result = client_->Facet("testdb.test", "category\"", "hello");
  ASSERT_FALSE(facet_result);
  EXPECT_EQ(facet_result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
}

// The client is left unconnected: reaching the send path would report
// kClientNotConnected, so kClientInvalidArgument proves nothing was sent.
TEST_F(MygramClientTest, RejectsUnicodeWhitespaceInBareIdentifiersBeforeSending) {
  constexpr std::string_view kIdeographicSpace = "\xE3\x80\x80";
  constexpr std::string_view kNoBreakSpace = "\xC2\xA0";
  constexpr std::string_view kNextLine = "\xC2\x85";
  for (const auto space : {kIdeographicSpace, kNoBreakSpace, kNextLine}) {
    const std::string table = "testdb.te" + std::string(space) + "st";
    const std::string key = "sta" + std::string(space) + "tus";

    const auto search = client_->Search(table, "hello", 10);
    ASSERT_FALSE(search);
    EXPECT_EQ(search.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);

    const auto count = client_->Count("testdb.test", "hello", {}, {}, {{key, "active"}});
    ASSERT_FALSE(count);
    EXPECT_EQ(count.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);

    const auto facet = client_->Facet(table, "status");
    ASSERT_FALSE(facet);
    EXPECT_EQ(facet.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);

    const auto sync = client_->Sync(table);
    ASSERT_FALSE(sync);
    EXPECT_EQ(sync.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  }
}

TEST_F(MygramClientTest, SetVariableRejectsNameThatWouldSplitTheCommand) {
  for (const std::string name : {"logging.level = 1 x", "logging\"level", "logging\xE3\x80\x80level"}) {
    const auto result = client_->SetVariable(name, "info");
    ASSERT_FALSE(result) << name;
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument) << name;
  }
}

/**
 * @brief Test that searching with an empty query string returns a server
 *        error (not a client-side parse error or a malformed protocol).
 *
 * QuoteWireToken emits `""` for an empty arg, so the wire form is
 * `SEARCH table ""` and the server parses it as an explicit empty token.
 */
TEST_F(MygramClientTest, SearchEmptyQueryReturnsError) {
  AddTestDocuments();
  ASSERT_TRUE(client_->Connect());

  auto result = client_->Search("testdb.test", "", 100);
  ASSERT_FALSE(result) << "Expected an error for empty query";

  // Rejected before send: an empty query lists rows only in match-all mode.
  using mygram::utils::ErrorCode;
  EXPECT_EQ(result.error().code(), ErrorCode::kClientInvalidArgument)
      << "Unexpected error code: " << static_cast<int>(result.error().code())
      << ", message: " << result.error().message();
}

TEST_F(MygramClientTest, MatchAllRejectsClausesThatNeedSearchTextBeforeSend) {
  WireRecorder recorder({std::string(kEmptyResults)});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());

  const auto rejected = [&client](const std::string& query, const SearchOptions& options) {
    auto result = client.Search("t", query, options);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  };
  SearchOptions with_text;
  with_text.query_mode = QueryMode::kMatchAll;
  rejected("hello", with_text);
  SearchOptions highlight = with_text;
  highlight.highlight.emplace();
  rejected("", highlight);
  SearchOptions fuzzy = with_text;
  fuzzy.fuzzy_distance = 1;
  rejected("", fuzzy);
  SearchOptions by_score = with_text;
  by_score.sort_column = "_score";
  rejected("", by_score);

  CountOptions count_with_text;
  count_with_text.query_mode = QueryMode::kMatchAll;
  auto counted = client.Count("t", "hello", count_with_text);
  ASSERT_FALSE(counted);
  EXPECT_EQ(counted.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);

  SearchOptions by_column = with_text;
  by_column.sort_column = "created_at";
  EXPECT_TRUE(client.Search("t", "", by_column));
  client.Disconnect();
  EXPECT_EQ(recorder.Commands(), (std::vector<std::string>{"SEARCH t SORT created_at DESC"}));
}

TEST_F(MygramClientTest, SortColumnNamedLikeASortKeywordIsQuoted) {
  WireRecorder recorder(
      {std::string(kEmptyResults), std::string(kEmptyResults), std::string(kEmptyResults), std::string(kEmptyResults)});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());

  for (const char* column : {"by", "Asc", "DESC", "bytes"}) {
    SearchOptions options;
    options.sort_column = column;
    EXPECT_TRUE(client.Search("t", "q", options)) << column;
  }
  client.Disconnect();
  EXPECT_EQ(recorder.Commands(),
            (std::vector<std::string>{"SEARCH t q SORT \"by\" DESC", "SEARCH t q SORT \"Asc\" DESC",
                                      "SEARCH t q SORT \"DESC\" DESC", "SEARCH t q SORT bytes DESC"}));
}

TEST_F(MygramClientTest, EmptyQueryRejectedBeforeSendInLiteralAndBooleanModes) {
  WireRecorder recorder({"OK FACET 0 0\r\n\r\n\r\n", std::string(kCountSeven)});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());

  const auto expect_rejected = [](const auto& result) {
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  };
  SearchOptions literal;
  SearchOptions boolean;
  boolean.query_mode = QueryMode::kBoolean;
  CountOptions count_boolean;
  count_boolean.query_mode = QueryMode::kBoolean;
  expect_rejected(client.Search("t", "", literal));
  expect_rejected(client.Search("t", "   ", literal));
  expect_rejected(client.Search("t", "", boolean));
  expect_rejected(client.Search("t", "  ", boolean));
  expect_rejected(client.Search("t", ""));
  expect_rejected(client.SearchWithHighlights("t", " "));
  expect_rejected(client.Count("t", ""));
  expect_rejected(client.Count("t", "   ", count_boolean));

  // FACET keeps reading an empty query as "no search expression".
  EXPECT_TRUE(client.Facet("t", "status"));
  EXPECT_TRUE(client.Count("t", "hello"));
  client.Disconnect();
  EXPECT_EQ(recorder.Commands(), (std::vector<std::string>{"FACET t status", "COUNT t hello"}));
}

TEST_F(MygramClientTest, UnicodeWhitespaceOnlyQueryRejectedBeforeSend) {
  WireRecorder recorder({std::string(kCountSeven)});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());

  const auto expect_rejected = [](const auto& result) {
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kClientInvalidArgument);
  };
  SearchOptions boolean;
  boolean.query_mode = QueryMode::kBoolean;
  CountOptions count_boolean;
  count_boolean.query_mode = QueryMode::kBoolean;
  // U+3000, U+00A0, U+0085, U+2028, U+202F, U+1680, alone and mixed with ASCII.
  for (const std::string blank : {"\xE3\x80\x80", "\xC2\xA0", "\xC2\x85", "\xE2\x80\xA8", "\xE2\x80\xAF",
                                  "\xE1\x9A\x80", "\xE3\x80\x80 \xC2\xA0\t\xE3\x80\x80"}) {
    SCOPED_TRACE(blank);
    expect_rejected(client.Search("t", blank));
    expect_rejected(client.Search("t", blank, boolean));
    expect_rejected(client.SearchWithHighlights("t", blank));
    expect_rejected(client.Count("t", blank));
    expect_rejected(client.Count("t", blank, count_boolean));
  }

  EXPECT_TRUE(client.Count("t", "hello"));
  client.Disconnect();
  EXPECT_EQ(recorder.Commands(), (std::vector<std::string>{"COUNT t hello"}));
}

TEST_F(MygramClientTest, InputsThatWouldChangeTheCommandAreRejectedBeforeSending) {
  WireRecorder recorder({std::string(kEmptyResults), std::string(kEmptyResults), "OK SYNC STARTED\r\n"});
  ASSERT_NE(recorder.port(), 0);
  MygramClient client(RecorderConfig(recorder));
  ASSERT_TRUE(client.Connect());

  constexpr auto kInvalid = mygram::utils::ErrorCode::kClientInvalidArgument;
  for (const std::string blank : {"", "   ", "\xE3\x80\x80"}) {
    auto raw = client.SearchRaw("t", blank);
    ASSERT_FALSE(raw) << "'" << blank << "'";
    EXPECT_EQ(raw.error().code(), kInvalid);
    auto highlighted = client.SearchRawWithHighlights("t", blank);
    ASSERT_FALSE(highlighted) << "'" << blank << "'";
    EXPECT_EQ(highlighted.error().code(), kInvalid);
  }
  for (const std::string reserved : {"stop", "STOP", "status", "Status"}) {
    auto synced = client.Sync(reserved);
    ASSERT_FALSE(synced) << reserved;
    EXPECT_EQ(synced.error().code(), kInvalid);
  }
  auto smuggled = client.SendCommand("INFO\n");
  ASSERT_FALSE(smuggled);
  EXPECT_EQ(smuggled.error().code(), kInvalid);

  client.Disconnect();
  EXPECT_TRUE(recorder.Commands().empty());
}
