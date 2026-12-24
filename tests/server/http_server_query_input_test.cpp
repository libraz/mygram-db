/**
 * @file http_server_query_input_test.cpp
 * @brief HTTP server tests of how request bodies and query text are checked and read
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <limits>
#include <mutex>
#include <nlohmann/json.hpp>
#include <string>

#include "config/config.h"
#include "http_server_search_fixture.h"
#include "server/http_server.h"
#include "server/tcp_server.h"  // For TableContext definition

using json = nlohmann::json;

namespace mygramdb {
namespace server {

// A body that is not an object has no fields, so without its own check it would
// read as a request with every field absent and select every row.
TEST_F(HttpServerTest, QueryRoutesRejectNonObjectBodies) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  for (const char* route : {"/tables/test/search", "/tables/test/count", "/tables/test/facet"}) {
    for (const char* request_body : {"[]", "5", "\"x\"", "null"}) {
      SCOPED_TRACE(std::string(route) + " " + request_body);
      auto res = client.Post(route, request_body, "application/json");
      ASSERT_TRUE(res);
      EXPECT_EQ(res->status, 400) << res->body;
      const auto body = json::parse(res->body);
      EXPECT_EQ(body.value("error_code", 0), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError));
      EXPECT_EQ(body.value("error", ""), "Request body must be a JSON object");
    }
  }
}

TEST_F(HttpServerTest, SearchRejectsInvalidPaginationBounds) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  auto expect_bad_request = [&](json request_body, mygram::utils::ErrorCode expected_code,
                                const std::string& expected_error_fragment) {
    auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400);
    auto body = json::parse(res->body);
    ASSERT_TRUE(body.contains("error"));
    EXPECT_EQ(body["error_code"], static_cast<int>(expected_code));
    EXPECT_NE(body["error"].get<std::string>().find(expected_error_fragment), std::string::npos);
  };

  json negative_limit;
  negative_limit["q"] = "machine";
  negative_limit["limit"] = -1;
  expect_bad_request(negative_limit, mygram::utils::ErrorCode::kQueryInvalidLimit, "Invalid limit");

  json zero_limit;
  zero_limit["q"] = "machine";
  zero_limit["limit"] = 0;
  expect_bad_request(zero_limit, mygram::utils::ErrorCode::kQueryInvalidLimit, "Invalid limit");

  json too_large_limit;
  too_large_limit["q"] = "machine";
  too_large_limit["limit"] = config::defaults::kMaxLimit + 1;
  expect_bad_request(too_large_limit, mygram::utils::ErrorCode::kQuerySyntaxError, "LIMIT exceeds maximum");

  json above_int64_limit;
  above_int64_limit["q"] = "machine";
  above_int64_limit["limit"] = std::numeric_limits<uint64_t>::max();
  expect_bad_request(above_int64_limit, mygram::utils::ErrorCode::kQuerySyntaxError, "LIMIT exceeds maximum");

  json above_int64_offset;
  above_int64_offset["q"] = "machine";
  above_int64_offset["offset"] = std::numeric_limits<uint64_t>::max();
  expect_bad_request(above_int64_offset, mygram::utils::ErrorCode::kQueryInvalidOffset, "Invalid offset");

  json negative_offset;
  negative_offset["q"] = "machine";
  negative_offset["offset"] = -1;
  expect_bad_request(negative_offset, mygram::utils::ErrorCode::kQueryInvalidOffset, "Invalid offset");

  json too_large_offset;
  too_large_offset["q"] = "machine";
  too_large_offset["offset"] = 4294967296LL;
  expect_bad_request(too_large_offset, mygram::utils::ErrorCode::kQueryInvalidOffset, "Invalid offset");
}

TEST_F(HttpServerTest, SearchInvalidJSON) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  auto res = client.Post("/tables/test/search", "invalid json{", "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_TRUE(body["error"].get<std::string>().find("Invalid JSON") != std::string::npos);
}

/**
 * @brief SORT inside JSON `q` is literal search text, not a parser clause.
 */
TEST_F(HttpServerTest, SearchTreatsSortKeywordInQAsLiteralText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "e SORT score DESC";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

// ============================================================================
// CRLF injection prevention tests
// ============================================================================

/**
 * @brief Test that query text with CR character is rejected
 *
 * CRLF injection prevention in HTTP search handler.
 * The handler validates query text for control characters (\r, \n, \0)
 * to prevent CRLF injection attacks.
 */
TEST_F(HttpServerTest, SearchRejectsCRInQuery) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "test\rinjection";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("control characters"), std::string::npos);
}

/**
 * @brief Test that query text with LF character is rejected
 */
TEST_F(HttpServerTest, SearchRejectsLFInQuery) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "test\ninjection";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("control characters"), std::string::npos);
}

/**
 * @brief Test that query text with CRLF sequence is rejected
 */
TEST_F(HttpServerTest, SearchRejectsCRLFInQuery) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "test\r\nHTTP/1.1 200 OK\r\n";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("control characters"), std::string::npos);
}

/**
 * @brief Test that query text with null byte is rejected
 */
TEST_F(HttpServerTest, SearchRejectsNullByteInQuery) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // dump() escapes the NUL as \u0000, which the server's parser decodes back to a NUL byte.
  std::string query_text = "test";
  query_text += '\0';
  query_text += "injection";

  json request_body;
  request_body["q"] = query_text;
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400) << res->body;
  EXPECT_EQ(json::parse(res->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidToken))
      << res->body;
}

TEST_F(HttpServerTest, DeeplyNestedBodyWithinByteCapIsRejectedAsSyntaxError) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  constexpr size_t kLevels = 100000;
  const std::string nested = std::string(kLevels, '[') + std::string(kLevels, ']');
  const std::string body = R"({"q":"machine","filters":{"a":)" + nested + "}}";

  for (const auto* path : {"/tables/test/search", "/tables/test/count", "/tables/test/facet", "/optimize"}) {
    auto res = client.Post(path, body, "application/json");
    ASSERT_TRUE(res) << path;
    EXPECT_EQ(res->status, 400) << path << " " << res->body;
    EXPECT_EQ(json::parse(res->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
        << path << " " << res->body;
  }

  // A body nested only as deep as the schemas need is still served.
  json shallow;
  shallow["q"] = "machine";
  shallow["filters"] = {{"status", {{"op", "EQ"}, {"value", 1}}}};
  auto ok = client.Post("/tables/test/search", shallow.dump(), "application/json");
  ASSERT_TRUE(ok);
  EXPECT_EQ(ok->status, 200) << ok->body;
}

TEST_F(HttpServerTest, MalformedBodyIsRejectedWithoutWaitingForTheGenerationLock) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  client.set_read_timeout(2);

  // An exclusive holder (index swap, dump load) must not stall a request whose body never parses.
  std::unique_lock<mygram::utils::WriterTurnMutex> exclusive(*table_context_.generation_mutex);
  auto res = client.Post("/tables/test/search", "{not json", "application/json");
  exclusive.unlock();

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400) << res->body;
}

/**
 * @brief Test that normal query text is accepted (sanity check)
 */
TEST_F(HttpServerTest, SearchAcceptsNormalQuery) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine learning";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("results"));
}

/**
 * @brief Test that COUNT endpoint also rejects CRLF in query text
 */
TEST_F(HttpServerTest, CountRejectsCRLFInQuery) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "test\r\ninjection";

  auto res = client.Post("/tables/test/count", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("control characters"), std::string::npos);
}

// ============================================================
// q-field type validation tests
// ============================================================

TEST_F(HttpServerTest, SearchRejectsIntegerQField) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = 12345;  // integer, not string

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("must be a string"), std::string::npos);
}

TEST_F(HttpServerTest, SearchRejectsArrayQField) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = json::array({"hello", "world"});  // array, not string

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("must be a string"), std::string::npos);
}

TEST_F(HttpServerTest, SearchRejectsNullQField) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = nullptr;  // null, not string

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("must be a string"), std::string::npos);
}

TEST_F(HttpServerTest, SearchRejectsBooleanQField) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = true;  // boolean, not string

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("must be a string"), std::string::npos);
}

TEST_F(HttpServerTest, CountRejectsIntegerQField) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = 42;  // integer, not string

  auto res = client.Post("/tables/test/count", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("must be a string"), std::string::npos);
}

// ============================================================
// HTTP JSON q direct-storage tests
// ============================================================

/**
 * @brief LIMIT inside `q` must not override JSON `limit`.
 */
TEST_F(HttpServerTest, SearchTreatsLimitKeywordInQAsLiteralText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "e LIMIT 0 OFFSET 999999";
  request_body["limit"] = 10;
  request_body["offset"] = 0;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
  auto body = json::parse(res->body);
  EXPECT_EQ(body["limit"], 10);
  EXPECT_EQ(body["offset"], 0);
}

/**
 * @brief OFFSET inside `q` is literal search text.
 */
TEST_F(HttpServerTest, SearchTreatsOffsetKeywordInQAsLiteralText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine OFFSET 100";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

/**
 * @brief Mixed-case reserved keywords are literal search text.
 */
TEST_F(HttpServerTest, SearchTreatsMixedCaseLimitKeywordInQAsLiteralText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine Limit 5";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

/**
 * @brief Quoted reserved keywords are allowed (legitimate phrase search).
 *
 * Phrase queries such as `"foo LIMIT bar"` must continue to work because the
 * literal text is not a parser clause; the rejection logic must skip quoted
 * regions.
 */
TEST_F(HttpServerTest, SearchAllowsLimitKeywordInQuotedPhrase) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "\"machine LIMIT learning\"";  // quoted phrase
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  // Quoted phrase is a valid search input; even if no document matches the
  // exact phrase, the request itself must not be flagged as invalid.
  EXPECT_EQ(res->status, 200);
}

/**
 * @brief Boolean operators (AND/OR/NOT) are not parameter pollution and
 * remain valid inside `q`.
 */
TEST_F(HttpServerTest, SearchAllowsBooleanOperatorsInQ) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine AND learning";  // boolean AND
  request_body["mode"] = "boolean";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

TEST_F(HttpServerTest, SearchRejectsInvalidQueryMode) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  json request_body;
  request_body["q"] = "machine";
  request_body["mode"] = "auto";

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  EXPECT_NE(json::parse(res->body)["error"].get<std::string>().find("literal"), std::string::npos);
}

/**
 * @brief A table name containing whitespace is looked up verbatim (URL-encoded form).
 *
 * This covers the case where the raw URL would be `/articles%20foo/search`.
 * The name is quoted into the parser command, so the embedded space cannot
 * inject a stray token; an unconfigured name is simply an unknown table.
 */
TEST_F(HttpServerTest, SearchRejectsTableNameWithWhitespace) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";

  // %20 -> space. The httplib router decodes percent-escapes before matching.
  auto res = client.Post("/tables/test%20foo/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("Table not found"), std::string::npos);
}

/**
 * @brief Table names with semicolons or other punctuation are unknown tables.
 */
TEST_F(HttpServerTest, SearchRejectsTableNameWithSemicolon) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";

  auto res = client.Post("/tables/test%3Bdrop/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);
}

TEST_F(HttpServerTest, SearchRejectsTableNameWithInvalidUtf8) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";

  // %E3%81 is a truncated three-byte UTF-8 sequence.
  auto res = client.Post("/tables/test%E3%81/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("Table not found"), std::string::npos);
}

/**
 * @brief COUNT also treats FILTER inside JSON `q` as literal text.
 */
TEST_F(HttpServerTest, CountTreatsFilterKeywordInQAsLiteralText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "e FILTER status = 1";

  auto res = client.Post("/tables/test/count", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

/**
 * @brief COUNT also reports an unconfigured whitespace table name as not found.
 */
TEST_F(HttpServerTest, CountRejectsTableNameWithWhitespace) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";

  auto res = client.Post("/tables/test%20foo/count", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);
}

/**
 * @brief End-to-end: smuggled LIMIT does not affect pagination metadata.
 *
 * The JSON `limit` remains the source of truth even when the text contains
 * words that look like text-protocol clauses.
 */
TEST_F(HttpServerTest, SearchJsonLimitOverridesAttemptedSmuggle) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Sanity: a clean request with explicit limit returns the requested limit.
  json clean_request;
  clean_request["q"] = "e";
  clean_request["limit"] = 2;
  clean_request["offset"] = 0;

  auto clean_res = client.Post("/tables/test/search", clean_request.dump(), "application/json");
  ASSERT_TRUE(clean_res);
  EXPECT_EQ(clean_res->status, 200);
  auto clean_body = json::parse(clean_res->body);
  EXPECT_EQ(clean_body["limit"], 2);
  EXPECT_EQ(clean_body["offset"], 0);
  EXPECT_EQ(clean_body["results"].size(), 2);

  // Text-protocol-looking clause words remain literal query text.
  json smuggle_request;
  smuggle_request["q"] = "e LIMIT 0";
  smuggle_request["limit"] = 2;
  smuggle_request["offset"] = 0;

  auto smuggle_res = client.Post("/tables/test/search", smuggle_request.dump(), "application/json");
  ASSERT_TRUE(smuggle_res);
  EXPECT_EQ(smuggle_res->status, 200);
  auto smuggle_body = json::parse(smuggle_res->body);
  EXPECT_EQ(smuggle_body["limit"], 2);
  EXPECT_EQ(smuggle_body["offset"], 0);
}

}  // namespace server
}  // namespace mygramdb
