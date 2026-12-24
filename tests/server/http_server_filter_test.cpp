/**
 * @file http_server_filter_test.cpp
 * @brief HTTP server tests of the JSON filters
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <map>
#include <nlohmann/json.hpp>
#include <set>
#include <string>

#include "config/config.h"
#include "http_server_search_fixture.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/http_server.h"
#include "server/tcp_server.h"  // For TableContext definition
#include "storage/document_store.h"

using json = nlohmann::json;

namespace mygramdb {
namespace server {

TEST_F(HttpServerTest, SearchWithFilters) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["limit"] = 10;
  request_body["filters"] = {{"series", "Project X=Beta"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_1");
  EXPECT_DOUBLE_EQ(body["results"][0]["filters"]["score"], 3.14159);
  EXPECT_EQ(body["results"][0]["filters"]["series"], "Project X=Beta");
}

TEST_F(HttpServerTest, SearchFilterValueWithSpacesAndEquals) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["filters"] = {{"series", "Project X=Beta"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["filters"]["series"], "Project X=Beta");
}

TEST_F(HttpServerTest, SearchRejectsInvalidJsonFiltersType) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["filters"] = json::array();

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["error"], "Field 'filters' must be an object");
}

TEST_F(HttpServerTest, SearchRejectsNonStringFilterOp) {
  // A non-string 'op' used to reach nlohmann's value<std::string>() conversion
  // unguarded, throwing json::type_error, which surfaced as a 500 instead of
  // the 400 every other malformed filter produces.
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["filters"]["score"]["op"] = 123;
  request_body["filters"]["score"]["value"] = "50";

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["error"], "Field 'op' must be a string");
}

TEST_F(HttpServerTest, SearchFilterAcceptsUint64AboveInt64Max) {
  // A BIGINT UNSIGNED value above INT64_MAX used to round-trip through
  // get<int64_t>() and go negative, so the filter would never match.
  constexpr uint64_t kAboveInt64Max = 18446744073709551615ULL;  // UINT64_MAX
  storage::FilterMap filters;
  filters["big_id"] = kAboveInt64Max;
  auto doc_id = doc_store_->AddDocument("article_big", filters);
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, "gigantic value");

  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "gigantic";
  request_body["filters"]["big_id"] = kAboveInt64Max;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_big");
}

TEST_F(HttpServerTest, SearchAllowsMaximumJsonFilterCount) {
  // This test isolates the filter-count boundary from the independent query
  // expression length guard.
  http_server_->UpdateApiConfig(config_->api.default_limit, /*max_query_length=*/0);

  storage::FilterMap filters;
  json request_filters = json::object();
  for (size_t i = 0; i < query::QueryParser::kMaxTermCount; ++i) {
    const std::string column = "filter_" + std::to_string(i);
    filters[column] = std::string("match");
    request_filters[column] = "match";
  }

  auto doc_id = doc_store_->AddDocument("maximum_filter_count", filters);
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, "maximum filters");

  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "maximum";
  request_body["filters"] = std::move(request_filters);

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "maximum_filter_count");
}

TEST_F(HttpServerTest, RejectsMoreThanMaximumJsonFiltersAcrossEndpointsBeforeValidation) {
  json request_filters = json::object();
  // An invalid column proves the count check runs before per-filter parsing.
  request_filters[""] = "invalid";
  for (size_t i = 0; i < query::QueryParser::kMaxTermCount; ++i) {
    request_filters["filter_" + std::to_string(i)] = "match";
  }

  const std::string expected_error =
      "Too many FILTER conditions (max " + std::to_string(query::QueryParser::kMaxTermCount) + ")";

  // Keep the HTTP error synchronized with the TCP parser's response.
  std::string tcp_query = "SEARCH test maximum";
  for (size_t i = 0; i <= query::QueryParser::kMaxTermCount; ++i) {
    tcp_query += " FILTER filter_" + std::to_string(i) + " = match";
  }
  query::QueryParser parser;
  auto parsed = parser.Parse(tcp_query);
  ASSERT_FALSE(parsed);
  ASSERT_EQ(parsed.error().message(), expected_error);

  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  const std::vector<std::pair<std::string, json>> requests = {
      {"/tables/test/search", {{"q", "maximum"}, {"filters", request_filters}}},
      {"/tables/test/count", {{"q", "maximum"}, {"filters", request_filters}}},
      {"/tables/test/facet", {{"column", "status"}, {"q", "maximum"}, {"filters", request_filters}}},
  };

  for (const auto& [path, request_body] : requests) {
    auto res = client.Post(path, request_body.dump(), "application/json");
    ASSERT_TRUE(res) << path;
    ASSERT_EQ(res->status, 400) << path << ": " << res->body;

    auto body = json::parse(res->body);
    ASSERT_TRUE(body.contains("error")) << path;
    EXPECT_EQ(body["error"], expected_error) << path;
  }
}

TEST_F(HttpServerTest, SearchRejectsOversizedJsonFilterColumn) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["filters"] = {{std::string(query::QueryParser::kMaxFilterColumnNameLength + 1, 'a'), "1"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("Invalid filter column"), std::string::npos);
}

TEST_F(HttpServerTest, SearchRejectsNonAsciiJsonFilterColumn) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  const json request_body = {{"q", "machine"}, {"filters", {{"状態", "active"}}}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  EXPECT_NE(json::parse(res->body)["error"].get<std::string>().find("Invalid filter column"), std::string::npos);
}

TEST_F(HttpServerTest, SearchRejectsOversizedJsonFilterValue) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["filters"] = {{"status", std::string(query::QueryParser::kMaxFilterValueLength + 1, '1')}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("FILTER value exceeds maximum length"), std::string::npos);
}

TEST_F(HttpServerTest, SearchAllowsJsonFilterValueStartingWithOperator) {
  storage::FilterMap filters;
  filters["series"] = std::string(">beta");
  auto doc_id = doc_store_->AddDocument("operator_filter_value", filters);
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, "operator value");

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "operator";
  request_body["filters"] = {{"series", ">beta"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "operator_filter_value");
}

// HTTP API search tests
TEST_F(HttpServerTest, SearchWithNumericFilters) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Test int64_t filter comparison
  json request_body;
  request_body["q"] = "e";  // Matches all documents
  request_body["limit"] = 10;
  request_body["filters"] = {{"status", "1"}};  // int64_t filter

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  // Should match article_1 and article_2 (both have status=1)
  EXPECT_EQ(body["count"], 2);
  ASSERT_EQ(body["results"].size(), 2);

  // Verify correct documents are returned
  std::set<std::string> returned_pks;
  for (const auto& result : body["results"]) {
    returned_pks.insert(result["primary_key"]);
  }
  EXPECT_TRUE(returned_pks.count("article_1") > 0);
  EXPECT_TRUE(returned_pks.count("article_2") > 0);
  EXPECT_TRUE(returned_pks.count("article_3") == 0);  // status=0, should not match

  // Test with status=0
  request_body["filters"] = {{"status", "0"}};
  res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_3");
}

TEST_F(HttpServerTest, SearchWithDoubleFilters) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Test double filter comparison
  json request_body;
  request_body["q"] = "e";  // Matches all documents
  request_body["limit"] = 10;
  request_body["filters"] = {{"score", "3.14159"}};  // double filter

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  // Should match only article_1
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_1");
  EXPECT_DOUBLE_EQ(body["results"][0]["filters"]["score"], 3.14159);

  // Test with different score
  request_body["filters"] = {{"score", "1.61803"}};
  res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_2");
}

TEST_F(HttpServerTest, SearchWithBoolFilters) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Add documents with bool filters
  storage::FilterMap filters_bool_true;
  filters_bool_true["published"] = true;
  auto doc_id_bool1 = doc_store_->AddDocument("bool_article_1", filters_bool_true);
  index_->AddDocument(*doc_id_bool1, "boolean test");

  storage::FilterMap filters_bool_false;
  filters_bool_false["published"] = false;
  auto doc_id_bool2 = doc_store_->AddDocument("bool_article_2", filters_bool_false);
  index_->AddDocument(*doc_id_bool2, "boolean test");

  // Test bool filter with "true"
  json request_body;
  request_body["q"] = "boolean";
  request_body["limit"] = 10;
  request_body["filters"] = {{"published", "true"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "bool_article_1");

  // Test bool filter with "1" (alternative true representation)
  request_body["filters"] = {{"published", "1"}};
  res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "bool_article_1");

  // Test bool filter with "false" (should match nothing since we use "0" internally)
  request_body["filters"] = {{"published", "0"}};
  res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "bool_article_2");
}

namespace {

httplib::Result PostFilteredSearch(uint16_t port, const json& filters) {
  httplib::Client client("127.0.0.1", port);
  // Matches all three fixture documents.
  const json request_body = {
      {"q", "machine OR breaking OR old"}, {"mode", "boolean"}, {"limit", 10}, {"filters", filters}};
  return client.Post("/tables/test/search", request_body.dump(), "application/json");
}

std::set<std::string> PrimaryKeys(const httplib::Result& res) {
  const json body = json::parse(res->body);
  std::set<std::string> keys;
  for (const auto& row : body["results"]) {
    keys.insert(row["primary_key"].get<std::string>());
  }
  return keys;
}

void ExpectFilterError(const httplib::Result& res, const std::string& message) {
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  const auto body = json::parse(res->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidFilter));
  EXPECT_NE(body["error"].get<std::string>().find(message), std::string::npos) << body.dump();
}

}  // namespace

TEST_F(HttpServerTest, NullFilterIsNullMatchesRowsWithoutValue) {
  ASSERT_TRUE(http_server_->Start());
  for (const char* op : {"IS NULL", "is null"}) {
    SCOPED_TRACE(op);
    auto res = PostFilteredSearch(port_, {{"category", {{"op", op}}}});
    ASSERT_TRUE(res);
    ASSERT_EQ(res->status, 200) << res->body;
    EXPECT_EQ(PrimaryKeys(res), (std::set<std::string>{"article_3"}));
  }
}

TEST_F(HttpServerTest, NullFilterIsNotNullMatchesRowsWithValue) {
  ASSERT_TRUE(http_server_->Start());
  auto res = PostFilteredSearch(port_, {{"category", {{"op", "Is Not Null"}}}});
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  EXPECT_EQ(PrimaryKeys(res), (std::set<std::string>{"article_1", "article_2"}));
}

TEST_F(HttpServerTest, NullFilterOnUnconfiguredColumn) {
  ASSERT_TRUE(http_server_->Start());
  auto all = PostFilteredSearch(port_, {{"no_such_column", {{"op", "IS NULL"}}}});
  ASSERT_TRUE(all);
  ASSERT_EQ(all->status, 200) << all->body;
  EXPECT_EQ(PrimaryKeys(all), (std::set<std::string>{"article_1", "article_2", "article_3"}));

  auto none = PostFilteredSearch(port_, {{"no_such_column", {{"op", "IS NOT NULL"}}}});
  ASSERT_TRUE(none);
  ASSERT_EQ(none->status, 200) << none->body;
  EXPECT_TRUE(PrimaryKeys(none).empty());
}

TEST_F(HttpServerTest, NullFilterRejectsAValue) {
  ASSERT_TRUE(http_server_->Start());
  ExpectFilterError(PostFilteredSearch(port_, {{"category", {{"op", "IS NULL"}, {"value", 1}}}}),
                    "Filter operator IS NULL does not take a value for column: category");
  ExpectFilterError(PostFilteredSearch(port_, {{"category", {{"op", "IS NULL"}, {"value", nullptr}}}}),
                    "Filter operator IS NULL does not take a value for column: category");
  ExpectFilterError(PostFilteredSearch(port_, {{"category", {{"op", "is not null"}, {"value", "x"}}}}),
                    "Filter operator IS NOT NULL does not take a value for column: category");
}

TEST_F(HttpServerTest, NullFilterMissingValueForOtherOperators) {
  ASSERT_TRUE(http_server_->Start());
  ExpectFilterError(PostFilteredSearch(port_, {{"score", {{"op", "GT"}}}}), "Missing filter value for column: score");
  ExpectFilterError(PostFilteredSearch(port_, {{"score", {{"op", ">="}}}}), "Missing filter value for column: score");
}

TEST_F(HttpServerTest, NullFilterOperatorSpellingIsExact) {
  ASSERT_TRUE(http_server_->Start());
  for (const char* op : {"IS  NULL", " IS NULL", "IS NULL ", "ISNULL", "IS"}) {
    SCOPED_TRACE(op);
    ExpectFilterError(PostFilteredSearch(port_, {{"category", {{"op", op}}}}),
                      std::string("Invalid filter operator: ") + op);
  }
}

TEST_F(HttpServerTest, NullFilterLeavesOtherFormsUnchanged) {
  ASSERT_TRUE(http_server_->Start());
  ExpectFilterError(PostFilteredSearch(port_, {{"category", nullptr}}),
                    "Invalid filter value type for column: category");

  auto value_only = PostFilteredSearch(port_, {{"category", {{"value", "tech"}}}});
  ASSERT_TRUE(value_only);
  ASSERT_EQ(value_only->status, 200);
  EXPECT_EQ(PrimaryKeys(value_only), (std::set<std::string>{"article_1"})) << value_only->body;
}

}  // namespace server
}  // namespace mygramdb
