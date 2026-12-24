/**
 * @file http_server_count_facet_test.cpp
 * @brief HTTP server tests of the count and facet routes
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <nlohmann/json.hpp>
#include <string>

#include "http_server_search_fixture.h"
#include "query/query_parser.h"
#include "server/http_server.h"
#include "server/tcp_server.h"  // For TableContext definition

using json = nlohmann::json;

namespace mygramdb {
namespace server {

TEST_F(HttpServerTest, FacetColumnResolvesCaseInsensitively) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["column"] = "CATEGORY";
  request_body["q"] = "machine";

  auto res = client.Post("/tables/test/facet", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;

  auto body = json::parse(res->body);
  ASSERT_TRUE(body["facets"].is_array());
  ASSERT_EQ(body["facets"].size(), 1);
  EXPECT_EQ(body["facets"][0]["value"], "tech");
  EXPECT_EQ(body["facets"][0]["count"], 1);
}

TEST_F(HttpServerTest, FacetSupportsOffsetAndAppliesItBeforeLimit) {
  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  json all_request = {{"column", "category"}};
  auto all_res = client.Post("/tables/test/facet", all_request.dump(), "application/json");
  ASSERT_TRUE(all_res);
  ASSERT_EQ(all_res->status, 200) << all_res->body;
  const auto all_body = json::parse(all_res->body);
  ASSERT_EQ(all_body["facets"].size(), 2);
  EXPECT_EQ(all_body["count"], 2);
  EXPECT_EQ(all_body["total_count"], 2);

  json page_request = {{"column", "category"}, {"offset", 1}, {"limit", 1}};
  auto page_res = client.Post("/tables/test/facet", page_request.dump(), "application/json");
  ASSERT_TRUE(page_res);
  ASSERT_EQ(page_res->status, 200) << page_res->body;
  const auto page_body = json::parse(page_res->body);
  ASSERT_EQ(page_body["facets"].size(), 1);
  EXPECT_EQ(page_body["count"], 1);
  EXPECT_EQ(page_body["total_count"], 2);
  EXPECT_EQ(page_body["facets"][0], all_body["facets"][1]);
}

TEST_F(HttpServerTest, FacetUnknownColumnReturnsTypedError) {
  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  json request = {{"column", "catgeory"}};
  auto res = client.Post("/tables/test/facet", request.dump(), "application/json");

  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 400);
  const auto body = json::parse(res->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kIndexNotFound));
  EXPECT_NE(body["error"].get<std::string>().find("Facet column \"catgeory\" not found"), std::string::npos);
}

TEST_F(HttpServerTest, FacetTextOnlyColumnReturnsErrorInsteadOfEmptySuccess) {
  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  const json request = {{"column", "body"}};
  auto res = client.Post("/tables/test/facet", request.dump(), "application/json");

  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 400);
  EXPECT_NE(json::parse(res->body)["error"].get<std::string>().find("Facet column \"body\" not found"),
            std::string::npos);
}

TEST_F(HttpServerTest, FacetTreatsLimitKeywordInQAsLiteralText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["column"] = "category";
  request_body["q"] = "machine LIMIT 0";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/facet", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
}

TEST_F(HttpServerTest, FacetRejectsOversizedJsonColumn) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["column"] = std::string(query::QueryParser::kMaxFilterColumnNameLength + 1, 'a');
  request_body["q"] = "machine";

  auto res = client.Post("/tables/test/facet", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_NE(body["error"].get<std::string>().find("Invalid facet column"), std::string::npos);
}

TEST_F(HttpServerTest, CountTextlessCountsEveryRow) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  auto res = client.Post("/tables/test/count", json::object().dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  EXPECT_EQ(json::parse(res->body)["count"], 3);

  res = client.Post("/tables/test/count", json{{"filters", {{"status", 1}}}}.dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  EXPECT_EQ(json::parse(res->body)["count"], 2);
}

TEST_F(HttpServerTest, FacetEmptyQueryRejected) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  auto res = client.Post("/tables/test/facet", json{{"column", "category"}, {"q", ""}}.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400) << res->body;
  auto body = json::parse(res->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError));
  EXPECT_EQ(body["error"], "Field 'q' must be non-empty");

  // An absent q still counts every row.
  res = client.Post("/tables/test/facet", json{{"column", "category"}}.dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  body = json::parse(res->body);
  EXPECT_EQ(body["total_count"], 2);
}

/**
 * @brief Test HTTP COUNT endpoint
 */
TEST_F(HttpServerTest, CountEndpoint) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Test basic COUNT - should return count only, not documents
  json request_body;
  request_body["q"] = "machine";

  auto res = client.Post("/tables/test/count", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  // COUNT should not return results, limit, or offset
  EXPECT_FALSE(body.contains("results"));
  EXPECT_FALSE(body.contains("limit"));
  EXPECT_FALSE(body.contains("offset"));

  // Test COUNT with multiple results
  json multi_request;
  multi_request["q"] = "e";  // Present in multiple documents

  res = client.Post("/tables/test/count", multi_request.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  body = json::parse(res->body);
  EXPECT_GE(body["count"], 2);  // At least 2 documents contain "e"
}

/**
 * @brief Test HTTP COUNT endpoint with filters
 */
TEST_F(HttpServerTest, CountWithFilters) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Test COUNT with filter (status = 1)
  json request_body;
  request_body["q"] = "e";  // Present in all documents
  request_body["filters"]["status"] = 1;

  auto res = client.Post("/tables/test/count", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 2);  // Only article_1 and article_2 have status = 1

  // Test COUNT with multiple filters
  json multi_filter_request;
  multi_filter_request["q"] = "e";
  multi_filter_request["filters"]["status"] = 1;
  multi_filter_request["filters"]["category"] = "tech";

  res = client.Post("/tables/test/count", multi_filter_request.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);  // Only article_1 has both status=1 and category="tech"
}

/**
 * @brief Test HTTP COUNT endpoint with advanced filter operators
 */
TEST_F(HttpServerTest, CountWithFilterOperators) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Test COUNT with GT operator
  json request_body;
  request_body["q"] = "e";
  request_body["filters"]["score"]["op"] = "GT";
  request_body["filters"]["score"]["value"] = 2.0;

  auto res = client.Post("/tables/test/count", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);  // Only article_1 has score > 2.0 (3.14159)

  // Test COUNT with LT operator
  json lt_request;
  lt_request["q"] = "e";
  lt_request["filters"]["score"]["op"] = "LT";
  lt_request["filters"]["score"]["value"] = 2.0;

  res = client.Post("/tables/test/count", lt_request.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);  // Only article_2 has score < 2.0 (1.61803)
}

/**
 * @brief Test HTTP COUNT endpoint error cases
 */
TEST_F(HttpServerTest, CountErrorCases) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Test non-existent table
  json valid_request;
  valid_request["q"] = "test";

  auto res = client.Post("/tables/nonexistent/count", valid_request.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);
  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  std::string error_msg = body["error"].get<std::string>();
  EXPECT_NE(error_msg.find("Table not found"), std::string::npos);

  // Test invalid JSON
  res = client.Post("/tables/test/count", "invalid json", "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  error_msg = body["error"].get<std::string>();
  EXPECT_NE(error_msg.find("Invalid JSON"), std::string::npos);

  // COUNT should reject ranked/search-only parameters instead of ignoring them.
  json ranked_count_request;
  ranked_count_request["q"] = "machine";
  ranked_count_request["sort"] = {{"column", "_score"}, {"order", "DESC"}};

  res = client.Post("/tables/test/count", ranked_count_request.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  error_msg = body["error"].get<std::string>();
  EXPECT_NE(error_msg.find("not supported by COUNT"), std::string::npos);
}

}  // namespace server
}  // namespace mygramdb
