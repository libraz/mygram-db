/**
 * @file http_server_search_test.cpp
 * @brief HTTP server search functionality tests
 */

#include <gtest/gtest.h>
#include <httplib.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <nlohmann/json.hpp>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "query/synonym_dictionary.h"
#include "server/http_server.h"
#include "server/tcp_server.h"  // For TableContext definition
#include "storage/document_store.h"
#include "support/network_test_utils.h"

using json = nlohmann::json;

namespace mygramdb {
namespace server {

std::unique_ptr<query::SynonymDictionary> MakeHttpTestSynonymDictionary(
    const std::vector<std::vector<std::string>>& groups) {
  static std::atomic<uint64_t> counter{0};
  const auto path = std::filesystem::temp_directory_path() /
                    ("mygramdb_http_synonyms_" + std::to_string(::getpid()) + "_" +
                     std::to_string(counter.fetch_add(1, std::memory_order_relaxed)) + ".tsv");
  std::ofstream output(path);
  for (const auto& group : groups) {
    for (size_t i = 0; i < group.size(); ++i) {
      if (i != 0) {
        output << '\t';
      }
      output << group[i];
    }
    output << '\n';
  }
  output.close();

  auto dictionary = std::make_unique<query::SynonymDictionary>();
  const auto loaded = dictionary->LoadFromFile(path.string(), [](std::string_view term) { return std::string(term); });
  std::error_code remove_error;
  std::filesystem::remove(path, remove_error);
  return loaded ? std::move(dictionary) : nullptr;
}

class HttpServerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create index and document store
    auto index = std::make_unique<index::Index>(1);  // ngram_size = 1
    auto doc_store = std::make_unique<storage::DocumentStore>();

    // Add test documents
    storage::FilterMap filters1;
    filters1["status"] = static_cast<int64_t>(1);
    filters1["category"] = std::string("tech");
    filters1["score"] = 3.14159;
    filters1["series"] = std::string("Project X=Beta");
    auto doc_id1 = doc_store->AddDocument("article_1", filters1);

    storage::FilterMap filters2;
    filters2["status"] = static_cast<int64_t>(1);
    filters2["category"] = std::string("news");
    filters2["score"] = 1.61803;
    auto doc_id2 = doc_store->AddDocument("article_2", filters2);

    storage::FilterMap filters3;
    filters3["status"] = static_cast<int64_t>(0);
    auto doc_id3 = doc_store->AddDocument("article_3", filters3);

    // Index documents
    index->AddDocument(*doc_id1, "machine learning");
    index->AddDocument(*doc_id2, "breaking news");
    index->AddDocument(*doc_id3, "old article");

    // Create table context
    table_context_.name = "test";
    table_context_.config.name = "test";
    table_context_.config.database = "testdb";
    table_context_.config.ngram_size = 1;
    table_context_.index = std::move(index);
    table_context_.doc_store = std::move(doc_store);

    // Keep raw pointers for test access
    index_ = table_context_.index.get();
    doc_store_ = table_context_.doc_store.get();

    // Register only the canonical database-qualified key, matching how
    // production populates table_contexts_ (see server_orchestrator.cpp).
    // Bare "test" requests are still served via ResolveTableKey's unique
    // bare-name fallback, so table_key is always canonical downstream
    // (cache tagging, ClearTable) regardless of which alias a client used.
    table_contexts_["testdb.test"] = &table_context_;
    port_ = testing::FindAvailableLoopbackPort();
    ASSERT_GT(port_, 0);

    // Create config
    config_ = std::make_unique<config::Config>();
    config_->mysql.host = "127.0.0.1";
    config_->mysql.port = 3306;
    config_->mysql.database = "testdb";
    config_->mysql.user = "test_user";
    config_->api.tcp.bind = "127.0.0.1";
    config_->api.tcp.port = 11016;
    config_->api.http.enable = true;
    config_->api.http.bind = "127.0.0.1";
    config_->api.http.port = port_;
    config_->api.http.enable_cors = false;
    config_->api.http.cors_allow_origin = "*";
    config_->replication.enable = false;
    config_->replication.server_id = 12345;

    // Create HTTP server
    HttpServerConfig http_config;
    http_config.bind = "127.0.0.1";
    http_config.port = port_;
    http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

    http_config.enable_cors = false;
    http_config.cors_allow_origin = "*";

    http_server_ = std::make_unique<HttpServer>(http_config, table_contexts_, config_.get(), nullptr);
  }

  void TearDown() override {
    if (http_server_ && http_server_->IsRunning()) {
      http_server_->Stop();
    }
    // Wait a bit for server to fully stop
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  index::Index* index_;                // Raw pointer to table_context_.index
  storage::DocumentStore* doc_store_;  // Raw pointer to table_context_.doc_store
  TableContext table_context_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t port_ = 0;
};

TEST_F(HttpServerTest, SearchEndpoint) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["limit"], 10);
  EXPECT_EQ(body["offset"], 0);
  ASSERT_TRUE(body["results"].is_array());
  ASSERT_EQ(body["results"].size(), 1);
  const auto& first_result = body["results"][0];
  EXPECT_FALSE(first_result.contains("doc_id"));
  EXPECT_EQ(first_result["primary_key"], "article_1");
  ASSERT_TRUE(first_result.contains("filters"));
  EXPECT_EQ(first_result["filters"]["category"], "tech");

  // Query that returns all documents and exercise limit/offset behavior
  json multi_request;
  multi_request["q"] = "e";  // Shared character present in all documents
  multi_request["limit"] = 2;

  auto multi_res = client.Post("/tables/test/search", multi_request.dump(), "application/json");
  ASSERT_TRUE(multi_res);
  EXPECT_EQ(multi_res->status, 200);

  auto multi_body = json::parse(multi_res->body);
  EXPECT_EQ(multi_body["count"], 3);
  EXPECT_EQ(multi_body["limit"], 2);
  EXPECT_EQ(multi_body["offset"], 0);
  ASSERT_EQ(multi_body["results"].size(), 2);
  EXPECT_FALSE(multi_body["results"][0].contains("doc_id"));
  EXPECT_FALSE(multi_body["results"][1].contains("doc_id"));
  EXPECT_EQ(multi_body["results"][0]["primary_key"], "article_3");
  EXPECT_EQ(multi_body["results"][1]["primary_key"], "article_2");

  // Offset should advance into the result set and preserve ordering
  json paged_request = multi_request;
  paged_request["offset"] = 1;
  auto paged_res = client.Post("/tables/test/search", paged_request.dump(), "application/json");
  ASSERT_TRUE(paged_res);
  EXPECT_EQ(paged_res->status, 200);

  auto paged_body = json::parse(paged_res->body);
  EXPECT_EQ(paged_body["count"], 3);
  EXPECT_EQ(paged_body["limit"], 2);
  EXPECT_EQ(paged_body["offset"], 1);
  ASSERT_EQ(paged_body["results"].size(), 2);
  EXPECT_FALSE(paged_body["results"][0].contains("doc_id"));
  EXPECT_FALSE(paged_body["results"][1].contains("doc_id"));
  EXPECT_EQ(paged_body["results"][0]["primary_key"], "article_2");
  EXPECT_EQ(paged_body["results"][1]["primary_key"], "article_1");
}

// cpp-httplib's std::regex-backed route matcher enforces
// CPPHTTPLIB_REGEX_ROUTE_PATH_MAX_LENGTH (256 bytes) on the whole decoded
// path. /tables/:identity/search now uses the path-param matcher instead
// (no std::regex is ever built for it), so an identity long enough to push
// the whole path past that cap still reaches the handler and gets the JSON
// "table not found" error rather than a bare httplib 404.
TEST_F(HttpServerTest, SearchWithIdentityLongerThanRegexRouteCapReachesHandler) {
  ASSERT_TRUE(http_server_->Start());

  const std::string long_identity(250, 'x');
  ASSERT_GT(std::string("/tables/").size() + long_identity.size() + std::string("/search").size(), 256U);

  httplib::Client client("127.0.0.1", port_);
  json request_body;
  request_body["q"] = "machine";
  auto res = client.Post("/tables/" + long_identity + "/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  ASSERT_FALSE(res->body.empty()) << "a bare httplib 404 has no body; the handler must have been reached";
  auto body = json::parse(res->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kTableNotFound));
}

TEST_F(HttpServerTest, JsonEndpointsRequireApplicationJsonContentType) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  const json search_body = {{"q", "machine"}};
  const json facet_body = {{"column", "category"}};

  auto search = client.Post("/tables/test/search", search_body.dump(), "text/plain");
  ASSERT_TRUE(search);
  EXPECT_EQ(search->status, 415);

  auto count = client.Post("/tables/test/count", search_body.dump(), "text/plain");
  ASSERT_TRUE(count);
  EXPECT_EQ(count->status, 415);

  auto facet = client.Post("/tables/test/facet", facet_body.dump(), "text/plain");
  ASSERT_TRUE(facet);
  EXPECT_EQ(facet->status, 415);

  auto accepted = client.Post("/tables/test/search", search_body.dump(), "application/json; charset=utf-8");
  ASSERT_TRUE(accepted);
  EXPECT_EQ(accepted->status, 200);
}

TEST_F(HttpServerTest, DbQualifiedTableRoutesResolveWithoutTopLevelCollision) {
  config_->tables.clear();
  config_->tables.push_back(table_context_.config);

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json search_body;
  search_body["q"] = "machine";
  // Qualified single-segment identity resolves the table.
  auto search_res = client.Post("/tables/testdb.test/search", search_body.dump(), "application/json");
  ASSERT_TRUE(search_res);
  ASSERT_EQ(search_res->status, 200) << search_res->body;
  auto search_json = json::parse(search_res->body);
  EXPECT_EQ(search_json["count"], 1);
  ASSERT_EQ(search_json["results"].size(), 1);
  EXPECT_EQ(search_json["results"][0]["primary_key"], "article_1");

  json count_body;
  count_body["q"] = "machine";
  auto count_res = client.Post("/tables/testdb.test/count", count_body.dump(), "application/json");
  ASSERT_TRUE(count_res);
  ASSERT_EQ(count_res->status, 200) << count_res->body;
  EXPECT_EQ(json::parse(count_res->body)["count"], 1);

  auto get_res = client.Get("/tables/testdb.test/article_1");
  ASSERT_TRUE(get_res);
  ASSERT_EQ(get_res->status, 200) << get_res->body;
  EXPECT_EQ(json::parse(get_res->body)["primary_key"], "article_1");

  // In a single-database config, the bare identity resolves to the same table.
  auto bare_res = client.Post("/tables/test/search", search_body.dump(), "application/json");
  ASSERT_TRUE(bare_res);
  ASSERT_EQ(bare_res->status, 200) << bare_res->body;
  EXPECT_EQ(json::parse(bare_res->body)["count"], 1);
}

TEST_F(HttpServerTest, GetNotFoundIncrementsCommandStats) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  uint64_t before = http_server_->GetStats().GetCommandCount(query::QueryType::GET);
  auto res = client.Get("/tables/test/missing_article");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);
  EXPECT_EQ(http_server_->GetStats().GetCommandCount(query::QueryType::GET), before + 1);
}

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

TEST_F(HttpServerTest, SearchReplacesInvalidUtf8InJsonResponse) {
  std::string invalid_pk = "bad";
  invalid_pk.push_back(static_cast<char>(0xff));
  invalid_pk += "pk";

  std::string invalid_filter = "latin";
  invalid_filter.push_back(static_cast<char>(0xff));
  invalid_filter += "value";

  storage::FilterMap filters;
  filters["raw"] = invalid_filter;
  auto doc_id = doc_store_->AddDocument(invalid_pk, filters);
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, "invalid utf8 payload");

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "invalid";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);
  EXPECT_NE(res->body.find("\xef\xbf\xbd"), std::string::npos);

  auto body = json::parse(res->body);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_FALSE(body["results"][0].contains("doc_id"));
  EXPECT_TRUE(body["results"][0]["primary_key"].get<std::string>().find("\xef\xbf\xbd") != std::string::npos);
  EXPECT_TRUE(body["results"][0]["filters"]["raw"].get<std::string>().find("\xef\xbf\xbd") != std::string::npos);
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

TEST_F(HttpServerTest, SearchSupportsJsonSort) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "e";
  request_body["limit"] = 3;
  request_body["sort"] = {{"column", "status"}, {"order", "ASC"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  ASSERT_EQ(body["results"].size(), 3);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_3");
}

TEST_F(HttpServerTest, SearchSupportsJsonScoreSort) {
  auto short_doc = doc_store_->AddDocument("rank_short", {});
  auto repeat_doc = doc_store_->AddDocument("rank_repeat", {});
  ASSERT_TRUE(short_doc.has_value());
  ASSERT_TRUE(repeat_doc.has_value());
  index_->AddDocument(*short_doc, "alpha");
  index_->AddDocument(*repeat_doc, "alpha alpha alpha");
  doc_store_->SetNormalizedText(*short_doc, "alpha");
  doc_store_->SetNormalizedText(*repeat_doc, "alpha alpha alpha");
  table_context_.bm25_stats.total_doc_length.store(22, std::memory_order_relaxed);
  table_context_.bm25_stats.doc_count.store(2, std::memory_order_relaxed);
  config_->bm25.enable = true;

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "alpha";
  request_body["sort"] = {{"column", "_score"}, {"order", "DESC"}};
  request_body["limit"] = 2;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  ASSERT_EQ(body["results"].size(), 2);
  EXPECT_EQ(body["results"][0]["primary_key"], "rank_repeat");
  EXPECT_EQ(body["results"][1]["primary_key"], "rank_short");
}

TEST_F(HttpServerTest, SearchScoreSortRejectsWhenTextStorageDisabled) {
  doc_store_->SetStoreTexts(false);

  auto doc_id = doc_store_->AddDocument("rank_no_text", {});
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, "alpha");
  table_context_.bm25_stats.total_doc_length.store(5, std::memory_order_relaxed);
  table_context_.bm25_stats.doc_count.store(1, std::memory_order_relaxed);
  config_->bm25.enable = true;

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "alpha";
  request_body["sort"] = {{"column", "_score"}, {"order", "DESC"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  EXPECT_NE(res->body.find("SORT _score requires normalized text in the document store"), std::string::npos);
  EXPECT_NE(res->body.find("memory.verify_text controls substring post-filtering only"), std::string::npos);
  EXPECT_EQ(res->body.find("Set memory.verify_text"), std::string::npos);
}

TEST_F(HttpServerTest, HighlightReportsMissingTextWithoutMisleadingVerifyTextHint) {
  doc_store_->SetStoreTexts(false);

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  const json request_body = {
      {"q", "machine"},
      {"highlight", {{"open_tag", "<b>"}, {"close_tag", "</b>"}}},
  };

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  EXPECT_NE(res->body.find("HIGHLIGHT requires normalized text in the document store"), std::string::npos);
  EXPECT_NE(res->body.find("memory.verify_text controls substring post-filtering only"), std::string::npos);
  EXPECT_EQ(res->body.find("Set memory.verify_text"), std::string::npos);
}

TEST_F(HttpServerTest, SearchSupportsJsonFuzzy) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machime";
  request_body["fuzzy"] = 1;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_1");
}

TEST_F(HttpServerTest, SearchAppliesJsonFuzzyToBooleanTerms) {
  auto article1 = doc_store_->GetDocId("article_1");
  auto article3 = doc_store_->GetDocId("article_3");
  ASSERT_TRUE(article1.has_value());
  ASSERT_TRUE(article3.has_value());
  doc_store_->SetNormalizedText(*article1, "machine learning");
  doc_store_->SetNormalizedText(*article3, "old article");
  config_->memory.verify_text = "all";

  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machime OR old";
  request_body["mode"] = "boolean";
  request_body["fuzzy"] = 1;

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  auto body = json::parse(res->body);
  ASSERT_EQ(body["count"], 2);
  std::set<std::string> primary_keys;
  for (const auto& result : body["results"]) {
    primary_keys.insert(result["primary_key"].get<std::string>());
  }
  EXPECT_EQ(primary_keys, (std::set<std::string>{"article_1", "article_3"}));
}

TEST_F(HttpServerTest, SearchAppliesSynonymsToBooleanNotTerms) {
  auto automobile = doc_store_->AddDocument("automobile", {}, "vehicle automobile");
  auto bicycle = doc_store_->AddDocument("bicycle", {}, "vehicle bicycle");
  ASSERT_TRUE(automobile.has_value());
  ASSERT_TRUE(bicycle.has_value());
  index_->AddDocument(*automobile, "vehicle automobile");
  index_->AddDocument(*bicycle, "vehicle bicycle");
  table_context_.synonym_dict = MakeHttpTestSynonymDictionary({{"car", "automobile"}});
  ASSERT_NE(table_context_.synonym_dict, nullptr);

  ASSERT_TRUE(http_server_->Start());
  httplib::Client client("127.0.0.1", port_);

  const json request_body = {{"q", "vehicle AND NOT car"}, {"mode", "boolean"}};
  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  auto body = json::parse(res->body);
  ASSERT_EQ(body["count"], 1) << res->body;
  EXPECT_EQ(body["results"][0]["primary_key"], "bicycle");
}

TEST_F(HttpServerTest, SearchSupportsJsonHighlight) {
  auto doc_id = doc_store_->GetDocId("article_1");
  ASSERT_TRUE(doc_id.has_value());
  doc_store_->SetNormalizedText(*doc_id, "machine learning");
  doc_store_->SetOriginalText(*doc_id, "Machine ＬＥＡＲＮＩＮＧ");

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  request_body["highlight"] = {
      {"open_tag", "<strong>"}, {"close_tag", "</strong>"}, {"snippet_length", 50}, {"max_fragments", 1}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  ASSERT_EQ(body["results"].size(), 1);
  ASSERT_TRUE(body["results"][0].contains("highlight"));
  EXPECT_NE(body["results"][0]["highlight"].get<std::string>().find("<strong>Machine</strong>"), std::string::npos);
  EXPECT_NE(body["results"][0]["highlight"].get<std::string>().find("ＬＥＡＲＮＩＮＧ"), std::string::npos);
}

// FUZZY does not expand synonyms, so a snippet must not mark one as a match.
TEST_F(HttpServerTest, FuzzyHighlightDoesNotMarkUnsearchedSynonym) {
  auto doc_id = doc_store_->AddDocument("article_synonym", {}, "car automobile");
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, "car automobile");
  table_context_.synonym_dict = MakeHttpTestSynonymDictionary({{"car", "automobile"}});
  ASSERT_NE(table_context_.synonym_dict, nullptr);
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("http://127.0.0.1:" + std::to_string(port_));
  const auto snippet = [&client](const json& request) {
    const auto res = client.Post("/tables/test/search", request.dump(), "application/json");
    if (!res || res->status != 200) {
      return res ? res->body : std::string("no response");
    }
    const json body = json::parse(res->body);
    for (const auto& result : body.at("results")) {
      if (result.value("primary_key", "") == "article_synonym") {
        return result.value("highlight", "");
      }
    }
    return std::string("document not returned");
  };

  json request = {{"q", "car"}, {"highlight", json::object()}};
  EXPECT_EQ(snippet(request), "<em>car</em> <em>automobile</em>");
  request["fuzzy"] = 1;
  EXPECT_EQ(snippet(request), "<em>car</em> automobile");
}

TEST_F(HttpServerTest, SearchHighlightUsesBooleanAstTerms) {
  auto doc_id1 = doc_store_->GetDocId("article_1");
  auto doc_id2 = doc_store_->GetDocId("article_2");
  ASSERT_TRUE(doc_id1.has_value());
  ASSERT_TRUE(doc_id2.has_value());
  doc_store_->SetNormalizedText(*doc_id1, "machine learning");
  doc_store_->SetNormalizedText(*doc_id2, "breaking news");

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine OR news";
  request_body["mode"] = "boolean";
  request_body["highlight"] = {
      {"open_tag", "<strong>"}, {"close_tag", "</strong>"}, {"snippet_length", 80}, {"max_fragments", 1}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  ASSERT_EQ(body["results"].size(), 2);

  std::map<std::string, std::string> highlights;
  for (const auto& result : body["results"]) {
    highlights[result["primary_key"].get<std::string>()] = result["highlight"].get<std::string>();
  }
  EXPECT_NE(highlights["article_1"].find("<strong>machine</strong>"), std::string::npos);
  EXPECT_NE(highlights["article_2"].find("<strong>news</strong>"), std::string::npos);
}

TEST_F(HttpServerTest, SearchHighlightExpandsMultiWordNgramAndTerms) {
  storage::FilterMap filters;
  filters["category"] = std::string("tech");
  const std::string text = "machine advanced learning";
  auto doc_id = doc_store_->AddDocument("article_split_phrase", filters, text);
  ASSERT_TRUE(doc_id.has_value());
  index_->AddDocument(*doc_id, text);

  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine learning";
  request_body["limit"] = 10;
  request_body["highlight"] = {
      {"open_tag", "<strong>"}, {"close_tag", "</strong>"}, {"snippet_length", 80}, {"max_fragments", 1}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  std::map<std::string, std::string> highlights;
  for (const auto& result : body["results"]) {
    highlights[result["primary_key"].get<std::string>()] = result["highlight"].get<std::string>();
  }

  ASSERT_NE(highlights.find("article_split_phrase"), highlights.end()) << res->body;
  EXPECT_NE(highlights["article_split_phrase"].find("<strong>machine</strong>"), std::string::npos);
  EXPECT_NE(highlights["article_split_phrase"].find("<strong>learning</strong>"), std::string::npos);
}

TEST_F(HttpServerTest, SearchRejectsOversizedHighlightTags) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine";
  // 257 bytes — one over the 256-byte cap.
  request_body["highlight"] = {{"open_tag", std::string(257, 'a')}, {"close_tag", "</strong>"}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  const auto error_str = body["error"].get<std::string>();
  EXPECT_NE(error_str.find("open_tag"), std::string::npos);
  EXPECT_NE(error_str.find("at most 256 bytes"), std::string::npos);
}

TEST_F(HttpServerTest, SearchCountsJsonFiltersAndHighlightTagsTowardQueryLength) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);
  json request_body;
  request_body["q"] = "x";
  request_body["filters"] = {{"status", std::string(50, 'a')}};
  request_body["highlight"] = {{"open_tag", std::string(40, 'b')}, {"close_tag", std::string(40, 'c')}};

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  const auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQueryTooLong));
  EXPECT_NE(body["error"].get<std::string>().find("Query expression length"), std::string::npos);
}

TEST_F(HttpServerTest, SearchInvalidBooleanExpressionReturnsBadRequest) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  json request_body;
  request_body["q"] = "machine OR";
  request_body["mode"] = "boolean";

  auto res = client.Post("/tables/test/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);

  auto body = json::parse(res->body);
  ASSERT_TRUE(body.contains("error"));
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQueryExpressionParseError));
  EXPECT_NE(body["error"].get<std::string>().find("Invalid boolean search expression"), std::string::npos);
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

TEST_F(HttpServerTest, SearchTextlessListsEveryRow) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  auto res = client.Post("/tables/test/search", json{{"limit", 10}}.dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  auto body = json::parse(res->body);
  EXPECT_EQ(body["count"], 3);
  std::vector<std::string> keys;
  for (const auto& row : body["results"]) {
    keys.push_back(row["primary_key"].get<std::string>());
  }
  EXPECT_EQ(keys, (std::vector<std::string>{"article_3", "article_2", "article_1"}));

  // The count reports every match while the page holds one.
  res = client.Post("/tables/test/search", json{{"limit", 1}, {"offset", 1}}.dump(), "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 3);
  ASSERT_EQ(body["results"].size(), 1U);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_2");

  res = client.Post("/tables/test/search", json{{"filters", {{"category", {{"op", "IS NULL"}}}}}}.dump(),
                    "application/json");
  ASSERT_TRUE(res);
  ASSERT_EQ(res->status, 200) << res->body;
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  ASSERT_EQ(body["results"].size(), 1U);
  EXPECT_EQ(body["results"][0]["primary_key"], "article_3");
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

TEST_F(HttpServerTest, TextlessSearchRefusesClausesThatNeedSearchText) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  struct Rejected {
    json body;
    mygram::utils::ErrorCode code;
    std::string message;
  };
  const std::vector<Rejected> cases = {
      {{{"highlight", json::object()}}, mygram::utils::ErrorCode::kQuerySyntaxError, "HIGHLIGHT requires search text"},
      {{{"fuzzy", 1}}, mygram::utils::ErrorCode::kQuerySyntaxError, "FUZZY requires search text"},
      {{{"sort", {{"column", "_score"}, {"order", "DESC"}}}},
       mygram::utils::ErrorCode::kQueryInvalidSort,
       "SORT _score requires search text"},
  };
  for (const auto& rejected : cases) {
    auto res = client.Post("/tables/test/search", rejected.body.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 400) << res->body;
    const auto body = json::parse(res->body);
    EXPECT_EQ(body["error_code"], static_cast<int>(rejected.code)) << res->body;
    EXPECT_EQ(body["error"], rejected.message) << res->body;
  }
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

/**
 * @brief Test that HTTP search uses CacheManager
 *
 * With the cache enabled, HTTP search is served from the cache instead of
 * performing a full index scan.
 */
TEST_F(HttpServerTest, SearchUsesCacheManager) {
  // Create a simple TcpServer to get cache manager
  const uint16_t tcp_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(tcp_port, 0);
  ServerConfig tcp_config;
  tcp_config.host = "127.0.0.1";
  tcp_config.port = tcp_port;
  tcp_config.worker_threads = 2;

  // Enable cache in config
  config_->cache.enabled = true;
  config_->cache.max_memory_bytes = 10 * 1024 * 1024;
  config_->cache.min_query_cost_ms = 0.0;

  TcpServer tcp_server(tcp_config, table_contexts_, "./dumps", config_.get(), nullptr);
  ASSERT_TRUE(tcp_server.Start());

  // Create HTTP server with cache manager from TCP server
  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

  HttpServer http_server(http_config, table_contexts_, config_.get(), nullptr, tcp_server.GetCacheManager(),
                         tcp_server.GetDumpLoadInProgressFlag());
  ASSERT_TRUE(http_server.Start());

  httplib::Client client("127.0.0.1", http_port);

  json request_body;
  request_body["q"] = "machine";
  request_body["limit"] = 10;

  // First request - cache miss
  auto res1 = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res1);
  EXPECT_EQ(res1->status, 200);
  auto body1 = json::parse(res1->body);
  EXPECT_GT(body1["count"], 0);

  // Second identical request - should hit cache
  auto res2 = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res2);
  EXPECT_EQ(res2->status, 200);
  auto body2 = json::parse(res2->body);

  // Results should be identical
  EXPECT_EQ(body1["count"], body2["count"]);
  EXPECT_EQ(body1["results"].size(), body2["results"].size());

  // Verify cache statistics increased
  auto info_res = client.Get("/info");
  ASSERT_TRUE(info_res);
  auto info_body = json::parse(info_res->body);
  ASSERT_TRUE(info_body.contains("cache"));
  ASSERT_TRUE(info_body["cache"]["enabled"].get<bool>());
  EXPECT_GT(info_body["cache"]["total_queries"].get<int>(), 0);

  auto* cache_manager = tcp_server.GetCacheManager();
  ASSERT_NE(cache_manager, nullptr);
  auto stats_after_hit = cache_manager->GetStatistics();
  EXPECT_GT(stats_after_hit.cache_hits, 0U);

  cache_manager->ClearTable("testdb.test");

  auto res3 = client.Post("/tables/test/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res3);
  EXPECT_EQ(res3->status, 200);
  auto stats_after_clear = cache_manager->GetStatistics();
  EXPECT_EQ(stats_after_clear.cache_hits, stats_after_hit.cache_hits)
      << "Qualified ClearTable must remove entries inserted through bare HTTP route";
  EXPECT_GT(stats_after_clear.cache_misses, stats_after_hit.cache_misses);

  http_server.Stop();
  EXPECT_TRUE(tcp_server.Stop());
}

/**
 * @brief Test for concurrent search requests to detect QueryParser data race
 *
 * Each request uses its own QueryParser, so concurrent requests do not race.
 */
TEST_F(HttpServerTest, ConcurrentSearchRequestsNoDataRace) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client("127.0.0.1", port_);

  // Launch multiple threads making concurrent search requests
  const int num_threads = 10;
  const int requests_per_thread = 5;
  std::vector<std::thread> threads;
  std::atomic<int> success_count{0};
  std::atomic<int> failure_count{0};

  for (int i = 0; i < num_threads; i++) {
    threads.emplace_back([this, &client, &success_count, &failure_count, requests_per_thread]() {
      httplib::Client thread_client("127.0.0.1", port_);
      for (int j = 0; j < requests_per_thread; j++) {
        json request_body;
        request_body["q"] = (j % 2 == 0) ? "machine" : "news";
        request_body["limit"] = 10;

        auto res = thread_client.Post("/tables/test/search", request_body.dump(), "application/json");
        if (res && res->status == 200) {
          auto body = json::parse(res->body);
          if (body.contains("results")) {
            success_count++;
          } else {
            failure_count++;
          }
        } else {
          failure_count++;
        }
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // All requests should succeed (no data race causing errors)
  EXPECT_EQ(success_count.load(), num_threads * requests_per_thread);
  EXPECT_EQ(failure_count.load(), 0);
}

/**
 * @brief Test HTTP /search respects api.default_limit configuration
 */
TEST(HttpServerIntegrationTest, SearchRespectsDefaultLimit) {
  // Create table context with many documents
  TableContext table_context;
  table_context.name = "test";
  table_context.config.ngram_size = 1;
  table_context.index = std::make_unique<index::Index>(1);
  table_context.doc_store = std::make_unique<storage::DocumentStore>();

  // Add 150 documents (more than default limit)
  for (int i = 0; i < 150; ++i) {
    auto doc_id = table_context.doc_store->AddDocument("doc_" + std::to_string(i), {});
    table_context.index->AddDocument(*doc_id, "test content");
  }

  std::unordered_map<std::string, TableContext*> table_contexts;
  table_contexts["test"] = &table_context;

  // Create config with CUSTOM default_limit = 20 (NOT 100!)
  config::Config full_config;
  full_config.api.default_limit = 20;  // Custom limit!
  full_config.api.max_query_length = 10000;

  const uint16_t tcp_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(tcp_port, 0);

  // Start TCP server (for completeness, though we're testing HTTP)
  ServerConfig tcp_config;
  tcp_config.host = "127.0.0.1";
  tcp_config.port = tcp_port;
  tcp_config.default_limit = 20;  // Same limit

  TcpServer tcp_server(tcp_config, table_contexts, "./dumps", &full_config, nullptr);
  ASSERT_TRUE(tcp_server.Start());

  // Start HTTP server
  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

  HttpServer http_server(http_config, table_contexts, &full_config, nullptr, nullptr, nullptr,
                         tcp_server.GetMutableStats());
  ASSERT_TRUE(http_server.Start());
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  httplib::Client http_client("127.0.0.1", http_port);
  http_client.set_read_timeout(std::chrono::seconds(5));

  // Test 1: Search WITHOUT explicit limit - should use default_limit=20
  {
    json request_body;
    request_body["q"] = "test";
    // NO "limit" field!

    auto res = http_client.Post("/tables/test/search", request_body.dump(), "application/json");
    ASSERT_TRUE(res) << "HTTP search request failed";
    EXPECT_EQ(res->status, 200);

    auto body = json::parse(res->body);
    ASSERT_TRUE(body.contains("limit"));
    ASSERT_TRUE(body.contains("results"));

    // The limit field should reflect default_limit=20, NOT 100!
    EXPECT_EQ(body["limit"].get<int>(), 20) << "Without explicit LIMIT, should use api.default_limit=20";

    // Results should be limited to 20, even though we have 150 documents
    EXPECT_EQ(body["results"].size(), 20) << "Should return only 20 results (default_limit)";
    EXPECT_EQ(body["count"].get<int>(), 150) << "Total count should be 150";
  }

  // Test 2: Search WITH explicit limit=50 - should override default
  {
    json request_body;
    request_body["q"] = "test";
    request_body["limit"] = 50;  // Explicit limit

    auto res = http_client.Post("/tables/test/search", request_body.dump(), "application/json");
    ASSERT_TRUE(res) << "HTTP search request failed";
    EXPECT_EQ(res->status, 200);

    auto body = json::parse(res->body);

    // Should use explicit limit=50
    EXPECT_EQ(body["limit"].get<int>(), 50) << "With explicit LIMIT, should use that value";
    EXPECT_EQ(body["results"].size(), 50) << "Should return 50 results (explicit limit)";
    EXPECT_EQ(body["count"].get<int>(), 150);
  }

  // Test 3: Runtime API config updates affect subsequent HTTP requests.
  http_server.UpdateApiConfig(5, 15);
  {
    json request_body;
    request_body["q"] = "test";

    auto res = http_client.Post("/tables/test/search", request_body.dump(), "application/json");
    ASSERT_TRUE(res) << "HTTP search request failed";
    EXPECT_EQ(res->status, 200);

    auto body = json::parse(res->body);
    EXPECT_EQ(body["limit"].get<int>(), 5) << "Runtime api.default_limit must affect HTTP search";
    EXPECT_EQ(body["results"].size(), 5) << "Should return only 5 results after runtime default_limit update";
    EXPECT_EQ(body["count"].get<int>(), 150);
  }
  {
    json request_body;
    request_body["q"] = std::string(20, 'a');

    auto res = http_client.Post("/tables/test/search", request_body.dump(), "application/json");
    ASSERT_TRUE(res) << "HTTP search request failed";
    EXPECT_EQ(res->status, 400);
    EXPECT_NE(res->body.find("exceeds maximum allowed length of 15"), std::string::npos) << res->body;
  }

  http_server.Stop();
  EXPECT_TRUE(tcp_server.Stop());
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
  std::unique_lock<std::shared_mutex> exclusive(*table_context_.generation_mutex);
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
