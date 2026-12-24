/**
 * @file http_server_table_test.cpp
 * @brief HTTP server tests with several tables, table names and n-gram sizes
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <chrono>
#include <memory>
#include <nlohmann/json.hpp>
#include <thread>
#include <utility>
#include <vector>

#include "config/config.h"
#include "http_server_test_helpers.h"
#include "index/index.h"
#include "server/http_server.h"
#include "server/tcp_server.h"  // For TableContext definition
#include "storage/document_store.h"
#include "support/network_test_utils.h"

using json = nlohmann::json;

namespace mygramdb {
namespace server {

/**
 * @brief Multi-table HTTP server test fixture
 */
class HttpServerMultiTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create table1 - exactly like HttpServerTest
    {
      auto index = std::make_unique<index::Index>(1);
      auto doc_store = std::make_unique<storage::DocumentStore>();

      storage::FilterMap filters1;
      filters1["category"] = std::string("tech");
      auto doc_id1 = doc_store->AddDocument("tech_1", filters1);

      storage::FilterMap filters2;
      filters2["category"] = std::string("tech");
      auto doc_id2 = doc_store->AddDocument("tech_2", filters2);

      index->AddDocument(*doc_id1, "machine learning");
      index->AddDocument(*doc_id2, "deep learning");

      table_context1_.name = "table1";
      table_context1_.config.ngram_size = 1;
      table_context1_.index = std::move(index);
      table_context1_.doc_store = std::move(doc_store);
    }

    // Create table2 - exactly like HttpServerTest
    {
      auto index = std::make_unique<index::Index>(1);
      auto doc_store = std::make_unique<storage::DocumentStore>();

      storage::FilterMap filters1;
      filters1["category"] = std::string("news");
      auto doc_id1 = doc_store->AddDocument("news_1", filters1);

      storage::FilterMap filters2;
      filters2["category"] = std::string("news");
      auto doc_id2 = doc_store->AddDocument("news_2", filters2);

      index->AddDocument(*doc_id1, "breaking news");
      index->AddDocument(*doc_id2, "world news");

      table_context2_.name = "table2";
      table_context2_.config.ngram_size = 1;
      table_context2_.index = std::move(index);
      table_context2_.doc_store = std::move(doc_store);
    }

    // Store table contexts
    table_contexts_["table1"] = &table_context1_;
    table_contexts_["table2"] = &table_context2_;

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
    config_->replication.enable = false;
    config_->replication.server_id = 12345;

    // Create HTTP server
    HttpServerConfig http_config;
    http_config.bind = "127.0.0.1";
    http_config.port = port_;
    http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

    http_server_ = std::make_unique<HttpServer>(http_config, table_contexts_, config_.get(), nullptr);
  }

  void TearDown() override {
    if (http_server_ && http_server_->IsRunning()) {
      http_server_->Stop();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  TableContext table_context1_;
  TableContext table_context2_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t port_ = 0;
};

TEST_F(HttpServerMultiTableTest, SearchDifferentTables) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client(LoopbackUrl(port_));

  // Search table1
  json request1;
  request1["q"] = "machine";
  request1["limit"] = 10;

  auto res1 = client.Post("/tables/table1/search", request1.dump(), "application/json");
  ASSERT_TRUE(res1);
  EXPECT_EQ(res1->status, 200);

  auto body1 = json::parse(res1->body);
  EXPECT_EQ(body1["count"], 1);
  EXPECT_EQ(body1["results"][0]["primary_key"], "tech_1");

  // Search table2
  json request2;
  request2["q"] = "news";
  request2["limit"] = 10;

  auto res2 = client.Post("/tables/table2/search", request2.dump(), "application/json");
  ASSERT_TRUE(res2);
  EXPECT_EQ(res2->status, 200);

  auto body2 = json::parse(res2->body);
  EXPECT_EQ(body2["count"], 2);  // Both documents contain "news"
  EXPECT_GT(body2["results"].size(), 0);
}

TEST_F(HttpServerMultiTableTest, GetDocumentFromDifferentTables) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client(LoopbackUrl(port_));

  // Get from table1
  auto res1 = client.Get("/tables/table1/tech_1");
  ASSERT_TRUE(res1);
  EXPECT_EQ(res1->status, 200);

  auto body1 = json::parse(res1->body);
  EXPECT_EQ(body1["primary_key"], "tech_1");
  EXPECT_EQ(body1["filters"]["category"], "tech");

  // Get from table2
  auto res2 = client.Get("/tables/table2/news_1");
  ASSERT_TRUE(res2);
  EXPECT_EQ(res2->status, 200);

  auto body2 = json::parse(res2->body);
  EXPECT_EQ(body2["primary_key"], "news_1");
  EXPECT_EQ(body2["filters"]["category"], "news");
}

TEST_F(HttpServerMultiTableTest, InfoShowsMultipleTables) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client(LoopbackUrl(port_));
  auto res = client.Get("/info");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);

  // Should show aggregated stats (2 documents per table = 4 total)
  EXPECT_EQ(body["index"]["total_documents"], 4);

  // Should have per-table breakdown
  EXPECT_TRUE(body.contains("tables"));
  EXPECT_TRUE(body["tables"].contains("table1"));
  EXPECT_TRUE(body["tables"].contains("table2"));

  // Both tables use ngram_size=1 and have 2 documents each
  EXPECT_EQ(body["tables"]["table1"]["ngram_size"], 1);
  EXPECT_EQ(body["tables"]["table1"]["documents"], 2);

  EXPECT_EQ(body["tables"]["table2"]["ngram_size"], 1);
  EXPECT_EQ(body["tables"]["table2"]["documents"], 2);
}

TEST_F(HttpServerMultiTableTest, TableIsolation) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client(LoopbackUrl(port_));

  // Search for "machine" in table1 - should find it
  json request1;
  request1["q"] = "machine";
  request1["limit"] = 10;

  auto res1 = client.Post("/tables/table1/search", request1.dump(), "application/json");
  ASSERT_TRUE(res1);
  EXPECT_EQ(res1->status, 200);
  auto body1 = json::parse(res1->body);
  EXPECT_EQ(body1["count"], 1);

  // Search for "machine" in table2 - should NOT find it
  json request2;
  request2["q"] = "machine";
  request2["limit"] = 10;

  auto res2 = client.Post("/tables/table2/search", request2.dump(), "application/json");
  ASSERT_TRUE(res2);
  EXPECT_EQ(res2->status, 200);
  auto body2 = json::parse(res2->body);
  EXPECT_EQ(body2["count"], 0);  // No results in table2
}

TEST_F(HttpServerMultiTableTest, InvalidTableName) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client(LoopbackUrl(port_));

  // Try to search non-existent table
  json request;
  request["q"] = "test";
  request["limit"] = 10;

  auto res = client.Post("/tables/nonexistent/search", request.dump(), "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 404);

  auto body = json::parse(res->body);
  EXPECT_TRUE(body.contains("error"));
  EXPECT_TRUE(body["error"].get<std::string>().find("Table not found") != std::string::npos);
}

TEST_F(HttpServerMultiTableTest, DifferentNgramSizes) {
  auto index = std::make_unique<index::Index>(2);
  auto doc_store = std::make_unique<storage::DocumentStore>();
  const auto breaking_id = doc_store->AddDocument("news_1", {});
  const auto world_id = doc_store->AddDocument("news_2", {});
  ASSERT_TRUE(breaking_id);
  ASSERT_TRUE(world_id);
  index->AddDocument(*breaking_id, "breaking news");
  index->AddDocument(*world_id, "world news");
  table_context2_.config.ngram_size = 2;
  table_context2_.index = std::move(index);
  table_context2_.doc_store = std::move(doc_store);

  ASSERT_TRUE(http_server_->Start());
  httplib::Client client(LoopbackUrl(port_));

  const auto info_response = client.Get("/info");
  ASSERT_TRUE(info_response);
  ASSERT_EQ(info_response->status, 200);
  const auto info = json::parse(info_response->body);
  EXPECT_EQ(info["tables"]["table1"]["ngram_size"], 1);
  EXPECT_EQ(info["tables"]["table2"]["ngram_size"], 2);

  json request;
  request["q"] = "breaking";
  request["limit"] = 10;
  const auto search_response = client.Post("/tables/table2/search", request.dump(), "application/json");
  ASSERT_TRUE(search_response);
  ASSERT_EQ(search_response->status, 200);
  EXPECT_EQ(json::parse(search_response->body)["count"], 1);
}

// Test fixture for kanji_ngram_size testing
class HttpServerKanjiTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Create index with kanji_ngram_size configured
    // ngram_size = 1 for ASCII, kanji_ngram_size = 2 for CJK
    auto index = std::make_unique<index::Index>(1, 2);
    auto doc_store = std::make_unique<storage::DocumentStore>();

    // Add Japanese test documents
    auto doc_id1 = doc_store->AddDocument("jp_article_1", {});
    auto doc_id2 = doc_store->AddDocument("jp_article_2", {});

    // Index Japanese documents with kanji_ngram_size=2
    index->AddDocument(*doc_id1, "機械学習");      // Machine learning
    index->AddDocument(*doc_id2, "深層学習技術");  // Deep learning technology

    // Create table context with kanji_ngram_size
    table_context_.name = "test_kanji";
    table_context_.config.ngram_size = 1;
    table_context_.config.kanji_ngram_size = 2;  // Different from ngram_size
    table_context_.index = std::move(index);
    table_context_.doc_store = std::move(doc_store);

    index_ = table_context_.index.get();
    doc_store_ = table_context_.doc_store.get();

    table_contexts_["test_kanji"] = &table_context_;

    port_ = testing::FindAvailableLoopbackPort();
    ASSERT_GT(port_, 0);

    // Create config
    config_ = std::make_unique<config::Config>();
    config_->api.http.enable = true;
    config_->api.http.bind = "127.0.0.1";
    config_->api.http.port = port_;

    // Create HTTP server
    HttpServerConfig http_config;
    http_config.bind = "127.0.0.1";
    http_config.port = port_;
    http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost
    http_config.enable_cors = false;

    http_server_ = std::make_unique<HttpServer>(http_config, table_contexts_, config_.get(), nullptr);
  }

  void TearDown() override {
    if (http_server_ && http_server_->IsRunning()) {
      http_server_->Stop();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  index::Index* index_;
  storage::DocumentStore* doc_store_;
  TableContext table_context_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t port_ = 0;
};

TEST_F(HttpServerKanjiTest, SearchWithKanjiNgramSize) {
  ASSERT_TRUE(http_server_->Start());

  httplib::Client client(LoopbackUrl(port_));

  // Search for "学習" (learning) - should match both documents
  json request_body;
  request_body["q"] = "学習";
  request_body["limit"] = 10;

  auto res = client.Post("/tables/test_kanji/search", request_body.dump(), "application/json");

  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200);

  auto body = json::parse(res->body);
  // With kanji_ngram_size=2, "学習" should be properly tokenized as a single bigram
  // Both documents contain "学習" so both should match
  EXPECT_EQ(body["count"], 2);
  ASSERT_EQ(body["results"].size(), 2);

  // Search for "機械" (machine) - should match only first document
  request_body["q"] = "機械";
  res = client.Post("/tables/test_kanji/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "jp_article_1");

  // Search for "深層" (deep) - should match only second document
  request_body["q"] = "深層";
  res = client.Post("/tables/test_kanji/search", request_body.dump(), "application/json");
  ASSERT_TRUE(res);
  body = json::parse(res->body);
  EXPECT_EQ(body["count"], 1);
  EXPECT_EQ(body["results"][0]["primary_key"], "jp_article_2");
}

// Test for Issue 1: HTTP routes should support non-alphanumeric table names
TEST(HttpServerRegressionTest, NonAlphanumericTableNames) {
  // Create tables with dashes, dots, and unicode characters
  std::unordered_map<std::string, TableContext*> table_contexts;
  TableContext ctx1, ctx2, ctx3;

  // Table with dash
  ctx1.name = "my-table";
  ctx1.config.ngram_size = 1;
  ctx1.index = std::make_unique<index::Index>(1);
  ctx1.doc_store = std::make_unique<storage::DocumentStore>();
  storage::FilterMap filters1;
  filters1["status"] = static_cast<int64_t>(1);
  auto doc_id1 = ctx1.doc_store->AddDocument("doc1", filters1);
  ctx1.index->AddDocument(*doc_id1, "hello world");
  table_contexts["my-table"] = &ctx1;

  // Table with dot
  ctx2.name = "table.name";
  ctx2.config.ngram_size = 1;
  ctx2.index = std::make_unique<index::Index>(1);
  ctx2.doc_store = std::make_unique<storage::DocumentStore>();
  storage::FilterMap filters2;
  filters2["count"] = static_cast<int64_t>(42);
  auto doc_id2 = ctx2.doc_store->AddDocument("doc2", filters2);
  ctx2.index->AddDocument(*doc_id2, "test data");
  table_contexts["table.name"] = &ctx2;

  // Table with unicode (Japanese)
  ctx3.name = "テーブル";
  ctx3.config.ngram_size = 1;
  ctx3.index = std::make_unique<index::Index>(1);
  ctx3.doc_store = std::make_unique<storage::DocumentStore>();
  storage::FilterMap filters3;
  filters3["value"] = std::string("test");
  auto doc_id3 = ctx3.doc_store->AddDocument("doc3", filters3);
  ctx3.index->AddDocument(*doc_id3, "japanese table");
  table_contexts["テーブル"] = &ctx3;

  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};  // Allow localhost

  HttpServer http_server(http_config, table_contexts, nullptr, nullptr);
  ASSERT_TRUE(http_server.Start());

  httplib::Client client("127.0.0.1", http_port);

  // Test 1: Table with dash "my-table"
  json request1;
  request1["q"] = "hello";
  auto res1 = client.Post("/tables/my-table/search", request1.dump(), "application/json");
  ASSERT_TRUE(res1) << "Should be able to access table with dash in name";
  EXPECT_EQ(res1->status, 200);
  auto body1 = json::parse(res1->body);
  EXPECT_EQ(body1["count"], 1);

  // Test 2: Table with dot "table.name"
  json request2;
  request2["q"] = "test";
  auto res2 = client.Post("/tables/table.name/search", request2.dump(), "application/json");
  ASSERT_TRUE(res2) << "Should be able to access table with dot in name";
  EXPECT_EQ(res2->status, 200);
  auto body2 = json::parse(res2->body);
  EXPECT_EQ(body2["count"], 1);

  // Test 3: Table with unicode "テーブル"
  // Note: URL encoding required for unicode
  json request3;
  request3["q"] = "japanese";
  auto encoded_table_name = httplib::encode_uri("テーブル");
  auto res3 = client.Post("/tables/" + encoded_table_name + "/search", request3.dump(), "application/json");
  ASSERT_TRUE(res3) << "Should be able to access table with unicode name";
  EXPECT_EQ(res3->status, 200);
  auto body3 = json::parse(res3->body);
  EXPECT_EQ(body3["count"], 1);

  http_server.Stop();
}

/**
 * @brief A registered table whose index or document store is missing answers 500
 *
 * A table context can be registered before its index and document store are
 * built, or be torn down while requests are still arriving. Every route that
 * resolves a table must report that as a server error rather than dereference
 * the missing member.
 */
TEST(HttpServerPointerSafetyTest, TableWithoutIndexOrDocStoreIsRejected) {
  std::unordered_map<std::string, TableContext*> table_contexts;

  TableContext ready;
  ready.name = "ready";
  ready.config.ngram_size = 1;
  ready.index = std::make_unique<index::Index>(1);
  ready.doc_store = std::make_unique<storage::DocumentStore>();
  auto ready_doc = ready.doc_store->AddDocument("doc1", {});
  ASSERT_TRUE(ready_doc.has_value());
  ready.index->AddDocument(*ready_doc, "machine learning");
  table_contexts["ready"] = &ready;

  // Registered, but its index and document store were never built.
  TableContext incomplete;
  incomplete.name = "incomplete";
  incomplete.config.ngram_size = 1;
  table_contexts["incomplete"] = &incomplete;

  const uint16_t http_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_port, 0);
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};

  HttpServer http_server(http_config, table_contexts, nullptr, nullptr);
  ASSERT_TRUE(http_server.Start());

  httplib::Client client("127.0.0.1", http_port);

  {
    json request;
    request["q"] = "machine";
    auto res = client.Post("/tables/incomplete/search", request.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 500);
    auto body = json::parse(res->body);
    EXPECT_EQ(body["error"], "Table context has null index or doc_store");
    EXPECT_EQ(body["error_code"], static_cast<std::uint16_t>(mygram::utils::ErrorCode::kInternalError));
  }

  {
    auto res = client.Get("/tables/incomplete/doc1");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 500);
    auto body = json::parse(res->body);
    EXPECT_EQ(body["error"], "Table context has null index or doc_store");
  }

  // The complete table still answers, so the guard rejects only the broken one.
  {
    json request;
    request["q"] = "machine";
    auto res = client.Post("/tables/ready/search", request.dump(), "application/json");
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 200);
  }

  http_server.Stop();
}

}  // namespace server
}  // namespace mygramdb
