/**
 * @file http_tcp_table_test.cpp
 * @brief Cross-protocol tests of table names, multiple databases and tables without initial data
 */

#include <gtest/gtest.h>
#include <httplib.h>

#include <atomic>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <nlohmann/json.hpp>
#include <vector>

#include "config/config.h"
#include "http_tcp_consistency_fixture.h"
#include "index/index.h"
#include "server/http_server.h"
#include "server/tcp_server.h"
#include "support/network_test_utils.h"
#include "tcp_server_test_helpers.h"

using json = nlohmann::json;

namespace mygramdb {
namespace server {

/// Both surfaces gate an uninitialized table the same way, through the hooks
/// the TCP server hands to the HTTP server.
class UninitializedTableParity : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();
    table_ctx_.name = "articles";
    table_ctx_.config.name = "articles";
    table_ctx_.config.database = "app";
    table_ctx_.config.ngram_size = 2;
    table_ctx_.config.primary_key = "id";
    table_ctx_.index = std::make_unique<index::Index>(2);
    table_ctx_.doc_store = std::make_unique<storage::DocumentStore>();
    auto doc_id = table_ctx_.doc_store->AddDocument("doc_1", {}, "machine learning");
    ASSERT_TRUE(doc_id.has_value());
    table_ctx_.index->AddDocument(*doc_id, table_ctx_.index->NormalizeText("machine learning"));
    table_contexts_["app.articles"] = &table_ctx_;

    config_ = std::make_unique<config::Config>();
    config_->api.http.enable = true;
    config_->api.default_limit = 10;
    config_->tables.push_back(table_ctx_.config);

    if (second_database_) {
      other_ctx_.name = "notes";
      other_ctx_.config.name = "notes";
      other_ctx_.config.database = "archive";
      other_ctx_.config.ngram_size = 2;
      other_ctx_.config.primary_key = "id";
      other_ctx_.index = std::make_unique<index::Index>(2);
      other_ctx_.doc_store = std::make_unique<storage::DocumentStore>();
      table_contexts_["archive.notes"] = &other_ctx_;
      config_->tables.push_back(other_ctx_.config);
    }

    InitialDataHooks hooks;
    hooks.is_ready = [this]() { return initialized_.load(); };
    hooks.is_table_initialized = [this](const std::string&) { return initialized_.load(); };

    ServerConfig tcp_cfg;
    tcp_cfg.host = "127.0.0.1";
    tcp_cfg.port = 0;
    tcp_cfg.allow_cidrs = {"127.0.0.1/32"};
    tcp_server_ = std::make_unique<TcpServer>(tcp_cfg, table_contexts_, "./dumps", config_.get(), nullptr, hooks);
    ASSERT_TRUE(tcp_server_->Start());
    tcp_port_ = tcp_server_->GetPort();

    const uint16_t http_port = testing::FindAvailableLoopbackPort();
    ASSERT_GT(http_port, 0);
    HttpServerConfig http_cfg;
    http_cfg.bind = "127.0.0.1";
    http_cfg.port = http_port;
    http_cfg.allow_cidrs = {"127.0.0.1/32"};
    http_server_ = std::make_unique<HttpServer>(http_cfg, table_contexts_, config_.get(), nullptr);
    tcp_server_->AttachTo(*http_server_);
    ASSERT_TRUE(http_server_->Start());
    http_port_ = http_server_->GetPort();
  }

  void TearDown() override {
    if (tcp_server_ && tcp_server_->IsRunning()) {
      EXPECT_TRUE(tcp_server_->Stop());
    }
    if (http_server_ && http_server_->IsRunning()) {
      http_server_->Stop();
    }
  }

  static constexpr const char* kMessage = "Table 'app.articles' has no initial data yet, please try again later";
  /// Set by a derived fixture's constructor to add `archive.notes`, so bare names need qualifying.
  bool second_database_ = false;
  std::atomic<bool> initialized_{false};
  TableContext table_ctx_;
  TableContext other_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

TEST_F(UninitializedTableParity, BothSurfacesRejectWithTheSameCodeAndMessage) {
  const int not_ready = static_cast<int>(mygram::utils::ErrorCode::kServerNotReady);
  httplib::Client client("127.0.0.1", http_port_);

  for (const char* command : {"SEARCH app.articles machine", "COUNT app.articles machine", "GET app.articles doc_1",
                              "FACET app.articles category"}) {
    const auto response = SendTcpRequest(tcp_port_, command);
    EXPECT_EQ(ParseTcpErrorCode(response), not_ready) << command << ": " << response;
    EXPECT_NE(response.find(kMessage), std::string::npos) << command << ": " << response;
  }

  const std::vector<httplib::Result> http_results = [&] {
    std::vector<httplib::Result> results;
    results.push_back(client.Post("/tables/app.articles/search", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Post("/tables/app.articles/count", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Get("/tables/app.articles/doc_1"));
    results.push_back(client.Post("/tables/app.articles/facet", R"({"column":"category"})", "application/json"));
    return results;
  }();
  for (const auto& res : http_results) {
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 503) << res->body;
    const auto body = json::parse(res->body);
    EXPECT_EQ(body["error_code"], not_ready) << res->body;
    EXPECT_NE(body.dump().find(kMessage), std::string::npos) << res->body;
  }
}

TEST_F(UninitializedTableParity, BothSurfacesServeOnceInitialized) {
  initialized_.store(true);
  const auto tcp_response = SendTcpRequest(tcp_port_, "COUNT app.articles machine");
  EXPECT_EQ(tcp_response.rfind("OK", 0), 0U) << tcp_response;
  httplib::Client client("127.0.0.1", http_port_);
  auto res = client.Post("/tables/app.articles/count", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 200) << res->body;
}

TEST_F(UninitializedTableParity, InfoCarriesTheSameReasonAsHealth) {
  const auto info = SendTcpRequest(tcp_port_, "INFO", true);
  httplib::Client client("127.0.0.1", http_port_);
  auto res = client.Get("/health/ready");
  ASSERT_TRUE(res);
  const std::string reason = json::parse(res->body)["reason"];
  EXPECT_NE(info.find("readiness: not_ready\r\nreadiness_reason: " + reason + "\r\n"), std::string::npos) << info;
}

/// The same uninitialized table in a configuration spanning two databases.
class UninitializedMultiDatabaseParity : public UninitializedTableParity {
 protected:
  UninitializedMultiDatabaseParity() { second_database_ = true; }
};

// Table resolution outranks the initial-data gate on both surfaces: a bare
// name the catalog could resolve uniquely is still refused as bare.
TEST_F(UninitializedMultiDatabaseParity, BareNameIsRefusedBeforeTheInitialDataGateOnBothSurfaces) {
  const int table_not_found = static_cast<int>(mygram::utils::ErrorCode::kTableNotFound);
  constexpr const char* kBareName = "Bare table names are not supported; use <database>.<table>: articles";
  httplib::Client client("127.0.0.1", http_port_);

  for (const char* command :
       {"SEARCH articles machine", "COUNT articles machine", "GET articles doc_1", "FACET articles category"}) {
    const auto response = SendTcpRequest(tcp_port_, command);
    EXPECT_EQ(ParseTcpErrorCode(response), table_not_found) << command << ": " << response;
    EXPECT_NE(response.find(kBareName), std::string::npos) << command << ": " << response;
  }

  const std::vector<httplib::Result> http_results = [&] {
    std::vector<httplib::Result> results;
    results.push_back(client.Post("/tables/articles/search", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Post("/tables/articles/count", R"({"q":"machine"})", "application/json"));
    results.push_back(client.Get("/tables/articles/doc_1"));
    results.push_back(client.Post("/tables/articles/facet", R"({"column":"category"})", "application/json"));
    return results;
  }();
  for (const auto& res : http_results) {
    ASSERT_TRUE(res);
    EXPECT_EQ(res->status, 404) << res->body;
    const auto body = json::parse(res->body);
    EXPECT_EQ(body["error_code"], table_not_found) << res->body;
    EXPECT_NE(body["error"].get<std::string>().find(kBareName), std::string::npos) << res->body;
  }

  // The qualified name still reaches the initial-data gate on both surfaces.
  const auto tcp_qualified = SendTcpRequest(tcp_port_, "COUNT app.articles machine");
  EXPECT_NE(tcp_qualified.find(kMessage), std::string::npos) << tcp_qualified;
  auto http_qualified = client.Post("/tables/app.articles/count", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(http_qualified);
  EXPECT_EQ(http_qualified->status, 503) << http_qualified->body;
}

// Table names the config accepts but the command grammar would split on:
// whitespace, `$` and an ideographic space. Both surfaces must resolve each to
// the same table and search the text the client sent.
class HttpTcpAwkwardTableNamesTest : public ::testing::Test {
 protected:
  struct TableSpec {
    std::string key;
    std::string url_name;
    std::string primary_key;
    std::string text;
  };

  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    specs_ = {
        {"app.my table", "app.my%20table", "spaced_1", "alpha beta"},
        {"app.price$", "app.price%24", "dollar_1", "alpha gamma"},
        {"app.wide\xE3\x80\x80name", "app.wide%E3%80%80name", "wide_1", "alpha delta"},
    };
    config_ = std::make_unique<config::Config>();
    config_->api.default_limit = 10;
    contexts_.resize(specs_.size());
    for (size_t i = 0; i < specs_.size(); ++i) {
      auto index = std::make_unique<index::Index>(2);
      auto doc_store = std::make_unique<storage::DocumentStore>();
      storage::FilterMap filters;
      filters["kind"] = std::string("note");
      auto doc_id = doc_store->AddDocument(specs_[i].primary_key, filters, specs_[i].text);
      ASSERT_TRUE(doc_id.has_value());
      index->AddDocument(*doc_id, index->NormalizeText(specs_[i].text));

      contexts_[i].name = specs_[i].key.substr(specs_[i].key.find('.') + 1);
      contexts_[i].config.name = contexts_[i].name;
      contexts_[i].config.database = "app";
      contexts_[i].config.ngram_size = 2;
      contexts_[i].config.primary_key = "id";
      contexts_[i].index = std::move(index);
      contexts_[i].doc_store = std::move(doc_store);
      table_contexts_[specs_[i].key] = &contexts_[i];
      config_->tables.push_back(contexts_[i].config);
    }

    ASSERT_TRUE(StartSurfacePair(table_contexts_, *config_, tcp_server_, http_server_, tcp_port_, http_port_));
  }

  void TearDown() override { StopSurfacePair(tcp_server_.get(), http_server_.get()); }

  std::vector<TableSpec> specs_;
  std::deque<TableContext> contexts_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

TEST_F(HttpTcpAwkwardTableNamesTest, SearchAndCountResolveTheSameTableOnBothSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);
  for (const auto& spec : specs_) {
    SCOPED_TRACE(spec.key);

    const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH " + QuoteLiteral(spec.key) + " alpha");
    const auto tcp_keys = ParseTcpSearchPrimaryKeys(tcp_response);
    ASSERT_EQ(tcp_keys, (std::vector<std::string>{spec.primary_key})) << tcp_response;

    auto search = client.Post("/tables/" + spec.url_name + "/search", R"({"q":"alpha"})", "application/json");
    ASSERT_TRUE(search);
    ASSERT_EQ(search->status, 200) << search->body;
    EXPECT_EQ(HttpSearchPrimaryKeys(search->body), tcp_keys) << search->body;

    auto count =
        client.Post("/tables/" + spec.url_name + "/count", R"({"q":"alpha","mode":"boolean"})", "application/json");
    ASSERT_TRUE(count);
    ASSERT_EQ(count->status, 200) << count->body;
    EXPECT_EQ(json::parse(count->body)["count"].get<size_t>(),
              ParseTcpCount(SendTcpRequest(tcp_port_, "COUNT " + QuoteLiteral(spec.key) + " alpha"), "COUNT"))
        << count->body;

    auto facet =
        client.Post("/tables/" + spec.url_name + "/facet", R"({"q":"alpha","column":"kind"})", "application/json");
    ASSERT_TRUE(facet);
    ASSERT_EQ(facet->status, 200) << facet->body;
    EXPECT_EQ(json::parse(facet->body)["facets"].size(), 1U) << facet->body;
  }
}

TEST_F(HttpTcpAwkwardTableNamesTest, TextIsSearchedInTheNamedTableOnly) {
  httplib::Client client("127.0.0.1", http_port_);
  const auto& wide = specs_[2];

  auto hit = client.Post("/tables/" + wide.url_name + "/search", R"({"q":"delta"})", "application/json");
  ASSERT_TRUE(hit);
  ASSERT_EQ(hit->status, 200) << hit->body;
  EXPECT_EQ(HttpSearchPrimaryKeys(hit->body), (std::vector<std::string>{wide.primary_key})) << hit->body;

  auto miss = client.Post("/tables/" + specs_[0].url_name + "/search", R"({"q":"delta"})", "application/json");
  ASSERT_TRUE(miss);
  ASSERT_EQ(miss->status, 200) << miss->body;
  EXPECT_EQ(json::parse(miss->body)["count"].get<size_t>(), 0U) << miss->body;
}

// A table set spread over two databases, so the bare-name rule can be
// reached: it only applies when a bare name cannot be resolved unambiguously.
class HttpTcpMultiDatabaseTest : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    for (auto* entry : {&first_, &second_}) {
      auto index = std::make_unique<index::Index>(2);
      auto doc_store = std::make_unique<storage::DocumentStore>();
      auto doc_id = doc_store->AddDocument("doc_1", {}, "shared topic");
      EXPECT_TRUE(doc_id.has_value());
      index->AddDocument(*doc_id, "shared topic");
      entry->index = std::move(index);
      entry->doc_store = std::move(doc_store);
    }

    first_.name = "articles";
    first_.config.name = "articles";
    first_.config.database = "app";
    first_.config.ngram_size = 2;
    first_.config.primary_key = "id";
    second_.name = "articles";
    second_.config.name = "articles";
    second_.config.database = "archive";
    second_.config.ngram_size = 2;
    second_.config.primary_key = "id";

    table_contexts_["app.articles"] = &first_;
    table_contexts_["archive.articles"] = &second_;

    config_ = std::make_unique<config::Config>();
    config_->api.default_limit = 10;
    config_->tables.push_back(first_.config);
    config_->tables.push_back(second_.config);

    ASSERT_TRUE(StartSurfacePair(table_contexts_, *config_, tcp_server_, http_server_, tcp_port_, http_port_));
  }

  void TearDown() override { StopSurfacePair(tcp_server_.get(), http_server_.get()); }

  TableContext first_;
  TableContext second_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

// Both surfaces report a missing-table error for an ambiguous bare name.
TEST_F(HttpTcpMultiDatabaseTest, ABareTableNameUsesTheSharedErrorCode) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH articles shared");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
      << tcp_response;
  EXPECT_NE(tcp_response.find("Bare table names are not supported"), std::string::npos) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response = client.Post("/tables/articles/search", R"({"q":"shared"})", "application/json");
  ASSERT_TRUE(http_response);
  EXPECT_EQ(http_response->status, 404) << http_response->body;
  const auto body = json::parse(http_response->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kTableNotFound)) << http_response->body;
  EXPECT_NE(body["error"].get<std::string>().find("Bare table names are not supported"), std::string::npos)
      << http_response->body;

  // A qualified name resolves on both surfaces.
  const auto tcp_qualified = SendTcpRequest(tcp_port_, "SEARCH app.articles shared");
  EXPECT_EQ(tcp_qualified.rfind("OK RESULTS", 0), 0U) << tcp_qualified;
  auto http_qualified = client.Post("/tables/app.articles/search", R"({"q":"shared"})", "application/json");
  ASSERT_TRUE(http_qualified);
  EXPECT_EQ(http_qualified->status, 200) << http_qualified->body;
}

}  // namespace server
}  // namespace mygramdb
