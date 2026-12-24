/**
 * @file http_tcp_consistency_fixture.h
 * @brief Shared fixture and response parsers of the tests that compare the HTTP and TCP surfaces
 */

#pragma once

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <nlohmann/json.hpp>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "mysql/binlog_reader_interface.h"
#include "server/http_server.h"
#include "server/response_formatter.h"
#include "server/tcp_server.h"
#include "support/network_test_utils.h"
#include "tcp_server_test_helpers.h"

namespace mygramdb {
namespace server {

using json = nlohmann::json;

#ifdef USE_MYSQL
class StubInfoBinlogReader final : public mysql::IBinlogReader {
 public:
  mygram::utils::Expected<void, mygram::utils::Error> Start() override { return {}; }
  void Stop() override {}
  bool IsRunning() const override { return true; }
  std::string GetCurrentGTID() const override { return current_gtid; }
  void SetCurrentGTID(const std::string& gtid) override { current_gtid = gtid; }
  std::string GetLastError() const override { return {}; }
  uint64_t GetProcessedEvents() const override { return 4321; }
  size_t GetQueueSize() const override { return 0; }

  std::string current_gtid = "uuid:1-42";
};
#endif

// Send a single TCP request and read the full response (until "OK ..." or
// "ERROR ..." line is received). Frames that carry a body after the header
// line — FACET counts and highlighted SEARCH results — end with a blank line;
// pass multiline_response to read up to it. Returns empty string on failure.
inline std::string SendTcpRequest(uint16_t port, const std::string& request, bool multiline_response = false) {
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0) {
    return "";
  }
  struct sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (connect(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    close(sock);
    return "";
  }

  std::string msg = request + "\r\n";
  if (send(sock, msg.c_str(), msg.length(), 0) < 0) {
    close(sock);
    return "";
  }

  std::string response;
  char buffer[4096];
  // Read with a soft deadline so the test does not block forever if the
  // server fails to respond.
  for (int attempt = 0; attempt < 10; ++attempt) {
    ssize_t received = recv(sock, buffer, sizeof(buffer) - 1, MSG_DONTWAIT);
    if (received > 0) {
      buffer[received] = '\0';
      response.append(buffer, received);
      if ((response.rfind("OK FACET", 0) == 0 || multiline_response) && response.rfind("ERROR", 0) != 0) {
        if (response.find("\r\n\r\n") != std::string::npos) {
          break;
        }
      } else if (response.find("\r\n") != std::string::npos) {
        break;
      }
    } else {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }
  close(sock);
  return response;
}

// Extract the numeric code from an "ERROR <code> <message>" frame, or -1 when
// the response is not a coded error frame.
inline int ParseTcpErrorCode(const std::string& response) {
  std::istringstream stream(response);
  std::string tag;
  int code = -1;
  stream >> tag >> code;
  return tag == "ERROR" ? code : -1;
}

// Extract the numeric "OK RESULTS N" / "OK COUNT N" prefix. Fails the
// current test rather than silently returning 0 when the frame is not that
// success verb, so a TCP-side regression that turns a legitimate response
// into an ERROR frame cannot be coerced into a value that happens to match
// an unrelated zero-result HTTP response. Callers that legitimately expect
// an ERROR frame must check ParseTcpErrorCode first and never reach here.
inline size_t ParseTcpCount(const std::string& response, const std::string& verb) {
  std::string prefix = "OK " + verb + " ";
  auto pos = response.find(prefix);
  if (pos == std::string::npos) {
    ADD_FAILURE() << "expected an \"" << prefix << "...\" frame, got: " << response;
    return 0;
  }
  return std::stoul(response.substr(pos + prefix.size()));
}

// Same "fail instead of silently coercing an ERROR frame" contract as
// ParseTcpCount, above.
inline std::vector<std::string> ParseTcpSearchPrimaryKeys(const std::string& response) {
  std::istringstream iss(response);
  std::string ok;
  std::string results;
  size_t count = 0;
  iss >> ok >> results >> count;
  if (ok != "OK" || results != "RESULTS") {
    ADD_FAILURE() << "expected an \"OK RESULTS ...\" frame, got: " << response;
    return {};
  }

  std::vector<std::string> primary_keys;
  std::string pk;
  while (iss >> pk) {
    primary_keys.push_back(pk);
  }
  return primary_keys;
}

inline std::string QuoteLiteral(const std::string& value) {
  std::string quoted{"\""};
  for (const char chr : value) {
    if (chr == '\\' || chr == '"') {
      quoted.push_back('\\');
    }
    quoted.push_back(chr);
  }
  quoted.push_back('"');
  return quoted;
}

inline void SortPrimaryKeys(std::vector<std::string>& primary_keys) {
  std::sort(primary_keys.begin(), primary_keys.end());
}

// Bring up a TCP and an HTTP server over one shared set of table contexts.
// Returns false when either server fails to bind.
inline bool StartSurfacePair(const std::unordered_map<std::string, TableContext*>& table_contexts,
                             config::Config& config, std::unique_ptr<TcpServer>& tcp_server,
                             std::unique_ptr<HttpServer>& http_server, uint16_t& tcp_port, uint16_t& http_port) {
  ServerConfig tcp_config;
  tcp_config.host = "127.0.0.1";
  tcp_config.port = 0;
  tcp_config.allow_cidrs = {"127.0.0.1/32"};
  tcp_config.max_query_length = config.api.max_query_length;
  tcp_server = std::make_unique<TcpServer>(tcp_config, table_contexts, "./dumps", &config);
  if (!tcp_server->Start()) {
    return false;
  }
  tcp_port = tcp_server->GetPort();

  const uint16_t requested_http_port = testing::FindAvailableLoopbackPort();
  if (requested_http_port == 0) {
    return false;
  }
  HttpServerConfig http_config;
  http_config.bind = "127.0.0.1";
  http_config.port = requested_http_port;
  http_config.allow_cidrs = {"127.0.0.1/32"};
  http_server = std::make_unique<HttpServer>(http_config, table_contexts, &config, nullptr);
  if (!http_server->Start()) {
    return false;
  }
  http_port = http_server->GetPort();

  // Allow servers to fully bind.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  return true;
}

inline void StopSurfacePair(TcpServer* tcp_server, HttpServer* http_server) {
  if (tcp_server != nullptr && tcp_server->IsRunning()) {
    EXPECT_TRUE(tcp_server->Stop());
  }
  if (http_server != nullptr && http_server->IsRunning()) {
    http_server->Stop();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

inline std::vector<std::string> HttpSearchPrimaryKeys(const std::string& body) {
  const json parsed = json::parse(body);
  std::vector<std::string> primary_keys;
  for (const auto& result : parsed["results"]) {
    primary_keys.push_back(result["primary_key"].get<std::string>());
  }
  return primary_keys;
}

inline std::vector<std::pair<std::string, uint64_t>> ParseTcpFacetValues(const std::string& response) {
  std::istringstream stream(response);
  std::string header;
  std::getline(stream, header);

  std::vector<std::pair<std::string, uint64_t>> values;
  std::string line;
  while (std::getline(stream, line)) {
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }
    if (line.empty()) {
      continue;
    }
    auto tab_pos = line.find('\t');
    if (tab_pos == std::string::npos) {
      continue;
    }
    values.emplace_back(line.substr(0, tab_pos), std::stoull(line.substr(tab_pos + 1)));
  }
  return values;
}

class HttpTcpConsistencyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    mygramdb::test::SkipIfSocketCreationBlocked();

    // Build a single shared table context fed to both servers.
    auto index = std::make_unique<index::Index>(2);
    auto doc_store = std::make_unique<storage::DocumentStore>();

    storage::FilterMap filters1;
    filters1["category"] = std::string("ai");
    filters1["status"] = std::string("published");
    storage::FilterMap filters2;
    filters2["category"] = std::string("industry");
    filters2["status"] = std::string("published");
    storage::FilterMap filters3;
    filters3["category"] = std::string("ai");
    filters3["status"] = std::string("draft");
    storage::FilterMap filters4;
    filters4["category"] = std::string("misc");
    filters4["status"] = std::string("published");

    auto id1 = doc_store->AddDocument("doc_1", filters1, "machine learning models");
    auto id2 = doc_store->AddDocument("doc_2", filters2, "machine production lines");
    auto id3 = doc_store->AddDocument("doc_3", filters3, "deep learning research");
    auto id4 = doc_store->AddDocument("doc_4", filters4, "unrelated topic");
    auto id5 = doc_store->AddDocument("doc_5", filters4, "COVID-19 status");
    auto id6 = doc_store->AddDocument("doc_6", filters4, "C++ compiler");
    auto id7 = doc_store->AddDocument("doc_7", filters4, "foo@example.com inbox");
    auto id8 = doc_store->AddDocument("doc_8", filters4, "alpha AND beta");
    auto id9 = doc_store->AddDocument("doc_9", filters4, "alpha only");
    auto id10 = doc_store->AddDocument("doc_10", filters4, "beta only");

    // Normalize before indexing, matching the production ingestion path
    // (src/loader/initial_loader.cpp, src/mysql/binlog_event_processor.cpp):
    // index_.NormalizeText(text) always runs before AddDocument. The search
    // path normalizes every query term the same way (search_pipeline.cpp), so
    // skipping it here would index "COVID-19" while every query for it is
    // lowercased to "covid-19" first -- an n-gram mismatch no query could
    // ever cross, silently hiding literal/quoting regressions.
    index->AddDocument(*id1, index->NormalizeText("machine learning models"));
    index->AddDocument(*id2, index->NormalizeText("machine production lines"));
    index->AddDocument(*id3, index->NormalizeText("deep learning research"));
    index->AddDocument(*id4, index->NormalizeText("unrelated topic"));
    index->AddDocument(*id5, index->NormalizeText("COVID-19 status"));
    index->AddDocument(*id6, index->NormalizeText("C++ compiler"));
    index->AddDocument(*id7, index->NormalizeText("foo@example.com inbox"));
    index->AddDocument(*id8, index->NormalizeText("alpha AND beta"));
    index->AddDocument(*id9, index->NormalizeText("alpha only"));
    index->AddDocument(*id10, index->NormalizeText("beta only"));

    table_ctx_.name = "articles";
    table_ctx_.config.name = "articles";
    table_ctx_.config.database = "app";
    table_ctx_.config.ngram_size = 2;
    table_ctx_.config.primary_key = "id";
    table_ctx_.index = std::move(index);
    table_ctx_.doc_store = std::move(doc_store);
    table_contexts_["app.articles"] = &table_ctx_;

    // Minimal config required for the unified pipeline.
    config_ = std::make_unique<config::Config>();
    config_->api.tcp.bind = "127.0.0.1";
    config_->api.tcp.port = 0;
    config_->api.http.enable = true;
    config_->api.http.bind = "127.0.0.1";
    config_->api.http.port = 0;
    config_->api.default_limit = 10;
    config_->api.admin_token = "maintenance-secret";
    config_->tables.push_back(table_ctx_.config);

    // TCP server (let OS pick a port).
    ServerConfig tcp_cfg;
    tcp_cfg.host = "127.0.0.1";
    tcp_cfg.port = 0;
    tcp_cfg.allow_cidrs = {"127.0.0.1/32"};
    tcp_cfg.admin_token = config_->api.admin_token;
#ifdef USE_MYSQL
    tcp_server_ = std::make_unique<TcpServer>(tcp_cfg, table_contexts_, "./dumps", config_.get(), &binlog_reader_);
#else
    tcp_server_ = std::make_unique<TcpServer>(tcp_cfg, table_contexts_, "./dumps", config_.get());
#endif
    ASSERT_TRUE(tcp_server_->Start());
    tcp_port_ = tcp_server_->GetPort();

    // HTTP server -- use an isolated loopback port.
    const uint16_t http_port = testing::FindAvailableLoopbackPort();
    ASSERT_GT(http_port, 0);
    HttpServerConfig http_cfg;
    http_cfg.bind = "127.0.0.1";
    http_cfg.port = http_port;
    http_cfg.allow_cidrs = {"127.0.0.1/32"};
    http_server_ = std::make_unique<HttpServer>(http_cfg, table_contexts_, config_.get(), nullptr);
    http_server_->SetOptimizeCallback(
        [this](const std::string& table) { return tcp_server_->HandleOptimizeRequest(table); });
    ASSERT_TRUE(http_server_->Start());
    http_port_ = http_server_->GetPort();

    // Allow servers to fully bind.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  void TearDown() override {
    if (tcp_server_ && tcp_server_->IsRunning()) {
      EXPECT_TRUE(tcp_server_->Stop());
    }
    if (http_server_ && http_server_->IsRunning()) {
      http_server_->Stop();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  TableContext table_ctx_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  std::unique_ptr<config::Config> config_;
#ifdef USE_MYSQL
  StubInfoBinlogReader binlog_reader_;
#endif
  std::unique_ptr<TcpServer> tcp_server_;
  std::unique_ptr<HttpServer> http_server_;
  uint16_t tcp_port_ = 0;
  uint16_t http_port_ = 0;
};

}  // namespace server
}  // namespace mygramdb
