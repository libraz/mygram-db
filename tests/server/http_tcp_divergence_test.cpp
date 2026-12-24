/**
 * @file http_tcp_divergence_test.cpp
 * @brief Tests that hold the documented differences between the HTTP and TCP surfaces to the code
 */

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <httplib.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <map>
#include <memory>
#include <nlohmann/json.hpp>
#include <sstream>
#include <thread>
#include <vector>

#include "client/mygramclient.h"
#include "config/config.h"
#include "http_tcp_consistency_fixture.h"
#include "index/index.h"
#include "mysql/binlog_reader_interface.h"
#include "server/http_server.h"
#include "server/response_formatter.h"
#include "server/tcp_server.h"
#include "support/network_test_utils.h"

using json = nlohmann::json;

namespace mygramdb {
namespace server {

namespace {

// Send several requests over one connection so per-connection state — AUTH and
// DEBUG have no per-request equivalent on the HTTP surface — can be exercised.
// Returns one response per request, in order.
std::vector<std::string> SendTcpSession(uint16_t port, const std::vector<std::string>& requests,
                                        bool multiline_response = false) {
  std::vector<std::string> responses;
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0) {
    return responses;
  }
  struct sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (connect(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    close(sock);
    return responses;
  }

  for (const auto& request : requests) {
    const std::string msg = request + "\r\n";
    if (send(sock, msg.c_str(), msg.length(), 0) < 0) {
      break;
    }
    std::string response;
    char buffer[4096];
    for (int attempt = 0; attempt < 50; ++attempt) {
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
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
    }
    responses.push_back(response);
  }
  close(sock);
  return responses;
}

}  // namespace

// ===========================================================================
// The divergence inventory in spec/http-routes.md, held to the code
// ===========================================================================
//
// That file's "Divergences from the TCP surface" section is a list of places
// the two surfaces answer the same question differently. Each case below names
// the row it covers. A row that describes a deliberate difference is pinned as
// a difference, so closing it by accident fails here; a row whose difference is
// only in wording or framing is asserted as agreement on the part that matters.

// Rows 1 and 2 of that table record the two read-only administrative reports as
// gated by api.admin_token on TCP and by nothing at all on HTTP. That is no
// longer what the code does: both routes carry requires_admin_token in the
// route descriptor table and are refused before the handler runs. The two
// surfaces now agree that these are administrative, so this pins the agreement
// and those two rows are stale.
TEST_F(HttpTcpConsistencyTest, AdministrativeReportsAreTokenGatedOnBothSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};

  struct AdministrativeReport {
    const char* tcp_command;
    const char* http_path;
  };
  const std::array<AdministrativeReport, 2> reports = {{
      {"CONFIG SHOW", "/config"},
      {"REPLICATION STATUS", "/replication/status"},
  }};

  for (const auto& report : reports) {
    SCOPED_TRACE(report.tcp_command);

    const auto unauthenticated = SendTcpRequest(tcp_port_, report.tcp_command);
    EXPECT_EQ(ParseTcpErrorCode(unauthenticated), static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied))
        << unauthenticated;
    auto http_unauthorized = client.Get(report.http_path);
    ASSERT_TRUE(http_unauthorized);
    EXPECT_EQ(http_unauthorized->status, 401) << http_unauthorized->body;
    EXPECT_EQ(json::parse(http_unauthorized->body)["error_code"],
              static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied))
        << http_unauthorized->body;
    EXPECT_EQ(http_unauthorized->get_header_value("WWW-Authenticate"), "Bearer");

    const auto authenticated = SendTcpSession(tcp_port_, {"AUTH maintenance-secret", report.tcp_command});
    ASSERT_EQ(authenticated.size(), 2U);
    EXPECT_EQ(authenticated[0].rfind("OK", 0), 0U) << authenticated[0];
    EXPECT_EQ(ParseTcpErrorCode(authenticated[1]), -1) << authenticated[1];
    // With credentials the request reaches the handler; what the handler then
    // reports about an unconfigured subsystem is not this test's subject.
    auto http_authorized = client.Get(report.http_path, headers);
    ASSERT_TRUE(http_authorized);
    EXPECT_NE(http_authorized->status, 401) << http_authorized->body;
    const auto authorized_body = json::parse(http_authorized->body);
    if (authorized_body.contains("error_code")) {
      EXPECT_NE(authorized_body["error_code"].get<int>(), static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied))
          << http_authorized->body;
    }
  }
}

// Row 3: TCP authentication is a connection-scoped AUTH command; HTTP carries a
// bearer token per request and keeps no session.
TEST_F(HttpTcpConsistencyTest, TcpAuthenticationIsPerConnectionAndHttpIsPerRequest) {
  // One connection: the AUTH survives to the next command on it.
  const auto same_connection = SendTcpSession(tcp_port_, {"AUTH maintenance-secret", "OPTIMIZE"});
  ASSERT_EQ(same_connection.size(), 2U);
  EXPECT_EQ(same_connection[0].rfind("OK", 0), 0U) << same_connection[0];
  EXPECT_EQ(ParseTcpErrorCode(same_connection[1]), -1) << same_connection[1];

  // A fresh connection starts unauthenticated.
  const auto new_connection = SendTcpRequest(tcp_port_, "OPTIMIZE");
  EXPECT_EQ(ParseTcpErrorCode(new_connection), static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied))
      << new_connection;

  // HTTP has no equivalent of the AUTH command, and a request that omits the
  // header is refused even right after one that carried it.
  httplib::Client client("127.0.0.1", http_port_);
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto with_header = client.Post("/optimize", headers, "{}", "application/json");
  ASSERT_TRUE(with_header);
  EXPECT_EQ(with_header->status, 200) << with_header->body;
  auto without_header = client.Post("/optimize", "{}", "application/json");
  ASSERT_TRUE(without_header);
  EXPECT_EQ(without_header->status, 401) << without_header->body;
}

// Row 4 records /optimize as checking Content-Type before the token, so that a
// credential-free request with the wrong content type is answered 415. The
// credential check now runs in the shared route wrapper, ahead of every
// handler, so the answer is 401 whatever the content type — the row is stale
// and the two surfaces now agree that missing credentials come first.
TEST_F(HttpTcpConsistencyTest, HttpOptimizeChecksTheTokenBeforeTheContentType) {
  httplib::Client client("127.0.0.1", http_port_);

  for (const auto* content_type : {"text/plain", "application/json"}) {
    SCOPED_TRACE(content_type);
    auto no_token = client.Post("/optimize", "{}", content_type);
    ASSERT_TRUE(no_token);
    EXPECT_EQ(no_token->status, 401) << no_token->body;
    EXPECT_EQ(json::parse(no_token->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kPermissionDenied))
        << no_token->body;
  }

  // With credentials, the content-type check is the next one to apply.
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto wrong_type = client.Post("/optimize", headers, "{}", "text/plain");
  ASSERT_TRUE(wrong_type);
  EXPECT_EQ(wrong_type->status, 415) << wrong_type->body;
  EXPECT_EQ(json::parse(wrong_type->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kNetworkInvalidRequest))
      << wrong_type->body;
}

// Row 5: neither surface imposes a character set on the table name, so a name
// that is not configured is the same fault on both.
TEST_F(HttpTcpConsistencyTest, UnknownTableWithAnyCharactersIsTheSameFaultOnBothSurfaces) {
  httplib::Client client("127.0.0.1", http_port_);

  const auto tcp_response = SendTcpRequest(tcp_port_, R"(SEARCH "app.art icles" machine)");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
      << tcp_response;

  auto http_response = client.Post("/tables/app.art%20icles/search", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(http_response);
  EXPECT_EQ(http_response->status, 404) << http_response->body;
  EXPECT_EQ(json::parse(http_response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
      << http_response->body;
}

// Row 8: FILTER clauses are a list on TCP, so one column can carry more than
// one condition; the HTTP `filters` object cannot express that at all.
TEST_F(HttpTcpConsistencyTest, RepeatedConditionsOnOneColumnAreExpressibleOnlyOnTcp) {
  // Two mutually exclusive conditions on the same column select nothing.
  const auto tcp_response =
      SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER category = ai FILTER category = industry");
  ASSERT_EQ(tcp_response.rfind("OK RESULTS", 0), 0U) << tcp_response;
  EXPECT_EQ(ParseTcpCount(tcp_response, "RESULTS"), 0U) << tcp_response;

  // The JSON object keeps only the last value for a repeated key, so the
  // request that reaches the handler carries one condition and matches.
  httplib::Client client("127.0.0.1", http_port_);
  auto http_response =
      client.Post("/tables/app.articles/search", R"({"q":"machine","filters":{"category":"ai","category":"industry"}})",
                  "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  EXPECT_EQ(json::parse(http_response->body)["count"].get<size_t>(), 1U) << http_response->body;
}

// Row 9: TCP refuses a filter value that begins with an operator character
// because the clause grammar cannot tell it from a misplaced operator. JSON has
// no such ambiguity and the value is taken as written.
TEST_F(HttpTcpConsistencyTest, FilterValueStartingWithAnOperatorIsRefusedOnlyOnTcp) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER category = >ai");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidFilter))
      << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  json request;
  request["q"] = "machine";
  request["filters"]["category"] = ">ai";
  auto http_response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  // Accepted and evaluated: no document has that literal category value.
  EXPECT_EQ(json::parse(http_response->body)["count"].get<size_t>(), 0U) << http_response->body;
}

// Row 10: JSON filter values that are not strings are coerced, and a boolean
// becomes "1" or "0" — which is the same condition the TCP clause expresses
// with those characters written out.
TEST_F(HttpTcpConsistencyTest, NonStringFilterValuesAreCoercedToTheTcpSpelling) {
  httplib::Client client("127.0.0.1", http_port_);

  // A column whose stored value is the string the coercion produces.
  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER flag = 1");
  ASSERT_EQ(tcp_response.rfind("OK RESULTS", 0), 0U) << tcp_response;

  json boolean_request;
  boolean_request["q"] = "machine";
  boolean_request["filters"]["flag"] = true;
  auto boolean_response = client.Post("/tables/app.articles/search", boolean_request.dump(), "application/json");
  ASSERT_TRUE(boolean_response);
  ASSERT_EQ(boolean_response->status, 200) << boolean_response->body;
  EXPECT_EQ(json::parse(boolean_response->body)["count"].get<size_t>(), ParseTcpCount(tcp_response, "RESULTS"))
      << boolean_response->body;

  // An integer coerces through std::to_string, which is the TCP spelling too.
  const auto tcp_integer = SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER views = 120");
  ASSERT_EQ(tcp_integer.rfind("OK RESULTS", 0), 0U) << tcp_integer;
  json integer_request;
  integer_request["q"] = "machine";
  integer_request["filters"]["views"] = 120;
  auto integer_response = client.Post("/tables/app.articles/search", integer_request.dump(), "application/json");
  ASSERT_TRUE(integer_response);
  ASSERT_EQ(integer_response->status, 200) << integer_response->body;
  EXPECT_EQ(json::parse(integer_response->body)["count"].get<size_t>(), ParseTcpCount(tcp_integer, "RESULTS"))
      << integer_response->body;
}

// TCP INFO and HTTP /info report from one memory and index snapshot, so inside
// its interval a change between the two reads is invisible to both.
TEST_F(HttpTcpConsistencyTest, InfoFiguresComeFromOneSharedSnapshot) {
  const uint16_t shared_port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(shared_port, 0);
  HttpServerConfig http_cfg;
  http_cfg.bind = "127.0.0.1";
  http_cfg.port = shared_port;
  http_cfg.allow_cidrs = {"127.0.0.1/32"};
  HttpServer sharing_server(http_cfg, table_contexts_, config_.get(), nullptr, nullptr, nullptr,
                            tcp_server_->GetMutableStats());
  ASSERT_TRUE(sharing_server.Start());

  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_port_;
  client::MygramClient tcp_client(client_config);
  ASSERT_TRUE(tcp_client.Connect());
  const auto info_response = tcp_client.SendCommand("INFO");
  ASSERT_TRUE(info_response);
  const std::string tcp_info = *info_response;
  ASSERT_NE(tcp_info.find("OK INFO"), std::string::npos) << tcp_info;
  const auto field = [&](const std::string& name) {
    const auto pos = tcp_info.find(name + ": ");
    EXPECT_NE(pos, std::string::npos) << name << " missing from " << tcp_info;
    return std::stoull(tcp_info.substr(pos + name.size() + 2));
  };
  const auto tcp_documents = field("total_documents");
  const auto tcp_memory = field("used_memory_bytes");

  // Grow the table after the snapshot was taken.
  auto extra = table_ctx_.doc_store->AddDocument("doc_extra", {}, "late arrival");
  ASSERT_TRUE(extra.has_value());
  table_ctx_.index->AddDocument(*extra, table_ctx_.index->NormalizeText("late arrival"));

  httplib::Client client("127.0.0.1", shared_port);
  auto http_info = client.Get("/info");
  ASSERT_TRUE(http_info);
  ASSERT_EQ(http_info->status, 200) << http_info->body;
  const json body = json::parse(http_info->body);
  EXPECT_EQ(body["index"]["total_documents"].get<uint64_t>(), tcp_documents) << http_info->body;
  EXPECT_EQ(body["memory"]["used_memory_bytes"].get<uint64_t>(), tcp_memory) << http_info->body;

  sharing_server.Stop();
}

// Every figure TCP INFO reports is in /info as well, so a field added to one
// surface cannot be missing from the other.
TEST_F(HttpTcpConsistencyTest, EveryInfoFieldIsReportedOverHttp) {
  config::Config config = *config_;
  config.cache.enabled = true;
  ServerConfig tcp_cfg;
  tcp_cfg.host = "127.0.0.1";
  tcp_cfg.port = 0;
  tcp_cfg.allow_cidrs = {"127.0.0.1/32"};
  tcp_cfg.admin_token = config.api.admin_token;
#ifdef USE_MYSQL
  mysql::IBinlogReader* reader = &binlog_reader_;
  TcpServer tcp_server(tcp_cfg, table_contexts_, "./dumps", &config, &binlog_reader_);
#else
  mysql::IBinlogReader* reader = nullptr;
  TcpServer tcp_server(tcp_cfg, table_contexts_, "./dumps", &config);
#endif
  ASSERT_TRUE(tcp_server.Start());
  HttpServerConfig http_cfg;
  http_cfg.bind = "127.0.0.1";
  http_cfg.port = testing::FindAvailableLoopbackPort();
  ASSERT_GT(http_cfg.port, 0);
  http_cfg.allow_cidrs = {"127.0.0.1/32"};
  HttpServer http_server(http_cfg, table_contexts_, &config, reader);
  tcp_server.AttachTo(http_server);
  ASSERT_TRUE(http_server.Start());

  // INFO leaves out a command that never ran and the reason of a ready server.
  for (const auto type :
       {query::QueryType::SEARCH, query::QueryType::COUNT, query::QueryType::GET, query::QueryType::SAVE,
        query::QueryType::LOAD, query::QueryType::REPLICATION_STATUS, query::QueryType::REPLICATION_STOP,
        query::QueryType::REPLICATION_START, query::QueryType::CONFIG_SHOW, query::QueryType::UNKNOWN}) {
    tcp_server.GetMutableStats()->IncrementCommand(type);
  }
  tcp_server.GetDumpLoadInProgressFlag()->store(true);

  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_server.GetPort();
  client::MygramClient tcp_client(client_config);
  ASSERT_TRUE(tcp_client.Connect());
  ASSERT_TRUE(tcp_client.SendCommand("AUTH maintenance-secret"));
  const auto tcp_info = tcp_client.SendCommand("INFO");
  ASSERT_TRUE(tcp_info);

  httplib::Client client("127.0.0.1", http_cfg.port);
  auto http_info = client.Get("/info", httplib::Headers{{"Authorization", "Bearer maintenance-secret"}});
  ASSERT_TRUE(http_info);
  ASSERT_EQ(http_info->status, 200) << http_info->body;
  const json body = json::parse(http_info->body);

  // The only names that differ; clients already read each of them from /info.
  const std::map<std::string, std::string> renamed = {
      // /info says "peak_memory" where INFO keeps the "used_memory" prefix.
      {"used_memory_peak_bytes", "/memory/peak_memory_bytes"},
      // The readable form follows its byte count.
      {"used_memory_peak_human", "/memory/peak_memory_human"},
      // "rejection_count" is the total of the "rejection_*" keys beside it.
      {"cache_rejections", "/cache/rejection_count"},
  };
  const auto is_reported = [&](const std::string& key) {
    if (const auto alias = renamed.find(key); alias != renamed.end()) {
      return body.contains(json::json_pointer(alias->second));
    }
    for (const std::string group : {"cache", "replication"}) {
      if (key.rfind(group + "_", 0) == 0) {
        return body.contains(json::json_pointer("/" + group + "/" + key.substr(group.size() + 1)));
      }
    }
    return body.contains(key) || body["memory"].contains(key) || body["index"].contains(key);
  };
  std::istringstream lines(*tcp_info);
  std::string line;
  size_t fields = 0;
  std::vector<std::string> command_fields;
  while (std::getline(lines, line)) {
    const auto colon = line.find(": ");
    if (colon == std::string::npos) {
      continue;
    }
    ++fields;
    const std::string key = line.substr(0, colon);
    EXPECT_TRUE(is_reported(key)) << "/info lacks " << line;
    if (key.rfind("cmd_", 0) == 0) {
      command_fields.push_back(key);
    }
  }
  EXPECT_GT(fields, 70U) << *tcp_info;
  // INFO prints the counters in this order.
  const std::vector<std::string> expected_commands = {"cmd_search",
                                                      "cmd_count",
                                                      "cmd_get",
                                                      "cmd_info",
                                                      "cmd_save",
                                                      "cmd_load",
                                                      "cmd_replication_status",
                                                      "cmd_replication_stop",
                                                      "cmd_replication_start",
                                                      "cmd_config",
                                                      "cmd_other",
                                                      "cmd_unknown"};
  EXPECT_EQ(command_fields, expected_commands);

  tcp_server.GetDumpLoadInProgressFlag()->store(false);
  http_server.Stop();
  EXPECT_TRUE(tcp_server.Stop());
}

#ifdef USE_MYSQL
// /info needs no token, so it withholds what TCP INFO withholds before AUTH.
TEST_F(HttpTcpConsistencyTest, InfoReplicationFiguresFollowTheTcpCredentialRule) {
  constexpr size_t kReplicationFields = 14;
  const auto get_info = [&](const config::Config& config, const httplib::Headers& headers) {
    HttpServerConfig http_cfg;
    http_cfg.bind = "127.0.0.1";
    http_cfg.port = testing::FindAvailableLoopbackPort();
    http_cfg.allow_cidrs = {"127.0.0.1/32"};
    HttpServer server(http_cfg, table_contexts_, &config, &binlog_reader_);
    EXPECT_TRUE(server.Start());
    httplib::Client client("127.0.0.1", http_cfg.port);
    auto response = client.Get("/info", headers);
    EXPECT_TRUE(response);
    server.Stop();
    return response ? response->body : std::string("{}");
  };

  for (const httplib::Headers& refused :
       {httplib::Headers{}, httplib::Headers{{"Authorization", "Bearer wrong-token"}}}) {
    const std::string text = get_info(*config_, refused);
    EXPECT_FALSE(json::parse(text).contains("replication")) << text;
    EXPECT_EQ(text.find("uuid:1-42"), std::string::npos) << text;
  }

  const json accepted = json::parse(get_info(*config_, {{"Authorization", "Bearer maintenance-secret"}}));
  ASSERT_TRUE(accepted.contains("replication")) << accepted;
  EXPECT_EQ(accepted["replication"].size(), kReplicationFields) << accepted;
  EXPECT_EQ(accepted["replication"]["status"], "running");
  EXPECT_EQ(accepted["replication"]["gtid"], "uuid:1-42");
  EXPECT_EQ(accepted["replication"]["events"], 4321);

  config::Config open_config = *config_;
  open_config.api.admin_token.clear();
  const json open = json::parse(get_info(open_config, {}));
  ASSERT_TRUE(open.contains("replication")) << open;
  EXPECT_EQ(open["replication"].size(), kReplicationFields) << open;
}
#endif

// Row 12: `mode:"boolean"` goes through the TCP parser, so the checks it applies
// to a search expression run on HTTP too and report the same code.
TEST_F(HttpTcpConsistencyTest, BooleanExpressionValidationMatchesAcrossSurfaces) {
  const std::string unclosed = "machine AND (learning";

  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles " + unclosed);
  const int tcp_code = ParseTcpErrorCode(tcp_response);
  EXPECT_NE(tcp_code, -1) << "the TCP parser accepted an unclosed parenthesis: " << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  json request;
  request["q"] = unclosed;
  request["mode"] = "boolean";
  auto http_response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  EXPECT_EQ(http_response->status, 400) << http_response->body;
  EXPECT_EQ(json::parse(http_response->body)["error_code"], tcp_code) << http_response->body;
}

// A boolean expression carries no clauses of its own: the request fields own
// filters, sort and pagination, so a clause keyword inside `q` is refused
// rather than silently reinterpreted.
TEST_F(HttpTcpConsistencyTest, BooleanExpressionCannotSmuggleClauses) {
  httplib::Client client("127.0.0.1", http_port_);
  for (const char* expression : {"machine LIMIT 1", "machine FILTER category = ai", "machine SORT id DESC"}) {
    SCOPED_TRACE(expression);
    json request;
    request["q"] = expression;
    request["mode"] = "boolean";
    auto response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 400) << response->body;
    EXPECT_EQ(json::parse(response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
        << response->body;
  }
}

// Without an operator the expression is still normalized by the TCP parser:
// quoted phrases keep their quotes as phrase markers and whitespace runs
// collapse, on search, count and facet alike.
TEST_F(HttpTcpConsistencyTest, BooleanModeWithoutOperatorNormalizesLikeTcp) {
  httplib::Client client("127.0.0.1", http_port_);
  const std::vector<std::string> expressions = {R"("machine learning")", "machine    learning", "  machine learning",
                                                R"("machine  learning")"};
  for (const auto& expression : expressions) {
    SCOPED_TRACE(expression);

    auto tcp_keys = ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, "SEARCH app.articles " + expression));
    SortPrimaryKeys(tcp_keys);
    const size_t tcp_count = ParseTcpCount(SendTcpRequest(tcp_port_, "COUNT app.articles " + expression), "COUNT");
    const auto tcp_facet_response =
        SendTcpRequest(tcp_port_, "FACET app.articles category " + expression, /*multiline_response=*/true);
    const auto tcp_facet = ParseTcpFacetValues(tcp_facet_response);

    json request;
    request["q"] = expression;
    request["mode"] = "boolean";
    request["limit"] = 100;
    auto search = client.Post("/tables/app.articles/search", request.dump(), "application/json");
    ASSERT_TRUE(search);
    ASSERT_EQ(search->status, 200) << search->body;
    auto http_keys = HttpSearchPrimaryKeys(search->body);
    SortPrimaryKeys(http_keys);
    EXPECT_EQ(http_keys, tcp_keys) << search->body;

    json count_request = {{"q", expression}, {"mode", "boolean"}};
    auto count = client.Post("/tables/app.articles/count", count_request.dump(), "application/json");
    ASSERT_TRUE(count);
    ASSERT_EQ(count->status, 200) << count->body;
    EXPECT_EQ(json::parse(count->body)["count"].get<size_t>(), tcp_count) << count->body;

    json facet_request = {{"q", expression}, {"mode", "boolean"}, {"column", "category"}};
    auto facet = client.Post("/tables/app.articles/facet", facet_request.dump(), "application/json");
    ASSERT_TRUE(facet);
    ASSERT_EQ(facet->status, 200) << facet->body;
    std::vector<std::pair<std::string, uint64_t>> http_facet;
    const json facet_body = json::parse(facet->body);
    for (const auto& entry : facet_body["facets"]) {
      http_facet.emplace_back(entry["value"].get<std::string>(), entry["count"].get<uint64_t>());
    }
    EXPECT_EQ(http_facet, tcp_facet) << facet->body;
  }
}

// Row 14: COUNT rejects the clauses it cannot honour on both surfaces, and both
// call it a syntax error. The rejected sets are different: TCP rejects any
// clause outside AND/NOT/FILTER, HTTP rejects exactly five named fields.
TEST_F(HttpTcpConsistencyTest, CountRejectsPaginationOnBothSurfacesWithTheSameCode) {
  httplib::Client client("127.0.0.1", http_port_);

  const auto tcp_limit = SendTcpRequest(tcp_port_, "COUNT app.articles machine LIMIT 5");
  EXPECT_EQ(ParseTcpErrorCode(tcp_limit), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << tcp_limit;

  for (const auto* body : {R"({"q":"machine","limit":5})", R"({"q":"machine","offset":5})",
                           R"({"q":"machine","sort":{"order":"ASC"}})", R"({"q":"machine","fuzzy":1})"}) {
    SCOPED_TRACE(body);
    auto response = client.Post("/tables/app.articles/count", body, "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 400) << response->body;
    EXPECT_EQ(json::parse(response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
        << response->body;
  }
}

// Row 15: an unrecognised clause is a hard error on TCP; an unrecognised JSON
// body field is ignored on every route except /optimize. The TCP side of this
// is the FACET clause loop: SEARCH has no clause allowlist and absorbs trailing
// tokens into its search text instead, which is asserted here so the two
// behaviours are not confused for each other.
TEST_F(HttpTcpConsistencyTest, UnknownInputIsRejectedOnTcpAndIgnoredOnHttp) {
  httplib::Client client("127.0.0.1", http_port_);

  // The unknown-clause branch is reached once the search text has been
  // consumed, so the stray token has to sit after a recognised clause.
  const auto tcp_facet = SendTcpRequest(tcp_port_, "FACET app.articles category learning LIMIT 1 BOGUSCLAUSE 3");
  EXPECT_EQ(ParseTcpErrorCode(tcp_facet), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << tcp_facet;

  auto http_facet =
      client.Post("/tables/app.articles/facet", R"({"column":"category","bogus_field":3})", "application/json");
  ASSERT_TRUE(http_facet);
  EXPECT_EQ(http_facet->status, 200) << http_facet->body;

  // SEARCH takes the trailing tokens as more search text rather than refusing
  // them, so it is not a case of this rule on either surface.
  const auto tcp_search = SendTcpRequest(tcp_port_, "SEARCH app.articles machine BOGUSCLAUSE 3");
  EXPECT_EQ(ParseTcpErrorCode(tcp_search), -1) << tcp_search;
  EXPECT_EQ(ParseTcpCount(tcp_search, "RESULTS"), 0U) << tcp_search;

  auto http_search =
      client.Post("/tables/app.articles/search", R"({"q":"machine","bogus_field":3})", "application/json");
  ASSERT_TRUE(http_search);
  ASSERT_EQ(http_search->status, 200) << http_search->body;
  EXPECT_EQ(json::parse(http_search->body)["count"].get<size_t>(),
            ParseTcpCount(SendTcpRequest(tcp_port_, "SEARCH app.articles machine"), "RESULTS"))
      << http_search->body;

  // /optimize is the exception: it enforces an allowlist.
  httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};
  auto rejected = client.Post("/optimize", headers, R"({"bogus_field":3})", "application/json");
  ASSERT_TRUE(rejected);
  EXPECT_EQ(rejected->status, 400) << rejected->body;
}

// Validation limits must retain the TCP parser's code on both surfaces.
TEST_F(HttpTcpConsistencyTest, SharedValidationLimitsUseTheTcpErrorCodes) {
  httplib::Client client("127.0.0.1", http_port_);

  // LIMIT above the shared ceiling of 1000.
  const auto tcp_limit = SendTcpRequest(tcp_port_, "SEARCH app.articles machine LIMIT 1001");
  EXPECT_EQ(ParseTcpErrorCode(tcp_limit), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << tcp_limit;
  auto http_limit = client.Post("/tables/app.articles/search", R"({"q":"machine","limit":1001})", "application/json");
  ASSERT_TRUE(http_limit);
  EXPECT_EQ(json::parse(http_limit->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
      << http_limit->body;

  // More than the shared cap of 64 filter conditions.
  std::string tcp_filters = "SEARCH app.articles machine";
  json many_filters;
  many_filters["q"] = "machine";
  for (std::size_t i = 0; i <= query::QueryParser::kMaxTermCount; ++i) {
    const std::string column = "col" + std::to_string(i);
    tcp_filters += " FILTER " + column + " = value";
    many_filters["filters"][column] = "value";
  }
  const auto tcp_filter_cap = SendTcpRequest(tcp_port_, tcp_filters);
  EXPECT_EQ(ParseTcpErrorCode(tcp_filter_cap), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
      << tcp_filter_cap;
  auto http_filter_cap = client.Post("/tables/app.articles/search", many_filters.dump(), "application/json");
  ASSERT_TRUE(http_filter_cap);
  EXPECT_EQ(json::parse(http_filter_cap->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
      << http_filter_cap->body;

  // A facet column outside the shared column-name grammar.
  const auto tcp_facet = SendTcpRequest(tcp_port_, R"(FACET app.articles "bad col")");
  EXPECT_EQ(ParseTcpErrorCode(tcp_facet), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << tcp_facet;
  auto http_facet = client.Post("/tables/app.articles/facet", R"({"column":"bad col"})", "application/json");
  ASSERT_TRUE(http_facet);
  EXPECT_EQ(json::parse(http_facet->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
      << http_facet->body;
}

// Row 19: an over-long highlight tag is a syntax error on both surfaces; only
// the message names a different field. (Only the rejection is compared: a tag
// at the 256-byte cap pushes the assembled TCP command past this fixture's
// api.max_query_length, so an accepted tag is not a shared case.)
TEST_F(HttpTcpConsistencyTest, AnOverLongHighlightTagIsASyntaxErrorOnBothSurfaces) {
  const std::string over(257, 'x');

  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.articles learning HIGHLIGHT TAG " + over + " </b>");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError))
      << tcp_response;
  EXPECT_NE(tcp_response.find("HIGHLIGHT TAG open tag"), std::string::npos) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  json request;
  request["q"] = "learning";
  request["highlight"] = {{"open_tag", over}, {"close_tag", "</b>"}};
  auto http_response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  const auto body = json::parse(http_response->body);
  EXPECT_EQ(body["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQuerySyntaxError)) << http_response->body;
  EXPECT_NE(body["error"].get<std::string>().find("highlight.open_tag"), std::string::npos) << http_response->body;
}

// Row 21: `q` carrying a control character is refused on HTTP. The TCP framing
// consumes the line terminator before the parser sees it, so there is nothing
// equivalent to compare against.
TEST_F(HttpTcpConsistencyTest, ControlCharactersInSearchTextAreRefusedOnHttp) {
  httplib::Client client("127.0.0.1", http_port_);
  const std::vector<std::string> texts = {
      "machine\nlearning",
      "machine\rlearning",
      std::string("machine\0learning", 16),
  };
  for (const auto& text : texts) {
    SCOPED_TRACE(text);
    json request;
    request["q"] = text;
    auto response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 400) << response->body;
    EXPECT_EQ(json::parse(response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidToken))
        << response->body;
  }
}

// Row 27: transport-level rejections come from the embedded HTTP library and
// are not JSON, unlike everything the handlers produce. On TCP every failure is
// an ERROR frame.
TEST_F(HttpTcpConsistencyTest, UnmatchedHttpRoutesAreNotJsonErrorFrames) {
  httplib::Client client("127.0.0.1", http_port_);

  auto unmatched = client.Get("/no/such/route");
  ASSERT_TRUE(unmatched);
  EXPECT_EQ(unmatched->status, 404);
  EXPECT_TRUE(unmatched->body.empty()) << unmatched->body;

  // A trailing slash does not match a fixed path.
  auto trailing_slash = client.Get("/info/");
  ASSERT_TRUE(trailing_slash);
  EXPECT_EQ(trailing_slash->status, 404);

  // An unknown TCP command is still a coded ERROR frame.
  const auto tcp_unknown = SendTcpRequest(tcp_port_, "NOSUCHCOMMAND");
  EXPECT_NE(ParseTcpErrorCode(tcp_unknown), -1) << tcp_unknown;
}

// Row 30: the HTTP path is percent-decoded before routing, so a primary key
// spelled with escapes resolves to the same document the TCP token names.
TEST_F(HttpTcpConsistencyTest, HttpPathIsPercentDecodedBeforeRouting) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "GET app.articles doc_1");
  ASSERT_EQ(tcp_response.rfind("OK DOC doc_1", 0), 0U) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  auto encoded = client.Get("/tables/app%2Earticles/doc%5F1");
  ASSERT_TRUE(encoded);
  ASSERT_EQ(encoded->status, 200) << encoded->body;
  EXPECT_EQ(json::parse(encoded->body)["primary_key"].get<std::string>(), "doc_1");
}

// Row 31: a floating-point filter value is rendered to six fixed decimals in
// the TCP document frame and as a JSON number on HTTP, so the same stored value
// reads differently on the two surfaces.
TEST_F(HttpTcpConsistencyTest, FloatingPointFilterValuesAreRenderedDifferently) {
  storage::FilterMap filters;
  filters["category"] = std::string("misc");
  filters["rating"] = 4.5;
  auto doc_id = table_ctx_.doc_store->AddDocument("doc_float", filters, "floating topic");
  ASSERT_TRUE(doc_id.has_value());
  table_ctx_.index->AddDocument(*doc_id, "floating topic");

  const auto tcp_response = SendTcpRequest(tcp_port_, "GET app.articles doc_float");
  ASSERT_EQ(tcp_response.rfind("OK DOC doc_float", 0), 0U) << tcp_response;
  EXPECT_NE(tcp_response.find("rating=4.500000"), std::string::npos) << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response = client.Get("/tables/app.articles/doc_float");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  const auto body = json::parse(http_response->body);
  ASSERT_TRUE(body["filters"]["rating"].is_number()) << http_response->body;
  EXPECT_DOUBLE_EQ(body["filters"]["rating"].get<double>(), 4.5) << http_response->body;
  // The JSON serialization does not pad to a fixed precision.
  EXPECT_EQ(http_response->body.find("4.500000"), std::string::npos) << http_response->body;

  // Both surfaces still name the same document.
  EXPECT_EQ(body["primary_key"].get<std::string>(), "doc_float");
}

TEST_F(HttpTcpConsistencyTest, FloatingPointFilterOperatorsMatchTcpWithRoundTripValues) {
  const std::array<std::pair<const char*, double>, 9> values = {{{"doc_float_negative", -1.0},
                                                                 {"doc_float_zero", 0.0},
                                                                 {"doc_float_tiny", 5e-8},
                                                                 {"doc_float_boundary", 1e-7},
                                                                 {"doc_float_above_tiny", 2e-7},
                                                                 {"doc_float_low", 3.14159264},
                                                                 {"doc_float_precise", 3.14159265},
                                                                 {"doc_float_high", 3.14159266},
                                                                 {"doc_float_huge", 1e300}}};
  for (const auto& [primary_key, rating] : values) {
    storage::FilterMap filters;
    filters["rating"] = rating;
    auto doc_id = table_ctx_.doc_store->AddDocument(primary_key, std::move(filters), "machine number");
    ASSERT_TRUE(doc_id.has_value());
    table_ctx_.index->AddDocument(*doc_id, table_ctx_.index->NormalizeText("machine number"));
  }

  httplib::Client client("127.0.0.1", http_port_);
  struct OperatorCase {
    const char* tcp_operator;
    const char* json_operator;
    std::vector<std::string> expected;
  };
  const std::vector<std::string> below = {"doc_float_above_tiny", "doc_float_boundary", "doc_float_low",
                                          "doc_float_negative",   "doc_float_tiny",     "doc_float_zero"};
  const std::vector<std::string> above = {"doc_float_high", "doc_float_huge"};
  const std::vector<std::string> at_or_above = {"doc_float_high", "doc_float_huge", "doc_float_precise"};
  // NE includes documents without a rating filter (NULL != anything).
  std::vector<std::string> not_equal = {"doc_1", "doc_2"};
  not_equal.insert(not_equal.end(), below.begin(), below.end());
  not_equal.insert(not_equal.end(), above.begin(), above.end());
  std::vector<std::string> at_or_below = below;
  at_or_below.push_back("doc_float_precise");
  std::sort(not_equal.begin(), not_equal.end());
  std::sort(at_or_below.begin(), at_or_below.end());

  const std::array<OperatorCase, 6> operators = {{{"=", "EQ", {"doc_float_precise"}},
                                                  {"!=", "NE", not_equal},
                                                  {">", "GT", above},
                                                  {">=", "GTE", at_or_above},
                                                  {"<", "LT", below},
                                                  {"<=", "LTE", at_or_below}}};
  for (const auto& test_case : operators) {
    SCOPED_TRACE(test_case.tcp_operator);
    const std::string tcp_command =
        "SEARCH app.articles machine FILTER rating " + std::string(test_case.tcp_operator) + " 3.14159265";
    auto tcp_keys = ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, tcp_command));
    SortPrimaryKeys(tcp_keys);
    EXPECT_EQ(tcp_keys, test_case.expected) << tcp_command;

    json body = {{"q", "machine"}, {"filters", {{"rating", {{"op", test_case.json_operator}, {"value", 3.14159265}}}}}};
    auto http_response = client.Post("/tables/app.articles/search", body.dump(), "application/json");
    ASSERT_TRUE(http_response);
    ASSERT_EQ(http_response->status, 200) << http_response->body;
    auto http_keys = HttpSearchPrimaryKeys(http_response->body);
    SortPrimaryKeys(http_keys);
    EXPECT_EQ(http_keys, tcp_keys) << http_response->body;
  }

  // Small magnitudes must survive serialization too: std::to_string used to
  // turn this threshold into 0.000000, changing GT results.
  auto tcp_tiny =
      ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER rating > 1e-7"));
  SortPrimaryKeys(tcp_tiny);
  EXPECT_EQ(tcp_tiny, (std::vector<std::string>{"doc_float_above_tiny", "doc_float_high", "doc_float_huge",
                                                "doc_float_low", "doc_float_precise"}));
  auto tiny_response =
      client.Post("/tables/app.articles/search", R"({"q":"machine","filters":{"rating":{"op":"GT","value":1e-7}}})",
                  "application/json");
  ASSERT_TRUE(tiny_response);
  ASSERT_EQ(tiny_response->status, 200) << tiny_response->body;
  auto http_tiny = HttpSearchPrimaryKeys(tiny_response->body);
  SortPrimaryKeys(http_tiny);
  EXPECT_EQ(http_tiny, tcp_tiny) << tiny_response->body;

  // The exponent form keeps a very large finite value within query limits.
  auto tcp_huge =
      ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, "SEARCH app.articles machine FILTER rating = 1e300"));
  EXPECT_EQ(tcp_huge, (std::vector<std::string>{"doc_float_huge"}));
  auto huge_response =
      client.Post("/tables/app.articles/search", R"({"q":"machine","filters":{"rating":{"op":"EQ","value":1e300}}})",
                  "application/json");
  ASSERT_TRUE(huge_response);
  ASSERT_EQ(huge_response->status, 200) << huge_response->body;
  EXPECT_EQ(HttpSearchPrimaryKeys(huge_response->body), tcp_huge) << huge_response->body;
}

// Row 32: a TCP SEARCH frame lists primary keys only; the HTTP response carries
// each document's filter values alongside its key. The key sets still agree.
TEST_F(HttpTcpConsistencyTest, HttpResultsCarryFilterValuesTheTcpFrameDoesNot) {
  auto tcp_primary_keys = ParseTcpSearchPrimaryKeys(SendTcpRequest(tcp_port_, "SEARCH app.articles machine"));
  SortPrimaryKeys(tcp_primary_keys);

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response = client.Post("/tables/app.articles/search", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  const auto body = json::parse(http_response->body);

  auto http_primary_keys = HttpSearchPrimaryKeys(http_response->body);
  SortPrimaryKeys(http_primary_keys);
  EXPECT_EQ(http_primary_keys, tcp_primary_keys) << http_response->body;

  ASSERT_FALSE(body["results"].empty());
  for (const auto& result : body["results"]) {
    ASSERT_TRUE(result.contains("filters")) << http_response->body;
    EXPECT_TRUE(result["filters"].contains("category")) << http_response->body;
  }
}

// Row 34: DEBUG is a connection-scoped TCP mode with no HTTP equivalent, so a
// debug-enabled search carries a block the JSON response has no field for.
TEST_F(HttpTcpConsistencyTest, DebugOutputExistsOnlyOnTcp) {
  // DEBUG is administrative, so the connection authenticates first.
  const auto session = SendTcpSession(tcp_port_, {"AUTH maintenance-secret", "DEBUG ON", "SEARCH app.articles machine"},
                                      /*multiline_response=*/true);
  ASSERT_EQ(session.size(), 3U);
  EXPECT_EQ(session[0].rfind("OK", 0), 0U) << session[0];
  EXPECT_EQ(session[1].rfind("OK", 0), 0U) << session[1];
  EXPECT_NE(session[2].find("# DEBUG"), std::string::npos) << session[2];

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response = client.Post("/tables/app.articles/search", R"({"q":"machine"})", "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  const auto body = json::parse(http_response->body);
  EXPECT_FALSE(body.contains("debug")) << http_response->body;
  EXPECT_EQ(body.size(), 4U) << "the search response gained a field: " << http_response->body;
}

// Row 35: the HTTP facet response names the column; the TCP frame does not.
// The values and counts are the same either way.
TEST_F(HttpTcpConsistencyTest, HttpFacetResponseNamesTheColumnTheTcpFrameOmits) {
  const auto tcp_response = SendTcpRequest(tcp_port_, "FACET app.articles category learning");
  ASSERT_EQ(tcp_response.rfind("OK FACET", 0), 0U) << tcp_response;
  EXPECT_EQ(tcp_response.find("category"), std::string::npos)
      << "the TCP facet frame gained a column name: " << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response =
      client.Post("/tables/app.articles/facet", R"({"column":"category","q":"learning"})", "application/json");
  ASSERT_TRUE(http_response);
  ASSERT_EQ(http_response->status, 200) << http_response->body;
  const auto body = json::parse(http_response->body);
  EXPECT_EQ(body["column"].get<std::string>(), "category") << http_response->body;

  std::vector<std::pair<std::string, uint64_t>> http_facets;
  for (const auto& facet : body["facets"]) {
    http_facets.emplace_back(facet["value"].get<std::string>(), facet["count"].get<uint64_t>());
  }
  EXPECT_EQ(http_facets, ParseTcpFacetValues(tcp_response)) << http_response->body;
}

// Rows 39, 41 and 42: the health routes are accounted for on neither counter on
// HTTP, whatever the outcome, while every dispatched TCP request is counted.
TEST_F(HttpTcpConsistencyTest, HealthRoutesAreCountedOnNeitherHttpCounter) {
  httplib::Client client("127.0.0.1", http_port_);

  const uint64_t before = http_server_->GetStats().GetTotalRequests();
  for (const auto* path : {"/health", "/health/live", "/health/ready"}) {
    auto response = client.Get(path);
    ASSERT_TRUE(response) << path;
  }
  EXPECT_EQ(http_server_->GetStats().GetTotalRequests(), before) << "a health route incremented total_requests";

  // A counted route moves it, so the assertion above is about the health routes
  // and not about the counter being frozen.
  auto counted = client.Get("/info");
  ASSERT_TRUE(counted);
  EXPECT_GT(http_server_->GetStats().GetTotalRequests(), before);
}

// A request that is faulty in two ways at once reports the same fault on both
// surfaces: the highlight storage check runs before the page is ordered.
TEST_F(HttpTcpConsistencyTest, TheSurfacesReportTheSameFaultForADoublyInvalidRequest) {
  // Neither highlighting nor _score ordering is available.
  table_ctx_.doc_store->SetStoreTexts(false);
  ASSERT_FALSE(config_->bm25.enable);

  const auto tcp_response =
      SendTcpRequest(tcp_port_, "SEARCH app.articles machine HIGHLIGHT TAG <b> </b> SORT _score DESC");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kNotImplemented))
      << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  json request;
  request["q"] = "machine";
  request["highlight"] = {{"open_tag", "<b>"}, {"close_tag", "</b>"}};
  request["sort"] = {{"column", "_score"}, {"order", "DESC"}};
  auto http_response = client.Post("/tables/app.articles/search", request.dump(), "application/json");
  ASSERT_TRUE(http_response);
  EXPECT_EQ(json::parse(http_response->body)["error_code"], static_cast<int>(mygram::utils::ErrorCode::kNotImplemented))
      << http_response->body;
}

// Both surfaces count a command once it has parsed, before the table is looked up.
TEST_F(HttpTcpConsistencyTest, AParsedCommandForAnUnknownTableIsCountedOnBothSurfaces) {
  client::ClientConfig client_config;
  client_config.host = "127.0.0.1";
  client_config.port = tcp_port_;
  client::MygramClient tcp_client(client_config);
  ASSERT_TRUE(tcp_client.Connect());
  ASSERT_TRUE(tcp_client.SendCommand("AUTH maintenance-secret"));

  httplib::Client http_client("127.0.0.1", http_port_);
  const httplib::Headers headers{{"Authorization", "Bearer maintenance-secret"}};

  struct Case {
    query::QueryType type;
    std::string tcp_command;
    std::string path;
    std::string body;  // Empty selects GET.
  };
  const std::vector<Case> cases = {
      {query::QueryType::SEARCH, "SEARCH app.missing machine", "/tables/app.missing/search", R"({"q":"machine"})"},
      {query::QueryType::COUNT, "COUNT app.missing machine", "/tables/app.missing/count", R"({"q":"machine"})"},
      {query::QueryType::FACET, "FACET app.missing status", "/tables/app.missing/facet", R"({"column":"status"})"},
      {query::QueryType::GET, "GET app.missing doc_1", "/tables/app.missing/doc_1", ""},
      {query::QueryType::OPTIMIZE, "OPTIMIZE app.missing", "/optimize", R"({"table":"app.missing"})"},
  };
  for (const auto& item : cases) {
    SCOPED_TRACE(item.tcp_command);
    const uint64_t tcp_before = tcp_server_->GetStats().GetCommandCount(item.type);
    const uint64_t http_before = http_server_->GetStats().GetCommandCount(item.type);

    const auto tcp_response = tcp_client.SendCommand(item.tcp_command);
    ASSERT_TRUE(tcp_response);
    EXPECT_EQ(ParseTcpErrorCode(*tcp_response), static_cast<int>(mygram::utils::ErrorCode::kTableNotFound))
        << *tcp_response;
    auto response = item.body.empty() ? http_client.Get(item.path)
                                      : http_client.Post(item.path, headers, item.body, "application/json");
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status, 404) << response->body;

    EXPECT_EQ(tcp_server_->GetStats().GetCommandCount(item.type) - tcp_before, 1U);
    EXPECT_EQ(http_server_->GetStats().GetCommandCount(item.type) - http_before, 1U);
  }
}

// A request that does not parse is counted on neither surface, and reports the
// syntax fault rather than the unknown table.
TEST_F(HttpTcpConsistencyTest, AnUnparsableRequestIsCountedOnNeitherSurface) {
  const auto type = query::QueryType::SEARCH;
  const uint64_t tcp_before = tcp_server_->GetStats().GetCommandCount(type);
  const uint64_t http_before = http_server_->GetStats().GetCommandCount(type);

  const auto tcp_response = SendTcpRequest(tcp_port_, "SEARCH app.missing machine LIMIT 0");
  EXPECT_EQ(ParseTcpErrorCode(tcp_response), static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidLimit))
      << tcp_response;

  httplib::Client client("127.0.0.1", http_port_);
  auto http_response = client.Post("/tables/app.missing/search", R"({"q":"machine","limit":0})", "application/json");
  ASSERT_TRUE(http_response);
  EXPECT_EQ(json::parse(http_response->body)["error_code"],
            static_cast<int>(mygram::utils::ErrorCode::kQueryInvalidLimit))
      << http_response->body;

  EXPECT_EQ(tcp_server_->GetStats().GetCommandCount(type), tcp_before);
  EXPECT_EQ(http_server_->GetStats().GetCommandCount(type), http_before);
}

}  // namespace server
}  // namespace mygramdb
