/**
 * @file config_handler_test.cpp
 * @brief Integration tests for CONFIG commands in AdminHandler
 */

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>

#include "config/config.h"
#include "config/runtime_variable_manager.h"
#include "query/query_parser.h"
#include "server/handlers/admin_handler.h"
#include "server/server_types.h"
#include "support/handler_context.h"

namespace mygramdb::server {

class ConfigHandlerTest : public ::testing::Test {
 protected:
  ConfigHandlerTest()
      : ctx_(mygramdb::testing::MakeHandlerContext(stats_, &test_config_, "/tmp", dump_load_in_progress_,
                                                   dump_save_in_progress_, optimization_in_progress_,
                                                   replication_paused_for_dump_)) {}

  void SetUp() override {
    // Create a minimal valid config
    test_config_.mysql.host = "127.0.0.1";
    test_config_.mysql.port = 3306;
    test_config_.mysql.user = "test_user";
    test_config_.mysql.password = "secret_password";
    test_config_.mysql.database = "test_db";
    test_config_.source_path = (std::filesystem::current_path() / "active-config.yaml").string();

    config::TableConfig table;
    table.name = "test_table";
    table.primary_key = "id";
    table.text_source.column = "content";
    test_config_.tables.push_back(table);

    test_config_.replication.enable = true;
    test_config_.replication.server_id = 12345;

    auto variable_manager_result = config::RuntimeVariableManager::Create(test_config_);
    ASSERT_TRUE(variable_manager_result) << variable_manager_result.error().message();
    variable_manager_ = std::move(*variable_manager_result);
    ctx_.variable_manager = variable_manager_.get();

    // Create handler
    handler_ = std::make_unique<AdminHandler>(ctx_);
  }

  void TearDown() override {
    if (!verify_dir_.empty()) {
      std::error_code ignored;
      std::filesystem::remove_all(verify_dir_, ignored);
    }
  }

  /// Make a scratch dir the active config's directory, so CONFIG VERIFY resolves names in it.
  void UseVerifyDir(const std::string& prefix) {
    const auto nonce = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    // Canonical base: CONFIG VERIFY refuses any path that crosses a symlink (/var -> /private/var on macOS).
    verify_dir_ = std::filesystem::canonical(std::filesystem::temp_directory_path()) / (prefix + nonce);
    std::filesystem::create_directories(verify_dir_);
    test_config_.source_path = (verify_dir_ / "active.yaml").string();
  }

  /// Write a one-table config into the scratch dir; @p table_extra and @p tail are appended YAML lines.
  void WriteVerifyConfig(const std::string& name, const std::string& table_extra, const std::string& tail) const {
    std::ofstream file(verify_dir_ / name);
    file << "mysql:\n"
         << "  user: test\n"
         << "  database: test\n"
         << "tables:\n"
         << "  - name: docs\n"
         << "    text_source: {column: body}\n"
         << table_extra << "replication:\n"
         << "  enable: false\n"
         << tail;
  }

  std::string Verify(const std::string& filepath) {
    query::Query query;
    query.type = query::QueryType::CONFIG_VERIFY;
    query.filepath = filepath;
    return handler_->Handle(query, conn_ctx_);
  }

  std::filesystem::path verify_dir_;
  config::Config test_config_;
  std::unordered_map<std::string, TableContext*> table_contexts_;
  ServerStats stats_;
  std::atomic<bool> dump_load_in_progress_{false};
  std::atomic<bool> dump_save_in_progress_{false};
  std::atomic<bool> optimization_in_progress_{false};
  std::atomic<bool> replication_paused_for_dump_{false};
#ifdef USE_MYSQL
#endif
  std::unique_ptr<config::RuntimeVariableManager> variable_manager_;
  HandlerContext ctx_;
  std::unique_ptr<AdminHandler> handler_;
  ConnectionContext conn_ctx_;
};

// CONFIG HELP tests

TEST_F(ConfigHandlerTest, ConfigHelpRoot) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "";  // Empty path = root

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("mysql") != std::string::npos);
  EXPECT_TRUE(response.find("tables") != std::string::npos);
  EXPECT_TRUE(response.find("replication") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigHelpMysqlSection) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "mysql";

  std::string response = handler_->Handle(query, conn_ctx_);

  // The response format shows properties in list form, not as simple keywords
  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("mysql") != std::string::npos);
  EXPECT_TRUE(response.find("MySQL") != std::string::npos || response.find("Properties") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigHelpSpecificProperty) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "mysql.port";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("mysql.port") != std::string::npos);
  EXPECT_TRUE(response.find("integer") != std::string::npos);
  EXPECT_TRUE(response.find("3306") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigHelpReportsRequiredProperty) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "tables.name";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("Required: yes") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigHelpInvalidPath) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "nonexistent.path";

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should return error for invalid path
  EXPECT_NE(response.find("ERR"), std::string::npos) << "Should return error for invalid path. Response: " << response;
}

// CONFIG SHOW tests

TEST_F(ConfigHandlerTest, ConfigShowEntireConfig) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "";  // Empty = entire config

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("mysql:") != std::string::npos);
  EXPECT_TRUE(response.find("host:") != std::string::npos);
  EXPECT_TRUE(response.find("127.0.0.1") != std::string::npos);
  EXPECT_TRUE(response.find("tables:") != std::string::npos);
  EXPECT_TRUE(response.find("test_table") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigShowMasksSensitiveFields) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "mysql";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("password: \"***\"") != std::string::npos);
  EXPECT_TRUE(response.find("secret_password") == std::string::npos);
  EXPECT_TRUE(response.find("test_user") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigShowMasksSensitiveScalar) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "mysql.password";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("\"***\"") != std::string::npos);
  EXPECT_EQ(response.find("secret_password"), std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigShowSpecificSection) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "mysql";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("127.0.0.1") != std::string::npos);
  EXPECT_TRUE(response.find("3306") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigShowSpecificProperty) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "mysql.port";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("3306") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigShowUsesRuntimeVariableManagerCurrentValues) {
  ASSERT_TRUE(variable_manager_->SetVariable("api.default_limit", "50"));
  ASSERT_TRUE(variable_manager_->SetVariable("api.max_query_length", "512"));
  ASSERT_TRUE(variable_manager_->SetVariable("cache.enabled", "false"));

  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "api.default_limit";

  std::string response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("+OK") != std::string::npos);
  EXPECT_TRUE(response.find("50") != std::string::npos) << response;
  EXPECT_TRUE(response.find("100") == std::string::npos) << response;

  query.filepath = "api.max_query_length";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("512") != std::string::npos) << response;

  query.filepath = "cache.enabled";
  response = handler_->Handle(query, conn_ctx_);
  EXPECT_TRUE(response.find("false") != std::string::npos) << response;
}

TEST_F(ConfigHandlerTest, ConfigShowInvalidPath) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "nonexistent.path";

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should return error for invalid path
  EXPECT_TRUE(response.find("ERR") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigShowCoversPreviouslyMissingSchemaLeaves) {
  const std::vector<std::string> paths = {
      "mysql.ssl_enable",
      "mysql.ssl_ca",
      "mysql.ssl_cert",
      "mysql.ssl_key",
      "mysql.ssl_verify_server_cert",
      "mysql.session_timeout_sec",
      "mysql.datetime_timezone",
      "memory.verify_text",
      "api.rate_limiting.capacity",
      "api.unix_socket.path",
      "api.http.read_timeout_sec",
      "api.http.write_timeout_sec",
      "api.http.max_body_bytes",
      "logging.file",
      "tables.cross_boundary_ngrams",
  };
  for (const auto& path : paths) {
    query::Query query;
    query.type = query::QueryType::CONFIG_SHOW;
    query.filepath = path;
    const std::string response = handler_->Handle(query, conn_ctx_);
    EXPECT_NE(response.find("+OK"), std::string::npos) << path << ": " << response;
    EXPECT_EQ(response.find("Path not found"), std::string::npos) << path << ": " << response;
  }
}

// CONFIG VERIFY tests

TEST_F(ConfigHandlerTest, ConfigVerifyNoFilepath) {
  query::Query query;
  query.type = query::QueryType::CONFIG_VERIFY;
  query.filepath = "";  // Empty filepath

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should return error for missing filepath
  EXPECT_TRUE(response.find("ERR") != std::string::npos);
  EXPECT_TRUE(response.find("filepath") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigVerifyNonExistentFile) {
  query::Query query;
  query.type = query::QueryType::CONFIG_VERIFY;
  query.filepath = "nonexistent_config.yaml";

  std::string response = handler_->Handle(query, conn_ctx_);

  // Should return error for non-existent file
  EXPECT_TRUE(response.find("ERR") != std::string::npos);
  EXPECT_TRUE(response.find("file not found") != std::string::npos || response.find("not found") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigVerifyRejectsAbsolutePaths) {
  query::Query query;
  query.type = query::QueryType::CONFIG_VERIFY;
  query.filepath = "/etc/passwd.yaml";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERR") != std::string::npos);
  EXPECT_TRUE(response.find("absolute paths not allowed") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigVerifyRejectsPathTraversal) {
  query::Query query;
  query.type = query::QueryType::CONFIG_VERIFY;
  query.filepath = "../../etc/passwd.yaml";

  std::string response = handler_->Handle(query, conn_ctx_);

  EXPECT_TRUE(response.find("ERR") != std::string::npos);
  EXPECT_TRUE(response.find("path traversal") != std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigVerifyDoesNotResolveAgainstProcessWorkingDirectory) {
  const auto nonce = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
  const std::filesystem::path active_dir = std::filesystem::temp_directory_path() / ("mygram-config-active-" + nonce);
  const std::filesystem::path working_dir = std::filesystem::temp_directory_path() / ("mygram-config-cwd-" + nonce);
  std::filesystem::create_directories(active_dir);
  std::filesystem::create_directories(working_dir);

  const std::filesystem::path candidate = working_dir / "candidate.yaml";
  {
    std::ofstream file(candidate);
    file << "mysql:\n"
         << "  user: test\n"
         << "  database: test\n"
         << "tables:\n"
         << "  - name: docs\n"
         << "    text_source: {column: body}\n";
  }

  test_config_.source_path = (active_dir / "active.yaml").string();
  const std::filesystem::path original_cwd = std::filesystem::current_path();
  std::filesystem::current_path(working_dir);

  query::Query query;
  query.type = query::QueryType::CONFIG_VERIFY;
  query.filepath = "candidate.yaml";
  const std::string response = handler_->Handle(query, conn_ctx_);

  std::filesystem::current_path(original_cwd);
  std::filesystem::remove_all(active_dir);
  std::filesystem::remove_all(working_dir);

  EXPECT_NE(response.find("ERR"), std::string::npos);
  EXPECT_NE(response.find("file not found"), std::string::npos);
}

TEST_F(ConfigHandlerTest, ConfigVerifyAppliesTheLoadedCustomSchema) {
  UseVerifyDir("mygram-config-schema-");
  WriteVerifyConfig("within.yaml", "", "api:\n  max_query_length: 200\n");
  WriteVerifyConfig("beyond.yaml", "", "api:\n  max_query_length: 4096\n");
  test_config_.custom_schema = R"({"properties":{"api":{"properties":{"max_query_length":{"maximum":256}}}}})";

  const std::string within = Verify("within.yaml");
  const std::string beyond = Verify("beyond.yaml");

  EXPECT_NE(within.find("Configuration is valid"), std::string::npos) << within;
  EXPECT_NE(beyond.find("Configuration validation failed"), std::string::npos) << beyond;
}

TEST_F(ConfigHandlerTest, ConfigVerifyListsTheAllowedValuesOfAnEnum) {
  UseVerifyDir("mygram-config-enum-");
  WriteVerifyConfig("candidate.yaml", "    filters: [{name: a, type: uuid}]\n", "");

  const std::string response = Verify("candidate.yaml");

  EXPECT_EQ(response.rfind("ERROR 1002 ", 0), 0U) << response;
  EXPECT_NE(response.find("Allowed values: tinyint, "), std::string::npos) << response;
  EXPECT_NE(response.find(", boolean"), std::string::npos) << response;
}

#ifdef USE_MYSQL
class ConfigVerifyRequiredFilterValues : public ConfigHandlerTest {};

TEST_F(ConfigVerifyRequiredFilterValues, ValueTheTypeCannotHoldFailsVerification) {
  UseVerifyDir("mygram-config-filter-");
  const auto filter = [](const std::string& value) {
    return "    required_filters:\n      - {name: status, type: int, op: \"=\", value: \"" + value + "\"}\n";
  };
  WriteVerifyConfig("holds.yaml", filter("1"), "");
  WriteVerifyConfig("cannot-hold.yaml", filter("abc"), "");

  const std::string holds = Verify("holds.yaml");
  const std::string cannot_hold = Verify("cannot-hold.yaml");

  EXPECT_NE(holds.find("Configuration is valid"), std::string::npos) << holds;
  EXPECT_EQ(cannot_hold.rfind("ERROR 1004 ", 0), 0U) << cannot_hold;
  EXPECT_NE(cannot_hold.find("Configuration validation failed"), std::string::npos) << cannot_hold;
  EXPECT_NE(cannot_hold.find("docs"), std::string::npos) << cannot_hold;
}
#endif

// Query Parser integration tests

TEST_F(ConfigHandlerTest, QueryParserConfigHelp) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG HELP mysql");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, query::QueryType::CONFIG_HELP);
  EXPECT_EQ(query->filepath, "mysql");
}

TEST_F(ConfigHandlerTest, QueryParserConfigHelpNoPath) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG HELP");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, query::QueryType::CONFIG_HELP);
  EXPECT_TRUE(query->filepath.empty());
}

TEST_F(ConfigHandlerTest, QueryParserConfigShow) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG SHOW mysql.port");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, query::QueryType::CONFIG_SHOW);
  EXPECT_EQ(query->filepath, "mysql.port");
}

TEST_F(ConfigHandlerTest, QueryParserConfigShowNoPath) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG SHOW");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, query::QueryType::CONFIG_SHOW);
  EXPECT_TRUE(query->filepath.empty());
}

TEST_F(ConfigHandlerTest, QueryParserConfigVerify) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG VERIFY /path/to/config.yaml");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, query::QueryType::CONFIG_VERIFY);
  EXPECT_EQ(query->filepath, "/path/to/config.yaml");
}

TEST_F(ConfigHandlerTest, QueryParserConfigVerifyNoFilepath) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG VERIFY");

  // Parser should report an error for missing filepath
  EXPECT_FALSE(query);
  EXPECT_FALSE(query.error().message().empty());
}

TEST_F(ConfigHandlerTest, QueryParserConfigNoSubcommand) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG");

  ASSERT_TRUE(query);
  EXPECT_EQ(query->type, query::QueryType::CONFIG_SHOW);  // Defaults to SHOW
  EXPECT_TRUE(query->filepath.empty());
}

TEST_F(ConfigHandlerTest, QueryParserConfigInvalidSubcommand) {
  query::QueryParser parser;

  auto query = parser.Parse("CONFIG INVALID");

  EXPECT_FALSE(query);
  EXPECT_FALSE(query.error().message().empty());
}

// Line ending tests for TCP protocol compatibility

namespace {
void AssertCRLFLineEndings(const std::string& response) {
  // Verify \r\n is present
  EXPECT_NE(response.find("\r\n"), std::string::npos) << "Response should contain CRLF";

  // Check no bare \n (every \n should be preceded by \r)
  for (size_t i = 0; i < response.size(); ++i) {
    if (response[i] == '\n' && (i == 0 || response[i - 1] != '\r')) {
      FAIL() << "Found bare \\n at position " << i << " in response";
    }
  }

  // Response should end with \r\n
  ASSERT_GE(response.size(), 2u);
  EXPECT_EQ(response.substr(response.size() - 2), "\r\n") << "Response should end with CRLF";
}
}  // namespace

TEST_F(ConfigHandlerTest, ConfigHelpUsesCRLFLineEndings) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "";  // Root help

  std::string response = handler_->Handle(query, conn_ctx_);

  AssertCRLFLineEndings(response);
}

TEST_F(ConfigHandlerTest, ConfigShowUsesCRLFLineEndings) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "";  // Entire config

  std::string response = handler_->Handle(query, conn_ctx_);

  AssertCRLFLineEndings(response);
}

TEST_F(ConfigHandlerTest, ConfigHelpSpecificPathUsesCRLFLineEndings) {
  query::Query query;
  query.type = query::QueryType::CONFIG_HELP;
  query.filepath = "mysql.port";  // Specific property

  std::string response = handler_->Handle(query, conn_ctx_);

  AssertCRLFLineEndings(response);
}

TEST_F(ConfigHandlerTest, ConfigShowSpecificSectionUsesCRLFLineEndings) {
  query::Query query;
  query.type = query::QueryType::CONFIG_SHOW;
  query.filepath = "mysql";  // MySQL section

  std::string response = handler_->Handle(query, conn_ctx_);

  AssertCRLFLineEndings(response);
}

}  // namespace mygramdb::server
