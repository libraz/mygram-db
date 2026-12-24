/**
 * @file config_mysql_test.cpp
 * @brief Unit tests for the mysql section and the environment variables that override the file
 */

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>
#include <string>

#include "config/config.h"
#include "config_test_fixtures.h"
#include "utils/error.h"

using namespace mygramdb::config;
using json = nlohmann::json;

TEST(ConfigTest, RejectsDisabledGtidReplicationMode) {
  json config_json = {
      {"mysql", {{"use_gtid", false}}},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
}

TEST(ConfigTest, BinlogSchemaAllowsOnlyRequiredValues) {
  std::ifstream f(SourcePath("src/config/config-schema.json"));
  ASSERT_TRUE(f.is_open());
  json schema = json::parse(f);

  const auto& binlog_format = schema["properties"]["mysql"]["properties"]["binlog_format"];
  ASSERT_TRUE(binlog_format.contains("enum"));
  ASSERT_EQ(binlog_format["enum"].size(), 1u);
  EXPECT_EQ(binlog_format["enum"][0].get<std::string>(), "ROW");

  const auto& row_image = schema["properties"]["mysql"]["properties"]["binlog_row_image"];
  ASSERT_TRUE(row_image.contains("enum"));
  ASSERT_EQ(row_image["enum"].size(), 1u);
  EXPECT_EQ(row_image["enum"][0].get<std::string>(), "FULL");
}

TEST(ConfigTest, RejectsUnsupportedBinlogRowImage) {
  json j = {
      {"mysql",
       {{"host", "127.0.0.1"},
        {"port", 3306},
        {"user", "json_user"},
        {"password", "json_pass"},
        {"database", "json_db"},
        {"use_gtid", true},
        {"binlog_format", "ROW"},
        {"binlog_row_image", "MINIMAL"}}},
      {"tables",
       {{{"name", "json_table"}, {"primary_key", "id"}, {"text_source", {{"column", "content"}}}, {"ngram_size", 2}}}}};

  const auto path = TempConfigPath("test_invalid_row_image.json");
  std::ofstream f(path);
  f << j.dump(2);
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_FALSE(config_result);
  EXPECT_EQ(config_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(config_result.error().message().find("binlog_row_image"), std::string::npos);
}

TEST(ConfigTest, RejectsUnsupportedBinlogFormatFromJsonSchema) {
  json j = {
      {"mysql",
       {{"host", "127.0.0.1"},
        {"port", 3306},
        {"user", "json_user"},
        {"password", "json_pass"},
        {"database", "json_db"},
        {"use_gtid", true},
        {"binlog_format", "MIXED"},
        {"binlog_row_image", "FULL"}}},
      {"tables",
       {{{"name", "json_table"}, {"primary_key", "id"}, {"text_source", {{"column", "content"}}}, {"ngram_size", 2}}}}};

  const auto path = TempConfigPath("test_invalid_binlog_format.json");
  std::ofstream f(path);
  f << j.dump(2);
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_FALSE(config_result);
  EXPECT_EQ(config_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(config_result.error().message().find("binlog_format"), std::string::npos);
}

TEST(ConfigTest, RejectsUnsupportedBinlogFormatFromYamlSchema) {
  const auto path = TempConfigPath("test_invalid_binlog_format.yaml");
  std::ofstream f(path);
  f << "mysql:\n"
    << "  host: 127.0.0.1\n"
    << "  port: 3306\n"
    << "  user: yaml_user\n"
    << "  password: yaml_pass\n"
    << "  database: yaml_db\n"
    << "  binlog_format: MIXED\n"
    << "  binlog_row_image: FULL\n"
    << "tables:\n"
    << "  - name: yaml_table\n"
    << "    primary_key: id\n"
    << "    text_source:\n"
    << "      column: content\n";
  f.close();

  auto config_result = LoadConfig(path);
  ASSERT_FALSE(config_result);
  EXPECT_EQ(config_result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(config_result.error().message().find("binlog_format"), std::string::npos);
}

/**
 * @brief Test MySQL SSL/TLS configuration defaults
 */
TEST(ConfigTest, MysqlSslDefaults) {
  std::ofstream f("ssl_defaults.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("ssl_defaults.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Check SSL defaults
  EXPECT_FALSE(config.mysql.ssl_enable);
  EXPECT_TRUE(config.mysql.ssl_ca.empty());
  EXPECT_TRUE(config.mysql.ssl_cert.empty());
  EXPECT_TRUE(config.mysql.ssl_key.empty());
  EXPECT_TRUE(config.mysql.ssl_verify_server_cert);
}

/**
 * @brief Test MySQL SSL/TLS configuration with all options
 */
TEST(ConfigTest, MysqlSslConfiguration) {
  std::ofstream f("ssl_config.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "  ssl_enable: true\n";
  f << "  ssl_ca: /path/to/ca-cert.pem\n";
  f << "  ssl_cert: /path/to/client-cert.pem\n";
  f << "  ssl_key: /path/to/client-key.pem\n";
  f << "  ssl_verify_server_cert: false\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("ssl_config.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  EXPECT_TRUE(config.mysql.ssl_enable);
  EXPECT_EQ(config.mysql.ssl_ca, "/path/to/ca-cert.pem");
  EXPECT_EQ(config.mysql.ssl_cert, "/path/to/client-cert.pem");
  EXPECT_EQ(config.mysql.ssl_key, "/path/to/client-key.pem");
  EXPECT_FALSE(config.mysql.ssl_verify_server_cert);
}

TEST(ConfigTest, MysqlIgnoredDdlPrefixesRejectDml) {
  std::ofstream valid("ignored_ddl_prefixes.yaml");
  valid << "mysql:\n  host: localhost\n  user: root\n  password: pass\n  database: testdb\n";
  valid << "  ignored_ddl_prefixes: [\"CREATE OR REPLACE TABLE\", \"ANALYZE TABLE\"]\n";
  valid << "replication:\n  enable: false\n";
  valid << "tables:\n  - name: test\n    text_source:\n      column: text\n";
  valid.close();
  auto valid_result = LoadConfig("ignored_ddl_prefixes.yaml");
  ASSERT_TRUE(valid_result) << valid_result.error().to_string();
  EXPECT_EQ(valid_result->mysql.ignored_ddl_prefixes.size(), 2U);

  std::ofstream invalid("ignored_ddl_prefixes_dml.yaml");
  invalid << "mysql:\n  host: localhost\n  user: root\n  password: pass\n  database: testdb\n";
  invalid << "  ignored_ddl_prefixes: [\"UPDATE posts\"]\n";
  invalid << "replication:\n  enable: false\n";
  invalid << "tables:\n  - name: test\n    text_source:\n      column: text\n";
  invalid.close();
  auto invalid_result = LoadConfig("ignored_ddl_prefixes_dml.yaml");
  ASSERT_FALSE(invalid_result);
  EXPECT_EQ(invalid_result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
}

/**
 * @brief Test MySQL SSL/TLS with partial configuration
 */
TEST(ConfigTest, MysqlSslPartialConfiguration) {
  std::ofstream f("ssl_partial.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "  ssl_enable: true\n";
  f << "  ssl_ca: /path/to/ca-cert.pem\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto config_result = LoadConfig("ssl_partial.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  EXPECT_TRUE(config.mysql.ssl_enable);
  EXPECT_EQ(config.mysql.ssl_ca, "/path/to/ca-cert.pem");
  EXPECT_TRUE(config.mysql.ssl_cert.empty());
  EXPECT_TRUE(config.mysql.ssl_key.empty());
  EXPECT_TRUE(config.mysql.ssl_verify_server_cert);  // default
}

TEST(ConfigTest, MysqlTlsVerificationRequiresCaCertificate) {
  std::ofstream f("ssl_missing_ca.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "  ssl_enable: true\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: text\n";
  f.close();

  auto result = LoadConfig("ssl_missing_ca.yaml");
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
}

/**
 * @brief Test session_timeout_sec default value
 */
TEST(ConfigTest, SessionTimeoutDefault) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_default.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_default.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Should use default value (3600 seconds = 1 hour)
  EXPECT_EQ(config.mysql.session_timeout_sec, 3600);

  std::remove("test_session_timeout_default.yaml");
}

/**
 * @brief Test session_timeout_sec custom value
 */
TEST(ConfigTest, SessionTimeoutCustomValue) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
  session_timeout_sec: 7200
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_custom.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_custom.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  // Should use custom value (7200 seconds = 2 hours)
  EXPECT_EQ(config.mysql.session_timeout_sec, 7200);

  std::remove("test_session_timeout_custom.yaml");
}

/**
 * @brief Test session_timeout_sec validation (minimum)
 */
TEST(ConfigTest, SessionTimeoutValidationMin) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
  session_timeout_sec: 30
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_min.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_min.yaml");
  // Should fail validation (minimum is 60)
  EXPECT_FALSE(config_result);
  if (!config_result) {
    EXPECT_TRUE(config_result.error().message().find("session_timeout_sec") != std::string::npos);
  }

  std::remove("test_session_timeout_min.yaml");
}

/**
 * @brief Test session_timeout_sec validation (maximum)
 */
TEST(ConfigTest, SessionTimeoutValidationMax) {
  std::string config_yaml = R"(
mysql:
  host: "127.0.0.1"
  port: 3306
  user: "test_user"
  password: "test_pass"
  database: "testdb"
  session_timeout_sec: 90000
tables:
  - name: "test_table"
    primary_key: "id"
    text_source:
      column: "content"
build:
  mode: "select_snapshot"
replication:
  enable: false
memory:
  hard_limit_mb: 512
api:
  tcp:
    bind: "127.0.0.1"
    port: 11016
network:
  allow_cidrs:
    - "127.0.0.1/32"
)";

  std::ofstream f("test_session_timeout_max.yaml");
  f << config_yaml;
  f.close();

  auto config_result = LoadConfig("test_session_timeout_max.yaml");
  // Should fail validation (maximum is 86400 = 24 hours)
  EXPECT_FALSE(config_result);
  if (!config_result) {
    EXPECT_TRUE(config_result.error().message().find("session_timeout_sec") != std::string::npos);
  }

  std::remove("test_session_timeout_max.yaml");
}

/**
 * @brief Test MySQL port range validation rejects out-of-range ports
 */
TEST(ConfigTest, MysqlPortRangeValidation) {
  // Port 0 should be rejected
  {
    std::ofstream f("port_zero.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "  port: 0\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("port_zero.yaml");
    EXPECT_FALSE(result) << "Port 0 should be rejected";
    std::remove("port_zero.yaml");
  }

  // Negative port should be rejected
  {
    std::ofstream f("port_negative.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "  port: -1\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("port_negative.yaml");
    EXPECT_FALSE(result) << "Port -1 should be rejected";
    std::remove("port_negative.yaml");
  }

  // Port exceeding 65535 should be rejected
  {
    std::ofstream f("port_too_large.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "  port: 99999\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("port_too_large.yaml");
    EXPECT_FALSE(result) << "Port 99999 should be rejected";
    std::remove("port_too_large.yaml");
  }
}

TEST(ConfigTest, MysqlPortEnvironmentOverrideEnforcesSchemaRange) {
  const std::string path = TempConfigPath("env_port_range.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: test\n"
       << "  database: test\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PORT", "999999", 1), 0);
  auto result = LoadConfig(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PORT"), 0);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  std::filesystem::remove(path);
}

/**
 * @brief MYGRAM_API_ADMIN_TOKEN must apply even without an api: block.
 *
 * The env-var override exists precisely so credentials can stay out of the
 * config file; admin_token resolution is independent of the api: section, so a
 * file without it still consults the environment.
 */
TEST(ConfigTest, AdminTokenEnvironmentOverrideAppliesWithoutApiBlock) {
  const std::string path = TempConfigPath("env_admin_token_no_api_block.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  host: localhost\n"
       << "  user: test\n"
       << "  password: pass\n"
       << "  database: test\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_API_ADMIN_TOKEN", "env-admin-token", 1), 0);
  auto result = LoadConfig(path);
  ASSERT_EQ(::unsetenv("MYGRAM_API_ADMIN_TOKEN"), 0);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->api.admin_token, "env-admin-token");
}

/**
 * @brief MYGRAM_MYSQL_* env overrides must apply even without a mysql: block.
 *
 * The same "credentials stay out of the file" contract MYGRAM_API_ADMIN_TOKEN
 * relies on: ParseMysqlConfig runs even without a mysql: section, so the
 * environment is still consulted for the mysql.* fields.
 */
TEST(ConfigTest, MysqlEnvironmentOverridesApplyWithoutMysqlBlock) {
  const std::string path = TempConfigPath("env_mysql_no_mysql_block.yaml");
  std::ofstream file(path);
  file << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_HOST", "env-host", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PORT", "3307", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_USER", "env-user", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PASSWORD", "env-password", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_DATABASE", "env-database", 1), 0);
  auto result = LoadConfig(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_HOST"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PORT"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_USER"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PASSWORD"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_DATABASE"), 0);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->mysql.host, "env-host");
  EXPECT_EQ(result->mysql.port, 3307);
  EXPECT_EQ(result->mysql.user, "env-user");
  EXPECT_EQ(result->mysql.password, "env-password");
  EXPECT_EQ(result->mysql.database, "env-database");
}

TEST(ConfigTest, ValidationOnlyLoadIgnoresEnvironmentOverrides) {
  const std::string path = TempConfigPath("validation_ignores_env.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  host: file-host\n"
       << "  port: 3307\n"
       << "  user: file-user\n"
       << "  password: file-password\n"
       << "  database: file-database\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_HOST", "environment-host", 1), 0);
  ASSERT_EQ(::setenv("MYGRAM_MYSQL_PORT", "999999", 1), 0);
  auto result = LoadConfigForValidation(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_HOST"), 0);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_PORT"), 0);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->mysql.host, "file-host");
  EXPECT_EQ(result->mysql.port, 3307);
  std::filesystem::remove(path);
}

TEST(ConfigTest, ValidationOnlyMissingUserDoesNotOfferEnvironmentOverrideAsRemedy) {
  const std::string path = TempConfigPath("validation_missing_user.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  database: file-database\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source: {column: body}\n";
  file.close();

  ASSERT_EQ(::setenv("MYGRAM_MYSQL_USER", "environment-user", 1), 0);
  auto startup = LoadConfig(path);
  auto validation = LoadConfigForValidation(path);
  ASSERT_EQ(::unsetenv("MYGRAM_MYSQL_USER"), 0);

  // The same file the server starts from is rejected by the validation-only
  // parse, so its message has to describe the remedy that parse honours.
  ASSERT_TRUE(startup) << startup.error().to_string();
  ASSERT_FALSE(validation);
  EXPECT_EQ(validation.error().code(), mygram::utils::ErrorCode::kConfigMissingRequired);
  EXPECT_NE(validation.error().message().find("not applied when validating a file"), std::string::npos)
      << validation.error().message();

  std::filesystem::remove(path);
}
