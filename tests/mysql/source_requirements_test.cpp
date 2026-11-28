/**
 * @file source_requirements_test.cpp
 * @brief Connection settings and required-filter values shared by startup and `--check-source`
 */

#include "mysql/source_requirements.h"

#include <gtest/gtest.h>

#include "mysql/required_filter_predicate.h"

namespace mygramdb::mysql {
namespace {

TEST(BuildConnectionConfig, TimeoutsRoundUpToWholeSeconds) {
  config::MysqlConfig mysql_config;
  mysql_config.connect_timeout_ms = 1500;
  mysql_config.read_timeout_ms = 1;
  mysql_config.write_timeout_ms = 3000;

  const auto connection_config = BuildConnectionConfig(mysql_config);

  EXPECT_EQ(connection_config.connect_timeout, 2);
  EXPECT_EQ(connection_config.read_timeout, 1);
  EXPECT_EQ(connection_config.write_timeout, 3);
}

TEST(BuildConnectionConfig, NonPositiveTimeoutStaysZero) {
  config::MysqlConfig mysql_config;
  mysql_config.connect_timeout_ms = 0;
  mysql_config.read_timeout_ms = -5;

  const auto connection_config = BuildConnectionConfig(mysql_config);

  EXPECT_EQ(connection_config.connect_timeout, 0);
  EXPECT_EQ(connection_config.read_timeout, 0);
}

TEST(BuildConnectionConfig, CopiesEndpointSessionAndTlsSettings) {
  config::MysqlConfig mysql_config;
  mysql_config.host = "db.example";
  mysql_config.port = 3307;
  mysql_config.user = "repl";
  mysql_config.password = "secret";
  mysql_config.database = "catalog";
  mysql_config.session_timeout_sec = 1234;
  mysql_config.ssl_enable = true;
  mysql_config.ssl_ca = "/etc/ca.pem";
  mysql_config.ssl_cert = "/etc/cert.pem";
  mysql_config.ssl_key = "/etc/key.pem";
  mysql_config.ssl_verify_server_cert = false;

  const auto connection_config = BuildConnectionConfig(mysql_config);

  EXPECT_EQ(connection_config.host, "db.example");
  EXPECT_EQ(connection_config.port, 3307);
  EXPECT_EQ(connection_config.user, "repl");
  EXPECT_EQ(connection_config.password, "secret");
  EXPECT_EQ(connection_config.database, "catalog");
  EXPECT_EQ(connection_config.session_timeout_sec, 1234);
  EXPECT_TRUE(connection_config.ssl_enable);
  EXPECT_EQ(connection_config.ssl_ca, "/etc/ca.pem");
  EXPECT_EQ(connection_config.ssl_cert, "/etc/cert.pem");
  EXPECT_EQ(connection_config.ssl_key, "/etc/key.pem");
  EXPECT_FALSE(connection_config.ssl_verify_server_cert);
}

config::Config ConfigWithRequiredFilter(const std::string& type, const std::string& op, const std::string& value) {
  config::Config config;
  config::TableConfig table;
  table.name = "posts";
  table.required_filters.push_back({"status", type, op, value, false});
  config.tables.push_back(std::move(table));
  return config;
}

TEST(RequiredFilterValues, ValueTheTypeCannotHoldIsRejected) {
  const auto errors = ValidateRequiredFilterValues(ConfigWithRequiredFilter("int", "=", "abc"));

  ASSERT_EQ(errors.size(), 1U);
  EXPECT_EQ(errors.front().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  EXPECT_NE(errors.front().message().find("posts"), std::string::npos) << errors.front().message();
}

TEST(RequiredFilterValues, ValuesTheTypesHoldAreAccepted) {
  EXPECT_TRUE(ValidateRequiredFilterValues(ConfigWithRequiredFilter("int", "=", "42")).empty());
  EXPECT_TRUE(ValidateRequiredFilterValues(ConfigWithRequiredFilter("int", "IS NULL", "")).empty());
}

}  // namespace
}  // namespace mygramdb::mysql
