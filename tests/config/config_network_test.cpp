/**
 * @file config_network_test.cpp
 * @brief Unit tests for listener exposure: client allow lists, the admin token, CORS and trusted proxies
 */

#include <gtest/gtest.h>

#include <fstream>
#include <nlohmann/json.hpp>
#include <string>
#include <vector>

#include "config/config.h"
#include "config_test_fixtures.h"

using namespace mygramdb::config;
using json = nlohmann::json;

TEST(ConfigTest, InvalidNetworkAllowCidrIsRejectedSemantically) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"network", {{"allow_cidrs", json::array({"127.0.0.1/32", "999.0.0.1/24"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("network.allow_cidrs"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("999.0.0.1/24"), std::string::npos);
}

TEST(ConfigTest, IPv6NetworkAllowCidrsAreAcceptedSemantically) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"network", {{"allow_cidrs", json::array({"::1/128", "2001:db8::/32"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
  EXPECT_EQ(config_result->network.allow_cidrs, (std::vector<std::string>{"::1/128", "2001:db8::/32"}));
}

TEST(ConfigTest, RejectsEnabledCorsWithoutExplicitOrigin) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"http", {{"enable", true}, {"enable_cors", true}}}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.http.cors_allow_origin"), std::string::npos);
}

TEST(ConfigTest, RejectsNonNumericTrustedProxyAddress) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"http", {{"trusted_proxies", json::array({"proxy.internal"})}}}}},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("trusted_proxies"), std::string::npos);
}

TEST(ConfigTest, RejectsUniversalAclWithPublicTcpBind) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}, {"admin_token", "test-admin-token"}}},
      {"network", {{"allow_cidrs", json::array({"0.0.0.0/0"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("network.allow_cidrs"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.tcp.bind"), std::string::npos);
}

TEST(ConfigTest, RejectsUniversalIpv6AclWithPublicHttpBind) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"http", {{"enable", true}, {"bind", "::"}}}, {"admin_token", "test-admin-token"}}},
      {"network", {{"allow_cidrs", json::array({"::/0"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("network.allow_cidrs"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.http.bind"), std::string::npos);
}

TEST(ConfigTest, AllowsUniversalAclForLoopbackBinds) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "127.0.0.1"}}}, {"http", {{"enable", true}, {"bind", "::1"}}}}},
      {"network", {{"allow_cidrs", json::array({"0.0.0.0/0", "::/0"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, AllowsPublicBindWithRestrictiveAcl) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}, {"admin_token", "test-admin-token"}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, RejectsPublicTcpBindWithoutAdminToken) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
}

TEST(ConfigTest, RejectsPublicHttpBindWithoutAdminToken) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "127.0.0.1"}}}, {"http", {{"enable", true}, {"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.http.bind"), std::string::npos);
}

TEST(ConfigTest, RejectsPublicHttpBindWithoutAdminTokenBehindUnixSocket) {
  // A Unix socket removes the TCP listener but leaves the HTTP listener in
  // place, so it must not exempt a public HTTP bind from the token rule.
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"unix_socket", {{"path", "/tmp/mygramdb.sock"}}}, {"http", {{"enable", true}, {"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.http.bind"), std::string::npos);
}

TEST(ConfigTest, RejectsPublicTcpBindWithoutAdminTokenWhenHttpIsLoopback) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "0.0.0.0"}}}, {"http", {{"enable", true}, {"bind", "127.0.0.1"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_FALSE(config_result);
  EXPECT_NE(config_result.error().message().find("api.admin_token"), std::string::npos);
  EXPECT_NE(config_result.error().message().find("api.tcp.bind"), std::string::npos);
}

TEST(ConfigTest, AllowsMissingAdminTokenWhenBothListenersAreLocal) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"tcp", {{"bind", "127.0.0.1"}}}, {"http", {{"enable", true}, {"bind", "::1"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, AllowsMissingAdminTokenWhenHttpIsDisabledBehindUnixSocket) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"api", {{"unix_socket", {{"path", "/tmp/mygramdb.sock"}}}, {"tcp", {{"bind", "0.0.0.0"}}}}},
      {"network", {{"allow_cidrs", json::array({"10.0.0.0/8"})}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
}

TEST(ConfigTest, NetworkAclSchemaDoesNotExcludeIpv6Cidrs) {
  std::ifstream schema_file(SourcePath("src/config/config-schema.json"));
  ASSERT_TRUE(schema_file.is_open());
  const json schema = json::parse(schema_file);

  const auto& cidr_items = schema["properties"]["network"]["properties"]["allow_cidrs"]["items"];
  EXPECT_EQ(cidr_items["type"], "string");
  EXPECT_FALSE(cidr_items.contains("pattern"));
  EXPECT_NE(schema["properties"]["network"]["properties"]["allow_cidrs"]["description"].get<std::string>().find("IPv6"),
            std::string::npos);
}
