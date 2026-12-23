/**
 * @file config_help_test.cpp
 * @brief Unit tests for configuration help system
 */

#include "config/config_help.h"

#include <gtest/gtest.h>

#include <map>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "config_schema_embedded.h"
#include "utils/error.h"

namespace mygramdb::config {

namespace {

void CollectSchemaLeaves(const nlohmann::json& node, const std::string& path, std::vector<std::string>& leaves) {
  if (node.contains("properties")) {
    for (const auto& [name, child] : node["properties"].items()) {
      CollectSchemaLeaves(child, path.empty() ? name : path + "." + name, leaves);
    }
    return;
  }
  if (node.value("type", nlohmann::json{}) == "array" && node.contains("items")) {
    CollectSchemaLeaves(node["items"], path + "[]", leaves);
    return;
  }
  leaves.push_back(path);
}

std::string VariablePathForSchemaLeaf(std::string path) {
  if (path == "index.ngram_size") {
    return "tables[0].ngram_size";
  }
  if (path == "server.host") {
    return "api.tcp.bind";
  }
  if (path == "server.port") {
    return "api.tcp.port";
  }
  if (path == "tables[].text_source.concat[]") {
    return "tables[1].text_source.concat";
  }
  if (path == "tables[].text_source.delimiter") {
    return "tables[1].text_source.delimiter";
  }
  if (path == "network.allow_cidrs[]") {
    return "network.allow_cidrs";
  }
  if (path == "api.http.trusted_proxies[]") {
    return "api.http.trusted_proxies";
  }
  if (path == "mysql.ignored_ddl_prefixes[]") {
    return "mysql.ignored_ddl_prefixes";
  }
  size_t array_pos = 0;
  while ((array_pos = path.find("[]", array_pos)) != std::string::npos) {
    path.replace(array_pos, 2, "[0]");
    array_pos += 3;
  }
  return path;
}

std::string ConfigShowPath(std::string variable_path) {
  if (variable_path.rfind("tables[", 0) == 0) {
    // CONFIG SHOW deliberately addresses arrays as a whole; individual table
    // indices are represented only by the flattened SHOW VARIABLES projection.
    return "tables";
  }
  size_t index_pos = 0;
  while ((index_pos = variable_path.find("[0]", index_pos)) != std::string::npos) {
    variable_path.erase(index_pos, 3);
  }
  while ((index_pos = variable_path.find("[1]", index_pos)) != std::string::npos) {
    variable_path.erase(index_pos, 3);
  }
  return variable_path;
}

Config FullyPopulatedConfig() {
  Config config;
  config.mysql.password = "secret";
  config.mysql.ignored_ddl_prefixes = {"ANALYZE TABLE"};
  config.network.allow_cidrs = {"127.0.0.1/32"};

  TableConfig column_table;
  column_table.name = "articles";
  column_table.database = "app";
  column_table.text_source.column = "body";
  RequiredFilterConfig required;
  required.name = "enabled";
  required.type = "int";
  required.op = "=";
  required.value = "1";
  required.bitmap_index = true;
  column_table.required_filters.push_back(required);
  FilterConfig filter;
  filter.name = "created_at";
  filter.type = "datetime";
  filter.dict_compress = true;
  filter.bitmap_index = true;
  filter.bucket = "day";
  column_table.filters.push_back(filter);
  column_table.synonyms.enable = true;
  column_table.synonyms.file = "synonyms.tsv";
  config.tables.push_back(column_table);

  TableConfig concat_table = column_table;
  concat_table.name = "pages";
  concat_table.text_source.column.clear();
  concat_table.text_source.concat = {"title", "body"};
  config.tables.push_back(concat_table);
  return config;
}

}  // namespace

class ConfigSchemaExplorerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto result = ConfigSchemaExplorer::Create();
    ASSERT_TRUE(result.has_value()) << "Failed to create ConfigSchemaExplorer: " << result.error().message();
    explorer_.emplace(std::move(*result));
  }

  ConfigSchemaExplorer& explorer() { return explorer_.value(); }
  const ConfigSchemaExplorer& explorer() const { return explorer_.value(); }

  std::optional<ConfigSchemaExplorer> explorer_;
};

// Test GetHelp for simple property
TEST_F(ConfigSchemaExplorerTest, GetHelpForSimpleProperty) {
  auto help = explorer().GetHelp("mysql.port");

  ASSERT_TRUE(help.has_value());
  EXPECT_EQ(help->path, "mysql.port");
  EXPECT_EQ(help->type, "integer");
  EXPECT_EQ(help->default_value, "3306");
  EXPECT_TRUE(help->minimum.has_value());
  EXPECT_EQ(help->minimum.value(), 1);
  EXPECT_TRUE(help->maximum.has_value());
  EXPECT_EQ(help->maximum.value(), 65535);
  EXPECT_FALSE(help->description.empty());
  EXPECT_FALSE(help->required);
}

TEST_F(ConfigSchemaExplorerTest, GetHelpReportsParentRequiredFields) {
  auto mysql_user = explorer().GetHelp("mysql.user");
  auto mysql_host = explorer().GetHelp("mysql.host");
  auto table_name = explorer().GetHelp("tables.name");

  ASSERT_TRUE(mysql_user);
  ASSERT_TRUE(mysql_host);
  ASSERT_TRUE(table_name);
  // mysql.user may be supplied entirely through MYGRAM_MYSQL_USER, so the
  // file schema must not mark it required. Array item fields such as a table
  // name still inherit their parent's required contract.
  EXPECT_FALSE(mysql_user->required);
  EXPECT_FALSE(mysql_host->required);
  EXPECT_TRUE(table_name->required);
  EXPECT_NE(ConfigSchemaExplorer::FormatHelp(*table_name).find("Required: yes"), std::string::npos);
}

// Test GetHelp for nested property
TEST_F(ConfigSchemaExplorerTest, GetHelpForNestedProperty) {
  auto help = explorer().GetHelp("memory.normalize.nfkc");

  ASSERT_TRUE(help.has_value());
  EXPECT_EQ(help->path, "memory.normalize.nfkc");
  EXPECT_EQ(help->type, "boolean");
  EXPECT_EQ(help->default_value, "true");
  EXPECT_FALSE(help->description.empty());
}

// Test GetHelp for enum property
TEST_F(ConfigSchemaExplorerTest, GetHelpForEnumProperty) {
  // memory.verify_text is a multi-value enum: off, ascii, all.
  // (mysql.binlog_format is now a single-value enum ["ROW"] because MygramDB
  // replication requires row-level events, so it no longer exercises the
  // multi-value enum extraction path.)
  auto help = explorer().GetHelp("memory.verify_text");

  ASSERT_TRUE(help.has_value());
  EXPECT_EQ(help->type, "string");
  EXPECT_FALSE(help->allowed_values.empty());
  EXPECT_EQ(help->allowed_values.size(), 3);
}

// Test GetHelp for non-existent path
TEST_F(ConfigSchemaExplorerTest, GetHelpForNonExistentPath) {
  auto help = explorer().GetHelp("nonexistent.path");
  EXPECT_FALSE(help.has_value());
}

// Test GetHelp for root
TEST_F(ConfigSchemaExplorerTest, GetHelpForRoot) {
  auto help = explorer().GetHelp("");
  ASSERT_TRUE(help.has_value());
  EXPECT_EQ(help->type, "object");
}

// Test ListPaths for root
TEST_F(ConfigSchemaExplorerTest, ListPathsRoot) {
  auto paths = explorer().ListPaths("");

  EXPECT_FALSE(paths.empty());
  EXPECT_TRUE(paths.find("mysql") != paths.end());
  EXPECT_TRUE(paths.find("tables") != paths.end());
  EXPECT_TRUE(paths.find("build") != paths.end());
  EXPECT_TRUE(paths.find("replication") != paths.end());
  EXPECT_TRUE(paths.find("memory") != paths.end());
  EXPECT_TRUE(paths.find("dump") != paths.end());
  EXPECT_TRUE(paths.find("api") != paths.end());
  EXPECT_TRUE(paths.find("logging") != paths.end());
  EXPECT_TRUE(paths.find("cache") != paths.end());
}

// Test ListPaths for specific section
TEST_F(ConfigSchemaExplorerTest, ListPathsForSection) {
  auto paths = explorer().ListPaths("mysql");

  EXPECT_FALSE(paths.empty());
  EXPECT_TRUE(paths.find("host") != paths.end());
  EXPECT_TRUE(paths.find("port") != paths.end());
  EXPECT_TRUE(paths.find("user") != paths.end());
  EXPECT_TRUE(paths.find("password") != paths.end());
  EXPECT_TRUE(paths.find("database") != paths.end());
}

// Test ListPaths for nested section
TEST_F(ConfigSchemaExplorerTest, ListPathsForNestedSection) {
  auto paths = explorer().ListPaths("memory.normalize");

  EXPECT_FALSE(paths.empty());
  EXPECT_TRUE(paths.find("nfkc") != paths.end());
  EXPECT_TRUE(paths.find("width") != paths.end());
  EXPECT_TRUE(paths.find("lower") != paths.end());
}

// Test ListPaths for non-existent path
TEST_F(ConfigSchemaExplorerTest, ListPathsForNonExistentPath) {
  auto paths = explorer().ListPaths("nonexistent");
  EXPECT_TRUE(paths.empty());
}

// Test FormatHelp
TEST_F(ConfigSchemaExplorerTest, FormatHelp) {
  auto help = explorer().GetHelp("mysql.port");
  ASSERT_TRUE(help.has_value());

  std::string formatted = ConfigSchemaExplorer::FormatHelp(help.value());

  EXPECT_FALSE(formatted.empty());
  EXPECT_NE(formatted.find("mysql.port"), std::string::npos);
  EXPECT_NE(formatted.find("integer"), std::string::npos);
  EXPECT_NE(formatted.find("3306"), std::string::npos);
  EXPECT_NE(formatted.find("Range"), std::string::npos);
}

// Test FormatPathList
TEST_F(ConfigSchemaExplorerTest, FormatPathList) {
  auto paths = explorer().ListPaths("mysql");
  std::string formatted = ConfigSchemaExplorer::FormatPathList(paths, "mysql");

  EXPECT_FALSE(formatted.empty());
  EXPECT_NE(formatted.find("host"), std::string::npos);
  EXPECT_NE(formatted.find("port"), std::string::npos);
}

// Test IsSensitiveField
TEST(ConfigHelpTest, IsSensitiveFieldPassword) {
  EXPECT_TRUE(IsSensitiveField("mysql.password"));
  EXPECT_TRUE(IsSensitiveField("api.api_token"));
  EXPECT_TRUE(IsSensitiveField("ssl.private_key"));
  EXPECT_TRUE(IsSensitiveField("auth.secret"));
}

TEST(ConfigHelpTest, IsSensitiveFieldNonSensitive) {
  EXPECT_FALSE(IsSensitiveField("mysql.host"));
  EXPECT_FALSE(IsSensitiveField("mysql.port"));
  EXPECT_FALSE(IsSensitiveField("mysql.user"));
}

TEST(ConfigHelpTest, IsSensitiveFieldCaseInsensitive) {
  EXPECT_TRUE(IsSensitiveField("mysql.PASSWORD"));
  EXPECT_TRUE(IsSensitiveField("mysql.Password"));
  EXPECT_TRUE(IsSensitiveField("API.TOKEN"));
}

// Test MaskSensitiveValue
TEST(ConfigHelpTest, MaskSensitiveValue) {
  EXPECT_EQ(MaskSensitiveValue("mysql.password", "secret123"), "***");
  EXPECT_EQ(MaskSensitiveValue("mysql.host", "127.0.0.1"), "127.0.0.1");
}

TEST(ConfigHelpTest, MaskSensitiveValueEmpty) {
  EXPECT_EQ(MaskSensitiveValue("mysql.password", ""), "");
}

/**
 * @brief ConfigToVariableMap (SHOW VARIABLES / GET's source) masks ssl_key.
 *
 * mysql.ssl_key is a private-key file path; CONFIG SHOW already masks it via
 * FormatConfigForDisplay's MaskSensitiveFieldsRecursive, and FlattenConfigVariables
 * now applies the same MaskSensitiveValue so the two config-read commands agree.
 * ssl_ca/ssl_cert are CA/certificate paths, not classified sensitive, and stay
 * unmasked.
 */
TEST(ConfigHelpTest, ConfigToVariableMapMasksMysqlSslKey) {
  Config config;
  config.mysql.ssl_ca = "/etc/ssl/certs/ca.pem";
  config.mysql.ssl_cert = "/etc/ssl/certs/client.pem";
  config.mysql.ssl_key = "/etc/ssl/private/client.key";

  const auto variables = ConfigToVariableMap(config);

  ASSERT_NE(variables.find("mysql.ssl_key"), variables.end());
  EXPECT_EQ(variables.at("mysql.ssl_key"), "***");
  ASSERT_NE(variables.find("mysql.ssl_ca"), variables.end());
  EXPECT_EQ(variables.at("mysql.ssl_ca"), "/etc/ssl/certs/ca.pem");
  ASSERT_NE(variables.find("mysql.ssl_cert"), variables.end());
  EXPECT_EQ(variables.at("mysql.ssl_cert"), "/etc/ssl/certs/client.pem");
}

// Test FormatConfigForDisplay
TEST(ConfigHelpTest, FormatConfigForDisplayMasksSensitive) {
  Config config;
  config.mysql.host = "127.0.0.1";
  config.mysql.port = 3306;
  config.mysql.user = "testuser";
  config.mysql.password = "secret123";
  config.mysql.database = "testdb";

  auto result = FormatConfigForDisplay(config, "mysql");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  // Verify password is masked
  EXPECT_NE(output.find("password"), std::string::npos);
  EXPECT_NE(output.find("***"), std::string::npos);
  EXPECT_EQ(output.find("secret123"), std::string::npos);

  // Verify non-sensitive fields are shown
  EXPECT_NE(output.find("testuser"), std::string::npos);
  EXPECT_NE(output.find("127.0.0.1"), std::string::npos);
}

TEST(ConfigHelpTest, FormatConfigForDisplayInvalidPath) {
  Config config;
  auto result = FormatConfigForDisplay(config, "nonexistent.path");
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
}

TEST(ConfigHelpTest, FormatConfigForDisplayEntireConfig) {
  Config config;
  config.mysql.host = "127.0.0.1";
  config.mysql.password = "secret123";

  auto result = FormatConfigForDisplay(config, "");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  // Verify output contains major sections
  EXPECT_NE(output.find("mysql:"), std::string::npos);
  EXPECT_NE(output.find("password"), std::string::npos);
  EXPECT_NE(output.find("***"), std::string::npos);
  EXPECT_EQ(output.find("secret123"), std::string::npos);
}

TEST(ConfigHelpTest, ConfigToJsonIncludesBM25Section) {
  Config config;
  config.bm25.enable = true;
  config.bm25.k1 = 1.7;
  config.bm25.b = 0.6;

  auto result = FormatConfigForDisplay(config, "bm25");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  EXPECT_NE(output.find("enable"), std::string::npos);
  EXPECT_NE(output.find("true"), std::string::npos);
  EXPECT_NE(output.find("k1"), std::string::npos);
  EXPECT_NE(output.find("1.7"), std::string::npos);
  EXPECT_NE(output.find("b"), std::string::npos);
  EXPECT_NE(output.find("0.6"), std::string::npos);
}

TEST(ConfigHelpTest, EverySchemaLeafMapsToConfigShowAndCanonicalVariable) {
  const auto schema = nlohmann::json::parse(kConfigSchemaJson);
  std::vector<std::string> schema_leaves;
  CollectSchemaLeaves(schema, "", schema_leaves);
  const Config config = FullyPopulatedConfig();
  const auto variables = ConfigToVariableMap(config);

  for (const auto& schema_leaf : schema_leaves) {
    const std::string variable_path = VariablePathForSchemaLeaf(schema_leaf);
    EXPECT_NE(variables.find(variable_path), variables.end())
        << "Schema leaf has no Config/SHOW VARIABLES projection: " << schema_leaf << " -> " << variable_path;

    auto displayed = FormatConfigForDisplay(config, ConfigShowPath(variable_path));
    EXPECT_TRUE(displayed) << "Schema leaf has no CONFIG SHOW path: " << schema_leaf << " -> "
                           << ConfigShowPath(variable_path);
  }
}

TEST(ConfigHelpTest, ConfigDisplayPreservesSynonymAndNullFilterContracts) {
  Config config;
  TableConfig table;
  table.name = "articles";
  table.synonyms.enable = true;
  table.synonyms.file = "/etc/mygramdb/synonyms.tsv";
  RequiredFilterConfig null_filter;
  null_filter.name = "deleted_at";
  null_filter.type = "datetime";
  null_filter.op = "IS NULL";
  table.required_filters.push_back(null_filter);
  config.tables.push_back(table);

  auto result = FormatConfigForDisplay(config, "tables");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  EXPECT_NE(result->find("synonyms"), std::string::npos);
  EXPECT_NE(result->find("/etc/mygramdb/synonyms.tsv"), std::string::npos);
  EXPECT_NE(result->find("IS NULL"), std::string::npos);
  EXPECT_NE(result->find("value: \"\""), std::string::npos)
      << "a filter without a value lists the key like every other unset key: " << *result;
}

// Test SplitPath (via public interface behavior)
TEST_F(ConfigSchemaExplorerTest, PathNavigationSimple) {
  auto help = explorer().GetHelp("mysql");
  ASSERT_TRUE(help.has_value());
}

TEST_F(ConfigSchemaExplorerTest, PathNavigationNested) {
  auto help = explorer().GetHelp("memory.normalize.nfkc");
  ASSERT_TRUE(help.has_value());
}

TEST_F(ConfigSchemaExplorerTest, PathNavigationArraySchema) {
  // Test accessing array item schema
  auto help = explorer().GetHelp("tables.name");
  ASSERT_TRUE(help.has_value());
  EXPECT_EQ(help->type, "string");
}

// ============================================================================
// ConfigToJson password masking (tested via FormatConfigForDisplay)
// ============================================================================

/**
 * @brief Test that ConfigToJson masks non-empty MySQL password
 *
 * ConfigToJson masks the password field as "***" when non-empty, preventing
 * credential leakage in configuration display output.
 */
TEST(ConfigHelpTest, ConfigToJsonMasksNonEmptyPassword) {
  Config config;
  config.mysql.host = "db.example.com";
  config.mysql.port = 3306;
  config.mysql.user = "admin";
  config.mysql.password = "super_secret_password_123";
  config.mysql.database = "production";

  auto result = FormatConfigForDisplay(config, "mysql");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  // Password value must NOT appear in output
  EXPECT_EQ(output.find("super_secret_password_123"), std::string::npos)
      << "Raw password should never appear in display output";
  // Masked value must appear
  EXPECT_NE(output.find("***"), std::string::npos) << "Password should be masked as '***'";
  // Other fields should be visible
  EXPECT_NE(output.find("db.example.com"), std::string::npos);
  EXPECT_NE(output.find("admin"), std::string::npos);
}

TEST(ConfigHelpTest, ConfigToJsonMasksAdminToken) {
  Config config;
  config.api.admin_token = "top-secret-admin-token";

  auto result = FormatConfigForDisplay(config, "api");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  EXPECT_NE(output.find("admin_token"), std::string::npos);
  EXPECT_NE(output.find("***"), std::string::npos);
  EXPECT_EQ(output.find("top-secret-admin-token"), std::string::npos);
}

/**
 * @brief Test that empty password stays empty (not masked)
 *
 * When password is empty, it should display as empty string, not "***".
 * This distinguishes "no password configured" from "password is set".
 */
TEST(ConfigHelpTest, ConfigToJsonEmptyPasswordStaysEmpty) {
  Config config;
  config.mysql.host = "127.0.0.1";
  config.mysql.port = 3306;
  config.mysql.user = "test";
  config.mysql.password = "";
  config.mysql.database = "testdb";

  auto result = FormatConfigForDisplay(config, "mysql");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  EXPECT_NE(output.find("password: \"\""), std::string::npos) << output;
  EXPECT_EQ(output.find("***"), std::string::npos) << output;
}

TEST(ConfigHelpTest, EverySecretShowsEmptyWhenUnsetAndMaskedWhenSet) {
  Config unset;
  Config set;
  set.mysql.password = "secret-value";
  set.mysql.ssl_key = "secret-value";
  set.api.admin_token = "secret-value";
  for (const char* path : {"mysql.password", "mysql.ssl_key", "api.admin_token"}) {
    SCOPED_TRACE(path);
    auto shown_unset = FormatConfigForDisplay(unset, path);
    ASSERT_TRUE(shown_unset);
    EXPECT_EQ(*shown_unset, "\"\"\r\n");
    auto shown_set = FormatConfigForDisplay(set, path);
    ASSERT_TRUE(shown_set);
    EXPECT_EQ(*shown_set, "\"***\"\r\n");
  }
  auto whole = FormatConfigForDisplay(set, "");
  ASSERT_TRUE(whole);
  EXPECT_EQ(whole->find("secret-value"), std::string::npos);
}

TEST(ConfigHelpTest, EverySchemaKeyIsShownWhetherOrNotItHasAValue) {
  std::vector<std::string> paths;
  CollectSchemaLeaves(nlohmann::json::parse(kConfigSchemaJson), "", paths);
  for (auto& path : paths) {
    for (size_t pos = path.find("[]"); pos != std::string::npos; pos = path.find("[]")) {
      path.erase(pos, 2);
    }
  }
  ASSERT_GT(paths.size(), 100U);

  // Legacy spellings whose values are shown under the key that carries them.
  const std::map<std::string, std::string> legacy = {
      {"server.host", "api.tcp.bind"}, {"server.port", "api.tcp.port"}, {"index.ngram_size", "tables.ngram_size"}};

  Config bare;
  bare.tables.emplace_back();
  Config filled = bare;
  filled.tables[0].filters.emplace_back();
  filled.tables[0].required_filters.emplace_back();
  Config null_filter = filled;
  null_filter.tables[0].required_filters[0].op = "IS NULL";
  for (const Config* config : {&bare, &filled, &null_filter}) {
    for (const auto& path : paths) {
      const auto replacement = legacy.find(path);
      const bool is_legacy = replacement != legacy.end();
      EXPECT_EQ(FormatConfigForDisplay(*config, path).has_value(), !is_legacy) << path;
      if (is_legacy) {
        EXPECT_TRUE(FormatConfigForDisplay(*config, replacement->second)) << replacement->second;
      }
    }
  }

  auto below_empty_list = FormatConfigForDisplay(bare, "tables.filters.name");
  ASSERT_TRUE(below_empty_list);
  EXPECT_EQ(*below_empty_list, "[]\r\n");
  EXPECT_FALSE(FormatConfigForDisplay(bare, "tables.filters.no_such_key"));
}

TEST(ConfigHelpTest, DisplayedStringsAreEscaped) {
  Config config;
  TableConfig table;
  table.name = "posts";
  table.text_source.concat = {"title", "body"};
  table.text_source.delimiter = "\r\n\"\\\xFF";
  config.tables.push_back(table);

  auto shown = FormatConfigForDisplay(config, "tables.text_source.delimiter");

  ASSERT_TRUE(shown) << shown.error().to_string();
  EXPECT_EQ(*shown, "\"\\r\\n\\\"\\\\\xEF\xBF\xBD\"\r\n");
}

/**
 * @brief Test that full config display masks password correctly
 *
 * Exercises the complete config display path to ensure password
 * masking works when showing the entire configuration.
 */
TEST(ConfigHelpTest, FullConfigDisplayMasksPassword) {
  Config config;
  config.mysql.host = "10.0.0.1";
  config.mysql.port = 3307;
  config.mysql.user = "repl_user";
  config.mysql.password = "replication_secret";
  config.mysql.database = "mydb";

  auto result = FormatConfigForDisplay(config, "");
  ASSERT_TRUE(result.has_value()) << result.error().message();
  const auto& output = *result;

  // Password must never appear in full config output
  EXPECT_EQ(output.find("replication_secret"), std::string::npos) << "Password must not appear in full config display";
  EXPECT_NE(output.find("***"), std::string::npos);

  // Non-sensitive fields should be visible
  EXPECT_NE(output.find("repl_user"), std::string::npos);
  EXPECT_NE(output.find("10.0.0.1"), std::string::npos);
}

}  // namespace mygramdb::config
