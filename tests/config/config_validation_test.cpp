/**
 * @file config_validation_test.cpp
 * @brief Unit tests for configuration validation rules
 */

#include <gtest/gtest.h>

#include <fstream>
#include <nlohmann/json.hpp>
#include <string>
#include <vector>

#include "config/config.h"
#include "config/config_help.h"
#include "config/config_internal.h"
#include "config_schema_embedded.h"

using namespace mygramdb::config;
using json = nlohmann::json;

namespace {

constexpr char kValidTypesMessage[] =
    "Valid types: tinyint, tinyint_unsigned, smallint, smallint_unsigned, mediumint, mediumint_unsigned, int, "
    "int_unsigned, bigint, bigint_unsigned, double, string, varchar, text, datetime, date, timestamp, time, boolean";

}  // namespace

TEST(SupportedFilterTypes, MatchesBothSchemaEnumsInOrder) {
  const auto schema = json::parse(kConfigSchemaJson);
  const auto& table_properties = schema.at("properties").at("tables").at("items").at("properties");
  const auto& supported_types = SupportedFilterTypes();
  const std::vector<std::string> types(supported_types.begin(), supported_types.end());
  for (const char* key : {"required_filters", "filters"}) {
    const auto& type_enum = table_properties.at(key).at("items").at("properties").at("type").at("enum");
    EXPECT_EQ(types, type_enum.get<std::vector<std::string>>()) << key;
  }
}

TEST(SupportedFilterTypes, UnsupportedTypeMessageListsAllTypes) {
  const auto root = json::parse(R"({
    "mysql": {"user": "test_user", "database": "test"},
    "tables": [{
      "name": "articles",
      "text_source": {"column": "content"},
      "filters": [{"name": "status", "type": "unknown"}]
    }]
  })");
  const auto result = internal::ParseConfigFromJson(root, false);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  EXPECT_EQ(result.error().message(),
            std::string("Filter 'status' has unsupported type 'unknown'. ") + kValidTypesMessage);
}

TEST(SupportedFilterTypes, MissingRequiredFilterTypeMessageListsAllTypes) {
  const auto root = json::parse(R"({
    "mysql": {"user": "test_user", "database": "test"},
    "tables": [{
      "name": "articles",
      "text_source": {"column": "content"},
      "required_filters": [{"name": "status", "op": "=", "value": 1}]
    }]
  })");
  const auto result = internal::ParseConfigFromJson(root, false);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigMissingRequired);
  EXPECT_NE(result.error().message().find(std::string("\n  ") + kValidTypesMessage + "\n"), std::string::npos);
}

/**
 * @brief Test kanji_ngram_size negative value is rejected
 */
TEST(ConfigValidationTest, KanjiNgramSizeNegativeRejected) {
  // Create a minimal valid YAML config with negative kanji_ngram_size
  std::string config_path = "test_kanji_ngram_negative.yaml";
  {
    std::ofstream ofs(config_path);
    ofs << "tables:\n"
        << "  - name: test_table\n"
        << "    primary_key: id\n"
        << "    text_source:\n"
        << "      column: content\n"
        << "    kanji_ngram_size: -1\n";
  }

  auto result = LoadConfig(config_path);
  EXPECT_FALSE(result.has_value()) << "Negative kanji_ngram_size should be rejected";
  if (!result.has_value()) {
    EXPECT_NE(result.error().message().find("kanji_ngram_size"), std::string::npos)
        << "Error should mention kanji_ngram_size";
  }

  std::remove(config_path.c_str());
}

/**
 * @brief Test IsSensitiveField: "primary_key" should NOT be sensitive
 */
TEST(ConfigValidationTest, PrimaryKeyNotSensitive) {
  EXPECT_FALSE(IsSensitiveField("tables.primary_key")) << "primary_key should not be marked as sensitive";
  EXPECT_FALSE(IsSensitiveField("primary_key")) << "primary_key should not be marked as sensitive";
}

/**
 * @brief Test IsSensitiveField: "password" IS sensitive
 */
TEST(ConfigValidationTest, PasswordIsSensitive) {
  EXPECT_TRUE(IsSensitiveField("mysql.password")) << "password should be marked as sensitive";
}

/**
 * @brief Test IsSensitiveField: "ssl_key" IS sensitive
 */
TEST(ConfigValidationTest, SslKeyIsSensitive) {
  EXPECT_TRUE(IsSensitiveField("mysql.ssl_key")) << "ssl_key should be marked as sensitive";
}
