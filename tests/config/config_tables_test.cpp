/**
 * @file config_tables_test.cpp
 * @brief Unit tests for the tables section: n-gram sizes, text sources, synonyms and filters
 */

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>
#include <string>
#include <vector>

#include "config/config.h"
#include "config_test_fixtures.h"
#include "utils/error.h"

using namespace mygramdb::config;
using json = nlohmann::json;

TEST(ConfigTest, SynonymsEnabledRequiresNonEmptyFile) {
  json no_file = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables",
       json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}, {"synonyms", {{"enable", true}}}}})}};
  auto missing = ParseConfigWithReplicationDisabledByDefault(no_file);
  ASSERT_FALSE(missing);
  EXPECT_NE(missing.error().message().find("synonyms.file"), std::string::npos);

  no_file["tables"][0]["synonyms"]["file"] = "";
  auto empty = ParseConfigWithReplicationDisabledByDefault(no_file);
  ASSERT_FALSE(empty);
  EXPECT_NE(empty.error().message().find("synonyms.file"), std::string::npos);
}

TEST(ConfigTest, GlobalNgramSizeAlsoAppliesToImplicitKanjiNgramSize) {
  json config_json = {{"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
                      {"index", {{"ngram_size", 3}}},
                      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 3);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 3);
}

TEST(ConfigTest, ImplicitGlobalNgramSizeMatchesSchemaDefault) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})},
  };

  const auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1U);
  EXPECT_EQ(config_result->tables[0].ngram_size, 2);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 2);
}

TEST(ConfigTest, ExplicitKanjiNgramSizeOverridesGlobalNgramSize) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"index", {{"ngram_size", 3}}},
      {"tables", json::array({{{"name", "test"}, {"kanji_ngram_size", 1}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 3);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 1);
}

TEST(ConfigTest, ExplicitZeroKanjiNgramSizeInheritsLegacyGlobalNgramSize) {
  json config_json = {
      {"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
      {"index", {{"ngram_size", 3}}},
      {"tables", json::array({{{"name", "test"}, {"kanji_ngram_size", 0}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 3);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 3);
}

TEST(ConfigTest, OmittedGlobalNgramSizeDefaultsToBigram) {
  json config_json = {{"mysql", {{"user", "test_user"}, {"database", "test_db"}}},
                      {"tables", json::array({{{"name", "test"}, {"text_source", {{"column", "text"}}}}})}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 1);
  EXPECT_EQ(config_result->tables[0].ngram_size, 2);
  EXPECT_EQ(config_result->tables[0].kanji_ngram_size, 2);
}

TEST(ConfigTest, TableDatabaseDefaultsToMysqlDatabaseAndCanOverride) {
  json config_json = {
      {"mysql", {{"user", "root"}, {"database", "app_db"}}},
      {"tables", json::array({
                     {{"name", "articles"}, {"text_source", {{"column", "body"}}}},
                     {{"name", "archive"}, {"database", "archive_db"}, {"text_source", {{"column", "body"}}}},
                 })}};

  auto config_result = ParseConfigWithReplicationDisabledByDefault(config_json);
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  ASSERT_EQ(config_result->tables.size(), 2);
  EXPECT_EQ(config_result->tables[0].database, "app_db");
  EXPECT_EQ(config_result->tables[1].database, "archive_db");
}

TEST(ConfigTest, DuplicateQualifiedTableIdentityIsRejected) {
  std::ofstream file("duplicate_qualified_tables.yaml");
  file << "mysql:\n"
       << "  host: 127.0.0.1\n"
       << "  user: test\n"
       << "  database: app_db\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: articles\n"
       << "    database: archive_db\n"
       << "    text_source:\n"
       << "      column: body\n"
       << "  - name: articles\n"
       << "    database: archive_db\n"
       << "    text_source:\n"
       << "      column: body\n";
  file.close();

  auto result = LoadConfig("duplicate_qualified_tables.yaml");
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigValidationError);
  EXPECT_NE(result.error().message().find("duplicate table identity 'archive_db.articles'"), std::string::npos);
}

TEST(ConfigTest, SameTableNameInDifferentDatabasesIsAccepted) {
  std::ofstream file("same_table_name_different_databases.yaml");
  file << "mysql:\n"
       << "  host: 127.0.0.1\n"
       << "  user: test\n"
       << "  database: app_db\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: articles\n"
       << "    database: archive_db\n"
       << "    text_source:\n"
       << "      column: body\n"
       << "  - name: articles\n"
       << "    database: live_db\n"
       << "    text_source:\n"
       << "      column: body\n";
  file.close();

  auto result = LoadConfig("same_table_name_different_databases.yaml");
  ASSERT_TRUE(result) << result.error().message();
  ASSERT_EQ(result->tables.size(), 2);
  EXPECT_EQ(QualifiedTableName(result->tables[0]), "archive_db.articles");
  EXPECT_EQ(QualifiedTableName(result->tables[1]), "live_db.articles");
}

/**
 * @brief Test table with concatenated text source
 */
TEST(ConfigTest, ConcatenatedTextSource) {
  std::ofstream f("concat.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      concat: [\"title\", \"body\"]\n";
  f << "      delimiter: \" | \"\n";
  f.close();

  auto config_result = LoadConfig("concat.yaml");
  ASSERT_TRUE(config_result) << "Failed to load config: " << config_result.error().to_string();
  Config config = *config_result;

  ASSERT_EQ(config.tables.size(), 1);
  const auto& table = config.tables[0];
  EXPECT_TRUE(table.text_source.column.empty());
  ASSERT_EQ(table.text_source.concat.size(), 2);
  EXPECT_EQ(table.text_source.concat[0], "title");
  EXPECT_EQ(table.text_source.concat[1], "body");
  EXPECT_EQ(table.text_source.delimiter, " | ");
}

TEST(ConfigTest, MediumintFilterTypesPassSchemaAndParser) {
  const std::string path = TempConfigPath("mediumint_filters.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: test\n"
       << "  database: test\n"
       << "replication:\n"
       << "  enable: false\n"
       << "tables:\n"
       << "  - name: docs\n"
       << "    text_source:\n"
       << "      column: body\n"
       << "    required_filters:\n"
       << "      - {name: status, type: mediumint, op: '=', value: 1}\n"
       << "    filters:\n"
       << "      - {name: score, type: mediumint_unsigned}\n";
  file.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().to_string();
  EXPECT_EQ(result->tables[0].required_filters[0].type, "mediumint");
  EXPECT_EQ(result->tables[0].filters[0].type, "mediumint_unsigned");
  std::filesystem::remove(path);
}

TEST(ConfigTest, TableWithoutTextSourceIsRejected) {
  const std::string path = TempConfigPath("missing_text_source.yaml");
  std::ofstream file(path);
  file << "mysql:\n"
       << "  user: test\n"
       << "  database: test\n"
       << "tables:\n"
       << "  - name: docs\n";
  file.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  std::filesystem::remove(path);
}

/**
 * @brief Test ToFilterConfig converts a single RequiredFilterConfig correctly
 */
TEST(ConfigTest, ToFilterConfigConvertsSingleConfig) {
  RequiredFilterConfig req;
  req.name = "status";
  req.type = "int";
  req.op = "=";
  req.value = "1";
  req.bitmap_index = true;

  FilterConfig result = ToFilterConfig(req);

  EXPECT_EQ(result.name, "status");
  EXPECT_EQ(result.type, "int");
  EXPECT_TRUE(result.bitmap_index);
  EXPECT_FALSE(result.dict_compress);
  // bucket and other FilterConfig-only fields should be default (empty)
  EXPECT_TRUE(result.bucket.empty());
}

/**
 * @brief Required filters come first and in order, followed by the optional ones
 */
TEST(ConfigTest, UnifiedFilterConfigsKeepEveryColumnInOrder) {
  TableConfig table;

  RequiredFilterConfig req1;
  req1.name = "status";
  req1.type = "int";
  req1.op = "=";
  req1.value = "1";
  req1.bitmap_index = true;
  table.required_filters.push_back(req1);

  RequiredFilterConfig req2;
  req2.name = "category";
  req2.type = "string";
  req2.op = "!=";
  req2.value = "deleted";
  req2.bitmap_index = false;
  table.required_filters.push_back(req2);

  FilterConfig optional;
  optional.name = "price";
  optional.type = "double";
  table.filters.push_back(optional);

  const std::vector<FilterConfig> result = BuildUnifiedFilterConfigs(table);

  ASSERT_EQ(result.size(), 3);

  EXPECT_EQ(result[0].name, "status");
  EXPECT_EQ(result[0].type, "int");
  EXPECT_TRUE(result[0].bitmap_index);
  EXPECT_FALSE(result[0].dict_compress);

  EXPECT_EQ(result[1].name, "category");
  EXPECT_EQ(result[1].type, "string");
  EXPECT_FALSE(result[1].bitmap_index);
  EXPECT_FALSE(result[1].dict_compress);

  EXPECT_EQ(result[2].name, "price");
  EXPECT_EQ(result[2].type, "double");
}

/**
 * @brief A table without filters has no filter columns
 */
TEST(ConfigTest, UnifiedFilterConfigsOfTableWithoutFiltersAreEmpty) {
  EXPECT_TRUE(BuildUnifiedFilterConfigs(TableConfig{}).empty());
}

TEST(ConfigTest, RejectsEnumAndSetFilterTypes) {
  {
    std::ofstream f("enum_filter_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    filters:\n";
    f << "      - name: status\n";
    f << "        type: enum\n";
  }

  auto enum_result = LoadConfig("enum_filter_test.yaml");
  ASSERT_FALSE(enum_result);
  EXPECT_FALSE(enum_result.error().message().empty());
  std::remove("enum_filter_test.yaml");

  {
    std::ofstream f("set_required_filter_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: flags\n";
    f << "        type: set\n";
    f << "        op: \"=\"\n";
    f << "        value: active\n";
  }

  auto set_result = LoadConfig("set_required_filter_test.yaml");
  ASSERT_FALSE(set_result);
  EXPECT_FALSE(set_result.error().message().empty());
  std::remove("set_required_filter_test.yaml");
}

TEST(ConfigTest, RejectsConflictingTypesForSameRequiredAndOptionalFilterColumn) {
  {
    std::ofstream f("conflicting_filter_types_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        op: \"=\"\n";
    f << "        value: true\n";
    f << "    filters:\n";
    f << "      - name: enabled\n";
    f << "        type: string\n";
  }

  auto result = LoadConfig("conflicting_filter_types_test.yaml");
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("conflicting types"), std::string::npos);
  std::remove("conflicting_filter_types_test.yaml");
}

TEST(ConfigTest, UnifiesSameTypeRequiredAndOptionalFilterColumn) {
  {
    std::ofstream f("unified_filter_column_test.yaml");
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
    f << "    required_filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        op: \"=\"\n";
    f << "        value: true\n";
    f << "    filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        bitmap_index: true\n";
  }

  auto result = LoadConfig("unified_filter_column_test.yaml");
  ASSERT_TRUE(result) << result.error().message();
  ASSERT_EQ(result->tables.size(), 1);
  auto unified = BuildUnifiedFilterConfigs(result->tables.front());
  ASSERT_EQ(unified.size(), 1);
  EXPECT_EQ(unified.front().name, "enabled");
  EXPECT_EQ(unified.front().type, "boolean");
  EXPECT_TRUE(unified.front().bitmap_index);
  std::remove("unified_filter_column_test.yaml");
}

TEST(ConfigTest, RejectsOrderingOperatorForBooleanRequiredFilter) {
  {
    std::ofstream f("boolean_required_operator_test.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f << "    required_filters:\n";
    f << "      - name: enabled\n";
    f << "        type: boolean\n";
    f << "        op: \">\"\n";
    f << "        value: false\n";
  }

  auto result = LoadConfig("boolean_required_operator_test.yaml");
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("supports only"), std::string::npos);
  std::remove("boolean_required_operator_test.yaml");
}

/**
 * @brief Test ngram_size range validation (must be 1-10)
 */
TEST(ConfigTest, NgramSizeRangeValidation) {
  // ngram_size = 0 should be rejected
  {
    std::ofstream f("ngram_zero.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    ngram_size: 0\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("ngram_zero.yaml");
    EXPECT_FALSE(result) << "ngram_size=0 should be rejected";
    std::remove("ngram_zero.yaml");
  }

  // ngram_size = 11 should be rejected
  {
    std::ofstream f("ngram_too_large.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    ngram_size: 11\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("ngram_too_large.yaml");
    EXPECT_FALSE(result) << "ngram_size=11 should be rejected";
    std::remove("ngram_too_large.yaml");
  }

  // ngram_size = 5 should be accepted
  {
    std::ofstream f("ngram_valid.yaml");
    f << "mysql:\n";
    f << "  host: localhost\n";
    f << "  user: root\n";
    f << "  password: pass\n";
    f << "  database: testdb\n";
    f << "replication:\n";
    f << "  enable: false\n";
    f << "tables:\n";
    f << "  - name: test\n";
    f << "    ngram_size: 5\n";
    f << "    text_source:\n";
    f << "      column: text\n";
    f.close();

    auto result = LoadConfig("ngram_valid.yaml");
    EXPECT_TRUE(result) << "ngram_size=5 should be accepted";
    if (result) {
      EXPECT_EQ(result->tables[0].ngram_size, 5);
    }
    std::remove("ngram_valid.yaml");
  }
}
