/**
 * @file config_format_parity_test.cpp
 * @brief The same scalar means the same thing in a YAML and a JSON configuration
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "config/config.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::config {
namespace {

using LoadResult = mygram::utils::Expected<Config, mygram::utils::Error>;

LoadResult LoadText(const std::string& extension, const std::string& text) {
  const auto path =
      std::filesystem::temp_directory_path() / ("config_parity_" + std::to_string(::getpid()) + extension);
  std::ofstream(path) << text;
  auto loaded = LoadConfig(path.string(), "");
  std::filesystem::remove(path);
  return loaded;
}

LoadResult LoadYaml(const std::string& threshold, const std::string& filter_type, const std::string& filter_value) {
  return LoadText(".yaml",
                  "mysql: {user: u, database: d}\n"
                  "replication: {enable: false}\n"
                  "memory: {roaring_threshold: " +
                      threshold +
                      "}\n"
                      "tables:\n"
                      "  - name: posts\n"
                      "    text_source: {column: body}\n"
                      "    required_filters:\n"
                      "      - {name: flag, type: " +
                      filter_type + ", op: \"=\", value: " + filter_value + "}\n");
}

LoadResult LoadJson(const std::string& threshold, const std::string& filter_type, const std::string& filter_value) {
  return LoadText(".json", R"({"mysql":{"user":"u","database":"d"},"replication":{"enable":false},
      "memory":{"roaring_threshold":)" +
                               threshold + R"(},"tables":[{"name":"posts","text_source":{"column":"body"},
      "required_filters":[{"name":"flag","type":")" +
                               filter_type + R"(","op":"=","value":)" + filter_value + "}]}]}");
}

}  // namespace

TEST(ConfigFormatParityTest, NumberLiteralsAgree) {
  struct Row {
    const char* literal;
    bool accepted;
  };
  for (const Row& row :
       {Row{"0.25", true},   Row{"1", true},    Row{"0", true},     Row{"1e-3", true},   Row{"1E-3", true},
        Row{"2.5e-1", true}, Row{"1e+0", true}, Row{"1e0", true},   Row{"-1e-3", false}, Row{"1e3", false},
        Row{"1e", false},    Row{"1e+", false}, Row{"e1", false},   Row{"1e1.5", false}, Row{"+0.5", false},
        Row{"0x1", false},   Row{"0o1", false}, Row{".inf", false}, Row{"inf", false},   Row{".nan", false},
        Row{"nan", false}}) {
    SCOPED_TRACE(row.literal);
    auto yaml = LoadYaml(row.literal, "int", "1");
    auto json = LoadJson(row.literal, "int", "1");
    EXPECT_EQ(yaml.has_value(), row.accepted);
    EXPECT_EQ(json.has_value(), row.accepted);
    if (yaml && json) {
      EXPECT_DOUBLE_EQ(yaml->memory.roaring_threshold, json->memory.roaring_threshold);
    }
  }
}

TEST(ConfigFormatParityTest, BooleanFilterValuesAgree) {
  for (const char* type : {"boolean", "tinyint"}) {
    for (const bool value : {true, false}) {
      SCOPED_TRACE(std::string(type) + (value ? " true" : " false"));
      auto yaml = LoadYaml("0.5", type, value ? "true" : "false");
      auto json = LoadJson("0.5", type, value ? "true" : "false");
      ASSERT_TRUE(yaml) << yaml.error().to_string();
      ASSERT_TRUE(json) << json.error().to_string();
      EXPECT_EQ(yaml->tables.at(0).required_filters.at(0).value, value ? "1" : "0");
      EXPECT_EQ(json->tables.at(0).required_filters.at(0).value, value ? "1" : "0");
    }
  }
}

TEST(ConfigFormatParityTest, UnquotedBooleanOnTextFilterIsRefused) {
  for (const char* type : {"string", "varchar", "text"}) {
    SCOPED_TRACE(type);
    for (const auto& loaded : {LoadYaml("0.5", type, "true"), LoadJson("0.5", type, "true")}) {
      ASSERT_FALSE(loaded);
      EXPECT_EQ(loaded.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
      EXPECT_NE(loaded.error().message().find("in quotes"), std::string::npos) << loaded.error().message();
    }
    EXPECT_TRUE(LoadYaml("0.5", type, "123"));
    EXPECT_TRUE(LoadJson("0.5", type, "123"));
  }
}

TEST(ConfigFormatParityTest, QuotedBooleanWordStaysText) {
  auto yaml = LoadYaml("0.5", "varchar", "\"true\"");
  auto json = LoadJson("0.5", "varchar", "\"true\"");
  ASSERT_TRUE(yaml) << yaml.error().to_string();
  ASSERT_TRUE(json) << json.error().to_string();
  EXPECT_EQ(yaml->tables.at(0).required_filters.at(0).value, "true");
  EXPECT_EQ(json->tables.at(0).required_filters.at(0).value, "true");
}

}  // namespace mygramdb::config
