/**
 * @file custom_schema_error_test.cpp
 * @brief A faulty --schema document is reported as a schema error that names the schema file
 */

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "config/config.h"
#include "utils/error.h"

namespace mygramdb::config {
namespace {

using mygram::utils::ErrorCode;

constexpr const char* kValidConfigJson = R"({"mysql":{"user":"test","database":"test"},"replication":{"enable":false},)"
                                         R"("tables":[{"name":"docs","text_source":{"column":"body"}}]})";

class CustomSchemaErrorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
    dir_ = std::filesystem::temp_directory_path() / (std::string("mygramdb_custom_schema_error_") + info->name());
    std::filesystem::remove_all(dir_);
    std::filesystem::create_directories(dir_);
    config_path_ = (dir_ / "config.json").string();
    schema_path_ = (dir_ / "site-rules.json").string();
    std::ofstream(config_path_) << kValidConfigJson;
  }

  void TearDown() override { std::filesystem::remove_all(dir_); }

  void ExpectSchemaFault(const std::string& schema_text) {
    SCOPED_TRACE("schema text: '" + schema_text + "'");
    std::ofstream(schema_path_, std::ios::trunc) << schema_text;
    ExpectLoadError(ErrorCode::kConfigSchemaError);
  }

  void ExpectLoadError(ErrorCode expected) {
    for (const bool validation_only : {false, true}) {
      SCOPED_TRACE(validation_only ? "validation only" : "full load");
      auto result = validation_only ? LoadConfigForValidation(config_path_, schema_path_)
                                    : LoadConfig(config_path_, schema_path_);
      ASSERT_FALSE(result);
      EXPECT_EQ(result.error().code(), expected) << result.error().to_string();
      EXPECT_NE(result.error().message().find("schema file"), std::string::npos) << result.error().message();
      EXPECT_NE(result.error().message().find(schema_path_), std::string::npos) << result.error().message();
      EXPECT_EQ(result.error().message().find("onfiguration file"), std::string::npos)
          << "the configuration file is not at fault: " << result.error().message();
    }
  }

  std::filesystem::path dir_;
  std::string config_path_;
  std::string schema_path_;
};

TEST_F(CustomSchemaErrorTest, MissingFileIsNotFoundAndNamesTheSchemaFile) {
  ExpectLoadError(ErrorCode::kConfigFileNotFound);
}

TEST_F(CustomSchemaErrorTest, EmptyFileIsSchemaError) {
  ExpectSchemaFault("");
}

TEST_F(CustomSchemaErrorTest, MalformedJsonIsSchemaError) {
  ExpectSchemaFault(R"({"properties":)");
}

TEST_F(CustomSchemaErrorTest, DocumentThatIsNotAUsableSchemaIsSchemaError) {
  ExpectSchemaFault("[]");
  ExpectSchemaFault(R"({"$ref":"#/definitions/missing"})");
  ExpectSchemaFault(R"({"properties":{"mysql":{"properties":{"user":{"pattern":"["}}}}})");
}

TEST_F(CustomSchemaErrorTest, FaultySchemaTextIsSchemaErrorWithoutAFile) {
  for (const std::string schema_text : {R"({"properties":)", "[]"}) {
    SCOPED_TRACE(schema_text);
    auto validated = ValidateConfigJson(kValidConfigJson, schema_text);
    ASSERT_FALSE(validated);
    EXPECT_EQ(validated.error().code(), ErrorCode::kConfigSchemaError) << validated.error().to_string();
  }
}

TEST_F(CustomSchemaErrorTest, MalformedConfigurationTextStaysAParseError) {
  auto validated = ValidateConfigJson("{", "");
  ASSERT_FALSE(validated);
  EXPECT_EQ(validated.error().code(), ErrorCode::kConfigParseError);
}

}  // namespace
}  // namespace mygramdb::config
