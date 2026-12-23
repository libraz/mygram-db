/**
 * @file runtime_custom_schema_test.cpp
 * @brief Runtime SET is judged by the operator schema as an edited configuration file would be
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <utility>

#include "config/config.h"
#include "config/runtime_variable_manager.h"
#include "utils/error.h"

namespace mygramdb::config {
namespace {

using mygram::utils::ErrorCode;

std::unique_ptr<RuntimeVariableManager> LoadManager(const std::string& schema, const std::string& api_section) {
  const auto dir = std::filesystem::temp_directory_path();
  const auto config_path = dir / ("runtime_custom_schema_" + std::to_string(::getpid()) + ".yaml");
  const auto schema_path = dir / ("runtime_custom_schema_" + std::to_string(::getpid()) + ".json");
  std::ofstream(config_path) << "mysql: {user: u, database: d}\n"
                                "replication: {enable: false}\n"
                                "tables: [{name: posts, text_source: {column: body}}]\n"
                             << api_section;
  std::ofstream(schema_path) << schema;
  auto loaded = LoadConfig(config_path.string(), schema_path.string());
  std::filesystem::remove(config_path);
  std::filesystem::remove(schema_path);
  if (!loaded) {
    ADD_FAILURE() << loaded.error().to_string();
    return nullptr;
  }
  auto created = RuntimeVariableManager::Create(*loaded);
  return created ? std::move(*created) : nullptr;
}

struct SchemaCase {
  const char* name;
  const char* schema;
};

class RuntimeCustomSchemaTest : public ::testing::TestWithParam<SchemaCase> {};

}  // namespace

TEST_P(RuntimeCustomSchemaTest, MaximumOf256AppliesToSet) {
  auto manager = LoadManager(GetParam().schema, "api: {max_query_length: 128}\n");
  ASSERT_NE(manager, nullptr);

  auto accepted = manager->SetVariable("api.max_query_length", "200");
  EXPECT_TRUE(accepted) << accepted.error().to_string();
  auto refused = manager->SetVariable("api.max_query_length", "300");
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().code(), ErrorCode::kConfigInvalidValue);
  auto current = manager->GetVariable("api.max_query_length");
  ASSERT_TRUE(current);
  EXPECT_EQ(*current, "200");
}

INSTANTIATE_TEST_SUITE_P(
    Shapes, RuntimeCustomSchemaTest,
    ::testing::Values(
        SchemaCase{
            "LeafReference",
            R"({"definitions":{"short":{"maximum":256}},"properties":{"api":{"properties":{"max_query_length":{"$ref":"#/definitions/short"}}}}})"},
        SchemaCase{
            "SectionReference",
            R"({"definitions":{"api":{"properties":{"max_query_length":{"maximum":256}}}},"properties":{"api":{"$ref":"#/definitions/api"}}})"},
        SchemaCase{"AllOf",
                   R"({"allOf":[{"properties":{"api":{"properties":{"max_query_length":{"maximum":256}}}}}]})"},
        SchemaCase{
            "RequiredSiblings",
            R"({"required":["mysql","tables"],"properties":{"api":{"properties":{"max_query_length":{"maximum":256}}}}})"}),
    [](const auto& info) { return info.param.name; });

TEST(RuntimeCustomSchemaConditionTest, ConditionSeesTheSiblingsCurrentValue) {
  // With rate limiting on, capacity must stay at or below 50.
  auto manager = LoadManager(
      R"({"properties":{"api":{"properties":{"rate_limiting":{
           "if":{"properties":{"enable":{"const":true}},"required":["enable"]},
           "then":{"properties":{"capacity":{"maximum":50}}}}}}}})",
      "api: {rate_limiting: {enable: false, capacity: 100}}\n");
  ASSERT_NE(manager, nullptr);

  EXPECT_TRUE(manager->SetVariable("api.rate_limiting.capacity", "80"));
  EXPECT_FALSE(manager->SetVariable("api.rate_limiting.enable", "true")) << "capacity is still 80";

  auto together = manager->SetVariables({{"api.rate_limiting.enable", "true"}, {"api.rate_limiting.capacity", "40"}});
  ASSERT_TRUE(together) << together.error().error.to_string();

  auto refused = manager->SetVariables({{"api.default_limit", "20"}, {"api.rate_limiting.capacity", "60"}});
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().variable_name, "api.rate_limiting.capacity");
  EXPECT_EQ(refused.error().error.code(), ErrorCode::kConfigInvalidValue);
  auto limit = manager->GetVariable("api.default_limit");
  ASSERT_TRUE(limit);
  EXPECT_EQ(*limit, "100") << "a refused batch changes nothing";
}

}  // namespace mygramdb::config
