/**
 * @file config_test_fixtures.h
 * @brief Shared helpers of the configuration parser tests; every test runs in a directory of its own process
 */

#ifndef MYGRAM_TESTS_CONFIG_CONFIG_TEST_FIXTURES_H_
#define MYGRAM_TESTS_CONFIG_CONFIG_TEST_FIXTURES_H_

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <nlohmann/json.hpp>
#include <string>
#include <system_error>

#include "config/config.h"
#include "config/config_internal.h"
#include "utils/error.h"
#include "utils/expected.h"

inline const std::filesystem::path& ConfigTestDirectory() {
  static const auto dir = std::filesystem::temp_directory_path() / "mygramdb_config_test" / std::to_string(::getpid());
  return dir;
}

inline std::string TempConfigPath(const std::string& filename) {
  std::filesystem::create_directories(ConfigTestDirectory());
  return (ConfigTestDirectory() / filename).string();
}

inline std::string SourcePath(const std::string& relative_path) {
#ifdef MYGRAMDB_SOURCE_DIR
  return (std::filesystem::path(MYGRAMDB_SOURCE_DIR) / relative_path).string();
#else
  return relative_path;
#endif
}

class ConfigTestEnvironment : public ::testing::Environment {
 public:
  void SetUp() override {
    original_directory_ = std::filesystem::current_path();

    std::error_code error;
    std::filesystem::remove_all(ConfigTestDirectory(), error);
    ASSERT_FALSE(error) << error.message();
    std::filesystem::create_directories(ConfigTestDirectory(), error);
    ASSERT_FALSE(error) << error.message();
    std::filesystem::current_path(ConfigTestDirectory(), error);
    ASSERT_FALSE(error) << error.message();
  }

  void TearDown() override {
    std::error_code error;
    std::filesystem::current_path(original_directory_, error);
    EXPECT_FALSE(error) << error.message();
    std::filesystem::remove_all(ConfigTestDirectory(), error);
    EXPECT_FALSE(error) << error.message();
  }

 private:
  std::filesystem::path original_directory_;
};

[[maybe_unused]] inline auto* const kConfigTestEnvironment =
    ::testing::AddGlobalTestEnvironment(new ConfigTestEnvironment());

inline mygram::utils::Expected<mygramdb::config::Config, mygram::utils::Error>
ParseConfigWithReplicationDisabledByDefault(nlohmann::json config_json) {
  if (!config_json.contains("replication")) {
    config_json["replication"] = {{"enable", false}};
  }
  return mygramdb::config::internal::ParseConfigFromJson(config_json);
}

#endif  // MYGRAM_TESTS_CONFIG_CONFIG_TEST_FIXTURES_H_
