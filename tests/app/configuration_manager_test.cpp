/**
 * @file configuration_manager_test.cpp
 * @brief Unit tests for ConfigurationManager logging functionality
 */

#include "app/configuration_manager.h"

#include <gtest/gtest.h>
#include <spdlog/sinks/stdout_sinks.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "app/application.h"
#include "app/exit_status.h"
#include "config/config.h"
#include "config/runtime_variable_manager.h"
#include "utils/structured_log.h"

using namespace mygramdb::app;
using namespace mygramdb::config;

namespace {

/**
 * @brief Test fixture that properly manages spdlog state
 *
 * This fixture ensures each test starts with clean spdlog state:
 * - Drops all existing loggers
 * - Resets to stdout logging
 * - Restores default log level
 */
class ConfigurationManagerTestFixture : public ::testing::Test {
 protected:
  void SetUp() override {
    // Drop all existing loggers
    spdlog::drop_all();

    // Create fresh stdout logger as default
    auto console_sink = std::make_shared<spdlog::sinks::stdout_sink_mt>();
    auto logger = std::make_shared<spdlog::logger>("mygramdb_test", console_sink);
    spdlog::set_default_logger(logger);

    // Reset to info level
    spdlog::set_level(spdlog::level::info);

    // Reset structured log format
    mygram::utils::StructuredLog::SetFormat(mygram::utils::LogFormat::TEXT);
  }

  void TearDown() override {
    // Clean up loggers after each test
    spdlog::drop_all();

    // Restore default console logger
    auto console_sink = std::make_shared<spdlog::sinks::stdout_sink_mt>();
    auto logger = std::make_shared<spdlog::logger>("default", console_sink);
    spdlog::set_default_logger(logger);
    spdlog::set_level(spdlog::level::info);
  }
};

/// Configuration-test failures that decide the process exit status.
class ConfigTestFailureKind : public ConfigurationManagerTestFixture {};

/**
 * @brief Create a temporary YAML config file with custom logging settings
 */
std::string CreateTempConfig(const std::string& log_level, const std::string& log_format, const std::string& log_file) {
  // Use mkstemp for secure temporary file creation
  char temp_buffer[256];
  std::snprintf(temp_buffer, sizeof(temp_buffer), "/tmp/mygramdb_test_XXXXXX");

  int fd = mkstemp(temp_buffer);
  if (fd == -1) {
    throw std::runtime_error("Failed to create temporary file");
  }
  close(fd);  // Close the file descriptor, we'll use ofstream

  std::string temp_path = std::string(temp_buffer) + ".yaml";
  std::filesystem::rename(temp_buffer, temp_path);

  std::ofstream ofs(temp_path);
  ofs << "mysql:\n"
      << "  host: \"127.0.0.1\"\n"
      << "  port: 3306\n"
      << "  user: \"test\"\n"
      << "  password: \"test\"\n"
      << "  database: \"test\"\n"
      << "\n"
      << "tables:\n"
      << "  - name: \"test_table\"\n"
      << "    primary_key: \"id\"\n"
      << "    text_source:\n"
      << "      column: \"content\"\n"
      << "\n"
      << "replication:\n"
      << "  enable: false\n"
      << "  server_id: 12345\n"
      << "\n"
      << "logging:\n"
      << "  level: \"" << log_level << "\"\n"
      << "  format: \"" << log_format << "\"\n";

  if (!log_file.empty()) {
    ofs << "  file: \"" << log_file << "\"\n";
  }

  ofs.close();
  return temp_path;
}

std::string CreateTempTextFile(const std::string& suffix, const std::string& contents) {
  char temp_buffer[256];
  std::snprintf(temp_buffer, sizeof(temp_buffer), "/tmp/mygramdb_reference_test_XXXXXX");

  int fd = mkstemp(temp_buffer);
  if (fd == -1) {
    throw std::runtime_error("Failed to create temporary reference file");
  }
  close(fd);

  std::string path = std::string(temp_buffer) + suffix;
  std::filesystem::rename(temp_buffer, path);
  std::ofstream output(path, std::ios::binary);
  output << contents;
  output.close();
  return path;
}

std::string CreateConfigWithReferences(const std::string& ssl_ca, const std::string& ssl_cert,
                                       const std::string& ssl_key, const std::string& synonym_file) {
  std::ostringstream output;
  output << "mysql:\n"
         << "  host: \"127.0.0.1\"\n"
         << "  port: 3306\n"
         << "  user: \"test\"\n"
         << "  password: \"test\"\n"
         << "  database: \"test\"\n";
  if (!ssl_ca.empty() || !ssl_cert.empty() || !ssl_key.empty()) {
    output << "  ssl_enable: true\n";
    if (!ssl_ca.empty()) {
      output << "  ssl_ca: \"" << ssl_ca << "\"\n";
    }
    if (!ssl_cert.empty()) {
      output << "  ssl_cert: \"" << ssl_cert << "\"\n";
    }
    if (!ssl_key.empty()) {
      output << "  ssl_key: \"" << ssl_key << "\"\n";
    }
  }
  output << "tables:\n"
         << "  - name: \"test_table\"\n"
         << "    primary_key: \"id\"\n"
         << "    text_source:\n"
         << "      column: \"content\"\n";
  if (!synonym_file.empty()) {
    output << "    synonyms:\n"
           << "      enable: true\n"
           << "      file: \"" << synonym_file << "\"\n";
  }
  output << "replication:\n"
         << "  enable: false\n"
         << "  server_id: 12345\n";
  return CreateTempTextFile(".yaml", output.str());
}

/**
 * @brief Helper to read file contents
 */
std::string ReadFile(const std::string& path) {
  std::ifstream ifs(path);
  if (!ifs.is_open()) {
    return "";
  }
  std::string content((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
  return content;
}

}  // namespace

/**
 * @brief Test that ApplyLoggingConfig correctly sets log level for stdout
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigStdoutLevel) {
  // Create config with debug level, stdout output
  std::string config_path = CreateTempConfig("debug", "json", "");

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << "Failed to create ConfigurationManager: " << config_mgr_result.error().to_string();

  auto config_mgr = std::move(*config_mgr_result);

  // Apply logging config
  auto result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(result) << "ApplyLoggingConfig failed: " << result.error().to_string();

  // Verify log level is set to debug
  EXPECT_EQ(spdlog::get_level(), spdlog::level::debug);

  // Cleanup
  std::filesystem::remove(config_path);
}

/**
 * @brief Test that ApplyLoggingConfig correctly sets log level for file output
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigFileLevel) {
  std::string log_file = "/tmp/test_config_mgr_" + std::to_string(getpid()) + ".log";

  // Clean up any existing log file
  if (std::filesystem::exists(log_file)) {
    std::filesystem::remove(log_file);
  }

  // Create config with warn level, file output
  std::string config_path = CreateTempConfig("warn", "json", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << "Failed to create ConfigurationManager: " << config_mgr_result.error().to_string();

  auto config_mgr = std::move(*config_mgr_result);

  // Apply logging config
  auto result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(result) << "ApplyLoggingConfig failed: " << result.error().to_string();

  // Verify log level is set to warn
  EXPECT_EQ(spdlog::get_level(), spdlog::level::warn);

  // Verify log file was created
  EXPECT_TRUE(std::filesystem::exists(log_file));

  // Test that info messages are NOT logged (below warn level)
  spdlog::info("This should NOT be logged");
  spdlog::default_logger()->flush();

  // Test that warn messages ARE logged
  spdlog::warn("This SHOULD be logged");
  spdlog::default_logger()->flush();

  // Read log file contents
  std::string log_contents = ReadFile(log_file);

  // Verify only warn message is present
  EXPECT_EQ(log_contents.find("This should NOT be logged"), std::string::npos)
      << "Info message should not be in log file";
  EXPECT_NE(log_contents.find("This SHOULD be logged"), std::string::npos) << "Warn message should be in log file";

  // Cleanup
  std::filesystem::remove(config_path);
  std::filesystem::remove(log_file);
}

/**
 * @brief Test that ApplyLoggingConfig correctly applies all log levels
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigAllLevels) {
  const std::vector<std::pair<std::string, spdlog::level::level_enum>> levels = {{"debug", spdlog::level::debug},
                                                                                 {"info", spdlog::level::info},
                                                                                 {"warn", spdlog::level::warn},
                                                                                 {"error", spdlog::level::err}};

  for (const auto& [level_str, level_enum] : levels) {
    std::string config_path = CreateTempConfig(level_str, "json", "");

    auto config_mgr_result = ConfigurationManager::Create(config_path, "");
    ASSERT_TRUE(config_mgr_result) << "Failed to create ConfigurationManager for level: " << level_str;

    auto config_mgr = std::move(*config_mgr_result);

    auto result = config_mgr->ApplyLoggingConfig();
    ASSERT_TRUE(result) << "ApplyLoggingConfig failed for level: " << level_str;

    EXPECT_EQ(spdlog::get_level(), level_enum) << "Log level mismatch for: " << level_str;

    std::filesystem::remove(config_path);
  }
}

/**
 * @brief Test that ApplyLoggingConfig creates log directory if it doesn't exist
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigCreatesDirectory) {
  std::string log_dir = "/tmp/test_config_mgr_dir_" + std::to_string(getpid());
  std::string log_file = log_dir + "/test.log";

  // Ensure directory doesn't exist
  if (std::filesystem::exists(log_dir)) {
    std::filesystem::remove_all(log_dir);
  }

  std::string config_path = CreateTempConfig("info", "json", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result);

  auto config_mgr = std::move(*config_mgr_result);

  auto result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(result) << "ApplyLoggingConfig failed: " << result.error().to_string();

  // Verify directory was created
  EXPECT_TRUE(std::filesystem::exists(log_dir)) << "Log directory should be created";
  EXPECT_TRUE(std::filesystem::is_directory(log_dir)) << "Log path should be a directory";

  // Verify log file can be written to
  spdlog::info("Test message");
  spdlog::default_logger()->flush();

  EXPECT_TRUE(std::filesystem::exists(log_file)) << "Log file should exist";
  EXPECT_GT(std::filesystem::file_size(log_file), 0) << "Log file should not be empty";

  // Cleanup
  std::filesystem::remove(config_path);
  std::filesystem::remove_all(log_dir);
}

/**
 * @brief Test that ApplyLoggingConfig correctly sets format (JSON vs TEXT)
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigFormat) {
  // Test JSON format
  {
    std::string config_path = CreateTempConfig("info", "json", "");

    auto config_mgr_result = ConfigurationManager::Create(config_path, "");
    ASSERT_TRUE(config_mgr_result);

    auto config_mgr = std::move(*config_mgr_result);
    auto result = config_mgr->ApplyLoggingConfig();
    ASSERT_TRUE(result);

    EXPECT_EQ(::mygram::utils::StructuredLog::GetFormat(), ::mygram::utils::LogFormat::JSON);

    std::filesystem::remove(config_path);
  }

  // Test TEXT format
  {
    std::string config_path = CreateTempConfig("info", "text", "");

    auto config_mgr_result = ConfigurationManager::Create(config_path, "");
    ASSERT_TRUE(config_mgr_result);

    auto config_mgr = std::move(*config_mgr_result);
    auto result = config_mgr->ApplyLoggingConfig();
    ASSERT_TRUE(result);

    EXPECT_EQ(::mygram::utils::StructuredLog::GetFormat(), ::mygram::utils::LogFormat::TEXT);

    std::filesystem::remove(config_path);
  }
}

/**
 * @brief Test that file logger receives correct log level
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigFileLoggerReceivesLevel) {
  std::string log_file = "/tmp/test_file_logger_level_" + std::to_string(getpid()) + ".log";

  // Clean up any existing log file
  if (std::filesystem::exists(log_file)) {
    std::filesystem::remove(log_file);
  }

  // Create config with DEBUG level and file output
  std::string config_path = CreateTempConfig("debug", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result);

  auto config_mgr = std::move(*config_mgr_result);

  // Apply logging config
  auto result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(result) << "ApplyLoggingConfig failed: " << result.error().to_string();

  // Log messages at different levels
  spdlog::debug("DEBUG message");
  spdlog::info("INFO message");
  spdlog::warn("WARN message");
  spdlog::default_logger()->flush();

  // Read log file
  std::string log_contents = ReadFile(log_file);

  // Verify all messages are present (debug level should allow all)
  EXPECT_NE(log_contents.find("DEBUG message"), std::string::npos)
      << "DEBUG message should be logged with debug level. Log contents:\n"
      << log_contents;
  EXPECT_NE(log_contents.find("INFO message"), std::string::npos) << "INFO message should be logged with debug level";
  EXPECT_NE(log_contents.find("WARN message"), std::string::npos) << "WARN message should be logged with debug level";

  // Cleanup
  std::filesystem::remove(config_path);
  std::filesystem::remove(log_file);
}

/**
 * @brief Test that ApplyLoggingConfig handles invalid log file path gracefully
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigInvalidPath) {
  // Use an invalid path (root directory, typically not writable)
  std::string invalid_path = "/invalid_root_path_123456/test.log";

  std::string config_path = CreateTempConfig("info", "json", invalid_path);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result);

  auto config_mgr = std::move(*config_mgr_result);

  // ApplyLoggingConfig should fail gracefully
  auto result = config_mgr->ApplyLoggingConfig();
  EXPECT_FALSE(result) << "ApplyLoggingConfig should fail with invalid path";
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kIOError);

  // Cleanup
  std::filesystem::remove(config_path);
}

TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigAppendsToExistingLogFile) {
  const std::string log_file = "/tmp/mygramdb_existing_log_" + std::to_string(getpid()) + ".log";
  std::filesystem::remove(log_file);
  {
    std::ofstream existing(log_file);
    existing << "preexisting_startup_diagnostic\n";
  }
  const std::string config_path = CreateTempConfig("info", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);

  auto apply_result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(apply_result) << apply_result.error().to_string();
  spdlog::info("new_startup_message");
  spdlog::default_logger()->flush();

  const std::string contents = ReadFile(log_file);
  EXPECT_NE(contents.find("preexisting_startup_diagnostic"), std::string::npos);
  EXPECT_NE(contents.find("new_startup_message"), std::string::npos);

  std::filesystem::remove(config_path);
  std::filesystem::remove(log_file);
}

TEST_F(ConfigurationManagerTestFixture, ReopenLogFileAppendsWhenPathStillExists) {
  const std::string log_file = "/tmp/mygramdb_reopen_append_" + std::to_string(getpid()) + ".log";
  std::filesystem::remove(log_file);
  const std::string config_path = CreateTempConfig("info", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);
  ASSERT_TRUE(config_mgr->ApplyLoggingConfig().has_value());

  spdlog::info("message_before_same_path_reopen");
  spdlog::default_logger()->flush();
  auto reopen_result = config_mgr->ReopenLogFile();
  ASSERT_TRUE(reopen_result) << reopen_result.error().to_string();
  spdlog::info("message_after_same_path_reopen");
  spdlog::default_logger()->flush();

  const std::string contents = ReadFile(log_file);
  EXPECT_NE(contents.find("message_before_same_path_reopen"), std::string::npos);
  EXPECT_NE(contents.find("message_after_same_path_reopen"), std::string::npos);
  EXPECT_NE(contents.find("log_file_reopened"), std::string::npos);

  std::filesystem::remove(config_path);
  std::filesystem::remove(log_file);
}

/**
 * @brief Test that ReopenLogFile successfully reopens log file for rotation
 */
TEST_F(ConfigurationManagerTestFixture, ReopenLogFileRotation) {
  std::string log_dir = "/tmp/test_log_rotation_" + std::to_string(getpid());
  std::string log_file = log_dir + "/app.log";
  std::string rotated_file = log_dir + "/app.log.1";

  // Ensure clean state
  if (std::filesystem::exists(log_dir)) {
    std::filesystem::remove_all(log_dir);
  }
  std::filesystem::create_directories(log_dir);

  std::string config_path = CreateTempConfig("info", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result);

  auto config_mgr = std::move(*config_mgr_result);

  // Apply logging config first
  auto apply_result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(apply_result) << "ApplyLoggingConfig failed: " << apply_result.error().to_string();

  // Write message before rotation
  spdlog::info("Before rotation message");
  spdlog::default_logger()->flush();

  // Simulate log rotation: rename current log file
  ASSERT_TRUE(std::filesystem::exists(log_file)) << "Log file should exist before rotation";
  std::filesystem::rename(log_file, rotated_file);

  // Call ReopenLogFile
  auto reopen_result = config_mgr->ReopenLogFile();
  ASSERT_TRUE(reopen_result) << "ReopenLogFile failed: " << reopen_result.error().to_string();

  // Write message after rotation
  spdlog::info("After rotation message");
  spdlog::default_logger()->flush();

  // Verify both files exist
  EXPECT_TRUE(std::filesystem::exists(log_file)) << "New log file should be created after reopen";
  EXPECT_TRUE(std::filesystem::exists(rotated_file)) << "Rotated log file should still exist";

  // Verify content of old (rotated) log
  std::string old_content = ReadFile(rotated_file);
  EXPECT_NE(old_content.find("Before rotation message"), std::string::npos)
      << "Old log should contain message before rotation";
  EXPECT_EQ(old_content.find("After rotation message"), std::string::npos)
      << "Old log should NOT contain message after rotation";

  // Verify content of new log
  std::string new_content = ReadFile(log_file);
  EXPECT_NE(new_content.find("After rotation message"), std::string::npos)
      << "New log should contain message after rotation";
  EXPECT_NE(new_content.find("log_file_reopened"), std::string::npos)
      << "New log should contain reopen confirmation message";

  // Cleanup
  std::filesystem::remove(config_path);
  std::filesystem::remove_all(log_dir);
}

/**
 * @brief Test that ReopenLogFile is no-op when logging to stdout
 */
TEST_F(ConfigurationManagerTestFixture, ReopenLogFileStdoutNoOp) {
  // Create config without log file (stdout logging)
  std::string config_path = CreateTempConfig("info", "text", "");

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result);

  auto config_mgr = std::move(*config_mgr_result);

  // Apply logging config
  auto apply_result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(apply_result);

  // ReopenLogFile should succeed (no-op for stdout)
  auto reopen_result = config_mgr->ReopenLogFile();
  EXPECT_TRUE(reopen_result) << "ReopenLogFile should succeed for stdout logging";

  // Cleanup
  std::filesystem::remove(config_path);
}

/**
 * @brief Test that ReopenLogFile preserves log level
 */
TEST_F(ConfigurationManagerTestFixture, ReopenLogFilePreservesLevel) {
  std::string log_dir = "/tmp/test_log_level_" + std::to_string(getpid());
  std::string log_file = log_dir + "/app.log";

  // Ensure clean state
  if (std::filesystem::exists(log_dir)) {
    std::filesystem::remove_all(log_dir);
  }
  std::filesystem::create_directories(log_dir);

  // Create config with debug level
  std::string config_path = CreateTempConfig("debug", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result);

  auto config_mgr = std::move(*config_mgr_result);

  // Apply logging config
  auto apply_result = config_mgr->ApplyLoggingConfig();
  ASSERT_TRUE(apply_result);
  EXPECT_EQ(spdlog::get_level(), spdlog::level::debug);

  // Reopen log file
  auto reopen_result = config_mgr->ReopenLogFile();
  ASSERT_TRUE(reopen_result);

  // Log level should be preserved
  EXPECT_EQ(spdlog::get_level(), spdlog::level::debug) << "Log level should be preserved after reopen";

  // Cleanup
  std::filesystem::remove(config_path);
  std::filesystem::remove_all(log_dir);
}

/**
 * @brief Reopening under concurrent logging keeps the default logger and loses no message
 */
TEST_F(ConfigurationManagerTestFixture, ReopenLogFileUnderConcurrentLoggingKeepsLoggerAndMessages) {
  const std::string log_dir = "/tmp/test_log_concurrent_reopen_" + std::to_string(getpid());
  const std::string log_file = log_dir + "/app.log";
  std::filesystem::remove_all(log_dir);
  std::filesystem::create_directories(log_dir);
  const std::string config_path = CreateTempConfig("info", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);
  ASSERT_TRUE(config_mgr->ApplyLoggingConfig().has_value());
  spdlog::logger* const installed_logger = spdlog::default_logger_raw();

  constexpr int kThreads = 4;
  constexpr int kMessagesPerThread = 500;
  std::atomic<bool> logging_done{false};
  std::vector<std::thread> loggers;
  for (int t = 0; t < kThreads; ++t) {
    loggers.emplace_back([t]() {
      for (int i = 0; i < kMessagesPerThread; ++i) {
        spdlog::info("concurrent_reopen_marker {} {}", t, i);
      }
    });
  }
  std::thread reopener([&]() {
    while (!logging_done.load()) {
      auto reopen_result = config_mgr->ReopenLogFile();
      EXPECT_TRUE(reopen_result) << reopen_result.error().to_string();
      EXPECT_EQ(spdlog::default_logger_raw(), installed_logger) << "reopen must not replace the default logger";
    }
  });
  for (auto& logger_thread : loggers) {
    logger_thread.join();
  }
  logging_done.store(true);
  reopener.join();
  spdlog::default_logger()->flush();

  const std::string contents = ReadFile(log_file);
  size_t markers = 0;
  for (size_t pos = contents.find("concurrent_reopen_marker"); pos != std::string::npos;
       pos = contents.find("concurrent_reopen_marker", pos + 1)) {
    ++markers;
  }
  EXPECT_EQ(markers, static_cast<size_t>(kThreads * kMessagesPerThread));

  std::filesystem::remove(config_path);
  std::filesystem::remove_all(log_dir);
}

/**
 * @brief A concurrent reopen never reverts a level set through SET logging.level
 */
TEST_F(ConfigurationManagerTestFixture, ReopenLogFileDoesNotRevertConcurrentSetLevel) {
  const std::string log_dir = "/tmp/test_log_reopen_set_level_" + std::to_string(getpid());
  const std::string log_file = log_dir + "/app.log";
  std::filesystem::remove_all(log_dir);
  std::filesystem::create_directories(log_dir);
  const std::string config_path = CreateTempConfig("info", "text", log_file);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);
  ASSERT_TRUE(config_mgr->ApplyLoggingConfig().has_value());
  auto variables_result = RuntimeVariableManager::Create(config_mgr->GetConfig());
  ASSERT_TRUE(variables_result) << variables_result.error().to_string();
  auto variables = std::move(*variables_result);

  std::atomic<bool> setting_done{false};
  std::thread reopener([&]() {
    while (!setting_done.load()) {
      (void)config_mgr->ReopenLogFile();
    }
  });
  int mismatches = 0;
  for (int i = 0; i < 500; ++i) {
    const std::string level = (i % 2 == 0) ? "warn" : "debug";
    if (!variables->SetVariable("logging.level", level).has_value()) {
      ADD_FAILURE() << "SET logging.level = " << level << " failed";
      break;
    }
    std::this_thread::yield();
    if (spdlog::get_level() != (i % 2 == 0 ? spdlog::level::warn : spdlog::level::debug)) {
      ++mismatches;
    }
  }
  setting_done.store(true);
  reopener.join();

  EXPECT_EQ(mismatches, 0) << "a reopen reverted the level set through SET logging.level";
  auto shown = variables->GetVariable("logging.level");
  ASSERT_TRUE(shown);
  EXPECT_EQ(*shown, "debug");
  EXPECT_EQ(spdlog::get_level(), spdlog::level::debug);

  std::filesystem::remove(config_path);
  std::filesystem::remove_all(log_dir);
}

/**
 * @brief Test that schema validation rejects unknown log levels at load time.
 *
 * The embedded JSON schema restricts logging.level to {"debug","info","warn","error"}.
 * ApplyLoggingConfig also contains a defensive else-branch that logs a warning for
 * unrecognized levels, but this path cannot be reached through normal config loading.
 */
TEST_F(ConfigurationManagerTestFixture, ApplyLoggingConfigUnknownLevelRejectedBySchema) {
  // Create config with an unknown log level
  std::string config_path = CreateTempConfig("trace_invalid", "text", "");

  // Schema validation should reject the unknown level at load time
  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  EXPECT_FALSE(config_mgr_result) << "Unknown log level should be rejected by schema validation";

  // Cleanup
  std::filesystem::remove(config_path);
}

TEST_F(ConfigTestFailureKind, MissingTlsReferenceIsAConfigurationFailure) {
  const std::string missing_ca = CreateTempTextFile(".pem", "temporary");
  std::filesystem::remove(missing_ca);
  const std::string config_path = CreateConfigWithReferences(missing_ca, "", "", "");

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);

  testing::internal::CaptureStdout();
  testing::internal::CaptureStderr();
  const auto config_test = config_mgr->PrintConfigTest();
  const std::string stderr_output = testing::internal::GetCapturedStderr();
  const std::string stdout_output = testing::internal::GetCapturedStdout();
  ASSERT_FALSE(config_test);
  EXPECT_NE(stderr_output.find("mysql.ssl_ca"), std::string::npos);
  EXPECT_EQ(stdout_output.find("Configuration file syntax is OK"), std::string::npos);

  std::filesystem::remove(config_path);
}

TEST_F(ConfigTestFailureKind, FailedConfigTestExits78) {
  const std::string missing_synonyms = CreateTempTextFile(".tsv", "temporary");
  std::filesystem::remove(missing_synonyms);
  const std::string config_path = CreateConfigWithReferences("", "", "", missing_synonyms);

  std::string program = "mygramdb";
  std::string flag = "-t";
  std::string path = config_path;
  char* argv[] = {program.data(), flag.data(), path.data()};
  auto app = Application::Create(3, argv);
  ASSERT_TRUE(app) << app.error().to_string();

  testing::internal::CaptureStderr();
  testing::internal::CaptureStdout();
  const int status = (*app)->Run();
  testing::internal::GetCapturedStdout();
  testing::internal::GetCapturedStderr();
  EXPECT_EQ(status, kExitConfig);

  std::filesystem::remove(config_path);
}

TEST_F(ConfigTestFailureKind, MissingEnabledSynonymFileIsAConfigurationFailure) {
  const std::string missing_synonyms = CreateTempTextFile(".tsv", "temporary");
  std::filesystem::remove(missing_synonyms);
  const std::string config_path = CreateConfigWithReferences("", "", "", missing_synonyms);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);

  testing::internal::CaptureStderr();
  const auto config_test = config_mgr->PrintConfigTest();
  const std::string stderr_output = testing::internal::GetCapturedStderr();
  ASSERT_FALSE(config_test);
  EXPECT_NE(stderr_output.find("test_table"), std::string::npos);
  EXPECT_NE(stderr_output.find("Cannot open synonym file"), std::string::npos);

  std::filesystem::remove(config_path);
}

/// The container entrypoint parses these lines, so their wording is fixed.
TEST_F(ConfigurationManagerTestFixture, PrintConfigTestNamesTheListeningApiEndpoint) {
  struct Row {
    const char* api_section;
    const char* endpoint_line;
  };
  for (const Row& row : {Row{"{tcp: {bind: 127.0.0.1, port: 12016}}", "  API TCP: 127.0.0.1:12016\n"},
                         Row{"{tcp: {bind: 127.0.0.1, port: 12016}, unix_socket: {path: /run/mygramdb/api.sock}}",
                             "  API Unix socket: /run/mygramdb/api.sock\n"}}) {
    SCOPED_TRACE(row.api_section);
    const auto path = std::filesystem::temp_directory_path() / ("endpoint_" + std::to_string(::getpid()) + ".yaml");
    std::ofstream(path) << "mysql: {user: u, database: d}\n"
                           "replication: {enable: false}\n"
                           "tables: [{name: posts, text_source: {column: body}}]\n"
                           "api: "
                        << row.api_section << "\n";
    auto manager = ConfigurationManager::Create(path.string(), "");
    std::filesystem::remove(path);
    ASSERT_TRUE(manager) << manager.error().to_string();

    testing::internal::CaptureStdout();
    const auto printed = (*manager)->PrintConfigTest();
    const std::string output = testing::internal::GetCapturedStdout();

    ASSERT_TRUE(printed);
    EXPECT_NE(output.find(row.endpoint_line), std::string::npos) << output;
    size_t endpoint_lines = 0;
    for (size_t pos = output.find("  API "); pos != std::string::npos; pos = output.find("  API ", pos + 1)) {
      ++endpoint_lines;
    }
    EXPECT_EQ(endpoint_lines, 1U) << output;
  }
}

TEST_F(ConfigurationManagerTestFixture, PrintConfigTestAcceptsReadableTlsAndSynonymReferences) {
  const std::string ca_path = CreateTempTextFile("-ca.pem", "test CA\n");
  const std::string cert_path = CreateTempTextFile("-cert.pem", "test certificate\n");
  const std::string key_path = CreateTempTextFile("-key.pem", "test private key\n");
  const std::string synonym_path = CreateTempTextFile(".tsv", "car\tautomobile\n");
  const std::string config_path = CreateConfigWithReferences(ca_path, cert_path, key_path, synonym_path);

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_TRUE(config_mgr_result) << config_mgr_result.error().to_string();
  auto config_mgr = std::move(*config_mgr_result);

  testing::internal::CaptureStdout();
  EXPECT_TRUE(config_mgr->PrintConfigTest());
  const std::string stdout_output = testing::internal::GetCapturedStdout();
  EXPECT_NE(stdout_output.find("Configuration file syntax is OK"), std::string::npos);

  std::filesystem::remove(config_path);
  std::filesystem::remove(ca_path);
  std::filesystem::remove(cert_path);
  std::filesystem::remove(key_path);
  std::filesystem::remove(synonym_path);
}

#ifdef USE_MYSQL
TEST_F(ConfigTestFailureKind, RequiredFilterValueTheTypeCannotHoldIsRejectedWhenLoaded) {
  const std::string config_path = CreateTempTextFile(".yaml",
                                                     "mysql:\n"
                                                     "  user: \"test\"\n"
                                                     "  database: \"test\"\n"
                                                     "tables:\n"
                                                     "  - name: \"test_table\"\n"
                                                     "    primary_key: \"id\"\n"
                                                     "    text_source:\n"
                                                     "      column: \"content\"\n"
                                                     "    required_filters:\n"
                                                     "      - name: \"status\"\n"
                                                     "        type: \"int\"\n"
                                                     "        op: \"=\"\n"
                                                     "        value: \"abc\"\n"
                                                     "replication:\n"
                                                     "  enable: false\n"
                                                     "  server_id: 12345\n");

  auto config_mgr_result = ConfigurationManager::Create(config_path, "");
  ASSERT_FALSE(config_mgr_result);
  EXPECT_EQ(config_mgr_result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  EXPECT_NE(config_mgr_result.error().message().find("status"), std::string::npos)
      << config_mgr_result.error().message();

  std::filesystem::remove(config_path);
}
#endif
