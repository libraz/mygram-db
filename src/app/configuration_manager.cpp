/**
 * @file configuration_manager.cpp
 * @brief Configuration manager implementation
 */

#include "app/configuration_manager.h"

#include <spdlog/spdlog.h>

#include <filesystem>
#include <fstream>
#include <iostream>

#ifdef USE_MYSQL
#include "mysql/required_filter_predicate.h"
#endif
#include "query/synonym_dictionary.h"
#include "server/log_field_names.h"
#include "utils/log_manager.h"
#include "utils/log_or_drop.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::app {

namespace {

std::string AbsolutePathString(const std::string& path) {
  if (path.empty()) {
    return path;
  }
  std::filesystem::path fs_path(path);
  if (fs_path.is_absolute()) {
    return fs_path.lexically_normal().string();
  }
  return std::filesystem::absolute(fs_path).lexically_normal().string();
}

mygram::utils::Expected<void, mygram::utils::Error> ValidateReadableFile(const std::string& path,
                                                                         const std::string& setting_name) {
  std::error_code status_error;
  const auto status = std::filesystem::status(path, status_error);
  if (status_error || !std::filesystem::is_regular_file(status)) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, setting_name + " does not reference a readable regular file: " + path));
  }

  std::ifstream input(path, std::ios::binary);
  if (!input.is_open() || input.peek() == std::ifstream::traits_type::eof()) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, setting_name + " references an unreadable or empty file: " + path));
  }

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ValidateSynonymFiles(const config::Config& config) {
  for (const auto& table : config.tables) {
    if (!table.synonyms.enable) {
      continue;
    }

    query::SynonymDictionary dictionary;
    const auto normalizer = [&config](std::string_view text) {
      return mygram::utils::NormalizeText(text, config.memory.normalize.nfkc, config.memory.normalize.width,
                                          config.memory.normalize.lower);
    };
    auto result = dictionary.LoadFromFile(table.synonyms.file, normalizer);
    if (!result) {
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
          result.error().code(), "tables['" + table.name + "'].synonyms.file: " + result.error().message()));
    }
  }

  return {};
}

}  // namespace

mygram::utils::Expected<std::unique_ptr<ConfigurationManager>, mygram::utils::Error> ConfigurationManager::Create(
    const std::string& config_file, const std::string& schema_file) {
  // Load initial configuration
  auto config_result = config::LoadConfig(config_file, schema_file);
  if (!config_result) {
    return mygram::utils::MakeUnexpected(config_result.error());
  }

#ifdef USE_MYSQL
  // Fails before any log file is opened, like every other configuration error.
  if (auto value_errors = mysql::ValidateRequiredFilterValues(*config_result); !value_errors.empty()) {
    return mygram::utils::MakeUnexpected(std::move(value_errors.front()));
  }
#endif

  // Create manager with loaded config
  auto manager = std::unique_ptr<ConfigurationManager>(new ConfigurationManager(std::move(*config_result)));

  return manager;
}

ConfigurationManager::ConfigurationManager(config::Config initial_config) : config_(std::move(initial_config)) {}

mygram::utils::Expected<void, mygram::utils::Error> ConfigurationManager::ValidateTlsFiles() const {
  if (!config_.mysql.ssl_enable) {
    return {};
  }
  const std::pair<const std::string&, const char*> tls_files[] = {
      {config_.mysql.ssl_ca, "mysql.ssl_ca"},
      {config_.mysql.ssl_cert, "mysql.ssl_cert"},
      {config_.mysql.ssl_key, "mysql.ssl_key"},
  };
  for (const auto& [path, setting_name] : tls_files) {
    if (!path.empty()) {
      if (auto result = ValidateReadableFile(path, setting_name); !result) {
        return result;
      }
    }
  }
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ConfigurationManager::PrintConfigTest() const {
  auto result = ValidateTlsFiles();
  if (result) {
    result = ValidateSynonymFiles(config_);
  }
  if (!result) {
    std::cerr << "Configuration reference validation failed: " << result.error().message() << "\n";
    return mygram::utils::MakeUnexpected(result.error());
  }

  std::cout << "Configuration file syntax is OK\n";
  std::cout << "Configuration details:\n";
  std::cout << "  MySQL: " << config_.mysql.user << "@" << config_.mysql.host << ":" << config_.mysql.port << "\n";
  std::cout << "  Tables: " << config_.tables.size() << "\n";
  for (const auto& table : config_.tables) {
    std::cout << "    - " << table.name << " (primary_key: " << table.primary_key
              << ", ngram_size: " << table.ngram_size << ")\n";
  }
  // A configured Unix socket replaces the TCP listener.
  if (config_.api.unix_socket.path.empty()) {
    std::cout << "  API TCP: " << config_.api.tcp.bind << ":" << config_.api.tcp.port << "\n";
  } else {
    std::cout << "  API Unix socket: " << config_.api.unix_socket.path << "\n";
  }
  std::cout << "  Replication: " << (config_.replication.enable ? "enabled" : "disabled") << "\n";
  std::cout << "  Logging level: " << config_.logging.level << "\n";
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ConfigurationManager::OpenConfiguredLogFile() const {
  if (config_.logging.file.empty()) {
    return {};
  }
  try {
    // Ensure log directory exists
    std::filesystem::path log_path(config_.logging.file);
    std::filesystem::path log_dir = log_path.parent_path();
    if (!log_dir.empty() && !std::filesystem::exists(log_dir)) {
      std::filesystem::create_directories(log_dir);
    }
  } catch (const std::exception& ex) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, "Failed to create log directory: " + std::string(ex.what())));
  }

  if (auto opened = mygram::utils::LogManager::Instance().OpenFile(config_.logging.file); !opened) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, "Log file initialization failed: " + opened.error().message()));
  }
  return {};
}

void ConfigurationManager::ApplyLogFormat() const {
  mygram::utils::LogManager::Instance().SetFormat(mygram::utils::StructuredLog::ParseFormat(config_.logging.format));
}

mygram::utils::Expected<void, mygram::utils::Error> ConfigurationManager::ApplyLoggingConfig() const {
  auto& log_manager = mygram::utils::LogManager::Instance();

  // Configure log output (file or stdout) BEFORE setting level
  auto opened = OpenConfiguredLogFile();

  if (auto level = mygram::utils::LogManager::ParseLevel(config_.logging.level); level.has_value()) {
    log_manager.SetLevel(*level);
  } else {
    spdlog::warn("Unknown log level '{}', keeping current level", config_.logging.level);
  }

  // Last: this writes the held lines to the output and in the format set above.
  ApplyLogFormat();
  if (!opened) {
    return opened;
  }

  // Log confirmation message (after logger is configured)
  if (!config_.logging.file.empty()) {
    mygram::utils::StructuredLog()
        .Event("logging_to_file")
        .Field(server::log_fields::kFieldFilepath, config_.logging.file)
        .Info();
  }

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ConfigurationManager::AbsolutizeDaemonPaths() {
  try {
    config_.dump.dir = AbsolutePathString(config_.dump.dir);
    config_.logging.file = AbsolutePathString(config_.logging.file);
    config_.mysql.ssl_ca = AbsolutePathString(config_.mysql.ssl_ca);
    config_.mysql.ssl_cert = AbsolutePathString(config_.mysql.ssl_cert);
    config_.mysql.ssl_key = AbsolutePathString(config_.mysql.ssl_key);
    config_.api.unix_socket.path = AbsolutePathString(config_.api.unix_socket.path);
    for (auto& table : config_.tables) {
      table.synonyms.file = AbsolutePathString(table.synonyms.file);
    }
  } catch (const std::exception& ex) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, "Failed to absolutize daemon paths: " + std::string(ex.what())));
  }

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> ConfigurationManager::ReopenLogFile() const {
  // No-op if logging to stdout
  if (config_.logging.file.empty()) {
    return {};
  }

  // The default logger and its level stay untouched; only the file underneath is replaced.
  if (auto reopened = mygram::utils::LogManager::Instance().OpenFile(config_.logging.file); !reopened) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kIOError, "Log file reopen failed: " + reopened.error().message()));
  }

  // The new file is in use; an exception here would be reported as a failed reopen.
  mygram::utils::LogOrDrop([]() { mygram::utils::StructuredLog().Event("log_file_reopened").Info(); });

  return {};
}

}  // namespace mygramdb::app
