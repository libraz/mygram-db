/**
 * @file configuration_manager.h
 * @brief Configuration manager for loading and validating configuration files
 */

#ifndef MYGRAMDB_APP_CONFIGURATION_MANAGER_H_
#define MYGRAMDB_APP_CONFIGURATION_MANAGER_H_

#include <memory>
#include <string>

#include "config/config.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::app {

// Import Expected from utils namespace
using mygram::utils::Error;
using mygram::utils::Expected;

/**
 * @brief Configuration manager
 *
 * Responsibilities:
 * - Load configuration from file (YAML/JSON)
 * - Validate against schema
 * - Apply logging configuration changes
 * - Provide read-only access to configuration
 *
 * Design Pattern: Factory + Facade
 * - Create() validates config before returning instance
 * - Owns the Config object (single source of truth)
 * - Provides read-only access via GetConfig()
 *
 * Note: Runtime configuration changes are handled by RuntimeVariableManager
 */
class ConfigurationManager {
 public:
  /**
   * @brief Create manager and load initial configuration
   * @param config_file Path to configuration file
   * @param schema_file Optional schema file path (empty = use built-in)
   * @return Expected with manager instance or error
   *
   * This factory method:
   * 1. Loads configuration from file
   * 2. Validates against schema
   * 3. Resolves every required filter value against its type (kConfigInvalidValue)
   * 4. Returns manager instance if valid, error otherwise
   */
  static Expected<std::unique_ptr<ConfigurationManager>, mygram::utils::Error> Create(
      const std::string& config_file, const std::string& schema_file = "");

  ~ConfigurationManager() = default;

  // Non-copyable, non-movable (owns configuration state)
  ConfigurationManager(const ConfigurationManager&) = delete;
  ConfigurationManager& operator=(const ConfigurationManager&) = delete;
  ConfigurationManager(ConfigurationManager&&) = delete;
  ConfigurationManager& operator=(ConfigurationManager&&) = delete;

  /**
   * @brief Get current configuration (read-only)
   * @return Const reference to current config
   */
  const config::Config& GetConfig() const { return config_; }

  /**
   * @brief Test mode: validate referenced files and print configuration details
   * @return Success, or the error after its message is printed to stderr
   *
   * This method validates referenced TLS and enabled synonym files, then
   * prints configuration details to stdout:
   * - MySQL connection settings
   * - Table configurations
   * - API endpoints
   * - Replication settings
   * - Logging level
   */
  Expected<void, mygram::utils::Error> PrintConfigTest() const;

  /**
   * @brief Apply logging configuration
   * @return Expected with void or error
   *
   * Side effects:
   * - Sets spdlog log level (debug/info/warn/error)
   * - Configures file or console output
   * - Creates log directory if needed
   * - Applies the level and the format even when the log file cannot be opened
   *
   * This method should be called:
   * - After initial configuration load
   *
   * Note: Runtime logging level changes are handled by RuntimeVariableManager
   */
  Expected<void, mygram::utils::Error> ApplyLoggingConfig() const;

  /**
   * @brief Write every log line from here on, and those held so far, in the configured format.
   *
   * ApplyLoggingConfig() includes this, even when it fails to open the log file.
   */
  void ApplyLogFormat() const;

  /**
   * @brief Convert daemon-sensitive relative paths to absolute paths.
   *
   * Daemonization changes the process working directory to `/`, so dump/log,
   * MySQL TLS, synonym, and Unix socket paths must be resolved before logging
   * is opened and before daemonize runs.
   */
  Expected<void, mygram::utils::Error> AbsolutizeDaemonPaths();

  /**
   * @brief Reopen log file for log rotation
   * @return Expected with void or error
   *
   * Used for log rotation with SIGUSR1:
   * 1. mv app.log app.log.1
   * 2. kill -USR1 $(pidof mygramdb)
   * 3. This method reopens the log file
   *
   * If logging to stdout (no file configured), this is a no-op.
   */
  Expected<void, mygram::utils::Error> ReopenLogFile() const;

  /**
   * @brief Get config file path
   */
  const std::string& GetConfigFilePath() const { return config_file_; }

  /**
   * @brief Get schema file path
   */
  const std::string& GetSchemaFilePath() const { return schema_file_; }

 private:
  /// Send the log to logging.file, creating its directory; does nothing for stdout.
  Expected<void, mygram::utils::Error> OpenConfiguredLogFile() const;

  ConfigurationManager(std::string config_file, std::string schema_file, config::Config initial_config);

  std::string config_file_;
  std::string schema_file_;
  config::Config config_;
};

}  // namespace mygramdb::app

#endif  // MYGRAMDB_APP_CONFIGURATION_MANAGER_H_
