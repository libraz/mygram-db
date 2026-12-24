/**
 * @file config_internal.h
 * @brief Internal declarations shared across config translation units
 */

#pragma once

#include <yaml-cpp/yaml.h>

#include <cstdint>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>

#include "config/config.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::config::internal {

/**
 * @brief Parse and validate one scalar runtime value against its built-in schema leaf.
 */
mygram::utils::Expected<nlohmann::json, mygram::utils::Error> ValidateConfigValue(std::string_view dotted_key,
                                                                                  std::string_view raw_value);

/**
 * @brief Check that the text of an operator --schema is a usable JSON Schema.
 * @return kConfigSchemaError when it is not JSON or does not compile
 */
mygram::utils::Expected<void, mygram::utils::Error> CheckCustomSchema(const std::string& custom_schema);

/**
 * @brief Validate a whole configuration document against the operator --schema.
 * @param document Configuration in the shape the loader validates
 * @param custom_schema Text of the --schema document
 * @param offending_key Dotted path of the first violation; empty when it is the document itself
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateAgainstCustomSchema(const nlohmann::json& document,
                                                                                const std::string& custom_schema,
                                                                                std::string* offending_key = nullptr);

/**
 * @brief Validate constraints that apply to the completed configuration state.
 * @param config Candidate final configuration
 * @param physical_memory_bytes Detected physical memory, if available
 * @param[out] offending_key If non-null, set to the dotted key whose final state failed validation
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateFinalConfigState(
    const Config& config, std::optional<std::uint64_t> physical_memory_bytes, std::string* offending_key = nullptr);

/**
 * @brief Total physical memory of this machine; nullopt when it cannot be determined
 */
std::optional<std::uint64_t> DetectPhysicalMemoryBytes();

/**
 * @brief Convert YAML node to JSON object recursively
 */
nlohmann::json YamlToJson(const YAML::Node& node);

/**
 * @brief Parse configuration from JSON object
 * @param root JSON object containing configuration
 * @return Config on success, or Error on parse failure
 */
mygram::utils::Expected<Config, mygram::utils::Error> ParseConfigFromJson(const nlohmann::json& root,
                                                                          bool apply_environment_overrides = true);

/**
 * @brief Read file contents as string
 */
mygram::utils::Expected<std::string, mygram::utils::Error> ReadFileToString(const std::string& path);

/**
 * @brief Validate path for directory traversal attacks
 * @param path Path to validate
 * @param field_name Name of the field for error messages
 * @return Success or error if path contains traversal sequences
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidatePathNoTraversal(const std::string& path,
                                                                            const std::string& field_name);

/**
 * @brief Whether the text is an IPv4 or IPv6 address without a scope suffix
 */
bool IsNumericIpAddress(const std::string& address);

/**
 * @brief Validate bind address format
 * @param address Bind address to validate
 * @param field_name Name of the field for error messages
 * @return Success or error if address is invalid
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateBindAddress(const std::string& address,
                                                                        const std::string& field_name);

/**
 * @brief Refuse listeners that would expose the API without a token or a client allow list
 * @param config Configuration with its api and network sections parsed
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateNetworkExposure(const Config& config);

/**
 * @brief Check that a configured name can be quoted as an SQL identifier
 * @param identifier Name to check
 * @param context Text that names the field in the error message
 */
mygram::utils::Expected<void, mygram::utils::Error> ValidateSQLIdentifier(const std::string& identifier,
                                                                          const std::string& context);

/**
 * @brief Assign the value of @p key to @p field, leaving @p field unchanged when the key is absent
 * @return Whether the key is present
 */
template <typename T>
bool ReadIfPresent(const nlohmann::json& json_obj, const char* key, T& field) {
  const auto value = json_obj.find(key);
  if (value == json_obj.end()) {
    return false;
  }
  field = value->get<T>();
  return true;
}

/**
 * @brief Read a string whose non-empty environment variable takes precedence over the file
 * @param field Holds the default on entry; unchanged when neither source has a value
 */
void ReadStringWithEnvOverride(const nlohmann::json& json_obj, const char* key, const char* env_var_name,
                               bool apply_environment_overrides, std::string& field);

/**
 * @brief Parse MySQL configuration from JSON
 *
 * Sensitive values (password, user) can be provided via environment variables:
 *   - MYGRAM_MYSQL_PASSWORD: MySQL password (takes precedence over config file)
 *   - MYGRAM_MYSQL_USER: MySQL username (takes precedence over config file)
 *   - MYGRAM_MYSQL_HOST: MySQL host (takes precedence over config file)
 *   - MYGRAM_MYSQL_PORT: MySQL port (takes precedence over config file)
 *   - MYGRAM_MYSQL_DATABASE: MySQL database (takes precedence over config file)
 */
mygram::utils::Expected<MysqlConfig, mygram::utils::Error> ParseMysqlConfig(const nlohmann::json& json_obj,
                                                                            bool apply_environment_overrides);

/**
 * @brief Parse table configuration from JSON
 */
mygram::utils::Expected<TableConfig, mygram::utils::Error> ParseTableConfig(const nlohmann::json& json_obj);

}  // namespace mygramdb::config::internal
