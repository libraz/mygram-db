/**
 * @file config_mysql.cpp
 * @brief Parsing of the mysql section and of the environment variables that override it
 */

#include <algorithm>
#include <cstdlib>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "config/config.h"
#include "config/config_internal.h"
#include "utils/datetime_converter.h"
#include "utils/numeric_parse.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::config {

namespace {

using json = nlohmann::json;

/**
 * @brief Get value from environment variable
 *
 * Enables reading sensitive configuration from environment variables
 * instead of storing them in configuration files.
 *
 * @param env_var_name Environment variable name
 * @return Value if environment variable is set, std::nullopt otherwise
 */
std::optional<std::string> GetEnvValue(const char* env_var_name) {
  // NOLINTNEXTLINE(concurrency-mt-unsafe): getenv is safe when not modifying env
  const char* value = std::getenv(env_var_name);
  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic) - Required for null-terminator check
  if (value != nullptr && value[0] != '\0') {
    return std::string(value);
  }
  return std::nullopt;
}

/**
 * @brief Describe how to supply a required value, listing only the live sources
 *
 * The same parse serves startup and CONFIG VERIFY, and the latter deliberately
 * ignores environment overrides so it reports on the supplied file alone. The
 * remedy text is therefore derived from the same flag that decides which
 * sources were consulted, so it can never name a source this call ignored.
 *
 * @param key Dotted configuration key that is missing
 * @param env_var_name Environment variable that overrides the key
 * @param apply_environment_overrides Whether this parse consulted the environment
 */
std::string MissingRequiredValueMessage(const char* key, const char* env_var_name, bool apply_environment_overrides) {
  if (apply_environment_overrides) {
    return std::string(key) + " is required in the configuration or " + env_var_name;
  }
  return std::string(key) + " is required in the configuration file; environment overrides such as " + env_var_name +
         " are not applied when validating a file";
}

}  // namespace

namespace internal {

void ReadStringWithEnvOverride(const json& json_obj, const char* key, const char* env_var_name,
                               bool apply_environment_overrides, std::string& field) {
  ReadIfPresent(json_obj, key, field);
  if (!apply_environment_overrides) {
    return;
  }
  if (auto env_value = GetEnvValue(env_var_name); env_value.has_value()) {
    field = std::move(*env_value);
  }
}

mygram::utils::Expected<MysqlConfig, mygram::utils::Error> ParseMysqlConfig(const json& json_obj,
                                                                            bool apply_environment_overrides) {
  MysqlConfig config;

  ReadStringWithEnvOverride(json_obj, "host", "MYGRAM_MYSQL_HOST", apply_environment_overrides, config.host);

  {
    // Port: environment variable takes precedence
    auto env_port = apply_environment_overrides ? GetEnvValue("MYGRAM_MYSQL_PORT") : std::nullopt;
    if (env_port.has_value()) {
      auto parsed_port = mygram::utils::ParseNumeric<int>(env_port.value());
      if (parsed_port.has_value() && *parsed_port >= 1 && *parsed_port <= 65535) {
        config.port = *parsed_port;
      } else {
        mygram::utils::StructuredLog()
            .Event("config_env_override_rejected")
            .Field("variable", "MYGRAM_MYSQL_PORT")
            .Field("value", env_port.value())
            .Field("reason", "expected an integer in range 1-65535")
            .Error();
        return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
            mygram::utils::ErrorCode::kConfigInvalidValue,
            "Invalid MYGRAM_MYSQL_PORT value: expected integer in range 1-65535, got '" + env_port.value() + "'"));
      }
    } else if (json_obj.contains("port")) {
      config.port = json_obj["port"].get<int>();
    }
  }

  ReadStringWithEnvOverride(json_obj, "user", "MYGRAM_MYSQL_USER", apply_environment_overrides, config.user);
  if (config.user.empty()) {
    return MakeUnexpected(
        MakeError(mygram::utils::ErrorCode::kConfigMissingRequired,
                  MissingRequiredValueMessage("mysql.user", "MYGRAM_MYSQL_USER", apply_environment_overrides)));
  }

  ReadStringWithEnvOverride(json_obj, "password", "MYGRAM_MYSQL_PASSWORD", apply_environment_overrides,
                            config.password);

  ReadStringWithEnvOverride(json_obj, "database", "MYGRAM_MYSQL_DATABASE", apply_environment_overrides,
                            config.database);
  if (auto validation = ValidateSQLIdentifier(config.database, "mysql.database"); !validation) {
    return mygram::utils::MakeUnexpected(validation.error());
  }
  if (ReadIfPresent(json_obj, "use_gtid", config.use_gtid)) {
    if (!config.use_gtid) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                      "mysql.use_gtid=false is unsupported: MygramDB replication requires GTID"));
    }
  }
  ReadIfPresent(json_obj, "binlog_format", config.binlog_format);
  if (config.binlog_format != "ROW") {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                    "mysql.binlog_format must be ROW. MygramDB replication requires row-level "
                                    "events; STATEMENT and MIXED are not supported."));
  }
  ReadIfPresent(json_obj, "binlog_row_image", config.binlog_row_image);
  if (config.binlog_row_image != "FULL") {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                    "mysql.binlog_row_image must be FULL. MygramDB replication requires complete row "
                                    "images; MINIMAL and NOBLOB are not supported."));
  }
  ReadIfPresent(json_obj, "connect_timeout_ms", config.connect_timeout_ms);
  ReadIfPresent(json_obj, "read_timeout_ms", config.read_timeout_ms);
  ReadIfPresent(json_obj, "write_timeout_ms", config.write_timeout_ms);
  ReadIfPresent(json_obj, "session_timeout_sec", config.session_timeout_sec);
  ReadIfPresent(json_obj, "ssl_enable", config.ssl_enable);
  if (ReadIfPresent(json_obj, "ssl_ca", config.ssl_ca)) {
    if (auto v = internal::ValidatePathNoTraversal(config.ssl_ca, "mysql.ssl_ca"); !v) {
      return mygram::utils::MakeUnexpected(v.error());
    }
  }
  if (ReadIfPresent(json_obj, "ssl_cert", config.ssl_cert)) {
    if (auto v = internal::ValidatePathNoTraversal(config.ssl_cert, "mysql.ssl_cert"); !v) {
      return mygram::utils::MakeUnexpected(v.error());
    }
  }
  if (ReadIfPresent(json_obj, "ssl_key", config.ssl_key)) {
    if (auto v = internal::ValidatePathNoTraversal(config.ssl_key, "mysql.ssl_key"); !v) {
      return mygram::utils::MakeUnexpected(v.error());
    }
  }
  ReadIfPresent(json_obj, "ssl_verify_server_cert", config.ssl_verify_server_cert);
  if (ReadIfPresent(json_obj, "ignored_ddl_prefixes", config.ignored_ddl_prefixes)) {
    for (const auto& prefix : config.ignored_ddl_prefixes) {
      const auto first = prefix.find_first_not_of(" \t\r\n");
      const auto last = prefix.find_last_not_of(" \t\r\n");
      if (first == std::string::npos || prefix.find(';') != std::string::npos) {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                        "mysql.ignored_ddl_prefixes entries must be non-empty, single statements"));
      }
      std::string verb = prefix.substr(first, last - first + 1);
      const auto space = verb.find_first_of(" \t\r\n");
      if (space != std::string::npos)
        verb.resize(space);
      std::transform(verb.begin(), verb.end(), verb.begin(), [](char character) {
        const auto byte = static_cast<unsigned char>(character);
        const auto upper_byte = mygram::utils::AsciiToUpper(byte);
        return upper_byte == byte ? character : static_cast<char>(upper_byte);
      });
      if (verb != "ALTER" && verb != "ANALYZE" && verb != "CHECK" && verb != "CREATE" && verb != "DROP" &&
          verb != "OPTIMIZE" && verb != "RENAME" && verb != "REPAIR" && verb != "TRUNCATE") {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                        "mysql.ignored_ddl_prefixes permits DDL prefixes only"));
      }
    }
  }
  ReadIfPresent(json_obj, "datetime_timezone", config.datetime_timezone);
  if (config.ssl_enable && config.ssl_verify_server_cert && config.ssl_ca.empty()) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                    "mysql.ssl_ca is required when mysql.ssl_enable and "
                                    "mysql.ssl_verify_server_cert are both true"));
  }

  return config;
}

}  // namespace internal

mygram::utils::Expected<mygram::utils::DateTimeProcessor, mygram::utils::Error> MysqlConfig::CreateDateTimeProcessor()
    const {
  auto timezone_result = mygram::utils::TimezoneOffset::Parse(datetime_timezone);
  if (!timezone_result) {
    return MakeUnexpected(timezone_result.error());
  }
  return mygram::utils::DateTimeProcessor(*timezone_result);
}

}  // namespace mygramdb::config
