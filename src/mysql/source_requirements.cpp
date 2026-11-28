/**
 * @file source_requirements.cpp
 * @brief Source MySQL checks shared by startup and `--check-source`
 */

#include "mysql/source_requirements.h"

#ifdef USE_MYSQL

#include <string>

#include "mysql/connection_validator.h"
#include "mysql/ddl_schema_validator.h"
#include "utils/constants.h"

namespace mygramdb::mysql {

namespace {

/// Whole seconds, rounded up so a sub-second timeout does not become zero (no timeout).
int CeilSeconds(int milliseconds) {
  constexpr int kMillisecondsPerSecond = static_cast<int>(mygram::constants::kMillisecondsPerSecond);
  if (milliseconds <= 0) {
    return 0;
  }
  return (milliseconds + kMillisecondsPerSecond - 1) / kMillisecondsPerSecond;
}

}  // namespace

Connection::Config BuildConnectionConfig(const config::MysqlConfig& mysql_config) {
  Connection::Config connection_config;
  connection_config.host = mysql_config.host;
  connection_config.port = mysql_config.port;
  connection_config.user = mysql_config.user;
  connection_config.password = mysql_config.password;
  connection_config.database = mysql_config.database;
  connection_config.connect_timeout = CeilSeconds(mysql_config.connect_timeout_ms);
  connection_config.read_timeout = CeilSeconds(mysql_config.read_timeout_ms);
  connection_config.write_timeout = CeilSeconds(mysql_config.write_timeout_ms);
  connection_config.session_timeout_sec = mysql_config.session_timeout_sec;
  connection_config.ssl_enable = mysql_config.ssl_enable;
  connection_config.ssl_ca = mysql_config.ssl_ca;
  connection_config.ssl_cert = mysql_config.ssl_cert;
  connection_config.ssl_key = mysql_config.ssl_key;
  connection_config.ssl_verify_server_cert = mysql_config.ssl_verify_server_cert;
  return connection_config;
}

std::vector<mygram::utils::Error> CheckSourceRequirements(Connection& connection, const config::Config& config) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;

  std::vector<ConnectionValidator::RequiredTable> required_tables;
  required_tables.reserve(config.tables.size());
  for (const auto& table_config : config.tables) {
    required_tables.push_back({table_config.database, table_config.name});
  }
  const auto validation = ConnectionValidator::ValidateServer(connection, required_tables);
  if (!validation.valid) {
    const std::string message = "Connection validation failed: " + validation.error_message;
    return {MakeError(validation.error_code.value_or(ErrorCode::kMySQLBinlogError), message)};
  }

  std::vector<mygram::utils::Error> errors;
  for (const auto& table_config : config.tables) {
    auto schema = DDLSchemaValidator::Capture(connection, table_config);
    if (!schema) {
      errors.push_back(
          MakeError(schema.error().code(), "Table '" + config::QualifiedTableName(table_config) +
                                               "' does not meet the table requirements: " + schema.error().message()));
    }
  }
  return errors;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
