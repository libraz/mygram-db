/**
 * @file source_requirements.h
 * @brief Source MySQL checks shared by startup and `--check-source`
 */

#pragma once

#ifdef USE_MYSQL

#include <vector>

#include "config/config.h"
#include "mysql/connection.h"
#include "utils/error.h"

namespace mygramdb::mysql {

/// Connection settings for the configured source, shared by startup, SYNC and `--check-source`.
Connection::Config BuildConnectionConfig(const config::MysqlConfig& mysql_config);

/**
 * @brief Check the source against what replication requires.
 *
 * A failed server check is reported alone; otherwise every configured table is
 * captured and each refused table contributes one error. Startup fails on the
 * first error, so its message is the first line `--check-source` prints.
 *
 * @return Every refusal, in configured table order; empty when the source qualifies.
 */
std::vector<mygram::utils::Error> CheckSourceRequirements(Connection& connection, const config::Config& config);

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
