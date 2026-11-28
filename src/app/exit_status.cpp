/**
 * @file exit_status.cpp
 * @brief Process exit status chosen by the startup stage that failed
 */

#include "app/exit_status.h"

#ifdef USE_MYSQL
#include "mysql/connection.h"
#endif

namespace mygramdb::app {

int ExitStatusFor(StartupFailureKind kind) {
  switch (kind) {
    case StartupFailureKind::kConfiguration:
    case StartupFailureKind::kSourceRequirement:
      return kExitConfig;
    case StartupFailureKind::kRuntime:
      return kExitFailure;
  }
  return kExitFailure;
}

#ifdef USE_MYSQL
StartupFailureKind ClassifyConnectFailure(const mygram::utils::Error& error) {
  return error.code() == mygram::utils::ErrorCode::kMySQLAuthFailed ? StartupFailureKind::kSourceRequirement
                                                                    : StartupFailureKind::kRuntime;
}

StartupFailureKind ClassifySourceCheckFailure(const mygram::utils::Error& error) {
  using mygram::utils::ErrorCode;
  if (mysql::IsTransientSourceError(error.code()) || error.code() == ErrorCode::kMySQLQueryFailed) {
    return StartupFailureKind::kRuntime;
  }
  return StartupFailureKind::kSourceRequirement;
}
#endif

}  // namespace mygramdb::app
