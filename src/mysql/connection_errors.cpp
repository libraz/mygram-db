/**
 * @file connection_errors.cpp
 * @brief Classification and wording of native MySQL client errors
 */

#include "mysql/connection.h"

#ifdef USE_MYSQL

#include <string>

namespace mygramdb::mysql {

namespace {

// Stable server error numbers from the MySQL/MariaDB client protocol.
constexpr unsigned int kAccessDeniedDatabase = 1044;
constexpr unsigned int kAccessDeniedUser = 1045;

}  // namespace

mygram::utils::ErrorCode internal::ClassifyConnectErrorCode(unsigned int native_error) {
  switch (native_error) {
    case kAccessDeniedDatabase:
    case kAccessDeniedUser:
      // Credentials or grants, not reachability. Reporting both as a connection
      // failure leaves an operator retrying a host that answered and refused.
      return mygram::utils::ErrorCode::kMySQLAuthFailed;
    default:
      return mygram::utils::ErrorCode::kMySQLConnectionFailed;
  }
}

bool internal::IsConnectionEndingError(unsigned int native_error) {
  switch (native_error) {
    case kMySQLErrServerLost:
    case kMySQLErrGoneAway:
    case kMySQLErrServerLostExtended:
    case kMySQLErrServerShutdown:
    case kMySQLErrAbortingConnection:
    case kMySQLErrNetReadError:
    case kMySQLErrNetReadInterrupted:
    case kMySQLErrNetErrorOnWrite:
    case kMySQLErrNetWriteInterrupted:
    case kMariaDBErrConnectionKilled:
    case kMySQLErrClientInteractionTimeout:
      return true;
    default:
      return false;
  }
}

mygram::utils::ErrorCode internal::ClassifyQueryErrorCode(unsigned int native_error) {
  // Stable server error numbers from the MySQL/MariaDB client protocol.
  constexpr unsigned int kUnknownColumn = 1054;
  constexpr unsigned int kCommandDenied = 1142;
  constexpr unsigned int kNoSuchTable = 1146;
  constexpr unsigned int kLockDeadlock = 1213;          // ER_LOCK_DEADLOCK
  constexpr unsigned int kSpecificAccessDenied = 1227;  // Missing SUPER / REPLICATION CLIENT
  constexpr unsigned int kQueryInterrupted = 1317;      // ER_QUERY_INTERRUPTED (KILL QUERY)
  if (IsConnectionEndingError(native_error)) {
    // Schema validation runs after reconnect. A metadata query can lose its
    // transport (including a read timeout) even though Connect() succeeded;
    // preserving this as a retryable transport error prevents a transient
    // lock wait or proxy reset from permanently stopping replication.
    return mygram::utils::ErrorCode::kMySQLDisconnected;
  }
  switch (native_error) {
    case kNoSuchTable:
      return mygram::utils::ErrorCode::kMySQLTableNotFound;
    case kUnknownColumn:
      return mygram::utils::ErrorCode::kMySQLColumnNotFound;
    case kAccessDeniedDatabase:
    case kAccessDeniedUser:
    case kCommandDenied:
    case kSpecificAccessDenied:
      return mygram::utils::ErrorCode::kPermissionDenied;
    case kLockDeadlock:
    case kQueryInterrupted:
      // The statement was aborted, not answered; running it again can succeed.
      return mygram::utils::ErrorCode::kMySQLTimeout;
    default:
      return mygram::utils::ErrorCode::kMySQLQueryFailed;
  }
}

std::string internal::DescribeQueryError(unsigned int native_errno, const char* native_message) {
  std::string message = native_message != nullptr ? native_message : "";
  if (native_errno == kMySQLErrQueryTimeout || native_errno == kMariaDBErrStatementTimeout) {
    message +=
        "; the source enforces a statement time limit that the session setting could not lift (proxy or account "
        "policy) - exempt this account";
  }
  return message;
}

bool IsTransientSourceError(mygram::utils::ErrorCode code) {
  using mygram::utils::ErrorCode;
  return code == ErrorCode::kMySQLConnectionFailed || code == ErrorCode::kMySQLDisconnected ||
         code == ErrorCode::kMySQLTimeout;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
