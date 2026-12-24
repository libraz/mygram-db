/**
 * @file binlog_stream.cpp
 * @brief Shared binlog stream helpers.
 */

#include "mysql/binlog_stream.h"

#ifdef USE_MYSQL

#include "mysql/binlog_reader_internal.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::mysql {

bool IsPurgedPositionError(unsigned int err_no, std::string_view server_message) {
  if (err_no != kMySQLErrBinlogPurged) {
    return false;
  }
  // 1236 is the source's catch-all for fatal dump errors, so the text decides.
  const std::string message = mygram::utils::ToLower(std::string(server_message));
  return message.find("purged binary logs containing gtids") != std::string::npos ||
         message.find("purged required binary logs") != std::string::npos ||
         message.find("binlog files have been purged") != std::string::npos;
}

BinlogFetchResult::Status ClassifyFetchError(unsigned int err_no, std::string_view server_message) {
  if (IsPurgedPositionError(err_no, server_message)) {
    return BinlogFetchResult::Status::kBinlogPurged;
  }
  if (err_no == kMySQLErrServerLost) {
    return BinlogFetchResult::Status::kConnectionLost;
  }
  if (IsTransientSourceError(internal::ClassifyQueryErrorCode(err_no))) {
    return BinlogFetchResult::Status::kServerGoneAway;
  }
  return BinlogFetchResult::Status::kError;
}

StreamOpenError DescribeOpenFailure(const Connection& conn, mygram::utils::ErrorCode code,
                                    std::string_view server_label) {
  const std::string label(server_label);
  const std::string server_message = conn.LastErrorMessage();
  if (IsPurgedPositionError(conn.LastErrno(), server_message)) {
    return {mygram::utils::MakeError(code, "Binlog position no longer available on " + label +
                                               "server. GTID position has been purged. Manual intervention required: "
                                               "run SYNC command to establish new position."),
            true};
  }
  return {mygram::utils::MakeError(code, "Opening the " + label + "binlog stream failed: " + server_message)};
}

void RequestHeartbeat(Connection& conn, std::string_view failure_action) {
  const std::string query = "SET @master_heartbeat_period = " + std::to_string(kBinlogHeartbeatPeriodNs);
  if (mysql_query(conn.GetHandle(), query.c_str()) != 0) {
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", failure_action)
        .Field("error", conn.LastErrorMessage())
        .Debug();
  }
}

BinlogFetchResult FetchBinlogEvent(Connection& conn, MYSQL_RPL& rpl, std::string_view log_action,
                                   std::string_view error_prefix) {
  BinlogFetchResult result;

  mygram::utils::StructuredLog().Event("binlog_debug").Field("action", log_action).Debug();
  int rc = mysql_binlog_fetch(conn.GetHandle(), &rpl);

  if (rc != 0) {
    const unsigned int err_no = conn.LastErrno();
    const std::string err_str = conn.LastErrorMessage();
    result.error_code = err_no;
    result.error_message = std::string(error_prefix) + ": " + err_str + " (errno: " + std::to_string(err_no) + ")";

    result.status = ClassifyFetchError(err_no, err_str);
    return result;
  }

  if (rpl.size == 0 || rpl.buffer == nullptr) {
    result.status = BinlogFetchResult::Status::kNoData;
    return result;
  }

  result.status = BinlogFetchResult::Status::kOK;
  result.event_data = rpl.buffer + kBinlogOkByteSize;
  result.event_length = rpl.size - kBinlogOkByteSize;
  return result;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
