/**
 * @file connection_gtid.cpp
 * @brief GTID text, coverage and server position queries
 */

#include "mysql/connection.h"

#ifdef USE_MYSQL

#include <algorithm>
#include <cctype>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "mybinlog/mariadb_gtid.h"
#include "utils/numeric_parse.h"
#include "utils/sql_utils.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

// NOLINTBEGIN(cppcoreguidelines-pro-bounds-pointer-arithmetic) - MYSQL_ROW access

namespace mygramdb::mysql {

mygram::utils::Expected<internal::BinlogSnapshotPosition, mygram::utils::Error> internal::ParseBinlogSnapshotStatus(
    const std::vector<std::pair<std::string, std::string>>& status_rows) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  BinlogSnapshotPosition position;
  std::optional<uint64_t> offset;
  for (const auto& [name, value] : status_rows) {
    if (mygram::utils::EqualsAsciiCaseInsensitive(name, "Binlog_snapshot_file")) {
      position.file = value;
    } else if (mygram::utils::EqualsAsciiCaseInsensitive(name, "Binlog_snapshot_position")) {
      offset = mygram::utils::ParseNumeric<uint64_t>(value);
    }
  }
  if (position.file.empty() || !offset.has_value()) {
    return MakeUnexpected(
        MakeError(ErrorCode::kMySQLBinlogError,
                  "Binlog_snapshot_file/Binlog_snapshot_position are unavailable; cannot determine "
                  "the replication position of the consistent snapshot (is the binary log enabled?)"));
  }
  position.offset = *offset;
  return position;
}

const char* GetBinlogExecutedPositionQuery(ServerFlavor flavor) {
  return flavor == ServerFlavor::kMariaDB ? "SELECT @@GLOBAL.gtid_binlog_pos" : "SELECT @@GLOBAL.gtid_executed";
}

std::string FormatGtidSet(const mybinlog::GtidSet& gtid_set) {
  std::string text;
  for (const auto& [tsid, intervals] : gtid_set.sources()) {
    if (intervals.empty()) {
      continue;
    }
    if (!text.empty()) {
      text.push_back(',');
    }
    text += mybinlog::FormatUuid(tsid.uuid);
    if (!tsid.tag.empty()) {
      text.push_back(':');
      text += tsid.tag;
    }
    for (const auto& interval : intervals) {
      text.push_back(':');
      text += std::to_string(interval.start);
      if (interval.end - interval.start > 1) {
        text.push_back('-');
        text += std::to_string(interval.end - 1);
      }
    }
  }
  return text;
}

mygram::utils::Expected<bool, mygram::utils::Error> GtidPositionCovers(std::string_view required,
                                                                       std::string_view available) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  mybinlog::MariaDbGtidPosition required_mariadb;
  mybinlog::MariaDbGtidPosition available_mariadb;
  if (mybinlog::MariaDbGtidPosition::Parse(required, &required_mariadb) == mybinlog::Status::kOk &&
      mybinlog::MariaDbGtidPosition::Parse(available, &available_mariadb) == mybinlog::Status::kOk) {
    return mybinlog::PositionCovers(required_mariadb, available_mariadb);
  }

  auto invalid = [](std::string_view text, mybinlog::Status status) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLInvalidGTID,
                                    std::string("Invalid GTID position (") + mybinlog::StatusName(status) +
                                        "): neither a MySQL GTID set nor a MariaDB GTID list",
                                    std::string(text)));
  };
  mybinlog::GtidSet required_set;
  mybinlog::GtidSet available_set;
  if (const auto status = mybinlog::GtidSet::Parse(required, &required_set); status != mybinlog::Status::kOk) {
    return invalid(required, status);
  }
  if (const auto status = mybinlog::GtidSet::Parse(available, &available_set); status != mybinlog::Status::kOk) {
    return invalid(available, status);
  }
  return required_set.IsSubsetOf(available_set);
}

mygram::utils::Expected<GTID, mygram::utils::Error> GTID::Parse(const std::string& gtid_str) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // Format: "UUID:transaction_id" or "UUID:start-end"; a range yields its end.
  mybinlog::GtidSet parsed;
  const mybinlog::Status status = mybinlog::GtidSet::Parse(gtid_str, &parsed);
  if (status != mybinlog::Status::kOk) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLInvalidGTID,
                                    std::string("Invalid GTID format (") + mybinlog::StatusName(status) + ")",
                                    gtid_str));
  }
  const auto& sources = parsed.sources();
  if (sources.size() != 1 || !sources.begin()->first.tag.empty() || sources.begin()->second.size() != 1) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLInvalidGTID,
                                    "Invalid GTID format: expected a single untagged UUID:transaction_id", gtid_str));
  }

  GTID gtid;
  gtid.server_uuid = mybinlog::FormatUuid(sources.begin()->first.uuid);
  gtid.transaction_id = sources.begin()->second.front().end - 1;
  return gtid;
}

std::string GTID::ToString() const {
  return server_uuid + ":" + std::to_string(transaction_id);
}

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::GetExecutedGTID() {
  using mygram::utils::MakeUnexpected;

  auto result = Execute(GetBinlogExecutedPositionQuery(flavor_));
  if (!result) {
    return MakeUnexpected(result.error());
  }

  MYSQL_ROW row = mysql_fetch_row(result->get());
  if ((row == nullptr) || (row[0] == nullptr)) {
    return std::string{};  // No GTID configured yet — valid state
  }

  std::string gtid(row[0]);
  gtid.erase(std::remove(gtid.begin(), gtid.end(), '\n'), gtid.end());
  gtid.erase(std::remove(gtid.begin(), gtid.end(), '\r'), gtid.end());
  // result is automatically freed by MySQLResult destructor

  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "get_executed_gtid").Field("gtid", gtid).Debug();
  return gtid;
}

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::CaptureSnapshotLowerBoundGTID() {
  auto result = GetExecutedGTID();
  if (!result) {
    return mygram::utils::MakeUnexpected(result.error());
  }
  result->erase(std::remove_if(result->begin(), result->end(), [](unsigned char chr) { return std::isspace(chr); }),
                result->end());
  return result;
}

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::CaptureMariaDBSnapshotGTID() {
  using mygram::utils::MakeUnexpected;

  auto status = Execute("SHOW STATUS LIKE 'binlog_snapshot_%'");
  if (!status) {
    return MakeUnexpected(status.error());
  }
  std::vector<std::pair<std::string, std::string>> status_rows;
  while (MYSQL_ROW row = mysql_fetch_row(status->get())) {
    if (row[0] != nullptr && row[1] != nullptr) {
      status_rows.emplace_back(row[0], row[1]);
    }
  }
  auto position = internal::ParseBinlogSnapshotStatus(status_rows);
  if (!position) {
    return MakeUnexpected(position.error());
  }

  auto gtid_result = Execute("SELECT BINLOG_GTID_POS(" + mygram::utils::EncodeMySQLStringLiteral(position->file) +
                             ", " + std::to_string(position->offset) + ")");
  if (!gtid_result) {
    return MakeUnexpected(gtid_result.error());
  }
  MYSQL_ROW gtid_row = mysql_fetch_row(gtid_result->get());
  if (gtid_row == nullptr || gtid_row[0] == nullptr) {
    return MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                 "BINLOG_GTID_POS returned no position for the snapshot binlog position " +
                                     position->file + ":" + std::to_string(position->offset)));
  }
  std::string gtid(gtid_row[0]);
  gtid.erase(std::remove_if(gtid.begin(), gtid.end(), [](unsigned char chr) { return std::isspace(chr); }), gtid.end());
  return gtid;
}

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::GetPurgedGTID() {
  using mygram::utils::MakeUnexpected;

  if (flavor_ == ServerFlavor::kMariaDB) {
    return std::string{};  // MariaDB doesn't have gtid_purged — not an error
  }

  auto result = Execute("SELECT @@GLOBAL.gtid_purged");
  if (!result) {
    return MakeUnexpected(result.error());
  }

  MYSQL_ROW row = mysql_fetch_row(result->get());
  if ((row == nullptr) || (row[0] == nullptr)) {
    return std::string{};
  }

  std::string gtid(row[0]);
  gtid.erase(std::remove(gtid.begin(), gtid.end(), '\n'), gtid.end());
  gtid.erase(std::remove(gtid.begin(), gtid.end(), '\r'), gtid.end());
  // result is automatically freed by MySQLResult destructor

  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "get_purged_gtid").Field("gtid", gtid).Debug();
  return gtid;
}

mygram::utils::Expected<void, mygram::utils::Error> Connection::SetGTIDNext(const std::string& gtid) {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (gtid == "AUTOMATIC") {
    std::string query = "SET GTID_NEXT = 'AUTOMATIC'";
    return ExecuteUpdate(query);
  }

  // Only a canonical lowercase UUID and a number reach the statement.
  auto parsed = GTID::Parse(gtid);
  if (!parsed) {
    mygram::utils::StructuredLog()
        .Event("mysql_error")
        .Field("operation", "set_gtid_next")
        .Field("gtid", gtid)
        .Field("error", "Invalid GTID format")
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kMySQLInvalidGTID, "Invalid GTID format", gtid));
  }

  std::string normalized = parsed->ToString();
  std::string query = "SET GTID_NEXT = '" + normalized + "'";
  return ExecuteUpdate(query);
}

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::GetLatestGTID() {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (flavor_ == ServerFlavor::kMariaDB) {
    auto result = Execute("SELECT @@GLOBAL.gtid_binlog_pos");
    if (!result) {
      mygram::utils::StructuredLog()
          .Event("mysql_error")
          .Field("operation", "get_latest_gtid")
          .Field("flavor", "MariaDB")
          .Field("error", result.error().message())
          .Error();
      return MakeUnexpected(result.error());
    }
    MYSQL_ROW row = mysql_fetch_row(result->get());
    if ((row == nullptr) || (row[0] == nullptr)) {
      return std::string{};
    }
    std::string gtid_set(row[0]);
    if (gtid_set.empty()) {
      mygram::utils::StructuredLog()
          .Event("mysql_warning")
          .Field("operation", "get_latest_gtid")
          .Field("flavor", "MariaDB")
          .Field("error", "gtid_binlog_pos is empty")
          .Warn();
      return std::string{};
    }
    mygram::utils::StructuredLog().Event("mysql_latest_gtid").Field("gtid_set", gtid_set).Info();
    return gtid_set;
  }

  // MySQL: Try new syntax first (MySQL 8.0.23+)
  auto result_exp = Execute("SHOW BINARY LOG STATUS");

  // Fallback to old syntax for MySQL 5.7 / 8.0 < 8.0.23. A missing privilege is
  // reported as-is instead: the legacy statement was removed in MySQL 8.4, so
  // retrying it would bury the real cause under a parse error.
  if (!result_exp && result_exp.error().code() != mygram::utils::ErrorCode::kPermissionDenied) {
    mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "fallback_show_master_status").Debug();
    result_exp = Execute("SHOW MASTER STATUS");
  }

  if (!result_exp) {
    mygram::utils::StructuredLog()
        .Event("mysql_error")
        .Field("operation", "get_latest_gtid")
        .Field("error", result_exp.error().message())
        .Error();
    return MakeUnexpected(result_exp.error());
  }

  MySQLResult& result = *result_exp;

  // Get field names
  unsigned int num_fields = mysql_num_fields(result.get());
  MYSQL_FIELD* fields = mysql_fetch_fields(result.get());

  // Find the Executed_Gtid_Set column index
  int gtid_column_index = -1;
  for (unsigned int i = 0; i < num_fields; i++) {
    if (std::string(fields[i].name) == "Executed_Gtid_Set") {
      gtid_column_index = static_cast<int>(i);
      break;
    }
  }

  if (gtid_column_index == -1) {
    mygram::utils::StructuredLog()
        .Event("mysql_warning")
        .Field("operation", "get_latest_gtid")
        .Field("error", "Executed_Gtid_Set column not found in SHOW BINARY LOG STATUS")
        .Warn();
    return MakeUnexpected(
        MakeError(ErrorCode::kMySQLQueryFailed, "Executed_Gtid_Set column not found in binary log status result"));
  }

  // Fetch the row
  MYSQL_ROW row = mysql_fetch_row(result.get());
  if ((row == nullptr) || (row[gtid_column_index] == nullptr)) {
    return std::string{};
  }

  std::string gtid_set(row[gtid_column_index]);
  // result is automatically freed by MySQLResult destructor

  // The GTID set may be empty or contain multiple ranges
  // For simplicity, we'll return the entire set as-is
  // Example format: "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5"
  if (gtid_set.empty()) {
    mygram::utils::StructuredLog()
        .Event("mysql_warning")
        .Field("operation", "get_latest_gtid")
        .Field("error", "Executed_Gtid_Set is empty")
        .Warn();
    return std::string{};
  }

  mygram::utils::StructuredLog().Event("mysql_latest_gtid").Field("gtid_set", gtid_set).Info();
  return gtid_set;
}

}  // namespace mygramdb::mysql

// NOLINTEND(cppcoreguidelines-pro-bounds-pointer-arithmetic)

#endif  // USE_MYSQL
