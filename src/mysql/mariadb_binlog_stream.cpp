/**
 * @file mariadb_binlog_stream.cpp
 * @brief MariaDB-specific binlog stream implementation
 *
 * Uses MYSQL_RPL in non-GTID mode (COM_BINLOG_DUMP) with MariaDB
 * session variables for GTID-based replication.
 */

#include "mysql/mariadb_binlog_stream.h"

#ifdef USE_MYSQL

#include <cstring>
#include <string>
#include <string_view>

#include "mysql/binlog_reader_internal.h"
#include "utils/structured_log.h"

// NOLINTBEGIN(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

namespace mygramdb::mysql {

namespace {

std::string CurrentConnectionError(Connection& conn) {
  return std::string(mysql_error(conn.GetHandle()));
}

}  // namespace

bool IsSafeMariaDBGtidPosition(std::string_view gtid) {
  // The classification is done byte by byte rather than through <cctype>, whose
  // alnum answer depends on the process locale. A locale that classified high
  // bytes as alphanumeric would widen what reaches the server.
  for (char character : gtid) {
    const auto byte = static_cast<unsigned char>(character);
    const bool is_digit = byte >= '0' && byte <= '9';
    const bool is_lower = byte >= 'a' && byte <= 'z';
    const bool is_upper = byte >= 'A' && byte <= 'Z';
    if (!is_digit && !is_lower && !is_upper && byte != '-' && byte != ',' && byte != '.') {
      return false;
    }
  }
  return true;
}

mygram::utils::Expected<void, mygram::utils::Error> MariaDBBinlogStream::SetupSession(Connection& conn) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // A connection whose last attempt failed has no handle, and libmysqlclient dereferences it unchecked.
  if (conn.GetHandle() == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected to the binlog source"));
  }

  // MariaDB uses @master_binlog_checksum (not @source_binlog_checksum).
  // Request CRC32 explicitly: until the first format description arrives the
  // source sends its artificial events with the algorithm the replica asked for.
  if (mysql_query(conn.GetHandle(), "SET @master_binlog_checksum = 'CRC32'") != 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kMariaDBProtocolError,
                  std::string("Failed to require CRC32 binlog checksums: ") + CurrentConnectionError(conn)));
  }
  mygram::utils::StructuredLog().Event("binlog_debug").Field("action", "mariadb_checksum_configured").Debug();

  // MariaDB replicas advertise capability bit 4 before COM_BINLOG_DUMP when
  // using GTID. Without it, the server omits MariaDB-specific GTID events
  // (type 162) from the stream, so a consumer can apply rows but can never
  // advance its durable processed position. Do not guess sequence numbers
  // from XID ordering; require the protocol event that carries domain/server.
  if (mysql_query(conn.GetHandle(), "SET @mariadb_slave_capability = 4") != 0) {
    return MakeUnexpected(MakeError(
        ErrorCode::kMariaDBProtocolError,
        std::string("Failed to advertise MariaDB replication capabilities: ") + CurrentConnectionError(conn)));
  }
  mygram::utils::StructuredLog().Event("binlog_debug").Field("action", "mariadb_capability_configured").Debug();

  // Strict GTID mode: fail if a GTID gap is detected rather than silently skipping
  if (mysql_query(conn.GetHandle(), "SET @slave_gtid_strict_mode = 1") != 0) {
    // Non-fatal: log and continue (older MariaDB versions may not support this)
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "mariadb_strict_mode_failed")
        .Field("error", CurrentConnectionError(conn))
        .Debug();
  }

  // Don't skip duplicate GTIDs (safe default for single-source replication)
  if (mysql_query(conn.GetHandle(), "SET @slave_gtid_ignore_duplicates = 0") != 0) {
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "mariadb_ignore_duplicates_failed")
        .Field("error", CurrentConnectionError(conn))
        .Debug();
  }

  // Configure heartbeat to keep connection alive during idle periods
  std::string heartbeat_query = "SET @master_heartbeat_period = " + std::to_string(kBinlogHeartbeatPeriodNs);
  if (mysql_query(conn.GetHandle(), heartbeat_query.c_str()) != 0) {
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "mariadb_heartbeat_config_failed")
        .Field("error", CurrentConnectionError(conn))
        .Debug();
  }

  return {};
}

mygram::utils::Expected<void, StreamOpenError> MariaDBBinlogStream::Open(Connection& conn, const std::string& gtid,
                                                                         uint32_t server_id) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // The position is interpolated into a quoted session-variable assignment
  // below, so it is checked before the connection is touched at all.
  if (!IsSafeMariaDBGtidPosition(gtid)) {
    return MakeUnexpected(StreamOpenError{
        MakeError(ErrorCode::kMariaDBProtocolError, "Invalid GTID format: contains unexpected characters", gtid)});
  }

  // Set MariaDB GTID position via session variable BEFORE COM_BINLOG_DUMP.
  // MariaDB reads @slave_connect_state to know which GTIDs the replica already has.
  // Empty @slave_connect_state means the replica reports no executed MariaDB
  // GTIDs. COM_BINLOG_DUMP then starts from the server-selected live position;
  // callers must establish a snapshot position before relying on continuity.
  std::string gtid_query = "SET @slave_connect_state = '" + gtid + "'";
  if (mysql_query(conn.GetHandle(), gtid_query.c_str()) != 0) {
    return MakeUnexpected(
        StreamOpenError{MakeError(ErrorCode::kMariaDBProtocolError,
                                  std::string("Failed to set slave_connect_state: ") + CurrentConnectionError(conn))});
  }

  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", "mariadb_gtid_state_set")
      .Field("gtid", gtid)
      .Debug();

  // Initialize MYSQL_RPL for COM_BINLOG_DUMP (non-GTID mode).
  // When MYSQL_RPL_GTID is NOT set, mysql_binlog_open() sends COM_BINLOG_DUMP
  // with position, flags, server_id, and filename — exactly what MariaDB expects.
  std::memset(&rpl_, 0, sizeof(rpl_));
  rpl_.file_name_length = 0;  // Empty filename = use current binlog
  rpl_.file_name = nullptr;
  rpl_.start_position = 4;  // Skip magic number at start of binlog
  rpl_.server_id = server_id;
  rpl_.flags = 0;  // No MYSQL_RPL_GTID — triggers COM_BINLOG_DUMP path

  // No GTID callback needed (MariaDB uses session variable, not binary-encoded GTID)
  rpl_.gtid_set_encoded_size = 0;
  rpl_.gtid_set_arg = nullptr;
  rpl_.fix_gtid_set = nullptr;

  // Open binlog stream via COM_BINLOG_DUMP
  if (mysql_binlog_open(conn.GetHandle(), &rpl_) != 0) {
    unsigned int err_no = mysql_errno(conn.GetHandle());
    std::string error_msg = "Failed to open MariaDB binlog stream: " + std::string(mysql_error(conn.GetHandle()));

    if (IsPurgedPositionError(err_no, mysql_error(conn.GetHandle()))) {
      return MakeUnexpected(
          StreamOpenError{MakeError(ErrorCode::kMariaDBProtocolError,
                                    "Binlog position no longer available on MariaDB server. "
                                    "GTID position has been purged. "
                                    "Manual intervention required: run SYNC command to establish new position."),
                          true});
    }

    return MakeUnexpected(StreamOpenError{MakeError(ErrorCode::kMariaDBProtocolError, error_msg)});
  }

  is_open_ = true;
  return {};
}

BinlogFetchResult MariaDBBinlogStream::Fetch(Connection& conn) {
  return FetchBinlogEvent(conn, rpl_, "mariadb_calling_binlog_fetch", "Failed to fetch MariaDB binlog event");
}

void MariaDBBinlogStream::Close(Connection& conn) {
  if (is_open_ && conn.IsConnected()) {
    mysql_binlog_close(conn.GetHandle(), &rpl_);
  }
  is_open_ = false;
}

}  // namespace mygramdb::mysql

// NOLINTEND(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

#endif  // USE_MYSQL
