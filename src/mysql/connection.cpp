/**
 * @file connection.cpp
 * @brief MySQL connection wrapper implementation
 */

#include "mysql/connection.h"

#ifdef USE_MYSQL

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

#ifdef _WIN32
#include <winsock2.h>
#else
#include <fcntl.h>
#include <sys/socket.h>
#endif

#include "mybinlog/mariadb_gtid.h"
#include "utils/numeric_parse.h"
#include "utils/sql_utils.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

// NOLINTBEGIN(cppcoreguidelines-pro-bounds-pointer-arithmetic) - UUID binary parsing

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

bool internal::HasSingleColumnUniqueIndex(const std::vector<UniqueIndexPart>& parts, const std::string& column) {
  return std::any_of(parts.begin(), parts.end(), [&](const UniqueIndexPart& part) {
    return part.column.has_value() && mygram::utils::EqualsAsciiCaseInsensitive(*part.column, column) &&
           std::count_if(parts.begin(), parts.end(),
                         [&](const UniqueIndexPart& other) { return other.index_name == part.index_name; }) == 1;
  });
}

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

// GTID implementation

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

mygram::utils::Expected<void, mygram::utils::Error> ApplyMySQLTransportOptions(const Connection::Config& config,
                                                                               const MySQLOptionApplier& apply_option) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  auto refuse = [](std::string_view option_name) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLConnectionFailed,
                                    std::string("MySQL client rejected transport option ") + std::string(option_name) +
                                        "; refusing to connect with an unknown transport posture"));
  };

  // Enable RSA public key retrieval only for caching_sha2_password without SSL.
  // Required for MySQL 8.4+ where caching_sha2_password is the default plugin
  // and mysql_native_password may be unavailable (removed in MySQL 9.x).
  bool get_pubkey = !config.ssl_enable;
  if (!apply_option(MYSQL_OPT_GET_SERVER_PUBLIC_KEY, &get_pubkey)) {
    return refuse("MYSQL_OPT_GET_SERVER_PUBLIC_KEY");
  }

  if (!config.ssl_enable) {
    // Explicitly disable SSL negotiation for non-SSL connections.
    // Without this, mysql_real_connect() uses SSL_MODE_PREFERRED by default,
    // which attempts SSL handshake and can crash in csm_establish_ssl
    // during concurrent connection establishment.
    unsigned int disabled_mode = SSL_MODE_DISABLED;
    if (!apply_option(MYSQL_OPT_SSL_MODE, &disabled_mode)) {
      return refuse("MYSQL_OPT_SSL_MODE");
    }
    return {};
  }

  unsigned int ssl_mode = SSL_MODE_REQUIRED;
  if (config.ssl_verify_server_cert) {
    ssl_mode = SSL_MODE_VERIFY_IDENTITY;  // Verify CA chain and server hostname
  }
  if (!apply_option(MYSQL_OPT_SSL_MODE, &ssl_mode)) {
    return refuse("MYSQL_OPT_SSL_MODE");
  }

  // Certificate paths are optional in configuration but mandatory once
  // supplied: a CA that was configured and then silently not applied is the
  // difference between a verified peer and any peer.
  if (!config.ssl_ca.empty() && !apply_option(MYSQL_OPT_SSL_CA, config.ssl_ca.c_str())) {
    return refuse("MYSQL_OPT_SSL_CA");
  }
  if (!config.ssl_cert.empty() && !apply_option(MYSQL_OPT_SSL_CERT, config.ssl_cert.c_str())) {
    return refuse("MYSQL_OPT_SSL_CERT");
  }
  if (!config.ssl_key.empty() && !apply_option(MYSQL_OPT_SSL_KEY, config.ssl_key.c_str())) {
    return refuse("MYSQL_OPT_SSL_KEY");
  }

  return {};
}

// Connection implementation

Connection::Connection(Config config) : config_(std::move(config)), mysql_(mysql_init(nullptr)) {}

Connection::~Connection() {
  Close();
}

Connection::Connection(Connection&& other) noexcept
    : config_(std::move(other.config_)),
      mysql_(other.mysql_),
      flavor_(other.flavor_),
      server_version_(std::move(other.server_version_)) {
  other.mysql_ = nullptr;
}

Connection& Connection::operator=(Connection&& other) noexcept {
  if (this != &other) {
    Close();
    config_ = std::move(other.config_);
    mysql_ = other.mysql_;
    flavor_ = other.flavor_;
    server_version_ = std::move(other.server_version_);
    other.mysql_ = nullptr;
  }
  return *this;
}

mygram::utils::Expected<void, mygram::utils::Error> Connection::Connect(
    const std::string& context, const std::function<void(mygram::utils::FDGuard)>& on_transport) {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // Close() and a failed session setup release the handle; a later attempt needs a new one.
  if (mysql_ == nullptr) {
    mysql_ = mysql_init(nullptr);
  }
  if (mysql_ == nullptr) {
    mygram::utils::StructuredLog()
        .Event("mysql_error")
        .Field("operation", "connect")
        .Field("error", "Failed to initialize MySQL handle")
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kMySQLConnectionFailed, "Failed to initialize MySQL handle"));
  }

  if (auto applied = ApplyMySQLTransportOptions(
          config_,
          [this](enum mysql_option option, const void* value) { return mysql_options(mysql_, option, value) == 0; });
      !applied) {
    return MakeUnexpected(applied.error());
  }

  // Set connection timeouts (with error checking)
  if (mysql_options(mysql_, MYSQL_OPT_CONNECT_TIMEOUT, &config_.connect_timeout) != 0) {
    mygram::utils::StructuredLog()
        .Event("mysql_options_warning")
        .Field("option", "MYSQL_OPT_CONNECT_TIMEOUT")
        .Field("value", static_cast<uint64_t>(config_.connect_timeout))
        .Warn();
  }
  if (mysql_options(mysql_, MYSQL_OPT_READ_TIMEOUT, &config_.read_timeout) != 0) {
    mygram::utils::StructuredLog()
        .Event("mysql_options_warning")
        .Field("option", "MYSQL_OPT_READ_TIMEOUT")
        .Field("value", static_cast<uint64_t>(config_.read_timeout))
        .Warn();
  }
  if (mysql_options(mysql_, MYSQL_OPT_WRITE_TIMEOUT, &config_.write_timeout) != 0) {
    mygram::utils::StructuredLog()
        .Event("mysql_options_warning")
        .Field("option", "MYSQL_OPT_WRITE_TIMEOUT")
        .Field("value", static_cast<uint64_t>(config_.write_timeout))
        .Warn();
  }

  // Note: MYSQL_OPT_RECONNECT is deprecated and removed
  // Manual reconnection is handled via Reconnect() method when needed

  if (config_.ssl_enable) {
    mygram::utils::StructuredLog()
        .Event("mysql_debug")
        .Field("action", "ssl_enabled")
        .Field("verify_server_cert", config_.ssl_verify_server_cert)
        .Debug();
  }

  // Connect to MySQL
  if (mysql_real_connect(mysql_, config_.host.c_str(), config_.user.c_str(), config_.password.c_str(),
                         config_.database.empty() ? nullptr : config_.database.c_str(), config_.port, nullptr,
                         0) == nullptr) {
    std::string error = GetMySQLErrorMessage();
    const auto code = internal::ClassifyConnectErrorCode(mysql_errno(mysql_));
    // Structured logging
    mygram::utils::StructuredLog()
        .Event("mysql_connection_error")
        .Field("host", config_.host)
        .Field("port", static_cast<uint64_t>(config_.port))
        .Field("context", context)
        .Field("error", error)
        .Field("error_code", static_cast<int64_t>(code))
        .Error();
    return MakeUnexpected(MakeError(code, error, config_.host + ":" + std::to_string(config_.port)));
  }

  if (on_transport) {
    on_transport(DuplicateTransport());
  }

  // Every setup step reports its failure through here, so a lost connection keeps its transient code.
  const auto fail_setup = [this](const std::string& what) {
    const auto failure = LastQueryError();
    Close();
    return MakeUnexpected(MakeError(failure.code(), what + ": " + failure.message()));
  };
  // A step whose refusal is tolerated still fails the attempt when the connection is gone.
  const auto connection_lost = [this]() { return internal::IsConnectionEndingError(mysql_errno(mysql_)); };

  // Set character set to utf8mb4 for full Unicode support (including emoji)
  // This is critical for proper handling of multi-byte characters in binlog parsing
  if (mysql_set_character_set(mysql_, "utf8mb4") != 0) {
    std::string error = GetMySQLErrorMessage();
    mygram::utils::StructuredLog()
        .Event("mysql_charset_error")
        .Field("charset", "utf8mb4")
        .Field("error", error)
        .Warn();
    if (connection_lost()) {
      return fail_setup("Failed to set MySQL character set");
    }
    // Continue anyway - most ASCII-based operations will still work
  } else {
    mygram::utils::StructuredLog()
        .Event("mysql_debug")
        .Field("action", "charset_set")
        .Field("charset", "utf8mb4")
        .Debug();
  }

  // TIMESTAMP values are rendered according to @@session.time_zone. Pin every
  // application connection to UTC so snapshot strings and binlog epochs share
  // one representation regardless of the server/global timezone. DATETIME
  // interpretation remains controlled by mysql.datetime_timezone.
  if (mysql_query(mysql_, "SET SESSION time_zone = '+00:00'") != 0) {
    const std::string error = GetMySQLErrorMessage();
    mygram::utils::StructuredLog().Event("mysql_session_timezone_error").Field("error", error).Error();
    return fail_setup("Failed to set MySQL session time_zone to UTC");
  }

  // PAD_CHAR_TO_FULL_LENGTH makes the snapshot return CHAR values padded to the
  // declared width while the binlog row image strips the padding, so a CHAR key
  // would diverge between the two paths. An empty mode also keeps ANSI_QUOTES,
  // NO_BACKSLASH_ESCAPES and the other parsing modes off; every query issued
  // here quotes identifiers with backticks and encodes literals as hex.
  if (mysql_query(mysql_, "SET SESSION sql_mode = ''") != 0) {
    const std::string error = GetMySQLErrorMessage();
    mygram::utils::StructuredLog().Event("mysql_session_sql_mode_error").Field("error", error).Error();
    return fail_setup("Failed to set MySQL session sql_mode");
  }

  // Set session timeout to prevent disconnection during long-running operations
  // (e.g., snapshot building which can take several minutes)
  // This only affects the current session and does not impact other MySQL connections
  const std::string set_timeout_query =
      "SET SESSION wait_timeout = " + std::to_string(config_.session_timeout_sec) +
      ", SESSION interactive_timeout = " + std::to_string(config_.session_timeout_sec);
  if (mysql_query(mysql_, set_timeout_query.c_str()) != 0) {
    // Log warning but don't fail connection - timeout setting is not critical
    std::string error = GetMySQLErrorMessage();
    mygram::utils::StructuredLog()
        .Event("mysql_session_timeout_warning")
        .Field("error", error)
        .Field("note", "non-critical")
        .Warn();
    if (connection_lost()) {
      return fail_setup("Failed to set MySQL session timeout");
    }
  } else {
    mygram::utils::StructuredLog()
        .Event("mysql_debug")
        .Field("action", "session_timeout_set")
        .Field("timeout_sec", static_cast<uint64_t>(config_.session_timeout_sec))
        .Debug();
  }

  // Keep the version for diagnostics, but determine flavor from a protocol
  // capability. Version strings are presentation data and may be rewritten by
  // proxies or compatibility layers.
  const char* server_info = mysql_get_server_info(mysql_);
  if (server_info != nullptr) {
    server_version_ = server_info;
  }
  const int flavor_query_result = mysql_query(mysql_, "SELECT @@GLOBAL.gtid_binlog_pos");
  if (flavor_query_result == 0) {
    MySQLResult flavor_probe(mysql_store_result(mysql_));
    const bool result_read_succeeded = flavor_probe != nullptr || mysql_field_count(mysql_) == 0;
    const auto detected_flavor = mybinlog::ClassifyFlavorProbe(true, result_read_succeeded, mysql_errno(mysql_));
    if (!detected_flavor.has_value()) {
      return fail_setup("Failed to read server flavor capability");
    }
    flavor_ = *detected_flavor;
  } else {
    const auto detected_flavor = mybinlog::ClassifyFlavorProbe(false, false, mysql_errno(mysql_));
    if (detected_flavor.has_value()) {
      flavor_ = *detected_flavor;
    } else {
      return fail_setup("Failed to probe server flavor");
    }
  }

  // A source-wide execution time limit would cut off the snapshot SELECT;
  // lifting it per session needs no privilege. Failure is not fatal.
  const char* lift_statement_limit =
      flavor_ == ServerFlavor::kMariaDB ? "SET SESSION max_statement_time = 0" : "SET SESSION max_execution_time = 0";
  if (mysql_query(mysql_, lift_statement_limit) != 0) {
    mygram::utils::StructuredLog()
        .Event("session_statement_limit_not_lifted")
        .Field("errno", static_cast<uint64_t>(mysql_errno(mysql_)))
        .Field("error", GetMySQLErrorMessage())
        .Warn();
    if (connection_lost()) {
      return fail_setup("Failed to lift the session statement time limit");
    }
  }

  std::string context_prefix = context.empty() ? "" : "[" + context + "] ";
  std::string db_info = config_.database.empty() ? "" : "/" + config_.database;
  std::string ssl_info = config_.ssl_enable ? " (SSL/TLS)" : "";
  mygram::utils::StructuredLog()
      .Event("mysql_debug")
      .Field("action", "connected")
      .Field("context", context)
      .Field("host", config_.host)
      .Field("port", static_cast<uint64_t>(config_.port))
      .Field("database", config_.database)
      .Field("ssl", config_.ssl_enable)
      .Field("flavor", mybinlog::ServerFlavorName(flavor_))
      .Field("version", server_version_)
      .Debug();
  return {};
}

bool Connection::IsConnected() const {
  if (mysql_ == nullptr) {
    return false;
  }

  // Check if connection was established (thread_id will be 0 if not connected)
  return mysql_thread_id(mysql_) != 0;
}

mygram::utils::Expected<void, mygram::utils::Error> Connection::Ping() {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (mysql_ == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected"));
  }

  int result = mysql_ping(mysql_);
  if (result != 0) {
    std::string error = GetMySQLErrorMessage();
    mygram::utils::StructuredLog().Event("mysql_warning").Field("operation", "ping").Field("error", error).Warn();
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, error));
  }

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> Connection::Reconnect(bool silent) {
  if (!silent) {
    mygram::utils::StructuredLog()
        .Event("mysql_reconnecting")
        .Field("host", config_.host)
        .Field("port", static_cast<uint64_t>(config_.port))
        .Info();
  }

  Close();
  return Connect();
}

void Connection::ShutdownTransport() {
  // After a lost connection net.fd names a descriptor the client library has already closed.
  if (mysql_ == nullptr || mysql_->net.vio == nullptr) {
    return;
  }
#ifdef _WIN32
  ::shutdown(mysql_->net.fd, SD_BOTH);
#else
  ::shutdown(mysql_->net.fd, SHUT_RDWR);
#endif
  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "transport_shutdown").Debug();
}

mygram::utils::FDGuard Connection::DuplicateTransport() const {
  if (mysql_ == nullptr || mysql_->net.vio == nullptr) {
    return mygram::utils::FDGuard();
  }
  return mygram::utils::FDGuard(::fcntl(mysql_->net.fd, F_DUPFD_CLOEXEC, 0));
}

void Connection::Close() {
  if (mysql_ != nullptr) {
    mysql_close(mysql_);
    mysql_ = nullptr;
    mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "connection_closed").Debug();
  }
}

mygram::utils::Error Connection::LastQueryError(const std::string& context) const {
  const unsigned int native_errno = mysql_errno(mysql_);
  return mygram::utils::MakeError(internal::ClassifyQueryErrorCode(native_errno),
                                  internal::DescribeQueryError(native_errno, mysql_error(mysql_)), context);
}

mygram::utils::Expected<MySQLResult, mygram::utils::Error> Connection::Execute(const std::string& query) {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (mysql_ == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected"));
  }

  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "execute_query").Field("query", query).Debug();

  if (mysql_query(mysql_, query.c_str()) != 0) {
    auto failure = LastQueryError(query);
    mygram::utils::LogMySQLQueryError(query, failure.message());
    return MakeUnexpected(std::move(failure));
  }

  MYSQL_RES* result = mysql_store_result(mysql_);
  if ((result == nullptr) && mysql_field_count(mysql_) > 0) {
    auto failure = LastQueryError(query);
    mygram::utils::LogMySQLQueryError(query, "Failed to store result: " + failure.message());
    return MakeUnexpected(std::move(failure));
  }

  return MySQLResult(result);
}

mygram::utils::Expected<MySQLResult, mygram::utils::Error> Connection::ExecuteStreaming(const std::string& query) {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (mysql_ == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected"));
  }

  mygram::utils::StructuredLog()
      .Event("mysql_debug")
      .Field("action", "execute_streaming_query")
      .Field("query", query)
      .Debug();

  if (mysql_query(mysql_, query.c_str()) != 0) {
    auto failure = LastQueryError(query);
    mygram::utils::LogMySQLQueryError(query, failure.message());
    return MakeUnexpected(std::move(failure));
  }

  MYSQL_RES* result = mysql_use_result(mysql_);
  if ((result == nullptr) && mysql_field_count(mysql_) > 0) {
    auto failure = LastQueryError(query);
    mygram::utils::LogMySQLQueryError(query, "Failed to start streaming result: " + failure.message());
    return MakeUnexpected(std::move(failure));
  }

  return MySQLResult(result);
}

mygram::utils::Expected<void, mygram::utils::Error> Connection::ExecuteUpdate(const std::string& query) {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (mysql_ == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected"));
  }

  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "execute_update").Field("query", query).Debug();

  if (mysql_query(mysql_, query.c_str()) != 0) {
    auto failure = LastQueryError(query);
    mygram::utils::StructuredLog()
        .Event("mysql_error")
        .Field("operation", "execute_update")
        .Field("query", query)
        .Field("error", failure.message())
        .Error();
    return MakeUnexpected(std::move(failure));
  }

  return {};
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

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::StartConsistentSnapshot(
    const std::function<void()>& before_snapshot_hook) {
  using mygram::utils::MakeUnexpected;

  // The same level mysqldump pins: a global READ UNCOMMITTED reads uncommitted
  // rows and SERIALIZABLE takes shared locks on every row it scans.
  if (auto isolation = ExecuteUpdate("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"); !isolation) {
    return MakeUnexpected(isolation.error());
  }

  constexpr const char* kStartSnapshot = "START TRANSACTION WITH CONSISTENT SNAPSHOT";

  if (flavor_ == ServerFlavor::kMariaDB) {
    if (before_snapshot_hook) {
      before_snapshot_hook();
    }
    if (auto started = ExecuteUpdate(kStartSnapshot); !started) {
      return MakeUnexpected(started.error());
    }
    auto gtid = CaptureMariaDBSnapshotGTID();
    if (!gtid) {
      static_cast<void>(ExecuteUpdate("ROLLBACK"));
      return MakeUnexpected(gtid.error());
    }
    return gtid;
  }

  auto lower_bound = CaptureSnapshotLowerBoundGTID();
  if (!lower_bound) {
    return MakeUnexpected(lower_bound.error());
  }
  if (before_snapshot_hook) {
    before_snapshot_hook();
  }
  if (auto started = ExecuteUpdate(kStartSnapshot); !started) {
    return MakeUnexpected(started.error());
  }
  return lower_bound;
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

mygram::utils::Expected<std::string, mygram::utils::Error> Connection::GetServerUUID() {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // MariaDB defines no server_uuid; server_id is the strongest identity it exposes.
  const char* query = (flavor_ == ServerFlavor::kMariaDB) ? "SELECT @@GLOBAL.server_id" : "SELECT @@GLOBAL.server_uuid";
  auto result = Execute(query);
  if (!result) {
    return MakeUnexpected(result.error());
  }

  MYSQL_ROW row = mysql_fetch_row(result->get());
  if ((row == nullptr) || (row[0] == nullptr)) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLQueryFailed, "Failed to fetch server UUID result"));
  }

  std::string uuid(row[0]);
  if (uuid.empty()) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLQueryFailed, "Server UUID result is empty"));
  }
  // result is automatically freed by MySQLResult destructor

  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "get_server_uuid").Field("uuid", uuid).Debug();
  return uuid;
}

mygram::utils::Expected<int, mygram::utils::Error> Connection::GetLowerCaseTableNames() {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  auto result = Execute("SELECT @@GLOBAL.lower_case_table_names");
  if (!result) {
    return MakeUnexpected(result.error());
  }
  MYSQL_ROW row = mysql_fetch_row(result->get());
  if ((row == nullptr) || (row[0] == nullptr)) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLQueryFailed, "Failed to fetch @@GLOBAL.lower_case_table_names"));
  }
  const auto value = mygram::utils::ParseNumeric<int>(row[0]);
  constexpr int kMaxLowerCaseTableNames = 2;
  if (!value.has_value() || *value < 0 || *value > kMaxLowerCaseTableNames) {
    return MakeUnexpected(
        MakeError(ErrorCode::kMySQLQueryFailed, std::string("Unexpected lower_case_table_names value: ") + row[0]));
  }
  return *value;
}

mygram::utils::Expected<bool, mygram::utils::Error> Connection::IsGTIDModeEnabled() {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (!IsConnected()) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected"));
  }

  if (flavor_ == ServerFlavor::kMariaDB) {
    mygram::utils::StructuredLog()
        .Event("mysql_debug")
        .Field("action", "get_gtid_mode")
        .Field("mode", "always_on")
        .Field("flavor", "MariaDB")
        .Debug();
    return true;
  }

  auto result = Execute("SELECT @@GLOBAL.gtid_mode");
  if (!result) {
    mygram::utils::StructuredLog()
        .Event("mysql_warning")
        .Field("operation", "query_gtid_mode")
        .Field("error", result.error().message())
        .Warn();
    return MakeUnexpected(result.error());
  }

  MYSQL_ROW row = mysql_fetch_row(result->get());
  if ((row == nullptr) || (row[0] == nullptr)) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLQueryFailed, "Failed to fetch @@GLOBAL.gtid_mode result"));
  }

  std::string mode(row[0]);
  // result is automatically freed by MySQLResult destructor

  mygram::utils::StructuredLog().Event("mysql_debug").Field("action", "get_gtid_mode").Field("mode", mode).Debug();

  // GTID mode can be ON, OFF, ON_PERMISSIVE, or OFF_PERMISSIVE
  // For replication, we need it to be ON
  return mode == "ON";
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

mygram::utils::Expected<void, mygram::utils::Error> Connection::ValidateUniqueColumn(const std::string& database,
                                                                                     const std::string& table,
                                                                                     const std::string& column) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // Check connection before using mysql_ handle
  if (mysql_ == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDisconnected, "Not connected to MySQL"));
  }

  const std::string database_literal = mygram::utils::EncodeMySQLStringLiteral(database);
  const std::string table_literal = mygram::utils::EncodeMySQLStringLiteral(table);
  const std::string column_literal = mygram::utils::EncodeMySQLStringLiteral(column);

  // KEY_COLUMN_USAGE omits functional key parts, so only STATISTICS shows every part of a key.
  const std::string query =
      "SELECT INDEX_NAME, COLUMN_NAME FROM information_schema.STATISTICS WHERE NON_UNIQUE = 0 AND TABLE_SCHEMA = " +
      database_literal + " AND TABLE_NAME = " + table_literal;

  auto result_exp = Execute(query);
  if (!result_exp) {
    return MakeUnexpected(MakeError(result_exp.error().code(),
                                    "Failed to query table schema: " + result_exp.error().message(),
                                    database + "." + table));
  }

  std::vector<internal::UniqueIndexPart> parts;
  while (MYSQL_ROW row = mysql_fetch_row(result_exp->get())) {
    if (row[0] == nullptr) {
      return MakeUnexpected(MakeError(ErrorCode::kMySQLQueryFailed,
                                      "Failed to fetch result for unique column validation",
                                      database + "." + table + "." + column));
    }
    parts.push_back({row[0], row[1] == nullptr ? std::nullopt : std::make_optional<std::string>(row[1])});
  }

  if (!internal::HasSingleColumnUniqueIndex(parts, column)) {
    // Column is not a single-column PRIMARY KEY or UNIQUE KEY
    // Check if column exists and provide more specific error
    std::string column_check_query =
        "SELECT COUNT(*) FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = " +
        database_literal + " AND TABLE_NAME = " + table_literal + " AND COLUMN_NAME = " + column_literal;

    auto col_result_exp = Execute(column_check_query);
    if (!col_result_exp) {
      return MakeUnexpected(MakeError(col_result_exp.error().code(),
                                      "Failed to query column existence: " + col_result_exp.error().message(),
                                      database + "." + table + "." + column));
    }
    MYSQL_ROW col_row = mysql_fetch_row(col_result_exp->get());
    if ((col_row != nullptr) && (col_row[0] != nullptr)) {
      auto column_count = mygram::utils::ParseNumeric<int>(col_row[0]);
      if (!column_count.has_value()) {
        return MakeUnexpected(MakeError(ErrorCode::kMySQLInvalidSchema, "Invalid column count value",
                                        database + "." + table + "." + column));
      }
      if (*column_count == 0) {
        return MakeUnexpected(
            MakeError(ErrorCode::kMySQLColumnNotFound,
                      "Column '" + column + "' does not exist in table '" + database + "." + table + "'",
                      database + "." + table + "." + column));
      }
    }

    // Column exists but is not unique
    return MakeUnexpected(MakeError(ErrorCode::kMySQLDuplicateColumn,
                                    "Column '" + column + "' in table '" + database + "." + table +
                                        "' must be a single-column PRIMARY KEY or UNIQUE KEY. "
                                        "Composite keys are not supported.",
                                    database + "." + table + "." + column));
  }

  // A UNIQUE key admits NULL unless the column forbids it, and a NULL key value
  // cannot identify a row in either ingest path.
  const std::string nullable_query =
      "SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = " + database_literal +
      " AND TABLE_NAME = " + table_literal + " AND COLUMN_NAME = " + column_literal;
  auto nullable_exp = Execute(nullable_query);
  if (!nullable_exp) {
    return MakeUnexpected(MakeError(nullable_exp.error().code(),
                                    "Failed to query column nullability: " + nullable_exp.error().message(),
                                    database + "." + table + "." + column));
  }
  MYSQL_ROW nullable_row = mysql_fetch_row(nullable_exp->get());
  if ((nullable_row == nullptr) || (nullable_row[0] == nullptr)) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLQueryFailed, "Failed to fetch column nullability",
                                    database + "." + table + "." + column));
  }
  if (mygram::utils::EqualsAsciiCaseInsensitive(nullable_row[0], "YES")) {
    return MakeUnexpected(MakeError(ErrorCode::kMySQLInvalidSchema,
                                    "Column '" + column + "' in table '" + database + "." + table +
                                        "' is a UNIQUE KEY that allows NULL. Declare it NOT NULL: a NULL key value "
                                        "cannot identify a row.",
                                    database + "." + table + "." + column));
  }

  mygram::utils::StructuredLog()
      .Event("mysql_unique_column_validated")
      .Field("database", database)
      .Field("table", table)
      .Field("column", column)
      .Info();
  return {};
}

std::string Connection::GetMySQLErrorMessage() const {
  if (mysql_ != nullptr) {
    return std::string(mysql_error(mysql_));
  }
  return "MySQL handle not initialized";
}

}  // namespace mygramdb::mysql

// NOLINTEND(cppcoreguidelines-pro-bounds-pointer-arithmetic)

#endif  // USE_MYSQL
