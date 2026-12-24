/**
 * @file connection.h
 * @brief MySQL connection wrapper with GTID support
 */

#pragma once

#ifdef USE_MYSQL

#include <mysql.h>

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "mybinlog/mysql_gtid.h"
#include "mybinlog/server_flavor.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/fd_guard.h"

namespace mygramdb::mysql {

/// Database server flavor.
using ServerFlavor = mybinlog::ServerFlavor;

/**
 * Return the query for the GTID position actually available in this server's
 * binary log. MariaDB gtid_current_pos also includes gtid_slave_pos, which may
 * describe transactions this server cannot serve to a binlog client.
 */
const char* GetBinlogExecutedPositionQuery(ServerFlavor flavor);

/**
 * @brief Text of a MySQL GTID set in the form MygramDB stores and reports
 *
 * The entries and their order are those of mybinlog::GtidSet::ToString(), but a
 * single transaction prints as "N" rather than "N-N".
 */
std::string FormatGtidSet(const mybinlog::GtidSet& gtid_set);

/**
 * @brief Whether every transaction of one GTID position is in another
 *
 * Both operands are read as MariaDB GTID positions when both parse as one, and
 * as MySQL GTID sets otherwise.
 *
 * @return Whether @p available covers @p required, or kMySQLInvalidGTID when
 *         neither reading accepts both operands
 */
mygram::utils::Expected<bool, mygram::utils::Error> GtidPositionCovers(std::string_view required,
                                                                       std::string_view available);

/// MySQL error code: server connection lost (CR_SERVER_LOST)
constexpr unsigned int kMySQLErrServerLost = 2013;

/// MySQL error code: server has gone away (CR_SERVER_GONE_ERROR)
constexpr unsigned int kMySQLErrGoneAway = 2006;

/// MySQL error code: connection lost with a system error (CR_SERVER_LOST_EXTENDED)
constexpr unsigned int kMySQLErrServerLostExtended = 2055;

/// Server error codes that end a connection without saying anything about the statement or position.
constexpr unsigned int kMySQLErrServerShutdown = 1053;            ///< ER_SERVER_SHUTDOWN
constexpr unsigned int kMySQLErrAbortingConnection = 1152;        ///< ER_ABORTING_CONNECTION
constexpr unsigned int kMySQLErrNetReadError = 1158;              ///< ER_NET_READ_ERROR
constexpr unsigned int kMySQLErrNetReadInterrupted = 1159;        ///< ER_NET_READ_INTERRUPTED
constexpr unsigned int kMySQLErrNetErrorOnWrite = 1160;           ///< ER_NET_ERROR_ON_WRITE
constexpr unsigned int kMySQLErrNetWriteInterrupted = 1161;       ///< ER_NET_WRITE_INTERRUPTED
constexpr unsigned int kMariaDBErrConnectionKilled = 1927;        ///< MariaDB ER_CONNECTION_KILLED
constexpr unsigned int kMySQLErrClientInteractionTimeout = 4031;  ///< ER_CLIENT_INTERACTION_TIMEOUT

/// Server error codes for a statement cut off by a source-side execution time limit.
constexpr unsigned int kMySQLErrQueryTimeout = 3024;        ///< ER_QUERY_TIMEOUT
constexpr unsigned int kMariaDBErrStatementTimeout = 1969;  ///< MariaDB ER_STATEMENT_TIMEOUT

/// Whether a classified failure came from the source being unreachable or
/// interrupted, so running the same work again can succeed.
bool IsTransientSourceError(mygram::utils::ErrorCode code);

namespace internal {

/// Classify a native MySQL query error into the stable application error
/// domain. Kept visible for unit tests and connection-validator retry policy.
mygram::utils::ErrorCode ClassifyQueryErrorCode(unsigned int native_error);

/// Message for a failed query: the server's text, plus an operator hint when
/// the statement was cut off by a time limit the session could not lift.
std::string DescribeQueryError(unsigned int native_errno, const char* native_message);

/// Whether a native error ends the connection without saying anything about the
/// statement: the server went away, shut down, killed the connection, timed it
/// out, or the network failed. The binlog fetch and query paths share this set.
bool IsConnectionEndingError(unsigned int native_error);

/// Classify a native MySQL connect error into the stable application error
/// domain, separating refused credentials from an unreachable server.
mygram::utils::ErrorCode ClassifyConnectErrorCode(unsigned int native_error);

/// Binlog file and offset a consistent snapshot was opened at (MariaDB).
struct BinlogSnapshotPosition {
  std::string file;
  uint64_t offset = 0;
};

/// Pick Binlog_snapshot_file and Binlog_snapshot_position out of the
/// (Variable_name, Value) rows of `SHOW STATUS LIKE 'binlog_snapshot_%'`. An
/// absent, empty or non-numeric member is an error: the position cannot be
/// reconstructed from the rest.
mygram::utils::Expected<BinlogSnapshotPosition, mygram::utils::Error> ParseBinlogSnapshotStatus(
    const std::vector<std::pair<std::string, std::string>>& status_rows);

/// One part of a unique index, from information_schema.STATISTICS.
struct UniqueIndexPart {
  std::string index_name;
  std::optional<std::string> column;  ///< nullopt for a functional part
};

/// Whether some unique index consists of @p column alone, in full or by prefix.
bool HasSingleColumnUniqueIndex(const std::vector<UniqueIndexPart>& parts, const std::string& column);

}  // namespace internal

/**
 * @brief MySQL GTID representation
 */
struct GTID {
  std::string server_uuid;      // MySQL server UUID
  uint64_t transaction_id = 0;  // Transaction sequence number

  /**
   * @brief Parse GTID from string format (UUID:transaction_id)
   *
   * The text must be a MySQL GTID set holding one untagged interval: the UUID
   * is validated and stored in lowercase, and a range "UUID:start-end" yields
   * its end.
   *
   * @param gtid_str GTID string in format "UUID:transaction_id"
   * @return Expected<GTID, Error> with parsed GTID or kMySQLInvalidGTID
   */
  static mygram::utils::Expected<GTID, mygram::utils::Error> Parse(const std::string& gtid_str);

  /**
   * @brief Convert GTID to string format
   */
  [[nodiscard]] std::string ToString() const;

  bool operator==(const GTID& other) const {
    return server_uuid == other.server_uuid && transaction_id == other.transaction_id;
  }

  bool operator!=(const GTID& other) const { return !(*this == other); }
};

/**
 * @brief RAII wrapper for MYSQL_RES* to prevent memory leaks
 *
 * Custom deleter for std::unique_ptr that calls mysql_free_result
 */
struct MySQLResultDeleter {
  void operator()(MYSQL_RES* res) const {
    if (res != nullptr) {
      mysql_free_result(res);
    }
  }
};

/// Type alias for RAII-managed MYSQL_RES*
using MySQLResult = std::unique_ptr<MYSQL_RES, MySQLResultDeleter>;

/**
 * @brief MySQL connection wrapper
 *
 * Provides RAII wrapper around MySQL connection with GTID support
 */
class Connection {
 public:
  /**
   * @brief Connection configuration
   */
  // NOLINTBEGIN(readability-magic-numbers,cppcoreguidelines-avoid-magic-numbers) - Default MySQL
  // connection settings
  struct Config {
    std::string host = "localhost";
    uint16_t port = 3306;  // MySQL default port
    std::string user;
    std::string password;
    std::string database;
    uint32_t connect_timeout = 10;        // Default timeout in seconds
    uint32_t read_timeout = 30;           // Default timeout in seconds
    uint32_t write_timeout = 30;          // Default timeout in seconds
    uint32_t session_timeout_sec = 3600;  // Session timeout in seconds (default: 1 hour)
                                          // Prevents disconnection during long operations like snapshot building
    // SSL/TLS settings
    bool ssl_enable = false;
    std::string ssl_ca;
    std::string ssl_cert;
    std::string ssl_key;
    bool ssl_verify_server_cert = true;
  };
  // NOLINTEND(readability-magic-numbers,cppcoreguidelines-avoid-magic-numbers)

  /**
   * @brief Construct connection (not yet connected)
   */
  explicit Connection(Config config);

  /**
   * @brief Destructor - closes connection if open
   */
  ~Connection();

  // Non-copyable
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;

  // Movable
  Connection(Connection&& other) noexcept;
  Connection& operator=(Connection&& other) noexcept;

  /**
   * @brief Connect to MySQL server
   * @param context Optional context label for logging (e.g., "main", "binlog worker")
   * @param on_transport Given DuplicateTransport() once the server accepted the login, before the session is set up,
   *        so that another thread can end the setup
   * @return Expected<void, Error> - success or connection error
   */
  mygram::utils::Expected<void, mygram::utils::Error> Connect(
      const std::string& context = "", const std::function<void(mygram::utils::FDGuard)>& on_transport = {});

  /**
   * @brief Check if connection is alive
   */
  [[nodiscard]] bool IsConnected() const;

  /**
   * @brief Ping MySQL server to check if connection is still alive
   * @return Expected<void, Error> - success or ping error
   */
  mygram::utils::Expected<void, mygram::utils::Error> Ping();

  /**
   * @brief Reconnect to MySQL server
   * @param silent If true, skip info-level logging (use for expected reconnects like timeouts)
   * @return Expected<void, Error> - success or reconnection error
   */
  mygram::utils::Expected<void, mygram::utils::Error> Reconnect(bool silent = false);

  /**
   * @brief Close connection
   */
  void Close();

  /**
   * @brief Execute SQL query
   * @param query SQL query string
   * @return Expected<MySQLResult, Error> - RAII-managed MySQL result set or error
   */
  mygram::utils::Expected<MySQLResult, mygram::utils::Error> Execute(const std::string& query);

  /**
   * @brief Execute a query and retrieve its result one row at a time
   *
   * Unlike Execute(), this does not buffer the complete result in client
   * memory. The caller must fetch rows sequentially until mysql_fetch_row()
   * returns nullptr before issuing another query on this connection. If the
   * caller abandons the stream early, it must discard the connection.
   *
   * @param query SQL query string
   * @return Expected<MySQLResult, Error> - RAII-managed unbuffered result
   */
  mygram::utils::Expected<MySQLResult, mygram::utils::Error> ExecuteStreaming(const std::string& query);

  /**
   * @brief Cut the transport under an abandoned streaming result
   *
   * Freeing an unbuffered result reads every row still on the wire before it
   * returns. Shutting the socket down first makes that read end at once. The
   * connection is unusable afterwards and must be closed once the result is freed.
   */
  void ShutdownTransport();

  /**
   * @brief A second descriptor of the connected socket, invalid without one
   *
   * shutdown() on it ends a call blocked on this connection in another thread.
   * It stays valid after the client library has closed its own descriptor.
   */
  [[nodiscard]] mygram::utils::FDGuard DuplicateTransport() const;

  /**
   * @brief Execute SQL query without result set (INSERT/UPDATE/DELETE)
   * @param query SQL query string
   * @return Expected<void, Error> - success or query execution error
   */
  mygram::utils::Expected<void, mygram::utils::Error> ExecuteUpdate(const std::string& query);

  /// Error the last failed call left on the handle, classified and described; @p context goes to Error::context().
  [[nodiscard]] mygram::utils::Error LastQueryError(const std::string& context = "") const;

  /**
   * @brief Get current GTID executed on the server
   * @return GTID string (e.g., "uuid:1-10"), empty string if no GTID configured,
   *         or Error on query failure
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> GetExecutedGTID();

  /**
   * @brief Open a consistent snapshot and return the replication position to resume from
   *
   * Sets REPEATABLE READ for the session first, so a global READ UNCOMMITTED or
   * SERIALIZABLE cannot change what the snapshot reads or locks. The position is
   * flavor-specific:
   * - MySQL: the gtid_executed lower bound read BEFORE the snapshot. A commit is
   *   applied in the engine before it joins gtid_executed, so the bound never
   *   claims a transaction the snapshot cannot see; commits in the gap replay.
   * - MariaDB: a transaction joins gtid_binlog_pos before InnoDB can see it, so a
   *   pre-snapshot read could claim a commit the snapshot misses. The snapshot is
   *   opened first and its exact position is read on the same session
   *   (Binlog_snapshot_file/position, converted by BINLOG_GTID_POS).
   *
   * On failure after the snapshot began, the transaction is rolled back.
   *
   * @param before_snapshot_hook Test seam, called immediately before the snapshot starts
   * @return Canonical position text, empty when the server has no GTID yet, or Error
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> StartConsistentSnapshot(
      const std::function<void()>& before_snapshot_hook = {});

  /**
   * @brief Get purged GTID set (GTIDs no longer in binlog)
   * @return GTID string, empty string if not applicable (e.g., MariaDB),
   *         or Error on query failure
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> GetPurgedGTID();

  /**
   * @brief Set session GTID_NEXT for testing
   * @param gtid GTID to set (e.g., "AUTOMATIC" or specific GTID)
   * @return Expected<void, Error> - success or error
   */
  mygram::utils::Expected<void, mygram::utils::Error> SetGTIDNext(const std::string& gtid);

  /**
   * @brief Get server UUID
   * @return Server UUID string, or Error on query failure / malformed result
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> GetServerUUID();

  /**
   * @brief Read @@GLOBAL.lower_case_table_names
   * @return 0 (case-sensitive), 1 or 2 (case-insensitive), or Error on query failure / out-of-range value
   */
  mygram::utils::Expected<int, mygram::utils::Error> GetLowerCaseTableNames();

  /**
   * @brief Check if GTID mode is enabled on the server
   * @return true if GTID_MODE is ON, false if OFF, or Error on query failure
   */
  mygram::utils::Expected<bool, mygram::utils::Error> IsGTIDModeEnabled();

  /**
   * @brief Get latest GTID from SHOW BINARY LOG STATUS
   *
   * Returns the latest GTID position in the binlog.
   * This is useful for starting replication from the current position.
   *
   * @return Latest GTID string, empty string if no GTID is available yet,
   *         or Error on query failure / malformed result
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> GetLatestGTID();

  /**
   * @brief Validate that specified column is unique in the table
   *
   * Checks if the specified column is either:
   * - A PRIMARY KEY column
   * - A UNIQUE KEY column that is declared NOT NULL
   *
   * @param database Database name
   * @param table Table name
   * @param column Column name to validate
   * @return Expected<void, Error> - success if column is unique, error otherwise
   */
  mygram::utils::Expected<void, mygram::utils::Error> ValidateUniqueColumn(const std::string& database,
                                                                           const std::string& table,
                                                                           const std::string& column);

  [[nodiscard]] ServerFlavor GetFlavor() const { return flavor_; }
  [[nodiscard]] const std::string& GetServerVersion() const { return server_version_; }

  /**
   * @brief Get connection configuration
   */
  [[nodiscard]] const Config& GetConfig() const { return config_; }

  /**
   * @brief Get raw MYSQL handle
   */
  MYSQL* GetHandle() { return mysql_; }

 private:
  Config config_;
  MYSQL* mysql_ = nullptr;
  ServerFlavor flavor_ = ServerFlavor::kMySQL;
  std::string server_version_;

  /**
   * Capture and canonicalize the conservative replication lower bound that
   * must be read before START TRANSACTION WITH CONSISTENT SNAPSHOT. MySQL only.
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> CaptureSnapshotLowerBoundGTID();

  /**
   * Read the exact GTID position of the consistent snapshot open on this
   * session. MariaDB only.
   */
  mygram::utils::Expected<std::string, mygram::utils::Error> CaptureMariaDBSnapshotGTID();

  /**
   * @brief Get current MySQL client error message
   */
  [[nodiscard]] std::string GetMySQLErrorMessage() const;
};

/// Applies one client option, reporting whether the client library accepted it.
using MySQLOptionApplier = std::function<bool(enum mysql_option option, const void* value)>;

/**
 * @brief Apply the options that decide how credentials and rows cross the wire.
 *
 * Every option here is refused rather than warned about when the client library
 * rejects it. Leaving an unset option behind does not fall back to the
 * configured posture: the client default is SSL_MODE_PREFERRED, so a failed
 * SSL_MODE assignment turns a configuration that demands a verified server into
 * an opportunistic, unauthenticated one, and a failed CA assignment leaves
 * verification without the trust anchor it was told to use.
 *
 * The applier is a parameter so the refusal paths can be exercised without a
 * server; production passes one that calls mysql_options().
 */
[[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> ApplyMySQLTransportOptions(
    const Connection::Config& config, const MySQLOptionApplier& apply_option);

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
