/**
 * @file server_orchestrator.h
 * @brief Server component lifecycle orchestration
 */

#ifndef MYGRAMDB_APP_SERVER_ORCHESTRATOR_H_
#define MYGRAMDB_APP_SERVER_ORCHESTRATOR_H_

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "app/exit_status.h"
#include "app/startup_loader.h"
#include "config/config.h"
#include "mysql/binlog_reader_interface.h"
#include "server/server_types.h"
#include "utils/error.h"
#include "utils/expected.h"

#ifdef USE_MYSQL
#include "mysql/binlog_reader.h"
#include "mysql/connection.h"
#endif

namespace mygramdb {

namespace server {
class TcpServer;
class HttpServer;
}  // namespace server

namespace app {

// Import Expected from utils namespace
using mygram::utils::Error;
using mygram::utils::Expected;

/**
 * @brief Tracks whether every configured table has its initial data.
 *
 * Every table starts uninitialized. A completed SYNC (operator or startup
 * loader), a startup dump restore or DUMP LOAD marks tables, and readiness
 * becomes true only after all configured tables are marked.
 */
class InitialDataReadinessTracker {
 public:
  explicit InitialDataReadinessTracker(const std::vector<config::TableConfig>& tables);

  void MarkTableInitialized(const std::string& table_name);
  [[nodiscard]] bool IsReady() const;
  /// True for initialized tables and for names outside the configured set.
  [[nodiscard]] bool IsTableInitialized(const std::string& table_name) const;

 private:
  mutable std::mutex mutex_;
  std::unordered_set<std::string> required_tables_;
  std::unordered_set<std::string> initialized_tables_;
};

/**
 * @brief Decide whether the reader starts before the server accepts clients.
 *
 * With a startup dump restore the reader starts after it, from the dump's
 * position. An empty start GTID is valid for a fresh MySQL instance and does
 * not keep the reader from starting.
 */
[[nodiscard]] bool ShouldStartBinlogReaderOnServerStart(const mysql::IBinlogReader* binlog_reader, bool restores_dump);

/**
 * @brief Start replication once the startup dump restore has finished.
 *
 * The server already listens, so a reader that cannot start is logged and the
 * process keeps running with replication stopped and readiness at not ready.
 *
 * @param restored Whether the restore succeeded; selects the logged consequence
 * @return Whether the reader started
 */
[[nodiscard]] bool StartBinlogReaderAfterRestore(mysql::IBinlogReader& binlog_reader, bool restored);

/**
 * @brief Conclude the replication catch-up that follows a startup dump restore.
 *
 * A failed catch-up stops the reader and is logged; the server keeps serving the
 * restored tables as not ready. A wait cancelled by shutdown also stops the
 * reader but is not reported as a failure.
 *
 * @param target_gtid Position the reader had to apply
 * @param catchup_result Outcome of waiting for @p target_gtid, or the failure to capture it
 * @return @p catchup_result
 */
Expected<void, mygram::utils::Error> FinishStartupCatchup(mysql::IBinlogReader& binlog_reader,
                                                          std::string_view target_gtid,
                                                          const Expected<void, mygram::utils::Error>& catchup_result);

#ifdef USE_MYSQL
class SourceInterrupter;
#endif

/// A dump restored at startup.
struct StartupDump {
  std::string filepath;
  std::string gtid;
};

/**
 * @brief Read the configured default dump into @p tables, leaving them unchanged on failure.
 *
 * The path is resolved like that of DUMP SAVE and DUMP LOAD, and the dump must
 * match the configuration, the MySQL source and, with replication, carry a GTID.
 *
 * @param expected_source_server_uuid UUID of the connected MySQL server
 * @param before_install Called once nothing can refuse the dump any more, right before @p tables change
 * @param cancelled Asked between parts of the dump until then; true ends the restore with kCancelled
 */
[[nodiscard]] Expected<StartupDump, mygram::utils::Error> ReadStartupDump(
    const config::Config& config, const std::string& dump_dir, const std::string& expected_source_server_uuid,
    std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>>& tables,
    const std::function<void()>& before_install = {}, const std::function<bool()>& cancelled = {});

#ifdef USE_MYSQL
/**
 * @brief Read the source's current position over a connection of its own.
 *
 * The main connection is idle while a dump is restored and may have died by then.
 * The source has @p max_wait to answer each statement; once @p stopping holds the wait ends with kCancelled.
 */
[[nodiscard]] Expected<std::string, mygram::utils::Error> ReadCatchupTarget(const config::MysqlConfig& mysql_config,
                                                                            std::chrono::seconds max_wait,
                                                                            const std::function<bool()>& stopping);
#endif

using LatestGtidProvider = std::function<Expected<std::string, mygram::utils::Error>()>;

/**
 * @brief Shutdown callbacks used to preserve teardown ordering after failures.
 *
 * Empty callbacks represent components that were not initialized or are
 * already stopped.
 */
struct ServerShutdownActions {
  std::function<void()> begin_shutdown;  ///< Runs first: stopping the HTTP server waits for its requests
  std::function<void()> stop_http_server;
  std::function<Expected<void, mygram::utils::Error>()> stop_tcp_server;
  std::function<void()> stop_binlog_reader;
  std::function<void()> close_mysql_connection;
};

/**
 * @brief Shutdown action that stops @p binlog_reader, empty only when there is none.
 *
 * A reader paused when shutdown begins can be restarted while the TCP server
 * drains, and it must not outlive that server's cache, so its state is not
 * consulted here; stopping a stopped reader does nothing.
 */
[[nodiscard]] std::function<void()> MakeBinlogReaderStopAction(mysql::IBinlogReader* binlog_reader);

/// The first shutdown action that failed.
struct ShutdownFailure {
  const char* component;  ///< Component the action belongs to, a string literal
  mygram::utils::Error error;
};

/**
 * @brief Run every configured shutdown action in dependency-safe order.
 *
 * An action fails by its result or by an exception. The first failure is
 * retained, but later actions still execute so replication and MySQL resources
 * never remain live solely because an earlier step failed.
 */
Expected<void, ShutdownFailure> StopServerComponentsBestEffort(const ServerShutdownActions& actions);

/**
 * @brief Bounded retry policy for the initial startup MySQL connection.
 *
 * Applies only to the eager connection performed during server startup, to
 * absorb the two-phase-startup timing gap where MySQL reports healthy but is
 * not yet accepting new connections. Ongoing replication reconnection to the
 * configured endpoint is handled separately by BinlogReader.
 */
struct StartupConnectRetryPolicy {
  int max_attempts;      ///< Total number of connection attempts (clamped to >= 1)
  int initial_delay_ms;  ///< Backoff delay before the first retry
  int max_delay_ms;      ///< Upper bound for the exponential backoff delay
};

/**
 * @brief Attempt a MySQL connection with bounded exponential-backoff retry.
 *
 * Retries startup connection failures until the attempt succeeds or the attempt
 * budget is exhausted. Refused credentials (kMySQLAuthFailed) return at once:
 * retrying cannot change the answer. A `mysql_connection_retry` structured log
 * event is emitted before each retry so the wait is observable.
 *
 * @param attempt   Callable performing a single connection attempt.
 * @param policy    Bounded retry policy (attempt count and backoff bounds).
 * @param sleep_ms  Callable sleeping for the given milliseconds (injected for testability).
 * @param shutdown_requested Consulted before and after every backoff; an empty function never cancels.
 * @return Expected<void, Error> - success, kCancelled once shutdown is requested,
 *         or the last connection error with its original code.
 */
Expected<void, mygram::utils::Error> ConnectWithStartupRetry(
    const std::function<Expected<void, mygram::utils::Error>()>& attempt, const StartupConnectRetryPolicy& policy,
    const std::function<void(int)>& sleep_ms, const std::function<bool()>& shutdown_requested = {});

/// Startup's report of a failed source connection, shared with `--check-source`; keeps the code.
[[nodiscard]] mygram::utils::Error DescribeStartupConnectFailure(const mygram::utils::Error& error);

/**
 * @brief Resolve the configured replication start GTID.
 *
 * Query failures while resolving the latest position are fatal. `snapshot`
 * starts from that latest position until a load or a restored dump sets its own,
 * so an uninitialized server never replays retained history from an empty set.
 * An empty returned GTID remains valid for a genuinely fresh server.
 * A bare UUID:N in `gtid=` means "through N" and comes back as UUID:1-N; a
 * position read from the source is returned as it is.
 */
Expected<std::string, mygram::utils::Error> ResolveReplicationStartGtid(std::string_view start_from,
                                                                        const LatestGtidProvider& latest_provider);

/**
 * @brief Decide whether startup needs an eager MySQL connection.
 */
[[nodiscard]] bool RequiresMysqlConnectionForStartup(const config::Config& config);

/**
 * @brief Orchestrates server component lifecycle
 *
 * Responsibilities:
 * - Initialize table contexts (Index, DocumentStore)
 * - Restore the startup dump (if dump.load_on_startup) and run the startup loader after listen
 * - Initialize MySQL connection and BinlogReader
 * - Start TCP/HTTP servers
 * - Register the callbacks that apply runtime variable changes to the servers
 *
 * Design Pattern: Facade + Lifecycle Manager
 * - Owns all server components (table contexts, MySQL, servers)
 * - Manages initialization and shutdown order
 *
 * Dependency Order:
 * 1. Table contexts (no dependencies)
 * 2. MySQL connection (independent)
 * 3. BinlogReader (requires MySQL + table contexts)
 * 4. TCP server (requires all above)
 * 5. HTTP server (requires TCP server's cache manager)
 * 6. Startup loader thread: dump restore, then loads from MySQL (requires listening servers)
 */
class ServerOrchestrator {
 public:
  /**
   * @brief Dependencies required by ServerOrchestrator
   *
   * Uses reference members for dependency injection (non-owning).
   * Lifetime managed by Application class.
   */
  struct Dependencies {
    // NOLINTBEGIN(cppcoreguidelines-avoid-const-or-ref-data-members) - Dependency injection pattern
    const config::Config& config;
    const std::string& dump_dir;
    // NOLINTEND(cppcoreguidelines-avoid-const-or-ref-data-members)
  };

  /**
   * @brief Create orchestrator with dependencies
   * @param deps Dependencies (non-owning references)
   * @return Expected with orchestrator instance or error
   */
  static Expected<std::unique_ptr<ServerOrchestrator>, mygram::utils::Error> Create(Dependencies deps);

  ~ServerOrchestrator();

  // Non-copyable, non-movable
  ServerOrchestrator(const ServerOrchestrator&) = delete;
  ServerOrchestrator& operator=(const ServerOrchestrator&) = delete;
  ServerOrchestrator(ServerOrchestrator&&) = delete;
  ServerOrchestrator& operator=(ServerOrchestrator&&) = delete;

  /**
   * @brief Initialize all components (tables, MySQL, servers)
   * @return Expected with void or error
   *
   * Initialization order:
   * 1. Table contexts (Index, DocumentStore)
   * 2. MySQL connection
   * 3. BinlogReader initialization
   * 4. Startup loader (built, not started)
   * 5. TCP server initialization
   * 6. HTTP server initialization (if enabled)
   *
   * Note: This method does NOT start servers (use Start() for that)
   * The failure carries the kind that decides the process exit status.
   */
  Expected<void, StartupFailure> Initialize();

  /**
   * @brief Start all server components
   * @return Expected with void or error
   *
   * This method starts:
   * - BinlogReader, unless a startup dump is restored first
   * - TCP server
   * - HTTP server (if enabled)
   * - Startup loader thread, after both listen; it restores the startup dump
   * Every start failure is kRuntime. A failure on the loader thread does not end the process.
   */
  Expected<void, StartupFailure> Start();

  /**
   * @brief Stop all server components (reverse order)
   *
   * Shutdown order:
   * 1. Startup loader (stopped and joined)
   * 2. TCP server refuses new long operations
   * 3. HTTP server (if running)
   * 4. TCP server
   * 5. BinlogReader
   * 6. MySQL connection
   *
   * The table contexts live until the orchestrator is destroyed.
   *
   * Every initialized component is given a shutdown attempt even if an
   * earlier component reports an error. The first error is returned after all
   * teardown actions complete.
   */
  Expected<void, mygram::utils::Error> Stop();

  /**
   * @brief Check if servers are running
   */
  bool IsRunning() const;

  const server::HttpServer* GetHttpServerForTesting() const { return http_server_.get(); }
  server::TcpServer* GetTcpServerForTesting() { return tcp_server_.get(); }

 private:
  ServerOrchestrator(Dependencies deps);

  // Initialization steps
  Expected<void, mygram::utils::Error> InitializeTables();
#ifdef USE_MYSQL
  Expected<void, StartupFailure> InitializeMySQL(SourceInterrupter& interrupter);
  /// Runs on the loader thread; returns false when shutdown cancelled it.
  bool RestoreStartupDump(const std::function<bool()>& cancelled);
  /// Fill every table from the startup dump; returns its GTID, or kCancelled once @p cancelled holds.
  Expected<std::string, mygram::utils::Error> InstallStartupDump(const std::function<bool()>& cancelled);
#endif
  /// Whether the startup loader has work: a dump to restore or tables to load.
  [[nodiscard]] bool StartupLoadRuns() const;
  Expected<void, mygram::utils::Error> InitializeBinlogReader();
  Expected<void, mygram::utils::Error> InitializeServers();
  Expected<void, mygram::utils::Error> StartInternal();
  /// Actions for the components that exist now, shared by Stop() and the startup rollback.
  ServerShutdownActions BuildShutdownActions();
  void RollbackPartialStartup() noexcept;
  void RegisterRuntimeCallbacks();
  void LogServerReadyOnce();
  std::unordered_map<std::string, server::TableContext*> BuildTableContextPointerMap();

  // Dependencies (non-owning)
  Dependencies deps_;

  // Owned components
  std::unordered_map<std::string, std::unique_ptr<server::TableContext>> table_contexts_;
#ifdef USE_MYSQL
  std::unique_ptr<mysql::Connection> mysql_connection_;
  std::unique_ptr<mysql::BinlogReader> binlog_reader_;
#endif
  InitialDataReadinessTracker initial_data_readiness_;
  // SYNC workers report to the loader until ~TcpServer drains them, so it outlives tcp_server_.
  std::unique_ptr<StartupLoader> startup_loader_;
  // ~ServerOrchestrator resets tcp_server_ before http_server_ and startup_loader_.
  std::unique_ptr<server::TcpServer> tcp_server_;
  std::unique_ptr<server::HttpServer> http_server_;

  // State
  std::atomic<bool> initialized_{false};
  std::atomic<bool> started_{false};
  std::atomic<bool> listening_{false};
  std::atomic<bool> server_ready_logged_{false};
};

}  // namespace app
}  // namespace mygramdb

#endif  // MYGRAMDB_APP_SERVER_ORCHESTRATOR_H_
