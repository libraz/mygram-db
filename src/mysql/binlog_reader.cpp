/**
 * @file binlog_reader.cpp
 * @brief Binlog reader implementation - lifecycle management
 *
 * Contains constructors, destructor, Start, StartFromGtid, Stop,
 * GetCurrentGTID, SetCurrentGTID, and GetQueueSize.
 *
 * Note: This file contains MySQL binlog protocol parsing code.
 * Some modern C++ guidelines are relaxed for protocol compatibility.
 */

#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <utility>

#include "mysql/binlog_reader_internal.h"
#include "mysql/mariadb_binlog_stream.h"
#include "mysql/mysql_binlog_stream.h"
#include "server/server_types.h"  // For TableContext definition
#include "utils/structured_log.h"

// NOLINTBEGIN(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

namespace mygramdb::mysql {

// Single-table mode constructor (deprecated)
BinlogReader::BinlogReader(Connection& connection, index::Index& index, storage::DocumentStore& doc_store,
                           config::TableConfig table_config, config::MysqlConfig mysql_config, const Config& config,
                           server::ServerStats* stats)
    : connection_(connection),
      mysql_config_(std::move(mysql_config)),
      config_(config),
      current_gtid_(ConvertSingleGtidToRange(config.start_gtid)) {
  legacy_table_context_.name = table_config.name;
  legacy_table_context_.config = std::move(table_config);
  legacy_index_ = &index;
  legacy_doc_store_ = &doc_store;
  table_contexts_.emplace(legacy_table_context_.name, &legacy_table_context_);
  server_stats_.store(stats, std::memory_order_relaxed);
}

// Multi-table mode constructor
BinlogReader::BinlogReader(Connection& connection,
                           std::unordered_map<std::string, server::TableContext*> table_contexts,
                           config::MysqlConfig mysql_config, const Config& config, server::ServerStats* stats)
    : connection_(connection),
      table_contexts_(std::move(table_contexts)),
      mysql_config_(std::move(mysql_config)),
      config_(config),
      current_gtid_(ConvertSingleGtidToRange(config.start_gtid)) {
  server_stats_.store(stats, std::memory_order_relaxed);
}

BinlogReader::~BinlogReader() {
  Stop();
}

mygram::utils::Expected<void, mygram::utils::Error> BinlogReader::Start() {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // Serialize with Stop() to prevent Start() during cleanup.
  // This ensures all resources from a previous run are fully released
  // before creating new connections and threads.
  std::lock_guard<std::mutex> start_lock(stop_mutex_);

  // Clean up stale state if should_stop_ is set.
  // This can happen in two scenarios:
  // 1. Reader thread self-exited due to non-recoverable error (should_stop_=true, running_=true)
  //    The thread sets should_stop_ but does NOT clear running_ (to prevent Stop() join race).
  // 2. Previous Stop() completed but a race left should_stop_ set (should_stop_=true, running_=false)
  //
  // Since we hold stop_mutex_ here, and Stop() also requires stop_mutex_,
  // Stop() cannot be running concurrently. It's safe to join threads and reset.
  if (should_stop_.load()) {
    if (reader_thread_ && reader_thread_->joinable()) {
      reader_thread_->join();
      reader_thread_.reset();
    }
    if (worker_thread_ && worker_thread_->joinable()) {
      worker_thread_->join();
      worker_thread_.reset();
    }
    binlog_stream_.reset();
    binlog_connection_.reset();
    metadata_connection_.reset();
    should_stop_.store(false, std::memory_order_relaxed);
    running_ = false;
    mygram::utils::StructuredLog().Event("binlog_reader_stale_state_cleaned").Info();
  }

  // A monitored schema mismatch is not a transport failure. Replaying the
  // same DDL forever cannot repair it, so require an explicit state rebuild
  // (SYNC/DUMP LOAD calls SetCurrentGTID) or a new reader/configuration.
  if (schema_incompatible_.load(std::memory_order_acquire)) {
    SetLastError(MakeError(ErrorCode::kMySQLInvalidSchema,
                           "SCHEMA_INCOMPATIBLE: replication requires SYNC or a configuration change"));
    return MakeUnexpected(GetLastErrorObject());
  }

  // Atomically check and set running_ to prevent concurrent Start() calls
  bool expected = false;
  if (!running_.compare_exchange_strong(expected, true)) {
    SetLastError(MakeError(ErrorCode::kMySQLBinlogError, "Binlog reader is already running"));
    return MakeUnexpected(GetLastErrorObject());
  }
  starting_.store(true, std::memory_order_release);
  {
    std::scoped_lock lock(gtid_mutex_);
    replay_obstacles_.BeginRun(current_gtid_);
  }
  {
    std::scoped_lock lock(queue_mutex_);
    worker_failure_table_.reset();
  }

  // RAII guard to manage all resources on failure
  struct StartupGuard {
    std::atomic<bool>& running_flag;
    std::atomic<bool>& starting_flag;
    std::unique_ptr<std::thread>& worker_thread;
    std::unique_ptr<std::thread>& reader_thread;
    std::unique_ptr<Connection>& binlog_conn;
    std::unique_ptr<Connection>& metadata_conn;
    std::unique_ptr<IBinlogStream>& stream;
    std::atomic<bool>& should_stop;
    std::mutex& queue_mutex;
    std::condition_variable& queue_cv;
    std::condition_variable& queue_full_cv;
    bool success = false;

    StartupGuard(std::atomic<bool>& running, std::atomic<bool>& starting, std::unique_ptr<std::thread>& worker,
                 std::unique_ptr<std::thread>& reader, std::unique_ptr<Connection>& conn,
                 std::unique_ptr<Connection>& meta_conn, std::unique_ptr<IBinlogStream>& binlog_stream,
                 std::atomic<bool>& stop, std::mutex& event_mutex, std::condition_variable& event_cv,
                 std::condition_variable& event_full_cv)
        : running_flag(running),
          starting_flag(starting),
          worker_thread(worker),
          reader_thread(reader),
          binlog_conn(conn),
          metadata_conn(meta_conn),
          stream(binlog_stream),
          should_stop(stop),
          queue_mutex(event_mutex),
          queue_cv(event_cv),
          queue_full_cv(event_full_cv) {}

    ~StartupGuard() {
      if (success) {
        return;  // Success - don't clean up
      }

      // Failure - clean up all resources
      should_stop = true;
      { std::scoped_lock lock(queue_mutex); }
      queue_cv.notify_all();
      queue_full_cv.notify_all();

      // Join threads if they were created
      if (worker_thread && worker_thread->joinable()) {
        worker_thread->join();
      }
      if (reader_thread && reader_thread->joinable()) {
        reader_thread->join();
      }

      // Reset thread objects
      worker_thread.reset();
      reader_thread.reset();

      // Reset connections and stream
      stream.reset();
      binlog_conn.reset();
      metadata_conn.reset();

      // Clear running flag to allow future Start() calls.
      // Note: should_stop is NOT reset here — the next Start() call
      // sets should_stop_ = false explicitly before launching threads.
      running_flag = false;
      starting_flag.store(false, std::memory_order_release);
    }

    StartupGuard(const StartupGuard&) = delete;
    StartupGuard& operator=(const StartupGuard&) = delete;
    StartupGuard(StartupGuard&&) = delete;
    StartupGuard& operator=(StartupGuard&&) = delete;
  };

  StartupGuard guard(running_, starting_, worker_thread_, reader_thread_, binlog_connection_, metadata_connection_,
                     binlog_stream_, should_stop_, queue_mutex_, queue_cv_, queue_full_cv_);

  // Validate server_id (must be non-zero for replication)
  if (config_.server_id == 0) {
    SetLastError(
        MakeError(ErrorCode::kMySQLBinlogError, "server_id must be set to a non-zero value for binlog replication"));
    mygram::utils::LogBinlogError("invalid_server_id", current_gtid_, GetLastError());
    return MakeUnexpected(GetLastErrorObject());
  }

  // Check MySQL connection (reconnect if stale)
  if (!connection_.IsConnected()) {
    auto reconnect_result = connection_.Reconnect();
    if (!reconnect_result) {
      SetLastError(MakeError(ErrorCode::kMySQLDisconnected, "MySQL connection not established and reconnect failed"));
      mygram::utils::LogBinlogError("startup_failed", current_gtid_, GetLastError());
      return MakeUnexpected(GetLastErrorObject());
    }
  } else {
    // Connection appears alive but may be stale; verify with ping
    auto ping_result = connection_.Ping();
    if (!ping_result) {
      auto reconnect_result = connection_.Reconnect();
      if (!reconnect_result) {
        SetLastError(MakeError(ErrorCode::kMySQLDisconnected, "MySQL connection lost and reconnect failed"));
        mygram::utils::LogBinlogError("startup_failed", current_gtid_, GetLastError());
        return MakeUnexpected(GetLastErrorObject());
      }
    }
  }

  // Check if GTID mode is enabled (using main connection)
  auto gtid_mode_enabled = connection_.IsGTIDModeEnabled();
  if (!gtid_mode_enabled) {
    SetLastError(gtid_mode_enabled.error());
    mygram::utils::LogBinlogError("gtid_mode_query_failed", current_gtid_, GetLastError());
    return MakeUnexpected(GetLastErrorObject());
  }
  if (!*gtid_mode_enabled) {
    SetLastError(MakeError(ErrorCode::kMySQLGTIDNotEnabled,
                           "GTID mode is not enabled on MySQL server. "
                           "Please enable GTID mode (gtid_mode=ON) for binlog replication."));
    mygram::utils::LogBinlogError("gtid_mode_disabled", current_gtid_, GetLastError());
    return MakeUnexpected(GetLastErrorObject());
  }

  for (const auto& [table_name, ctx] : table_contexts_) {
    auto validate_result =
        connection_.ValidateUniqueColumn(ctx->config.database, ctx->config.name, ctx->config.primary_key);
    if (!validate_result) {
      std::string error_msg =
          "Primary key validation failed for table '" + table_name + "': " + validate_result.error().message();
      SetLastError(MakeError(validate_result.error().code(), error_msg, table_name));
      mygram::utils::StructuredLog()
          .Event("binlog_error")
          .Field("type", "primary_key_validation_failed")
          .Field("table", table_name)
          .Field("gtid", current_gtid_)
          .Field("error", error_msg)
          .Error();
      return MakeUnexpected(GetLastErrorObject());
    }
  }

  // Create dedicated connection for binlog reading
  // We need a separate connection because mysql_binlog_* functions
  // are blocking and cannot share a connection with other queries
  mygram::utils::StructuredLog()
      .Event("binlog_connection_init")
      .Field("gtid", current_gtid_)
      .Message("Creating dedicated binlog connection")
      .Info();
  // Use a short read timeout for the binlog connection so that Stop()
  // completes quickly. The reader thread checks should_stop_ after each
  // mysql_binlog_fetch() return, so this value bounds the max Stop() latency.
  binlog_connection_ = std::make_unique<Connection>(internal::MakeSubConfig(connection_.GetConfig(), 5));
  auto connect_result = binlog_connection_->Connect("binlog worker");
  if (!connect_result) {
    SetLastError(MakeError(ErrorCode::kMySQLConnectionFailed,
                           "Failed to create binlog connection: " + connect_result.error().message()));
    mygram::utils::LogBinlogError("connection_failed", current_gtid_, GetLastError());
    // StartupGuard will clean up binlog_connection_
    return MakeUnexpected(connect_result.error());
  }

  // Create dedicated metadata connection for column name queries (thread-safe)
  // This avoids using the main connection_ from the reader thread
  metadata_connection_ = std::make_unique<Connection>(internal::MakeSubConfig(connection_.GetConfig()));
  auto metadata_connect_result = metadata_connection_->Connect("metadata");
  if (!metadata_connect_result) {
    SetLastError(MakeError(ErrorCode::kMySQLConnectionFailed,
                           "Failed to create metadata connection: " + metadata_connect_result.error().message()));
    mygram::utils::LogBinlogError("metadata_connection_failed", current_gtid_, GetLastError());
    // StartupGuard will clean up
    return MakeUnexpected(metadata_connect_result.error());
  }

  // Capture the startup contract for only the configured PK/text/filter
  // columns. Post-DDL validation compares against these fingerprints, so
  // unrelated ADD COLUMN / ADD INDEX operations remain compatible. A DDL
  // replayed from before this capture is already reflected in it and compares
  // equal, including a stored generated column rewritten without row events.
  configured_schema_baselines_.clear();
  for (const auto& [table_name, ctx] : table_contexts_) {
    if (ctx == nullptr) {
      SetLastError(MakeError(ErrorCode::kMySQLInvalidSchema, "Null table context while capturing configured schema",
                             table_name));
      return MakeUnexpected(GetLastErrorObject());
    }
    auto schema = DDLSchemaValidator::Capture(*metadata_connection_, ctx->config);
    if (!schema) {
      SetLastError(schema.error());
      mygram::utils::StructuredLog()
          .Event("binlog_error")
          .Field("type", "configured_schema_capture_failed")
          .Field("table", table_name)
          .Field("error", schema.error().message())
          .Error();
      return MakeUnexpected(schema.error());
    }
    configured_schema_baselines_.emplace(table_name, std::move(*schema));
  }

  // Validate connection before starting replication
  if (!ValidateConnection()) {
    mygram::utils::LogBinlogError("validation_failed", current_gtid_, GetLastError());
    // StartupGuard will clean up binlog_connection_
    return MakeUnexpected(GetLastErrorObject());
  }
  mygram::utils::StructuredLog().Event("binlog_connection_validated").Field("gtid", current_gtid_).Info();

  // Create binlog stream protocol handler based on server flavor
  source_flavor_ = binlog_connection_->GetFlavor();
  if (source_flavor_ == ServerFlavor::kMariaDB) {
    binlog_stream_ = std::make_unique<MariaDBBinlogStream>();
    mygram::utils::StructuredLog().Event("binlog_stream_flavor").Field("flavor", "MariaDB").Info();
  } else {
    binlog_stream_ = std::make_unique<MySQLBinlogStream>();
    mygram::utils::StructuredLog().Event("binlog_stream_flavor").Field("flavor", "MySQL").Info();
  }

  should_stop_.store(false, std::memory_order_relaxed);
  active_threads_.store(2, std::memory_order_release);
  processing_failure_reconnect_requested_.store(ProcessingFailureKind::kNone, std::memory_order_relaxed);
  {
    std::scoped_lock lock(gtid_mutex_);
    position_state_.ResetApplied();
  }
  // Note: running_ is already set to true by compare_exchange_strong above

  // Reset debug log counters for this run
  no_data_log_count_ = 0;
  skip_log_count_ = 0;
  {
    std::lock_guard<std::mutex> lock(stream_startup_mutex_);
    stream_startup_state_ = StreamStartupState::kPending;
  }

  try {
    // Start worker thread first
    worker_thread_ = std::make_unique<std::thread>(&BinlogReader::WorkerThreadFunc, this);

    // Start reader thread
    reader_thread_ = std::make_unique<std::thread>(&BinlogReader::ReaderThreadFunc, this);

    // Start() is a stream-open contract, not merely a thread-spawn contract.
    // A caller may publish a SYNC generation immediately after this returns,
    // so fail synchronously if the first session setup/COM_BINLOG_DUMP cannot
    // be established.
    {
      std::unique_lock<std::mutex> lock(stream_startup_mutex_);
      constexpr auto kStreamOpenTimeout = std::chrono::seconds(30);
      const bool signalled = stream_startup_cv_.wait_for(lock, kStreamOpenTimeout, [this] {
        return stream_startup_state_ == StreamStartupState::kOpened ||
               stream_startup_state_ == StreamStartupState::kFailed;
      });
      if (!signalled) {
        SetLastError(MakeError(ErrorCode::kMySQLBinlogError, "Timed out opening initial binlog stream"));
        should_stop_.store(true, std::memory_order_release);
        WakeQueueWaiters();
        return MakeUnexpected(GetLastErrorObject());
      }
      if (stream_startup_state_ == StreamStartupState::kFailed) {
        should_stop_.store(true, std::memory_order_release);
        WakeQueueWaiters();
        return MakeUnexpected(GetLastErrorObject());
      }
    }

    mygram::utils::StructuredLog()
        .Event("binlog_reader_started")
        .Field("host", connection_.GetConfig().host)
        .Field("port", static_cast<uint64_t>(connection_.GetConfig().port))
        .Field("gtid", GetCurrentGTID())
        .Field("server_id", static_cast<int64_t>(config_.server_id))
        .Info();
    starting_.store(false, std::memory_order_release);
    guard.success = true;  // Mark start as successful - StartupGuard won't clean up
    return {};
  } catch (const std::exception& e) {
    SetLastError(MakeError(ErrorCode::kMySQLBinlogError, std::string("Failed to start threads: ") + e.what()));
    mygram::utils::LogBinlogError("thread_start_failed", GetCurrentGTID(), GetLastError());
    // StartupGuard destructor will clean up all resources automatically
    return MakeUnexpected(GetLastErrorObject());
  }
}

mygram::utils::Expected<void, mygram::utils::Error> BinlogReader::StartFromGtid(const std::string& gtid) {
  // Set the GTID position first
  SetCurrentGTID(gtid);

  // Then start the binlog reader (which will use the set GTID)
  return Start();
}

void BinlogReader::Stop() {
  // Serialize Stop() calls to prevent concurrent join races (#5)
  // This mutex ensures only one Stop() runs at a time, and subsequent
  // callers wait for the first to complete rather than racing on should_stop_.
  std::lock_guard<std::mutex> lock(stop_mutex_);

  const bool reader_joinable = reader_thread_ != nullptr && reader_thread_->joinable();
  const bool worker_joinable = worker_thread_ != nullptr && worker_thread_->joinable();
  // Even after both threads self-exit and IsRunning() becomes false, their
  // std::thread objects remain joinable and must be joined here.
  if (!running_.load(std::memory_order_acquire) && !reader_joinable && !worker_joinable) {
    return;
  }

  mygram::utils::StructuredLog().Event("binlog_reader_stopping").Info();
  should_stop_.store(true, std::memory_order_release);

  // Wake up worker thread
  WakeQueueWaiters();

  // Note: We cannot call binlog_connection_->Close() from this thread
  // because mysql_close() is not thread-safe when mysql_binlog_fetch()
  // is blocking in another thread. Instead, the binlog connection uses
  // read_timeout=5s so the reader thread checks should_stop_ within 5s
  // and exits gracefully.

  // Wait for threads to finish (reader will exit due to read timeout + should_stop_ check)
  // Always attempt to join regardless of running_ state (#6) - threads may have
  // self-exited due to errors but still need to be joined to avoid std::terminate.
  if (reader_thread_ && reader_thread_->joinable()) {
    reader_thread_->join();
    reader_thread_.reset();
  }

  if (worker_thread_ && worker_thread_->joinable()) {
    worker_thread_->join();
    worker_thread_.reset();
  }

  // Now it's safe to destroy connections and stream (all threads have exited)
  binlog_stream_.reset();
  binlog_connection_.reset();
  metadata_connection_.reset();

  running_ = false;
  starting_.store(false, std::memory_order_release);
  active_threads_.store(0, std::memory_order_release);
  should_stop_.store(false, std::memory_order_relaxed);  // Reset for next Start()
  processing_failure_reconnect_requested_.store(ProcessingFailureKind::kNone, std::memory_order_relaxed);
  mygram::utils::StructuredLog()
      .Event("binlog_reader_stopped")
      .Field("events_processed", static_cast<int64_t>(processed_events_.load()))
      .Info();
}

std::string BinlogReader::GetCurrentGTID() const {
  std::scoped_lock lock(gtid_mutex_);
  return current_gtid_;
}

void BinlogReader::SetCurrentGTID(const std::string& gtid) {
  {
    std::scoped_lock lock(gtid_mutex_);
    replay_obstacles_.ResolveBarriers(current_gtid_);
    current_gtid_ = ConvertSingleGtidToRange(gtid);
    position_state_.ResetApplied();
  }
  // SetCurrentGTID is used after SYNC/DUMP LOAD has replaced the indexed
  // state. That explicit operator action is the only in-process recovery from
  // a persistent schema incompatibility.
  schema_incompatible_.store(false, std::memory_order_release);
  SetLastError(mygram::utils::Error{});
  last_applied_unix_time_.store(
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count(),
      std::memory_order_release);
  mygram::utils::StructuredLog().Event("binlog_gtid_set").Field("gtid", gtid).Info();
}

std::optional<ReplayObstacle> BinlogReader::ReplayObstacleForSync(const std::string& table) const {
  std::scoped_lock lock(gtid_mutex_);
  replay_obstacles_.ResolveBarriers(current_gtid_);
  return replay_obstacles_.Find(table, current_gtid_);
}

void BinlogReader::ForgetReplayObstacles() {
  std::scoped_lock lock(gtid_mutex_);
  replay_obstacles_.ForgetPreviousRuns();
}

void BinlogReader::RecordReplayObstacle(ReplayObstacle reason, std::set<std::string> tables,
                                        BinlogReplayObstacles::Certainty certainty) {
  std::scoped_lock lock(gtid_mutex_);
  replay_obstacles_.Record(reason, std::move(tables), certainty);
}

int64_t BinlogReader::GetSecondsSinceLastApplied() const {
  const int64_t last_applied = GetLastAppliedUnixTime();
  if (last_applied <= 0) {
    return -1;
  }

  const int64_t now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  return std::max<int64_t>(0, now - last_applied);
}

size_t BinlogReader::GetQueueSize() const {
  std::scoped_lock lock(queue_mutex_);
  return event_queue_.size();
}

}  // namespace mygramdb::mysql

// NOLINTEND(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

#endif  // USE_MYSQL
