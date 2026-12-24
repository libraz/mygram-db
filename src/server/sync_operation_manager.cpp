/**
 * @file sync_operation_manager.cpp
 * @brief SYNC operation manager implementation
 */
// Logging is exclusively via mygram::utils::StructuredLog. Direct spdlog usage is prohibited in server code.

#ifdef USE_MYSQL

#include "server/sync_operation_manager.h"

#include <iomanip>
#include <optional>
#include <sstream>
#include <thread>

#include "server/log_field_names.h"
#include "server/operation_names.h"
#include "server/replication_pause_counter.h"
#include "server/response_formatter.h"
#include "utils/fd_guard.h"
#include "utils/log_or_drop.h"
#include "utils/memory_utils.h"
#include "utils/structured_log.h"
#include "utils/writer_turn_mutex.h"

namespace mygramdb::server {

namespace {
constexpr int kDefaultSyncWaitTimeoutSec = 30;
}  // namespace

SyncOperationManager::SyncOperationManager(const std::unordered_map<std::string, TableContext*>& table_contexts,
                                           const config::Config* full_config, mysql::IBinlogReader* binlog_reader,
                                           replication_pause::Counter* replication_pause_counter,
                                           cache::CacheManager* cache_manager,
                                           OperationCoordinator* operation_coordinator)
    : table_contexts_(table_contexts),
      full_config_(full_config),
      binlog_reader_(binlog_reader),
      replication_pause_counter_(replication_pause_counter),
      operation_coordinator_(operation_coordinator != nullptr ? operation_coordinator : &owned_operation_coordinator_) {
  cache_manager_.store(cache_manager, std::memory_order_release);
}

void SyncOperationManager::SetCacheManager(cache::CacheManager* cache_manager) {
  cache_manager_.store(cache_manager, std::memory_order_release);
}

void SyncOperationManager::SetCurrentConfigProvider(CurrentConfigProvider provider) {
  current_config_provider_ = std::move(provider);
}

void SyncOperationManager::SetCompletionCallback(CompletionCallback callback) {
  completion_callback_ = std::move(callback);
}

void SyncOperationManager::SetOutcomeObserver(SyncOutcomeObserver observer) {
  outcome_observer_ = std::move(observer);
}

std::optional<config::Config> SyncOperationManager::GetCurrentConfigSnapshot() const {
  if (current_config_provider_) {
    return current_config_provider_();
  }
  if (full_config_ != nullptr) {
    return *full_config_;
  }
  return std::nullopt;
}

namespace {

/// Joins in every case: a thread left joinable ends the process when its owner is destroyed.
void JoinSyncThread(const std::string& table_name, std::thread& thread) {
  if (mygram::utils::IsDebugLogEnabled()) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog().Event("sync_thread_joining").Field(log_fields::kFieldTable, table_name).Debug();
    });
  }
  thread.join();
}

}  // namespace

SyncOperationManager::~SyncOperationManager() {
  RequestShutdown();
  WaitForCompletion(kDefaultSyncWaitTimeoutSec);

  // Join all sync threads to ensure clean shutdown
  // IMPORTANT: Copy threads to local variable BEFORE joining to avoid deadlock.
  // If we hold sync_mutex_ while joining, and BuildSnapshotAsync tries to acquire
  // sync_mutex_, we will deadlock.
  std::unordered_map<std::string, std::thread> threads_to_join;
  {
    std::lock_guard<std::mutex> lock(sync_mutex_);
    threads_to_join = std::move(sync_threads_);
    sync_threads_.clear();
  }

  // Join threads WITHOUT holding sync_mutex_
  for (auto& [table_name, thread] : threads_to_join) {
    if (thread.joinable()) {
      JoinSyncThread(table_name, thread);
    }
  }
}

// StartSync uses a two-phase locking pattern to safely reuse table-name slots
// in sync_threads_ while never holding sync_mutex_ across a thread join.
//
// Step 1 (under sync_mutex_):
//   - Validate table existence.
//   - Claim the server-wide long-operation slot; the worker keeps it until it
//     ends, so any concurrent StartSync, for any table, is refused here.
//   - Set is_running=true and status "JOINING_PREVIOUS", and MOVE any stale,
//     non-joined std::thread parked in sync_threads_ for this table out under
//     the lock. SYNC STATUS observes the transitional status meanwhile.
//
// Step 2 (lock released): join the moved-out thread. This is purely a
//   resource-cleanup step; no other locks are held.
//
// Step 3 (under sync_mutex_ again): check memory health, initialize
//   sync_states_[table_name] to STARTING, mark syncing_tables_, and publish
//   the new thread, which takes over the slot, into sync_threads_.
//
// Why we cannot hold sync_mutex_ across the previous_thread.join(): the
// background BuildSnapshotAsync's terminal update_state lambda acquires
// sync_mutex_ to publish "COMPLETED"/"FAILED". Holding sync_mutex_ here would
// deadlock against that.
//
// Why JOINING_PREVIOUS: it gives the join window a distinct, non-IDLE status
// for SYNC STATUS. Exclusion against a duplicate launch comes from the slot.
mygram::utils::Expected<std::string, mygram::utils::Error> SyncOperationManager::StartSync(
    const std::string& table_name, SyncOrigin origin) {
  mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // Reject any new SYNC once RequestShutdown() has been called: no new
  // long-running operations are accepted; existing ones are cancelled and
  // joined, so a SYNC started now could never make progress.
  //
  // The acquire fence pairs with the release-store in RequestShutdown()
  // so any state RequestShutdown() published before flipping the flag
  // (e.g. cancellation of in-flight loaders) is visible here.
  if (shutdown_requested_.load(std::memory_order_acquire)) {
    return MakeUnexpected(MakeError(ErrorCode::kServerShuttingDown,
                                    "Cannot start SYNC for '" + table_name + "': server is shutting down"));
  }

  // Step 1: validation + grab any stale thread under the lock.
  std::thread previous_thread;
  std::string previous_status;
  OperationCoordinator::Token operation_token;
  {
    std::unique_lock<std::mutex> lock(sync_mutex_);

    // Check if table exists
    if (table_contexts_.find(table_name) == table_contexts_.end()) {
      return MakeUnexpected(MakeError(ErrorCode::kSyncTableNotFound, "Table '" + table_name + "' not found"));
    }

    auto acquired = operation_coordinator_->Acquire(LongOperation::kSync, ops::kStartSync, table_name);
    if (!acquired) {
      return MakeUnexpected(acquired.error());
    }
    operation_token = std::move(*acquired);

    // Check if already running. is_running is true while a worker thread is
    // active OR while another StartSync is in its JOINING_PREVIOUS window.
    // Unreachable outside InstallSyncThreadForTest: both states hold the slot claimed above.
    if (sync_states_[table_name].is_running) {
      return MakeUnexpected(
          MakeError(ErrorCode::kSyncAlreadyInProgress, "SYNC already in progress for '" + table_name + "'"));
    }
    // Unreachable: JOINING_PREVIOUS lives only while its StartSync holds the slot claimed above.
    if (sync_states_[table_name].status == "JOINING_PREVIOUS") {
      return MakeUnexpected(MakeError(ErrorCode::kSyncAlreadyInProgress,
                                      "SYNC for '" + table_name + "' is being restarted; please retry shortly"));
    }

    // CRITICAL: claim the slot unconditionally before releasing the lock.
    // Concurrent StartSync racers checking is_running above must see this
    // claim and bail out, so only one racer proceeds to spawn the thread
    // in Step 3, including the first burst with no stale thread.
    previous_status = std::exchange(sync_states_[table_name].status, "JOINING_PREVIOUS");
    sync_states_[table_name].is_running = true;

    // Move any stale thread out of sync_threads_ for joining outside the
    // lock. The JOINING_PREVIOUS status is set above whether or not a stale
    // thread exists, so concurrent racers always observe a non-IDLE state.
    auto thread_iter = sync_threads_.find(table_name);
    if (thread_iter != sync_threads_.end() && thread_iter->second.joinable()) {
      previous_thread = std::move(thread_iter->second);
      sync_threads_.erase(thread_iter);
    }
  }

  // An exit before the state is initialized, an exception included, leaves the table as it was.
  auto withdraw_claim = mygram::utils::ScopeGuard([this, &table_name, &previous_status]() {
    std::lock_guard<std::mutex> lock(sync_mutex_);
    auto& state = sync_states_[table_name];
    state.status.swap(previous_status);
    state.is_running = false;
  });

  // Step 2: join the previous thread WITHOUT holding sync_mutex_, so that
  // its terminal update_state lambda (which itself acquires sync_mutex_) can
  // make progress.
  if (previous_thread.joinable()) {
    previous_thread.join();
  }

  // Step 3: re-acquire the lock and finish initialization.
  {
    std::unique_lock<std::mutex> lock(sync_mutex_);

    // Memory health check (deferred until after join so we use fresh data).
    auto health = mygram::utils::GetMemoryHealthStatus();
    if (health == mygram::utils::MemoryHealthStatus::CRITICAL) {
      return MakeUnexpected(MakeError(ErrorCode::kSyncMemoryCritical, "Memory critically low. Cannot start SYNC."));
    }

    // Log session timeout from the same live configuration source used by
    // the worker. Runtime SET changes must never fall back to startup config.
    const auto current_config = GetCurrentConfigSnapshot();
    uint32_t session_timeout =
        current_config.has_value() ? static_cast<uint32_t>(current_config->mysql.session_timeout_sec) : 0;
    mygram::utils::StructuredLog()
        .Event("sync_starting")
        .Field(log_fields::kFieldTable, table_name)
        .Field("session_timeout_sec", static_cast<uint64_t>(session_timeout))
        .Field("hint", "ensure session_timeout_sec is sufficient for snapshot duration")
        .Info();

    // From here a failure is published as FAILED. The table's thread slot exists before
    // the thread does, so storing the started thread cannot fail.
    withdraw_claim.Release();
    auto& state = sync_states_[table_name];
    try {
      {
        std::lock_guard<std::mutex> sync_lock(syncing_tables_mutex_);
        syncing_tables_.insert(table_name);
      }

      // is_running has been true since Step 1.
      state.cancel_requested = false;
      state.status = "STARTING";
      state.table_name = table_name;
      state.processed_rows = 0;
      state.error_code = ErrorCode::kSuccess;
      state.error_message.clear();
      state.replication_status.clear();
      state.end_time.reset();

      SyncOutcome outcome;
      outcome.table = table_name;
      outcome.origin = origin;
      auto& thread_slot = sync_threads_[table_name];
      thread_slot =
          std::thread([this, table_name, outcome = std::move(outcome), token = std::move(operation_token)]() mutable {
            BuildSnapshotAsync(table_name, std::move(outcome));
          });
    } catch (const std::exception& e) {
      state.is_running = false;
      state.status = "FAILED";
      state.error_code = ErrorCode::kSyncThreadCreationFailed;
      state.end_time = std::chrono::steady_clock::now();
      {
        std::lock_guard<std::mutex> sync_lock(syncing_tables_mutex_);
        syncing_tables_.erase(table_name);
      }
      syncing_tables_cv_.notify_all();
      state.error_message = std::string("Failed to create sync thread: ") + e.what();
      return MakeUnexpected(MakeError(ErrorCode::kSyncThreadCreationFailed, state.error_message));
    }
  }

  return ResponseFormatter::FormatStatus("SYNC STARTED table=" + table_name);
}

std::string SyncOperationManager::GetSyncStatus() {
  std::lock_guard<std::mutex> lock(sync_mutex_);

  std::ostringstream oss;
  bool any_active = false;

  for (const auto& [table_name, state] : sync_states_) {
    if (!state.is_running && state.status.empty()) {
      continue;
    }

    if (!any_active) {
      oss << "SYNC_STATUS\r\n";
    }
    any_active = true;
    oss << "table=" << ResponseFormatter::SanitizeDelimitedField(table_name)
        << " status=" << ResponseFormatter::SanitizeDelimitedField(state.status);

    if (state.status == "IN_PROGRESS") {
      uint64_t processed = state.processed_rows.load();
      double elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - state.start_time).count();
      double rate = elapsed > 0 ? static_cast<double>(processed) / elapsed : 0.0;

      if (state.total_rows > 0) {
        double percent = (100.0 * static_cast<double>(processed)) / static_cast<double>(state.total_rows);
        oss << " progress=" << processed << "/" << state.total_rows << " rows (" << std::fixed << std::setprecision(1)
            << percent << "%)";
      } else {
        oss << " progress=" << processed << " rows";
      }

      oss << " rate=" << std::fixed << std::setprecision(0) << rate << " rows/s";
    } else if (state.status == "COMPLETED") {
      uint64_t processed = state.processed_rows.load();
      const auto end_time = state.end_time.value_or(std::chrono::steady_clock::now());
      double elapsed = std::chrono::duration<double>(end_time - state.start_time).count();

      oss << " rows=" << processed << " time=" << std::fixed << std::setprecision(1) << elapsed << "s";

      if (!state.gtid.empty()) {
        oss << " gtid=" << ResponseFormatter::SanitizeDelimitedField(state.gtid);
      }
      oss << " replication=" << ResponseFormatter::SanitizeDelimitedField(state.replication_status);
    } else if (state.status == "FAILED") {
      oss << " rows=" << state.processed_rows.load() << " error=\""
          << ResponseFormatter::SanitizeDelimitedField(state.error_message) << "\"";
      if (!state.replication_status.empty()) {
        oss << " replication=" << ResponseFormatter::SanitizeDelimitedField(state.replication_status);
      }
    } else if (state.status == "CANCELLED") {
      oss << " error=\"" << ResponseFormatter::SanitizeDelimitedField(state.error_message) << "\"";
      if (!state.replication_status.empty()) {
        oss << " replication=" << ResponseFormatter::SanitizeDelimitedField(state.replication_status);
      }
    }

    oss << "\r\n";
  }

  if (!any_active) {
    return ResponseFormatter::FormatStatus(R"(SYNC_STATUS)"
                                           "\r\n"
                                           R"(status=IDLE message="No sync operation performed")"
                                           "\r\n"
                                           "END\r\n");
  }

  oss << "END\r\n";
  return ResponseFormatter::FormatStatus(oss.str());
}

std::string SyncOperationManager::StopSync(const std::string& table_name) {
  // Empty table_name means stop all.
  //
  // TOCTOU note: The stop-all path intentionally acquires syncing_tables_mutex_,
  // loaders_mutex_, and sync_mutex_ independently (not nested) to avoid deadlock
  // with BuildSnapshotAsync and other paths that hold these locks in different
  // combinations. This creates TOCTOU windows where a sync could complete or
  // start between the separate lock acquisitions. This is acceptable because:
  //   1. InitialLoader::Cancel() is idempotent -- calling it on an already-
  //      finished loader is a harmless no-op.
  //   2. A sync that starts after the snapshot of syncing_tables_ will simply
  //      not be cancelled by this particular StopSync call; the caller can
  //      retry or rely on RequestShutdown() for full cleanup.
  if (table_name.empty()) {
    std::vector<std::string> tables_to_stop;

    // Collect active sync tables (lock released before acquiring loaders_mutex_)
    {
      std::lock_guard<std::mutex> lock(syncing_tables_mutex_);
      tables_to_stop.assign(syncing_tables_.begin(), syncing_tables_.end());
    }

    if (tables_to_stop.empty()) {
      return ResponseFormatter::FormatError("No active SYNC operations to stop", mygram::utils::ErrorCode::kNotFound);
    }

    // Publish the cancellation request before looking up loaders. A worker
    // that has not registered its stack-local loader yet observes this flag
    // and cancels as soon as the loader is available.
    {
      std::lock_guard<std::mutex> lock(sync_mutex_);
      std::vector<std::string> cancellable;
      for (const auto& tbl : tables_to_stop) {
        auto state_iter = sync_states_.find(tbl);
        if (state_iter != sync_states_.end() && state_iter->second.is_running) {
          state_iter->second.cancel_requested.store(true, std::memory_order_release);
          state_iter->second.status = "CANCELLING";
          state_iter->second.error_message = "Cancellation requested by user";
          cancellable.push_back(tbl);
        }
      }
      tables_to_stop = std::move(cancellable);
    }
    // Only a SYNC that has not published its terminal state can still honour the request.
    if (tables_to_stop.empty()) {
      return ResponseFormatter::FormatError("No active SYNC operations to stop", mygram::utils::ErrorCode::kNotFound);
    }

    // Cancel all loaders that are already registered. Cancel() is idempotent.
    {
      std::lock_guard<std::mutex> lock(loaders_mutex_);
      for (const auto& tbl : tables_to_stop) {
        if (InterruptSourceLocked(tbl)) {
          mygram::utils::StructuredLog()
              .Event("sync_stop")
              .Field(log_fields::kFieldTable, tbl)
              .Field("source", "user_request")
              .Field("scope", "all")
              .Info();
        }
      }
    }

    // Do not join on the request dispatcher. The worker owns terminal-state
    // publication and is reaped by WaitForCompletion, restart, or destruction.
    return ResponseFormatter::FormatStatus("SYNC CANCELLATION REQUESTED count=" +
                                           std::to_string(tables_to_stop.size()));
  }

  // Stop a specific table. Signal only: never join on the request dispatcher.
  {
    std::lock_guard<std::mutex> sync_lock(sync_mutex_);
    {
      std::lock_guard<std::mutex> syncing_lock(syncing_tables_mutex_);
      if (syncing_tables_.find(table_name) == syncing_tables_.end()) {
        return ResponseFormatter::FormatError("No active SYNC operation for table: " + table_name,
                                              mygram::utils::ErrorCode::kNotFound);
      }
    }

    auto state_iter = sync_states_.find(table_name);
    if (state_iter == sync_states_.end() || !state_iter->second.is_running) {
      return ResponseFormatter::FormatError("No active SYNC operation for table: " + table_name,
                                            mygram::utils::ErrorCode::kNotFound);
    }
    state_iter->second.cancel_requested.store(true, std::memory_order_release);
    state_iter->second.status = "CANCELLING";
    state_iter->second.error_message = "Cancellation requested by user";

    // Cancel the loader if it is already registered. If not, the worker will
    // observe cancel_requested immediately after registration.
    {
      std::lock_guard<std::mutex> loader_lock(loaders_mutex_);
      if (InterruptSourceLocked(table_name)) {
        mygram::utils::StructuredLog()
            .Event("sync_stop")
            .Field(log_fields::kFieldTable, table_name)
            .Field("source", "user_request")
            .Info();
      }
    }
  }

  return ResponseFormatter::FormatStatus("SYNC CANCELLATION REQUESTED table=" + table_name);
}

void SyncOperationManager::RequestShutdown() {
  // Close coordinator admission before publishing the local flag. A racing
  // StartSync either acquired its token before this point and is cancelled
  // below, or is refused by the coordinator.
  operation_coordinator_->BlockNewOperationsForShutdown();
  shutdown_requested_.store(true, std::memory_order_release);

  // Interrupt every SYNC that is connecting or loading
  std::lock_guard<std::mutex> lock(loaders_mutex_);
  const auto interrupt = [this](const std::string& table_name) {
    mygram::utils::LogOrDrop([&table_name] {
      mygram::utils::StructuredLog()
          .Event("sync_cancelling")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", "shutdown_requested")
          .Info();
    });
    InterruptSourceLocked(table_name);
  };
  for (const auto& [table_name, transport] : connecting_transports_) {
    interrupt(table_name);
  }
  for (const auto& [table_name, loader] : active_loaders_) {
    interrupt(table_name);
  }
}

bool SyncOperationManager::WaitForCompletion(int timeout_sec) {
  mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(timeout_sec);

  {
    std::unique_lock<std::mutex> lock(syncing_tables_mutex_);
    while (!syncing_tables_.empty()) {
      if (syncing_tables_cv_.wait_until(lock, deadline) == std::cv_status::timeout) {
        // Check one more time after timeout (spurious wakeup protection)
        if (syncing_tables_.empty()) {
          break;
        }
        mygram::utils::LogOrDrop([&] {
          mygram::utils::StructuredLog()
              .Event("wait_all_sync_complete_timeout")
              .Field("timeout_sec", static_cast<uint64_t>(timeout_sec))
              .Warn();
        });
        return false;
      }
    }
  }

  // Each thread is moved together with its map node, which allocates nothing.
  while (true) {
    decltype(sync_threads_)::node_type completed;
    {
      std::lock_guard<std::mutex> sync_lock(sync_mutex_);
      std::lock_guard<std::mutex> tables_lock(syncing_tables_mutex_);
      for (auto iter = sync_threads_.begin(); iter != sync_threads_.end(); ++iter) {
        if (syncing_tables_.find(iter->first) == syncing_tables_.end() && iter->second.joinable()) {
          completed = sync_threads_.extract(iter);
          break;
        }
      }
    }
    if (completed.empty()) {
      break;
    }
    JoinSyncThread(completed.key(), completed.mapped());
  }

  return true;
}

void SyncOperationManager::WaitForCompletion() {
  mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
  {
    std::unique_lock<std::mutex> lock(syncing_tables_mutex_);
    syncing_tables_cv_.wait(lock, [this] { return syncing_tables_.empty(); });
  }

  std::unordered_map<std::string, std::thread> completed_threads;
  {
    std::lock_guard<std::mutex> sync_lock(sync_mutex_);
    std::lock_guard<std::mutex> tables_lock(syncing_tables_mutex_);
    completed_threads.swap(sync_threads_);
  }
  for (auto& [table_name, thread] : completed_threads) {
    if (thread.joinable()) {
      thread.join();
    }
  }
}

bool SyncOperationManager::IsAnySyncing() const {
  std::lock_guard<std::mutex> lock(syncing_tables_mutex_);
  return !syncing_tables_.empty();
}

std::unordered_set<std::string> SyncOperationManager::GetSyncingTables() const {
  std::lock_guard<std::mutex> lock(syncing_tables_mutex_);
  if (!syncing_tables_.empty() && full_config_ != nullptr && full_config_->replication.enable) {
    std::unordered_set<std::string> all_tables;
    all_tables.reserve(table_contexts_.size());
    for (const auto& [table_name, context] : table_contexts_) {
      (void)context;
      all_tables.insert(table_name);
    }
    return all_tables;
  }
  return syncing_tables_;
}

bool SyncOperationManager::GetSyncingTablesIfAny(std::vector<std::string>& out_tables) const {
  std::lock_guard<std::mutex> lock(syncing_tables_mutex_);
  if (syncing_tables_.empty()) {
    return false;
  }
  if (full_config_ != nullptr && full_config_->replication.enable) {
    out_tables.clear();
    out_tables.reserve(table_contexts_.size());
    for (const auto& [table_name, context] : table_contexts_) {
      (void)context;
      out_tables.push_back(table_name);
    }
  } else {
    out_tables.assign(syncing_tables_.begin(), syncing_tables_.end());
  }
  return true;
}

mygram::utils::Expected<void, mygram::utils::Error> SyncOperationManager::CheckNoSyncInProgress(
    std::string_view operation) const {
  std::vector<std::string> syncing_tables;
  if (!GetSyncingTablesIfAny(syncing_tables)) {
    // StartSync claims operation_coordinator_'s kSync token (Step 1, under
    // sync_mutex_) before it publishes the table into syncing_tables_ (Step
    // 3, after joining any stale worker thread). A caller landing in that
    // window must still see the SYNC-specific conflict here, or it passes
    // this check and only fails later against OperationCoordinator with the
    // generic "is in progress" error instead of kSyncAlreadyInProgress.
    auto active = operation_coordinator_->GetActive();
    if (!active.has_value() || active->type != LongOperation::kSync) {
      return {};
    }
    if (!active->detail.empty()) {
      syncing_tables.push_back(active->detail);
    }
  }
  // Build the conflict message in the historical format:
  //   "Cannot {operation} while SYNC is in progress for tables: a b c"
  std::ostringstream oss;
  oss << "Cannot " << operation << " while SYNC is in progress for tables:";
  for (const auto& table : syncing_tables) {
    oss << " " << table;
  }
  return mygram::utils::MakeUnexpected(
      mygram::utils::MakeError(mygram::utils::ErrorCode::kSyncAlreadyInProgress, oss.str()));
}

}  // namespace mygramdb::server

#endif  // USE_MYSQL
