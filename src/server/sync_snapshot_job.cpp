/**
 * @file sync_snapshot_job.cpp
 * @brief SYNC worker: snapshot build, publication, rollback and replication hand-off
 */

#include "server/sync_operation_manager.h"

#ifdef USE_MYSQL

#include <sys/socket.h>

#include <exception>
#include <mutex>
#include <new>
#include <optional>

#include "cache/cache_manager.h"
#include "loader/initial_loader.h"
#include "mysql/binlog_reader_interface.h"
#include "mysql/connection.h"
#include "mysql/gtid_waiter.h"
#include "mysql/source_requirements.h"
#include "server/log_field_names.h"
#include "server/replication_pause_counter.h"
#include "utils/fd_guard.h"
#include "utils/log_or_drop.h"
#include "utils/structured_log.h"

namespace mygramdb::server {

namespace {

constexpr auto kSyncCatchupTimeout = std::chrono::seconds(60);

/// Message published in SyncState and SyncOutcome for a cancelled SYNC.
const char* CancelMessage(bool shutting_down) {
  return shutting_down ? "Server shutdown requested" : "Cancelled by user (SYNC STOP)";
}

/// Log `reason` field for a cancelled SYNC.
const char* CancelReason(bool shutting_down) {
  return shutting_down ? "shutdown" : "user_stop_request";
}

/// @p message, or a text that needs no memory when it cannot be copied.
std::string CopyMessage(const std::string& message) {
  return mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause, [&message] { return message; });
}

/**
 * @brief Reports how one SYNC run ended to the outcome observer, exactly once, on destruction.
 */
class OutcomeReporter {
 public:
  OutcomeReporter(const SyncOutcomeObserver& observer, SyncOutcome outcome)
      : observer_(observer), outcome_(std::move(outcome)) {}
  ~OutcomeReporter() {
    if (!recorded_) {
      Fail(mygram::utils::ErrorCode::kInternalError, "SYNC ended without reporting an outcome");
    }
    if (!observer_) {
      return;
    }
    try {
      observer_(outcome_);
    } catch (...) {
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("sync_outcome_observer_failed")
            .Field(log_fields::kFieldTable, outcome_.table)
            .Error();
      });
    }
  }
  OutcomeReporter(const OutcomeReporter&) = delete;
  OutcomeReporter& operator=(const OutcomeReporter&) = delete;
  OutcomeReporter(OutcomeReporter&&) = delete;
  OutcomeReporter& operator=(OutcomeReporter&&) = delete;

  void Fail(mygram::utils::ErrorCode code, std::string message) {
    outcome_.kind = SyncOutcomeKind::kFailed;
    outcome_.code = code;
    outcome_.message = std::move(message);
    recorded_ = true;
  }
  void Cancel(bool by_shutdown, std::string message) {
    outcome_.kind = by_shutdown ? SyncOutcomeKind::kCancelledByShutdown : SyncOutcomeKind::kCancelledByOperator;
    outcome_.code = mygram::utils::ErrorCode::kSuccess;
    outcome_.message = std::move(message);
    recorded_ = true;
  }
  void Complete() {
    outcome_.kind = SyncOutcomeKind::kCompleted;
    outcome_.code = mygram::utils::ErrorCode::kSuccess;
    outcome_.message.clear();
    recorded_ = true;
  }
  void SetSnapshotQuerySent(bool sent) { outcome_.snapshot_query_sent = sent; }

 private:
  const SyncOutcomeObserver& observer_;
  SyncOutcome outcome_;
  bool recorded_ = false;
};

}  // namespace

namespace internal {

std::optional<mysql::ReplayObstacle> SyncReplayObstacle(const mysql::IBinlogReader* reader, const std::string& table,
                                                        SyncOrigin origin) {
  if (reader == nullptr) {
    return std::nullopt;
  }
  auto obstacle = reader->ReplayObstacleForSync(table);
  if (origin == SyncOrigin::kStartupLoader && obstacle != mysql::ReplayObstacle::kUndecodableEvent) {
    return std::nullopt;
  }
  return obstacle;
}

const std::string& ChooseSyncRestartGtid(bool drained_is_replayable, const std::string& snapshot_gtid,
                                         const std::string& drained_gtid) {
  // An empty snapshot marker carries no position, so it cannot be used to skip
  // anything; fall back to the drained position and let the stream stall again
  // rather than resume from the beginning of the binlog.
  if (!drained_is_replayable && !snapshot_gtid.empty()) {
    return snapshot_gtid;
  }
  return drained_gtid;
}

mygram::utils::Error SyncHandoffError(const mysql::IBinlogReader& reader, const mygram::utils::Error& wait_error) {
  const auto code = reader.GetLastErrorCode();
  if (reader.IsRunning() || code == mygram::utils::ErrorCode::kSuccess) {
    return wait_error;
  }
  return mygram::utils::MakeError(code, reader.GetLastError());
}

}  // namespace internal

void SyncOperationManager::BuildSnapshotAsync(const std::string& table_name, SyncOutcome outcome) {
  using mygram::utils::ErrorCode;
  const SyncOrigin origin = outcome.origin;

  // Nothing may allocate before the try block below: this is the thread's entry, so it would end the process.

  // Update state under lock
  {
    std::lock_guard<std::mutex> lock(sync_mutex_);
    sync_states_[table_name].status =
        sync_states_[table_name].cancel_requested.load(std::memory_order_acquire) ? "CANCELLING" : "IN_PROGRESS";
    sync_states_[table_name].start_time = std::chrono::steady_clock::now();
    sync_states_[table_name].end_time.reset();
  }

  // Helper to update state safely
  auto update_state = [this, &table_name](auto&& updater) {
    std::lock_guard<std::mutex> lock(sync_mutex_);
    auto& state = sync_states_[table_name];
    updater(state);
    if (!state.end_time.has_value() &&
        (state.status == "COMPLETED" || state.status == "FAILED" || state.status == "CANCELLED")) {
      state.end_time = std::chrono::steady_clock::now();
    }
  };
  auto cancellation_requested = [this, &table_name]() {
    if (shutdown_requested_.load(std::memory_order_acquire)) {
      return true;
    }
    std::lock_guard<std::mutex> lock(sync_mutex_);
    const auto iter = sync_states_.find(table_name);
    return iter != sync_states_.end() && iter->second.cancel_requested.load(std::memory_order_acquire);
  };
  // Declared before SyncGuard so it reports after the table has left syncing_tables_.
  OutcomeReporter reporter(outcome_observer_, std::move(outcome));

  // The terminal state is published also when memory ran out: a message that cannot be built or copied is replaced.
  // Publishes CANCELLED; a rollback restart failure is appended to the message and fails replication.
  auto publish_cancelled = [&update_state, &reporter](bool shutting_down,
                                                      const std::optional<std::string>& restart_error = std::nullopt) {
    std::string cancel_msg = mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause, [&] {
      return restart_error.has_value()
                 ? CancelMessage(shutting_down) + ("; rollback replication restart failed: " + *restart_error)
                 : std::string(CancelMessage(shutting_down));
    });
    update_state([&cancel_msg, &restart_error](SyncState& state) {
      state.status = "CANCELLED";
      state.error_message = CopyMessage(cancel_msg);
      state.is_running = false;
      if (restart_error.has_value()) {
        state.replication_status = "FAILED";
      }
    });
    reporter.Cancel(shutting_down, std::move(cancel_msg));
  };
  auto publish_failure = [&update_state, &reporter](ErrorCode code, const std::string& error_msg,
                                                    bool replication_failed) {
    update_state([code, &error_msg, replication_failed](SyncState& state) {
      state.status = "FAILED";
      state.error_code = code;
      state.error_message = CopyMessage(error_msg);
      state.is_running = false;
      if (replication_failed) {
        state.replication_status = "FAILED";
      }
    });
    reporter.Fail(code, CopyMessage(error_msg));
  };
  // Publishes FAILED with its code, for SYNC STATUS and the outcome alike.
  auto publish_failed = [&publish_failure](ErrorCode code, const std::string& error_msg) {
    publish_failure(code, error_msg, false);
  };
  // Same as publish_failed, also marking replication FAILED.
  auto publish_replication_failed = [&publish_failure](ErrorCode code, const std::string& error_msg) {
    publish_failure(code, error_msg, true);
  };
  // Variables for replication restart on cancellation/failure/exception.
  // Declared before the try block so they are accessible in catch.
  mysql::IBinlogReader* reader = binlog_reader_;
  bool replication_was_running = false;
  std::optional<mysql::ReplayObstacle> replay_obstacle;
  std::string saved_gtid;
  std::optional<replication_pause::Scope> replication_pause_scope;
  TableContext* live_ctx = nullptr;
  std::unique_ptr<index::Index> candidate_index;
  std::unique_ptr<storage::DocumentStore> candidate_doc_store;
  bool live_state_swapped = false;
  bool replication_handed_off = false;
  bool reader_repositioned = false;
  uint64_t previous_bm25_total_length = 0;
  uint64_t previous_bm25_doc_count = 0;

  // RAII cleanup guard
  struct SyncGuard {
    SyncOperationManager* mgr;
    const std::string& table;
    SyncGuard(SyncOperationManager* manager, const std::string& table_name) : mgr(manager), table(table_name) {}
    ~SyncGuard() {
      {
        std::lock_guard<std::mutex> lock(mgr->syncing_tables_mutex_);
        mgr->syncing_tables_.erase(table);
      }
      mgr->syncing_tables_cv_.notify_all();
    }
    SyncGuard(const SyncGuard&) = delete;
    SyncGuard& operator=(const SyncGuard&) = delete;
    SyncGuard(SyncGuard&&) = delete;
    SyncGuard& operator=(SyncGuard&&) = delete;
  };
  SyncGuard guard(this, table_name);
  auto release_replication_pause = mygram::utils::ScopeGuard([&replication_pause_scope]() {
    if (replication_pause_scope.has_value() && replication_pause_scope->held()) {
      replication_pause_scope->Release();
    }
  });

  // Puts the reader back to its pre-SYNC position and state. Returns why it could not restart, if it could not.
  const auto restore_reader = [&](const std::string& restart_reason) -> std::optional<std::string> {
    if (replication_was_running) {
      auto restarted = RestartReplicationFromGtid(reader, saved_gtid, table_name, restart_reason);
      if (!restarted) {
        return restarted.error().message();
      }
    } else if (reader_repositioned) {
      reader->SetCurrentGTID(saved_gtid);
    }
    // Done: a later exception must not move the reader again.
    replication_was_running = false;
    reader_repositioned = false;
    return std::nullopt;
  };
  // Swaps the previous live state back and restores the reader to the position that state was applied up to.
  const auto roll_back_swap = [&](const std::string& restart_reason) -> std::optional<std::string> {
    if (replication_handed_off) {
      reader->Stop();
    }
    {
      std::unique_lock<mygram::utils::WriterTurnMutex> generation_lock(*live_ctx->generation_mutex);
      // Searches during the hand-off may have cached results computed from the discarded snapshot. Cleared
      // before the swap: a clear that throws leaves the whole rollback to be run again.
      auto* rollback_cache = cache_manager_.load(std::memory_order_acquire);
      if (rollback_cache != nullptr) {
        rollback_cache->ClearTable(table_name);
      }
      live_ctx->index->ReplaceWithLoaded(*candidate_index);
      live_ctx->doc_store->ReplaceWithLoaded(*candidate_doc_store);
      live_ctx->bm25_stats.SetCorpusStats(previous_bm25_total_length, previous_bm25_doc_count);
      std::lock_guard<std::mutex> replay_lock(live_ctx->replay_watermark->mutex);
      live_ctx->replay_watermark->snapshot_gtid.clear();
    }
    live_state_swapped = false;
    update_state([](SyncState& state) { state.replication_status.clear(); });
    return restore_reader(restart_reason);
  };

  try {
    if (before_worker_start_hook_) {
      before_worker_start_hook_();
    }
    if (cancellation_requested()) {
      publish_cancelled(shutdown_requested_.load(std::memory_order_acquire));
      return;
    }

    // Capture exactly one current configuration snapshot for this complete
    // operation. Immutable MySQL endpoints remain at their startup values,
    // while mutable settings must still come from one coherent snapshot.
    const auto current_config = GetCurrentConfigSnapshot();
    if (!current_config.has_value()) {
      publish_failed(ErrorCode::kInternalError, "Configuration not available");
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("sync_failed")
            .Field(log_fields::kFieldTable, table_name)
            .Field("error", "Configuration not available")
            .Error();
      });
      return;
    }

    // Connect to MySQL
    auto mysql_conn = std::make_unique<mysql::Connection>(mysql::BuildConnectionConfig(current_config->mysql));

    // Published before the request is read, so a concurrent stop either finds the socket or is seen here.
    const auto publish_transport = [this, &table_name, &cancellation_requested](mygram::utils::FDGuard transport) {
      {
        std::lock_guard<std::mutex> lock(loaders_mutex_);
        connecting_transports_[table_name] = std::move(transport);
      }
      if (cancellation_requested()) {
        std::lock_guard<std::mutex> lock(loaders_mutex_);
        InterruptSourceLocked(table_name);
      }
    };
    auto connect_result = [&]() {
      auto withdraw_transport = mygram::utils::ScopeGuard([this, &table_name]() {
        std::lock_guard<std::mutex> lock(loaders_mutex_);
        connecting_transports_.erase(table_name);
      });
      return mysql_conn->Connect("", publish_transport);
    }();
    if (!connect_result && !cancellation_requested()) {
      std::string error_msg = "Failed to connect: " + connect_result.error().message();
      publish_failed(connect_result.error().code(), error_msg);
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("sync_failed")
            .Field(log_fields::kFieldTable, table_name)
            .FieldError(mygram::utils::MakeError(connect_result.error().code(), error_msg))
            .Error();
      });
      return;
    }
    if (cancellation_requested()) {
      publish_cancelled(shutdown_requested_.load(std::memory_order_acquire));
      return;
    }

    // Get table context
    auto table_iter = table_contexts_.find(table_name);
    if (table_iter == table_contexts_.end()) {
      publish_failed(ErrorCode::kInternalError, "Table context not found");
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("sync_failed")
            .Field(log_fields::kFieldTable, table_name)
            .Field("error", "Table context not found")
            .Error();
      });
      return;
    }

    auto* ctx = table_iter->second;
    live_ctx = ctx;

    // Check for null pointers
    if (!ctx->index || !ctx->doc_store) {
      publish_failed(ErrorCode::kInternalError, "Table context has null index or doc_store");
      return;
    }

    // Build into isolated candidates. The live table remains untouched until
    // the complete MySQL snapshot has been validated. Pointer identity of the
    // live objects is preserved because BinlogReader retains TableContext
    // pointers for the lifetime of the server.
    candidate_index = std::make_unique<index::Index>(
        ctx->index->GetNgramSize(), ctx->index->GetKanjiNgramSize(), ctx->index->GetRoaringThreshold(),
        ctx->index->GetCrossBoundaryNgrams(), ctx->index->GetNormalizeNfkc(), ctx->index->GetNormalizeWidth(),
        ctx->index->GetNormalizeLower());
    candidate_doc_store = std::make_unique<storage::DocumentStore>();
    candidate_doc_store->SetStoreTexts(ctx->doc_store->IsStoreTextsEnabled());

    // Stop replication before taking the replacement snapshot. The reader is
    // global across every configured table, so its drained GTID is the only
    // safe restart point: restarting from the target table's snapshot GTID
    // would permanently skip the same interval for all non-target tables.
    // This relies on IBinlogReader::Stop()'s synchronous contract: after Stop()
    // returns, no binlog worker thread may write into index/doc_store.
    // Save the current GTID so we can restore replication if SYNC is
    // cancelled or fails.
    //
    // The drained GTID is unusable as a restart point when replaying from it
    // would only stop again. The reader is asked once it has stopped, because
    // it may stop on such an event up to the last moment.
    if (current_config->replication.enable && reader != nullptr && reader->IsRunning()) {
      if (replication_pause_counter_ != nullptr) {
        replication_pause_scope.emplace(*replication_pause_counter_);
        const bool first_pauser = replication_pause_scope->Acquire();
        if (!first_pauser) {
          publish_replication_failed(ErrorCode::kSyncAlreadyInProgress,
                                     "Replication is already paused by another operation");
          mygram::utils::LogOrDrop([&] {
            mygram::utils::StructuredLog()
                .Event("sync_failed")
                .Field(log_fields::kFieldTable, table_name)
                .Field("error", "Replication is already paused by another operation")
                .Error();
          });
          return;
        }
      }
      mygram::utils::StructuredLog()
          .Event("replication_stopping")
          .Field("operation", "sync")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", "stop_before_candidate_snapshot")
          .Info();
      reader->Stop();
      // Stop() is synchronous. Capture the position only after all worker
      // mutations have drained; a pre-Stop read can lag the actual live state.
      saved_gtid = reader->GetCurrentGTID();
      replication_was_running = true;
      if (replication_pause_counter_ != nullptr) {
        replication_pause_counter_->PublishDrainedGTID(saved_gtid);
      }
    } else if (current_config->replication.enable && reader != nullptr) {
      // A stopped reader still owns the only safe lower bound for non-target
      // tables. Starting from the target snapshot would silently skip their
      // backlog. The target watermark below makes replay from this position
      // safe even after a schema-incompatible stop.
      saved_gtid = reader->GetCurrentGTID();
    }
    if (current_config->replication.enable) {
      replay_obstacle = internal::SyncReplayObstacle(reader, table_name, origin);
    }

    // Build the initial load off to the side. Failure or cancellation simply
    // destroys these candidates and cannot erase the pre-SYNC live table.
    loader::InitialLoader loader(*mysql_conn, *candidate_index, *candidate_doc_store, ctx->config,
                                 current_config->mysql, current_config->build);

    auto loader_registration = RegisterLoaderScoped(table_name, &loader);
    if (cancellation_requested()) {
      loader.Cancel();
    }

    // Extract atomic pointers under sync_mutex_ to avoid dangling reference
    // if sync_states_ rehashes from concurrent insertions.
    std::atomic<uint64_t>* total_rows_ptr;
    std::atomic<uint64_t>* processed_rows_ptr;
    {
      std::lock_guard<std::mutex> lock(sync_mutex_);
      auto& state = sync_states_[table_name];
      total_rows_ptr = &state.total_rows;
      processed_rows_ptr = &state.processed_rows;
    }
    auto result = loader.Load([total_rows_ptr, processed_rows_ptr](const auto& progress) {
      total_rows_ptr->store(progress.total_rows, std::memory_order_relaxed);
      processed_rows_ptr->store(progress.processed_rows, std::memory_order_relaxed);
    });
    reporter.SetSnapshotQuerySent(loader.SnapshotQuerySent());
    UnregisterLoader(table_name);
    loader_registration.Release();

    // Handle cancellation (both shutdown and user-requested SYNC STOP)
    // Check if loader was cancelled OR shutdown was requested
    // Include the manager-level request flag as well as the loader flag. A
    // stop can race the narrow interval after the loader unregisters and
    // before this terminal-state check; it must still win over completion.
    bool was_cancelled = loader.IsCancelled() || cancellation_requested();

    if (was_cancelled) {
      uint64_t partial_rows = loader.GetProcessedRows();
      const bool shutting_down = shutdown_requested_.load(std::memory_order_acquire);
      const char* cancel_reason = CancelReason(shutting_down);

      mygram::utils::StructuredLog()
          .Event("sync_candidate_discarded")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", cancel_reason)
          .Field("partial_rows_discarded", partial_rows)
          .Field("message", "Candidate data discarded; live table preserved")
          .Warn();

      // Restart from the pre-SYNC position first: the terminal state reports how that went.
      publish_cancelled(shutting_down, restore_reader("sync_cancelled"));

      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("sync_cancelled")
            .Field(log_fields::kFieldTable, table_name)
            .Field("reason", cancel_reason)
            .Field("partial_rows", partial_rows)
            .Info();
      });
      return;
    }

    // Handle result
    if (result) {
      // SYNC succeeded
      std::string gtid = loader.GetStartGTID();
      uint64_t processed = loader.GetProcessedRows();

      std::string catchup_target_gtid;
      if (current_config->replication.enable && reader != nullptr) {
        auto catchup_target = mysql_conn->GetLatestGTID();
        if (!catchup_target) {
          std::string error_msg =
              "Snapshot built but post-snapshot GTID capture failed: " + catchup_target.error().message();
          if (const auto restart_error = restore_reader("sync_target_failed"); restart_error.has_value()) {
            error_msg += "; replication restart failed: " + *restart_error;
          }
          publish_replication_failed(catchup_target.error().code(), error_msg);
          mygram::utils::LogOrDrop([&] {
            mygram::utils::StructuredLog()
                .Event("sync_catchup_target_failed")
                .Field(log_fields::kFieldTable, table_name)
                .FieldError(catchup_target.error())
                .Error();
          });
          return;
        }
        catchup_target_gtid = *catchup_target;
      }

      const auto candidate_totals = candidate_doc_store->CountNormalizedTexts();

      // Provisional, reversible commit. ReplaceWithLoaded() swaps state, so
      // the candidates retain the complete old live table for rollback until
      // replication has restarted successfully.
      {
        std::unique_lock<mygram::utils::WriterTurnMutex> generation_lock(*ctx->generation_mutex);
        previous_bm25_total_length = ctx->bm25_stats.total_doc_length.load(std::memory_order_relaxed);
        previous_bm25_doc_count = ctx->bm25_stats.doc_count.load(std::memory_order_relaxed);
        // The shared reader must restart from the older drained position so
        // non-target tables do not lose commits made during this snapshot.
        {
          std::lock_guard<std::mutex> replay_lock(ctx->replay_watermark->mutex);
          ctx->replay_watermark->snapshot_gtid =
              (current_config->replication.enable && reader != nullptr) ? gtid : std::string{};
        }
        ctx->index->ReplaceWithLoaded(*candidate_index);
        ctx->doc_store->ReplaceWithLoaded(*candidate_doc_store);
        ctx->bm25_stats.SetCorpusStats(candidate_totals.code_points, candidate_totals.documents);
      }
      replication_handed_off = current_config->replication.enable && reader != nullptr;
      live_state_swapped = true;

      // Restart from the drained pre-SYNC position when the shared reader was
      // running. Replaying the target-table overlap is intentionally
      // idempotent, while advancing to the snapshot marker would skip
      // non-target events that committed during the rebuild.
      // Log replication configuration for debugging
      mygram::utils::StructuredLog()
          .Event("sync_replication_check")
          .Field(log_fields::kFieldTable, table_name)
          .Field("replication_enable", current_config->replication.enable)
          .Field("reader_exists", reader != nullptr)
          .Field("gtid_empty", gtid.empty())
          .Field("gtid", gtid)
          .Info();

      // The exception is a position that cannot be replayed from, where the
      // snapshot marker is the only one the stream can move forward from.
      // Non-target tables lose the interval, but the stream could not have
      // crossed it to deliver it. Each of them needs its own SYNC.
      const std::string& restart_gtid = internal::ChooseSyncRestartGtid(!replay_obstacle.has_value(), gtid, saved_gtid);
      if (replay_obstacle.has_value() && restart_gtid != saved_gtid) {
        mygram::utils::StructuredLog()
            .Event("sync_skipping_undecodable_interval")
            .Field(log_fields::kFieldTable, table_name)
            .Field("reason", mysql::ToString(*replay_obstacle))
            .Field("stalled_gtid", saved_gtid)
            .Field("restart_gtid", gtid)
            .Field("message",
                   "Replication restarts past an interval it cannot replay; tables other than this one must be "
                   "synced to pick up what that interval wrote")
            .Warn();
      }
      const auto publish_cancelled_after_rollback = [&](const std::optional<std::string>& restart_error) {
        const bool shutting_down = shutdown_requested_.load(std::memory_order_acquire);
        publish_cancelled(shutting_down, restart_error);
        mygram::utils::LogOrDrop([&] {
          mygram::utils::StructuredLog()
              .Event("sync_cancelled")
              .Field(log_fields::kFieldTable, table_name)
              .Field("reason", CancelReason(shutting_down))
              .Field("message", "Snapshot discarded after swap; live table restored")
              .Info();
        });
      };

      bool replication_started = false;
      if (replication_handed_off) {
        // If replication is still running (e.g., was not stopped earlier because
        // it wasn't enabled at that point), stop it now before updating GTID.
        if (!replication_was_running && reader->IsRunning()) {
          reader->Stop();
        }

        // Always set GTID and start replication after SYNC
        mygram::utils::StructuredLog()
            .Event("sync_setting_gtid")
            .Field(log_fields::kFieldTable, table_name)
            .Field("gtid", restart_gtid)
            .Info();

        reader->SetCurrentGTID(restart_gtid);
        reader_repositioned = true;

        // Log before attempting to start replication
        mygram::utils::StructuredLog()
            .Event("sync_starting_replication")
            .Field(log_fields::kFieldTable, table_name)
            .Field("gtid", restart_gtid)
            .Field("reader_running", reader->IsRunning())
            .Info();

        auto start_result = reader->Start();
        std::optional<mygram::utils::Error> handoff_error;
        if (!start_result) {
          handoff_error = start_result.error();
        } else {
          auto catchup_result = mysql::WaitForAppliedPosition(*reader, catchup_target_gtid, kSyncCatchupTimeout,
                                                              std::chrono::milliseconds(10), cancellation_requested);
          if (!catchup_result) {
            handoff_error = catchup_result.error();
          }
        }

        if (handoff_error.has_value()) {
          handoff_error = internal::SyncHandoffError(*reader, *handoff_error);
          // Do not expose a snapshot whose replication hand-off failed. Swap
          // the exact previous states back into place before reporting failure.
          const auto restart_error = roll_back_swap("sync_swap_rollback");
          if (cancellation_requested()) {
            publish_cancelled_after_rollback(restart_error);
            return;
          }

          std::string error_msg = "Snapshot discarded because replication hand-off failed: " + handoff_error->message();
          if (restart_error.has_value()) {
            error_msg += "; rollback replication restart failed: " + *restart_error;
          }
          publish_replication_failed(handoff_error->code(), error_msg);
          mygram::utils::LogOrDrop([&] {
            mygram::utils::StructuredLog()
                .Event("sync_replication_handoff_failed")
                .Field(log_fields::kFieldTable, table_name)
                .Field("target_gtid", catchup_target_gtid)
                .FieldError(*handoff_error)
                .Error();
          });
          return;
        }

        replication_started = true;
        {
          std::lock_guard<std::mutex> replay_lock(ctx->replay_watermark->mutex);
          ctx->replay_watermark->snapshot_gtid.clear();
        }
        update_state([](SyncState& state) { state.replication_status = "STARTED"; });
        mygram::utils::StructuredLog()
            .Event("sync_completed")
            .Field(log_fields::kFieldTable, table_name)
            .Field("rows", processed)
            .Field("gtid", restart_gtid)
            .Field("catchup_target_gtid", catchup_target_gtid)
            .Field("replication_status", "started")
            .Info();
      } else {
        update_state([](SyncState& state) { state.replication_status = "DISABLED"; });
        mygram::utils::StructuredLog()
            .Event("sync_completed")
            .Field(log_fields::kFieldTable, table_name)
            .Field("rows", processed)
            .Field("replication_status", "disabled")
            .Info();
      }

      auto* cache_mgr = cache_manager_.load(std::memory_order_acquire);
      if (cache_mgr != nullptr) {
        cache_mgr->ClearTable(table_name);
        mygram::utils::StructuredLog()
            .Event("sync_cache_cleared")
            .Field(log_fields::kFieldTable, table_name)
            .Field("rows", processed)
            .Info();
      }

      // Publish COMPLETED only after stale cached results are gone. A stop
      // acknowledged before this point still wins: checking it under the same
      // lock that publishes COMPLETED leaves no window for a later stop to be
      // acknowledged and then ignored.
      bool cancel_acknowledged = false;
      update_state([&gtid, processed, replication_started, &cancel_acknowledged](SyncState& state) {
        if (state.cancel_requested.load(std::memory_order_acquire)) {
          cancel_acknowledged = true;
          return;
        }
        state.status = "COMPLETED";
        state.gtid = gtid;
        state.processed_rows = processed;
        state.is_running = false;
        if (!replication_started && state.replication_status.empty()) {
          state.replication_status = "DISABLED";
        }
      });
      if (cancel_acknowledged) {
        publish_cancelled_after_rollback(roll_back_swap("sync_cancelled"));
        return;
      }
      // The new table is final: an exception from here on must not move the reader that follows it.
      live_state_swapped = false;
      replication_was_running = false;
      reader_repositioned = false;
      if (replication_started) {
        reader->ForgetReplayObstacles();
      }

      if (completion_callback_) {
        completion_callback_(table_name);
      }
      reporter.Complete();
    } else {
      // SYNC failed. Only the isolated candidate contains partial data; the
      // live table remains byte-for-byte unchanged.
      std::string error_msg = result.error().message();

      // Check if error might be session timeout related
      bool is_timeout_related =
          (error_msg.find("disconnected") != std::string::npos || error_msg.find("timeout") != std::string::npos ||
           error_msg.find("connection") != std::string::npos || error_msg.find("Lost connection") != std::string::npos);

      if (is_timeout_related) {
        uint32_t session_timeout = current_config->mysql.session_timeout_sec;
        error_msg += " (check if session_timeout_sec=" + std::to_string(session_timeout) +
                     " is sufficient for snapshot duration)";
      }

      uint64_t partial_rows = loader.GetProcessedRows();

      mygram::utils::StructuredLog()
          .Event("sync_candidate_discarded")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", "sync_failed")
          .Field("partial_rows_discarded", partial_rows)
          .Field("message", "Partial candidate discarded; live table preserved")
          .Warn();

      // Restart from the pre-SYNC position first: the terminal state reports how that went.
      const auto restart_error = restore_reader("sync_failed");
      if (restart_error.has_value()) {
        error_msg += "; replication restart failed: " + *restart_error;
      }
      publish_failure(result.error().code(), error_msg, restart_error.has_value());
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("sync_failed")
            .Field(log_fields::kFieldTable, table_name)
            .FieldError(mygram::utils::MakeError(result.error().code(), error_msg))
            .Error();
      });
    }

  } catch (const std::exception& e) {
    // Restore the pre-SYNC state first: the terminal state reports how that went.
    std::optional<std::string> restart_error;
    try {
      restart_error = live_state_swapped ? roll_back_swap("sync_exception") : restore_reader("sync_exception");
    } catch (const std::exception& restore_failure) {
      // A table left on the discarded snapshot must not be served.
      if (live_state_swapped) {
        std::terminate();
      }
      const bool out_of_memory = dynamic_cast<const std::bad_alloc*>(&restore_failure) != nullptr;
      restart_error = mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause, [&] {
        return std::string(out_of_memory ? mygram::utils::kOutOfMemoryCause : restore_failure.what());
      });
    }
    const std::string error_msg = mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause, [&] {
      return restart_error.has_value() ? e.what() + ("; replication restart failed: " + *restart_error)
                                       : std::string(e.what());
    });
    publish_failure(ErrorCode::kInternalError, error_msg, restart_error.has_value());
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("sync_exception")
          .Field(log_fields::kFieldTable, table_name)
          .Field("error", error_msg)
          .Error();
    });
  }

  // Safety net: should already be false from terminal branch above
  update_state([](SyncState& state) { state.is_running = false; });
}

bool SyncOperationManager::InterruptSourceLocked(const std::string& table_name) {
  const auto transport = connecting_transports_.find(table_name);
  if (transport != connecting_transports_.end() && transport->second.Get() >= 0) {
    ::shutdown(transport->second.Get(), SHUT_RDWR);
  }
  const auto loader = active_loaders_.find(table_name);
  if (loader != active_loaders_.end()) {
    loader->second->Cancel();
  }
  return transport != connecting_transports_.end() || loader != active_loaders_.end();
}

void SyncOperationManager::RegisterLoader(const std::string& table_name, loader::InitialLoader* loader) {
  std::lock_guard<std::mutex> lock(loaders_mutex_);
  active_loaders_[table_name] = loader;
}

void SyncOperationManager::UnregisterLoader(const std::string& table_name) {
  std::lock_guard<std::mutex> lock(loaders_mutex_);
  active_loaders_.erase(table_name);
}

mygram::utils::ScopeGuard<std::function<void()>> SyncOperationManager::RegisterLoaderScoped(
    const std::string& table_name, loader::InitialLoader* loader) {
  RegisterLoader(table_name, loader);
  return mygram::utils::ScopeGuard<std::function<void()>>([this, table_name]() { UnregisterLoader(table_name); });
}

mygram::utils::Expected<void, mygram::utils::Error> SyncOperationManager::RestartReplicationFromGtid(
    mysql::IBinlogReader* reader, const std::string& gtid, const std::string& table_name, const std::string& reason) {
  if (reader == nullptr) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("replication_restart_skipped")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", reason)
          .Field("reader_null", true)
          .Warn();
    });
    return {};
  }

  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog()
        .Event("replication_restart")
        .Field(log_fields::kFieldTable, table_name)
        .Field("reason", reason)
        .Field("gtid", gtid)
        .Info();
  });

  // An empty position is a valid conservative lower bound during the first
  // manual SYNC: it means replay from the beginning. Skipping Start() here
  // would leave a previously-running reader permanently stopped.
  reader->SetCurrentGTID(gtid);

  if (shutdown_requested_.load(std::memory_order_acquire)) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("replication_restart_skipped")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", reason)
          .Field("shutting_down", true)
          .Info();
    });
    return {};
  }

  auto start_result = reader->Start();
  if (start_result) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("replication_restarted")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", reason)
          .Field("gtid", gtid)
          .Info();
    });
    return {};
  } else {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("replication_restart_failed")
          .Field(log_fields::kFieldTable, table_name)
          .Field("reason", reason)
          .Field("gtid", gtid)
          .FieldError(start_result.error())
          .Error();
    });
    return mygram::utils::MakeUnexpected(start_result.error());
  }
}

}  // namespace mygramdb::server

#endif  // USE_MYSQL
