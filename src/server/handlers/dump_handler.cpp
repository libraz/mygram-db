/**
 * @file dump_handler.cpp
 * @brief Handler for dump-related commands
 */

#include "server/handlers/dump_handler.h"

#include <spdlog/spdlog.h>
#include <sys/stat.h>

#include <cassert>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <optional>
#include <sstream>

#include "cache/cache_manager.h"
#include "server/dump_config_validator.h"
#include "server/dump_path.h"
#include "server/dump_shutdown.h"
#include "server/log_field_names.h"
#include "server/operation_coordinator.h"
#include "server/operation_names.h"
#include "server/protocol_constants.h"
#include "server/raised_failure.h"
#include "server/replication_pause_counter.h"
#include "server/replication_pause_guard.h"
#include "server/sync_operation_manager.h"
#include "server/table_catalog.h"
#include "server/table_generation_lock.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "storage/dump_source_identity.h"
#include "utils/fd_guard.h"
#include "utils/flag_guard.h"
#include "utils/log_or_drop.h"
#include "utils/structured_log.h"

#ifdef USE_MYSQL
#include "mysql/binlog_reader_interface.h"
#endif

namespace mygramdb::server {

std::string DumpHandler::Handle(const query::Query& query, ConnectionContext& conn_ctx) {
  (void)conn_ctx;  // Unused for dump commands

  switch (query.type) {
    case query::QueryType::DUMP_SAVE:
      return HandleDumpSave(query);
    case query::QueryType::DUMP_LOAD:
      return HandleDumpLoad(query);
    case query::QueryType::DUMP_VERIFY:
      return HandleDumpVerify(query);
    case query::QueryType::DUMP_INFO:
      return HandleDumpInfo(query);
    case query::QueryType::DUMP_STATUS:
      return HandleDumpStatus();
    default:
      return ResponseFormatter::FormatError("Invalid query type for DumpHandler",
                                            mygram::utils::ErrorCode::kInternalError);
  }
}

std::string DumpHandler::HandleDumpSave(const query::Query& query) {
#ifdef USE_MYSQL
  // Block if any table is currently syncing
  if (ctx_.sync_manager != nullptr) {
    auto check = ctx_.sync_manager->CheckNoSyncInProgress(ops::kSaveDump);
    if (!check) {
      return ResponseFormatter::FormatError(check.error());
    }
  }
#endif

  // Check if DUMP LOAD is in progress (block DUMP SAVE)
  if (ctx_.dump_load_in_progress.load()) {
    return ResponseFormatter::FormatError(
        "Cannot save dump while DUMP LOAD is in progress. "
        "Please wait for load to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }

  // Check if full_config is available
  if (ctx_.full_config == nullptr) {
    std::string error_msg = "Cannot save dump: server configuration is not available";
    mygram::utils::StructuredLog()
        .Event("dump_save_failed")
        .Field("reason", "config_not_available")
        .Field(log_fields::kFieldError, error_msg)
        .Error();
    return ResponseFormatter::FormatError(error_msg, mygram::utils::ErrorCode::kServerInitMissingDependency);
  }

  // A table without its initial load would be restored as complete; refuse before any state changes.
  if (!ctx_.initial_data.IsReady()) {
    return ResponseFormatter::FormatError(
        "Cannot save dump before every table has completed its initial load. "
        "Please wait for SYNC to complete.",
        mygram::utils::ErrorCode::kServerNotReady);
  }

  // Determine filepath
  auto resolved = ResolveDumpFilepath(query.filepath.empty() ? ctx_.full_config->dump.default_filename : query.filepath,
                                      ctx_.dump_dir);
  if (!resolved) {
    return ResponseFormatter::FormatError(resolved.error());
  }
  const std::string filepath = std::move(*resolved);

  std::shared_ptr<OperationCoordinator::Token> operation_token;
  if (ctx_.operation_coordinator != nullptr) {
    auto acquired = ctx_.operation_coordinator->Acquire(LongOperation::kDumpSave, ops::kSaveDump, filepath);
    if (!acquired) {
      return ResponseFormatter::FormatError(acquired.error());
    }
    operation_token = std::make_shared<OperationCoordinator::Token>(std::move(*acquired));
  }

  // Atomic test-and-set on dump_save_in_progress, bundled with a release-on-
  // scope-exit RAII guard via OperationGuard::TryAcquire.
  //
  // Do NOT split this into a separate load() + store(true) — that race
  // lets two concurrent DUMP SAVE clients both observe false and then both
  // store true, spawning duplicate worker threads. OperationGuard collapses
  // the test-and-set into a single atomic step. This matches the pattern in
  // SnapshotScheduler::TakeSnapshot, which is the other place that competes
  // for this flag (auto-snapshot vs. manual DUMP SAVE).
  //
  // On the async path, ownership of the flag transfers to the worker thread
  // (via flag_guard.Release() below) and the worker's own RAII guard resets
  // it. On the sync path / thread-creation-failure path, the guard's
  // destructor resets the flag.
  auto flag_guard = mygram::utils::OperationGuard::TryAcquire(ctx_.dump_save_in_progress);
  if (!flag_guard.engaged()) {
    return ResponseFormatter::FormatError(
        "Cannot save dump while another DUMP SAVE is in progress. "
        "Please wait for current save to complete or use DUMP STATUS to check progress.",
        mygram::utils::ErrorCode::kServerBusy);
  }
  if (ctx_.after_dump_save_flag_acquired) {
    ctx_.after_dump_save_flag_acquired();
  }
  if (ctx_.dump_load_in_progress.load()) {
    flag_guard.Release();
    return ResponseFormatter::FormatError(
        "Cannot save dump while DUMP LOAD is in progress. "
        "Please wait for load to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }
  if (ctx_.optimization_in_progress.load()) {
    flag_guard.Release();
    return ResponseFormatter::FormatError(
        "Cannot save dump while OPTIMIZE is in progress. "
        "Please wait for optimization to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }

  // Read the GTID only after operation admission and the competing-flag
  // checks. A request rejected during shutdown must not touch the reader, and
  // this one value is shared by the start log and worker admission result.
  std::string started_gtid;
#ifdef USE_MYSQL
  if (ctx_.binlog_reader != nullptr) {
    started_gtid = ctx_.binlog_reader->GetCurrentGTID();
    if (started_gtid.empty()) {
      return ResponseFormatter::FormatError(
          "Cannot save dump without GTID position. "
          "Please run SYNC command first to establish initial position.",
          mygram::utils::ErrorCode::kServerNotReady);
    }
  }
#endif

  // Capture the current GTID once for both async/sync log paths so the
  // dump_save_started event records the position the operator would expect
  // the dump to anchor against. We keep the field optional: empty/null reader
  // means we omit it rather than emit an empty string.
  auto log_dump_save_started = [&](const char* mode) {
    auto log = mygram::utils::StructuredLog()
                   .Event("dump_save_started")
                   .Field("filepath", filepath)
                   .Field("mode", mode)
                   .Field("tables", static_cast<uint64_t>(ctx_.table_catalog->GetTables().size()));
    if (!started_gtid.empty()) {
      log.Field("gtid", started_gtid);
    }
    log.Info();
  };

  // Initialize progress tracking and run async if progress tracking is available
  if (ctx_.dump_progress != nullptr) {
    log_dump_save_started("async");

    // Join any previous worker thread
    ctx_.dump_progress->JoinWorker();
    ctx_.dump_progress->Reset(DumpStatus::SAVING, filepath, ctx_.table_catalog->GetTables().size());

    // Start background worker thread.
    // NOTE: flag_guard.Dismiss() is intentionally AFTER thread creation: until
    // then this function owns the flag and publishes a failed start.
    //
    // StartWorker() performs the worker_thread assignment under
    // DumpProgress::mutex so it cannot race with JoinWorker() (called
    // from TcpServer::Stop()) on the unique_ptr itself. JoinWorker()
    // above has already drained any prior worker, satisfying the
    // StartWorker pre-condition.
    try {
      ctx_.dump_progress->StartWorker(
          [this, filepath, operation_token]() { DumpSaveWorker(filepath, operation_token); });
    } catch (const std::exception& e) {
      const auto failure = RaisedFailure(mygram::utils::ErrorCode::kStorageDumpWriteError, "Dump save", e);
      PublishSaveFailure(filepath, started_gtid, failure.error(), [&flag_guard, &operation_token] {
        flag_guard.Release();
        if (operation_token != nullptr) {
          operation_token->Release();
        }
      });
      return ResponseFormatter::FormatError("Dump save failed", failure.error().code());
    }

    // Thread created successfully — ownership of the dump_save_in_progress
    // flag transfers to the worker (DumpSaveWorker has its own RAII guard
    // that resets it at the end). Dismiss(), NOT Release(): we must NOT
    // clear the flag here, otherwise a concurrent client can observe false
    // and slip through compare_exchange before the worker even starts work.
    flag_guard.Dismiss();

    // Return immediately with started message (async mode)
    // Do NOT embed \r\n in the response -- the TCP protocol uses \r\n as the
    // frame terminator, so the client would truncate at the first \r\n.
    return ResponseFormatter::FormatStatus("DUMP_STARTED " + ResponseFormatter::SanitizeDelimitedField(filepath));
  }

  // Fallback: run synchronously if no progress tracking available (e.g., in tests)
  log_dump_save_started("sync");

  // DumpSaveWorker has its own RAII guard that resets the flag at the end,
  // so dismiss this guard (don't clear) and hand ownership to the worker.
  flag_guard.Dismiss();
  bool success = DumpSaveWorker(filepath, operation_token);

  // Check result and return appropriate response (sync mode)
  if (success) {
    return ResponseFormatter::FormatStatus("SAVED " + ResponseFormatter::SanitizeDelimitedField(filepath));
  }
  return ResponseFormatter::FormatError("Dump save failed", mygram::utils::ErrorCode::kStorageDumpWriteError);
}

bool DumpHandler::DumpSaveWorker(const std::string& filepath,
                                 const std::shared_ptr<OperationCoordinator::Token>& operation_token) {
  // The worker thread has no caller to propagate to, so nothing may leave this function.
  std::string gtid;
  mygram::utils::Expected<void, mygram::utils::Error> result;
  try {
    result = WriteSaveDump(filepath, gtid);
  } catch (const std::exception& e) {
    result = RaisedFailure(mygram::utils::ErrorCode::kStorageDumpWriteError, "Dump save", e);
  }

  const auto free_slots = [this, &operation_token] {
    ctx_.dump_save_in_progress.store(false, std::memory_order_release);
    if (operation_token != nullptr) {
      operation_token->Release();
    }
  };
  if (result) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("dump_save_completed")
          .Field("filepath", filepath)
          .Field("gtid", gtid)
          .Info();
    });
    PublishOutcome(filepath, nullptr, free_slots);
    ctx_.stats.RecordDumpSuccess();
    return true;
  }

  PublishSaveFailure(filepath, gtid, result.error(), free_slots);
  return false;
}

void DumpHandler::PublishOutcome(const std::string& filepath, const std::string* failure,
                                 const std::function<void()>& free_slots) {
  if (ctx_.dump_progress == nullptr) {
    free_slots();
  } else if (failure != nullptr) {
    ctx_.dump_progress->Fail(mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause, [failure] { return *failure; }),
                             free_slots);
  } else {
    // Without memory for the path, DUMP STATUS reports the completed save without one.
    ctx_.dump_progress->Complete(mygram::utils::BuildOr("", [&filepath] { return filepath; }), free_slots);
  }
}

void DumpHandler::PublishSaveFailure(const std::string& filepath, const std::string& gtid,
                                     const mygram::utils::Error& error, const std::function<void()>& free_slots) {
  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog()
        .Event("dump_save_failed")
        .Field("filepath", filepath)
        .Field("gtid", gtid)
        .FieldError(error)
        .Error();
  });
  const std::string failure = mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause,
                                                     [&error] { return "Failed to save dump: " + error.message(); });
  PublishOutcome(filepath, &failure, free_slots);
  ctx_.stats.IncrementDumpFailureManual();
}

mygram::utils::Expected<void, mygram::utils::Error> DumpHandler::WriteSaveDump(const std::string& filepath,
                                                                               std::string& gtid) {
#ifdef USE_MYSQL
  assert(ctx_.replication_pause_counter != nullptr);
  replication_pause::Guard replication_pause(ctx_.binlog_reader, *ctx_.replication_pause_counter,
                                             ctx_.replication_paused_for_dump, ctx_.shutdown_flag, "dump_save");
  const auto pause_result = replication_pause.Pause();
  gtid = pause_result.drained_gtid;
  if (pause_result.engaged) {
    mygram::utils::StructuredLog()
        .Event("replication_paused_for_dump")
        .Field("operation", "dump_save")
        .Field("gtid", gtid)
        .Field("filepath", filepath)
        .Field("auto_resume", "true")
        .Field("first_pauser", pause_result.first_pauser)
        .Info();
  }
#else
  gtid.clear();
#endif

  // Convert table contexts to format expected by dump API
  auto converted_contexts = ctx_.table_catalog->GetDumpableContexts();
  std::string source_server_uuid;
#ifdef USE_MYSQL
  if (ctx_.binlog_reader != nullptr) {
    source_server_uuid = ctx_.binlog_reader->GetSourceServerUUID();
  }
#endif

  // Call dump API (writes V2 format)
  mygram::utils::StructuredLog()
      .Event("dump_save_write_starting")
      .Field("filepath", filepath)
      .Field("gtid", gtid)
      .Field("tables", static_cast<uint64_t>(converted_contexts.size()))
      .Info();

  auto result = NameShutdownAsCause(storage::dump_v2::WriteDump(
      filepath, gtid, *ctx_.full_config, converted_contexts, nullptr, nullptr,
      [this](const std::string& table_name, size_t tables_processed) {
        if (ctx_.dump_progress != nullptr) {
          ctx_.dump_progress->UpdateTable(table_name, tables_processed);
        }
      },
      storage::dump_v2::RestoreLimits{
          static_cast<uint64_t>(ctx_.full_config->dump.restore_memory_budget_mb) * 1024ULL * 1024ULL,
          static_cast<uint64_t>(ctx_.full_config->dump.restore_max_section_mb) * 1024ULL * 1024ULL},
      source_server_uuid,
      [this] { return ctx_.shutdown_flag != nullptr && ctx_.shutdown_flag->load(std::memory_order_acquire); }));

  // The file is in place or not from here on, so nothing below may turn the result into an exception.
  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog()
        .Event("dump_save_write_finished")
        .Field("filepath", filepath)
        .Field("success", result.has_value() ? "true" : "false")
        .Field("error", result.has_value() ? "" : result.error().message())
        .Info();
  });

#ifdef USE_MYSQL
  auto restart_result = replication_pause.Restore();
  if (!restart_result) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("replication_restart_failed")
          .Field("operation", "dump_save")
          .Field(log_fields::kFieldGtid, gtid)
          .Field(log_fields::kFieldFilepath, filepath)
          .FieldError(restart_result.error())
          .Error();
    });
  }
#endif

  return result;
}

std::string DumpHandler::HandleDumpLoad(const query::Query& query) {
#ifdef USE_MYSQL
  // Check if any table is currently syncing (block DUMP LOAD)
  if (ctx_.sync_manager != nullptr) {
    auto check = ctx_.sync_manager->CheckNoSyncInProgress(ops::kLoadDump);
    if (!check) {
      return ResponseFormatter::FormatError(check.error());
    }
  }
#endif

  // Check if OPTIMIZE is in progress (block DUMP LOAD)
  if (ctx_.optimization_in_progress.load()) {
    return ResponseFormatter::FormatError(
        "Cannot load dump while OPTIMIZE is in progress. "
        "Please wait for optimization to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }

  // Check if DUMP SAVE is in progress (block DUMP LOAD)
  if (ctx_.dump_save_in_progress.load()) {
    return ResponseFormatter::FormatError(
        "Cannot load dump while DUMP SAVE is in progress. "
        "Please wait for save to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }

  // Validate filepath BEFORE mutating any replication or load-flag state.
  // Failing fast here leaves replication running when validation fails.
  if (query.filepath.empty()) {
    return ResponseFormatter::FormatError("DUMP LOAD requires a filepath", mygram::utils::ErrorCode::kQuerySyntaxError);
  }
  auto resolved = ResolveDumpFilepath(query.filepath, ctx_.dump_dir);
  if (!resolved) {
    return ResponseFormatter::FormatError(resolved.error());
  }
  std::string filepath = std::move(*resolved);

  OperationCoordinator::Token operation_token;
  if (ctx_.operation_coordinator != nullptr) {
    auto acquired = ctx_.operation_coordinator->Acquire(LongOperation::kDumpLoad, ops::kLoadDump, filepath);
    if (!acquired) {
      return ResponseFormatter::FormatError(acquired.error());
    }
    operation_token = std::move(*acquired);
  }

  // Atomic test-and-set on dump_load_in_progress, bundled with a release-on-
  // scope-exit RAII guard via OperationGuard::TryAcquire.
  //
  // Do NOT split this into a separate load() + later AtomicFlagGuard —
  // that race lets two concurrent DUMP LOAD clients both observe false and
  // then both proceed to stop replication / clear data, corrupting state.
  // OperationGuard::TryAcquire collapses the test-and-set into a single
  // atomic step, mirroring HandleDumpSave / TakeSnapshot.
  //
  // The flag stays set through every post-load step in InstallDump.
  auto loading_guard = mygram::utils::OperationGuard::TryAcquire(ctx_.dump_load_in_progress);
  if (!loading_guard.engaged()) {
    return ResponseFormatter::FormatError(
        "Cannot load dump while another DUMP LOAD is in progress. "
        "Please wait for current load to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }
  if (ctx_.dump_save_in_progress.load()) {
    loading_guard.Release();
    return ResponseFormatter::FormatError(
        "Cannot load dump while DUMP SAVE is in progress. "
        "Please wait for save to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }
  if (ctx_.optimization_in_progress.load()) {
    loading_guard.Release();
    return ResponseFormatter::FormatError(
        "Cannot load dump while OPTIMIZE is in progress. "
        "Please wait for optimization to complete.",
        mygram::utils::ErrorCode::kServerBusy);
  }

  // Publish the new operation before taking the generation locks below.
  // DUMP LOAD can wait there for an in-flight request, and without this
  // transition DUMP STATUS would keep reporting the previous DUMP SAVE as
  // COMPLETED for the entire wait (including its stale result filepath).
  if (ctx_.dump_progress != nullptr) {
    // A save worker publishes its outcome after giving up the slot; let it
    // finish so it cannot overwrite this operation's status.
    ctx_.dump_progress->JoinWorker();
    ctx_.dump_progress->Reset(DumpStatus::LOADING, filepath, ctx_.table_catalog->GetTables().size());
  }

  std::string gtid;
  storage::dump_format::IntegrityError integrity_error;
  bool installed = false;
  mygram::utils::Expected<void, mygram::utils::Error> result;
  try {
    result = InstallDump(filepath, gtid, integrity_error, installed);
  } catch (const std::exception& e) {
    result = RaisedFailure(mygram::utils::ErrorCode::kStorageDumpReadError, "Dump load", e);
  }

  const auto free_slots = [&loading_guard, &operation_token] {
    loading_guard.Release();
    operation_token.Release();
  };
  if (result) {
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("dump_load_completed")
          .Field(log_fields::kFieldFilepath, filepath)
          .Field(log_fields::kFieldGtid, gtid)
          .Info();
    });
    PublishOutcome(filepath, nullptr, free_slots);
    return ResponseFormatter::FormatLoadResponse(ResponseFormatter::SanitizeDelimitedField(filepath));
  }

  const std::string error_msg = mygram::utils::BuildOr(mygram::utils::kOutOfMemoryCause, [&] {
    std::string text = installed ? "Loaded dump from " + filepath + ", but replication could not be restarted: "
                                 : "Failed to load dump from " + filepath + ": ";
    text += result.error().message();
    if (!integrity_error.message.empty()) {
      text += " (" + integrity_error.message + ")";
    }
    return text;
  });
  // Dedicated event name (formerly server_error + operation=dump_load) so log
  // pipelines can filter dump_load failures without parsing a sub-field.
  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog()
        .Event("dump_load_failed")
        .Field("filepath", filepath)
        .FieldError(mygram::utils::MakeError(result.error().code(), error_msg))
        .Error();
  });
  PublishOutcome(filepath, &error_msg, free_slots);
  return ResponseFormatter::FormatError(mygram::utils::MakeError(result.error().code(), error_msg));
}

mygram::utils::Expected<void, mygram::utils::Error> DumpHandler::InstallDump(
    const std::string& filepath, std::string& gtid, storage::dump_format::IntegrityError& integrity_error,
    bool& installed) {
  std::string previous_gtid;

#ifdef USE_MYSQL
  assert(ctx_.replication_pause_counter != nullptr);
  replication_pause::Guard replication_pause(ctx_.binlog_reader, *ctx_.replication_pause_counter,
                                             ctx_.replication_paused_for_dump, ctx_.shutdown_flag, "dump_load");
  const auto pause_result = replication_pause.Pause();
  if (pause_result.engaged) {
    mygram::utils::StructuredLog()
        .Event("replication_paused")
        .Field("operation", "dump_load")
        .Field("reason", "automatic_pause_for_consistency")
        .Field("first_pauser", pause_result.first_pauser)
        .Info();
  }

  // Capture the comparison position only after a running reader has been
  // stopped and drained. The loaded position is supplied by ReadDump from the
  // same open/read operation, so validation does not depend on a TOCTOU-prone
  // DUMP INFO pre-read.
  previous_gtid = pause_result.drained_gtid;
#endif

  mygram::utils::StructuredLog().Event("dump_load_starting").Field(log_fields::kFieldFilepath, filepath).Info();

  // Convert table contexts to format expected by dump API
  auto converted_contexts = ctx_.table_catalog->GetDumpableContexts();

  // Taken right before the live tables are replaced, so that statistics answer
  // while the dump is read, and held until the cache is cleared and the BM25 statistics match: a request that
  // passed the loading flag before it was set would otherwise mix the old and the new contents.
  TableGenerationLocks generation_locks;

  storage::DumpSourceIdentity loaded_source_identity;
  std::string expected_source_server_uuid;
#ifdef USE_MYSQL
  if (ctx_.binlog_reader != nullptr) {
    expected_source_server_uuid = ctx_.binlog_reader->GetSourceServerUUID();
  }
#endif
  config::Config loaded_config;

  // Call dump API (auto-detects V1 or V2 format)
  auto result = NameShutdownAsCause(storage::dump_v2::ReadDump(
      filepath, gtid, loaded_config, converted_contexts, nullptr, nullptr, &integrity_error,
      [this, &previous_gtid, &expected_source_server_uuid, &loaded_source_identity](
          const config::Config& dump_config,
          const std::string& loaded_gtid) -> mygram::utils::Expected<void, mygram::utils::Error> {
        if (ctx_.full_config == nullptr) {
          // GTID validation below does not depend on the server config.
        } else {
          if (auto mismatch = FindDumpConfigMismatch(dump_config, *ctx_.full_config); mismatch.has_value()) {
            mygram::utils::StructuredLog()
                .Event("dump_load_rejected")
                .Field("reason", "tokenizer_config_mismatch")
                .Field("detail", *mismatch)
                .Error();
            return mygram::utils::MakeUnexpected(
                mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageVersionMismatch, *mismatch));
          }
          const auto& expected_mysql = ctx_.full_config->mysql;
          const auto& dump_mysql = dump_config.mysql;
          if (dump_mysql.host != expected_mysql.host || dump_mysql.port != expected_mysql.port ||
              dump_mysql.database != expected_mysql.database) {
            const std::string detail = "dump MySQL source does not match the configured host/port/database";
            mygram::utils::StructuredLog()
                .Event("dump_load_rejected")
                .Field("reason", "mysql_source_mismatch")
                .Field("detail", detail)
                .Error();
            return mygram::utils::MakeUnexpected(
                mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageVersionMismatch, detail));
          }
          if (auto source_mismatch =
                  storage::FindDumpSourceIdentityMismatch(loaded_source_identity, expected_source_server_uuid);
              source_mismatch.has_value()) {
            const std::string detail(source_mismatch->detail);
            mygram::utils::StructuredLog()
                .Event("dump_load_rejected")
                .Field("reason", std::string(source_mismatch->reason))
                .Field("detail", detail)
                .Error();
            return mygram::utils::MakeUnexpected(
                mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageVersionMismatch, detail));
          }
        }

#ifdef USE_MYSQL
        if (ctx_.binlog_reader != nullptr && !previous_gtid.empty() && loaded_gtid.empty()) {
          const std::string detail = "loaded GTID='" + loaded_gtid + "', previous GTID='" + previous_gtid + "'";
          mygram::utils::StructuredLog()
              .Event("dump_load_rejected")
              .Field("reason", "empty_loaded_gtid")
              .Field("loaded_gtid", loaded_gtid)
              .Field("previous_gtid", previous_gtid)
              .Field("detail", detail)
              .Error();
          return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageDumpReadError,
                                                                        "Cannot replace a non-empty GTID: " + detail));
        }
#else
        (void)loaded_gtid;
        (void)previous_gtid;
#endif
        return {};
      },
      ctx_.full_config == nullptr
          ? storage::dump_v2::RestoreLimits{}
          : storage::dump_v2::RestoreLimits{static_cast<uint64_t>(ctx_.full_config->dump.restore_memory_budget_mb) *
                                                1024ULL * 1024ULL,
                                            static_cast<uint64_t>(ctx_.full_config->dump.restore_max_section_mb) *
                                                1024ULL * 1024ULL},
      &loaded_source_identity,
      [this] { return ctx_.shutdown_flag != nullptr && ctx_.shutdown_flag->load(std::memory_order_acquire); },
      [this, &generation_locks] { generation_locks = LockTableGenerations(ctx_.table_catalog->GetTables()); }));

#ifdef USE_MYSQL
  if (result) {
    // A DUMP LOAD is an explicit position replacement even when the dump was
    // created before GTID was available. Any replay fence belongs to the
    // discarded generation and must not survive the load.
    for (const auto& [table_name, table_ctx] : ctx_.table_catalog->GetTables()) {
      (void)table_name;
      if (table_ctx->replay_watermark != nullptr) {
        std::lock_guard<std::mutex> replay_lock(table_ctx->replay_watermark->mutex);
        table_ctx->replay_watermark->snapshot_gtid.clear();
      }
    }
  }
  // Update GTID from loaded dump (if load was successful and GTID is available)
  // This must be done regardless of whether replication was running before,
  // to enable manual REPLICATION START after DUMP LOAD
  if (result && !gtid.empty() && ctx_.binlog_reader != nullptr) {
    ctx_.binlog_reader->SetCurrentGTID(gtid);
    mygram::utils::StructuredLog()
        .Event("replication_gtid_updated")
        .Field("gtid", gtid)
        .Field("source", "dump_load")
        .Info();
  }
#endif

  if (result) {
    // Clear search cache after successful load before replication can append
    // new mutations to the freshly loaded state.
    if (ctx_.cache_manager != nullptr) {
      ctx_.cache_manager->Clear();
    }

    // Rebuild BM25 corpus statistics from loaded documents while replication
    // is still paused. This prevents binlog-applied deltas from being
    // overwritten by the rebuild stores below.
    for (const auto& [table_name, table_ctx] : ctx_.table_catalog->GetTables()) {
      if (table_ctx->doc_store) {
        const auto totals = table_ctx->doc_store->CountNormalizedTexts();
        table_ctx->bm25_stats.SetCorpusStats(totals.code_points, totals.documents);
      }
    }

    // The complete table generation is now installed even if replication
    // cannot be restarted below. Overall readiness will still report that
    // replication failure separately, while data_initialized accurately
    // reflects the successful restore.
    for (const auto& [table_name, table_ctx] : ctx_.table_catalog->GetTables()) {
      (void)table_ctx;
      ctx_.initial_data.MarkTableInitialized(table_name);
    }
  }

  // The restart below waits for MySQL, and the replication worker it starts takes these locks.
  generation_locks.clear();
  installed = result.has_value();

#ifdef USE_MYSQL
  if (result) {
    auto restart_result = replication_pause.Restore();
    if (!restart_result) {
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("replication_restart_failed")
            .Field("operation", "dump_load")
            .FieldError(restart_result.error())
            .Error();
      });
      // The dump contents are already installed, but reporting success would
      // hide that replication remains stopped.
      result = std::move(restart_result);
    }
  }
#endif

  return result;
}

std::string DumpHandler::HandleDumpVerify(const query::Query& query) {
  if (query.filepath.empty()) {
    return ResponseFormatter::FormatError("DUMP VERIFY requires a filepath",
                                          mygram::utils::ErrorCode::kQuerySyntaxError);
  }
  auto resolved = ResolveDumpFilepath(query.filepath, ctx_.dump_dir);
  if (!resolved) {
    return ResponseFormatter::FormatError(resolved.error());
  }
  std::string filepath = std::move(*resolved);

  mygram::utils::StructuredLog().Event("dump_verify_starting").Field(log_fields::kFieldFilepath, filepath).Info();

  storage::dump_format::IntegrityError integrity_error;
  const auto restore_limits =
      ctx_.full_config == nullptr
          ? storage::dump_v2::RestoreLimits{}
          : storage::dump_v2::RestoreLimits{
                static_cast<uint64_t>(ctx_.full_config->dump.restore_memory_budget_mb) * 1024ULL * 1024ULL,
                static_cast<uint64_t>(ctx_.full_config->dump.restore_max_section_mb) * 1024ULL * 1024ULL};
  auto result = storage::dump_v2::VerifyDumpIntegrity(filepath, integrity_error, restore_limits);

  if (result) {
    mygram::utils::StructuredLog().Event("dump_verify_succeeded").Field(log_fields::kFieldFilepath, filepath).Info();
    return ResponseFormatter::FormatStatus("DUMP_VERIFIED " + ResponseFormatter::SanitizeDelimitedField(filepath));
  }

  std::string error_msg = "Dump verification failed for " + filepath + ": " + result.error().message();
  if (!integrity_error.message.empty()) {
    error_msg += " (" + integrity_error.message + ")";
  }
  // Dedicated event name (formerly server_error + operation=dump_verify).
  mygram::utils::StructuredLog()
      .Event("dump_verify_failed")
      .Field("filepath", filepath)
      .FieldError(mygram::utils::MakeError(result.error().code(), error_msg))
      .Error();
  return ResponseFormatter::FormatError(mygram::utils::MakeError(result.error().code(), error_msg));
}

std::string DumpHandler::HandleDumpInfo(const query::Query& query) {
  if (query.filepath.empty()) {
    return ResponseFormatter::FormatError("DUMP INFO requires a filepath", mygram::utils::ErrorCode::kQuerySyntaxError);
  }
  auto resolved = ResolveDumpFilepath(query.filepath, ctx_.dump_dir);
  if (!resolved) {
    return ResponseFormatter::FormatError(resolved.error());
  }
  std::string filepath = std::move(*resolved);

  mygram::utils::StructuredLog().Event("dump_info_reading").Field(log_fields::kFieldFilepath, filepath).Info();

  storage::dump_v2::DumpV2Info info;
  auto info_result = storage::dump_v2::GetDumpInfo(filepath, info);

  if (!info_result) {
    return ResponseFormatter::FormatError(
        mygram::utils::MakeError(info_result.error().code(),
                                 "Failed to read dump info from " + filepath + ": " + info_result.error().message()));
  }

  // Note: returning the full canonical filepath is intentional. TCP clients
  // connecting to MygramDB are assumed authenticated by network ACL (see
  // connection_acceptor.cpp CIDR check); they need the absolute path to use
  // it with subsequent DUMP LOAD. Do NOT redact this without first changing
  // DUMP LOAD to accept the basename and resolve it against the server-side
  // dump_dir.
  std::ostringstream result;
  result << protocol::kOkDumpInfoPrefix << " " << ResponseFormatter::SanitizeDelimitedField(filepath) << "\r\n";
  result << "version: " << info.version << "\r\n";
  result << "gtid: " << ResponseFormatter::SanitizeDelimitedField(info.gtid) << "\r\n";
  result << "tables: " << info.table_count << "\r\n";
  result << "flags: " << info.flags << "\r\n";
  result << "file_size: " << info.file_size << "\r\n";
  result << "timestamp: " << info.timestamp << "\r\n";
  result << "has_statistics: " << (info.has_statistics ? "true" : "false") << "\r\n";
  result << "END";

  return result.str();
}

std::string DumpHandler::HandleDumpStatus() {
  std::ostringstream result;
  result << protocol::kOkDumpStatusPrefix << "\r\n";

  // The snapshot is taken before the flags: an operation's flag is clear by the
  // time its outcome is visible, so this order never pairs a finished status
  // with that operation's own flag.
  std::optional<DumpProgress::Snapshot> progress;
  if (ctx_.dump_progress != nullptr) {
    progress = ctx_.dump_progress->GetSnapshot();
  }

  // Check dump save status
  bool save_in_progress =
      ctx_.dump_save_in_progress.load() || (progress.has_value() && progress->status == DumpStatus::SAVING);
  result << "save_in_progress: " << (save_in_progress ? "true" : "false") << "\r\n";

  // Check dump load status
  bool load_in_progress =
      ctx_.dump_load_in_progress.load() || (progress.has_value() && progress->status == DumpStatus::LOADING);
  result << "load_in_progress: " << (load_in_progress ? "true" : "false") << "\r\n";

  // Check if replication is paused for dump
  bool replication_paused = ctx_.replication_paused_for_dump.load();
  result << "replication_paused_for_dump: " << (replication_paused ? "true" : "false") << "\r\n";

  // Overall status from DumpProgress (if available)
  std::string status;
  if (progress.has_value()) {
    const auto& progress_snapshot = *progress;
    switch (progress_snapshot.status) {
      case DumpStatus::IDLE:
        status = "IDLE";
        break;
      case DumpStatus::SAVING:
        status = "SAVING";
        break;
      case DumpStatus::LOADING:
        status = "LOADING";
        break;
      case DumpStatus::COMPLETED:
        status = "COMPLETED";
        break;
      case DumpStatus::FAILED:
        status = "FAILED";
        break;
    }
    result << "status: " << status << "\r\n";

    // Show progress details if operation in progress or recently completed/failed
    if (progress_snapshot.status != DumpStatus::IDLE) {
      result << "filepath: " << ResponseFormatter::SanitizeDelimitedField(progress_snapshot.filepath) << "\r\n";
      result << "tables_processed: " << progress_snapshot.tables_processed << "\r\n";
      result << "tables_total: " << progress_snapshot.tables_total << "\r\n";

      if (!progress_snapshot.current_table.empty()) {
        result << "current_table: " << ResponseFormatter::SanitizeDelimitedField(progress_snapshot.current_table)
               << "\r\n";
      }

      // Show elapsed time
      result << "elapsed_seconds: " << std::fixed << std::setprecision(2) << progress_snapshot.elapsed_seconds
             << "\r\n";

      // Show error message if failed
      if (progress_snapshot.status == DumpStatus::FAILED && !progress_snapshot.error_message.empty()) {
        result << "error: " << ResponseFormatter::SanitizeDelimitedField(progress_snapshot.error_message) << "\r\n";
      }

      // Show last result filepath if completed
      if (progress_snapshot.status == DumpStatus::COMPLETED && !progress_snapshot.last_result_filepath.empty()) {
        result << "result_filepath: "
               << ResponseFormatter::SanitizeDelimitedField(progress_snapshot.last_result_filepath) << "\r\n";
      }
    }
  } else {
    // Fallback when dump_progress not available
    if (save_in_progress) {
      status = "SAVE_IN_PROGRESS";
    } else if (load_in_progress) {
      status = "LOAD_IN_PROGRESS";
    } else {
      status = "IDLE";
    }
    result << "status: " << status << "\r\n";
  }

  result << "END";
  return result.str();
}

}  // namespace mygramdb::server
