/**
 * @file binlog_reader_failures.cpp
 * @brief BinlogReader failure handling: fail-closed stops, repeat limits, backoff and reconnection
 */

#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

#include <algorithm>
#include <chrono>
#include <exception>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include "mybinlog/event_types.h"
#include "mysql/binlog_event_parser.h"
#include "utils/structured_log.h"

namespace mygramdb::mysql {

/// Stop after this many retryable processing failures replay the same applied position.
static constexpr int kMaxConsecutiveProcessingFailuresAtSameGtid = 3;

/// The reconnect delay grows by reconnect_delay_ms per attempt up to this many steps.
static constexpr int kMaxReconnectBackoffSteps = 10;

int64_t BinlogReader::ReconnectBackoffDelayMs(int reconnect_attempt) const {
  const auto bounded_attempt = std::clamp(reconnect_attempt, 1, kMaxReconnectBackoffSteps);
  const auto base_delay = std::max(config_.reconnect_delay_ms, 0);
  return static_cast<int64_t>(base_delay) * bounded_attempt;
}

bool BinlogReader::WaitForReconnectBackoff(int reconnect_attempt) {
  const auto delay = std::chrono::milliseconds(ReconnectBackoffDelayMs(reconnect_attempt));
  std::unique_lock<std::mutex> lock(queue_mutex_);
  return !queue_cv_.wait_for(lock, delay, [this] { return should_stop_.load(std::memory_order_acquire); });
}

bool BinlogReader::ShouldStopForRepeatedProcessingFailure(const std::string& applied_gtid,
                                                          std::string& last_failure_gtid, int& consecutive_failures) {
  if (applied_gtid == last_failure_gtid) {
    ++consecutive_failures;
  } else {
    last_failure_gtid = applied_gtid;
    consecutive_failures = 1;
  }
  return consecutive_failures >= kMaxConsecutiveProcessingFailuresAtSameGtid;
}

bool BinlogReader::ShouldStopForProcessingFailure(ProcessingFailureKind kind, const std::string& applied_gtid,
                                                  std::string& last_failure_gtid, int& consecutive_failures) {
  if (kind != ProcessingFailureKind::kDeterministic) {
    return false;
  }
  return ShouldStopForRepeatedProcessingFailure(applied_gtid, last_failure_gtid, consecutive_failures);
}

void BinlogReader::PublishRepeatLimit(const std::string& applied_gtid, const std::optional<std::string>& worker_table,
                                      const std::string& reader_table) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  const std::string message = "Repeatedly failed to process the binlog event at applied GTID " + applied_gtid +
                              "; stopping replication to avoid an infinite replay loop";
  // The worker's event precedes the reader's, so its failure is the one that held the position.
  const mygram::utils::Error cause = GetLastErrorObject();
  if (!worker_table.has_value() && cause.code() == ErrorCode::kMySQLUndecodableBinlogEvent) {
    SetLastError(MakeError(cause.code(), message + ": " + cause.message()));
    RecordReplayObstacle(ReplayObstacle::kUndecodableEvent);
    return;
  }
  SetLastError(MakeError(ErrorCode::kMySQLBinlogError, message));
  const std::string& table = worker_table.has_value() ? *worker_table : reader_table;
  if (table.empty()) {
    RecordReplayObstacle(ReplayObstacle::kRepeatLimit, {}, BinlogReplayObstacles::Certainty::kSuspected);
  } else {
    RecordReplayObstacle(ReplayObstacle::kRepeatLimit, {table});
  }
}

BinlogReader::ProcessingFailureKind BinlogReader::ClassifyProcessingFailure(mygram::utils::ErrorCode code) {
  return IsTransientSourceError(code) ? ProcessingFailureKind::kTransientTransport
                                      : ProcessingFailureKind::kDeterministic;
}

void BinlogReader::PublishProcessingFailure(ProcessingFailureKind kind) {
  auto current = processing_failure_reconnect_requested_.load(std::memory_order_acquire);
  while (current < kind && !processing_failure_reconnect_requested_.compare_exchange_weak(
                               current, kind, std::memory_order_release, std::memory_order_acquire)) {
  }
}

void BinlogReader::ResetProcessingBackoffAfterProgress(const std::string& applied_gtid, std::string& last_recovery_gtid,
                                                       int& reconnect_attempt) {
  if (applied_gtid != last_recovery_gtid) {
    last_recovery_gtid = applied_gtid;
    reconnect_attempt = 0;
  }
}

void BinlogReader::FailClosedOnUnreplayableEvent(mygram::utils::ErrorCode code, const std::string& message,
                                                 std::string_view failure_type, std::string_view event_type_name) {
  SetLastError(mygram::utils::MakeError(code, message));
  mygram::utils::StructuredLog log;
  log.Event("binlog_fatal_error").Field("type", std::string(failure_type));
  if (!event_type_name.empty()) {
    log.Field("event_type", std::string(event_type_name));
  }
  log.Field("gtid", position_state_.received_gtid()).Field("error", message).Error();
  RecordReplayObstacle(ReplayObstacle::kUndecodableEvent);
  // Fail closed before a following commit event can advance current_gtid_.
  should_stop_.store(true, std::memory_order_release);
}

void BinlogReader::FailClosedOnUnevaluableReplayWatermark(const std::string& table_name, const std::string& gtid,
                                                          const mygram::utils::Error& error) {
  // The callee's code identifies the root condition (a GTID that cannot be
  // parsed or compared). Replacing it with a generic binlog error, or latching
  // schema_incompatible_, would send the operator after a schema mismatch that
  // does not exist.
  const std::string message = "Cannot evaluate per-table SYNC replay watermark: " + error.message();
  SetLastError(mygram::utils::MakeError(error.code(), message, table_name));
  mygram::utils::StructuredLog()
      .Event("binlog_fatal_error")
      .Field("type", "invalid_table_replay_watermark")
      .Field("table", table_name)
      .Field("gtid", gtid)
      .FieldError(error)
      .Error();
  should_stop_.store(true, std::memory_order_release);
}

void BinlogReader::StopOnThreadException(const std::string& thread_name, const std::exception* error) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  mygram::utils::StructuredLog log;
  log.Event("binlog_fatal_error");
  if (error != nullptr) {
    SetLastError(MakeError(ErrorCode::kMySQLBinlogError,
                           "Unhandled exception in binlog " + thread_name + " thread: " + error->what()));
    log.Field("type", thread_name + "_thread_exception").Field("error", error->what());
  } else {
    SetLastError(MakeError(ErrorCode::kMySQLBinlogError,
                           "Unhandled non-standard exception in binlog " + thread_name + " thread"));
    log.Field("type", thread_name + "_thread_unknown_exception");
  }
  log.Error();
  should_stop_.store(true, std::memory_order_release);
}

bool BinlogReader::RejectUnsupportedRuntimeEvent(mybinlog::EventType event_type, uint16_t flags) {
  const auto type_code = static_cast<uint8_t>(event_type);
  if (ClassifyReaderEvent(type_code, flags) != ReaderEventDisposition::kFailClosed) {
    return false;
  }
  FailClosedOnUnreplayableEvent(mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
                                UnreplayableEventRemediation(type_code), "unreplayable_binlog_event",
                                DescribeEventType(type_code));
  return true;
}

void BinlogReader::RejectUnsupportedXaTransaction(std::string_view source_event, const std::string& statement) {
  // A transaction marked XA is rejected at whichever event reveals it: the
  // MariaDB GTID flags, the XA START statement, or XA_PREPARE_LOG_EVENT. All of
  // them survive a reconnect, so all of them publish the same code.
  if (!statement.empty()) {
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "unsupported_xa_transaction")
        .Field("query", statement)
        .Debug();
  }
  FailClosedOnUnreplayableEvent(
      mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
      std::string("Received an XA transaction. XA transactions are unsupported because prepared rows cannot be "
                  "published before a later XA COMMIT or discarded on XA ROLLBACK") +
          kUnreplayableEventRecovery,
      "unsupported_xa_transaction", source_event);
}

void BinlogReader::RejectUnsafeStatementEvent(const std::string& statement) {
  // Statement-based DML is replayed unchanged after any reconnect, so a generic
  // binlog code would turn every SYNC restart into the same stop.
  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", "unsafe_query_event")
      .Field("query", statement)
      .Debug();
  FailClosedOnUnreplayableEvent(
      mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
      std::string("Received an unrecognized QUERY_EVENT while ROW binlog format is required; refusing to advance GTID "
                  "without applying possible statement-based data changes") +
          kUnreplayableEventRecovery,
      "unsafe_query_event", "QUERY_EVENT");
}

void BinlogReader::RejectRollbackAfterRows(const std::string& statement) {
  // MariaDB logs rolled-back rows after a change to a non-transactional table or a temporary table's DDL.
  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", "rollback_after_rows")
      .Field("query", statement)
      .Debug();
  FailClosedOnUnreplayableEvent(
      mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
      std::string("Received a ROLLBACK after rows of a configured table in the same transaction. Rows are applied as "
                  "they arrive and cannot be undone, so the index may hold rows the source discarded. Do not mix "
                  "transactional and non-transactional tables, or create or drop temporary tables, in a transaction "
                  "that rolls back") +
          kUnreplayableEventRecovery,
      "rollback_after_rows", "QUERY_EVENT");
}

std::string BinlogReader::TakeResumePosition() {
  // Events queued from the previous stream would be delivered a second time by
  // the reopened one, so a reopen starts from an empty queue and no pending
  // transaction.
  {
    std::scoped_lock lock(queue_mutex_);
    ClearQueueLocked();
  }
  queue_full_cv_.notify_all();
  std::scoped_lock lock(gtid_mutex_);
  position_state_.ResetApplied();
  return current_gtid_;
}

bool BinlogReader::ReconnectUntilValidated(const std::string& reason, bool silent, int& attempt) {
  while (true) {
    attempt = std::min(attempt + 1, kMaxReconnectBackoffSteps);
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "retry_connection")
        .Field("reason", reason)
        .Field("delay_ms", ReconnectBackoffDelayMs(attempt))
        .Field("attempt", static_cast<int64_t>(attempt))
        .Debug();
    if (!WaitForReconnectBackoff(attempt)) {
      mygram::utils::StructuredLog().Event("binlog_debug").Field("action", "stop_requested_during_retry").Debug();
      return false;
    }

    auto result = binlog_connection_->Reconnect(silent);
    if (!result) {
      SetLastError(result.error());
      mygram::utils::LogBinlogError("reconnect_failed", GetCurrentGTID(), result.error().message(), attempt);
      continue;
    }

    // Metadata queries participate in the same recovery attempt. Reconnect
    // this dedicated handle here, under its serialization lock, instead of
    // letting individual metadata helpers retry without backoff.
    {
      std::lock_guard<std::mutex> metadata_lock(metadata_connection_mutex_);
      if (metadata_connection_ == nullptr) {
        SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLDisconnected,
                                              "Metadata connection is unavailable during recovery"));
        return false;
      }
      auto metadata_result = metadata_connection_->Reconnect(true);
      if (!metadata_result) {
        SetLastError(metadata_result.error());
        mygram::utils::LogBinlogError("metadata_reconnect_failed", GetCurrentGTID(), metadata_result.error().message(),
                                      attempt);
        continue;
      }
    }

    // Validate connection after reconnection (detect failover, invalid servers)
    if (!ValidateConnection()) {
      mygram::utils::StructuredLog()
          .Event("binlog_error")
          .Field("type", "connection_validation_failed")
          .Field("context", "after_reconnect")
          .Field("error", GetLastError())
          .Error();
      if (IsTransientSourceError(GetLastErrorObject().code())) {
        continue;
      }
      return false;  // Semantic validation failure: stop replication.
    }

    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "connection_validated_after_reconnect")
        .Debug();
    return true;
  }
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
