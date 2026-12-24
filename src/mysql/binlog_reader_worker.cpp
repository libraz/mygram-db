/**
 * @file binlog_reader_worker.cpp
 * @brief BinlogReader worker thread: event queue, row application and position acknowledgement
 */

#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "mysql/table_name_match.h"
#include "server/server_types.h"  // For TableContext definition
#include "utils/log_or_drop.h"
#include "utils/structured_log.h"

namespace mygramdb::mysql {

mygram::utils::Expected<bool, mygram::utils::Error> BinlogReader::ShouldSuppressTableReplay(
    const std::string& table_name, const std::string& event_gtid) const {
  const auto separator = table_name.rfind('.');
  const auto table_iter =
      separator == std::string::npos
          ? FindTableContextEntry(table_contexts_, "", table_name, config_.table_names_case_insensitive)
          : FindTableContextEntry(table_contexts_, table_name.substr(0, separator), table_name.substr(separator + 1),
                                  config_.table_names_case_insensitive);
  if (table_iter == table_contexts_.end() || table_iter->second == nullptr || event_gtid.empty()) {
    return false;
  }

  const auto& watermark_state = table_iter->second->replay_watermark;
  if (watermark_state == nullptr) {
    return false;
  }

  std::string snapshot_gtid;
  {
    std::lock_guard<std::mutex> lock(watermark_state->mutex);
    snapshot_gtid = watermark_state->snapshot_gtid;
  }
  if (snapshot_gtid.empty()) {
    return false;
  }

  return GtidPositionCovers(event_gtid, snapshot_gtid);
}

void BinlogReader::ClearQueueLocked() {
  while (!event_queue_.empty()) {
    event_queue_.pop();
  }
}

void BinlogReader::WakeQueueWaiters() {
  { std::scoped_lock lock(queue_mutex_); }
  queue_cv_.notify_all();
  queue_full_cv_.notify_all();
}

void BinlogReader::MarkThreadExited() {
  uint8_t active = active_threads_.load(std::memory_order_acquire);
  while (active != 0 && !active_threads_.compare_exchange_weak(active, static_cast<uint8_t>(active - 1),
                                                               std::memory_order_acq_rel, std::memory_order_acquire)) {
  }
}

void BinlogReader::WorkerThreadFunc() {
  mygram::utils::LogOrDrop([] { mygram::utils::StructuredLog().Event("binlog_worker_thread_started").Info(); });

  try {
    // Process events until PopEvent returns nullptr
    // PopEvent returns nullptr only when: should_stop_ is true AND queue is empty
    // This ensures all pending events are processed during graceful shutdown
    while (true) {
      auto event = PopEvent();
      if (!event) {
        // Exit only when shutdown requested AND queue is empty
        break;
      }

      ProcessingFailureKind failure_kind = ProcessingFailureKind::kDeterministic;
      mygram::utils::Error failure_error;
      if (!ProcessQueuedEvent(*event, &failure_kind, &failure_error)) {
        mygram::utils::StructuredLog()
            .Event("binlog_error")
            .Field("type", "event_processing_failed")
            .Field("table", event->table_name)
            .Field("primary_key", event->primary_key)
            .Field("gtid", event->gtid)
            .Error();
        // A schema mismatch is persistent, and so is any condition that already
        // failed closed while processing the event. Reconnecting would replay
        // it forever, so stop and expose not-ready until SYNC/config action
        // instead of publishing a retry.
        const bool stop_without_retry =
            schema_incompatible_.load(std::memory_order_acquire) || should_stop_.load(std::memory_order_acquire);
        {
          std::scoped_lock lock(queue_mutex_);
          ClearQueueLocked();
          if (stop_without_retry) {
            should_stop_.store(true, std::memory_order_release);
          } else {
            // GTID is not updated on a retryable failure. Publish the reconnect
            // request while holding queue_mutex_ so PushEvent cannot enqueue a
            // later commit between queue draining and failure publication.
            // Only a deterministic failure counts towards the repeat limit.
            if (failure_kind == ProcessingFailureKind::kDeterministic) {
              worker_failure_ = FailedEvent{event->table_name, std::move(failure_error)};
            }
            PublishProcessingFailure(failure_kind);
          }
        }
        {
          std::scoped_lock lock(gtid_mutex_);
          position_state_.ResetApplied();
        }
        std::function<void()> after_failure_published_hook;
        {
          std::lock_guard<std::mutex> lock(processing_failure_hook_mutex_);
          after_failure_published_hook = after_processing_failure_published_hook_for_test_;
        }
        if (after_failure_published_hook) {
          after_failure_published_hook();
        }
        queue_full_cv_.notify_all();
        if (stop_without_retry) {
          queue_cv_.notify_all();
        }
      }
    }
  } catch (const std::exception& error) {
    StopOnThreadException("worker", &error);
  } catch (...) {
    StopOnThreadException("worker", nullptr);
  }

  WakeQueueWaiters();
  MarkThreadExited();
  mygram::utils::LogOrDrop([] { mygram::utils::StructuredLog().Event("binlog_worker_thread_stopped").Info(); });
}

bool BinlogReader::ProcessQueuedEvent(const BinlogEvent& event, ProcessingFailureKind* failure_kind,
                                      mygram::utils::Error* failure_error) {
  if (failure_kind != nullptr) {
    *failure_kind = ProcessingFailureKind::kDeterministic;
  }
  if (event.type == BinlogEventType::COMMIT) {
    mygram::utils::Expected<std::string, mygram::utils::Error> advanced = mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "GTID commit was not attempted"));
    {
      std::scoped_lock lock(gtid_mutex_);
      if (!position_state_.CommitGTIDMatchesPending(event.gtid)) {
        PublishEventFailure(
            mygram::utils::MakeError(
                mygram::utils::ErrorCode::kMySQLBinlogError,
                "COMMIT GTID does not match the applied transaction; refusing to advance replication position"),
            failure_error);
        return false;
      }
      const std::string& commit_gtid = position_state_.ResolveCommitGTID(event.gtid);
      if (commit_gtid.empty()) {
        return true;
      }
      advanced = UpdateCurrentGTIDLocked(commit_gtid);
      if (advanced) {
        position_state_.ClearPendingAppliedGTID();
      }
    }
    if (!advanced) {
      PublishEventFailure(advanced.error(), failure_error);
      return false;
    }
    return ClearReachedReplayWatermarks(*advanced);
  }

  auto suppress_replay = ShouldSuppressTableReplay(event.table_name, event.gtid);
  if (!suppress_replay) {
    FailClosedOnUnevaluableReplayWatermark(event.table_name, event.gtid, suppress_replay.error());
    return false;
  }
  if (*suppress_replay) {
    processed_events_++;
    return AcknowledgeAppliedEvent(event, failure_error);
  }

  if (event.type == BinlogEventType::DDL) {
    const DDLSchemaCheck schema_check = ValidateSchemaAfterDDL(event);
    if (schema_check != DDLSchemaCheck::kCompatible) {
      if (failure_kind != nullptr && schema_check == DDLSchemaCheck::kRetryableFailure) {
        *failure_kind = ProcessingFailureKind::kTransientTransport;
      }
      return false;
    }
  }

  mygram::utils::Error process_error;
  if (!ProcessEvent(event, &process_error)) {
    if (process_error.is_error()) {
      PublishEventFailure(process_error, failure_error);
    }
    return false;
  }

  processed_events_++;
  return AcknowledgeAppliedEvent(event, failure_error);
}

void BinlogReader::PublishEventFailure(const mygram::utils::Error& error, mygram::utils::Error* failure_error) {
  SetLastError(error);
  if (failure_error != nullptr) {
    *failure_error = error;
  }
}

bool BinlogReader::AcknowledgeAppliedEvent(const BinlogEvent& event, mygram::utils::Error* failure_error) {
  if (event.gtid.empty()) {
    return true;
  }
  if (event.type == BinlogEventType::DDL && !event.gtid_continues) {
    auto advanced = UpdateCurrentGTID(event.gtid);
    if (!advanced) {
      PublishEventFailure(advanced.error(), failure_error);
      return false;
    }
    return true;
  }
  std::scoped_lock lock(gtid_mutex_);
  position_state_.RecordAppliedMutation(event.gtid);
  return true;
}

void BinlogReader::PushEvent(std::unique_ptr<BinlogEvent> event) {
  std::unique_lock<std::mutex> lock(queue_mutex_);

  // Wait if queue is full
  queue_full_cv_.wait(lock, [this] { return should_stop_ || event_queue_.size() < config_.queue_size; });

  if (should_stop_ ||
      processing_failure_reconnect_requested_.load(std::memory_order_acquire) != ProcessingFailureKind::kNone) {
    return;
  }

  event_queue_.push(std::move(event));
  queue_cv_.notify_one();
}

void BinlogReader::PushReceivedCommit() {
  auto progress = std::make_unique<BinlogEvent>();
  progress->type = BinlogEventType::COMMIT;
  progress->gtid = position_state_.received_gtid();
  PushEvent(std::move(progress));
}

std::unique_ptr<BinlogEvent> BinlogReader::PopEvent() {
  std::unique_lock<std::mutex> lock(queue_mutex_);

  // Wait if queue is empty
  queue_cv_.wait(lock, [this] { return should_stop_ || !event_queue_.empty(); });

  if (should_stop_ && event_queue_.empty()) {
    return nullptr;
  }

  auto event = std::move(event_queue_.front());
  event_queue_.pop();

  // Notify reader thread that queue has space
  queue_full_cv_.notify_one();

  return event;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
