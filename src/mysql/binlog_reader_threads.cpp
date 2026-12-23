/**
 * @file binlog_reader_threads.cpp
 * @brief BinlogReader thread functions and queue operations
 *
 * Contains ReaderThreadFunc, WorkerThreadFunc, PushEvent, and PopEvent,
 * extracted from binlog_reader.cpp for translation unit splitting.
 */

#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstring>
#include <optional>
#include <utility>

#include "mybinlog/checksum.h"
#include "mybinlog/event_header.h"
#include "mybinlog/event_types.h"
#include "mybinlog/mariadb_gtid.h"
#include "mysql/binlog_event_parser.h"
#include "mysql/binlog_event_processor.h"
#include "mysql/binlog_reader_internal.h"
#include "mysql/binlog_stream.h"
#include "mysql/table_name_match.h"
#include "server/server_types.h"  // For TableContext definition
#include "utils/constants.h"
#include "utils/crc32.h"
#include "utils/structured_log.h"

// NOLINTBEGIN(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

namespace mygramdb::mysql {

/// Log every Nth no-data occurrence to avoid spam
static constexpr int kLogSampleInterval = 100;

/// Polling interval when no binlog data is available (milliseconds)
static constexpr int kNoDataPollIntervalMs = 10;

/// Stop after this many retryable processing failures replay the same applied position.
static constexpr int kMaxConsecutiveProcessingFailuresAtSameGtid = 3;

/// MariaDB GTID flags2 bits marking an XA transaction (FL_PREPARED_XA, FL_COMPLETED_XA).
static constexpr uint8_t kMariaDbGtidXaFlags = 0x40 | 0x80;

/// Offset of event_length in the common event header.
static constexpr size_t kEventLengthOffset = 9;

bool IsRowsEventType(mybinlog::EventType event_type) {
  switch (event_type) {
    case mybinlog::EventType::kWriteRowsEventV1:
    case mybinlog::EventType::kUpdateRowsEventV1:
    case mybinlog::EventType::kDeleteRowsEventV1:
    case mybinlog::EventType::kWriteRowsEvent:
    case mybinlog::EventType::kUpdateRowsEvent:
    case mybinlog::EventType::kDeleteRowsEvent:
    case mybinlog::EventType::kPartialUpdateRowsEvent:
    case mybinlog::EventType::kMariaDBWriteRowsCompressedEvent:
    case mybinlog::EventType::kMariaDBUpdateRowsCompressedEvent:
    case mybinlog::EventType::kMariaDBDeleteRowsCompressedEvent:
    case mybinlog::EventType::kMariaDBWriteRowsCompressedEventV1:
    case mybinlog::EventType::kMariaDBUpdateRowsCompressedEventV1:
    case mybinlog::EventType::kMariaDBDeleteRowsCompressedEventV1:
      return true;
    default:
      return false;
  }
}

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

uint64_t ExtractRowsEventTableId(const unsigned char* buffer) {
  uint64_t table_id = 0;
  const unsigned char* post_header = buffer + mygram::constants::kBinlogEventHeaderLen;
  for (int i = 0; i < 6; ++i) {
    table_id |= static_cast<uint64_t>(post_header[i]) << (i * 8);
  }
  return table_id;
}

int64_t BinlogReader::ReconnectBackoffDelayMs(int reconnect_attempt) const {
  const auto bounded_attempt = std::clamp(reconnect_attempt, 1, 10);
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
  while (static_cast<uint8_t>(current) < static_cast<uint8_t>(kind) &&
         !processing_failure_reconnect_requested_.compare_exchange_weak(current, kind, std::memory_order_release,
                                                                        std::memory_order_acquire)) {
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

BinlogReader::PositionEventAction BinlogReader::ObservePositionEvent(mybinlog::EventType event_type,
                                                                     const unsigned char* event_buffer,
                                                                     unsigned long event_length) {
  // A frame cut short is not proof that the event cannot be decoded: a replay
  // from the last processed GTID can deliver it intact, so it keeps the generic
  // binlog code. A complete frame whose content is invalid (a GNO outside
  // [1, INT64_MAX), a bad tag, an unknown serialization version) arrives the
  // same way on every replay, so it publishes the undecodable-event code; both
  // reconnect rather than skip the position.
  const auto reconnect_on_malformed = [this](const char* event_name, mybinlog::Status status) {
    const bool truncated = status == mybinlog::Status::kTruncated;
    std::string message = std::string("Malformed ") + event_name + " (" + mybinlog::StatusName(status) +
                          "); reconnecting from last processed GTID";
    if (!truncated) {
      message += kUnreplayableEventRecovery;
    }
    SetLastError(mygram::utils::MakeError(truncated ? mygram::utils::ErrorCode::kMySQLBinlogError
                                                    : mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
                                          message));
    mygram::utils::StructuredLog()
        .Event("binlog_error")
        .Field("type", "malformed_position_event")
        .Field("event_type", event_name)
        .Field("status", mybinlog::StatusName(status))
        .Error();
    return PositionEventAction::kReconnect;
  };

  if (event_type == mybinlog::EventType::kGtidLogEvent || event_type == mybinlog::EventType::kGtidTaggedLogEvent) {
    auto gtid = BinlogEventParser::ExtractGTID(event_buffer, event_length);
    if (!gtid) {
      return reconnect_on_malformed(mybinlog::EventTypeName(event_type), gtid.error());
    }
    position_state_.ObserveReceivedGTID(*gtid, false, false);
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "reader_gtid_received")
        .Field("gtid", position_state_.received_gtid())
        .Debug();
    return PositionEventAction::kContinue;
  }

  if (event_type != mybinlog::EventType::kMariaDBGtidEvent &&
      event_type != mybinlog::EventType::kMariaDBGtidListEvent) {
    return PositionEventAction::kNotPositionEvent;
  }

  BinlogFrame frame;
  mybinlog::Status status = BinlogEventParser::ReadFrame(event_buffer, event_length, &frame);

  // MariaDB GTID event (type 162): domain-server-seq GTID and the group's flags
  if (event_type == mybinlog::EventType::kMariaDBGtidEvent) {
    mybinlog::MariaDbGtidEvent gtid_event;
    if (status == mybinlog::Status::kOk) {
      status = mybinlog::ParseMariaDbGtidEvent(frame.header, frame.body, frame.body_size, &gtid_event);
    }
    if (status != mybinlog::Status::kOk) {
      return reconnect_on_malformed("MariaDB GTID_EVENT", status);
    }
    if ((gtid_event.flags & kMariaDbGtidXaFlags) != 0U) {
      RejectUnsupportedXaTransaction("MARIADB_GTID_EVENT", {});
      return PositionEventAction::kStop;
    }
    const bool transaction_open = BinlogEventParser::IsMariaDBGtidTransactionOpen(gtid_event.flags);
    position_state_.ObserveReceivedGTID(gtid_event.gtid.ToString(), transaction_open, gtid_event.standalone());
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "reader_mariadb_gtid_received")
        .Field("gtid", position_state_.received_gtid())
        .Debug();
    return PositionEventAction::kContinue;
  }

  mybinlog::MariaDbGtidListEvent list_event;
  if (status == mybinlog::Status::kOk) {
    status = mybinlog::ParseMariaDbGtidListEvent(frame.header, frame.body, frame.body_size, &list_event);
  }
  if (status != mybinlog::Status::kOk) {
    return reconnect_on_malformed("MariaDB GTID_LIST_EVENT", status);
  }
  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", "mariadb_gtid_list_received")
      .Field("domain_count", static_cast<uint64_t>(list_event.gtids.gtids.size()))
      .Debug();
  return PositionEventAction::kContinue;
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
  // Sources log the rolled-back rows when the transaction also changed a table that cannot roll back.
  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", "rollback_after_rows")
      .Field("query", statement)
      .Debug();
  FailClosedOnUnreplayableEvent(
      mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
      std::string("Received a ROLLBACK after rows of a configured table in the same transaction. Rows are applied as "
                  "they arrive and cannot be undone, so the index may hold rows the source discarded. Do not mix "
                  "transactional and non-transactional tables in a transaction that rolls back") +
          kUnreplayableEventRecovery,
      "rollback_after_rows", "QUERY_EVENT");
}

bool BinlogReader::VerifyFetchedFrame(const unsigned char*& event_buffer, size_t& event_length) {
  // A frame too short to hold a header, or one its header does not describe,
  // fails here like a mismatch instead of reaching dispatch unverified. None of
  // these is proof the event is undecodable: a replay can deliver it intact.
  mybinlog::EventHeader header;
  mybinlog::FrameLayout layout;
  mybinlog::Status status = mybinlog::ParseEventHeader(event_buffer, event_length, &header);
  if (status == mybinlog::Status::kOk) {
    status = checksum_tracker_.OnEvent(header, event_buffer, event_length, &layout);
  }
  if (status == mybinlog::Status::kOk) {
    if (!layout.has_trailer) {
      // The parsers read a 4-byte trailer from every frame, so a frame sent
      // without one gets a zeroed trailer and a header length that counts it.
      trailer_framed_event_.assign(event_buffer, event_buffer + layout.payload_length);
      trailer_framed_event_.resize(layout.payload_length + mybinlog::kChecksumSize, 0);
      const auto framed_length = static_cast<uint32_t>(trailer_framed_event_.size());
      for (size_t i = 0; i < sizeof(framed_length); ++i) {
        trailer_framed_event_[kEventLengthOffset + i] = static_cast<unsigned char>((framed_length >> (8U * i)) & 0xFFU);
      }
      event_buffer = trailer_framed_event_.data();
      event_length = trailer_framed_event_.size();
    }
    return true;
  }

  mygram::utils::ErrorCode code = mygram::utils::ErrorCode::kMySQLBinlogError;
  if (status == mybinlog::Status::kChecksumMismatch) {
    code = mygram::utils::ErrorCode::kMySQLBinlogChecksumMismatch;
  } else if (status == mybinlog::Status::kTruncated) {
    code = mygram::utils::ErrorCode::kMySQLFieldTruncated;
  }
  const mygram::utils::Error error =
      mygram::utils::MakeError(code, std::string("Binlog event failed verification (") + mybinlog::StatusName(status) +
                                         "); reconnecting from last processed GTID");
  crc_errors_++;
  SetLastError(error);
  mygram::utils::StructuredLog()
      .Event("binlog_error")
      .Field("type", "crc32_checksum_mismatch")
      .Field("event_length", static_cast<uint64_t>(event_length))
      .Field("gtid", position_state_.received_gtid())
      .FieldError(error)
      .Error();
  return false;
}

BinlogReader::TableMapAction BinlogReader::HandleTableMapEvent(const unsigned char* event_buffer,
                                                               unsigned long event_length,
                                                               ProcessingFailureKind* failure_kind) {
  *failure_kind = ProcessingFailureKind::kDeterministic;
  // Row metadata is only read for a table whose rows will be decoded: monitored
  // and not covered by its SYNC snapshot.
  const auto decodes_rows = [this](const TableMetadata& table) {
    if (FindTableContextEntry(table_contexts_, table.database_name, table.table_name,
                              config_.table_names_case_insensitive) == table_contexts_.end()) {
      return false;
    }
    const auto suppressed = ShouldSuppressTableReplay(config::QualifiedTableName(table.database_name, table.table_name),
                                                      position_state_.received_gtid());
    return !suppressed || !*suppressed;
  };
  auto metadata_opt = BinlogEventParser::ParseTableMapEvent(event_buffer, event_length, decodes_rows, source_flavor_);
  if (!metadata_opt) {
    if (metadata_opt.error().code() == mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent) {
      FailClosedOnUnreplayableEvent(mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
                                    metadata_opt.error().message() + kUnreplayableEventRecovery,
                                    "undecodable_table_map", "TABLE_MAP_EVENT");
      return TableMapAction::kStop;
    }
    // Reconnecting replays this event, so it keeps the generic binlog code
    // rather than the undecodable-event code that makes SYNC restart past the
    // position.
    SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                          "Failed to parse TABLE_MAP_EVENT from binlog; reconnecting from "
                                          "last processed GTID"));
    mygram::utils::StructuredLog().Event("binlog_error").Field("type", "table_map_parse_failed").Error();
    return TableMapAction::kReconnect;
  }

  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", "table_map_parsed")
      .Field("database", metadata_opt->database_name)
      .Field("table", metadata_opt->table_name)
      .Field("table_id", metadata_opt->table_id)
      .Debug();

  // Table contexts are keyed by the database-qualified identity
  // (e.g. "testdb.articles"). Match on the qualified key first and
  // fall back to the bare table name for empty-database configs.
  const bool is_monitored_table =
      FindTableContextEntry(table_contexts_, metadata_opt->database_name, metadata_opt->table_name,
                            config_.table_names_case_insensitive) != table_contexts_.end();

  const std::string qualified_table = config::QualifiedTableName(metadata_opt->database_name, metadata_opt->table_name);
  auto suppress_replay = ShouldSuppressTableReplay(qualified_table, position_state_.received_gtid());
  if (!suppress_replay) {
    FailClosedOnUnevaluableReplayWatermark(qualified_table, position_state_.received_gtid(), suppress_replay.error());
    return TableMapAction::kStop;
  }
  if (*suppress_replay) {
    schema_cache_.RecordSuppressedTableMap(metadata_opt->table_id);
    mygram::utils::StructuredLog()
        .Event("binlog_replay_suppressed")
        .Field("table", qualified_table)
        .Field("gtid", position_state_.received_gtid())
        .Field("reason", "covered_by_sync_snapshot")
        .Debug();
    return TableMapAction::kContinue;
  }

  if (!is_monitored_table) {
    mygram::utils::StructuredLog()
        .Event("binlog_debug")
        .Field("action", "skipping_non_monitored_table")
        .Field("database", metadata_opt->database_name)
        .Field("table", metadata_opt->table_name)
        .Debug();
    // Row events for an unmonitored table are ignored because their table id
    // is absent from the cache. Do not retain metadata for arbitrary tables.
    schema_cache_.RecordUnmonitoredTableMap(metadata_opt->table_id);
    return TableMapAction::kContinue;
  }

  // Names, signedness and ENUM/SET labels come from the TABLE_MAP itself. The
  // event stays in the binlog as written, so fixing the setting cannot make a
  // replay decode it.
  if (!metadata_opt->HasFullRowMetadata()) {
    FailClosedOnUnreplayableEvent(
        mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
        "TABLE_MAP_EVENT for " + qualified_table +
            " carries no full row metadata: binlog_row_metadata was not FULL when the event was written, so column "
            "names, signedness and ENUM/SET labels cannot be decoded. Set binlog_row_metadata=FULL" +
            kUnreplayableEventRecovery,
        "table_map_without_row_metadata", "TABLE_MAP_EVENT");
    return TableMapAction::kStop;
  }

  auto add_result = schema_cache_.RecordTableMap(metadata_opt.value());
  if (add_result == TableMetadataCache::AddResult::kSchemaChanged) {
    mygram::utils::StructuredLog()
        .Event("binlog_schema_change")
        .Field("database", metadata_opt->database_name)
        .Field("table", metadata_opt->table_name)
        .Field("table_id", metadata_opt->table_id)
        .Field("gtid", GetCurrentGTID())
        .Message("Schema change detected")
        .Warn();
  }

  mygram::utils::StructuredLog()
      .Event("binlog_debug")
      .Field("action", add_result == TableMetadataCache::AddResult::kAdded ? "cached_table_map" : "updated_table_map")
      .Field("database", metadata_opt->database_name)
      .Field("table", metadata_opt->table_name)
      .Field("table_id", metadata_opt->table_id)
      .Debug();
  return TableMapAction::kContinue;
}

bool BinlogReader::ObserveConfiguredTableDdl(const BinlogEvent& event) {
  switch (event.ddl_type) {
    case DDLType::kRowsReplaced: {
      auto suppress_replay = ShouldSuppressTableReplay(event.table_name, event.gtid);
      if (!suppress_replay) {
        FailClosedOnUnevaluableReplayWatermark(event.table_name, event.gtid, suppress_replay.error());
        return false;
      }
      if (*suppress_replay) {
        return true;
      }
      mygram::utils::StructuredLog()
          .Event("binlog_debug")
          .Field("action", "rows_replaced_by_ddl")
          .Field("table", event.table_name)
          .Field("query", event.text)
          .Debug();
      FailClosedOnUnreplayableEvent(mygram::utils::ErrorCode::kMySQLUndecodableBinlogEvent,
                                    "Received DDL that removes, replaces or moves rows of configured table " +
                                        event.table_name +
                                        " without row events (partition or tablespace maintenance, CREATE OR REPLACE "
                                        "TABLE, or ALTER IGNORE that adds a "
                                        "unique key)" +
                                        kUnreplayableEventRecovery,
                                    "rows_replaced_by_ddl", "QUERY_EVENT");
      return false;
    }
    case DDLType::kUnknown:
    case DDLType::kTruncate:
    case DDLType::kCreate:
    case DDLType::kAlter:
    case DDLType::kDrop:
    case DDLType::kRename:
    case DDLType::kDropDatabase:
    case DDLType::kColumnRemoved:
      return true;
  }
  return true;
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
    attempt = std::min(attempt + 1, 10);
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

void BinlogReader::MarkThreadExited() {
  uint8_t active = active_threads_.load(std::memory_order_acquire);
  while (active != 0 && !active_threads_.compare_exchange_weak(active, static_cast<uint8_t>(active - 1),
                                                               std::memory_order_acq_rel, std::memory_order_acquire)) {
  }
}

void BinlogReader::ReaderThreadFunc() {
  mygram::utils::StructuredLog().Event("binlog_reader_thread_started").Info();

  try {
    // Get starting GTID
    std::string gtid_set;
    {
      std::scoped_lock lock(gtid_mutex_);
      if (!current_gtid_.empty()) {
        gtid_set = current_gtid_;
        mygram::utils::StructuredLog().Event("binlog_replication_start").Field("gtid", gtid_set).Info();
      }
    }

    // Local GTID tracking for reader thread only - NOT used for reconnection.
    // Only the worker thread updates current_gtid_ (via UpdateCurrentGTID) to
    // ensure reconnection uses the last *processed* position, not the last *received* position.
    // This is the position attached to the transaction currently being read,
    // not the accumulated applied set used to open the stream. It intentionally
    // starts empty so an event received before a GTID event can never publish
    // the saved multi-source position as if it were one completed transaction.
    position_state_.ResetReceived();
    // QUERY_EVENT is the commit boundary for standalone transactions, while
    // row transactions start with BEGIN and finish at XID/COMMIT. Track that
    // distinction locally so ignored/non-target standalone statements still
    // advance the worker-owned applied GTID without publishing a received-but-
    // unapplied position.

    // Main reconnection loop (infinite retries)
    int reconnect_attempt = 0;
    bool idle_timeout_reconnect = false;  // Track if reconnecting due to idle timeout
    bool initial_stream_open_pending = true;
    std::string last_processing_failure_gtid;
    std::string last_processing_recovery_gtid;
    int consecutive_processing_failures = 0;
    int processing_reconnect_attempt = 0;
    auto publish_initial_stream_state = [this](StreamStartupState state) {
      {
        std::lock_guard<std::mutex> lock(stream_startup_mutex_);
        if (stream_startup_state_ != StreamStartupState::kPending) {
          return;
        }
        stream_startup_state_ = state;
      }
      stream_startup_cv_.notify_all();
    };

    // A reopened stream proves a transport error overcome with its first event,
    // and a processing error once the applied position moves past it.
    std::optional<mygram::utils::Error> recovering_error;
    std::string recovering_gtid;

    while (!should_stop_) {
      // Setup session (CRC32 checksum, heartbeat, etc.) via protocol-specific stream
      auto setup_result = binlog_stream_->SetupSession(*binlog_connection_);
      if (!setup_result) {
        SetLastError(setup_result.error());

        if (initial_stream_open_pending) {
          publish_initial_stream_state(StreamStartupState::kFailed);
          should_stop_.store(true, std::memory_order_release);
          break;
        }

        // On first attempt (reconnect_attempt == 0), this is likely a read timeout recovery
        if (reconnect_attempt == 0) {
          mygram::utils::StructuredLog()
              .Event("binlog_debug")
              .Field("action", "session_setup_failed_idle_reconnect")
              .Field("error", GetLastError())
              .Debug();
        } else {
          mygram::utils::LogBinlogError("session_setup_failed", GetCurrentGTID(), GetLastError(), reconnect_attempt);
        }

        bool silent = (reconnect_attempt == 0);
        const bool reconnected = ReconnectUntilValidated("session_setup_failed", silent, reconnect_attempt);
        if (!reconnected) {
          should_stop_.store(true, std::memory_order_release);
          break;
        }
        continue;
      }

      // current_gtid_ (last applied by the worker thread) is the authoritative
      // resume position: the server's executed set may include events not yet
      // delivered to MygramDB and would skip data.
      const std::string current_gtid = TakeResumePosition();

      // Open binlog stream via protocol-specific implementation
      auto open_result = binlog_stream_->Open(*binlog_connection_, current_gtid, config_.server_id);
      if (!open_result) {
        SetLastError(open_result.error().error);
        if (open_result.error().position_purged) {
          RecordReplayObstacle(ReplayObstacle::kPurged);
        }

        if (initial_stream_open_pending) {
          publish_initial_stream_state(StreamStartupState::kFailed);
          should_stop_.store(true, std::memory_order_release);
          break;
        }

        // Check if binlog purged (non-recoverable)
        if (open_result.error().position_purged) {
          mygram::utils::StructuredLog()
              .Event("binlog_error")
              .Field("type", "binlog_purged")
              .Field("gtid", GetCurrentGTID())
              .Field("error", GetLastError())
              .Error();
          should_stop_.store(true, std::memory_order_release);
          break;
        }

        mygram::utils::LogBinlogError("stream_open_failed", GetCurrentGTID(), GetLastError(), reconnect_attempt + 1);
        const bool reconnected = ReconnectUntilValidated("stream_open_failed", false, reconnect_attempt);
        if (!reconnected) {
          should_stop_.store(true, std::memory_order_release);
          break;
        }
        continue;
      }

      if (initial_stream_open_pending) {
        initial_stream_open_pending = false;
        // The open stream overcomes whatever ended the previous run. Clearing before
        // publishing keeps an error raised by this run's first events.
        SetLastError(mygram::utils::Error{});
        publish_initial_stream_state(StreamStartupState::kOpened);
      } else if (auto error = GetLastErrorObject(); error.is_error()) {
        recovering_error = std::move(error);
        recovering_gtid = current_gtid;
      }

      // A reopened stream starts from the worker-owned applied position. Never
      // carry an in-flight received GTID or transaction boundary across it, nor
      // a table id: the server may assign it to another table on this stream.
      position_state_.ResetReceived();
      schema_cache_.Reset();
      checksum_tracker_.Reset();

      // Reset no-data counter on successful stream open (reconnection)
      no_data_log_count_.store(0);

      // Log stream opened - use Debug level for idle timeout reconnects to avoid noisy logs
      if (idle_timeout_reconnect) {
        mygram::utils::StructuredLog().Event("binlog_stream_opened").Field("gtid", GetCurrentGTID()).Debug();
        idle_timeout_reconnect = false;
      } else {
        mygram::utils::StructuredLog().Event("binlog_stream_opened").Field("gtid", GetCurrentGTID()).Info();
      }
      // Read binlog events
      int event_count = 0;
      bool connection_lost = false;
      bool connection_was_reestablished = false;
      ProcessingFailureKind processing_failure = ProcessingFailureKind::kNone;
      std::string reader_failure_table;  // Empty when the failed event could not be tied to a table
      auto request_processing_failure_reconnect = [&](ProcessingFailureKind kind) {
        PublishProcessingFailure(kind);
        if (static_cast<uint8_t>(kind) > static_cast<uint8_t>(processing_failure)) {
          processing_failure = kind;
        }
        connection_lost = true;
        if (binlog_stream_ != nullptr && binlog_connection_ != nullptr && binlog_connection_->IsConnected()) {
          binlog_stream_->Close(*binlog_connection_);
        }
      };

      while (!should_stop_ && !connection_lost) {
        const auto requested =
            processing_failure_reconnect_requested_.exchange(ProcessingFailureKind::kNone, std::memory_order_acq_rel);
        if (requested != ProcessingFailureKind::kNone) {
          mygram::utils::StructuredLog()
              .Event("binlog_processing_failure_reconnect")
              .Field("gtid", GetCurrentGTID())
              .Warn();
          processing_failure = requested;
          connection_lost = true;
          binlog_stream_->Close(*binlog_connection_);
          break;
        }

        auto fetch = binlog_stream_->Fetch(*binlog_connection_);

        // Log first fetch result for debugging
        if (event_count == 0) {
          mygram::utils::StructuredLog()
              .Event("binlog_debug")
              .Field("action", "first_binlog_fetch_result")
              .Field("status", static_cast<int64_t>(fetch.status))
              .Field("length", static_cast<uint64_t>(fetch.event_length))
              .Debug();
        }

        // Check should_stop_ immediately after blocking call to avoid use-after-free
        if (should_stop_) {
          mygram::utils::StructuredLog().Event("binlog_debug").Field("action", "stop_requested_exiting").Debug();
          break;
        }
        const auto requested_after_fetch =
            processing_failure_reconnect_requested_.exchange(ProcessingFailureKind::kNone, std::memory_order_acq_rel);
        if (requested_after_fetch != ProcessingFailureKind::kNone) {
          if (static_cast<uint8_t>(requested_after_fetch) > static_cast<uint8_t>(processing_failure)) {
            processing_failure = requested_after_fetch;
          }
          connection_lost = true;
          binlog_stream_->Close(*binlog_connection_);
          break;
        }

        switch (fetch.status) {
          case BinlogFetchResult::Status::kNoData: {
            int current_no_data = no_data_log_count_.fetch_add(1) + 1;
            if (current_no_data % kLogSampleInterval == 1) {
              mygram::utils::StructuredLog()
                  .Event("binlog_debug")
                  .Field("action", "no_data_received")
                  .Field("count", static_cast<int64_t>(current_no_data))
                  .Debug();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(kNoDataPollIntervalMs));
            continue;
          }

          case BinlogFetchResult::Status::kConnectionLost: {
            SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLDisconnected, fetch.error_message));
            mygram::utils::StructuredLog().Event("binlog_debug").Field("action", "connection_lost_reconnect").Debug();
            const bool reconnected = ReconnectUntilValidated("connection_lost", true, reconnect_attempt);
            if (!reconnected) {
              should_stop_.store(true, std::memory_order_release);
            } else {
              connection_was_reestablished = true;
            }
            idle_timeout_reconnect = true;
            // NOLINTNEXTLINE(clang-analyzer-deadcode.DeadStores) - Documents intent; break exits to outer loop
            connection_lost = true;
            break;
          }

          case BinlogFetchResult::Status::kServerGoneAway: {
            SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLDisconnected, fetch.error_message));
            mygram::utils::StructuredLog()
                .Event("binlog_connection_lost")
                .Field("error", GetLastError())
                .Field("gtid", GetCurrentGTID())
                .Warn();
            // NOLINTNEXTLINE(clang-analyzer-deadcode.DeadStores) - Documents intent; break exits to outer loop
            connection_lost = true;
            binlog_stream_->Close(*binlog_connection_);
            const bool reconnected = ReconnectUntilValidated("server_gone_away", false, reconnect_attempt);
            if (!reconnected) {
              should_stop_.store(true, std::memory_order_release);
            } else {
              connection_was_reestablished = true;
              mygram::utils::StructuredLog().Event("binlog_connection_restored").Info();
            }
            break;
          }

          case BinlogFetchResult::Status::kBinlogPurged: {
            SetLastError(mygram::utils::MakeError(
                mygram::utils::ErrorCode::kMySQLBinlogError,
                fetch.error_message + ". The binlog position is no longer available; run SYNC to establish a new one"));
            mygram::utils::StructuredLog()
                .Event("binlog_error")
                .Field("type", "binlog_purged")
                .Field("gtid", GetCurrentGTID())
                .Field("error", GetLastError())
                .Field("message",
                       "Binlog position no longer available on server. "
                       "Manual intervention required: run SYNC command to establish new position.")
                .Error();
            RecordReplayObstacle(ReplayObstacle::kPurged);
            should_stop_.store(true, std::memory_order_release);
            break;
          }

          case BinlogFetchResult::Status::kError: {
            SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError, fetch.error_message));
            mygram::utils::StructuredLog()
                .Event("binlog_error")
                .Field("type", "fetch_non_recoverable_error")
                .Field("gtid", GetCurrentGTID())
                .Field("error", GetLastError())
                .Field("errno", static_cast<int64_t>(fetch.error_code))
                .Error();
            should_stop_.store(true, std::memory_order_release);
            break;
          }

          case BinlogFetchResult::Status::kOK:
            // Only a successfully fetched stream event proves the connection is
            // stable. Opening a stream that is immediately lost must continue
            // escalating the reconnect backoff.
            reconnect_attempt = 0;
            if (recovering_error.has_value() &&
                (IsTransientSourceError(recovering_error->code()) || GetCurrentGTID() != recovering_gtid)) {
              ClearLastErrorIfUnchanged(*recovering_error);
              recovering_error.reset();
            }
            break;  // Process event below
        }

        // If not kOK, the switch already handled it
        if (fetch.status != BinlogFetchResult::Status::kOK) {
          break;  // Exit inner loop (reconnect or stop)
        }

        const unsigned char* event_buffer = fetch.event_data;
        size_t event_length = fetch.event_length;

        event_count++;
        mygram::utils::StructuredLog()
            .Event("binlog_debug")
            .Field("action", "received_binlog_event")
            .Field("event_num", static_cast<int64_t>(event_count))
            .Field("size", static_cast<uint64_t>(event_length))
            .Debug();

        if (!VerifyFetchedFrame(event_buffer, event_length)) {
          request_processing_failure_reconnect(ProcessingFailureKind::kDeterministic);
          break;
        }

        mybinlog::EventType event_type = mybinlog::EventType::kUnknown;

        // Check for GTID events first (need to update current_gtid)
        mybinlog::EventHeader event_header;
        if (mybinlog::ParseEventHeader(event_buffer, event_length, &event_header) == mybinlog::Status::kOk) {
          event_type = static_cast<mybinlog::EventType>(event_header.type_code);

          const PositionEventAction position_action = ObservePositionEvent(event_type, event_buffer, event_length);
          if (position_action == PositionEventAction::kContinue) {
            continue;
          }
          if (position_action == PositionEventAction::kReconnect) {
            request_processing_failure_reconnect(ProcessingFailureKind::kDeterministic);
            break;
          }
          if (position_action == PositionEventAction::kStop) {
            break;
          }

          if (event_type == mybinlog::EventType::kMariaDBAnnotateRowsEvent) {
            BinlogFrame frame;
            mybinlog::MariaDbAnnotateRowsEvent annotation;
            if (BinlogEventParser::ReadFrame(event_buffer, event_length, &frame) == mybinlog::Status::kOk &&
                mybinlog::ParseMariaDbAnnotateRowsEvent(frame.header, frame.body, frame.body_size, &annotation) ==
                    mybinlog::Status::kOk) {
              mygram::utils::StructuredLog()
                  .Event("binlog_debug")
                  .Field("action", "mariadb_rows_annotation")
                  .Field("query", annotation.query)
                  .Debug();
            }
            continue;
          }

          // Skip other MariaDB-specific events that don't need processing.
          if (event_type == mybinlog::EventType::kMariaDBBinlogCheckpointEvent ||
              event_type == mybinlog::EventType::kMariaDBStartEncryptionEvent) {
            continue;
          }

          if (event_type == mybinlog::EventType::kTableMapEvent) {
            mygram::utils::StructuredLog()
                .Event("binlog_debug")
                .Field("action", "table_map_event_detected")
                .Field("event_num", static_cast<int64_t>(event_count))
                .Debug();
            ProcessingFailureKind failure_kind = ProcessingFailureKind::kDeterministic;
            const TableMapAction table_map_action = HandleTableMapEvent(event_buffer, event_length, &failure_kind);
            if (table_map_action == TableMapAction::kReconnect) {
              request_processing_failure_reconnect(failure_kind);
              break;
            }
            if (table_map_action == TableMapAction::kStop) {
              break;
            }
            continue;
          }

          // Reject unsupported wire formats before replay suppression. A SYNC
          // watermark may justify skipping a decoded row, but it must never turn
          // an event format we cannot decode into an accepted transaction.
          if (RejectUnsupportedRuntimeEvent(event_type, event_header.flags)) {
            break;
          }

          // Everything the reader did not decode above is skipped only when it
          // is one of the informational types enumerated with a reason why
          // skipping cannot lose a row or a position, or a type this build does
          // not know that the source flagged ignorable, as the source's own
          // replicas skip it. Nothing reaches the parser by default.
          if (ClassifyReaderEvent(event_header.type_code, event_header.flags) == ReaderEventDisposition::kDataNeutral) {
            continue;
          }

          // A preceding TABLE_MAP established that this target-table row event
          // is already included in its isolated SYNC snapshot. Consume the
          // transaction's eventual COMMIT for GTID progress, but do not parse or
          // apply the row image. Non-target tables in the same replay interval
          // continue through the normal path.
          if (IsRowsEventType(event_type) && event_length >= mygram::constants::kBinlogEventHeaderLen + 6 &&
              schema_cache_.IsSuppressed(ExtractRowsEventTableId(event_buffer))) {
            continue;
          }
        }

        auto query_boundary = BinlogEventParser::QueryTransactionBoundary::kNone;
        const bool query_was_inside_transaction = position_state_.reader_transaction_open();
        bool query_parsed = false;
        QueryEventData query_data;
        if (event_type == mybinlog::EventType::kQueryEvent) {
          auto query = BinlogEventParser::ExtractQueryString(event_buffer, event_length);
          if (!query.has_value()) {
            // The statement text is unreadable in this frame, not proven
            // undecodable: keep the generic binlog code so a replay is still
            // the first recovery an operator tries.
            SetLastError(mygram::utils::MakeError(
                mygram::utils::ErrorCode::kMySQLBinlogError,
                "Failed to parse QUERY_EVENT while ROW binlog format is required; refusing to advance GTID"));
            mygram::utils::StructuredLog()
                .Event("binlog_fatal_error")
                .Field("type", "malformed_query_event")
                .Field("gtid", position_state_.received_gtid())
                .Error();
            RecordReplayObstacle(ReplayObstacle::kRepeatLimit, {}, BinlogReplayObstacles::Certainty::kSuspected);
            should_stop_.store(true, std::memory_order_release);
            break;
          }
          query_parsed = true;
          query_data = std::move(*query);
          query_boundary = BinlogEventParser::ClassifyQueryTransactionBoundary(query_data);
          if (query_boundary == BinlogEventParser::QueryTransactionBoundary::kUnsupportedXa) {
            // Real XA traffic stops here, at XA START, rather than at the
            // XA_PREPARE_LOG_EVENT, so this exit is the one SYNC has to
            // recognize as un-replayable.
            RejectUnsupportedXaTransaction("QUERY_EVENT", query_data.query);
            break;
          }
          if (position_state_.rows_received() && BinlogEventParser::IsRollbackQuery(query_data)) {
            RejectRollbackAfterRows(query_data.query);
            break;
          }
          if (query_boundary == BinlogEventParser::QueryTransactionBoundary::kBegin) {
            position_state_.BeginReaderTransaction();
          }
        }

        // Parse the binlog event using BinlogEventParser
        auto events = BinlogEventParser::ParseBinlogEvent(
            event_buffer, event_length, position_state_.received_gtid(), schema_cache_.table_maps(), table_contexts_,
            nullptr, true, mysql_config_.datetime_timezone, config_.table_names_case_insensitive);

        if (!events.empty()) {
          mygram::utils::StructuredLog()
              .Event("binlog_debug")
              .Field("action", "parsed_events")
              .Field("count", static_cast<int64_t>(events.size()))
              .Debug();

          // One QUERY_EVENT can carry DDL for several configured tables under
          // one GTID; queue none of them if any has to stop replication.
          bool ddl_stopped = false;
          for (const auto& event : events) {
            if (event.type == BinlogEventType::DDL && !ObserveConfiguredTableDdl(event)) {
              ddl_stopped = true;
              break;
            }
          }
          if (ddl_stopped) {
            break;
          }

          std::vector<std::string> statement_tables;
          for (const auto& event : events) {
            if (event.type == BinlogEventType::DDL) {
              statement_tables.push_back(event.table_name);
            }
          }
          for (size_t i = 0; i < events.size(); ++i) {
            auto& event = events[i];
            if (event.type == BinlogEventType::DDL) {
              event.statement_tables = statement_tables;
            }
            if (spdlog::should_log(spdlog::level::debug)) {
              if (event.type == BinlogEventType::INSERT || event.type == BinlogEventType::UPDATE ||
                  event.type == BinlogEventType::DELETE) {
                const char* event_type_str = "UNKNOWN";
                if (event.type == BinlogEventType::INSERT) {
                  event_type_str = "INSERT";
                } else if (event.type == BinlogEventType::UPDATE) {
                  event_type_str = "UPDATE";
                } else if (event.type == BinlogEventType::DELETE) {
                  event_type_str = "DELETE";
                }
                mygram::utils::StructuredLog()
                    .Event("binlog_debug")
                    .Field("action", "binlog_data_event")
                    .Field("event_type", event_type_str)
                    .Field("table", event.table_name)
                    .Field("pk", event.primary_key)
                    .Debug();
              }
            }

            if (event.type == BinlogEventType::INSERT || event.type == BinlogEventType::UPDATE ||
                event.type == BinlogEventType::DELETE) {
              position_state_.ObserveRows();
            }
            // The position moves only once the whole transaction is applied: after the last table a
            // statement names, or at the commit that ends CREATE TABLE ... SELECT.
            event.gtid_continues = event.type == BinlogEventType::DDL &&
                                   (position_state_.reader_transaction_open() || i + 1 < events.size());
            PushEvent(std::make_unique<BinlogEvent>(std::move(event)));
          }
          if (event_type == mybinlog::EventType::kQueryEvent &&
              query_boundary == BinlogEventParser::QueryTransactionBoundary::kEnd) {
            position_state_.EndReaderTransaction();
          }
        } else if (IsMonitoredRowsEventParseFailure(event_type, event_buffer, event_length)) {
          SetLastError(mygram::utils::MakeError(
              mygram::utils::ErrorCode::kMySQLBinlogError,
              "Failed to parse monitored ROWS_EVENT from binlog; reconnecting from last processed GTID"));
          mygram::utils::StructuredLog()
              .Event("binlog_error")
              .Field("type", "rows_event_parse_failed")
              .Field("event_type", mybinlog::EventTypeName(event_type))
              .Field("reader_gtid", position_state_.received_gtid())
              .Field("current_gtid", GetCurrentGTID())
              .Error();
          reader_failure_table = MonitoredRowsEventTable(event_buffer).value_or("");
          request_processing_failure_reconnect(ProcessingFailureKind::kDeterministic);
          break;
        } else {
          // A standalone QUERY_EVENT has no following XID. Even when the query
          // does not affect a configured table (server initialization DDL,
          // grants, etc.), enqueue its GTID behind all previously parsed work so
          // the applied position remains a complete, ordered server GTID set.
          // Never do this for BEGIN or for statements inside an explicit
          // transaction; those advance only at COMMIT/XID.
          const bool safe_ignored_query =
              query_parsed && BinlogEventParser::IsSafeIgnoredQuery(query_data, mysql_config_.ignored_ddl_prefixes);
          const bool standalone_query_completed =
              event_type == mybinlog::EventType::kQueryEvent && query_parsed &&
              !position_state_.received_gtid().empty() &&
              (query_boundary == BinlogEventParser::QueryTransactionBoundary::kEnd ||
               (query_boundary == BinlogEventParser::QueryTransactionBoundary::kNone && !query_was_inside_transaction &&
                safe_ignored_query));
          if (standalone_query_completed) {
            auto progress = std::make_unique<BinlogEvent>();
            progress->type = BinlogEventType::COMMIT;
            progress->gtid = position_state_.received_gtid();
            PushEvent(std::move(progress));
          } else if (event_type == mybinlog::EventType::kQueryEvent && query_parsed &&
                     query_boundary == BinlogEventParser::QueryTransactionBoundary::kNone && !safe_ignored_query) {
            RejectUnsafeStatementEvent(query_data.query);
            break;
          }
          if (event_type == mybinlog::EventType::kQueryEvent &&
              query_boundary == BinlogEventParser::QueryTransactionBoundary::kEnd) {
            position_state_.EndReaderTransaction();
          }
          mygram::utils::StructuredLog().Event("binlog_debug").Field("action", "event_skipped").Debug();
        }

        if (event_type == mybinlog::EventType::kXidEvent) {
          position_state_.EndReaderTransaction();
        }
        if (position_state_.mariadb_standalone_group_open() &&
            BinlogEventParser::IsRowsStatementEnd(event_buffer, static_cast<unsigned long>(event_length))) {
          auto progress = std::make_unique<BinlogEvent>();
          progress->type = BinlogEventType::COMMIT;
          progress->gtid = position_state_.received_gtid();
          PushEvent(std::move(progress));
          position_state_.CloseMariaDBStandaloneGroup();
        } else if (position_state_.mariadb_standalone_group_open() && event_type == mybinlog::EventType::kQueryEvent) {
          // Standalone QUERY_EVENT completion is handled above. Clear the group
          // marker so a later row event cannot publish the query's GTID.
          position_state_.CloseMariaDBStandaloneGroup();
        }
      }

      // Close binlog stream
      if (ShouldCloseStreamAfterReadLoop(connection_was_reestablished) && binlog_connection_ &&
          binlog_connection_->IsConnected()) {
        binlog_stream_->Close(*binlog_connection_);
      }

      if (should_stop_) {
        break;
      }

      if (processing_failure != ProcessingFailureKind::kNone) {
        // The request can originate in this reader thread (malformed wire
        // event) or in the worker. Consume its publication before reopening so
        // this recovery is counted exactly once; a concurrent later failure can
        // publish a new request after this exchange.
        auto published = ProcessingFailureKind::kNone;
        std::optional<std::string> worker_failure_table;
        {
          std::scoped_lock lock(queue_mutex_);
          published =
              processing_failure_reconnect_requested_.exchange(ProcessingFailureKind::kNone, std::memory_order_acq_rel);
          worker_failure_table.swap(worker_failure_table_);
        }
        if (static_cast<uint8_t>(published) > static_cast<uint8_t>(processing_failure)) {
          processing_failure = published;
        }
        const std::string applied_gtid = GetCurrentGTID();
        ResetProcessingBackoffAfterProgress(applied_gtid, last_processing_recovery_gtid, processing_reconnect_attempt);
        if (ShouldStopForProcessingFailure(processing_failure, applied_gtid, last_processing_failure_gtid,
                                           consecutive_processing_failures)) {
          PublishRepeatLimit(applied_gtid, worker_failure_table, reader_failure_table);
          mygram::utils::StructuredLog()
              .Event("binlog_fatal_error")
              .Field("type", "repeated_processing_failure")
              .Field("gtid", applied_gtid)
              .Field("attempt", static_cast<int64_t>(consecutive_processing_failures))
              .Error();
          should_stop_.store(true, std::memory_order_release);
          break;
        }

        // A processing failure can leave the transport healthy, but replaying
        // from the worker-owned applied position still requires a full reconnect
        // and its cancellable backoff. ReconnectUntilValidated() validates the
        // newly established connection before the stream can reopen.
        const bool reconnected =
            ReconnectUntilValidated("event_processing_failed", false, processing_reconnect_attempt);
        if (!reconnected) {
          should_stop_.store(true, std::memory_order_release);
          break;
        }
        continue;
      }
    }

  } catch (const std::exception& error) {
    SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                          std::string("Unhandled exception in binlog reader thread: ") + error.what()));
    mygram::utils::StructuredLog()
        .Event("binlog_fatal_error")
        .Field("type", "reader_thread_exception")
        .Field("error", error.what())
        .Error();
    should_stop_.store(true, std::memory_order_release);
  } catch (...) {
    SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                          "Unhandled non-standard exception in binlog reader thread"));
    mygram::utils::StructuredLog().Event("binlog_fatal_error").Field("type", "reader_thread_unknown_exception").Error();
    should_stop_.store(true, std::memory_order_release);
  }

  // Wake the worker thread in case it is blocked in PopEvent() waiting on
  // queue_cv_. Without this notification the worker would hang indefinitely
  // when the reader exits due to a fatal error (should_stop_ = true) because
  // no more events will ever be pushed and the predicate would never flip.
  WakeQueueWaiters();

  MarkThreadExited();
  mygram::utils::StructuredLog().Event("binlog_reader_thread_stopped").Info();
}

void BinlogReader::WorkerThreadFunc() {
  mygram::utils::StructuredLog().Event("binlog_worker_thread_started").Info();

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
      if (!ProcessQueuedEvent(*event, &failure_kind)) {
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
            worker_failure_table_ = event->table_name;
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
    SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                          std::string("Unhandled exception in binlog worker thread: ") + error.what()));
    mygram::utils::StructuredLog()
        .Event("binlog_fatal_error")
        .Field("type", "worker_thread_exception")
        .Field("error", error.what())
        .Error();
    should_stop_.store(true, std::memory_order_release);
  } catch (...) {
    SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                          "Unhandled non-standard exception in binlog worker thread"));
    mygram::utils::StructuredLog().Event("binlog_fatal_error").Field("type", "worker_thread_unknown_exception").Error();
    should_stop_.store(true, std::memory_order_release);
  }

  WakeQueueWaiters();
  MarkThreadExited();
  mygram::utils::StructuredLog().Event("binlog_worker_thread_stopped").Info();
}

bool BinlogReader::ProcessQueuedEvent(const BinlogEvent& event, ProcessingFailureKind* failure_kind) {
  if (failure_kind != nullptr) {
    *failure_kind = ProcessingFailureKind::kDeterministic;
  }
  if (event.type == BinlogEventType::COMMIT) {
    mygram::utils::Expected<std::string, mygram::utils::Error> advanced = mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "GTID commit was not attempted"));
    {
      std::scoped_lock lock(gtid_mutex_);
      if (!position_state_.CommitGTIDMatchesPending(event.gtid)) {
        SetLastError(mygram::utils::MakeError(
            mygram::utils::ErrorCode::kMySQLBinlogError,
            "COMMIT GTID does not match the applied transaction; refusing to advance replication position"));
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
      SetLastError(advanced.error());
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
    return AcknowledgeAppliedEvent(event);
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
      SetLastError(process_error);
    }
    return false;
  }

  processed_events_++;
  return AcknowledgeAppliedEvent(event);
}

bool BinlogReader::AcknowledgeAppliedEvent(const BinlogEvent& event) {
  if (event.gtid.empty()) {
    return true;
  }
  if (event.type == BinlogEventType::DDL && !event.gtid_continues) {
    auto advanced = UpdateCurrentGTID(event.gtid);
    if (!advanced) {
      SetLastError(advanced.error());
      return false;
    }
    return true;
  }
  std::scoped_lock lock(gtid_mutex_);
  position_state_.RecordAppliedMutation(event.gtid);
  return true;
}

bool BinlogReader::IsMonitoredRowsEventParseFailure(mybinlog::EventType event_type, const unsigned char* buffer,
                                                    unsigned long length) const {
  if (!IsRowsEventType(event_type)) {
    return false;
  }
  if (buffer == nullptr || length < mygram::constants::kBinlogEventHeaderLen + 6) {
    return true;
  }

  return MonitoredRowsEventTable(buffer).has_value();
}

std::optional<std::string> BinlogReader::MonitoredRowsEventTable(const unsigned char* buffer) const {
  const TableMetadata* metadata = schema_cache_.table_maps().Get(ExtractRowsEventTableId(buffer));
  if (metadata == nullptr) {
    return std::nullopt;
  }
  // Table contexts are keyed by the database-qualified identity
  // (e.g. "testdb.articles"). Match on the qualified key first and fall back to
  // the bare table name for empty-database configs.
  const auto table_iter = FindTableContextEntry(table_contexts_, metadata->database_name, metadata->table_name,
                                                config_.table_names_case_insensitive);
  if (table_iter == table_contexts_.end() || table_iter->second == nullptr) {
    return std::nullopt;
  }
  const config::TableConfig& table_config = table_iter->second->config;
  if (!table_config.database.empty() &&
      !TableNamesEqual(metadata->database_name, table_config.database, config_.table_names_case_insensitive)) {
    return std::nullopt;
  }
  return table_iter->first;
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

// NOLINTEND(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

#endif  // USE_MYSQL
