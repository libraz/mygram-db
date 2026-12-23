/**
 * @file binlog_reader_utils.cpp
 * @brief BinlogReader utility functions
 *
 * Contains ProcessEvent, ValidateConnection,
 * ConvertSingleGtidToRange, and UpdateCurrentGTID,
 * extracted from binlog_reader.cpp for translation unit splitting.
 */

#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

#include <spdlog/spdlog.h>

#include <chrono>
#include <cstring>
#include <map>
#include <optional>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <utility>

#include "mybinlog/mariadb_gtid.h"
#include "mybinlog/mysql_gtid.h"
#include "mysql/binlog_event_processor.h"
#include "mysql/binlog_reader_internal.h"
#include "mysql/connection_validator.h"
#include "server/server_types.h"  // For TableContext definition
#include "utils/numeric_parse.h"
#include "utils/structured_log.h"

// NOLINTBEGIN(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

namespace mygramdb::mysql {

namespace {

/**
 * Merge one MySQL GTID, untagged or tagged, into a GTID set's text.
 * @return The merged set's text, or nullopt when either input does not parse
 *         or @p next_gtid is not one source with one interval
 */
std::optional<std::string> MergeSingleMysqlGtid(const std::string& current_gtid, const std::string& next_gtid) {
  mybinlog::GtidSet next_set;
  if (mybinlog::GtidSet::Parse(next_gtid, &next_set) != mybinlog::Status::kOk) {
    return std::nullopt;
  }
  if (next_set.sources().size() != 1 || next_set.sources().begin()->second.size() != 1) {
    return std::nullopt;
  }
  mybinlog::GtidSet merged;
  if (mybinlog::GtidSet::Parse(current_gtid, &merged) != mybinlog::Status::kOk ||
      merged.Merge(next_set) != mybinlog::Status::kOk) {
    return std::nullopt;
  }
  return FormatGtidSet(merged);
}

}  // namespace

bool BinlogReader::ProcessEvent(const BinlogEvent& event, mygram::utils::Error* error_out) {
  if (error_out != nullptr) {
    *error_out = mygram::utils::Error{};
  }
  auto table_iter = table_contexts_.find(event.table_name);
  if (table_iter == table_contexts_.end()) {
    // Event is for a table we're not tracking, skip silently. Log the first
    // few occurrences for debugging.
    int current_count = skip_log_count_.fetch_add(1);
    if (current_count < 10) {
      mygram::utils::StructuredLog()
          .Event("binlog_event_skipped")
          .Field("table", event.table_name)
          .Field("reason", "non-tracked table")
          .Field("skip_count", static_cast<uint64_t>(current_count + 1))
          .Info();
    }
    auto* stats = server_stats_.load(std::memory_order_acquire);
    if (stats != nullptr) {
      stats->IncrementReplEventsSkippedOtherTables();
    }
    return true;
  }

  auto* table_context = table_iter->second;
  std::unique_lock<std::shared_mutex> generation_lock(*table_context->generation_mutex);
  const bool is_legacy_context = table_context == &legacy_table_context_;
  index::Index* current_index =
      table_context->index ? table_context->index.get() : (is_legacy_context ? legacy_index_ : nullptr);
  storage::DocumentStore* current_doc_store =
      table_context->doc_store ? table_context->doc_store.get() : (is_legacy_context ? legacy_doc_store_ : nullptr);
  const config::TableConfig* current_config = &table_context->config;
  if (current_index == nullptr || current_doc_store == nullptr) {
    mygram::utils::StructuredLog()
        .Event("binlog_error")
        .Field("type", "null_table_context")
        .Field("table", event.table_name)
        .Field("gtid", event.gtid)
        .Field("error", "Table context has null index or doc_store")
        .Error();
    return false;
  }

  // Get BM25 stats for the table (if available)
  server::BM25Stats* bm25_stats = &table_context->bm25_stats;

  // Delegate to BinlogEventProcessor
  return BinlogEventProcessor::ProcessEvent(event, *current_index, *current_doc_store, *current_config, mysql_config_,
                                            server_stats_.load(std::memory_order_acquire),
                                            cache_manager_.load(std::memory_order_acquire), bm25_stats, error_out);
}

BinlogReader::DDLSchemaCheck BinlogReader::ValidateSchemaAfterDDL(const BinlogEvent& event) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;

  auto incompatible = [&](const std::string& reason) {
    const std::string message = "SCHEMA_INCOMPATIBLE: " + reason + " (table " + event.table_name +
                                "). Replication stopped before advancing GTID; run SYNC after fixing the schema or "
                                "update the table configuration.";
    schema_incompatible_.store(true, std::memory_order_release);
    SetLastError(MakeError(ErrorCode::kMySQLInvalidSchema, message, event.table_name));
    mygram::utils::StructuredLog()
        .Event("binlog_fatal_error")
        .Field("type", "schema_incompatible")
        .Field("table", event.table_name)
        .Field("gtid", event.gtid)
        .Field("query", event.text)
        .Field("error", message)
        .Error();
    return DDLSchemaCheck::kIncompatible;
  };

  // The statement stays in the binlog, so replaying it stops on each of its tables in turn.
  auto blocked_by_statement = [&](const std::string& reason) {
    std::set<std::string> tables(event.statement_tables.begin(), event.statement_tables.end());
    tables.insert(event.table_name);
    RecordReplayObstacle(ReplayObstacle::kDdl, std::move(tables));
    return incompatible(reason);
  };

  switch (event.ddl_type) {
    case DDLType::kTruncate:
      return DDLSchemaCheck::kCompatible;
    case DDLType::kDrop:
      return blocked_by_statement("configured table was dropped");
    case DDLType::kDropDatabase:
      return blocked_by_statement("configured table's database was dropped");
    case DDLType::kRename:
      return blocked_by_statement("configured table was renamed; aliases are not followed automatically");
    case DDLType::kColumnRemoved:
      return blocked_by_statement(
          "a configured column was dropped or renamed, so its values changed without row events even if a column of "
          "that name exists now");
    case DDLType::kRowsReplaced:
      // The reader stops on these before queueing them unless a SYNC snapshot
      // covers them, and covered events are suppressed before validation.
      return incompatible("configured table's rows were replaced without row events");
    case DDLType::kUnknown:
      return blocked_by_statement("unclassified DDL affected a configured table");
    case DDLType::kAlter:
    case DDLType::kCreate:
      break;
  }

  auto table_iter = table_contexts_.find(event.table_name);
  auto baseline_iter = configured_schema_baselines_.find(event.table_name);
  if (table_iter == table_contexts_.end() || table_iter->second == nullptr ||
      baseline_iter == configured_schema_baselines_.end()) {
    return incompatible("no startup schema fingerprint exists for the affected table");
  }
  std::lock_guard<std::mutex> metadata_lock(metadata_connection_mutex_);
  if (metadata_connection_ == nullptr) {
    SetLastError(MakeError(ErrorCode::kMySQLDisconnected, "DDL schema validation requires the metadata connection",
                           event.table_name));
    return DDLSchemaCheck::kRetryableFailure;
  }

  // Capture performs a query and consumes its MYSQL_RES. Keep that entire
  // lifetime under the lock that serializes this shared connection.
  auto current = DDLSchemaValidator::Capture(*metadata_connection_, table_iter->second->config);
  if (!current) {
    const ErrorCode code = current.error().code();
    if (IsTransientSourceError(code)) {
      SetLastError(current.error());
      return DDLSchemaCheck::kRetryableFailure;
    }
    return incompatible(current.error().message());
  }

  auto comparison = DDLSchemaValidator::Compare(baseline_iter->second, *current, table_iter->second->config);
  if (!comparison) {
    return incompatible(comparison.error().message());
  }
  return DDLSchemaCheck::kCompatible;
}

std::string BinlogReader::ConvertSingleGtidToRange(const std::string& gtid) {
  if (gtid.empty()) {
    return gtid;
  }

  // MariaDB GTIDs (domain-server-seq) don't need range conversion.
  // MariaDB uses @slave_connect_state which takes the GTID as-is.
  if (mybinlog::MariaDbGtid::IsMariaDbGtidFormat(gtid)) {
    return gtid;
  }

  // If it contains commas, it's multi-UUID - process each entry separately
  if (gtid.find(',') != std::string::npos) {
    std::string result;
    size_t start = 0;
    while (start < gtid.size()) {
      size_t comma_pos = gtid.find(',', start);
      std::string entry;
      if (comma_pos == std::string::npos) {
        entry = gtid.substr(start);
        start = gtid.size();
      } else {
        entry = gtid.substr(start, comma_pos - start);
        start = comma_pos + 1;
      }
      if (!result.empty()) {
        result += ',';
      }
      result += ConvertSingleGtidToRange(entry);
    }
    return result;
  }

  // Find the colon separating UUID from transaction number
  size_t colon_pos = gtid.find(':');
  if (colon_pos == std::string::npos) {
    return gtid;
  }

  std::string after_colon = gtid.substr(colon_pos + 1);

  // If it contains a dash, it's already a range - pass through
  if (after_colon.find('-') != std::string::npos) {
    return gtid;
  }

  // A tagged single transaction ("uuid:tag:101") widens like an untagged one;
  // several intervals pass through
  const size_t tag_end = after_colon.find(':');
  if (tag_end != std::string::npos) {
    std::string normalized_tag;
    const std::string_view number = std::string_view(after_colon).substr(tag_end + 1);
    if (number.find(':') != std::string_view::npos ||
        mybinlog::NormalizeGtidTag(std::string_view(after_colon).substr(0, tag_end), &normalized_tag) !=
            mybinlog::Status::kOk) {
      return gtid;
    }
    return gtid.substr(0, colon_pos + 1 + tag_end) + ":1-" + std::string(number);
  }

  // It's a single transaction number (e.g., "uuid:101")
  // Convert to range "uuid:1-101" so the server excludes transactions 1 through 101
  return gtid.substr(0, colon_pos) + ":1-" + after_colon;
}

mygram::utils::Expected<void, mygram::utils::Error> BinlogReader::UpdateCurrentGTID(const std::string& gtid) {
  mygram::utils::Expected<std::string, mygram::utils::Error> advanced = mygram::utils::MakeUnexpected(
      mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, "GTID update was not attempted"));
  {
    std::scoped_lock lock(gtid_mutex_);
    advanced = UpdateCurrentGTIDLocked(gtid);
  }
  if (!advanced) {
    return mygram::utils::MakeUnexpected(advanced.error());
  }
  if (!ClearReachedReplayWatermarks(*advanced)) {
    return mygram::utils::MakeUnexpected(GetLastErrorObject());
  }
  return {};
}

mygram::utils::Expected<std::string, mygram::utils::Error> BinlogReader::UpdateCurrentGTIDLocked(
    const std::string& gtid) {
  if (gtid.empty()) {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLInvalidGTID, "Cannot advance an empty GTID"));
  }
  std::string applied_gtid;
  if (mybinlog::MariaDbGtid::IsMariaDbGtidFormat(gtid)) {
    mybinlog::MariaDbGtid parsed;
    mybinlog::MariaDbGtidPosition current_set;
    if (mybinlog::MariaDbGtid::Parse(gtid, &parsed) != mybinlog::Status::kOk ||
        mybinlog::MariaDbGtidPosition::Parse(current_gtid_, &current_set) != mybinlog::Status::kOk) {
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
          mygram::utils::ErrorCode::kMySQLInvalidGTID,
          "Cannot merge MariaDB GTID '" + gtid + "' into applied position '" + current_gtid_ + "'"));
    }

    std::map<uint32_t, mybinlog::MariaDbGtid> by_domain;
    for (const auto& existing : current_set.gtids) {
      auto iter = by_domain.find(existing.domain_id);
      if (iter == by_domain.end() || existing.sequence_no > iter->second.sequence_no) {
        by_domain[existing.domain_id] = existing;
      }
    }

    auto iter = by_domain.find(parsed.domain_id);
    if (iter == by_domain.end() || parsed.sequence_no >= iter->second.sequence_no) {
      by_domain[parsed.domain_id] = parsed;
    }

    mybinlog::MariaDbGtidPosition merged;
    merged.gtids.reserve(by_domain.size());
    for (const auto& [domain_id, domain_gtid] : by_domain) {
      (void)domain_id;
      merged.gtids.push_back(domain_gtid);
    }
    applied_gtid = merged.ToString();
  } else {
    auto merged = MergeSingleMysqlGtid(current_gtid_, gtid);
    if (!merged.has_value()) {
      return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
          mygram::utils::ErrorCode::kMySQLInvalidGTID,
          "Cannot merge MySQL GTID '" + gtid + "' into applied position '" + current_gtid_ + "'"));
    }
    applied_gtid = *merged;
  }
  current_gtid_ = applied_gtid;
  replay_obstacles_.ObserveApplied(applied_gtid);
  // Stamped here rather than in the callers so no path can advance the applied
  // position without also advancing the timestamp the lag gauge is derived
  // from. The commit path updates the position under an already-held lock, and
  // a lag figure that never moves reads as "perfectly caught up" no matter how
  // far behind replication really is.
  last_applied_unix_time_.store(
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count(),
      std::memory_order_release);
  return applied_gtid;
}

bool BinlogReader::ClearReachedReplayWatermarks(const std::string& applied_gtid) {
  if (applied_gtid.empty()) {
    return true;
  }
  for (const auto& [table_name, table_context] : table_contexts_) {
    if (table_context == nullptr || table_context->replay_watermark == nullptr) {
      continue;
    }
    const auto& state = table_context->replay_watermark;
    std::string watermark;
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      watermark = state->snapshot_gtid;
    }
    if (watermark.empty()) {
      continue;
    }
    // The reader and worker paths compare fences the same way; one fence must report one error on every path.
    auto reached = GtidPositionCovers(watermark, applied_gtid);
    if (!reached) {
      // The same unevaluable fence the reader and worker paths stop on. Leaving
      // it in place silently would keep suppressing rows for this table under a
      // watermark nobody can interpret.
      FailClosedOnUnevaluableReplayWatermark(table_name, applied_gtid, reached.error());
      return false;
    }
    if (!*reached) {
      continue;
    }
    std::lock_guard<std::mutex> lock(state->mutex);
    if (state->snapshot_gtid == watermark) {
      state->snapshot_gtid.clear();
      mygram::utils::StructuredLog()
          .Event("table_replay_watermark_cleared")
          .Field("table", table_name)
          .Field("watermark", watermark)
          .Field("applied_gtid", applied_gtid)
          .Info();
    }
  }
  return true;
}

bool BinlogReader::ValidateConnection() {
  // Collect required table identities from configuration.
  std::vector<ConnectionValidator::RequiredTable> required_tables;

  required_tables.reserve(table_contexts_.size());
  for (const auto& [unused_table_name, ctx] : table_contexts_) {
    (void)unused_table_name;
    required_tables.push_back({ctx->config.database, ctx->config.name});
  }

  // Get expected server UUID (empty on first connection)
  std::optional<std::string> expected_uuid;
  {
    std::lock_guard<std::mutex> lock(uuid_mutex_);
    if (!last_server_uuid_.empty()) {
      expected_uuid = last_server_uuid_;
    }
  }

  // Pass current GTID position for purge check
  std::optional<std::string> current_gtid_for_validation;
  {
    std::lock_guard<std::mutex> lock(gtid_mutex_);
    if (!current_gtid_.empty()) {
      current_gtid_for_validation = current_gtid_;
    }
  }

  // Validate connection using ConnectionValidator
  auto result = ConnectionValidator::ValidateServer(*binlog_connection_, required_tables, expected_uuid,
                                                    current_gtid_for_validation);

  if (!result.valid) {
    // Validation failed - server is invalid
    const bool same_server = expected_uuid.has_value() && result.server_uuid == expected_uuid;
    if (auto obstacle = ConnectionValidator::ClassifyPosition(result.position_state, binlog_connection_->GetFlavor(),
                                                              same_server)) {
      RecordReplayObstacle(*obstacle);
    }
    if (result.error_code.has_value()) {
      SetLastError(mygram::utils::Error(*result.error_code, "Connection validation failed: " + result.error_message));
    } else {
      SetLastError(mygram::utils::MakeError(mygram::utils::ErrorCode::kMySQLBinlogError,
                                            "Connection validation failed: " + result.error_message));
    }
    mygram::utils::StructuredLog()
        .Event("binlog_connection_validation_failed")
        .Field("gtid", GetCurrentGTID())
        .Field("error", result.error_message)
        .Error();
    return false;
  }

  // Validation succeeded - update last known server UUID
  if (result.server_uuid) {
    std::lock_guard<std::mutex> lock(uuid_mutex_);
    last_server_uuid_ = *result.server_uuid;
  }

  // Log warnings if any (e.g., failover detected)
  if (!result.warnings.empty()) {
    for (const auto& warning : result.warnings) {
      mygram::utils::StructuredLog()
          .Event("binlog_warning")
          .Field("type", "connection_validation")
          .Field("warning", warning)
          .Warn();
    }
  }

  // Log failover detection if applicable
  if (result.failover_detected) {
    mygram::utils::StructuredLog()
        .Event("mysql_failover_handled")
        .Field("old_uuid", expected_uuid.value_or(""))
        .Field("new_uuid", result.server_uuid.value_or(""))
        .Field("gtid", GetCurrentGTID())
        .Info();
  }

  return true;
}

}  // namespace mygramdb::mysql

// NOLINTEND(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

#endif  // USE_MYSQL
