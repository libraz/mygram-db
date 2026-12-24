/**
 * @file http_operational_handlers.cpp
 * @brief HTTP handlers of the server routes: info, health, config, replication, optimize and metrics
 */

#include <chrono>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <shared_mutex>
#include <string>
#include <string_view>

#include "cache/cache_manager.h"
#include "config/config.h"
#include "mysql/binlog_reader_interface.h"
#include "query/query_parser.h"
#include "server/http_request_utils.h"
#include "server/http_server.h"
#include "server/protocol_constants.h"
#include "server/readiness.h"
#include "server/response_formatter.h"
#include "server/statistics_service.h"
#include "storage/document_store.h"
#include "utils/memory_utils.h"
#include "utils/string_utils.h"
#include "version.h"

#ifdef USE_MYSQL
#include "server/sync_operation_manager.h"
#endif

using json = nlohmann::json;

namespace mygramdb::server {

namespace {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;

/// @brief Wall-clock seconds since the Unix epoch, as health bodies report it.
int64_t UnixTimestampSeconds() {
  return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

}  // namespace

void HttpServer::HandleInfo(const httplib::Request& req, httplib::Response& res) {
  // Increment request counter on the effective stats instance
  RecordRequest();
  RecordCommand(query::QueryType::INFO);

  json response;

  // Use TCP server's stats if available (includes all protocol stats), otherwise use HTTP-only stats
  ServerStats& effective_stats = GetEffectiveStats();

  // Server info
  response["server"] = "MygramDB";
  response["version"] = ::mygramdb::Version::String();
  response["uptime_seconds"] = effective_stats.GetUptimeSeconds();

  // The verdict TCP INFO and the health routes report
  const ReadinessVerdict verdict = EvaluateReadiness(CurrentReadinessInputs());
  response["data_initialized"] = verdict.data_initialized;
  response["readiness"] = verdict.ready ? "ready" : "not_ready";
  if (!verdict.ready) {
    response["readiness_reason"] = verdict.reason;
  }

  // Statistics (from TCP server if available)
  auto srv_stats = effective_stats.GetStatistics();
  response["total_requests"] = srv_stats.total_requests;
  response["total_commands_processed"] = srv_stats.total_commands_processed;
  response["total_connections_received"] = srv_stats.total_connections_received;
  response["connected_clients"] = srv_stats.active_connections;
  response["text_normalization_failures"] = mygram::utils::GetTextNormalizationFailureCount();
  for (const auto& field : kCommandCounterFields) {
    response[std::string(field.name)] = srv_stats.*field.value;
  }

  // TCP INFO, /info and /metrics share one bounded snapshot because memory
  // accounting traverses retained document/index data and is expensive.
  const auto aggregated_metrics = effective_stats.SnapshotCache().Get(table_contexts_);

  json tables_obj;
  for (const auto& [table_name, ctx] : table_contexts_) {
    const auto metrics_iter = aggregated_metrics.tables.find(table_name);
    if (metrics_iter == aggregated_metrics.tables.end()) {
      continue;
    }
    const auto& table_metrics = metrics_iter->second;

    // Per-table stats
    json table_obj;
    table_obj["documents"] = table_metrics.documents;
    table_obj["terms"] = table_metrics.terms;
    table_obj["postings"] = table_metrics.postings;
    table_obj["ngram_size"] = ctx->config.ngram_size;
    table_obj["memory_bytes"] = table_metrics.index_memory + table_metrics.document_memory;
    table_obj["memory_human"] = mygram::utils::FormatBytes(table_metrics.index_memory + table_metrics.document_memory);
    tables_obj[table_name] = table_obj;
  }

  // Update memory usage on the effective stats instance
  StatisticsService::UpdateServerStatistics(effective_stats, aggregated_metrics);

  json memory_obj;
  memory_obj["used_memory_bytes"] = aggregated_metrics.total_memory;
  memory_obj["used_memory_human"] = mygram::utils::FormatBytes(aggregated_metrics.total_memory);
  const auto peak_memory = effective_stats.GetPeakMemoryUsage();
  memory_obj["peak_memory_bytes"] = peak_memory;
  memory_obj["peak_memory_human"] = mygram::utils::FormatBytes(peak_memory);
  memory_obj["used_memory_index"] = mygram::utils::FormatBytes(aggregated_metrics.total_index_memory);
  memory_obj["used_memory_documents"] = mygram::utils::FormatBytes(aggregated_metrics.total_doc_memory);
  if (const auto ratio = StatisticsService::MemoryFragmentationRatio(aggregated_metrics, peak_memory)) {
    memory_obj["memory_fragmentation_ratio"] = *ratio;
  }

  // System memory information
  auto sys_info = mygram::utils::GetSystemMemoryInfo();
  if (sys_info) {
    memory_obj["total_system_memory"] = sys_info->total_physical_bytes;
    memory_obj["total_system_memory_human"] = mygram::utils::FormatBytes(sys_info->total_physical_bytes);
    memory_obj["available_system_memory"] = sys_info->available_physical_bytes;
    memory_obj["available_system_memory_human"] = mygram::utils::FormatBytes(sys_info->available_physical_bytes);
    if (sys_info->total_physical_bytes > 0) {
      double usage_ratio = 1.0 - static_cast<double>(sys_info->available_physical_bytes) /
                                     static_cast<double>(sys_info->total_physical_bytes);
      memory_obj["system_memory_usage_ratio"] = usage_ratio;
    }
  }

  // Process memory information
  auto proc_info = mygram::utils::GetProcessMemoryInfo();
  if (proc_info) {
    memory_obj["process_rss"] = proc_info->rss_bytes;
    memory_obj["process_rss_human"] = mygram::utils::FormatBytes(proc_info->rss_bytes);
    memory_obj["process_rss_peak"] = proc_info->peak_rss_bytes;
    memory_obj["process_rss_peak_human"] = mygram::utils::FormatBytes(proc_info->peak_rss_bytes);
  }

  // Memory health status
  auto health = mygram::utils::GetMemoryHealthStatus();
  memory_obj["memory_health"] = mygram::utils::MemoryHealthStatusToString(health);

  response["memory"] = memory_obj;

  // Aggregated index statistics
  json index_obj;
  index_obj["total_documents"] = aggregated_metrics.total_documents;
  index_obj["total_terms"] = aggregated_metrics.total_terms;
  index_obj["total_postings"] = aggregated_metrics.total_postings;
  if (aggregated_metrics.total_terms > 0) {
    index_obj["avg_postings_per_term"] =
        static_cast<double>(aggregated_metrics.total_postings) / static_cast<double>(aggregated_metrics.total_terms);
  }
  index_obj["delta_encoded_lists"] = aggregated_metrics.total_delta_encoded;
  index_obj["roaring_bitmap_lists"] = aggregated_metrics.total_roaring_bitmap;
  index_obj["optimization_status"] = StatisticsService::OptimizationStatus(aggregated_metrics);
  response["index"] = index_obj;

  // Per-table breakdown
  response["tables"] = tables_obj;

#ifdef USE_MYSQL
  // Withheld without credentials, like the Replication section of TCP INFO.
  if (AdminCredentialsAccepted(req)) {
    json replication_obj;
    if (binlog_reader_ != nullptr) {
      replication_obj["status"] = binlog_reader_->IsRunning() ? "running" : "stopped";
      replication_obj["gtid"] = binlog_reader_->GetCurrentGTID();
      replication_obj["events"] = binlog_reader_->GetProcessedEvents();
    } else {
      replication_obj["status"] = "disabled";
    }
    replication_obj["inserts_applied"] = srv_stats.repl_inserts_applied;
    replication_obj["inserts_skipped"] = srv_stats.repl_inserts_skipped;
    replication_obj["updates_applied"] = srv_stats.repl_updates_applied;
    replication_obj["updates_added"] = srv_stats.repl_updates_added;
    replication_obj["updates_removed"] = srv_stats.repl_updates_removed;
    replication_obj["updates_modified"] = srv_stats.repl_updates_modified;
    replication_obj["updates_skipped"] = srv_stats.repl_updates_skipped;
    replication_obj["deletes_applied"] = srv_stats.repl_deletes_applied;
    replication_obj["deletes_skipped"] = srv_stats.repl_deletes_skipped;
    replication_obj["ddl_executed"] = srv_stats.repl_ddl_executed;
    replication_obj["events_skipped_other_tables"] = srv_stats.repl_events_skipped_other_tables;
    response["replication"] = replication_obj;
  }
#else
  (void)req;
#endif

  // Cache statistics
  json cache_obj;
  if (cache_manager_ != nullptr && cache_manager_->IsEnabled()) {
    auto cache_stats = cache_manager_->GetStatistics();
    cache_obj["enabled"] = true;
    cache_obj["hits"] = cache_stats.cache_hits;
    cache_obj["misses"] = cache_stats.cache_misses;
    cache_obj["misses_not_found"] = cache_stats.cache_misses_not_found;
    cache_obj["misses_ttl_expired"] = cache_stats.cache_misses_ttl_expired;
    cache_obj["misses_invalidated"] = cache_stats.cache_misses_invalidated;
    cache_obj["total_queries"] = cache_stats.total_queries;
    cache_obj["hit_rate"] = cache_stats.HitRate();
    cache_obj["current_entries"] = cache_stats.current_entries;
    cache_obj["memory_bytes"] = cache_stats.current_memory_bytes;
    cache_obj["memory_human"] = mygram::utils::FormatBytes(cache_stats.current_memory_bytes);
    cache_obj["invalidation_index_memory_bytes"] = cache_stats.invalidation_index_memory_bytes;
    cache_obj["invalidation_queue_memory_bytes"] = cache_stats.invalidation_queue_memory_bytes;
    cache_obj["accounted_memory_bytes"] = cache_stats.accounted_memory_bytes;
    cache_obj["accounted_memory_human"] = mygram::utils::FormatBytes(cache_stats.accounted_memory_bytes);
    cache_obj["evictions"] = cache_stats.evictions;
    cache_obj["ttl_expirations"] = cache_stats.ttl_expirations;
    cache_obj["rejection_count"] = cache_stats.rejection_count;
    cache_obj["rejection_oversize"] = cache_stats.rejection_oversize;
    cache_obj["rejection_memory_budget"] = cache_stats.rejection_memory_budget;
    cache_obj["rejection_duplicate"] = cache_stats.rejection_duplicate;
    cache_obj["stale_entry_removals"] = cache_stats.stale_entry_removals;
    cache_obj["decompression_failures"] = cache_stats.decompression_failures;
    cache_obj["stale_lru_entries"] = cache_stats.stale_lru_entries;
    cache_obj["forced_clears"] = cache_stats.forced_clears;
    cache_obj["invalidations_immediate"] = cache_stats.invalidations_immediate;
    cache_obj["invalidations_deferred"] = cache_stats.invalidations_deferred;
    cache_obj["invalidations_batches"] = cache_stats.invalidations_batches;
    cache_obj["avg_hit_latency_ms"] = cache_stats.AverageCacheHitLatency();
    cache_obj["avg_miss_latency_ms"] = cache_stats.AverageCacheMissLatency();
    cache_obj["total_time_saved_ms"] = cache_stats.TotalTimeSaved();
    cache_obj["max_memory_bytes"] = cache_stats.max_memory_bytes;
    cache_obj["max_memory_human"] = mygram::utils::FormatBytes(cache_stats.max_memory_bytes);
    cache_obj["min_query_cost_ms"] = cache_stats.min_query_cost_ms;
    cache_obj["ttl_seconds"] = cache_stats.ttl_seconds;
    cache_obj["compression_enabled"] = cache_stats.compression_enabled;
  } else {
    cache_obj["enabled"] = false;
  }
  response["cache"] = cache_obj;

  SendJson(res, kHttpOk, response);
}

ReadinessInputs HttpServer::CurrentReadinessInputs() const {
  ReadinessInputs inputs;
  inputs.binlog_reader = binlog_reader_;
  inputs.data_initialized = initial_data_.IsReady();
  inputs.load_phase = initial_data_.LoadPhase();
  inputs.loading = loading_ != nullptr && loading_->load();
  inputs.replication_paused_for_dump =
      replication_paused_for_dump_ != nullptr && replication_paused_for_dump_->load(std::memory_order_acquire);
  inputs.sync_in_progress = any_syncing_checker_ ? any_syncing_checker_() :
#ifdef USE_MYSQL
                                                 sync_manager_ != nullptr && sync_manager_->IsAnySyncing();
#else
                                                 false;
#endif
  return inputs;
}

void HttpServer::HandleHealth(const httplib::Request& /*req*/, httplib::Response& res) {
  // Health probes are intentionally NOT counted in total_requests:
  // they are typically driven by orchestrators (Kubernetes liveness/readiness)
  // at high frequency and would distort QPS metrics for actual application traffic.
  // The route table carries that decision (`counts_requests`) so the pre-routing
  // denial branches account a rejected probe the same way.
  json response;
  response["status"] = "ok";
  response["timestamp"] = UnixTimestampSeconds();

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleHealthLive(const httplib::Request& /*req*/, httplib::Response& res) {
  // Health probe — not counted in total_requests; see HandleHealth.
  // Liveness probe: Always return 200 OK if the process is running
  // This is used by orchestrators (Kubernetes, Docker) to detect deadlocks
  json response;
  response["status"] = "alive";
  response["timestamp"] = UnixTimestampSeconds();

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleHealthReady(const httplib::Request& req, httplib::Response& res) {
  // Health probe — not counted in total_requests; see HandleHealth.
  // Readiness probe: Return 200 OK if ready to accept traffic, 503 otherwise
  const ReadinessVerdict verdict = EvaluateReadiness(CurrentReadinessInputs());

  json response;
  response["loading"] = verdict.loading;
  response["data_initialized"] = verdict.data_initialized;
#ifdef USE_MYSQL
  if (binlog_reader_ != nullptr) {
    response["replication_running"] = verdict.replication_available();
    response["replication_starting"] = verdict.replication == ReplicationAvailability::kStarting;
    response["replication_paused_for_dump"] = verdict.replication_paused_for_dump;
    response["sync_in_progress"] = verdict.sync_in_progress;
    // The probe names the fault by code and by the code's own description. The
    // reader's message is verbatim MySQL text that can carry the replication
    // account and the address the server sees, so it stays on the credentialed
    // /replication/status route and in the structured log.
    response["replication_last_error"] = ReplicationErrorSummary(*binlog_reader_);
    response["replication_last_error_code"] = static_cast<uint16_t>(binlog_reader_->GetLastErrorCode());
    response["replication_last_applied_unixtime"] = binlog_reader_->GetLastAppliedUnixTime();
    response["replication_seconds_since_last_applied"] = binlog_reader_->GetSecondsSinceLastApplied();
    if (AdminCredentialsAccepted(req)) {
      response["replication_crc_errors"] = binlog_reader_->GetCRCErrors();
      response["replication_schema_incompatible"] = binlog_reader_->HasSchemaIncompatibleError();
    }
  }
#endif

  response["status"] = verdict.ready ? "ready" : "not_ready";
  if (!verdict.ready) {
    response["reason"] = verdict.reason;
  }
  response["timestamp"] = UnixTimestampSeconds();
  SendJson(res, verdict.ready ? kHttpOk : kHttpServiceUnavailable, response);
}

void HttpServer::HandleHealthDetail(const httplib::Request& req, httplib::Response& res) {
  // Health probe — not counted in total_requests; see HandleHealth.
  // Detailed health: Return comprehensive component status
  json response;

  // Overall status. The verdict is the same one /health/ready renders, so this
  // route cannot raise an alert for a state the readiness probe calls healthy.
  const ReadinessVerdict verdict = EvaluateReadiness(CurrentReadinessInputs());
  const bool is_loading = verdict.loading;
  response["status"] = verdict.ready ? "healthy" : "degraded";
  if (!verdict.ready) {
    response["reason"] = verdict.reason;
  }
  response["timestamp"] = UnixTimestampSeconds();

  // Uptime from this HttpServer instance's construction time
  auto uptime =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start_time_).count();
  response["uptime_seconds"] = uptime;

  // Components status
  json components;

  // Server component
  json server_comp;
  server_comp["status"] = is_loading ? "loading" : "ready";
  server_comp["loading"] = is_loading;
  components["server"] = server_comp;

  // Index component (aggregate from all tables)
  json index_comp;
  size_t total_terms = 0;
  size_t total_documents = 0;
  for (const auto& [table_name, ctx] : table_contexts_) {
    if (ctx != nullptr && ctx->index) {
      std::shared_lock<std::shared_mutex> generation_lock(*ctx->generation_mutex);
      total_terms += ctx->index->TermCount();
      // Note: Index doesn't have document count method, use doc_store instead
      if (ctx->doc_store != nullptr) {
        total_documents += ctx->doc_store->Size();
      }
    }
  }
  index_comp["status"] = "ok";
  index_comp["total_terms"] = total_terms;
  index_comp["total_documents"] = total_documents;
  components["index"] = index_comp;

  // Cache component (if available)
  if (cache_manager_ != nullptr) {
    json cache_comp;
    auto cache_stats = cache_manager_->GetStatistics();
    const bool cache_enabled = cache_manager_->IsEnabled();
    cache_comp["status"] = cache_enabled ? "ok" : "disabled";
    cache_comp["enabled"] = cache_enabled;
    cache_comp["hit_rate"] = cache_stats.HitRate();
    cache_comp["total_hits"] = cache_stats.cache_hits;
    cache_comp["total_misses"] = cache_stats.cache_misses;
    cache_comp["current_entries"] = cache_stats.current_entries;
    components["cache"] = cache_comp;
  }

#ifdef USE_MYSQL
  // Binlog component (if available)
  if (binlog_reader_ != nullptr) {
    json binlog_comp;
    // The binlog position, the counters derived from it, and the schema
    // verdict are what GET /replication/status protects. Serving them from an
    // open probe would leave that route gated in name only.
    const bool expose_replication_detail = AdminCredentialsAccepted(req);
    const bool replication_starting = verdict.replication == ReplicationAvailability::kStarting;
    binlog_comp["status"] = ToString(verdict.replication);
    if (verdict.replication == ReplicationAvailability::kRunning || replication_starting) {
      binlog_comp["running"] = !replication_starting;
      binlog_comp["starting"] = replication_starting;
      if (expose_replication_detail) {
        binlog_comp["current_gtid"] = binlog_reader_->GetCurrentGTID();
        binlog_comp["processed_events"] = binlog_reader_->GetProcessedEvents();
        binlog_comp["queue_size"] = binlog_reader_->GetQueueSize();
      }
    } else {
      binlog_comp["running"] = false;
      binlog_comp["paused_for_dump"] = verdict.replication_paused_for_dump;
    }
    binlog_comp["replication_state"] = mysql::ToString(binlog_reader_->GetReplicationState());
    binlog_comp["last_error_code"] = static_cast<uint16_t>(binlog_reader_->GetLastErrorCode());
    binlog_comp["last_error"] = ReplicationErrorSummary(*binlog_reader_);
    binlog_comp["last_applied_unixtime"] = binlog_reader_->GetLastAppliedUnixTime();
    binlog_comp["seconds_since_last_applied"] = binlog_reader_->GetSecondsSinceLastApplied();
    if (expose_replication_detail) {
      binlog_comp["crc_errors"] = binlog_reader_->GetCRCErrors();
      binlog_comp["schema_incompatible"] = binlog_reader_->HasSchemaIncompatibleError();
    }
    components["binlog"] = binlog_comp;
  }
#endif

  response["components"] = components;

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleConfig(const httplib::Request& /*req*/, httplib::Response& res) {
  RecordRequest();
  RecordCommand(query::QueryType::CONFIG_SHOW);

  if (full_config_ == nullptr) {
    SendError(res, MakeError(ErrorCode::kServerInitMissingDependency, "Server configuration is not available"));
    return;
  }

  json response;

  // MySQL config summary (no credentials)
  json mysql_obj;
  mysql_obj["configured"] = !full_config_->mysql.user.empty() || !full_config_->mysql.host.empty();
  mysql_obj["database_defined"] = !full_config_->mysql.database.empty();
  response["mysql"] = mysql_obj;

  // API config summary (no bind/port exposure)
  json api_obj;
  api_obj["tcp"]["enabled"] = true;
  api_obj["http"]["enabled"] = full_config_->api.http.enable;
  api_obj["http"]["cors_enabled"] = full_config_->api.http.enable_cors;
  response["api"] = api_obj;

  // Network ACL status
  json net_obj;
  net_obj["allow_cidrs_configured"] = !full_config_->network.allow_cidrs.empty();
  response["network"] = net_obj;

  // Replication config summary
  json repl_obj;
  repl_obj["enable"] = full_config_->replication.enable;
  response["replication"] = repl_obj;

  response["notes"] =
      "Sensitive configuration values are redacted over HTTP. Use CONFIG SHOW over a secured connection for details.";

  SendJson(res, kHttpOk, response);
}

void HttpServer::HandleReplicationStatus(const httplib::Request& /*req*/, httplib::Response& res) {
  RecordRequest();
  RecordCommand(query::QueryType::REPLICATION_STATUS);

#ifdef USE_MYSQL
  if (binlog_reader_ == nullptr) {
    SendJson(res, kHttpOk, {{"enabled", false}, {"status", "not_configured"}});
    return;
  }

  json response;
  const bool is_running = binlog_reader_->IsRunning();
  const auto replication_state = binlog_reader_->GetReplicationState();
  response["enabled"] = is_running;
  response["status"] = mysql::ToString(replication_state);
  response["current_gtid"] = binlog_reader_->GetCurrentGTID();
  response["processed_events"] = binlog_reader_->GetProcessedEvents();
  response["queue_size"] = binlog_reader_->GetQueueSize();
  response["crc_errors"] = binlog_reader_->GetCRCErrors();
  response["schema_incompatible"] = binlog_reader_->HasSchemaIncompatibleError();
  response["last_error_code"] = static_cast<uint16_t>(binlog_reader_->GetLastErrorCode());
  response["last_error"] = binlog_reader_->GetLastError();
  response["last_applied_unixtime"] = binlog_reader_->GetLastAppliedUnixTime();
  response["seconds_since_last_applied"] = binlog_reader_->GetSecondsSinceLastApplied();

  SendJson(res, kHttpOk, response);
#else
  SendError(res, kHttpServiceUnavailable, MakeError(ErrorCode::kNotImplemented, "MySQL replication not compiled"));
#endif
}

void HttpServer::HandleOptimize(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  const auto parsed_body = ParseHttpJsonRequest(req, res);
  if (!parsed_body) {
    return;
  }
  const json& body = *parsed_body;
  for (const auto& [key, value] : body.items()) {
    (void)value;
    if (key != "table") {
      SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Unsupported field: " + key));
      return;
    }
  }

  std::string table;
  if (body.contains("table")) {
    if (!body["table"].is_string()) {
      SendError(res, MakeError(ErrorCode::kQuerySyntaxError, "Field 'table' must be a string"));
      return;
    }
    table = body["table"].get<std::string>();
    // To the handler an empty name means every table; only omitting the field asks for that.
    if (table.empty()) {
      SendError(res, MakeError(ErrorCode::kTableNotFound, "Table not found: "));
      return;
    }
  }

  RecordCommand(query::QueryType::OPTIMIZE);
  if (!optimize_callback_) {
    SendError(res, kHttpServiceUnavailable,
              MakeError(ErrorCode::kServerInitMissingDependency, "OPTIMIZE handler is not available"));
    return;
  }

  // The handler resolves the table after its busy checks, so a named table is not looked up here.
  const std::string result = optimize_callback_(table);
  constexpr std::string_view kOkPrefix = "OK ";
  if (result.rfind(kOkPrefix, 0) == 0) {
    json response;
    response["status"] = "ok";
    response["result"] = result.substr(kOkPrefix.size());
    SendJson(res, kHttpOk, response);
    return;
  }

  if (const auto error_frame = protocol::ParseErrorFrame(result); error_frame.has_value()) {
    const auto code = error_frame->code.has_value() ? static_cast<mygram::utils::ErrorCode>(*error_frame->code)
                                                    : mygram::utils::ErrorCode::kUnknown;
    int status = kHttpServiceUnavailable;
    if (code == ErrorCode::kTableNotFound && !table.empty()) {
      status = kHttpNotFound;
    } else if (code == ErrorCode::kInternalError) {
      status = kHttpInternalServerError;
    }
    SendError(res, status, MakeError(code, std::string(error_frame->message)));
    return;
  }
  SendError(res, MakeError(ErrorCode::kInternalError, result));
}

void HttpServer::HandleMetrics(const httplib::Request& req, httplib::Response& res) {
  RecordRequest();

  ServerStats& effective_stats = GetEffectiveStats();

  // Aggregate metrics
  auto aggregated_metrics = effective_stats.SnapshotCache().Get(table_contexts_);

  // Update server statistics
  StatisticsService::UpdateServerStatistics(effective_stats, aggregated_metrics);

  // Format response
  std::string metrics =
      ResponseFormatter::FormatPrometheusMetrics(aggregated_metrics, effective_stats, table_contexts_, binlog_reader_,
                                                 cache_manager_, thread_pool_, AdminCredentialsAccepted(req));
  res.status = kHttpOk;
  res.set_content(metrics, "text/plain; version=0.0.4; charset=utf-8");
}

}  // namespace mygramdb::server
