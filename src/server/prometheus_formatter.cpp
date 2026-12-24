/**
 * @file prometheus_formatter.cpp
 * @brief Prometheus text exposition of GET /metrics
 */

#include <iomanip>
#include <sstream>

#include "cache/cache_manager.h"
#include "server/protocol_constants.h"
#include "server/response_formatter.h"
#include "server/statistics_service.h"
#include "server/tcp_server.h"
#include "server/thread_pool.h"
#include "utils/memory_utils.h"
#include "version.h"

#ifdef USE_MYSQL
#include "mysql/binlog_reader_interface.h"
#endif

namespace mygramdb::server {

namespace {

std::string EscapePrometheusLabelValue(std::string_view value) {
  std::string escaped;
  escaped.reserve(value.size());
  for (char ch : value) {
    switch (ch) {
      case '\\':
        escaped += "\\\\";
        break;
      case '"':
        escaped += "\\\"";
        break;
      case '\n':
        escaped += "\\n";
        break;
      default:
        escaped += ch;
        break;
    }
  }
  return escaped;
}

}  // namespace

std::string ResponseFormatter::FormatPrometheusMetrics(const AggregatedMetrics& metrics, const ServerStats& stats,
                                                       mysql::IBinlogReader* binlog_reader,
                                                       cache::CacheManager* cache_manager,
                                                       const ThreadPool* thread_pool, bool include_replication) {
  std::ostringstream oss;

  // Server info (version as label)
  oss << "# HELP mygramdb_server_info MygramDB server information\n";
  oss << "# TYPE mygramdb_server_info gauge\n";
  oss << "mygramdb_server_info{version=\"" << ::mygramdb::Version::String() << "\"} 1\n";
  oss << "\n";

  // Server uptime
  oss << "# HELP mygramdb_server_uptime_seconds Server uptime in seconds\n";
  oss << "# TYPE mygramdb_server_uptime_seconds counter\n";
  oss << "mygramdb_server_uptime_seconds " << stats.GetUptimeSeconds() << "\n";
  oss << "\n";

  // Total commands processed. The total and the per-command breakdown below
  // must come from this one snapshot: reading the counters twice lets the
  // total exceed the sum of its parts under load, which makes a
  // "other = total - sum(known)" panel show a phantom bucket.
  auto cmd_stats = stats.GetStatistics();
  oss << "# HELP mygramdb_server_commands_total Total number of commands processed\n";
  oss << "# TYPE mygramdb_server_commands_total counter\n";
  oss << "mygramdb_server_commands_total " << cmd_stats.total_commands_processed << "\n";
  oss << "\n";

  oss << "# HELP mygramdb_text_normalization_failures_total Total failed text normalization operations\n";
  oss << "# TYPE mygramdb_text_normalization_failures_total counter\n";
  oss << "mygramdb_text_normalization_failures_total " << mygram::utils::GetTextNormalizationFailureCount() << "\n";
  oss << "\n";

  // Command counters by type
  oss << "# HELP mygramdb_command_total Total number of commands executed by type\n";
  oss << "# TYPE mygramdb_command_total counter\n";
  constexpr std::string_view kCounterPrefix = "cmd_";
  for (const auto& field : kCommandCounterFields) {
    if (const uint64_t count = cmd_stats.*field.value; count > 0) {
      oss << "mygramdb_command_total{command=\"" << field.name.substr(kCounterPrefix.size()) << "\"} " << count << "\n";
    }
  }
  oss << "\n";

  // Memory usage by type
  oss << "# HELP mygramdb_memory_used_bytes Current memory usage in bytes\n";
  oss << "# TYPE mygramdb_memory_used_bytes gauge\n";
  oss << "mygramdb_memory_used_bytes{type=\"index\"} " << metrics.total_index_memory << "\n";
  oss << "mygramdb_memory_used_bytes{type=\"documents\"} " << metrics.total_doc_memory << "\n";
  oss << "mygramdb_memory_used_bytes{type=\"total\"} " << metrics.total_memory << "\n";
  oss << "\n";

  // Peak memory
  oss << "# HELP mygramdb_memory_peak_bytes Peak memory usage since server start\n";
  oss << "# TYPE mygramdb_memory_peak_bytes gauge\n";
  oss << "mygramdb_memory_peak_bytes " << stats.GetPeakMemoryUsage() << "\n";
  oss << "\n";

  // Memory fragmentation ratio
  if (const auto ratio = StatisticsService::MemoryFragmentationRatio(metrics, stats.GetPeakMemoryUsage())) {
    oss << "# HELP mygramdb_memory_fragmentation_ratio Memory fragmentation ratio\n";
    oss << "# TYPE mygramdb_memory_fragmentation_ratio gauge\n";
    oss << "mygramdb_memory_fragmentation_ratio " << std::fixed << std::setprecision(2) << *ratio << "\n";
    oss << "\n";
  }

  // System memory information
  auto sys_info = mygram::utils::GetSystemMemoryInfo();
  if (sys_info) {
    oss << "# HELP mygramdb_memory_system_total_bytes Total system physical memory\n";
    oss << "# TYPE mygramdb_memory_system_total_bytes gauge\n";
    oss << "mygramdb_memory_system_total_bytes " << sys_info->total_physical_bytes << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_memory_system_available_bytes Available system physical memory\n";
    oss << "# TYPE mygramdb_memory_system_available_bytes gauge\n";
    oss << "mygramdb_memory_system_available_bytes " << sys_info->available_physical_bytes << "\n";
    oss << "\n";

    if (sys_info->total_physical_bytes > 0) {
      double usage_ratio = 1.0 - static_cast<double>(sys_info->available_physical_bytes) /
                                     static_cast<double>(sys_info->total_physical_bytes);
      oss << "# HELP mygramdb_memory_system_usage_ratio System memory usage ratio\n";
      oss << "# TYPE mygramdb_memory_system_usage_ratio gauge\n";
      oss << "mygramdb_memory_system_usage_ratio " << std::fixed << std::setprecision(2) << usage_ratio << "\n";
      oss << "\n";
    }
  }

  // Process memory information
  auto proc_info = mygram::utils::GetProcessMemoryInfo();
  if (proc_info) {
    oss << "# HELP mygramdb_memory_process_rss_bytes Process resident set size\n";
    oss << "# TYPE mygramdb_memory_process_rss_bytes gauge\n";
    oss << "mygramdb_memory_process_rss_bytes " << proc_info->rss_bytes << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_memory_process_rss_peak_bytes Peak process RSS since start\n";
    oss << "# TYPE mygramdb_memory_process_rss_peak_bytes gauge\n";
    oss << "mygramdb_memory_process_rss_peak_bytes " << proc_info->peak_rss_bytes << "\n";
    oss << "\n";
  }

  // Memory health status (0=UNKNOWN, 1=HEALTHY, 2=WARNING, 3=CRITICAL)
  auto health = mygram::utils::GetMemoryHealthStatus();
  int health_value = 0;
  switch (health) {
    case mygram::utils::MemoryHealthStatus::HEALTHY:
      health_value = 1;
      break;
    case mygram::utils::MemoryHealthStatus::WARNING:
      health_value = 2;
      break;
    case mygram::utils::MemoryHealthStatus::CRITICAL:
      health_value = 3;
      break;
    case mygram::utils::MemoryHealthStatus::UNKNOWN:
    default:
      health_value = 0;
      break;
  }
  oss << "# HELP mygramdb_memory_health_status Memory health status (0=UNKNOWN, 1=HEALTHY, 2=WARNING, 3=CRITICAL)\n";
  oss << "# TYPE mygramdb_memory_health_status gauge\n";
  oss << "mygramdb_memory_health_status " << health_value << "\n";
  oss << "\n";

  // Aggregated index statistics
  oss << "# HELP mygramdb_index_documents_total Total number of documents in the index\n";
  oss << "# TYPE mygramdb_index_documents_total gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    const std::string table_label = EscapePrometheusLabelValue(table_name);
    oss << "mygramdb_index_documents_total{table=\"" << table_label << "\"} " << table_metrics.documents << "\n";
  }
  oss << "\n";

  oss << "# HELP mygramdb_index_terms_total Total number of unique terms\n";
  oss << "# TYPE mygramdb_index_terms_total gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    const std::string table_label = EscapePrometheusLabelValue(table_name);
    oss << "mygramdb_index_terms_total{table=\"" << table_label << "\"} " << table_metrics.terms << "\n";
  }
  oss << "\n";

  oss << "# HELP mygramdb_index_postings_total Total number of postings\n";
  oss << "# TYPE mygramdb_index_postings_total gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    const std::string table_label = EscapePrometheusLabelValue(table_name);
    oss << "mygramdb_index_postings_total{table=\"" << table_label << "\"} " << table_metrics.postings << "\n";
  }
  oss << "\n";

  oss << "# HELP mygramdb_index_postings_per_term_avg Average postings per term\n";
  oss << "# TYPE mygramdb_index_postings_per_term_avg gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    if (table_metrics.terms > 0) {
      const std::string table_label = EscapePrometheusLabelValue(table_name);
      double avg = static_cast<double>(table_metrics.postings) / static_cast<double>(table_metrics.terms);
      oss << "mygramdb_index_postings_per_term_avg{table=\"" << table_label << "\"} " << std::fixed
          << std::setprecision(2) << avg << "\n";
    }
  }
  oss << "\n";

  oss << "# HELP mygramdb_index_delta_encoded_lists Delta-encoded posting lists count\n";
  oss << "# TYPE mygramdb_index_delta_encoded_lists gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    const std::string table_label = EscapePrometheusLabelValue(table_name);
    oss << "mygramdb_index_delta_encoded_lists{table=\"" << table_label << "\"} " << table_metrics.delta_encoded
        << "\n";
  }
  oss << "\n";

  oss << "# HELP mygramdb_index_roaring_bitmap_lists Roaring bitmap posting lists count\n";
  oss << "# TYPE mygramdb_index_roaring_bitmap_lists gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    const std::string table_label = EscapePrometheusLabelValue(table_name);
    oss << "mygramdb_index_roaring_bitmap_lists{table=\"" << table_label << "\"} " << table_metrics.roaring_bitmap
        << "\n";
  }
  oss << "\n";

  oss << "# HELP mygramdb_index_optimization_in_progress Index optimization in progress (0=idle, 1=running)\n";
  oss << "# TYPE mygramdb_index_optimization_in_progress gauge\n";
  for (const auto& [table_name, table_metrics] : metrics.tables) {
    int optimizing = table_metrics.optimizing ? 1 : 0;
    const std::string table_label = EscapePrometheusLabelValue(table_name);
    oss << "mygramdb_index_optimization_in_progress{table=\"" << table_label << "\"} " << optimizing << "\n";
  }
  oss << "\n";

  // Client connections
  oss << "# HELP mygramdb_clients_connected Current number of connected clients\n";
  oss << "# TYPE mygramdb_clients_connected gauge\n";
  oss << "mygramdb_clients_connected " << stats.GetActiveConnections() << "\n";
  oss << "\n";

  oss << "# HELP mygramdb_clients_total Total number of client connections received\n";
  oss << "# TYPE mygramdb_clients_total counter\n";
  oss << "mygramdb_clients_total " << cmd_stats.total_connections_received << "\n";
  oss << "\n";

  oss << "# HELP mygramdb_dump_last_success_timestamp_seconds Unix timestamp of the most recent successful dump\n";
  oss << "# TYPE mygramdb_dump_last_success_timestamp_seconds gauge\n";
  oss << "mygramdb_dump_last_success_timestamp_seconds " << stats.GetDumpLastSuccessTimestampSeconds() << "\n";
  oss << "\n";

  oss << "# HELP mygramdb_dump_failures_total Total failed dump attempts by trigger\n";
  oss << "# TYPE mygramdb_dump_failures_total counter\n";
  oss << "mygramdb_dump_failures_total{trigger=\"manual\"} " << stats.GetDumpFailuresManual() << "\n";
  oss << "mygramdb_dump_failures_total{trigger=\"auto\"} " << stats.GetDumpFailuresAuto() << "\n";
  oss << "\n";

  oss << "# HELP mygramdb_requests_denied_total Total denied requests by reason and protocol surface\n";
  oss << "# TYPE mygramdb_requests_denied_total counter\n";
  oss << "mygramdb_requests_denied_total{reason=\"rate_limit\",surface=\"tcp\"} "
      << stats.GetRequestsDeniedRateLimitTcp() << "\n";
  oss << "mygramdb_requests_denied_total{reason=\"rate_limit\",surface=\"http\"} "
      << stats.GetRequestsDeniedRateLimitHttp() << "\n";
  oss << "mygramdb_requests_denied_total{reason=\"acl\",surface=\"tcp\"} " << stats.GetRequestsDeniedAclTcp() << "\n";
  oss << "mygramdb_requests_denied_total{reason=\"acl\",surface=\"http\"} " << stats.GetRequestsDeniedAclHttp() << "\n";
  oss << "mygramdb_requests_denied_total{reason=\"connection_limit\",surface=\"tcp\"} "
      << stats.GetRequestsDeniedConnectionLimitTcp() << "\n";
  oss << "mygramdb_requests_denied_total{reason=\"connection_limit\",surface=\"http\"} "
      << stats.GetRequestsDeniedConnectionLimitHttp() << "\n";
  oss << "mygramdb_requests_denied_total{reason=\"pool_full\",surface=\"tcp\"} " << stats.GetRequestsDeniedPoolFullTcp()
      << "\n";
  oss << "\n";

  // SERVER_BUSY is emitted when Submit() rejects a reactor drain task. These
  // gauges expose the queue pressure that led to the denial counter above.
  const size_t queue_depth = thread_pool != nullptr ? thread_pool->GetQueueSize() : 0;
  const size_t queue_capacity = thread_pool != nullptr ? thread_pool->GetMaxQueueSize() : 0;
  const size_t worker_count = thread_pool != nullptr ? thread_pool->GetThreadCount() : 0;
  oss << "# HELP mygramdb_thread_pool_queue_depth Current queued request-drain tasks\n";
  oss << "# TYPE mygramdb_thread_pool_queue_depth gauge\n";
  oss << "mygramdb_thread_pool_queue_depth " << queue_depth << "\n";
  oss << "\n";
  oss << "# HELP mygramdb_thread_pool_queue_capacity Configured request-drain queue capacity (0 means unbounded)\n";
  oss << "# TYPE mygramdb_thread_pool_queue_capacity gauge\n";
  oss << "mygramdb_thread_pool_queue_capacity " << queue_capacity << "\n";
  oss << "\n";
  oss << "# HELP mygramdb_thread_pool_workers Request-drain worker threads\n";
  oss << "# TYPE mygramdb_thread_pool_workers gauge\n";
  oss << "mygramdb_thread_pool_workers " << worker_count << "\n";
  oss << "\n";

  // Replication statistics
#ifdef USE_MYSQL
  if (include_replication && binlog_reader != nullptr) {
    oss << "# HELP mygramdb_replication_running Replication status (0=stopped, 1=running)\n";
    oss << "# TYPE mygramdb_replication_running gauge\n";
    oss << "mygramdb_replication_running " << (binlog_reader->IsRunning() ? 1 : 0) << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_state Replication lifecycle state\n";
    oss << "# TYPE mygramdb_replication_state gauge\n";
    oss << "mygramdb_replication_state{state=\"" << mysql::ToString(binlog_reader->GetReplicationState()) << "\"} 1\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_events_processed Total number of binlog events processed\n";
    oss << "# TYPE mygramdb_replication_events_processed counter\n";
    oss << "mygramdb_replication_events_processed " << binlog_reader->GetProcessedEvents() << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_crc_errors_total Total binlog event CRC errors\n";
    oss << "# TYPE mygramdb_replication_crc_errors_total counter\n";
    oss << "mygramdb_replication_crc_errors_total " << binlog_reader->GetCRCErrors() << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_schema_incompatible Whether replication stopped for an incompatible schema\n";
    oss << "# TYPE mygramdb_replication_schema_incompatible gauge\n";
    oss << "mygramdb_replication_schema_incompatible " << (binlog_reader->HasSchemaIncompatibleError() ? 1 : 0) << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_last_error_code Last replication error code (0 means none)\n";
    oss << "# TYPE mygramdb_replication_last_error_code gauge\n";
    oss << "mygramdb_replication_last_error_code " << static_cast<uint16_t>(binlog_reader->GetLastErrorCode()) << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_last_applied_unixtime Unix timestamp of the last successfully applied "
           "position\n";
    oss << "# TYPE mygramdb_replication_last_applied_unixtime gauge\n";
    oss << "mygramdb_replication_last_applied_unixtime " << binlog_reader->GetLastAppliedUnixTime() << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_seconds_since_last_applied Seconds since the last successfully applied "
           "position (-1 means unknown)\n";
    oss << "# TYPE mygramdb_replication_seconds_since_last_applied gauge\n";
    oss << "mygramdb_replication_seconds_since_last_applied " << binlog_reader->GetSecondsSinceLastApplied() << "\n";
    oss << "\n";
  }

  if (include_replication) {
    // Replication operation counters
    oss << "# HELP mygramdb_replication_inserts_total Total number of INSERT operations\n";
    oss << "# TYPE mygramdb_replication_inserts_total counter\n";
    oss << "mygramdb_replication_inserts_total{status=\"applied\"} " << stats.GetReplInsertsApplied() << "\n";
    oss << "mygramdb_replication_inserts_total{status=\"skipped\"} " << stats.GetReplInsertsSkipped() << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_updates_total Total number of UPDATE operations\n";
    oss << "# TYPE mygramdb_replication_updates_total counter\n";
    oss << "mygramdb_replication_updates_total{status=\"applied\"} " << stats.GetReplUpdatesApplied() << "\n";
    oss << "mygramdb_replication_updates_total{status=\"added\"} " << stats.GetReplUpdatesAdded() << "\n";
    oss << "mygramdb_replication_updates_total{status=\"removed\"} " << stats.GetReplUpdatesRemoved() << "\n";
    oss << "mygramdb_replication_updates_total{status=\"modified\"} " << stats.GetReplUpdatesModified() << "\n";
    oss << "mygramdb_replication_updates_total{status=\"skipped\"} " << stats.GetReplUpdatesSkipped() << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_deletes_total Total number of DELETE operations\n";
    oss << "# TYPE mygramdb_replication_deletes_total counter\n";
    oss << "mygramdb_replication_deletes_total{status=\"applied\"} " << stats.GetReplDeletesApplied() << "\n";
    oss << "mygramdb_replication_deletes_total{status=\"skipped\"} " << stats.GetReplDeletesSkipped() << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_replication_ddl_total Total number of DDL operations executed\n";
    oss << "# TYPE mygramdb_replication_ddl_total counter\n";
    oss << "mygramdb_replication_ddl_total " << stats.GetReplDdlExecuted() << "\n";
    oss << "\n";
  }
#else
  (void)binlog_reader;  // Suppress unused parameter warning
  (void)include_replication;
#endif

  // Cache statistics. Keep the complete metric family present while caching
  // is disabled: CacheManager retains cumulative diagnostics after Disable(),
  // and omitting the series would turn an operational state change into
  // Prometheus absence (breaking rate()/absent() alerts and dashboards).
  if (cache_manager != nullptr) {
    auto cache_stats = cache_manager->GetStatistics();

    oss << "# HELP mygramdb_cache_hits_total Total number of cache hits\n";
    oss << "# TYPE mygramdb_cache_hits_total counter\n";
    oss << "mygramdb_cache_hits_total " << cache_stats.cache_hits << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_misses_total Total number of cache misses\n";
    oss << "# TYPE mygramdb_cache_misses_total counter\n";
    oss << "mygramdb_cache_misses_total{reason=\"not_found\"} " << cache_stats.cache_misses_not_found << "\n";
    oss << "mygramdb_cache_misses_total{reason=\"ttl_expired\"} " << cache_stats.cache_misses_ttl_expired << "\n";
    oss << "mygramdb_cache_misses_total{reason=\"invalidated\"} " << cache_stats.cache_misses_invalidated << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_entries Current number of cache entries\n";
    oss << "# TYPE mygramdb_cache_entries gauge\n";
    oss << "mygramdb_cache_entries " << cache_stats.current_entries << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_memory_bytes Current cache memory usage in bytes\n";
    oss << "# TYPE mygramdb_cache_memory_bytes gauge\n";
    oss << "mygramdb_cache_memory_bytes{type=\"cache\"} " << cache_stats.current_memory_bytes << "\n";
    oss << "mygramdb_cache_memory_bytes{type=\"invalidation_index\"} " << cache_stats.invalidation_index_memory_bytes
        << "\n";
    oss << "mygramdb_cache_memory_bytes{type=\"invalidation_queue\"} " << cache_stats.invalidation_queue_memory_bytes
        << "\n";
    oss << "mygramdb_cache_memory_bytes{type=\"accounted_total\"} " << cache_stats.accounted_memory_bytes << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_evictions_total Total number of cache evictions\n";
    oss << "# TYPE mygramdb_cache_evictions_total counter\n";
    oss << "mygramdb_cache_evictions_total " << cache_stats.evictions << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_ttl_expirations_total Total TTL-expired entries removed\n";
    oss << "# TYPE mygramdb_cache_ttl_expirations_total counter\n";
    oss << "mygramdb_cache_ttl_expirations_total " << cache_stats.ttl_expirations << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_rejections_total Total inserts rejected by cost or concurrent invalidation\n";
    oss << "# TYPE mygramdb_cache_rejections_total counter\n";
    oss << "mygramdb_cache_rejections_total " << cache_stats.rejection_count << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_insert_rejections_total Cache inserts rejected by reason\n";
    oss << "# TYPE mygramdb_cache_insert_rejections_total counter\n";
    oss << "mygramdb_cache_insert_rejections_total{reason=\"oversize\"} " << cache_stats.rejection_oversize << "\n";
    oss << "mygramdb_cache_insert_rejections_total{reason=\"memory_budget\"} " << cache_stats.rejection_memory_budget
        << "\n";
    oss << "mygramdb_cache_insert_rejections_total{reason=\"duplicate\"} " << cache_stats.rejection_duplicate << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_stale_entry_removals_total Entries removed after stale-payload detection\n";
    oss << "# TYPE mygramdb_cache_stale_entry_removals_total counter\n";
    oss << "mygramdb_cache_stale_entry_removals_total " << cache_stats.stale_entry_removals << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_decompression_failures_total Cached payload decompression failures\n";
    oss << "# TYPE mygramdb_cache_decompression_failures_total counter\n";
    oss << "mygramdb_cache_decompression_failures_total " << cache_stats.decompression_failures << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_stale_lru_entries_total Defensive stale LRU entries detected\n";
    oss << "# TYPE mygramdb_cache_stale_lru_entries_total counter\n";
    oss << "mygramdb_cache_stale_lru_entries_total " << cache_stats.stale_lru_entries << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_forced_clears_total Total Clear()/ClearTable() invocations\n";
    oss << "# TYPE mygramdb_cache_forced_clears_total counter\n";
    oss << "mygramdb_cache_forced_clears_total " << cache_stats.forced_clears << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_max_memory_bytes Configured cache memory ceiling\n";
    oss << "# TYPE mygramdb_cache_max_memory_bytes gauge\n";
    oss << "mygramdb_cache_max_memory_bytes " << cache_stats.max_memory_bytes << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_min_query_cost_ms Cost threshold below which inserts are rejected\n";
    oss << "# TYPE mygramdb_cache_min_query_cost_ms gauge\n";
    oss << "mygramdb_cache_min_query_cost_ms " << std::fixed << std::setprecision(3) << cache_stats.min_query_cost_ms
        << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_ttl_seconds Configured TTL in seconds (0 = no expiration)\n";
    oss << "# TYPE mygramdb_cache_ttl_seconds gauge\n";
    oss << "mygramdb_cache_ttl_seconds " << cache_stats.ttl_seconds << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_compression_enabled Whether LZ4 compression is enabled (0/1)\n";
    oss << "# TYPE mygramdb_cache_compression_enabled gauge\n";
    oss << "mygramdb_cache_compression_enabled " << (cache_stats.compression_enabled ? 1 : 0) << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_invalidations_total Total number of cache invalidations\n";
    oss << "# TYPE mygramdb_cache_invalidations_total counter\n";
    oss << "mygramdb_cache_invalidations_total{phase=\"immediate\"} " << cache_stats.invalidations_immediate << "\n";
    oss << "mygramdb_cache_invalidations_total{phase=\"deferred\"} " << cache_stats.invalidations_deferred << "\n";
    oss << "mygramdb_cache_invalidations_total{phase=\"batch\"} " << cache_stats.invalidations_batches << "\n";
    oss << "\n";

    oss << "# HELP mygramdb_cache_hit_rate Cache hit rate ratio\n";
    oss << "# TYPE mygramdb_cache_hit_rate gauge\n";
    oss << "mygramdb_cache_hit_rate " << std::fixed << std::setprecision(4) << cache_stats.HitRate() << "\n";
    oss << "\n";
  }

  return oss.str();
}

}  // namespace mygramdb::server
