/**
 * @file info_formatter.cpp
 * @brief Reply of the INFO command
 */

#include <iomanip>
#include <sstream>

#include "cache/cache_manager.h"
#include "server/protocol_constants.h"
#include "server/response_formatter.h"
#include "server/statistics_service.h"
#include "server/tcp_server.h"
#include "utils/memory_utils.h"
#include "utils/string_utils.h"
#include "version.h"

#ifdef USE_MYSQL
#include "mysql/binlog_reader_interface.h"
#endif

namespace mygramdb::server {

std::string ResponseFormatter::FormatInfoResponse(const AggregatedMetrics& metrics, const ServerStats& stats,
                                                  const std::unordered_map<std::string, TableContext*>& table_contexts,
                                                  mysql::IBinlogReader* binlog_reader,
                                                  cache::CacheManager* cache_manager, const ReadinessVerdict& readiness,
                                                  bool include_replication) {
#ifndef USE_MYSQL
  (void)include_replication;
#endif
  std::ostringstream oss;
  oss << protocol::kOkInfoPrefix << "\r\n\r\n";

  // Server information
  oss << "# Server\r\n";
  oss << "version: " << ::mygramdb::Version::FullString() << "\r\n";
  oss << "uptime_seconds: " << stats.GetUptimeSeconds() << "\r\n";
  oss << "data_initialized: " << (readiness.data_initialized ? "true" : "false") << "\r\n";
  oss << protocol::kInfoReadinessKey << ": "
      << (readiness.ready ? std::string_view("ready") : protocol::kInfoReadinessNotReady) << "\r\n";
  if (!readiness.ready) {
    oss << protocol::kInfoReadinessReasonKey << ": " << readiness.reason << "\r\n";
  }
  oss << "\r\n";

  // Stats - Command counters. One snapshot feeds both the totals here and the
  // per-command breakdown below; reading the counters twice lets the total
  // exceed the sum of its parts within a single INFO response.
  auto cmd_stats = stats.GetStatistics();
  oss << "# Stats\r\n";
  oss << "total_commands_processed: " << cmd_stats.total_commands_processed << "\r\n";
  oss << "total_connections_received: " << cmd_stats.total_connections_received << "\r\n";
  oss << "total_requests: " << cmd_stats.total_requests << "\r\n";
  oss << "text_normalization_failures: " << mygram::utils::GetTextNormalizationFailureCount() << "\r\n";
  oss << "\r\n";

  // Command counters
  oss << "# Commandstats\r\n";
  for (const auto& field : kCommandCounterFields) {
    if (const uint64_t count = cmd_stats.*field.value; count > 0) {
      oss << field.name << ": " << count << "\r\n";
    }
  }
  oss << "\r\n";

  // Memory statistics (using pre-computed metrics)
  oss << "# Memory\r\n";
  oss << "used_memory_bytes: " << metrics.total_memory << "\r\n";
  oss << "used_memory_human: " << mygram::utils::FormatBytes(metrics.total_memory) << "\r\n";
  oss << "used_memory_peak_bytes: " << stats.GetPeakMemoryUsage() << "\r\n";
  oss << "used_memory_peak_human: " << mygram::utils::FormatBytes(stats.GetPeakMemoryUsage()) << "\r\n";
  oss << "used_memory_index: " << mygram::utils::FormatBytes(metrics.total_index_memory) << "\r\n";
  oss << "used_memory_documents: " << mygram::utils::FormatBytes(metrics.total_doc_memory) << "\r\n";

  // Memory fragmentation estimate
  if (const auto ratio = StatisticsService::MemoryFragmentationRatio(metrics, stats.GetPeakMemoryUsage())) {
    oss << "memory_fragmentation_ratio: " << std::fixed << std::setprecision(2) << *ratio << "\r\n";
  }

  // System memory information
  auto sys_info = mygram::utils::GetSystemMemoryInfo();
  if (sys_info) {
    oss << "total_system_memory: " << mygram::utils::FormatBytes(sys_info->total_physical_bytes) << "\r\n";
    oss << "available_system_memory: " << mygram::utils::FormatBytes(sys_info->available_physical_bytes) << "\r\n";
    if (sys_info->total_physical_bytes > 0) {
      double usage_ratio = 1.0 - static_cast<double>(sys_info->available_physical_bytes) /
                                     static_cast<double>(sys_info->total_physical_bytes);
      oss << "system_memory_usage_ratio: " << std::fixed << std::setprecision(2) << usage_ratio << "\r\n";
    }
  }

  // Process memory information
  auto proc_info = mygram::utils::GetProcessMemoryInfo();
  if (proc_info) {
    oss << "process_rss: " << mygram::utils::FormatBytes(proc_info->rss_bytes) << "\r\n";
    oss << "process_rss_peak: " << mygram::utils::FormatBytes(proc_info->peak_rss_bytes) << "\r\n";
  }

  // Memory health status
  auto health = mygram::utils::GetMemoryHealthStatus();
  oss << "memory_health: " << mygram::utils::MemoryHealthStatusToString(health) << "\r\n";

  oss << "\r\n";

  // Index statistics (using pre-computed metrics)
  oss << "# Index\r\n";
  oss << "total_documents: " << metrics.total_documents << "\r\n";
  oss << "total_terms: " << metrics.total_terms << "\r\n";
  oss << "total_postings: " << metrics.total_postings << "\r\n";
  if (metrics.total_terms > 0) {
    double avg_postings = static_cast<double>(metrics.total_postings) / static_cast<double>(metrics.total_terms);
    oss << "avg_postings_per_term: " << std::fixed << std::setprecision(2) << avg_postings << "\r\n";
  }
  oss << "delta_encoded_lists: " << metrics.total_delta_encoded << "\r\n";
  oss << "roaring_bitmap_lists: " << metrics.total_roaring_bitmap << "\r\n";

  // Optimization status
  oss << "optimization_status: " << StatisticsService::OptimizationStatus(metrics) << "\r\n";
  oss << "\r\n";

  // Tables
  oss << "# Tables\r\n";
  oss << "tables: ";
  size_t idx = 0;
  for (const auto& [name, unused_context] : table_contexts) {
    (void)unused_context;  // Mark as intentionally unused
    if (idx++ > 0) {
      oss << ",";
    }
    oss << name;
  }
  oss << "\r\n\r\n";

  // Clients
  oss << "# Clients\r\n";
  oss << "connected_clients: " << stats.GetActiveConnections() << "\r\n";
  oss << "\r\n";

  // Replication information
#ifdef USE_MYSQL
  if (include_replication) {
    oss << "# Replication\r\n";
    if (binlog_reader != nullptr) {
      oss << "replication_status: " << (binlog_reader->IsRunning() ? "running" : "stopped") << "\r\n";
      oss << "replication_gtid: " << SanitizeDelimitedField(binlog_reader->GetCurrentGTID()) << "\r\n";
      oss << "replication_events: " << binlog_reader->GetProcessedEvents() << "\r\n";
    } else {
      oss << "replication_status: disabled\r\n";
    }

    // Event statistics
    oss << "replication_inserts_applied: " << stats.GetReplInsertsApplied() << "\r\n";
    oss << "replication_inserts_skipped: " << stats.GetReplInsertsSkipped() << "\r\n";
    oss << "replication_updates_applied: " << stats.GetReplUpdatesApplied() << "\r\n";
    oss << "replication_updates_added: " << stats.GetReplUpdatesAdded() << "\r\n";
    oss << "replication_updates_removed: " << stats.GetReplUpdatesRemoved() << "\r\n";
    oss << "replication_updates_modified: " << stats.GetReplUpdatesModified() << "\r\n";
    oss << "replication_updates_skipped: " << stats.GetReplUpdatesSkipped() << "\r\n";
    oss << "replication_deletes_applied: " << stats.GetReplDeletesApplied() << "\r\n";
    oss << "replication_deletes_skipped: " << stats.GetReplDeletesSkipped() << "\r\n";
    oss << "replication_ddl_executed: " << stats.GetReplDdlExecuted() << "\r\n";
    oss << "replication_events_skipped_other_tables: " << stats.GetReplEventsSkippedOtherTables() << "\r\n";
    oss << "\r\n";
  }
#endif

  // Cache statistics
  oss << "# Cache\r\n";
  if (cache_manager != nullptr && cache_manager->IsEnabled()) {
    auto cache_stats = cache_manager->GetStatistics();
    oss << "cache_enabled: 1\r\n";
    oss << "cache_hits: " << cache_stats.cache_hits << "\r\n";
    oss << "cache_misses: " << cache_stats.cache_misses << "\r\n";
    oss << "cache_misses_not_found: " << cache_stats.cache_misses_not_found << "\r\n";
    oss << "cache_misses_ttl_expired: " << cache_stats.cache_misses_ttl_expired << "\r\n";
    oss << "cache_misses_invalidated: " << cache_stats.cache_misses_invalidated << "\r\n";
    oss << "cache_total_queries: " << cache_stats.total_queries << "\r\n";
    oss << "cache_hit_rate: " << std::fixed << std::setprecision(4) << cache_stats.HitRate() << "\r\n";
    oss << "cache_current_entries: " << cache_stats.current_entries << "\r\n";
    oss << "cache_memory_bytes: " << cache_stats.current_memory_bytes << "\r\n";
    oss << "cache_memory_human: " << mygram::utils::FormatBytes(cache_stats.current_memory_bytes) << "\r\n";
    oss << "cache_invalidation_index_memory_bytes: " << cache_stats.invalidation_index_memory_bytes << "\r\n";
    oss << "cache_invalidation_queue_memory_bytes: " << cache_stats.invalidation_queue_memory_bytes << "\r\n";
    oss << "cache_accounted_memory_bytes: " << cache_stats.accounted_memory_bytes << "\r\n";
    oss << "cache_accounted_memory_human: " << mygram::utils::FormatBytes(cache_stats.accounted_memory_bytes) << "\r\n";
    oss << "cache_evictions: " << cache_stats.evictions << "\r\n";
    oss << "cache_ttl_expirations: " << cache_stats.ttl_expirations << "\r\n";
    oss << "cache_rejections: " << cache_stats.rejection_count << "\r\n";
    oss << "cache_rejection_oversize: " << cache_stats.rejection_oversize << "\r\n";
    oss << "cache_rejection_memory_budget: " << cache_stats.rejection_memory_budget << "\r\n";
    oss << "cache_rejection_duplicate: " << cache_stats.rejection_duplicate << "\r\n";
    oss << "cache_stale_entry_removals: " << cache_stats.stale_entry_removals << "\r\n";
    oss << "cache_decompression_failures: " << cache_stats.decompression_failures << "\r\n";
    oss << "cache_stale_lru_entries: " << cache_stats.stale_lru_entries << "\r\n";
    oss << "cache_forced_clears: " << cache_stats.forced_clears << "\r\n";
    oss << "cache_invalidations_immediate: " << cache_stats.invalidations_immediate << "\r\n";
    oss << "cache_invalidations_deferred: " << cache_stats.invalidations_deferred << "\r\n";
    oss << "cache_invalidations_batches: " << cache_stats.invalidations_batches << "\r\n";
    oss << "cache_avg_hit_latency_ms: " << std::fixed << std::setprecision(3) << cache_stats.AverageCacheHitLatency()
        << "\r\n";
    oss << "cache_avg_miss_latency_ms: " << std::fixed << std::setprecision(3) << cache_stats.AverageCacheMissLatency()
        << "\r\n";
    oss << "cache_total_time_saved_ms: " << std::fixed << std::setprecision(2) << cache_stats.TotalTimeSaved()
        << "\r\n";
    // Configuration snapshot — these reflect the cache's runtime configuration
    // so operators can correlate observed counters with the limits in force.
    oss << "cache_max_memory_bytes: " << cache_stats.max_memory_bytes << "\r\n";
    oss << "cache_max_memory_human: " << mygram::utils::FormatBytes(cache_stats.max_memory_bytes) << "\r\n";
    oss << "cache_min_query_cost_ms: " << std::fixed << std::setprecision(3) << cache_stats.min_query_cost_ms << "\r\n";
    oss << "cache_ttl_seconds: " << cache_stats.ttl_seconds << "\r\n";
    oss << "cache_compression_enabled: " << (cache_stats.compression_enabled ? "1" : "0") << "\r\n";
  } else {
    oss << "cache_enabled: 0\r\n";
  }
  oss << "\r\n";

  oss << "END";
  return oss.str();
}

}  // namespace mygramdb::server
