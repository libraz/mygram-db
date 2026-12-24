/**
 * @file server_stats.h
 * @brief Server statistics tracking (Redis-style)
 */

#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <memory>
#include <string_view>

#include "query/query_parser.h"

namespace mygramdb::server {

class StatisticsSnapshotCache;

/**
 * @brief Server statistics snapshot
 *
 * Contains all statistics at a point in time (for INFO command)
 */
struct Statistics {
  // Command statistics
  uint64_t total_commands_processed = 0;
  uint64_t cmd_search = 0;
  uint64_t cmd_count = 0;
  uint64_t cmd_get = 0;
  uint64_t cmd_info = 0;
  uint64_t cmd_save = 0;
  uint64_t cmd_load = 0;
  uint64_t cmd_replication_status = 0;
  uint64_t cmd_replication_stop = 0;
  uint64_t cmd_replication_start = 0;
  uint64_t cmd_config = 0;
  uint64_t cmd_other = 0;  ///< Aggregate of less-common commands (DUMP_*, SYNC*, CACHE_*, FACET, SET, etc.)
  uint64_t cmd_unknown = 0;

  // Memory statistics (bytes)
  size_t used_memory_bytes = 0;
  size_t peak_memory_bytes = 0;
  size_t used_memory_index = 0;
  size_t used_memory_documents = 0;

  // Connection statistics
  size_t active_connections = 0;
  uint64_t total_connections_received = 0;
  uint64_t total_requests = 0;

  // Uptime
  uint64_t uptime_seconds = 0;

  // Index statistics
  size_t total_documents = 0;
  size_t total_terms = 0;
  size_t total_postings = 0;
  size_t delta_encoded_lists = 0;
  size_t roaring_bitmap_lists = 0;

  // Replication event statistics
  uint64_t repl_inserts_applied = 0;
  uint64_t repl_inserts_skipped = 0;
  uint64_t repl_updates_applied = 0;
  uint64_t repl_updates_added = 0;
  uint64_t repl_updates_removed = 0;
  uint64_t repl_updates_modified = 0;
  uint64_t repl_updates_skipped = 0;
  uint64_t repl_deletes_applied = 0;
  uint64_t repl_deletes_skipped = 0;
  uint64_t repl_ddl_executed = 0;
  uint64_t repl_events_skipped_other_tables = 0;

  // Dump/snapshot statistics
  uint64_t dump_last_success_timestamp_seconds = 0;
  uint64_t dump_failures_manual = 0;
  uint64_t dump_failures_auto = 0;

  // Rejected request counters, split by the enforcement surface.
  uint64_t requests_denied_rate_limit_tcp = 0;
  uint64_t requests_denied_rate_limit_http = 0;
  uint64_t requests_denied_acl_tcp = 0;
  uint64_t requests_denied_acl_http = 0;
  uint64_t requests_denied_connection_limit_tcp = 0;
  uint64_t requests_denied_connection_limit_http = 0;
  uint64_t requests_denied_pool_full_tcp = 0;
};

/// A per-command counter and the name every surface reports it under.
struct CommandCounterField {
  std::string_view name;
  uint64_t Statistics::*value;
};

/// The per-command counters, in the order INFO prints them.
inline constexpr std::array<CommandCounterField, 12> kCommandCounterFields = {{
    {"cmd_search", &Statistics::cmd_search},
    {"cmd_count", &Statistics::cmd_count},
    {"cmd_get", &Statistics::cmd_get},
    {"cmd_info", &Statistics::cmd_info},
    {"cmd_save", &Statistics::cmd_save},
    {"cmd_load", &Statistics::cmd_load},
    {"cmd_replication_status", &Statistics::cmd_replication_status},
    {"cmd_replication_stop", &Statistics::cmd_replication_stop},
    {"cmd_replication_start", &Statistics::cmd_replication_start},
    {"cmd_config", &Statistics::cmd_config},
    {"cmd_other", &Statistics::cmd_other},
    {"cmd_unknown", &Statistics::cmd_unknown},
}};

/**
 * @brief Thread-safe server statistics tracker
 *
 * Tracks Redis-style statistics including:
 * - Command counters (per command type)
 * - Memory usage (current and peak)
 * - Connection statistics
 * - Request statistics
 * - Uptime
 */
class ServerStats {
 public:
  ServerStats();
  /// Construct with an explicit monotonic start point (primarily useful for tests).
  explicit ServerStats(std::chrono::steady_clock::time_point steady_start_time);
  ~ServerStats();

  // Disable copy and move
  ServerStats(const ServerStats&) = delete;
  ServerStats& operator=(const ServerStats&) = delete;
  ServerStats(ServerStats&&) = delete;
  ServerStats& operator=(ServerStats&&) = delete;

  /**
   * @brief Memory and index snapshot shared by every surface reporting from this instance
   *
   * TCP INFO, HTTP /info and HTTP /metrics read through one cache, so within
   * its interval they report identical figures and the combined corpus walk
   * rate stays at one per interval.
   */
  StatisticsSnapshotCache& SnapshotCache() { return *snapshot_cache_; }

  /**
   * @brief Increment command counter
   * @param type Command type
   */
  void IncrementCommand(query::QueryType type);

  /**
   * @brief Update memory usage and track peak
   * @param current_bytes Current memory usage in bytes
   */
  void UpdateMemoryUsage(size_t current_bytes);

  /**
   * @brief Increment active connection count
   */
  void IncrementConnections();

  /**
   * @brief Decrement active connection count
   */
  void DecrementConnections();

  /**
   * @brief Increment total connection counter
   */
  void IncrementTotalConnections();

  /**
   * @brief Increment total request counter
   */
  void IncrementRequests();

  /**
   * @brief Get current statistics snapshot
   * @return Statistics structure with current values
   */
  Statistics GetStatistics() const;

  /**
   * @brief Get server start time (Unix timestamp)
   */
  uint64_t GetStartTime() const { return start_time_; }

  /**
   * @brief Get uptime in seconds
   */
  uint64_t GetUptimeSeconds() const;

  /**
   * @brief Get command count for specific type
   * @param type Command type
   */
  uint64_t GetCommandCount(query::QueryType type) const;

  /**
   * @brief Get peak memory usage
   */
  size_t GetPeakMemoryUsage() const { return peak_memory_.load(); }

  /**
   * @brief Get active connection count
   */
  size_t GetActiveConnections() const { return active_connections_.load(); }

  /**
   * @brief Get total requests processed
   */
  uint64_t GetTotalRequests() const { return total_requests_.load(); }

  /**
   * @brief Increment replication event counters
   */
  void IncrementReplInsertApplied() { repl_inserts_applied_++; }
  void IncrementReplInsertSkipped() { repl_inserts_skipped_++; }
  void IncrementReplUpdateAdded() {
    repl_updates_applied_++;
    repl_updates_added_++;
  }
  void IncrementReplUpdateRemoved() {
    repl_updates_applied_++;
    repl_updates_removed_++;
  }
  void IncrementReplUpdateModified() {
    repl_updates_applied_++;
    repl_updates_modified_++;
  }
  void IncrementReplUpdateSkipped() { repl_updates_skipped_++; }
  void IncrementReplDeleteApplied() { repl_deletes_applied_++; }
  void IncrementReplDeleteSkipped() { repl_deletes_skipped_++; }
  void IncrementReplDdlExecuted() { repl_ddl_executed_++; }
  void IncrementReplEventsSkippedOtherTables() { repl_events_skipped_other_tables_++; }

  /**
   * @brief Get replication event counters
   */
  uint64_t GetReplInsertsApplied() const { return repl_inserts_applied_.load(); }
  uint64_t GetReplInsertsSkipped() const { return repl_inserts_skipped_.load(); }
  uint64_t GetReplUpdatesApplied() const { return repl_updates_applied_.load(); }
  uint64_t GetReplUpdatesAdded() const { return repl_updates_added_.load(); }
  uint64_t GetReplUpdatesRemoved() const { return repl_updates_removed_.load(); }
  uint64_t GetReplUpdatesModified() const { return repl_updates_modified_.load(); }
  uint64_t GetReplUpdatesSkipped() const { return repl_updates_skipped_.load(); }
  uint64_t GetReplDeletesApplied() const { return repl_deletes_applied_.load(); }
  uint64_t GetReplDeletesSkipped() const { return repl_deletes_skipped_.load(); }
  uint64_t GetReplDdlExecuted() const { return repl_ddl_executed_.load(); }
  uint64_t GetReplEventsSkippedOtherTables() const { return repl_events_skipped_other_tables_.load(); }

  /** Record a successful manual or scheduled dump using the current wall-clock timestamp. */
  void RecordDumpSuccess();
  void IncrementDumpFailureManual() { dump_failures_manual_.fetch_add(1, std::memory_order_relaxed); }
  void IncrementDumpFailureAuto() { dump_failures_auto_.fetch_add(1, std::memory_order_relaxed); }
  uint64_t GetDumpLastSuccessTimestampSeconds() const {
    return dump_last_success_timestamp_seconds_.load(std::memory_order_relaxed);
  }
  uint64_t GetDumpFailuresManual() const { return dump_failures_manual_.load(std::memory_order_relaxed); }
  uint64_t GetDumpFailuresAuto() const { return dump_failures_auto_.load(std::memory_order_relaxed); }

  void IncrementRequestsDeniedRateLimitTcp() {
    requests_denied_rate_limit_tcp_.fetch_add(1, std::memory_order_relaxed);
  }
  void IncrementRequestsDeniedRateLimitHttp() {
    requests_denied_rate_limit_http_.fetch_add(1, std::memory_order_relaxed);
  }
  void IncrementRequestsDeniedAclTcp() { requests_denied_acl_tcp_.fetch_add(1, std::memory_order_relaxed); }
  void IncrementRequestsDeniedAclHttp() { requests_denied_acl_http_.fetch_add(1, std::memory_order_relaxed); }
  void IncrementRequestsDeniedConnectionLimitTcp() {
    requests_denied_connection_limit_tcp_.fetch_add(1, std::memory_order_relaxed);
  }
  void IncrementRequestsDeniedConnectionLimitHttp() {
    requests_denied_connection_limit_http_.fetch_add(1, std::memory_order_relaxed);
  }
  void IncrementRequestsDeniedPoolFullTcp() { requests_denied_pool_full_tcp_.fetch_add(1, std::memory_order_relaxed); }
  uint64_t GetRequestsDeniedRateLimitTcp() const {
    return requests_denied_rate_limit_tcp_.load(std::memory_order_relaxed);
  }
  uint64_t GetRequestsDeniedRateLimitHttp() const {
    return requests_denied_rate_limit_http_.load(std::memory_order_relaxed);
  }
  uint64_t GetRequestsDeniedAclTcp() const { return requests_denied_acl_tcp_.load(std::memory_order_relaxed); }
  uint64_t GetRequestsDeniedAclHttp() const { return requests_denied_acl_http_.load(std::memory_order_relaxed); }
  uint64_t GetRequestsDeniedConnectionLimitTcp() const {
    return requests_denied_connection_limit_tcp_.load(std::memory_order_relaxed);
  }
  uint64_t GetRequestsDeniedConnectionLimitHttp() const {
    return requests_denied_connection_limit_http_.load(std::memory_order_relaxed);
  }
  uint64_t GetRequestsDeniedPoolFullTcp() const {
    return requests_denied_pool_full_tcp_.load(std::memory_order_relaxed);
  }

  /**
   * @brief Reset all statistics (except start_time)
   */
  void Reset();

 private:
  // Memory and index snapshot shared by TCP INFO, HTTP /info and HTTP /metrics
  std::unique_ptr<StatisticsSnapshotCache> snapshot_cache_;

  // Server start time (Unix timestamp)
  const uint64_t start_time_;
  // Monotonic start point used for uptime calculations. Unlike wall-clock
  // time, this does not move backwards when NTP corrects the system clock.
  const std::chrono::steady_clock::time_point steady_start_time_;

  // Command counters
  std::atomic<uint64_t> cmd_search_{0};
  std::atomic<uint64_t> cmd_count_{0};
  std::atomic<uint64_t> cmd_get_{0};
  std::atomic<uint64_t> cmd_info_{0};
  std::atomic<uint64_t> cmd_save_{0};
  std::atomic<uint64_t> cmd_load_{0};
  std::atomic<uint64_t> cmd_replication_status_{0};
  std::atomic<uint64_t> cmd_replication_stop_{0};
  std::atomic<uint64_t> cmd_replication_start_{0};
  std::atomic<uint64_t> cmd_config_{0};
  std::atomic<uint64_t> cmd_other_{0};
  std::atomic<uint64_t> cmd_unknown_{0};

  // Memory statistics
  std::atomic<size_t> current_memory_{0};
  std::atomic<size_t> peak_memory_{0};

  // Connection statistics
  std::atomic<size_t> active_connections_{0};
  std::atomic<uint64_t> total_connections_{0};
  std::atomic<uint64_t> total_requests_{0};

  // Replication event counters
  std::atomic<uint64_t> repl_inserts_applied_{0};
  std::atomic<uint64_t> repl_inserts_skipped_{0};
  std::atomic<uint64_t> repl_updates_applied_{0};
  std::atomic<uint64_t> repl_updates_added_{0};
  std::atomic<uint64_t> repl_updates_removed_{0};
  std::atomic<uint64_t> repl_updates_modified_{0};
  std::atomic<uint64_t> repl_updates_skipped_{0};
  std::atomic<uint64_t> repl_deletes_applied_{0};
  std::atomic<uint64_t> repl_deletes_skipped_{0};
  std::atomic<uint64_t> repl_ddl_executed_{0};
  std::atomic<uint64_t> repl_events_skipped_other_tables_{0};

  // Dump/snapshot statistics
  std::atomic<uint64_t> dump_last_success_timestamp_seconds_{0};
  std::atomic<uint64_t> dump_failures_manual_{0};
  std::atomic<uint64_t> dump_failures_auto_{0};

  // Rejected request counters. These deliberately do not share the
  // rate-limited logging counters: every denial is observable.
  std::atomic<uint64_t> requests_denied_rate_limit_tcp_{0};
  std::atomic<uint64_t> requests_denied_rate_limit_http_{0};
  std::atomic<uint64_t> requests_denied_acl_tcp_{0};
  std::atomic<uint64_t> requests_denied_acl_http_{0};
  std::atomic<uint64_t> requests_denied_connection_limit_tcp_{0};
  std::atomic<uint64_t> requests_denied_connection_limit_http_{0};
  std::atomic<uint64_t> requests_denied_pool_full_tcp_{0};
};

}  // namespace mygramdb::server
