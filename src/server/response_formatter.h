/**
 * @file response_formatter.h
 * @brief Response formatting utilities for TCP server
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "query/query_parser.h"
#include "server/readiness.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "storage/document_store.h"
#include "utils/error.h"

namespace mygramdb::mysql {
class IBinlogReader;
}  // namespace mygramdb::mysql

namespace mygramdb::cache {
class CacheManager;
}  // namespace mygramdb::cache

namespace mygramdb::server {

// Forward declaration
struct AggregatedMetrics;
class ThreadPool;

/**
 * @brief Utility class for formatting server responses
 *
 * All methods are static and stateless for easy testing and reuse.
 */
class ResponseFormatter {
 public:
  /**
   * @brief Format SEARCH response
   * @param results Search results (already sorted and paginated)
   * @param total_results Total number of results before pagination
   * @param doc_store Document store for retrieving primary keys
   * @param debug_info Optional debug information
   * @return Formatted response
   */
  static std::string FormatSearchResponse(const std::vector<index::DocId>& results, size_t total_results,
                                          storage::DocumentStore* doc_store,
                                          const query::DebugInfo* debug_info = nullptr);

  /**
   * @brief Format SEARCH response with highlighted snippets
   *
   * Format:
   *   OK RESULTS <total>\r\n<pk>\t<snippet>\r\n<pk>\t<snippet>\r\n...
   *
   * @param results Search results (already sorted and paginated)
   * @param total_results Total number of results before pagination
   * @param doc_store Document store for retrieving primary keys
   * @param snippets Parallel vector of highlight snippets (same order as results)
   * @param debug_info Optional debug information
   * @return Formatted response
   */
  static std::string FormatSearchResponseWithHighlights(const std::vector<index::DocId>& results, size_t total_results,
                                                        storage::DocumentStore* doc_store,
                                                        const std::vector<std::string>& snippets,
                                                        const query::DebugInfo* debug_info = nullptr);

  /**
   * @brief Format COUNT response
   * @param count Result count
   * @param debug_info Optional debug information
   * @return Formatted response
   */
  static std::string FormatCountResponse(uint64_t count, const query::DebugInfo* debug_info = nullptr);

  /**
   * @brief Format FACET response
   *
   * Format:
   *   OK FACET <num_values> <total_values>\r\n<value>\t<count>\r\n<value>\t<count>\r\n...
   *
   * @param value_counts Vector of (display_value, count) pairs (already sorted)
   * @param total_values Total distinct values before OFFSET/LIMIT
   * @param debug_info Optional debug information
   * @return Formatted response
   */
  static std::string FormatFacetResponse(const std::vector<std::pair<std::string, uint64_t>>& value_counts,
                                         size_t total_values, const query::DebugInfo* debug_info = nullptr);

  /**
   * @brief Format GET response
   * @param doc Document to format
   * @return Formatted response
   */
  static std::string FormatGetResponse(const std::optional<storage::Document>& doc);

  /**
   * @brief Format INFO response
   * @param metrics Pre-computed aggregated metrics
   * @param stats Server statistics (const reference, no mutation)
   * @param table_contexts Map of table contexts (for table names only)
   * @param binlog_reader Optional binlog reader for replication info
   * @param cache_manager Optional cache manager for cache statistics
   * @param readiness Verdict rendered as data_initialized, readiness and, when not ready, readiness_reason
   * @param include_replication Whether the replication section is shown
   * @return Formatted response
   */
  static std::string FormatInfoResponse(const AggregatedMetrics& metrics, const ServerStats& stats,
                                        const std::unordered_map<std::string, TableContext*>& table_contexts,
                                        mysql::IBinlogReader* binlog_reader = nullptr,
                                        cache::CacheManager* cache_manager = nullptr,
                                        const ReadinessVerdict& readiness = ReadinessVerdict{},
                                        bool include_replication = true);

  /**
   * @brief Format SAVE response
   * @param filepath Path to saved snapshot
   * @return Formatted response
   */
  static std::string FormatSaveResponse(const std::string& filepath);

  /**
   * @brief Format LOAD response
   * @param filepath Path to loaded snapshot
   * @return Formatted response
   */
  static std::string FormatLoadResponse(const std::string& filepath);

  /**
   * @brief Format REPLICATION STATUS response
   * @param binlog_reader Binlog reader for status information
   * @return Formatted response
   */
  static std::string FormatReplicationStatusResponse(mysql::IBinlogReader* binlog_reader);

  /**
   * @brief Format REPLICATION STOP response
   * @return Formatted response
   */
  static std::string FormatReplicationStopResponse();

  /**
   * @brief Format REPLICATION START response
   * @return Formatted response
   */
  static std::string FormatReplicationStartResponse();

  /**
   * @brief Format Prometheus metrics response
   * @param metrics Pre-computed aggregated metrics
   * @param stats Server statistics (const reference, no mutation)
   * @param table_contexts Map of table contexts (for per-table metrics)
   * @param binlog_reader Optional binlog reader for replication info
   * @param thread_pool Optional request-execution pool for saturation gauges
   * @return Prometheus exposition format response
   */
  static std::string FormatPrometheusMetrics(const AggregatedMetrics& metrics, const ServerStats& stats,
                                             const std::unordered_map<std::string, TableContext*>& table_contexts,
                                             mysql::IBinlogReader* binlog_reader = nullptr,
                                             cache::CacheManager* cache_manager = nullptr,
                                             const ThreadPool* thread_pool = nullptr, bool include_replication = true);

  /**
   * @brief Format error response
   *
   * The code is mandatory. It used to default to `kUnknown`, which every call
   * site that did not think about classification silently inherited, so most
   * frames named no cause at all.
   *
   * @param message Error message
   * @param code Machine-readable cause carried in the frame
   * @return Formatted response
   */
  static std::string FormatError(std::string_view message, mygram::utils::ErrorCode code);
  static std::string FormatError(const mygram::utils::Error& error);

  /**
   * @brief Render the human-readable half of an `Error` for either surface.
   *
   * Returns the message with the context appended when one is set. TCP frames
   * and HTTP error bodies both go through this, so the same `Error` names the
   * same cause on both; the numeric code is carried separately by each
   * surface's own envelope.
   *
   * @param error Error to render
   * @return Message text, with " (context: ...)" appended when non-empty
   */
  static std::string FormatErrorMessage(const mygram::utils::Error& error);

  /**
   * @brief Format a simple "+OK" status reply (Redis-style).
   *
   * Produces `"+OK"` when @p body is empty, or `"+OK <body>"` otherwise.
   * Used for status-only acknowledgements where the caller subsequently appends
   * payload separated by `"\r\n"` (e.g., CONFIG SHOW / CONFIG VERIFY).
   *
   * Note: This helper does NOT append a trailing `"\r\n"` — callers control framing.
   *
   * @param body Optional inline status body (single line, no CRLF)
   * @return `"+OK"` or `"+OK <body>"`
   */
  static std::string FormatOk(std::string_view body = {});

  /**
   * @brief Format a result-style "OK <body>" reply (no leading `+`).
   *
   * Produces `"OK <body>"`. Used for command results that carry a single-line
   * payload such as `OK SAVED <path>`, `OK CACHE_CLEARED`, `OK DEBUG_ON`.
   *
   * Note: This helper does NOT append a trailing `"\r\n"` — callers control framing.
   *
   * @param body Result body (must be non-empty for callers; required for protocol parsers)
   * @return `"OK <body>"`
   */
  static std::string FormatStatus(std::string_view body);

  /**
   * @brief Sanitize a value embedded in tab/line-delimited TCP response bodies.
   */
  static std::string SanitizeDelimitedField(std::string_view value);
};

}  // namespace mygramdb::server
