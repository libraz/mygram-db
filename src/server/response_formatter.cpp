/**
 * @file response_formatter.cpp
 * @brief Response formatting utilities for TCP server
 */

#include "server/response_formatter.h"

#include <cctype>
#include <iomanip>
#include <sstream>

#include "server/protocol_constants.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

#ifdef USE_MYSQL
#include "mysql/binlog_reader_interface.h"
#endif

namespace mygramdb::server {

namespace {
// Response buffer pre-allocation constants
// Base size: "OK RESULTS " (11) + max result count digits (10) + margin
constexpr size_t kResponseBaseBufferSize = 32;
// Average primary key size estimate (including space delimiter)
constexpr size_t kEstimatedPrimaryKeySize = 12;

bool NeedsGetValueQuoting(std::string_view value) {
  if (value.empty()) {
    return true;
  }
  for (size_t i = 0; i < value.size(); ++i) {
    const unsigned char ch = static_cast<unsigned char>(value[i]);
    if (std::isspace(ch) != 0 || ch == '"' || ch == '\\' || std::iscntrl(ch) != 0) {
      return true;
    }
    size_t whitespace_length = 0;
    if (mygram::utils::IsUnicodeWhitespace(value, i, whitespace_length)) {
      return true;
    }
  }
  return false;
}

void WriteEscapedGetStringValue(std::ostream& oss, std::string_view value) {
  if (!NeedsGetValueQuoting(value)) {
    oss << value;
    return;
  }

  oss << '"';
  for (unsigned char ch : value) {
    switch (ch) {
      case '\\':
        oss << "\\\\";
        break;
      case '"':
        oss << "\\\"";
        break;
      case '\r':
        oss << "\\r";
        break;
      case '\n':
        oss << "\\n";
        break;
      case '\t':
        oss << "\\t";
        break;
      default:
        if (std::iscntrl(ch) != 0) {
          oss << "\\x" << std::uppercase << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(ch)
              << std::nouppercase << std::dec << std::setfill(' ');
        } else {
          oss << static_cast<char>(ch);
        }
        break;
    }
  }
  oss << '"';
}

void AppendEscapedGetStringValue(std::string& output, std::string_view value) {
  if (!NeedsGetValueQuoting(value)) {
    output.append(value);
    return;
  }

  static constexpr std::string_view kHexDigits = "0123456789ABCDEF";
  output += '"';
  for (unsigned char ch : value) {
    switch (ch) {
      case '\\':
        output += "\\\\";
        break;
      case '"':
        output += "\\\"";
        break;
      case '\r':
        output += "\\r";
        break;
      case '\n':
        output += "\\n";
        break;
      case '\t':
        output += "\\t";
        break;
      default:
        if (std::iscntrl(ch) != 0) {
          output += "\\x";
          output += kHexDigits[ch >> 4U];
          output += kHexDigits[ch & 0x0FU];
        } else {
          output += static_cast<char>(ch);
        }
        break;
    }
  }
  output += '"';
}

std::string SanitizeDelimitedFieldForResponse(std::string_view value) {
  std::string sanitized;
  sanitized.reserve(value.size());
  for (unsigned char ch : value) {
    if (ch == '\r' || ch == '\n' || ch == '\t' || std::iscntrl(ch) != 0) {
      sanitized += ' ';
    } else {
      sanitized += static_cast<char>(ch);
    }
  }
  return sanitized;
}

/**
 * @brief Write the cache section of a debug block into `oss`.
 *
 * Centralises the cache:hit / cache:miss / cache:disabled lines plus the
 * accompanying age/saved/cost/key fields so SEARCH and COUNT cannot drift.
 *
 * Pre-unification, FormatSearchResponse used "cache: miss\r\ncache_reason:
 * not_found\r\ncache_cost_ms: ..." while FormatCountResponse used "cache:
 * miss (not found)\r\nquery_cost_ms: ..." for the same underlying state.
 * The unified format follows the SEARCH wording (`cache: miss\r\n
 * cache_reason: <reason>\r\n cache_cost_ms: ...`) because that variant
 * carries one fact per line, which is friendlier for log parsers and matches
 * the existing per-field debug protocol used elsewhere in the file.
 *
 * @param oss Stream to append to (caller owns surrounding "# DEBUG" framing).
 * @param info Cache debug section.
 * @param include_extended When true, emit the optional cache_age_ms /
 *                         cache_saved_ms / cache_reason / cache_cost_ms /
 *                         cache_key fields. When false, only the headline
 *                         "cache: <status>" line is emitted (matches the
 *                         abbreviated highlight-mode block).
 */
void WriteCacheDebugLines(std::ostream& oss, const query::CacheDebugInfo& info, bool include_extended) {
  switch (info.status) {
    case query::CacheDebugInfo::Status::HIT:
      oss << "cache: hit\r\n";
      if (include_extended) {
        oss << "cache_age_ms: " << std::fixed << std::setprecision(3) << info.cache_age_ms << "\r\n";
        oss << "cache_saved_ms: " << std::fixed << std::setprecision(3) << info.cache_saved_ms << "\r\n";
      }
      break;
    case query::CacheDebugInfo::Status::MISS_NOT_FOUND:
      oss << "cache: miss\r\n";
      if (include_extended) {
        oss << "cache_reason: not_found\r\n";
        oss << "cache_cost_ms: " << std::fixed << std::setprecision(3) << info.query_cost_ms << "\r\n";
      }
      break;
    case query::CacheDebugInfo::Status::MISS_INVALIDATED:
      oss << "cache: miss\r\n";
      if (include_extended) {
        oss << "cache_reason: invalidated\r\n";
        oss << "cache_cost_ms: " << std::fixed << std::setprecision(3) << info.query_cost_ms << "\r\n";
      }
      break;
    case query::CacheDebugInfo::Status::MISS_DISABLED:
      oss << "cache: disabled\r\n";
      break;
  }
  if (include_extended && !info.cache_key.empty()) {
    oss << "cache_key: " << info.cache_key << "\r\n";
  }
}

/**
 * @brief Append debug information block to a response string
 *
 * Shared logic for FormatSearchResponse and FormatSearchResponseWithHighlights.
 *
 * @param response Output string to append to
 * @param debug_info Debug information to format
 * @param include_detailed_counts If true, include candidates/after_intersection/after_not/after_filters
 *        and detailed cache info (age, saved, cost, reason, key). If false, include only simple cache status.
 */
void AppendDebugBlock(std::string& response, const query::DebugInfo& debug_info, bool include_detailed_counts) {
  std::ostringstream oss;
  oss << "\r\n\r\n# DEBUG\r\n";
  oss << "query_time: " << std::fixed << std::setprecision(3) << debug_info.query_time_ms << "ms\r\n";
  oss << "index_time: " << debug_info.index_time_ms << "ms\r\n";
  if (debug_info.filter_time_ms.has_value()) {
    oss << "filter_time: " << *debug_info.filter_time_ms << "ms\r\n";
  }
  oss << "terms: " << debug_info.search_terms.size() << "\r\n";
  oss << "ngrams: " << debug_info.ngrams_used.size() << "\r\n";

  if (include_detailed_counts && debug_info.pipeline_stage_counts_available) {
    oss << "candidates: " << debug_info.total_candidates << "\r\n";
    oss << "after_intersection: " << debug_info.after_intersection << "\r\n";
    oss << "after_not: " << debug_info.after_not << "\r\n";
    oss << "after_filters: " << debug_info.after_filters << "\r\n";
  }

  oss << "final: " << debug_info.final_results << "\r\n";
  if (!debug_info.optimization_used.empty()) {
    oss << "optimization: " << debug_info.optimization_used << "\r\n";
  }
  if (!debug_info.order_by_applied.empty()) {
    oss << "sort: " << debug_info.order_by_applied << "\r\n";
  }
  oss << "limit: " << debug_info.limit_applied;
  if (!debug_info.limit_explicit) {
    oss << " (default)";
  }
  oss << "\r\n";
  if (debug_info.offset_applied > 0) {
    oss << "offset: " << debug_info.offset_applied;
    if (!debug_info.offset_explicit) {
      oss << " (default)";
    }
    oss << "\r\n";
  }

  if (!include_detailed_counts) {
    oss << "highlight: on\r\n";
  }

  // Cache debug information shared between SEARCH (detailed) and SEARCH-WITH-
  // HIGHLIGHTS (abbreviated). COUNT shares the SAME formatting via
  // FormatCountResponse, ensuring SEARCH and COUNT now agree on every line of
  // the cache section.
  WriteCacheDebugLines(oss, debug_info.cache_info, /*include_extended=*/include_detailed_counts);

  response += oss.str();
}

}  // namespace

std::string ResponseFormatter::FormatSearchResponse(const std::vector<index::DocId>& results, size_t total_results,
                                                    storage::DocumentStore* doc_store,
                                                    const query::DebugInfo* debug_info) {
  // Optimized: Use batch API to retrieve all primary keys in single lock acquisition
  // This avoids N individual lock acquisitions for N results

  // Convert index::DocId to storage::DocId for batch lookup
  std::vector<storage::DocId> doc_ids;
  doc_ids.reserve(results.size());
  for (const auto& doc_id : results) {
    doc_ids.push_back(static_cast<storage::DocId>(doc_id));
  }

  // Single lock acquisition for all primary keys
  auto primary_keys = doc_store->GetPrimaryKeysBatch(doc_ids);

  // Pre-allocate response buffer for better performance
  std::string response;
  response.reserve(kResponseBaseBufferSize + results.size() * kEstimatedPrimaryKeySize);

  response.append(protocol::kOkResultsWithSpacePrefix);
  response += std::to_string(total_results);

  // Append primary keys (already in correct order)
  // Track missing doc_ids for debugging index/store inconsistencies
  size_t missing_count = 0;
  for (const auto& primary_key : primary_keys) {
    if (primary_key.has_value()) {
      response += ' ';
      AppendEscapedGetStringValue(response, *primary_key);
    } else {
      // Doc ID exists in index but not in document store - data inconsistency
      missing_count++;
    }
  }

  // Log warning if there's a mismatch between index and document store
  if (missing_count > 0) {
    mygram::utils::StructuredLog()
        .Event("response_formatter_warning")
        .Field("type", "missing_documents")
        .Field("missing_count", static_cast<uint64_t>(missing_count))
        .Field("total_requested", static_cast<uint64_t>(primary_keys.size()))
        .Warn();
  }

  // Add debug information if provided
  if (debug_info != nullptr) {
    AppendDebugBlock(response, *debug_info, /*include_detailed_counts=*/true);
  }

  return response;
}

std::string ResponseFormatter::FormatSearchResponseWithHighlights(const std::vector<index::DocId>& results,
                                                                  size_t total_results,
                                                                  storage::DocumentStore* doc_store,
                                                                  const std::vector<std::string>& snippets,
                                                                  const query::DebugInfo* debug_info) {
  // Batch lookup for primary keys
  std::vector<storage::DocId> doc_ids;
  doc_ids.reserve(results.size());
  for (const auto& doc_id : results) {
    doc_ids.push_back(static_cast<storage::DocId>(doc_id));
  }
  auto primary_keys = doc_store->GetPrimaryKeysBatch(doc_ids);

  // Pre-allocate response buffer
  // Estimate: base + per-result (pk + tab + snippet + newline)
  constexpr size_t kHighlightBaseBuffer = 32;
  constexpr size_t kEstimatedLineSize = 150;
  std::string response;
  response.reserve(kHighlightBaseBuffer + results.size() * kEstimatedLineSize);

  response.append(protocol::kOkResultsWithSpacePrefix);
  response += std::to_string(total_results);

  // Each result on its own line: pk\tsnippet
  for (size_t i = 0; i < primary_keys.size(); ++i) {
    if (!primary_keys[i].has_value()) {
      continue;  // Skip missing documents
    }
    response += "\r\n";
    AppendEscapedGetStringValue(response, *primary_keys[i]);
    response += '\t';
    if (i < snippets.size()) {
      response += SanitizeDelimitedFieldForResponse(snippets[i]);
    }
  }

  // Add debug information if provided
  if (debug_info != nullptr) {
    AppendDebugBlock(response, *debug_info, /*include_detailed_counts=*/false);
  }

  response += "\r\n";
  return response;
}

std::string ResponseFormatter::FormatCountResponse(uint64_t count, const query::DebugInfo* debug_info) {
  // Fast path for non-debug responses
  if (debug_info == nullptr) {
    std::string response;
    response.append(protocol::kOkCountWithSpacePrefix);
    response += std::to_string(count);
    return response;
  }

  // Debug path: use ostringstream for convenience. Cache section is
  // produced by the same WriteCacheDebugLines helper used by SEARCH so the
  // two response formats cannot drift.
  std::ostringstream oss;
  oss << protocol::kOkCountWithSpacePrefix << count;
  oss << "\r\n\r\n# DEBUG\r\n";
  oss << "query_time: " << std::fixed << std::setprecision(3) << debug_info->query_time_ms << "ms\r\n";
  oss << "index_time: " << debug_info->index_time_ms << "ms\r\n";
  oss << "terms: " << debug_info->search_terms.size() << "\r\n";
  oss << "ngrams: " << debug_info->ngrams_used.size() << "\r\n";

  // Emit the same extended cache section as the detailed SEARCH path so the
  // two protocols agree on field names and line counts.
  WriteCacheDebugLines(oss, debug_info->cache_info, /*include_extended=*/true);

  return oss.str();
}

std::string ResponseFormatter::FormatFacetResponse(const std::vector<std::pair<std::string, uint64_t>>& value_counts,
                                                   size_t total_values, const query::DebugInfo* debug_info) {
  std::string response;
  response.append(protocol::kOkFacetWithSpacePrefix);
  response += std::to_string(value_counts.size());
  response += ' ';
  response += std::to_string(total_values);
  response += "\r\n";

  for (const auto& [value, count] : value_counts) {
    response += SanitizeDelimitedFieldForResponse(value);
    response += '\t';
    response += std::to_string(count);
    response += "\r\n";
  }

  if (debug_info != nullptr) {
    response += "# query_time_ms: " + std::to_string(debug_info->query_time_ms) + "\r\n";
    response += "# matched_documents: " + std::to_string(debug_info->total_candidates) + "\r\n";
    response += "# distinct_values: " + std::to_string(debug_info->final_results) + "\r\n";
  }

  response += "\r\n";
  return response;
}

std::string ResponseFormatter::FormatGetResponse(const std::optional<storage::Document>& doc) {
  if (!doc) {
    return FormatError("Document not found", mygram::utils::ErrorCode::kIndexDocumentNotFound);
  }

  std::ostringstream oss;
  oss << protocol::kOkDocWithSpacePrefix;
  WriteEscapedGetStringValue(oss, doc->primary_key);

  // Add filters
  // Default precision for floating point values in response
  constexpr int kDefaultDoublePrecision = 6;

  for (const auto& [name, value] : doc->filters) {
    oss << " " << name << "=";
    std::visit(
        [&oss](auto&& filter_value) {
          using T = std::decay_t<decltype(filter_value)>;
          if constexpr (std::is_same_v<T, std::monostate>) {
            oss << "NULL";
          } else if constexpr (std::is_same_v<T, bool>) {
            oss << (filter_value ? "true" : "false");
          } else if constexpr (std::is_same_v<T, std::string>) {
            WriteEscapedGetStringValue(oss, filter_value);
          } else if constexpr (std::is_same_v<T, double>) {
            oss << std::fixed << std::setprecision(kDefaultDoublePrecision) << filter_value;
          } else if constexpr (std::is_same_v<T, storage::TimeValue>) {
            // TimeValue: output as seconds
            oss << filter_value.seconds;
          } else if constexpr (std::is_same_v<T, int8_t> || std::is_same_v<T, uint8_t>) {
            oss << static_cast<int>(filter_value);
          } else {
            oss << filter_value;
          }
        },
        value);
  }

  return oss.str();
}

std::string ResponseFormatter::FormatSaveResponse(const std::string& filepath) {
  std::string response;
  response.append(protocol::kOkSavedPrefix);
  response += SanitizeDelimitedField(filepath);
  return response;
}

std::string ResponseFormatter::FormatLoadResponse(const std::string& filepath) {
  std::string response;
  response.append(protocol::kOkLoadedPrefix);
  response += SanitizeDelimitedField(filepath);
  return response;
}

std::string ResponseFormatter::FormatReplicationStatusResponse(mysql::IBinlogReader* binlog_reader) {
#ifdef USE_MYSQL
  std::ostringstream oss;
  oss << protocol::kOkReplicationHeader;

  if (binlog_reader != nullptr) {
    oss << "status: " << mysql::ToString(binlog_reader->GetReplicationState()) << "\r\n";
    oss << "current_gtid: " << SanitizeDelimitedField(binlog_reader->GetCurrentGTID()) << "\r\n";
    oss << "processed_events: " << binlog_reader->GetProcessedEvents() << "\r\n";
    oss << "queue_size: " << binlog_reader->GetQueueSize() << "\r\n";
    oss << "crc_errors: " << binlog_reader->GetCRCErrors() << "\r\n";
    oss << "schema_incompatible: " << (binlog_reader->HasSchemaIncompatibleError() ? "true" : "false") << "\r\n";
    oss << "last_error_code: " << static_cast<uint16_t>(binlog_reader->GetLastErrorCode()) << "\r\n";
    oss << "last_error: " << SanitizeDelimitedField(binlog_reader->GetLastError()) << "\r\n";
    oss << "last_applied_unixtime: " << binlog_reader->GetLastAppliedUnixTime() << "\r\n";
    oss << "seconds_since_last_applied: " << binlog_reader->GetSecondsSinceLastApplied() << "\r\n";
  } else {
    oss << "status: not_configured\r\n";
  }

  oss << "END";
  return oss.str();
#else
  (void)binlog_reader;  // Suppress unused parameter warning
  return FormatError("MySQL support not compiled", mygram::utils::ErrorCode::kNotImplemented);
#endif
}

std::string ResponseFormatter::FormatReplicationStopResponse() {
  return std::string(protocol::kOkReplicationStopped);
}

std::string ResponseFormatter::FormatReplicationStartResponse() {
  return std::string(protocol::kOkReplicationStarted);
}

std::string ResponseFormatter::FormatError(std::string_view message, mygram::utils::ErrorCode code) {
  std::string result(protocol::kErrorPrefix);
  result += std::to_string(static_cast<std::uint16_t>(code));
  result += ' ';
  result.reserve(result.size() + message.size());
  for (unsigned char ch : message) {
    if (ch == '\r' || ch == '\n' || ch == '\t' || std::iscntrl(ch) != 0) {
      result += ' ';
    } else {
      result += static_cast<char>(ch);
    }
  }
  return result;
}

std::string ResponseFormatter::FormatErrorMessage(const mygram::utils::Error& error) {
  std::string message = error.message();
  if (!error.context().empty()) {
    message += " (context: ";
    message += error.context();
    message += ')';
  }
  return message;
}

std::string ResponseFormatter::FormatError(const mygram::utils::Error& error) {
  return FormatError(FormatErrorMessage(error), error.code());
}

std::string ResponseFormatter::FormatOk(std::string_view body) {
  if (body.empty()) {
    return std::string(protocol::kPlusOkPrefix);
  }
  std::string result;
  result.reserve(protocol::kPlusOkPrefixLen + 1 + body.size());
  result.append(protocol::kPlusOkPrefix);
  result += ' ';
  result += body;
  return result;
}

std::string ResponseFormatter::FormatStatus(std::string_view body) {
  std::string result;
  result.reserve(protocol::kOkPrefixLen + body.size());
  result.append(protocol::kOkPrefix);
  result += body;
  return result;
}

std::string ResponseFormatter::SanitizeDelimitedField(std::string_view value) {
  return SanitizeDelimitedFieldForResponse(value);
}

}  // namespace mygramdb::server
