/**
 * @file query_parser.h
 * @brief Query parser for text protocol commands
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::query {

namespace detail {

/// Counts unquoted parentheses in a token string.
/// Parentheses inside single- or double-quoted regions are ignored.
/// Backslash-escaped quotes do not toggle the quote state.
/// @param token The token string to scan.
/// @return A pair {open_count, close_count}.
std::pair<int, int> CountParensInToken(const std::string& token);

}  // namespace detail

/**
 * @brief Query command type
 */
enum class QueryType : uint8_t {
  AUTH,    // AUTH <shared-secret>
  SEARCH,  // Search with limit/offset
  COUNT,   // Get total count
  GET,     // Get document by primary key
  INFO,    // Get server info (memcached-style)

  // Dump commands (hierarchical)
  DUMP_SAVE,    // DUMP SAVE [filepath]
  DUMP_LOAD,    // DUMP LOAD filepath
  DUMP_VERIFY,  // DUMP VERIFY filepath
  DUMP_INFO,    // DUMP INFO filepath
  DUMP_STATUS,  // DUMP STATUS

  // Legacy dump commands (for backward compatibility)
  SAVE,  // SAVE filepath (deprecated, use DUMP SAVE)
  LOAD,  // LOAD filepath (deprecated, use DUMP LOAD)

  // Replication commands
  REPLICATION_STATUS,  // REPLICATION STATUS
  REPLICATION_STOP,    // REPLICATION STOP
  REPLICATION_START,   // REPLICATION START

  // Snapshot synchronization commands
  SYNC,         // SYNC [table]
  SYNC_STATUS,  // SYNC STATUS
  SYNC_STOP,    // SYNC STOP [table]

  // Config commands
  CONFIG_HELP,    // CONFIG HELP [path]
  CONFIG_SHOW,    // CONFIG SHOW [path]
  CONFIG_VERIFY,  // CONFIG VERIFY <filepath>

  // Server commands
  OPTIMIZE,   // OPTIMIZE [table]
  DEBUG_ON,   // DEBUG ON
  DEBUG_OFF,  // DEBUG OFF

  // Cache commands
  CACHE_CLEAR,    // CACHE CLEAR [table]
  CACHE_STATS,    // CACHE STATS
  CACHE_ENABLE,   // CACHE ENABLE
  CACHE_DISABLE,  // CACHE DISABLE

  // Variable commands (MySQL-compatible)
  SET,             // SET variable = value [, variable2 = value2 ...]
  SHOW_VARIABLES,  // SHOW VARIABLES [LIKE 'pattern'] [WHERE condition]

  FACET,  // FACET <table> <column> [search_text] [clauses...]

  UNKNOWN
};

/**
 * @brief Filter operator
 */
enum class FilterOp : uint8_t {
  EQ,           // Equal
  NE,           // Not equal
  GT,           // Greater than
  GTE,          // Greater than or equal
  LT,           // Less than
  LTE,          // Less than or equal
  IS_NULL,      // No stored value
  IS_NOT_NULL,  // Has a stored value
};

/// IS NULL / IS NOT NULL take no operand; every other operator takes one.
inline constexpr bool FilterOpTakesValue(FilterOp op) noexcept {
  return op != FilterOp::IS_NULL && op != FilterOp::IS_NOT_NULL;
}

inline constexpr std::string_view FilterOpToString(FilterOp op) noexcept {
  switch (op) {
    case FilterOp::EQ:
      return "=";
    case FilterOp::NE:
      return "!=";
    case FilterOp::GT:
      return ">";
    case FilterOp::GTE:
      return ">=";
    case FilterOp::LT:
      return "<";
    case FilterOp::LTE:
      return "<=";
    case FilterOp::IS_NULL:
      return "IS NULL";
    case FilterOp::IS_NOT_NULL:
      return "IS NOT NULL";
  }
  return "";
}

/**
 * @brief Filter condition
 */
struct FilterCondition {
  std::string column;
  FilterOp op = FilterOp::EQ;
  std::string value;  ///< Empty for IS NULL / IS NOT NULL
};

/**
 * @brief Sort order for SORT clause
 */
enum class SortOrder : uint8_t {
  ASC,  // Ascending
  DESC  // Descending (default)
};

/**
 * @brief SORT clause specification (formerly ORDER BY)
 */
struct OrderByClause {
  std::string column;                 // Column name (empty = primary key)
  SortOrder order = SortOrder::DESC;  // Default: descending

  /**
   * @brief Check if ordering by primary key
   */
  [[nodiscard]] bool IsPrimaryKey() const { return column.empty(); }

  /**
   * @brief Check if ordering by BM25 relevance score
   */
  [[nodiscard]] bool IsScoreSort() const { return column == "_score"; }
};

/**
 * @brief Highlight options for SEARCH results
 */
struct HighlightOptions {
  std::string open_tag = "<em>";    ///< Tag inserted before highlighted term
  std::string close_tag = "</em>";  ///< Tag inserted after highlighted term
  uint32_t snippet_length = 100;    ///< Max code points per snippet fragment
  uint32_t max_fragments = 3;       ///< Max snippet fragments joined by ellipsis
};

/**
 * @brief Cache debug information
 */
struct CacheDebugInfo {
  enum class Status : std::uint8_t { HIT, MISS_NOT_FOUND, MISS_INVALIDATED, MISS_DISABLED };

  Status status = Status::MISS_DISABLED;
  double cache_age_ms = 0.0;    // Age of cached result (HIT only)
  double cache_saved_ms = 0.0;  // Time saved by cache (HIT only)
  double query_cost_ms = 0.0;   // Actual query execution time (MISS only)
  std::string cache_key;        // Cache key used (optional, for debugging)
};

/**
 * @brief Debug information for query execution
 */
struct DebugInfo {
  double query_time_ms = 0.0;                   // Total query execution time
  double parse_time_ms = 0.0;                   // Query parsing time
  double index_time_ms = 0.0;                   // Index search time
  double filter_time_ms = 0.0;                  // Filter application time
  std::vector<std::string> search_terms;        // Search terms used
  std::vector<std::string> ngrams_used;         // N-grams generated
  std::vector<size_t> posting_list_sizes;       // Size of each posting list
  size_t total_candidates = 0;                  // Total candidates before filtering
  size_t after_intersection = 0;                // Results after term intersection
  size_t after_not = 0;                         // Results after NOT filtering
  size_t after_filters = 0;                     // Results after filter conditions
  size_t final_results = 0;                     // Final result count
  bool pipeline_stage_counts_available = true;  // False when a cache hit bypassed the search stages
  std::string optimization_used;                // Optimization strategy used
  std::string order_by_applied;                 // ORDER BY applied (e.g., "id DESC")
  uint32_t limit_applied = 0;                   // LIMIT value applied
  uint32_t offset_applied = 0;                  // OFFSET value applied
  bool limit_explicit = false;                  // True if LIMIT was explicitly specified
  bool offset_explicit = false;                 // True if OFFSET was explicitly specified
  CacheDebugInfo cache_info;                    // Cache debug information
};

/**
 * @brief Parsed query
 */
struct Query {
  QueryType type = QueryType::UNKNOWN;
  std::string table;
  std::string search_text;
  std::string search_expression;       ///< Quote-preserving form used for boolean/literal semantic parsing
  std::vector<std::string> and_terms;  // Additional terms for AND search
  std::vector<std::string> not_terms;  // Terms to exclude (NOT search)
  std::vector<FilterCondition> filters;
  std::optional<OrderByClause> order_by;  // SORT clause (default: primary key DESC)
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  uint32_t limit = 100;          // Initial value (overridden by config.api.default_limit if not explicit)
  uint32_t offset = 0;           // Default offset
  bool limit_explicit = false;   // True if LIMIT was explicitly specified by user
  bool offset_explicit = false;  // True if OFFSET was explicitly specified by user
  std::string primary_key;       // For GET command
  std::string filepath;          // For DUMP SAVE/LOAD/VERIFY/INFO commands (optional)
  std::string auth_token;        // For AUTH <shared-secret>

  // Variable commands (SET, SHOW VARIABLES)
  std::vector<std::pair<std::string, std::string>> variable_assignments;  // For SET: [(name, value), ...]
  std::string variable_like_pattern;                                      // For SHOW VARIABLES LIKE 'pattern'

  // Facet column (set when FACET command is used)
  std::string facet_column;

  // Highlight options (set when HIGHLIGHT keyword is present)
  std::optional<HighlightOptions> highlight;

  // Fuzzy search options (set when FUZZY keyword is present)
  std::optional<uint32_t> fuzzy_max_distance;

  // Canonical cache key set by search_pipeline after table/index-aware
  // normalization. Parser-created keys are intentionally not used.
  std::optional<std::pair<uint64_t, uint64_t>> cache_key;
  std::string cache_key_discriminator;
  bool cache_key_is_canonical = false;
};

/**
 * @brief Query parser
 *
 * Parses text protocol commands:
 * - SEARCH <table> <text> [AND <term>] [NOT <term>] [FILTER <col> <op> <value>] [SORT <col>
 * ASC|DESC] [LIMIT <n>|<offset>,<count>] [OFFSET <n>]
 * - COUNT <table> <text> [AND <term>] [NOT <term>] [FILTER <col> <op> <value>]
 * - GET <table> <primary_key>
 * - INFO
 * - DUMP SAVE [filepath]
 * - DUMP LOAD <filepath>
 * - DUMP VERIFY <filepath>
 * - DUMP INFO <filepath>
 * - DUMP STATUS
 * - REPLICATION STATUS
 * - REPLICATION STOP
 * - REPLICATION START
 *
 * Notes:
 * - Use quotes for phrases: SEARCH threads "hello world" will search for the exact phrase
 * - AND operator: SEARCH threads term1 AND term2 AND term3
 * - NOT operator: SEARCH threads term1 NOT excluded
 * - SORT: SEARCH threads golang SORT created_at DESC LIMIT 10
 * - LIMIT formats: LIMIT 100 or LIMIT 10,100 (offset,count)
 * - Default order: primary key DESC (if SORT not specified)
 */
class QueryParser {
 public:
  /// Maximum number of AND terms, NOT terms, or FILTER conditions accepted
  /// by a single query across all protocol surfaces.
  static constexpr size_t kMaxTermCount = 64;
  static constexpr size_t kMaxFilterColumnNameLength = 128;
  static constexpr size_t kMaxFilterValueLength = 1024;
  /// Maximum UTF-8 byte length for each HIGHLIGHT TAG argument.
  static constexpr size_t kMaxHighlightTagLength = 256;
  /// Inclusive bounds accepted for HIGHLIGHT SNIPPET_LEN.
  static constexpr uint32_t kMinSnippetLength = 1;
  static constexpr uint32_t kMaxSnippetLength = 10000;
  /// Inclusive bounds accepted for HIGHLIGHT MAX_FRAGMENTS.
  static constexpr uint32_t kMinHighlightFragments = 1;
  static constexpr uint32_t kMaxHighlightFragments = 100;
  /// Inclusive bounds accepted for a FUZZY edit distance.
  static constexpr uint32_t kMinFuzzyDistance = 1;
  static constexpr uint32_t kMaxFuzzyDistance = 2;

  /**
   * @brief Whether a column name is safe for every public query surface.
   *
   * Column identities are intentionally ASCII-only so JSON keys and text
   * protocol tokens have the same grammar.
   */
  [[nodiscard]] static bool IsSafeColumnName(std::string_view column);

  /**
   * @brief Whether a table identity carries a `<database>.<table>` qualifier.
   *
   * Requires a dot with a non-empty segment on each side.
   */
  [[nodiscard]] static bool IsDatabaseQualifiedTableName(std::string_view table);

  /**
   * @brief Whether a column may be named by a SORT clause.
   *
   * Accepts the relevance pseudo-column `_score` and any safe column name.
   */
  [[nodiscard]] static bool IsSafeSortColumn(std::string_view column);

  /**
   * @brief Parse a sort direction keyword, ASCII-case-insensitively.
   *
   * @return The direction, or std::nullopt when @p order is neither ASC nor DESC.
   */
  [[nodiscard]] static std::optional<SortOrder> ParseSortOrder(std::string_view order);

  /**
   * @brief Validate a filter condition assembled by any surface.
   *
   * Checks the column grammar and the value-length cap; the operator and the
   * value are supplied already parsed by the caller's own syntax.
   */
  [[nodiscard]] static mygram::utils::Expected<void, mygram::utils::Error> ValidateFilterCondition(
      const FilterCondition& filter);

  /**
   * @brief Validate the number of FILTER conditions against the shared cap.
   */
  [[nodiscard]] static mygram::utils::Expected<void, mygram::utils::Error> ValidateFilterCount(size_t count);

  /**
   * @brief Validate a LIMIT value against the shared upper bound.
   */
  [[nodiscard]] static mygram::utils::Expected<void, mygram::utils::Error> ValidateLimitUpperBound(uint64_t limit);

  /**
   * @brief Reject HIGHLIGHT, FUZZY and SORT _score on a query without search text.
   */
  [[nodiscard]] static mygram::utils::Expected<void, mygram::utils::Error> ValidateTextlessClauses(const Query& query);

  /**
   * @brief Quote a literal search term for embedding in a command string.
   *
   * Wraps @p text in double quotes and backslash-escapes `\` and `"` so the
   * tokenizer reproduces the term verbatim. Surfaces that assemble a command
   * from structured input use this instead of quoting the term themselves.
   */
  [[nodiscard]] static std::string QuoteSearchLiteral(std::string_view text);

  QueryParser() = default;
  ~QueryParser() = default;

  // Copyable and movable
  QueryParser(const QueryParser&) = default;
  QueryParser& operator=(const QueryParser&) = default;
  QueryParser(QueryParser&&) noexcept = default;
  QueryParser& operator=(QueryParser&&) noexcept = default;

  /**
   * @brief Parse query string
   *
   * @param query_str Query string
   * @return Expected<Query, Error> - Parsed query or error
   */
  mygram::utils::Expected<Query, mygram::utils::Error> Parse(std::string_view query_str);

  /**
   * @brief Get last error message
   *
   * @deprecated Redundant with Expected<Query, Error> return type from Parse().
   *             Error details are available via the Error object in the unexpected case.
   *             No external callers use this method; retained for backward compatibility.
   */
  [[deprecated("Use the Error object from Parse()'s Expected return type instead")]] [[nodiscard]] const std::string&
  GetError() const {
    return error_;
  }

  /**
   * @brief Configure maximum allowed query expression length (0 = unlimited)
   */
  void SetMaxQueryLength(size_t max_length);

  /**
   * @brief Get configured maximum query expression length
   */
  [[nodiscard]] size_t GetMaxQueryLength() const { return max_query_length_; }

  /**
   * @brief Validate a prepared query against the configured expression-length limit.
   *
   * HTTP handlers use this after applying JSON-only clauses so every protocol
   * surface accounts for the same query components.
   */
  mygram::utils::Expected<void, mygram::utils::Error> ValidateQueryLength(const Query& query);

  /**
   * @brief Parse filter operator string to FilterOp enum
   *
   * Supports symbolic operators (=, ==, !=, <>, >, >=, <, <=, ≥, ≤)
   * and named operators (EQ, NE, GT, GTE, LT, LTE, case-insensitive).
   *
   * @param op_str Operator string
   * @return std::optional<FilterOp> - Parsed operator or nullopt if invalid
   */
  static std::optional<FilterOp> ParseFilterOp(std::string_view op_str);

 private:
  std::string error_;
  std::vector<bool> token_was_quoted_;
  size_t max_query_length_ = config::defaults::kDefaultQueryLengthLimit;  // Default upper bound

  /**
   * @brief Whether the token at pos was inside quotes in the original command text
   *
   * A quoted token is a literal search term even when its text matches a
   * clause keyword (AND, NOT, OR, FILTER, SORT, LIMIT, OFFSET, HIGHLIGHT,
   * FUZZY, FACET); no clause-dispatch check may read it as a keyword.
   */
  [[nodiscard]] bool IsQuotedToken(size_t pos) const {
    return pos < token_was_quoted_.size() && token_was_quoted_[pos];
  }

  /**
   * @brief Parse SEARCH command
   */
  mygram::utils::Expected<Query, mygram::utils::Error> ParseSearch(const std::vector<std::string>& tokens);

  /**
   * @brief Parse COUNT command
   */
  mygram::utils::Expected<Query, mygram::utils::Error> ParseCount(const std::vector<std::string>& tokens);

  /**
   * @brief Parse GET command
   */
  mygram::utils::Expected<Query, mygram::utils::Error> ParseGet(const std::vector<std::string>& tokens);

  /**
   * @brief Parse AND clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseAnd(const std::vector<std::string>& tokens, size_t& pos,
                                                               Query& query);

  /**
   * @brief Parse NOT clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseNot(const std::vector<std::string>& tokens, size_t& pos,
                                                               Query& query);

  /**
   * @brief Parse filter conditions
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseFilters(const std::vector<std::string>& tokens, size_t& pos,
                                                                   Query& query);
  mygram::utils::Expected<void, mygram::utils::Error> ParseFilterArguments(const std::vector<std::string>& tokens,
                                                                           size_t& pos, FilterCondition& filter);

  /**
   * @brief Parse LIMIT clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseLimit(const std::vector<std::string>& tokens, size_t& pos,
                                                                 Query& query);

  /**
   * @brief Parse OFFSET clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseOffset(const std::vector<std::string>& tokens, size_t& pos,
                                                                  Query& query);

  /**
   * @brief Parse SORT clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseSort(const std::vector<std::string>& tokens, size_t& pos,
                                                                Query& query);

  /**
   * @brief Parse HIGHLIGHT clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseHighlight(const std::vector<std::string>& tokens,
                                                                     size_t& pos, Query& query);

  /**
   * @brief Parse FUZZY clause
   */
  mygram::utils::Expected<void, mygram::utils::Error> ParseFuzzy(const std::vector<std::string>& tokens, size_t& pos,
                                                                 Query& query);

  /**
   * @brief Parse FACET command
   */
  [[nodiscard]] mygram::utils::Expected<Query, mygram::utils::Error> ParseFacet(const std::vector<std::string>& tokens,
                                                                                size_t& pos);

  /**
   * @brief Require the table name that follows a SEARCH or COUNT keyword
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> RequireTableName(
      const std::vector<std::string>& tokens, std::string_view command);

  /**
   * @brief Store a table name given in a command; an empty one is kTableNotFound, never "every table"
   */
  [[nodiscard]] mygram::utils::Expected<void, mygram::utils::Error> SetTableName(const std::string& name, Query& query);

  /**
   * @brief Tokenize query string
   */
  std::vector<std::string> Tokenize(std::string_view str);

  /**
   * @brief Set error message
   */
  void SetError(std::string_view msg) { error_ = std::string(msg); }
};

}  // namespace mygramdb::query
