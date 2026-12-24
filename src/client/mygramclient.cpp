/**
 * @file mygramclient.cpp
 * @brief Implementation of MygramDB client library
 */

#include "client/mygramclient.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

// macOS-specific: Define SO_NOSIGPIPE if not already defined (include order issues)
#if defined(__APPLE__) && !defined(SO_NOSIGPIPE)
// Macro required: system constant for setsockopt, cannot use constexpr
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define SO_NOSIGPIPE 0x1022
#endif

#include <array>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <limits>
#include <locale>
#include <mutex>
#include <sstream>
#include <thread>
#include <utility>

#ifdef MYGRAMCLIENT_C_TEST_HOOKS
#include "client/mygramclient_c_testing.h"
#endif
#include "client/protocol_detection.h"
#include "client/wire_quoting.h"
#include "server/protocol_constants.h"
#include "utils/constants.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/numeric_parse.h"

using namespace mygram::utils;

namespace mygramdb::client {

// Protocol constants alias - 1:1 reuse of shared protocol header.
namespace proto = mygramdb::server::protocol;

std::optional<mygram::utils::Error> ParseServerErrorResponse(std::string_view response) {
  const auto frame = proto::ParseErrorFrame(response);
  if (!frame.has_value()) {
    return std::nullopt;
  }
  if (!frame->code.has_value()) {
    return MakeError(ErrorCode::kClientServerError, std::string(frame->message));
  }
  return MakeError(static_cast<ErrorCode>(*frame->code), std::string(frame->message));
}

namespace {

constexpr int64_t kMillisecondsPerSecond = mygram::constants::kMillisecondsPerSecond;
constexpr int64_t kMicrosecondsPerMillisecond = mygram::constants::kMicrosecondsPerMillisecond;
constexpr std::chrono::milliseconds kDumpStatusPollInterval{100};
constexpr uint32_t kDefaultClientTimeoutMs = 5000;
constexpr uint32_t kMaxClientRecvBufferSize = 16U * 1024U * 1024U;
constexpr uint64_t kDefaultMaxClientResponseBytes = 64ULL * 1024ULL * 1024ULL;

// MSG_NOSIGNAL suppresses SIGPIPE per-call. Where the SDK does not define it,
// SO_NOSIGPIPE is set on the socket instead (see ApplyPostConnectSocketOptions).
#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;
#endif

std::string TrimAsciiWhitespace(std::string_view value) {
  while (!value.empty() && detail::IsAsciiSpace(static_cast<unsigned char>(value.front()))) {
    value.remove_prefix(1);
  }
  while (!value.empty() && detail::IsAsciiSpace(static_cast<unsigned char>(value.back()))) {
    value.remove_suffix(1);
  }
  return std::string(value);
}

std::ostringstream MakeProtocolCommandStream() {
  std::ostringstream command;
  command.imbue(std::locale::classic());
  return command;
}

std::string_view FilterOpToWire(FilterOp op) {
  switch (op) {
    case FilterOp::kEqual:
      return "=";
    case FilterOp::kNotEqual:
      return "!=";
    case FilterOp::kGreaterThan:
      return ">";
    case FilterOp::kGreaterThanOrEqual:
      return ">=";
    case FilterOp::kLessThan:
      return "<";
    case FilterOp::kLessThanOrEqual:
      return "<=";
    case FilterOp::kIsNull:
      return "IS NULL";
    case FilterOp::kIsNotNull:
      return "IS NOT NULL";
  }
  return "=";
}

bool FilterOpTakesValue(FilterOp op) {
  return op != FilterOp::kIsNull && op != FilterOp::kIsNotNull;
}

/// The search expression after the table name; nothing in match-all mode.
void AppendSearchExpression(std::ostringstream& cmd, const std::string& query, QueryMode mode) {
  if (mode == QueryMode::kMatchAll) {
    return;
  }
  // Boolean mode sends the expression unquoted so the server parses its operators.
  cmd << ' ' << (mode == QueryMode::kBoolean ? query : detail::QuoteWireToken(query));
}

void AppendTermsAndFilters(std::ostringstream& cmd, const std::vector<std::string>& and_terms,
                           const std::vector<std::string>& not_terms, const std::vector<FilterCondition>& filters) {
  for (const auto& term : and_terms) {
    cmd << " AND " << detail::QuoteWireToken(term);
  }
  for (const auto& term : not_terms) {
    cmd << " NOT " << detail::QuoteWireToken(term);
  }
  for (const auto& filter : filters) {
    cmd << " FILTER " << filter.key << ' ' << FilterOpToWire(filter.op);
    if (FilterOpTakesValue(filter.op)) {
      cmd << ' ' << detail::QuoteWireToken(filter.value);
    }
  }
}

std::vector<FilterCondition> ToEqualityFilters(const std::vector<std::pair<std::string, std::string>>& filters) {
  std::vector<FilterCondition> typed;
  typed.reserve(filters.size());
  for (const auto& [key, value] : filters) {
    typed.push_back({key, FilterOp::kEqual, value});
  }
  return typed;
}

/**
 * @brief Check if response is an error and return appropriate Expected
 */
Expected<void, Error> CheckErrorResponse(const std::string& response) {
  if (auto error = ParseServerErrorResponse(response); error.has_value()) {
    return MakeUnexpected(std::move(*error));
  }
  return {};
}

/**
 * @brief Parse "key: value" formatted lines (Redis-style) into pairs
 *
 * Splits the input on "\r\n" (or "\n"), skips empty lines and comment lines
 * starting with '#', and returns each remaining line as a (key, value) pair.
 * Both key and value are whitespace-trimmed. Lines without ':' are ignored.
 *
 * @param str Raw response body (may contain a leading status line)
 * @return Vector of trimmed key/value pairs in source order
 */
std::vector<std::pair<std::string, std::string>> ParseColonKeyValueLines(const std::string& str) {
  std::vector<std::pair<std::string, std::string>> pairs;
  size_t pos = 0;
  while (pos < str.size()) {
    size_t end = str.find('\n', pos);
    std::string_view line;
    if (end == std::string::npos) {
      line = std::string_view(str).substr(pos);
      pos = str.size();
    } else {
      line = std::string_view(str).substr(pos, end - pos);
      pos = end + 1;
    }
    // Strip optional trailing '\r'
    if (!line.empty() && line.back() == '\r') {
      line.remove_suffix(1);
    }
    if (line.empty() || line.front() == '#') {
      continue;
    }
    size_t colon = line.find(':');
    if (colon == std::string_view::npos) {
      continue;
    }
    std::string key = TrimAsciiWhitespace(line.substr(0, colon));
    std::string value = TrimAsciiWhitespace(line.substr(colon + 1));
    if (key.empty()) {
      continue;
    }
    pairs.emplace_back(std::move(key), std::move(value));
  }
  return pairs;
}

Expected<CacheStatistics, Error> ParseCacheStatisticsResponse(const std::string& response) {
  CacheStatistics stats;
  bool saw_enabled = false;
  bool saw_total_queries = false;

  auto parse_uint = [](const std::string& key, const std::string& value) -> Expected<uint64_t, Error> {
    auto parsed = mygram::utils::ParseNumeric<uint64_t>(value);
    if (!parsed) {
      return MakeUnexpected(
          MakeError(ErrorCode::kClientInvalidResponse, "Invalid CACHE STATS integer for '" + key + "': " + value));
    }
    return *parsed;
  };
  auto parse_double = [](const std::string& key, const std::string& value) -> Expected<double, Error> {
    auto parsed = mygram::utils::ParseNumeric<double>(value);
    if (!parsed) {
      return MakeUnexpected(
          MakeError(ErrorCode::kClientInvalidResponse, "Invalid CACHE STATS number for '" + key + "': " + value));
    }
    return *parsed;
  };
  using UintField = uint64_t CacheStatistics::*;
  static constexpr std::array<std::pair<std::string_view, UintField>, 20> kUintFields{{
      {"total_queries", &CacheStatistics::total_queries},
      {"cache_hits", &CacheStatistics::cache_hits},
      {"cache_misses", &CacheStatistics::cache_misses},
      {"current_entries", &CacheStatistics::current_entries},
      {"current_memory_bytes", &CacheStatistics::current_memory_bytes},
      {"invalidation_index_memory_bytes", &CacheStatistics::invalidation_index_memory_bytes},
      {"invalidation_queue_memory_bytes", &CacheStatistics::invalidation_queue_memory_bytes},
      {"accounted_memory_bytes", &CacheStatistics::accounted_memory_bytes},
      {"evictions", &CacheStatistics::evictions},
      {"ttl_expirations", &CacheStatistics::ttl_expirations},
      {"rejection_count", &CacheStatistics::rejection_count},
      {"rejection_oversize", &CacheStatistics::rejection_oversize},
      {"rejection_memory_budget", &CacheStatistics::rejection_memory_budget},
      {"rejection_duplicate", &CacheStatistics::rejection_duplicate},
      {"stale_entry_removals", &CacheStatistics::stale_entry_removals},
      {"decompression_failures", &CacheStatistics::decompression_failures},
      {"stale_lru_entries", &CacheStatistics::stale_lru_entries},
      {"invalidations_immediate", &CacheStatistics::invalidations_immediate},
      {"invalidations_deferred", &CacheStatistics::invalidations_deferred},
      {"invalidations_batches", &CacheStatistics::invalidations_batches},
  }};

  for (const auto& [key, value] : ParseColonKeyValueLines(response)) {
    if (key == "enabled") {
      if (value != "true" && value != "false") {
        return MakeUnexpected(
            MakeError(ErrorCode::kClientInvalidResponse, "Invalid CACHE STATS boolean for 'enabled': " + value));
      }
      stats.enabled = value == "true";
      saw_enabled = true;
      continue;
    }

    bool parsed_uint = false;
    for (const auto& [field_name, member] : kUintFields) {
      if (key != field_name) {
        continue;
      }
      auto parsed = parse_uint(key, value);
      if (!parsed) {
        return MakeUnexpected(parsed.error());
      }
      stats.*member = *parsed;
      saw_total_queries = saw_total_queries || key == "total_queries";
      parsed_uint = true;
      break;
    }
    if (parsed_uint) {
      continue;
    }

    if (key == "hit_rate" || key == "avg_cache_hit_time_ms" || key == "avg_cache_miss_time_ms" ||
        key == "total_time_saved_ms") {
      auto parsed = parse_double(key, value);
      if (!parsed) {
        return MakeUnexpected(parsed.error());
      }
      if (key == "hit_rate") {
        stats.hit_rate = *parsed;
      } else if (key == "avg_cache_hit_time_ms") {
        stats.avg_cache_hit_time_ms = *parsed;
      } else if (key == "avg_cache_miss_time_ms") {
        stats.avg_cache_miss_time_ms = *parsed;
      } else {
        stats.total_time_saved_ms = *parsed;
      }
    }
  }

  if (!saw_enabled || !saw_total_queries) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientInvalidResponse, "CACHE STATS response is missing required fields"));
  }
  return stats;
}

/**
 * @brief Strip a trailing "ms" suffix from a numeric time string
 *
 * The server emits time-valued debug fields as "1.234ms"; this helper
 * removes the suffix so the remainder can be parsed by ParseNumeric<double>.
 */
std::string StripMillisecondSuffix(const std::string& value) {
  constexpr std::string_view kMs = "ms";
  if (value.size() >= kMs.size() && value.compare(value.size() - kMs.size(), kMs.size(), kMs) == 0) {
    return TrimAsciiWhitespace(std::string_view(value).substr(0, value.size() - kMs.size()));
  }
  return value;
}

/**
 * @brief Parse the server's "# DEBUG" block (line-based, key: value)
 *
 * The block is delimited from the main response by a blank line ("\r\n\r\n")
 * and starts with a "# DEBUG" header. Subsequent lines have the form
 * "key: value\r\n", with time fields suffixed by "ms". Unknown keys are
 * ignored for forward compatibility.
 *
 * @param debug_block The raw debug section text (may include the "# DEBUG"
 *                    header line and trailing CRLFs)
 * @return Populated DebugInfo, or std::nullopt if no recognised fields parsed
 */
std::optional<DebugInfo> ParseDebugInfo(const std::string& debug_block) {
  auto pairs = ParseColonKeyValueLines(debug_block);
  if (pairs.empty()) {
    return std::nullopt;
  }

  DebugInfo info;
  for (const auto& [key, value] : pairs) {
    if (key == "query_time") {
      info.query_time_ms = mygram::utils::ParseNumeric<double>(StripMillisecondSuffix(value)).value_or(0.0);
    } else if (key == "index_time") {
      info.index_time_ms = mygram::utils::ParseNumeric<double>(StripMillisecondSuffix(value)).value_or(0.0);
    } else if (key == "filter_time") {
      info.filter_time_ms = mygram::utils::ParseNumeric<double>(StripMillisecondSuffix(value)).value_or(0.0);
    } else if (key == "terms") {
      info.terms = mygram::utils::ParseNumeric<uint32_t>(value).value_or(0);
    } else if (key == "ngrams") {
      info.ngrams = mygram::utils::ParseNumeric<uint32_t>(value).value_or(0);
    } else if (key == "candidates") {
      info.candidates = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "after_intersection") {
      info.after_intersection = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "after_not") {
      info.after_not = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "after_filters") {
      info.after_filters = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "final") {
      info.final = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
    } else if (key == "optimization") {
      info.optimization = value;
    }
    // Unknown keys (e.g. sort, limit, offset, cache_*, highlight) are ignored.
  }

  return info;
}

/**
 * @brief Split the raw response into (main, debug) sections
 *
 * The server appends an optional "# DEBUG" block to SEARCH/COUNT responses,
 * separated by a blank line ("\r\n\r\n"). Returns the main portion and an
 * optional debug portion (without the leading separator). If no separator
 * exists, debug is empty and main equals the input.
 */
std::pair<std::string, std::string> SplitDebugBlock(const std::string& response) {
  size_t pos = response.find("\r\n\r\n");
  if (pos == std::string::npos) {
    return {response, std::string()};
  }
  return {response.substr(0, pos), response.substr(pos + 4)};
}

/**
 * @brief Parse key=value pairs from a whitespace-tokenised string
 *
 * Used for response fragments where the server emits "key=value" tokens
 * separated by whitespace (e.g. GET document filter fields). Values are
 * decoded per spec/tcp-commands.md §11.1 by ParseWireToken, the same decoder
 * SEARCH primary keys use.
 *
 * @return The pairs, or std::nullopt when a quoted value is malformed
 */
std::optional<std::vector<std::pair<std::string, std::string>>> ParseKeyValuePairs(std::string_view str) {
  std::vector<std::pair<std::string, std::string>> pairs;
  size_t pos = 0;
  while (pos < str.size()) {
    while (pos < str.size() && detail::IsAsciiSpace(static_cast<unsigned char>(str[pos]))) {
      ++pos;
    }
    const size_t key_start = pos;
    while (pos < str.size() && str[pos] != '=' && !detail::IsAsciiSpace(static_cast<unsigned char>(str[pos]))) {
      ++pos;
    }
    if (pos >= str.size() || str[pos] != '=') {
      continue;
    }

    std::string key(str.substr(key_start, pos - key_start));
    ++pos;  // skip '='

    std::string value;
    // An empty value is always quoted on the wire, so a bare '=' before whitespace is an empty bare token.
    if (pos < str.size() && !detail::IsAsciiSpace(static_cast<unsigned char>(str[pos])) &&
        !detail::ParseWireToken(str, pos, value)) {
      return std::nullopt;
    }

    if (!key.empty()) {
      pairs.emplace_back(std::move(key), std::move(value));
    }
  }

  return pairs;
}

/**
 * @brief Validate that a string does not contain ASCII control characters
 */
std::optional<std::string> ValidateNoControlCharacters(const std::string& value, const char* field_name) {
  for (unsigned char character : value) {
    if (detail::IsAsciiControl(character)) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains control character 0x" << std::uppercase << std::hex
          << std::setw(2) << std::setfill('0') << static_cast<int>(character) << ", which is not allowed";
      return oss.str();
    }
  }

  return std::nullopt;
}

/**
 * @brief Validate an identifier that will be emitted as a bare protocol token
 *
 * Used for unquoted identifiers (table names, primary keys, sort columns, filter keys)
 * that are sent on the wire without quoting. Whitespace splits tokens, while
 * quotes and backslashes alter the protocol tokenizer's quote/escape state.
 *
 * @param value Identifier value
 * @param field_name Human-readable field name for error messages
 * @return nullopt on success, or error message string on failure
 */
std::optional<std::string> ValidateIdentifier(const std::string& value, const char* field_name) {
  if (value.empty()) {
    std::ostringstream oss;
    oss << "Input for " << field_name << " is empty";
    return oss.str();
  }
  for (size_t pos = 0; pos < value.size(); ++pos) {
    const auto character = static_cast<unsigned char>(value[pos]);
    if (detail::IsAsciiControl(character)) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains control character 0x" << std::uppercase << std::hex
          << std::setw(2) << std::setfill('0') << static_cast<int>(character) << ", which is not allowed";
      return oss.str();
    }
    // The server splits on Unicode whitespace too (spec/tcp-commands.md §2.1).
    if (detail::IsUnicodeWhitespace(value, pos)) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains whitespace, which is not allowed in identifiers";
      return oss.str();
    }
    if (detail::IsWireQuoteOrEscape(value[pos])) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains protocol delimiter '" << static_cast<char>(character)
          << "', which is not allowed in identifiers";
      return oss.str();
    }
  }

  return std::nullopt;
}

/**
 * @brief Validate common search inputs for control characters
 *
 * Checks table (identifier), query (free-form), and/not terms, and filter keys
 * (identifier) / filter values (free-form).
 *
 * @return nullopt on success, or error message string on failure
 */
std::optional<std::string> ValidateSearchInputs(const std::string& table, const std::string& query,
                                                const std::vector<std::string>& and_terms,
                                                const std::vector<std::string>& not_terms,
                                                const std::vector<std::pair<std::string, std::string>>& filters) {
  if (auto err = ValidateIdentifier(table, "table name")) {
    return err;
  }
  if (auto err = ValidateNoControlCharacters(query, "search query")) {
    return err;
  }
  for (const auto& term : and_terms) {
    if (auto err = ValidateNoControlCharacters(term, "AND term")) {
      return err;
    }
  }
  for (const auto& term : not_terms) {
    if (auto err = ValidateNoControlCharacters(term, "NOT term")) {
      return err;
    }
  }
  for (const auto& [key, value] : filters) {
    if (auto err = ValidateIdentifier(key, "filter key")) {
      return err;
    }
    if (auto err = ValidateNoControlCharacters(value, "filter value")) {
      return err;
    }
  }
  return std::nullopt;
}

/// Whether @p text is empty or holds only the whitespace the server tokenizer splits on.
bool IsBlank(std::string_view text) {
  size_t pos = 0;
  while (pos < text.size()) {
    if (!detail::IsUnicodeWhitespace(text, pos)) {
      return false;
    }
    // IsUnicodeWhitespace matches ASCII (1 byte), U+0085/U+00A0 (2 bytes) or a 3-byte code point.
    const auto lead = static_cast<unsigned char>(text[pos]);
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
    pos += lead < 0x80 ? 1 : (lead == 0xC2 ? 2 : 3);
  }
  return true;
}

/**
 * @brief Validation shared by typed SEARCH and COUNT, all of it before anything is sent
 *
 * Literal and boolean modes need non-blank query text; match-all needs none. IS NULL and
 * IS NOT NULL filters carry no value.
 */
std::optional<std::string> ValidateTypedQuery(const std::string& table, const std::string& query, QueryMode mode,
                                              const std::vector<std::string>& and_terms,
                                              const std::vector<std::string>& not_terms,
                                              const std::vector<FilterCondition>& filters) {
  std::vector<std::pair<std::string, std::string>> validation_filters;
  validation_filters.reserve(filters.size());
  for (const auto& filter : filters) {
    validation_filters.emplace_back(filter.key, filter.value);
  }
  if (auto err = ValidateSearchInputs(table, query, and_terms, not_terms, validation_filters)) {
    return err;
  }
  switch (mode) {
    case QueryMode::kLiteral:
    case QueryMode::kBoolean:
      if (IsBlank(query)) {
        return std::string("Search query must not be empty; use match-all mode to list every row");
      }
      break;
    case QueryMode::kMatchAll:
      if (!query.empty()) {
        return std::string("Search query must be empty in match-all mode");
      }
      break;
    default:
      return std::string("Invalid query mode");
  }
  for (const auto& filter : filters) {
    if (filter.op > FilterOp::kIsNotNull) {
      return std::string("Invalid filter operator");
    }
    if (!FilterOpTakesValue(filter.op) && !filter.value.empty()) {
      return std::string("IS NULL and IS NOT NULL filters take no value");
    }
  }
  return std::nullopt;
}

/**
 * @brief Apply SO_RCVTIMEO/SO_SNDTIMEO and SO_NOSIGPIPE (macOS) to a socket
 *
 * The timeouts govern subsequent send()/recv() operations only; they do
 * not affect connect(). On macOS, SO_NOSIGPIPE stops a send() on a
 * peer-reset connection from raising SIGPIPE and killing the embedding
 * process; on Linux the same protection comes from passing MSG_NOSIGNAL
 * to send() itself (see kSendFlags). Failures are intentionally swallowed:
 * the client library is deliberately self-contained and does not link
 * spdlog or any other structured logger (see src/client/CMakeLists.txt —
 * the client lib has no link dependencies so it can be embedded by FFI
 * bindings without pulling in server-side libraries). A setsockopt()
 * failure here just means the socket runs with kernel defaults, which is
 * acceptable (the bounded poll() in ConnectWithTimeout already prevents an
 * unbounded connect-time hang, and a missing SO_NOSIGPIPE on an unusual
 * platform still leaves MSG_NOSIGNAL or the caller's own SIGPIPE handling).
 *
 * @param sock Socket file descriptor
 * @param timeout_ms Timeout in milliseconds
 */
void ApplyPostConnectSocketOptions(int sock, uint32_t timeout_ms) {
  struct timeval timeout_val = {};
  timeout_val.tv_sec = static_cast<decltype(timeout_val.tv_sec)>(timeout_ms / kMillisecondsPerSecond);
  timeout_val.tv_usec =
      static_cast<decltype(timeout_val.tv_usec)>((timeout_ms % kMillisecondsPerSecond) * kMicrosecondsPerMillisecond);
  // Intentionally silent on failure (see function-level comment).
  (void)setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout_val, sizeof(timeout_val));
  (void)setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout_val, sizeof(timeout_val));
#ifdef SO_NOSIGPIPE
  constexpr int kEnable = 1;
  (void)setsockopt(sock, SOL_SOCKET, SO_NOSIGPIPE, &kEnable, sizeof(kEnable));
#endif
}

/**
 * @brief Connect a socket with a bounded timeout
 *
 * Performs a non-blocking connect() and waits at most @p timeout_ms for the
 * connection to complete (or fail). Restores the socket to blocking mode on
 * success so subsequent send/recv calls observe SO_RCVTIMEO/SO_SNDTIMEO.
 *
 * @param sock       Connected socket descriptor (must be open)
 * @param addr       Destination address
 * @param addrlen    Length of @p addr
 * @param timeout_ms Maximum time to wait for the connect to complete (ms)
 * @return Empty on success; error with kClientTimeout or kClientConnectionFailed on failure.
 */
Expected<void, Error> ConnectWithTimeout(int sock, const sockaddr* addr, socklen_t addrlen, uint32_t timeout_ms) {
  // Mark the socket non-blocking for the connect() call.
  int original_flags = fcntl(sock, F_GETFL, 0);
  if (original_flags < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("fcntl(F_GETFL) failed: ") + strerror(errno)));
  }
  if (fcntl(sock, F_SETFL, original_flags | O_NONBLOCK) < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                    std::string("fcntl(F_SETFL O_NONBLOCK) failed: ") + strerror(errno)));
  }

  int connect_result = connect(sock, addr, addrlen);
  if (connect_result == 0) {
    // Connected immediately - restore blocking mode and return.
    if (fcntl(sock, F_SETFL, original_flags) < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                      std::string("fcntl(F_SETFL restore) failed: ") + strerror(errno)));
    }
    return {};
  }

  // Any non-success return that isn't EINPROGRESS / EWOULDBLOCK is a hard failure.
  if (errno != EINPROGRESS && errno != EWOULDBLOCK) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("Connection failed: ") + strerror(errno)));
  }

  // Wait for socket to become writable (or timeout).
  struct pollfd pfd {};
  pfd.fd = sock;
  pfd.events = POLLOUT;

  // poll() takes int milliseconds; clamp to int max to avoid overflow.
  int poll_timeout = (timeout_ms > static_cast<uint32_t>(std::numeric_limits<int>::max()))
                         ? std::numeric_limits<int>::max()
                         : static_cast<int>(timeout_ms);

  int poll_result = 0;
  while (true) {
    poll_result = poll(&pfd, 1, poll_timeout);
    if (poll_result >= 0 || errno != EINTR) {
      break;
    }
    // EINTR: retry. We do not adjust the remaining timeout for simplicity;
    // a short signal storm on a long-running connect is acceptable.
  }

  if (poll_result == 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientTimeout, "Connection timed out after " + std::to_string(timeout_ms) + " ms"));
  }
  if (poll_result < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("poll() failed: ") + strerror(errno)));
  }

  // Check whether the connect() actually succeeded.
  int so_error = 0;
  socklen_t so_error_len = sizeof(so_error);
  if (getsockopt(sock, SOL_SOCKET, SO_ERROR, &so_error, &so_error_len) < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("getsockopt(SO_ERROR) failed: ") + strerror(errno)));
  }
  if (so_error != 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kClientConnectionFailed, std::string("Connection failed: ") + strerror(so_error)));
  }

  // Restore blocking mode so subsequent send/recv use SO_RCVTIMEO/SO_SNDTIMEO.
  if (fcntl(sock, F_SETFL, original_flags) < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                    std::string("fcntl(F_SETFL restore) failed: ") + strerror(errno)));
  }

  return {};
}

}  // namespace

/**
 * @brief PIMPL implementation class
 */
class MygramClient::Impl {
 public:
  explicit Impl(ClientConfig config) : config_(std::move(config)) {
    if (config_.timeout_ms == 0) {
      config_.timeout_ms = kDefaultClientTimeoutMs;
    }
    if (config_.connect_timeout_ms == 0) {
      config_.connect_timeout_ms = config_.timeout_ms;
    }
    if (config_.dump_load_timeout_ms == 0) {
      config_.dump_load_timeout_ms = config_.timeout_ms;
    }
    if (config_.dump_verify_timeout_ms == 0) {
      config_.dump_verify_timeout_ms = config_.timeout_ms;
    }
    if (config_.optimize_timeout_ms == 0) {
      config_.optimize_timeout_ms = config_.timeout_ms;
    }
    if (config_.recv_buffer_size == 0) {
      config_.recv_buffer_size = server::protocol::kDefaultClientRecvBufferSize;
    } else if (config_.recv_buffer_size > kMaxClientRecvBufferSize) {
      config_.recv_buffer_size = kMaxClientRecvBufferSize;
    }
    if (config_.max_response_bytes == 0) {
      config_.max_response_bytes = kDefaultMaxClientResponseBytes;
    }
  }

  ~Impl() { Disconnect(); }

  // Non-copyable, non-movable.
  // (std::mutex is neither copyable nor movable; the public MygramClient
  // wraps Impl in a unique_ptr to provide move semantics.)
  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;
  Impl(Impl&&) = delete;
  Impl& operator=(Impl&&) = delete;

  Expected<void, Error> Connect() {
    std::lock_guard<std::mutex> lock(command_mutex_);
    if (sock_ >= 0) {
      return MakeUnexpected(MakeError(ErrorCode::kClientAlreadyConnected, "Already connected"));
    }

    if (!config_.unix_socket_path.empty()) {
      // sockaddr_un::sun_path is a fixed buffer, so a longer path would be
      // truncated into a different socket that may well exist. Reject it by
      // name instead of connecting somewhere the caller never asked for.
      constexpr size_t kMaxUnixSocketPathLength = sizeof(sockaddr_un::sun_path) - 1;
      if (config_.unix_socket_path.size() > kMaxUnixSocketPathLength) {
        return MakeUnexpected(
            MakeError(ErrorCode::kClientInvalidArgument, "Unix socket path '" + config_.unix_socket_path + "' is " +
                                                             std::to_string(config_.unix_socket_path.size()) +
                                                             " bytes, over this platform's limit of " +
                                                             std::to_string(kMaxUnixSocketPathLength)));
      }

      sock_ = socket(AF_UNIX, SOCK_STREAM, 0);
      if (sock_ < 0) {
        return MakeUnexpected(MakeError(ErrorCode::kClientConnectionFailed,
                                        std::string("Failed to create unix socket: ") + strerror(errno)));
      }

      struct sockaddr_un server_addr {};
      server_addr.sun_family = AF_UNIX;
      std::strncpy(server_addr.sun_path, config_.unix_socket_path.c_str(), sizeof(server_addr.sun_path) - 1);

      // Bounded-timeout connect (non-blocking + poll).
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) - Required for socket API
      auto connect_result = ConnectWithTimeout(sock_, reinterpret_cast<const sockaddr*>(&server_addr),
                                               sizeof(server_addr), config_.connect_timeout_ms);
      if (!connect_result) {
        close(sock_);
        sock_ = -1;
        // Preserve the original error code (kClientTimeout vs kClientConnectionFailed)
        // but augment the message to indicate the unix socket path.
        const auto& orig = connect_result.error();
        return MakeUnexpected(MakeError(orig.code(), std::string("Unix socket ") + orig.message()));
      }

      // Apply send/recv timeouts now that we are connected.
      ApplyPostConnectSocketOptions(sock_, config_.timeout_ms);

      return {};
    }

    // AF_UNSPEC so a host resolving only to an AAAA record, or an IPv6
    // literal, works the same way the server itself resolves api.tcp.bind
    // (connection_acceptor.cpp). getaddrinfo can return more than one
    // candidate (e.g. both A and AAAA records); each is tried in turn so a
    // dead-but-listed address doesn't fail the whole connect.
    struct addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo* addr_result = nullptr;
    const std::string port_str = std::to_string(config_.port);
    int gai_err = getaddrinfo(config_.host.c_str(), port_str.c_str(), &hints, &addr_result);
    if (gai_err != 0 || addr_result == nullptr) {
      // Surface the gai_strerror text so callers see "Name or service not
      // known" / "Temporary failure in name resolution" / etc. rather than
      // a generic message.
      const char* gai_msg = (gai_err != 0) ? gai_strerror(gai_err) : "no addresses returned";
      return MakeUnexpected(MakeError(
          ErrorCode::kClientConnectionFailed,
          "Failed to resolve host '" + config_.host + "': " + (gai_msg != nullptr ? gai_msg : "unknown error")));
    }

    Error last_error(ErrorCode::kClientConnectionFailed, "No addresses returned for host '" + config_.host + "'");
    for (const struct addrinfo* candidate = addr_result; candidate != nullptr; candidate = candidate->ai_next) {
      int candidate_sock = socket(candidate->ai_family, candidate->ai_socktype, candidate->ai_protocol);
      if (candidate_sock < 0) {
        last_error =
            Error(ErrorCode::kClientConnectionFailed, std::string("Failed to create socket: ") + strerror(errno));
        continue;
      }

      // Bounded-timeout connect (non-blocking + poll).
      auto connect_result =
          ConnectWithTimeout(candidate_sock, candidate->ai_addr, candidate->ai_addrlen, config_.connect_timeout_ms);
      if (connect_result) {
        sock_ = candidate_sock;
        break;
      }
      close(candidate_sock);
      last_error = connect_result.error();
    }
    freeaddrinfo(addr_result);

    if (sock_ < 0) {
      return MakeUnexpected(last_error);
    }

    // Apply send/recv timeouts now that we are connected.
    ApplyPostConnectSocketOptions(sock_, config_.timeout_ms);

    return {};
  }

  void Disconnect() {
    std::lock_guard<std::mutex> lock(command_mutex_);
    DisconnectSocket();
  }

  [[nodiscard]] bool IsConnected() const {
    std::lock_guard<std::mutex> lock(command_mutex_);
    return sock_ >= 0;
  }

  /**
   * @brief Send a command and validate that the response begins with @p expected_prefix.
   *
   * Wraps the common pattern: SendCommand -> CheckErrorResponse -> prefix check.
   * If @p expected_prefix is empty, the prefix check is skipped and the raw
   * response is returned (useful for void-returning commands that just need
   * error detection).
   */
  Expected<std::string, Error> SendAndExpectPrefix(const std::string& cmd, std::string_view expected_prefix) const {
    auto result = SendCommand(cmd);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    std::string response = std::move(*result);
    auto err = CheckErrorResponse(response);
    if (!err) {
      return MakeUnexpected(err.error());
    }
    if (!expected_prefix.empty() && response.find(expected_prefix) != 0) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Unexpected response format"));
    }
    return response;
  }

  Expected<std::string, Error> SendCommand(const std::string& command) const {
    // SendCommand is public for advanced callers, but it still emits one
    // CRLF-delimited protocol frame. Reject embedded delimiters and every
    // other ASCII control byte before appending the terminator so callers
    // cannot smuggle a second command onto the wire.
    if (auto err = ValidateNoControlCharacters(command, "command"); err.has_value()) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }

    // Serialize concurrent SendCommand() calls so multiple threads do not
    // interleave send()/recv() byte streams on the same socket. The lock
    // is held across both send() and the full recv() loop, so each command
    // observes a complete request/response transaction.
    std::lock_guard<std::mutex> lock(command_mutex_);

    if (sock_ < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kClientNotConnected, "Not connected"));
    }

    // Allocate the configured receive buffer on first use. This keeps unused
    // clients allocation-free and reuses the same buffer for later commands.
    if (recv_buffer_.empty()) {
      recv_buffer_.resize(config_.recv_buffer_size);
    }

    const uint32_t command_timeout_ms = TimeoutForCommand(command);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(command_timeout_ms);
    auto wait_until_ready = [&](short events, ErrorCode failure_code,
                                std::string_view operation) -> Expected<void, Error> {
      while (true) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          return MakeUnexpected(MakeError(ErrorCode::kClientTimeout,
                                          "Request timed out after " + std::to_string(command_timeout_ms) + " ms"));
        }
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
        if (remaining <= 0) {
          remaining = 1;
        }
        const int poll_timeout =
            remaining > std::numeric_limits<int>::max() ? std::numeric_limits<int>::max() : static_cast<int>(remaining);
        pollfd descriptor{sock_, events, 0};
        const int poll_result = poll(&descriptor, 1, poll_timeout);
        if (poll_result == 0) {
          return MakeUnexpected(MakeError(ErrorCode::kClientTimeout,
                                          "Request timed out after " + std::to_string(command_timeout_ms) + " ms"));
        }
        if (poll_result < 0) {
          if (errno == EINTR) {
            continue;
          }
          return MakeUnexpected(
              MakeError(failure_code, "Failed while waiting to " + std::string(operation) + ": " + strerror(errno)));
        }
        if ((descriptor.revents & POLLNVAL) != 0) {
          return MakeUnexpected(
              MakeError(failure_code, "Socket became invalid while waiting to " + std::string(operation)));
        }
        return {};
      }
    };

    // Once bytes may be on the wire, any exit without a whole reply (an
    // exception included) would leave the rest of it for the next command.
    struct DisconnectUnlessComplete {
      const Impl* impl;
      bool complete = false;
      explicit DisconnectUnlessComplete(const Impl* owner) : impl(owner) {}
      ~DisconnectUnlessComplete() {
        if (!complete) {
          impl->DisconnectSocket();
        }
      }
      DisconnectUnlessComplete(const DisconnectUnlessComplete&) = delete;
      DisconnectUnlessComplete& operator=(const DisconnectUnlessComplete&) = delete;
      DisconnectUnlessComplete(DisconnectUnlessComplete&&) = delete;
      DisconnectUnlessComplete& operator=(DisconnectUnlessComplete&&) = delete;
    } exchange(this);

    // Send command with \r\n terminator
    std::string msg = command + "\r\n";
    size_t total_sent = 0;
    while (total_sent < msg.size()) {
      if (auto ready = wait_until_ready(POLLOUT, ErrorCode::kClientSendFailed, "send command"); !ready) {
        return MakeUnexpected(ready.error());
      }
      ssize_t sent = send(sock_, msg.c_str() + total_sent, msg.size() - total_sent, kSendFlags);
      if (sent < 0) {
        if (errno == EINTR) {
          continue;
        }
        return MakeUnexpected(
            MakeError(ErrorCode::kClientSendFailed, std::string("Failed to send command: ") + strerror(errno)));
      }
      total_sent += static_cast<size_t>(sent);
    }

    // Receive response (loop until complete response is received)
    std::string response;
    detail::ResponseFrameState frame = detail::BeginResponseFrame(command, debug_mode_);

    while (true) {
      if (auto ready = wait_until_ready(POLLIN, ErrorCode::kClientReceiveFailed, "receive response"); !ready) {
        return MakeUnexpected(ready.error());
      }
      // response is appended with an explicit length below, so this buffer
      // does not require a spare byte for NUL termination. Reading its full
      // configured size also keeps recv_buffer_size=1 functional.
      ssize_t received = recv(sock_, recv_buffer_.data(), recv_buffer_.size(), 0);
      if (received <= 0) {
        if (received == 0) {
          return MakeUnexpected(MakeError(ErrorCode::kClientConnectionClosed, "Connection closed by server"));
        }
        if (errno == EINTR) {
          continue;
        }
        return MakeUnexpected(
            MakeError(ErrorCode::kClientReceiveFailed, std::string("Failed to receive response: ") + strerror(errno)));
      }

      const size_t received_size = static_cast<size_t>(received);
      if (received_size > config_.max_response_bytes || response.size() > config_.max_response_bytes - received_size) {
        return MakeUnexpected(MakeError(
            ErrorCode::kClientInvalidResponse,
            "Response exceeds configured max_response_bytes (" + std::to_string(config_.max_response_bytes) + ")"));
      }
#ifdef MYGRAMCLIENT_C_TEST_HOOKS
      testing::FailReplyGrowthIfRequested();
#endif
      response.append(recv_buffer_.data(), received_size);

      // Check if the accumulated response is complete
      if (detail::IsResponseComplete(response, frame)) {
        exchange.complete = true;
        break;
      }
    }
    response.erase(0, frame.frame_start);

    // Remove trailing \r\n (strip all trailing CR/LF characters)
    while (!response.empty() && (response.back() == '\n' || response.back() == '\r')) {
      response.pop_back();
    }

    // Mirror the server's per-connection DEBUG flag from the reply itself, so
    // DEBUG ON/OFF sent through any API frames the next SEARCH/COUNT correctly.
    if (response == proto::kOkDebugOn || response == proto::kOkDebugOff) {
      debug_mode_ = response == proto::kOkDebugOn;
    }

    return response;
  }

  Expected<SearchResponse, Error> ExecuteSearchCommand(const std::string& command) const {
    // Parse response: "OK RESULTS <total_count> [<id1> <id2> ...]"
    // optionally followed by "\r\n\r\n# DEBUG\r\n<key: value>...".
    auto result = SendAndExpectPrefix(command, proto::kOkResultsPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    const std::string& response = *result;

    auto [main_part, debug_part] = SplitDebugBlock(response);

    auto strip_trailing_cr = [](std::string& value) {
      if (!value.empty() && value.back() == '\r') {
        value.pop_back();
      }
    };

    size_t first_line_end = main_part.find('\n');
    std::string header_line = first_line_end == std::string::npos ? main_part : main_part.substr(0, first_line_end);
    strip_trailing_cr(header_line);

    std::string status;
    std::string results_str;
    std::string total_count_str;
    size_t header_pos = 0;
    if (!detail::ParseWireToken(header_line, header_pos, status) ||
        !detail::ParseWireToken(header_line, header_pos, results_str) ||
        !detail::ParseWireToken(header_line, header_pos, total_count_str)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed SEARCH response header"));
    }
    auto total_count = mygram::utils::ParseNumeric<uint64_t>(total_count_str);
    if (!total_count) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed SEARCH result count"));
    }

    SearchResponse resp;
    resp.total_count = *total_count;

    if (first_line_end == std::string::npos) {
      // Remaining tokens are reversibly escaped primary keys. Unquoted tokens
      // remain accepted for compatibility with older servers.
      std::string token;
      while (true) {
        while (header_pos < header_line.size() &&
               detail::IsAsciiSpace(static_cast<unsigned char>(header_line[header_pos]))) {
          ++header_pos;
        }
        if (header_pos >= header_line.size()) {
          break;
        }
        if (!detail::ParseWireToken(header_line, header_pos, token)) {
          return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed SEARCH primary key"));
        }
        resp.results.emplace_back(token);
      }
    } else {
      std::string rows = main_part.substr(first_line_end + 1);
      std::istringstream row_stream(rows);
      std::string line;
      while (std::getline(row_stream, line)) {
        strip_trailing_cr(line);
        if (line.empty()) {
          continue;
        }

        size_t tab_pos = line.find('\t');
        if (tab_pos == std::string::npos) {
          size_t primary_key_pos = 0;
          std::string primary_key;
          if (!detail::ParseWireToken(line, primary_key_pos, primary_key) || primary_key_pos != line.size()) {
            return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed SEARCH primary key"));
          }
          resp.results.emplace_back(primary_key);
        } else {
          const std::string_view primary_key_wire(line.data(), tab_pos);
          size_t primary_key_pos = 0;
          std::string primary_key;
          if (!detail::ParseWireToken(primary_key_wire, primary_key_pos, primary_key) ||
              primary_key_pos != primary_key_wire.size()) {
            return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed SEARCH primary key"));
          }
          resp.results.emplace_back(std::move(primary_key), line.substr(tab_pos + 1));
        }
      }
    }

    if (!debug_part.empty()) {
      resp.debug = ParseDebugInfo(debug_part);
    }

    return resp;
  }

  static void AppendLimitOffset(std::ostringstream& cmd, uint32_t limit, uint32_t offset) {
    // LIMIT / OFFSET clauses.
    // - When both are set, prefer the atomic MySQL-style "LIMIT offset,count" form.
    // - When only LIMIT is set, emit "LIMIT <n>".
    // - When only OFFSET is set, emit "OFFSET <n>" so the server still skips the
    //   first <n> results.
    if (limit > 0 && offset > 0) {
      cmd << " LIMIT " << offset << "," << limit;
    } else if (limit > 0) {
      cmd << " LIMIT " << limit;
    } else if (offset > 0) {
      cmd << " OFFSET " << offset;
    }
  }

  Expected<SearchResponse, Error> Search(const std::string& table, const std::string& query, uint32_t limit,
                                         uint32_t offset, const std::vector<std::string>& and_terms,
                                         const std::vector<std::string>& not_terms,
                                         const std::vector<std::pair<std::string, std::string>>& filters,
                                         const std::string& sort_column, bool sort_desc, bool highlight = false) const {
    SearchOptions options;
    options.limit = limit;
    options.offset = offset;
    options.and_terms = and_terms;
    options.not_terms = not_terms;
    options.sort_column = sort_column;
    options.sort_desc = sort_desc;
    options.filters = ToEqualityFilters(filters);
    if (highlight) {
      options.highlight.emplace();
    }
    return Search(table, query, options);
  }

  Expected<SearchResponse, Error> Search(const std::string& table, const std::string& query,
                                         const SearchOptions& options) const {
    if (auto err = ValidateTypedQuery(table, query, options.query_mode, options.and_terms, options.not_terms,
                                      options.filters)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    if (options.query_mode == QueryMode::kMatchAll &&
        (options.highlight.has_value() || options.fuzzy_distance.has_value() || options.sort_column == "_score")) {
      return MakeUnexpected(
          MakeError(ErrorCode::kClientInvalidArgument, "HIGHLIGHT, FUZZY and SORT _score require search text"));
    }
    if (!options.sort_column.empty()) {
      // sort_column is an identifier sent unquoted on the wire.
      if (auto err = ValidateIdentifier(options.sort_column, "sort column")) {
        return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
      }
    }
    if (options.fuzzy_distance.has_value() && (*options.fuzzy_distance < 1 || *options.fuzzy_distance > 2)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, "FUZZY distance must be 1 or 2"));
    }
    if (options.highlight.has_value()) {
      const auto& highlight = *options.highlight;
      if (highlight.open_tag.empty() != highlight.close_tag.empty()) {
        return MakeUnexpected(
            MakeError(ErrorCode::kClientInvalidArgument, "HIGHLIGHT open_tag and close_tag must be provided together"));
      }
      if ((!highlight.open_tag.empty() &&
           (ValidateNoControlCharacters(highlight.open_tag, "highlight open tag").has_value() ||
            ValidateNoControlCharacters(highlight.close_tag, "highlight close tag").has_value())) ||
          highlight.snippet_length > 10000 || highlight.max_fragments > 100) {
        return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, "Invalid HIGHLIGHT options"));
      }
    }

    // Build command
    auto cmd = MakeProtocolCommandStream();
    cmd << "SEARCH " << table;
    AppendSearchExpression(cmd, query, options.query_mode);
    AppendTermsAndFilters(cmd, options.and_terms, options.not_terms, options.filters);

    // SORT clause (replaces ORDER BY)
    if (!options.sort_column.empty()) {
      cmd << " SORT " << options.sort_column << (options.sort_desc ? " DESC" : " ASC");
    } else if (!options.sort_desc) {
      // Only add SORT ASC if explicitly requesting ascending order for primary key
      cmd << " SORT ASC";
    }
    // Default is SORT DESC (primary key descending), so no need to add it explicitly

    if (options.fuzzy_distance.has_value()) {
      cmd << " FUZZY " << *options.fuzzy_distance;
    }
    if (options.highlight.has_value()) {
      const auto& highlight = *options.highlight;
      cmd << " HIGHLIGHT";
      if (!highlight.open_tag.empty()) {
        cmd << " TAG " << detail::QuoteWireToken(highlight.open_tag) << " "
            << detail::QuoteWireToken(highlight.close_tag);
      }
      if (highlight.snippet_length > 0) {
        cmd << " SNIPPET_LEN " << highlight.snippet_length;
      }
      if (highlight.max_fragments > 0) {
        cmd << " MAX_FRAGMENTS " << highlight.max_fragments;
      }
    }

    AppendLimitOffset(cmd, options.limit, options.offset);
    return ExecuteSearchCommand(cmd.str());
  }

  Expected<SearchResponse, Error> SearchRaw(const std::string& table, const std::string& raw_query, uint32_t limit,
                                            uint32_t offset, bool highlight = false) const {
    if (auto err = ValidateIdentifier(table, "table name")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    // The server reads a blank query as a request for every row.
    if (IsBlank(raw_query)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, "Input for raw query is empty"));
    }
    if (auto err = ValidateNoControlCharacters(raw_query, "raw query")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }

    auto cmd = MakeProtocolCommandStream();
    // Send the boolean expression verbatim rather than as a quoted token. The
    // server treats a quoted phrase that embeds AND/OR/NOT keywords as a literal
    // phrase; passing the expression unquoted lets the server tokenize it and
    // have its AST parser interpret the AND/OR/grouping operators. The query has
    // already been validated as non-empty and free of control characters above.
    cmd << "SEARCH " << table << " " << raw_query;
    if (highlight) {
      cmd << " HIGHLIGHT";
    }
    AppendLimitOffset(cmd, limit, offset);
    return ExecuteSearchCommand(cmd.str());
  }

  Expected<CountResponse, Error> Count(const std::string& table, const std::string& query,
                                       const std::vector<std::string>& and_terms,
                                       const std::vector<std::string>& not_terms,
                                       const std::vector<std::pair<std::string, std::string>>& filters) const {
    CountOptions options;
    options.and_terms = and_terms;
    options.not_terms = not_terms;
    options.filters = ToEqualityFilters(filters);
    return Count(table, query, options);
  }

  Expected<CountResponse, Error> Count(const std::string& table, const std::string& query,
                                       const CountOptions& options) const {
    if (auto err = ValidateTypedQuery(table, query, options.query_mode, options.and_terms, options.not_terms,
                                      options.filters)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }

    auto cmd = MakeProtocolCommandStream();
    cmd << "COUNT " << table;
    AppendSearchExpression(cmd, query, options.query_mode);
    AppendTermsAndFilters(cmd, options.and_terms, options.not_terms, options.filters);

    // Parse response: "OK COUNT <n>" optionally followed by
    // "\r\n\r\n# DEBUG\r\n<key: value>...".
    auto result = SendAndExpectPrefix(cmd.str(), proto::kOkCountPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    const std::string& response = *result;

    auto [main_part, debug_part] = SplitDebugBlock(response);

    std::istringstream iss(main_part);
    iss.imbue(std::locale::classic());
    std::string status;
    std::string count_str;
    uint64_t count = 0;
    std::string trailing;
    if (!(iss >> status >> count_str >> count) || (iss >> trailing) || status != "OK" || count_str != "COUNT") {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Invalid COUNT response format"));
    }

    CountResponse resp;
    resp.count = count;

    if (!debug_part.empty()) {
      resp.debug = ParseDebugInfo(debug_part);
    }

    return resp;
  }

  Expected<FacetResponse, Error> Facet(const std::string& table, const std::string& column, const std::string& query,
                                       uint32_t limit, const std::vector<std::string>& and_terms,
                                       const std::vector<std::string>& not_terms,
                                       const std::vector<std::pair<std::string, std::string>>& filters,
                                       uint32_t offset) const {
    if (auto err = ValidateSearchInputs(table, query, and_terms, not_terms, filters)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    if (auto err = ValidateIdentifier(column, "facet column")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }

    auto cmd = MakeProtocolCommandStream();
    cmd << "FACET " << table << " " << column;
    if (!query.empty()) {
      cmd << " " << detail::QuoteWireToken(query);
    }

    for (const auto& term : and_terms) {
      cmd << " AND " << detail::QuoteWireToken(term);
    }

    for (const auto& term : not_terms) {
      cmd << " NOT " << detail::QuoteWireToken(term);
    }

    for (const auto& [key, value] : filters) {
      cmd << " FILTER " << key << " = " << detail::QuoteWireToken(value);
    }

    if (offset > 0) {
      cmd << " OFFSET " << offset;
    }
    if (limit > 0) {
      cmd << " LIMIT " << limit;
    }

    auto result = SendAndExpectPrefix(cmd.str(), proto::kOkFacetPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }

    FacetResponse resp;
    std::istringstream stream(*result);
    std::string line;
    if (!std::getline(stream, line)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed FACET response"));
    }
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }

    std::istringstream header(line);
    std::string ok;
    std::string facet;
    std::string expected_count_token;
    std::string total_count_token;
    std::string trailing;
    if (!(header >> ok >> facet >> expected_count_token) || ok != "OK" || facet != "FACET") {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed FACET response header"));
    }
    const auto expected_count = mygram::utils::ParseNumeric<uint64_t>(expected_count_token);
    if (!expected_count) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed FACET response count"));
    }
    if (header >> total_count_token) {
      const auto total_count = mygram::utils::ParseNumeric<uint64_t>(total_count_token);
      if (!total_count || (header >> trailing) || *total_count < *expected_count) {
        return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed FACET response total count"));
      }
      resp.total_count = *total_count;
    } else {
      // Servers before the paginated FACET protocol only returned the page
      // size. Keep those servers usable, while exposing the best available
      // total to callers.
      resp.total_count = *expected_count;
    }

    while (std::getline(stream, line)) {
      if (!line.empty() && line.back() == '\r') {
        line.pop_back();
      }
      size_t tab_pos = line.find('\t');
      if (line.empty() || (line.front() == '#' && tab_pos == std::string::npos)) {
        continue;
      }

      if (tab_pos == std::string::npos) {
        return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed FACET response row"));
      }

      auto parsed_count = mygram::utils::ParseNumeric<uint64_t>(line.substr(tab_pos + 1));
      if (!parsed_count) {
        return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed FACET count"));
      }
      resp.facets.push_back({line.substr(0, tab_pos), *parsed_count});
    }

    if (resp.facets.size() != *expected_count) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "FACET response count mismatch"));
    }

    return resp;
  }

  Expected<Document, Error> Get(const std::string& table, const std::string& primary_key) const {
    // Table names remain identifiers. Primary keys are data and use reversible
    // token escaping so a key returned by SEARCH can always be sent to GET.
    if (auto err = ValidateIdentifier(table, "table name")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    if (primary_key.empty()) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, "Input for primary key is empty"));
    }

    auto cmd = MakeProtocolCommandStream();
    cmd << "GET " << table << " " << detail::QuoteWireToken(primary_key);

    // Parse response: OK DOC <primary_key> [<key=value>...]
    auto result = SendAndExpectPrefix(cmd.str(), proto::kOkDocPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    const std::string& response = *result;

    std::string status;
    std::string doc_str;
    std::string doc_pk;
    size_t response_pos = 0;
    if (!detail::ParseWireToken(response, response_pos, status) ||
        !detail::ParseWireToken(response, response_pos, doc_str) ||
        !detail::ParseWireToken(response, response_pos, doc_pk)) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed GET response"));
    }

    Document doc(doc_pk);

    // Parse remaining key=value pairs
    auto fields = ParseKeyValuePairs(std::string_view(response).substr(response_pos));
    if (!fields) {
      return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed GET field value"));
    }
    doc.fields = std::move(*fields);

    return doc;
  }

  Expected<ServerInfo, Error> Info() const {
    auto result = SendAndExpectPrefix("INFO", proto::kOkInfoPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    const std::string& response = *result;

    // Parse Redis-style INFO response (multi-line key: value format)
    ServerInfo info;
    for (const auto& [key, value] : ParseColonKeyValueLines(response)) {
      if (key == "version") {
        info.version = value;
      } else if (key == "uptime_seconds") {
        info.uptime_seconds = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      } else if (key == "total_requests") {
        info.total_requests = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      } else if (key == "connected_clients") {
        // Server emits "connected_clients" (not "active_connections").
        info.active_connections = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      } else if (key == "used_memory_bytes") {
        // Server emits "used_memory_bytes" as the total numeric memory usage.
        // Map it onto ServerInfo::index_size_bytes (preserves API; the field
        // represents total resident memory bytes, not strictly index-only).
        info.index_size_bytes = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      } else if (key == "doc_count" || key == "total_documents") {
        info.doc_count = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      } else if (key == "tables") {
        // Parse comma-separated table names
        std::istringstream table_iss(value);
        std::string table;
        while (std::getline(table_iss, table, ',')) {
          if (!table.empty()) {
            info.tables.push_back(table);
          }
        }
      }
    }

    return info;
  }

  Expected<std::string, Error> GetConfig() const {
    // CONFIG response has no fixed prefix; just check for ERROR and return raw.
    return SendAndExpectPrefix("CONFIG", std::string_view{});
  }

  Expected<void, Error> SetVariable(const std::string& name, const std::string& value) const {
    if (name.empty()) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, "Variable name is empty"));
    }
    // The name is sent as a bare token, like every other identifier.
    if (auto err = ValidateIdentifier(name, "variable name")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    if (auto err = ValidateNoControlCharacters(value, "variable value")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }

    auto result = SendAndExpectPrefix("SET " + name + " = " + detail::QuoteWireToken(value), std::string_view{});
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<std::string, Error> ShowVariables(const std::string& like_pattern) const {
    if (auto err = ValidateNoControlCharacters(like_pattern, "LIKE pattern")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    std::string cmd = "SHOW VARIABLES";
    if (!like_pattern.empty()) {
      cmd += " LIKE " + detail::QuoteWireToken(like_pattern);
    }
    return SendAndExpectPrefix(cmd, std::string_view{});
  }

  Expected<void, Error> CacheClear(const std::string& table) const {
    if (!table.empty()) {
      if (auto err = ValidateIdentifier(table, "table name")) {
        return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
      }
    }
    auto result = SendAndExpectPrefix(table.empty() ? "CACHE CLEAR" : "CACHE CLEAR " + table, proto::kOkCacheCleared);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<std::string, Error> CacheStats() const {
    return SendAndExpectPrefix("CACHE STATS", proto::kOkCacheStatsPrefix);
  }

  Expected<CacheStatistics, Error> GetCacheStatistics() const {
    auto response = CacheStats();
    if (!response) {
      return MakeUnexpected(response.error());
    }
    return ParseCacheStatisticsResponse(*response);
  }

  Expected<void, Error> CacheEnable() const {
    auto result = SendAndExpectPrefix("CACHE ENABLE", proto::kOkCacheEnabled);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<void, Error> CacheDisable() const {
    auto result = SendAndExpectPrefix("CACHE DISABLE", proto::kOkCacheDisabled);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<std::string, Error> Optimize(const std::string& table) const {
    if (!table.empty()) {
      if (auto err = ValidateIdentifier(table, "table name")) {
        return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
      }
    }
    return SendAndExpectPrefix(table.empty() ? "OPTIMIZE" : "OPTIMIZE " + table, proto::kOkOptimizedPrefix);
  }

  Expected<std::string, Error> Sync(const std::string& table) const {
    if (auto err = ValidateIdentifier(table, "table name")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    // The server matches these as subcommands before table names (spec/tcp-commands.md §10.5),
    // so SYNC STOP would cancel every running sync and still answer "OK SYNC ".
    for (const std::string_view subcommand : {"STATUS", "STOP"}) {
      if (detail::EqualsIgnoreAsciiCase(table, subcommand)) {
        return MakeUnexpected(
            MakeError(ErrorCode::kClientInvalidArgument,
                      "Table name '" + table + "' is a SYNC subcommand and cannot be synced by name"));
      }
    }
    return SendAndExpectPrefix("SYNC " + table, proto::kOkSyncPrefix);
  }

  Expected<std::string, Error> SyncStatus() const {
    return SendAndExpectPrefix("SYNC STATUS", proto::kOkSyncStatusPrefix);
  }

  Expected<std::string, Error> SyncStop(const std::string& table) const {
    if (!table.empty()) {
      if (auto err = ValidateIdentifier(table, "table name")) {
        return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
      }
    }
    return SendAndExpectPrefix(table.empty() ? "SYNC STOP" : "SYNC STOP " + table, std::string_view{});
  }

  Expected<std::string, Error> DumpInfo(const std::string& filepath) const {
    if (auto err = ValidateNoControlCharacters(filepath, "filepath")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    return SendAndExpectPrefix("DUMP INFO " + detail::QuoteWireToken(filepath), proto::kOkDumpInfoPrefix);
  }

  Expected<std::string, Error> DumpStatus() const {
    return SendAndExpectPrefix("DUMP STATUS", proto::kOkDumpStatusPrefix);
  }

  Expected<std::string, Error> DumpVerify(const std::string& filepath) const {
    if (auto err = ValidateNoControlCharacters(filepath, "filepath")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }
    return SendAndExpectPrefix("DUMP VERIFY " + detail::QuoteWireToken(filepath), proto::kOkDumpVerifiedPrefix);
  }

  Expected<std::string, Error> Save(const std::string& filepath) const {
    if (!filepath.empty()) {
      if (auto err = ValidateNoControlCharacters(filepath, "filepath")) {
        return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
      }
    }

    std::string cmd = filepath.empty() ? "DUMP SAVE" : "DUMP SAVE " + detail::QuoteWireToken(filepath);

    auto result = SendAndExpectPrefix(cmd, std::string_view{});
    if (!result) {
      return MakeUnexpected(result.error());
    }
    if (result->compare(0, proto::kOkSavedPrefix.size(), proto::kOkSavedPrefix) == 0) {
      return result->substr(proto::kOkSavedPrefixLen);  // Return filepath after "OK SAVED "
    }
    if (result->compare(0, proto::kOkDumpStartedPrefix.size(), proto::kOkDumpStartedPrefix) == 0) {
      return WaitForDumpSaveCompletion(result->substr(proto::kOkDumpStartedPrefix.size()));
    }
    return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Unexpected response format"));
  }

  Expected<std::string, Error> Load(const std::string& filepath) const {
    if (auto err = ValidateNoControlCharacters(filepath, "filepath")) {
      return MakeUnexpected(MakeError(ErrorCode::kClientInvalidArgument, *err));
    }

    // Parse: OK LOADED <filepath>
    auto result = SendAndExpectPrefix("DUMP LOAD " + detail::QuoteWireToken(filepath), proto::kOkLoadedPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return result->substr(proto::kOkLoadedPrefixLen);  // Return filepath after "OK LOADED "
  }

  Expected<std::string, Error> WaitForDumpSaveCompletion(const std::string& started_filepath) const {
    const uint32_t completion_timeout_ms =
        config_.dump_save_timeout_ms == 0 ? config_.timeout_ms : config_.dump_save_timeout_ms;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(completion_timeout_ms);
    // Status values arrive trimmed, so the path to match them against is trimmed too.
    const std::string started_status_filepath = TrimAsciiWhitespace(started_filepath);
    while (std::chrono::steady_clock::now() < deadline) {
      auto status_result = SendAndExpectPrefix("DUMP STATUS", proto::kOkDumpStatusPrefix);
      if (!status_result && status_result.error().code() == ErrorCode::kServerBusy) {
        // A rate-limited poll says nothing about the save, which keeps running.
        std::this_thread::sleep_for(kDumpStatusPollInterval);
        continue;
      }
      if (!status_result) {
        return MakeUnexpected(status_result.error());
      }

      std::string status;
      std::string status_filepath;
      std::string result_filepath;
      std::string error_message;
      for (const auto& [key, value] : ParseColonKeyValueLines(*status_result)) {
        if (key == "status") {
          status = value;
        } else if (key == "filepath") {
          status_filepath = value;
        } else if (key == "result_filepath") {
          result_filepath = value;
        } else if (key == "error") {
          error_message = value;
        }
      }

      // DUMP STATUS is server-wide: only a terminal record for the file this save started is its own result.
      if (status_filepath == started_status_filepath) {
        if (status == "COMPLETED") {
          const bool saved_as_started = result_filepath.empty() || result_filepath == started_status_filepath;
          return saved_as_started ? started_filepath : result_filepath;
        }
        if (status == "FAILED") {
          return MakeUnexpected(
              MakeError(ErrorCode::kClientServerError, error_message.empty() ? "DUMP SAVE failed" : error_message));
        }
      }

      std::this_thread::sleep_for(kDumpStatusPollInterval);
    }

    return MakeUnexpected(MakeError(ErrorCode::kClientTimeout, "Timed out waiting for DUMP SAVE to complete after " +
                                                                   std::to_string(completion_timeout_ms) + " ms"));
  }

  Expected<ReplicationStatus, Error> GetReplicationStatus() const {
    auto result = SendAndExpectPrefix("REPLICATION STATUS", proto::kOkReplicationPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    const std::string& response = *result;

    // Server emits Redis-style "key: value\r\n" lines after the status line.
    ReplicationStatus status;
    status.status_str = response;

    auto pairs = ParseColonKeyValueLines(response);
    for (const auto& [key, value] : pairs) {
      if (key == "status") {
        status.status_str = value;
        status.running = (value == "running");
      } else if (key == "current_gtid") {
        status.gtid = value;
      } else if (key == "processed_events") {
        status.processed_events = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      } else if (key == "queue_size") {
        status.queue_size = mygram::utils::ParseNumeric<uint64_t>(value).value_or(0);
      }
    }

    return status;
  }

  Expected<void, Error> StopReplication() const {
    auto result = SendAndExpectPrefix("REPLICATION STOP", std::string_view{});
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<void, Error> StartReplication() const {
    auto result = SendAndExpectPrefix("REPLICATION START", std::string_view{});
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<void, Error> EnableDebug() const {
    auto result = SendAndExpectPrefix("DEBUG ON", std::string_view{});
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

  Expected<void, Error> DisableDebug() const {
    auto result = SendAndExpectPrefix("DEBUG OFF", std::string_view{});
    if (!result) {
      return MakeUnexpected(result.error());
    }
    return {};
  }

 private:
  [[nodiscard]] uint32_t TimeoutForCommand(std::string_view command) const {
    // Keywords are matched the way the server dispatches them: case-insensitive
    // and split on any whitespace (spec/tcp-commands.md §2.1, §3).
    const auto tokens = detail::TokenizeRequest(command);
    const auto keyword = [&tokens](size_t index, std::string_view name) {
      return index < tokens.size() && detail::EqualsIgnoreAsciiCase(tokens[index].text, name);
    };
    if (keyword(0, "OPTIMIZE")) {
      return config_.optimize_timeout_ms;
    }
    if (keyword(0, "DUMP") && keyword(1, "LOAD")) {
      return config_.dump_load_timeout_ms;
    }
    if (keyword(0, "DUMP") && keyword(1, "VERIFY")) {
      return config_.dump_verify_timeout_ms;
    }
    return config_.timeout_ms;
  }

  void DisconnectSocket() const {
    if (sock_ >= 0) {
      close(sock_);
      sock_ = -1;
    }
    // The server's DEBUG flag dies with its connection.
    debug_mode_ = false;
  }

  ClientConfig config_;
  // Shared by serialized SendCommand calls. Allocate on first use after
  // connecting so clients that never send a request do not retain this buffer.
  mutable std::vector<char> recv_buffer_;
  mutable int sock_{-1};
  // Mirrors the server's per-connection DEBUG ON/OFF flag (spec/tcp-commands.md
  // §10.7) so SendCommand knows a SEARCH/COUNT reply will carry a trailing
  // debug block before any bytes of it have arrived. Guarded by command_mutex_:
  // set from the DEBUG reply inside SendCommand, cleared in DisconnectSocket.
  mutable bool debug_mode_{false};
  // Serializes the entire connection lifecycle and each request/response.
  // Disconnect() waits for an in-flight command instead of closing a descriptor
  // that the command still owns, eliminating both the data race and fd-reuse
  // window.
  mutable std::mutex command_mutex_;
};

// MygramClient public interface implementation

MygramClient::MygramClient(ClientConfig config) : impl_(std::make_unique<Impl>(std::move(config))) {}

MygramClient::~MygramClient() = default;

MygramClient::MygramClient(MygramClient&&) noexcept = default;
MygramClient& MygramClient::operator=(MygramClient&&) noexcept = default;

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::Connect() {
  return impl_->Connect();
}

void MygramClient::Disconnect() {
  impl_->Disconnect();
}

bool MygramClient::IsConnected() const {
  return impl_->IsConnected();
}

mygram::utils::Expected<SearchResponse, mygram::utils::Error> MygramClient::Search(
    const std::string& table, const std::string& query, uint32_t limit, uint32_t offset,
    const std::vector<std::string>& and_terms, const std::vector<std::string>& not_terms,
    const std::vector<std::pair<std::string, std::string>>& filters, const std::string& sort_column,
    bool sort_desc) const {
  return impl_->Search(table, query, limit, offset, and_terms, not_terms, filters, sort_column, sort_desc);
}

mygram::utils::Expected<SearchResponse, mygram::utils::Error> MygramClient::Search(const std::string& table,
                                                                                   const std::string& query,
                                                                                   const SearchOptions& options) const {
  return impl_->Search(table, query, options);
}

mygram::utils::Expected<SearchResponse, mygram::utils::Error> MygramClient::SearchWithHighlights(
    const std::string& table, const std::string& query, uint32_t limit, uint32_t offset,
    const std::vector<std::string>& and_terms, const std::vector<std::string>& not_terms,
    const std::vector<std::pair<std::string, std::string>>& filters, const std::string& sort_column,
    bool sort_desc) const {
  return impl_->Search(table, query, limit, offset, and_terms, not_terms, filters, sort_column, sort_desc,
                       /*highlight=*/true);
}

mygram::utils::Expected<SearchResponse, mygram::utils::Error> MygramClient::SearchRaw(const std::string& table,
                                                                                      const std::string& raw_query,
                                                                                      uint32_t limit,
                                                                                      uint32_t offset) const {
  return impl_->SearchRaw(table, raw_query, limit, offset);
}

mygram::utils::Expected<SearchResponse, mygram::utils::Error> MygramClient::SearchRawWithHighlights(
    const std::string& table, const std::string& raw_query, uint32_t limit, uint32_t offset) const {
  return impl_->SearchRaw(table, raw_query, limit, offset, /*highlight=*/true);
}

mygram::utils::Expected<CountResponse, mygram::utils::Error> MygramClient::Count(
    const std::string& table, const std::string& query, const std::vector<std::string>& and_terms,
    const std::vector<std::string>& not_terms, const std::vector<std::pair<std::string, std::string>>& filters) const {
  return impl_->Count(table, query, and_terms, not_terms, filters);
}

mygram::utils::Expected<CountResponse, mygram::utils::Error> MygramClient::CountWithOptions(
    const std::string& table, const std::string& query, const CountOptions& options) const {
  return impl_->Count(table, query, options);
}

mygram::utils::Expected<FacetResponse, mygram::utils::Error> MygramClient::Facet(
    const std::string& table, const std::string& column, const std::string& query, uint32_t limit,
    const std::vector<std::string>& and_terms, const std::vector<std::string>& not_terms,
    const std::vector<std::pair<std::string, std::string>>& filters, uint32_t offset) const {
  return impl_->Facet(table, column, query, limit, and_terms, not_terms, filters, offset);
}

mygram::utils::Expected<Document, mygram::utils::Error> MygramClient::Get(const std::string& table,
                                                                          const std::string& primary_key) const {
  return impl_->Get(table, primary_key);
}

mygram::utils::Expected<ServerInfo, mygram::utils::Error> MygramClient::Info() const {
  return impl_->Info();
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::GetConfig() const {
  return impl_->GetConfig();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::SetVariable(const std::string& name,
                                                                              const std::string& value) const {
  return impl_->SetVariable(name, value);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::ShowVariables(
    const std::string& like_pattern) const {
  return impl_->ShowVariables(like_pattern);
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::CacheClear(const std::string& table) const {
  return impl_->CacheClear(table);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::CacheStats() const {
  return impl_->CacheStats();
}

mygram::utils::Expected<CacheStatistics, mygram::utils::Error> MygramClient::GetCacheStatistics() const {
  return impl_->GetCacheStatistics();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::CacheEnable() const {
  return impl_->CacheEnable();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::CacheDisable() const {
  return impl_->CacheDisable();
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::Optimize(const std::string& table) const {
  return impl_->Optimize(table);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::Sync(const std::string& table) const {
  return impl_->Sync(table);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::SyncStatus() const {
  return impl_->SyncStatus();
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::SyncStop(const std::string& table) const {
  return impl_->SyncStop(table);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::DumpInfo(const std::string& filepath) const {
  return impl_->DumpInfo(filepath);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::DumpStatus() const {
  return impl_->DumpStatus();
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::DumpVerify(const std::string& filepath) const {
  return impl_->DumpVerify(filepath);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::Save(const std::string& filepath) const {
  return impl_->Save(filepath);
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::Load(const std::string& filepath) const {
  return impl_->Load(filepath);
}

mygram::utils::Expected<ReplicationStatus, mygram::utils::Error> MygramClient::GetReplicationStatus() const {
  return impl_->GetReplicationStatus();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::StopReplication() const {
  return impl_->StopReplication();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::StartReplication() const {
  return impl_->StartReplication();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::EnableDebug() const {
  return impl_->EnableDebug();
}

mygram::utils::Expected<void, mygram::utils::Error> MygramClient::DisableDebug() const {
  return impl_->DisableDebug();
}

mygram::utils::Expected<std::string, mygram::utils::Error> MygramClient::SendCommand(const std::string& command) const {
  return impl_->SendCommand(command);
}

}  // namespace mygramdb::client
