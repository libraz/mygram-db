/**
 * @file mygramclient.cpp
 * @brief Implementation of MygramDB client library
 */

#include "client/mygramclient.h"

#include <algorithm>
#include <chrono>
#include <locale>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "client/mygramclient_connection.h"
#include "client/mygramclient_response.h"
#include "client/mygramclient_validation.h"
#include "client/protocol_detection.h"
#include "client/wire_quoting.h"
#include "server/protocol_constants.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/numeric_parse.h"

using namespace mygram::utils;

namespace mygramdb::client {

using namespace internal;

// Protocol constants alias - 1:1 reuse of shared protocol header.
namespace proto = mygramdb::server::protocol;

namespace {

constexpr std::chrono::milliseconds kDumpStatusPollInterval{100};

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

/// BY, ASC and DESC are SORT keywords unless quoted; every other identifier goes bare.
std::string SortColumnToWire(const std::string& column) {
  for (const std::string_view keyword : {"BY", "ASC", "DESC"}) {
    if (mygram::utils::EqualsAsciiCaseInsensitive(column, keyword)) {
      return '"' + column + '"';
    }
  }
  return column;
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

}  // namespace

/**
 * @brief PIMPL implementation class
 *
 * Hidden like its member: nothing outside this file can name it.
 */
class __attribute__((visibility("hidden"))) MygramClient::Impl {
 public:
  explicit Impl(ClientConfig config) : connection_(std::move(config)) {}

  ~Impl() = default;

  // Non-copyable, non-movable.
  // (std::mutex is neither copyable nor movable; the public MygramClient
  // wraps Impl in a unique_ptr to provide move semantics.)
  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;
  Impl(Impl&&) = delete;
  Impl& operator=(Impl&&) = delete;

  Expected<void, Error> Connect() { return connection_.Connect(); }
  void Disconnect() { connection_.Disconnect(); }
  [[nodiscard]] bool IsConnected() const { return connection_.IsConnected(); }
  Expected<std::string, Error> SendCommand(const std::string& command) const {
    return connection_.SendCommand(command);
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

  Expected<SearchResponse, Error> ExecuteSearchCommand(const std::string& command) const {
    // Parse response: "OK RESULTS <total_count> [<id1> <id2> ...]"
    // optionally followed by "\r\n\r\n# DEBUG\r\n<key: value>...".
    auto result = SendAndExpectPrefix(command, proto::kOkResultsPrefix);
    if (!result) {
      return MakeUnexpected(result.error());
    }
    const std::string& response = *result;

    auto [main_part, debug_part] = SplitDebugBlock(response);

    auto strip_trailing_cr = [](std::string_view& value) {
      if (!value.empty() && value.back() == '\r') {
        value.remove_suffix(1);
      }
    };

    size_t first_line_end = main_part.find('\n');
    std::string_view header_line = std::string_view(main_part).substr(0, first_line_end);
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
        resp.results.emplace_back(std::move(token));
      }
    } else {
      std::string_view rows = std::string_view(main_part).substr(first_line_end + 1);
      while (!rows.empty()) {
        std::string_view line = rows.substr(0, rows.find('\n'));
        rows.remove_prefix(std::min(line.size() + 1, rows.size()));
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
          resp.results.emplace_back(std::move(primary_key));
        } else {
          const std::string_view primary_key_wire = line.substr(0, tab_pos);
          size_t primary_key_pos = 0;
          std::string primary_key;
          if (!detail::ParseWireToken(primary_key_wire, primary_key_pos, primary_key) ||
              primary_key_pos != primary_key_wire.size()) {
            return MakeUnexpected(MakeError(ErrorCode::kClientProtocolError, "Malformed SEARCH primary key"));
          }
          resp.results.emplace_back(std::move(primary_key), std::string(line.substr(tab_pos + 1)));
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
      // sort_column is an identifier sent without escaping on the wire.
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
      cmd << " SORT " << SortColumnToWire(options.sort_column) << (options.sort_desc ? " DESC" : " ASC");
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
    const ClientConfig& config = connection_.config();
    const uint32_t completion_timeout_ms =
        config.dump_save_timeout_ms == 0 ? config.timeout_ms : config.dump_save_timeout_ms;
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
  ClientConnection connection_;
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
