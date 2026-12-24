/**
 * @file http_query_request.cpp
 * @brief Conversion of HTTP request bodies to queries
 */

#include "server/http_query_request.h"

#include <limits>
#include <optional>
#include <sstream>
#include <utility>

using json = nlohmann::json;

namespace mygramdb::server {

namespace {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

}  // namespace

Expected<bool, Error> ParseHttpQueryMode(const json& body) {
  if (!body.contains("mode")) {
    return false;
  }
  if (!body["mode"].is_string()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'mode' must be a string"));
  }
  const std::string mode = body["mode"].get<std::string>();
  if (mode == "literal") {
    return false;
  }
  if (mode == "boolean") {
    return true;
  }
  return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'mode' must be either 'literal' or 'boolean'"));
}

namespace {

// Deepest array/object nesting a request body may carry. Request schemas are
// at most three levels deep; the bound only has to stop a body that spends its
// whole byte budget on brackets.
constexpr size_t kMaxJsonBodyNestingDepth = 32;

// Whether the document nests arrays/objects deeper than `max_depth`. Scans the
// text once without materializing anything, so a rejected body costs no more
// than its length.
bool ExceedsJsonNestingDepth(std::string_view text, size_t max_depth) {
  size_t depth = 0;
  bool in_string = false;
  bool escaped = false;
  for (const char character : text) {
    if (in_string) {
      if (escaped) {
        escaped = false;
      } else if (character == '\\') {
        escaped = true;
      } else if (character == '"') {
        in_string = false;
      }
      continue;
    }
    if (character == '"') {
      in_string = true;
    } else if (character == '[' || character == '{') {
      if (++depth > max_depth) {
        return true;
      }
    } else if ((character == ']' || character == '}') && depth > 0) {
      --depth;
    }
  }
  return false;
}

}  // namespace

// Parse a request body, which every JSON route requires to be an object.
// Over-nested documents are refused before they are built.
Expected<json, Error> ParseHttpJsonBody(const std::string& text) {
  if (ExceedsJsonNestingDepth(text, kMaxJsonBodyNestingDepth)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kQuerySyntaxError,
                  "Invalid JSON: nesting exceeds " + std::to_string(kMaxJsonBodyNestingDepth) + " levels"));
  }
  json body;
  try {
    body = json::parse(text);
  } catch (const json::parse_error& error) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Invalid JSON: " + std::string(error.what())));
  }
  if (!body.is_object()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Request body must be a JSON object"));
  }
  return body;
}

// Build a query through QueryParser, the single path every HTTP search, count
// and facet request takes, so table, search text and expression resolve exactly
// as the TCP command for the same input would. Table and literal text are
// quoted, so no character in either can split into extra tokens. Boolean
// expressions are handed over unquoted; clauses a body field already owns
// (FILTER, SORT, LIMIT, ...) are refused inside them.
Expected<query::Query, Error> ParseHttpQuery(std::string_view command, const std::string& table_key,
                                             const std::string& facet_column, const std::string& text,
                                             bool boolean_mode, size_t max_query_length) {
  std::string line(command);
  line += ' ';
  line += query::QueryParser::QuoteSearchLiteral(table_key);
  if (!facet_column.empty()) {
    line += ' ';
    line += facet_column;
  }
  if (!text.empty()) {
    line += ' ';
    line += boolean_mode ? text : query::QueryParser::QuoteSearchLiteral(text);
  }

  query::QueryParser parser;
  parser.SetMaxQueryLength(max_query_length);
  auto parsed = parser.Parse(line);
  if (!parsed) {
    return parsed;
  }
  const query::Query& result = *parsed;
  if (boolean_mode &&
      (!result.filters.empty() || result.order_by.has_value() || result.limit_explicit || result.offset_explicit ||
       result.highlight.has_value() || result.fuzzy_max_distance.has_value())) {
    return MakeUnexpected(
        MakeError(ErrorCode::kQuerySyntaxError,
                  "Field 'q' must hold only a search expression; use the request fields for filters, sort and "
                  "pagination"));
  }
  return parsed;
}

namespace {

/**
 * @brief Convert a JSON filter value to its string representation.
 *
 * Handles string, integer, float, and boolean types with appropriate coercion.
 * Returns std::nullopt if the value type is unsupported.
 */
std::optional<std::string> JsonFilterValueToString(const json& val) {
  if (val.is_string()) {
    return val.get<std::string>();
  }
  // Unsigned must be checked ahead of the general integer case: a BIGINT
  // UNSIGNED value above INT64_MAX round-trips through get<int64_t>() and
  // comes out negative.
  if (val.is_number_unsigned()) {
    return std::to_string(val.get<uint64_t>());
  }
  if (val.is_number_integer()) {
    return std::to_string(val.get<int64_t>());
  }
  if (val.is_number_float()) {
    return val.dump();
  }
  if (val.is_boolean()) {
    return val.get<bool>() ? "1" : "0";
  }
  return std::nullopt;
}

}  // namespace

/// @brief Read a JSON integer as int64_t. A value above INT64_MAX saturates, so
/// a range check sees it as too large rather than as negative.
int64_t JsonIntegerSaturated(const json& value) {
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  if (value.is_number_unsigned() && value.get<uint64_t>() > static_cast<uint64_t>(kMax)) {
    return kMax;
  }
  return value.get<int64_t>();
}

/**
 * @brief Parse filter conditions from a JSON "filters" object into a query
 *
 * Supports two formats:
 * - Format 1: {"col": "value"} or {"col": 123} - defaults to EQ operator
 * - Format 2: {"col": {"op": "GT", "value": "10"}} - full operator support;
 *   any object with "op" or "value". IS NULL / IS NOT NULL take no "value".
 *
 * @param filters_json The JSON object containing filter definitions
 * @param query The query to populate with parsed filter conditions
 * @return Success, or a typed query error
 */
Expected<void, Error> ParseFiltersFromJson(const json& filters_json, query::Query& query) {
  query.filters.clear();
  if (auto result = query::QueryParser::ValidateFilterCount(filters_json.size()); !result) {
    return MakeUnexpected(result.error());
  }

  for (const auto& [key, val] : filters_json.items()) {
    // The column is checked before the value is read so a malformed condition
    // on an unknown column still names the column as the fault.
    if (!query::QueryParser::IsSafeColumnName(key)) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "Invalid filter column"));
    }

    query::FilterCondition filter;
    filter.column = key;

    const auto op_it = val.is_object() ? val.find("op") : val.end();
    const auto value_it = val.is_object() ? val.find("value") : val.end();
    if (op_it != val.end() || value_it != val.end()) {
      // Format 2: full operator support
      std::string op_str = "EQ";
      if (op_it != val.end()) {
        if (!op_it->is_string()) {
          return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "Field 'op' must be a string"));
        }
        op_str = op_it->get<std::string>();
      }
      auto parsed_op = query::QueryParser::ParseFilterOp(op_str);
      if (!parsed_op.has_value()) {
        return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "Invalid filter operator: " + op_str));
      }
      filter.op = parsed_op.value();

      if (!query::FilterOpTakesValue(filter.op)) {
        if (value_it != val.end()) {
          return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter,
                                          "Filter operator " + std::string(query::FilterOpToString(filter.op)) +
                                              " does not take a value for column: " + key));
        }
      } else if (value_it == val.end()) {
        return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "Missing filter value for column: " + key));
      } else if (auto str_val = JsonFilterValueToString(*value_it); !str_val.has_value()) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQueryInvalidFilter, "Invalid filter value type for column: " + key));
      } else {
        filter.value = std::move(str_val.value());
      }
    } else {
      // Format 1: backward compatible (defaults to EQ)
      filter.op = query::FilterOp::EQ;
      auto str_val = JsonFilterValueToString(val);
      if (!str_val.has_value()) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQueryInvalidFilter, "Invalid filter value type for column: " + key));
      }
      filter.value = std::move(str_val.value());
    }

    if (auto validated = query::QueryParser::ValidateFilterCondition(filter); !validated) {
      return validated;
    }

    query.filters.push_back(std::move(filter));
  }
  return {};
}

Expected<void, Error> ParseSortFromJson(const json& sort_json, query::Query& query) {
  if (!sort_json.is_object()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "Field 'sort' must be an object"));
  }
  // An omitted column orders by the primary key, mirroring the TCP shorthand
  // `SORT ASC` / `SORT DESC`. A named column is resolved as the client wrote it.
  std::string column;
  if (sort_json.contains("column")) {
    if (!sort_json["column"].is_string()) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "Field 'sort.column' must be a string"));
    }
    column = sort_json["column"].get<std::string>();
    if (!query::QueryParser::IsSafeSortColumn(column)) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "Invalid sort column"));
    }
  }

  query::SortOrder order = query::SortOrder::DESC;
  if (sort_json.contains("order")) {
    if (!sort_json["order"].is_string()) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "Field 'sort.order' must be a string"));
    }
    std::string order_str = sort_json["order"].get<std::string>();
    const auto parsed_order = query::QueryParser::ParseSortOrder(order_str);
    if (!parsed_order.has_value()) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "Invalid sort order: " + order_str));
    }
    order = *parsed_order;
  }

  query.order_by = query::OrderByClause{std::move(column), order};
  return {};
}

namespace {

Expected<void, Error> ParseHighlightUint(const json& highlight_json, const char* field_name, uint32_t min_value,
                                         uint32_t max_value, uint32_t& out) {
  if (!highlight_json.contains(field_name)) {
    return {};
  }
  const auto& value = highlight_json[field_name];
  if (!value.is_number_unsigned() && !value.is_number_integer()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError,
                                    std::string("Field 'highlight.") + field_name + "' must be an integer"));
  }
  const int64_t parsed = JsonIntegerSaturated(value);
  if (parsed < static_cast<int64_t>(min_value) || parsed > static_cast<int64_t>(max_value)) {
    std::ostringstream oss;
    oss << "Field 'highlight." << field_name << "' must be between " << min_value << " and " << max_value;
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, oss.str()));
  }
  out = static_cast<uint32_t>(parsed);
  return {};
}

}  // namespace

Expected<void, Error> ParseHighlightFromJson(const json& highlight_json, query::Query& query) {
  if (!highlight_json.is_object()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'highlight' must be an object"));
  }

  query::HighlightOptions opts;
  if (highlight_json.contains("open_tag")) {
    if (!highlight_json["open_tag"].is_string()) {
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'highlight.open_tag' must be a string"));
    }
    opts.open_tag = highlight_json["open_tag"].get<std::string>();
    if (opts.open_tag.size() > query::QueryParser::kMaxHighlightTagLength) {
      return MakeUnexpected(
          MakeError(ErrorCode::kQuerySyntaxError, "Field 'highlight.open_tag' must be at most 256 bytes"));
    }
  }
  if (highlight_json.contains("close_tag")) {
    if (!highlight_json["close_tag"].is_string()) {
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'highlight.close_tag' must be a string"));
    }
    opts.close_tag = highlight_json["close_tag"].get<std::string>();
    if (opts.close_tag.size() > query::QueryParser::kMaxHighlightTagLength) {
      return MakeUnexpected(
          MakeError(ErrorCode::kQuerySyntaxError, "Field 'highlight.close_tag' must be at most 256 bytes"));
    }
  }

  if (auto result = ParseHighlightUint(highlight_json, "snippet_length", query::QueryParser::kMinSnippetLength,
                                       query::QueryParser::kMaxSnippetLength, opts.snippet_length);
      !result) {
    return result;
  }
  if (auto result = ParseHighlightUint(highlight_json, "max_fragments", query::QueryParser::kMinHighlightFragments,
                                       query::QueryParser::kMaxHighlightFragments, opts.max_fragments);
      !result) {
    return result;
  }

  query.highlight = std::move(opts);
  return {};
}

Expected<void, Error> ParseFuzzyFromJson(const json& fuzzy_json, query::Query& query) {
  if (!fuzzy_json.is_number_unsigned() && !fuzzy_json.is_number_integer()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'fuzzy' must be an integer"));
  }
  const int64_t distance = JsonIntegerSaturated(fuzzy_json);
  if (distance < static_cast<int64_t>(query::QueryParser::kMinFuzzyDistance) ||
      distance > static_cast<int64_t>(query::QueryParser::kMaxFuzzyDistance)) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Field 'fuzzy' must be 1 or 2"));
  }
  query.fuzzy_max_distance = static_cast<uint32_t>(distance);
  return {};
}

}  // namespace mygramdb::server
