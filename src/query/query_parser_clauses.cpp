/**
 * @file query_parser_clauses.cpp
 * @brief Query parser clause implementations (AND, NOT, FILTER, LIMIT, OFFSET, SORT)
 */

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "query/query_parser.h"
#include "query/query_parser_internal.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/numeric_parse.h"

namespace mygramdb::query {

using internal::EqualsIgnoreCase;
using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

namespace {

bool StartsWithFilterOperatorChar(const std::string& value) {
  if (value.empty()) {
    return false;
  }
  const char first = value.front();
  return first == '=' || first == '<' || first == '>' || first == '!';
}

mygram::utils::Expected<void, mygram::utils::Error> ValidateFilterValue(const std::string& value) {
  if (StartsWithFilterOperatorChar(value)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kQueryInvalidFilter, "FILTER value must not start with an operator character"));
  }
  return {};
}

}  // namespace

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseAnd(const std::vector<std::string>& tokens,
                                                                          size_t& pos, Query& query) {
  // AND <term>
  pos++;  // Skip "AND"

  if (pos >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "AND requires a term"));
  }

  // The client expression converter emits `AND NOT <term>` for exclusions.
  // Treat it as the equivalent standalone NOT clause rather than indexing the
  // keyword itself as a required term -- unless the token was quoted, which
  // means the client asked for the literal term "not", not the clause.
  if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "NOT")) {
    return ParseNot(tokens, pos, query);
  }

  query.and_terms.push_back(tokens[pos++]);
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseNot(const std::vector<std::string>& tokens,
                                                                          size_t& pos, Query& query) {
  // NOT <term>
  pos++;  // Skip "NOT"

  if (pos >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "NOT requires a term"));
  }

  query.not_terms.push_back(tokens[pos++]);
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseFilters(const std::vector<std::string>& tokens,
                                                                              size_t& pos, Query& query) {
  // FILTER <col> <op> <value>
  pos++;  // Skip "FILTER"

  FilterCondition filter;
  auto result = ParseFilterArguments(tokens, pos, filter);
  if (!result) {
    return result;
  }

  if (auto validated = ValidateFilterCondition(filter); !validated) {
    return validated;
  }

  query.filters.push_back(filter);
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseFilterArguments(
    const std::vector<std::string>& tokens, size_t& pos, FilterCondition& filter) {
  if (pos >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "FILTER requires column, operator, and value"));
  }

  // Yields false when the token is not a compound form, so the caller reads three tokens instead.
  const auto parse_compound_token =
      [&](const std::string& token) -> mygram::utils::Expected<bool, mygram::utils::Error> {
    std::string column_part;
    std::string op_part;
    std::string value_part;

    static const std::array<std::string, 7> kOperators = {">=", "<=", "!=", "<>", "=", ">", "<"};

    for (const auto& op_symbol : kOperators) {
      auto operator_pos = token.find(op_symbol);
      if (operator_pos != std::string::npos) {
        column_part = token.substr(0, operator_pos);
        value_part = token.substr(operator_pos + op_symbol.size());
        op_part = op_symbol;
        break;
      }
    }

    if (op_part.empty() || column_part.empty()) {
      return false;
    }

    auto filter_op = ParseFilterOp(op_part);
    if (!filter_op.has_value()) {
      return false;
    }

    filter.column = column_part;
    filter.op = filter_op.value();

    if (!value_part.empty()) {
      filter.value = value_part;
      if (auto result = ValidateFilterValue(filter.value); !result) {
        return MakeUnexpected(result.error());
      }
      ++pos;
      return true;
    }

    if (pos + 1 >= tokens.size()) {
      // Signal that we need value but it's missing — handled by caller
      return false;
    }

    filter.value = tokens[pos + 1];
    if (auto result = ValidateFilterValue(filter.value); !result) {
      return MakeUnexpected(result.error());
    }
    pos += 2;
    return true;
  };

  auto compound = parse_compound_token(tokens[pos]);
  if (!compound) {
    return MakeUnexpected(compound.error());
  }
  if (*compound) {
    return {};
  }

  // Fallback to standard "col op value" tokens
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  if (pos + 2 >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "FILTER requires column, operator, and value"));
  }

  filter.column = tokens[pos++];

  // IS NULL / IS NOT NULL: unquoted, whitespace-separated words only.
  if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "IS")) {
    const size_t is_pos = pos++;
    const auto is_word = [&](size_t index, std::string_view word) {
      return index < tokens.size() && !IsQuotedToken(index) && EqualsIgnoreCase(tokens[index], word);
    };
    if (is_word(pos, "NULL")) {
      filter.op = FilterOp::IS_NULL;
      pos += 1;
      return {};
    }
    if (is_word(pos, "NOT") && is_word(pos + 1, "NULL")) {
      filter.op = FilterOp::IS_NOT_NULL;
      pos += 2;
      return {};
    }
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "Invalid filter operator: " + tokens[is_pos]));
  }

  auto filter_op = ParseFilterOp(tokens[pos++]);
  // A single quoted "IS NULL" token is not the whitespace-separated form.
  if (!filter_op.has_value() || !FilterOpTakesValue(*filter_op)) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidFilter, "Invalid filter operator: " + tokens[pos - 1]));
  }
  filter.op = filter_op.value();

  filter.value = tokens[pos++];
  if (auto result = ValidateFilterValue(filter.value); !result) {
    return MakeUnexpected(result.error());
  }
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseLimit(const std::vector<std::string>& tokens,
                                                                            size_t& pos, Query& query) {
  // LIMIT <n> or LIMIT <offset>,<count>
  pos++;  // Skip "LIMIT"

  if (pos >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT requires a number or offset,count"));
  }

  if (query.limit_explicit) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT specified more than once"));
  }

  const std::string& limit_str = tokens[pos++];

  // Check for comma-separated format: LIMIT offset,count
  size_t comma_pos = limit_str.find(',');
  if (comma_pos != std::string::npos) {
    if (query.offset_explicit) {
      return MakeUnexpected(
          MakeError(ErrorCode::kQueryInvalidOffset, "OFFSET specified more than once (LIMIT offset,count + OFFSET)"));
    }

    // Parse LIMIT offset,count
    std::string offset_str = limit_str.substr(0, comma_pos);
    std::string count_str = limit_str.substr(comma_pos + 1);

    // Reject negative values
    if (!offset_str.empty() && offset_str[0] == '-') {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT offset must be non-negative"));
    }
    if (!count_str.empty() && count_str[0] == '-') {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT count must be positive"));
    }

    const auto offset_val = mygram::utils::ParseNumeric<uint32_t>(offset_str);
    if (!offset_val) {
      return MakeUnexpected(
          MakeError(ErrorCode::kQueryInvalidLimit, "Invalid LIMIT offset,count format: " + limit_str));
    }

    const auto count_val = mygram::utils::ParseNumeric<uint32_t>(count_str);
    if (!count_val) {
      return MakeUnexpected(
          MakeError(ErrorCode::kQueryInvalidLimit, "Invalid LIMIT offset,count format: " + limit_str));
    }

    if (*count_val == 0) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT count must be positive"));
    }

    query.offset = *offset_val;
    query.limit = *count_val;
    query.offset_explicit = true;
    query.limit_explicit = true;
  } else {
    // Parse LIMIT <n>
    // Reject negative values
    if (!limit_str.empty() && limit_str[0] == '-') {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT must be positive"));
    }

    const auto limit_val = mygram::utils::ParseNumeric<uint32_t>(limit_str);
    if (!limit_val) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "Invalid LIMIT value: " + limit_str));
    }

    if (*limit_val == 0) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidLimit, "LIMIT must be positive"));
    }

    query.limit = *limit_val;
    query.limit_explicit = true;  // Mark as explicitly specified
  }

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseOffset(const std::vector<std::string>& tokens,
                                                                             size_t& pos, Query& query) {
  // OFFSET <n>
  pos++;  // Skip "OFFSET"

  if (pos >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidOffset, "OFFSET requires a number"));
  }

  const std::string& offset_str = tokens[pos++];

  if (query.offset_explicit) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidOffset, "OFFSET specified more than once"));
  }

  // Reject negative values
  if (!offset_str.empty() && offset_str[0] == '-') {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidOffset, "OFFSET must be non-negative"));
  }

  const auto offset_val = mygram::utils::ParseNumeric<uint32_t>(offset_str);
  if (!offset_val) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidOffset, "Invalid OFFSET value: " + offset_str));
  }

  query.offset = *offset_val;
  query.offset_explicit = true;  // Mark as explicitly specified

  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseSort(const std::vector<std::string>& tokens,
                                                                           size_t& pos, Query& query) {
  // SORT [BY] <column> [ASC|DESC]
  // SORT ASC/DESC (shorthand for primary key)
  pos++;  // Skip "SORT"

  if (pos >= tokens.size()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "SORT requires a column name or ASC/DESC"));
  }

  if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "BY")) {
    pos++;
    if (pos >= tokens.size()) {
      return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "SORT BY requires a column name"));
    }
  }

  OrderByClause order_by;
  // A quoted ASC or DESC names a column.
  const auto sort_order_at = [&](size_t index) {
    return IsQuotedToken(index) ? std::nullopt : ParseSortOrder(tokens[index]);
  };

  // Check for shorthand: SORT ASC/DESC (primary key ordering)
  if (const auto shorthand_order = sort_order_at(pos); shorthand_order.has_value()) {
    // Shorthand for primary key ordering
    order_by.column = "";  // Empty = primary key
    order_by.order = *shorthand_order;
    pos++;
    query.order_by = order_by;
    return {};
  }

  // Normal case: SORT <column> [ASC|DESC]. Preserve original casing; execution resolves
  // configured/filter columns case-insensitively while keeping stored keys intact.
  order_by.column = tokens[pos++];

  // Check for comma in column name (multi-column sort attempt)
  if (order_by.column.find(',') != std::string::npos) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort,
                                    "Multiple column sorting is not supported. Sort by a single column only."));
  }

  if (!IsSafeSortColumn(order_by.column)) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "Invalid sort column"));
  }

  // Check for ASC/DESC (optional, default is DESC)
  if (pos < tokens.size()) {
    if (const auto explicit_order = sort_order_at(pos); explicit_order.has_value()) {
      order_by.order = *explicit_order;
      pos++;
    }
    // If not ASC or DESC, leave it for next clause to handle
  }

  // Check for multiple columns: SORT col1 ASC col2 DESC
  // After consuming column and optional ASC/DESC, if next token looks like a column name
  // (not a known keyword), it's likely a multi-column sort attempt
  if (pos < tokens.size()) {
    const auto& peek_token = tokens[pos];
    // If next token is not a known keyword, it might be a second column name
    if (IsQuotedToken(pos) || !internal::IsClauseKeyword(peek_token)) {
      return MakeUnexpected(MakeError(
          ErrorCode::kQueryInvalidSort,
          "Multiple column sorting is not supported. Hint: Sort by a single column only. Use application-level "
          "sorting for complex requirements."));
    }
  }

  query.order_by = order_by;
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseHighlight(const std::vector<std::string>& tokens,
                                                                                size_t& pos, Query& query) {
  // HIGHLIGHT [TAG <open> <close>] [SNIPPET_LEN <n>] [MAX_FRAGMENTS <n>]
  pos++;  // Skip "HIGHLIGHT"

  query::HighlightOptions opts;

  while (pos < tokens.size()) {
    const auto& keyword = tokens[pos];

    if (EqualsIgnoreCase(keyword, "TAG")) {
      // TAG <open> <close>
      // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
      if (pos + 2 >= tokens.size()) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQuerySyntaxError, "HIGHLIGHT TAG requires open and close tag arguments"));
      }
      pos++;
      opts.open_tag = tokens[pos++];
      opts.close_tag = tokens[pos++];
      if (opts.open_tag.size() > kMaxHighlightTagLength) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQuerySyntaxError,
                      "HIGHLIGHT TAG open tag must be at most " + std::to_string(kMaxHighlightTagLength) + " bytes"));
      }
      if (opts.close_tag.size() > kMaxHighlightTagLength) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQuerySyntaxError,
                      "HIGHLIGHT TAG close tag must be at most " + std::to_string(kMaxHighlightTagLength) + " bytes"));
      }
    } else if (EqualsIgnoreCase(keyword, "SNIPPET_LEN")) {
      // SNIPPET_LEN <n>
      if (pos + 1 >= tokens.size()) {
        return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "HIGHLIGHT SNIPPET_LEN requires a number"));
      }
      pos++;
      const std::string& val_str = tokens[pos++];
      const auto val = mygram::utils::ParseNumeric<uint32_t>(val_str);
      if (!val) {
        return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Invalid HIGHLIGHT SNIPPET_LEN value"));
      }
      if (*val < kMinSnippetLength || *val > kMaxSnippetLength) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQuerySyntaxError, "HIGHLIGHT SNIPPET_LEN must be between 1 and 10000"));
      }
      opts.snippet_length = *val;
    } else if (EqualsIgnoreCase(keyword, "MAX_FRAGMENTS")) {
      // MAX_FRAGMENTS <n>
      if (pos + 1 >= tokens.size()) {
        return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "HIGHLIGHT MAX_FRAGMENTS requires a number"));
      }
      pos++;
      const std::string& val_str = tokens[pos++];
      const auto val = mygram::utils::ParseNumeric<uint32_t>(val_str);
      if (!val) {
        return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "Invalid HIGHLIGHT MAX_FRAGMENTS value"));
      }
      if (*val < kMinHighlightFragments || *val > kMaxHighlightFragments) {
        return MakeUnexpected(
            MakeError(ErrorCode::kQuerySyntaxError, "HIGHLIGHT MAX_FRAGMENTS must be between 1 and 100"));
      }
      opts.max_fragments = *val;
    } else {
      // Not a HIGHLIGHT sub-option, stop consuming
      break;
    }
  }

  query.highlight = opts;
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ParseFuzzy(const std::vector<std::string>& tokens,
                                                                            size_t& pos, Query& query) {
  // FUZZY [distance]
  pos++;                      // Skip "FUZZY" (consistent with other ParseX methods)
  uint32_t max_distance = 1;  // Default

  // Check if next token is a number (optional distance parameter)
  if (pos < tokens.size() && !internal::IsClauseKeyword(tokens[pos])) {
    const auto& token = tokens[pos];
    const auto val = mygram::utils::ParseNumeric<uint32_t>(token);
    if (val) {
      // Successfully parsed as number — validate range
      if (*val < kMinFuzzyDistance || *val > kMaxFuzzyDistance) {
        return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "FUZZY distance must be 1 or 2, got: " + token));
      }
      max_distance = *val;
      ++pos;
    } else {
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "FUZZY distance must be 1 or 2, got: " + token));
    }
  }

  query.fuzzy_max_distance = max_distance;
  return {};
}

std::optional<FilterOp> QueryParser::ParseFilterOp(std::string_view op_str) {
  if (op_str == "=" || op_str == "==" || EqualsIgnoreCase(op_str, "EQ")) {
    return FilterOp::EQ;
  }
  if (op_str == "!=" || op_str == "<>" || EqualsIgnoreCase(op_str, "NE")) {
    return FilterOp::NE;
  }
  if (op_str == ">" || EqualsIgnoreCase(op_str, "GT")) {
    return FilterOp::GT;
  }
  // UTF-8 ≥ (U+2265): \xe2\x89\xa5
  if (op_str == ">=" || op_str == "\xe2\x89\xa5" || EqualsIgnoreCase(op_str, "GTE")) {
    return FilterOp::GTE;
  }
  if (op_str == "<" || EqualsIgnoreCase(op_str, "LT")) {
    return FilterOp::LT;
  }
  // UTF-8 ≤ (U+2264): \xe2\x89\xa4
  if (op_str == "<=" || op_str == "\xe2\x89\xa4" || EqualsIgnoreCase(op_str, "LTE")) {
    return FilterOp::LTE;
  }
  // Exactly one ASCII space between the words, none around them.
  if (EqualsIgnoreCase(op_str, "IS NULL")) {
    return FilterOp::IS_NULL;
  }
  if (EqualsIgnoreCase(op_str, "IS NOT NULL")) {
    return FilterOp::IS_NOT_NULL;
  }

  return std::nullopt;
}

}  // namespace mygramdb::query
