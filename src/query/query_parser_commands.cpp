/**
 * @file query_parser_commands.cpp
 * @brief Query parser command implementations (SEARCH, COUNT, GET)
 */

#include <string>
#include <vector>

#include "query/query_parser.h"
#include "query/query_parser_internal.h"
#include "utils/string_utils.h"

namespace mygramdb::query {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

using internal::EqualsIgnoreCase;
using internal::IsClauseKeyword;

using mygram::utils::ToUpper;

static bool IsNonExpressionClauseKeyword(const std::string& token) {
  return token == "FILTER" || token == "SORT" || token == "LIMIT" || token == "OFFSET" || token == "HIGHLIGHT" ||
         token == "FUZZY" || token == "FACET";
}

std::string QueryParser::QuoteSearchLiteral(std::string_view text) {
  std::string escaped;
  escaped.reserve(text.size() + 2);
  escaped.push_back('"');
  for (char c : text) {
    if (c == '\\' || c == '"') {
      escaped.push_back('\\');
    }
    escaped.push_back(c);
  }
  escaped.push_back('"');
  return escaped;
}

static std::string SearchTokenForFlatExpression(const std::string& token) {
  return token;
}

static std::string SearchTokenForSemanticExpression(const std::string& token, bool was_quoted) {
  return was_quoted ? QueryParser::QuoteSearchLiteral(token) : SearchTokenForFlatExpression(token);
}

/**
 * @brief Extract search text tokens from a command's token list
 *
 * Shared logic for ParseSearch, ParseCount, and ParseFacet:
 * 1. Multi-table comma detection (error if found)
 * 2. Parentheses balance check
 * 3. Search token accumulation with IsClauseKeyword stop, ORDER deprecation detection
 * 4. Space-aware token joining (handling parentheses)
 * 5. Empty search text check
 *
 * @param tokens Full token list
 * @param start_pos Position to start consuming search text (after command + table)
 * @param[out] query Query object to populate search_text
 * @param command_name Name of the command for error messages (e.g., "SEARCH", "COUNT")
 * @param[out] error_msg Output error message on failure
 * @return Position after search text extraction on success, or empty on error
 */
static mygram::utils::Expected<size_t, mygram::utils::Error> ParseSearchTextTokens(
    const std::vector<std::string>& tokens, const std::vector<bool>& token_was_quoted, size_t start_pos, Query& query,
    const std::string& command_name, std::string& error_msg, bool require_search_text = true) {
  // Check for comma-separated table names (SQL-style multi-table syntax)
  if (query.table.find(',') != std::string::npos || (tokens.size() > start_pos && tokens[start_pos] == ",")) {
    error_msg =
        "Multiple tables not supported. Hint: MygramDB searches a single table at a time. Use separate queries "
        "for multiple tables.";
    query.type = QueryType::UNKNOWN;
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kQuerySyntaxError, error_msg));
  }

  // Top-level OR and parenthesized operands are boolean expression syntax
  // handled by QueryASTParser. Preserve legacy flat AND/NOT clauses unless the
  // expression contains a top-level OR, or a top-level boolean operator whose
  // operand is a parenthesis group (e.g. "alpha AND (xqz OR jkv)"). A group can
  // never be a legacy clause term, so such an expression must be kept whole as
  // search text for the AST parser instead of being split into clauses. A group
  // that leads the expression with only simple trailing clauses (e.g.
  // "(a OR b) AND c") stays on the legacy path so "c" remains an AND term.
  bool has_top_level_or = false;
  bool has_grouped_operand = false;
  {
    int scan_paren_depth = 0;
    bool seen_top_level_operator = false;
    for (size_t i = start_pos; i < tokens.size(); ++i) {
      if (i < token_was_quoted.size() && token_was_quoted[i]) {
        continue;
      }
      const std::string upper = ToUpper(tokens[i]);
      auto [open, close] = detail::CountParensInToken(tokens[i]);
      // A token that begins with a parenthesis opens a group; one that merely
      // contains a parenthesis, such as "main()", is an ordinary term.
      if (scan_paren_depth == 0 && tokens[i].front() == '(' && seen_top_level_operator) {
        has_grouped_operand = true;
      }
      scan_paren_depth += open - close;
      if (scan_paren_depth == 0 && IsNonExpressionClauseKeyword(upper)) {
        break;
      }
      if (scan_paren_depth == 0 && EqualsIgnoreCase(tokens[i], "ORDER")) {
        break;
      }
      if (scan_paren_depth == 0 && upper == "OR") {
        has_top_level_or = true;
        break;
      }
      if (scan_paren_depth == 0 && (upper == "AND" || upper == "NOT")) {
        seen_top_level_operator = true;
      }
    }
  }
  const bool starts_with_unary_not = start_pos < tokens.size() &&
                                     !(start_pos < token_was_quoted.size() && token_was_quoted[start_pos]) &&
                                     EqualsIgnoreCase(tokens[start_pos], "NOT");
  const bool is_boolean_expression = has_top_level_or || has_grouped_operand || starts_with_unary_not;

  // Extract search text: consume tokens until we hit a command clause keyword.
  // Handle parentheses by tracking nesting level - but respect quoted strings.
  size_t pos = start_pos;
  std::vector<std::string> search_tokens;
  int paren_depth = 0;

  while (pos < tokens.size()) {
    const std::string& token = tokens[pos];
    const bool was_quoted = pos < token_was_quoted.size() && token_was_quoted[pos];

    // Track parentheses depth (respecting quotes)
    auto [open, close] = was_quoted ? std::pair<int, int>{0, 0} : detail::CountParensInToken(token);
    paren_depth += open - close;
    if (paren_depth < 0) {
      error_msg = "Unmatched closing parenthesis";
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kQuerySyntaxError, error_msg));
    }

    const std::string upper_token = ToUpper(token);

    // Check if this is a clause keyword (only when not inside parentheses).
    if (!was_quoted && paren_depth == 0 &&
        (IsNonExpressionClauseKeyword(upper_token) || (!is_boolean_expression && IsClauseKeyword(upper_token)))) {
      break;  // Stop consuming search text
    }

    // Special check for deprecated ORDER keyword - provide helpful error
    if (!was_quoted && paren_depth == 0 && EqualsIgnoreCase(token, "ORDER")) {
      error_msg = "ORDER BY is not supported. Use SORT instead.";
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kQuerySyntaxError, error_msg));
    }

    search_tokens.push_back(token);
    pos++;
  }

  if (paren_depth > 0) {
    error_msg = "Unclosed parenthesis";
    query.type = QueryType::UNKNOWN;
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kQuerySyntaxError, error_msg));
  }

  if (search_tokens.empty() && !require_search_text) {
    return pos;
  }

  if (search_tokens.empty()) {
    error_msg = command_name + " requires search text";
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kQuerySyntaxError, error_msg));
  }

  // Join search tokens with spaces to form complete search expression
  const size_t search_token_offset = start_pos;
  query.search_text = SearchTokenForFlatExpression(search_tokens[0]);
  query.search_expression = SearchTokenForSemanticExpression(
      search_tokens[0], search_token_offset < token_was_quoted.size() && token_was_quoted[search_token_offset]);
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  for (size_t i = 1; i < search_tokens.size(); ++i) {  // 1: Start from second token
    const std::string& token = search_tokens[i];
    const size_t original_pos = search_token_offset + i;
    const auto token_quoted = [&](size_t index) { return index < token_was_quoted.size() && token_was_quoted[index]; };
    // Don't add space before closing parentheses or after opening parentheses.
    // Only parentheses that take part in the expression grammar qualify: a
    // parenthesis inside a quoted token is literal phrase text, so eliding the
    // space would search for text the user never typed.
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
    bool prev_ends_with_open_paren = !token_quoted(original_pos - 1) && !search_tokens[i - 1].empty() &&
                                     search_tokens[i - 1].back() == '(';  // 1: Check previous token
    bool current_starts_with_close_paren = !token_quoted(original_pos) && !token.empty() && token[0] == ')';

    if (!prev_ends_with_open_paren && !current_starts_with_close_paren) {
      query.search_text += " ";
      query.search_expression += " ";
    }
    query.search_text += SearchTokenForFlatExpression(token);
    query.search_expression += SearchTokenForSemanticExpression(
        token, original_pos < token_was_quoted.size() && token_was_quoted[original_pos]);
  }

  // Check for empty search text (e.g., empty quoted strings)
  // After tokenization, empty quoted strings become empty string tokens
  bool is_empty = true;
  for (const auto& token : search_tokens) {
    if (!token.empty()) {
      is_empty = false;
      break;
    }
  }

  if (is_empty) {
    error_msg = command_name + " requires non-empty search text";
    query.type = QueryType::UNKNOWN;
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kQuerySyntaxError, error_msg));
  }

  return pos;
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::RequireTableName(
    const std::vector<std::string>& tokens, std::string_view command) {
  if (tokens.size() < 2) {  // 2: command + table
    SetError(std::string(command) + " requires a table name");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::SetTableName(const std::string& name, Query& query) {
  if (name.empty()) {
    SetError("Table not found: ");
    return MakeUnexpected(MakeError(ErrorCode::kTableNotFound, error_));
  }
  query.table = name;
  return {};
}

mygram::utils::Expected<void, mygram::utils::Error> QueryParser::ValidateTextlessClauses(const Query& query) {
  if (!query.search_text.empty() || !query.and_terms.empty()) {
    return {};
  }
  if (query.highlight.has_value()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "HIGHLIGHT requires search text"));
  }
  if (query.fuzzy_max_distance.has_value()) {
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, "FUZZY requires search text"));
  }
  if (query.order_by.has_value() && query.order_by->IsScoreSort()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "SORT _score requires search text"));
  }
  return {};
}

mygram::utils::Expected<Query, mygram::utils::Error> QueryParser::ParseSearch(const std::vector<std::string>& tokens) {
  Query query;
  query.type = QueryType::SEARCH;

  // SEARCH <table> [<text>] [AND ...] [NOT ...] [FILTER ...] [SORT ...] [LIMIT n] [OFFSET n]
  if (auto result = RequireTableName(tokens, "SEARCH"); !result) {
    return MakeUnexpected(result.error());
  }

  if (auto result = SetTableName(tokens[1], query); !result) {
    return MakeUnexpected(result.error());
  }

  // Extract search text using shared helper; omitting it selects every indexed row.
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  auto search_result = ParseSearchTextTokens(tokens, token_was_quoted_, 2, query, "SEARCH", error_,
                                             /*require_search_text=*/false);  // 2: after SEARCH + table
  if (!search_result.has_value()) {
    SetError(error_);
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  size_t pos = search_result.value();

  // Parse optional clauses. Every keyword check is guarded by !IsQuotedToken:
  // a quoted token is a literal search term even when its text matches a
  // keyword, and must fall through to the "unknown keyword" error below
  // rather than being dispatched as that clause.
  while (pos < tokens.size()) {
    if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "AND")) {
      auto result = ParseAnd(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "NOT")) {
      auto result = ParseNot(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "FILTER")) {
      auto result = ParseFilters(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "ORDER")) {
      // ORDER BY is deprecated, guide users to use SORT
      SetError("ORDER BY is not supported. Use SORT instead. Example: SEARCH table text SORT column DESC");
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "SORT")) {
      auto result = ParseSort(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "LIMIT")) {
      auto result = ParseLimit(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "OFFSET")) {
      auto result = ParseOffset(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "HIGHLIGHT")) {
      auto result = ParseHighlight(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "FUZZY")) {
      auto result = ParseFuzzy(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else {
      SetError("Unknown keyword: " + tokens[pos]);
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
    }
  }

  if (auto result = ValidateTextlessClauses(query); !result) {
    SetError(result.error().message());
    query.type = QueryType::UNKNOWN;
    return MakeUnexpected(result.error());
  }

  // Validate term counts
  if (query.and_terms.size() > kMaxTermCount) {
    SetError("Too many AND terms (max " + std::to_string(kMaxTermCount) + ")");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (query.not_terms.size() > kMaxTermCount) {
    SetError("Too many NOT terms (max " + std::to_string(kMaxTermCount) + ")");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (auto result = ValidateFilterCount(query.filters.size()); !result) {
    SetError(result.error().message());
    return MakeUnexpected(result.error());
  }

  // Validate limit
  if (auto result = ValidateLimitUpperBound(query.limit); !result) {
    SetError(result.error().message());
    query.type = QueryType::UNKNOWN;
    return MakeUnexpected(result.error());
  }

  {
    auto result = ValidateQueryLength(query);
    if (!result) {
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(result.error());
    }
  }

  return query;
}

mygram::utils::Expected<Query, mygram::utils::Error> QueryParser::ParseCount(const std::vector<std::string>& tokens) {
  Query query;
  query.type = QueryType::COUNT;

  // COUNT <table> [<text>] [AND ...] [NOT ...] [FILTER ...]
  if (auto result = RequireTableName(tokens, "COUNT"); !result) {
    return MakeUnexpected(result.error());
  }

  if (auto result = SetTableName(tokens[1], query); !result) {
    return MakeUnexpected(result.error());
  }

  // Extract search text using shared helper; omitting it selects every indexed row.
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  auto search_result = ParseSearchTextTokens(tokens, token_was_quoted_, 2, query, "COUNT", error_,
                                             /*require_search_text=*/false);  // 2: after COUNT + table
  if (!search_result.has_value()) {
    SetError(error_);
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  size_t pos = search_result.value();

  // Parse optional clauses. See ParseSearch: every keyword check is guarded
  // by !IsQuotedToken so a quoted literal term never dispatches as a clause.
  while (pos < tokens.size()) {
    if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "AND")) {
      auto result = ParseAnd(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "NOT")) {
      auto result = ParseNot(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "FILTER")) {
      auto result = ParseFilters(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "ORDER")) {
      SetError("ORDER BY is not supported. Use SORT instead (note: COUNT does not support sorting).");
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "SORT")) {
      SetError("COUNT does not support SORT clause. Use SEARCH if you need sorted results.");
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
    } else {
      SetError("COUNT only supports AND, NOT and FILTER clauses");
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
    }
  }

  // Validate term counts
  if (query.and_terms.size() > kMaxTermCount) {
    SetError("Too many AND terms (max " + std::to_string(kMaxTermCount) + ")");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (query.not_terms.size() > kMaxTermCount) {
    SetError("Too many NOT terms (max " + std::to_string(kMaxTermCount) + ")");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (auto result = ValidateFilterCount(query.filters.size()); !result) {
    SetError(result.error().message());
    return MakeUnexpected(result.error());
  }

  {
    auto result = ValidateQueryLength(query);
    if (!result) {
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(result.error());
    }
  }

  return query;
}

mygram::utils::Expected<Query, mygram::utils::Error> QueryParser::ParseGet(const std::vector<std::string>& tokens) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  Query query;
  query.type = QueryType::GET;

  // GET <table> <primary_key>
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
  if (tokens.size() != 3) {  // 3: GET + table + primary_key (exact)
    SetError("GET requires table and primary_key");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }

  if (auto result = SetTableName(tokens[1], query); !result) {
    return MakeUnexpected(result.error());
  }
  query.primary_key = tokens[2];

  return query;
}

mygram::utils::Expected<Query, mygram::utils::Error> QueryParser::ParseFacet(const std::vector<std::string>& tokens,
                                                                             size_t& pos) {
  Query query;
  query.type = QueryType::FACET;

  // Require table name
  if (pos >= tokens.size()) {
    SetError("FACET requires table name");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (auto result = SetTableName(tokens[pos++], query); !result) {
    return MakeUnexpected(result.error());
  }

  // Require column name
  if (pos >= tokens.size()) {
    SetError("FACET requires column name");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  query.facet_column = tokens[pos++];

  if (!IsSafeColumnName(query.facet_column)) {
    SetError("Invalid facet column");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }

  auto search_result = ParseSearchTextTokens(tokens, token_was_quoted_, pos, query, "FACET", error_, false);
  if (!search_result.has_value()) {
    SetError(error_);
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  pos = search_result.value();

  // Parse optional clauses (AND, NOT, FILTER, LIMIT, OFFSET). See ParseSearch:
  // every keyword check is guarded by !IsQuotedToken so a quoted literal
  // term never dispatches as a clause.
  while (pos < tokens.size()) {
    if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "AND")) {
      auto result = ParseAnd(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "NOT")) {
      auto result = ParseNot(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "FILTER")) {
      auto result = ParseFilters(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "LIMIT")) {
      auto result = ParseLimit(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else if (!IsQuotedToken(pos) && EqualsIgnoreCase(tokens[pos], "OFFSET")) {
      auto result = ParseOffset(tokens, pos, query);
      if (!result) {
        query.type = QueryType::UNKNOWN;
        return MakeUnexpected(result.error());
      }
    } else {
      SetError("FACET: Unknown clause: " + tokens[pos]);
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
    }
  }

  // Validate term counts
  if (query.and_terms.size() > kMaxTermCount) {
    SetError("Too many AND terms (max " + std::to_string(kMaxTermCount) + ")");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (query.not_terms.size() > kMaxTermCount) {
    SetError("Too many NOT terms (max " + std::to_string(kMaxTermCount) + ")");
    return MakeUnexpected(MakeError(ErrorCode::kQuerySyntaxError, error_));
  }
  if (auto result = ValidateFilterCount(query.filters.size()); !result) {
    SetError(result.error().message());
    return MakeUnexpected(result.error());
  }

  // Keep FACET LIMIT bounded the same way as SEARCH and the HTTP API.
  if (auto result = ValidateLimitUpperBound(query.limit); !result) {
    SetError(result.error().message());
    query.type = QueryType::UNKNOWN;
    return MakeUnexpected(result.error());
  }

  {
    auto result = ValidateQueryLength(query);
    if (!result) {
      query.type = QueryType::UNKNOWN;
      return MakeUnexpected(result.error());
    }
  }

  return query;
}

}  // namespace mygramdb::query
