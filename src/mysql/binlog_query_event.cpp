/**
 * @file binlog_query_event.cpp
 * @brief QUERY_EVENT text: lexing modes, transaction boundaries and DDL matching
 */

#include "mysql/binlog_event_parser.h"

#ifdef USE_MYSQL

#include <algorithm>
#include <array>
#include <string_view>
#include <utility>

#include "mybinlog/query_event.h"
#include "mysql/ddl_classifier.h"

// NOLINTBEGIN(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

namespace mygramdb::mysql {

namespace {

/// sql_mode bits in the QUERY_EVENT status variable; both servers use the same positions.
/// MySQL sql/system_variables.h, MariaDB sql/sql_class.h.
constexpr uint64_t kSqlModeAnsiQuotes = 1ULL << 2;
constexpr uint64_t kSqlModeNoBackslashEscapes = 1ULL << 20;

}  // namespace

std::optional<QueryEventData> BinlogEventParser::ExtractQueryString(const unsigned char* buffer, unsigned long length) {
  BinlogFrame frame;
  if (ReadFrame(buffer, length, &frame) != mybinlog::Status::kOk) {
    return {};
  }

  // A status variable that cannot be read ends the walk, as an unknown code
  // does: the statement is still read, under an unknown mode.
  mybinlog::QueryEvent event;
  const mybinlog::Status status = mybinlog::ParseQueryEventWithPolicy(frame.header, frame.body, frame.body_size, &event,
                                                                      mybinlog::StatusVarPolicy::kStopAtMalformed);
  if (status != mybinlog::Status::kOk || event.query.empty()) {
    return {};
  }

  QueryEventData data{std::move(event.schema), std::move(event.query), QueryLexOptions{}, false};
  if (event.has_sql_mode) {
    data.lex_options =
        QueryLexOptions{(event.sql_mode & kSqlModeAnsiQuotes) != 0, (event.sql_mode & kSqlModeNoBackslashEscapes) != 0};
    data.sql_mode_known = true;
  } else {
    // A walk that ends with no mode variable at all reads as the default mode.
    data.sql_mode_known = event.status_vars_complete;
  }
  return data;
}

BinlogEventParser::QueryTransactionBoundary BinlogEventParser::ClassifyQueryTransactionBoundary(
    std::string_view query, QueryLexOptions lex_options) {
  const auto statements = ClassifyQueryEvent(query, lex_options);
  if (statements.empty()) {
    return QueryTransactionBoundary::kNone;
  }
  switch (statements.front().transaction) {
    case TransactionControl::kXa:
      // XA PREPARE is logged as a separate transaction group and may later be
      // rolled back. The current materializer has no prepared-state staging,
      // so every XA form is rejected by the reader before any row event can be
      // published.
      return QueryTransactionBoundary::kUnsupportedXa;
    case TransactionControl::kBegin:
      return QueryTransactionBoundary::kBegin;
    case TransactionControl::kEnd:
      return QueryTransactionBoundary::kEnd;
    case TransactionControl::kNone:
      return QueryTransactionBoundary::kNone;
  }
  return QueryTransactionBoundary::kNone;
}

std::vector<QueryLexOptions> BinlogEventParser::LexModes(const QueryEventData& query) {
  if (query.sql_mode_known) {
    return {query.lex_options};
  }
  return {QueryLexOptions{false, false}, QueryLexOptions{true, false}, QueryLexOptions{false, true},
          QueryLexOptions{true, true}};
}

BinlogEventParser::QueryTransactionBoundary BinlogEventParser::ClassifyQueryTransactionBoundary(
    const QueryEventData& query) {
  QueryTransactionBoundary result = QueryTransactionBoundary::kNone;
  for (const QueryLexOptions& mode : LexModes(query)) {
    const auto boundary = ClassifyQueryTransactionBoundary(query.query, mode);
    // kUnsupportedXa > kBegin > kEnd > kNone
    const auto rank = [](QueryTransactionBoundary value) {
      switch (value) {
        case QueryTransactionBoundary::kUnsupportedXa:
          return 3;
        case QueryTransactionBoundary::kBegin:
          return 2;
        case QueryTransactionBoundary::kEnd:
          return 1;
        case QueryTransactionBoundary::kNone:
          return 0;
      }
      return 0;
    };
    if (rank(boundary) > rank(result)) {
      result = boundary;
    }
  }
  return result;
}

bool BinlogEventParser::IsRollbackQuery(const QueryEventData& query) {
  const auto modes = LexModes(query);
  return std::any_of(modes.begin(), modes.end(), [&](const QueryLexOptions& mode) {
    const auto statements = ClassifyQueryEvent(query.query, mode);
    return std::any_of(statements.begin(), statements.end(),
                       [](const DdlStatement& statement) { return statement.verb == "ROLLBACK"; });
  });
}

bool BinlogEventParser::IsSafeIgnoredQuery(const QueryEventData& query,
                                           const std::vector<std::string>& ignored_prefixes) {
  const auto modes = LexModes(query);
  return std::all_of(modes.begin(), modes.end(), [&](const QueryLexOptions& mode) {
    return IsSafeIgnoredQuery(query.query, ignored_prefixes, mode);
  });
}

bool BinlogEventParser::IsSafeIgnoredQuery(std::string_view query, const std::vector<std::string>& ignored_prefixes,
                                           QueryLexOptions lex_options) {
  std::vector<std::vector<SqlToken>> prefixes;
  for (const auto& prefix : ignored_prefixes) {
    auto lexed = LexQueryStatements(prefix, lex_options);
    if (lexed.size() == 1) {
      prefixes.push_back(std::move(lexed.front()));
    }
  }

  for (const auto& tokens : LexQueryStatements(query, lex_options)) {
    if (std::any_of(prefixes.begin(), prefixes.end(),
                    [&tokens](const auto& prefix) { return StartsWithStatementPrefix(tokens, prefix); })) {
      continue;
    }
    const DdlStatement statement = ClassifyStatement(tokens);
    // A table DDL whose names cannot be read may name a configured table.
    if (statement.malformed) {
      return false;
    }
    // Only verbs that cannot change rows without row events are safe; anything
    // else (DML, WITH, SELECT or DO of a data-changing function, CALL) fails
    // closed. Configured-table and configured-schema DDL was emitted above this point.
    const std::string& verb = statement.verb;
    if (verb == "FLUSH") {
      if (statement.object != "PRIVILEGES") {
        return false;
      }
      continue;
    }
    // MariaDB SET STATEMENT ... FOR runs the statement that follows.
    if (verb == "SET") {
      if (statement.object == "STATEMENT") {
        return false;
      }
      continue;
    }
    static constexpr std::array<std::string_view, 17> kDataNeutralVerbs = {
        "ALTER",   "ANALYZE", "BEGIN",  "COMMIT",   "CREATE",    "DROP",  "GRANT",    "INSTALL",  "OPTIMIZE",
        "RELEASE", "RENAME",  "REVOKE", "ROLLBACK", "SAVEPOINT", "START", "TRUNCATE", "UNINSTALL"};
    if (std::find(kDataNeutralVerbs.begin(), kDataNeutralVerbs.end(), verb) == kDataNeutralVerbs.end()) {
      return false;
    }
  }
  return true;
}

DDLType BinlogEvent::ClassifyDDL(const std::string& query, const config::TableConfig& table,
                                 QueryLexOptions lex_options, bool names_case_insensitive) {
  return FindConfiguredTableDDL(ClassifyQueryEvent(query, lex_options), table.database, table, names_case_insensitive)
      .value_or(DDLType::kUnknown);
}

bool BinlogEventParser::IsTableAffectingDDL(const std::string& query, const std::string& table_name,
                                            QueryLexOptions lex_options, bool names_case_insensitive) {
  config::TableConfig table_config;
  table_config.name = table_name;
  return FindConfiguredTableDDL(ClassifyQueryEvent(query, lex_options), "", table_config, names_case_insensitive)
      .has_value();
}

}  // namespace mygramdb::mysql

// NOLINTEND(cppcoreguidelines-pro-*,cppcoreguidelines-avoid-*,readability-magic-numbers)

#endif  // USE_MYSQL
