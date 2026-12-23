/**
 * @file ddl_classifier.cpp
 * @brief Classification of binlog QUERY_EVENT text into table DDL actions
 */

#include "mysql/ddl_classifier.h"

#ifdef USE_MYSQL

#include <algorithm>
#include <array>
#include <cctype>

#include "mysql/ddl_schema_validator.h"
#include "mysql/table_name_match.h"
#include "utils/string_utils.h"

namespace mygramdb::mysql {

namespace {

/// MySQL accepts ASCII alphanumerics, `_`, `$` and every byte of a multi-byte character unquoted.
bool IsIdentifierByte(char chr) {
  const auto byte = static_cast<unsigned char>(chr);
  return std::isalnum(byte) != 0 || chr == '_' || chr == '$' || byte >= 0x80;
}

/// `--` opens a comment only when followed by whitespace, a control character, or the end of input.
bool StartsDashComment(std::string_view query, size_t pos) {
  if (pos + 1 >= query.size() || query[pos] != '-' || query[pos + 1] != '-') {
    return false;
  }
  if (pos + 2 >= query.size()) {
    return true;
  }
  const auto next = static_cast<unsigned char>(query[pos + 2]);
  return std::isspace(next) != 0 || std::iscntrl(next) != 0;
}

/**
 * @brief Read a quoted span starting at @p pos
 *
 * A quote is escaped by doubling it; a backslash escapes the next byte only
 * when @p backslash_escapes is set. An unterminated span runs to the end of the input.
 */
size_t ReadQuoted(std::string_view query, size_t pos, std::string& content, bool backslash_escapes) {
  const char quote = query[pos++];
  while (pos < query.size()) {
    const char chr = query[pos];
    if (backslash_escapes && chr == '\\' && pos + 1 < query.size()) {
      content.push_back(query[pos + 1]);
      pos += 2;
      continue;
    }
    if (chr == quote) {
      if (pos + 1 < query.size() && query[pos + 1] == quote) {
        content.push_back(quote);
        pos += 2;
        continue;
      }
      return pos + 1;
    }
    content.push_back(chr);
    ++pos;
  }
  return pos;
}

/**
 * @brief Whether the tokens so far open a stored-program definition whose body follows
 *
 * `CREATE [OR REPLACE] [DEFINER = user[@host]] [AGGREGATE] PROCEDURE|FUNCTION|TRIGGER|EVENT|PACKAGE [BODY]`
 * and `ALTER [DEFINER = user[@host]] EVENT`. The server logs such a statement as
 * one event with the whole body, whose own `;` separators are not statement ends.
 * A loadable function (`... FUNCTION f RETURNS t SONAME 'lib'`) has no body.
 */
bool OpensStoredProgramBody(const std::vector<SqlToken>& tokens) {
  size_t pos = 0;
  const auto is_word = [&tokens, &pos](std::string_view word) {
    return pos < tokens.size() && tokens[pos].kind == SqlToken::Kind::kWord &&
           mygram::utils::EqualsAsciiCaseInsensitive(tokens[pos].text, word);
  };
  const auto is_punct = [&tokens, &pos](char punct) {
    return pos < tokens.size() && tokens[pos].kind == SqlToken::Kind::kPunct && tokens[pos].text[0] == punct;
  };

  const bool create = is_word("CREATE");
  if (!create && !is_word("ALTER")) {
    return false;
  }
  ++pos;
  if (create && is_word("OR")) {
    ++pos;
    if (!is_word("REPLACE")) {
      return false;
    }
    ++pos;
  }
  if (is_word("DEFINER")) {
    ++pos;
    if (!is_punct('=')) {
      return false;
    }
    pos += 2;  // '=' and the user, or CURRENT_USER
    if (is_punct('(')) {
      pos += 2;  // CURRENT_USER()
    }
    if (is_punct('@')) {
      pos += 2;  // host
    }
  }
  if (!create) {
    return is_word("EVENT");
  }
  if (is_word("AGGREGATE")) {
    ++pos;
  }
  if (is_word("FUNCTION")) {
    // A stored function names its parameter list; a loadable one goes straight to RETURNS.
    ++pos;
    if (is_word("IF")) {
      pos += 3;  // IF NOT EXISTS
    }
    pos += 1;  // name
    if (is_punct('.')) {
      pos += 2;
    }
    return is_punct('(');
  }
  return is_word("PROCEDURE") || is_word("TRIGGER") || is_word("EVENT") || is_word("PACKAGE");
}

/**
 * @brief Cursor over one statement's tokens
 */
class StatementCursor {
 public:
  explicit StatementCursor(const std::vector<SqlToken>& tokens) : tokens_(tokens) {}

  [[nodiscard]] bool AtEnd() const { return pos_ >= tokens_.size(); }

  [[nodiscard]] bool IsKeyword(size_t ahead, std::string_view keyword) const {
    const size_t index = pos_ + ahead;
    return index < tokens_.size() && tokens_[index].kind == SqlToken::Kind::kWord &&
           mygram::utils::EqualsAsciiCaseInsensitive(tokens_[index].text, keyword);
  }

  bool Accept(std::string_view keyword) {
    if (!IsKeyword(0, keyword)) {
      return false;
    }
    ++pos_;
    return true;
  }

  [[nodiscard]] bool IsPunct(char punct) const {
    return !AtEnd() && tokens_[pos_].kind == SqlToken::Kind::kPunct && tokens_[pos_].text[0] == punct;
  }

  bool AcceptPunct(char punct) {
    if (!IsPunct(punct)) {
      return false;
    }
    ++pos_;
    return true;
  }

  void AcceptIfExists() {
    if (IsKeyword(0, "IF") && IsKeyword(1, "EXISTS")) {
      pos_ += 2;
    }
  }

  void AcceptIfNotExists() {
    if (IsKeyword(0, "IF") && IsKeyword(1, "NOT") && IsKeyword(2, "EXISTS")) {
      pos_ += 3;
    }
  }

  /// MariaDB accepts a lock-wait clause after a table name in DROP, RENAME and TRUNCATE.
  void AcceptWaitClause() {
    if (Accept("NOWAIT")) {
      return;
    }
    if (Accept("WAIT")) {
      Skip(1);
    }
  }

  void Skip(size_t count) { pos_ += count; }

  /// Skip one token, or a whole parenthesized group.
  void SkipItem() {
    int depth = 0;
    do {
      if (IsPunct('(')) {
        ++depth;
      } else if (IsPunct(')')) {
        --depth;
      }
      ++pos_;
    } while (depth > 0 && !AtEnd());
  }

  /// Skip to the next comma outside parentheses, or to the end.
  void SkipToComma() {
    while (!AtEnd() && !IsPunct(',')) {
      SkipItem();
    }
  }

  /// Whether `START TRANSACTION` appears outside any parentheses in the rest of the statement.
  [[nodiscard]] bool HasTopLevelStartTransaction() const {
    int depth = 0;
    for (size_t index = pos_; index < tokens_.size(); ++index) {
      const SqlToken& token = tokens_[index];
      if (token.kind == SqlToken::Kind::kPunct && token.text[0] == '(') {
        ++depth;
      } else if (token.kind == SqlToken::Kind::kPunct && token.text[0] == ')') {
        --depth;
      } else if (depth == 0 && IsKeyword(index - pos_, "START") && IsKeyword(index - pos_ + 1, "TRANSACTION")) {
        return true;
      }
    }
    return false;
  }

  /// A double-quoted span is read as a name: the server only logs one there under ANSI_QUOTES.
  std::optional<std::string> ReadIdentifier() {
    if (AtEnd()) {
      return std::nullopt;
    }
    const SqlToken& token = tokens_[pos_];
    if (token.kind != SqlToken::Kind::kWord && token.kind != SqlToken::Kind::kQuotedIdentifier &&
        !(token.kind == SqlToken::Kind::kString && token.double_quoted)) {
      return std::nullopt;
    }
    ++pos_;
    return token.text;
  }

  /// `[database.]table`
  std::optional<DdlTableName> ReadTableName() {
    auto first = ReadIdentifier();
    if (!first) {
      return std::nullopt;
    }
    if (!AcceptPunct('.')) {
      return DdlTableName{"", std::move(*first)};
    }
    auto second = ReadIdentifier();
    if (!second) {
      return std::nullopt;
    }
    return DdlTableName{std::move(*first), std::move(*second)};
  }

 private:
  const std::vector<SqlToken>& tokens_;
  size_t pos_ = 0;
};

/// Settle a statement whose grammar matched: without a readable name, or with a name list that
/// stopped short of its grammar, it is malformed.
DdlStatement Finish(DdlStatement statement, DDLType type, std::vector<DdlTableName> names, bool complete) {
  if (names.empty() || !complete) {
    statement.malformed = true;
    return statement;
  }
  statement.type = type;
  statement.names = std::move(names);
  return statement;
}

std::vector<DdlTableName> ReadOneName(StatementCursor& cursor) {
  std::vector<DdlTableName> names;
  if (auto name = cursor.ReadTableName()) {
    names.push_back(std::move(*name));
  }
  return names;
}

/// `name [, name] ...`; false when a name is missing where the list requires one.
bool ReadNameList(StatementCursor& cursor, std::vector<DdlTableName>& names) {
  do {
    auto name = cursor.ReadTableName();
    if (!name) {
      return false;
    }
    names.push_back(std::move(*name));
  } while (cursor.AcceptPunct(','));
  return true;
}

/// The column a DROP specification names, the cursor past DROP; nullopt when it drops something else.
std::optional<std::string> ReadDroppedColumn(StatementCursor& cursor) {
  if (!cursor.Accept("COLUMN")) {
    static constexpr std::array<std::string_view, 8> kOtherTargets = {"CHECK", "CONSTRAINT", "DEFAULT",   "FOREIGN",
                                                                      "INDEX", "KEY",        "PARTITION", "PRIMARY"};
    for (const std::string_view keyword : kOtherTargets) {
      if (cursor.Accept(keyword)) {
        return std::nullopt;
      }
    }
    // MariaDB: DROP SYSTEM VERSIONING and DROP PERIOD FOR. Neither word is reserved.
    if ((cursor.IsKeyword(0, "SYSTEM") && cursor.IsKeyword(1, "VERSIONING")) ||
        (cursor.IsKeyword(0, "PERIOD") && cursor.IsKeyword(1, "FOR"))) {
      return std::nullopt;
    }
  }
  cursor.AcceptIfExists();
  return cursor.ReadIdentifier();
}

/// The old name of `CHANGE [COLUMN] old new` or `RENAME COLUMN old TO new`, the cursor at the old
/// name; nullopt when the name stays.
std::optional<std::string> ReadRenamedColumn(StatementCursor& cursor) {
  cursor.AcceptIfExists();
  auto from = cursor.ReadIdentifier();
  cursor.Accept("TO");
  const auto to = cursor.ReadIdentifier();
  if (from && to && mygram::utils::EqualsAsciiCaseInsensitive(*from, *to)) {
    return std::nullopt;
  }
  return from;
}

/// `name type ...` of ADD COLUMN: whether existing rows stay valid, with no new key, check or reference and with a
/// value for every row.
bool AddedColumnKeepsRows(StatementCursor& cursor) {
  // JSON and SERIAL are absent on purpose: they imply a CHECK and a unique key.
  static constexpr std::array<std::string_view, 60> kTypes = {
      "BIGINT",   "BINARY",     "BIT",          "BLOB",       "BOOL",      "BOOLEAN",    "CHAR",  "CHARACTER",
      "CLOB",     "DATE",       "DATETIME",     "DEC",        "DECIMAL",   "DOUBLE",     "ENUM",  "FIXED",
      "FLOAT",    "FLOAT4",     "FLOAT8",       "GEOMETRY",   "INET4",     "INET6",      "INT",   "INT1",
      "INT2",     "INT3",       "INT4",         "INT8",       "INTEGER",   "LINESTRING", "LONG",  "LONGBLOB",
      "LONGTEXT", "MEDIUMBLOB", "MEDIUMINT",    "MEDIUMTEXT", "MIDDLEINT", "NATIONAL",   "NCHAR", "NUMBER",
      "NUMERIC",  "NVARCHAR",   "POINT",        "POLYGON",    "RAW",       "REAL",       "SET",   "SMALLINT",
      "TEXT",     "TIME",       "TIMESTAMP",    "TINYBLOB",   "TINYINT",   "TINYTEXT",   "UUID",  "VARBINARY",
      "VARCHAR",  "VARCHAR2",   "VARCHARACTER", "YEAR"};
  static constexpr std::array<std::string_view, 5> kConstraints = {"CHECK", "KEY", "PRIMARY", "REFERENCES", "UNIQUE"};
  const auto is_keyword = [&cursor](std::string_view keyword) { return cursor.IsKeyword(0, keyword); };

  cursor.AcceptIfNotExists();
  if (!cursor.ReadIdentifier() || std::none_of(kTypes.begin(), kTypes.end(), is_keyword)) {
    return false;
  }
  cursor.Skip(1);
  bool not_null = false;
  bool has_default = false;
  while (!cursor.AtEnd() && !cursor.IsPunct(',') && !cursor.IsPunct(')')) {
    if (std::any_of(kConstraints.begin(), kConstraints.end(), is_keyword)) {
      return false;
    }
    not_null = not_null || (cursor.IsKeyword(0, "NOT") && cursor.IsKeyword(1, "NULL"));
    has_default = has_default || cursor.IsKeyword(0, "DEFAULT");
    cursor.SkipItem();
  }
  return !not_null || has_default;
}

/// Whether one ALTER TABLE specification is known to remove no row under IGNORE. Leaves the cursor at its end when so.
bool SpecificationKeepsRows(StatementCursor& cursor) {
  if (cursor.Accept("RENAME")) {
    cursor.SkipToComma();
    return true;
  }
  if (cursor.Accept("ADD")) {
    if (cursor.Accept("INDEX") || cursor.Accept("KEY") || cursor.Accept("PARTITION")) {
      cursor.SkipToComma();
      return true;
    }
    cursor.Accept("COLUMN");
    if (!cursor.AcceptPunct('(')) {
      return AddedColumnKeepsRows(cursor);
    }
    do {
      if (!AddedColumnKeepsRows(cursor)) {
        return false;
      }
    } while (cursor.AcceptPunct(','));
    return cursor.AcceptPunct(')');
  }
  if (cursor.Accept("DROP")) {
    if (cursor.Accept("INDEX") || cursor.Accept("KEY")) {
      cursor.SkipToComma();
      return true;
    }
    if (!ReadDroppedColumn(cursor)) {
      return false;
    }
    if (!cursor.Accept("RESTRICT")) {
      cursor.Accept("CASCADE");
    }
    return true;
  }
  if (cursor.Accept("ALTER")) {
    cursor.Accept("COLUMN");
    cursor.AcceptIfExists();
    if (!cursor.ReadIdentifier() || !(cursor.Accept("SET") || cursor.Accept("DROP")) || !cursor.Accept("DEFAULT")) {
      return false;
    }
    cursor.SkipToComma();
    return true;
  }
  // How the statement runs, not what it does to rows.
  if (cursor.Accept("ALGORITHM") || cursor.Accept("LOCK")) {
    cursor.AcceptPunct('=');
    cursor.Skip(1);
    return true;
  }
  bool any_option = false;
  while (cursor.Accept("COMMENT") || cursor.Accept("AUTO_INCREMENT")) {
    cursor.AcceptPunct('=');
    cursor.Skip(1);
    any_option = true;
  }
  return any_option;
}

/**
 * @brief Whether every specification of an ALTER IGNORE TABLE, from the cursor on, is known to remove no row
 *
 * IGNORE deletes each row the new definition rejects and logs no row event for it. The specifications that cannot
 * do so are listed, not the ones that can, so an unknown one counts as removing rows.
 */
bool EverySpecificationKeepsRows(StatementCursor cursor) {
  if (cursor.AtEnd()) {
    return true;
  }
  do {
    if (!SpecificationKeepsRows(cursor)) {
      return false;
    }
  } while (cursor.AcceptPunct(','));
  return cursor.AtEnd();
}

DdlStatement ClassifyAlterTable(DdlStatement statement, StatementCursor& cursor, bool ignore) {
  cursor.AcceptIfExists();
  auto table = cursor.ReadTableName();
  if (!table) {
    return Finish(std::move(statement), DDLType::kAlter, {}, false);
  }
  std::vector<DdlTableName> names{std::move(*table)};
  bool renamed = false;
  bool rows_replaced = ignore && !EverySpecificationKeepsRows(cursor);
  bool complete = true;

  // Alter specifications are comma-separated and order-free, so scan them all.
  while (!cursor.AtEnd()) {
    if (cursor.Accept("RENAME")) {
      if (cursor.Accept("COLUMN")) {
        if (auto column = ReadRenamedColumn(cursor)) {
          statement.removed_columns.push_back(std::move(*column));
        }
        continue;
      }
      if (cursor.Accept("INDEX") || cursor.Accept("KEY")) {
        continue;
      }
      if (!cursor.Accept("TO") && !cursor.Accept("AS")) {
        cursor.AcceptPunct('=');
      }
      auto target = cursor.ReadTableName();
      if (!target) {
        complete = false;
        break;
      }
      names.push_back(std::move(*target));
      renamed = true;
      continue;
    }
    if ((cursor.IsKeyword(0, "DROP") || cursor.IsKeyword(0, "TRUNCATE")) && cursor.IsKeyword(1, "PARTITION")) {
      rows_replaced = true;
      cursor.Skip(2);
      continue;
    }
    if ((cursor.IsKeyword(0, "DISCARD") || cursor.IsKeyword(0, "IMPORT")) &&
        (cursor.IsKeyword(1, "TABLESPACE") || cursor.IsKeyword(1, "PARTITION"))) {
      rows_replaced = true;
      cursor.Skip(2);
      continue;
    }
    // EXCHANGE PARTITION p WITH TABLE other; MariaDB CONVERT PARTITION p TO TABLE other
    // and CONVERT TABLE other TO PARTITION p. The other table loses or gains rows too.
    const bool exchange = cursor.IsKeyword(0, "EXCHANGE") && cursor.IsKeyword(1, "PARTITION");
    const bool convert_partition = cursor.IsKeyword(0, "CONVERT") && cursor.IsKeyword(1, "PARTITION");
    if (exchange || convert_partition) {
      rows_replaced = true;
      cursor.Skip(2);
      cursor.ReadIdentifier();
      const bool has_table = exchange ? cursor.Accept("WITH") : cursor.Accept("TO");
      auto other = has_table && cursor.Accept("TABLE") ? cursor.ReadTableName() : std::nullopt;
      if (!other) {
        complete = false;
        break;
      }
      names.push_back(std::move(*other));
      continue;
    }
    if (cursor.IsKeyword(0, "CONVERT") && cursor.IsKeyword(1, "TABLE")) {
      rows_replaced = true;
      cursor.Skip(2);
      auto other = cursor.ReadTableName();
      if (!other) {
        complete = false;
        break;
      }
      names.push_back(std::move(*other));
      continue;
    }
    if (cursor.Accept("CHANGE")) {
      cursor.Accept("COLUMN");
      if (auto column = ReadRenamedColumn(cursor)) {
        statement.removed_columns.push_back(std::move(*column));
      }
      continue;
    }
    if (cursor.Accept("DROP")) {
      if (auto column = ReadDroppedColumn(cursor)) {
        statement.removed_columns.push_back(std::move(*column));
      }
      continue;
    }
    cursor.Skip(1);
  }

  DDLType type = DDLType::kAlter;
  if (rows_replaced) {
    type = DDLType::kRowsReplaced;
  } else if (renamed) {
    type = DDLType::kRename;
  }
  return Finish(std::move(statement), type, std::move(names), complete);
}

DdlStatement ClassifyRenameTable(DdlStatement statement, StatementCursor& cursor) {
  cursor.AcceptIfExists();
  std::vector<DdlTableName> names;
  bool complete = false;
  do {
    complete = false;
    auto from = cursor.ReadTableName();
    if (!from) {
      break;
    }
    names.push_back(std::move(*from));
    cursor.AcceptWaitClause();
    if (!cursor.Accept("TO")) {
      break;
    }
    auto to = cursor.ReadTableName();
    if (!to) {
      break;
    }
    names.push_back(std::move(*to));
    complete = true;
  } while (cursor.AcceptPunct(','));
  return Finish(std::move(statement), DDLType::kRename, std::move(names), complete && cursor.AtEnd());
}

/// `[IF [NOT] EXISTS] index [USING type] ON table`: re-validated like the equivalent ALTER TABLE.
DdlStatement ClassifyIndexStatement(DdlStatement statement, StatementCursor& cursor) {
  cursor.AcceptIfExists();
  cursor.AcceptIfNotExists();
  const bool named = cursor.ReadIdentifier().has_value();
  if (cursor.Accept("USING")) {
    cursor.Skip(1);
  }
  std::vector<DdlTableName> names;
  if (named && cursor.Accept("ON")) {
    names = ReadOneName(cursor);
  }
  return Finish(std::move(statement), DDLType::kAlter, std::move(names), true);
}

/// Higher is more destructive; kAlter and kCreate share a rank because both re-validate the schema.
int DestructiveRank(DDLType type) {
  switch (type) {
    case DDLType::kRowsReplaced:
      return 7;
    case DDLType::kDropDatabase:
      return 6;
    case DDLType::kDrop:
      return 5;
    case DDLType::kRename:
      return 4;
    case DDLType::kColumnRemoved:
      return 3;
    case DDLType::kTruncate:
      return 2;
    case DDLType::kAlter:
    case DDLType::kCreate:
      return 1;
    case DDLType::kUnknown:
      return 0;
  }
  return 0;
}

/// MySQL compares column names case-insensitively whatever lower_case_table_names is.
bool RemovesConfiguredColumn(const DdlStatement& statement, const config::TableConfig& table_config) {
  if (statement.removed_columns.empty()) {
    return false;
  }
  const auto configured = ConfiguredColumnNames(table_config);
  return std::any_of(configured.begin(), configured.end(), [&](const std::string& name) {
    return std::any_of(
        statement.removed_columns.begin(), statement.removed_columns.end(),
        [&](const std::string& removed) { return mygram::utils::EqualsAsciiCaseInsensitive(removed, name); });
  });
}

}  // namespace

DdlStatement ClassifyStatement(const std::vector<SqlToken>& tokens) {
  DdlStatement statement;
  if (!tokens.empty() && tokens[0].kind == SqlToken::Kind::kWord) {
    statement.verb = mygram::utils::ToUpper(tokens[0].text);
  }
  if (tokens.size() > 1 && tokens[1].kind == SqlToken::Kind::kWord) {
    statement.object = mygram::utils::ToUpper(tokens[1].text);
  }

  StatementCursor cursor(tokens);
  if (cursor.Accept("XA")) {
    statement.transaction = TransactionControl::kXa;
    return statement;
  }
  if (cursor.Accept("BEGIN") || (cursor.IsKeyword(0, "START") && cursor.IsKeyword(1, "TRANSACTION"))) {
    statement.transaction = TransactionControl::kBegin;
    return statement;
  }
  if (cursor.Accept("COMMIT")) {
    statement.transaction = TransactionControl::kEnd;
    return statement;
  }
  if (cursor.Accept("ROLLBACK")) {
    cursor.Accept("WORK");
    // ROLLBACK [WORK] TO [SAVEPOINT] s keeps the transaction open.
    if (!cursor.IsKeyword(0, "TO")) {
      statement.transaction = TransactionControl::kEnd;
    }
    return statement;
  }

  if (cursor.Accept("TRUNCATE")) {
    cursor.Accept("TABLE");
    auto names = ReadOneName(cursor);
    cursor.AcceptWaitClause();
    return Finish(std::move(statement), DDLType::kTruncate, std::move(names), cursor.AtEnd());
  }

  if (cursor.Accept("DROP")) {
    if (cursor.Accept("DATABASE") || cursor.Accept("SCHEMA")) {
      cursor.AcceptIfExists();
      std::vector<DdlTableName> names;
      if (auto database = cursor.ReadIdentifier()) {
        names.push_back(DdlTableName{std::move(*database), ""});
      }
      return Finish(std::move(statement), DDLType::kDropDatabase, std::move(names), cursor.AtEnd());
    }
    // A temporary table is session-local: it never touches the base table of the same name.
    if (cursor.Accept("TEMPORARY")) {
      return statement;
    }
    if (!cursor.Accept("ONLINE")) {
      cursor.Accept("OFFLINE");
    }
    if (cursor.Accept("INDEX")) {
      return ClassifyIndexStatement(std::move(statement), cursor);
    }
    if (cursor.Accept("TABLE") || cursor.Accept("TABLES")) {
      cursor.AcceptIfExists();
      std::vector<DdlTableName> names;
      const bool listed = ReadNameList(cursor, names);
      cursor.AcceptWaitClause();
      if (!cursor.Accept("RESTRICT")) {
        cursor.Accept("CASCADE");
      }
      return Finish(std::move(statement), DDLType::kDrop, std::move(names), listed && cursor.AtEnd());
    }
    return statement;
  }

  if (cursor.Accept("CREATE")) {
    bool replace = false;
    if (cursor.Accept("OR")) {
      if (!cursor.Accept("REPLACE")) {
        return statement;
      }
      replace = true;
    }
    // MariaDB drops the existing database without logging a DROP for it or its tables.
    if (replace && (cursor.Accept("DATABASE") || cursor.Accept("SCHEMA"))) {
      std::vector<DdlTableName> names;
      if (auto database = cursor.ReadIdentifier()) {
        names.push_back(DdlTableName{std::move(*database), ""});
      }
      return Finish(std::move(statement), DDLType::kDropDatabase, std::move(names), true);
    }
    if (!cursor.Accept("ONLINE")) {
      cursor.Accept("OFFLINE");
    }
    if (!cursor.Accept("UNIQUE") && !cursor.Accept("FULLTEXT")) {
      cursor.Accept("SPATIAL");
    }
    if (cursor.Accept("INDEX")) {
      return ClassifyIndexStatement(std::move(statement), cursor);
    }
    if (cursor.Accept("TEMPORARY")) {
      return statement;
    }
    if (!cursor.Accept("TABLE")) {
      return statement;
    }
    cursor.AcceptIfNotExists();
    auto names = ReadOneName(cursor);
    // CREATE TABLE ... SELECT is logged as `CREATE TABLE ... START TRANSACTION` and completes with the rows' XID.
    if (cursor.HasTopLevelStartTransaction()) {
      statement.transaction = TransactionControl::kBegin;
    }
    // CREATE OR REPLACE swaps out an existing table's rows without row events.
    return Finish(std::move(statement), replace ? DDLType::kRowsReplaced : DDLType::kCreate, std::move(names), true);
  }

  if (cursor.Accept("ALTER")) {
    // MariaDB takes these in any order and any number of times.
    bool ignore = false;
    while (true) {
      if (cursor.Accept("IGNORE")) {
        ignore = true;
      } else if (!cursor.Accept("ONLINE")) {
        break;
      }
    }
    if (!cursor.Accept("TABLE")) {
      return statement;
    }
    return ClassifyAlterTable(std::move(statement), cursor, ignore);
  }

  if (cursor.Accept("RENAME")) {
    if (!cursor.Accept("TABLE") && !cursor.Accept("TABLES")) {
      return statement;
    }
    return ClassifyRenameTable(std::move(statement), cursor);
  }

  return statement;
}

std::vector<std::vector<SqlToken>> LexQueryStatements(std::string_view query, QueryLexOptions lex_options) {
  std::vector<std::vector<SqlToken>> statements;
  std::vector<SqlToken> current;
  bool in_executable_comment = false;

  const auto end_statement = [&statements, &current]() {
    if (!current.empty()) {
      statements.push_back(std::move(current));
      current.clear();
    }
  };

  size_t pos = 0;
  while (pos < query.size()) {
    const char chr = query[pos];
    if (std::isspace(static_cast<unsigned char>(chr)) != 0) {
      ++pos;
      continue;
    }
    if (chr == '\'' || chr == '"' || chr == '`') {
      SqlToken token;
      const bool is_identifier = chr == '`' || (chr == '"' && lex_options.ansi_quotes);
      token.kind = is_identifier ? SqlToken::Kind::kQuotedIdentifier : SqlToken::Kind::kString;
      token.double_quoted = chr == '"' && !lex_options.ansi_quotes;
      pos = ReadQuoted(query, pos, token.text, !is_identifier && !lex_options.no_backslash_escapes);
      current.push_back(std::move(token));
      continue;
    }
    if (chr == '/' && pos + 1 < query.size() && query[pos + 1] == '*') {
      size_t body = pos + 2;
      size_t marker = 0;
      if (body < query.size() && query[body] == '!') {
        marker = 1;
      } else if (body + 1 < query.size() && query[body] == 'M' && query[body + 1] == '!') {
        marker = 2;
      }
      // The server executes an executable comment's body, so its tokens count.
      if (marker > 0 && !in_executable_comment) {
        body += marker;
        while (body < query.size() && std::isdigit(static_cast<unsigned char>(query[body])) != 0) {
          ++body;
        }
        in_executable_comment = true;
        pos = body;
        continue;
      }
      const size_t close = query.find("*/", pos + 2);
      pos = close == std::string_view::npos ? query.size() : close + 2;
      continue;
    }
    if (in_executable_comment && chr == '*' && pos + 1 < query.size() && query[pos + 1] == '/') {
      in_executable_comment = false;
      pos += 2;
      continue;
    }
    if (chr == '#' || StartsDashComment(query, pos)) {
      const size_t newline = query.find('\n', pos);
      pos = newline == std::string_view::npos ? query.size() : newline + 1;
      continue;
    }
    if (chr == ';') {
      // The source logs a stored-program definition as one event, so the rest of
      // the event is its body whatever `;` and END it contains.
      if (OpensStoredProgramBody(current)) {
        current.push_back(SqlToken{SqlToken::Kind::kPunct, ";"});
      } else {
        end_statement();
      }
      ++pos;
      continue;
    }
    if (IsIdentifierByte(chr)) {
      const size_t start = pos;
      while (pos < query.size() && IsIdentifierByte(query[pos])) {
        ++pos;
      }
      current.push_back(SqlToken{SqlToken::Kind::kWord, std::string(query.substr(start, pos - start))});
      continue;
    }
    current.push_back(SqlToken{SqlToken::Kind::kPunct, std::string(1, chr)});
    ++pos;
  }
  end_statement();
  return statements;
}

std::vector<DdlStatement> ClassifyQueryEvent(std::string_view query, QueryLexOptions lex_options) {
  std::vector<DdlStatement> statements;
  for (const auto& tokens : LexQueryStatements(query, lex_options)) {
    statements.push_back(ClassifyStatement(tokens));
  }
  return statements;
}

bool StartsWithStatementPrefix(const std::vector<SqlToken>& statement, const std::vector<SqlToken>& prefix) {
  if (prefix.empty() || prefix.size() > statement.size()) {
    return false;
  }
  for (size_t i = 0; i < prefix.size(); ++i) {
    const SqlToken& want = prefix[i];
    const SqlToken& have = statement[i];
    if (want.kind != have.kind || want.double_quoted != have.double_quoted) {
      return false;
    }
    const bool last = i + 1 == prefix.size();
    if (last ? have.text.size() < want.text.size() : have.text.size() != want.text.size()) {
      return false;
    }
    const std::string_view compared = std::string_view(have.text).substr(0, want.text.size());
    const bool equal = want.kind == SqlToken::Kind::kWord
                           ? mygram::utils::EqualsAsciiCaseInsensitive(compared, want.text)
                           : compared == want.text;
    if (!equal) {
      return false;
    }
  }
  return true;
}

bool NamesConfiguredTable(const DdlStatement& statement, std::string_view event_database,
                          const config::TableConfig& table_config, bool names_case_insensitive) {
  for (const auto& name : statement.names) {
    if (statement.type == DDLType::kDropDatabase) {
      if (!table_config.database.empty() &&
          TableNamesEqual(name.database, table_config.database, names_case_insensitive)) {
        return true;
      }
      continue;
    }
    if (!TableNamesEqual(name.table, table_config.name, names_case_insensitive)) {
      continue;
    }
    const std::string_view database = name.database.empty() ? event_database : std::string_view(name.database);
    if (table_config.database.empty() || TableNamesEqual(database, table_config.database, names_case_insensitive)) {
      return true;
    }
  }
  return false;
}

std::optional<DDLType> FindConfiguredTableDDL(const std::vector<DdlStatement>& statements,
                                              std::string_view event_database, const config::TableConfig& table_config,
                                              bool names_case_insensitive) {
  std::optional<DDLType> result;
  bool schema_changed = false;
  for (const auto& statement : statements) {
    if (statement.type == DDLType::kUnknown ||
        !NamesConfiguredTable(statement, event_database, table_config, names_case_insensitive)) {
      continue;
    }
    schema_changed = schema_changed || statement.type == DDLType::kAlter || statement.type == DDLType::kCreate;
    const DDLType type = statement.type == DDLType::kAlter && RemovesConfiguredColumn(statement, table_config)
                             ? DDLType::kColumnRemoved
                             : statement.type;
    if (!result || DestructiveRank(type) > DestructiveRank(*result)) {
      result = type;
    }
  }
  // kTruncate skips schema validation, so it cannot also stand for a schema change.
  if (result == DDLType::kTruncate && schema_changed) {
    return DDLType::kUnknown;
  }
  return result;
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
