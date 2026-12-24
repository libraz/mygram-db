/**
 * @file binlog_query_event_test.cpp
 * @brief Unit tests for QUERY events: DDL on a configured table, transaction boundaries, ignored statements
 */

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <unordered_map>
#include <vector>

#include "binlog_event_builder.h"
#include "mysql/binlog_event_parser.h"
#include "mysql/binlog_reader.h"

#ifdef USE_MYSQL

using namespace mygramdb::mysql;
using namespace mygramdb;

/// Whether a DDL statement logged without a default database names the table.
bool DdlAffectsTable(const std::string& query, const std::string& table_name, QueryLexOptions lex_options = {},
                     bool names_case_insensitive = false) {
  config::TableConfig table_config;
  table_config.name = table_name;
  return FindConfiguredTableDDL(ClassifyQueryEvent(query, lex_options), "", table_config, names_case_insensitive)
      .has_value();
}

std::vector<uint8_t> BuildQueryEvent(const std::string& database, const std::string& query) {
  auto event = test::BinlogEventBuilder::BuildHeader(mybinlog::EventType::kQueryEvent);
  test::BinlogEventBuilder::AppendLittleEndian32(event, 1);  // thread_id
  test::BinlogEventBuilder::AppendLittleEndian32(event, 0);  // query_exec_time
  event.push_back(static_cast<uint8_t>(database.size()));
  test::BinlogEventBuilder::AppendLittleEndian16(event, 0);  // error_code
  test::BinlogEventBuilder::AppendLittleEndian16(event, 0);  // status_vars_len
  event.insert(event.end(), database.begin(), database.end());
  event.push_back(0x00);
  event.insert(event.end(), query.begin(), query.end());
  test::BinlogEventBuilder::AppendLittleEndian32(event, 0);  // checksum placeholder
  test::BinlogEventBuilder::FixEventSizeWithChecksum(event);
  return event;
}

TEST(BinlogParsingTest, QueryEventDdlIgnoresSameTableFromDifferentDatabase) {
  server::TableContext ctx;
  ctx.name = "articles";
  ctx.config.name = "articles";
  ctx.config.database = "app";

  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("articles", &ctx);
  TableMetadataCache metadata_cache;

  auto other_db_event = BuildQueryEvent("analytics", "TRUNCATE TABLE articles");
  auto other_db_events = BinlogEventParser::ParseBinlogEvent(other_db_event.data(), other_db_event.size(), "uuid:1",
                                                             metadata_cache, table_contexts, nullptr, true);
  EXPECT_TRUE(other_db_events.empty());

  auto target_db_event = BuildQueryEvent("app", "TRUNCATE TABLE articles");
  auto target_db_events = BinlogEventParser::ParseBinlogEvent(target_db_event.data(), target_db_event.size(), "uuid:1",
                                                              metadata_cache, table_contexts, nullptr, true);
  ASSERT_EQ(target_db_events.size(), 1u);
  EXPECT_EQ(target_db_events[0].type, BinlogEventType::DDL);
  EXPECT_EQ(target_db_events[0].table_name, "articles");
}

TEST(BinlogParsingTest, QueryEventDdlHonorsSchemaQualifiedTableNames) {
  server::TableContext ctx;
  ctx.name = "articles";
  ctx.config.name = "articles";
  ctx.config.database = "app";

  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("articles", &ctx);
  TableMetadataCache metadata_cache;

  auto qualified_target_event = BuildQueryEvent("analytics", "DROP TABLE app.articles");
  auto qualified_target_events =
      BinlogEventParser::ParseBinlogEvent(qualified_target_event.data(), qualified_target_event.size(), "uuid:1",
                                          metadata_cache, table_contexts, nullptr, true);
  ASSERT_EQ(qualified_target_events.size(), 1u);
  EXPECT_EQ(qualified_target_events[0].table_name, "articles");

  auto qualified_other_event = BuildQueryEvent("app", "DROP TABLE analytics.articles");
  auto qualified_other_events =
      BinlogEventParser::ParseBinlogEvent(qualified_other_event.data(), qualified_other_event.size(), "uuid:2",
                                          metadata_cache, table_contexts, nullptr, true);
  EXPECT_TRUE(qualified_other_events.empty());
}

TEST(BinlogParsingTest, QueryEventMultiStatementClassifiesMatchingDdlStatement) {
  server::TableContext articles_ctx;
  articles_ctx.name = "articles";
  articles_ctx.config.name = "articles";
  articles_ctx.config.database = "app";

  server::TableContext users_ctx;
  users_ctx.name = "users";
  users_ctx.config.name = "users";
  users_ctx.config.database = "app";

  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("articles", &articles_ctx);
  table_contexts.emplace("users", &users_ctx);
  TableMetadataCache metadata_cache;

  auto event = BuildQueryEvent("app", "ALTER TABLE users ADD COLUMN stale INT; DROP TABLE articles");
  auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:3", metadata_cache,
                                                    table_contexts, nullptr, true);

  ASSERT_EQ(events.size(), 2u);
  std::unordered_map<std::string, DDLType> types_by_table;
  for (const auto& parsed_event : events) {
    types_by_table.emplace(parsed_event.table_name, parsed_event.ddl_type);
  }
  EXPECT_EQ(types_by_table["users"], DDLType::kAlter);
  EXPECT_EQ(types_by_table["articles"], DDLType::kDrop);
}

TEST(BinlogParsingTest, QueryEventDetectsAlterRenameDestinationForConfiguredTable) {
  server::TableContext ctx;
  ctx.name = "articles";
  ctx.config.name = "articles";
  ctx.config.database = "app";

  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("articles", &ctx);
  TableMetadataCache metadata_cache;

  auto event = BuildQueryEvent("staging", "ALTER TABLE staging.rebuilt ADD COLUMN marker INT, RENAME TO app.articles");
  auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:4", metadata_cache,
                                                    table_contexts, nullptr, true);

  ASSERT_EQ(events.size(), 1U);
  EXPECT_EQ(events[0].type, BinlogEventType::DDL);
  EXPECT_EQ(events[0].ddl_type, DDLType::kRename);
  EXPECT_EQ(events[0].table_name, "articles");

  auto literal_only =
      BuildQueryEvent("staging", "ALTER TABLE rebuilt ADD COLUMN note VARCHAR(255) DEFAULT 'RENAME TO app.articles'");
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(literal_only.data(), literal_only.size(), "uuid:5", metadata_cache,
                                                  table_contexts, nullptr, true)
                  .empty());
}

TEST(BinlogParsingTest, QueryEventDetectsCreateTableDestinationForConfiguredTable) {
  server::TableContext ctx;
  ctx.name = "articles";
  ctx.config.name = "articles";
  ctx.config.database = "app";

  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("articles", &ctx);
  TableMetadataCache metadata_cache;

  const std::vector<std::string> target_queries = {
      "CREATE TABLE app.articles (id BIGINT PRIMARY KEY)",
      "CREATE TABLE IF NOT EXISTS `app`.`articles` LIKE staging.rebuilt",
      "CREATE TABLE app.articles AS SELECT * FROM staging.rebuilt",
  };
  for (const auto& query : target_queries) {
    auto event = BuildQueryEvent("staging", query);
    auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:6", metadata_cache,
                                                      table_contexts, nullptr, true);
    ASSERT_EQ(events.size(), 1U) << query;
    EXPECT_EQ(events[0].type, BinlogEventType::DDL) << query;
    EXPECT_EQ(events[0].ddl_type, DDLType::kCreate) << query;
    EXPECT_EQ(events[0].table_name, "articles") << query;
  }

  // CREATE OR REPLACE swaps the existing table's rows out without row events.
  auto replace = BuildQueryEvent("staging", "CREATE OR REPLACE TABLE app.articles LIKE staging.rebuilt");
  auto replace_events = BinlogEventParser::ParseBinlogEvent(replace.data(), replace.size(), "uuid:6", metadata_cache,
                                                            table_contexts, nullptr, true);
  ASSERT_EQ(replace_events.size(), 1U);
  EXPECT_EQ(replace_events[0].ddl_type, DDLType::kRowsReplaced);

  // A temporary table is session-local and never replaces the base table.
  auto temporary = BuildQueryEvent("staging", "CREATE TEMPORARY TABLE app.articles SELECT * FROM staging.rebuilt");
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(temporary.data(), temporary.size(), "uuid:6", metadata_cache,
                                                  table_contexts, nullptr, true)
                  .empty());

  auto other_database = BuildQueryEvent("staging", "CREATE TABLE analytics.articles LIKE staging.rebuilt");
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(other_database.data(), other_database.size(), "uuid:7",
                                                  metadata_cache, table_contexts, nullptr, true)
                  .empty());
}

/**
 * @brief DROP DATABASE|SCHEMA reaches every configured table of that schema.
 *
 * The schema name is compared case-insensitively when the source folds case
 * and byte-exactly otherwise, a multi-statement event is split before
 * matching, and an unrelated schema produces nothing.
 */
TEST(BinlogParsingTest, QueryEventDropDatabaseEmitsDdlForConfiguredTables) {
  server::TableContext ctx;
  ctx.name = "shop.articles";
  ctx.config.name = "articles";
  ctx.config.database = "shop";

  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("shop.articles", &ctx);
  TableMetadataCache metadata_cache;

  for (const char* query : {"DROP DATABASE Shop", "DROP DATABASE shop; CREATE DATABASE x",
                            "drop schema if exists `SHOP`", "/* cleanup */ DROP SCHEMA shop"}) {
    auto event = BuildQueryEvent("", query);
    auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:8", metadata_cache,
                                                      table_contexts, nullptr, true, "+00:00", true);
    ASSERT_EQ(events.size(), 1U) << query;
    EXPECT_EQ(events[0].ddl_type, DDLType::kDropDatabase) << query;
    EXPECT_EQ(events[0].table_name, "shop.articles") << query;
  }

  auto mixed_case = BuildQueryEvent("", "DROP DATABASE Shop");
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(mixed_case.data(), mixed_case.size(), "uuid:8", metadata_cache,
                                                  table_contexts, nullptr, true)
                  .empty());

  for (const char* query : {"DROP DATABASE unrelated", "CREATE DATABASE shop", "DROP DATABASE shop_archive"}) {
    auto event = BuildQueryEvent("", query);
    EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:9", metadata_cache,
                                                    table_contexts, nullptr, true)
                    .empty())
        << query;
  }
}

/**
 * @brief Test DdlAffectsTable with TRUNCATE TABLE statements
 */
TEST(BinlogParsingTest, DdlAffectsTable_TruncateTable) {
  // Test basic TRUNCATE TABLE
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE TABLE articles", "articles"));

  // Test with backticks
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE TABLE `articles`", "articles"));

  // Test case insensitive
  EXPECT_TRUE(DdlAffectsTable("truncate table articles", "articles"));
  EXPECT_TRUE(DdlAffectsTable("TrUnCaTe TaBlE articles", "articles"));

  // Test with multiple spaces
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE  TABLE   articles", "articles"));
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE\t\tTABLE\t\tarticles", "articles"));

  // Test with newlines and tabs
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE\nTABLE\narticles", "articles"));

  // Test different table name should not match
  EXPECT_FALSE(DdlAffectsTable("TRUNCATE TABLE users", "articles"));
  EXPECT_FALSE(DdlAffectsTable("TRUNCATE TABLE articles_backup", "articles"));
}

/**
 * @brief Test DdlAffectsTable with DROP TABLE statements
 */
TEST(BinlogParsingTest, DdlAffectsTable_DropTable) {
  // Test basic DROP TABLE
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE articles", "articles"));

  // Test with backticks
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE `articles`", "articles"));

  // Test with IF EXISTS
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE IF EXISTS articles", "articles"));
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE IF EXISTS `articles`", "articles"));

  // Test case insensitive
  EXPECT_TRUE(DdlAffectsTable("drop table articles", "articles"));
  EXPECT_TRUE(DdlAffectsTable("drop table if exists articles", "articles"));

  // Test with multiple spaces
  EXPECT_TRUE(DdlAffectsTable("DROP  TABLE   IF  EXISTS  articles", "articles"));

  // Test different table name should not match
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE users", "articles"));
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE IF EXISTS users", "articles"));
}

/**
 * @brief Test DdlAffectsTable with ALTER TABLE statements
 */
TEST(BinlogParsingTest, DdlAffectsTable_AlterTable) {
  // Test basic ALTER TABLE
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE articles ADD COLUMN status INT", "articles"));

  // Test with backticks
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE `articles` ADD COLUMN status INT", "articles"));

  // Test case insensitive
  EXPECT_TRUE(DdlAffectsTable("alter table articles add column status int", "articles"));

  // Test with multiple spaces
  EXPECT_TRUE(DdlAffectsTable("ALTER  TABLE   articles  ADD  COLUMN status INT", "articles"));

  // Test various ALTER TABLE operations
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE articles DROP COLUMN status", "articles"));
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE articles MODIFY COLUMN title VARCHAR(500)", "articles"));
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE articles ADD INDEX idx_status (status)", "articles"));

  // Test different table name should not match
  EXPECT_FALSE(DdlAffectsTable("ALTER TABLE users ADD COLUMN email VARCHAR(255)", "articles"));
}

/**
 * @brief Test DdlAffectsTable with non-matching statements
 */
TEST(BinlogParsingTest, DdlAffectsTable_NonMatching) {
  // Test SELECT statements
  EXPECT_FALSE(DdlAffectsTable("SELECT * FROM articles", "articles"));

  // Test INSERT statements
  EXPECT_FALSE(DdlAffectsTable("INSERT INTO articles VALUES (1, 'title', 'content')", "articles"));

  // Test UPDATE statements
  EXPECT_FALSE(DdlAffectsTable("UPDATE articles SET title='new title' WHERE id=1", "articles"));

  // Test DELETE statements
  EXPECT_FALSE(DdlAffectsTable("DELETE FROM articles WHERE id=1", "articles"));

  // Test CREATE TABLE statements (different table)
  EXPECT_FALSE(DdlAffectsTable("CREATE TABLE users (id INT PRIMARY KEY)", "articles"));

  // Test empty string
  EXPECT_FALSE(DdlAffectsTable("", "articles"));

  // Test partial keyword matches should not match
  EXPECT_FALSE(DdlAffectsTable("TRUNCATE_TABLE articles", "articles"));
  EXPECT_FALSE(DdlAffectsTable("DROPTABLE articles", "articles"));
  EXPECT_FALSE(DdlAffectsTable("ALTERTABLE articles", "articles"));
}

/**
 * @brief Test DdlAffectsTable with edge cases
 */
TEST(BinlogParsingTest, DdlAffectsTable_EdgeCases) {
  // Test table name as substring of another table name
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE articles_backup", "articles"));
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE old_articles", "articles"));

  // Test with semicolons
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE TABLE articles;", "articles"));
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE articles;", "articles"));

  // Test with multiple statements (should match if any affects the table)
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE users; DROP TABLE articles;", "articles"));

  // Test with comments (simplified - real parser may need to handle comments)
  EXPECT_TRUE(DdlAffectsTable("/* comment */ DROP TABLE articles", "articles"));

  // Table names match byte-exactly unless the source folds case (lower_case_table_names != 0)
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE ARTICLES", "articles"));
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE ARTICLES", "articles", {}, true));
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE Articles", "articles", {}, true));
}

/**
 * @brief Test DdlAffectsTable with RENAME TABLE statements
 */
TEST(BinlogParsingTest, DdlAffectsTable_RenameTable) {
  // RENAME TABLE old_name TO target_table
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE articles TO articles_new", "articles"));
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE old_articles TO articles", "articles"));

  // Case insensitive
  EXPECT_TRUE(DdlAffectsTable("rename table articles to articles_new", "articles"));

  // With backticks
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE `articles` TO `articles_new`", "articles"));
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE `old` TO `articles`", "articles"));

  // Multiple spaces/tabs
  EXPECT_TRUE(DdlAffectsTable("RENAME  TABLE   articles   TO   articles_new", "articles"));

  // Non-matching: neither source nor target is the monitored table
  EXPECT_FALSE(DdlAffectsTable("RENAME TABLE users TO users_old", "articles"));

  // Table name as substring should not match
  EXPECT_FALSE(DdlAffectsTable("RENAME TABLE articles_backup TO articles_old", "articles"));

  // Multi-table rename: RENAME TABLE a TO b, c TO d
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE users TO users_old, articles TO articles_old", "articles"));
}

/**
 * @brief Test DdlAffectsTable security - no regex injection
 */
TEST(BinlogParsingTest, DdlAffectsTable_Security) {
  // Test that special regex characters in table names don't cause issues
  // (Since we removed regex, these should be treated as literal characters)

  // Test with special characters that would be regex metacharacters
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE test.*", "articles"));
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE test+", "articles"));
  EXPECT_FALSE(DdlAffectsTable("DROP TABLE test[abc]", "articles"));

  // Test that very long strings don't cause performance issues
  std::string long_query = "SELECT * FROM ";
  for (int i = 0; i < 1000; ++i) {
    long_query += "table" + std::to_string(i) + ", ";
  }
  long_query += "articles";

  // This should complete quickly (no ReDoS vulnerability)
  auto start = std::chrono::steady_clock::now();
  bool result = DdlAffectsTable(long_query, "articles");
  auto end = std::chrono::steady_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();

  EXPECT_FALSE(result);  // Not a DDL statement
  EXPECT_LT(duration, 100) << "Query parsing took too long (possible ReDoS): " << duration << "ms";
}

TEST(BinlogParsingTest, QueryDdlEventCarriesCurrentGtid) {
  TableMetadataCache cache;
  config::TableConfig table_config;
  table_config.name = "articles";

  auto event = BuildQueryEvent("testdb", "ALTER TABLE articles ADD COLUMN status INT");
  std::unordered_map<std::string, server::TableContext*> table_contexts;
  auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:10", cache, table_contexts,
                                                    &table_config, false, "+00:00");

  ASSERT_EQ(events.size(), 1);
  EXPECT_EQ(events[0].type, BinlogEventType::DDL);
  EXPECT_EQ(events[0].table_name, "articles");
  EXPECT_EQ(events[0].gtid, "uuid:10");
}

TEST(BinlogParsingTest, XidEventProducesCommitMarkerWithCurrentGtid) {
  auto event = test::BinlogEventBuilder::BuildHeader(mybinlog::EventType::kXidEvent);
  test::BinlogEventBuilder::AppendLittleEndian64(event, 123);  // xid
  test::BinlogEventBuilder::AppendLittleEndian32(event, 0);    // checksum placeholder
  test::BinlogEventBuilder::FixEventSizeWithChecksum(event);

  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;
  auto events =
      BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:11", cache, table_contexts, nullptr, true);

  ASSERT_EQ(events.size(), 1);
  EXPECT_EQ(events[0].type, BinlogEventType::COMMIT);
  EXPECT_EQ(events[0].gtid, "uuid:11");
}

TEST(BinlogParsingTest, QueryCommitEventProducesCommitMarkerWithCurrentGtid) {
  auto event = BuildQueryEvent("testdb", "  commit  ");

  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;
  auto events =
      BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:12", cache, table_contexts, nullptr, true);

  ASSERT_EQ(events.size(), 1);
  EXPECT_EQ(events[0].type, BinlogEventType::COMMIT);
  EXPECT_EQ(events[0].gtid, "uuid:12");
}

TEST(BinlogParsingTest, QueryCommitEventWithoutGtidIsIgnored) {
  auto event = BuildQueryEvent("testdb", "COMMIT");

  TableMetadataCache cache;
  std::unordered_map<std::string, server::TableContext*> table_contexts;
  auto events =
      BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "", cache, table_contexts, nullptr, true);

  EXPECT_TRUE(events.empty());
}

TEST(BinlogParsingTest, QueryTransactionBoundariesDistinguishStandaloneAndExplicitTransactions) {
  using Boundary = BinlogEventParser::QueryTransactionBoundary;

  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("BEGIN"), Boundary::kBegin);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary(" start transaction read only; "), Boundary::kBegin);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("XA START 'xid'"), Boundary::kUnsupportedXa);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("XA BEGIN 'xid'"), Boundary::kUnsupportedXa);

  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("COMMIT WORK"), Boundary::kEnd);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary(" rollback; "), Boundary::kEnd);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("XA COMMIT 'xid'"), Boundary::kUnsupportedXa);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("XA ROLLBACK 'xid'"), Boundary::kUnsupportedXa);

  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("ROLLBACK TO SAVEPOINT sp"), Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("SAVEPOINT sp"), Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("CREATE TABLE ignored (id INT)"), Boundary::kNone);
}

TEST(BinlogParsingTest, QueryTransactionBoundaryIgnoresCommentsAndOptionalWords) {
  using Boundary = BinlogEventParser::QueryTransactionBoundary;

  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("ROLLBACK WORK TO SAVEPOINT s"), Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("rollback work to s"), Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("/* app */ ROLLBACK TO SAVEPOINT s"), Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("/* c */ XA END 'x'"), Boundary::kUnsupportedXa);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("# c\nXA PREPARE 'x'"), Boundary::kUnsupportedXa);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("/* c */ BEGIN"), Boundary::kBegin);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("/* c */ COMMIT"), Boundary::kEnd);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("COMMIT;"), Boundary::kEnd);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("COMMIT AND NO CHAIN"), Boundary::kEnd);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("ROLLBACK WORK"), Boundary::kEnd);
}

TEST(BinlogParsingTest, IndexDdlOnConfiguredTableIsEmittedForRevalidation) {
  config::TableConfig config;
  config.name = "articles";
  for (const char* query : {"DROP INDEX uq_pk ON articles", "CREATE UNIQUE INDEX uq ON articles (id)"}) {
    auto event = BuildQueryEvent("app", query);
    TableMetadataCache cache;
    const std::unordered_map<std::string, server::TableContext*> table_contexts;
    auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:14", cache, table_contexts,
                                                      &config, false);
    ASSERT_EQ(events.size(), 1) << query;
    EXPECT_EQ(events[0].type, BinlogEventType::DDL) << query;
    EXPECT_EQ(events[0].ddl_type, DDLType::kAlter) << query;
  }
}

TEST(BinlogParsingTest, CommentedQueryCommitProducesCommitMarker) {
  for (const char* query : {"/* app */ COMMIT", "COMMIT;", "commit work"}) {
    auto event = BuildQueryEvent("testdb", query);
    TableMetadataCache cache;
    std::unordered_map<std::string, server::TableContext*> table_contexts;
    auto events = BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:13", cache, table_contexts,
                                                      nullptr, true);
    ASSERT_EQ(events.size(), 1) << query;
    EXPECT_EQ(events[0].type, BinlogEventType::COMMIT) << query;
  }
}

TEST(BinlogParsingTest, IgnoredStandaloneQueryProgressIsFailClosed) {
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("GRANT SELECT ON db.* TO 'reader'@'%'"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE DATABASE IF NOT EXISTS testdb"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE TABLE IF NOT EXISTS unrelated (id BIGINT PRIMARY KEY)"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE INDEX lookup_idx ON unrelated (value)"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("ANALYZE TABLE unrelated"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE VIEW unrelated_view AS SELECT value FROM unrelated"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery(
      "CREATE TRIGGER unrelated_trigger BEFORE INSERT ON unrelated FOR EACH ROW SET NEW.value = NEW.value"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("FLUSH PRIVILEGES"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("ALTER TABLE unrelated ADD COLUMN value INT"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("SAVEPOINT before_optional_work"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("ROLLBACK TO SAVEPOINT before_optional_work"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("RELEASE SAVEPOINT before_optional_work"));

  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("INSERT INTO articles VALUES (1, 'lost')"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("UPDATE articles SET content = 'lost'"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("DELETE FROM articles"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("REPLACE INTO articles VALUES (1, 'lost')"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("LOAD DATA INFILE '/tmp/x' INTO TABLE articles"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("FLUSH TABLES WITH READ LOCK"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("CALL mutate_articles()"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("CREATE TABLE"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE TABLE IF EXISTS articles (id BIGINT)"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE TEMPORARY TABLE articles (id BIGINT)"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE OR REPLACE TABLE articles (id BIGINT)"));
  // The reader calls this only after ParseBinlogEvent has already emitted
  // configured-table DDL. Reaching it for CREATE TABLE therefore means that
  // the statement concerns no configured table.
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CREATE TABLE articles (id BIGINT PRIMARY KEY)"));

  // Comments never hide the statement MySQL executes.
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("# maintenance\nINSERT INTO articles VALUES (1, 'lost')"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("/*!40000 INSERT INTO articles VALUES (1, 'lost') */"));
  // Every statement of a multi-statement event must be safe.
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("CREATE INDEX i ON unrelated (v); DELETE FROM articles"));
  // A table DDL whose names cannot be read may name a configured table.
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("TRUNCATE TABLE"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("DROP TABLE IF EXISTS"));
}

TEST(BinlogParsingTest, IgnoredQueryWithUnlistedVerbFailsClosed) {
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("WITH c AS (SELECT 1 AS id) UPDATE articles SET content = 'x'"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("WITH c AS (SELECT 1 AS id) DELETE FROM articles"));
  // A data-changing stored function is logged as the SELECT or DO that invoked it.
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("SELECT mutate_articles()"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("DO mutate_articles()"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("SET STATEMENT max_statement_time=1 FOR DELETE FROM articles"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("(SELECT mutate_articles())"));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("UNKNOWNVERB articles"));

  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("REVOKE SELECT ON db.* FROM 'reader'@'%'"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("SET PASSWORD FOR 'reader'@'%' = 'x'"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("OPTIMIZE TABLE unrelated"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("DROP USER 'reader'@'%'"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("BEGIN"));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("COMMIT"));
}

TEST(BinlogParsingTest, StoredProgramDefinitionIsSafeDespiteItsBody) {
  for (const char* query : {
           "CREATE DEFINER=`root`@`%` PROCEDURE purge() BEGIN DELETE FROM articles; TRUNCATE articles; END",
           "CREATE OR REPLACE DEFINER=CURRENT_USER() FUNCTION f() RETURNS INT BEGIN UPDATE articles SET n = 1; "
           "RETURN 1; END",
           "CREATE DEFINER='app'@'localhost' TRIGGER t AFTER INSERT ON a FOR EACH ROW BEGIN DELETE FROM articles; END",
           "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO BEGIN DELETE FROM articles; END",
           "ALTER DEFINER=`root`@`%` EVENT e DO BEGIN DELETE FROM articles; END",
           "CREATE AGGREGATE FUNCTION agg(x INT) RETURNS INT BEGIN RETURN x; END",
           "DROP PROCEDURE IF EXISTS purge",
           "ALTER PROCEDURE purge COMMENT 'x'",
       }) {
    EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery(query)) << query;
  }
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("CREATE TABLE t (id INT); DELETE FROM articles"));
}

TEST(BinlogParsingTest, StoredProgramBodyNeverReachesTheConfiguredTableClassifier) {
  config::TableConfig config;
  config.name = "articles";
  TableMetadataCache cache;
  const std::unordered_map<std::string, server::TableContext*> table_contexts;

  for (const char* query : {
           "CREATE PROCEDURE p() BEGIN SELECT 1; TRUNCATE TABLE articles; END",
           "CREATE TRIGGER t AFTER INSERT ON a FOR EACH ROW BEGIN UPDATE articles SET n = 1; DROP TABLE articles; END",
       }) {
    const auto event = BuildQueryEvent("app", query);
    EXPECT_TRUE(
        BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:1", cache, table_contexts, &config, false)
            .empty())
        << query;
    EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery(query)) << query;
  }
}

TEST(BinlogParsingTest, CreateTableStartTransactionIsATransactionBoundary) {
  using Boundary = BinlogEventParser::QueryTransactionBoundary;

  const std::string ctas = "CREATE TABLE `articles_copy` (\n  `id` int NOT NULL\n) START TRANSACTION ENGINE=InnoDB";
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary(ctas), Boundary::kBegin);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary(R"(CREATE TABLE "t" ("id" int) START TRANSACTION)",
                                                                mygramdb::mysql::QueryLexOptions{true, false}),
            Boundary::kBegin);
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery(ctas));

  // MariaDB logs the original statement; its GTID flags open the group instead.
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("CREATE TABLE t AS SELECT * FROM s"), Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("CREATE TABLE `t` (`id` int) ENGINE=InnoDB"),
            Boundary::kNone);
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary("CREATE TABLE t (id int); START TRANSACTION"),
            Boundary::kNone);
}

namespace {

void AppendLittleEndianMode(std::vector<uint8_t>& status_vars, uint64_t sql_mode) {
  status_vars.push_back(1);  // Q_SQL_MODE_CODE
  mygramdb::mysql::test::BinlogEventBuilder::AppendLittleEndian64(status_vars, sql_mode);
}

}  // namespace

TEST(BinlogParsingTest, ExtractQueryStringReadsAnsiQuotesFromTheSqlModeStatusVariable) {
  using mygramdb::mysql::test::BinlogEventBuilder;
  constexpr uint64_t kAnsiQuotes = 0x4;
  constexpr uint64_t kOtherModes = 0x20000 | 0x400;

  const auto extract = [](const std::vector<uint8_t>& status_vars) {
    const auto event = BinlogEventBuilder::BuildQueryEventWithStatusVars("app", "TRUNCATE TABLE t", status_vars);
    return BinlogEventParser::ExtractQueryString(event.data(), event.size());
  };

  auto plain = extract({});
  ASSERT_TRUE(plain.has_value());
  EXPECT_EQ(plain->database, "app");
  EXPECT_EQ(plain->query, "TRUNCATE TABLE t");
  EXPECT_FALSE(plain->lex_options.ansi_quotes);
  EXPECT_FALSE(plain->lex_options.no_backslash_escapes);

  // Q_FLAGS2_CODE precedes Q_SQL_MODE_CODE in a real event.
  std::vector<uint8_t> status_vars = {0, 0, 0, 0, 0};
  AppendLittleEndianMode(status_vars, kAnsiQuotes | kOtherModes);
  status_vars.insert(status_vars.end(), {4, 33, 0, 33, 0, 33, 0});  // Q_CHARSET_CODE after it
  auto ansi = extract(status_vars);
  ASSERT_TRUE(ansi.has_value());
  EXPECT_TRUE(ansi->lex_options.ansi_quotes);
  EXPECT_EQ(ansi->query, "TRUNCATE TABLE t");

  status_vars = {0, 0, 0, 0, 0};
  AppendLittleEndianMode(status_vars, kOtherModes);
  EXPECT_FALSE(extract(status_vars)->lex_options.ansi_quotes);

  // Variables that precede the mode are skipped by their own lengths.
  status_vars = {2, 3, 's', 't', 'd', 0};                                   // Q_CATALOG_CODE: length, name, NUL
  status_vars.insert(status_vars.end(), {6, 3, 's', 't', 'd'});             // Q_CATALOG_NZ_CODE
  status_vars.insert(status_vars.end(), {11, 1, 'u', 2, 'h', 'h'});         // Q_INVOKER
  status_vars.insert(status_vars.end(), {12, 2, 'a', 0, 'b', 0});           // Q_UPDATED_DB_NAMES
  status_vars.insert(status_vars.end(), {12, 200});                         // over the cap: no names follow
  status_vars.insert(status_vars.end(), {130, 4, 1, 0, 0, 0, 0, 0, 0, 0});  // MariaDB Q_GTID_FLAGS3 + seq
  AppendLittleEndianMode(status_vars, kAnsiQuotes);
  EXPECT_TRUE(extract(status_vars)->lex_options.ansi_quotes);

  // An unknown code ends the walk, as it does in the server; so does a cut-off variable.
  // The mode is then unknown, which is not the same as off.
  status_vars = {0xFE, 0, 0};
  AppendLittleEndianMode(status_vars, kAnsiQuotes);
  EXPECT_FALSE(extract(status_vars)->sql_mode_known);
  status_vars = {1, 0x04, 0, 0, 0};
  EXPECT_FALSE(extract(status_vars)->sql_mode_known);
  status_vars = {14, 0, 0, 0, 0, 0, 0, 0, 0};  // Q_COMMIT_TS is not decoded by the server either
  AppendLittleEndianMode(status_vars, kAnsiQuotes);
  EXPECT_FALSE(extract(status_vars)->sql_mode_known);
  EXPECT_TRUE(plain->sql_mode_known);
}

/**
 * @brief A statement whose mode is unknown is judged under every quoting mode.
 */
TEST(BinlogParsingTest, UnknownSqlModeIsJudgedUnderEveryQuotingMode) {
  using mygramdb::mysql::QueryEventData;
  using mygramdb::mysql::test::BinlogEventBuilder;
  config::TableConfig config;
  config.name = "articles";
  TableMetadataCache cache;
  const std::unordered_map<std::string, server::TableContext*> table_contexts;

  // Read with ANSI_QUOTES the span is an identifier, so the DROP is real; read without it,
  // the backslash hides it inside a string.
  const std::string query = R"(DROP TABLE "a\", articles)";
  const std::vector<uint8_t> unknown_vars = {0xFE, 0, 0};
  const auto unknown_event = BinlogEventBuilder::BuildQueryEventWithStatusVars("app", query, unknown_vars);
  const auto events = BinlogEventParser::ParseBinlogEvent(unknown_event.data(), unknown_event.size(), "uuid:1", cache,
                                                          table_contexts, &config, false);
  ASSERT_EQ(events.size(), 1U);
  EXPECT_EQ(events[0].ddl_type, DDLType::kDrop);

  // Without NO_BACKSLASH_ESCAPES the quote is escaped and DELETE hides in a string; with it, DELETE runs.
  QueryEventData data;
  data.query = R"(SET @a = '\'; DELETE FROM articles; SET @b = ')";
  data.sql_mode_known = true;
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery(data));
  data.sql_mode_known = false;
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery(data));
  data.query = "XA START 'x'";
  EXPECT_EQ(BinlogEventParser::ClassifyQueryTransactionBoundary(data),
            BinlogEventParser::QueryTransactionBoundary::kUnsupportedXa);
}

/**
 * @brief Under an unknown sql_mode, the most destructive reading of the event wins.
 */
TEST(BinlogParsingTest, UnknownSqlModeTakesTheMostDestructiveDdlAcrossModes) {
  using mygramdb::mysql::test::BinlogEventBuilder;
  config::TableConfig config;
  config.name = "articles";
  TableMetadataCache cache;
  const std::unordered_map<std::string, server::TableContext*> table_contexts;

  // With backslash escapes the DROP sits inside the comment string; with NO_BACKSLASH_ESCAPES it runs.
  const std::string query = R"(ALTER TABLE articles COMMENT '\'; DROP TABLE articles; SELECT ')";
  const std::vector<uint8_t> unknown_vars = {0xFE, 0, 0};
  const auto event = BinlogEventBuilder::BuildQueryEventWithStatusVars("app", query, unknown_vars);
  const auto events =
      BinlogEventParser::ParseBinlogEvent(event.data(), event.size(), "uuid:1", cache, table_contexts, &config, false);
  ASSERT_EQ(events.size(), 1U);
  EXPECT_EQ(events[0].ddl_type, DDLType::kDrop);
}

TEST(BinlogParsingTest, ExtractQueryStringReadsNoBackslashEscapesFromTheSqlModeStatusVariable) {
  using mygramdb::mysql::test::BinlogEventBuilder;
  constexpr uint64_t kNoBackslashEscapes = 1ULL << 20;
  constexpr uint64_t kAnsiQuotes = 0x4;

  const auto extract = [](uint64_t mode) {
    std::vector<uint8_t> status_vars;
    AppendLittleEndianMode(status_vars, mode);
    const auto event = BinlogEventBuilder::BuildQueryEventWithStatusVars("app", "TRUNCATE TABLE t", status_vars);
    return BinlogEventParser::ExtractQueryString(event.data(), event.size());
  };

  auto literal = extract(kNoBackslashEscapes | 0x20000);
  ASSERT_TRUE(literal.has_value());
  EXPECT_TRUE(literal->lex_options.no_backslash_escapes);
  EXPECT_FALSE(literal->lex_options.ansi_quotes);

  auto both = extract(kNoBackslashEscapes | kAnsiQuotes);
  ASSERT_TRUE(both.has_value());
  EXPECT_TRUE(both->lex_options.no_backslash_escapes);
  EXPECT_TRUE(both->lex_options.ansi_quotes);

  auto neither = extract(0x20000);
  ASSERT_TRUE(neither.has_value());
  EXPECT_FALSE(neither->lex_options.no_backslash_escapes);
}

TEST(BinlogParsingTest, NoBackslashEscapesFromTheEventChangesWhereItsDdlStarts) {
  using mygramdb::mysql::test::BinlogEventBuilder;
  config::TableConfig config;
  config.name = "articles";
  TableMetadataCache cache;
  const std::unordered_map<std::string, server::TableContext*> table_contexts;
  const std::string query = R"(SET @path = 'C:\'; DROP TABLE articles)";

  std::vector<uint8_t> status_vars;
  AppendLittleEndianMode(status_vars, 1ULL << 20);
  const auto literal_event = BinlogEventBuilder::BuildQueryEventWithStatusVars("app", query, status_vars);
  const auto literal_events = BinlogEventParser::ParseBinlogEvent(literal_event.data(), literal_event.size(), "uuid:1",
                                                                  cache, table_contexts, &config, false);
  ASSERT_EQ(literal_events.size(), 1U);
  EXPECT_EQ(literal_events[0].ddl_type, DDLType::kDrop);

  const auto default_event = BuildQueryEvent("app", query);
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(default_event.data(), default_event.size(), "uuid:1", cache,
                                                  table_contexts, &config, false)
                  .empty());
}

TEST(BinlogParsingTest, DdlTableNamesMatchByteExactlyUnlessTheSourceFoldsCase) {
  server::TableContext ctx;
  ctx.name = "Articles";
  ctx.config.name = "Articles";
  ctx.config.database = "AppDb";
  std::unordered_map<std::string, server::TableContext*> table_contexts;
  table_contexts.emplace("AppDb.Articles", &ctx);
  TableMetadataCache cache;

  const auto folded = BuildQueryEvent("appdb", "TRUNCATE TABLE articles");
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(folded.data(), folded.size(), "uuid:1", cache, table_contexts,
                                                  nullptr, true, "+00:00", false)
                  .empty());
  const auto matched = BinlogEventParser::ParseBinlogEvent(folded.data(), folded.size(), "uuid:1", cache,
                                                           table_contexts, nullptr, true, "+00:00", true);
  ASSERT_EQ(matched.size(), 1U);
  EXPECT_EQ(matched[0].table_name, "AppDb.Articles");
  EXPECT_EQ(matched[0].ddl_type, DDLType::kTruncate);

  const auto exact = BuildQueryEvent("AppDb", "TRUNCATE TABLE Articles");
  EXPECT_EQ(BinlogEventParser::ParseBinlogEvent(exact.data(), exact.size(), "uuid:1", cache, table_contexts, nullptr,
                                                true, "+00:00", false)
                .size(),
            1U);

  EXPECT_FALSE(DdlAffectsTable("DROP TABLE ARTICLES", "articles"));
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE ARTICLES", "articles", {}, true));
}

TEST(BinlogParsingTest, AnsiQuotesFromTheEventChangesHowItsDdlIsRead) {
  using mygramdb::mysql::test::BinlogEventBuilder;

  config::TableConfig config;
  config.name = "articles";
  TableMetadataCache cache;
  const std::unordered_map<std::string, server::TableContext*> table_contexts;
  const std::string query = R"(DROP TABLE "a\", articles)";

  std::vector<uint8_t> status_vars;
  AppendLittleEndianMode(status_vars, 0x4);
  const auto ansi_event = BinlogEventBuilder::BuildQueryEventWithStatusVars("app", query, status_vars);
  const auto ansi_events = BinlogEventParser::ParseBinlogEvent(ansi_event.data(), ansi_event.size(), "uuid:1", cache,
                                                               table_contexts, &config, false);
  ASSERT_EQ(ansi_events.size(), 1U);
  EXPECT_EQ(ansi_events[0].ddl_type, DDLType::kDrop);

  const auto default_event = BuildQueryEvent("app", query);
  EXPECT_TRUE(BinlogEventParser::ParseBinlogEvent(default_event.data(), default_event.size(), "uuid:1", cache,
                                                  table_contexts, &config, false)
                  .empty());
}

TEST(BinlogParsingTest, IgnoredDdlPrefixCoversOnlyTheStatementItLeads) {
  const std::vector<std::string> prefixes = {"REPAIR TABLE", "CHECK TABLE tmp_"};
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("REPAIR TABLE unrelated", prefixes));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("  repair table unrelated", prefixes));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("/* maintenance */ REPAIR TABLE unrelated", prefixes));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("CHECK TABLE tmp_work", prefixes));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("CHECK TABLE other", prefixes));
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("REPAIR TABLE unrelated", {}));

  // Every statement must be safe or prefixed on its own.
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("REPAIR TABLE unrelated; DELETE FROM articles", prefixes));
  EXPECT_TRUE(BinlogEventParser::IsSafeIgnoredQuery("REPAIR TABLE unrelated; ANALYZE TABLE unrelated", prefixes));
  // The prefix text inside a quoted span is not the statement's start.
  EXPECT_FALSE(BinlogEventParser::IsSafeIgnoredQuery("DELETE FROM articles WHERE note = 'REPAIR TABLE'", prefixes));
}

/**
 * @brief ROLLBACK statement is not treated as DDL
 */
TEST(BinlogParsingTest, RollbackStatementNotTreatedAsDDL) {
  std::vector<std::string> rollback_statements = {
      "ROLLBACK", "rollback", "ROLLBACK;", "  ROLLBACK  ", "ROLLBACK TO SAVEPOINT sp1", "ROLLBACK TO sp1",
  };

  for (const auto& stmt : rollback_statements) {
    bool is_ddl = DdlAffectsTable(stmt, "articles");
    EXPECT_FALSE(is_ddl) << "ROLLBACK statement should not be treated as DDL: " << stmt;
  }
}

/**
 * @brief BEGIN statement is not treated as DDL
 */
TEST(BinlogParsingTest, BeginStatementNotTreatedAsDDL) {
  std::vector<std::string> begin_statements = {
      "BEGIN",
      "begin",
      "BEGIN;",
      "  BEGIN  ",
      "START TRANSACTION",
      "START TRANSACTION READ ONLY",
      "START TRANSACTION WITH CONSISTENT SNAPSHOT",
  };

  for (const auto& stmt : begin_statements) {
    bool is_ddl = DdlAffectsTable(stmt, "articles");
    EXPECT_FALSE(is_ddl) << "BEGIN statement should not be treated as DDL: " << stmt;
  }
}

/**
 * @brief COMMIT statement is not treated as DDL
 */
TEST(BinlogParsingTest, CommitStatementNotTreatedAsDDL) {
  std::vector<std::string> commit_statements = {
      "COMMIT", "commit", "COMMIT;", "  COMMIT  ", "COMMIT WORK",
  };

  for (const auto& stmt : commit_statements) {
    bool is_ddl = DdlAffectsTable(stmt, "articles");
    EXPECT_FALSE(is_ddl) << "COMMIT statement should not be treated as DDL: " << stmt;
  }
}

/**
 * @brief XA transaction statements are not treated as DDL
 */
TEST(BinlogParsingTest, XAStatementsNotTreatedAsDDL) {
  std::vector<std::string> xa_statements = {
      "XA START 'xid1'",    "XA END 'xid1'", "XA PREPARE 'xid1'", "XA COMMIT 'xid1'",
      "XA ROLLBACK 'xid1'", "XA RECOVER",    "xa commit 'xid1'",  "xa rollback 'xid1'",
  };

  for (const auto& stmt : xa_statements) {
    bool is_ddl = DdlAffectsTable(stmt, "articles");
    EXPECT_FALSE(is_ddl) << "XA statement should not be treated as DDL: " << stmt;
  }
}

/**
 * @brief SAVEPOINT statements are not treated as DDL
 */
TEST(BinlogParsingTest, SavepointStatementsNotTreatedAsDDL) {
  std::vector<std::string> savepoint_statements = {
      "SAVEPOINT sp1",
      "RELEASE SAVEPOINT sp1",
      "savepoint my_savepoint",
  };

  for (const auto& stmt : savepoint_statements) {
    bool is_ddl = DdlAffectsTable(stmt, "articles");
    EXPECT_FALSE(is_ddl) << "SAVEPOINT statement should not be treated as DDL: " << stmt;
  }
}

/**
 * @brief SET statements are not treated as DDL
 */
TEST(BinlogParsingTest, SetStatementsNotTreatedAsDDL) {
  std::vector<std::string> set_statements = {
      "SET autocommit=0",
      "SET @var = 1",
      "SET NAMES utf8mb4",
      "SET SESSION sql_mode = ''",
      "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
  };

  for (const auto& stmt : set_statements) {
    bool is_ddl = DdlAffectsTable(stmt, "articles");
    EXPECT_FALSE(is_ddl) << "SET statement should not be treated as DDL: " << stmt;
  }
}

/**
 * @brief Actual DDL statements are still correctly detected
 */
TEST(BinlogParsingTest, DDLStatementsStillDetected) {
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE articles", "articles"));
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE IF EXISTS articles", "articles"));
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE articles ADD COLUMN foo INT", "articles"));
  EXPECT_TRUE(DdlAffectsTable("TRUNCATE TABLE articles", "articles"));

  EXPECT_FALSE(DdlAffectsTable("DROP TABLE other_table", "articles"));
  EXPECT_FALSE(DdlAffectsTable("ALTER TABLE other_table ADD COLUMN foo INT", "articles"));
}

/**
 * @brief Table name that looks like transaction keyword is still detected in DDL
 */
TEST(BinlogParsingTest, TableNameLooksLikeTransactionKeyword) {
  EXPECT_TRUE(DdlAffectsTable("DROP TABLE rollback", "rollback"));
  EXPECT_TRUE(DdlAffectsTable("ALTER TABLE rollback ADD COLUMN x INT", "rollback"));

  EXPECT_FALSE(DdlAffectsTable("ROLLBACK", "rollback"));

  EXPECT_TRUE(DdlAffectsTable("DROP TABLE begin", "begin"));
  EXPECT_FALSE(DdlAffectsTable("BEGIN", "begin"));
}

// ============================================================================
// RENAME TABLE multi-pair regression tests
// ============================================================================

/**
 * @brief Regression test: RENAME TABLE with multiple pairs finds target in later pair
 *
 * Verifies that DdlAffectsTable correctly finds the target table
 * when it appears as the destination in a multi-pair RENAME statement.
 * The skip loop must advance past non-matching table names.
 */
TEST(BinlogParsingTest, RenameTableMultiplePairsTargetInDestination) {
  // Target table appears only as destination in the second pair
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE users TO users_old, new_articles TO articles", "articles"));

  // Target table appears only as source in the second pair
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE users TO users_old, articles TO articles_archive", "articles"));

  // Target table is not in any pair
  EXPECT_FALSE(DdlAffectsTable("RENAME TABLE users TO users_old, posts TO posts_old", "articles"));

  // Three pairs, target in the last pair
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE a TO b, c TO d, articles TO articles_v2", "articles"));

  // Three pairs, target in the last pair as destination
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE a TO b, c TO d, old_tbl TO articles", "articles"));

  // With backticks in multi-pair
  EXPECT_TRUE(DdlAffectsTable("RENAME TABLE `users` TO `users_old`, `articles` TO `articles_new`", "articles"));

  // Case insensitive multi-pair
  EXPECT_TRUE(DdlAffectsTable("rename table users to users_old, ARTICLES to articles_new", "articles", {}, true));
}

#endif  // USE_MYSQL
