/**
 * @file initial_loader_integration_test.cpp
 * @brief Integration tests of the initial load against a live source
 */

#ifdef USE_MYSQL

#include <gtest/gtest.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "loader/initial_loader.h"
#include "mysql/binlog_filter_evaluator.h"
#include "mysql/text_materializer.h"
#include "mysql_test_helpers.h"
#include "storage/document_store.h"
#include "storage/dump_format_limits.h"
#include "utils/datetime_converter.h"

namespace mygramdb::loader {

TEST(InitialLoaderIntegrationTest, LoadsConfiguredDatabaseWhenSameTableExistsInDefaultDatabase) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection loader_connection(connection_config);
  auto loader_connect = loader_connection.Connect("initial-loader-cross-database-test");
  ASSERT_TRUE(loader_connect) << "MySQL connection failed: " << loader_connect.error().message();

  mysql::Connection writer_connection(connection_config);
  auto writer_connect = writer_connection.Connect("initial-loader-cross-database-writer");
  ASSERT_TRUE(writer_connect) << writer_connect.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string database = "mygram_it_source_db_" + suffix;
  const std::string table = "same_articles_" + suffix;
  const std::string qualified_source = "`" + database + "`.`" + table + "`";
  const std::string default_table = "`" + table + "`";

  auto cleanup = [&]() {
    (void)writer_connection.ExecuteUpdate("DROP TABLE IF EXISTS " + default_table);
    (void)writer_connection.ExecuteUpdate("DROP DATABASE IF EXISTS `" + database + "`");
  };
  cleanup();

  ASSERT_TRUE(writer_connection.ExecuteUpdate("CREATE DATABASE `" + database + "`"));
  ASSERT_TRUE(writer_connection.ExecuteUpdate("CREATE TABLE " + default_table +
                                              " (id VARCHAR(32) PRIMARY KEY, content TEXT) ENGINE=InnoDB"));
  ASSERT_TRUE(writer_connection.ExecuteUpdate("CREATE TABLE " + qualified_source +
                                              " (id VARCHAR(32) PRIMARY KEY, content TEXT) ENGINE=InnoDB"));
  ASSERT_TRUE(
      writer_connection.ExecuteUpdate("INSERT INTO " + default_table + " VALUES ('wrong', 'default database row')"));
  ASSERT_TRUE(
      writer_connection.ExecuteUpdate("INSERT INTO " + qualified_source + " VALUES ('right', 'configured source')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;

  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(loader_connection, index, store, table_config);
  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();

  EXPECT_EQ(store.Size(), 1);
  EXPECT_TRUE(store.GetDocId("right").has_value());
  EXPECT_FALSE(store.GetDocId("wrong").has_value());
  auto source_doc_id = store.GetDocId("right");
  ASSERT_TRUE(source_doc_id.has_value());
  EXPECT_EQ(store.GetNormalizedText(*source_doc_id), std::optional<std::string>{"configured source"});

  cleanup();
}

/**
 * @brief Cancelling mid-stream returns without reading the rest of the table.
 *
 * Freeing an unbuffered result drains every row still on the wire, so a
 * cancelled load of a large table would take as long as a complete one.
 */
TEST(InitialLoaderIntegrationTest, CancellationDoesNotDrainTheRemainingRows) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection writer(connection_config);
  auto writer_connect = writer.Connect("initial-loader-cancel-writer");
  ASSERT_TRUE(writer_connect) << "MySQL connection failed: " << writer_connect.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "cancel_drain_" + suffix;
  const std::string quoted_table = "`" + table + "`";
  auto cleanup = [&]() { (void)writer.ExecuteUpdate("DROP TABLE IF EXISTS " + quoted_table); };
  cleanup();
  ASSERT_TRUE(
      writer.ExecuteUpdate("CREATE TABLE " + quoted_table + " (id INT PRIMARY KEY, content MEDIUMTEXT) ENGINE=InnoDB"));
  const std::string recursion_setting =
      writer.GetFlavor() == mysql::ServerFlavor::kMariaDB ? "max_recursive_iterations" : "cte_max_recursion_depth";
  ASSERT_TRUE(writer.ExecuteUpdate("SET SESSION " + recursion_setting + " = 100000"));
  ASSERT_TRUE(
      writer.ExecuteUpdate("INSERT INTO " + quoted_table +
                           " WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 40000)"
                           " SELECT n, REPEAT('x', 4096) FROM seq"));

  // Baseline: how long streaming every row takes on this server.
  mysql::Connection baseline(connection_config);
  ASSERT_TRUE(baseline.Connect("initial-loader-cancel-baseline"));
  const auto drain_start = std::chrono::steady_clock::now();
  {
    auto stream = baseline.ExecuteStreaming("SELECT id, content FROM " + quoted_table);
    ASSERT_TRUE(stream) << stream.error().message();
    while (mysql_fetch_row(stream->get()) != nullptr) {
    }
  }
  const auto full_drain = std::chrono::steady_clock::now() - drain_start;

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;
  config::BuildConfig build_config;
  build_config.batch_size = 100;

  mysql::Connection loader_connection(connection_config);
  ASSERT_TRUE(loader_connection.Connect("initial-loader-cancel-test"));
  auto gtid_mode_enabled = loader_connection.IsGTIDModeEnabled();
  ASSERT_TRUE(gtid_mode_enabled) << "Failed to query MySQL GTID mode";
  ASSERT_TRUE(*gtid_mode_enabled) << "MySQL GTID mode is not enabled";
  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(loader_connection, index, store, table_config, {}, build_config);
  std::chrono::steady_clock::time_point cancelled_at;
  auto result = loader.Load([&](const LoadProgress&) {
    if (!loader.IsCancelled()) {
      cancelled_at = std::chrono::steady_clock::now();
      loader.Cancel();
    }
  });
  const auto after_cancel = std::chrono::steady_clock::now() - cancelled_at;

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("cancelled"), std::string::npos) << result.error().message();
  EXPECT_LT(store.Size(), 40000U);
  EXPECT_LT(after_cancel, full_drain / 4)
      << "cancel took " << std::chrono::duration_cast<std::chrono::milliseconds>(after_cancel).count()
      << " ms; a full drain takes " << std::chrono::duration_cast<std::chrono::milliseconds>(full_drain).count()
      << " ms";
  cleanup();
}

TEST(InitialLoaderIntegrationTest, CanonicalizesEnumSetDecimalAndTemporalValues) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection connection(connection_config);
  auto connect = connection.Connect("initial-loader-canonical-values-test");
  ASSERT_TRUE(connect) << "MySQL connection failed: " << connect.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "canonical_values_" + suffix;
  const std::string quoted_table = "`" + table + "`";
  auto cleanup = [&]() { (void)connection.ExecuteUpdate("DROP TABLE IF EXISTS " + quoted_table); };
  cleanup();

  ASSERT_TRUE(connection.ExecuteUpdate("CREATE TABLE " + quoted_table +
                                       " (amount DECIMAL(15,2) PRIMARY KEY, status ENUM('draft','published') NOT NULL,"
                                       " tags SET('red','green','blue') NOT NULL, born_on DATE NOT NULL,"
                                       " happened_at DATETIME(6) NOT NULL, published_at TIMESTAMP(6) NOT NULL,"
                                       " elapsed TIME(6) NOT NULL) ENGINE=InnoDB"));
  ASSERT_TRUE(
      connection.ExecuteUpdate("INSERT INTO " + quoted_table +
                               " VALUES (1234.56, 'published', 'red,blue', '1960-01-01',"
                               " '1960-01-01 00:00:00.123456', '2024-01-02 00:00:00.654321', '-10:20:30.654321')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "amount";
  table_config.text_source.concat = {"status", "tags"};
  table_config.text_source.delimiter = "|";
  table_config.ngram_size = 1;
  table_config.filters = {
      {"born_on", "date", false, false, ""},
      {"happened_at", "datetime", false, false, ""},
      {"published_at", "timestamp", false, false, ""},
      {"elapsed", "time", false, false, ""},
  };

  config::MysqlConfig mysql_config;
  mysql_config.datetime_timezone = "+00:00";
  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(connection, index, store, table_config, mysql_config);
  auto load = loader.Load();
  ASSERT_TRUE(load) << load.error().message();

  auto doc_id = store.GetDocId("1234.56");
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(store.GetNormalizedText(*doc_id), std::optional<std::string>{"published|red,blue"});

  auto born_on = store.GetFilterValue(*doc_id, "born_on");
  ASSERT_TRUE(born_on.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(*born_on));
  EXPECT_EQ(std::get<int64_t>(*born_on), -315619200);

  auto elapsed = store.GetFilterValue(*doc_id, "elapsed");
  ASSERT_TRUE(elapsed.has_value());
  ASSERT_TRUE(std::holds_alternative<storage::TimeValue>(*elapsed));
  EXPECT_EQ(std::get<storage::TimeValue>(*elapsed).seconds, -(10 * 3600 + 20 * 60 + 30));

  cleanup();
}

TEST(InitialLoaderIntegrationTest, RejectsExpandedTextBeforeFlushingSnapshotBatch) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection writer(connection_config);
  auto writer_connect = writer.Connect("initial-loader-text-limit-writer");
  ASSERT_TRUE(writer_connect) << "MySQL connection failed: " << writer_connect.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "text_limit_" + suffix;
  const std::string quoted_table = "`" + table + "`";
  struct TableCleanup {
    mysql::Connection& connection;
    const std::string& table;
    ~TableCleanup() { (void)connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); }
  } cleanup{writer, quoted_table};

  ASSERT_TRUE(writer.ExecuteUpdate("CREATE TABLE " + quoted_table +
                                   " (id VARCHAR(32) PRIMARY KEY, content MEDIUMTEXT) ENGINE=InnoDB"));
  ASSERT_TRUE(writer.ExecuteUpdate("INSERT INTO " + quoted_table +
                                   " VALUES ('a_valid', 'valid text'), ('z_expanded', "
                                   "REPEAT(CONVERT(0xEFB7BA USING utf8mb4), 508401))"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 2;
  config::BuildConfig build_config;
  build_config.batch_size = 2;

  index::Index index(2);
  constexpr size_t kCompatibilityCharacterCount = 508401;
  constexpr std::string_view kCompatibilityCharacter = "\xEF\xB7\xBA";  // U+FDFA
  {
    std::string source_probe;
    source_probe.reserve(kCompatibilityCharacterCount * kCompatibilityCharacter.size());
    for (size_t i = 0; i < kCompatibilityCharacterCount; ++i) {
      source_probe.append(kCompatibilityCharacter);
    }
    const std::string normalized_probe = index.NormalizeText(source_probe);
    ASSERT_EQ(source_probe.size(), 1'525'203U);
    ASSERT_EQ(normalized_probe.size(), 16'777'233U);
    ASSERT_GT(normalized_probe.size(), storage::dump_format_limits::docstore::kMaxNormalizedTextLength);
  }

  mysql::Connection loader_connection(connection_config);
  auto loader_connect = loader_connection.Connect("initial-loader-text-limit-test");
  ASSERT_TRUE(loader_connect) << "MySQL connection failed: " << loader_connect.error().message();
  storage::DocumentStore store;
  InitialLoader loader(loader_connection, index, store, table_config, {}, build_config);
  auto load = loader.Load();
  ASSERT_FALSE(load.has_value());
  EXPECT_EQ(load.error().code(), mygram::utils::ErrorCode::kStorageWriteError);
  EXPECT_NE(load.error().message().find("normalized_text length 16777233"), std::string::npos)
      << load.error().message();
  EXPECT_EQ(loader.GetProcessedRows(), 0U);
  EXPECT_EQ(store.Size(), 0U);
}

TEST(InitialLoaderIntegrationTest, CommitJustBeforeSnapshotStartIsNotLost) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection loader_connection(connection_config);
  auto loader_connect = loader_connection.Connect("initial-loader-gtid-interleaving-test");
  ASSERT_TRUE(loader_connect) << "MySQL connection failed: " << loader_connect.error().message();
  auto gtid_mode_enabled = loader_connection.IsGTIDModeEnabled();
  ASSERT_TRUE(gtid_mode_enabled) << "Failed to query MySQL GTID mode";
  ASSERT_TRUE(*gtid_mode_enabled) << "GTID mode is required";

  mysql::Connection writer_connection(connection_config);
  auto writer_connect = writer_connection.Connect("initial-loader-gtid-interleaving-writer");
  ASSERT_TRUE(writer_connect) << writer_connect.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_gtid_interleave_" + suffix;
  auto cleanup = [&]() { (void)writer_connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); };
  cleanup();
  ASSERT_TRUE(writer_connection.ExecuteUpdate("CREATE TABLE " + table +
                                              " (id VARCHAR(32) PRIMARY KEY, content TEXT) ENGINE=InnoDB"));
  ASSERT_TRUE(writer_connection.ExecuteUpdate("INSERT INTO " + table + " VALUES ('1', 'baseline alpha')"));

  auto before_result = loader_connection.GetExecutedGTID();
  ASSERT_TRUE(before_result) << before_result.error().message();
  std::string before_gtid = *before_result;
  before_gtid.erase(
      std::remove_if(before_gtid.begin(), before_gtid.end(), [](unsigned char chr) { return std::isspace(chr); }),
      before_gtid.end());

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;
  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(loader_connection, index, store, table_config);
  loader.SetBeforeSnapshotHookForTest(
      [&]() { EXPECT_TRUE(writer_connection.ExecuteUpdate("INSERT INTO " + table + " VALUES ('2', 'racing beta')")); });

  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();
  if (loader_connection.GetFlavor() == mysql::ServerFlavor::kMariaDB) {
    // MariaDB reports the exact position of the snapshot, which already holds the raced row.
    auto after_result = writer_connection.GetExecutedGTID();
    ASSERT_TRUE(after_result) << after_result.error().message();
    EXPECT_EQ(loader.GetStartGTID(), *after_result);
  } else {
    EXPECT_EQ(loader.GetStartGTID(), before_gtid);
  }
  EXPECT_EQ(store.Size(), 2U);
  EXPECT_TRUE(store.GetDocId("1").has_value());
  EXPECT_TRUE(store.GetDocId("2").has_value());

  auto mysql_count = writer_connection.Execute("SELECT COUNT(*) FROM " + table);
  ASSERT_TRUE(mysql_count) << mysql_count.error().message();
  MYSQL_ROW row = mysql_fetch_row(mysql_count->get());
  ASSERT_NE(row, nullptr);
  EXPECT_EQ(std::stoull(row[0]), store.Size());
  cleanup();
}

TEST(InitialLoaderIntegrationTest, EmbeddedNulValuesAreLoadedWithoutTruncation) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection connection(connection_config);
  auto connect_result = connection.Connect("initial-loader-embedded-nul-test");
  ASSERT_TRUE(connect_result) << "MySQL connection failed: " << connect_result.error().message();
  auto gtid_mode_enabled = connection.IsGTIDModeEnabled();
  ASSERT_TRUE(gtid_mode_enabled) << "Failed to query MySQL GTID mode";
  ASSERT_TRUE(*gtid_mode_enabled) << "MySQL GTID mode is required";

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_embedded_nul_" + suffix;
  auto cleanup = [&]() { (void)connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); };
  cleanup();

  ASSERT_TRUE(connection.ExecuteUpdate("CREATE TABLE " + table +
                                       " (id VARBINARY(32) PRIMARY KEY, content BLOB NOT NULL, "
                                       "category VARBINARY(32)) ENGINE=InnoDB"));
  ASSERT_TRUE(connection.ExecuteUpdate("INSERT INTO " + table +
                                       " VALUES (X'6162006364', X'707265006e6565646c65', X'72656400626c7565'), "
                                       "(X'6162006566', X'70726500737566666978', X'677265656e0079656c6c6f77')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;
  config::FilterConfig category;
  category.name = "category";
  category.type = "string";
  table_config.filters.push_back(category);

  index::Index index(1);
  storage::DocumentStore store;
  loader::InitialLoader loader(connection, index, store, table_config);
  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();

  const std::string expected_pk("ab\0cd", 5);
  const std::string expected_text("pre\0needle", 10);
  const std::string expected_filter("red\0blue", 8);
  auto doc_id = store.GetDocId(expected_pk);
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(store.GetPrimaryKey(*doc_id), expected_pk);
  EXPECT_EQ(store.GetNormalizedText(*doc_id), expected_text);
  auto filter_value = store.GetFilterValue(*doc_id, "category");
  ASSERT_TRUE(filter_value.has_value());
  ASSERT_TRUE(std::holds_alternative<std::string>(*filter_value));
  EXPECT_EQ(std::get<std::string>(*filter_value), expected_filter);
  EXPECT_EQ(index.SearchAnd({"n"}), (std::vector<storage::DocId>{*doc_id}));

  const std::string second_pk("ab\0ef", 5);
  const std::string second_text("pre\0suffix", 10);
  const std::string second_filter("green\0yellow", 12);
  auto second_doc_id = store.GetDocId(second_pk);
  ASSERT_TRUE(second_doc_id.has_value());
  EXPECT_NE(*second_doc_id, *doc_id);
  EXPECT_EQ(store.GetPrimaryKey(*second_doc_id), second_pk);
  EXPECT_EQ(store.GetNormalizedText(*second_doc_id), second_text);
  auto second_filter_value = store.GetFilterValue(*second_doc_id, "category");
  ASSERT_TRUE(second_filter_value.has_value());
  ASSERT_TRUE(std::holds_alternative<std::string>(*second_filter_value));
  EXPECT_EQ(std::get<std::string>(*second_filter_value), second_filter);

  cleanup();
}

TEST(InitialLoaderIntegrationTest, EmptyStringPrimaryKeyIsLoaded) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection connection(connection_config);
  auto connect_result = connection.Connect("initial-loader-empty-primary-key-test");
  ASSERT_TRUE(connect_result) << "MySQL connection failed: " << connect_result.error().message();
  auto gtid_mode_enabled = connection.IsGTIDModeEnabled();
  ASSERT_TRUE(gtid_mode_enabled) << "Failed to query MySQL GTID mode";
  ASSERT_TRUE(*gtid_mode_enabled) << "MySQL GTID mode is required";

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_empty_primary_key_" + suffix;
  auto cleanup = [&]() { (void)connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); };
  cleanup();

  ASSERT_TRUE(connection.ExecuteUpdate("CREATE TABLE " + table +
                                       " (id VARCHAR(32) PRIMARY KEY, content TEXT NOT NULL) ENGINE=InnoDB"));
  ASSERT_TRUE(connection.ExecuteUpdate("INSERT INTO " + table + " VALUES ('', 'empty primary key document')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;

  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(connection, index, store, table_config);
  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();

  auto doc_id = store.GetDocId("");
  ASSERT_TRUE(doc_id.has_value());
  EXPECT_EQ(store.GetPrimaryKey(*doc_id), "");
  EXPECT_EQ(store.GetOriginalText(*doc_id), std::optional<std::string>("empty primary key document"));

  cleanup();
}

TEST(InitialLoaderIntegrationTest, SessionTimezoneAndTimestampFilterUseOneEpochContract) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection loader_connection(connection_config);
  auto loader_connect = loader_connection.Connect("initial-loader-timestamp-timezone-test");
  ASSERT_TRUE(loader_connect) << "MySQL connection failed: " << loader_connect.error().message();
  mysql::Connection writer_connection(connection_config);
  auto writer_connect = writer_connection.Connect("initial-loader-timestamp-timezone-writer");
  ASSERT_TRUE(writer_connect) << "MySQL writer connection failed: " << writer_connect.error().message();

  auto timezone_result = loader_connection.Execute("SELECT @@session.time_zone");
  ASSERT_TRUE(timezone_result) << timezone_result.error().message();
  MYSQL_ROW timezone_row = mysql_fetch_row(timezone_result->get());
  ASSERT_NE(timezone_row, nullptr);
  ASSERT_NE(timezone_row[0], nullptr);
  EXPECT_STREQ(timezone_row[0], "+00:00");

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_timestamp_tz_" + suffix;
  auto cleanup = [&]() { (void)writer_connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); };
  cleanup();

  ASSERT_TRUE(writer_connection.ExecuteUpdate("CREATE TABLE " + table +
                                              " (id VARCHAR(32) PRIMARY KEY, content TEXT NOT NULL, "
                                              "published_at TIMESTAMP NULL) ENGINE=InnoDB"));
  ASSERT_TRUE(writer_connection.ExecuteUpdate("SET SESSION time_zone = '+09:00'"));
  ASSERT_TRUE(writer_connection.ExecuteUpdate("INSERT INTO " + table +
                                              " VALUES ('1', 'timestamp boundary', '2026-01-01 00:30:00')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;
  config::RequiredFilterConfig published_filter;
  published_filter.name = "published_at";
  published_filter.type = "timestamp";
  published_filter.op = "=";
  published_filter.value = "2026-01-01 00:30:00";
  table_config.required_filters.push_back(published_filter);

  config::MysqlConfig mysql_config;
  mysql_config.datetime_timezone = "+09:00";
  index::Index index(1);
  storage::DocumentStore store;
  loader::InitialLoader loader(loader_connection, index, store, table_config, mysql_config);
  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();

  auto expected_epoch = mygram::utils::ParseDatetimeValue(published_filter.value, mysql_config.datetime_timezone);
  ASSERT_TRUE(expected_epoch.has_value());
  auto doc_id = store.GetDocId("1");
  ASSERT_TRUE(doc_id.has_value());
  auto snapshot_value = store.GetFilterValue(*doc_id, "published_at");
  ASSERT_TRUE(snapshot_value.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(*snapshot_value));
  EXPECT_EQ(std::get<int64_t>(*snapshot_value), *expected_epoch);

  mysql::RowData binlog_row;
  binlog_row.primary_key = "1";
  binlog_row.columns["published_at"] = std::to_string(*expected_epoch);
  mysql::UnconvertedFilterText binlog_unconverted;
  auto binlog_filters = mysql::BinlogFilterEvaluator::ExtractAllFilters(
      binlog_row, table_config, mysql_config.datetime_timezone, binlog_unconverted);
  ASSERT_TRUE(binlog_filters.contains("published_at"));
  EXPECT_EQ(binlog_filters.at("published_at"), *snapshot_value);
  EXPECT_TRUE(mysql::BinlogFilterEvaluator::EvaluateRequiredFilters(binlog_filters, binlog_unconverted, table_config,
                                                                    mysql_config.datetime_timezone));

  cleanup();
}

TEST(InitialLoaderIntegrationTest, ConcatDelimiterAndEmptyDocumentsMatchBinlogMaterializer) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection connection(connection_config);
  auto connect_result = connection.Connect("initial-loader-text-materializer-test");
  ASSERT_TRUE(connect_result) << "MySQL connection failed: " << connect_result.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_text_materializer_" + suffix;
  auto cleanup = [&]() { (void)connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); };
  cleanup();

  ASSERT_TRUE(connection.ExecuteUpdate("CREATE TABLE " + table +
                                       " (id VARCHAR(32) PRIMARY KEY, title TEXT NULL, middle TEXT NULL, "
                                       "body TEXT NULL) ENGINE=InnoDB"));
  ASSERT_TRUE(
      connection.ExecuteUpdate("INSERT INTO " + table + " VALUES ('1', 'alpha', '', 'beta'), ('2', '', NULL, '')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.concat = {"title", "middle", "body"};
  table_config.text_source.delimiter = "|";
  table_config.ngram_size = 1;

  index::Index index(1);
  storage::DocumentStore store;
  loader::InitialLoader loader(connection, index, store, table_config);
  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();

  ASSERT_EQ(store.Size(), 2);
  auto first_doc_id = store.GetDocId("1");
  auto empty_doc_id = store.GetDocId("2");
  ASSERT_TRUE(first_doc_id.has_value());
  ASSERT_TRUE(empty_doc_id.has_value());
  EXPECT_EQ(store.GetNormalizedText(*first_doc_id), std::optional<std::string>{"alpha|beta"});
  // Empty normalized text is represented sparsely as no doc_texts_ entry,
  // while the document itself remains addressable by primary key.
  EXPECT_FALSE(store.GetNormalizedText(*empty_doc_id).has_value());

  mysql::RowData binlog_row;
  binlog_row.columns["title"] = "alpha";
  binlog_row.columns["middle"] = "";
  binlog_row.columns["body"] = "beta";
  auto binlog_text = mysql::MaterializeTextSource(binlog_row, table_config.text_source);
  EXPECT_EQ(binlog_text.state, mysql::TextValueState::kPresent);
  EXPECT_EQ(binlog_text.value, store.GetNormalizedText(*first_doc_id));

  cleanup();
}

TEST(InitialLoaderIntegrationTest, EmptyStringRequiredFilterLoadsOnlyMatchingRows) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection connection(connection_config);
  auto connect_result = connection.Connect("initial-loader-empty-required-filter-test");
  ASSERT_TRUE(connect_result) << "MySQL connection failed: " << connect_result.error().message();

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_empty_required_filter_" + suffix;
  auto cleanup = [&]() { (void)connection.ExecuteUpdate("DROP TABLE IF EXISTS " + table); };
  cleanup();

  ASSERT_TRUE(connection.ExecuteUpdate("CREATE TABLE " + table +
                                       " (id VARCHAR(32) PRIMARY KEY, content TEXT NOT NULL, "
                                       "status VARCHAR(32) NOT NULL) ENGINE=InnoDB"));
  ASSERT_TRUE(connection.ExecuteUpdate("INSERT INTO " + table +
                                       " VALUES ('1', 'included text', ''), ('2', 'excluded text', 'active')"));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;
  config::RequiredFilterConfig required_filter;
  required_filter.name = "status";
  required_filter.type = "varchar";
  required_filter.op = "=";
  required_filter.value = "";
  table_config.required_filters.push_back(required_filter);

  index::Index index(1);
  storage::DocumentStore store;
  loader::InitialLoader loader(connection, index, store, table_config);
  auto load_result = loader.Load();
  ASSERT_TRUE(load_result) << load_result.error().message();

  EXPECT_EQ(store.Size(), 1);
  EXPECT_TRUE(store.GetDocId("1").has_value());
  EXPECT_FALSE(store.GetDocId("2").has_value());
  cleanup();
}

TEST(InitialLoaderIntegrationTest, CancellationStopsStreamingLoadWithoutDrainingWholeTable) {
  if (!mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  auto connection_config = mysql::testing::GetMySQLTestConfig();
  mysql::Connection loader_connection(connection_config);
  auto loader_connect = loader_connection.Connect("initial-loader-stream-cancel-test");
  ASSERT_TRUE(loader_connect) << "MySQL connection failed: " << loader_connect.error().message();
  auto gtid_mode_enabled = loader_connection.IsGTIDModeEnabled();
  ASSERT_TRUE(gtid_mode_enabled) << "Failed to query MySQL GTID mode";
  ASSERT_TRUE(*gtid_mode_enabled) << "MySQL GTID mode is not enabled";

  mysql::Connection writer_connection(connection_config);
  ASSERT_TRUE(writer_connection.Connect("initial-loader-stream-cancel-writer"));

  const auto suffix = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count() & 0x7fffffff);
  const std::string table = "mygram_it_stream_cancel_" + suffix;
  auto cleanup = [&]() { (void)writer_connection.ExecuteUpdate("DROP TABLE IF EXISTS `" + table + "`"); };
  cleanup();

  ASSERT_TRUE(writer_connection.ExecuteUpdate("CREATE TABLE `" + table +
                                              "` (id INT PRIMARY KEY, content TEXT NOT NULL) ENGINE=InnoDB"));
  std::ostringstream insert;
  insert << "INSERT INTO `" << table << "` VALUES ";
  constexpr int kRows = 50;
  for (int row = 1; row <= kRows; ++row) {
    if (row > 1) {
      insert << ",";
    }
    insert << "(" << row << ",'streamed row " << row << "')";
  }
  ASSERT_TRUE(writer_connection.ExecuteUpdate(insert.str()));

  config::TableConfig table_config;
  table_config.name = table;
  table_config.database = connection_config.database;
  table_config.primary_key = "id";
  table_config.text_source.column = "content";
  table_config.ngram_size = 1;
  config::BuildConfig build_config;
  build_config.batch_size = 10;

  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(loader_connection, index, store, table_config, {}, build_config);
  size_t progress_calls = 0;
  auto load_result = loader.Load([&](const LoadProgress& progress) {
    ++progress_calls;
    EXPECT_EQ(progress.total_rows, 0U);
    loader.Cancel();
  });

  ASSERT_FALSE(load_result);
  EXPECT_NE(load_result.error().message().find("cancelled"), std::string::npos);
  EXPECT_TRUE(loader.IsCancelled());
  EXPECT_EQ(progress_calls, 1U);
  EXPECT_EQ(loader.GetProcessedRows(), 10U);
  EXPECT_EQ(store.Size(), 10U);
  EXPECT_TRUE(loader.SnapshotQuerySent());
  EXPECT_FALSE(loader_connection.IsConnected())
      << "An abandoned unbuffered result must discard its connection instead of issuing commands out of sync";

  cleanup();
}

}  // namespace mygramdb::loader

#endif  // USE_MYSQL
