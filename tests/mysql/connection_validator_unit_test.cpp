/**
 * @file connection_validator_unit_test.cpp
 * @brief Unit tests for ConnectionValidator (no MySQL connection required)
 */

#ifdef USE_MYSQL

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "fake_mysql_server.h"
#include "mybinlog/disposition.h"
#include "mybinlog/event_types.h"
#include "mysql/connection.h"
#include "mysql/connection_validator.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/sql_utils.h"

namespace mygramdb::mysql {

struct ConnectionValidatorTestAccess {
  static mygram::utils::Expected<std::string, mygram::utils::Error> CanonicalMySQLGtidPosition(
      std::string_view gtid_set) {
    return ConnectionValidator::CanonicalMySQLGtidPosition(gtid_set);
  }
  static mygram::utils::Expected<void, mygram::utils::Error> CheckMariaDBPositionNotPurged(
      const std::string& processed_position, const std::string& purge_boundary) {
    return ConnectionValidator::CheckMariaDBPositionNotPurged(processed_position, purge_boundary);
  }
};

// ============================================================================
// Unit Tests (no MySQL connection required)
// ============================================================================

TEST(ConnectionValidatorUnitTest, ValidationResultDefaultState) {
  ValidationResult result;
  EXPECT_FALSE(result.valid);
  EXPECT_TRUE(result.error_message.empty());
  EXPECT_FALSE(result.server_uuid.has_value());
}

TEST(ConnectionValidatorUnitTest, OnlyTheSameMySqlServerProvesItsHistoryWasReset) {
  using mybinlog::ServerFlavor;
  for (const auto flavor : {ServerFlavor::kMySQL, ServerFlavor::kMariaDB}) {
    for (const bool same_server : {false, true}) {
      EXPECT_EQ(ConnectionValidator::ClassifyPosition(PositionState::kOk, flavor, same_server), std::nullopt);
      EXPECT_EQ(ConnectionValidator::ClassifyPosition(PositionState::kPurged, flavor, same_server),
                ReplayObstacle::kPurged);
      const auto not_covered = ConnectionValidator::ClassifyPosition(PositionState::kNotCovered, flavor, same_server);
      EXPECT_EQ(not_covered.has_value(), same_server && flavor == ServerFlavor::kMySQL);
    }
  }
  EXPECT_EQ(ConnectionValidator::ClassifyPosition(PositionState::kNotCovered, ServerFlavor::kMySQL, true),
            ReplayObstacle::kSourceReset);
}

TEST(ConnectionValidatorUnitTest, ValidationResultBoolConversion) {
  ValidationResult success;
  success.valid = true;
  ValidationResult failure;
  failure.valid = false;
  EXPECT_TRUE(static_cast<bool>(success));
  EXPECT_FALSE(static_cast<bool>(failure));
  if (success) {
    SUCCEED() << "Bool conversion works for success";
  } else {
    FAIL() << "Bool conversion failed for success";
  }
  if (!failure) {
    SUCCEED() << "Bool conversion works for failure";
  } else {
    FAIL() << "Bool conversion failed for failure";
  }
}

TEST(ConnectionValidatorUnitTest, ValidTableNamePatterns) {
  const std::vector<std::string> valid_names = {"articles", "user_profiles", "tbl$1",        "test-table",
                                                "Table123", "注文 履歴",     "archive.2026", "quote'name"};
  for (const auto& name : valid_names) {
    EXPECT_TRUE(ConnectionValidator::IsValidIdentifier(name)) << "Table name '" << name << "' should be valid";
  }
}

TEST(ConnectionValidatorUnitTest, InvalidTableNamePatterns) {
  const std::vector<std::string> invalid_names = {"", std::string("table\0name", 10)};
  for (const auto& name : invalid_names) {
    EXPECT_FALSE(ConnectionValidator::IsValidIdentifier(name));
  }
}

TEST(ConnectionValidatorUnitTest, RequiredTableDisplayNameIncludesDatabase) {
  ConnectionValidator::RequiredTable table{"archive_db", "articles"};
  EXPECT_EQ(table.DisplayName(), "archive_db.articles");

  ConnectionValidator::RequiredTable legacy_table{"", "articles"};
  EXPECT_EQ(legacy_table.DisplayName(), "articles");
}

TEST(ConnectionValidatorUnitTest, IdentifierValidationCoversDatabaseAndTableNames) {
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("app_db"));
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("articles-2026"));
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("tenant$1"));
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("app.db"));
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("app db"));
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("顧客データ"));
  EXPECT_TRUE(ConnectionValidator::IsValidIdentifier("app';DROP"));

  EXPECT_FALSE(ConnectionValidator::IsValidIdentifier(""));
  EXPECT_FALSE(ConnectionValidator::IsValidIdentifier(std::string("app\0db", 6)));
}

TEST(ConnectionValidatorUnitTest, BinlogChecksumValidationRequiresCRC32) {
  EXPECT_TRUE(ConnectionValidator::IsSupportedBinlogChecksumValue("CRC32"));
  EXPECT_TRUE(ConnectionValidator::IsSupportedBinlogChecksumValue("crc32"));

  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogChecksumValue("NONE"));
  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogChecksumValue(""));
}

TEST(ConnectionValidatorUnitTest, BinlogFormatValidationRequiresRow) {
  EXPECT_TRUE(ConnectionValidator::IsSupportedBinlogFormatValue("ROW"));
  EXPECT_TRUE(ConnectionValidator::IsSupportedBinlogFormatValue("row"));

  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogFormatValue("STATEMENT"));
  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogFormatValue("MIXED"));
  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogFormatValue(""));
}

TEST(ConnectionValidatorUnitTest, MariaDBCompressedEventsAreExplicitlyFailClosed) {
  using mybinlog::EventType;
  const auto is_compressed = [](EventType type) {
    return mybinlog::ClassifyEvent(type, ServerFlavor::kMariaDB).disposition == mybinlog::Disposition::kCompressed;
  };

  EXPECT_TRUE(is_compressed(EventType::kMariaDBQueryCompressedEvent));
  EXPECT_TRUE(is_compressed(EventType::kMariaDBWriteRowsCompressedEventV1));
  EXPECT_TRUE(is_compressed(EventType::kMariaDBUpdateRowsCompressedEventV1));
  EXPECT_TRUE(is_compressed(EventType::kMariaDBDeleteRowsCompressedEventV1));
  EXPECT_TRUE(is_compressed(EventType::kMariaDBWriteRowsCompressedEvent));
  EXPECT_TRUE(is_compressed(EventType::kMariaDBUpdateRowsCompressedEvent));
  EXPECT_TRUE(is_compressed(EventType::kMariaDBDeleteRowsCompressedEvent));
  EXPECT_FALSE(is_compressed(EventType::kMariaDBGtidEvent));
  EXPECT_FALSE(is_compressed(EventType::kWriteRowsEvent));

  EXPECT_STREQ(mybinlog::EventTypeName(EventType::kMariaDBWriteRowsCompressedEvent),
               "MARIADB_WRITE_ROWS_COMPRESSED_EVENT");
  EXPECT_STREQ(mybinlog::EventTypeName(EventType::kMariaDBWriteRowsCompressedEventV1),
               "MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1");
}

/**
 * @brief A tagged executed GTID set, as MySQL 8.4 prints it, is a valid position for the consistency check
 */
TEST(ConnectionValidatorUnitTest, TaggedExecutedGtidSetPassesTheConsistencyCheck) {
  auto tagged = ConnectionValidatorTestAccess::CanonicalMySQLGtidPosition(
      "01020304-0506-0708-090a-0b0c0d0e0f10:1-100:TAG:1-5,11111111-2222-3333-4444-555555555555:7");
  ASSERT_TRUE(tagged.has_value()) << tagged.error().message();
  EXPECT_EQ(*tagged,
            "01020304-0506-0708-090a-0b0c0d0e0f10:1-100,01020304-0506-0708-090a-0b0c0d0e0f10:tag:1-5,"
            "11111111-2222-3333-4444-555555555555:7");

  auto invalid =
      ConnectionValidatorTestAccess::CanonicalMySQLGtidPosition("01020304-0506-0708-090a-0b0c0d0e0f10:my-tag:100");
  ASSERT_FALSE(invalid.has_value());
  EXPECT_EQ(invalid.error().code(), mygram::utils::ErrorCode::kMySQLInvalidGTID);
}

TEST(ConnectionValidatorUnitTest, ExecutedPositionQueryReadsTheSourceBinlogPosition) {
  EXPECT_STREQ(GetBinlogExecutedPositionQuery(ServerFlavor::kMariaDB), "SELECT @@GLOBAL.gtid_binlog_pos");
  EXPECT_STREQ(GetBinlogExecutedPositionQuery(ServerFlavor::kMySQL), "SELECT @@GLOBAL.gtid_executed");
}

TEST(ConnectionValidatorUnitTest, BinlogRowMetadataMustBeFull) {
  EXPECT_TRUE(ConnectionValidator::IsSupportedBinlogRowMetadataValue("FULL"));
  EXPECT_TRUE(ConnectionValidator::IsSupportedBinlogRowMetadataValue("full"));
  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogRowMetadataValue("MINIMAL"));
  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogRowMetadataValue("NO_LOG"));
  EXPECT_FALSE(ConnectionValidator::IsSupportedBinlogRowMetadataValue(""));
}

TEST(ConnectionValidatorUnitTest, BinlogStorageEngineIsEnabledOnlyWhenItNamesAnEngine) {
  EXPECT_FALSE(ConnectionValidator::IsBinlogStorageEngineEnabled(""));
  EXPECT_FALSE(ConnectionValidator::IsBinlogStorageEngineEnabled("  "));
  EXPECT_TRUE(ConnectionValidator::IsBinlogStorageEngineEnabled("innodb"));
}

TEST(ConnectionValidatorUnitTest, MariaDBReplicaRoleComesFromGtidSlavePos) {
  EXPECT_FALSE(ConnectionValidator::HasAppliedReplicatedGtids(""));
  EXPECT_FALSE(ConnectionValidator::HasAppliedReplicatedGtids("  "));
  EXPECT_TRUE(ConnectionValidator::HasAppliedReplicatedGtids("0-1-100"));
  EXPECT_TRUE(ConnectionValidator::HasAppliedReplicatedGtids("0-1-100,1-2-5"));
}

TEST(ConnectionValidatorUnitTest, ReplicaMustLogReplicatedWrites) {
  using mygram::utils::ErrorCode;

  // A server that is not a replica needs no setting.
  EXPECT_TRUE(ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMySQL, false, std::nullopt).has_value());
  EXPECT_TRUE(ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMariaDB, false, "OFF").has_value());

  EXPECT_TRUE(ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMySQL, true, "ON").has_value());
  EXPECT_TRUE(ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMariaDB, true, "ON").has_value());

  auto mysql_off = ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMySQL, true, "OFF");
  ASSERT_FALSE(mysql_off.has_value());
  EXPECT_EQ(mysql_off.error().code(), ErrorCode::kMySQLBinlogError);
  EXPECT_NE(mysql_off.error().message().find("log_replica_updates=OFF"), std::string::npos);

  auto mariadb_off = ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMariaDB, true, "OFF");
  ASSERT_FALSE(mariadb_off.has_value());
  EXPECT_NE(mariadb_off.error().message().find("log_slave_updates=OFF"), std::string::npos);

  // A replica whose setting cannot be read fails closed.
  EXPECT_FALSE(ConnectionValidator::EvaluateLogReplicaUpdates(ServerFlavor::kMySQL, true, std::nullopt).has_value());
}

/**
 * @brief A MariaDB position behind the oldest binlog's starting position is rejected before the stream opens.
 */
TEST(ConnectionValidatorUnitTest, MariaDBPositionBehindThePurgeBoundaryIsRejected) {
  const std::string boundary = "0-1-100,1-2-5";

  EXPECT_TRUE(ConnectionValidatorTestAccess::CheckMariaDBPositionNotPurged("0-1-100,1-2-5", boundary).has_value());
  // Server IDs change on failover; only the per-domain sequence matters.
  EXPECT_TRUE(ConnectionValidatorTestAccess::CheckMariaDBPositionNotPurged("0-3-150,1-4-9", boundary).has_value());
  EXPECT_TRUE(ConnectionValidatorTestAccess::CheckMariaDBPositionNotPurged("0-1-1", "").has_value());

  for (const char* position : {"0-1-99,1-2-5", "0-1-150"}) {
    auto purged = ConnectionValidatorTestAccess::CheckMariaDBPositionNotPurged(position, boundary);
    ASSERT_FALSE(purged.has_value()) << position;
    EXPECT_EQ(purged.error().code(), mygram::utils::ErrorCode::kMySQLReplicationError) << position;
    EXPECT_NE(purged.error().message().find("Run SYNC"), std::string::npos) << purged.error().message();
  }
}

// ============================================================================
// Error Tests (no MySQL connection required)
// ============================================================================

TEST(ConnectionValidatorErrorTest, ValidateServerNotConnected) {
  Connection::Config config;
  config.host = "127.0.0.1";
  config.user = "test";
  config.password = "test";
  config.database = "test";
  Connection conn(config);
  std::vector<std::string> required_tables = {"test_table"};
  auto result = ConnectionValidator::ValidateServer(conn, required_tables);
  EXPECT_FALSE(result.valid);
  EXPECT_FALSE(result.error_message.empty());
  EXPECT_THAT(result.error_message, ::testing::HasSubstr("Connection is not active"));
  ASSERT_TRUE(result.error_code.has_value());
  EXPECT_EQ(*result.error_code, mygram::utils::ErrorCode::kMySQLDisconnected);
}

TEST(ConnectionValidatorErrorTest, ValidateServerAcceptsDatabaseQualifiedRequiredTables) {
  Connection::Config config;
  config.host = "127.0.0.1";
  config.user = "test";
  config.password = "test";
  config.database = "default_db";
  Connection conn(config);
  std::vector<ConnectionValidator::RequiredTable> required_tables = {
      {"default_db", "articles"},
      {"archive_db", "articles"},
  };

  auto result = ConnectionValidator::ValidateServer(conn, required_tables);

  EXPECT_FALSE(result.valid);
  EXPECT_THAT(result.error_message, ::testing::HasSubstr("Connection is not active"));
}

/**
 * @brief What ValidateServer reports for a source it accepts, one with a refused setting and one that is another server
 */
TEST(ConnectionValidatorServerTest, ReportsTheOutcomeAndTheServerIdentity) {
  using mygram::utils::ErrorCode;
  using Row = std::vector<std::optional<std::string>>;
  constexpr const char* kUuid = "a1b2c3d4-e5f6-1234-5678-90abcdef1234";
  const struct {
    const char* description;
    const char* binlog_format;
    std::optional<std::string> expected_uuid;
    std::optional<ErrorCode> error_code;
    const char* message;
    bool identified;
  } cases[] = {{"accepted", "ROW", kUuid, std::nullopt, "", true},
               {"refused setting", "STATEMENT", kUuid, ErrorCode::kMySQLBinlogError, "binlog_format=STATEMENT", true},
               {"another server", "ROW", "another-uuid", ErrorCode::kMySQLReplicationError,
                "MySQL server UUID changed from another-uuid", false}};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.description);
    testing::FakeMysqlServer::Session session;
    session.answers = {{"@@GLOBAL.server_uuid", {Row{kUuid}}},
                       {"@@GLOBAL.gtid_executed", {Row{std::string(kUuid) + ":1-5"}}},
                       {"INFORMATION_SCHEMA.TABLES", {Row{"1"}}},
                       {"SHOW REPLICA STATUS", {Row{"a replica"}}}};
    const std::vector<std::pair<std::string, std::string>> variables = {{"log_bin", "ON"},
                                                                        {"gtid_mode", "ON"},
                                                                        {"binlog_transaction_compression", "OFF"},
                                                                        {"binlog_row_image", "FULL"},
                                                                        {"binlog_format", test_case.binlog_format},
                                                                        {"binlog_checksum", "CRC32"},
                                                                        {"binlog_row_value_options", ""},
                                                                        {"binlog_row_metadata", "FULL"},
                                                                        {"log_replica_updates", "ON"}};
    for (const auto& [name, value] : variables) {
      session.answers.push_back({mygramdb::utils::EncodeMySQLStringLiteral(name), {Row{name, value}}});
    }
    testing::FakeMysqlServer server({session});
    Connection::Config config;
    config.host = "127.0.0.1";
    config.port = server.port();
    config.user = "test";
    config.database = "app";
    config.connect_timeout = 5;
    config.read_timeout = 5;
    config.write_timeout = 5;
    Connection connection(config);
    ASSERT_TRUE(connection.Connect());

    const std::vector<std::string> tables = {"articles"};
    const auto result = ConnectionValidator::ValidateServer(connection, tables, test_case.expected_uuid);
    EXPECT_EQ(result.valid, !test_case.error_code.has_value()) << result.error_message;
    EXPECT_EQ(result.error_code, test_case.error_code);
    EXPECT_THAT(result.error_message, ::testing::HasSubstr(test_case.message));
    EXPECT_EQ(result.error_message.empty(), result.valid);
    EXPECT_EQ(result.server_uuid, test_case.identified ? std::optional<std::string>(kUuid) : std::nullopt);
  }
}

TEST(ConnectionValidatorServerTest, ASourceWithoutAUsableBinaryLogIsRefused) {
  using Row = std::vector<std::optional<std::string>>;
  using Variables = std::vector<std::pair<std::string, std::string>>;
  using Answers = std::vector<testing::FakeMysqlServer::Answer>;
  const struct {
    const char* description;
    Answers answers;
    Variables variables;
    const char* message;
  } cases[] = {{"log_bin off", {}, {{"log_bin", "OFF"}, {"gtid_mode", "ON"}}, "log_bin=OFF is not supported"},
               {"MariaDB engine-integrated binary log",
                {{"gtid_binlog_pos", {Row{"0-1-5"}}},
                 {"@@GLOBAL.server_id", {Row{"1"}}},
                 {"INFORMATION_SCHEMA.TABLES", {Row{"1"}}}},
                {{"log_bin", "ON"},
                 {"log_bin_compress", "OFF"},
                 {"binlog_row_image", "FULL"},
                 {"binlog_format", "ROW"},
                 {"binlog_checksum", "CRC32"},
                 {"binlog_row_metadata", "FULL"},
                 {"binlog_storage_engine", "innodb"}},
                "binlog_storage_engine=innodb is not supported"}};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.description);
    testing::FakeMysqlServer::Session session;
    session.answers = test_case.answers;
    for (const auto& [name, value] : test_case.variables) {
      session.answers.push_back({mygramdb::utils::EncodeMySQLStringLiteral(name), {Row{name, value}}});
    }
    testing::FakeMysqlServer server({session});
    Connection::Config config;
    config.host = "127.0.0.1";
    config.port = server.port();
    config.user = "test";
    config.database = "app";
    config.connect_timeout = 5;
    config.read_timeout = 5;
    config.write_timeout = 5;
    Connection connection(config);
    ASSERT_TRUE(connection.Connect());

    const std::vector<std::string> tables = {"articles"};
    const auto result = ConnectionValidator::ValidateServer(connection, tables, std::nullopt);
    EXPECT_FALSE(result.valid);
    EXPECT_EQ(result.error_code, mygram::utils::ErrorCode::kMySQLBinlogError) << result.error_message;
    EXPECT_THAT(result.error_message, ::testing::HasSubstr(test_case.message));
  }
}

TEST(ConnectionValidatorServerTest, TableNamesReachTheServerAsEncodedLiterals) {
  using mygram::utils::ErrorCode;
  using Row = std::vector<std::optional<std::string>>;
  constexpr const char* kUuid = "a1b2c3d4-e5f6-1234-5678-90abcdef1234";
  const std::string database = "it's";
  const std::string table = "a\\'b \"記事\"";
  testing::FakeMysqlServer::Session session;
  session.answers = {{"@@GLOBAL.server_uuid", {Row{kUuid}}}, {"INFORMATION_SCHEMA.TABLES", {}}};
  for (const char* name : {"log_bin", "gtid_mode"}) {
    session.answers.push_back({mygramdb::utils::EncodeMySQLStringLiteral(name), {Row{name, "ON"}}});
  }
  testing::FakeMysqlServer server({session});
  Connection::Config config;
  config.host = "127.0.0.1";
  config.port = server.port();
  config.user = "test";
  config.connect_timeout = 5;
  config.read_timeout = 5;
  config.write_timeout = 5;
  Connection connection(config);
  ASSERT_TRUE(connection.Connect());

  const auto result = ConnectionValidator::ValidateServer(
      connection, std::vector<ConnectionValidator::RequiredTable>{{database, table}}, std::nullopt);

  EXPECT_EQ(result.error_code, ErrorCode::kMySQLTableNotFound) << result.error_message;
  EXPECT_THAT(server.statements(),
              ::testing::Contains("SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = " +
                                  mygramdb::utils::EncodeMySQLStringLiteral(database) + " AND TABLE_NAME = " +
                                  mygramdb::utils::EncodeMySQLStringLiteral(table) + " LIMIT 1"));
}

/**
 * @brief Test that ValidateServer returns meaningful error for bad configurations
 * Verifies the Expected-based internal helpers propagate error messages correctly
 */
TEST(ConnectionValidatorErrorTest, ErrorMessagePropagation) {
  Connection::Config config;
  config.host = "127.0.0.1";
  config.user = "test";
  config.password = "test";
  config.database = "test";
  Connection conn(config);

  // ValidateServer with no tables should fail because connection is not active
  std::vector<std::string> tables = {"articles"};
  auto result = ConnectionValidator::ValidateServer(conn, tables);

  EXPECT_FALSE(result.valid);
  // Error message should be populated from the first failed check
  EXPECT_FALSE(result.error_message.empty());
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
