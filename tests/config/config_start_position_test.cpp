/**
 * @file config_start_position_test.cpp
 * @brief Unit tests for replication.start_from and the snapshot and dump settings that restrict it
 */

#include <gtest/gtest.h>

#include <fstream>
#include <string>

#include "config/config.h"
#include "config_test_fixtures.h"
#include "utils/error.h"

using namespace mygramdb::config;

/**
 * @brief Test invalid GTID format
 */
TEST(ConfigTest, InvalidGTIDFormat) {
  std::ofstream f("invalid_gtid.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: gtid=invalid-format\n";
  f.close();

  auto result = LoadConfig("invalid_gtid.yaml");
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("Invalid GTID format") != std::string::npos);
  }
}

/**
 * @brief Test invalid start_from value
 */
TEST(ConfigTest, InvalidStartFrom) {
  std::ofstream f("invalid_start_from.yaml");
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: invalid_option\n";
  f.close();

  auto result = LoadConfig("invalid_start_from.yaml");
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("Replication configuration error") != std::string::npos);
    EXPECT_TRUE(error_msg.find("Invalid start_from value") != std::string::npos);
  }
}

namespace {

/** Writes a minimal valid config whose replication.start_from is @p start_from. */
std::string WriteStartFromConfig(const std::string& file_name, const std::string& start_from) {
  const auto path = TempConfigPath(file_name);
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: test\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: " << start_from << "\n";
  return path;
}

}  // namespace

/**
 * @brief A MariaDB GTID list is a valid start_from position
 */
TEST(ConfigTest, StartFromAcceptsMariaDbGtidList) {
  const auto path = WriteStartFromConfig("mariadb_gtid_start_from.yaml", "gtid=0-1-5,1-1-3");

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(result->replication.start_from, "gtid=0-1-5,1-1-3");
}

/**
 * @brief A gtid= value that is neither a MySQL GTID set nor a MariaDB GTID list is rejected
 */
TEST(ConfigTest, StartFromRejectsMalformedGtid) {
  const auto path = WriteStartFromConfig("garbage_gtid_start_from.yaml", "gtid=0-1-5,not-a-gtid");

  auto result = LoadConfig(path);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("Invalid GTID format"), std::string::npos) << result.error().message();
}

/**
 * @brief A gtid= value holding only a separator names no position and is a configuration error
 */
TEST(ConfigTest, StartFromRejectsSeparatorOnlyGtid) {
  const auto path = WriteStartFromConfig("separator_gtid_start_from.yaml", "gtid=,");

  auto result = LoadConfig(path);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kConfigInvalidValue);
  EXPECT_NE(result.error().message().find("Invalid GTID format"), std::string::npos) << result.error().message();
}

/**
 * @brief A tagged MySQL GTID set is a valid start_from position
 */
TEST(ConfigTest, StartFromAcceptsTaggedGtid) {
  const auto path =
      WriteStartFromConfig("tagged_gtid_start_from.yaml", "gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5:mytag:1-2");

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
}

TEST(ConfigTest, MultiTableAutoInitialSnapshotRejectsLatestStartFrom) {
  const auto path = TempConfigPath("multi_table_latest_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "  - name: comments\n";
  f << "    text_source:\n";
  f << "      column: body\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: latest\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("auto_initial_snapshot requires start_from: snapshot") != std::string::npos)
        << error_msg;
    EXPECT_TRUE(error_msg.find("the position the initial load establishes") != std::string::npos) << error_msg;
  }
}

TEST(ConfigTest, MultiTableAutoInitialSnapshotRejectsExplicitGtidStartFrom) {
  const auto path = TempConfigPath("multi_table_gtid_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "  - name: comments\n";
  f << "    text_source:\n";
  f << "      column: body\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("auto_initial_snapshot requires start_from: snapshot") != std::string::npos)
        << error_msg;
  }
}

TEST(ConfigTest, SingleTableAutoInitialSnapshotRejectsLatestStartFrom) {
  const auto path = TempConfigPath("single_table_latest_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: latest\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("auto_initial_snapshot requires start_from: snapshot") != std::string::npos)
        << error_msg;
    EXPECT_TRUE(error_msg.find("the position the initial load establishes") != std::string::npos) << error_msg;
  }
}

TEST(ConfigTest, MultiTableAutoInitialSnapshotAllowsSnapshotStartFrom) {
  const auto path = TempConfigPath("multi_table_snapshot_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "  - name: comments\n";
  f << "    text_source:\n";
  f << "      column: body\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  auto_initial_snapshot: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: snapshot\n";
  f.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(result->replication.start_from, "snapshot");
}

/**
 * @brief dump.load_on_startup restores its own snapshot GTID; start_from
 * must not bypass it.
 *
 * ServerOrchestrator's dump-restore path sets snapshot_gtid_ from the dump's
 * embedded GTID independently of auto_initial_snapshot's fresh MySQL
 * snapshot. start_from: latest resumes from MySQL's current GTID instead,
 * silently skipping every binlog event between the dump's GTID and that
 * later position.
 */
TEST(ConfigTest, DumpLoadOnStartupRejectsLatestStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_latest_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: latest\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
  if (!result) {
    std::string error_msg = result.error().message();
    EXPECT_TRUE(error_msg.find("dump.load_on_startup requires start_from: snapshot") != std::string::npos) << error_msg;
    EXPECT_TRUE(error_msg.find("restored from the startup dump") != std::string::npos) << error_msg;
  }
}

TEST(ConfigTest, DumpLoadOnStartupRejectsExplicitGtidStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_gtid_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: \"gtid=3E11FA47-71CA-11E1-9E33-C80AA9429562:1\"\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  EXPECT_FALSE(result);
}

TEST(ConfigTest, DumpLoadOnStartupAllowsSnapshotStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_snapshot_start_from.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "replication:\n";
  f << "  enable: true\n";
  f << "  server_id: 100\n";
  f << "  start_from: snapshot\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
  EXPECT_EQ(result->replication.start_from, "snapshot");
  EXPECT_TRUE(result->dump.load_on_startup);
}

/**
 * @brief dump.load_on_startup with replication disabled needs no GTID guard.
 *
 * Without replication there is no binlog stream to resume, so start_from's
 * value is irrelevant and must not block a config that only restores a dump.
 */
TEST(ConfigTest, DumpLoadOnStartupWithoutReplicationIgnoresStartFrom) {
  const auto path = TempConfigPath("dump_load_on_startup_no_replication.yaml");
  std::ofstream f(path);
  f << "mysql:\n";
  f << "  host: localhost\n";
  f << "  user: root\n";
  f << "  password: pass\n";
  f << "  database: testdb\n";
  f << "replication:\n";
  f << "  enable: false\n";
  f << "  start_from: latest\n";
  f << "tables:\n";
  f << "  - name: articles\n";
  f << "    text_source:\n";
  f << "      column: content\n";
  f << "dump:\n";
  f << "  load_on_startup: true\n";
  f.close();

  auto result = LoadConfig(path);
  ASSERT_TRUE(result) << result.error().message();
}
