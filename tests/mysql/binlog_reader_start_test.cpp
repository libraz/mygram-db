/**
 * @file binlog_reader_start_test.cpp
 * @brief BinlogReader::Start() and Stop() against a source that refuses, stops answering or goes away
 */

#include <gtest/gtest.h>

#ifdef USE_MYSQL

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "fake_mysql_server.h"
#include "mysql/binlog_reader.h"
#include "mysql/connection.h"
#include "query/query_parser.h"
#include "server/handlers/replication_handler.h"
#include "server/server_stats.h"
#include "server/server_types.h"
#include "support/handler_context.h"
#include "utils/sql_utils.h"

namespace mygramdb::mysql {
namespace {

using std::chrono::seconds;
using testing::FakeMysqlServer;
using Row = std::vector<std::optional<std::string>>;

/// Stands for mysql.read_timeout_ms, far above the read timeout of the reader's own connections.
constexpr uint32_t kConfiguredReadTimeoutSec = 25;

/// A source that passes every check of Start(). It never sends an event.
FakeMysqlServer::Session AnsweringSession() {
  const auto column = [](const char* name, const char* type) {
    return Row{name, type, "utf8mb4_0900_ai_ci", "NO", "", std::nullopt, "", "", ""};
  };
  FakeMysqlServer::Session session;
  session.unanswered = FakeMysqlServer::kBinlogDump;
  session.answers = {{"@@GLOBAL.gtid_mode", {Row{"ON"}}},
                     {"@@GLOBAL.server_uuid", {Row{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}}},
                     {"@@GLOBAL.gtid_executed", {Row{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"}}},
                     {"INFORMATION_SCHEMA.TABLES", {Row{"1"}}},
                     {"SHOW REPLICA STATUS", {}},
                     {"SHOW FULL COLUMNS", {column("id", "bigint"), column("content", "text")}},
                     {"GENERATION_EXPRESSION", {Row{"id", "", ""}, Row{"content", "", ""}}},
                     {"REFERENTIAL_CONSTRAINTS", {}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}}};
  const std::vector<std::pair<std::string, std::string>> variables = {{"log_bin", "ON"},
                                                                      {"gtid_mode", "ON"},
                                                                      {"binlog_transaction_compression", "OFF"},
                                                                      {"binlog_row_image", "FULL"},
                                                                      {"binlog_format", "ROW"},
                                                                      {"binlog_checksum", "CRC32"},
                                                                      {"binlog_row_value_options", ""},
                                                                      {"binlog_row_metadata", "FULL"}};
  for (const auto& [name, value] : variables) {
    session.answers.push_back({mygramdb::utils::EncodeMySQLStringLiteral(name), {Row{name, value}}});
  }
  return session;
}

/// A source that is lost as soon as it receives @p statement.
FakeMysqlServer::Session SessionLostAt(const char* statement) {
  auto session = AnsweringSession();
  session.unanswered.clear();
  session.match = statement;
  return session;
}

bool Received(const FakeMysqlServer& server, const std::string& fragment, std::ptrdiff_t times = 1) {
  const auto deadline = std::chrono::steady_clock::now() + seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto statements = server.statements();
    if (std::count_if(statements.begin(), statements.end(), [&](const std::string& statement) {
          return statement.find(fragment) != std::string::npos;
        }) >= times) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return false;
}

/// A reader of one table whose main connection is already open, as after server startup.
class BinlogReaderStartTest : public ::testing::Test {
 protected:
  void ConnectMain(const FakeMysqlServer& source) {
    Connection::Config config;
    config.host = "127.0.0.1";
    config.port = source.port();
    config.user = "test";
    config.connect_timeout = 5;
    config.read_timeout = kConfiguredReadTimeoutSec;
    config.write_timeout = 5;
    connection_ = std::make_unique<Connection>(config);
    ASSERT_TRUE(connection_->Connect());

    table_.name = "app.articles";
    table_.config.database = "app";
    table_.config.name = "articles";
    table_.config.primary_key = "id";
    table_.config.text_source.column = "content";
    BinlogReader::Config reader_config;
    reader_config.server_id = 7;
    reader_config.reconnect_delay_ms = 10;
    reader_ = std::make_unique<BinlogReader>(
        *connection_, std::unordered_map<std::string, server::TableContext*>{{table_.name, &table_}},
        config::MysqlConfig{}, reader_config);
  }

  std::unique_ptr<Connection> connection_;
  server::TableContext table_;
  std::unique_ptr<BinlogReader> reader_;
};

}  // namespace

TEST_F(BinlogReaderStartTest, StopIsNotHeldByAMetadataQueryTheSourceDoesNotAnswer) {
  constexpr const char* kSilentStatement = "SHOW FULL COLUMNS";
  auto silent = AnsweringSession();
  silent.unanswered = kSilentStatement;
  // The main connection, then the metadata and the binlog connection of Start().
  FakeMysqlServer source({AnsweringSession(), silent, AnsweringSession()});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));

  auto starting = std::async(std::launch::async, [&]() { return reader_->Start(); });
  EXPECT_TRUE(Received(source, kSilentStatement));
  const auto stopped_at = std::chrono::steady_clock::now();
  reader_->Stop();
  const auto waited = std::chrono::steady_clock::now() - stopped_at;

  EXPECT_LT(waited, seconds(kConfiguredReadTimeoutSec) / 2);
  const auto started = starting.get();
  ASSERT_FALSE(started);
  EXPECT_TRUE(IsTransientSourceError(started.error().code())) << started.error().to_string();
  EXPECT_FALSE(reader_->IsRunning());
}

TEST_F(BinlogReaderStartTest, StartDoesNotWaitForAMainConnectionThatStoppedAnswering) {
  auto silent = AnsweringSession();
  silent.unanswered = "gtid_mode";
  auto refusing = AnsweringSession();
  refusing.match = "gtid_mode";
  refusing.error_code = 1227;  // ER_SPECIFIC_ACCESS_DENIED_ERROR ends the start right after the question
  FakeMysqlServer source({silent, refusing});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));

  const auto started_at = std::chrono::steady_clock::now();
  const auto started = reader_->Start();

  EXPECT_LT(std::chrono::steady_clock::now() - started_at, seconds(kConfiguredReadTimeoutSec) / 2);
  ASSERT_FALSE(started);
  EXPECT_EQ(started.error().code(), mygram::utils::ErrorCode::kPermissionDenied) << started.error().to_string();
}

TEST_F(BinlogReaderStartTest, AnUnreachableSourceIsReportedAsDisconnected) {
  auto source = std::make_unique<FakeMysqlServer>(std::vector<FakeMysqlServer::Session>{AnsweringSession()});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(*source));
  source.reset();

  const auto started = reader_->Start();

  ASSERT_FALSE(started);
  EXPECT_EQ(started.error().code(), mygram::utils::ErrorCode::kMySQLDisconnected);
  EXPECT_EQ(started.error().message().rfind("MySQL connection not established: Can't connect", 0), 0U)
      << started.error().message();
}

TEST_F(BinlogReaderStartTest, RefusedCredentialsAreReportedAsSuchAfterTheMainConnectionIsGone) {
  FakeMysqlServer::Session refused;
  refused.login_error = 1045;  // ER_ACCESS_DENIED_ERROR
  FakeMysqlServer source({AnsweringSession(), refused});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));
  connection_->Close();

  const auto started = reader_->Start();

  ASSERT_FALSE(started);
  EXPECT_EQ(started.error().code(), mygram::utils::ErrorCode::kMySQLAuthFailed) << started.error().to_string();
}

TEST_F(BinlogReaderStartTest, ReplicationStartNamesWhyTheStreamWasRefused) {
  const auto covering = [] {
    auto session = AnsweringSession();
    session.answers.insert(session.answers.begin(), {"GTID_SUBSET", {Row{"1", ""}}});
    return session;
  };
  auto refusing = covering();
  refusing.match = "SET @source_binlog_checksum";
  refusing.error_code = 1227;  // ER_SPECIFIC_ACCESS_DENIED_ERROR
  // The main connection, then the metadata and the binlog connection of the start.
  FakeMysqlServer source({covering(), covering(), refusing});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));
  reader_->SetCurrentGTID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5");

  server::ServerStats stats;
  std::atomic<bool> loading{false};
  std::atomic<bool> saving{false};
  std::atomic<bool> optimizing{false};
  std::atomic<bool> paused{false};
  auto context = mygramdb::testing::MakeHandlerContext(stats, nullptr, "", loading, saving, optimizing, paused);
  context.binlog_reader = reader_.get();
  server::ReplicationHandler handler(context);
  server::ConnectionContext connection;
  query::Query start;
  start.type = query::QueryType::REPLICATION_START;

  EXPECT_EQ(handler.Handle(start, connection),
            "ERROR 2008 Failed to start replication: "
            "Setting the binlog checksum to CRC32 failed: refused by the test");
}

TEST_F(BinlogReaderStartTest, AStartWhoseStreamIsRefusedCanBeRepeated) {
  auto refusing = AnsweringSession();
  refusing.match = "SET @source_binlog_checksum";
  refusing.error_code = 1227;  // ER_SPECIFIC_ACCESS_DENIED_ERROR
  // The main connection, then the metadata and the binlog connection of each start.
  FakeMysqlServer source({AnsweringSession(), AnsweringSession(), refusing, AnsweringSession()});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));

  const auto started_at = std::chrono::steady_clock::now();
  const auto refused = reader_->Start();
  EXPECT_LT(std::chrono::steady_clock::now() - started_at, seconds(5));
  ASSERT_FALSE(refused);
  EXPECT_EQ(refused.error().message(), "Setting the binlog checksum to CRC32 failed: refused by the test");
  EXPECT_FALSE(reader_->IsRunning());

  const auto started = reader_->Start();
  ASSERT_TRUE(started) << started.error().to_string();
  EXPECT_TRUE(reader_->IsRunning());
  reader_->Stop();
  EXPECT_FALSE(reader_->IsRunning());
}

TEST_F(BinlogReaderStartTest, AStreamThatOpensAfterTheTimeoutKeepsTheReasonOfTheFailedStart) {
  // Start() waits 30 s. The 11 bytes of the answer take 33 s, each within the 5 s the connection waits for data.
  auto slow = AnsweringSession();
  slow.trickled = "SET @source_binlog_checksum";
  slow.trickle_interval = seconds(3);
  // The main connection, then the metadata and the binlog connection of the start.
  FakeMysqlServer source({AnsweringSession(), AnsweringSession(), slow});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));

  const auto started = reader_->Start();

  EXPECT_TRUE(Received(source, FakeMysqlServer::kBinlogDump)) << "the stream did not open";
  ASSERT_FALSE(started);
  EXPECT_EQ(started.error().message(), "Timed out opening initial binlog stream");
  EXPECT_EQ(reader_->GetLastError(), "Timed out opening initial binlog stream");
  EXPECT_FALSE(reader_->IsRunning());
}

TEST_F(BinlogReaderStartTest, AReaderSurvivesASourceLostRepeatedlyAfterTheLogin) {
  // Every login is accepted; the source is then lost at a different statement of the session setup.
  const auto lost_stream = SessionLostAt(FakeMysqlServer::kBinlogDump);
  FakeMysqlServer source({AnsweringSession(), lost_stream, lost_stream, SessionLostAt("time_zone"),
                          SessionLostAt("sql_mode"), SessionLostAt("gtid_binlog_pos"), SessionLostAt("wait_timeout"),
                          AnsweringSession()});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));
  const auto started = reader_->Start();
  ASSERT_TRUE(started) << started.error().to_string();

  EXPECT_TRUE(Received(source, FakeMysqlServer::kBinlogDump, 2)) << "the stream was not requested again";
  // Main, two of the start, four lost, two of the attempt that succeeded.
  EXPECT_EQ(source.accepted(), 9U);
  EXPECT_TRUE(reader_->IsRunning());
  reader_->Stop();
}

TEST_F(BinlogReaderStartTest, AReaderSurvivesADumpTheSourceInterrupts) {
  auto interrupted = SessionLostAt(FakeMysqlServer::kBinlogDump);
  interrupted.error_code = 1317;  // ER_QUERY_INTERRUPTED
  // The main connection, then the metadata and the binlog connection of the start.
  FakeMysqlServer source({AnsweringSession(), AnsweringSession(), interrupted, AnsweringSession()});
  ASSERT_NO_FATAL_FAILURE(ConnectMain(source));
  const auto started = reader_->Start();
  ASSERT_TRUE(started) << started.error().to_string();

  EXPECT_TRUE(Received(source, FakeMysqlServer::kBinlogDump, 2)) << "the stream was not requested again";
  EXPECT_TRUE(reader_->IsRunning()) << reader_->GetLastError();
  reader_->Stop();
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
