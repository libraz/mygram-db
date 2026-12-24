/**
 * @file binlog_reader_start_test.cpp
 * @brief BinlogReader::Start() and Stop() against a source that stops answering
 */

#include <gtest/gtest.h>

#ifdef USE_MYSQL

#include <algorithm>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "fake_mysql_server.h"
#include "mysql/binlog_reader.h"
#include "mysql/connection.h"
#include "server/server_types.h"

namespace mygramdb::mysql {
namespace {

using std::chrono::seconds;
using testing::FakeMysqlServer;
using Row = std::vector<std::optional<std::string>>;

/// Stands for mysql.read_timeout_ms, far above the read timeout of the reader's own connections.
constexpr uint32_t kConfiguredReadTimeoutSec = 25;

FakeMysqlServer::Session AnsweringSession() {
  FakeMysqlServer::Session session;
  session.answers = {{"gtid_mode", {Row{"ON"}}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}}};
  return session;
}

bool Received(const FakeMysqlServer& server, const std::string& fragment) {
  const auto deadline = std::chrono::steady_clock::now() + seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto statements = server.statements();
    if (std::any_of(statements.begin(), statements.end(),
                    [&](const std::string& statement) { return statement.find(fragment) != std::string::npos; })) {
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

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
