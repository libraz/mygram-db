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

}  // namespace

TEST(BinlogReaderStartTest, StopIsNotHeldByAMetadataQueryTheSourceDoesNotAnswer) {
  constexpr const char* kSilentStatement = "SHOW FULL COLUMNS";
  auto silent = AnsweringSession();
  silent.unanswered = kSilentStatement;
  // The main, the binlog and the metadata connection, in the order Start() uses them.
  FakeMysqlServer source({AnsweringSession(), AnsweringSession(), silent});

  Connection::Config config;
  config.host = "127.0.0.1";
  config.port = source.port();
  config.user = "test";
  config.connect_timeout = 5;
  config.read_timeout = kConfiguredReadTimeoutSec;
  config.write_timeout = 5;
  Connection connection(config);
  ASSERT_TRUE(connection.Connect());

  server::TableContext table;
  table.name = "app.articles";
  table.config.database = "app";
  table.config.name = "articles";
  table.config.primary_key = "id";
  table.config.text_source.column = "content";
  BinlogReader::Config reader_config;
  reader_config.server_id = 7;
  BinlogReader reader(connection, std::unordered_map<std::string, server::TableContext*>{{table.name, &table}},
                      config::MysqlConfig{}, reader_config);

  auto starting = std::async(std::launch::async, [&]() { return reader.Start(); });
  EXPECT_TRUE(Received(source, kSilentStatement));
  const auto stopped_at = std::chrono::steady_clock::now();
  reader.Stop();
  const auto waited = std::chrono::steady_clock::now() - stopped_at;

  EXPECT_LT(waited, seconds(kConfiguredReadTimeoutSec) / 2);
  const auto started = starting.get();
  ASSERT_FALSE(started);
  EXPECT_TRUE(IsTransientSourceError(started.error().code())) << started.error().to_string();
  EXPECT_FALSE(reader.IsRunning());
}

}  // namespace mygramdb::mysql

#endif  // USE_MYSQL
