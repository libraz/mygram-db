/**
 * @file initial_loader_cancel_test.cpp
 * @brief Cancellation and progress of a load from a scripted source
 */

#include <gtest/gtest.h>

#ifdef USE_MYSQL

#include <algorithm>
#include <chrono>
#include <future>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "fake_mysql_server.h"
#include "index/index.h"
#include "loader/initial_loader.h"
#include "mysql/connection.h"
#include "storage/document_store.h"
#include "utils/error.h"

namespace mygramdb::loader {
namespace {

using mysql::testing::FakeMysqlServer;
using std::chrono::seconds;
using Row = std::vector<std::optional<std::string>>;

/// How long the source stays silent before the client gives up by itself.
constexpr uint32_t kReadTimeoutSec = 10;

FakeMysqlServer::Session LoadableTable() {
  FakeMysqlServer::Session session;
  session.answers = {{"gtid_mode", {Row{"ON"}}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}},
                     {"gtid_executed", {Row{"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}}},
                     {"FROM `app`.`articles`", {Row{"1", "first"}, Row{"2", "second"}}, {"id", "content"}}};
  return session;
}

mysql::Connection::Config ConfigFor(const FakeMysqlServer& server) {
  mysql::Connection::Config config;
  config.host = "127.0.0.1";
  config.port = server.port();
  config.user = "test";
  config.connect_timeout = 5;
  config.read_timeout = kReadTimeoutSec;
  config.write_timeout = 5;
  return config;
}

config::TableConfig Articles() {
  config::TableConfig table;
  table.name = "articles";
  table.database = "app";
  table.primary_key = "id";
  table.text_source.column = "content";
  table.ngram_size = 1;
  return table;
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

/// What a load of the articles table from a source playing @p session fails with; nullopt when it loads.
std::optional<mygram::utils::Error> LoadError(const FakeMysqlServer::Session& session) {
  FakeMysqlServer server({session});
  mysql::Connection connection(ConfigFor(server));
  if (auto connected = connection.Connect(); !connected) {
    ADD_FAILURE() << connected.error().to_string();
    return std::nullopt;
  }
  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(connection, index, store, Articles());
  auto loaded = loader.Load();
  return loaded ? std::nullopt : std::optional<mygram::utils::Error>(loaded.error());
}

}  // namespace

TEST(InitialLoaderCancelTest, TheScriptedTableLoadsWhenEveryStatementIsAnswered) {
  FakeMysqlServer server({LoadableTable()});
  mysql::Connection connection(ConfigFor(server));
  ASSERT_TRUE(connection.Connect());
  index::Index index(1);
  storage::DocumentStore store;
  InitialLoader loader(connection, index, store, Articles());

  auto loaded = loader.Load();
  ASSERT_TRUE(loaded) << loaded.error().to_string();
  EXPECT_EQ(store.Size(), 2U);
  EXPECT_TRUE(connection.IsConnected());
}

TEST(InitialLoaderProgressTest, EveryLoadedRowIsReported) {
  for (const int batch_size : {1, 2, 1000}) {
    SCOPED_TRACE(batch_size);
    FakeMysqlServer server({LoadableTable()});
    mysql::Connection connection(ConfigFor(server));
    ASSERT_TRUE(connection.Connect());
    index::Index index(1);
    storage::DocumentStore store;
    config::BuildConfig build;
    build.batch_size = batch_size;
    InitialLoader loader(connection, index, store, Articles(), {}, build);

    std::vector<uint64_t> reported;
    ASSERT_TRUE(loader.Load([&](const LoadProgress& progress) { reported.push_back(progress.processed_rows); }));
    EXPECT_EQ(reported, batch_size == 1 ? (std::vector<uint64_t>{1, 2}) : (std::vector<uint64_t>{2}));
  }
}

TEST(InitialLoaderCancelTest, CancelEndsAWaitForASilentSource) {
  for (const char* statement : {"gtid_mode", "CONSISTENT SNAPSHOT", "FROM `app`.`articles`"}) {
    SCOPED_TRACE(statement);
    auto session = LoadableTable();
    session.unanswered = statement;
    FakeMysqlServer server({session});
    mysql::Connection connection(ConfigFor(server));
    ASSERT_TRUE(connection.Connect());
    index::Index index(1);
    storage::DocumentStore store;
    InitialLoader loader(connection, index, store, Articles());

    auto loading = std::async(std::launch::async, [&]() { return loader.Load(); });
    EXPECT_TRUE(Received(server, statement));
    const auto cancelled_at = std::chrono::steady_clock::now();
    loader.Cancel();
    const auto loaded = loading.get();
    const auto waited = std::chrono::steady_clock::now() - cancelled_at;

    EXPECT_LT(waited, seconds(kReadTimeoutSec) / 2);
    ASSERT_FALSE(loaded);
    EXPECT_EQ(loaded.error().message(), "Load cancelled");
  }
}

TEST(InitialLoaderErrorTest, AFailedGtidModeQueryNamesTheLoadStage) {
  auto session = LoadableTable();
  session.match = "gtid_mode";
  session.error_code = 1227;  // ER_SPECIFIC_ACCESS_DENIED_ERROR
  const auto error = LoadError(session);
  ASSERT_TRUE(error.has_value());
  EXPECT_EQ(error->code(), mygram::utils::ErrorCode::kPermissionDenied) << error->to_string();
  EXPECT_EQ(error->message().rfind("Failed to check GTID mode: ", 0), 0U) << error->message();
  EXPECT_NE(error->message().find("refused by the test"), std::string::npos) << error->message();
}

TEST(InitialLoaderErrorTest, ASourceWithoutGtidModeIsRefused) {
  auto session = LoadableTable();
  session.answers.front().rows = {Row{"OFF"}};
  const auto error = LoadError(session);
  ASSERT_TRUE(error.has_value());
  EXPECT_EQ(error->code(), mygram::utils::ErrorCode::kStorageSnapshotBuildFailed) << error->to_string();
  EXPECT_NE(error->message().find("GTID mode is not enabled"), std::string::npos) << error->message();
}

TEST(InitialLoaderErrorTest, ARowWithoutItsKeyFailsTheLoad) {
  auto session = LoadableTable();
  session.answers.back().rows.push_back(Row{std::nullopt, "third"});
  const auto error = LoadError(session);
  ASSERT_TRUE(error.has_value());
  EXPECT_EQ(error->code(), mygram::utils::ErrorCode::kStorageSnapshotBuildFailed) << error->to_string();
  EXPECT_NE(error->message().find("Primary key column 'id' is missing or NULL"), std::string::npos) << error->message();
}

TEST(InitialLoaderStreamTest, SourceThatClosesMidResultFailsTheLoadAndCountsTheFlushedRows) {
  auto session = LoadableTable();
  session.answers.back().rows.push_back(Row{"3", "third"});
  session.answers.back().after = FakeMysqlServer::After::kClose;
  FakeMysqlServer server({session});
  mysql::Connection connection(ConfigFor(server));
  ASSERT_TRUE(connection.Connect());
  index::Index index(1);
  storage::DocumentStore store;
  config::BuildConfig build;
  build.batch_size = 2;
  InitialLoader loader(connection, index, store, Articles(), {}, build);

  const auto loaded = loader.Load();
  ASSERT_FALSE(loaded);
  EXPECT_EQ(loaded.error().code(), mygram::utils::ErrorCode::kMySQLDisconnected) << loaded.error().to_string();
  EXPECT_EQ(loader.GetProcessedRows(), 2U);
  EXPECT_EQ(store.Size(), 2U);
  EXPECT_FALSE(connection.IsConnected());
}

TEST(InitialLoaderStreamTest, ExceptionDoesNotWaitForTheRemainingRows) {
  auto session = LoadableTable();
  session.answers.back().after = FakeMysqlServer::After::kSilence;
  FakeMysqlServer server({session});
  mysql::Connection connection(ConfigFor(server));
  ASSERT_TRUE(connection.Connect());
  index::Index index(1);
  storage::DocumentStore store;
  config::BuildConfig build;
  build.batch_size = 1;
  InitialLoader loader(connection, index, store, Articles(), {}, build);

  const auto started_at = std::chrono::steady_clock::now();
  EXPECT_THROW((void)loader.Load([](const LoadProgress&) { throw std::bad_alloc(); }), std::bad_alloc);
  EXPECT_LT(std::chrono::steady_clock::now() - started_at, seconds(kReadTimeoutSec) / 2);
  EXPECT_FALSE(connection.IsConnected());
}

}  // namespace mygramdb::loader

#endif  // USE_MYSQL
