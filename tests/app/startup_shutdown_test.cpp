/**
 * @file startup_shutdown_test.cpp
 * @brief A shutdown request ends startup while the source does not answer
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <optional>
#include <ostream>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "app/server_orchestrator.h"
#include "app/signal_manager.h"
#include "config/config.h"
#include "mysql/fake_mysql_server.h"
#include "support/network_test_utils.h"
#include "utils/error.h"
#include "utils/sql_utils.h"

namespace mygramdb::app {
namespace {

using mygram::utils::ErrorCode;

constexpr int kReadTimeoutMs = 15000;
constexpr std::chrono::seconds kPromptEnd{5};

config::Config MakeConfig(uint16_t source_port) {
  config::Config config;
  config.mysql.host = "127.0.0.1";
  config.mysql.port = source_port;
  config.mysql.user = "test";
  config.mysql.read_timeout_ms = kReadTimeoutMs;
  config.replication.enable = true;
  config.replication.server_id = 7;
  config::TableConfig table;
  table.database = "catalog";
  table.name = "posts";
  table.text_source.column = "body";
  config.tables.push_back(table);
  return config;
}

bool WaitForStatement(const mysql::testing::FakeMysqlServer& source, const std::string& text) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto statements = source.statements();
    if (std::any_of(statements.begin(), statements.end(),
                    [&](const std::string& sent) { return sent.find(text) != std::string::npos; })) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return false;
}

/// Requests shutdown once the source has received a statement containing the given text.
class ShutdownOnStatement {
 public:
  ShutdownOnStatement(const mysql::testing::FakeMysqlServer& source, const std::string& text)
      : thread_([&source, text]() {
          static_cast<void>(WaitForStatement(source, text));
          SignalManager::signal_flags_.shutdown_requested = 1;
        }) {}
  ~ShutdownOnStatement() {
    thread_.join();
    SignalManager::signal_flags_.shutdown_requested = 0;
  }
  ShutdownOnStatement(const ShutdownOnStatement&) = delete;
  ShutdownOnStatement& operator=(const ShutdownOnStatement&) = delete;

 private:
  std::thread thread_;
};

using Row = std::vector<std::optional<std::string>>;

/// A source that passes every startup check, except that it never answers @p unanswered.
mysql::testing::FakeMysqlServer::Session ReplicableSource(const std::string& unanswered) {
  const auto column = [](const char* name, const char* type) {
    return Row{name, type, "utf8mb4_0900_ai_ci", "NO", "", std::nullopt, "", "", ""};
  };
  mysql::testing::FakeMysqlServer::Session session;
  session.unanswered = unanswered;
  session.answers = {{"@@GLOBAL.server_uuid", {Row{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"}}},
                     {"@@GLOBAL.gtid_executed", {Row{"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"}}},
                     {"INFORMATION_SCHEMA.TABLES", {Row{"1"}}},
                     {"SHOW REPLICA STATUS", {}},
                     {"SHOW FULL COLUMNS", {column("id", "bigint"), column("body", "text")}},
                     {"GENERATION_EXPRESSION", {Row{"id", "", ""}, Row{"body", "", ""}}},
                     {"REFERENTIAL_CONSTRAINTS", {}},
                     {"information_schema.STATISTICS", {Row{"PRIMARY", "id"}}},
                     {"IS_NULLABLE", {Row{"NO"}}}};
  for (const auto& [name, value] :
       std::vector<std::pair<std::string, std::string>>{{"log_bin", "ON"},
                                                        {"gtid_mode", "ON"},
                                                        {"binlog_transaction_compression", "OFF"},
                                                        {"binlog_row_image", "FULL"},
                                                        {"binlog_format", "ROW"},
                                                        {"binlog_checksum", "CRC32"},
                                                        {"binlog_row_value_options", ""},
                                                        {"binlog_row_metadata", "FULL"}}) {
    session.answers.push_back({mygramdb::utils::EncodeMySQLStringLiteral(name), {Row{name, value}}});
  }
  return session;
}

struct SilentStage {
  const char* name;
  std::string unanswered;
};

void PrintTo(const SilentStage& stage, std::ostream* out) {
  *out << stage.unanswered;
}

/// Gives each test a dump directory of its own; a start sweeps abandoned files out of the one it is given.
class StartupRestoreShutdownTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dump_dir_ = std::filesystem::temp_directory_path() / ("startup_shutdown_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dump_dir_);
  }
  void TearDown() override {
    std::error_code ignored;
    std::filesystem::remove_all(dump_dir_, ignored);
  }

  std::filesystem::path dump_dir_;
};

class StartupShutdownTest : public StartupRestoreShutdownTest, public ::testing::WithParamInterface<SilentStage> {};

TEST_P(StartupShutdownTest, EndsTheWaitForTheSourceAsACancellation) {
  const std::string& unanswered = GetParam().unanswered;
  mysql::testing::FakeMysqlServer source({ReplicableSource(unanswered)});
  const auto config = MakeConfig(source.port());
  const std::string dump_dir = dump_dir_.string();
  auto orchestrator = ServerOrchestrator::Create({config, dump_dir});
  ASSERT_TRUE(orchestrator);

  const auto started_at = std::chrono::steady_clock::now();
  const ShutdownOnStatement shutdown(source, unanswered);
  const auto initialized = (*orchestrator)->Initialize();

  ASSERT_FALSE(initialized);
  EXPECT_EQ(initialized.error().error.code(), ErrorCode::kCancelled) << initialized.error().error.to_string();
  EXPECT_LT(std::chrono::steady_clock::now() - started_at, kPromptEnd);
  EXPECT_NE(source.statements().back().find(unanswered), std::string::npos)
      << "startup never reached the silent statement: " << source.statements().back();
}

INSTANTIATE_TEST_SUITE_P(Stages, StartupShutdownTest,
                         ::testing::Values(SilentStage{"SessionSetup", "sql_mode"},
                                           SilentStage{"SourceCheck",
                                                       mygramdb::utils::EncodeMySQLStringLiteral("log_bin")},
                                           SilentStage{"LatestPosition", "SHOW BINARY LOG STATUS"}),
                         [](const auto& info) { return info.param.name; });

TEST_F(StartupRestoreShutdownTest, StopIsNotHeldByASourceThatDoesNotNameItself) {
  constexpr const char* kSilentStatement = "@@GLOBAL.server_uuid";
  mysql::testing::FakeMysqlServer source({ReplicableSource(kSilentStatement)});
  auto config = MakeConfig(source.port());
  config.replication.enable = false;
  config.replication.auto_initial_snapshot = false;
  config.dump.load_on_startup = true;
  config.network.allow_cidrs = {"127.0.0.1/32"};
  config.api.tcp.bind = "127.0.0.1";
  config.api.tcp.port = mygramdb::testing::FindAvailableLoopbackPort();
  config.api.http.enable = false;
  const std::string dump_dir = dump_dir_.string();
  auto orchestrator = ServerOrchestrator::Create({config, dump_dir});
  ASSERT_TRUE(orchestrator);
  ASSERT_TRUE((*orchestrator)->Initialize());
  ASSERT_TRUE((*orchestrator)->Start());
  ASSERT_TRUE(WaitForStatement(source, kSilentStatement));

  const auto stopped_at = std::chrono::steady_clock::now();
  EXPECT_TRUE((*orchestrator)->Stop());

  EXPECT_LT(std::chrono::steady_clock::now() - stopped_at, kPromptEnd);
}

}  // namespace
}  // namespace mygramdb::app
