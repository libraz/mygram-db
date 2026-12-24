/**
 * @file startup_catchup_test.cpp
 * @brief Outcome of the replication catch-up after a startup dump restore
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string>

#include "app/server_orchestrator.h"
#include "mysql/binlog_reader_interface.h"
#include "mysql/fake_mysql_server.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::app {
namespace {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;

class RunningReader final : public mysql::IBinlogReader {
 public:
  Expected<void, Error> Start() override {
    running_ = true;
    return {};
  }
  void Stop() override { running_ = false; }
  bool IsRunning() const override { return running_; }
  std::string GetCurrentGTID() const override { return {}; }
  void SetCurrentGTID(const std::string&) override {}
  std::string GetLastError() const override { return {}; }
  uint64_t GetProcessedEvents() const override { return 0; }
  size_t GetQueueSize() const override { return 0; }

 private:
  bool running_ = false;
};

}  // namespace

TEST(StartupCatchupTest, ShutdownDuringTheCatchupStopsTheReaderAndStaysACancellation) {
  const Expected<void, Error> cancelled =
      mygram::utils::MakeUnexpected(mygram::utils::MakeError(ErrorCode::kCancelled, "shutdown requested"));
  RunningReader reader;
  ASSERT_TRUE(reader.Start());

  auto result = FinishStartupCatchup(reader, "uuid:1-10", cancelled);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), ErrorCode::kCancelled);
  EXPECT_FALSE(reader.IsRunning());
}

TEST(StartupCatchupTest, TheTargetIsReadOverAConnectionOfItsOwn) {
  constexpr const char* kExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100";
  mysql::testing::FakeMysqlServer::Session session;
  session.answers = {{"SHOW BINARY LOG STATUS", {{kExecuted}}, {"Executed_Gtid_Set"}}};
  mysql::testing::FakeMysqlServer source({session});
  config::MysqlConfig config;
  config.host = "127.0.0.1";
  config.port = source.port();
  config.user = "test";

  const auto target = ReadCatchupTarget(config, std::chrono::seconds(5), []() { return false; });

  ASSERT_TRUE(target) << target.error().to_string();
  EXPECT_EQ(*target, kExecuted);
}

TEST(StartupCatchupTest, ASourceThatDoesNotAnswerIsNotWaitedForLongerThanTheCatchup) {
  mysql::testing::FakeMysqlServer::Session session;
  session.unanswered = "SHOW BINARY LOG STATUS";
  mysql::testing::FakeMysqlServer source({session});
  config::MysqlConfig config;
  config.host = "127.0.0.1";
  config.port = source.port();
  config.user = "test";

  const auto started_at = std::chrono::steady_clock::now();
  const auto target = ReadCatchupTarget(config, std::chrono::seconds(1), []() { return false; });

  EXPECT_FALSE(target);
  EXPECT_LT(std::chrono::steady_clock::now() - started_at, std::chrono::seconds(10));
}

TEST(StartupCatchupTest, AShutdownEndsTheReadOfTheTarget) {
  mysql::testing::FakeMysqlServer::Session session;
  session.unanswered = "SHOW BINARY LOG STATUS";
  mysql::testing::FakeMysqlServer source({session});
  config::MysqlConfig config;
  config.host = "127.0.0.1";
  config.port = source.port();
  config.user = "test";
  const auto asked = [&source]() {
    const auto statements = source.statements();
    return std::any_of(statements.begin(), statements.end(), [](const std::string& sent) {
      return sent.find("SHOW BINARY LOG STATUS") != std::string::npos;
    });
  };

  const auto started_at = std::chrono::steady_clock::now();
  const auto target = ReadCatchupTarget(config, std::chrono::seconds(15), asked);

  ASSERT_FALSE(target);
  EXPECT_EQ(target.error().code(), ErrorCode::kCancelled) << target.error().to_string();
  EXPECT_LT(std::chrono::steady_clock::now() - started_at, std::chrono::seconds(5));
}

}  // namespace mygramdb::app
