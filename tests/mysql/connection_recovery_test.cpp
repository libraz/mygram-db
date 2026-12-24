/**
 * @file connection_recovery_test.cpp
 * @brief A Connection stays usable after an attempt that failed during session setup
 */

#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

#include "fake_mysql_server.h"
#include "mysql/connection.h"

#ifdef USE_MYSQL

using mygram::utils::ErrorCode;
using mygramdb::mysql::Connection;
using mygramdb::mysql::IsTransientSourceError;
using mygramdb::mysql::testing::FakeMysqlServer;

namespace {

using Session = FakeMysqlServer::Session;

/// One fragment per statement Connect() issues after authentication.
constexpr const char* kSetupStatements[] = {"utf8mb4",      "time_zone",       "sql_mode",
                                            "wait_timeout", "gtid_binlog_pos", "max_execution_time"};

Connection::Config ConfigFor(const FakeMysqlServer& server) {
  Connection::Config config;
  config.host = "127.0.0.1";
  config.port = server.port();
  config.user = "test";
  config.connect_timeout = 5;
  config.read_timeout = 5;
  config.write_timeout = 5;
  return config;
}

}  // namespace

TEST(ConnectionRecoveryTest, ReconnectSucceedsAfterAnAttemptLostDuringSessionSetup) {
  for (const char* lost_at : kSetupStatements) {
    SCOPED_TRACE(lost_at);
    FakeMysqlServer server({Session{lost_at}, Session{}});
    Connection connection(ConfigFor(server));

    auto first = connection.Reconnect(true);
    ASSERT_FALSE(first);
    EXPECT_FALSE(connection.IsConnected());

    auto second = connection.Reconnect(true);
    EXPECT_TRUE(second) << second.error().to_string();
    EXPECT_EQ(server.accepted(), 2U);
    EXPECT_TRUE(connection.IsConnected());
  }
}

TEST(ConnectionRecoveryTest, ConnectCanBeRepeatedAfterAnAttemptLostDuringSessionSetup) {
  FakeMysqlServer server({Session{"sql_mode"}, Session{}});
  Connection connection(ConfigFor(server));

  ASSERT_FALSE(connection.Connect());
  auto second = connection.Connect();
  EXPECT_TRUE(second) << second.error().to_string();
  EXPECT_EQ(server.accepted(), 2U);
}

TEST(ConnectionRecoveryTest, SourceLostAtAnySessionSetupStatementIsReportedAsDisconnected) {
  for (const char* lost_at : kSetupStatements) {
    SCOPED_TRACE(lost_at);
    FakeMysqlServer server({Session{lost_at}});
    Connection connection(ConfigFor(server));

    auto connected = connection.Connect();
    ASSERT_FALSE(connected);
    EXPECT_EQ(connected.error().code(), ErrorCode::kMySQLDisconnected) << connected.error().to_string();
    EXPECT_TRUE(IsTransientSourceError(connected.error().code()));
    EXPECT_FALSE(connection.IsConnected());
  }
}

TEST(ConnectionRecoveryTest, RefusedPrivilegeAtARequiredSetupStatementStaysPermanent) {
  constexpr uint16_t kSpecificAccessDenied = 1227;
  for (const char* refused_at : {"time_zone", "sql_mode", "gtid_binlog_pos"}) {
    SCOPED_TRACE(refused_at);
    FakeMysqlServer server({Session{refused_at, kSpecificAccessDenied}});
    Connection connection(ConfigFor(server));

    auto connected = connection.Connect();
    ASSERT_FALSE(connected);
    EXPECT_EQ(connected.error().code(), ErrorCode::kPermissionDenied) << connected.error().to_string();
    EXPECT_FALSE(IsTransientSourceError(connected.error().code()));
  }
}

TEST(ConnectionRecoveryTest, RefusedOptionalSetupStatementKeepsTheConnection) {
  constexpr uint16_t kSpecificAccessDenied = 1227;
  for (const char* refused_at : {"wait_timeout", "max_execution_time"}) {
    SCOPED_TRACE(refused_at);
    FakeMysqlServer server({Session{refused_at, kSpecificAccessDenied}});
    Connection connection(ConfigFor(server));

    auto connected = connection.Connect();
    EXPECT_TRUE(connected) << connected.error().to_string();
    EXPECT_TRUE(connection.IsConnected());
  }
}

TEST(ConnectionRecoveryTest, EverySessionLiftsTheStatementTimeLimit) {
  FakeMysqlServer server({Session{}});
  Connection connection(ConfigFor(server));

  ASSERT_TRUE(connection.Connect());
  ASSERT_TRUE(connection.Reconnect(true));

  const auto statements = server.statements();
  EXPECT_EQ(std::count(statements.begin(), statements.end(), "SET SESSION max_execution_time = 0"), 2);
}

TEST(ConnectionRecoveryTest, UniqueColumnCheckKeepsTheCauseOfAFailedQuery) {
  constexpr uint16_t kTableAccessDenied = 1142;
  const struct {
    Session session;
    ErrorCode expected;
  } cases[] = {{Session{"information_schema.STATISTICS"}, ErrorCode::kMySQLDisconnected},
               {Session{"information_schema.STATISTICS", kTableAccessDenied}, ErrorCode::kPermissionDenied}};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.session.error_code);
    FakeMysqlServer server({test_case.session});
    Connection connection(ConfigFor(server));
    ASSERT_TRUE(connection.Connect());

    auto validated = connection.ValidateUniqueColumn("app", "articles", "id");
    ASSERT_FALSE(validated);
    EXPECT_EQ(validated.error().code(), test_case.expected) << validated.error().to_string();
  }
}

TEST(ConnectionRecoveryTest, UniqueColumnCheckRefusesAKeyWidenedByAnExpression) {
  using Row = std::vector<std::optional<std::string>>;
  const struct {
    const char* description;
    std::vector<Row> key_parts;
    bool accepted;
  } cases[] = {{"the column alone", {Row{"uk", "id"}}, true},
               {"the column and an expression", {Row{"uk", "id"}, Row{"uk", std::nullopt}}, false}};
  for (const auto& test_case : cases) {
    SCOPED_TRACE(test_case.description);
    Session session;
    session.answers = {// A server lists only the plain column here, for both keys.
                       {"KEY_COLUMN_USAGE", {Row{"1"}}},
                       {"information_schema.STATISTICS", test_case.key_parts},
                       {"SELECT COUNT(*) FROM information_schema.COLUMNS", {Row{"1"}}},
                       {"SELECT IS_NULLABLE", {Row{"NO"}}}};
    FakeMysqlServer server({session});
    Connection connection(ConfigFor(server));
    ASSERT_TRUE(connection.Connect());

    auto validated = connection.ValidateUniqueColumn("app", "articles", "id");
    EXPECT_EQ(validated.has_value(), test_case.accepted);
    if (!validated) {
      EXPECT_EQ(validated.error().code(), ErrorCode::kMySQLDuplicateColumn) << validated.error().to_string();
    }
  }
}

/**
 * The client library closes its socket when the connection is lost and keeps the number, which another thread's
 * socket may have taken by the time the transport is shut down.
 */
TEST(ConnectionRecoveryTest, ShutdownAfterALostConnectionLeavesTheReusedDescriptorAlone) {
  FakeMysqlServer server({Session{"SELECT lost"}});
  Connection connection(ConfigFor(server));
  ASSERT_TRUE(connection.Connect());
  const int transport = connection.GetHandle()->net.fd;

  ASSERT_FALSE(connection.Execute("SELECT lost"));
  int pair[2] = {-1, -1};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
  if (pair[0] != transport) {
    ASSERT_EQ(::dup2(pair[0], transport), transport);
    ::close(pair[0]);
  }

  connection.ShutdownTransport();

  char received = 0;
  EXPECT_EQ(::send(pair[1], "x", 1, 0), 1);
  EXPECT_EQ(::recv(transport, &received, 1, MSG_DONTWAIT), 1);
  EXPECT_EQ(received, 'x');
  ::close(transport);
  ::close(pair[1]);
}

#endif  // USE_MYSQL
