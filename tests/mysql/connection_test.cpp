/**
 * @file connection_test.cpp
 * @brief Unit tests for MySQL connection wrapper
 */

#include "mysql/connection.h"

#include <gtest/gtest.h>

#ifdef USE_MYSQL

#include "mysql_test_helpers.h"

using namespace mygramdb::mysql;

/**
 * @brief Test GTID parsing - basic format
 */
TEST(MySQLConnectionTest, GTIDParseBasic) {
  auto gtid = GTID::Parse("3E11FA47-71CA-11E1-9E33-C80AA9429562:1");

  ASSERT_TRUE(gtid) << "Failed to parse GTID: " << gtid.error().to_string();
  EXPECT_EQ(gtid->server_uuid, "3e11fa47-71ca-11e1-9e33-c80aa9429562");
  EXPECT_EQ(gtid->transaction_id, 1);
}

/**
 * @brief Test GTID parsing - range format
 */
TEST(MySQLConnectionTest, GTIDParseRange) {
  auto gtid = GTID::Parse("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100");

  ASSERT_TRUE(gtid) << "Failed to parse GTID: " << gtid.error().to_string();
  EXPECT_EQ(gtid->server_uuid, "3e11fa47-71ca-11e1-9e33-c80aa9429562");
  EXPECT_EQ(gtid->transaction_id, 100);  // Should parse end of range
}

/**
 * @brief Test GTID parsing - large transaction ID
 */
TEST(MySQLConnectionTest, GTIDParseLargeID) {
  auto gtid = GTID::Parse("3E11FA47-71CA-11E1-9E33-C80AA9429562:1000000");

  ASSERT_TRUE(gtid) << "Failed to parse GTID: " << gtid.error().to_string();
  EXPECT_EQ(gtid->transaction_id, 1000000);
}

/**
 * @brief Test GTID parsing - invalid format (no colon)
 */
TEST(MySQLConnectionTest, GTIDParseInvalidNoColon) {
  auto gtid = GTID::Parse("3E11FA47-71CA-11E1-9E33-C80AA9429562");

  EXPECT_FALSE(gtid);
}

/**
 * @brief Test GTID parsing - invalid format (non-numeric ID)
 */
TEST(MySQLConnectionTest, GTIDParseInvalidNonNumeric) {
  auto gtid = GTID::Parse("3E11FA47-71CA-11E1-9E33-C80AA9429562:abc");

  EXPECT_FALSE(gtid);
}

/**
 * @brief Test GTID parsing - empty string
 */
TEST(MySQLConnectionTest, GTIDParseEmpty) {
  auto gtid = GTID::Parse("");

  EXPECT_FALSE(gtid);
}

/**
 * @brief Test GTID ToString
 */
TEST(MySQLConnectionTest, GTIDToString) {
  GTID gtid;
  gtid.server_uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
  gtid.transaction_id = 42;

  EXPECT_EQ(gtid.ToString(), "3E11FA47-71CA-11E1-9E33-C80AA9429562:42");
}

/**
 * @brief Test GTID equality
 */
TEST(MySQLConnectionTest, GTIDEquality) {
  GTID gtid1;
  gtid1.server_uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
  gtid1.transaction_id = 42;

  GTID gtid2;
  gtid2.server_uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
  gtid2.transaction_id = 42;

  GTID gtid3;
  gtid3.server_uuid = "DIFFERENT-UUID";
  gtid3.transaction_id = 42;

  EXPECT_EQ(gtid1, gtid2);
  EXPECT_NE(gtid1, gtid3);
}

/**
 * @brief Test GTID round-trip (Parse -> ToString)
 */
TEST(MySQLConnectionTest, GTIDRoundTrip) {
  std::string original = "3e11fa47-71ca-11e1-9e33-c80aa9429562:123";

  auto gtid = GTID::Parse(original);
  ASSERT_TRUE(gtid) << "Failed to parse GTID: " << gtid.error().to_string();

  std::string result = gtid->ToString();
  EXPECT_EQ(result, original);
}

/**
 * @brief Test Connection construction
 */
TEST(MySQLConnectionTest, ConnectionConstruct) {
  Connection::Config config;
  config.host = "localhost";
  config.port = 3306;
  config.user = "test";
  config.password = "test";
  config.database = "testdb";

  Connection conn(config);

  // Should construct successfully (not connected yet)
  EXPECT_FALSE(conn.IsConnected());
}

/**
 * @brief Test Connection move constructor
 */
TEST(MySQLConnectionTest, ConnectionMove) {
  Connection::Config config;
  config.host = "localhost";

  Connection conn1(config);
  Connection conn2(std::move(conn1));

  // conn2 should take ownership
  EXPECT_FALSE(conn2.IsConnected());
}

/**
 * @brief Test IsGTIDModeEnabled without connection
 *
 * This tests that IsGTIDModeEnabled returns false when not connected,
 * rather than crashing. Actual GTID mode detection is tested in integration tests.
 */
TEST(MySQLConnectionTest, IsGTIDModeEnabledWithoutConnection) {
  Connection::Config config;
  config.host = "localhost";
  config.user = "test";
  config.password = "test";

  Connection conn(config);

  // Should return an error when not connected (doesn't crash)
  auto result = conn.IsGTIDModeEnabled();
  EXPECT_FALSE(result);
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLDisconnected);
}

TEST(MySQLConnectionTest, QueryErrorClassificationPreservesRetryableTransportFailures) {
  using mygram::utils::ErrorCode;

  EXPECT_EQ(internal::ClassifyQueryErrorCode(2006), ErrorCode::kMySQLDisconnected);  // CR_SERVER_GONE_ERROR
  EXPECT_EQ(internal::ClassifyQueryErrorCode(2013), ErrorCode::kMySQLDisconnected);  // CR_SERVER_LOST/read timeout
  EXPECT_EQ(internal::ClassifyQueryErrorCode(2055), ErrorCode::kMySQLDisconnected);  // CR_SERVER_LOST_EXTENDED
}

TEST(MySQLConnectionTest, QueryErrorClassificationTreatsEveryTransientServerErrorAsRetryable) {
  using mygram::utils::ErrorCode;

  // Shutdown, network errors, a killed connection and an interaction timeout end the connection.
  for (const unsigned int native_error : {1053U, 1152U, 1158U, 1159U, 1160U, 1161U, 1927U, 4031U}) {
    EXPECT_TRUE(internal::IsConnectionEndingError(native_error)) << native_error;
    EXPECT_EQ(internal::ClassifyQueryErrorCode(native_error), ErrorCode::kMySQLDisconnected) << native_error;
  }
  // An interrupted or deadlocked statement leaves the connection usable and can be run again.
  for (const unsigned int native_error : {1213U, 1317U}) {
    EXPECT_FALSE(internal::IsConnectionEndingError(native_error)) << native_error;
    EXPECT_EQ(internal::ClassifyQueryErrorCode(native_error), ErrorCode::kMySQLTimeout) << native_error;
  }
  EXPECT_FALSE(internal::IsConnectionEndingError(1146));
}

TEST(MySQLConnectionTest, QueryErrorClassificationKeepsSemanticFailuresTerminal) {
  using mygram::utils::ErrorCode;

  EXPECT_EQ(internal::ClassifyQueryErrorCode(1146), ErrorCode::kMySQLTableNotFound);
  EXPECT_EQ(internal::ClassifyQueryErrorCode(1054), ErrorCode::kMySQLColumnNotFound);
  EXPECT_EQ(internal::ClassifyQueryErrorCode(1045), ErrorCode::kPermissionDenied);
  // A replication account missing REPLICATION CLIENT reports 1227 rather than a
  // generic access denial, and the binary log status query relies on the
  // distinction to skip its pre-8.4 fallback.
  EXPECT_EQ(internal::ClassifyQueryErrorCode(1227), ErrorCode::kPermissionDenied);
  EXPECT_EQ(internal::ClassifyQueryErrorCode(1064), ErrorCode::kMySQLQueryFailed);
}

TEST(MySQLConnectionTest, ConnectErrorClassificationSeparatesRefusedCredentials) {
  using mygram::utils::ErrorCode;

  // A client that reads the code must be able to tell a wrong password from an
  // unreachable host: the first is not worth retrying, the second is.
  EXPECT_EQ(internal::ClassifyConnectErrorCode(1045), ErrorCode::kMySQLAuthFailed);
  EXPECT_EQ(internal::ClassifyConnectErrorCode(1044), ErrorCode::kMySQLAuthFailed);
  EXPECT_EQ(internal::ClassifyConnectErrorCode(2003), ErrorCode::kMySQLConnectionFailed);  // CR_CONN_HOST_ERROR
  EXPECT_EQ(internal::ClassifyConnectErrorCode(0), ErrorCode::kMySQLConnectionFailed);
}

TEST(QueryErrorDescription, StatementTimeLimitStaysPermanentAndCarriesTheOperatorHint) {
  using mygram::utils::ErrorCode;

  for (const unsigned int native_error : {kMySQLErrQueryTimeout, kMariaDBErrStatementTimeout}) {
    EXPECT_EQ(internal::ClassifyQueryErrorCode(native_error), ErrorCode::kMySQLQueryFailed) << native_error;
    const std::string message = internal::DescribeQueryError(native_error, "Query execution was interrupted");
    EXPECT_EQ(message.rfind("Query execution was interrupted; ", 0), 0U) << message;
    EXPECT_NE(message.find("exempt this account"), std::string::npos) << message;
  }
}

TEST(QueryErrorDescription, OtherErrorsKeepTheServerMessageVerbatim) {
  for (const unsigned int native_error : {1146U, 1317U, 2013U, 1064U}) {
    EXPECT_EQ(internal::DescribeQueryError(native_error, "server text"), "server text") << native_error;
  }
  EXPECT_EQ(internal::DescribeQueryError(1146U, nullptr), "");
}

TEST(TransientSourceError, OnlyUnreachableOrInterruptedSourceIsTransient) {
  using mygram::utils::ErrorCode;

  EXPECT_TRUE(IsTransientSourceError(ErrorCode::kMySQLConnectionFailed));
  EXPECT_TRUE(IsTransientSourceError(ErrorCode::kMySQLDisconnected));
  EXPECT_TRUE(IsTransientSourceError(ErrorCode::kMySQLTimeout));
  for (const ErrorCode code :
       {ErrorCode::kMySQLQueryFailed, ErrorCode::kMySQLAuthFailed, ErrorCode::kMySQLTableNotFound,
        ErrorCode::kMySQLColumnNotFound, ErrorCode::kPermissionDenied, ErrorCode::kStorageSnapshotBuildFailed}) {
    EXPECT_FALSE(IsTransientSourceError(code)) << static_cast<int>(code);
  }
}

/**
 * @brief Test MySQLResult RAII wrapper prevents memory leak
 *
 * Verifies that MySQLResult automatically frees MYSQL_RES* on destruction,
 * preventing the memory leaks that occurred with raw MYSQL_RES* pointers.
 */
TEST(MySQLConnectionTest, MySQLResultRAIIWrapper) {
  // Test that MySQLResult can be constructed with nullptr
  {
    MySQLResult result(nullptr);
    EXPECT_FALSE(result);
    EXPECT_EQ(result.get(), nullptr);
  }  // Destructor should handle nullptr safely

  // Test that MySQLResult can be moved
  {
    MySQLResult result1(nullptr);
    MySQLResult result2 = std::move(result1);
    EXPECT_FALSE(result2);
  }

  // Test that MySQLResult can be returned from function
  auto create_result = []() -> MySQLResult { return MySQLResult(nullptr); };

  MySQLResult result = create_result();
  EXPECT_FALSE(result);

  // Note: Actual MYSQL_RES* memory management is tested in integration tests
  // where we have a real MySQL connection. Here we verify the wrapper compiles
  // and behaves correctly with nullptr.
}

/**
 * @brief Test MySQLResult usage pattern matching Execute() return type
 */
TEST(MySQLConnectionTest, MySQLResultUsagePattern) {
  // Simulate the usage pattern in connection methods
  auto simulate_execute = []() -> MySQLResult {
    // In real code, this would be mysql_store_result()
    return MySQLResult(nullptr);
  };

  // Pattern 1: Check if result is valid
  MySQLResult result1 = simulate_execute();
  if (!result1) {
    // This is the expected path with nullptr
    SUCCEED();
  }

  // Pattern 2: Use result.get() to access raw pointer
  MySQLResult result2 = simulate_execute();
  MYSQL_RES* raw_ptr = result2.get();
  EXPECT_EQ(raw_ptr, nullptr);

  // Pattern 3: Result goes out of scope and is automatically freed
  {
    MySQLResult scoped_result = simulate_execute();
    // No manual mysql_free_result() needed
  }  // Automatically freed here

  SUCCEED();
}

/**
 * @brief Test SetGTIDNext rejects SQL injection attempts
 */
TEST(MySQLConnectionTest, SetGTIDNextSQLInjection) {
  Connection::Config config;
  config.host = "localhost";
  config.port = 3306;
  config.user = "test";
  config.password = "test";
  config.database = "test";
  Connection conn(config);

  // Test SQL injection attempt - should be rejected by validation
  EXPECT_FALSE(conn.SetGTIDNext("'; DROP TABLE users--"));
  EXPECT_FALSE(conn.SetGTIDNext("3E11FA47' OR '1'='1"));
  EXPECT_FALSE(conn.SetGTIDNext("UNION SELECT * FROM information_schema"));

  // Valid GTID should pass validation (even without connection)
  // Note: This will still fail because there's no MySQL connection,
  // but it should pass the validation step
  auto result = conn.SetGTIDNext("3E11FA47-71CA-11E1-9E33-C80AA9429562:1");
  // Without a connection, ExecuteUpdate will fail, but validation passed
  EXPECT_FALSE(result);  // No connection

  // AUTOMATIC should also pass validation
  EXPECT_FALSE(conn.SetGTIDNext("AUTOMATIC"));  // No connection, but validation passes
}

/**
 * @brief Test GTID validation with edge cases
 */
TEST(MySQLConnectionTest, GTIDValidationEdgeCases) {
  Connection::Config config;
  config.host = "localhost";
  config.port = 3306;
  config.user = "test";
  config.password = "test";
  config.database = "test";
  Connection conn(config);

  // Empty string
  EXPECT_FALSE(conn.SetGTIDNext(""));

  // Missing transaction ID
  EXPECT_FALSE(conn.SetGTIDNext("3E11FA47-71CA-11E1-9E33-C80AA9429562"));

  // Invalid UUID format
  EXPECT_FALSE(conn.SetGTIDNext("INVALID-UUID:123"));

  // SQL keywords
  EXPECT_FALSE(conn.SetGTIDNext("SELECT"));
  EXPECT_FALSE(conn.SetGTIDNext("DROP"));
  EXPECT_FALSE(conn.SetGTIDNext("INSERT"));
}

/**
 * @brief Only a validated UUID and a transaction number of at least 1 reach SET GTID_NEXT.
 *
 * Every rejection below is reported as an invalid GTID, which the connection
 * returns before it issues any statement.
 */
TEST(MySQLConnectionTest, SetGTIDNextRejectsMalformedGtidBeforeAnyQuery) {
  Connection::Config config;
  config.host = "localhost";
  config.user = "test";
  Connection conn(config);

  for (const char* gtid : {"a' OR '1'='1:5", "3e11fa47-71ca-11e1-9e33-c80aa9429562:0",
                           "3e11fa47-71ca-11e1-9e33-c80aa942956':5", "3e11fa47-71ca-11e1-9e33-c80aa9429562:tag:5",
                           "3e11fa47-71ca-11e1-9e33-c80aa9429562:1,3e11fa47-71ca-11e1-9e33-c80aa9429563:1"}) {
    auto result = conn.SetGTIDNext(gtid);
    ASSERT_FALSE(result) << gtid;
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kMySQLInvalidGTID) << gtid;
  }

  auto canonical = GTID::Parse("3E11FA47-71CA-11E1-9E33-C80AA9429562:7");
  ASSERT_TRUE(canonical) << canonical.error().to_string();
  EXPECT_EQ(canonical->ToString(), "3e11fa47-71ca-11e1-9e33-c80aa9429562:7");
}

TEST(MySQLConnectionIntegrationTest, ExecuteStreamingDoesNotMaterializeRowsClientSide) {
  if (!mygramdb::mysql::testing::ShouldRunMySQLIntegrationTests()) {
    GTEST_SKIP() << "MySQL integration tests are disabled. Set ENABLE_MYSQL_INTEGRATION_TESTS=1 to enable.";
  }

  Connection connection(mygramdb::mysql::testing::GetMySQLTestConfig());
  auto connect_result = connection.Connect("streaming-result-test");
  ASSERT_TRUE(connect_result) << "MySQL connection failed: " << connect_result.error().message();

  auto result = connection.ExecuteStreaming("SELECT 1 AS value UNION ALL SELECT 2 UNION ALL SELECT 3");
  ASSERT_TRUE(result) << result.error().message();
  ASSERT_NE(result->get(), nullptr);

  // mysql_use_result() cannot know the row count before rows are fetched.
  // mysql_store_result() would report all three rows at this point.
  EXPECT_EQ(mysql_num_rows(result->get()), 0U);

  size_t rows = 0;
  while (mysql_fetch_row(result->get()) != nullptr) {
    ++rows;
  }
  EXPECT_EQ(mysql_errno(connection.GetHandle()), 0U) << mysql_error(connection.GetHandle());
  EXPECT_EQ(rows, 3U);
  EXPECT_EQ(mysql_num_rows(result->get()), 3U);
  result->reset();

  // Exhausting and releasing the stream must leave the connection reusable.
  auto followup = connection.Execute("SELECT 4");
  ASSERT_TRUE(followup) << followup.error().message();
  ASSERT_NE(mysql_fetch_row(followup->get()), nullptr);
}

#endif  // USE_MYSQL
