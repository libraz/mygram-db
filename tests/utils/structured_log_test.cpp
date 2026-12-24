/**
 * @file structured_log_test.cpp
 * @brief Tests for structured logging utilities
 */

#include "utils/structured_log.h"

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <limits>
#include <new>
#include <nlohmann/json.hpp>
#include <string>
#include <utility>
#include <vector>

#include "support/log_capture.h"
#include "utils/log_or_drop.h"

using namespace mygramdb::utils;

/**
 * @brief Test fixture for structured logging tests
 *
 * Captures log output for verification.
 */
class StructuredLogTest : public ::testing::Test {
 protected:
  mygramdb::testing::LogCapture log_capture_{spdlog::level::info};

  std::string GetLogOutput() { return log_capture_.Text(); }
};

/**
 * @brief Test basic structured log with event only
 */
TEST_F(StructuredLogTest, EventOnly) {
  StructuredLog().Event("test_event").Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"test_event\""), std::string::npos);
  EXPECT_EQ(output.find("\"message\""), std::string::npos);  // No message field
}

/**
 * @brief Test structured log with event and message
 */
TEST_F(StructuredLogTest, EventAndMessage) {
  StructuredLog().Event("test_event").Message("Test message").Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"test_event\""), std::string::npos);
  EXPECT_NE(output.find("\"message\":\"Test message\""), std::string::npos);
}

TEST_F(StructuredLogTest, DebugLevelLoggingUsesCurrentLoggerLevel) {
  const auto previous_level = spdlog::get_level();
  spdlog::set_level(spdlog::level::info);
  StructuredLog().Event("debug_event").Debug();
  EXPECT_TRUE(GetLogOutput().empty());

  spdlog::set_level(spdlog::level::debug);
  StructuredLog().Event("debug_event").Debug();
  EXPECT_NE(GetLogOutput().find("\"event\":\"debug_event\""), std::string::npos);
  spdlog::set_level(previous_level);
}

/**
 * @brief Test structured log with string fields
 */
TEST_F(StructuredLogTest, StringFields) {
  StructuredLog().Event("test_event").Field("field1", "value1").Field("field2", "value2").Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"field1\":\"value1\""), std::string::npos);
  EXPECT_NE(output.find("\"field2\":\"value2\""), std::string::npos);
}

TEST_F(StructuredLogTest, NullCStringFieldBecomesEmptyString) {
  const char* value = nullptr;

  StructuredLog().Event("test_event").Field("nullable", value).Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"nullable\":\"\""), std::string::npos);
}

TEST_F(StructuredLogTest, NullCStringFieldBecomesEmptyStringInTextFormat) {
  StructuredLog::SetFormat(LogFormat::TEXT);
  const char* value = nullptr;

  StructuredLog().Event("test_event").Field("nullable", value).Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("nullable=\"\""), std::string::npos);
  StructuredLog::SetFormat(LogFormat::JSON);
}

/**
 * @brief Test structured log with integer fields
 */
TEST_F(StructuredLogTest, IntegerFields) {
  StructuredLog()
      .Event("test_event")
      .Field("int_field", static_cast<int64_t>(42))
      .Field("uint_field", static_cast<uint64_t>(100))
      .Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"int_field\":42"), std::string::npos);
  EXPECT_NE(output.find("\"uint_field\":100"), std::string::npos);
}

/**
 * @brief Test structured log with boolean fields
 */
TEST_F(StructuredLogTest, BooleanFields) {
  StructuredLog().Event("test_event").Field("bool_true", true).Field("bool_false", false).Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"bool_true\":true"), std::string::npos);
  EXPECT_NE(output.find("\"bool_false\":false"), std::string::npos);
}

/**
 * @brief Test structured log with double fields
 */
TEST_F(StructuredLogTest, DoubleFields) {
  StructuredLog().Event("test_event").Field("double_field", 3.14159).Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"double_field\":"), std::string::npos);
  EXPECT_NE(output.find("3.14"), std::string::npos);
}

/**
 * @brief Test JSON escaping for special characters
 */
TEST_F(StructuredLogTest, JSONEscaping) {
  StructuredLog()
      .Event("test_event")
      .Field("field_with_quotes", "value with \"quotes\"")
      .Field("field_with_newline", "line1\nline2")
      .Field("field_with_backslash", "path\\to\\file")
      .Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\\\"quotes\\\""), std::string::npos);
  EXPECT_NE(output.find("\\n"), std::string::npos);
  EXPECT_NE(output.find("\\\\"), std::string::npos);
}

/**
 * @brief Test error level logging
 */
TEST_F(StructuredLogTest, ErrorLevel) {
  StructuredLog().Event("error_event").Error();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"error_event\""), std::string::npos);
}

/**
 * @brief Test warning level logging
 */
TEST_F(StructuredLogTest, WarnLevel) {
  StructuredLog().Event("warn_event").Warn();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"warn_event\""), std::string::npos);
}

/**
 * @brief Test critical level logging
 */
TEST_F(StructuredLogTest, CriticalLevel) {
  StructuredLog().Event("critical_event").Critical();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"critical_event\""), std::string::npos);
}

/**
 * @brief Test LogMySQLConnectionError helper
 */
TEST_F(StructuredLogTest, MySQLConnectionErrorHelper) {
  LogMySQLConnectionError("localhost", 3306, "Connection refused");

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"mysql_connection_error\""), std::string::npos);
  EXPECT_NE(output.find("\"host\":\"localhost\""), std::string::npos);
  EXPECT_NE(output.find("\"port\":3306"), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"Connection refused\""), std::string::npos);
}

/**
 * @brief Test LogMySQLQueryError helper
 */
TEST_F(StructuredLogTest, MySQLQueryErrorHelper) {
  LogMySQLQueryError("SELECT * FROM table", "Table not found");

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"mysql_query_error\""), std::string::npos);
  EXPECT_NE(output.find("\"query\":\"SELECT * FROM table\""), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"Table not found\""), std::string::npos);
}

/**
 * @brief Test LogBinlogError helper
 */
TEST_F(StructuredLogTest, BinlogErrorHelper) {
  LogBinlogError("connection_lost", "uuid:1-10", "Connection timeout", 3);

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"binlog_error\""), std::string::npos);
  EXPECT_NE(output.find("\"type\":\"connection_lost\""), std::string::npos);
  EXPECT_NE(output.find("\"gtid\":\"uuid:1-10\""), std::string::npos);
  EXPECT_NE(output.find("\"retry_count\":3"), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"Connection timeout\""), std::string::npos);
}

/**
 * @brief Test LogStorageError helper
 */
TEST_F(StructuredLogTest, StorageErrorHelper) {
  LogStorageError("read", "/path/to/file.dump", "File not found");

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"storage_error\""), std::string::npos);
  EXPECT_NE(output.find("\"operation\":\"read\""), std::string::npos);
  EXPECT_NE(output.find("\"filepath\":\"/path/to/file.dump\""), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"File not found\""), std::string::npos);
}

/**
 * @brief Test LogQueryParseError helper
 */
TEST_F(StructuredLogTest, QueryParseErrorHelper) {
  LogQueryParseError("INVALID QUERY", "Unexpected token", 8);

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"query_parse_error\""), std::string::npos);
  EXPECT_NE(output.find("\"query\":\"INVALID QUERY\""), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"Unexpected token\""), std::string::npos);
  EXPECT_NE(output.find("\"position\":8"), std::string::npos);
}

/**
 * @brief Test long query truncation
 */
TEST_F(StructuredLogTest, LongQueryTruncation) {
  std::string long_query(300, 'A');  // 300 character query
  LogMySQLQueryError(long_query, "Query too long");

  std::string output = GetLogOutput();
  // Query should be truncated to 200 characters
  EXPECT_EQ(output.find(std::string(201, 'A')), std::string::npos);
  EXPECT_NE(output.find(std::string(200, 'A')), std::string::npos);
}

TEST_F(StructuredLogTest, QueryTruncationDoesNotSplitUtf8) {
  std::string query(199, 'A');
  query += "\xE3\x81\x82";
  query += "B";

  const std::string truncated = StructuredLog::TruncateUtf8Prefix(query, kMaxQueryLogLength);
  EXPECT_EQ(truncated, std::string(199, 'A'));

  LogQueryParseError(query, "Query too long");

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"query\":\"" + std::string(199, 'A') + "\""), std::string::npos);
  EXPECT_EQ(output.find("\xE3"), std::string::npos);
}

/**
 * @brief Test chaining multiple fields
 */
TEST_F(StructuredLogTest, MultipleFieldTypes) {
  StructuredLog()
      .Event("mixed_event")
      .Field("str_field", "test")
      .Field("int_field", static_cast<int64_t>(42))
      .Field("bool_field", true)
      .Field("double_field", 3.14)
      .Message("Mixed types test")
      .Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"str_field\":\"test\""), std::string::npos);
  EXPECT_NE(output.find("\"int_field\":42"), std::string::npos);
  EXPECT_NE(output.find("\"bool_field\":true"), std::string::npos);
  EXPECT_NE(output.find("\"double_field\":"), std::string::npos);
  EXPECT_NE(output.find("\"message\":\"Mixed types test\""), std::string::npos);
}

TEST_F(StructuredLogTest, IntegralFieldOverloadsAcceptCommonTypes) {
  const int int_value = -7;
  const uint32_t uint32_value = 42;
  const size_t size_value = 123;

  StructuredLog()
      .Event("integer_event")
      .Field("int_value", int_value)
      .Field("uint32_value", uint32_value)
      .Field("size_value", size_value)
      .Field("bool_value", true)
      .Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"int_value\":-7"), std::string::npos);
  EXPECT_NE(output.find("\"uint32_value\":42"), std::string::npos);
  EXPECT_NE(output.find("\"size_value\":123"), std::string::npos);
  EXPECT_NE(output.find("\"bool_value\":true"), std::string::npos);
}

/**
 * @brief Test TEXT format output
 */
TEST_F(StructuredLogTest, TextFormatBasic) {
  StructuredLog::SetFormat(LogFormat::TEXT);

  StructuredLog().Event("test_event").Field("key", "value").Info();

  std::string output = GetLogOutput();
  EXPECT_EQ(output, "event=test_event key=value\n");

  // Restore JSON format for other tests
  StructuredLog::SetFormat(LogFormat::JSON);
}

/**
 * @brief Test TEXT format with multiple fields
 */
TEST_F(StructuredLogTest, TextFormatMultipleFields) {
  StructuredLog::SetFormat(LogFormat::TEXT);

  StructuredLog()
      .Event("database_error")
      .Field("table", "users")
      .Field("error_code", static_cast<int64_t>(500))
      .Field("retry", true)
      .Message("Connection failed")
      .Error();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("event=database_error"), std::string::npos);
  EXPECT_NE(output.find("table=users"), std::string::npos);
  EXPECT_NE(output.find("error_code=500"), std::string::npos);
  EXPECT_NE(output.find("retry=true"), std::string::npos);
  EXPECT_NE(output.find("message=\"Connection failed\""), std::string::npos);

  // Restore JSON format for other tests
  StructuredLog::SetFormat(LogFormat::JSON);
}

TEST_F(StructuredLogTest, FormatIsCapturedPerBuilder) {
  StructuredLog::SetFormat(LogFormat::JSON);

  auto log = StructuredLog().Event("test_event").Field("key", "value");
  StructuredLog::SetFormat(LogFormat::TEXT);
  log.Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"test_event\""), std::string::npos);
  EXPECT_NE(output.find("\"key\":\"value\""), std::string::npos);
  EXPECT_EQ(output.find("event=test_event"), std::string::npos);

  StructuredLog::SetFormat(LogFormat::JSON);
}

/**
 * @brief Test TEXT format with string containing spaces
 */
TEST_F(StructuredLogTest, TextFormatStringWithSpaces) {
  StructuredLog::SetFormat(LogFormat::TEXT);

  StructuredLog().Event("message_event").Field("message", "Hello World").Info();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("message=\"Hello World\""), std::string::npos);

  // Restore JSON format for other tests
  StructuredLog::SetFormat(LogFormat::JSON);
}

/**
 * @brief Test FieldError shortcut emits both "error" and "error_code" fields
 */
TEST_F(StructuredLogTest, FieldErrorEmitsMessageAndCode) {
  Error err(ErrorCode::kStorageReadError, "disk read failed");

  StructuredLog().Event("storage_op").FieldError(err).Error();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"storage_op\""), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"disk read failed\""), std::string::npos);
  // kStorageReadError = 5001
  EXPECT_NE(output.find("\"error_code\":5001"), std::string::npos);
}

/**
 * @brief FieldError uses err.message(), not the formatted to_string()
 */
TEST_F(StructuredLogTest, FieldErrorUsesPlainMessage) {
  // Constructor with three args sets context, but message() should still
  // return only the message portion, not the bracketed code-prefixed form.
  Error err(ErrorCode::kInvalidArgument, "bad input", "ctx");

  StructuredLog().Event("op").FieldError(err).Error();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"error\":\"bad input\""), std::string::npos);
  // kInvalidArgument = 2
  EXPECT_NE(output.find("\"error_code\":2"), std::string::npos);
  // The bracket-prefixed form should NOT appear in the "error" field
  EXPECT_EQ(output.find("\"error\":\"[Invalid argument"), std::string::npos);
}

/**
 * @brief FieldError chains with other Field calls
 */
TEST_F(StructuredLogTest, FieldErrorChainable) {
  Error err(ErrorCode::kQuerySyntaxError, "missing operand");

  StructuredLog().Event("query_op").Field("table", "articles").FieldError(err).Field("retry", false).Error();

  std::string output = GetLogOutput();
  EXPECT_NE(output.find("\"event\":\"query_op\""), std::string::npos);
  EXPECT_NE(output.find("\"table\":\"articles\""), std::string::npos);
  EXPECT_NE(output.find("\"error\":\"missing operand\""), std::string::npos);
  // kQuerySyntaxError = 3000
  EXPECT_NE(output.find("\"error_code\":3000"), std::string::npos);
  EXPECT_NE(output.find("\"retry\":false"), std::string::npos);
}

/**
 * @brief Test ParseFormat() function
 */
TEST_F(StructuredLogTest, ParseFormat) {
  // Test parsing "text" to TEXT format
  EXPECT_EQ(StructuredLog::ParseFormat("text"), LogFormat::TEXT);

  // Test parsing "json" to JSON format
  EXPECT_EQ(StructuredLog::ParseFormat("json"), LogFormat::JSON);

  // Test default to JSON for unknown values
  EXPECT_EQ(StructuredLog::ParseFormat("unknown"), LogFormat::JSON);
  EXPECT_EQ(StructuredLog::ParseFormat(""), LogFormat::JSON);
  EXPECT_EQ(StructuredLog::ParseFormat("TEXT"), LogFormat::JSON);  // Case sensitive
  EXPECT_EQ(StructuredLog::ParseFormat("JSON"), LogFormat::JSON);  // Case sensitive
}

TEST_F(StructuredLogTest, JsonBodyStaysValidForNonFiniteNumbers) {
  StructuredLog()
      .Event("ratio")
      .Field("nan", std::numeric_limits<double>::quiet_NaN())
      .Field("inf", std::numeric_limits<double>::infinity())
      .Field("negative_inf", -std::numeric_limits<double>::infinity())
      .Field("finite", 0.5)
      .Info();

  const auto body = nlohmann::json::parse(GetLogOutput(), nullptr, /*allow_exceptions=*/false);
  ASSERT_FALSE(body.is_discarded()) << GetLogOutput();
  EXPECT_TRUE(body["nan"].is_null());
  EXPECT_TRUE(body["inf"].is_null());
  EXPECT_TRUE(body["negative_inf"].is_null());
  EXPECT_EQ(body["finite"], 0.5);
}

TEST_F(StructuredLogTest, JsonBodyReplacesInvalidUtf8AndKeepsEveryControlByte) {
  std::string controls;
  for (char byte = 1; byte < 0x20; ++byte) {
    controls += byte;
  }
  controls += '\x7f';
  StructuredLog()
      .Event("bytes")
      .Field("invalid", std::string("a\xff\xe3\x81") + "b")
      .Field("valid", "\xE3\x81\x82")
      .Field("controls", controls)
      .Info();

  const auto body = nlohmann::json::parse(GetLogOutput(), nullptr, /*allow_exceptions=*/false);
  ASSERT_FALSE(body.is_discarded()) << GetLogOutput();
  EXPECT_EQ(body["invalid"], "a\uFFFD\uFFFD\uFFFDb");
  EXPECT_EQ(body["valid"], "\xE3\x81\x82");
  EXPECT_EQ(body["controls"], controls);
}

TEST_F(StructuredLogTest, TextValuesAreQuotedWheneverTheBareFormIsAmbiguous) {
  StructuredLog::SetFormat(LogFormat::TEXT);
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"plain", "plain"},
      {"", R"("")"},
      {"a b", R"("a b")"},
      {"a=b", R"("a=b")"},
      {R"(a"b)", R"("a\"b")"},
      {"a\rb", R"("a\rb")"},
      {"a\tb", R"("a\tb")"},
      {"a\nb", R"("a\nb")"},
      {"a\x1b[31m", R"("a\u001b[31m")"},
      {R"(C:\dir)", R"(C:\dir)"},
      {"\xE3\x81\x82", "\xE3\x81\x82"},
      {"a\xff", "a\xEF\xBF\xBD"},
  };
  std::string expected;
  for (const auto& [value, rendered] : cases) {
    StructuredLog().Event("e").Field("k", value).Info();
    expected += "event=e k=" + rendered + "\n";
  }
  EXPECT_EQ(GetLogOutput(), expected);
  StructuredLog::SetFormat(LogFormat::JSON);
}

TEST_F(StructuredLogTest, LineThatCannotBeBuiltIsDropped) {
  LogOrDrop([] {
    StructuredLog log;
    log.Event("lost");
    throw std::bad_alloc();
  });
  LogOrDrop([] { StructuredLog().Event("kept").Info(); });
  EXPECT_EQ(GetLogOutput(), "{\"event\":\"kept\"}\n");
}

TEST(BuildOrTest, FallbackReplacesATextThatCannotBeBuilt) {
  EXPECT_EQ(BuildOr(kOutOfMemoryCause, [] { return std::string("the real cause"); }), "the real cause");
  EXPECT_EQ(BuildOr(kOutOfMemoryCause, []() -> std::string { throw std::bad_alloc(); }), "out of memory");
  // The premise of the length limit: a text this long needs no allocation.
  EXPECT_GE(std::string().capacity(), kInlineStringLength);
}
