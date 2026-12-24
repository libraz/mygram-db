/**
 * @file log_format_test.cpp
 * @brief Tests for the shape of a whole log line in each log format, on stdout and in a file
 */

#include <gtest/gtest.h>
#include <spdlog/details/log_msg_buffer.h>
#include <spdlog/pattern_formatter.h>
#include <spdlog/sinks/base_sink.h>
#include <spdlog/spdlog.h>
#include <unistd.h>

#include <chrono>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <new>
#include <nlohmann/json.hpp>
#include <optional>
#include <regex>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "support/log_capture.h"
#include "utils/log_manager.h"
#include "utils/structured_log.h"

namespace {

using mygramdb::utils::LogFormat;
using mygramdb::utils::LogManager;
using mygramdb::utils::ScopedLogHold;
using mygramdb::utils::StructuredLog;
using nlohmann::json;

std::vector<std::string> SplitLines(const std::string& text) {
  std::vector<std::string> lines;
  std::istringstream stream(text);
  for (std::string line; std::getline(stream, line);) {
    lines.push_back(line);
  }
  return lines;
}

std::string ReadFile(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  std::ostringstream content;
  content << input.rdbuf();
  return content.str();
}

/// Keeps each message with the line that the installed formatter made of it.
class RecordingSink : public spdlog::sinks::base_sink<std::mutex> {
 public:
  struct Record {
    spdlog::details::log_msg_buffer message;
    std::string line;
  };
  std::vector<Record> records;

 protected:
  void sink_it_(const spdlog::details::log_msg& msg) override {
    spdlog::memory_buf_t formatted;
    formatter_->format(msg, formatted);
    records.push_back({spdlog::details::log_msg_buffer(msg), std::string(formatted.data(), formatted.size())});
  }
  void flush_() override {}
};

void LogOneOfEach() {
  StructuredLog().Event("golden").Message("two words").Field("count", 3).Field("path", "/a b").Warn();
  spdlog::info("plain {}", 7);
}

class LogFormatTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() override {
    if (ToFile()) {
      std::string pattern = (std::filesystem::temp_directory_path() / "mygram_log_format_XXXXXX").string();
      ASSERT_NE(mkdtemp(pattern.data()), nullptr);
      directory_ = pattern;
      ASSERT_TRUE(LogManager::Instance().OpenFile((directory_ / "server.log").string()));
    } else {
      ::testing::internal::CaptureStdout();
    }
  }

  void TearDown() override {
    if (!ToFile() && !captured_) {
      ::testing::internal::GetCapturedStdout();
    }
    LogManager::Instance().SetFormat(LogFormat::JSON);
    spdlog::set_default_logger(previous_);
    if (!directory_.empty()) {
      std::filesystem::remove_all(directory_);
    }
  }

  static bool ToFile() { return GetParam(); }

  const std::shared_ptr<spdlog::logger>& Previous() const { return previous_; }

  void Rotate() {
    std::filesystem::rename(directory_ / "server.log", directory_ / "server.log.old");
    ASSERT_TRUE(LogManager::Instance().OpenFile((directory_ / "server.log").string()));
  }

  std::string Output() {
    if (ToFile()) {
      return ReadFile(directory_ / "server.log");
    }
    captured_ = true;
    return ::testing::internal::GetCapturedStdout();
  }

 private:
  std::shared_ptr<spdlog::logger> previous_ = spdlog::default_logger();
  std::filesystem::path directory_;
  bool captured_ = false;
};

const std::string kPrefix = R"(\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}\] )";
const std::string kJsonlTime = R"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}[+-]\d\d:\d\d)";

TEST_P(LogFormatTest, JsonKeepsItsLineShape) {
  LogManager::Instance().SetFormat(LogFormat::JSON);
  LogOneOfEach();

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 2U);
  const std::string name = ToFile() ? R"(\[mygramdb\] )" : "";
  EXPECT_TRUE(std::regex_match(
      lines[0], std::regex(kPrefix + name +
                           R"re(\[warning\] \{"event":"golden","message":"two words","count":3,"path":"/a b"\})re")))
      << lines[0];
  EXPECT_TRUE(std::regex_match(lines[1], std::regex(kPrefix + name + R"(\[info\] plain 7)"))) << lines[1];
}

TEST_P(LogFormatTest, TextKeepsItsLineShape) {
  LogManager::Instance().SetFormat(LogFormat::TEXT);
  LogOneOfEach();

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 2U);
  const std::string name = ToFile() ? R"(\[mygramdb\] )" : "";
  EXPECT_TRUE(std::regex_match(
      lines[0], std::regex(kPrefix + name + R"re(\[warning\] event=golden message="two words" count=3 path="/a b")re")))
      << lines[0];
  EXPECT_TRUE(std::regex_match(lines[1], std::regex(kPrefix + name + R"(\[info\] plain 7)"))) << lines[1];
}

TEST_P(LogFormatTest, JsonlLineIsOneObject) {
  LogManager::Instance().SetFormat(LogFormat::JSONL);
  LogOneOfEach();
  spdlog::error("quote \" newline \n byte \xff end");
  StructuredLog().Critical();

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 4U);
  EXPECT_TRUE(std::regex_match(
      lines[0],
      std::regex(R"re(\{"time":")re" + kJsonlTime +
                 R"re(","level":"warning","event":"golden","message":"two words","count":3,"path":"/a b"\})re")))
      << lines[0];
  EXPECT_TRUE(std::regex_match(
      lines[1], std::regex(R"re(\{"time":")re" + kJsonlTime + R"re(","level":"info","message":"plain 7"\})re")))
      << lines[1];
  const json escaped = json::parse(lines[2]);
  EXPECT_EQ(escaped["level"], "error");
  EXPECT_EQ(escaped["message"], "quote \" newline \n byte \xEF\xBF\xBD end");
  const json empty = json::parse(lines[3]);
  EXPECT_EQ(empty.size(), 2U);
  EXPECT_EQ(empty["level"], "critical");
}

TEST_P(LogFormatTest, StructuredLogSetFormatSwitchesBothKindsOfLine) {
  LogManager::Instance().SetFormat(LogFormat::JSON);
  LogOneOfEach();
  StructuredLog::SetFormat(LogFormat::JSONL);
  LogOneOfEach();
  StructuredLog::SetFormat(LogFormat::TEXT);
  LogOneOfEach();

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 6U);
  for (size_t index = 0; index < lines.size(); ++index) {
    const bool jsonl = index == 2 || index == 3;
    EXPECT_EQ(json::accept(lines[index]), jsonl) << lines[index];
  }
}

INSTANTIATE_TEST_SUITE_P(Sinks, LogFormatTest, ::testing::Values(false, true),
                         [](const auto& info) { return info.param ? "File" : "Stdout"; });

TEST(LogLineFormatterTest, JsonAndTextLinesEqualTheDefaultFormatter) {
  auto sink = std::make_shared<RecordingSink>();
  mygramdb::testing::ScopedDefaultLogger scope(std::make_shared<spdlog::logger>("recorder", sink));
  for (const LogFormat format : {LogFormat::JSON, LogFormat::TEXT}) {
    LogManager::Instance().SetFormat(format);
    LogOneOfEach();
  }
  StructuredLog::SetFormat(LogFormat::JSON);

  ASSERT_EQ(sink->records.size(), 4U);
  spdlog::pattern_formatter reference;
  for (const auto& record : sink->records) {
    spdlog::memory_buf_t expected;
    reference.format(record.message, expected);
    EXPECT_EQ(record.line, std::string(expected.data(), expected.size()));
  }
}

TEST(LogLineFormatterTest, StructuredLineTakesTheFormatInForceWhenItIsWritten) {
  auto sink = std::make_shared<RecordingSink>();
  mygramdb::testing::ScopedDefaultLogger scope(std::make_shared<spdlog::logger>("recorder", sink));
  LogManager::Instance().SetFormat(LogFormat::JSON);
  auto line = StructuredLog().Event("built_as_json");
  StructuredLog::SetFormat(LogFormat::JSONL);
  line.Info();
  StructuredLog::SetFormat(LogFormat::JSON);

  ASSERT_EQ(sink->records.size(), 1U);
  EXPECT_EQ(json::parse(sink->records[0].line)["event"], "built_as_json");
}

// A line that is built as JSON and written as text, against the same line built as text.
enum class Kind { kEvent, kMessageSetter, kStringField, kMessageField, kIntField, kDoubleField, kBoolField };
enum class Position { kFirst, kMiddle, kLast };

constexpr const char* kNone = "";
constexpr const char* kPlain = "plain";
constexpr const char* kCommaQuote = R"(a","b)";
constexpr const char* kColonQuote = R"(a":"b)";
constexpr const char* kBraces = "{a}{},";
constexpr const char* kQuote = R"("a")";
constexpr const char* kBackslashQuote = R"(a\"b)";
constexpr const char* kTrailingBackslash = R"(C:\dir\)";
constexpr const char* kNewlineTab = "a\nb\tc";
constexpr const char* kControl = "a\x01\x1f\x7f\b\f\r";
constexpr const char* kEmoji = "\xF0\x9F\x98\x80";
constexpr const char* kLiteralUEscape = R"(\ud83d\ude00\u0041)";
constexpr const char* kKeyValueLookalike = R"("key":"value")";
constexpr const char* kEmpty = "";

struct TextRewriteCase {
  Kind kind;
  const char* content;
  Position position;
};

// Every pair of kind, content and position that a line can hold.
constexpr TextRewriteCase kTextRewriteCases[] = {
    {Kind::kEvent, kKeyValueLookalike, Position::kFirst},
    {Kind::kStringField, kControl, Position::kFirst},
    {Kind::kMessageSetter, kPlain, Position::kFirst},
    {Kind::kBoolField, kNone, Position::kLast},
    {Kind::kMessageSetter, kLiteralUEscape, Position::kLast},
    {Kind::kStringField, kTrailingBackslash, Position::kLast},
    {Kind::kIntField, kNone, Position::kFirst},
    {Kind::kIntField, kNone, Position::kMiddle},
    {Kind::kIntField, kNone, Position::kLast},
    {Kind::kMessageField, kNewlineTab, Position::kMiddle},
    {Kind::kStringField, kQuote, Position::kMiddle},
    {Kind::kEvent, kNewlineTab, Position::kFirst},
    {Kind::kMessageField, kEmpty, Position::kFirst},
    {Kind::kStringField, kEmpty, Position::kLast},
    {Kind::kBoolField, kNone, Position::kMiddle},
    {Kind::kDoubleField, kNone, Position::kMiddle},
    {Kind::kStringField, kLiteralUEscape, Position::kFirst},
    {Kind::kMessageField, kPlain, Position::kLast},
    {Kind::kMessageSetter, kCommaQuote, Position::kFirst},
    {Kind::kMessageField, kColonQuote, Position::kMiddle},
    {Kind::kDoubleField, kNone, Position::kLast},
    {Kind::kMessageField, kCommaQuote, Position::kLast},
    {Kind::kBoolField, kNone, Position::kFirst},
    {Kind::kStringField, kKeyValueLookalike, Position::kLast},
    {Kind::kMessageSetter, kQuote, Position::kFirst},
    {Kind::kStringField, kColonQuote, Position::kLast},
    {Kind::kMessageSetter, kBackslashQuote, Position::kFirst},
    {Kind::kStringField, kBackslashQuote, Position::kLast},
    {Kind::kDoubleField, kNone, Position::kFirst},
    {Kind::kEvent, kTrailingBackslash, Position::kFirst},
    {Kind::kEvent, kEmpty, Position::kFirst},
    {Kind::kMessageField, kBraces, Position::kLast},
    {Kind::kMessageSetter, kControl, Position::kLast},
    {Kind::kMessageSetter, kNewlineTab, Position::kLast},
    {Kind::kMessageField, kKeyValueLookalike, Position::kMiddle},
    {Kind::kStringField, kEmoji, Position::kLast},
    {Kind::kMessageField, kControl, Position::kMiddle},
    {Kind::kEvent, kEmoji, Position::kFirst},
    {Kind::kStringField, kCommaQuote, Position::kMiddle},
    {Kind::kMessageSetter, kKeyValueLookalike, Position::kLast},
    {Kind::kMessageSetter, kColonQuote, Position::kFirst},
    {Kind::kEvent, kPlain, Position::kFirst},
    {Kind::kMessageField, kBraces, Position::kFirst},
    {Kind::kMessageField, kQuote, Position::kLast},
    {Kind::kMessageField, kLiteralUEscape, Position::kMiddle},
    {Kind::kMessageSetter, kEmpty, Position::kFirst},
    {Kind::kStringField, kNewlineTab, Position::kLast},
    {Kind::kEvent, kQuote, Position::kFirst},
    {Kind::kStringField, kBraces, Position::kMiddle},
    {Kind::kStringField, kPlain, Position::kMiddle},
    {Kind::kMessageField, kBackslashQuote, Position::kMiddle},
    {Kind::kEvent, kControl, Position::kFirst},
    {Kind::kEvent, kBackslashQuote, Position::kFirst},
    {Kind::kMessageSetter, kBraces, Position::kFirst},
    {Kind::kMessageField, kTrailingBackslash, Position::kMiddle},
    {Kind::kMessageSetter, kTrailingBackslash, Position::kLast},
    {Kind::kMessageSetter, kEmoji, Position::kLast},
    {Kind::kMessageField, kEmoji, Position::kMiddle},
    {Kind::kStringField, kEmpty, Position::kMiddle},
    {Kind::kEvent, kLiteralUEscape, Position::kFirst},
    {Kind::kEvent, kColonQuote, Position::kFirst},
    {Kind::kEvent, kCommaQuote, Position::kFirst},
    {Kind::kEvent, kBraces, Position::kFirst},
};

StructuredLog BuildLine(const TextRewriteCase& param) {
  StructuredLog line;
  if (param.kind != Kind::kEvent && param.position != Position::kFirst) {
    line.Event("before");
    if (param.kind != Kind::kMessageSetter) {
      line.Field("before", "a b");
    }
  }
  switch (param.kind) {
    case Kind::kEvent:
      line.Event(param.content);
      break;
    case Kind::kMessageSetter:
      line.Message(param.content);
      break;
    case Kind::kStringField:
      line.Field("field", param.content);
      break;
    case Kind::kMessageField:
      line.Field("message", param.content);
      break;
    case Kind::kIntField:
      line.Field("field", -7);
      break;
    case Kind::kDoubleField:
      line.Field("field", -0.5);
      break;
    case Kind::kBoolField:
      line.Field("field", true);
      break;
  }
  if (param.position != Position::kLast) {
    line.Field("after", 1).Field("last", "a=b");
  }
  return line;
}

class TextRewriteTest : public ::testing::Test {
 protected:
  void SetUp() override { LogManager::Instance().SetFormat(LogFormat::JSON); }
  void TearDown() override { StructuredLog::SetFormat(LogFormat::JSON); }

  /// What follows the level when @p build runs under @p built_as and is written as text.
  template <typename Build>
  std::string WrittenAsText(LogFormat built_as, const Build& build) {
    StructuredLog::SetFormat(built_as);
    const StructuredLog line = build();
    StructuredLog::SetFormat(LogFormat::TEXT);
    sink_->records.clear();
    StructuredLog(line).Info();
    const std::string written = sink_->records.at(0).line;
    return written.substr(written.find("[info] ") + std::string("[info] ").size());
  }

  template <typename Build>
  void ExpectSameBytes(const Build& build) {
    const std::string expected = WrittenAsText(LogFormat::TEXT, build);
    EXPECT_EQ(WrittenAsText(LogFormat::JSON, build), expected);
    EXPECT_EQ(WrittenAsText(LogFormat::JSONL, build), expected);
  }

  std::shared_ptr<RecordingSink> sink_ = std::make_shared<RecordingSink>();
  mygramdb::testing::ScopedDefaultLogger scope_{std::make_shared<spdlog::logger>("recorder", sink_)};
};

TEST_F(TextRewriteTest, LineBuiltAsJsonHasTheBytesOfOneBuiltAsText) {
  for (const auto& param : kTextRewriteCases) {
    SCOPED_TRACE(::testing::Message() << "kind " << static_cast<int>(param.kind) << " position "
                                      << static_cast<int>(param.position) << " content " << param.content);
    ExpectSameBytes([&param] { return BuildLine(param); });
  }
}

TEST_F(TextRewriteTest, EmptyLineAndInvalidUtf8HaveTheSameBytes) {
  ExpectSameBytes([] { return StructuredLog(); });
  ExpectSameBytes(
      [] { return StructuredLog().Event("e\xFF").Message("m\xC3").Field("bare", "\xFF").Field("q", "\xE3 "); });
}

TEST_F(TextRewriteTest, NonFiniteNumberIsTheOneDifference) {
  for (const double value : {std::nan(""), HUGE_VAL, -HUGE_VAL}) {
    const auto build = [value] { return StructuredLog().Event("e").Field("ratio", value).Field("next", 1); };
    const std::string eol = spdlog::details::os::default_eol;
    EXPECT_EQ(WrittenAsText(LogFormat::JSON, build), "event=e ratio=null next=1" + eol);
    EXPECT_EQ(WrittenAsText(LogFormat::TEXT, build), "event=e ratio=" + std::to_string(value) + " next=1" + eol);
  }
}

TEST_F(TextRewriteTest, BodyThatDoesNotSplitIsWrittenUnchanged) {
  const auto build = [] { return StructuredLog().Event("e").Field("a\"b", 1); };
  EXPECT_EQ(WrittenAsText(LogFormat::JSON, build),
            std::string(R"({"event":"e","a"b":1})") + spdlog::details::os::default_eol);
}

TEST_F(TextRewriteTest, OnlyWhatTheBuilderWritesIsRewritten) {
  StructuredLog().Info();
  const spdlog::source_loc source = sink_->records.at(0).message.source;
  EXPECT_EQ(StructuredLog::TextFromJsonBody(source, R"({"a":"b","n":1})"), "a=b n=1");
  for (const char* body : {
           "",
           "text",
           "{",
           R"({"a)",
           R"({"a")",
           R"({"a":)",
           R"({"a":"b)",
           R"({"a":"b\)",
           R"({"a":"b\"})",
           R"({"a":"b")",
           R"({"a":"b",)",
           R"({"a":"b",})",
           R"({"a":"b"}})",
           R"({"a":"b"} )",
           R"({"a":"b" ,"c":1})",
           R"({"a": 1})",
           R"({"a":})",
           R"({"a":nan})",
           R"({"a":[1,2]})",
           R"({"a":{"b":1}})",
           R"({a:1})",
           R"({"a":"\/"})",
           R"({"a":"\q"})",
           R"({"a":"\u0041"})",
           R"({"a":"\u000a"})",
           R"({"a":"\u001F"})",
           R"({"a":"\u00"})",
           R"({"a":"\ud83d\ude00"})",
           "{\"a\":\"b\nc\"}",
           "{\"a\":\"\xFF\"}",
       }) {
    EXPECT_EQ(StructuredLog::TextFromJsonBody(source, body), std::nullopt) << body;
  }
}

TEST_F(TextRewriteTest, RealSourceLocationIsNeverTakenForAStructuredLine) {
  const std::string body = R"({"a":"b"})";
  StructuredLog().Message("m").Info();
  const spdlog::source_loc tag = sink_->records.at(0).message.source;
  const spdlog::source_loc tag_with_line{tag.filename, 42, tag.funcname};
  const spdlog::source_loc real{__FILE__, __LINE__, "message"};
  const spdlog::source_loc same_text{"json", 0, "message"};
  StructuredLog::SetFormat(LogFormat::TEXT);

  EXPECT_TRUE(StructuredLog::IsJsonObject(tag));
  for (const auto& source : {tag_with_line, real, same_text}) {
    EXPECT_FALSE(StructuredLog::IsJsonObject(source));
    EXPECT_EQ(StructuredLog::TextFromJsonBody(source, body), std::nullopt);
    sink_->records.clear();
    spdlog::log(source, spdlog::level::info, "{}", body);
    EXPECT_NE(sink_->records.at(0).line.find(body), std::string::npos) << sink_->records.at(0).line;
  }
}

TEST_F(TextRewriteTest, NoPatternPrintsTheTag) {
  StructuredLog().Event("e").Message("m").Info();
  const auto& message = sink_->records.at(0).message;
  // Every location flag of spdlog, and its default pattern.
  spdlog::pattern_formatter location("[%@%g%s%#%!]", spdlog::pattern_time_type::local, "");
  spdlog::memory_buf_t formatted;
  location.format(message, formatted);
  EXPECT_EQ(std::string(formatted.data(), formatted.size()), "[]");
  EXPECT_NE(sink_->records.at(0).line.find("] [info] {"), std::string::npos) << sink_->records.at(0).line;
}

TEST(LogLineFormatterTest, TimeIsTheMessageTimeWithItsUtcOffset) {
  auto sink = std::make_shared<RecordingSink>();
  mygramdb::testing::ScopedDefaultLogger scope(std::make_shared<spdlog::logger>("recorder", sink));
  const char* previous = std::getenv("TZ");
  const std::string saved = previous != nullptr ? previous : "";
  LogManager::Instance().SetFormat(LogFormat::JSONL);
  const spdlog::log_clock::time_point moment{std::chrono::milliseconds(1700000000042)};
  for (const char* zone : {"UTC0", "XST-05:30", "XST+03:30"}) {
    setenv("TZ", zone, 1);
    tzset();
    sink->log(spdlog::details::log_msg(moment, spdlog::source_loc{}, "", spdlog::level::info, "x"));
  }
  if (previous != nullptr) {
    setenv("TZ", saved.c_str(), 1);
  } else {
    unsetenv("TZ");
  }
  tzset();
  StructuredLog::SetFormat(LogFormat::JSON);

  ASSERT_EQ(sink->records.size(), 3U);
  EXPECT_EQ(json::parse(sink->records[0].line)["time"], "2023-11-14T22:13:20.042+00:00");
  EXPECT_EQ(json::parse(sink->records[1].line)["time"], "2023-11-15T03:43:20.042+05:30");
  EXPECT_EQ(json::parse(sink->records[2].line)["time"], "2023-11-14T18:43:20.042-03:30");
}

TEST_P(LogFormatTest, ReopenedLogKeepsTheFormat) {
  if (!ToFile()) {
    GTEST_SKIP() << "Only a file is reopened";
  }
  LogManager::Instance().SetFormat(LogFormat::JSONL);
  LogOneOfEach();
  Rotate();
  LogOneOfEach();

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 2U);
  for (const auto& line : lines) {
    EXPECT_TRUE(json::accept(line)) << line;
  }
}

class LogHoldTest : public ::testing::Test {
 protected:
  void TearDown() override { StructuredLog::SetFormat(LogFormat::JSON); }

  std::shared_ptr<RecordingSink> sink_ = std::make_shared<RecordingSink>();
  mygramdb::testing::ScopedDefaultLogger scope_{std::make_shared<spdlog::logger>("recorder", sink_)};
};

TEST_F(LogHoldTest, HeldLinesTakeTheConfiguredFormatInOrderWithTheirOwnTime) {
  const auto before = spdlog::log_clock::now();
  ScopedLogHold hold;
  LogOneOfEach();
  const auto after = spdlog::log_clock::now();
  EXPECT_TRUE(sink_->records.empty());
  std::this_thread::sleep_for(std::chrono::milliseconds(20));

  LogManager::Instance().SetFormat(LogFormat::JSONL);
  spdlog::info("later");

  ASSERT_EQ(sink_->records.size(), 3U);
  EXPECT_EQ(json::parse(sink_->records[0].line)["event"], "golden");
  EXPECT_EQ(json::parse(sink_->records[1].line)["message"], "plain 7");
  EXPECT_EQ(json::parse(sink_->records[2].line)["message"], "later");
  for (size_t index = 0; index < 2; ++index) {
    EXPECT_GE(sink_->records[index].message.time, before);
    EXPECT_LE(sink_->records[index].message.time, after);
  }
}

TEST_F(LogHoldTest, HeldStructuredLineIsWrittenAsText) {
  ScopedLogHold hold;
  StructuredLog().Event("held").Field("path", "/a b").Info();
  LogManager::Instance().SetFormat(LogFormat::TEXT);

  ASSERT_EQ(sink_->records.size(), 1U);
  EXPECT_NE(sink_->records[0].line.find("] event=held path=\"/a b\""), std::string::npos) << sink_->records[0].line;
}

TEST_F(LogHoldTest, HoldThatEndsWithoutAFormatWritesTheDefaultShape) {
  {
    ScopedLogHold hold;
    LogOneOfEach();
    EXPECT_TRUE(sink_->records.empty());
  }
  spdlog::info("after");

  ASSERT_EQ(sink_->records.size(), 3U);
  spdlog::pattern_formatter reference;
  for (const auto& record : sink_->records) {
    spdlog::memory_buf_t expected;
    reference.format(record.message, expected);
    EXPECT_EQ(record.line, std::string(expected.data(), expected.size()));
  }
}

TEST_F(LogHoldTest, MovedHoldWritesItsLinesOnceWhenTheNewOwnerEnds) {
  auto owner = std::make_unique<std::optional<ScopedLogHold>>();
  {
    ScopedLogHold hold;
    LogOneOfEach();
    owner->emplace(std::move(hold));
    const ScopedLogHold nested;
  }
  EXPECT_TRUE(sink_->records.empty());
  spdlog::info("still held");
  owner.reset();
  EXPECT_EQ(sink_->records.size(), 3U);

  spdlog::info("direct");
  EXPECT_EQ(sink_->records.size(), 4U);
}

TEST_F(LogHoldTest, HoldThatEndsAfterTheFormatIsSetWritesNothingMore) {
  {
    ScopedLogHold hold;
    LogOneOfEach();
    LogManager::Instance().SetFormat(LogFormat::JSONL);
    spdlog::info("direct");
  }
  EXPECT_EQ(sink_->records.size(), 3U);
}

TEST_F(LogHoldTest, HeldLinesAreFilteredByTheLevelInForceWhenLogged) {
  ScopedLogHold hold;
  spdlog::debug("below the level then");
  spdlog::info("above the level then");
  LogManager::Instance().SetLevel(spdlog::level::err);
  LogManager::Instance().SetFormat(LogFormat::JSONL);

  ASSERT_EQ(sink_->records.size(), 1U);
  EXPECT_EQ(json::parse(sink_->records[0].line)["message"], "above the level then");
}

TEST_F(LogHoldTest, FullHoldWritesItsLinesAndLetsLaterOnesThrough) {
  ScopedLogHold hold;
  for (size_t index = 0; index + 1 < ScopedLogHold::kMaxLines; ++index) {
    spdlog::info("{}", index);
  }
  EXPECT_TRUE(sink_->records.empty());
  spdlog::info("last held");
  EXPECT_EQ(sink_->records.size(), ScopedLogHold::kMaxLines);
  spdlog::info("passed through");
  ASSERT_EQ(sink_->records.size(), ScopedLogHold::kMaxLines + 1);
  EXPECT_FALSE(json::accept(sink_->records.back().line));

  LogManager::Instance().SetFormat(LogFormat::JSONL);
  spdlog::info("formatted");
  ASSERT_EQ(sink_->records.size(), ScopedLogHold::kMaxLines + 2);
  EXPECT_EQ(json::parse(sink_->records.back().line)["message"], "formatted");
}

/// Fails like a file on a full disk or a formatter without memory.
class FailingSink : public spdlog::sinks::base_sink<std::mutex> {
 public:
  explicit FailingSink(bool out_of_memory) : out_of_memory_(out_of_memory) {}
  size_t attempts = 0;

 protected:
  void sink_it_(const spdlog::details::log_msg& /*msg*/) override {
    ++attempts;
    if (out_of_memory_) {
      throw std::bad_alloc();
    }
    throw spdlog::spdlog_ex("no space left");
  }
  void flush_() override { throw spdlog::spdlog_ex("no space left"); }

 private:
  bool out_of_memory_;
};

TEST(LogHoldFailureTest, SinkThatCannotWriteLosesItsLinesOnly) {
  for (const bool out_of_memory : {false, true}) {
    for (const bool set_format : {false, true}) {
      SCOPED_TRACE(testing::Message() << "out_of_memory=" << out_of_memory << " set_format=" << set_format);
      const auto failing = std::make_shared<FailingSink>(out_of_memory);
      const auto working = std::make_shared<RecordingSink>();
      const mygramdb::testing::ScopedDefaultLogger scope(
          std::make_shared<spdlog::logger>("failing", spdlog::sinks_init_list{failing, working}));
      testing::internal::CaptureStderr();
      {
        ScopedLogHold hold;
        LogOneOfEach();
        if (set_format) {
          EXPECT_NO_THROW(LogManager::Instance().SetFormat(LogFormat::JSON));
        }
      }
      const auto reported = SplitLines(testing::internal::GetCapturedStderr());
      ASSERT_EQ(reported.size(), 1U);
      EXPECT_EQ(reported[0].rfind("[*** LOG ERROR ***] [", 0), 0U) << reported[0];
      const std::string reason = out_of_memory ? std::bad_alloc().what() : "no space left";
      EXPECT_NE(reported[0].find("] [failing] " + reason), std::string::npos) << reported[0];
      EXPECT_EQ(failing->attempts, 2U);
      EXPECT_EQ(working->records.size(), 2U);
      EXPECT_EQ(spdlog::default_logger()->sinks().size(), 2U);
    }
  }
}

TEST(LogHoldFailureTest, FullHoldReportsASinkThatCannotWriteOnce) {
  const auto failing = std::make_shared<FailingSink>(false);
  const mygramdb::testing::ScopedDefaultLogger scope(std::make_shared<spdlog::logger>("failing", failing));
  testing::internal::CaptureStderr();
  {
    ScopedLogHold hold;
    for (size_t index = 0; index < ScopedLogHold::kMaxLines + 2; ++index) {
      spdlog::info("{}", index);
    }
  }
  const auto reported = SplitLines(testing::internal::GetCapturedStderr());
  EXPECT_EQ(reported.size(), 1U);
  EXPECT_EQ(failing->attempts, ScopedLogHold::kMaxLines + 2);
}

TEST_P(LogFormatTest, HeldLinesReachTheSinkInstalledByStartup) {
  const auto file_logger = spdlog::default_logger();
  spdlog::set_default_logger(Previous());
  {
    ScopedLogHold hold;
    LogOneOfEach();
    spdlog::set_default_logger(ToFile() ? file_logger : Previous());
    LogManager::Instance().SetFormat(LogFormat::JSONL);
  }

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 2U);
  EXPECT_EQ(json::parse(lines[0])["event"], "golden");
  EXPECT_EQ(json::parse(lines[1])["message"], "plain 7");
}

TEST_P(LogFormatTest, HeldLinesHaveThePrefixOfTheLaterOnes) {
  const auto file_logger = spdlog::default_logger();
  const std::regex prefix(kPrefix + (ToFile() ? R"(\[mygramdb\] )" : "") + R"(\[(info|warning)\] [^\[].*)");
  for (const LogFormat format : {LogFormat::JSON, LogFormat::TEXT}) {
    StructuredLog::SetFormat(LogFormat::JSON);
    spdlog::set_default_logger(Previous());
    ScopedLogHold hold;
    LogOneOfEach();
    spdlog::set_default_logger(ToFile() ? file_logger : Previous());
    LogManager::Instance().SetFormat(format);
    LogOneOfEach();
  }

  const auto lines = SplitLines(Output());
  ASSERT_EQ(lines.size(), 8U);
  for (const auto& line : lines) {
    EXPECT_TRUE(std::regex_match(line, prefix)) << line;
  }
}

TEST(LogFieldNamesTest, RepeatedKeyAssertsAndNeverReachesTheLine) {
  mygramdb::testing::LogCapture capture;
  // The first value stays; a debug build stops at the second one.
  EXPECT_DEBUG_DEATH(StructuredLog().Event("first").Field("event", "second").Info(), "repeats a key");
  EXPECT_DEBUG_DEATH(StructuredLog().Field("time", 1).Field("level", 2).Info(), "repeats a key");
  EXPECT_DEBUG_DEATH(StructuredLog().Message("first").Field("message", "second").Info(), "repeats a key");
  EXPECT_DEBUG_DEATH(StructuredLog().Field("message", "first").Message("second").Info(), "repeats a key");
  EXPECT_DEBUG_DEATH(StructuredLog().Field("message", "first").Field("message", "second").Info(), "repeats a key");
#ifdef NDEBUG
  EXPECT_EQ(SplitLines(capture.Text()),
            (std::vector<std::string>{R"({"event":"first"})", "{}", R"({"message":"first"})", R"({"message":"first"})",
                                      R"({"message":"first"})"}));
#endif
}

/// The statement starting at @p begin, up to the semicolon outside string literals.
std::string StatementAt(const std::string& source, size_t begin) {
  bool in_string = false;
  size_t end = begin;
  for (; end < source.size(); ++end) {
    if (in_string && source[end] == '\\') {
      ++end;
    } else if (source[end] == '"') {
      in_string = !in_string;
    } else if (source[end] == ';' && !in_string) {
      break;
    }
  }
  return source.substr(begin, end - begin);
}

/// One object must not name a key twice: parsers disagree on which value wins.
TEST(LogFieldNamesTest, NoFieldRepeatsAKeyOfTheLine) {
  const std::regex reserved(R"re(\bField\(\s*"(time|level|event)")re");
  const std::regex message_field(R"re(\bField\(\s*"message")re");
  size_t statements = 0;
  for (const auto& entry : std::filesystem::recursive_directory_iterator(MYGRAM_SOURCE_DIR "/src")) {
    const auto extension = entry.path().extension();
    if (entry.path().filename() == "structured_log.h" || (extension != ".cpp" && extension != ".h")) {
      continue;
    }
    const std::string source = ReadFile(entry.path());
    EXPECT_FALSE(std::regex_search(source, reserved)) << entry.path();
    for (size_t at = source.find("StructuredLog()"); at != std::string::npos;
         at = source.find("StructuredLog()", at + 1)) {
      ++statements;
      const std::string statement = StatementAt(source, at);
      EXPECT_FALSE(statement.find(".Message(") != std::string::npos && std::regex_search(statement, message_field))
          << entry.path() << ": " << statement;
    }
  }
  EXPECT_GT(statements, 100U);
}

}  // namespace
