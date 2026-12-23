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
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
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
