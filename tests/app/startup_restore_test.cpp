/**
 * @file startup_restore_test.cpp
 * @brief Order of the startup restore: tables, reader position, reader start, catch-up, then queries
 */

#include "app/startup_restore.h"

#include <gtest/gtest.h>

#include <string>
#include <vector>

namespace mygramdb::app {
namespace {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;
using Calls = std::vector<std::string>;

struct Script {
  ErrorCode read = ErrorCode::kSuccess;
  bool reader_starts = true;
  ErrorCode catch_up = ErrorCode::kSuccess;
};

/// Steps that record their order and answer as @p script says.
StartupRestoreSteps Recording(Calls& calls, const Script& script) {
  StartupRestoreSteps steps;
  steps.read_dump = [&calls, script]() -> mygram::utils::Expected<std::string, mygram::utils::Error> {
    calls.emplace_back("read");
    if (script.read != ErrorCode::kSuccess) {
      return MakeUnexpected(MakeError(script.read, "scripted"));
    }
    return std::string("dump-gtid");
  };
  steps.set_position = [&calls](const std::string& gtid) { calls.push_back("position " + gtid); };
  steps.start_reader = [&calls, script]() {
    calls.emplace_back("start");
    return script.reader_starts;
  };
  steps.catch_up = [&calls, script]() -> mygram::utils::Expected<void, mygram::utils::Error> {
    calls.emplace_back("catch up");
    if (script.catch_up != ErrorCode::kSuccess) {
      return MakeUnexpected(MakeError(script.catch_up, "scripted"));
    }
    return {};
  };
  steps.mark_initialized = [&calls]() { calls.emplace_back("mark"); };
  return steps;
}

TEST(StartupRestoreTest, TablesAnswerOnlyAfterTheReaderCaughtUpFromTheDumpPosition) {
  Calls calls;
  EXPECT_TRUE(RunStartupRestore(Recording(calls, {})));
  EXPECT_EQ(calls, (Calls{"read", "position dump-gtid", "start", "catch up", "mark"}));
}

TEST(StartupRestoreTest, FailedReadStartsTheReaderWhereItStandsAndMarksNothing) {
  Calls calls;
  EXPECT_TRUE(RunStartupRestore(Recording(calls, {ErrorCode::kStorageDumpReadError, true, ErrorCode::kSuccess})))
      << "the load from the source follows";
  EXPECT_EQ(calls, (Calls{"read", "start"}));
}

TEST(StartupRestoreTest, CancelledReadStartsNothingAndEndsTheLoader) {
  Calls calls;
  EXPECT_FALSE(RunStartupRestore(Recording(calls, {ErrorCode::kCancelled, true, ErrorCode::kSuccess})));
  EXPECT_EQ(calls, (Calls{"read"}));
}

TEST(StartupRestoreTest, ReaderThatDoesNotStartStillServesTheRestoredTables) {
  Calls calls;
  EXPECT_TRUE(RunStartupRestore(Recording(calls, {ErrorCode::kSuccess, false, ErrorCode::kSuccess})));
  EXPECT_EQ(calls, (Calls{"read", "position dump-gtid", "start", "mark"}));
}

TEST(StartupRestoreTest, FailedCatchUpStillServesTheRestoredTables) {
  Calls calls;
  EXPECT_TRUE(RunStartupRestore(Recording(calls, {ErrorCode::kSuccess, true, ErrorCode::kMySQLBinlogError})));
  EXPECT_EQ(calls.back(), "mark");
}

TEST(StartupRestoreTest, CancelledCatchUpMarksNothingAndEndsTheLoader) {
  Calls calls;
  EXPECT_FALSE(RunStartupRestore(Recording(calls, {ErrorCode::kSuccess, true, ErrorCode::kCancelled})));
  EXPECT_EQ(calls.back(), "catch up");
}

TEST(StartupRestoreTest, WithoutReplicationTheTablesAnswerOnceRead) {
  Calls calls;
  auto steps = Recording(calls, {});
  steps.set_position = {};
  steps.start_reader = {};
  steps.catch_up = {};
  EXPECT_TRUE(RunStartupRestore(steps));
  EXPECT_EQ(calls, (Calls{"read", "mark"}));
}

}  // namespace
}  // namespace mygramdb::app
