/**
 * @file startup_catchup_test.cpp
 * @brief Shutdown during the post-start replication catch-up ends startup
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "app/application.h"
#include "app/server_orchestrator.h"
#include "mysql/binlog_reader_interface.h"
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

TEST(StartupCatchupTest, ShutdownEndsStartupWhetherOrNotADumpWasRestored) {
  const Expected<void, Error> cancelled =
      mygram::utils::MakeUnexpected(mygram::utils::MakeError(ErrorCode::kCancelled, "shutdown requested"));
  for (const bool restored_from_dump : {false, true}) {
    SCOPED_TRACE(restored_from_dump);
    RunningReader reader;
    ASSERT_TRUE(reader.Start());

    auto result = FinishStartupCatchup(reader, restored_from_dump, "uuid:1-10", cancelled);

    ASSERT_FALSE(result.has_value());
    EXPECT_TRUE(IsGracefulStartupCancellation(result.error(), /*shutdown_requested=*/true));
    EXPECT_FALSE(reader.IsRunning());
  }
}

}  // namespace mygramdb::app
