/**
 * @file startup_dump_test.cpp
 * @brief The startup restore opens the dump DUMP SAVE and DUMP LOAD would open
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "app/server_orchestrator.h"
#include "config/config.h"
#include "index/index.h"
#include "server/server_types.h"
#include "server/statistics_service.h"
#include "storage/document_store.h"
#include "storage/dump_format_v2.h"
#include "support/deterministic_gate.h"

namespace mygramdb::app {
namespace {

namespace fs = std::filesystem;

constexpr const char* kSourceUuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
constexpr const char* kGtid = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5";

struct Tables {
  index::Index index;
  storage::DocumentStore documents;
  std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> contexts;

  Tables() : contexts{{"app.posts", {&index, &documents}}} {}
};

class StartupDumpTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
    root_ =
        fs::temp_directory_path() / (std::string("mygramdb_startup_dump_") + info->name() + std::to_string(getpid()));
    fs::remove_all(root_);
    fs::create_directories(root_ / "dumps");
    root_ = fs::canonical(root_);
    original_directory_ = fs::current_path();

    config_.mysql.database = "app";
    config_.dump.default_filename = "default.dmp";
    config::TableConfig table;
    table.database = "app";
    table.name = "posts";
    table.text_source.column = "body";
    config_.tables.push_back(table);
  }

  void TearDown() override {
    fs::current_path(original_directory_);
    fs::remove_all(root_);
  }

  void WriteDumpTo(const fs::path& path) {
    Tables saved;
    const auto id = saved.documents.AddDocument("1", {}, "hello");
    ASSERT_TRUE(id);
    saved.index.AddDocument(*id, "hello");
    auto written = storage::dump_v2::WriteDump(path.string(), kGtid, config_, saved.contexts, nullptr, nullptr, {}, {},
                                               kSourceUuid);
    ASSERT_TRUE(written) << written.error().to_string();
  }

  fs::path root_;
  fs::path original_directory_;
  config::Config config_;
};

TEST_F(StartupDumpTest, RelativeDumpDirectoryRestoresAndReportsTheResolvedPath) {
  WriteDumpTo(root_ / "dumps" / "default.dmp");
  fs::current_path(root_);
  Tables live;

  auto restored = ReadStartupDump(config_, "dumps", kSourceUuid, live.contexts);

  ASSERT_TRUE(restored) << restored.error().to_string();
  EXPECT_EQ(restored->gtid, kGtid);
  EXPECT_EQ(restored->filepath, (root_ / "dumps" / "default.dmp").string());
  EXPECT_EQ(live.documents.Size(), 1U);
}

TEST_F(StartupDumpTest, SymlinkLeavingTheDumpDirectoryIsRefused) {
  WriteDumpTo(root_ / "outside.dmp");
  fs::create_symlink(root_ / "outside.dmp", root_ / "dumps" / "default.dmp");
  Tables live;

  auto restored = ReadStartupDump(config_, (root_ / "dumps").string(), kSourceUuid, live.contexts);

  ASSERT_FALSE(restored);
  EXPECT_EQ(restored.error().code(), mygram::utils::ErrorCode::kInvalidArgument) << restored.error().to_string();
  EXPECT_EQ(live.documents.Size(), 0U);
}

TEST_F(StartupDumpTest, DumpOfAnotherSourceLeavesTheTablesEmpty) {
  WriteDumpTo(root_ / "dumps" / "default.dmp");
  Tables live;

  auto restored =
      ReadStartupDump(config_, (root_ / "dumps").string(), "00000000-0000-0000-0000-000000000001", live.contexts);

  ASSERT_FALSE(restored);
  EXPECT_EQ(restored.error().code(), mygram::utils::ErrorCode::kStorageVersionMismatch);
  EXPECT_EQ(live.documents.Size(), 0U);
}

TEST_F(StartupDumpTest, ReplacementIsAnnouncedOnceWhileTheTablesAreStillUnchanged) {
  WriteDumpTo(root_ / "dumps" / "default.dmp");
  Tables live;
  std::vector<size_t> sizes_at_replacement;

  auto restored = ReadStartupDump(config_, (root_ / "dumps").string(), kSourceUuid, live.contexts,
                                  [&]() { sizes_at_replacement.push_back(live.documents.Size()); });

  ASSERT_TRUE(restored) << restored.error().to_string();
  EXPECT_EQ(sizes_at_replacement, std::vector<size_t>{0U});
  EXPECT_EQ(live.documents.Size(), 1U);
}

TEST_F(StartupDumpTest, RefusedDumpAnnouncesNoReplacement) {
  WriteDumpTo(root_ / "dumps" / "default.dmp");
  Tables live;
  bool announced = false;

  auto restored = ReadStartupDump(config_, (root_ / "dumps").string(), "00000000-0000-0000-0000-000000000001",
                                  live.contexts, [&]() { announced = true; });

  ASSERT_FALSE(restored);
  EXPECT_FALSE(announced);
}

TEST_F(StartupDumpTest, CancelledRestoreLeavesTheTablesUnchangedAndIsNotAReadFailure) {
  WriteDumpTo(root_ / "dumps" / "default.dmp");
  Tables live;
  bool announced = false;

  auto restored = ReadStartupDump(
      config_, (root_ / "dumps").string(), kSourceUuid, live.contexts, [&]() { announced = true; },
      []() { return true; });

  ASSERT_FALSE(restored);
  EXPECT_EQ(restored.error().code(), mygram::utils::ErrorCode::kCancelled) << restored.error().to_string();
  EXPECT_FALSE(announced);
  EXPECT_EQ(live.documents.Size(), 0U);
}

/// A restore stopped at its last cancellation check, which nothing but the install follows.
class StartupDumpStoppedBeforeInstallTest : public StartupDumpTest {
 protected:
  void SetUp() override {
    StartupDumpTest::SetUp();
    WriteDumpTo(root_ / "dumps" / "default.dmp");
    int checks = 0;
    Tables counted;
    ASSERT_TRUE(ReadStartupDump(config_, (root_ / "dumps").string(), kSourceUuid, counted.contexts, {}, [&checks]() {
      ++checks;
      return false;
    }));
    ASSERT_GT(checks, 0);

    live_.name = "app.posts";
    live_.index = std::make_unique<index::Index>();
    live_.doc_store = std::make_unique<storage::DocumentStore>();
    restore_ = std::async(std::launch::async, [this, checks]() {
      std::vector<std::unique_lock<std::shared_mutex>> locks;
      std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> contexts{
          {live_.name, {live_.index.get(), live_.doc_store.get()}}};
      int remaining = checks;
      return ReadStartupDump(
          config_, (root_ / "dumps").string(), kSourceUuid, contexts,
          [&]() { locks.emplace_back(*live_.generation_mutex); },
          [&]() {
            if (--remaining == 0) {
              last_check_.ArriveAndWait();
              return cancel_;
            }
            return false;
          });
    });
    ASSERT_TRUE(last_check_.WaitUntilArrived(std::chrono::seconds(10)));
  }

  void TearDown() override {
    last_check_.Release();
    if (restore_.valid()) {
      restore_.wait();
    }
    StartupDumpTest::TearDown();
  }

  server::TableContext live_;
  mygramdb::testing::DeterministicGate last_check_;
  bool cancel_ = false;  // Written before the gate opens, read after it.
  std::future<mygram::utils::Expected<StartupDump, mygram::utils::Error>> restore_;
};

TEST_F(StartupDumpStoppedBeforeInstallTest, StatisticsAnswer) {
  const std::unordered_map<std::string, server::TableContext*> tables{{live_.name, &live_}};
  auto metrics =
      std::async(std::launch::async, [&tables]() { return server::StatisticsService::AggregateMetrics(tables); });
  EXPECT_EQ(metrics.wait_for(std::chrono::seconds(5)), std::future_status::ready)
      << "statistics waited for the dump to be read";

  last_check_.Release();
  const auto restored = restore_.get();
  ASSERT_TRUE(restored) << restored.error().to_string();
  metrics.wait();
  EXPECT_EQ(live_.doc_store->Size(), 1U);
}

TEST_F(StartupDumpStoppedBeforeInstallTest, CancellingThereLeavesTheLocksFree) {
  cancel_ = true;
  last_check_.Release();
  const auto restored = restore_.get();
  ASSERT_FALSE(restored);
  EXPECT_EQ(restored.error().code(), mygram::utils::ErrorCode::kCancelled);
  EXPECT_EQ(live_.doc_store->Size(), 0U);
  std::unique_lock<std::shared_mutex> free(*live_.generation_mutex, std::try_to_lock);
  EXPECT_TRUE(free.owns_lock());
}

}  // namespace
}  // namespace mygramdb::app
