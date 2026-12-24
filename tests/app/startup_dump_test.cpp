/**
 * @file startup_dump_test.cpp
 * @brief The startup restore opens the dump DUMP SAVE would write, converts it, and stops for a shutdown
 */

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "app/server_orchestrator.h"
#include "app/signal_manager.h"
#include "app/startup_loader.h"
#include "app/startup_restore.h"
#include "config/config.h"
#include "index/index.h"
#include "server/server_types.h"
#include "server/statistics_service.h"
#include "storage/document_store.h"
#include "storage/dump_format_v2.h"
#include "support/deterministic_gate.h"
#include "support/dump_text_form.h"

namespace mygramdb::app {
namespace {

namespace fs = std::filesystem;

constexpr const char* kSourceUuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
constexpr const char* kGtid = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5";

struct Tables {
  index::Index index;
  storage::DocumentStore documents;
  std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> contexts;

  Tables()
      : index(2, 1, index::kDefaultRoaringThreshold, true, true, "narrow", false),
        contexts{{"app.posts", {&index, &documents}}} {}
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

/// How the text of the default dump was normalized.
enum class DumpText {
  kCurrentForm,
  kOlderForm,      ///< Converted between validation and install.
  kUnconvertible,  ///< Of the older form, without the text to convert it.
};

/// A restore run by a StartupLoader, as at startup, with a chosen cancellation check to stop at.
class StartupDumpLoaderTest : public StartupDumpTest {
 protected:
  void SetUp() override {
    StartupDumpTest::SetUp();
    live_.name = "app.posts";
    live_.index = std::make_unique<index::Index>(2, 1, index::kDefaultRoaringThreshold, true, true, "narrow", false);
    live_.doc_store = std::make_unique<storage::DocumentStore>();
  }

  void TearDown() override {
    stopped_.Release();
    if (loader_ != nullptr) {
      loader_->RequestStop();
      loader_->Join();
    }
    StartupDumpTest::TearDown();
  }

  void WriteDefaultDump(DumpText text) {
    const std::string path = (root_ / "dumps" / "default.dmp").string();
    // The older form split a voiced kana in two halfwidth characters.
    const std::string stored = text == DumpText::kCurrentForm ? "カラス" : "ｶﾞﾗｽ";
    Tables saved;
    for (int row = 0; row < kRows; ++row) {
      const bool keep_text = text != DumpText::kUnconvertible;
      const auto id = saved.documents.AddDocument(std::to_string(row), {}, keep_text ? stored : "", "");
      ASSERT_TRUE(id);
      saved.index.AddDocument(*id, stored);
    }
    ASSERT_TRUE(
        storage::dump_v2::WriteDump(path, kGtid, config_, saved.contexts, nullptr, nullptr, {}, {}, kSourceUuid));
    if (text != DumpText::kCurrentForm) {
      ASSERT_NO_FATAL_FAILURE(mygramdb::testing::RecordTextForm(path, config_, kSourceUuid, 1));
    }
  }

  /// How often a whole restore of the default dump asks whether it is cancelled.
  int CountChecks() {
    int checks = 0;
    Tables counted;
    EXPECT_TRUE(ReadStartupDump(config_, (root_ / "dumps").string(), kSourceUuid, counted.contexts, {}, [&checks]() {
      ++checks;
      return false;
    }));
    return checks;
  }

  /// Start the loader; the restore stops at its @p stop_at th check until stopped_ is released.
  void StartLoader(int stop_at) {
    StartupLoaderDeps deps;
    deps.start_sync = [this](const std::string& table) -> mygram::utils::Expected<void, mygram::utils::Error> {
      loads_started_.push_back(table);
      return mygram::utils::MakeUnexpected(
          mygram::utils::MakeError(mygram::utils::ErrorCode::kServerShuttingDown, "ends the loader"));
    };
    deps.is_table_initialized = [this](const std::string&) { return initialized_.load(); };
    deps.restore_dump = [this, stop_at](const std::function<bool()>& loader_stopped) {
      StartupRestoreSteps steps;
      steps.read_dump = [&]() { return Restore(stop_at, loader_stopped); };
      steps.mark_initialized = [this]() { initialized_ = true; };
      return RunStartupRestore(steps);
    };
    loader_ = std::make_unique<StartupLoader>(std::vector<std::string>{live_.name}, std::move(deps));
    loader_->Start();
  }

  mygram::utils::Expected<std::string, mygram::utils::Error> Restore(int stop_at,
                                                                     const std::function<bool()>& loader_stopped) {
    std::vector<std::unique_lock<mygram::utils::WriterTurnMutex>> locks;
    std::unordered_map<std::string, std::pair<index::Index*, storage::DocumentStore*>> contexts{
        {live_.name, {live_.index.get(), live_.doc_store.get()}}};
    int seen = 0;
    auto dump = ReadStartupDump(
        config_, (root_ / "dumps").string(), kSourceUuid, contexts,
        [&]() { locks.emplace_back(*live_.generation_mutex); },
        [&]() {
          if (++seen == stop_at) {
            stopped_.ArriveAndWait();
          }
          return loader_stopped() || SignalManager::IsShutdownRequested();
        });
    if (!dump) {
      restore_error_ = dump.error().code();
      return mygram::utils::MakeUnexpected(dump.error());
    }
    return dump->gtid;
  }

  bool GenerationLockIsFree() const {
    std::unique_lock<mygram::utils::WriterTurnMutex> lock(*live_.generation_mutex, std::try_to_lock);
    return lock.owns_lock();
  }

  static constexpr int kRows = 3000;

  server::TableContext live_;
  mygramdb::testing::DeterministicGate stopped_;
  std::atomic<bool> initialized_{false};
  // Written by the loader thread; read after Join().
  std::vector<std::string> loads_started_;
  mygram::utils::ErrorCode restore_error_ = mygram::utils::ErrorCode::kSuccess;
  std::unique_ptr<StartupLoader> loader_;
};

/// Parameter: the text form, which decides whether the last check before the install lies in a conversion.
class StartupDumpLastCheckTest : public StartupDumpLoaderTest, public ::testing::WithParamInterface<DumpText> {};

TEST_P(StartupDumpLastCheckTest, StatisticsAnswer) {
  WriteDefaultDump(GetParam());
  StartLoader(CountChecks());
  ASSERT_TRUE(stopped_.WaitUntilArrived(std::chrono::seconds(30)));

  const std::unordered_map<std::string, server::TableContext*> tables{{live_.name, &live_}};
  auto metrics =
      std::async(std::launch::async, [&tables]() { return server::StatisticsService::AggregateMetrics(tables); });
  EXPECT_EQ(metrics.wait_for(std::chrono::seconds(5)), std::future_status::ready)
      << "statistics waited for the restore";

  stopped_.Release();
  loader_->Join();
  metrics.wait();
  EXPECT_TRUE(initialized_);
  EXPECT_EQ(live_.doc_store->Size(), static_cast<size_t>(kRows));
  EXPECT_EQ(loads_started_, std::vector<std::string>{});
  EXPECT_TRUE(GenerationLockIsFree());
}

INSTANTIATE_TEST_SUITE_P(Texts, StartupDumpLastCheckTest,
                         ::testing::Values(DumpText::kCurrentForm, DumpText::kOlderForm), [](const auto& info) {
                           return info.param == DumpText::kCurrentForm ? "BeforeValidation" : "DuringConversion";
                         });

/// Parameter: whether SIGTERM arrives during the conversion rather than while the dump is read.
class StartupDumpSigtermTest : public StartupDumpLoaderTest, public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    StartupDumpLoaderTest::SetUp();
    SignalManager::signal_flags_.shutdown_requested.store(0);
    auto signals = SignalManager::Create();
    ASSERT_TRUE(signals);
    signals_ = std::move(*signals);
  }

  void TearDown() override {
    StartupDumpLoaderTest::TearDown();
    signals_.reset();
    SignalManager::signal_flags_.shutdown_requested.store(0);
  }

  std::unique_ptr<SignalManager> signals_;
};

TEST_P(StartupDumpSigtermTest, EndsTheLoaderWithNothingInstalledOrLoaded) {
  const bool during_conversion = GetParam();
  WriteDefaultDump(during_conversion ? DumpText::kOlderForm : DumpText::kCurrentForm);
  const int checks = CountChecks();
  ASSERT_GT(checks, 2);
  StartLoader(during_conversion ? checks : 2);
  ASSERT_TRUE(stopped_.WaitUntilArrived(std::chrono::seconds(30)));

  ASSERT_EQ(::kill(::getpid(), SIGTERM), 0);
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!SignalManager::IsShutdownRequested() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_TRUE(SignalManager::IsShutdownRequested());

  // The signal alone has to end the loader: Join() asks it for nothing.
  stopped_.Release();
  loader_->Join();
  EXPECT_EQ(restore_error_, mygram::utils::ErrorCode::kCancelled);
  EXPECT_FALSE(initialized_);
  EXPECT_EQ(live_.doc_store->Size(), 0U);
  EXPECT_EQ(loads_started_, std::vector<std::string>{});
  EXPECT_TRUE(GenerationLockIsFree());
}

INSTANTIATE_TEST_SUITE_P(Moments, StartupDumpSigtermTest, ::testing::Bool(),
                         [](const auto& info) { return info.param ? "DuringConversion" : "WhileReading"; });

TEST_F(StartupDumpLoaderTest, DumpThatCannotBeConvertedIsFollowedByTheLoadFromTheSource) {
  WriteDefaultDump(DumpText::kUnconvertible);
  StartLoader(/*stop_at=*/0);
  loader_->Join();

  EXPECT_EQ(restore_error_, mygram::utils::ErrorCode::kStorageVersionMismatch);
  EXPECT_EQ(loads_started_, std::vector<std::string>{live_.name});
  EXPECT_FALSE(initialized_);
  EXPECT_EQ(live_.doc_store->Size(), 0U);
  EXPECT_TRUE(GenerationLockIsFree());
}

}  // namespace
}  // namespace mygramdb::app
