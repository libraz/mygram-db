/**
 * @file dump_allocation_failure_test.cpp
 * @brief Running out of memory fails a dump, not the server
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <gtest/gtest.h>
#include <spdlog/sinks/null_sink.h>
#include <spdlog/spdlog.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <utility>

#include "dump_handler_test_fixture.h"
#include "server/operation_coordinator.h"
#include "server/server_types.h"
#include "server/snapshot_scheduler.h"

namespace {

constexpr int64_t kEveryAllocation = std::numeric_limits<int64_t>::max();

thread_local int64_t t_skip = 0;
thread_local int64_t t_refusals = 0;
thread_local int64_t t_refused = 0;

/// The calling thread is refused @p count allocations, after @p skip more of them.
void RefuseAllocations(int64_t skip, int64_t count) {
  t_skip = skip;
  t_refused = 0;
  t_refusals = count;
}

/// @return How many allocations the calling thread was refused
int64_t AllowAllocations() {
  t_refusals = 0;
  return t_refused;
}

bool RefuseAllocation() {
  if (t_refusals == 0) {
    return false;
  }
  if (t_skip > 0) {
    --t_skip;
    return false;
  }
  --t_refusals;
  ++t_refused;
  return true;
}

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
void* operator new(std::size_t size) {
  void* memory = RefuseAllocation() ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (memory == nullptr) {
    throw std::bad_alloc();
  }
  return memory;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
void* operator new(std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
  try {
    return ::operator new(size);
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* memory) noexcept {
  std::free(memory);
}

[[gnu::noinline]] void operator delete(void* memory, std::size_t /*size*/) noexcept {
  std::free(memory);
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)

namespace mygramdb::server {

class SnapshotSchedulerTestAccess {
 public:
  static void TakeSnapshot(SnapshotScheduler& scheduler) { scheduler.TakeSnapshot(); }
  static void CleanUp(SnapshotScheduler& scheduler) { scheduler.CleanupOldSnapshots(); }
  static void RunLoop(SnapshotScheduler& scheduler) { scheduler.SchedulerLoop(); }
};

namespace {

/// Refuses one allocation, then every one from there on, at each position until @p run needs no more.
/// @param run Takes the position and the number of refusals; returns how many allocations were refused
void AtEveryAllocation(const std::function<int64_t(int64_t, int64_t)>& run) {
  for (const int64_t count : {int64_t{1}, kEveryAllocation}) {
    SCOPED_TRACE(count == 1 ? "one allocation refused" : "all further allocations refused");
    for (int64_t position = 0;; ++position) {
      SCOPED_TRACE("allocation " + std::to_string(position));
      const int64_t refused = run(position, count);
      if (::testing::Test::HasFailure()) {
        return;
      }
      if (refused == 0) {
        EXPECT_GT(position, 0) << "nothing was refused";
        break;
      }
    }
  }
}

class DumpAllocationFailureTest : public DumpHandlerTest {
 protected:
  void SetUp() override {
    DumpHandlerTest::SetUp();
    previous_logger_ = spdlog::default_logger();
    spdlog::set_default_logger(
        std::make_shared<spdlog::logger>("null", std::make_shared<spdlog::sinks::null_sink_mt>()));
    spdlog::set_level(spdlog::level::info);
    handler_ctx_->dump_progress = &progress_;
    handler_ctx_->operation_coordinator = &coordinator_;
  }

  void TearDown() override {
    progress_.JoinWorker();
    spdlog::set_default_logger(previous_logger_);
    DumpHandlerTest::TearDown();
  }

  /// DUMP SAVE to @p filename on a worker thread that is refused allocations; returns how many were refused.
  int64_t SaveRefused(const std::string& filename, int64_t position, int64_t count) {
    int64_t refused = 0;
    progress_.worker_thread_factory = [&refused, position, count](std::function<void()> work) {
      return std::thread([&refused, position, count, work = std::move(work)] {
        RefuseAllocations(position, count);
        work();
        refused = AllowAllocations();
      });
    };
    query::Query query;
    query.type = query::QueryType::DUMP_SAVE;
    query.filepath = filename;
    const std::string response = handler_->Handle(query, conn_ctx_);
    EXPECT_EQ(response.rfind("OK DUMP_STARTED", 0), 0U) << response;
    progress_.JoinWorker();
    return refused;
  }

  /// Nothing keeps the next dump operation out.
  void ExpectSlotsFree() {
    EXPECT_FALSE(dump_save_in_progress_.load());
    EXPECT_TRUE(coordinator_.Acquire(LongOperation::kDumpSave, "save", "next").has_value());
  }

  OperationCoordinator coordinator_;
  DumpProgress progress_;
  std::shared_ptr<spdlog::logger> previous_logger_;
};

TEST_F(DumpAllocationFailureTest, SaveWorkerAlwaysPublishesAnOutcome) {
  int saved = 0;
  int failed = 0;
  AtEveryAllocation([&](int64_t position, int64_t count) {
    const uint64_t failures_before = stats_->GetDumpFailuresManual();
    const std::string filename = std::to_string(count == 1) + "_" + std::to_string(position) + "_" + test_filepath_;
    const int64_t refused = SaveRefused(filename, position, count);

    const auto outcome = progress_.GetSnapshot();
    const auto path = std::filesystem::canonical(test_dump_dir_) / filename;
    if (outcome.status == DumpStatus::COMPLETED) {
      ++saved;
      EXPECT_TRUE(std::filesystem::exists(path));
      EXPECT_TRUE(outcome.last_result_filepath.empty() || outcome.last_result_filepath == path.string())
          << outcome.last_result_filepath;
      EXPECT_EQ(stats_->GetDumpFailuresManual(), failures_before);
    } else {
      ++failed;
      EXPECT_EQ(outcome.status, DumpStatus::FAILED);
      EXPECT_FALSE(outcome.error_message.empty());
      EXPECT_EQ(stats_->GetDumpFailuresManual(), failures_before + 1);
    }
    ExpectSlotsFree();
    std::filesystem::remove(path);
    return refused;
  });
  EXPECT_GT(saved, 0);
  EXPECT_GT(failed, 0);
}

TEST_F(DumpAllocationFailureTest, SaveThatFailsForAnotherReasonIsPublishedWithoutMemoryToo) {
  // The finished file cannot take the place of a directory.
  std::filesystem::create_directories(test_dump_dir_ / test_filepath_ / "occupied");
  AtEveryAllocation([&](int64_t position, int64_t count) {
    const int64_t refused = SaveRefused(test_filepath_, position, count);

    const auto outcome = progress_.GetSnapshot();
    EXPECT_EQ(outcome.status, DumpStatus::FAILED);
    EXPECT_FALSE(outcome.error_message.empty());
    ExpectSlotsFree();
    return refused;
  });
}

TEST_F(DumpAllocationFailureTest, ProgressIsUnchangedWhenItsTextCannotBeCopied) {
  const std::string text(1000, 'x');
  bool freed = false;
  const std::function<void()> free_slots = [&freed] { freed = true; };
  const auto refuse = [&](const std::function<void()>& publish) {
    RefuseAllocations(0, 1);
    EXPECT_THROW(publish(), std::bad_alloc);
    EXPECT_EQ(AllowAllocations(), 1);
  };

  refuse([&] { progress_.Reset(DumpStatus::SAVING, text, 1); });
  EXPECT_EQ(progress_.GetSnapshot().status, DumpStatus::IDLE);

  progress_.Reset(DumpStatus::SAVING, "a.dmp", 1);
  refuse([&] { progress_.Complete(text, free_slots); });
  refuse([&] { progress_.Fail(text, free_slots); });
  EXPECT_EQ(progress_.GetSnapshot().status, DumpStatus::SAVING);
  EXPECT_FALSE(freed);
}

TEST_F(DumpAllocationFailureTest, WorkerThatCannotStartDoesNotRun) {
  AtEveryAllocation([&](int64_t position, int64_t count) {
    DumpProgress progress;
    std::atomic<bool> ran{false};
    const std::function<void()> work = [&ran] { ran = true; };
    bool started = true;
    RefuseAllocations(position, count);
    try {
      progress.StartWorker(work);
    } catch (const std::bad_alloc&) {
      started = false;
    }
    const int64_t refused = AllowAllocations();
    progress.JoinWorker();
    EXPECT_EQ(ran.load(), started);
    return refused;
  });
}

class SnapshotAllocationFailureTest : public DumpAllocationFailureTest {
 protected:
  std::unique_ptr<SnapshotScheduler> MakeScheduler(const std::string& dump_dir) {
    config::DumpConfig dump_config;
    dump_config.interval_sec = 3600;
    dump_config.retain = 1;
    return std::make_unique<SnapshotScheduler>(dump_config, table_catalog_.get(), config_.get(), dump_dir, nullptr,
                                               dump_save_in_progress_, replication_paused_for_dump_, nullptr, nullptr,
                                               nullptr, std::function<bool()>{}, nullptr, nullptr, &progress_,
                                               stats_.get(), &coordinator_);
  }

  /// Runs @p work on a thread of its own, which is refused allocations.
  static int64_t RunRefused(int64_t position, int64_t count, const std::function<void()>& work) {
    int64_t refused = 0;
    std::thread([&] {
      RefuseAllocations(position, count);
      work();
      refused = AllowAllocations();
    }).join();
    return refused;
  }
};

// Without the removal of old snapshots: libstdc++ itself ends the process when a directory_iterator runs out of memory.
TEST_F(SnapshotAllocationFailureTest, SnapshotNeverLeavesASaveInProgress) {
  const auto scheduler = MakeScheduler(test_dump_dir_.string());
  int saved = 0;
  int failed = 0;
  AtEveryAllocation([&](int64_t position, int64_t count) {
    progress_.Reset(DumpStatus::IDLE, "", 0);
    const uint64_t failures_before = stats_->GetDumpFailuresAuto();
    const int64_t refused = RunRefused(position, count, [&] { SnapshotSchedulerTestAccess::TakeSnapshot(*scheduler); });

    const auto outcome = progress_.GetSnapshot();
    EXPECT_FALSE(outcome.IsInProgress());
    if (outcome.status == DumpStatus::COMPLETED) {
      ++saved;
      EXPECT_EQ(stats_->GetDumpFailuresAuto(), failures_before);
    } else {
      ++failed;
      EXPECT_EQ(stats_->GetDumpFailuresAuto(), failures_before + 1);
      EXPECT_EQ(outcome.status == DumpStatus::FAILED, !outcome.error_message.empty());
    }
    ExpectSlotsFree();
    return refused;
  });
  EXPECT_GT(saved, 0);
  EXPECT_GT(failed, 0);
}

TEST_F(SnapshotAllocationFailureTest, SchedulerThreadStartsAndEndsWithoutItsLogLines) {
  const auto scheduler = MakeScheduler(test_dump_dir_.string());
  AtEveryAllocation([&](int64_t position, int64_t count) {
    // Not started, so the loop ends at once.
    return RunRefused(position, count, [&] { SnapshotSchedulerTestAccess::RunLoop(*scheduler); });
  });
}

TEST_F(SnapshotAllocationFailureTest, StopJoinsTheThreadWithoutItsLogLines) {
  AtEveryAllocation([&](int64_t position, int64_t count) {
    auto scheduler = MakeScheduler(test_dump_dir_.string());
    EXPECT_TRUE(scheduler->Start().has_value());
    RefuseAllocations(position, count);
    EXPECT_NO_THROW(scheduler->Stop());
    const int64_t refused = AllowAllocations();
    EXPECT_FALSE(scheduler->IsRunning());
    return refused;
  });
}

TEST_F(SnapshotAllocationFailureTest, FailedCleanupIsContainedWithoutItsLogLine) {
  // No system takes a name this long, so the cleanup throws before it lists anything.
  const auto scheduler = MakeScheduler((test_dump_dir_ / std::string(5000, 'x')).string());
  AtEveryAllocation([&](int64_t position, int64_t count) {
    return RunRefused(position, count, [&] { SnapshotSchedulerTestAccess::CleanUp(*scheduler); });
  });
}

}  // namespace
}  // namespace mygramdb::server
