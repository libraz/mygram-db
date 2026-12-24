/**
 * @file periodic_worker_allocation_failure_test.cpp
 * @brief Running out of memory ends neither the worker thread nor the process
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <gtest/gtest.h>
#include <spdlog/spdlog.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <functional>
#include <future>
#include <new>

#include "support/log_capture.h"
#include "utils/periodic_worker.h"

namespace {

/// While set, every allocation of this thread is refused.
thread_local bool t_refuse = false;

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
void* operator new(std::size_t size) {
  void* memory = t_refuse ? nullptr : std::malloc(size == 0 ? 1 : size);
  if (memory == nullptr) {
    throw std::bad_alloc();
  }
  return memory;
}

// Replaced too: AddressSanitizer brings its own, whose memory the delete below must not free.
void* operator new(std::size_t size, const std::nothrow_t& /*tag*/) noexcept {
  return t_refuse ? nullptr : std::malloc(size == 0 ? 1 : size);
}

// Not inlined: GCC would see free() on a pointer from operator new and warn of a mismatch.
[[gnu::noinline]] void operator delete(void* memory) noexcept {
  std::free(memory);
}

[[gnu::noinline]] void operator delete(void* memory, std::size_t /*size*/) noexcept {
  std::free(memory);
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)

namespace mygramdb::utils {
namespace {

constexpr std::chrono::milliseconds kInterval{1};
constexpr std::chrono::seconds kPatience{30};

/// Runs a task whose first run ends in @p fail without any memory left, and waits for its second run.
void ExpectRunsAgainAfter(const std::function<void()>& fail) {
  std::atomic<int> runs{0};
  std::promise<void> ran_again;
  PeriodicWorker worker("starved");
  ASSERT_TRUE(worker
                  .Start(
                      [&]() {
                        const int run = ++runs;
                        t_refuse = run == 1;
                        if (run == 1) {
                          fail();
                        }
                        if (run == 2) {
                          ran_again.set_value();
                        }
                      },
                      kInterval)
                  .has_value());
  EXPECT_EQ(ran_again.get_future().wait_for(kPatience), std::future_status::ready);
  worker.Stop();
}

TEST(PeriodicWorkerAllocationFailureTest, ATaskThatRunsOutOfMemoryIsRunAgain) {
  ExpectRunsAgainAfter([]() { throw std::bad_alloc(); });
}

TEST(PeriodicWorkerAllocationFailureTest, ATaskThatThrowsNoStandardExceptionIsRunAgain) {
  ExpectRunsAgainAfter([]() { throw 1; });
}

TEST(PeriodicWorkerAllocationFailureTest, StopNeedsNoMemory) {
  for (const auto level : {spdlog::level::info, spdlog::level::debug}) {
    SCOPED_TRACE(static_cast<int>(level));
    const mygramdb::testing::LogCapture log(level);
    PeriodicWorker worker("starved");
    ASSERT_TRUE(worker.Start([]() {}, kInterval).has_value());
    t_refuse = true;
    worker.Stop();
    t_refuse = false;
    EXPECT_FALSE(worker.IsRunning());
  }
}

}  // namespace
}  // namespace mygramdb::utils
