/**
 * @file server_allocation_failure_test.cpp
 * @brief Running out of memory leaves the bookkeeping of the server consistent
 *
 * Built as its own binary because it replaces the global operator new.
 */

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <new>
#include <string>

#include "server/rate_limiter.h"

namespace {

/// Refuses allocations of the thread that makes allocation number `occurrence` of a size in the range.
struct FailurePlan {
  std::atomic<uint64_t> generation{0};
  std::atomic<size_t> min_size{std::numeric_limits<size_t>::max()};
  std::atomic<size_t> max_size{0};
  std::atomic<int64_t> occurrence{0};
  std::atomic<int64_t> skip{0};
  std::atomic<int64_t> refusals{0};
  std::atomic<int64_t> refused{0};

  /// The thread that makes the chosen allocation is refused @p count allocations, after @p skipped more of them.
  void Arm(size_t smallest, size_t largest, int64_t nth, int64_t skipped, int64_t count) {
    Disarm();
    refused = 0;
    occurrence = nth;
    skip = skipped;
    refusals = count;
    max_size = largest;
    min_size = smallest;
  }

  void Disarm() {
    min_size = std::numeric_limits<size_t>::max();
    ++generation;
  }
};

FailurePlan g_plan;
thread_local uint64_t t_generation = 0;
thread_local int64_t t_skip = 0;
thread_local int64_t t_refusals = 0;

bool RefuseAllocation(std::size_t size) {
  if (size >= g_plan.min_size && size <= g_plan.max_size && g_plan.occurrence.fetch_sub(1) == 1) {
    t_generation = g_plan.generation;
    t_skip = g_plan.skip;
    t_refusals = g_plan.refusals;
  }
  if (t_refusals == 0 || t_generation != g_plan.generation) {
    return false;
  }
  if (t_skip > 0) {
    --t_skip;
    return false;
  }
  --t_refusals;
  ++g_plan.refused;
  return true;
}

}  // namespace

// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
void* operator new(std::size_t size) {
  void* memory = RefuseAllocation(size) ? nullptr : std::malloc(size == 0 ? 1 : size);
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
namespace {

TEST(RateLimiterAllocationFailureTest, ClientIsTrackedWholeOrNotAtAll) {
  // Longer than a small string, so each copy of it allocates.
  const std::string client = "2001:0db8:0000:0000:0000:0000:0000:0001";
  const std::string other = "2001:0db8:0000:0000:0000:0000:0000:0002";
  bool refused = true;
  for (int64_t failing = 0; refused; ++failing) {
    SCOPED_TRACE(failing);
    RateLimiter limiter(10, 1, /*max_clients=*/1);
    // Any size, this thread's next allocation starts the plan.
    g_plan.Arm(0, std::numeric_limits<size_t>::max() - 1, 1, failing, 1);
    try {
      (void)limiter.AllowRequest(client);
    } catch (const std::bad_alloc&) {
    }
    g_plan.Disarm();
    refused = g_plan.refused > 0;
    EXPECT_EQ(limiter.GetTrackedClientCount(), refused ? 0U : 1U);
    EXPECT_TRUE(limiter.AllowRequest(client));
    EXPECT_TRUE(limiter.AllowRequest(other));
    EXPECT_EQ(limiter.GetTrackedClientCount(), 1U);
  }
}

}  // namespace
}  // namespace mygramdb::server
