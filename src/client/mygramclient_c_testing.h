#pragma once

#ifndef MYGRAMCLIENT_C_TEST_HOOKS
#error "mygramclient_c_testing.h is available only to test targets"
#endif

#include <atomic>
#include <cstdint>
#include <new>
#include <stdexcept>

namespace mygramdb::client::testing {

inline std::atomic<int64_t> c_string_allocations_before_failure{-1};

inline void SetCStringAllocationFailureCountdown(int64_t successful_allocations) {
  c_string_allocations_before_failure.store(successful_allocations);
}

inline bool ShouldFailCStringAllocation() {
  int64_t remaining = c_string_allocations_before_failure.load();
  while (remaining >= 0) {
    if (remaining == 0) {
      return true;
    }
    if (c_string_allocations_before_failure.compare_exchange_weak(remaining, remaining - 1)) {
      break;
    }
  }
  return false;
}

inline std::atomic<bool> throw_on_c_api_entry{false};

inline void SetThrowOnCApiEntry(bool enabled) {
  throw_on_c_api_entry.store(enabled);
}

inline void ThrowOnCApiEntryIfRequested() {
  if (throw_on_c_api_entry.load()) {
    throw std::runtime_error("injected C API exception");
  }
}

inline std::atomic<bool> fail_reply_growth{false};

inline void SetFailReplyGrowth(bool enabled) {
  fail_reply_growth.store(enabled);
}

inline void FailReplyGrowthIfRequested() {
  if (fail_reply_growth.load()) {
    throw std::bad_alloc();
  }
}

}  // namespace mygramdb::client::testing
