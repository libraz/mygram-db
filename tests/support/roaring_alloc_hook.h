#pragma once

#include <roaring/memory.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>

namespace mygramdb::testing {

/**
 * Fails chosen CRoaring allocations while a FailingRoaringAllocations guard is alive.
 *
 * Install the hook once per binary; it is inert until a guard arms it. Without a
 * size predicate every allocation entry point can fail. With one, only
 * roaring_malloc calls whose size it accepts can fail and the other entry points
 * always succeed.
 */
class RoaringAllocationHook {
 public:
  using SizePredicate = bool (*)(size_t size);

  static void Install(SizePredicate predicate = nullptr) {
    predicate_.store(predicate, std::memory_order_relaxed);
    roaring_memory_t hooks{};
    hooks.malloc = Malloc;
    hooks.realloc = Realloc;
    hooks.calloc = Calloc;
    hooks.free = Free;
    hooks.aligned_malloc = AlignedMalloc;
    hooks.aligned_free = Free;
    roaring_init_memory_hook(hooks);
  }

 private:
  friend class FailingRoaringAllocations;

  /// Allocations still let through before failures begin; negative disables injection.
  static inline std::atomic<int64_t> allowed_{-1};
  /// Failures still to inject once the allowance is spent; negative fails all.
  static inline std::atomic<int64_t> remaining_failures_{-1};
  /// Allocations let through from the allowance since the guard was armed.
  static inline std::atomic<int64_t> consumed_{0};
  static inline std::atomic<int64_t> injected_{0};
  static inline std::atomic<SizePredicate> predicate_{nullptr};

  static bool ShouldFail() {
    const int64_t allowed = allowed_.load(std::memory_order_relaxed);
    if (allowed < 0) {
      return false;
    }
    if (allowed > 0) {
      allowed_.fetch_sub(1, std::memory_order_relaxed);
      consumed_.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    const int64_t remaining = remaining_failures_.load(std::memory_order_relaxed);
    if (remaining == 0) {
      return false;
    }
    if (remaining > 0) {
      remaining_failures_.fetch_sub(1, std::memory_order_relaxed);
    }
    injected_.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  /// Whether an entry point other than malloc may fail.
  static bool AnySizeMayFail() { return predicate_.load(std::memory_order_relaxed) == nullptr; }

  static void* Malloc(size_t size) {
    const SizePredicate predicate = predicate_.load(std::memory_order_relaxed);
    const bool eligible = predicate == nullptr || predicate(size);
    return eligible && ShouldFail() ? nullptr : std::malloc(size);
  }
  static void* Calloc(size_t count, size_t size) {
    return AnySizeMayFail() && ShouldFail() ? nullptr : std::calloc(count, size);
  }
  static void* Realloc(void* ptr, size_t size) {
    return AnySizeMayFail() && ShouldFail() ? nullptr : std::realloc(ptr, size);
  }
  static void* AlignedMalloc(size_t alignment, size_t size) {
    if (AnySizeMayFail() && ShouldFail()) {
      return nullptr;
    }
    void* ptr = nullptr;
    return posix_memalign(&ptr, alignment, size) == 0 ? ptr : nullptr;
  }
  static void Free(void* ptr) { std::free(ptr); }
};

/// Lets @p allowed eligible Roaring allocations through, then fails the next
/// @p failures of them (negative: all) until the guard goes out of scope.
class FailingRoaringAllocations {
 public:
  explicit FailingRoaringAllocations(int64_t allowed, int64_t failures = -1) {
    RoaringAllocationHook::consumed_.store(0, std::memory_order_relaxed);
    RoaringAllocationHook::injected_.store(0, std::memory_order_relaxed);
    RoaringAllocationHook::remaining_failures_.store(failures, std::memory_order_relaxed);
    RoaringAllocationHook::allowed_.store(allowed, std::memory_order_relaxed);
  }
  ~FailingRoaringAllocations() { RoaringAllocationHook::allowed_.store(-1, std::memory_order_relaxed); }

  FailingRoaringAllocations(const FailingRoaringAllocations&) = delete;
  FailingRoaringAllocations& operator=(const FailingRoaringAllocations&) = delete;
  FailingRoaringAllocations(FailingRoaringAllocations&&) = delete;
  FailingRoaringAllocations& operator=(FailingRoaringAllocations&&) = delete;

  /// Eligible allocations let through so far.
  static int64_t Allowed() { return RoaringAllocationHook::consumed_.load(std::memory_order_relaxed); }
  /// Allocations failed so far.
  static int64_t Injected() { return RoaringAllocationHook::injected_.load(std::memory_order_relaxed); }
};

}  // namespace mygramdb::testing
