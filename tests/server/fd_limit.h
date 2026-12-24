/**
 * @file fd_limit.h
 * @brief Scoped changes of RLIMIT_NOFILE and a view of the descriptor table for tests.
 */

#pragma once

#include <sys/resource.h>

#include <fstream>
#include <string>

namespace mygramdb::testing {

/// Changes the soft limit on open files and restores the original one on destruction.
class ScopedFdLimit {
 public:
  ScopedFdLimit() { getrlimit(RLIMIT_NOFILE, &original_); }
  ~ScopedFdLimit() { setrlimit(RLIMIT_NOFILE, &original_); }
  ScopedFdLimit(const ScopedFdLimit&) = delete;
  ScopedFdLimit& operator=(const ScopedFdLimit&) = delete;

  bool Set(rlim_t soft_limit) {
    struct rlimit changed = original_;
    changed.rlim_cur = soft_limit;
    return setrlimit(RLIMIT_NOFILE, &changed) == 0;
  }

  bool Restore() { return setrlimit(RLIMIT_NOFILE, &original_) == 0; }

 private:
  struct rlimit original_ {};
};

/// Whether a client stays queued when accept() finds no free descriptor; the macOS kernel disconnects it.
#ifdef __APPLE__
inline constexpr bool kFailedAcceptKeepsClient = false;
#else
inline constexpr bool kFailedAcceptKeepsClient = true;
#endif

/// Slots in the descriptor table of this process, -1 where /proc does not report them.
inline long FdTableSize() {
  std::ifstream status("/proc/self/status");
  const std::string key = "FDSize:";
  for (std::string line; std::getline(status, line);) {
    if (line.compare(0, key.size(), key) == 0) {
      return std::stol(line.substr(key.size()));
    }
  }
  return -1;
}

}  // namespace mygramdb::testing
