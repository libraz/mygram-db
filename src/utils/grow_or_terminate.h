/**
 * @file grow_or_terminate.h
 * @brief Growth of the hash maps that searches read
 */

#pragma once

#include <unistd.h>

#include <exception>
#include <string>
#include <string_view>
#include <utility>

#include "utils/log_or_drop.h"
#include "utils/namespace_compat.h"
#include "utils/structured_log.h"

namespace mygramdb::utils {

/// What a failed growth writes to standard error, and to the server log when there is memory left for that.
inline constexpr std::string_view kFailedGrowthLine =
    "mygramdb: fatal: could not enlarge an in-memory index or document table, most likely because memory ran out; "
    "the table is unusable, so the process ends\n";

/// Say why, then end the process. Touches no table.
[[noreturn]] inline void EndAfterFailedGrowth() noexcept {
  // Written directly first: a log line needs memory.
  const auto written = ::write(STDERR_FILENO, kFailedGrowthLine.data(), kFailedGrowthLine.size());
  static_cast<void>(written);
  // A daemon has no standard error. The server log flushes every line.
  LogOrDrop([] {
    StructuredLog()
        .Event("table_growth_failed")
        .Message(std::string(kFailedGrowthLine.substr(0, kFailedGrowthLine.size() - 1)))
        .Critical();
  });
  std::terminate();
}

/// Run @p grow, which makes room in a flat_hash_map or adds an entry to it, and return its result.
/// Whatever it throws ends the process: a growth that fails leaves such a map with a wrong capacity, so later
/// lookups would read outside it. Build keys and values first, so that nothing but the growth can throw.
template <typename Grow>
decltype(auto) GrowOrTerminate(Grow&& grow) noexcept {
  try {
    return std::forward<Grow>(grow)();
  } catch (...) {
    EndAfterFailedGrowth();
  }
}

}  // namespace mygramdb::utils
