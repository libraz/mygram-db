/**
 * @file log_or_drop.h
 * @brief Logging where an exception must not get out: thread functions, destructors and stop paths
 */

#pragma once

#include <utility>

#include "utils/namespace_compat.h"

namespace mygramdb::utils {

/// Run @p write_line, dropping a log line that cannot be built, for example because memory ran out.
template <typename WriteLine>
void LogOrDrop(WriteLine&& write_line) noexcept {
  try {
    std::forward<WriteLine>(write_line)();
  } catch (...) {
    // Dropped.
  }
}

}  // namespace mygramdb::utils
