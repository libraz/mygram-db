/**
 * @file log_or_drop.h
 * @brief Log lines and texts where an exception must not get out: thread functions, destructors and stop paths
 */

#pragma once

#include <cstddef>
#include <string>
#include <utility>

#include "utils/namespace_compat.h"

namespace mygramdb::utils {

/// Run @p write_line, dropping a log line that cannot be built, for example because memory ran out.
/// Allocates nothing itself.
template <typename WriteLine>
void LogOrDrop(WriteLine&& write_line) noexcept {
  try {
    std::forward<WriteLine>(write_line)();
  } catch (...) {
    // Dropped.
  }
}

/// Characters every supported standard library stores inside a std::string (libstdc++ 15, libc++ 22).
inline constexpr std::size_t kInlineStringLength = 15;

/// Failure cause when the real one cannot be built.
inline constexpr char kOutOfMemoryCause[] = "out of memory";

/// The string @p build makes, or @p fallback when that throws. @p fallback is a string literal or a constexpr
/// char array of at most kInlineStringLength characters, so returning it allocates nothing. That relies on the
/// buffers of both libraries; the standard does not promise it.
/// Handing the text on can allocate again: MakeError() and Expected copy a message. Mind that in a catch block.
template <std::size_t Size, typename Build>
std::string BuildOr(const char (&fallback)[Size], Build&& build) noexcept {
  static_assert(Size - 1 <= kInlineStringLength, "the fallback text must fit inside a std::string");
  try {
    return std::forward<Build>(build)();
  } catch (...) {
    return std::string(fallback, Size - 1);
  }
}

}  // namespace mygramdb::utils
