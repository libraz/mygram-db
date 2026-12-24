/**
 * @file fd_table.h
 * @brief File descriptor preparation for tests with many connections in one process.
 */

#pragma once

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>

namespace mygramdb::testing {

/**
 * @brief Raises RLIMIT_NOFILE to at least `desired` where permitted and grows the descriptor table to match.
 *
 * Call it before the server starts: once threads run, every thread that opens a socket waits while the table grows.
 *
 * @return The soft limit in effect afterwards, 0 if it cannot be read.
 */
inline rlim_t ReserveFds(rlim_t desired) {
  struct rlimit limit {};
  if (getrlimit(RLIMIT_NOFILE, &limit) != 0) {
    return 0;
  }
  const rlim_t target = std::min<rlim_t>(desired, limit.rlim_max);
  if (limit.rlim_cur < target) {
    limit.rlim_cur = target;
    setrlimit(RLIMIT_NOFILE, &limit);  // Best effort; the limit read back is what counts
    getrlimit(RLIMIT_NOFILE, &limit);
  }
  const int highest = fcntl(STDIN_FILENO, F_DUPFD, static_cast<int>(std::min(desired, limit.rlim_cur)) - 1);
  if (highest >= 0) {
    close(highest);
  }
  return limit.rlim_cur;
}

}  // namespace mygramdb::testing
