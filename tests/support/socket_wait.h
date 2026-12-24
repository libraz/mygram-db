/**
 * @file socket_wait.h
 * @brief A wait on a socket that the test can end
 */

#pragma once

#include <poll.h>

#include <atomic>

namespace mygramdb::testing {

/**
 * @brief Lets a helper thread wait for a client that may never come
 *
 * A blocking accept() or recv() cannot be ended from another thread in the same
 * way on Linux and macOS, so a join behind one hangs when the client fails.
 */
class SocketWait {
 public:
  /// End every wait that has nothing to read, now and later.
  void Stop() { stopped_ = true; }

  /// Wait for a connection or data on @p fd; what already arrived is still reported after Stop().
  [[nodiscard]] bool Readable(int fd) const {
    while (true) {
      const bool last_look = stopped_;
      pollfd entry{fd, POLLIN, 0};
      if (::poll(&entry, 1, kPollMs) > 0) {
        return true;
      }
      if (last_look) {
        return false;
      }
    }
  }

 private:
  static constexpr int kPollMs = 20;
  std::atomic<bool> stopped_{false};
};

}  // namespace mygramdb::testing
