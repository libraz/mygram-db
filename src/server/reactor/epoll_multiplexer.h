/**
 * @file epoll_multiplexer.h
 * @brief Linux epoll backend for the reactor I/O event multiplexer.
 *
 * This backend is compiled in only on Linux builds. On all other platforms
 * the entire translation unit collapses to nothing, and the factory in
 * `event_multiplexer.cpp` selects a different backend (kqueue on BSD/macOS)
 * or returns nullptr.
 *
 * The epoll backend is deliberately level-triggered (no `EPOLLET`): workers
 * drain socket buffers on their own schedule, and the event loop re-reports
 * readiness on each `Poll()` until the interest bit is cleared. This matches
 * the contract documented in `event_multiplexer.h`.
 */

#pragma once

#if defined(__linux__)

#include <sys/epoll.h>

#include <mutex>
#include <unordered_map>
#include <vector>

#include "server/reactor/event_multiplexer.h"

namespace mygramdb::server::reactor {

/**
 * @brief `EventMultiplexer` implementation backed by Linux `epoll(7)`.
 *
 * Shared state: `tokens_by_fd_` and `fds_by_token_` form the registration
 * table, guarded by `registration_mutex_`. The table exists for the stale-fd
 * guard, not for interest bookkeeping: `epoll_ctl(EPOLL_CTL_MOD)` already
 * accepts the full desired mask, so no user-space interest mask is kept. An fd
 * modified to `event::kNone` stays in the table but leaves the kernel's
 * interest list, because epoll cannot mask `EPOLLHUP`.
 * A closed fd can be reused by the kernel for a new connection while events
 * for the old one are still in flight, so every registration carries a
 * `RegistrationToken` that the caller supplies and that this backend stores in
 * `epoll_event::data.u64`:
 *  - `Modify` rejects a token that does not match the fd's current
 *    registration with `kNetworkReactorModifyFailed`, so a late interest
 *    update cannot retarget a recycled fd.
 *  - `Poll` resolves each event's token back to an fd and drops events whose
 *    token is no longer in the table, so an event queued before `Remove` is
 *    never delivered against the successor registration.
 *  - `Remove` erases both maps even when `epoll_ctl(DEL)` fails; a retained
 *    entry would make a later fd reuse look registered.
 *
 * Thread-safety:
 *  - `Add`, `Modify`, and `Remove` are safe to call concurrently from
 *    multiple threads. `registration_mutex_` is held across both the
 *    `epoll_ctl` syscall and the map update, so the table and the kernel's
 *    interest list cannot disagree about which registration owns an fd. Any
 *    method added here that touches either map must take the same lock; the
 *    only exception is the test hook below, which is called from a single
 *    thread with no concurrent `Poll()`.
 *  - `Poll` is **event-loop thread only**. It takes `registration_mutex_`
 *    only for the token lookups; the `events_` scratch buffer is written
 *    without locking, and IoReactor guarantees that `Poll()` is only ever
 *    invoked from its single `EventLoop()` thread (sequenced behind the
 *    reactor's `mux_lifecycle_` shared lock that publishes / republishes the
 *    multiplexer pointer). It is not legal to call `Poll` concurrently from
 *    two threads even though the epoll fd itself would tolerate it.
 */
class EpollMultiplexer : public EventMultiplexer {
 public:
  EpollMultiplexer();
  ~EpollMultiplexer() override;

  EpollMultiplexer(const EpollMultiplexer&) = delete;
  EpollMultiplexer& operator=(const EpollMultiplexer&) = delete;
  EpollMultiplexer(EpollMultiplexer&&) = delete;
  EpollMultiplexer& operator=(EpollMultiplexer&&) = delete;

  mygram::utils::Expected<void, mygram::utils::Error> Open() override;
  mygram::utils::Expected<void, mygram::utils::Error> Add(
      int fd, uint8_t interest, RegistrationToken registration_token = kInvalidRegistrationToken) override;
  mygram::utils::Expected<void, mygram::utils::Error> Modify(
      int fd, uint8_t interest, RegistrationToken registration_token = kInvalidRegistrationToken) override;
  mygram::utils::Expected<void, mygram::utils::Error> Remove(int fd) override;
  mygram::utils::Expected<void, mygram::utils::Error> Poll(int timeout_ms, std::vector<ReadyEvent>& out) override;
  const char* Name() const override;

  /**
   * @brief Trigger a self-wake so a blocked `Poll()` returns now.
   *
   * Implemented by `write(2)`-ing one byte to a registered `eventfd(2)`.
   * `Poll()` drains the eventfd and drops the resulting ready entry from its
   * output vector so callers never see the wake fd as a real ready event.
   */
  mygram::utils::Expected<void, mygram::utils::Error> Wake() override;

#ifdef MYGRAMDB_EVENT_MULTIPLEXER_TEST_HOOKS
  [[nodiscard]] int BackendFdForTest() const { return epoll_fd_; }
  [[nodiscard]] std::size_t RegistrationCountForTest() const { return tokens_by_fd_.size(); }
#endif

 private:
  /// File descriptor returned by `epoll_create1`. -1 until `Open()` succeeds.
  int epoll_fd_{-1};

  /// `eventfd(2)` used to break out of a blocked `epoll_wait`. Registered on
  /// `epoll_fd_` during `Open()`. `Wake()` writes a token to it; `Poll()`
  /// reads the token back and drops the ReadyEvent so callers never see it.
  int wake_fd_{-1};

  /// Reusable scratch buffer for `epoll_wait`. Sized once in the constructor
  /// and doubled on demand (up to a fixed cap) whenever a Poll() fills it
  /// completely, so sustained bursts do not fragment across multiple Poll
  /// rounds. Never shrinks back down.
  std::vector<struct epoll_event> events_;

  std::mutex registration_mutex_;
  std::unordered_map<int, RegistrationToken> tokens_by_fd_;
  std::unordered_map<RegistrationToken, int> fds_by_token_;
};

}  // namespace mygramdb::server::reactor

#endif  // defined(__linux__)
