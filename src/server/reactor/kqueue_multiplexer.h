/**
 * @file kqueue_multiplexer.h
 * @brief kqueue-based EventMultiplexer backend for BSD and macOS.
 *
 * Compiled only on BSD-family platforms, including Darwin; elsewhere this
 * header is empty.
 *
 * Semantics:
 *
 *  - **Level-triggered.** `EV_CLEAR` is deliberately NOT set on fd filters:
 *    every `Poll()` re-reports an fd that is still ready, which
 *    `ReactorConnection` depends on.
 *  - **Per-fd interest tracking.** kqueue cannot replace an interest set in
 *    one call the way `epoll_ctl(MOD)` does, so `interest_` keeps the armed
 *    filters and each change is applied as a diff.
 *  - **Idempotent teardown.** `Remove()` tolerates `ENOENT`/`EBADF`, because
 *    kqueue itself drops the filters of a closed fd.
 */

#pragma once

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)

#include <sys/event.h>

#include <cstdint>
#include <functional>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "server/reactor/event_multiplexer.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::server::reactor {

/**
 * @brief kqueue-backed `EventMultiplexer` implementation.
 *
 * Thread-safety:
 *  - `Add`, `Modify` and `Remove` may be called from any thread.
 *    `interest_mutex_` keeps `interest_` in step with the kernel filter set.
 *  - `Poll` may be called from one thread only, the reactor's event loop. It
 *    writes `events_` without a lock.
 */
class KqueueMultiplexer final : public EventMultiplexer {
 public:
  using DeleteFilterFn = std::function<int(int, int16_t)>;

  explicit KqueueMultiplexer(DeleteFilterFn delete_filter = {});
  ~KqueueMultiplexer() override;

  KqueueMultiplexer(const KqueueMultiplexer&) = delete;
  KqueueMultiplexer& operator=(const KqueueMultiplexer&) = delete;
  KqueueMultiplexer(KqueueMultiplexer&&) = delete;
  KqueueMultiplexer& operator=(KqueueMultiplexer&&) = delete;

  /// @copydoc EventMultiplexer::Open
  mygram::utils::Expected<void, mygram::utils::Error> Open() override;

  /// @copydoc EventMultiplexer::Add
  mygram::utils::Expected<void, mygram::utils::Error> Add(
      int fd, uint8_t interest, RegistrationToken registration_token = kInvalidRegistrationToken) override;

  /// @copydoc EventMultiplexer::Modify
  mygram::utils::Expected<void, mygram::utils::Error> Modify(
      int fd, uint8_t interest, RegistrationToken registration_token = kInvalidRegistrationToken) override;

  /// @copydoc EventMultiplexer::Remove
  mygram::utils::Expected<void, mygram::utils::Error> Remove(int fd) override;

  /// @copydoc EventMultiplexer::Poll
  mygram::utils::Expected<void, mygram::utils::Error> Poll(int timeout_ms, std::vector<ReadyEvent>& out) override;

  /// Backend identifier for metrics and logging.
  const char* Name() const override { return "kqueue"; }

  /**
   * @brief Trigger a self-wake event so a blocked `Poll()` returns now.
   *
   * Implemented by sending an `EVFILT_USER` trigger on a sentinel ident
   * registered during `Open()`. `Poll()` filters the resulting event out of
   * its output vector so callers never observe it as a ready fd.
   */
  mygram::utils::Expected<void, mygram::utils::Error> Wake() override;

#ifdef MYGRAMDB_EVENT_MULTIPLEXER_TEST_HOOKS
  [[nodiscard]] int BackendFdForTest() const { return kqueue_fd_; }
  [[nodiscard]] std::size_t RegistrationCountForTest() const { return interest_.size(); }
#endif

 private:
  /**
   * @brief Diff `old_interest` against `new_interest` and apply the delta.
   *
   * @param fd                Target file descriptor.
   * @param new_interest      Desired interest bitmask (`event::kReadable` |
   *                          `event::kWritable`).
   * @param applied_interest  Out-param: the interest actually armed in the
   *                          kernel on return, also after a partial failure.
   *                          May be nullptr.
   * @param old_interest      Previously-armed interest bitmask. Ignored when
   *                          `is_add` is true.
   * @param is_add            If true, this is a fresh `Add()` and we
   *                          unconditionally emit `EV_ADD` for every bit set
   *                          in `new_interest`. If false, only the bits that
   *                          changed are touched.
   * @return `kNetworkReactorRegisterFailed` (on add) or
   *         `kNetworkReactorModifyFailed` (on modify) if a syscall fails.
   */
  mygram::utils::Expected<void, mygram::utils::Error> ApplyInterest(int fd, uint8_t new_interest,
                                                                    uint8_t* applied_interest, uint8_t old_interest,
                                                                    bool is_add, RegistrationToken registration_token);

  int kqueue_fd_ = -1;

  /// `ident` of the self-wake filter; far above any real fd.
  static constexpr uintptr_t kWakeIdent = 0xFFFFFFFE;

  /// Output buffer for `kevent()`, doubled up to a fixed cap when a Poll()
  /// fills it. Event-loop thread only.
  std::vector<struct kevent> events_;

  /// Protects `interest_`.
  mutable std::mutex interest_mutex_;

  /// Armed filters per registered fd; kqueue cannot report them.
  struct Registration {
    uint8_t interest = event::kNone;
    RegistrationToken token = kInvalidRegistrationToken;
  };
  std::unordered_map<int, Registration> interest_;
  DeleteFilterFn delete_filter_;
};

}  // namespace mygramdb::server::reactor

#endif  // __APPLE__ || BSD family
