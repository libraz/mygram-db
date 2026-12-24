/**
 * @file kqueue_multiplexer.cpp
 * @brief kqueue implementation of `EventMultiplexer` for BSD/macOS.
 */

#include "server/reactor/kqueue_multiplexer.h"

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)

#include <fcntl.h>
#include <sys/event.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <string>
#include <utility>
#include <vector>

#include "utils/constants.h"
#include "utils/errno_utils.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::server::reactor {

namespace {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::FormatErrno;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

/// Starting size of the `kevent()` output buffer. Grows on demand up to
/// `kMaxEventBufferSize` whenever a Poll fills the buffer completely.
constexpr std::size_t kDefaultEventBufferSize = 64;

/// Upper bound on the `kevent()` output buffer (~128 KiB). Events beyond it
/// are re-reported by the next Poll, because the filters are level-triggered.
constexpr std::size_t kMaxEventBufferSize = 4096;

constexpr long kNanosPerMilli = 1'000'000L;
constexpr int64_t kMillisPerSecond = mygram::constants::kMillisecondsPerSecond;

}  // namespace

KqueueMultiplexer::KqueueMultiplexer(DeleteFilterFn delete_filter) : delete_filter_(std::move(delete_filter)) {
  // resize, not reserve: kevent() writes into [data(), data() + size()).
  events_.resize(kDefaultEventBufferSize);
}

KqueueMultiplexer::~KqueueMultiplexer() {
  if (kqueue_fd_ >= 0) {
    // Best-effort close; we are in a destructor and must not throw.
    ::close(kqueue_fd_);
    kqueue_fd_ = -1;
  }
}

Expected<void, Error> KqueueMultiplexer::Open() {
  if (kqueue_fd_ >= 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kNetworkReactorAlreadyOpen, "KqueueMultiplexer::Open called on already-open multiplexer"));
  }

  const int kq = ::kqueue();
  if (kq < 0) {
    const int en = errno;
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorInitFailed, FormatErrno("kqueue", en)));
  }

  // kqueue() cannot set close-on-exec itself, so a child of the host process
  // would otherwise inherit the poller fd.
  if (::fcntl(kq, F_SETFD, FD_CLOEXEC) < 0) {
    const int en = errno;
    ::close(kq);
    return MakeUnexpected(
        MakeError(ErrorCode::kNetworkReactorInitFailed, FormatErrno("fcntl(F_SETFD, FD_CLOEXEC)", en)));
  }

  // Self-wake filter for Wake(). EV_ADD arms it and EV_CLEAR re-arms it after
  // each delivery.
  struct kevent wake_kev {};
  EV_SET(&wake_kev, kWakeIdent, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0, nullptr);
  if (::kevent(kq, &wake_kev, 1, nullptr, 0, nullptr) < 0) {
    const int en = errno;
    ::close(kq);
    return MakeUnexpected(
        MakeError(ErrorCode::kNetworkReactorInitFailed, FormatErrno("kevent(EV_ADD,EVFILT_USER)", en)));
  }

  kqueue_fd_ = kq;
  return {};
}

Expected<void, Error> KqueueMultiplexer::Wake() {
  if (kqueue_fd_ < 0) {
    // Multiplexer torn down; nothing to wake.
    return {};
  }
  struct kevent kev {};
  EV_SET(&kev, kWakeIdent, EVFILT_USER, 0, NOTE_TRIGGER, 0, nullptr);
  if (::kevent(kqueue_fd_, &kev, 1, nullptr, 0, nullptr) < 0) {
    const int en = errno;
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorPollFailed, FormatErrno("kevent(NOTE_TRIGGER)", en)));
  }
  return {};
}

Expected<void, Error> KqueueMultiplexer::ApplyInterest(int fd, uint8_t new_interest, uint8_t* applied_interest,
                                                       uint8_t old_interest, bool is_add,
                                                       RegistrationToken registration_token) {
  static_assert(sizeof(uintptr_t) >= sizeof(RegistrationToken), "kqueue udata must hold a complete registration token");
  // One kevent() call per filter, because kevent(2) does not say which entries
  // of a change list it applied before one failed. `*applied_interest` follows
  // each success, so a failure leaves the caller with what the kernel holds.
  struct Change {
    int16_t filter;
    uint16_t flags;
    uint8_t bit;  // event::kReadable or event::kWritable
  };
  std::array<Change, 2> changes{};
  int nchanges = 0;

  // --- EVFILT_READ ---
  const bool want_read = (new_interest & event::kReadable) != 0U;
  const bool had_read = (old_interest & event::kReadable) != 0U;
  if (want_read && (is_add || !had_read)) {
    changes[nchanges] = {EVFILT_READ, EV_ADD, event::kReadable};
    ++nchanges;
  } else if (!want_read && !is_add && had_read) {
    changes[nchanges] = {EVFILT_READ, EV_DELETE, event::kReadable};
    ++nchanges;
  }

  // --- EVFILT_WRITE ---
  const bool want_write = (new_interest & event::kWritable) != 0U;
  const bool had_write = (old_interest & event::kWritable) != 0U;
  if (want_write && (is_add || !had_write)) {
    changes[nchanges] = {EVFILT_WRITE, EV_ADD, event::kWritable};
    ++nchanges;
  } else if (!want_write && !is_add && had_write) {
    changes[nchanges] = {EVFILT_WRITE, EV_DELETE, event::kWritable};
    ++nchanges;
  }

  if (applied_interest != nullptr) {
    *applied_interest = is_add ? 0U : old_interest;
  }

  // Same interest, or Add() with kNone. No EV_SET below passes EV_CLEAR: the
  // EventMultiplexer contract is level-triggered.
  if (nchanges == 0) {
    return {};
  }

  for (int i = 0; i < nchanges; ++i) {
    struct kevent kev {};
    EV_SET(&kev, static_cast<uintptr_t>(fd), changes[i].filter, changes[i].flags, 0, 0,
           reinterpret_cast<void*>(static_cast<uintptr_t>(registration_token)));
    if (::kevent(kqueue_fd_, &kev, 1, nullptr, 0, nullptr) < 0) {
      const int en = errno;
      const ErrorCode code = is_add ? ErrorCode::kNetworkReactorRegisterFailed : ErrorCode::kNetworkReactorModifyFailed;
      const char* label =
          (changes[i].flags == EV_ADD)
              ? (changes[i].filter == EVFILT_READ ? "kevent(EV_ADD,EVFILT_READ)" : "kevent(EV_ADD,EVFILT_WRITE)")
              : (changes[i].filter == EVFILT_READ ? "kevent(EV_DELETE,EVFILT_READ)" : "kevent(EV_DELETE,EVFILT_WRITE)");
      return MakeUnexpected(MakeError(code, FormatErrno(label, en), "fd=" + std::to_string(fd)));
    }
    if (applied_interest != nullptr) {
      if (changes[i].flags == EV_ADD) {
        *applied_interest = static_cast<uint8_t>(*applied_interest | changes[i].bit);
      } else {
        *applied_interest = static_cast<uint8_t>(*applied_interest & ~changes[i].bit);
      }
    }
  }

  return {};
}

Expected<void, Error> KqueueMultiplexer::Add(int fd, uint8_t interest, RegistrationToken registration_token) {
  if (kqueue_fd_ < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorRegisterFailed,
                                    "KqueueMultiplexer::Add called before Open", "fd=" + std::to_string(fd)));
  }

  // Held across the syscall so `interest_` matches the kernel filter set.
  std::lock_guard<std::mutex> lock(interest_mutex_);
  if (registration_token == kInvalidRegistrationToken) {
    registration_token = static_cast<RegistrationToken>(static_cast<uint32_t>(fd)) + 1;
  }
  // Allocated before a filter is armed, so a failure here leaves the kernel untouched.
  const auto [entry, added] = interest_.try_emplace(fd);
  uint8_t applied = 0U;
  auto result = ApplyInterest(fd, interest, &applied, /*old_interest=*/0U, /*is_add=*/true, registration_token);
  if (!result.has_value() && applied == 0U) {
    if (added) {
      interest_.erase(entry);
    }
    return result;
  }
  // After a partial Add, the filter left armed, so Remove() can clear it.
  entry->second.interest = result.has_value() ? interest : applied;
  entry->second.token = registration_token;
  return result;
}

Expected<void, Error> KqueueMultiplexer::Modify(int fd, uint8_t interest, RegistrationToken registration_token) {
  if (kqueue_fd_ < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorModifyFailed,
                                    "KqueueMultiplexer::Modify called before Open", "fd=" + std::to_string(fd)));
  }

  // Held from reading the old interest to storing the new one: two callers
  // diffing the same snapshot would leave a filter armed in the kernel.
  std::lock_guard<std::mutex> lock(interest_mutex_);
  const auto it = interest_.find(fd);
  if (it == interest_.end()) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorModifyFailed,
                                    "KqueueMultiplexer::Modify called with unknown fd", "fd=" + std::to_string(fd)));
  }
  if (registration_token != kInvalidRegistrationToken && registration_token != it->second.token) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorModifyFailed,
                                    "KqueueMultiplexer::Modify rejected stale registration token",
                                    "fd=" + std::to_string(fd)));
  }
  const uint8_t old_interest = it->second.interest;
  if (old_interest == interest) {
    return {};
  }

  uint8_t applied = old_interest;
  auto result = ApplyInterest(fd, interest, &applied, old_interest, /*is_add=*/false, it->second.token);
  if (!result.has_value()) {
    // Keep what was applied before the failure, so Remove() clears exactly that.
    it->second.interest = applied;
    return result;
  }
  it->second.interest = interest;
  return {};
}

Expected<void, Error> KqueueMultiplexer::Remove(int fd) {
  // Held across the syscalls so the fd cannot be re-registered mid-teardown.
  std::lock_guard<std::mutex> lock(interest_mutex_);
  const auto it = interest_.find(fd);
  if (it == interest_.end()) {
    // Idempotent: never-added or already-removed fds are a no-op success.
    return {};
  }
  uint8_t remaining_interest = it->second.interest;

  if (kqueue_fd_ < 0) {
    // Multiplexer already torn down; nothing to unregister.
    interest_.erase(it);
    return {};
  }

  // One kevent() call per filter, as in ApplyInterest().
  struct DeleteRec {
    int16_t filter;
    bool present;
  };
  const std::array<DeleteRec, 2> deletes{
      DeleteRec{EVFILT_READ, (remaining_interest & event::kReadable) != 0U},
      DeleteRec{EVFILT_WRITE, (remaining_interest & event::kWritable) != 0U},
  };

  for (const auto& d : deletes) {
    if (!d.present) {
      continue;
    }
    struct kevent kev {};
    EV_SET(&kev, static_cast<uintptr_t>(fd), d.filter, EV_DELETE, 0, 0, nullptr);
    const int delete_result =
        delete_filter_ ? delete_filter_(fd, d.filter) : ::kevent(kqueue_fd_, &kev, 1, nullptr, 0, nullptr);
    if (delete_result < 0) {
      const int en = errno;
      // Idempotent teardown race: kqueue auto-removes filters on close (EBADF),
      // and the filter may already be gone from an earlier path (ENOENT).
      // Everything else is a real failure.
      if (en == ENOENT || en == EBADF) {
        remaining_interest = static_cast<uint8_t>(remaining_interest &
                                                  ~((d.filter == EVFILT_READ) ? event::kReadable : event::kWritable));
        continue;
      }
      // Keep the filters not proven removed so a later Remove() can retry.
      it->second.interest = remaining_interest;
      const char* label =
          (d.filter == EVFILT_READ) ? "kevent(EV_DELETE,EVFILT_READ)" : "kevent(EV_DELETE,EVFILT_WRITE)";
      return MakeUnexpected(
          MakeError(ErrorCode::kNetworkReactorRemoveFailed, FormatErrno(label, en), "fd=" + std::to_string(fd)));
    }
    remaining_interest =
        static_cast<uint8_t>(remaining_interest & ~((d.filter == EVFILT_READ) ? event::kReadable : event::kWritable));
  }

  interest_.erase(it);
  return {};
}

Expected<void, Error> KqueueMultiplexer::Poll(int timeout_ms, std::vector<ReadyEvent>& out) {
  out.clear();

  if (kqueue_fd_ < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kNetworkReactorPollFailed, "KqueueMultiplexer::Poll called before Open"));
  }

  // Translate the reactor's integer timeout convention to the pointer-or-null
  // form that `kevent` expects:
  //   timeout_ms < 0 => tsp == nullptr => block indefinitely
  //   timeout_ms == 0 => zeroed timespec => non-blocking probe
  //   timeout_ms > 0  => populated timespec => relative wait
  struct timespec ts {};
  struct timespec* tsp = nullptr;
  if (timeout_ms == 0) {
    tsp = &ts;  // ts is already zero-initialised.
  } else if (timeout_ms > 0) {
    ts.tv_sec = timeout_ms / kMillisPerSecond;
    ts.tv_nsec = static_cast<long>(timeout_ms % kMillisPerSecond) * kNanosPerMilli;
    tsp = &ts;
  }

  const int n = ::kevent(kqueue_fd_, nullptr, 0, events_.data(), static_cast<int>(events_.size()), tsp);
  if (n < 0) {
    const int en = errno;
    // EINTR is not an error condition: a signal interrupted the wait and the
    // reactor loop will simply call us again. Report success with empty out.
    if (en == EINTR) {
      return {};
    }
    return MakeUnexpected(MakeError(ErrorCode::kNetworkReactorPollFailed, FormatErrno("kevent", en)));
  }

  out.reserve(static_cast<std::size_t>(n));
  for (int i = 0; i < n; ++i) {
    const struct kevent& kev = events_[static_cast<std::size_t>(i)];

    // The self-wake event is not a ready fd.
    if (kev.filter == EVFILT_USER && kev.ident == kWakeIdent) {
      continue;
    }

    ReadyEvent ready{};
    ready.fd = static_cast<int>(kev.ident);
    ready.events = event::kNone;
    ready.registration_token = static_cast<RegistrationToken>(reinterpret_cast<uintptr_t>(kev.udata));

    // Per kevent(2): `EV_ERROR` signals a per-change failure and `kev.data`
    // carries the errno. A zero `kev.data` with `EV_ERROR` set is used by
    // some BSDs as a benign ack of a change-list entry, which we ignore.
    if ((kev.flags & EV_ERROR) != 0 && kev.data != 0) {
      ready.events |= event::kError;
    } else if (kev.filter == EVFILT_READ) {
      ready.events |= event::kReadable;
    } else if (kev.filter == EVFILT_WRITE) {
      ready.events |= event::kWritable;
    }

    // `EV_EOF` means the peer has half-closed (or fully closed) the
    // connection. Mirror the epoll backend's EPOLLHUP/EPOLLRDHUP semantics so
    // the reactor can drain the read side before releasing the connection.
    if ((kev.flags & EV_EOF) != 0) {
      ready.events |= event::kHangup;
    }

    // Readable and writable for one fd stay separate entries; IoReactor
    // re-checks the connection before each.
    out.push_back(ready);
  }

  // A full buffer means more events may be waiting; grow for the next Poll.
  if (static_cast<std::size_t>(n) == events_.size() && events_.size() < kMaxEventBufferSize) {
    const std::size_t new_size = std::min(events_.size() * 2, kMaxEventBufferSize);
    events_.resize(new_size);
  }
  return {};
}

}  // namespace mygramdb::server::reactor

#endif  // defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
