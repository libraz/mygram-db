/**
 * @file io_reactor.cpp
 * @brief Single-threaded event loop over the platform's event multiplexer.
 */

#include "server/io_reactor.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <vector>

#include "server/reactor/event_multiplexer.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/log_or_drop.h"
#include "utils/structured_log.h"

namespace mygramdb::server {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

namespace {
constexpr size_t kReadyEventReserve = 64;

/// Log an exception the event loop survives. Out of memory is the likely cause, so the line may be lost.
void LogLoopException(const char* what) {
  mygram::utils::LogOrDrop(
      [&] { mygram::utils::StructuredLog().Event("reactor_event_loop_exception").Field("error", what).Error(); });
}
}  // namespace

IoReactor::IoReactor(ReactorConfig cfg)
    : config_(std::move(cfg)),
      memory_budget_(std::make_shared<ReactorMemoryBudget>(config_.max_total_buffered_bytes)) {}

IoReactor::~IoReactor() {
  Stop();
}

Expected<void, Error> IoReactor::Start() {
  // Serialise against Stop() and any concurrent Start() invocation. Without
  // this lock, a Stop() racing with Start can observe running_=true after
  // Start sets it, exchange it back to false, attempt to join() the
  // event_loop_thread_ before Start assigns it, and silently leak the
  // worker thread Start subsequently spawns.
  std::lock_guard<std::mutex> lock(start_stop_mutex_);

  if (running_.load(std::memory_order_acquire)) {
    return {};
  }

  // In tests, mux_factory_ is set via SetMultiplexerFactoryForTest() to
  // inject a MockEventMultiplexer. In production this branch is never taken.
  auto mux = mux_factory_ ? mux_factory_() : reactor::CreateEventMultiplexer();
  if (!mux) {
    return MakeUnexpected(
        MakeError(ErrorCode::kNetworkReactorUnsupported, "No event multiplexer available on this platform"));
  }
  if (auto r = mux->Open(); !r) {
    return MakeUnexpected(r.error());
  }

  // Allocated here, where a failure is a failed start; on the event loop it would end the process.
  std::vector<reactor::ReadyEvent> ready;
  ready.reserve(kReadyEventReserve);

  // Take mux_lifecycle_ exclusively to publish mux_ atomically with
  // running_=true. Lock order: start_stop_mutex_ -> mux_lifecycle_.
  std::string backend_name;
  {
    std::unique_lock<std::shared_mutex> mux_lock(mux_lifecycle_);
    std::shared_lock<std::shared_mutex> conn_lock(connections_mutex_);
    if (!connections_.empty()) {
      return MakeUnexpected(
          MakeError(ErrorCode::kInternalError, "IoReactor::Start found stale connections from a prior lifecycle"));
    }
    mux_ = std::move(mux);
    backend_name = mux_->Name();
    running_.store(true, std::memory_order_release);
  }
  event_loop_thread_ = std::thread([this, ready = std::move(ready)]() mutable { EventLoop(ready); });

  mygram::utils::StructuredLog()
      .Event("reactor_started")
      .Field("backend", backend_name)
      .Field("poll_timeout_ms", static_cast<int64_t>(config_.poll_timeout_ms))
      .Info();
  return {};
}

void IoReactor::Stop() {
  // Serialise against Start() and any concurrent Stop(). See start_stop_mutex_
  // commentary in the header for the race this guards.
  //
  // The event-loop thread MUST NOT take start_stop_mutex_ — Stop() joins it
  // while holding the lock. EventLoop only acquires mux_lifecycle_ (shared),
  // which is consistent with the global ordering
  // start_stop_mutex_ -> mux_lifecycle_ -> connections_mutex_.
  //
  // When this reactor is owned by a TcpServer, the
  // owner MUST shut down `thread_pool_` AFTER reactor_->Stop() returns. The
  // reactor's close_callback_ may capture pointers (`accept_ptr`,
  // `close_stats_ptr`) that point at TcpServer-owned objects; drain tasks
  // queued on the pool may still be executing those callbacks at the moment
  // Stop() runs. If the pool were torn down before the reactor, the callback
  // bodies would race their captured-pointer destruction; if the pool were
  // torn down before connections_.clear() but after the reactor, in-flight
  // tasks would observe a half-cleared connection map. The current order
  // (TcpServer::Stop) is:
  //   reactor_->Stop()  // joins event loop + clears connection map
  //   acceptor_->Stop()
  //   thread_pool_->Shutdown()  // joins drain tasks last
  // Any caller that owns this reactor MUST follow the same order.
  std::lock_guard<std::mutex> lock(start_stop_mutex_);

  if (!running_.exchange(false, std::memory_order_acq_rel)) {
    // Never started, or already stopped.
    if (event_loop_thread_.joinable()) {
      event_loop_thread_.join();
    }
    return;
  }

  // Kick the event-loop thread out of any in-progress Poll() so Stop()
  // doesn't have to wait up to `poll_timeout_ms` (default 100ms, but
  // operators can configure it as high as several seconds) for the loop to
  // observe `running_=false`. The Wake() failure path is logged but not
  // fatal: the worst case is the prior behaviour of waiting for the timeout
  // to elapse. Wake() takes the shared mux_lifecycle_ lock to read mux_;
  // since we hold start_stop_mutex_ but not mux_lifecycle_, lock ordering
  // (start_stop_mutex_ -> mux_lifecycle_) is preserved.
  {
    std::shared_lock<std::shared_mutex> mux_lock(mux_lifecycle_);
    if (mux_) {
      // Wake() itself builds a text when it fails; the join below must be reached all the same.
      mygram::utils::LogOrDrop([this] {
        if (auto wake_result = mux_->Wake(); !wake_result) {
          mygram::utils::StructuredLog()
              .Event("reactor_stop_wake_failed")
              .FieldError(wake_result.error())
              .Field("note", "falling back to poll-timeout-bounded shutdown")
              .Warn();
        }
      });
    }
  }

  if (event_loop_thread_.joinable()) {
    event_loop_thread_.join();
  }

  if (stop_before_mux_exclusive_hook_for_test_) {
    stop_before_mux_exclusive_hook_for_test_();
  }
  decltype(connections_) closed;
  {
    // Wait for every in-flight Register to finish its Add + map publication
    // before clearing the map. Lock order remains mux_lifecycle_ ->
    // connections_mutex_. Clearing before this exclusive acquisition lets a
    // Register holding the shared mux lock publish after the clear.
    std::unique_lock<std::shared_mutex> mux_lock(mux_lifecycle_);

    // Drop all registered connections. Drain tasks that still hold a
    // shared_ptr copy will keep their connection alive until they finish.
    // They are swapped out, which allocates nothing, so the close callback can
    // run once per connection after all reactor locks have been released.
    std::unique_lock<std::shared_mutex> conn_lock(connections_mutex_);
    closed.swap(connections_);
    for (auto& [fd, entry] : closed) {
      entry.connection.reset();
    }
    connection_fds_by_token_.clear();
    mux_.reset();
  }

  if (close_callback_) {
    for (const auto& [fd, entry] : closed) {
      close_callback_(fd);
    }
  }

  mygram::utils::LogOrDrop([] { mygram::utils::StructuredLog().Event("reactor_stopped").Info(); });
}

Expected<void, Error> IoReactor::Register(std::shared_ptr<ReactorConnection> conn) {
  // Multiplexer registration happens BEFORE map insertion. This ensures that
  // any concurrent Lookup(fd) only sees the connection after it is fully
  // observable to the multiplexer. Reverse order would expose a window where
  // Lookup returns a connection whose fd is not yet in the kernel poll set,
  // which is harmless in this codepath today (DispatchEvent only calls
  // Lookup when the kernel reports a ready event, and the kernel cannot
  // report events for a fd that is not registered yet) but fragile against
  // future changes. As a side benefit, this order eliminates the rollback
  // path that the previous implementation needed: if mux_->Add fails, the
  // map is never touched, so there is nothing to clean up.
  if (!conn) {
    return MakeUnexpected(MakeError(ErrorCode::kInvalidArgument, "Register called with null connection"));
  }

  const int fd = conn->Fd();
  if (fd < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kInvalidArgument, "Register called with negative fd"));
  }

  // Put the socket in non-blocking mode before handing it to the event loop.
  // Without this, a recv() inside OnReadable would block the entire reactor.
  // This is done outside any reactor lock because fcntl(2) is independent of
  // reactor state.
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkSocketCreationFailed,
                                    std::string("fcntl(F_GETFL) failed: ") + std::strerror(errno)));
  }
  if ((flags & O_NONBLOCK) == 0) {
    if (::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kNetworkSocketCreationFailed,
                                      std::string("fcntl(F_SETFL, O_NONBLOCK) failed: ") + std::strerror(errno)));
    }
  }

  // Acquire mux_lifecycle_ (shared) FIRST and perform every reactor-state
  // mutation — running_ check, mux_->Add, connections_ insert — inside this
  // critical section. Stop() takes mux_lifecycle_ exclusively before clearing
  // connections_, so publication and teardown are strictly ordered.
  //
  // Lock ordering: mux_lifecycle_ (shared) -> connections_mutex_ (unique).
  std::shared_lock<std::shared_mutex> mux_lock(mux_lifecycle_);

  if (!running_.load(std::memory_order_acquire) || !mux_) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkServerNotStarted, "IoReactor::Register before Start"));
  }

  // Pre-check for a duplicate fd under the connections_ lock. We have
  // to do this before mux_->Add to keep the failure path side-effect free
  // (otherwise we'd Add then immediately Remove on duplicate detection).
  {
    std::shared_lock<std::shared_mutex> conn_lock(connections_mutex_);
    if (connections_.count(fd) != 0U) {
      return MakeUnexpected(MakeError(ErrorCode::kInternalError, "IoReactor::Register duplicate fd"));
    }
  }

  // Register with the multiplexer. On failure return immediately
  // without ever touching the connections_ map.
  reactor::RegistrationToken registration_token = next_registration_token_.fetch_add(1, std::memory_order_relaxed);
  while (registration_token == reactor::kInvalidRegistrationToken) {
    registration_token = next_registration_token_.fetch_add(1, std::memory_order_relaxed);
  }
  auto add_result = mux_->Add(fd, reactor::event::kReadable, registration_token);
  if (!add_result) {
    return MakeUnexpected(add_result.error());
  }

  if (register_after_add_hook_for_test_) {
    register_after_add_hook_for_test_();
  }

  // Publish into connections_. A concurrent Register may have won since the
  // pre-check; if so, undo the Add so the kernel poll set stays clean.
  {
    std::unique_lock<std::shared_mutex> conn_lock(connections_mutex_);
    ConnectionEntry connection_entry{};
    connection_entry.connection = conn;
    connection_entry.interest = reactor::event::kReadable;
    connection_entry.registration_token = registration_token;
    bool inserted = false;
    try {
      connection_fds_by_token_.emplace(registration_token, fd);
      inserted = connections_.emplace(fd, std::move(connection_entry)).second;
    } catch (...) {
      connection_fds_by_token_.erase(registration_token);
      (void)mux_->Remove(fd);
      throw;
    }
    if (!inserted) {
      connection_fds_by_token_.erase(registration_token);
      // Lost the race against a concurrent Register with the same fd. Pull
      // our entry back out of the multiplexer to avoid leaking interest.
      // Rollback failure is not itself fatal — the duplicate-fd error is
      // still returned to the caller — but a kernel-level inconsistency
      // (interest record leaked, the fd is closed but the multiplexer
      // still has it armed) must be visible to operators so they can
      // correlate it with later kqueue/epoll syscall failures. Logging at
      // Error matches the severity of the kernel-state divergence.
      conn_lock.unlock();
      auto remove_result = mux_->Remove(fd);
      if (!remove_result) {
        mygram::utils::StructuredLog()
            .Event("reactor_register_rollback_remove_failed")
            .Field("fd", static_cast<int64_t>(fd))
            .FieldError(remove_result.error())
            .Field("note", "duplicate-fd rollback could not unregister mux interest; kernel poll set may be stale")
            .Error();
      }
      return MakeUnexpected(MakeError(ErrorCode::kInternalError, "IoReactor::Register duplicate fd (race)"));
    }
  }

  return {};
}

void IoReactor::Unregister(int fd, const ReactorConnection* owner) {
  // Remove from the multiplexer first so the event loop stops reporting
  // events for this fd, then drop the shared_ptr from the map. Drain tasks
  // that captured a copy keep the ReactorConnection alive until they
  // finish, and only then does the destructor close(2) the socket.
  bool was_registered = false;
  {
    std::shared_lock<std::shared_mutex> mux_lock(mux_lifecycle_);
    std::unique_lock<std::shared_mutex> lock(connections_mutex_);
    auto it = connections_.find(fd);
    if (it == connections_.end() || (owner != nullptr && it->second.connection.get() != owner)) {
      return;
    }
    if (mux_) {
      (void)mux_->Remove(fd);
    }
    connection_fds_by_token_.erase(it->second.registration_token);
    connections_.erase(it);
    was_registered = true;
  }
  // Close callback runs outside all locks so callers cannot deadlock the
  // reactor by taking their own mutexes inside the callback.
  if (was_registered && close_callback_) {
    close_callback_(fd);
  }
}

void IoReactor::SetCloseCallback(std::function<void(int)> cb) {
  close_callback_ = std::move(cb);
}

void IoReactor::SetMultiplexerFactoryForTest(MultiplexerFactory f) {
  mux_factory_ = std::move(f);
}

void IoReactor::SetRegisterAfterAddHookForTest(std::function<void()> hook) {
  register_after_add_hook_for_test_ = std::move(hook);
}

void IoReactor::SetStopBeforeMuxExclusiveHookForTest(std::function<void()> hook) {
  stop_before_mux_exclusive_hook_for_test_ = std::move(hook);
}

Expected<void, Error> IoReactor::ArmWrite(int fd, const ReactorConnection* owner) {
  return SetInterestBit(fd, owner, reactor::event::kWritable, true);
}

Expected<void, Error> IoReactor::DisarmWrite(int fd, const ReactorConnection* owner) {
  return SetInterestBit(fd, owner, reactor::event::kWritable, false);
}

Expected<void, Error> IoReactor::SetReadEnabled(int fd, const ReactorConnection* owner, bool enabled) {
  return SetInterestBit(fd, owner, reactor::event::kReadable, enabled);
}

Expected<void, Error> IoReactor::SetInterestBit(int fd, const ReactorConnection* owner, uint8_t bit, bool enabled) {
  std::shared_lock<std::shared_mutex> mux_lock(mux_lifecycle_);
  if (!mux_) {
    return MakeUnexpected(MakeError(ErrorCode::kNetworkServerNotStarted, "interest update while reactor stopped"));
  }
  std::unique_lock<std::shared_mutex> conn_lock(connections_mutex_);
  auto it = connections_.find(fd);
  if (it == connections_.end() || (owner != nullptr && it->second.connection.get() != owner)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kNetworkReactorModifyFailed, "interest update rejected for stale or unknown connection"));
  }
  const uint8_t next_interest = enabled ? static_cast<uint8_t>(it->second.interest | bit)
                                        : static_cast<uint8_t>(it->second.interest & static_cast<uint8_t>(~bit));
  if (next_interest == it->second.interest) {
    return {};
  }
  auto modify_result = mux_->Modify(fd, next_interest, it->second.registration_token);
  if (!modify_result) {
    return MakeUnexpected(modify_result.error());
  }
  it->second.interest = next_interest;
  return {};
}

size_t IoReactor::ConnectionCount() const {
  std::shared_lock<std::shared_mutex> lock(connections_mutex_);
  return connections_.size();
}

const char* IoReactor::BackendName() const {
  std::shared_lock<std::shared_mutex> lock(mux_lifecycle_);
  return mux_ ? mux_->Name() : "unavailable";
}

std::shared_ptr<ReactorConnection> IoReactor::Lookup(int fd, reactor::RegistrationToken registration_token) const {
  std::shared_lock<std::shared_mutex> lock(connections_mutex_);
  auto token_it = connection_fds_by_token_.find(registration_token);
  if (token_it == connection_fds_by_token_.end() || token_it->second != fd) {
    return nullptr;
  }
  auto it = connections_.find(fd);
  if (it == connections_.end() || it->second.registration_token != registration_token) {
    return nullptr;
  }
  return it->second.connection;
}

void IoReactor::EventLoop(std::vector<reactor::ReadyEvent>& ready) {
  while (running_.load(std::memory_order_acquire)) {
    // Readiness is level-triggered, so events lost to an exception are reported again.
    try {
      RunLoopIteration(ready);
    } catch (const std::exception& error) {
      LogLoopException(error.what());
    } catch (...) {
      LogLoopException("unknown exception");
    }
  }
}

void IoReactor::RunLoopIteration(std::vector<reactor::ReadyEvent>& ready) {
  Expected<void, Error> poll_result;
  {
    // Hold the mux mutex for the duration of Poll so that concurrent
    // Add/Modify/Remove calls do not race with the backend's internal
    // state. The shared EventMultiplexer contract is single-threaded.
    std::shared_lock<std::shared_mutex> mux_lock(mux_lifecycle_);
    if (!mux_) {
      return;
    }
    poll_result = mux_->Poll(config_.poll_timeout_ms, ready);
  }
  if (!poll_result) {
    // Promoted from Warn to Error: a poll syscall failure indicates a real
    // I/O multiplexer fault that should raise operator alerts; the reactor
    // continues but events may be dropped until the next successful poll.
    mygram::utils::StructuredLog().Event("reactor_poll_failed").FieldError(poll_result.error()).Error();
    return;
  }
  for (const auto& ev : ready) {
    DispatchEvent(ev);
  }

  // Reap idle connections at most once per `reaper_interval_sec`. Running
  // in-loop avoids spawning a dedicated reaper thread; the cost is one
  // shared-lock acquisition per interval over connections_, which is
  // negligible compared to Poll itself.
  if ((config_.idle_timeout_sec > 0 || config_.initial_read_timeout_sec > 0) && config_.reaper_interval_sec > 0) {
    const auto now = std::chrono::steady_clock::now();
    if (now - last_reaper_run_ >= std::chrono::seconds(config_.reaper_interval_sec)) {
      last_reaper_run_ = now;
      ReapIdleConnections();
    }
  }
}

void IoReactor::ReapIdleConnections() {
  // Snapshot the candidate fds under a shared lock so we don't hold the
  // mutex across Unregister(), which itself acquires both mux_lifecycle_
  // (shared) and connections_mutex_ (unique). Holding the shared lock here
  // and then upgrading to unique inside Unregister would deadlock.
  const auto now = std::chrono::steady_clock::now();
  const auto idle_deadline = std::chrono::seconds(config_.idle_timeout_sec);
  const auto initial_read_deadline = std::chrono::seconds(config_.initial_read_timeout_sec);
  struct ReapCandidate {
    int fd;
    std::shared_ptr<ReactorConnection> connection;
    std::chrono::seconds age;
    const char* reason;
    int timeout_sec;
  };
  std::vector<ReapCandidate> to_close;
  {
    std::shared_lock<std::shared_mutex> lock(connections_mutex_);
    to_close.reserve(connections_.size());
    for (const auto& [fd, entry] : connections_) {
      const auto& conn = entry.connection;
      if (!conn) {
        continue;
      }
      if (config_.initial_read_timeout_sec > 0 && !conn->HasReceivedFrame()) {
        const auto initial_age = now - conn->CreatedAt();
        if (initial_age >= initial_read_deadline) {
          to_close.push_back({fd, conn, std::chrono::duration_cast<std::chrono::seconds>(initial_age),
                              "initial_read_timeout", config_.initial_read_timeout_sec});
          continue;
        }
      }
      if (config_.idle_timeout_sec > 0) {
        // A dispatched command may legitimately run longer than the socket
        // idle timeout (for example, DUMP LOAD or OPTIMIZE). The worker owns
        // drain_scheduled_ from frame admission until its response is queued,
        // so it is the authoritative indication that the connection is busy.
        if (conn->HasInFlightRequest()) {
          continue;
        }
        const auto idle_for = now - conn->LastActive();
        if (idle_for >= idle_deadline) {
          to_close.push_back({fd, conn, std::chrono::duration_cast<std::chrono::seconds>(idle_for), "idle_timeout",
                              config_.idle_timeout_sec});
        }
      }
    }
  }

  for (const auto& candidate : to_close) {
    mygram::utils::StructuredLog()
        .Event("connection_reaped")
        .Field("fd", static_cast<int64_t>(candidate.fd))
        .Field("reason", candidate.reason)
        .Field("age_seconds", static_cast<int64_t>(candidate.age.count()))
        .Field("timeout_sec", static_cast<int64_t>(candidate.timeout_sec))
        .Info();
    Unregister(candidate.fd, candidate.connection.get());
  }
}

void IoReactor::DispatchEvent(const reactor::ReadyEvent& ev) {
  auto conn = Lookup(ev.fd, ev.registration_token);
  if (!conn) {
    // Stale event (connection was unregistered between Poll and dispatch).
    return;
  }

  bool keep = true;
  try {
    // Hard error events short-circuit straight to OnError: the socket is no
    // longer usable for either read or write.
    if ((ev.events & reactor::event::kError) != 0) {
      keep = conn->OnError();
    } else {
      // Hangup alone (EV_EOF on kqueue / EPOLLRDHUP on epoll) means the peer
      // half-closed the write side of its socket. The *read* side of the
      // server->client direction is still open, and the kernel may still have
      // buffered payload bytes waiting to be drained. Fall through into
      // OnReadable: its recv()==0 path sets read_eof_, finishes processing
      // any pending frames, flushes the response via the drain task, and
      // only then unregisters. Treating kHangup as a fatal error here causes
      // the server to drop half-closed clients' responses on the floor.
      if ((ev.events & (reactor::event::kReadable | reactor::event::kHangup)) != 0 && keep && !conn->HasReadEof()) {
        keep = conn->OnReadable();
      }
      if ((ev.events & reactor::event::kWritable) != 0 && keep) {
        keep = conn->OnWritable();
      }
    }
  } catch (const std::exception& error) {
    // The frames read so far may be half queued, so the connection cannot go on.
    LogLoopException(error.what());
    keep = conn->OnError();
  }

  if (!keep) {
    Unregister(ev.fd, conn.get());
  }
}

}  // namespace mygramdb::server
