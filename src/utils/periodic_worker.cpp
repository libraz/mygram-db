/**
 * @file periodic_worker.cpp
 * @brief Implementation of PeriodicWorker.
 */

#include "utils/periodic_worker.h"

#include <exception>
#include <utility>

#include "utils/log_or_drop.h"
#include "utils/structured_log.h"

namespace mygramdb::utils {

namespace {

/// Logs a failed run of the task; out of memory is a likely cause.
void LogTaskFailure(const std::string& name, const char* what) noexcept {
  LogOrDrop(
      [&]() { StructuredLog().Event("periodic_worker_task_failed").Field("name", name).Field("error", what).Warn(); });
}

}  // namespace

PeriodicWorker::PeriodicWorker(std::string name) : name_(std::move(name)) {}

PeriodicWorker::~PeriodicWorker() {
  Stop();
}

Expected<void, Error> PeriodicWorker::Start(Task task, std::chrono::milliseconds interval) {
  if (running_.load(std::memory_order_acquire)) {
    auto error = MakeError(ErrorCode::kNetworkAlreadyRunning, "PeriodicWorker '" + name_ + "' already running");
    StructuredLog()
        .Event("periodic_worker_start_failed")
        .Field("name", name_)
        .Field("error", error.to_string())
        .Error();
    return MakeUnexpected(error);
  }
  if (interval.count() <= 0) {
    auto error = MakeError(ErrorCode::kInvalidArgument, "PeriodicWorker '" + name_ + "' interval must be > 0; got " +
                                                            std::to_string(interval.count()) + " ms");
    StructuredLog()
        .Event("periodic_worker_start_failed")
        .Field("name", name_)
        .Field("error", error.to_string())
        .Error();
    return MakeUnexpected(error);
  }
  if (!task) {
    auto error = MakeError(ErrorCode::kInvalidArgument, "PeriodicWorker '" + name_ + "' task must not be empty");
    StructuredLog()
        .Event("periodic_worker_start_failed")
        .Field("name", name_)
        .Field("error", error.to_string())
        .Error();
    return MakeUnexpected(error);
  }

  task_ = std::move(task);
  interval_ = interval;
  should_stop_.store(false, std::memory_order_release);

  // Spawn last so the thread observes a fully-initialized worker. The
  // thread constructor synchronizes-with the new thread's first action,
  // so any writes above (task_, interval_, atomics) happen-before the
  // thread reads them. running_ is published only once the thread exists,
  // so a failed spawn cannot leave a worker that reports itself running.
  try {
    thread_ = std::thread(&PeriodicWorker::Loop, this);
  } catch (const std::exception& e) {
    task_ = nullptr;
    auto error =
        MakeError(ErrorCode::kInternalError, "PeriodicWorker '" + name_ + "' failed to start its thread: " + e.what());
    StructuredLog().Event("periodic_worker_start_failed").Field("name", name_).FieldError(error).Error();
    return MakeUnexpected(error);
  }
  running_.store(true, std::memory_order_release);

  // Thrown from here, the caller would see a failed start of a worker that runs.
  if (IsDebugLogEnabled()) {
    LogOrDrop([&]() {
      StructuredLog()
          .Event("periodic_worker_started")
          .Field("name", name_)
          .Field("interval_ms", static_cast<uint64_t>(interval.count()))
          .Debug();
    });
  }
  return {};
}

void PeriodicWorker::Stop() noexcept {
  // compare_exchange ensures only one Stop() call performs the join
  // sequence; concurrent Stop() calls (from dtor + explicit Stop) are
  // serialized into a single shutdown.
  bool expected = true;
  if (!running_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
    return;
  }

  // Hold mutex_ briefly to publish should_stop_ before notify so a
  // worker currently checking the predicate cannot miss the wake.
  {
    std::lock_guard<std::mutex> lock(mutex_);
    should_stop_.store(true, std::memory_order_release);
  }
  cv_.notify_all();

  if (thread_.joinable()) {
    thread_.join();
  }

  // Clear the task to drop any captured shared state (e.g. shared_ptrs)
  // so the worker does not hold them beyond Stop(). Safe to do here:
  // the worker thread has joined and no other thread reads task_.
  task_ = {};

  if (IsDebugLogEnabled()) {
    LogOrDrop([this]() { StructuredLog().Event("periodic_worker_stopped").Field("name", name_).Debug(); });
  }
}

void PeriodicWorker::Loop() {
  std::unique_lock<std::mutex> lock(mutex_);
  while (!should_stop_.load(std::memory_order_acquire)) {
    // wait_for releases mutex_ while sleeping; the predicate makes the
    // wait stop-aware so Stop() can preempt within microseconds of
    // notify_all() instead of holding the join for the full interval.
    cv_.wait_for(lock, interval_, [this] { return should_stop_.load(std::memory_order_acquire); });
    if (should_stop_.load(std::memory_order_acquire)) {
      break;
    }

    // Release mutex_ around the actual task so notify_all() from Stop()
    // can preempt promptly even if the task is long-running. The cv
    // mutex serves only to coordinate the wait; the task callback is
    // expected to manage its own locking.
    lock.unlock();
    // Re-check after releasing mutex_. The previous check above is inside
    // the lock, so Stop() cannot have set should_stop_ while we held the
    // mutex. The only race window is the few instructions between the
    // unlock above and this load — a Stop() that arrives in that window
    // will set should_stop_, then notify, and we observe it here. Without
    // this recheck, Stop() could fire between the unlock and the task_()
    // call, causing one extra task invocation after Stop() was requested.
    //
    // break after lock.unlock() is safe: unique_lock tracks ownership
    // state, so its destructor will not double-unlock.
    if (should_stop_.load(std::memory_order_acquire)) {
      break;
    }
    try {
      task_();
    } catch (const std::exception& ex) {
      // A throwing callback would otherwise call std::terminate via the
      // worker thread's stack unwind. Swallow + log so periodic work is
      // resilient to transient task failures (e.g. I/O errors during a
      // sweep). Operators can correlate via the named event.
      LogTaskFailure(name_, ex.what());
    } catch (...) {
      LogTaskFailure(name_, "unknown");
    }
    lock.lock();
  }
}

}  // namespace mygramdb::utils
