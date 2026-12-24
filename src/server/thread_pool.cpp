/**
 * @file thread_pool.cpp
 * @brief Thread pool implementation
 */

#include "thread_pool.h"

#include <chrono>
#include <sstream>

#include "utils/fd_guard.h"
#include "utils/log_or_drop.h"
#include "utils/structured_log.h"

namespace mygramdb::server {

namespace {

constexpr unsigned int kFallbackCpuCount = 4;  ///< Fallback when runtime can't detect core count

void LogShutdown(const char* type, const char* status) {
  if (!mygram::utils::IsDebugLogEnabled()) {
    return;
  }
  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog().Event("thread_pool_shutdown").Field("type", type).Field("status", status).Debug();
  });
}

/// Log an exception a task let out. Out of memory is the likely cause, so the line may be lost.
void LogTaskException(const char* what) {
  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog log;
    if (what != nullptr) {
      log.Event("worker_thread_exception").Field("error", what);
    } else {
      std::ostringstream tid;
      tid << std::this_thread::get_id();
      log.Event("worker_thread_unknown_exception").Field("thread_id", tid.str());
    }
    log.Error();
  });
}

}  // namespace

ThreadPool::ThreadPool(size_t num_threads, size_t queue_size, WorkerThreadFactory worker_thread_factory,
                       TaskDequeuedHook task_dequeued_hook)
    : max_queue_size_(queue_size), task_dequeued_hook_(std::move(task_dequeued_hook)) {
  // Auto-size the pool when not specified.
  //
  // Under the reactor I/O model, persistent client connections do NOT pin
  // worker threads — they live in the reactor's connection map and only
  // consume a worker briefly (via a drain task) when a complete command
  // frame arrives. Consequently the worker count no longer has to scale with
  // the concurrent-connection count; scaling by CPU count is sufficient.
  //
  // The floor of 4 keeps small VMs and containers responsive even when
  // `hardware_concurrency()` reports a very small value (e.g. 1-2 cores) and
  // gives the reactor somewhere to land burst dispatch tasks.
  if (num_threads == 0) {
    unsigned hw = std::thread::hardware_concurrency();
    if (hw == 0) {
      hw = kFallbackCpuCount;  // Fallback when the runtime can't detect core count
    }
    constexpr size_t kMinAutoWorkers = 4;
    constexpr size_t kAutoWorkerCpuMultiplier = 2;
    num_threads = std::max<size_t>(static_cast<size_t>(hw) * kAutoWorkerCpuMultiplier, kMinAutoWorkers);
  }

  mygram::utils::StructuredLog()
      .Event("thread_pool_created")
      .Field("workers", static_cast<uint64_t>(num_threads))
      .Field("queue_size", queue_size == 0 ? "unbounded" : std::to_string(queue_size))
      .Debug();

  if (!worker_thread_factory) {
    worker_thread_factory = [](std::function<void()> worker) { return std::thread(std::move(worker)); };
  }

  // Start worker threads. If creation fails partway through, stop and join
  // the workers that already started before propagating the original failure.
  workers_.reserve(num_threads);
  try {
    for (size_t i = 0; i < num_threads; ++i) {
      workers_.emplace_back(worker_thread_factory([this] { WorkerThread(); }));
    }
  } catch (...) {
    {
      std::lock_guard<std::mutex> lock(queue_mutex_);
      shutdown_ = true;
    }
    condition_.notify_all();
    JoinWorkers();
    throw;
  }
}

ThreadPool::~ThreadPool() {
  Shutdown();
}

bool ThreadPool::Submit(Task task) {
  {
    std::unique_lock<std::mutex> lock(queue_mutex_);

    // Check if shutting down
    if (shutdown_) {
      return false;
    }

    // Check queue size limit
    if (max_queue_size_ > 0 && tasks_.size() >= max_queue_size_) {
      return false;  // Queue is full
    }

    // Add task to queue
    tasks_.push(std::move(task));
  }

  // Notify one worker
  condition_.notify_one();
  return true;
}

size_t ThreadPool::GetQueueSize() const {
  std::scoped_lock lock(queue_mutex_);
  return tasks_.size();
}

void ThreadPool::Shutdown(bool graceful, uint32_t timeout_ms) {
  size_t pending_tasks = 0;

  {
    std::scoped_lock lock(queue_mutex_);
    if (shutdown_) {
      return;  // Already shutting down
    }

    pending_tasks = tasks_.size();

    // If not graceful, clear pending tasks
    if (!graceful && pending_tasks > 0) {
      mygram::utils::LogOrDrop([&] {
        mygram::utils::StructuredLog()
            .Event("thread_pool_non_graceful_shutdown")
            .Field("pending_tasks", static_cast<uint64_t>(pending_tasks))
            .Warn();
      });
      tasks_ = {};
    }

    shutdown_ = true;
  }

  // Wake up all workers (and any idle-cv waiter, since shutdown_ is observed
  // by the wait predicate as a wake-up condition for non-graceful paths).
  condition_.notify_all();
  NotifyIdleObservers();

  if (!graceful || pending_tasks == 0) {
    JoinWorkers();
    LogShutdown(graceful ? "graceful" : "immediate", graceful ? "no_pending_tasks" : "non_graceful");
    return;
  }

  mygram::utils::LogOrDrop([&] {
    mygram::utils::StructuredLog()
        .Event("thread_pool_graceful_shutdown")
        .Field("pending_tasks", static_cast<uint64_t>(pending_tasks))
        .Info();
  });

  bool drained = true;
  if (timeout_ms > 0) {
    // idle_cv_mutex_ is never acquired while queue_mutex_ is held.
    std::unique_lock<std::mutex> idle_lock(idle_cv_mutex_);
    drained = idle_cv_.wait_for(idle_lock, std::chrono::milliseconds(timeout_ms),
                                [this] { return GetQueueSize() == 0 && active_workers_.load() == 0; });
  }

  if (!drained) {
    // Running tasks may finish, but unstarted work must not extend shutdown.
    const auto active_workers = active_workers_.load();
    size_t remaining_tasks = 0;
    {
      std::scoped_lock lock(queue_mutex_);
      remaining_tasks = tasks_.size();
      tasks_ = {};
    }
    mygram::utils::LogOrDrop([&] {
      mygram::utils::StructuredLog()
          .Event("thread_pool_shutdown_timeout")
          .Field("timeout_ms", static_cast<uint64_t>(timeout_ms))
          .Field("remaining_tasks", static_cast<uint64_t>(remaining_tasks))
          .Field("active_workers", static_cast<uint64_t>(active_workers))
          .Field("action", remaining_tasks > 0 ? "discarded_pending_tasks" : "waiting_for_active_tasks")
          .Warn();
    });
  }

  JoinWorkers();
  if (drained) {
    LogShutdown("graceful", "all_tasks_completed");
  }
}

void ThreadPool::JoinWorkers() {
  for (auto& worker : workers_) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}

void ThreadPool::WorkerThread() {
  while (true) {
    Task task;
    size_t active_workers_after_dequeue = 0;

    {
      std::unique_lock<std::mutex> lock(queue_mutex_);

      // Wait for task or shutdown
      condition_.wait(lock, [this] { return shutdown_ || !tasks_.empty(); });

      // Exit if shutting down and no more tasks
      if (shutdown_ && tasks_.empty()) {
        return;
      }

      // Get next task. The wait predicate plus shutdown/empty check above
      // guarantee a task is available here.
      task = std::move(tasks_.front());
      tasks_.pop();
      active_workers_after_dequeue = active_workers_.fetch_add(1, std::memory_order_relaxed) + 1;
    }

    // Execute task (outside lock)
    // RAII guard to ensure active_workers_ is properly managed
    // even if task() throws an exception that escapes the catch blocks.
    // After the decrement, also notify any Shutdown() waiter so it can wake
    // promptly when the pool fully drains, instead of relying on a polling
    // sleep.
    mygram::utils::ScopeGuard worker_guard([this]() {
      active_workers_.fetch_sub(1, std::memory_order_relaxed);
      // Cheap check: only signal when we're plausibly idle. The waiter
      // re-checks the predicate under idle_cv_mutex_, so spurious wakeups
      // are safe; we just want to avoid the syscall on every task.
      if (active_workers_.load() == 0) {
        NotifyIdleObservers();
      }
    });

    try {
      if (task_dequeued_hook_) {
        task_dequeued_hook_(active_workers_after_dequeue);
      }
      task();
    } catch (const std::exception& e) {
      LogTaskException(e.what());
    } catch (...) {
      LogTaskException(nullptr);
    }
    // Note: worker_guard will automatically decrement active_workers_ and
    // call NotifyIdleObservers() if the pool is now idle.
  }
}

void ThreadPool::NotifyIdleObservers() {
  // Briefly take idle_cv_mutex_ to avoid the lost-wakeup race where the
  // waiter has just evaluated the predicate but not yet entered wait_for.
  // Holding the lock around notify_all() is the standard pattern.
  std::lock_guard<std::mutex> lock(idle_cv_mutex_);
  idle_cv_.notify_all();
}

}  // namespace mygramdb::server
