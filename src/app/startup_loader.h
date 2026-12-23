/**
 * @file startup_loader.h
 * @brief Restores the startup dump, then loads every uninitialized table, after the server listens
 *
 * Tables the optional dump restore leaves uninitialized are loaded one SYNC at a time.
 * The loader starts each table's SYNC with SyncOrigin::kStartupLoader and
 * waits for that run's outcome on its own condition variable; it never waits
 * inside the SYNC manager. Outcomes of operator-started runs only wake it so
 * it can re-check whether the table was initialized meanwhile.
 *
 * A failure after the snapshot SELECT was sent costs one unit of the table's
 * budget; the table is abandoned when the budget runs out, on a permanent
 * error, or when an operator stops the run. Abandoned tables stay
 * uninitialized until an operator SYNC or DUMP LOAD fills them.
 *
 * Thread safety: OnSyncOutcome, Phase and RequestStop may be called from any
 * thread at any time in the object's lifetime, including before Start and
 * after Join.
 */

#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "server/server_types.h"
#include "server/sync_outcome.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::app {

inline constexpr std::chrono::milliseconds kStartupLoadInitialBackoff{5000};
inline constexpr std::chrono::milliseconds kStartupLoadMaxBackoff{300000};
/// Failures after the snapshot SELECT was sent that abandon a table.
inline constexpr int kStartupLoadCostlyFailureBudget = 5;
inline constexpr std::chrono::milliseconds kStartupLoadBusyRetryInterval{1000};
inline constexpr std::chrono::milliseconds kStartupLoadResourceRetryInterval{5000};

/// Backoff before retry @p consecutive_failures (1-based): min(300 s, 5 s * 2^(n-1)).
[[nodiscard]] std::chrono::milliseconds StartupLoadBackoff(int consecutive_failures);

/// Failure codes the loader retries: transient source errors and 4011.
[[nodiscard]] bool IsRetryableLoadFailure(mygram::utils::ErrorCode code);

/// Everything the loader calls; tests pass fakes.
struct StartupLoaderDeps {
  /// Required. Start a SYNC of @p table with SyncOrigin::kStartupLoader.
  std::function<mygram::utils::Expected<void, mygram::utils::Error>(const std::string& table)> start_sync;
  /// Required. Whether @p table already has initial data.
  std::function<bool(const std::string& table)> is_table_initialized;
  /// Optional. Restore the startup dump until @p cancelled turns true; returns false when the loader must end.
  std::function<bool(const std::function<bool()>& cancelled)> restore_dump;
  /// Timed wait; returns false once stop is requested. Empty: the loader's own condition variable.
  std::function<bool(std::chrono::milliseconds)> wait;
};

class StartupLoader {
 public:
  /// @param tables Qualified table names in load order; empty when no startup load runs.
  StartupLoader(std::vector<std::string> tables, StartupLoaderDeps deps);
  ~StartupLoader();

  StartupLoader(const StartupLoader&) = delete;
  StartupLoader& operator=(const StartupLoader&) = delete;
  StartupLoader(StartupLoader&&) = delete;
  StartupLoader& operator=(StartupLoader&&) = delete;

  /// Spawn the loader thread. No-op when there are no tables.
  void Start();
  /// Ask the thread to finish; does not block.
  void RequestStop();
  /// Wait for the thread to finish; never called from the loader thread.
  void Join();

  /// SYNC outcome observer: queues the loader's own outcomes, only wakes for the rest; ignored before Start.
  void OnSyncOutcome(const server::SyncOutcome& outcome);

  /// Phase derived now: kRestoringDump first, then kNeedsOperator > kRetryWait > kInProgress; kNotStarted while
  /// inactive.
  [[nodiscard]] server::InitialLoadPhase Phase() const;

 private:
  void Run();
  [[nodiscard]] bool StopRequested() const;
  /// Load one table; returns false when the loader must end.
  bool LoadTable(const std::string& table);
  /// Wait @p duration, ending early once @p table is initialized; false once stop is requested.
  bool WaitFor(std::chrono::milliseconds duration, const std::string& table);
  /// Block until the loader's own outcome arrives; false once stop is requested.
  bool AwaitOwnOutcome(server::SyncOutcome& outcome);
  void Abandon(const std::string& table, const mygram::utils::Error& error, int budget_used);
  void SetPhase(server::InitialLoadPhase phase);

  const std::vector<std::string> tables_;
  StartupLoaderDeps deps_;

  mutable std::mutex mutex_;
  std::condition_variable cv_;
  bool started_ = false;
  bool stop_requested_ = false;
  uint64_t wake_generation_ = 0;
  std::deque<server::SyncOutcome> own_outcomes_;
  server::InitialLoadPhase phase_ = server::InitialLoadPhase::kInProgress;
  std::vector<std::string> abandoned_;
  std::chrono::steady_clock::time_point last_resource_warning_;
  std::thread thread_;
};

}  // namespace mygramdb::app
