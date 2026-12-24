#include "app/startup_loader.h"

#include <algorithm>
#include <utility>

#ifdef USE_MYSQL
#include "mysql/connection.h"
#endif
#include "utils/structured_log.h"
#include "utils/writer_turn_mutex.h"

namespace mygramdb::app {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;
using server::InitialLoadPhase;
using server::SyncOrigin;
using server::SyncOutcome;
using server::SyncOutcomeKind;

namespace {
constexpr std::chrono::minutes kResourceWarningInterval{1};
}  // namespace

std::chrono::milliseconds StartupLoadBackoff(int consecutive_failures) {
  auto delay = kStartupLoadInitialBackoff;
  for (int i = 1; i < consecutive_failures && delay < kStartupLoadMaxBackoff; ++i) {
    delay *= 2;
  }
  return std::min(delay, kStartupLoadMaxBackoff);
}

bool IsRetryableLoadFailure(ErrorCode code) {
  if (code == ErrorCode::kSyncAlreadyInProgress) {
    return true;
  }
#ifdef USE_MYSQL
  return mysql::IsTransientSourceError(code);
#else
  return false;
#endif
}

StartupLoader::StartupLoader(std::vector<std::string> tables, StartupLoaderDeps deps)
    : tables_(std::move(tables)), deps_(std::move(deps)) {}

StartupLoader::~StartupLoader() {
  RequestStop();
  Join();
}

void StartupLoader::Start() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (started_ || tables_.empty()) {
    return;
  }
  started_ = true;
  if (deps_.restore_dump) {
    phase_ = InitialLoadPhase::kRestoringDump;
  }
  thread_ = std::thread([this]() { Run(); });
}

void StartupLoader::RequestStop() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stop_requested_ = true;
  }
  cv_.notify_all();
}

void StartupLoader::Join() {
  mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
  if (thread_.joinable()) {
    thread_.join();
  }
}

void StartupLoader::OnSyncOutcome(const SyncOutcome& outcome) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!started_) {
      return;
    }
    if (outcome.origin == SyncOrigin::kStartupLoader) {
      own_outcomes_.push_back(outcome);
    }
    ++wake_generation_;
  }
  cv_.notify_all();
}

InitialLoadPhase StartupLoader::Phase() const {
  std::vector<std::string> abandoned;
  InitialLoadPhase phase = InitialLoadPhase::kNotStarted;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!started_) {
      return InitialLoadPhase::kNotStarted;
    }
    abandoned = abandoned_;
    phase = phase_;
  }
  // Checked outside the lock: the tracker has its own.
  for (const auto& table : abandoned) {
    if (!deps_.is_table_initialized(table)) {
      return InitialLoadPhase::kNeedsOperator;
    }
  }
  return phase;
}

void StartupLoader::SetPhase(InitialLoadPhase phase) {
  std::lock_guard<std::mutex> lock(mutex_);
  phase_ = phase;
}

bool StartupLoader::StopRequested() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return stop_requested_;
}

void StartupLoader::Run() {
  if (deps_.restore_dump) {
    if (StopRequested() || !deps_.restore_dump([this]() { return StopRequested(); })) {
      return;
    }
  }
  for (const auto& table : tables_) {
    if (!LoadTable(table)) {
      return;
    }
  }
}

bool StartupLoader::LoadTable(const std::string& table) {
  int consecutive_failures = 0;
  int budget_used = 0;
  SetPhase(InitialLoadPhase::kInProgress);
  while (true) {
    if (StopRequested()) {
      return false;
    }
    if (deps_.is_table_initialized(table)) {
      return true;
    }

    auto started = deps_.start_sync(table);
    if (!started) {
      const ErrorCode code = started.error().code();
      switch (code) {
        case ErrorCode::kSyncAlreadyInProgress:
          if (!WaitFor(kStartupLoadBusyRetryInterval, table)) {
            return false;
          }
          continue;
        case ErrorCode::kSyncMemoryCritical:
        case ErrorCode::kSyncThreadCreationFailed: {
          SetPhase(InitialLoadPhase::kRetryWait);
          const auto now = std::chrono::steady_clock::now();
          bool warn = false;
          {
            std::lock_guard<std::mutex> lock(mutex_);
            if (last_resource_warning_ == std::chrono::steady_clock::time_point{} ||
                now - last_resource_warning_ >= kResourceWarningInterval) {
              last_resource_warning_ = now;
              warn = true;
            }
          }
          if (warn) {
            mygram::utils::StructuredLog()
                .Event("startup_load_start_refused")
                .Field("table", table)
                .FieldError(started.error())
                .Warn();
          }
          if (!WaitFor(kStartupLoadResourceRetryInterval, table)) {
            return false;
          }
          continue;
        }
        case ErrorCode::kServerShuttingDown:
          return false;
        default:
          // 4010 and any other refusal cannot change by retrying.
          Abandon(table, started.error(), budget_used);
          return true;
      }
    }

    SetPhase(InitialLoadPhase::kInProgress);
    SyncOutcome outcome;
    if (!AwaitOwnOutcome(outcome)) {
      return false;
    }

    switch (outcome.kind) {
      case SyncOutcomeKind::kCompleted:
        return true;
      case SyncOutcomeKind::kCancelledByShutdown:
        return false;
      case SyncOutcomeKind::kCancelledByOperator:
        Abandon(table, MakeError(ErrorCode::kCancelled, outcome.message), budget_used);
        return true;
      case SyncOutcomeKind::kFailed:
        break;
    }

    const auto failure = MakeError(outcome.code, outcome.message);
    if (!IsRetryableLoadFailure(outcome.code)) {
      Abandon(table, failure, budget_used);
      return true;
    }
    if (outcome.snapshot_query_sent && ++budget_used >= kStartupLoadCostlyFailureBudget) {
      Abandon(table, failure, budget_used);
      return true;
    }
    ++consecutive_failures;
    SetPhase(InitialLoadPhase::kRetryWait);
    const auto delay = StartupLoadBackoff(consecutive_failures);
    mygram::utils::StructuredLog()
        .Event("startup_load_retry_scheduled")
        .Field("table", table)
        .FieldError(failure)
        .Field("budget_used", static_cast<int64_t>(budget_used))
        .Field("delay_ms", static_cast<int64_t>(delay.count()))
        .Warn();
    if (!WaitFor(delay, table)) {
      return false;
    }
  }
}

bool StartupLoader::WaitFor(std::chrono::milliseconds duration, const std::string& table) {
  if (deps_.wait) {
    return deps_.wait(duration);
  }
  const auto deadline = std::chrono::steady_clock::now() + duration;
  std::unique_lock<std::mutex> lock(mutex_);
  while (!stop_requested_) {
    // Taken before the check, so an outcome landing during it ends the next wait at once.
    const uint64_t seen = wake_generation_;
    lock.unlock();
    const bool initialized = deps_.is_table_initialized(table);
    lock.lock();
    if (initialized) {
      return !stop_requested_;
    }
    if (!cv_.wait_until(lock, deadline, [&]() { return stop_requested_ || wake_generation_ != seen; })) {
      return true;
    }
  }
  return false;
}

bool StartupLoader::AwaitOwnOutcome(SyncOutcome& outcome) {
  std::unique_lock<std::mutex> lock(mutex_);
  cv_.wait(lock, [this]() { return stop_requested_ || !own_outcomes_.empty(); });
  if (own_outcomes_.empty()) {
    return false;
  }
  outcome = std::move(own_outcomes_.front());
  own_outcomes_.pop_front();
  return true;
}

void StartupLoader::Abandon(const std::string& table, const mygram::utils::Error& error, int budget_used) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    abandoned_.push_back(table);
  }
  mygram::utils::StructuredLog()
      .Event("startup_load_abandoned")
      .Field("table", table)
      .FieldError(error)
      .Field("budget_used", static_cast<int64_t>(budget_used))
      .Error();
}

}  // namespace mygramdb::app
