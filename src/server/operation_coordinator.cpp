#include "server/operation_coordinator.h"

#include <utility>

#include "utils/writer_turn_mutex.h"

namespace mygramdb::server {

void OperationCoordinator::Token::Release() {
  if (owner_ == nullptr) {
    return;
  }
  owner_->Release(generation_);
  owner_ = nullptr;
  generation_ = 0;
}

mygram::utils::Expected<OperationCoordinator::Token, mygram::utils::Error> OperationCoordinator::Acquire(
    LongOperation type, std::string_view action, std::string detail) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;
  std::lock_guard<std::mutex> lock(mutex_);
  const std::string refusal = "Cannot " + std::string(action);
  if (shutdown_blocked_) {
    const std::string target = detail.empty() ? "" : " for '" + detail + "'";
    return MakeUnexpected(MakeError(ErrorCode::kServerShuttingDown, refusal + target + ": server is shutting down"));
  }
  if (!active_.has_value()) {
    active_ = ActiveOperation{type, std::move(detail)};
    active_generation_ = next_generation_++;
    return Token(this, active_generation_);
  }
  const bool held_by_sync = active_->type == LongOperation::kSync;
  const auto code =
      held_by_sync || type == LongOperation::kSync ? ErrorCode::kSyncAlreadyInProgress : ErrorCode::kServerBusy;
  // The other commands word a running SYNC as SyncOperationManager::CheckNoSyncInProgress() does.
  if (held_by_sync && type != LongOperation::kSync && type != LongOperation::kReplicationStop) {
    return MakeUnexpected(MakeError(code, refusal + " while SYNC is in progress for tables: " + active_->detail));
  }
  const std::string holder = active_->detail.empty() ? "" : " (" + active_->detail + ")";
  return MakeUnexpected(MakeError(code, refusal + " while " + Name(active_->type) + holder + " is in progress"));
}

std::optional<OperationCoordinator::ActiveOperation> OperationCoordinator::GetActive() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return active_;
}

void OperationCoordinator::BlockNewOperationsForShutdown(std::atomic<bool>* shutdown_flag) {
  std::lock_guard<std::mutex> lock(mutex_);
  shutdown_blocked_ = true;
  if (shutdown_flag != nullptr) {
    shutdown_flag->store(true, std::memory_order_release);
  }
}

bool OperationCoordinator::ReopenForStartup(std::atomic<bool>* shutdown_flag) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (active_.has_value()) {
    return false;
  }
  shutdown_blocked_ = false;
  if (shutdown_flag != nullptr) {
    shutdown_flag->store(false, std::memory_order_release);
  }
  return true;
}

const char* OperationCoordinator::Name(LongOperation type) {
  switch (type) {
    case LongOperation::kSync:
      return "SYNC";
    case LongOperation::kDumpSave:
      return "DUMP SAVE";
    case LongOperation::kDumpLoad:
      return "DUMP LOAD";
    case LongOperation::kOptimize:
      return "OPTIMIZE";
    case LongOperation::kAutoSnapshot:
      return "auto snapshot";
    case LongOperation::kMysqlReconnect:
      return "MySQL reconnect";
    case LongOperation::kReplicationStart:
      return "REPLICATION START";
    case LongOperation::kReplicationStop:
      return "REPLICATION STOP";
  }
  return "unknown operation";
}

void OperationCoordinator::Release(uint64_t generation) {
  bool became_idle = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (active_.has_value() && active_generation_ == generation) {
      active_.reset();
      active_generation_ = 0;
      became_idle = true;
    }
  }
  if (became_idle) {
    idle_cv_.notify_all();
  }
}

bool OperationCoordinator::WaitForIdle(std::chrono::milliseconds timeout) {
  mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
  std::unique_lock<std::mutex> lock(mutex_);
  return idle_cv_.wait_for(lock, timeout, [this] { return !active_.has_value(); });
}

void OperationCoordinator::WaitForIdle() {
  mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
  std::unique_lock<std::mutex> lock(mutex_);
  idle_cv_.wait(lock, [this] { return !active_.has_value(); });
}

}  // namespace mygramdb::server
