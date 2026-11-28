/**
 * @file sync_outcome.h
 * @brief Result of one accepted SYNC, reported once by the worker that ran it
 *
 * Kept outside USE_MYSQL so components that only react to SYNC results can
 * include it in every build.
 */

#pragma once

#include <cstdint>
#include <functional>
#include <string>

#include "utils/error.h"

namespace mygramdb::server {

/// Who started a SYNC; lets a waiter tell its own run from an operator's.
enum class SyncOrigin : uint8_t {
  kOperator,       ///< The SYNC command
  kStartupLoader,  ///< The initial load run after startup
};

/// How a SYNC ended.
enum class SyncOutcomeKind : uint8_t {
  kCompleted,
  kFailed,
  kCancelledByOperator,  ///< SYNC STOP
  kCancelledByShutdown,  ///< Server shutdown
};

/// Terminal report of one accepted SYNC.
struct SyncOutcome {
  std::string table;
  SyncOrigin origin = SyncOrigin::kOperator;
  SyncOutcomeKind kind = SyncOutcomeKind::kFailed;
  mygram::utils::ErrorCode code = mygram::utils::ErrorCode::kSuccess;  ///< kSuccess unless kFailed
  std::string message;
  bool snapshot_query_sent = false;  ///< Whether the snapshot SELECT reached the source before the run ended
};

/// Callback told how each accepted SYNC ended.
using SyncOutcomeObserver = std::function<void(const SyncOutcome&)>;

}  // namespace mygramdb::server
