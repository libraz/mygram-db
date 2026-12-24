/**
 * @file dump_shutdown.h
 * @brief How a server shutdown cancels a running dump operation
 */

#pragma once

#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::server {

/// Only a shutdown cancels a dump operation: report kCancelled as kServerShuttingDown.
inline mygram::utils::Expected<void, mygram::utils::Error> NameShutdownAsCause(
    mygram::utils::Expected<void, mygram::utils::Error> result) {
  if (!result && result.error().code() == mygram::utils::ErrorCode::kCancelled) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kServerShuttingDown, result.error().message() + ": server is shutting down"));
  }
  return result;
}

}  // namespace mygramdb::server
