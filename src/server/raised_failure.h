/**
 * @file raised_failure.h
 * @brief The error result of an operation that threw
 */

#pragma once

#include <exception>
#include <new>
#include <string>

#include "utils/error.h"
#include "utils/expected.h"
#include "utils/log_or_drop.h"

namespace mygramdb::server {

/// The failure of @p operation, which raised @p exception; "out of memory" when its text cannot be built.
/// For catch blocks: neither the text nor its copies let a second failed allocation out.
inline mygram::utils::Expected<void, mygram::utils::Error> RaisedFailure(mygram::utils::ErrorCode code,
                                                                         const char* operation,
                                                                         const std::exception& exception) noexcept {
  const auto failure = [code](const std::string& cause) -> mygram::utils::Expected<void, mygram::utils::Error> {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(code, cause));
  };
  try {
    return failure(std::string(operation) + " raised an exception: " + exception.what());
  } catch (const std::bad_alloc&) {
    return failure(mygram::utils::kOutOfMemoryCause);
  }
}

}  // namespace mygramdb::server
