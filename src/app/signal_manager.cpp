/**
 * @file signal_manager.cpp
 * @brief RAII signal handler manager implementation
 */

#include "app/signal_manager.h"

#include <cerrno>
#include <csignal>
#include <cstring>
#include <string>

namespace mygramdb::app {

// Define static signal flags
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
SignalFlags SignalManager::signal_flags_;

namespace {

/**
 * @brief Async-signal-safe signal handler
 * @param signal Signal number
 *
 * This handler ONLY sets atomic flags. It performs NO other operations:
 * - No mutex locks
 * - No heap allocations
 * - No function calls (except lock-free atomic stores)
 * - No logging
 *
 * This is required for async-signal-safety (POSIX.1-2008 compliance).
 */
void SignalHandlerFunction(int signal) {
  if (signal == SIGINT || signal == SIGTERM) {
    SignalManager::signal_flags_.shutdown_requested.store(1);
  } else if (signal == SIGUSR1) {
    SignalManager::signal_flags_.log_reopen_requested.store(1);
  }
}

}  // namespace

Expected<std::unique_ptr<SignalManager>, mygram::utils::Error> SignalManager::Create() {
  return Create(&::sigaction);
}

Expected<std::unique_ptr<SignalManager>, mygram::utils::Error> SignalManager::Create(
    SigactionFunction sigaction_function) {
  if (sigaction_function == nullptr) {
    return MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kInvalidArgument,
                                                   "Signal action function must not be null"));
  }

  // Process invariant: SignalManager is designed for one live instance per
  // process. POSIX handlers are process-global and this instance captures the
  // previous handlers for RAII restoration; overlapping instances would make
  // destructor restore order ambiguous.
  auto manager = std::unique_ptr<SignalManager>(new SignalManager(sigaction_function));

  auto register_result = manager->RegisterHandlers();
  if (!register_result) {
    return MakeUnexpected(register_result.error());
  }

  return manager;
}

SignalManager::~SignalManager() {
  RestoreHandlers();
}

bool SignalManager::IsShutdownRequested() {  // static
  return signal_flags_.shutdown_requested.load() != 0;
}

bool SignalManager::ConsumeLogReopenRequest() {  // static
  return signal_flags_.log_reopen_requested.exchange(0) != 0;
}

Expected<void, mygram::utils::Error> SignalManager::RegisterHandlers() {
  // Prepare signal action structure
  struct sigaction sig_action {};
  sig_action.sa_handler = SignalHandlerFunction;
  sigemptyset(&sig_action.sa_mask);
  sig_action.sa_flags = 0;  // No special flags

  // writev() has no MSG_NOSIGNAL, so SIGPIPE is ignored for the whole process.
  struct sigaction ignore_action = sig_action;
  ignore_action.sa_handler = SIG_IGN;

  if (auto result = InstallHandler(SIGINT, "SIGINT", sig_action); !result) {
    return result;
  }
  if (auto result = InstallHandler(SIGTERM, "SIGTERM", sig_action); !result) {
    return result;
  }
  if (auto result = InstallHandler(SIGUSR1, "SIGUSR1", sig_action); !result) {
    return result;
  }
  return InstallHandler(SIGPIPE, "SIGPIPE", ignore_action);
}

Expected<void, mygram::utils::Error> SignalManager::InstallHandler(int signal, const char* name,
                                                                   const struct sigaction& action) {
  auto& replaced = replaced_.at(replaced_count_);
  if (sigaction_function_(signal, &action, &replaced.original) != 0) {
    const int signal_error = errno;
    return MakeUnexpected(mygram::utils::MakeError(
        mygram::utils::ErrorCode::kInternalError,
        std::string("Failed to register ") + name + " handler: " + std::strerror(signal_error)));
  }
  replaced.signal = signal;
  ++replaced_count_;
  return {};
}

void SignalManager::RestoreHandlers() {
  // Reverse order, best effort.
  while (replaced_count_ > 0) {
    const auto& replaced = replaced_.at(--replaced_count_);
    ::sigaction(replaced.signal, &replaced.original, nullptr);
  }
}

}  // namespace mygramdb::app
