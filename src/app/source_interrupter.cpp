#include "app/source_interrupter.h"

#include <sys/socket.h>

#include <chrono>
#include <system_error>
#include <utility>

#include "mysql/connection.h"
#include "utils/structured_log.h"

namespace mygramdb::app {

namespace {
constexpr std::chrono::milliseconds kStopPollInterval{100};
}  // namespace

SourceInterrupter::SourceInterrupter(std::function<bool()> stopping) : stopping_(std::move(stopping)) {}

SourceInterrupter::~SourceInterrupter() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    done_ = true;
  }
  cv_.notify_all();
  if (thread_.joinable()) {
    thread_.join();
  }
}

void SourceInterrupter::Watch(mygram::utils::FDGuard transport) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    transport_ = std::move(transport);
  }
  if (thread_.joinable()) {
    return;
  }
  try {
    thread_ = std::thread([this]() { Run(); });
  } catch (const std::system_error& e) {
    // The source stays usable; only a shutdown has to wait for its answer.
    mygram::utils::StructuredLog().Event("source_interrupter_start_failed").Field("error", e.what()).Warn();
  }
}

mygram::utils::Error SourceInterrupter::Explain(const mygram::utils::Error& error) const {
  if (mysql::IsTransientSourceError(error.code()) && stopping_()) {
    return mygram::utils::MakeError(mygram::utils::ErrorCode::kCancelled,
                                    "Shutdown requested while waiting for MySQL: " + error.message());
  }
  return error;
}

void SourceInterrupter::Run() {
  std::unique_lock<std::mutex> lock(mutex_);
  while (!done_) {
    if (transport_.Get() >= 0 && stopping_()) {
      ::shutdown(transport_.Get(), SHUT_RDWR);
      transport_ = mygram::utils::FDGuard();
    }
    cv_.wait_for(lock, kStopPollInterval, [this]() { return done_; });
  }
}

}  // namespace mygramdb::app
