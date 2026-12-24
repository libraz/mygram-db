/**
 * @file mock_binlog_reader.h
 * @brief IBinlogReader for the dump and snapshot tests: records its calls and runs hooks inside them
 */

#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "mysql/binlog_reader_interface.h"
#include "utils/writer_turn_mutex.h"

namespace mygramdb::server {

/** Set the hooks before the operation under test starts; everything else may be read from any thread. */
class MockBinlogReader : public mysql::IBinlogReader {
 public:
  mygram::utils::Expected<void, mygram::utils::Error> Start() override {
    mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
    Record("Start");
    if (on_start_) {
      on_start_();
    }
    if (start_error_.has_value()) {
      return mygram::utils::MakeUnexpected(*start_error_);
    }
    running_ = true;
    return {};
  }

  void Stop() override {
    mygram::utils::WriterTurnMutex::AssertNoneHeldByThisThread();
    running_ = false;
    Record("Stop");
    if (on_stop_) {
      on_stop_();
    }
  }

  bool IsRunning() const override {
    const bool running = running_;
    if (running && stop_after_next_true_.exchange(false)) {
      running_ = false;
    }
    return running;
  }

  std::string GetCurrentGTID() const override {
    if (observed_flag_ != nullptr && observed_flag_->load()) {
      flag_seen_true_at_get_gtid_ = true;
    }
    Record("GetCurrentGTID");
    const std::lock_guard<std::mutex> lock(mutex_);
    return current_gtid_;
  }

  void SetCurrentGTID(const std::string& gtid) override {
    Record("SetCurrentGTID");
    const std::lock_guard<std::mutex> lock(mutex_);
    current_gtid_ = gtid;
    last_set_gtid_ = gtid;
  }

  std::string GetLastError() const override { return {}; }
  uint64_t GetProcessedEvents() const override { return 0; }
  size_t GetQueueSize() const override { return 0; }

  std::string GetSourceServerUUID() const override {
    if (throw_on_source_uuid_) {
      throw std::runtime_error("mock source UUID failure");
    }
    return source_server_uuid_;
  }

  void SetGtidForTest(const std::string& gtid) {
    const std::lock_guard<std::mutex> lock(mutex_);
    current_gtid_ = gtid;
  }
  void SetRunningForTest(bool running) { running_ = running; }
  void SetSourceServerUUIDForTest(std::string uuid) { source_server_uuid_ = std::move(uuid); }
  void SetThrowOnSourceUUIDForTest(bool value) { throw_on_source_uuid_ = value; }
  void SetStartErrorForTest(mygram::utils::Error error) { start_error_ = std::move(error); }

  /** The next IsRunning() that answers true is followed by a stop nobody called Stop() for. */
  void StopAfterNextTrueIsRunningForTest() { stop_after_next_true_ = true; }

  /** Runs inside Start(), before the reader counts as running. */
  void SetOnStart(std::function<void()> on_start) { on_start_ = std::move(on_start); }
  /** Runs inside Stop(), after the reader stopped. */
  void SetOnStop(std::function<void()> on_stop) { on_stop_ = std::move(on_stop); }

  void ObserveFlagAtGetGtid(const std::atomic<bool>* flag) { observed_flag_ = flag; }
  bool FlagSeenTrueAtGetGtid() const { return flag_seen_true_at_get_gtid_; }

  /** Start, Stop, GetCurrentGTID and SetCurrentGTID in the order they were called. */
  std::vector<std::string> GetCallLog() const {
    const std::lock_guard<std::mutex> lock(mutex_);
    return call_log_;
  }
  int StartCount() const { return CountCalls("Start"); }
  int StopCount() const { return CountCalls("Stop"); }
  int GetGtidCount() const { return CountCalls("GetCurrentGTID"); }
  bool WasStartCalled() const { return StartCount() > 0; }
  bool WasStopCalled() const { return StopCount() > 0; }
  bool WasSetGtidCalled() const { return CountCalls("SetCurrentGTID") > 0; }
  std::string GetLastSetGtid() const {
    const std::lock_guard<std::mutex> lock(mutex_);
    return last_set_gtid_;
  }

  /** Forgets the recorded calls. */
  void ResetTestFlags() {
    const std::lock_guard<std::mutex> lock(mutex_);
    call_log_.clear();
    last_set_gtid_.clear();
  }

 private:
  void Record(const char* call) const {
    const std::lock_guard<std::mutex> lock(mutex_);
    call_log_.emplace_back(call);
  }

  int CountCalls(std::string_view call) const {
    const std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<int>(std::count(call_log_.begin(), call_log_.end(), call));
  }

  mutable std::mutex mutex_;
  std::string current_gtid_;
  std::string last_set_gtid_;
  mutable std::vector<std::string> call_log_;

  std::string source_server_uuid_;
  bool throw_on_source_uuid_ = false;
  std::optional<mygram::utils::Error> start_error_;
  std::function<void()> on_start_;
  std::function<void()> on_stop_;
  const std::atomic<bool>* observed_flag_ = nullptr;

  mutable std::atomic<bool> running_{false};
  mutable std::atomic<bool> stop_after_next_true_{false};
  mutable std::atomic<bool> flag_seen_true_at_get_gtid_{false};
};

}  // namespace mygramdb::server
