/**
 * @file log_manager.cpp
 * @brief LogManager implementation
 */

#include "utils/log_manager.h"

#include <spdlog/details/log_msg_buffer.h>
#include <spdlog/details/os.h>
#include <spdlog/fmt/fmt.h>
#include <spdlog/pattern_formatter.h>
#include <spdlog/sinks/base_sink.h>
#include <spdlog/sinks/rotating_file_sink.h>

#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <iterator>
#include <utility>
#include <vector>

namespace mygramdb::utils {

namespace {

constexpr size_t kMaxLogFileBytes = 100U * 1024U * 1024U;
constexpr size_t kMaxRotatedLogFiles = 5;
constexpr const char* kLoggerName = "mygramdb";

// spdlog's default line, or one JSON object per line while the format is JSONL.
// A structured line built before the format was set is written in the new one.
class LineFormatter final : public spdlog::formatter {
 public:
  void format(const spdlog::details::log_msg& msg, spdlog::memory_buf_t& dest) override {
    const LogFormat format = StructuredLog::GetFormat();
    if (format == LogFormat::JSONL) {
      FormatJsonl(msg, dest);
    } else if (format == LogFormat::TEXT && StructuredLog::IsJsonObject(msg.source)) {
      const auto text = StructuredLog::TextFromJsonBody(msg.source, {msg.payload.data(), msg.payload.size()});
      spdlog::details::log_msg line = msg;
      if (text) {
        line.payload = *text;
      }
      default_formatter_.format(line, dest);
      msg.color_range_start = line.color_range_start;
      msg.color_range_end = line.color_range_end;
    } else {
      default_formatter_.format(msg, dest);
    }
  }

  std::unique_ptr<spdlog::formatter> clone() const override { return std::make_unique<LineFormatter>(); }

 private:
  static void FormatJsonl(const spdlog::details::log_msg& msg, spdlog::memory_buf_t& dest) {
    constexpr int kMillisPerSecond = 1000;
    constexpr int kMinutesPerHour = 60;
    const auto since_epoch = std::chrono::duration_cast<std::chrono::milliseconds>(msg.time.time_since_epoch()).count();
    const std::tm local = spdlog::details::os::localtime(spdlog::log_clock::to_time_t(msg.time));
    const int offset = spdlog::details::os::utc_minutes_offset(local);

    auto out = std::back_inserter(dest);
    fmt::format_to(out, R"({{"time":"{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}{}{:02}:{:02}","level":"{}")",
                   local.tm_year + 1900, local.tm_mon + 1, local.tm_mday, local.tm_hour, local.tm_min, local.tm_sec,
                   since_epoch % kMillisPerSecond, offset < 0 ? '-' : '+', std::abs(offset) / kMinutesPerHour,
                   std::abs(offset) % kMinutesPerHour, spdlog::level::to_string_view(msg.level));
    const std::string_view payload(msg.payload.data(), msg.payload.size());
    if (!StructuredLog::IsJsonObject(msg.source)) {
      fmt::format_to(out, R"(,"message":"{}"}})", StructuredLog::Escape(std::string(payload)));
    } else if (payload == "{}") {
      dest.push_back('}');
    } else {
      dest.push_back(',');
      dest.append(payload.data() + 1, payload.data() + payload.size());
    }
    fmt::format_to(out, "{}", spdlog::details::os::default_eol);

    msg.color_range_start = 0;
    msg.color_range_end = 0;
  }

  spdlog::pattern_formatter default_formatter_;
};

}  // namespace

class LogManager::HoldingSink final : public spdlog::sinks::base_sink<std::mutex> {
 public:
  explicit HoldingSink(std::vector<spdlog::sink_ptr> targets) : targets_(std::move(targets)) {}

  const std::vector<spdlog::sink_ptr>& Targets() const { return targets_; }
  std::vector<spdlog::sink_ptr> TakeTargets() { return std::move(targets_); }

  /// Writes the lines as if @p logger had logged them, so that they carry its name.
  void WriteTo(const spdlog::logger& logger) {
    std::lock_guard<std::mutex> lock(mutex_);
    // The buffers keep their old name inside; nothing copies them before the write clears them.
    for (auto& line : lines_) {
      line.logger_name = logger.name();
    }
    WriteLocked(logger.sinks());
  }

 protected:
  void sink_it_(const spdlog::details::log_msg& msg) override {
    lines_.emplace_back(msg);
    if (passing_through_ || lines_.size() >= ScopedLogHold::kMaxLines) {
      passing_through_ = true;
      WriteLocked(targets_);
    }
  }
  void flush_() override {}

 private:
  /// Drops a line that cannot be written, as a logger does: a full disk must not end the start.
  void TryWrite(spdlog::sinks::sink& sink, const spdlog::details::log_msg& line) {
    try {
      sink.log(line);
      sink.flush();
    } catch (const std::exception& ex) {
      ReportOnce(line, ex.what());
    } catch (...) {
      ReportOnce(line, "unknown exception");
    }
  }

  /// Prints what a logger prints for a line it cannot write, for the first one only. Allocates nothing.
  void ReportOnce(const spdlog::details::log_msg& line, const char* reason) {
    if (std::exchange(failure_reported_, true)) {
      return;
    }
    const std::tm local = spdlog::details::os::localtime();
    std::array<char, 32> time{};
    std::strftime(time.data(), time.size(), "%Y-%m-%d %H:%M:%S", &local);
    std::fprintf(stderr, "[*** LOG ERROR ***] [%s] [%.*s] %s\n", time.data(), static_cast<int>(line.logger_name.size()),
                 line.logger_name.data(), reason);
  }

  void WriteLocked(const std::vector<spdlog::sink_ptr>& sinks) {
    for (const auto& sink : sinks) {
      for (const auto& line : lines_) {
        TryWrite(*sink, line);
      }
    }
    lines_.clear();
  }

  std::vector<spdlog::sink_ptr> targets_;
  std::vector<spdlog::details::log_msg_buffer> lines_;
  bool passing_through_ = false;
  bool failure_reported_ = false;
};

LogManager& LogManager::Instance() {
  static LogManager instance;
  return instance;
}

Expected<void, Error> LogManager::OpenFile(const std::string& path) {
  std::lock_guard<std::mutex> lock(mutex_);

  std::shared_ptr<spdlog::sinks::sink> file_sink;
  try {
    // rotate_on_open=false preserves the existing audit trail across startup
    // and SIGUSR1 reopen while bounding the total log volume.
    file_sink =
        std::make_shared<spdlog::sinks::rotating_file_sink_mt>(path, kMaxLogFileBytes, kMaxRotatedLogFiles, false);
  } catch (const spdlog::spdlog_ex& ex) {
    return MakeUnexpected(MakeError(ErrorCode::kIOError, ex.what()));
  }
  // A distribution sink does not pass its formatter on to a sink added later.
  file_sink->set_formatter(std::make_unique<LineFormatter>());

  if (logger_ != nullptr && spdlog::default_logger_raw() == logger_.get()) {
    // The old file closes when the dist sink drops it under the sink mutex.
    file_sink_->set_sinks({std::move(file_sink)});
    return {};
  }

  file_sink_ = std::make_shared<spdlog::sinks::dist_sink_mt>(std::vector<spdlog::sink_ptr>{std::move(file_sink)});
  logger_ = std::make_shared<spdlog::logger>(kLoggerName, file_sink_);
  logger_->set_level(spdlog::get_level());
  // Match the stdout sink, which flushes every message: a crash must not take
  // the lines that explain it, and a quiet server's log must stay readable.
  logger_->flush_on(spdlog::level::trace);
  spdlog::set_default_logger(logger_);
  return {};
}

void LogManager::SetLevel(spdlog::level::level_enum level) {
  std::lock_guard<std::mutex> lock(mutex_);
  spdlog::set_level(level);
}

void LogManager::SetFormat(LogFormat format) {
  std::lock_guard<std::mutex> lock(mutex_);
  StructuredLog::SetFormat(format);
  // Held lines go through the sinks behind the hold, so those need the formatter first.
  const bool holds_default = holding_sink_ != nullptr && held_logger_ == spdlog::default_logger();
  for (const auto& sink : holds_default ? holding_sink_->Targets() : spdlog::default_logger()->sinks()) {
    sink->set_formatter(std::make_unique<LineFormatter>());
  }
  if (holding_sink_ != nullptr) {
    ReleaseHeldLocked();
  }
}

bool LogManager::Hold() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (holding_sink_ != nullptr) {
    return false;
  }
  held_logger_ = spdlog::default_logger();
  holding_sink_ = std::make_shared<HoldingSink>(held_logger_->sinks());
  held_logger_->sinks() = {holding_sink_};
  return true;
}

void LogManager::ReleaseHeld() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (holding_sink_ != nullptr) {
    ReleaseHeldLocked();
  }
}

// Runs in a destructor, so nothing here may throw: the sinks are moved, not copied.
void LogManager::ReleaseHeldLocked() {
  held_logger_->sinks() = holding_sink_->TakeTargets();
  holding_sink_->WriteTo(*spdlog::default_logger());
  holding_sink_.reset();
  held_logger_.reset();
}

std::optional<spdlog::level::level_enum> LogManager::ParseLevel(const std::string& name) {
  if (name == "debug") {
    return spdlog::level::debug;
  }
  if (name == "info") {
    return spdlog::level::info;
  }
  if (name == "warn") {
    return spdlog::level::warn;
  }
  if (name == "error") {
    return spdlog::level::err;
  }
  return std::nullopt;
}

}  // namespace mygramdb::utils
