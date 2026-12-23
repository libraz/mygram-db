#pragma once

#include <spdlog/sinks/base_sink.h>
#include <spdlog/spdlog.h>

#include <memory>
#include <mutex>
#include <string>
#include <utility>

namespace mygramdb::testing {

/**
 * Makes a logger the spdlog default for the lifetime of this object.
 *
 * set_default_logger() also registers the logger by name, and restoring the
 * previous default does not unregister it. The destructor drops the name so
 * the registry cannot reach the logger's sinks after the test has ended.
 */
class ScopedDefaultLogger {
 public:
  explicit ScopedDefaultLogger(std::shared_ptr<spdlog::logger> logger)
      : name_(logger->name()), previous_(spdlog::default_logger()), previous_level_(previous_->level()) {
    spdlog::set_default_logger(std::move(logger));
  }

  ~ScopedDefaultLogger() {
    spdlog::set_default_logger(previous_);
    // spdlog::set_level() inside the scope reaches every registered logger.
    previous_->set_level(previous_level_);
    // Under a shared name the restore above already replaced the registration,
    // and dropping it would unset the default logger.
    if (name_ != previous_->name()) {
      spdlog::drop(name_);
    }
  }

  ScopedDefaultLogger(const ScopedDefaultLogger&) = delete;
  ScopedDefaultLogger& operator=(const ScopedDefaultLogger&) = delete;
  ScopedDefaultLogger(ScopedDefaultLogger&&) = delete;
  ScopedDefaultLogger& operator=(ScopedDefaultLogger&&) = delete;

 private:
  std::string name_;
  std::shared_ptr<spdlog::logger> previous_;
  spdlog::level::level_enum previous_level_;
};

/**
 * Captures the message text written to the default logger, one line per
 * message without timestamp or level. Text() is safe while other threads log.
 */
class LogCapture {
 public:
  static constexpr const char* kLoggerName = "log_capture";

  explicit LogCapture(spdlog::level::level_enum level = spdlog::level::trace)
      : sink_(std::make_shared<Sink>()), scope_(MakeLogger(sink_, level)) {}

  std::string Text() const { return sink_->Text(); }

 private:
  class Sink : public spdlog::sinks::base_sink<std::mutex> {
   public:
    std::string Text() {
      std::lock_guard<std::mutex> lock(mutex_);
      return text_;
    }

   protected:
    void sink_it_(const spdlog::details::log_msg& msg) override {
      spdlog::memory_buf_t formatted;
      formatter_->format(msg, formatted);
      text_.append(formatted.data(), formatted.size());
    }
    void flush_() override {}

   private:
    std::string text_;
  };

  static std::shared_ptr<spdlog::logger> MakeLogger(const std::shared_ptr<Sink>& sink,
                                                    spdlog::level::level_enum level) {
    auto logger = std::make_shared<spdlog::logger>(kLoggerName, sink);
    logger->set_pattern("%v");
    logger->set_level(level);
    return logger;
  }

  std::shared_ptr<Sink> sink_;
  ScopedDefaultLogger scope_;
};

}  // namespace mygramdb::testing
