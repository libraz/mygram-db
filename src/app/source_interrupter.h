/**
 * @file source_interrupter.h
 * @brief Ends a wait for the source MySQL server once shutdown is requested
 */

#ifndef MYGRAMDB_APP_SOURCE_INTERRUPTER_H_
#define MYGRAMDB_APP_SOURCE_INTERRUPTER_H_

#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>

#include "utils/error.h"
#include "utils/fd_guard.h"

namespace mygramdb::app {

/**
 * @brief Shuts a source connection's socket down once shutdown is requested.
 *
 * A blocked client library call cannot be cancelled, so a source that does not
 * answer would otherwise hold the caller until mysql.read_timeout_ms.
 * The watching thread starts with the first Watch() and ends with this object.
 */
class SourceInterrupter {
 public:
  /// @param stopping Polled from the watching thread while a socket is watched
  explicit SourceInterrupter(std::function<bool()> stopping);
  ~SourceInterrupter();

  SourceInterrupter(const SourceInterrupter&) = delete;
  SourceInterrupter& operator=(const SourceInterrupter&) = delete;
  SourceInterrupter(SourceInterrupter&&) = delete;
  SourceInterrupter& operator=(SourceInterrupter&&) = delete;

  /// Watch this duplicate of a connection's socket in place of the previous one.
  void Watch(mygram::utils::FDGuard transport);

  /// @p error, or kCancelled when it is a lost connection and shutdown was requested.
  [[nodiscard]] mygram::utils::Error Explain(const mygram::utils::Error& error) const;

 private:
  void Run();

  std::function<bool()> stopping_;
  std::mutex mutex_;
  std::condition_variable cv_;
  mygram::utils::FDGuard transport_;  // guarded by mutex_
  bool done_ = false;                 // guarded by mutex_
  std::thread thread_;
};

}  // namespace mygramdb::app

#endif  // MYGRAMDB_APP_SOURCE_INTERRUPTER_H_
