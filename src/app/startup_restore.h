/**
 * @file startup_restore.h
 * @brief Order in which a startup dump restore hands the tables over to replication and to clients
 *
 * The restore runs while the server listens, so the order is what keeps clients
 * and the reader from seeing a partial state: the reader starts from the dump's
 * position only once the tables hold it, and the tables answer queries only
 * once the reader has caught up.
 */

#pragma once

#include <functional>
#include <string>

#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::app {

/// Everything the restore calls; the reader steps are empty when replication is disabled.
struct StartupRestoreSteps {
  /// Required. Fill the tables; returns the dump's GTID. Failure leaves them unchanged.
  std::function<mygram::utils::Expected<std::string, mygram::utils::Error>()> read_dump;
  /// Move the stopped reader to the dump's GTID.
  std::function<void(const std::string& gtid)> set_position;
  /// Start the reader; returns false when it could not start.
  std::function<bool()> start_reader;
  /// Wait until the reader has applied the source position; kCancelled ends the restore.
  std::function<mygram::utils::Expected<void, mygram::utils::Error>()> catch_up;
  /// Required. Let the restored tables answer queries.
  std::function<void()> mark_initialized;
};

/**
 * @brief Restore the startup dump, or leave the tables to the load from the source.
 *
 * A failed read starts the reader where it already stands. A reader that does
 * not start or catch up leaves restored tables answering with replication stopped.
 *
 * @return false when shutdown cancelled the restore, so no load from the source may follow
 */
[[nodiscard]] bool RunStartupRestore(const StartupRestoreSteps& steps);

}  // namespace mygramdb::app
