#include "app/startup_restore.h"

namespace mygramdb::app {

using mygram::utils::ErrorCode;

bool RunStartupRestore(const StartupRestoreSteps& steps) {
  const auto gtid = steps.read_dump();
  if (!gtid && gtid.error().code() == ErrorCode::kCancelled) {
    return false;
  }
  if (gtid && steps.set_position) {
    steps.set_position(*gtid);
  }
  const bool reader_started = steps.start_reader && steps.start_reader();
  if (!gtid) {
    return true;
  }
  if (reader_started && steps.catch_up) {
    const auto caught_up = steps.catch_up();
    if (!caught_up && caught_up.error().code() == ErrorCode::kCancelled) {
      return false;
    }
  }
  steps.mark_initialized();
  return true;
}

}  // namespace mygramdb::app
