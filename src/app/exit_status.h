/**
 * @file exit_status.h
 * @brief Process exit status chosen by the startup stage that failed
 *
 * Error codes alone cannot separate a configuration mistake from a runtime
 * failure (2008 and kIOError appear on both sides), so each failure is tagged
 * with its kind where it happens. 78 (EX_CONFIG) means restarting with the
 * same input cannot help; everything else exits 1.
 */

#ifndef MYGRAMDB_APP_EXIT_STATUS_H_
#define MYGRAMDB_APP_EXIT_STATUS_H_

#include <cstdint>
#include <utility>

#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::app {

/// Process exit status for a refused configuration or source (sysexits.h EX_CONFIG).
constexpr int kExitConfig = 78;

/// Process exit status for every other startup failure.
constexpr int kExitFailure = 1;

/// Why startup stopped.
enum class StartupFailureKind : uint8_t {
  kConfiguration,      ///< Arguments, configuration file, referenced files, root identity, table setup
  kSourceRequirement,  ///< The source refused the credentials or a requirement the check identified
  kRuntime,            ///< Anything a restart with the same input may get past
};

/// A startup error together with the stage that decided its kind.
struct StartupFailure {
  mygram::utils::Error error;
  StartupFailureKind kind;
};

/// The failed result of a startup stage.
inline mygram::utils::Unexpected<StartupFailure> MakeStartupFailure(mygram::utils::Error error,
                                                                    StartupFailureKind kind) {
  return mygram::utils::MakeUnexpected(StartupFailure{std::move(error), kind});
}

/// kConfiguration and kSourceRequirement map to 78; kRuntime maps to 1.
int ExitStatusFor(StartupFailureKind kind);

#ifdef USE_MYSQL
/// Kind of a failed source connection: refused credentials (2003) are a requirement, the rest runtime.
StartupFailureKind ClassifyConnectFailure(const mygram::utils::Error& error);

/// Kind of a source-check error: transport and unclassified query failures are runtime, the rest requirements.
StartupFailureKind ClassifySourceCheckFailure(const mygram::utils::Error& error);
#endif

}  // namespace mygramdb::app

#endif  // MYGRAMDB_APP_EXIT_STATUS_H_
