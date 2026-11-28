/**
 * @file exit_status_test.cpp
 * @brief Exit status and failure-kind classification for startup failures
 */

#include "app/exit_status.h"

#include <gtest/gtest.h>

namespace mygramdb::app {
namespace {

using mygram::utils::ErrorCode;
using mygram::utils::MakeError;

TEST(StartupExitStatus, ConfigurationAndSourceRequirementExit78) {
  EXPECT_EQ(ExitStatusFor(StartupFailureKind::kConfiguration), 78);
  EXPECT_EQ(ExitStatusFor(StartupFailureKind::kSourceRequirement), 78);
}

TEST(StartupExitStatus, RuntimeExits1) {
  EXPECT_EQ(ExitStatusFor(StartupFailureKind::kRuntime), 1);
}

#ifdef USE_MYSQL
TEST(StartupFailureKind, OnlyRefusedCredentialsMakeAConnectFailureASourceRequirement) {
  EXPECT_EQ(ClassifyConnectFailure(MakeError(ErrorCode::kMySQLAuthFailed, "")), StartupFailureKind::kSourceRequirement);
  for (const auto code : {ErrorCode::kMySQLConnectionFailed, ErrorCode::kMySQLQueryFailed,
                          ErrorCode::kMySQLDisconnected, ErrorCode::kMySQLTimeout, ErrorCode::kMySQLBinlogError}) {
    EXPECT_EQ(ClassifyConnectFailure(MakeError(code, "")), StartupFailureKind::kRuntime) << static_cast<int>(code);
  }
}

TEST(StartupFailureKind, TransportAndUnclassifiedQueryFailuresOfTheCheckAreRuntime) {
  for (const auto code : {ErrorCode::kMySQLConnectionFailed, ErrorCode::kMySQLQueryFailed,
                          ErrorCode::kMySQLDisconnected, ErrorCode::kMySQLTimeout}) {
    EXPECT_EQ(ClassifySourceCheckFailure(MakeError(code, "")), StartupFailureKind::kRuntime) << static_cast<int>(code);
  }
}

TEST(StartupFailureKind, IdentifiedRefusalsOfTheCheckAreSourceRequirements) {
  // Server settings, missing table or column, type mismatch, missing privilege, refused credentials.
  for (const auto code : {ErrorCode::kMySQLBinlogError, ErrorCode::kMySQLGTIDNotEnabled, ErrorCode::kMySQLTableNotFound,
                          ErrorCode::kMySQLColumnNotFound, ErrorCode::kMySQLInvalidSchema, ErrorCode::kPermissionDenied,
                          ErrorCode::kMySQLAuthFailed}) {
    EXPECT_EQ(ClassifySourceCheckFailure(MakeError(code, "")), StartupFailureKind::kSourceRequirement)
        << static_cast<int>(code);
  }
}
#endif

}  // namespace
}  // namespace mygramdb::app
