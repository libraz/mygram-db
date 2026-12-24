/**
 * @file replication_start_position_test.cpp
 * @brief Which positions replication.start_from starts replication at
 */

#include <gtest/gtest.h>

#include <string>

#include "app/server_orchestrator.h"

namespace mygramdb::app {
namespace {

constexpr const char* kSourceA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
constexpr const char* kSourceB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";

TEST(ReplicationStartPositionTest, ABareTransactionAnOperatorNamesMeansThroughIt) {
  const std::string written = std::string("gtid=") + kSourceA + ":1-100," + kSourceB + ":7";
  const auto position = ResolveReplicationStartGtid(written, {});
  ASSERT_TRUE(position) << position.error().to_string();
  EXPECT_EQ(*position, std::string(kSourceA) + ":1-100," + kSourceB + ":1-7");
}

TEST(ReplicationStartPositionTest, APositionReadFromTheSourceKeepsItsHoles) {
  const std::string executed = std::string(kSourceA) + ":1-100," + kSourceB + ":7";
  for (const char* start_from : {"latest", "snapshot"}) {
    SCOPED_TRACE(start_from);
    const auto position = ResolveReplicationStartGtid(
        start_from, [&]() { return mygram::utils::Expected<std::string, mygram::utils::Error>(executed); });
    ASSERT_TRUE(position) << position.error().to_string();
    EXPECT_EQ(*position, executed);
  }
}

}  // namespace
}  // namespace mygramdb::app
