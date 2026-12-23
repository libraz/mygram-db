/**
 * @file binlog_replay_obstacles_test.cpp
 * @brief Which positions a SYNC may resume from after replication stopped
 */

#include "mysql/binlog_replay_obstacles.h"

#include <gtest/gtest.h>

#include <optional>
#include <ostream>
#include <set>
#include <string>
#include <tuple>
#include <utility>

namespace mygramdb::mysql {
namespace {

using Certainty = BinlogReplayObstacles::Certainty;

const std::string kUuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

struct Flavor {
  const char* name;
  std::string before;   ///< Applied before the barrier
  std::string barrier;  ///< Where the run stopped
  std::string after;    ///< Past the blocking event
};

const Flavor kMySql{"MySQL", kUuid + ":1-4", kUuid + ":1-5", kUuid + ":1-9"};
const Flavor kMariaDb{"MariaDB", "0-1-4", "0-1-5", "0-1-9"};

struct Scope {
  const char* name;
  std::set<std::string> tables;
  bool blocks_a;  ///< Whether a SYNC of table "a" is blocked at or before the barrier
};

void PrintTo(const Flavor& flavor, std::ostream* out) {
  *out << flavor.name;
}
void PrintTo(const Scope& scope, std::ostream* out) {
  *out << scope.name;
}

/// A run from @p start that stopped at @p barrier.
void StopAt(BinlogReplayObstacles& obstacles, const std::string& start, const std::string& barrier,
            ReplayObstacle reason, std::set<std::string> tables = {}, Certainty certainty = Certainty::kConfirmed) {
  obstacles.BeginRun(start);
  obstacles.Record(reason, std::move(tables), certainty);
  obstacles.ResolveBarriers(barrier);
}

class ReplayDecisionTest : public ::testing::TestWithParam<std::tuple<Scope, bool, Flavor>> {};

TEST_P(ReplayDecisionTest, FollowsTheScopeAndThePosition) {
  const auto& [scope, past_barrier, flavor] = GetParam();
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, flavor.before, flavor.barrier, ReplayObstacle::kDdl, scope.tables);

  const bool blocked = obstacles.Find("a", past_barrier ? flavor.after : flavor.before).has_value();

  EXPECT_EQ(blocked, scope.blocks_a && !past_barrier);
}

INSTANTIATE_TEST_SUITE_P(
    BinlogReplayObstacles, ReplayDecisionTest,
    ::testing::Combine(::testing::Values(Scope{"AllTables", {}, true}, Scope{"OnlyThisTable", {"a"}, false},
                                         Scope{"ThisAndAnother", {"a", "b"}, true}, Scope{"OnlyAnother", {"b"}, false}),
                       ::testing::Bool(), ::testing::Values(kMySql, kMariaDb)),
    [](const auto& info) {
      return std::string(std::get<0>(info.param).name) + (std::get<1>(info.param) ? "PastBarrier" : "BeforeBarrier") +
             std::get<2>(info.param).name;
    });

TEST(BinlogReplayObstaclesTest, TheStoppedPositionItselfIsBlocked) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.barrier, ReplayObstacle::kUndecodableEvent);
  EXPECT_EQ(obstacles.Find("a", kMySql.barrier), ReplayObstacle::kUndecodableEvent);
}

TEST(BinlogReplayObstaclesTest, SeparateStatementsBlockEachAffectedTableTogether) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.before, ReplayObstacle::kDdl, {"a"});
  EXPECT_FALSE(obstacles.Find("a", kMySql.before).has_value());

  StopAt(obstacles, kMySql.before, kMySql.barrier, ReplayObstacle::kDdl, {"b"});
  EXPECT_EQ(obstacles.Find("a", kMySql.before), ReplayObstacle::kDdl);
  EXPECT_EQ(obstacles.Find("b", kMySql.before), ReplayObstacle::kDdl);
  EXPECT_FALSE(obstacles.Find("c", kMySql.before).has_value());
  EXPECT_FALSE(obstacles.Find("a", kMySql.barrier).has_value()) << "only b's statement is left from here";
}

TEST(BinlogReplayObstaclesTest, IncomparablePositionsMatchOnlyWhenEqual) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, "unreadable", "unreadable", ReplayObstacle::kPurged);
  EXPECT_EQ(obstacles.Find("a", "unreadable"), ReplayObstacle::kPurged);
  EXPECT_FALSE(obstacles.Find("a", kMySql.before).has_value());
}

TEST(BinlogReplayObstaclesTest, QueuedEventsAppliedAfterTheStopMoveTheBarrier) {
  BinlogReplayObstacles obstacles;
  obstacles.BeginRun(kMySql.before);
  obstacles.Record(ReplayObstacle::kUndecodableEvent, {});
  obstacles.ObserveApplied(kMySql.barrier);
  obstacles.ResolveBarriers(kMySql.barrier);
  EXPECT_TRUE(obstacles.Find("a", kMySql.barrier).has_value());
}

TEST(BinlogReplayObstaclesTest, SuspicionIsConfirmedByASecondRunAtTheSamePosition) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.barrier, ReplayObstacle::kRepeatLimit, {}, Certainty::kSuspected);
  EXPECT_FALSE(obstacles.Find("a", kMySql.barrier).has_value());

  StopAt(obstacles, kMySql.barrier, kMySql.barrier, ReplayObstacle::kRepeatLimit, {}, Certainty::kSuspected);
  EXPECT_EQ(obstacles.Find("a", kMySql.barrier), ReplayObstacle::kRepeatLimit);
}

TEST(BinlogReplayObstaclesTest, SuspicionIsNotConfirmedByTheSameRunOrAnotherPosition) {
  BinlogReplayObstacles obstacles;
  obstacles.BeginRun(kMySql.before);
  obstacles.Record(ReplayObstacle::kRepeatLimit, {}, Certainty::kSuspected);
  obstacles.Record(ReplayObstacle::kRepeatLimit, {}, Certainty::kSuspected);
  obstacles.ResolveBarriers(kMySql.before);
  EXPECT_FALSE(obstacles.Find("a", kMySql.before).has_value());

  StopAt(obstacles, kMySql.before, kMySql.barrier, ReplayObstacle::kRepeatLimit, {}, Certainty::kSuspected);
  EXPECT_FALSE(obstacles.Find("a", kMySql.before).has_value());
}

TEST(BinlogReplayObstaclesTest, ApplyingPastTheEventClearsIt) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.barrier, ReplayObstacle::kUndecodableEvent);

  obstacles.BeginRun(kMySql.before);
  obstacles.ObserveApplied(kMySql.barrier);
  EXPECT_TRUE(obstacles.Find("a", kMySql.before).has_value()) << "the barrier is reached, not passed";

  obstacles.ObserveApplied(kMySql.after);
  EXPECT_FALSE(obstacles.Find("a", kMySql.before).has_value());
}

TEST(BinlogReplayObstaclesTest, ARunFromTheSnapshotDoesNotClearWhatItJumpedOver) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.barrier, ReplayObstacle::kUndecodableEvent);

  obstacles.BeginRun(kMySql.after);
  obstacles.ObserveApplied(kUuid + ":1-20");
  obstacles.BeginRun(kMySql.barrier);  // The SYNC was cancelled and rolled back.

  EXPECT_EQ(obstacles.Find("a", kMySql.barrier), ReplayObstacle::kUndecodableEvent);
}

TEST(BinlogReplayObstaclesTest, SuppressionCarriesARunPastATableRecordWithoutClearingIt) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.before, ReplayObstacle::kDdl, {"a"});
  obstacles.BeginRun(kMySql.before);
  obstacles.ObserveApplied(kMySql.barrier);
  obstacles.Record(ReplayObstacle::kDdl, {"b"});
  obstacles.ResolveBarriers(kMySql.barrier);
  EXPECT_EQ(obstacles.Find("a", kMySql.before), ReplayObstacle::kDdl);
}

TEST(BinlogReplayObstaclesTest, ForgettingKeepsWhatTheCurrentRunRecorded) {
  BinlogReplayObstacles obstacles;
  StopAt(obstacles, kMySql.before, kMySql.before, ReplayObstacle::kPurged);
  StopAt(obstacles, kMySql.barrier, kMySql.after, ReplayObstacle::kUndecodableEvent);

  obstacles.ForgetPreviousRuns();

  EXPECT_EQ(obstacles.Find("a", kMySql.before), ReplayObstacle::kUndecodableEvent);
  obstacles.BeginRun(kMySql.after);
  obstacles.ForgetPreviousRuns();
  EXPECT_FALSE(obstacles.Find("a", kMySql.before).has_value());
}

}  // namespace
}  // namespace mygramdb::mysql
