/**
 * @file binlog_replay_obstacles.h
 * @brief Positions that replication is known not to be able to replay from
 *
 * A stop records what blocked it, so that a SYNC can tell a position it may
 * resume from apart from one that would only stop again. Records outlive a
 * failed or cancelled SYNC, which rolls the position back to where it was.
 *
 * Not thread-safe: BinlogReader calls it under its GTID mutex.
 */

#pragma once

#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace mygramdb::mysql {

/** Why a position cannot be replayed from. */
enum class ReplayObstacle : uint8_t {
  kUndecodableEvent,  ///< An event that can be neither applied nor skipped
  kPurged,            ///< The source no longer has the binlogs after the position
  kSourceReset,       ///< The source's GTID history no longer contains the position
  kDdl,               ///< A DROP or RENAME of configured tables
  kRepeatLimit,       ///< The same event failed on every retry
};

/** Name used in logs. */
const char* ToString(ReplayObstacle reason);

class BinlogReplayObstacles {
 public:
  enum class Certainty : uint8_t {
    kConfirmed,
    kSuspected,  ///< Possibly transient damage; a second run stopping at the same position confirms it
  };

  /** Start a run from @p position, which is also where the previous run stopped. */
  void BeginRun(const std::string& position);

  /**
   * Record what stopped the current run. The position is filled in by
   * ResolveBarriers(), because queued events may still be applied.
   *
   * @param tables Configured tables the obstacle affects; empty means all of them
   */
  void Record(ReplayObstacle reason, std::set<std::string> tables, Certainty certainty = Certainty::kConfirmed);

  /** Give records made since the last call @p applied, the position the stopped run reached. */
  void ResolveBarriers(const std::string& applied);

  /**
   * Drop the all-table records that applying up to @p applied has passed.
   *
   * Only a run that started at or before the obstacle passed it; one started
   * from a snapshot jumped over it, and may still be rolled back. Records that
   * name tables stay, because suppressed events carry a run past them.
   */
  void ObserveApplied(const std::string& applied);

  /** Why a SYNC of @p table cannot resume from @p position, or nullopt when it can. */
  [[nodiscard]] std::optional<ReplayObstacle> Find(const std::string& table, const std::string& position) const;

  /** Drop the records made before the current run. */
  void ForgetPreviousRuns();

 private:
  struct Entry {
    std::optional<std::string> barrier;  ///< Applied position at the stop; unset until resolved
    std::set<std::string> tables;
    ReplayObstacle reason;
    Certainty certainty;
    uint64_t run;
  };

  std::vector<Entry> entries_;  ///< Oldest first
  std::string run_start_;
  uint64_t run_ = 0;
};

}  // namespace mygramdb::mysql
