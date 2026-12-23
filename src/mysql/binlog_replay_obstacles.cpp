/**
 * @file binlog_replay_obstacles.cpp
 * @brief Positions that replication is known not to be able to replay from
 */

#include "mysql/binlog_replay_obstacles.h"

#include <algorithm>
#include <utility>

#include "mysql/connection.h"

namespace mygramdb::mysql {

namespace {

/// Whether @p available contains @p required; positions that cannot be compared match only when equal.
bool Covers(const std::string& required, const std::string& available) {
  const auto covers = GtidPositionCovers(required, available);
  return covers ? *covers : required == available;
}

bool SamePosition(const std::string& lhs, const std::string& rhs) {
  return Covers(lhs, rhs) && Covers(rhs, lhs);
}

}  // namespace

const char* ToString(ReplayObstacle reason) {
  switch (reason) {
    case ReplayObstacle::kUndecodableEvent:
      return "undecodable_event";
    case ReplayObstacle::kPurged:
      return "purged";
    case ReplayObstacle::kSourceReset:
      return "source_reset";
    case ReplayObstacle::kDdl:
      return "ddl";
    case ReplayObstacle::kRepeatLimit:
      return "repeat_limit";
  }
  return "undecodable_event";
}

void BinlogReplayObstacles::BeginRun(const std::string& position) {
  ResolveBarriers(position);
  run_start_ = position;
  ++run_;
}

void BinlogReplayObstacles::Record(ReplayObstacle reason, std::set<std::string> tables, Certainty certainty) {
  entries_.push_back(Entry{std::nullopt, std::move(tables), reason, certainty, run_});
}

void BinlogReplayObstacles::ResolveBarriers(const std::string& applied) {
  std::vector<Entry> resolved;
  resolved.reserve(entries_.size());
  for (auto& entry : entries_) {
    if (!entry.barrier.has_value()) {
      entry.barrier = applied;
      const auto earlier = std::find_if(resolved.begin(), resolved.end(), [&entry](const Entry& other) {
        return other.reason == entry.reason && other.tables == entry.tables &&
               SamePosition(*other.barrier, *entry.barrier);
      });
      if (earlier != resolved.end()) {
        if (earlier->certainty == Certainty::kConfirmed || earlier->run != entry.run) {
          entry.certainty = Certainty::kConfirmed;
        }
        resolved.erase(earlier);
      }
    }
    resolved.push_back(std::move(entry));
  }
  entries_ = std::move(resolved);
}

void BinlogReplayObstacles::ObserveApplied(const std::string& applied) {
  entries_.erase(std::remove_if(entries_.begin(), entries_.end(),
                                [this, &applied](const Entry& entry) {
                                  return entry.barrier.has_value() && entry.tables.empty() &&
                                         Covers(run_start_, *entry.barrier) && Covers(*entry.barrier, applied) &&
                                         !Covers(applied, *entry.barrier);
                                }),
                 entries_.end());
}

std::optional<ReplayObstacle> BinlogReplayObstacles::Find(const std::string& table, const std::string& position) const {
  std::optional<ReplayObstacle> for_all;
  std::optional<ReplayObstacle> for_tables;
  std::set<std::string> affected;
  for (const auto& entry : entries_) {
    // An unresolved record is of the run that stopped at the current position.
    if (entry.certainty != Certainty::kConfirmed || !Covers(position, entry.barrier.value_or(position))) {
      continue;
    }
    if (entry.tables.empty()) {
      for_all = entry.reason;
    } else {
      affected.insert(entry.tables.begin(), entry.tables.end());
      for_tables = entry.reason;
    }
  }
  if (for_all.has_value()) {
    return for_all;
  }
  // This table's own events are suppressed after its SYNC; another table's would stop replication again.
  if (affected.size() > 1 && affected.count(table) != 0) {
    return for_tables;
  }
  return std::nullopt;
}

void BinlogReplayObstacles::ForgetPreviousRuns() {
  entries_.erase(
      std::remove_if(entries_.begin(), entries_.end(), [this](const Entry& entry) { return entry.run < run_; }),
      entries_.end());
}

}  // namespace mygramdb::mysql
