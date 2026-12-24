/**
 * @file table_generation_lock.h
 * @brief Lock the generations of several tables at once
 */

#pragma once

#include <algorithm>
#include <mutex>
#include <vector>

#include "server/server_types.h"

namespace mygramdb::server {

using TableGenerationLocks = std::vector<std::unique_lock<mygram::utils::WriterTurnMutex>>;

/**
 * @brief Lock every table in @p tables for a change, in the order of their names
 *
 * The only way to hold more than one table: one order for all callers keeps two of them from
 * waiting for each other.
 *
 * @param tables Map from table name to a pointer to its TableContext
 */
template <typename MapT>
[[nodiscard]] TableGenerationLocks LockTableGenerations(const MapT& tables) {
  std::vector<const typename MapT::value_type*> ordered;
  ordered.reserve(tables.size());
  for (const auto& table : tables) {
    ordered.push_back(&table);
  }
  std::sort(ordered.begin(), ordered.end(), [](const auto* lhs, const auto* rhs) { return lhs->first < rhs->first; });

  TableGenerationLocks locks;
  locks.reserve(ordered.size());
  for (const auto* table : ordered) {
    locks.emplace_back(*table->second->generation_mutex);
  }
  return locks;
}

}  // namespace mygramdb::server
