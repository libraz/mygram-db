#pragma once

#include <functional>
#include <utility>
#include <vector>

#include "cache/cache_entry.h"
#include "cache/query_cache.h"

namespace mygramdb::testing {

/// Eviction callback that hands each removed entry to @p on_entry.
inline cache::QueryCache::EvictionCallback ForEachEvicted(
    std::function<void(const cache::CacheEntryIdentity&)> on_entry) {
  return [on_entry = std::move(on_entry)](const std::vector<cache::CacheEntryIdentity>& entries) {
    for (const auto& identity : entries) {
      on_entry(identity);
    }
  };
}

}  // namespace mygramdb::testing
