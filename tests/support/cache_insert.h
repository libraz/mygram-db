#pragma once

#include <string>
#include <utility>
#include <vector>

#include "cache/cache_manager.h"

namespace mygramdb::testing {

/**
 * Caches a result the way a query does: registers the pending insert, then
 * completes it.
 *
 * @return true if the entry was admitted
 */
inline bool InsertCacheEntry(cache::CacheManager& manager, const query::Query& query, const std::vector<DocId>& result,
                             const std::vector<std::string>& ngrams, double query_cost_ms, int ngram_size = 0,
                             int kanji_ngram_size = 0, bool cross_boundary_ngrams = true,
                             bool invalidate_on_any_text_change = false) {
  auto pending = manager.BeginInsert(query, ngrams, ngram_size, kanji_ngram_size, cross_boundary_ngrams,
                                     invalidate_on_any_text_change);
  return pending.has_value() && manager.InsertIfPending(std::move(*pending), query, result, query_cost_ms);
}

}  // namespace mygramdb::testing
