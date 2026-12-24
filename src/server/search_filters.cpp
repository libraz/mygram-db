/**
 * @file search_filters.cpp
 * @brief Column filters of the search pipeline: bitmap path, per-document path and the choice between them
 */

#include <roaring/roaring.h>

#include <algorithm>
#include <cassert>
#include <iterator>
#include <new>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "server/search_pipeline.h"
#include "storage/filter_index.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::server::search_pipeline {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeEmptyRoaring;
using mygram::utils::MakeError;
using mygram::utils::MakeRoaringFromVector;
using mygram::utils::MakeUnexpected;
using mygram::utils::RoaringBitmapPtr;
using mygram::utils::RoaringToVector;
using storage::BuildFilterOperands;
using storage::FilterOperands;

namespace {

/// The storage ordering operator for GT/GTE/LT/LTE; nullopt for every other operator.
std::optional<storage::RangeOp> ToRangeOp(query::FilterOp op) {
  switch (op) {
    case query::FilterOp::GT:
      return storage::RangeOp::kGreater;
    case query::FilterOp::GTE:
      return storage::RangeOp::kGreaterOrEqual;
    case query::FilterOp::LT:
      return storage::RangeOp::kLess;
    case query::FilterOp::LTE:
      return storage::RangeOp::kLessOrEqual;
    default:
      return std::nullopt;
  }
}

std::vector<query::FilterCondition> ResolveFilterColumns(const std::vector<query::FilterCondition>& filters,
                                                         storage::DocumentStore* doc_store) {
  if (doc_store == nullptr) {
    return filters;
  }

  std::vector<query::FilterCondition> resolved = filters;
  for (auto& filter : resolved) {
    if (auto column = doc_store->ResolveFilterColumnName(filter.column)) {
      filter.column = *column;
    }
  }
  return resolved;
}

/// Narrow @p candidates in place to the rows matching every filter.
/// On failure @p candidates still holds every matching row (filters applied so far only removed non-matches).
Expected<void, Error> IntersectFiltersInto(roaring_bitmap_t* candidates,
                                           const std::vector<query::FilterCondition>& filters,
                                           const storage::FilterIndex& filter_index) {
  for (const auto& filter : filters) {
    RoaringBitmapPtr selected = MakeEmptyRoaring();
    if (selected == nullptr) {
      return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Failed to allocate a filter bitmap"));
    }
    Expected<void, Error> added;
    if (const auto range_op = ToRangeOp(filter.op)) {
      added = filter_index.OrRangeBitmapInto(filter.column, *range_op, filter.value, selected.get());
    } else if (query::FilterOpTakesValue(filter.op)) {
      added = filter_index.OrEqualBitmapInto(filter.column, filter.value, selected.get());
    } else {
      added = filter_index.OrPresentBitmapInto(filter.column, selected.get());
    }
    if (!added) {
      return MakeUnexpected(added.error());
    }
    // NE and IS NULL remove the selected rows; every other operator keeps only them.
    if (filter.op == query::FilterOp::NE || filter.op == query::FilterOp::IS_NULL) {
      roaring_bitmap_andnot_inplace(candidates, selected.get());
    } else {
      roaring_bitmap_and_inplace(candidates, selected.get());
    }
  }
  return {};
}

}  // namespace

std::vector<storage::DocId> ApplyFilters(const std::vector<storage::DocId>& results,
                                         const std::vector<query::FilterCondition>& filters,
                                         storage::DocumentStore* doc_store) {
  const auto resolved_filters = ResolveFilterColumns(filters, doc_store);
  // Eventual-consistency contract with BinlogEventProcessor: binlog apply
  // updates DocumentStore and Index in two steps. A concurrent search can see
  // a doc id whose store/filter row has not reached the same phase yet, or has
  // just been removed from one side. Treat that as a transient non-match; do
  // not crash, and do not assume a cross-store snapshot lock.
  std::vector<storage::DocId> filtered_results;
  filtered_results.reserve(results.size());

  // Convert all filter values once before the main loop
  std::vector<FilterOperands> operands_per_filter;
  operands_per_filter.reserve(resolved_filters.size());
  for (const auto& filter_cond : resolved_filters) {
    operands_per_filter.push_back(BuildFilterOperands(filter_cond.value));
  }

  std::vector<std::string> columns;
  columns.reserve(resolved_filters.size());
  for (const auto& filter_cond : resolved_filters) {
    columns.push_back(filter_cond.column);
  }

  // Fetch filter values and evaluate them in bounded chunks, mirroring
  // DocumentStore::VisitNormalizedTextsFor's contract: GetFilterValuesBatchMultiColumn
  // takes one shared_lock and copies a [columns][chunk] block of FilterValue for its
  // duration, then releases it before the next chunk. A single call for the whole
  // candidate set would hold that lock, and the memory, for the entire scan instead
  // of one chunk's worth -- the cost this reuses DocumentStore's own chunk size to
  // bound, exactly as text verification already does.
  constexpr size_t kFilterChunkSize = storage::DocumentStore::kSelectedNormalizedTextChunkSize;
  for (size_t chunk_begin = 0; chunk_begin < results.size(); chunk_begin += kFilterChunkSize) {
    const size_t chunk_end = std::min(chunk_begin + kFilterChunkSize, results.size());
    const std::vector<storage::DocId> chunk_doc_ids(results.begin() + static_cast<std::ptrdiff_t>(chunk_begin),
                                                    results.begin() + static_cast<std::ptrdiff_t>(chunk_end));
    auto batch_filter_values = doc_store->GetFilterValuesBatchMultiColumn(chunk_doc_ids, columns);

    for (size_t doc_idx = 0; doc_idx < chunk_doc_ids.size(); ++doc_idx) {
      bool matches_all_filters = true;

      for (size_t i = 0; i < resolved_filters.size(); ++i) {
        const auto& filter_cond = resolved_filters[i];
        const auto& operands = operands_per_filter[i];
        const auto& stored_value = batch_filter_values[i][doc_idx];

        // No stored value (NULL, unconvertible at ingestion, or an unconfigured column).
        if (!query::FilterOpTakesValue(filter_cond.op)) {
          const bool is_null = !stored_value || std::holds_alternative<std::monostate>(*stored_value);
          if (is_null != (filter_cond.op == query::FilterOp::IS_NULL)) {
            matches_all_filters = false;
            break;
          }
          continue;
        }

        // NULL values: only match for NE operator
        if (!stored_value) {
          if (filter_cond.op != query::FilterOp::NE) {
            matches_all_filters = false;
            break;
          }
          continue;  // NULL != anything is true
        }

        // Ordering operators share the filter index's rule.
        if (const auto range_op = ToRangeOp(filter_cond.op)) {
          if (!storage::FilterValueMatchesRange(*stored_value, *range_op, operands)) {
            matches_all_filters = false;
            break;
          }
          continue;
        }

        // EQ, or NE as its negation
        const bool matches =
            storage::FilterValueEquals(*stored_value, operands) == (filter_cond.op == query::FilterOp::EQ);
        if (!matches) {
          matches_all_filters = false;
          break;
        }
      }

      if (matches_all_filters) {
        filtered_results.push_back(chunk_doc_ids[doc_idx]);
      }
    }
  }

  return filtered_results;
}

namespace {

/// Narrow @p candidates in place to the rows matching every filter. Non-range conditions run on
/// bitmaps first; range conditions then run per document when fewer than kRangeBitmapMinCandidates
/// rows survive, and on bitmaps otherwise.
/// On failure @p candidates still holds every matching row.
Expected<void, Error> NarrowCandidatesByFilters(roaring_bitmap_t* candidates,
                                                const std::vector<query::FilterCondition>& filters,
                                                const storage::FilterIndex& filter_index,
                                                storage::DocumentStore* doc_store) {
  std::vector<query::FilterCondition> point_filters;
  std::vector<query::FilterCondition> range_filters;
  for (const auto& filter : filters) {
    (ToRangeOp(filter.op).has_value() ? range_filters : point_filters).push_back(filter);
  }
  if (auto narrowed = IntersectFiltersInto(candidates, point_filters, filter_index); !narrowed) {
    return narrowed;
  }
  if (range_filters.empty()) {
    return {};
  }
  // A range bitmap costs the stored values in the range, so a few survivors are cheaper to probe.
  if (roaring_bitmap_get_cardinality(candidates) >= kRangeBitmapMinCandidates) {
    return IntersectFiltersInto(candidates, range_filters, filter_index);
  }
  try {
    const auto survivors = RoaringToVector(*candidates);
    const auto kept = ApplyFilters(survivors, range_filters, doc_store);
    std::vector<storage::DocId> rejected;
    rejected.reserve(survivors.size() - kept.size());
    std::set_difference(survivors.begin(), survivors.end(), kept.begin(), kept.end(), std::back_inserter(rejected));
    roaring_bitmap_remove_many(candidates, rejected.size(), rejected.data());
  } catch (const std::bad_alloc&) {
    return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Insufficient memory to evaluate filters"));
  }
  return {};
}

}  // namespace

std::vector<storage::DocId> ApplyFiltersWithBitmap(const std::vector<storage::DocId>& results,
                                                   const std::vector<query::FilterCondition>& filters,
                                                   storage::DocumentStore* doc_store) {
  const auto resolved_filters = ResolveFilterColumns(filters, doc_store);
  // Take a shared_ptr snapshot of filter_index -- keeps it alive even if
  // a concurrent writer replaces doc_store's filter_index_ pointer.
  auto filter_index = doc_store->GetFilterIndex();
  if (filter_index == nullptr) {
    return ApplyFilters(results, resolved_filters, doc_store);
  }

  // Both paths decide every row by the same rule, so an allocation failure falls back without changing rows.
  RoaringBitmapPtr result_bm = MakeRoaringFromVector(results);
  if (result_bm == nullptr || !NarrowCandidatesByFilters(result_bm.get(), resolved_filters, *filter_index, doc_store)) {
    return ApplyFilters(results, resolved_filters, doc_store);
  }

  return RoaringToVector(*result_bm);
}

Expected<RoaringBitmapPtr, Error> FilterBitmapCandidates(RoaringBitmapPtr candidates,
                                                         const std::vector<query::FilterCondition>& filters,
                                                         storage::DocumentStore* doc_store) {
  assert(candidates != nullptr);
  const auto resolved_filters = ResolveFilterColumns(filters, doc_store);
  auto filter_index = doc_store->GetFilterIndex();
  if (filter_index != nullptr &&
      NarrowCandidatesByFilters(candidates.get(), resolved_filters, *filter_index, doc_store)) {
    return candidates;
  }

  const auto allocation_failure = [] {
    return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Insufficient memory to evaluate filters"));
  };
  // What is left is a superset of the answer and ApplyFilters re-applies every filter, so the rows match.
  try {
    RoaringBitmapPtr filtered =
        MakeRoaringFromVector(ApplyFilters(RoaringToVector(*candidates), resolved_filters, doc_store));
    if (filtered != nullptr) {
      return filtered;
    }
  } catch (const std::bad_alloc&) {
    return allocation_failure();
  }
  return allocation_failure();
}

}  // namespace mygramdb::server::search_pipeline
