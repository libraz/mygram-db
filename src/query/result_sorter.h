/**
 * @file result_sorter.h
 * @brief Result sorting utilities for query results
 */

#pragma once

#include <roaring/roaring.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "query/query_parser.h"
#include "storage/document_store.h"
#include "types/doc_id.h"

namespace mygramdb::query {

// DocId is now defined in types/doc_id.h and re-exported via namespace

/**
 * @brief Sort query results with performance optimization
 *
 * This class provides optimized sorting for query results:
 * - Chooses full sort or partial sort from the requested page size
 * - Precomputes sort keys for sufficiently large result sets
 * - Supports sorting by primary key or filter columns
 * - Applies LIMIT and OFFSET after sorting
 */
class ResultSorter {
 public:
#ifdef MYGRAMDB_QUERY_TEST_HOOKS
  static void ForceSchwartzianPartialFailureForTesting(bool force);
  static void ResetBatchedPartialSortInvocationCountForTesting();
  [[nodiscard]] static uint64_t BatchedPartialSortInvocationCountForTesting();
#endif

  /**
   * @brief Sort and apply LIMIT/OFFSET to results
   *
   * Performance optimization:
   * - Uses partial_sort when OFFSET + LIMIT is less than half of the input
   * - Uses a Schwartzian transform for sufficiently large inputs, bounded by
   *   the internal memory ceiling
   * - Sorting happens BEFORE applying OFFSET/LIMIT
   * - May allocate O(N) temporary sort-key storage
   * - Thread-safe: uses read locks on DocumentStore
   *
   * Column validation:
   * - PRIMARY KEY: always valid
   * - Filter columns: validated with DocumentStore::HasFilterColumn
   * - Non-existent columns: return kQueryInvalidSort
   *
   * @param results Document IDs to sort (modified in-place)
   * @param doc_store Document store for retrieving sort values
   * @param query Query with ORDER BY, LIMIT, OFFSET clauses
   * @return Sorted and paginated document IDs
   */
  static mygram::utils::Expected<std::vector<DocId>, mygram::utils::Error> SortAndPaginate(
      std::vector<DocId>& results, const storage::DocumentStore& doc_store, const Query& query,
      const std::string& primary_key_column = "id");

  /**
   * @brief One page of @p matches in primary-key order, equal to SortAndPaginate's output
   *
   * Documents outside @p pk_order_exceptions are already in primary-key order by
   * DocID, so only the exceptions among the matches are sorted, and only their
   * first offset + limit. Take @p pk_order_exceptions after @p matches.
   *
   * @return nullopt when this path cannot answer and the caller must use the
   *         generic sorter: a primary key could not be read (concurrent delete)
   *         or the exception sort could not allocate. kInternalError for
   *         allocation failures the generic sorter would not survive either
   *         (splitting the matches, building the page).
   */
  static mygram::utils::Expected<std::optional<std::vector<DocId>>, mygram::utils::Error> PrimaryKeyOrderPage(
      const roaring_bitmap_t& matches, const roaring_bitmap_t& pk_order_exceptions,
      const storage::DocumentStore& doc_store, bool descending, uint32_t offset, uint32_t limit);

  /// Same as the bitmap overload for an ascending DocID vector.
  static mygram::utils::Expected<std::optional<std::vector<DocId>>, mygram::utils::Error> PrimaryKeyOrderPage(
      const std::vector<DocId>& ascending_matches, const roaring_bitmap_t& pk_order_exceptions,
      const storage::DocumentStore& doc_store, bool descending, uint32_t offset, uint32_t limit);

  /**
   * @brief Sort results by precomputed BM25 scores
   *
   * Uses partial_sort when limit is small relative to result set.
   *
   * @param results Document IDs (parallel to scores)
   * @param scores BM25 scores (parallel to results)
   * @param order Sort order (DESC = highest scores first)
   * @param limit Maximum results to return (0 = no limit)
   * @param offset Number of results to skip
   * @return Sorted and paginated document IDs
   */
  static std::vector<DocId> SortByScore(const std::vector<DocId>& results, const std::vector<double>& scores,
                                        SortOrder order, uint32_t limit, uint32_t offset);

 private:
  /**
   * @brief Threshold for using Schwartzian Transform optimization
   *
   * For result sets smaller than this threshold, the overhead of pre-computing
   * sort keys is not justified. Use traditional comparison-based sorting instead.
   *
   * Rationale:
   * - N < 100: ~664 comparisons → ~1,328 lookups (manageable)
   * - N >= 100: O(N log N) lookups vs O(N) pre-computation (significant win)
   */
  static constexpr size_t kSchwartzianTransformThreshold = 100;

  /**
   * @brief Maximum result size for Schwartzian Transform
   *
   * To prevent memory explosion, limit Schwartzian Transform to this size.
   * Beyond this, fall back to traditional sorting.
   *
   * Memory estimate: ~100 bytes per entry (DocId + string + overhead)
   * 50M entries ≈ 5GB temporary memory (acceptable for large servers)
   *
   * Raised from 5M to 50M to avoid lock contention in SortComparator
   * fallback path during parallel query execution.
   */
  static constexpr size_t kSchwartzianTransformMaxSize = 50'000'000;

  /**
   * @brief Batch size for oversized partial sorts.
   *
   * When the full Schwartzian entry array would exceed kSchwartzianTransformMaxSize,
   * partial sorts can still avoid comparator-side DocumentStore lookups by
   * precomputing keys in bounded batches and retaining only the top K entries.
   */
  static constexpr size_t kSchwartzianBatchSize = 1'000'000;

  /**
   * @brief Entry for Schwartzian Transform (pre-computed sort key)
   */
  struct SortEntry {
    DocId doc_id;
    std::string sort_key;
  };

  /**
   * @brief Get sort value for a document
   *
   * @param doc_id Document ID
   * @param doc_store Document store
   * @param order_by ORDER BY clause
   * @param primary_key_column Primary key column name (for distinguishing PK sort from filter sort)
   * @return Sort key as string (for comparison)
   */
  static std::string GetSortKey(DocId doc_id, const storage::DocumentStore& doc_store, const OrderByClause& order_by,
                                const std::string& primary_key_column = "id");

  /**
   * @brief Pre-compute sort keys for all DocIDs (Step 1 of Schwartzian Transform)
   *
   * Builds the SortEntry vector with pre-computed sort keys using batch lookups.
   * Shared by SortWithSchwartzianTransform and SortWithSchwartzianTransformPartial.
   *
   * @param results Document IDs to build sort keys for
   * @param doc_store Document store for retrieving sort values
   * @param order_by ORDER BY clause
   * @param primary_key_column Primary key column name
   * @param[out] entries Output vector of SortEntry (pre-allocated by caller)
   */
  static void PrecomputeSortKeys(const std::vector<DocId>& results, const storage::DocumentStore& doc_store,
                                 const OrderByClause& order_by, const std::string& primary_key_column,
                                 std::vector<SortEntry>& entries, bool* primary_key_missing = nullptr);

  /**
   * @brief Sort using Schwartzian Transform (pre-compute sort keys)
   *
   * This optimization eliminates repeated GetPrimaryKey()/GetSortKey() calls
   * during sorting by pre-computing all sort keys once, then sorting based on
   * the pre-computed keys.
   *
   * Performance characteristics:
   * - Traditional sort: O(N log N) comparisons × O(1) lock+hash = O(N log N) lookups
   * - Schwartzian Transform: O(N) lookups + O(N log N) string comparisons
   *
   * Expected improvement: 30-50% reduction in sort time for N >= 10,000
   *
   * Memory overhead: ~50 bytes per entry × N (temporary allocation)
   *
   * @param results Document IDs to sort
   * @param doc_store Document store for retrieving sort keys
   * @param order_by ORDER BY clause (must be primary key)
   * @param primary_key_column Primary key column name (for distinguishing PK sort from filter sort)
   * @return Sorted document IDs
   */
  static std::vector<DocId> SortWithSchwartzianTransform(const std::vector<DocId>& results,
                                                         const storage::DocumentStore& doc_store,
                                                         const OrderByClause& order_by,
                                                         const std::string& primary_key_column = "id");

  /// @param primary_key_missing When non-null and ordering by primary key, set
  ///        to true (and nothing returned) if a document's primary key is gone
  static std::vector<DocId> SortWithBatchedSchwartzianTransformPartial(
      const std::vector<DocId>& results, const storage::DocumentStore& doc_store, const OrderByClause& order_by,
      const std::string& primary_key_column, size_t top_k, bool* primary_key_missing = nullptr);

  /**
   * @brief Merge the in-order part and the exception part into one page
   *
   * @param ordered_count Matches outside the exception set
   * @param ordered_at Ascending-DocID rank -> DocID within that part
   * @param exception_matches Matches inside the exception set, ascending
   * @return The page, or nullopt when a matched document has no primary key
   */
  static std::optional<std::vector<DocId>> MergePrimaryKeyOrderPage(size_t ordered_count,
                                                                    const std::function<DocId(size_t)>& ordered_at,
                                                                    const std::vector<DocId>& exception_matches,
                                                                    const storage::DocumentStore& doc_store,
                                                                    bool descending, uint32_t offset, uint32_t limit);

  /**
   * @brief Compare function for sorting
   */
  struct SortComparator {
    const storage::DocumentStore& doc_store_;  // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    const OrderByClause& order_by_;            // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    const std::string& primary_key_column_;    // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    bool ascending_;

    SortComparator(const storage::DocumentStore& doc_store, const OrderByClause& order_by,
                   const std::string& primary_key_column)
        : doc_store_(doc_store),
          order_by_(order_by),
          primary_key_column_(primary_key_column),
          ascending_(order_by.order == SortOrder::ASC) {}

    bool operator()(DocId lhs, DocId rhs) const;
  };
};

}  // namespace mygramdb::query
