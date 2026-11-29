/**
 * @file result_sorter.cpp
 * @brief Result sorting implementation
 */

#include "query/result_sorter.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <variant>

#include "query/query_parser_internal.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/roaring_bitmap_ptr.h"
#include "utils/structured_log.h"

namespace mygramdb::query {

using internal::EqualsIgnoreCase;

namespace {

// Format widths for zero-padded strings
constexpr int kNumericWidth = 20;
constexpr int kDoubleWidth = 20;

// Leading domain tag for FilterValueToSortKey's signed/unsigned integer
// family. Every int64_t (and smaller signed types) and every uint64_t value
// representable as int64_t share this tag and a sign-bit-XOR magnitude, so a
// legacy dump mixing uint64_t and int64_t timestamps for the same logical
// epoch still sorts chronologically together. A uint64_t value that exceeds
// INT64_MAX has no representation in that shared space at all and gets
// kLargeUnsignedDomainTag with a plain decimal magnitude instead; comparing
// the tag bytes first before either magnitude keeps the two groups from ever
// overlapping (see FilterValueToSortKey's comment for why the earlier,
// untagged encoding collided).
constexpr char kIntegerDomainTag = '0';
constexpr char kLargeUnsignedDomainTag = '1';

// Buffer size for std::to_chars: max uint64_t is 20 digits + null terminator
constexpr size_t kToCharsBufferSize = 21;

// Partial sort threshold: use partial_sort when needed elements < 50% of total
constexpr double kPartialSortThreshold = 0.5;

#ifdef MYGRAMDB_QUERY_TEST_HOOKS
std::atomic<bool> g_force_schwartzian_partial_failure{false};
std::atomic<uint64_t> g_batched_partial_sort_invocation_count{0};
#endif

bool CompareDocIdTie(DocId lhs, DocId rhs, bool ascending) {
  return ascending ? (lhs < rhs) : (lhs > rhs);
}

bool CompareSortKeys(const std::string& key_lhs, const std::string& key_rhs, DocId lhs, DocId rhs, bool ascending) {
  int cmp = key_lhs.compare(key_rhs);
  if (cmp != 0) {
    return ascending ? (cmp < 0) : (cmp > 0);
  }
  return CompareDocIdTie(lhs, rhs, ascending);
}

template <typename SortEntryLike>
bool CompareSortEntries(const SortEntryLike& lhs, const SortEntryLike& rhs, bool ascending) {
  return CompareSortKeys(lhs.sort_key, rhs.sort_key, lhs.doc_id, rhs.doc_id, ascending);
}

/**
 * @brief Convert uint64_t to zero-padded string using std::to_chars (locale-independent)
 *
 * This is ~10x faster than snprintf for parallel execution because:
 * - No locale lookup (localeconv_l)
 * - No os_unfair_lock contention
 *
 * @param num Number to convert
 * @param width Target width (will be zero-padded)
 * @return Zero-padded string
 */
inline std::string ToZeroPaddedString(uint64_t num, int width) {
  // Buffer large enough for max uint64_t (20 digits)
  std::array<char, kToCharsBufferSize> buf{};
  // std::to_chars requires pointer range; buf.data() + buf.size() is idiomatic end pointer
  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
  auto [ptr, ec] = std::to_chars(buf.data(), buf.data() + buf.size(), num);

  if (ec != std::errc()) {
    // Fallback (should never happen for valid uint64_t)
    return std::to_string(num);
  }

  auto num_digits = static_cast<size_t>(ptr - buf.data());
  auto target_width = static_cast<size_t>(width);

  if (num_digits >= target_width) {
    return {buf.data(), num_digits};
  }

  // Zero-pad on the left
  std::string result(target_width, '0');
  // std::copy destination requires pointer arithmetic for offset positioning
  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
  std::copy(buf.data(), ptr, result.data() + (target_width - num_digits));
  return result;
}

/**
 * @brief Convert uint32_t to zero-padded string using std::to_chars
 */
inline std::string ToZeroPaddedString(uint32_t num, int width) {
  return ToZeroPaddedString(static_cast<uint64_t>(num), width);
}

/**
 * @brief Convert signed integer to zero-padded string using sign-bit XOR
 *
 * Uses XOR with (1ULL << 63) to flip the sign bit, mapping:
 *   INT64_MIN → 0x0000000000000000 (smallest)
 *   -1        → 0x7FFFFFFFFFFFFFFF
 *   0         → 0x8000000000000000
 *   INT64_MAX → 0xFFFFFFFFFFFFFFFF (largest)
 *
 * This preserves total order and avoids signed overflow (undefined behavior).
 *
 * @param num Signed number to convert
 * @param width Target width (will be zero-padded)
 * @return Zero-padded string
 */
inline std::string ToZeroPaddedSignedString(int64_t num, int width) {
  auto adjusted = static_cast<uint64_t>(static_cast<uint64_t>(num) ^ (1ULL << 63));
  return ToZeroPaddedString(adjusted, width);
}

/**
 * @brief Convert double to a sort key string using IEEE 754 bit-level transformation
 *
 * Uses a bit-level transformation that preserves total order for doubles:
 * 1. Bit-cast the double to uint64_t via memcpy
 * 2. If negative (sign bit set): flip all bits (~bits)
 * 3. If positive (sign bit clear): flip only the sign bit (bits ^ (1ULL << 63))
 *
 * This maps negative doubles to lower uint64_t values and positive doubles to
 * higher values, preserving correct ordering within each group.
 *
 * @param value Double value to convert
 * @param width Target total width for zero-padded output
 * @return Zero-padded string representation that sorts correctly for all doubles
 */
inline std::string ToZeroPaddedDoubleString(double value, int width) {
  uint64_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));

  if ((bits & (1ULL << 63)) != 0) {
    // Negative: flip all bits
    bits = ~bits;
  } else {
    // Positive (including +0): flip sign bit
    bits ^= (1ULL << 63);
  }

  return ToZeroPaddedString(bits, width);
}

/**
 * @brief Parse a numeric primary key string and return zero-padded sort key
 *
 * Uses std::from_chars for no-throw, no-allocation numeric parsing.
 *
 * @param pk_str Primary key string (must be all-digit)
 * @return Zero-padded string if successfully parsed, std::nullopt otherwise
 */
std::optional<std::string> ParseNumericPrimaryKey(std::string_view pk_str) {
  uint64_t num = 0;
  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
  auto [ptr, ec] = std::from_chars(pk_str.data(), pk_str.data() + pk_str.size(), num);
  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
  if (ec == std::errc() && ptr == pk_str.data() + pk_str.size()) {
    return ToZeroPaddedString(num, kNumericWidth);
  }
  return std::nullopt;
}

/**
 * @brief Build the sort key for a primary key string
 *
 * All-digit keys that fit in uint64_t become zero-padded so that lexicographic
 * comparison matches numeric order; every other key is used as-is. Mapping the
 * whole value space into a single key space is what makes comparison a strict
 * weak ordering when numeric and non-numeric keys are mixed.
 *
 * @param pk_str Primary key string
 * @return Sort key string
 */
std::string MakePrimaryKeySortKey(std::string_view pk_str) {
  if (!pk_str.empty() &&
      std::all_of(pk_str.begin(), pk_str.end(), [](unsigned char chr) { return std::isdigit(chr) != 0; })) {
    auto padded = ParseNumericPrimaryKey(pk_str);
    if (padded.has_value()) {
      return padded.value();
    }
  }
  return std::string(pk_str);
}

/**
 * @brief Convert a FilterValue variant to a sort-key string
 *
 * Centralizes the conversion logic used by GetSortKey, SortWithSchwartzianTransform,
 * and SortWithSchwartzianTransformPartial.
 *
 * Performance note: This converts numeric types to zero-padded strings for
 * lexicographic comparison. While direct numeric comparison would avoid O(N)
 * string allocations, the Schwartzian Transform requires a uniform key type
 * for the pre-computed key array. Supporting mixed-type sort keys (string vs
 * int64_t vs double) would require a tagged union or std::variant<string,
 * int64_t, double> with a custom comparator, adding complexity for marginal
 * gain. The bit-level transformations (sign-bit XOR for integers, IEEE 754
 * flip for doubles) preserve total order correctly in the string domain.
 * The SortComparator keeps a direct numeric comparison for primary key ordering
 * where both keys are numeric (see operator()).
 */
static std::string FilterValueToSortKey(const storage::FilterValue& val) {
  return std::visit(
      [](const auto& arg) -> std::string {
        using T = std::decay_t<decltype(arg)>;
        if constexpr (std::is_same_v<T, std::monostate>) {
          return "";  // NULL
        } else if constexpr (std::is_same_v<T, bool>) {
          return arg ? "1" : "0";
        } else if constexpr (std::is_same_v<T, std::string>) {
          return arg;
        } else if constexpr (std::is_same_v<T, storage::TimeValue>) {
          return ToZeroPaddedSignedString(arg.seconds, kNumericWidth);
        } else {
          if constexpr (std::is_same_v<T, double>) {
            return ToZeroPaddedDoubleString(arg, kDoubleWidth);
          } else if constexpr (std::is_signed_v<T>) {
            return kIntegerDomainTag + ToZeroPaddedSignedString(static_cast<int64_t>(arg), kNumericWidth);
          } else {
            // See kIntegerDomainTag/kLargeUnsignedDomainTag's doc comment.
            const uint64_t value = static_cast<uint64_t>(arg);
            if (value <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
              return kIntegerDomainTag + ToZeroPaddedSignedString(static_cast<int64_t>(value), kNumericWidth);
            }
            return kLargeUnsignedDomainTag + ToZeroPaddedString(value, kNumericWidth);
          }
        }
      },
      val);
}

/**
 * @brief Apply offset and limit to a sorted results vector
 *
 * @param results Sorted document IDs
 * @param offset Number of results to skip
 * @param limit Maximum number of results to return
 * @return Paginated slice of results
 */
static std::vector<DocId> ApplyOffsetLimit(const std::vector<DocId>& results, uint32_t offset, uint32_t limit) {
  size_t start = std::min(static_cast<size_t>(offset), results.size());
  size_t end = std::min(start + static_cast<size_t>(limit), results.size());
  return std::vector<DocId>(results.begin() + static_cast<std::ptrdiff_t>(start),
                            results.begin() + static_cast<std::ptrdiff_t>(end));
}

}  // namespace

std::string ResultSorter::GetSortKey(DocId doc_id, const storage::DocumentStore& doc_store,
                                     const OrderByClause& order_by, const std::string& primary_key_column) {
  // If ordering by primary key (empty column name or explicit primary key column name)
  if (order_by.IsPrimaryKey() || EqualsIgnoreCase(order_by.column, primary_key_column)) {
    // Get primary key as sort key
    auto pk_opt = doc_store.GetPrimaryKey(doc_id);
    if (pk_opt.has_value()) {
      return MakePrimaryKeySortKey(pk_opt.value());
    }
    // Fallback: use DocID itself (numeric)
    // Pre-pad to avoid repeated string allocation in comparator
    // Using std::to_chars (locale-independent, no lock contention)
    return ToZeroPaddedString(doc_id, kNumericWidth);
  }

  // Ordering by filter column
  auto filter_val = doc_store.GetFilterValue(doc_id, order_by.column);
  if (!filter_val.has_value()) {
    // Filter column not found: treat as NULL (empty string)
    // NULL values sort first in ascending order, last in descending order
    // Note: PK column name match is already handled by the first if-block above.
    return "";
  }

  // Convert FilterValue to string for comparison
  return FilterValueToSortKey(filter_val.value());
}

void ResultSorter::PrecomputeSortKeys(const std::vector<DocId>& results, const storage::DocumentStore& doc_store,
                                      const OrderByClause& order_by, const std::string& primary_key_column,
                                      std::vector<SortEntry>& entries, bool* primary_key_missing) {
  bool is_pk_order = order_by.IsPrimaryKey() || EqualsIgnoreCase(order_by.column, primary_key_column);

  if (is_pk_order) {
    // Batch primary key lookup: single lock acquisition for all keys
    auto primary_keys = doc_store.GetPrimaryKeysBatch(results);
    for (size_t i = 0; i < results.size(); ++i) {
      const auto& primary_key = primary_keys[i];
      if (primary_key_missing != nullptr && !primary_key.has_value()) {
        *primary_key_missing = true;
        return;
      }
      std::string sort_key =
          primary_key.has_value() ? MakePrimaryKeySortKey(*primary_key) : ToZeroPaddedString(results[i], kNumericWidth);
      entries.push_back({results[i], std::move(sort_key)});
    }
  } else {
    // Batch filter value lookup: single lock acquisition
    auto batch_values = doc_store.GetFilterValuesBatch(results, order_by.column);
    for (size_t i = 0; i < results.size(); ++i) {
      std::string sort_key;
      if (batch_values[i].has_value()) {
        sort_key = FilterValueToSortKey(batch_values[i].value());
      }
      entries.push_back({results[i], std::move(sort_key)});
    }
  }
}

std::vector<DocId> ResultSorter::SortWithSchwartzianTransform(const std::vector<DocId>& results,
                                                              const storage::DocumentStore& doc_store,
                                                              const OrderByClause& order_by,
                                                              const std::string& primary_key_column) {
  // Schwartzian Transform: Pre-compute sort keys once, then sort
  // This eliminates repeated GetPrimaryKey() calls during O(N log N) comparisons
  //
  // Performance improvement:
  // - Before: N log N comparisons × 2 GetPrimaryKey() calls = 2N log N lock acquisitions
  // - After:  N GetPrimaryKey() calls + N log N string comparisons (no locks)
  // - For N=10,000: ~265,000 lock acquisitions → 10,000 lock acquisitions (96% reduction)

  std::vector<SortEntry> entries;
  try {
    entries.reserve(results.size());
  } catch (const std::bad_alloc&) {
    // Memory allocation failed - fall back to traditional sort
    mygram::utils::StructuredLog()
        .Event("sort_fallback")
        .Field("reason", "memory_allocation_failed")
        .Field("size", static_cast<uint64_t>(results.size()))
        .Warn();

    // Fallback: use traditional in-place sort (no pre-allocation needed)
    std::vector<DocId> sorted_results = results;
    SortComparator comparator(doc_store, order_by, primary_key_column);
    std::sort(sorted_results.begin(), sorted_results.end(), comparator);
    return sorted_results;
  }

  // Step 1: Pre-compute sort keys for all DocIDs (O(N) lookups)
  PrecomputeSortKeys(results, doc_store, order_by, primary_key_column, entries);

  // Step 2: Sort by pre-computed keys (O(N log N) string comparisons, no lock acquisitions)
  bool ascending = (order_by.order == SortOrder::ASC);
  std::sort(entries.begin(), entries.end(), [ascending](const SortEntry& lhs, const SortEntry& rhs) {
    return CompareSortEntries(lhs, rhs, ascending);
  });

  // Step 3: Extract sorted DocIDs (O(N))
  std::vector<DocId> sorted_results;
  sorted_results.reserve(entries.size());
  for (const auto& entry : entries) {
    sorted_results.push_back(entry.doc_id);
  }

  return sorted_results;
}

std::vector<DocId> ResultSorter::SortWithBatchedSchwartzianTransformPartial(const std::vector<DocId>& results,
                                                                            const storage::DocumentStore& doc_store,
                                                                            const OrderByClause& order_by,
                                                                            const std::string& primary_key_column,
                                                                            size_t top_k, bool* primary_key_missing) {
  if (results.empty() || top_k == 0) {
    return {};
  }

#ifdef MYGRAMDB_QUERY_TEST_HOOKS
  g_batched_partial_sort_invocation_count.fetch_add(1, std::memory_order_relaxed);
  if (g_force_schwartzian_partial_failure.load(std::memory_order_relaxed)) {
    return {};
  }
#endif

  top_k = std::min(top_k, results.size());
  const bool ascending = (order_by.order == SortOrder::ASC);
  const auto entry_less = [ascending](const SortEntry& lhs, const SortEntry& rhs) {
    return CompareSortEntries(lhs, rhs, ascending);
  };

  std::vector<SortEntry> top_entries;
  try {
    top_entries.reserve(top_k);
  } catch (const std::bad_alloc&) {
    mygram::utils::StructuredLog()
        .Event("sort_fallback")
        .Field("reason", "batched_topk_allocation_failed")
        .Field("top_k", static_cast<uint64_t>(top_k))
        .Error();
    return {};
  }

  for (size_t offset = 0; offset < results.size(); offset += kSchwartzianBatchSize) {
    size_t batch_size = std::min(kSchwartzianBatchSize, results.size() - offset);
    std::vector<DocId> batch(results.begin() + static_cast<std::ptrdiff_t>(offset),
                             results.begin() + static_cast<std::ptrdiff_t>(offset + batch_size));

    std::vector<SortEntry> batch_entries;
    try {
      batch_entries.reserve(batch.size());
    } catch (const std::bad_alloc&) {
      mygram::utils::StructuredLog()
          .Event("sort_fallback")
          .Field("reason", "batched_sort_allocation_failed")
          .Field("batch_size", static_cast<uint64_t>(batch.size()))
          .Error();
      return {};
    }

    PrecomputeSortKeys(batch, doc_store, order_by, primary_key_column, batch_entries, primary_key_missing);
    if (primary_key_missing != nullptr && *primary_key_missing) {
      return {};
    }
    top_entries.insert(top_entries.end(), std::make_move_iterator(batch_entries.begin()),
                       std::make_move_iterator(batch_entries.end()));

    if (top_entries.size() > top_k) {
      std::partial_sort(top_entries.begin(), top_entries.begin() + static_cast<std::ptrdiff_t>(top_k),
                        top_entries.end(), entry_less);
      top_entries.resize(top_k);
    }
  }

  std::sort(top_entries.begin(), top_entries.end(), entry_less);

  std::vector<DocId> sorted_results;
  sorted_results.reserve(top_entries.size());
  for (const auto& entry : top_entries) {
    sorted_results.push_back(entry.doc_id);
  }

  return sorted_results;
}

bool ResultSorter::SortComparator::operator()(DocId lhs, DocId rhs) const {
  // Optimization: for primary key ordering, try numeric comparison first
  // This avoids string allocation for numeric primary keys
  // Check both empty column (shorthand) and explicit primary key column name
  if (order_by_.IsPrimaryKey() || EqualsIgnoreCase(order_by_.column, primary_key_column_)) {
    auto pk_lhs = doc_store_.GetPrimaryKey(lhs);
    auto pk_rhs = doc_store_.GetPrimaryKey(rhs);

    if (pk_lhs.has_value() && pk_rhs.has_value()) {
      const auto& str_lhs = pk_lhs.value();
      const auto& str_rhs = pk_rhs.value();

      // Fast path: both keys parse as whole uint64_t values, which is exactly the
      // case where MakePrimaryKeySortKey zero-pads both to the same width, so a
      // numeric comparison yields the same answer without allocating.
      if (!str_lhs.empty() && !str_rhs.empty()) {
        uint64_t num_lhs = 0;
        uint64_t num_rhs = 0;
        auto [ptr_lhs, ec_lhs] = std::from_chars(str_lhs.data(), str_lhs.data() + str_lhs.size(), num_lhs);
        auto [ptr_rhs, ec_rhs] = std::from_chars(str_rhs.data(), str_rhs.data() + str_rhs.size(), num_rhs);
        if (ec_lhs == std::errc{} && ptr_lhs == str_lhs.data() + str_lhs.size() && ec_rhs == std::errc{} &&
            ptr_rhs == str_rhs.data() + str_rhs.size()) {
          if (num_lhs == num_rhs) {
            return CompareDocIdTie(lhs, rhs, ascending_);
          }
          return ascending_ ? (num_lhs < num_rhs) : (num_lhs > num_rhs);
        }
      }

      // At least one key is non-numeric. Comparing the raw strings would put the
      // two sides in different key spaces and break transitivity, so derive the
      // same keys the pre-computed path uses.
      return CompareSortKeys(MakePrimaryKeySortKey(str_lhs), MakePrimaryKeySortKey(str_rhs), lhs, rhs, ascending_);
    }

    // A missing primary key falls back to a key derived from the DocId; deriving
    // it for both sides keeps a partially populated result set in one key space.
    std::string key_lhs =
        pk_lhs.has_value() ? MakePrimaryKeySortKey(pk_lhs.value()) : ToZeroPaddedString(lhs, kNumericWidth);
    std::string key_rhs =
        pk_rhs.has_value() ? MakePrimaryKeySortKey(pk_rhs.value()) : ToZeroPaddedString(rhs, kNumericWidth);
    return CompareSortKeys(key_lhs, key_rhs, lhs, rhs, ascending_);
  }

  // For filter columns, we need to get the filter values
  // This generates strings for numeric types, but it's unavoidable
  std::string key_lhs = GetSortKey(lhs, doc_store_, order_by_, primary_key_column_);
  std::string key_rhs = GetSortKey(rhs, doc_store_, order_by_, primary_key_column_);

  return CompareSortKeys(key_lhs, key_rhs, lhs, rhs, ascending_);
}

mygram::utils::Expected<std::vector<DocId>, mygram::utils::Error> ResultSorter::SortAndPaginate(
    std::vector<DocId>& results, const storage::DocumentStore& doc_store, const Query& query,
    const std::string& primary_key_column) {
  using mygram::utils::Error;
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  // No results to sort
  if (results.empty()) {
    return std::vector<DocId>{};
  }

  // Determine ORDER BY clause (default: primary key DESC)
  OrderByClause order_by;
  if (query.order_by.has_value()) {
    order_by = query.order_by.value();
  } else {
    // Default: primary key DESC
    order_by.column = "";  // Empty = primary key
    order_by.order = SortOrder::DESC;
  }

  if (order_by.IsScoreSort()) {
    return MakeUnexpected(MakeError(ErrorCode::kQueryInvalidSort, "SORT _score requires BM25-aware search path"));
  }

  if (!order_by.IsPrimaryKey() && !EqualsIgnoreCase(order_by.column, primary_key_column)) {
    if (auto resolved_column = doc_store.ResolveFilterColumnName(order_by.column)) {
      order_by.column = *resolved_column;
    }
  }

  // Column validation: lightweight check (only first few documents)
  // - Primary key (empty column name or explicit primary key column name): always valid
  // - Filter column: check existence in a sample of documents
  // - Performance: O(min(N, sample_size)) instead of O(N)
  // - Thread safety: uses read lock, but column may be added/removed between check and sort
  //   (This is acceptable - non-existent columns are treated as NULL)
  bool is_primary_key_order = order_by.IsPrimaryKey() || EqualsIgnoreCase(order_by.column, primary_key_column);
  if (!is_primary_key_order && !results.empty()) {
    // Use HasFilterColumn for O(1) validation instead of sampling documents
    bool column_found_as_filter = doc_store.HasFilterColumn(order_by.column);
    bool column_found_as_primary_key = false;

    // If not found as filter column, check if the column name matches the primary key column
    // This allows sorting by primary key column name (e.g., SORT id DESC)
    if (!column_found_as_filter) {
      column_found_as_primary_key = (EqualsIgnoreCase(order_by.column, primary_key_column));
    }

    if (!column_found_as_filter && !column_found_as_primary_key) {
      // Error: column not found
      // Return error since this likely indicates a typo in the column name
      mygram::utils::StructuredLog()
          .Event("query_error")
          .Field("type", "order_by_column_not_found")
          .Field("column", order_by.column)
          .Error();

      return MakeUnexpected(MakeError(
          ErrorCode::kQueryInvalidSort,
          "Sort column '" + order_by.column +
              "' not found. Column does not exist as filter column or primary key. Check column name spelling."));
    }
    if (!column_found_as_filter && column_found_as_primary_key) {
      // Info: sorting by primary key column name (not filter column)
      mygram::utils::StructuredLog().Event("sort_by_primary_key_column").Field("column", order_by.column).Debug();
    }
  }

  // Performance optimization: use partial_sort when LIMIT is specified
  // This only sorts the top K elements instead of the entire array
  // For large datasets (e.g., 1M docs with 800K hits), this is critical
  // Check for overflow in offset + limit and clamp to results.size()
  uint64_t total_needed_64 = static_cast<uint64_t>(query.offset) + static_cast<uint64_t>(query.limit);
  // Clamp to min(total_needed_64, results.size()) to avoid out-of-bounds access
  size_t total_needed = (total_needed_64 > results.size()) ? results.size() : static_cast<size_t>(total_needed_64);

  // Use partial_sort aggressively when total_needed is significantly smaller than result size
  // Threshold: if we need less than 50% of results, use partial_sort
  // For 800K results with LIMIT 100, partial_sort is ~3x faster (O(N*log(K)) vs O(N*log(N)))
  auto results_size_double = static_cast<double>(results.size());
  auto total_needed_double = static_cast<double>(total_needed);
  bool use_partial_sort =
      (total_needed < results.size() && total_needed_double < results_size_double * kPartialSortThreshold);

  // Decide whether to use Schwartzian Transform optimization
  // Benefits: Eliminates repeated GetSortKey() calls (96%+ reduction in lock acquisitions)
  // Trade-offs: Requires O(N) temporary memory
  //
  // Use Schwartzian Transform when:
  // 1. Result set is large enough (N >= 100) to justify overhead
  // 2. Result set is not too large (N <= 5M) to avoid memory explosion
  //
  // Schwartzian Transform now supports both full sort and partial_sort.
  bool use_schwartzian =
      (results.size() >= kSchwartzianTransformThreshold && results.size() <= kSchwartzianTransformMaxSize);

  if (use_partial_sort) {
    // Bound temporary sort-key storage by processing the input in batches and
    // retaining only the requested top K between batches.
    auto sorted_results =
        SortWithBatchedSchwartzianTransformPartial(results, doc_store, order_by, primary_key_column, total_needed);

    if (!sorted_results.empty()) {
      mygram::utils::StructuredLog()
          .Event("result_sort_strategy")
          .Field("strategy", "schwartzian_batched_partial_sort")
          .Field("needed", static_cast<uint64_t>(total_needed))
          .Field("result_count", static_cast<uint64_t>(results.size()))
          .Trace();

      return ApplyOffsetLimit(sorted_results, query.offset, query.limit);
    }

    mygram::utils::StructuredLog()
        .Event("result_sort_strategy")
        .Field("strategy", "schwartzian_batched_failed_fallback")
        .Trace();
    try {
      SortComparator comparator(doc_store, order_by, primary_key_column);
      std::partial_sort(results.begin(), results.begin() + static_cast<std::ptrdiff_t>(total_needed), results.end(),
                        comparator);
    } catch (const std::bad_alloc&) {
      return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Insufficient memory to sort search results"));
    }
    return ApplyOffsetLimit(results, query.offset, query.limit);
  } else if (use_schwartzian) {
    // Schwartzian Transform: Pre-compute sort keys, then full sort
    // Expected: 30-50% reduction in sort time for N >= 10,000
    // Memory: ~100 bytes per entry × N (temporary allocation)
    auto sorted_results = SortWithSchwartzianTransform(results, doc_store, order_by, primary_key_column);
    results = std::move(sorted_results);

    mygram::utils::StructuredLog()
        .Event("result_sort_strategy")
        .Field("strategy", "schwartzian_full_sort")
        .Field("result_count", static_cast<uint64_t>(results.size()))
        .Trace();
  } else {
    // Full sort: O(N * log(N))
    // Use when result set is too small for Schwartzian Transform (< 100)
    // Lock contention is minimal for small result sets
    SortComparator comparator(doc_store, order_by, primary_key_column);
    std::sort(results.begin(), results.end(), comparator);

    mygram::utils::StructuredLog()
        .Event("result_sort_strategy")
        .Field("strategy", "traditional_full_sort")
        .Field("result_count", static_cast<uint64_t>(results.size()))
        .Trace();
  }

  // Apply OFFSET and LIMIT after sorting
  return ApplyOffsetLimit(results, query.offset, query.limit);
}

mygram::utils::Expected<std::optional<std::vector<DocId>>, mygram::utils::Error> ResultSorter::MergePrimaryKeyOrderPage(
    size_t ordered_count, const std::function<DocId(size_t)>& ordered_at, const std::vector<DocId>& exception_matches,
    const storage::DocumentStore& doc_store, bool descending, uint32_t offset, uint32_t limit) {
  using PageResult = std::optional<std::vector<DocId>>;
  const size_t total = ordered_count + exception_matches.size();
  if (static_cast<size_t>(offset) >= total || limit == 0) {
    return PageResult{std::vector<DocId>{}};
  }
  const size_t needed = std::min(static_cast<size_t>(static_cast<uint64_t>(offset) + limit), total);
  const bool ascending = !descending;

  // First `needed` exceptions in page order; later ones can never reach the page.
  std::vector<DocId> sorted_exceptions;
  if (!exception_matches.empty()) {
    OrderByClause order_by;
    order_by.order = descending ? SortOrder::DESC : SortOrder::ASC;
    bool primary_key_missing = false;
    sorted_exceptions = SortWithBatchedSchwartzianTransformPartial(
        exception_matches, doc_store, order_by, "", std::min(needed, exception_matches.size()), &primary_key_missing);
    if (primary_key_missing || sorted_exceptions.empty()) {
      return PageResult{};
    }
  }

  const auto ordered_doc = [&](size_t rank) { return ordered_at(descending ? ordered_count - 1 - rank : rank); };
  const auto sort_key = [&](DocId doc_id) -> std::optional<std::string> {
    auto primary_key = doc_store.GetPrimaryKey(doc_id);
    if (!primary_key.has_value()) {
      return std::nullopt;
    }
    return MakePrimaryKeySortKey(*primary_key);
  };
  // Whether exception rank `exception_rank` comes before ordered rank `ordered_rank`.
  bool key_missing = false;
  const auto exception_first = [&](size_t exception_rank, size_t ordered_rank) {
    const DocId exception_doc = sorted_exceptions[exception_rank];
    const DocId ordered = ordered_doc(ordered_rank);
    const auto exception_key = sort_key(exception_doc);
    const auto ordered_key = sort_key(ordered);
    if (!exception_key.has_value() || !ordered_key.has_value()) {
      key_missing = true;
      return false;
    }
    return CompareSortKeys(*exception_key, *ordered_key, exception_doc, ordered, ascending);
  };

  // Count the exceptions among the first `offset` merged documents.
  size_t low = static_cast<size_t>(offset) > ordered_count ? offset - ordered_count : 0;
  size_t high = std::min(static_cast<size_t>(offset), sorted_exceptions.size());
  while (low < high) {
    const size_t mid = low + ((high - low) / 2);
    if (exception_first(mid, offset - mid - 1)) {
      low = mid + 1;
    } else {
      high = mid;
    }
    if (key_missing) {
      return PageResult{};
    }
  }

  size_t exception_rank = low;
  size_t ordered_rank = offset - low;
  std::vector<DocId> page;
  page.reserve(needed - offset);
  while (page.size() < needed - offset) {
    const bool take_exception = exception_rank < sorted_exceptions.size() &&
                                (ordered_rank >= ordered_count || exception_first(exception_rank, ordered_rank));
    if (key_missing) {
      return PageResult{};
    }
    page.push_back(take_exception ? sorted_exceptions[exception_rank++] : ordered_doc(ordered_rank++));
  }
  return PageResult{std::move(page)};
}

mygram::utils::Expected<std::optional<std::vector<DocId>>, mygram::utils::Error> ResultSorter::PrimaryKeyOrderPage(
    const roaring_bitmap_t& matches, const roaring_bitmap_t& pk_order_exceptions,
    const storage::DocumentStore& doc_store, bool descending, uint32_t offset, uint32_t limit) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;
  const mygram::utils::RoaringBitmapPtr ordered(roaring_bitmap_andnot(&matches, &pk_order_exceptions));
  const mygram::utils::RoaringBitmapPtr exceptions(roaring_bitmap_and(&matches, &pk_order_exceptions));
  if (ordered == nullptr || exceptions == nullptr) {
    return MakeUnexpected(MakeError(ErrorCode::kInternalError, "Failed to split matches by primary-key order"));
  }
  try {
    std::vector<DocId> exception_matches(static_cast<size_t>(roaring_bitmap_get_cardinality(exceptions.get())));
    roaring_bitmap_to_uint32_array(exceptions.get(), exception_matches.data());
    const auto ordered_at = [&ordered](size_t rank) {
      uint32_t doc_id = 0;
      roaring_bitmap_select(ordered.get(), static_cast<uint32_t>(rank), &doc_id);
      return doc_id;
    };
    return MergePrimaryKeyOrderPage(static_cast<size_t>(roaring_bitmap_get_cardinality(ordered.get())), ordered_at,
                                    exception_matches, doc_store, descending, offset, limit);
  } catch (const std::bad_alloc&) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError,
                                                                  "Insufficient memory to page search results"));
  }
}

mygram::utils::Expected<std::optional<std::vector<DocId>>, mygram::utils::Error> ResultSorter::PrimaryKeyOrderPage(
    const std::vector<DocId>& ascending_matches, const roaring_bitmap_t& pk_order_exceptions,
    const storage::DocumentStore& doc_store, bool descending, uint32_t offset, uint32_t limit) {
  try {
    // No exception within the match range: every match is already in order, so skip the copy.
    if (ascending_matches.empty() ||
        roaring_bitmap_range_cardinality(&pk_order_exceptions, ascending_matches.front(),
                                         static_cast<uint64_t>(ascending_matches.back()) + 1) == 0) {
      const auto ordered_at = [&ascending_matches](size_t rank) { return ascending_matches[rank]; };
      return MergePrimaryKeyOrderPage(ascending_matches.size(), ordered_at, {}, doc_store, descending, offset, limit);
    }
    std::vector<DocId> ordered;
    std::vector<DocId> exception_matches;
    ordered.reserve(ascending_matches.size());
    for (DocId doc_id : ascending_matches) {
      (roaring_bitmap_contains(&pk_order_exceptions, doc_id) ? exception_matches : ordered).push_back(doc_id);
    }
    const auto ordered_at = [&ordered](size_t rank) { return ordered[rank]; };
    return MergePrimaryKeyOrderPage(ordered.size(), ordered_at, exception_matches, doc_store, descending, offset,
                                    limit);
  } catch (const std::bad_alloc&) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError,
                                                                  "Insufficient memory to page search results"));
  }
}

#ifdef MYGRAMDB_QUERY_TEST_HOOKS
void ResultSorter::ForceSchwartzianPartialFailureForTesting(bool force) {
  g_force_schwartzian_partial_failure.store(force, std::memory_order_relaxed);
}

void ResultSorter::ResetBatchedPartialSortInvocationCountForTesting() {
  g_batched_partial_sort_invocation_count.store(0, std::memory_order_release);
}

uint64_t ResultSorter::BatchedPartialSortInvocationCountForTesting() {
  return g_batched_partial_sort_invocation_count.load(std::memory_order_acquire);
}
#endif

std::vector<DocId> ResultSorter::SortByScore(const std::vector<DocId>& results, const std::vector<double>& scores,
                                             SortOrder order, uint32_t limit, uint32_t offset) {
  if (results.empty()) {
    return {};
  }

  // Build index-score pairs
  struct ScoreEntry {
    size_t index;
    DocId doc_id;
    double score;
  };

  std::vector<ScoreEntry> entries;
  entries.reserve(results.size());
  for (size_t i = 0; i < results.size(); ++i) {
    entries.push_back({i, results[i], scores[i]});
  }

  bool descending = (order == SortOrder::DESC);
  auto comparator = [descending](const ScoreEntry& lhs, const ScoreEntry& rhs) {
    if (lhs.score == rhs.score) {
      return descending ? (lhs.doc_id > rhs.doc_id) : (lhs.doc_id < rhs.doc_id);
    }
    return descending ? (lhs.score > rhs.score) : (lhs.score < rhs.score);
  };

  // Compute total needed for partial sort
  uint64_t total_needed_64 = static_cast<uint64_t>(offset) + static_cast<uint64_t>(limit);
  size_t total_needed =
      (limit == 0 || total_needed_64 > entries.size()) ? entries.size() : static_cast<size_t>(total_needed_64);

  auto entries_size_double = static_cast<double>(entries.size());
  auto total_needed_double = static_cast<double>(total_needed);
  bool use_partial =
      (total_needed < entries.size() && total_needed_double < entries_size_double * kPartialSortThreshold);

  if (use_partial) {
    std::partial_sort(entries.begin(), entries.begin() + static_cast<std::ptrdiff_t>(total_needed), entries.end(),
                      comparator);
  } else {
    std::sort(entries.begin(), entries.end(), comparator);
  }

  // Apply offset and limit
  size_t start = std::min(static_cast<size_t>(offset), entries.size());
  size_t end = (limit == 0) ? entries.size() : std::min(start + static_cast<size_t>(limit), entries.size());

  std::vector<DocId> sorted_results;
  sorted_results.reserve(end - start);
  for (size_t i = start; i < end; ++i) {
    sorted_results.push_back(results[entries[i].index]);
  }

  return sorted_results;
}

}  // namespace mygramdb::query
