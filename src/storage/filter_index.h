/**
 * @file filter_index.h
 * @brief Bitmap-based filter index for fast filter evaluation
 *
 * Keeps one Roaring bitmap per (column, stored value) in a map ordered by typed
 * value, plus one bitmap per column of the documents that store any value there
 * (NULL is never indexed). Equality, range and IS [NOT] NULL conditions are
 * answered by combining these bitmaps instead of visiting documents.
 */

#pragma once

#include <roaring/roaring.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/container/flat_hash_map.h"
#include "storage/document_store.h"
#include "types/doc_id.h"
#include "utils/hash_utils.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::storage {

/// Ordering operators a FilterIndex answers from its ordered value map.
enum class RangeOp : uint8_t { kGreater, kGreaterOrEqual, kLess, kLessOrEqual };

/**
 * @brief A query filter literal converted once per comparison class of stored value
 *
 * Every class goes through ConvertFilterValue, the converter ingest uses, so the
 * literal means what the stored value means. A class whose conversion failed is
 * empty: it matches nothing under = and the ordering operators, and keeps every
 * candidate under !=.
 */
struct FilterOperands {
  std::string text;
  std::optional<bool> boolean;
  std::optional<int64_t> signed_integer;
  std::optional<uint64_t> unsigned_integer;
  std::optional<double> real;
};

/// Convert @p literal into every comparison class.
FilterOperands BuildFilterOperands(std::string_view literal);

/**
 * @brief Whether a stored value satisfies an ordering operator against the operands
 *
 * The comparison class follows the stored type: integers and TimeValue seconds
 * compare by numeric value, doubles as double, strings by unsigned bytes against
 * the raw literal, bools as false < true. A missing class, NULL, and a NaN on
 * either side never match.
 */
bool FilterValueMatchesRange(const FilterValue& stored, RangeOp op, const FilterOperands& operands);

/**
 * @brief Whether a stored value equals the operands
 *
 * Integers and TimeValue seconds compare by numeric value, strings by bytes, and
 * doubles by object representation, so 0.0 differs from -0.0 and a NaN equals
 * itself. A missing class and NULL never match.
 */
bool FilterValueEquals(const FilterValue& stored, const FilterOperands& operands);

/**
 * @brief Bitmap-based filter index for filter acceleration
 *
 * Maintains per-(column, value) Roaring bitmaps and a per-column presence bitmap.
 * Thread-safe: uses internal shared_mutex for concurrent reader/writer access.
 *
 * Memory overhead: ~500KB for 100K docs x 5 columns x 10 values.
 */
class FilterIndex {
 public:
  FilterIndex() = default;
  ~FilterIndex() = default;

  // Non-copyable (owns its bitmaps)
  FilterIndex(const FilterIndex&) = delete;
  FilterIndex& operator=(const FilterIndex&) = delete;
  FilterIndex(FilterIndex&&) = delete;
  FilterIndex& operator=(FilterIndex&&) = delete;

  /// Add doc_id to bitmaps for each filter value.
  /// Bitmap storage is prepared before any membership changes, so allocation
  /// failure leaves the index unchanged and is reported to the caller.
  Expected<void, Error> AddDocument(DocId doc_id, const FilterMap& filters);

  /// Index every document of a store at once, into an index that holds none.
  /// On failure the index stays empty and the error is reported.
  /// @param column_names Column names by FilterColumnId
  /// @param documents Each document once; ascending DocIDs are the fast case
  Expected<void, Error> AddAll(const std::vector<std::string>& column_names,
                               const std::vector<std::pair<DocId, const DocumentFilterValues*>>& documents);

  /// Update bitmaps when filter values change.
  /// On failure the previous values remain untouched and the error is reported;
  /// the document is never left indexed under a partially applied new set.
  Expected<void, Error> UpdateDocument(DocId doc_id, const FilterMap& old_filters, const FilterMap& new_filters);

  /// Remove doc_id from all bitmaps for its filter values
  void RemoveDocument(DocId doc_id, const FilterMap& filters);

  /// Collect the doc ids indexed under (column, value) into @p doc_ids, ascending.
  /// The stored bitmap is read under the lock rather than copied, so there is no
  /// allocation whose failure could be mistaken for an unindexed value.
  /// @return true when the indexed value exists; false leaves @p doc_ids empty
  bool CollectEqDocIds(std::string_view column, std::string_view serialized_value, std::vector<DocId>& doc_ids) const;

  /// OR the documents storing any (non-NULL) value in @p column into @p destination.
  /// An unknown column contributes nothing.
  /// @return kInternalError when @p destination is null
  Expected<void, Error> OrPresentBitmapInto(std::string_view column, roaring_bitmap_t* destination) const;

  /// OR the documents whose value in @p column satisfies @p op against @p operand.
  /// Each stored type tag of the column is solved on its own, with the operand in
  /// that tag's comparison class (see FilterValueMatchesRange).
  /// @return kInternalError when @p destination is null or a working bitmap cannot be allocated;
  ///         @p destination may then hold a partial union
  Expected<void, Error> OrRangeBitmapInto(std::string_view column, RangeOp op, std::string_view operand,
                                          roaring_bitmap_t* destination) const;

  /// OR the documents whose value in @p column equals @p operand under any stored
  /// type (see FilterValueEquals). An unknown column contributes nothing.
  /// @return as OrRangeBitmapInto
  Expected<void, Error> OrEqualBitmapInto(std::string_view column, std::string_view operand,
                                          roaring_bitmap_t* destination) const;

  /// @brief Check if a column exists in the filter index
  bool HasColumn(std::string_view column) const;

  /// Resolve a live column name with exact-match preference and otherwise
  /// unambiguous ASCII case-insensitive matching.
  [[nodiscard]] std::optional<std::string> ResolveColumnName(std::string_view column) const;

  /// Clear all bitmaps
  void Clear();

  /// Estimate memory usage
  [[nodiscard]] size_t MemoryUsage() const;

  /// Serialize FilterValue to a comparable string key (type tag + value bytes)
  static std::string SerializeFilterValue(const FilterValue& value);

  /// Get all (serialized_value, doc_count) pairs for a column, by count descending, then by value ascending.
  /// Returns empty vector if column not found.
  [[nodiscard]] std::vector<std::pair<std::string, uint64_t>> GetColumnValueCounts(const std::string& column) const;

  /// Get (serialized_value, doc_count) pairs for a column, filtered by a result bitmap.
  /// Only includes values with non-zero count after filtering, in the order of GetColumnValueCounts.
  /// @param column Filter column name
  /// @param filter_bitmap Roaring bitmap of allowed doc_ids (e.g., search results)
  [[nodiscard]] std::vector<std::pair<std::string, uint64_t>> GetColumnValueCountsFiltered(
      const std::string& column, const roaring_bitmap_t* filter_bitmap) const;

  /// Deserialize a serialized filter value back to a human-readable display string.
  /// The output matches the string format users see in FILTER clause values.
  static std::string DeserializeToDisplayString(const std::string& serialized);

 private:
  // Lets tests inspect live entries without relying on map capacity.
  friend struct FilterIndexTestAccess;

  static constexpr size_t kSerializedValuePayloadBytes = sizeof(double) > sizeof(uint64_t) ? sizeof(double)
                                                                                           : sizeof(uint64_t);
  using SerializedValueStorage = std::array<char, kSerializedValuePayloadBytes>;

  struct SerializedValueProbe {
    uint8_t tag = 0;
    std::string_view payload;
  };

  /// Splits one tag's keys in two: those @c is_right accepts sort after the probe.
  /// @c is_right must be monotone (false then true) over the keys of @c tag it is used on.
  struct ValuePartition {
    uint8_t tag = 0;
    bool (*is_right)(const void* context, std::string_view payload) = nullptr;
    const void* context = nullptr;
  };

  /// Orders serialized values by (type tag, typed value, bytes). Within a tag,
  /// integers and TimeValue order numerically, strings by unsigned bytes, false
  /// before true; doubles numerically with equal values (+0.0, -0.0) by raw bits
  /// and NaN after every number, by raw bits. A key whose payload does not have
  /// its tag's width sorts after the well-formed keys of that tag, by bytes.
  struct SerializedValueLess {
    using is_transparent = void;

    bool operator()(std::string_view lhs, std::string_view rhs) const { return Compare(lhs, rhs) < 0; }
    bool operator()(std::string_view lhs, SerializedValueProbe rhs) const { return Compare(lhs, rhs) < 0; }
    bool operator()(SerializedValueProbe lhs, std::string_view rhs) const { return Compare(rhs, lhs) > 0; }
    bool operator()(std::string_view key, const ValuePartition& partition) const;
    bool operator()(const ValuePartition& partition, std::string_view key) const;

    static int Compare(std::string_view lhs, std::string_view rhs);
    static int Compare(std::string_view lhs, SerializedValueProbe rhs);
  };

  /// Prepare then atomically apply filter membership changes. Caller holds the unique lock.
  [[nodiscard]] Expected<void, Error> ApplyFilterChangesLocked(DocId doc_id, const FilterMap* old_filters,
                                                               const FilterMap* new_filters);
  static SerializedValueProbe MakeSerializedValueProbe(const FilterValue& value, SerializedValueStorage& storage);

  /// Protects all bitmap data from concurrent read/write access.
  /// Readers (lookups, Or*BitmapInto, value counts, ResolveColumnName, MemoryUsage) take shared_lock;
  /// writers (AddDocument, UpdateDocument, RemoveDocument, Clear) take unique_lock.
  mutable std::shared_mutex mutex_;

  /// serialized_value -> owning bitmap handle, in SerializedValueLess order.
  /// The mapped type owns its bitmap, so erasing an entry frees it.
  using ValueBitmapMap = absl::btree_map<std::string, mygram::utils::RoaringBitmapPtr, SerializedValueLess>;

  struct ColumnBitmaps {
    ValueBitmapMap values;
    /// Union of every bitmap in @c values; never null while the entry exists.
    mygram::utils::RoaringBitmapPtr present;
  };

  /// column_name -> its value bitmaps. A column has an entry exactly while some
  /// document stores a non-NULL value in it.
  absl::flat_hash_map<std::string, ColumnBitmaps, mygram::utils::TransparentStringHash,
                      mygram::utils::TransparentStringEqual>
      column_bitmaps_;

  /// Number of live documents containing each column. Unlike column_bitmaps_,
  /// this also tracks columns whose values are all NULL.
  absl::flat_hash_map<std::string, size_t, mygram::utils::TransparentStringHash, mygram::utils::TransparentStringEqual>
      column_ref_counts_;
};

/**
 * @brief Convert one column value to the FilterValue of a configured filter type
 *
 * The single conversion shared by the initial load, replication and query-side
 * filter literals, so all three agree on what a value means and on which text
 * cannot be converted.
 *
 * @param value Column value (or query filter literal) as text
 * @param is_null True when the column is SQL NULL; yields a monostate
 * @param filter_type Configured filter type (e.g. "bigint", "boolean", "datetime")
 * @param datetime_timezone Offset DATETIME and DATE values are read in (e.g. "+09:00")
 * @return The converted value, or std::nullopt when @p value is not valid for @p filter_type
 */
std::optional<FilterValue> ConvertFilterValue(std::string_view value, bool is_null, std::string_view filter_type,
                                              const std::string& datetime_timezone = "+00:00");

}  // namespace mygramdb::storage
