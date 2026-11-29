#pragma once

#include <roaring/roaring.h>

#include <cstddef>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "storage/filter_index.h"
#include "utils/roaring_bitmap_ptr.h"

namespace mygramdb::storage {

/// Test-only view of FilterIndex internals (the class befriends this struct).
struct FilterIndexTestAccess {
  static bool Less(std::string_view lhs, std::string_view rhs) { return FilterIndex::SerializedValueLess{}(lhs, rhs); }

  /// Value keys of @p column in map iteration order.
  static std::vector<std::string> Keys(const FilterIndex& index, const std::string& column) {
    std::shared_lock lock(index.mutex_);
    std::vector<std::string> keys;
    const auto column_iter = index.column_bitmaps_.find(column);
    if (column_iter != index.column_bitmaps_.end()) {
      for (const auto& [key, bitmap] : column_iter->second.values) {
        keys.push_back(key);
      }
    }
    return keys;
  }

  /// Index @p doc_id under a key no FilterValue serializes to, keeping presence the union of the values.
  static void InsertRawKey(FilterIndex& index, const std::string& column, const std::string& key, DocId doc_id) {
    std::unique_lock lock(index.mutex_);
    auto& bitmaps = index.column_bitmaps_[column];
    auto& bitmap = bitmaps.values[key];
    if (!bitmap) {
      bitmap = mygram::utils::MakeEmptyRoaring();
    }
    roaring_bitmap_add(bitmap.get(), doc_id);
    if (!bitmaps.present) {
      bitmaps.present = mygram::utils::MakeEmptyRoaring();
    }
    roaring_bitmap_add(bitmaps.present.get(), doc_id);
  }

  /// Every live map entry, valued by its reference count, cardinality or bitmap bytes; map capacity is not part of it.
  static std::map<std::string, size_t> Entries(const FilterIndex& index) {
    std::shared_lock lock(index.mutex_);
    std::map<std::string, size_t> entries;
    for (const auto& [column, bitmaps] : index.column_bitmaps_) {
      entries.emplace("column:" + column, bitmaps.values.size());
      for (const auto& [value, bitmap] : bitmaps.values) {
        entries.emplace("value:" + column + "=" + value, roaring_bitmap_portable_size_in_bytes(bitmap.get()));
      }
      entries.emplace("present:" + column, roaring_bitmap_get_cardinality(bitmaps.present.get()));
      entries.emplace("present-bytes:" + column, roaring_bitmap_portable_size_in_bytes(bitmaps.present.get()));
    }
    for (const auto& [column, count] : index.column_ref_counts_) {
      entries.emplace("refs:" + column, count);
    }
    return entries;
  }
};

}  // namespace mygramdb::storage
