/**
 * @file filter_index.cpp
 * @brief Bitmap-based filter index implementation
 */

#include "storage/filter_index.h"

#include <algorithm>
#include <cassert>
#include <exception>
#include <iterator>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "absl/container/btree_map.h"
#include "storage/filter_index_internal.h"
#include "utils/fd_guard.h"
#include "utils/roaring_staged_edit.h"
#include "utils/string_utils.h"

namespace mygramdb::storage {

using internal::InternalFailure;

namespace {

enum class BitmapEditKind : uint8_t { kAdd, kRemove };

/// Which bitmap of a column an edit targets.
enum class BitmapTarget : uint8_t { kValue, kPresence };

struct BitmapEdit {
  std::string column;
  /// Serialized value; empty for an edit of the column's presence bitmap.
  std::string key;
  BitmapEditKind kind = BitmapEditKind::kAdd;
  BitmapTarget target = BitmapTarget::kValue;
  bool new_bitmap = false;
  bool placeholder_inserted = false;
  bool bitmap_column_inserted = false;
  mygram::utils::RoaringStagedEdit staged;
};

struct ColumnDelta {
  std::string column;
  int delta = 0;
  bool count_placeholder_inserted = false;
};

mygram::utils::Expected<void, mygram::utils::Error> StorageWriteFailure(const char* message) {
  return mygram::utils::MakeUnexpected(
      mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageWriteError, message, ""));
}

/// Make room for @p extra inserts without rehashing; reserve() is never called on any map because a
/// failed growth leaves that table unusable. A throwing constructor leaves nothing to destroy.
template <typename Map>
void ReserveOrThrowUnchanged(Map& map, size_t extra) {
  if (extra == 0) {
    return;
  }
  const size_t needed = map.size() + extra;
  if (needed <= map.capacity() / 2) {
    return;
  }
  Map grown(2 * needed);
  while (!map.empty()) {
    grown.insert(map.extract(map.begin()));
  }
  map.swap(grown);
}

}  // namespace

Expected<void, Error> FilterIndex::ApplyFilterChangesLocked(DocId doc_id, const FilterMap* old_filters,
                                                            const FilterMap* new_filters) {
  try {
    std::vector<BitmapEdit> edits;
    std::vector<ColumnDelta> columns;
    const auto add_edit = [&edits](std::string_view column, std::string key, BitmapEditKind kind, BitmapTarget target) {
      BitmapEdit edit;
      edit.column.assign(column);
      edit.key = std::move(key);
      edit.kind = kind;
      edit.target = target;
      edits.push_back(std::move(edit));
    };

    if (old_filters != nullptr) {
      for (const auto& [column, old_value] : *old_filters) {
        const FilterValue* new_value = nullptr;
        if (new_filters != nullptr) {
          const auto new_iter = new_filters->find(column);
          if (new_iter != new_filters->end()) {
            new_value = &new_iter->second;
          }
        }
        const bool has_new = new_value != nullptr;
        columns.push_back({column, has_new ? 0 : -1});
        const bool old_is_null = std::holds_alternative<std::monostate>(old_value);
        const bool new_has_value = has_new && !std::holds_alternative<std::monostate>(*new_value);
        if (old_is_null && !new_has_value) {
          continue;
        }
        std::string old_key;
        if (!old_is_null) {
          old_key = SerializeFilterValue(old_value);
        }
        std::string new_key;
        if (new_has_value) {
          new_key = SerializeFilterValue(*new_value);
        }
        if (has_new && old_key == new_key) {
          continue;
        }
        if (!old_is_null) {
          add_edit(column, std::move(old_key), BitmapEditKind::kRemove, BitmapTarget::kValue);
        }
        if (new_has_value) {
          add_edit(column, std::move(new_key), BitmapEditKind::kAdd, BitmapTarget::kValue);
        }
        if (const bool was_present = !old_is_null; was_present != new_has_value) {
          add_edit(column, {}, new_has_value ? BitmapEditKind::kAdd : BitmapEditKind::kRemove, BitmapTarget::kPresence);
        }
      }
    }
    if (new_filters != nullptr) {
      for (const auto& [column, new_value] : *new_filters) {
        if (old_filters != nullptr && old_filters->contains(column)) {
          continue;
        }
        columns.push_back({column, 1});
        if (!std::holds_alternative<std::monostate>(new_value)) {
          add_edit(column, SerializeFilterValue(new_value), BitmapEditKind::kAdd, BitmapTarget::kValue);
          add_edit(column, {}, BitmapEditKind::kAdd, BitmapTarget::kPresence);
        }
      }
    }

    if (edits.empty() &&
        std::all_of(columns.begin(), columns.end(), [](const ColumnDelta& column) { return column.delta == 0; })) {
      return {};
    }

    const uint32_t raw_doc_id = static_cast<uint32_t>(doc_id);
    size_t new_bitmap_columns = 0;
    size_t new_count_columns = 0;
    for (const auto& column : columns) {
      const auto count_iter = column_ref_counts_.find(column.column);
      if (column.delta < 0 && (count_iter == column_ref_counts_.end() || count_iter->second == 0)) {
        return StorageWriteFailure("Filter index column count is inconsistent");
      }
      if (column.delta > 0 && count_iter == column_ref_counts_.end()) {
        ++new_count_columns;
      }
    }

    // Validate and stage every bitmap change; no bitmap content changes before commit.
    for (auto& edit : edits) {
      roaring_bitmap_t* existing_bitmap = nullptr;
      const auto column_iter = column_bitmaps_.find(edit.column);
      if (column_iter != column_bitmaps_.end()) {
        if (!column_iter->second.present) {
          return StorageWriteFailure("Filter index bitmap structure is inconsistent");
        }
        if (edit.target == BitmapTarget::kPresence) {
          existing_bitmap = column_iter->second.present.get();
        } else {
          const auto value_iter = column_iter->second.values.find(edit.key);
          if (value_iter != column_iter->second.values.end()) {
            if (!value_iter->second) {
              return StorageWriteFailure("Filter index bitmap structure is inconsistent");
            }
            existing_bitmap = value_iter->second.get();
          }
        }
      }
      if (edit.kind == BitmapEditKind::kRemove) {
        if (existing_bitmap == nullptr) {
          return StorageWriteFailure("Filter index removal membership is inconsistent");
        }
        auto staged = edit.staged.PrepareRemove(existing_bitmap, raw_doc_id);
        if (!staged) {
          return mygram::utils::MakeUnexpected(staged.error());
        }
        continue;
      }
      edit.new_bitmap = existing_bitmap == nullptr;
      // A column gains its entry exactly when its presence bitmap is created.
      if (edit.new_bitmap && edit.target == BitmapTarget::kPresence) {
        ++new_bitmap_columns;
      }
      auto staged = edit.staged.PrepareAdd(existing_bitmap, raw_doc_id);
      if (!staged) {
        return mygram::utils::MakeUnexpected(staged.error());
      }
    }

    // Reserve hash map storage before inserting temporary entries. No iterators are retained across inserts.
    ReserveOrThrowUnchanged(column_bitmaps_, new_bitmap_columns);
    ReserveOrThrowUnchanged(column_ref_counts_, new_count_columns);

    mygram::utils::ScopeGuard rollback_placeholders([&] {
      for (auto& edit : edits) {
        if (!edit.placeholder_inserted) {
          continue;
        }
        auto column_iter = column_bitmaps_.find(edit.column);
        if (column_iter != column_bitmaps_.end()) {
          auto& values = column_iter->second.values;
          auto value_iter = values.find(edit.key);
          if (value_iter != values.end() && value_iter->second == nullptr) {
            values.erase(value_iter);
          }
        }
      }
      for (auto& column : columns) {
        if (column.count_placeholder_inserted) {
          auto count_iter = column_ref_counts_.find(column.column);
          if (count_iter != column_ref_counts_.end() && count_iter->second == 0) {
            column_ref_counts_.erase(count_iter);
          }
        }
      }
      for (auto& edit : edits) {
        if (edit.bitmap_column_inserted) {
          auto column_iter = column_bitmaps_.find(edit.column);
          if (column_iter != column_bitmaps_.end() && column_iter->second.values.empty() &&
              !column_iter->second.present) {
            column_bitmaps_.erase(column_iter);
          }
        }
      }
    });

    for (auto& column : columns) {
      if (column.delta > 0 && column_ref_counts_.find(column.column) == column_ref_counts_.end()) {
        std::string map_key = column.column;
        column_ref_counts_.try_emplace(std::move(map_key), 0);
        column.count_placeholder_inserted = true;
      }
    }
    for (auto& edit : edits) {
      if (edit.kind != BitmapEditKind::kAdd || !edit.new_bitmap) {
        continue;
      }
      auto column_iter = column_bitmaps_.find(edit.column);
      if (column_iter == column_bitmaps_.end()) {
        std::string map_key = edit.column;
        column_iter = column_bitmaps_.try_emplace(std::move(map_key)).first;
        edit.bitmap_column_inserted = true;
      }
      if (edit.target == BitmapTarget::kPresence) {
        continue;  // installed from the staged edit at commit
      }
      // An ordered-map insertion may allocate a node; bad_alloc unwinds through the rollback.
      std::string map_key = edit.key;
      auto inserted = column_iter->second.values.try_emplace(std::move(map_key), nullptr);
      if (inserted.second) {
        edit.placeholder_inserted = true;
      }
    }

    // Every allocation and structural check succeeded. Commit is allocation-free.
    for (auto& edit : edits) {
      if (edit.kind == BitmapEditKind::kRemove) {
        edit.staged.Commit();
      }
    }
    for (const auto& edit : edits) {
      if (edit.kind != BitmapEditKind::kRemove || edit.target == BitmapTarget::kPresence) {
        continue;
      }
      auto& values = column_bitmaps_.find(edit.column)->second.values;
      auto value_iter = values.find(edit.key);
      if (roaring_bitmap_is_empty(value_iter->second.get())) {
        values.erase(value_iter);
      }
    }
    for (const auto& edit : edits) {
      if (edit.kind != BitmapEditKind::kRemove) {
        continue;
      }
      // The presence bitmap is the union of the value bitmaps, so it emptied with them.
      auto column_iter = column_bitmaps_.find(edit.column);
      if (column_iter != column_bitmaps_.end() && column_iter->second.values.empty()) {
        column_bitmaps_.erase(column_iter);
      }
    }
    for (auto& edit : edits) {
      if (edit.kind != BitmapEditKind::kAdd) {
        continue;
      }
      if (!edit.new_bitmap) {
        edit.staged.Commit();
        continue;
      }
      auto& bitmaps = column_bitmaps_.find(edit.column)->second;
      if (edit.target == BitmapTarget::kPresence) {
        bitmaps.present = edit.staged.TakeCreatedBitmap();
      } else {
        bitmaps.values.find(edit.key)->second = edit.staged.TakeCreatedBitmap();
      }
    }

    for (const auto& column : columns) {
      auto count_iter = column_ref_counts_.find(column.column);
      if (column.delta > 0) {
        ++count_iter->second;
      } else if (column.delta < 0 && --count_iter->second == 0) {
        column_ref_counts_.erase(count_iter);
      }
    }
    rollback_placeholders.Release();
    return {};
  } catch (const std::bad_alloc&) {
    return StorageWriteFailure("Failed to prepare filter index update");
  }
}

Expected<void, Error> FilterIndex::AddDocument(DocId doc_id, const FilterMap& filters) {
  std::unique_lock lock(mutex_);
  return ApplyFilterChangesLocked(doc_id, nullptr, &filters);
}

Expected<void, Error> FilterIndex::AddAll(const std::vector<std::string>& column_names,
                                          const std::vector<std::pair<DocId, const DocumentFilterValues*>>& documents) {
  std::unique_lock lock(mutex_);
  if (!column_ref_counts_.empty()) {
    return InternalFailure("Filter index to be filled is not empty");
  }

  const auto add_to = [](mygram::utils::RoaringBitmapPtr& bitmap, DocId doc_id) {
    mygram::utils::RoaringStagedEdit edit;
    auto staged = edit.PrepareAdd(bitmap.get(), static_cast<uint32_t>(doc_id));
    if (!staged) {
      return staged;
    }
    if (bitmap) {
      edit.Commit();
    } else {
      bitmap = edit.TakeCreatedBitmap();
    }
    return staged;
  };

  try {
    std::vector<ColumnBitmaps> columns(column_names.size());
    std::vector<size_t> ref_counts(column_names.size(), 0);
    for (const auto& [doc_id, filters] : documents) {
      for (const auto& [column_id, value] : filters->entries) {
        ++ref_counts[column_id];
        if (std::holds_alternative<std::monostate>(value)) {
          continue;
        }
        ColumnBitmaps& column = columns[column_id];
        SerializedValueStorage storage{};
        auto value_iter = column.values.find(MakeSerializedValueProbe(value, storage));
        if (value_iter == column.values.end()) {
          const std::string key = SerializeFilterValue(value);
          value_iter = column.values.try_emplace(std::string(key), nullptr).first;  // the copy has no spare capacity
        }
        if (auto added = add_to(value_iter->second, doc_id); !added) {
          return added;
        }
        if (auto added = add_to(column.present, doc_id); !added) {
          return added;
        }
      }
    }

    decltype(column_bitmaps_) column_bitmaps;
    decltype(column_ref_counts_) column_ref_counts;
    ReserveOrThrowUnchanged(column_bitmaps,
                            static_cast<size_t>(std::count_if(columns.begin(), columns.end(), [](const auto& column) {
                              return column.present != nullptr;
                            })));
    ReserveOrThrowUnchanged(column_ref_counts,
                            static_cast<size_t>(std::count_if(ref_counts.begin(), ref_counts.end(),
                                                              [](size_t count) { return count != 0; })));
    for (size_t column_id = 0; column_id < columns.size(); ++column_id) {
      if (ref_counts[column_id] == 0) {
        continue;
      }
      std::string count_key = column_names[column_id];
      column_ref_counts.try_emplace(std::move(count_key), ref_counts[column_id]);
      if (columns[column_id].present) {
        std::string bitmaps_key = column_names[column_id];
        column_bitmaps.try_emplace(std::move(bitmaps_key), std::move(columns[column_id]));
      }
    }
    column_bitmaps_.swap(column_bitmaps);
    column_ref_counts_.swap(column_ref_counts);
    return {};
  } catch (const std::bad_alloc&) {
    return StorageWriteFailure("Failed to prepare filter index update");
  }
}

Expected<void, Error> FilterIndex::UpdateDocument(DocId doc_id, const FilterMap& old_filters,
                                                  const FilterMap& new_filters) {
  std::unique_lock lock(mutex_);
  return ApplyFilterChangesLocked(doc_id, &old_filters, &new_filters);
}

void FilterIndex::RemoveDocument(DocId doc_id, const FilterMap& filters) {
  std::unique_lock lock(mutex_);

  const auto invariant_failure = [] {
    assert(false && "FilterIndex removal invariant violated");
    std::terminate();
  };
  const uint32_t raw_doc_id = static_cast<uint32_t>(doc_id);

  // Validate every membership and reference count before changing any bitmap.
  for (const auto& [column, value] : filters) {
    const auto count_iter = column_ref_counts_.find(column);
    if (count_iter == column_ref_counts_.end() || count_iter->second == 0) {
      invariant_failure();
    }
    if (std::holds_alternative<std::monostate>(value)) {
      continue;
    }
    const auto column_iter = column_bitmaps_.find(column);
    if (column_iter == column_bitmaps_.end()) {
      invariant_failure();
    }
    SerializedValueStorage storage{};
    const auto value_iter = column_iter->second.values.find(MakeSerializedValueProbe(value, storage));
    const roaring_bitmap_t* value_bitmap =
        value_iter == column_iter->second.values.end() ? nullptr : value_iter->second.get();
    if (!mygram::utils::RoaringStagedEdit::CheckRemove(value_bitmap, raw_doc_id) ||
        !mygram::utils::RoaringStagedEdit::CheckRemove(column_iter->second.present.get(), raw_doc_id)) {
      invariant_failure();
    }
  }

  // Removal staging cannot fail on allocation, so each bitmap is staged and committed in turn.
  const auto remove_from = [&](roaring_bitmap_t* bitmap) {
    mygram::utils::RoaringStagedEdit edit;
    if (!edit.PrepareRemove(bitmap, raw_doc_id)) {
      invariant_failure();
    }
    edit.Commit();
  };
  for (const auto& [column, value] : filters) {
    if (!std::holds_alternative<std::monostate>(value)) {
      auto column_iter = column_bitmaps_.find(column);
      ColumnBitmaps& bitmaps = column_iter->second;
      SerializedValueStorage storage{};
      auto value_iter = bitmaps.values.find(MakeSerializedValueProbe(value, storage));
      remove_from(value_iter->second.get());
      remove_from(bitmaps.present.get());
      if (roaring_bitmap_is_empty(value_iter->second.get())) {
        bitmaps.values.erase(value_iter);
        if (bitmaps.values.empty()) {
          column_bitmaps_.erase(column_iter);
        }
      }
    }

    auto count_iter = column_ref_counts_.find(column);
    if (--count_iter->second == 0) {
      column_ref_counts_.erase(count_iter);
    }
  }
}

bool FilterIndex::CollectEqDocIds(std::string_view column, std::string_view serialized_value,
                                  std::vector<DocId>& doc_ids) const {
  doc_ids.clear();
  std::shared_lock lock(mutex_);
  auto column_iter = column_bitmaps_.find(column);
  if (column_iter == column_bitmaps_.end()) {
    return false;
  }
  auto value_iter = column_iter->second.values.find(serialized_value);
  if (value_iter == column_iter->second.values.end()) {
    return false;
  }
  doc_ids = mygram::utils::RoaringToVector(*value_iter->second);
  return true;
}

Expected<void, Error> FilterIndex::OrPresentBitmapInto(std::string_view column, roaring_bitmap_t* destination) const {
  if (destination == nullptr) {
    return InternalFailure("Presence destination bitmap is null");
  }
  std::shared_lock lock(mutex_);
  auto column_iter = column_bitmaps_.find(column);
  if (column_iter != column_bitmaps_.end()) {
    roaring_bitmap_or_inplace(destination, column_iter->second.present.get());
  }
  return {};
}

bool FilterIndex::HasColumn(std::string_view column) const {
  std::shared_lock lock(mutex_);
  return column_ref_counts_.contains(column);
}

std::optional<std::string> FilterIndex::ResolveColumnName(std::string_view column) const {
  std::shared_lock lock(mutex_);
  auto exact_iter = column_ref_counts_.find(column);
  if (exact_iter != column_ref_counts_.end()) {
    return exact_iter->first;
  }

  std::optional<std::string> resolved;
  for (const auto& [stored_column, count] : column_ref_counts_) {
    (void)count;
    if (stored_column.size() != column.size()) {
      continue;
    }
    const bool matches = mygram::utils::EqualsAsciiCaseInsensitive(stored_column, column);
    if (!matches) {
      continue;
    }
    if (resolved.has_value()) {
      return std::nullopt;
    }
    resolved = stored_column;
  }
  return resolved;
}

void FilterIndex::Clear() {
  std::unique_lock lock(mutex_);
  column_bitmaps_.clear();
  column_ref_counts_.clear();
}

size_t FilterIndex::MemoryUsage() const {
  std::shared_lock lock(mutex_);
  // Hash slots by capacity(), ordered-map entries by size(), strings by capacity().
  constexpr size_t kControlByteSize = 1;
  size_t total = column_bitmaps_.capacity() * (sizeof(decltype(column_bitmaps_)::value_type) + kControlByteSize);
  for (const auto& [column, bitmaps] : column_bitmaps_) {
    total += column.capacity();
    total += bitmaps.values.size() * sizeof(ValueBitmapMap::value_type);
    for (const auto& [key, bm] : bitmaps.values) {
      total += key.capacity();
      total += roaring_bitmap_portable_size_in_bytes(bm.get());
    }
    total += roaring_bitmap_portable_size_in_bytes(bitmaps.present.get());
  }
  total += column_ref_counts_.capacity() * (sizeof(decltype(column_ref_counts_)::value_type) + kControlByteSize);
  for (const auto& [column, count] : column_ref_counts_) {
    (void)count;
    total += column.capacity();
  }
  return total;
}

namespace {

/**
 * One entry per distinct value with a non-zero count, by count descending, then by value ascending.
 *
 * Integers equal in value share one entry whatever type each is stored as; the
 * entry carries the key that comes first in the value map.
 */
template <typename ValueMap, typename CountFn>
std::vector<std::pair<std::string, uint64_t>> CollectValueCounts(const ValueMap& values, const CountFn& count_of) {
  std::vector<std::pair<std::string, uint64_t>> result;
  result.reserve(values.size());

  // Keys order by type first, so a single-type column has the same tag at both ends and is in value order already.
  const bool mixed_types = !values.empty() && values.begin()->first[0] != std::prev(values.end())->first[0];
  absl::btree_map<internal::IntegerValue, std::pair<std::string, uint64_t>> integers;
  for (const auto& [serialized_value, bitmap] : values) {
    const uint64_t count = count_of(bitmap.get());
    if (count == 0) {
      continue;
    }
    if (mixed_types) {
      const std::string_view key = serialized_value;
      const auto value = internal::DecodeFixedWidthValue(static_cast<uint8_t>(key[0]), key.substr(1));
      const auto integer = value ? internal::IntegerOf(*value) : std::nullopt;
      if (integer) {
        integers.try_emplace(*integer, std::string(serialized_value), 0).first->second.second += count;
        continue;
      }
    }
    result.emplace_back(serialized_value, count);
  }
  std::vector<std::pair<std::string, uint64_t>> leading;
  leading.reserve(integers.size());
  for (auto& [integer, entry] : integers) {
    (void)integer;
    leading.push_back(std::move(entry));
  }
  result.insert(result.begin(), std::make_move_iterator(leading.begin()), std::make_move_iterator(leading.end()));

  std::stable_sort(result.begin(), result.end(), [](const auto& a, const auto& b) { return a.second > b.second; });
  return result;
}

}  // namespace

std::vector<std::pair<std::string, uint64_t>> FilterIndex::GetColumnValueCounts(const std::string& column) const {
  std::shared_lock lock(mutex_);
  const auto col_it = column_bitmaps_.find(column);
  if (col_it == column_bitmaps_.end()) {
    return {};
  }
  return CollectValueCounts(col_it->second.values, roaring_bitmap_get_cardinality);
}

std::vector<std::pair<std::string, uint64_t>> FilterIndex::GetColumnValueCountsFiltered(
    const std::string& column, const roaring_bitmap_t* filter_bitmap) const {
  if (filter_bitmap == nullptr) {
    return GetColumnValueCounts(column);
  }

  std::shared_lock lock(mutex_);
  const auto col_it = column_bitmaps_.find(column);
  if (col_it == column_bitmaps_.end()) {
    return {};
  }
  return CollectValueCounts(col_it->second.values, [filter_bitmap](const roaring_bitmap_t* bitmap) {
    return roaring_bitmap_and_cardinality(bitmap, filter_bitmap);
  });
}

}  // namespace mygramdb::storage
