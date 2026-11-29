/**
 * @file filter_index.cpp
 * @brief Bitmap-based filter index implementation
 */

#include "storage/filter_index.h"

#include <algorithm>
#include <cassert>
#include <charconv>
#include <cmath>
#include <cstring>
#include <exception>
#include <iterator>
#include <mutex>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "storage/document_store_internal.h"
#include "utils/datetime_converter.h"
#include "utils/endian_utils.h"
#include "utils/fd_guard.h"
#include "utils/numeric_parse.h"
#include "utils/roaring_staged_edit.h"
#include "utils/string_utils.h"

namespace mygramdb::storage {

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

mygram::utils::Expected<void, mygram::utils::Error> InternalFailure(const char* message) {
  return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kInternalError, message, ""));
}

template <typename T>
int ThreeWay(T lhs, T rhs) {
  if (lhs < rhs) {
    return -1;
  }
  return rhs < lhs ? 1 : 0;
}

/// Unsigned byte order, shorter prefix first.
int CompareBytes(std::string_view lhs, std::string_view rhs) {
  const int cmp = lhs.compare(rhs);  // char_traits<char> compares as unsigned char
  return ThreeWay(cmp, 0);
}

bool OrderingHolds(int cmp, RangeOp op) {
  switch (op) {
    case RangeOp::kGreater:
      return cmp > 0;
    case RangeOp::kGreaterOrEqual:
      return cmp >= 0;
    case RangeOp::kLess:
      return cmp < 0;
    case RangeOp::kLessOrEqual:
      return cmp <= 0;
  }
  return false;
}

/// Whether @p op selects the part of the value order above its operand.
bool SelectsUpperPart(RangeOp op) {
  return op == RangeOp::kGreater || op == RangeOp::kGreaterOrEqual;
}

/// Payload width of a fixed-width tag; nullopt for strings and unknown tags.
std::optional<size_t> FixedPayloadWidth(uint8_t tag) {
  switch (tag) {
    case internal::kTypeIndexMonostate:
      return 0;
    case internal::kTypeIndexBool:
    case internal::kTypeIndexInt8:
    case internal::kTypeIndexUInt8:
      return 1;
    case internal::kTypeIndexInt16:
    case internal::kTypeIndexUInt16:
      return 2;
    case internal::kTypeIndexInt32:
    case internal::kTypeIndexUInt32:
      return 4;
    case internal::kTypeIndexInt64:
    case internal::kTypeIndexUInt64:
    case internal::kTypeIndexTimeValue:
    case internal::kTypeIndexDouble:
      return 8;
    default:
      return std::nullopt;
  }
}

template <typename T>
T LoadLittleEndian(std::string_view payload) {
  T value{};
  std::memcpy(&value, payload.data(), sizeof(T));
  return mygram::utils::FromLittleEndian(value);
}

double LoadDouble(std::string_view payload) {
  double value = 0.0;
  std::memcpy(&value, payload.data(), sizeof(value));
  return mygram::utils::FromLittleEndianDouble(value);
}

/// Typed comparison of two payloads of @p tag, both of the tag's fixed width.
int CompareFixedWidthPayloads(uint8_t tag, std::string_view lhs, std::string_view rhs) {
  switch (tag) {
    case internal::kTypeIndexInt8:
      return ThreeWay(static_cast<int8_t>(lhs[0]), static_cast<int8_t>(rhs[0]));
    case internal::kTypeIndexInt16:
      return ThreeWay(LoadLittleEndian<int16_t>(lhs), LoadLittleEndian<int16_t>(rhs));
    case internal::kTypeIndexUInt16:
      return ThreeWay(LoadLittleEndian<uint16_t>(lhs), LoadLittleEndian<uint16_t>(rhs));
    case internal::kTypeIndexInt32:
      return ThreeWay(LoadLittleEndian<int32_t>(lhs), LoadLittleEndian<int32_t>(rhs));
    case internal::kTypeIndexUInt32:
      return ThreeWay(LoadLittleEndian<uint32_t>(lhs), LoadLittleEndian<uint32_t>(rhs));
    case internal::kTypeIndexInt64:
    case internal::kTypeIndexTimeValue:
      return ThreeWay(LoadLittleEndian<int64_t>(lhs), LoadLittleEndian<int64_t>(rhs));
    case internal::kTypeIndexUInt64:
      return ThreeWay(LoadLittleEndian<uint64_t>(lhs), LoadLittleEndian<uint64_t>(rhs));
    case internal::kTypeIndexDouble: {
      const double lhs_value = LoadDouble(lhs);
      const double rhs_value = LoadDouble(rhs);
      const bool lhs_nan = std::isnan(lhs_value);
      const bool rhs_nan = std::isnan(rhs_value);
      if (lhs_nan != rhs_nan) {
        return lhs_nan ? 1 : -1;
      }
      if (!lhs_nan) {
        if (const int cmp = ThreeWay(lhs_value, rhs_value); cmp != 0) {
          return cmp;
        }
      }
      // Numerically equal (+0.0 and -0.0) or both NaN: raw bits keep distinct keys apart.
      return ThreeWay(LoadLittleEndian<uint64_t>(lhs), LoadLittleEndian<uint64_t>(rhs));
    }
    default:
      // bool and uint8 order by their single unsigned byte; monostate has no payload.
      return CompareBytes(lhs, rhs);
  }
}

/// The value a well-formed fixed-width payload holds; nullopt for strings, unknown tags and bad widths.
std::optional<FilterValue> DecodeFixedWidthValue(uint8_t tag, std::string_view payload) {
  const auto width = FixedPayloadWidth(tag);
  if (!width || payload.size() != *width) {
    return std::nullopt;
  }
  switch (tag) {
    case internal::kTypeIndexBool:
      return FilterValue{payload[0] != '\0'};
    case internal::kTypeIndexInt8:
      return FilterValue{static_cast<int8_t>(payload[0])};
    case internal::kTypeIndexUInt8:
      return FilterValue{static_cast<uint8_t>(payload[0])};
    case internal::kTypeIndexInt16:
      return FilterValue{LoadLittleEndian<int16_t>(payload)};
    case internal::kTypeIndexUInt16:
      return FilterValue{LoadLittleEndian<uint16_t>(payload)};
    case internal::kTypeIndexInt32:
      return FilterValue{LoadLittleEndian<int32_t>(payload)};
    case internal::kTypeIndexUInt32:
      return FilterValue{LoadLittleEndian<uint32_t>(payload)};
    case internal::kTypeIndexInt64:
      return FilterValue{LoadLittleEndian<int64_t>(payload)};
    case internal::kTypeIndexUInt64:
      return FilterValue{LoadLittleEndian<uint64_t>(payload)};
    case internal::kTypeIndexTimeValue:
      return FilterValue{TimeValue{LoadLittleEndian<int64_t>(payload)}};
    case internal::kTypeIndexDouble:
      return FilterValue{LoadDouble(payload)};
    default:
      return std::nullopt;
  }
}

/// Whether the operands have the comparison class stored values of @p tag compare in.
bool HasComparisonClass(uint8_t tag, const FilterOperands& operands) {
  switch (tag) {
    case internal::kTypeIndexBool:
      return operands.boolean.has_value();
    case internal::kTypeIndexInt8:
    case internal::kTypeIndexInt16:
    case internal::kTypeIndexInt32:
    case internal::kTypeIndexInt64:
    case internal::kTypeIndexTimeValue:
      return operands.signed_integer.has_value();
    case internal::kTypeIndexUInt8:
    case internal::kTypeIndexUInt16:
    case internal::kTypeIndexUInt32:
    case internal::kTypeIndexUInt64:
      return operands.unsigned_integer.has_value();
    case internal::kTypeIndexDouble:
      return operands.real.has_value() && !std::isnan(*operands.real);
    case internal::kTypeIndexString:
      return true;
    default:
      return false;
  }
}

struct RangeProbe {
  RangeOp op = RangeOp::kGreater;
  uint8_t tag = 0;
  const FilterOperands* operands = nullptr;
};

/// Right of the range boundary: matching keys for > and >=, non-matching ones for < and <=.
/// NaN and undecodable keys sort last in their tag, so they are always right.
bool RangeBoundaryIsRight(const void* context, std::string_view payload) {
  const auto& probe = *static_cast<const RangeProbe*>(context);
  bool matches = false;
  if (probe.tag == internal::kTypeIndexString) {
    matches = OrderingHolds(CompareBytes(payload, probe.operands->text), probe.op);
  } else {
    const auto value = DecodeFixedWidthValue(probe.tag, payload);
    if (!value || (std::holds_alternative<double>(*value) && std::isnan(std::get<double>(*value)))) {
      return true;
    }
    matches = FilterValueMatchesRange(*value, probe.op, *probe.operands);
  }
  return SelectsUpperPart(probe.op) ? matches : !matches;
}

/// NaN and undecodable keys, which take part in no ordering comparison. Context: the tag.
bool IsUnorderedPayload(const void* context, std::string_view payload) {
  const uint8_t tag = *static_cast<const uint8_t*>(context);
  const auto width = FixedPayloadWidth(tag);
  if (!width) {
    return false;
  }
  if (payload.size() != *width) {
    return true;
  }
  return tag == internal::kTypeIndexDouble && std::isnan(LoadDouble(payload));
}

bool NeverRight(const void* /*context*/, std::string_view /*payload*/) {
  return false;
}

/// Whether [first, first_end) has no more elements than [second, second_end), walking both in lockstep.
template <typename Iterator>
bool FirstRangeIsNotLonger(Iterator first, Iterator first_end, Iterator second, Iterator second_end) {
  while (first != first_end && second != second_end) {
    ++first;
    ++second;
  }
  return first == first_end;
}

}  // namespace

FilterOperands BuildFilterOperands(std::string_view literal) {
  FilterOperands operands;
  operands.text.assign(literal);
  if (auto value = ConvertFilterValue(literal, false, "boolean")) {
    operands.boolean = std::get<bool>(*value);
  }
  if (auto value = ConvertFilterValue(literal, false, "bigint")) {
    operands.signed_integer = std::get<int64_t>(*value);
  }
  if (auto value = ConvertFilterValue(literal, false, "bigint_unsigned")) {
    operands.unsigned_integer = std::get<uint64_t>(*value);
  }
  if (auto value = ConvertFilterValue(literal, false, "double")) {
    operands.real = std::get<double>(*value);
  }
  return operands;
}

bool FilterValueMatchesRange(const FilterValue& stored, RangeOp op, const FilterOperands& operands) {
  return std::visit(
      [op, &operands](const auto& value) -> bool {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, std::monostate>) {
          return false;
        } else if constexpr (std::is_same_v<T, bool>) {
          return operands.boolean && OrderingHolds(ThreeWay<int>(value, *operands.boolean), op);
        } else if constexpr (std::is_same_v<T, std::string>) {
          return OrderingHolds(CompareBytes(value, operands.text), op);
        } else if constexpr (std::is_same_v<T, double>) {
          return operands.real && !std::isnan(value) && !std::isnan(*operands.real) &&
                 OrderingHolds(ThreeWay(value, *operands.real), op);
        } else if constexpr (std::is_same_v<T, TimeValue>) {
          return operands.signed_integer &&
                 OrderingHolds(ThreeWay<int64_t>(value.seconds, *operands.signed_integer), op);
        } else if constexpr (std::is_unsigned_v<T>) {
          return operands.unsigned_integer && OrderingHolds(ThreeWay<uint64_t>(value, *operands.unsigned_integer), op);
        } else {
          static_assert(std::is_signed_v<T> && std::is_integral_v<T>);
          return operands.signed_integer && OrderingHolds(ThreeWay<int64_t>(value, *operands.signed_integer), op);
        }
      },
      stored);
}

namespace {

struct KeyParts {
  bool has_tag = false;
  uint8_t tag = 0;
  std::string_view payload;
};

KeyParts SplitKey(std::string_view key) {
  if (key.empty()) {
    return {};
  }
  return {true, static_cast<uint8_t>(static_cast<unsigned char>(key[0])), key.substr(1)};
}

int CompareKeyParts(const KeyParts& lhs, const KeyParts& rhs) {
  if (lhs.has_tag != rhs.has_tag) {
    return lhs.has_tag ? 1 : -1;
  }
  if (!lhs.has_tag) {
    return 0;
  }
  if (lhs.tag != rhs.tag) {
    return lhs.tag < rhs.tag ? -1 : 1;
  }
  const auto width = FixedPayloadWidth(lhs.tag);
  if (!width) {
    return CompareBytes(lhs.payload, rhs.payload);
  }
  const bool lhs_well_formed = lhs.payload.size() == *width;
  const bool rhs_well_formed = rhs.payload.size() == *width;
  if (lhs_well_formed != rhs_well_formed) {
    return lhs_well_formed ? -1 : 1;
  }
  if (!lhs_well_formed) {
    return CompareBytes(lhs.payload, rhs.payload);
  }
  return CompareFixedWidthPayloads(lhs.tag, lhs.payload, rhs.payload);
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

int FilterIndex::SerializedValueLess::Compare(std::string_view lhs, std::string_view rhs) {
  return CompareKeyParts(SplitKey(lhs), SplitKey(rhs));
}

int FilterIndex::SerializedValueLess::Compare(std::string_view lhs, SerializedValueProbe rhs) {
  return CompareKeyParts(SplitKey(lhs), KeyParts{true, rhs.tag, rhs.payload});
}

bool FilterIndex::SerializedValueLess::operator()(std::string_view key, const ValuePartition& partition) const {
  const KeyParts parts = SplitKey(key);
  if (!parts.has_tag || parts.tag != partition.tag) {
    return !parts.has_tag || parts.tag < partition.tag;
  }
  return !partition.is_right(partition.context, parts.payload);
}

bool FilterIndex::SerializedValueLess::operator()(const ValuePartition& partition, std::string_view key) const {
  const KeyParts parts = SplitKey(key);
  if (!parts.has_tag || parts.tag != partition.tag) {
    return parts.has_tag && parts.tag > partition.tag;
  }
  return partition.is_right(partition.context, parts.payload);
}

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

Expected<void, Error> FilterIndex::UpdateDocument(DocId doc_id, const FilterMap& old_filters,
                                                  const FilterMap& new_filters) {
  std::unique_lock lock(mutex_);
  return ApplyFilterChangesLocked(doc_id, &old_filters, &new_filters);
}

FilterIndex::SerializedValueProbe FilterIndex::MakeSerializedValueProbe(const FilterValue& value,
                                                                        SerializedValueStorage& storage) {
  return std::visit(
      [&storage](const auto& val) -> SerializedValueProbe {
        using T = std::decay_t<decltype(val)>;
        if constexpr (std::is_same_v<T, std::monostate>) {
          return {internal::kTypeIndexMonostate, {}};
        } else if constexpr (std::is_same_v<T, bool>) {
          storage[0] = val ? '\x01' : '\x00';
          return {internal::kTypeIndexBool, {storage.data(), 1}};
        } else if constexpr (std::is_same_v<T, std::string>) {
          return {internal::kTypeIndexString, val};
        } else if constexpr (std::is_same_v<T, double>) {
          const double little_endian = mygram::utils::ToLittleEndianDouble(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexDouble, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, TimeValue>) {
          const int64_t little_endian = mygram::utils::ToLittleEndian(val.seconds);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexTimeValue, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, int8_t>) {
          storage[0] = static_cast<char>(val);
          return {internal::kTypeIndexInt8, {storage.data(), sizeof(val)}};
        } else if constexpr (std::is_same_v<T, uint8_t>) {
          storage[0] = static_cast<char>(val);
          return {internal::kTypeIndexUInt8, {storage.data(), sizeof(val)}};
        } else if constexpr (std::is_same_v<T, int16_t>) {
          const int16_t little_endian = mygram::utils::ToLittleEndian(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexInt16, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, uint16_t>) {
          const uint16_t little_endian = mygram::utils::ToLittleEndian(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexUInt16, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, int32_t>) {
          const int32_t little_endian = mygram::utils::ToLittleEndian(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexInt32, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, uint32_t>) {
          const uint32_t little_endian = mygram::utils::ToLittleEndian(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexUInt32, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, int64_t>) {
          const int64_t little_endian = mygram::utils::ToLittleEndian(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexInt64, {storage.data(), sizeof(little_endian)}};
        } else if constexpr (std::is_same_v<T, uint64_t>) {
          const uint64_t little_endian = mygram::utils::ToLittleEndian(val);
          std::memcpy(storage.data(), &little_endian, sizeof(little_endian));
          return {internal::kTypeIndexUInt64, {storage.data(), sizeof(little_endian)}};
        }
      },
      value);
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

bool FilterIndex::OrEqBitmapInto(std::string_view column, std::string_view serialized_value,
                                 roaring_bitmap_t* destination) const {
  if (destination == nullptr) {
    return false;
  }
  std::shared_lock lock(mutex_);
  auto column_iter = column_bitmaps_.find(column);
  if (column_iter == column_bitmaps_.end()) {
    return false;
  }
  auto value_iter = column_iter->second.values.find(serialized_value);
  if (value_iter == column_iter->second.values.end()) {
    return false;
  }
  roaring_bitmap_or_inplace(destination, value_iter->second.get());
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

// NOLINTNEXTLINE(readability-function-cognitive-complexity)
Expected<void, Error> FilterIndex::OrRangeBitmapInto(std::string_view column, RangeOp op, std::string_view operand,
                                                     roaring_bitmap_t* destination) const {
  if (destination == nullptr) {
    return InternalFailure("Range destination bitmap is null");
  }
  try {
    const FilterOperands operands = BuildFilterOperands(operand);
    std::shared_lock lock(mutex_);
    auto column_iter = column_bitmaps_.find(column);
    if (column_iter == column_bitmaps_.end()) {
      return {};
    }
    const ColumnBitmaps& bitmaps = column_iter->second;
    const ValueBitmapMap& values = bitmaps.values;
    assert(!values.empty());  // a column entry exists only while it holds a value
    const bool single_tag = values.begin()->first[0] == std::prev(values.end())->first[0];
    const bool upper = SelectsUpperPart(op);

    // Bitmaps whose union is the answer; computed ones are owned by `owned`.
    std::vector<const roaring_bitmap_t*> selected;
    std::vector<mygram::utils::RoaringBitmapPtr> owned;
    auto section_begin = values.begin();
    while (section_begin != values.end()) {
      const uint8_t tag = static_cast<uint8_t>(static_cast<unsigned char>(section_begin->first[0]));
      const auto section_end = values.lower_bound(ValuePartition{tag, &NeverRight, nullptr});
      if (!HasComparisonClass(tag, operands)) {
        section_begin = section_end;
        continue;
      }
      const auto ordered_end = values.lower_bound(ValuePartition{tag, &IsUnorderedPayload, &tag});
      const RangeProbe probe{op, tag, &operands};
      const auto boundary = values.lower_bound(ValuePartition{tag, &RangeBoundaryIsRight, &probe});
      const auto inner_begin = upper ? boundary : section_begin;
      const auto inner_end = upper ? ordered_end : boundary;
      const auto outer_begin = upper ? section_begin : boundary;
      const auto outer_end = upper ? boundary : ordered_end;

      // Union the smaller side; subtract from present only when it is exactly this tag's union.
      const bool base_is_present = single_tag && ordered_end == section_end;
      if (!base_is_present || FirstRangeIsNotLonger(inner_begin, inner_end, outer_begin, outer_end)) {
        for (auto iter = inner_begin; iter != inner_end; ++iter) {
          selected.push_back(iter->second.get());
        }
      } else if (outer_begin == outer_end) {
        selected.push_back(bitmaps.present.get());
      } else {
        std::vector<const roaring_bitmap_t*> outer_parts;
        for (auto iter = outer_begin; iter != outer_end; ++iter) {
          outer_parts.push_back(iter->second.get());
        }
        const mygram::utils::RoaringBitmapPtr outer(roaring_bitmap_or_many(outer_parts.size(), outer_parts.data()));
        if (!outer) {
          return InternalFailure("Failed to allocate a range bitmap");
        }
        owned.emplace_back(roaring_bitmap_andnot(bitmaps.present.get(), outer.get()));
        if (!owned.back()) {
          return InternalFailure("Failed to allocate a range bitmap");
        }
        selected.push_back(owned.back().get());
      }
      section_begin = section_end;
    }

    if (selected.size() == 1) {
      roaring_bitmap_or_inplace(destination, selected.front());
    } else if (!selected.empty()) {
      mygram::utils::RoaringBitmapPtr merged(roaring_bitmap_or_many(selected.size(), selected.data()));
      if (!merged) {
        return InternalFailure("Failed to allocate a range bitmap");
      }
      roaring_bitmap_or_inplace(destination, merged.get());
    }
    return {};
  } catch (const std::bad_alloc&) {
    return InternalFailure("Failed to allocate a range bitmap");
  }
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

std::string FilterIndex::SerializeFilterValue(const FilterValue& value) {
  // Keep the serialized tag and bytes shared with the allocation-free removal probe.
  SerializedValueStorage storage{};
  const SerializedValueProbe probe = MakeSerializedValueProbe(value, storage);
  std::string serialized;
  serialized.reserve(1 + probe.payload.size());
  serialized.push_back(static_cast<char>(probe.tag));
  if (!probe.payload.empty()) {
    serialized.append(probe.payload.data(), probe.payload.size());
  }
  return serialized;
}

std::vector<std::pair<std::string, uint64_t>> FilterIndex::GetColumnValueCounts(const std::string& column) const {
  std::vector<std::pair<std::string, uint64_t>> result;
  {
    std::shared_lock lock(mutex_);
    auto col_it = column_bitmaps_.find(column);
    if (col_it == column_bitmaps_.end()) {
      return {};
    }

    result.reserve(col_it->second.values.size());

    for (const auto& [serialized_value, bitmap] : col_it->second.values) {
      uint64_t count = roaring_bitmap_get_cardinality(bitmap.get());
      if (count > 0) {
        result.emplace_back(serialized_value, count);
      }
    }
  }  // Lock released

  // Count descending, then serialized bytes ascending: ties do not follow the typed order of the value map
  std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) {
    return a.second != b.second ? a.second > b.second : a.first < b.first;
  });

  return result;
}

std::vector<std::pair<std::string, uint64_t>> FilterIndex::GetColumnValueCountsFiltered(
    const std::string& column, const roaring_bitmap_t* filter_bitmap) const {
  if (filter_bitmap == nullptr) {
    return GetColumnValueCounts(column);
  }

  // Hold shared lock for the entire function to prevent use-after-free:
  // a concurrent RemoveDocument could free a bitmap between collection and use.
  std::shared_lock lock(mutex_);

  auto col_it = column_bitmaps_.find(column);
  if (col_it == column_bitmaps_.end()) {
    return {};
  }

  std::vector<std::pair<std::string, uint64_t>> result;
  result.reserve(col_it->second.values.size());
  for (const auto& [serialized_value, bitmap] : col_it->second.values) {
    uint64_t count = roaring_bitmap_and_cardinality(bitmap.get(), filter_bitmap);
    if (count > 0) {
      result.emplace_back(serialized_value, count);
    }
  }

  // Count descending, then serialized bytes ascending: ties do not follow the typed order of the value map
  std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) {
    return a.second != b.second ? a.second > b.second : a.first < b.first;
  });

  return result;
}

std::string FilterIndex::DeserializeToDisplayString(const std::string& serialized) {
  if (serialized.empty()) {
    return "NULL";
  }

  uint8_t tag = static_cast<uint8_t>(serialized[0]);
  const char* data = serialized.data() + 1;
  size_t data_len = serialized.size() - 1;

  // Type tags must match document_store_internal.h kTypeIndex* constants
  // and SerializeFilterValue() tag bytes above.
  switch (tag) {
    case internal::kTypeIndexMonostate:  // NULL
      return "NULL";
    case internal::kTypeIndexBool:  // bool
      return (data_len > 0 && data[0] != '\0') ? "true" : "false";
    case internal::kTypeIndexInt8: {  // int8_t
      if (data_len < sizeof(int8_t))
        return "";
      return std::to_string(static_cast<int8_t>(data[0]));
    }
    case internal::kTypeIndexUInt8: {  // uint8_t
      if (data_len < sizeof(uint8_t))
        return "";
      return std::to_string(static_cast<uint8_t>(data[0]));
    }
    case internal::kTypeIndexInt16: {  // int16_t
      if (data_len < sizeof(int16_t))
        return "";
      int16_t val = 0;
      std::memcpy(&val, data, sizeof(int16_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexUInt16: {  // uint16_t
      if (data_len < sizeof(uint16_t))
        return "";
      uint16_t val = 0;
      std::memcpy(&val, data, sizeof(uint16_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexInt32: {  // int32_t
      if (data_len < sizeof(int32_t))
        return "";
      int32_t val = 0;
      std::memcpy(&val, data, sizeof(int32_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexUInt32: {  // uint32_t
      if (data_len < sizeof(uint32_t))
        return "";
      uint32_t val = 0;
      std::memcpy(&val, data, sizeof(uint32_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexInt64: {  // int64_t
      if (data_len < sizeof(int64_t))
        return "";
      int64_t val = 0;
      std::memcpy(&val, data, sizeof(int64_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexUInt64: {  // uint64_t
      if (data_len < sizeof(uint64_t))
        return "";
      uint64_t val = 0;
      std::memcpy(&val, data, sizeof(uint64_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexTimeValue: {  // TimeValue (int64_t seconds)
      if (data_len < sizeof(int64_t))
        return "";
      int64_t val = 0;
      std::memcpy(&val, data, sizeof(int64_t));
      return std::to_string(mygram::utils::FromLittleEndian(val));
    }
    case internal::kTypeIndexString:  // string
      return std::string(data, data_len);
    case internal::kTypeIndexDouble: {  // double
      if (data_len < sizeof(double))
        return "";
      double val = 0.0;
      std::memcpy(&val, data, sizeof(double));
      val = mygram::utils::FromLittleEndianDouble(val);
      // Use to_chars for locale-independent formatting
      // NOLINTNEXTLINE(cppcoreguidelines-avoid-c-arrays)
      char buf[32];
      auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), val);
      if (ec != std::errc())
        return "";
      return std::string(buf, ptr);
    }
    default:
      return "";
  }
}

namespace {

template <typename T>
std::optional<FilterValue> ParseFilterNumeric(std::string_view value) {
  auto parsed = mygram::utils::ParseNumeric<T>(value);
  if (!parsed) {
    return std::nullopt;
  }
  return FilterValue{*parsed};
}

}  // namespace

// NOLINTNEXTLINE(readability-function-cognitive-complexity)
std::optional<FilterValue> ConvertFilterValue(std::string_view value, bool is_null, std::string_view filter_type,
                                              const std::string& datetime_timezone) {
  if (is_null) {
    return FilterValue{std::monostate{}};
  }

  if (filter_type == "tinyint") {
    return ParseFilterNumeric<int8_t>(value);
  }
  if (filter_type == "tinyint_unsigned") {
    return ParseFilterNumeric<uint8_t>(value);
  }
  if (filter_type == "smallint") {
    return ParseFilterNumeric<int16_t>(value);
  }
  if (filter_type == "smallint_unsigned") {
    return ParseFilterNumeric<uint16_t>(value);
  }
  if (filter_type == "int" || filter_type == "mediumint") {
    return ParseFilterNumeric<int32_t>(value);
  }
  if (filter_type == "int_unsigned" || filter_type == "mediumint_unsigned") {
    return ParseFilterNumeric<uint32_t>(value);
  }
  if (filter_type == "bigint") {
    return ParseFilterNumeric<int64_t>(value);
  }
  if (filter_type == "bigint_unsigned") {
    return ParseFilterNumeric<uint64_t>(value);
  }
  if (filter_type == "float" || filter_type == "double") {
    // from_chars also reads nan and inf, which query filter literals have always accepted;
    // a stored DOUBLE cannot be either, so ingest is unaffected.
    double parsed = 0.0;
    // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    const char* end = value.data() + value.size();
    auto [ptr, ec] = std::from_chars(value.data(), end, parsed);
    if (ec != std::errc() || ptr != end) {
      return std::nullopt;
    }
    return FilterValue{parsed};
  }
  if (filter_type == "string" || filter_type == "varchar" || filter_type == "text") {
    return FilterValue{std::string(value)};
  }
  if (filter_type == "boolean") {
    const std::string normalized = mygram::utils::ToLower(std::string(value));
    if (normalized == "1" || normalized == "true") {
      return FilterValue{true};
    }
    if (normalized == "0" || normalized == "false") {
      return FilterValue{false};
    }
    return std::nullopt;
  }
  if (filter_type == "datetime" || filter_type == "date") {
    auto epoch = mygram::utils::ParseDatetimeValue(std::string(value), datetime_timezone);
    if (!epoch) {
      return std::nullopt;
    }
    // Keep every calendar timestamp in the signed epoch domain. Mixing
    // int64_t before 1970 with uint64_t after it makes lexicographic sort
    // keys use different zero points and breaks paginated ordering.
    return FilterValue{*epoch};
  }
  if (filter_type == "timestamp") {
    // TIMESTAMP is selected in UTC (Connection pins @@session.time_zone) and
    // decoded from binlog as UTC. DATETIME alone uses datetime_timezone.
    auto epoch = mygram::utils::ParseDatetimeValue(std::string(value), "+00:00");
    if (!epoch) {
      return std::nullopt;
    }
    return FilterValue{*epoch};
  }
  if (filter_type == "time") {
    auto seconds = mygram::utils::DateTimeProcessor::TimeToSeconds(std::string(value));
    return seconds ? std::optional<FilterValue>{FilterValue{TimeValue{*seconds}}} : std::nullopt;
  }
  return std::nullopt;
}

}  // namespace mygramdb::storage
