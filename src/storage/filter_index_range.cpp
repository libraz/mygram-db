/**
 * @file filter_index_range.cpp
 * @brief Ordering-operator evaluation: filter operands, the per-document range rule and the bitmap range solver
 */

#include <cassert>
#include <cmath>
#include <iterator>
#include <mutex>
#include <new>
#include <optional>
#include <type_traits>
#include <variant>
#include <vector>

#include "storage/document_store_internal.h"
#include "storage/filter_index.h"
#include "storage/filter_index_internal.h"

namespace mygramdb::storage {

using internal::CompareBytes;
using internal::FixedPayloadWidth;
using internal::InternalFailure;
using internal::LoadDouble;
using internal::LoadLittleEndian;
using internal::ThreeWay;

namespace {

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

}  // namespace mygramdb::storage
