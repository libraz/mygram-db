/**
 * @file filter_index_range.cpp
 * @brief Filter comparison: operands, the per-document ordering and equality rules, and their bitmap solvers
 */

#include <cassert>
#include <cmath>
#include <cstring>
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
using internal::DecodeFixedWidthValue;
using internal::FixedPayloadWidth;
using internal::IntegerOf;
using internal::IntegerValue;
using internal::InternalFailure;
using internal::LoadDouble;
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
    case internal::kTypeIndexUInt8:
    case internal::kTypeIndexUInt16:
    case internal::kTypeIndexUInt32:
    case internal::kTypeIndexUInt64:
      return IntegerOf(operands).has_value();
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

/// The integer a stored integer or TIME compares as.
template <typename T>
IntegerValue ComparedInteger(const T& value) {
  if constexpr (std::is_same_v<T, TimeValue>) {
    return IntegerValue::From(value.seconds);
  } else if constexpr (std::is_unsigned_v<T>) {
    return IntegerValue::From(static_cast<uint64_t>(value));
  } else {
    static_assert(std::is_signed_v<T> && std::is_integral_v<T>);
    return IntegerValue::From(static_cast<int64_t>(value));
  }
}

/// Union of @p parts, which is not empty; null when the copy of the first part cannot be allocated.
/// CRoaring does not report a failed allocation inside the in-place unions, so those are not checked.
mygram::utils::RoaringBitmapPtr UnionOf(const std::vector<const roaring_bitmap_t*>& parts) {
  mygram::utils::RoaringBitmapPtr merged(roaring_bitmap_copy(parts.front()));
  if (merged) {
    for (auto part = std::next(parts.begin()); part != parts.end(); ++part) {
      roaring_bitmap_lazy_or_inplace(merged.get(), *part, /*bitsetconversion=*/true);
    }
    roaring_bitmap_repair_after_lazy(merged.get());
  }
  return merged;
}

/// OR the union of @p selected into @p destination; false when it cannot be allocated.
bool OrUnionInto(const std::vector<const roaring_bitmap_t*>& selected, roaring_bitmap_t* destination) {
  if (selected.size() == 1) {
    roaring_bitmap_or_inplace(destination, selected.front());
  } else if (!selected.empty()) {
    const auto merged = UnionOf(selected);
    if (!merged) {
      return false;
    }
    roaring_bitmap_or_inplace(destination, merged.get());
  }
  return true;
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
        } else {
          const auto operand = IntegerOf(operands);
          return operand && OrderingHolds(ThreeWay(ComparedInteger(value), *operand), op);
        }
      },
      stored);
}

bool FilterValueEquals(const FilterValue& stored, const FilterOperands& operands) {
  return std::visit(
      [&operands](const auto& value) -> bool {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, std::monostate>) {
          return false;
        } else if constexpr (std::is_same_v<T, bool>) {
          return operands.boolean == value;
        } else if constexpr (std::is_same_v<T, std::string>) {
          return value == operands.text;
        } else if constexpr (std::is_same_v<T, double>) {
          return operands.real && std::memcmp(&value, &*operands.real, sizeof(value)) == 0;
        } else {
          return IntegerOf(operands) == ComparedInteger(value);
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
        const auto outer = UnionOf(outer_parts);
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

    if (!OrUnionInto(selected, destination)) {
      return InternalFailure("Failed to allocate a range bitmap");
    }
    return {};
  } catch (const std::bad_alloc&) {
    return InternalFailure("Failed to allocate a range bitmap");
  }
}

Expected<void, Error> FilterIndex::OrEqualBitmapInto(std::string_view column, std::string_view operand,
                                                     roaring_bitmap_t* destination) const {
  if (destination == nullptr) {
    return InternalFailure("Equality destination bitmap is null");
  }
  try {
    const FilterOperands operands = BuildFilterOperands(operand);
    std::shared_lock lock(mutex_);
    const auto column_iter = column_bitmaps_.find(column);
    if (column_iter == column_bitmaps_.end()) {
      return {};
    }
    const ValueBitmapMap& values = column_iter->second.values;

    // At most one key per stored type equals the operand.
    std::vector<const roaring_bitmap_t*> selected;
    const auto select_key = [&](const FilterValue& value) {
      if (const auto iter = values.find(SerializeFilterValue(value)); iter != values.end()) {
        selected.push_back(iter->second.get());
      }
    };
    auto section_begin = values.begin();
    while (section_begin != values.end()) {
      const uint8_t tag = static_cast<uint8_t>(static_cast<unsigned char>(section_begin->first[0]));
      if (tag == internal::kTypeIndexString) {
        select_key(FilterValue{operands.text});
      } else if (tag == internal::kTypeIndexDouble) {
        // Looked up by key: the typed order cannot tell 0.0 from -0.0.
        if (operands.real) {
          select_key(FilterValue{*operands.real});
        }
      } else if (HasComparisonClass(tag, operands)) {
        const RangeProbe probe{RangeOp::kGreaterOrEqual, tag, &operands};
        const auto iter = values.lower_bound(ValuePartition{tag, &RangeBoundaryIsRight, &probe});
        if (iter != values.end() && static_cast<uint8_t>(static_cast<unsigned char>(iter->first[0])) == tag) {
          const auto value = DecodeFixedWidthValue(tag, std::string_view(iter->first).substr(1));
          if (value && FilterValueEquals(*value, operands)) {
            selected.push_back(iter->second.get());
          }
        }
      }
      section_begin = values.lower_bound(ValuePartition{tag, &NeverRight, nullptr});
    }

    if (!OrUnionInto(selected, destination)) {
      return InternalFailure("Failed to allocate an equality bitmap");
    }
    return {};
  } catch (const std::bad_alloc&) {
    return InternalFailure("Failed to allocate an equality bitmap");
  }
}

}  // namespace mygramdb::storage
