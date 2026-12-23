/**
 * @file filter_index_internal.h
 * @brief Value-key payload primitives and error construction shared by the filter_index_*.cpp translation units
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>
#include <utility>

#include "storage/document_store_internal.h"
#include "storage/filter_index.h"
#include "utils/endian_utils.h"
#include "utils/error.h"
#include "utils/expected.h"

namespace mygramdb::storage::internal {

inline mygram::utils::Expected<void, mygram::utils::Error> InternalFailure(const char* message) {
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
inline int CompareBytes(std::string_view lhs, std::string_view rhs) {
  const int cmp = lhs.compare(rhs);  // char_traits<char> compares as unsigned char
  return ThreeWay(cmp, 0);
}

/// Payload width of a fixed-width tag; nullopt for strings and unknown tags.
inline std::optional<size_t> FixedPayloadWidth(uint8_t tag) {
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

/**
 * An integer of either 64-bit domain, compared by numeric value.
 *
 * Two dumps can store one column's values under different integer types, so the
 * type a value is stored as never decides how it compares or groups.
 */
struct IntegerValue {
  bool negative = false;
  uint64_t bits = 0;  ///< Two's complement when negative, so it orders within each sign

  static IntegerValue From(int64_t value) { return {value < 0, static_cast<uint64_t>(value)}; }
  static IntegerValue From(uint64_t value) { return {false, value}; }

  friend bool operator==(const IntegerValue& lhs, const IntegerValue& rhs) {
    return lhs.negative == rhs.negative && lhs.bits == rhs.bits;
  }
  friend bool operator<(const IntegerValue& lhs, const IntegerValue& rhs) {
    return lhs.negative != rhs.negative ? lhs.negative : lhs.bits < rhs.bits;
  }
  template <typename H>
  friend H AbslHashValue(H state, const IntegerValue& value) {
    return H::combine(std::move(state), value.negative, value.bits);
  }
};

/// The integer a stored value holds; nullopt for every other type, TIME included.
std::optional<IntegerValue> IntegerOf(const FilterValue& value);

/// The integer the literal spells in either domain.
std::optional<IntegerValue> IntegerOf(const FilterOperands& operands);

/// The value a well-formed fixed-width payload holds; nullopt for strings, unknown tags and bad widths.
std::optional<FilterValue> DecodeFixedWidthValue(uint8_t tag, std::string_view payload);

template <typename T>
T LoadLittleEndian(std::string_view payload) {
  T value{};
  std::memcpy(&value, payload.data(), sizeof(T));
  return mygram::utils::FromLittleEndian(value);
}

inline double LoadDouble(std::string_view payload) {
  double value = 0.0;
  std::memcpy(&value, payload.data(), sizeof(value));
  return mygram::utils::FromLittleEndianDouble(value);
}

}  // namespace mygramdb::storage::internal
