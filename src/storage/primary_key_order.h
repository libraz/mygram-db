/**
 * @file primary_key_order.h
 * @brief The order of primary keys in a page: integers by value, other keys by their bytes
 */

#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "utils/numeric_parse.h"

namespace mygramdb::storage {

/// Width of a zero-padded integer sort key
inline constexpr int kNumericWidth = 20;

// Buffer size for std::to_chars: max uint64_t is 20 digits + null terminator
inline constexpr size_t kToCharsBufferSize = 21;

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
 * @brief Sort key of a primary key that reads as an integer
 *
 * An integer is an optional '-' followed by digits only, leading zeros allowed,
 * within INT64_MIN..UINT64_MAX. Negative values keep the '-', which sorts before
 * every digit, followed by the two's complement, which grows with the value.
 *
 * @param pk_str Primary key string
 * @return Sort key, or std::nullopt when the key is not such an integer
 */
inline std::optional<std::string> ParseNumericPrimaryKey(std::string_view pk_str) {
  if (auto value = mygram::utils::ParseNumeric<uint64_t>(pk_str)) {
    return ToZeroPaddedString(*value, kNumericWidth);
  }
  if (auto value = mygram::utils::ParseNumeric<int64_t>(pk_str)) {
    const auto complement = static_cast<uint64_t>(*value);
    return *value < 0 ? "-" + ToZeroPaddedString(complement, kNumericWidth)
                      : ToZeroPaddedString(complement, kNumericWidth);
  }
  return std::nullopt;
}

/**
 * @brief Build the sort key for a primary key string
 *
 * Integer keys (see ParseNumericPrimaryKey) are padded so that lexicographic
 * comparison matches numeric order; every other key is used as-is. Mapping the
 * whole value space into a single key space is what makes comparison a strict
 * weak ordering when numeric and non-numeric keys are mixed.
 *
 * @param pk_str Primary key string
 * @return Sort key string
 */
inline std::string MakePrimaryKeySortKey(std::string_view pk_str) {
  auto padded = ParseNumericPrimaryKey(pk_str);
  return padded.has_value() ? std::move(*padded) : std::string(pk_str);
}

/// Whether @p lhs comes before @p rhs in ascending primary-key order; keys of equal value do not.
inline bool PrimaryKeyLess(std::string_view lhs, std::string_view rhs) {
  const auto unsigned_lhs = mygram::utils::ParseNumeric<uint64_t>(lhs);
  const auto unsigned_rhs = mygram::utils::ParseNumeric<uint64_t>(rhs);
  if (unsigned_lhs.has_value() && unsigned_rhs.has_value()) {
    return *unsigned_lhs < *unsigned_rhs;
  }
  return MakePrimaryKeySortKey(lhs) < MakePrimaryKeySortKey(rhs);
}

}  // namespace mygramdb::storage
