/**
 * @file filter_value_conversion.cpp
 * @brief Conversion of text in a configured filter type to a FilterValue
 */

#include <charconv>
#include <optional>
#include <string>
#include <string_view>

#include "storage/filter_index.h"
#include "utils/datetime_converter.h"
#include "utils/numeric_parse.h"
#include "utils/string_utils.h"

namespace mygramdb::storage {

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
