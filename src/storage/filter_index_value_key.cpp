/**
 * @file filter_index_value_key.cpp
 * @brief Serialized filter value keys: encoding, typed key order and display decoding
 */

#include <charconv>
#include <cmath>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>

#include "storage/document_store_internal.h"
#include "storage/filter_index.h"
#include "storage/filter_index_internal.h"
#include "utils/endian_utils.h"

namespace mygramdb::storage {

using internal::CompareBytes;
using internal::FixedPayloadWidth;
using internal::LoadDouble;
using internal::LoadLittleEndian;
using internal::ThreeWay;

namespace {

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

}  // namespace

namespace internal {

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

std::optional<IntegerValue> IntegerOf(const FilterValue& value) {
  return std::visit(
      [](const auto& val) -> std::optional<IntegerValue> {
        using T = std::decay_t<decltype(val)>;
        if constexpr (!std::is_integral_v<T> || std::is_same_v<T, bool>) {
          return std::nullopt;
        } else if constexpr (std::is_unsigned_v<T>) {
          return IntegerValue::From(static_cast<uint64_t>(val));
        } else {
          return IntegerValue::From(static_cast<int64_t>(val));
        }
      },
      value);
}

std::optional<IntegerValue> IntegerOf(const FilterOperands& operands) {
  if (operands.signed_integer) {
    return IntegerValue::From(*operands.signed_integer);
  }
  if (operands.unsigned_integer) {
    return IntegerValue::From(*operands.unsigned_integer);
  }
  return std::nullopt;
}

}  // namespace internal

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

}  // namespace mygramdb::storage
