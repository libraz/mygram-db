/**
 * @file config_yaml.cpp
 * @brief Conversion of a YAML document to the JSON the configuration parser reads
 */

#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <string>
#include <system_error>

#include "config/config_internal.h"

namespace mygramdb::config {

namespace {

using json = nlohmann::json;

bool IsRequiredFilterValueKey(const std::string& key) {
  return key == "value";
}

bool IsStrictIntegerLiteral(const std::string& value) {
  if (value.empty()) {
    return false;
  }
  size_t pos = 0;
  if (value[pos] == '-') {
    ++pos;
    if (pos == value.size()) {
      return false;
    }
  }
  if (value[pos] == '0') {
    return pos + 1 == value.size();
  }
  if (value[pos] < '1' || value[pos] > '9') {
    return false;
  }
  for (++pos; pos < value.size(); ++pos) {
    if (value[pos] < '0' || value[pos] > '9') {
      return false;
    }
  }
  return true;
}

/// A number written with a decimal point, an exponent, or both.
bool IsStrictDecimalLiteral(const std::string& value) {
  const auto is_digit = [](char ch) { return ch >= '0' && ch <= '9'; };
  const size_t exponent_pos = value.find_first_of("eE");
  const bool has_exponent = exponent_pos != std::string::npos;
  if (has_exponent) {
    size_t first_digit = exponent_pos + 1;
    if (first_digit < value.size() && (value[first_digit] == '+' || value[first_digit] == '-')) {
      ++first_digit;
    }
    if (first_digit >= value.size() ||
        !std::all_of(value.begin() + static_cast<std::ptrdiff_t>(first_digit), value.end(), is_digit)) {
      return false;
    }
  }

  const std::string mantissa = value.substr(0, exponent_pos);
  size_t dot_count = 0;
  size_t digit_count = 0;
  for (size_t i = 0; i < mantissa.size(); ++i) {
    const char ch = mantissa[i];
    if (i == 0 && ch == '-') {
      continue;
    }
    if (ch == '.') {
      ++dot_count;
      continue;
    }
    if (!is_digit(ch)) {
      return false;
    }
    ++digit_count;
  }
  return digit_count > 0 && (dot_count == 1 || (has_exponent && dot_count == 0));
}

json ParseYamlScalar(const YAML::Node& node, bool preserve_scalar_string) {
  const std::string value = node.as<std::string>();
  // Preserve explicitly quoted/tagged YAML strings instead of guessing their
  // type from the contents (for example password: "12345").
  const std::string tag = node.Tag();
  const bool explicitly_tagged_string = tag == "!" || tag == "tag:yaml.org,2002:str" || tag == "!!str";
  if (explicitly_tagged_string) {
    return value;
  }
  if (value == "true") {
    return true;
  }
  if (value == "false") {
    return false;
  }
  // Numbers keep their spelling; a boolean must reach the filter as it does from JSON.
  if (preserve_scalar_string) {
    return value;
  }
  if (IsStrictIntegerLiteral(value)) {
    if (!value.empty() && value[0] == '-') {
      int64_t signed_value = 0;
      auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), signed_value);
      if (ec == std::errc() && ptr == value.data() + value.size()) {
        return signed_value;
      }
    } else {
      uint64_t unsigned_value = 0;
      auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), unsigned_value);
      if (ec == std::errc() && ptr == value.data() + value.size()) {
        return unsigned_value;
      }
    }
    return value;
  }
  if (IsStrictDecimalLiteral(value)) {
    double double_value = 0.0;
    auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), double_value);
    if (ec == std::errc() && ptr == value.data() + value.size()) {
      return double_value;
    }
  }
  return value;
}

/**
 * @brief Convert YAML node to JSON object recursively
 */
json YamlToJsonImpl(const YAML::Node& node, bool preserve_scalar_string = false) {
  switch (node.Type()) {
    case YAML::NodeType::Null:
      return {};
    case YAML::NodeType::Scalar: {
      return ParseYamlScalar(node, preserve_scalar_string);
    }
    case YAML::NodeType::Sequence: {
      json result = json::array();
      for (const auto& item : node) {
        result.push_back(YamlToJsonImpl(item));
      }
      return result;
    }
    case YAML::NodeType::Map: {
      json result = json::object();
      for (const auto& key_value : node) {
        const std::string key = key_value.first.as<std::string>();
        result[key] = YamlToJsonImpl(key_value.second, IsRequiredFilterValueKey(key));
      }
      return result;
    }
    default:
      return {};
  }
}

}  // namespace

namespace internal {

nlohmann::json YamlToJson(const YAML::Node& node) {
  return YamlToJsonImpl(node);
}

}  // namespace internal

}  // namespace mygramdb::config
