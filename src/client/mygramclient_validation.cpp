/**
 * @file mygramclient_validation.cpp
 * @brief Checks of caller input before anything is sent
 */

#include "client/mygramclient_validation.h"

#include <iomanip>
#include <sstream>

#include "client/wire_quoting.h"

namespace mygramdb::client::internal {

bool FilterOpTakesValue(FilterOp op) {
  return op != FilterOp::kIsNull && op != FilterOp::kIsNotNull;
}

std::optional<std::string> ValidateNoControlCharacters(const std::string& value, const char* field_name) {
  for (unsigned char character : value) {
    if (detail::IsAsciiControl(character)) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains control character 0x" << std::uppercase << std::hex
          << std::setw(2) << std::setfill('0') << static_cast<int>(character) << ", which is not allowed";
      return oss.str();
    }
  }

  return std::nullopt;
}

std::optional<std::string> ValidateIdentifier(const std::string& value, const char* field_name) {
  if (value.empty()) {
    std::ostringstream oss;
    oss << "Input for " << field_name << " is empty";
    return oss.str();
  }
  for (size_t pos = 0; pos < value.size(); ++pos) {
    const auto character = static_cast<unsigned char>(value[pos]);
    if (detail::IsAsciiControl(character)) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains control character 0x" << std::uppercase << std::hex
          << std::setw(2) << std::setfill('0') << static_cast<int>(character) << ", which is not allowed";
      return oss.str();
    }
    // The server splits on Unicode whitespace too (spec/tcp-commands.md §2.1).
    if (detail::IsUnicodeWhitespace(value, pos)) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains whitespace, which is not allowed in identifiers";
      return oss.str();
    }
    if (detail::IsWireQuoteOrEscape(value[pos])) {
      std::ostringstream oss;
      oss << "Input for " << field_name << " contains protocol delimiter '" << static_cast<char>(character)
          << "', which is not allowed in identifiers";
      return oss.str();
    }
  }

  return std::nullopt;
}

std::optional<std::string> ValidateSearchInputs(const std::string& table, const std::string& query,
                                                const std::vector<std::string>& and_terms,
                                                const std::vector<std::string>& not_terms,
                                                const std::vector<std::pair<std::string, std::string>>& filters) {
  if (auto err = ValidateIdentifier(table, "table name")) {
    return err;
  }
  if (auto err = ValidateNoControlCharacters(query, "search query")) {
    return err;
  }
  for (const auto& term : and_terms) {
    if (auto err = ValidateNoControlCharacters(term, "AND term")) {
      return err;
    }
  }
  for (const auto& term : not_terms) {
    if (auto err = ValidateNoControlCharacters(term, "NOT term")) {
      return err;
    }
  }
  for (const auto& [key, value] : filters) {
    if (auto err = ValidateIdentifier(key, "filter key")) {
      return err;
    }
    if (auto err = ValidateNoControlCharacters(value, "filter value")) {
      return err;
    }
  }
  return std::nullopt;
}

bool IsBlank(std::string_view text) {
  size_t pos = 0;
  while (pos < text.size()) {
    if (!detail::IsUnicodeWhitespace(text, pos)) {
      return false;
    }
    // IsUnicodeWhitespace matches ASCII (1 byte), U+0085/U+00A0 (2 bytes) or a 3-byte code point.
    const auto lead = static_cast<unsigned char>(text[pos]);
    // NOLINTNEXTLINE(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
    pos += lead < 0x80 ? 1 : (lead == 0xC2 ? 2 : 3);
  }
  return true;
}

std::optional<std::string> ValidateTypedQuery(const std::string& table, const std::string& query, QueryMode mode,
                                              const std::vector<std::string>& and_terms,
                                              const std::vector<std::string>& not_terms,
                                              const std::vector<FilterCondition>& filters) {
  std::vector<std::pair<std::string, std::string>> validation_filters;
  validation_filters.reserve(filters.size());
  for (const auto& filter : filters) {
    validation_filters.emplace_back(filter.key, filter.value);
  }
  if (auto err = ValidateSearchInputs(table, query, and_terms, not_terms, validation_filters)) {
    return err;
  }
  switch (mode) {
    case QueryMode::kLiteral:
    case QueryMode::kBoolean:
      if (IsBlank(query)) {
        return std::string("Search query must not be empty; use match-all mode to list every row");
      }
      break;
    case QueryMode::kMatchAll:
      if (!query.empty()) {
        return std::string("Search query must be empty in match-all mode");
      }
      break;
    default:
      return std::string("Invalid query mode");
  }
  for (const auto& filter : filters) {
    if (filter.op > FilterOp::kIsNotNull) {
      return std::string("Invalid filter operator");
    }
    if (!FilterOpTakesValue(filter.op) && !filter.value.empty()) {
      return std::string("IS NULL and IS NOT NULL filters take no value");
    }
  }
  return std::nullopt;
}

}  // namespace mygramdb::client::internal
