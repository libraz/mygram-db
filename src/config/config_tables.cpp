/**
 * @file config_tables.cpp
 * @brief Parsing of the tables section: columns, filters and their types
 */

#include <algorithm>
#include <cstdint>
#include <nlohmann/json.hpp>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config/config.h"
#include "config/config_internal.h"
#include "utils/sql_utils.h"

namespace mygramdb::config {

const std::vector<std::string_view>& SupportedFilterTypes() {
  static const std::vector<std::string_view> kTypes = {
      "tinyint",   "tinyint_unsigned",
      "smallint",  "smallint_unsigned",
      "mediumint", "mediumint_unsigned",
      "int",       "int_unsigned",
      "bigint",    "bigint_unsigned",
      "double",    "string",
      "varchar",   "text",
      "datetime",  "date",
      "timestamp", "time",
      "boolean",
  };
  return kTypes;
}

namespace {

using json = nlohmann::json;

bool IsSupportedFilterType(const std::string& type) {
  const auto& types = SupportedFilterTypes();
  static const std::set<std::string_view> kSupportedFilterTypes(types.begin(), types.end());
  return kSupportedFilterTypes.find(type) != kSupportedFilterTypes.end();
}

std::string SupportedFilterTypesMessage() {
  std::string message;
  for (const auto type : SupportedFilterTypes()) {
    if (!message.empty()) {
      message += ", ";
    }
    message += type;
  }
  return "Valid types: " + message;
}

mygram::utils::Expected<void, mygram::utils::Error> ValidateFilterType(const std::string& type,
                                                                       const std::string& context) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  if (type == "enum" || type == "set") {
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue,
                                    context + " type '" + type +
                                        "' is not supported. ENUM/SET labels are not available from binlog row "
                                        "events without extra metadata, so configuring them as filters would make "
                                        "initial load and replication disagree."));
  }

  if (type == "float") {
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue,
                                    context + " type '" + type +
                                        "' is not supported. A FLOAT column is rendered to six significant digits in "
                                        "a result set while a binlog row image carries the whole stored value, so "
                                        "initial load and replication would filter the same row differently. Use a "
                                        "DOUBLE column and type 'double'."));
  }

  if (!IsSupportedFilterType(type)) {
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, context + " has unsupported type '" + type + "'. " +
                                                                        SupportedFilterTypesMessage()));
  }

  return {};
}

/**
 * @brief Parse required filter configuration from JSON
 */
mygram::utils::Expected<RequiredFilterConfig, mygram::utils::Error> ParseRequiredFilterConfig(const json& json_obj) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  RequiredFilterConfig config;

  // Validate required fields: name and type are mandatory
  if (!json_obj.contains("name") || json_obj["name"].get<std::string>().empty()) {
    return MakeUnexpected(MakeError(ErrorCode::kConfigMissingRequired,
                                    "Required filter error: 'name' field is required\n"
                                    "  Example:\n"
                                    "    required_filters:\n"
                                    "      - name: status\n"
                                    "        type: int\n"
                                    "        op: \"=\"\n"
                                    "        value: 1"));
  }
  config.name = json_obj["name"].get<std::string>();
  if (auto validation = internal::ValidateSQLIdentifier(config.name, "Required filter name"); !validation) {
    return MakeUnexpected(validation.error());
  }

  if (!json_obj.contains("type") || json_obj["type"].get<std::string>().empty()) {
    return MakeUnexpected(
        MakeError(ErrorCode::kConfigMissingRequired, "Required filter error: 'type' field is required for filter '" +
                                                         config.name + "'\n  " + SupportedFilterTypesMessage() +
                                                         "\n"
                                                         "  Example:\n"
                                                         "    required_filters:\n"
                                                         "      - name: status\n"
                                                         "        type: int\n"
                                                         "        op: \"=\"\n"
                                                         "        value: 1"));
  }
  config.type = json_obj["type"].get<std::string>();
  if (auto type_validation = ValidateFilterType(config.type, "Required filter '" + config.name + "'");
      !type_validation) {
    return MakeUnexpected(type_validation.error());
  }

  if (json_obj.contains("op")) {
    config.op = json_obj["op"].get<std::string>();
  }
  const bool has_value = json_obj.contains("value");
  if (has_value) {
    // value can be string or number, convert to string
    if (json_obj["value"].is_string()) {
      config.value = json_obj["value"].get<std::string>();
    } else if (json_obj["value"].is_number_unsigned()) {
      config.value = std::to_string(json_obj["value"].get<uint64_t>());
    } else if (json_obj["value"].is_number_integer()) {
      // Integer types: format without decimal point
      config.value = std::to_string(json_obj["value"].get<int64_t>());
    } else if (json_obj["value"].is_number_float()) {
      config.value = json_obj["value"].dump();
    } else if (json_obj["value"].is_boolean()) {
      if (config.type == "string" || config.type == "varchar" || config.type == "text") {
        const std::string literal = json_obj["value"].dump();
        return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue,
                                        "Required filter error: 'value' for filter '" + config.name + "' of type '" +
                                            config.type + "' is the boolean " + literal + "; write \"" + literal +
                                            "\" in quotes to compare against that text"));
      }
      config.value = json_obj["value"].get<bool>() ? "1" : "0";
    } else {
      return MakeUnexpected(
          MakeError(ErrorCode::kConfigInvalidValue,
                    "Required filter error: 'value' for filter '" + config.name +
                        "' must be a string, number, or boolean (arrays, objects, and null are not supported)"));
    }
  }
  if (json_obj.contains("bitmap_index")) {
    config.bitmap_index = json_obj["bitmap_index"].get<bool>();
  }

  // Validate operator
  std::vector<std::string> valid_ops = {"=", "!=", "<", ">", "<=", ">=", "IS NULL", "IS NOT NULL"};
  if (std::find(valid_ops.begin(), valid_ops.end(), config.op) == valid_ops.end()) {
    std::stringstream err_msg;
    err_msg << "Invalid operator in required_filters: '" << config.op << "'\n";
    err_msg << "  Valid operators: =, !=, <, >, <=, >=, IS NULL, IS NOT NULL\n";
    err_msg << "  Example:\n";
    err_msg << "    required_filters:\n";
    err_msg << "      - name: status\n";
    err_msg << "        type: int\n";
    err_msg << "        op: \"=\"\n";
    err_msg << "        value: 1";
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
  }

  if (config.type == "boolean" && config.op != "=" && config.op != "!=" && config.op != "IS NULL" &&
      config.op != "IS NOT NULL") {
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, "Required boolean filter '" + config.name +
                                                                        "' supports only =, !=, IS NULL, and IS NOT "
                                                                        "NULL"));
  }

  // Validate: IS NULL/IS NOT NULL should not have a value
  if ((config.op == "IS NULL" || config.op == "IS NOT NULL") && has_value) {
    std::stringstream err_msg;
    err_msg << "Required filter error: Operator '" << config.op << "' should not have a value\n";
    err_msg << "  For NULL checks, omit the 'value' field.\n";
    err_msg << "  Example:\n";
    err_msg << "    required_filters:\n";
    err_msg << "      - name: deleted_at\n";
    err_msg << "        type: datetime\n";
    err_msg << "        op: \"IS NULL\"";
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
  }

  // Validate: Other operators should have a value
  auto is_null_operator = [&config]() -> bool { return config.op == "IS NULL" || config.op == "IS NOT NULL"; };

  if (!is_null_operator() && !has_value) {
    std::stringstream err_msg;
    err_msg << "Required filter error: Operator '" << config.op << "' requires a value\n";
    err_msg << "  Please provide a 'value' field for this operator.\n";
    err_msg << "  Example:\n";
    err_msg << "    required_filters:\n";
    err_msg << "      - name: status\n";
    err_msg << "        type: int\n";
    err_msg << "        op: \"" << config.op << "\"\n";
    err_msg << "        value: 1";
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
  }

  const bool supports_empty_string = config.type == "string" || config.type == "varchar" || config.type == "text";
  if (!is_null_operator() && config.value.empty() && !supports_empty_string) {
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue,
                                    "Required filter error: Empty 'value' is valid only for string, varchar, and text "
                                    "filters; filter '" +
                                        config.name + "' has type '" + config.type + "'"));
  }

  return config;
}

/**
 * @brief Parse filter configuration from JSON
 */
mygram::utils::Expected<FilterConfig, mygram::utils::Error> ParseFilterConfig(const json& json_obj) {
  using mygram::utils::MakeUnexpected;

  FilterConfig config;

  if (json_obj.contains("name")) {
    config.name = json_obj["name"].get<std::string>();
  }
  if (auto validation = internal::ValidateSQLIdentifier(config.name, "Filter name"); !validation) {
    return MakeUnexpected(validation.error());
  }
  if (json_obj.contains("type")) {
    config.type = json_obj["type"].get<std::string>();
  }
  if (auto type_validation = ValidateFilterType(config.type, "Filter '" + config.name + "'"); !type_validation) {
    return MakeUnexpected(type_validation.error());
  }
  if (json_obj.contains("dict_compress")) {
    config.dict_compress = json_obj["dict_compress"].get<bool>();
  }
  if (json_obj.contains("bitmap_index")) {
    config.bitmap_index = json_obj["bitmap_index"].get<bool>();
  }
  if (json_obj.contains("bucket")) {
    config.bucket = json_obj["bucket"].get<std::string>();
  }

  return config;
}

}  // namespace

namespace internal {

mygram::utils::Expected<void, mygram::utils::Error> ValidateSQLIdentifier(const std::string& identifier,
                                                                          const std::string& context) {
  auto quoted = mygramdb::utils::QuoteSQLIdentifier(identifier);
  if (!quoted) {
    return mygram::utils::MakeUnexpected(mygram::utils::MakeError(mygram::utils::ErrorCode::kConfigInvalidValue,
                                                                  context + ": " + quoted.error().message()));
  }
  return {};
}

mygram::utils::Expected<TableConfig, mygram::utils::Error> ParseTableConfig(const json& json_obj) {
  using mygram::utils::ErrorCode;
  using mygram::utils::MakeError;
  using mygram::utils::MakeUnexpected;

  TableConfig config;

  if (!json_obj.contains("name")) {
    std::stringstream err_msg;
    err_msg << "Table configuration error: Missing required 'name' field\n";
    err_msg << "  Each table configuration must have a 'name' field.\n";
    err_msg << "  Example:\n";
    err_msg << "    tables:\n";
    err_msg << "      - name: my_table\n";
    err_msg << "        primary_key: id\n";
    err_msg << "        text_source:\n";
    err_msg << "          column: content";
    return MakeUnexpected(MakeError(ErrorCode::kConfigMissingRequired, err_msg.str()));
  }
  config.name = json_obj["name"].get<std::string>();
  if (auto validation = internal::ValidateSQLIdentifier(config.name, "Table name"); !validation) {
    return MakeUnexpected(validation.error());
  }

  if (json_obj.contains("database")) {
    config.database = json_obj["database"].get<std::string>();
    if (auto validation = internal::ValidateSQLIdentifier(config.database, "Table database"); !validation) {
      return MakeUnexpected(validation.error());
    }
  }
  if (json_obj.contains("primary_key")) {
    config.primary_key = json_obj["primary_key"].get<std::string>();
  }
  if (auto validation = internal::ValidateSQLIdentifier(config.primary_key, "Primary key column"); !validation) {
    return MakeUnexpected(validation.error());
  }
  if (json_obj.contains("ngram_size")) {
    config.ngram_size = json_obj["ngram_size"].get<int>();
  }
  if (json_obj.contains("kanji_ngram_size")) {
    config.kanji_ngram_size = json_obj["kanji_ngram_size"].get<int>();
    if (config.kanji_ngram_size < 0 || config.kanji_ngram_size > 10) {
      return MakeUnexpected(
          MakeError(ErrorCode::kConfigInvalidValue, "Configuration error in table '" + config.name +
                                                        "': kanji_ngram_size must be between 0 and 10 (got " +
                                                        std::to_string(config.kanji_ngram_size) + ")"));
    }
  }
  // If kanji_ngram_size is 0 or not specified, use ngram_size
  if (config.kanji_ngram_size == 0) {
    config.kanji_ngram_size = config.ngram_size;
  }
  if (json_obj.contains("cross_boundary_ngrams")) {
    config.cross_boundary_ngrams = json_obj["cross_boundary_ngrams"].get<bool>();
  }

  // Check for deprecated where_clause
  if (json_obj.contains("where_clause")) {
    std::stringstream err_msg;
    err_msg << "Configuration error in table '" << config.name << "': 'where_clause' is no longer supported\n";
    err_msg << "  Please use 'required_filters' instead.\n";
    err_msg << "  Migration guide:\n";
    err_msg << "    Old format: where_clause: \"status = 1\"\n";
    err_msg << "    New format:\n";
    err_msg << "      required_filters:\n";
    err_msg << "        - name: status\n";
    err_msg << "          type: int\n";
    err_msg << "          op: \"=\"\n";
    err_msg << "          value: 1";
    return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, err_msg.str()));
  }

  // Parse text_source
  if (json_obj.contains("text_source")) {
    const auto& text_source = json_obj["text_source"];
    if (text_source.contains("column")) {
      config.text_source.column = text_source["column"].get<std::string>();
      if (auto validation = internal::ValidateSQLIdentifier(config.text_source.column, "Text source column");
          !validation) {
        return MakeUnexpected(validation.error());
      }
    }
    if (text_source.contains("concat")) {
      config.text_source.concat = text_source["concat"].get<std::vector<std::string>>();
      for (const auto& column : config.text_source.concat) {
        if (auto validation = internal::ValidateSQLIdentifier(column, "Text source concat column"); !validation) {
          return MakeUnexpected(validation.error());
        }
      }
    }
    if (text_source.contains("delimiter")) {
      config.text_source.delimiter = text_source["delimiter"].get<std::string>();
    }
  }

  // Parse required_filters
  if (json_obj.contains("required_filters")) {
    for (const auto& filter_json : json_obj["required_filters"]) {
      auto filter_result = ParseRequiredFilterConfig(filter_json);
      if (!filter_result) {
        return MakeUnexpected(filter_result.error());
      }
      config.required_filters.push_back(std::move(*filter_result));
    }
  }

  // Parse filters (optional filters for search-time filtering)
  if (json_obj.contains("filters")) {
    for (const auto& filter_json : json_obj["filters"]) {
      auto filter_result = ParseFilterConfig(filter_json);
      if (!filter_result) {
        return MakeUnexpected(filter_result.error());
      }
      config.filters.push_back(*filter_result);
    }
  }

  // A physical column has one value domain. Allowing required/optional
  // declarations to assign different types makes snapshot and binlog paths
  // materialize different std::variant alternatives for the same column.
  std::unordered_map<std::string, std::string> filter_column_types;
  for (const auto& required : config.required_filters) {
    auto [it, inserted] = filter_column_types.emplace(required.name, required.type);
    if (!inserted && it->second != required.type) {
      return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, "Configuration error in table '" + config.name +
                                                                          "': filter column '" + required.name +
                                                                          "' has conflicting types '" + it->second +
                                                                          "' and '" + required.type + "'"));
    }
  }
  for (const auto& optional : config.filters) {
    auto [it, inserted] = filter_column_types.emplace(optional.name, optional.type);
    if (!inserted && it->second != optional.type) {
      return MakeUnexpected(MakeError(ErrorCode::kConfigInvalidValue, "Configuration error in table '" + config.name +
                                                                          "': filter column '" + optional.name +
                                                                          "' has conflicting types '" + it->second +
                                                                          "' and '" + optional.type + "'"));
    }
  }

  // Parse posting config
  if (json_obj.contains("posting")) {
    const auto& posting = json_obj["posting"];
    if (posting.contains("block_size")) {
      config.posting.block_size = posting["block_size"].get<int>();
    }
    if (posting.contains("freq_bits")) {
      config.posting.freq_bits = posting["freq_bits"].get<int>();
    }
    if (posting.contains("use_roaring")) {
      config.posting.use_roaring = posting["use_roaring"].get<std::string>();
    }
  }

  // Parse synonyms config
  if (json_obj.contains("synonyms")) {
    const auto& syn = json_obj["synonyms"];
    if (syn.contains("enable")) {
      config.synonyms.enable = syn["enable"].get<bool>();
    }
    if (syn.contains("file")) {
      config.synonyms.file = syn["file"].get<std::string>();
      if (auto v = internal::ValidatePathNoTraversal(config.synonyms.file, "tables[].synonyms.file"); !v) {
        return MakeUnexpected(v.error());
      }
    }
  }
  if (config.synonyms.enable && config.synonyms.file.empty()) {
    return MakeUnexpected(MakeError(
        ErrorCode::kConfigInvalidValue,
        "Configuration error in table '" + config.name + "': synonyms.file is required when synonyms.enable=true"));
  }

  return config;
}

}  // namespace internal

}  // namespace mygramdb::config
