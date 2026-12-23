/**
 * @file config_help.cpp
 * @brief Configuration help system implementation
 */

#include "config/config_help.h"

#include <algorithm>
#include <cctype>
#include <sstream>

#include "config/config_schema_embedded.h"
#include "config/display_string.h"
#include "utils/constants.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/string_utils.h"

namespace mygramdb::config {

namespace {

/**
 * @brief Convert JSON value to string representation
 *
 * @param value JSON value
 * @return String representation
 */
std::string JsonValueToString(const nlohmann::json& value) {
  if (value.is_string()) {
    // Escaped so a quote or line break in a value cannot end the string or the response line.
    return "\"" + EscapeDisplayString(value.get<std::string>()) + "\"";
  }
  if (value.is_boolean()) {
    return value.get<bool>() ? "true" : "false";
  }
  if (value.is_number()) {
    return value.dump();
  }
  if (value.is_null()) {
    return "null";
  }
  return value.dump();
}

/**
 * @brief Convert Config struct to JSON for display
 *
 * @param config Configuration object
 * @return JSON representation
 */
nlohmann::json ConfigToJson(const Config& config) {
  nlohmann::json json;

  // MySQL configuration
  json["mysql"] = {
      {"host", config.mysql.host},
      {"port", config.mysql.port},
      {"user", config.mysql.user},
      {"password", config.mysql.password.empty() ? "" : "***"},
      {"database", config.mysql.database},
      {"use_gtid", config.mysql.use_gtid},
      {"binlog_format", config.mysql.binlog_format},
      {"binlog_row_image", config.mysql.binlog_row_image},
      {"connect_timeout_ms", config.mysql.connect_timeout_ms},
      {"read_timeout_ms", config.mysql.read_timeout_ms},
      {"write_timeout_ms", config.mysql.write_timeout_ms},
      {"session_timeout_sec", config.mysql.session_timeout_sec},
      {"ssl_enable", config.mysql.ssl_enable},
      {"ssl_ca", config.mysql.ssl_ca},
      {"ssl_cert", config.mysql.ssl_cert},
      {"ssl_key", config.mysql.ssl_key},
      {"ssl_verify_server_cert", config.mysql.ssl_verify_server_cert},
      {"ignored_ddl_prefixes", config.mysql.ignored_ddl_prefixes},
      {"datetime_timezone", config.mysql.datetime_timezone},
  };

  // Tables configuration
  json["tables"] = nlohmann::json::array();
  for (const auto& table : config.tables) {
    nlohmann::json table_json = {
        {"name", table.name},
        {"database", table.database},
        {"primary_key", table.primary_key},
        {"ngram_size", table.ngram_size},
        {"kanji_ngram_size", table.kanji_ngram_size},
        {"cross_boundary_ngrams", table.cross_boundary_ngrams},
    };

    // Text source
    table_json["text_source"] = {
        {"column", table.text_source.column},
        {"concat", table.text_source.concat},
        {"delimiter", table.text_source.delimiter},
    };

    // Required filters
    table_json["required_filters"] = nlohmann::json::array();
    for (const auto& filter : table.required_filters) {
      table_json["required_filters"].push_back({
          {"name", filter.name},
          {"type", filter.type},
          {"op", filter.op},
          {"value", filter.value},
          {"bitmap_index", filter.bitmap_index},
      });
    }

    // Filters
    table_json["filters"] = nlohmann::json::array();
    for (const auto& filter : table.filters) {
      table_json["filters"].push_back({
          {"name", filter.name},
          {"type", filter.type},
          {"dict_compress", filter.dict_compress},
          {"bitmap_index", filter.bitmap_index},
          {"bucket", filter.bucket},
      });
    }

    table_json["synonyms"] = {
        {"enable", table.synonyms.enable},
        {"file", table.synonyms.file},
    };

    // Posting configuration
    table_json["posting"] = {
        {"block_size", table.posting.block_size},
        {"freq_bits", table.posting.freq_bits},
        {"use_roaring", table.posting.use_roaring},
    };

    json["tables"].push_back(table_json);
  }

  // Build configuration
  json["build"] = {
      {"mode", config.build.mode},
      {"batch_size", config.build.batch_size},
      {"parallelism", config.build.parallelism},
      {"throttle_ms", config.build.throttle_ms},
  };

  // Replication configuration
  json["replication"] = {
      {"enable", config.replication.enable},
      {"auto_initial_snapshot", config.replication.auto_initial_snapshot},
      {"server_id", config.replication.server_id},
      {"start_from", config.replication.start_from},
      {"queue_size", config.replication.queue_size},
      {"reconnect_backoff_min_ms", config.replication.reconnect_backoff_min_ms},
      {"reconnect_backoff_max_ms", config.replication.reconnect_backoff_max_ms},
  };

  // Memory configuration
  json["memory"] = {
      {"hard_limit_mb", config.memory.hard_limit_mb},
      {"soft_target_mb", config.memory.soft_target_mb},
      {"arena_chunk_mb", config.memory.arena_chunk_mb},
      {"roaring_threshold", config.memory.roaring_threshold},
      {"minute_epoch", config.memory.minute_epoch},
      {"verify_text", config.memory.verify_text},
      {"normalize",
       {
           {"nfkc", config.memory.normalize.nfkc},
           {"width", config.memory.normalize.width},
           {"lower", config.memory.normalize.lower},
       }},
  };

  // BM25 configuration
  json["bm25"] = {
      {"enable", config.bm25.enable},
      {"k1", config.bm25.k1},
      {"b", config.bm25.b},
  };

  // Dump configuration
  json["dump"] = {
      {"dir", config.dump.dir},
      {"default_filename", config.dump.default_filename},
      {"load_on_startup", config.dump.load_on_startup},
      {"interval_sec", config.dump.interval_sec},
      {"retain", config.dump.retain},
      {"restore_memory_budget_mb", config.dump.restore_memory_budget_mb},
      {"restore_max_section_mb", config.dump.restore_max_section_mb},
  };

  // API configuration
  json["api"] = {
      {"admin_token", config.api.admin_token.empty() ? "" : "***"},
      {"tcp",
       {
           {"bind", config.api.tcp.bind},
           {"port", config.api.tcp.port},
           {"max_connections", config.api.tcp.max_connections},
           {"worker_threads", config.api.tcp.worker_threads},
           {"recv_timeout_sec", config.api.tcp.recv_timeout_sec},
           {"idle_timeout_sec", config.api.tcp.idle_timeout_sec},
           {"reaper_interval_sec", config.api.tcp.reaper_interval_sec},
           {"thread_pool_queue_size", config.api.tcp.thread_pool_queue_size},
           {"keepalive",
            {
                {"enabled", config.api.tcp.keepalive.enabled},
                {"idle_sec", config.api.tcp.keepalive.idle_sec},
                {"interval_sec", config.api.tcp.keepalive.interval_sec},
                {"probe_count", config.api.tcp.keepalive.probe_count},
            }},
           {"max_write_queue_bytes", config.api.tcp.max_write_queue_bytes},
           {"max_total_buffered_bytes", config.api.tcp.max_total_buffered_bytes},
           {"max_pending_frames", config.api.tcp.max_pending_frames},
           {"max_pending_frame_bytes", config.api.tcp.max_pending_frame_bytes},
       }},
      {"http",
       {
           {"enable", config.api.http.enable},
           {"bind", config.api.http.bind},
           {"port", config.api.http.port},
           {"max_connections", config.api.http.max_connections},
           {"trusted_proxies", config.api.http.trusted_proxies},
           {"enable_cors", config.api.http.enable_cors},
           {"cors_allow_origin", config.api.http.cors_allow_origin},
           {"read_timeout_sec", config.api.http.read_timeout_sec},
           {"write_timeout_sec", config.api.http.write_timeout_sec},
           {"max_body_bytes", config.api.http.max_body_bytes},
       }},
      {"unix_socket", {{"path", config.api.unix_socket.path}}},
      {"rate_limiting",
       {
           {"enable", config.api.rate_limiting.enable},
           {"capacity", config.api.rate_limiting.capacity},
           {"refill_rate", config.api.rate_limiting.refill_rate},
           {"max_clients", config.api.rate_limiting.max_clients},
       }},
      {"default_limit", config.api.default_limit},
      {"max_query_length", config.api.max_query_length},
  };

  // Network configuration
  json["network"] = {{"allow_cidrs", config.network.allow_cidrs}};

  // Logging configuration
  json["logging"] = {
      {"level", config.logging.level},
      {"format", config.logging.format},
      {"file", config.logging.file},
  };

  // Cache configuration
  json["cache"] = {
      {"enabled", config.cache.enabled},
      {"max_memory_mb", config.cache.max_memory_bytes / mygram::constants::kBytesPerMegabyte},
      {"min_query_cost_ms", config.cache.min_query_cost_ms},
      {"ttl_seconds", config.cache.ttl_seconds},
      {"invalidation_strategy", config.cache.invalidation_strategy},
      {"compression_enabled", config.cache.compression_enabled},
      {"eviction_batch_size", config.cache.eviction_batch_size},
      {"invalidation",
       {
           {"batch_size", config.cache.invalidation.batch_size},
           {"max_delay_ms", config.cache.invalidation.max_delay_ms},
           {"max_queue_size", config.cache.invalidation.max_queue_size},
       }},
  };

  return json;
}

/**
 * @brief Split path into components.
 *
 * @param path Dot-separated path
 * @return Vector of path components
 */
std::vector<std::string> SplitPathComponents(const std::string& path) {
  std::vector<std::string> result;
  if (path.empty()) {
    return result;
  }

  std::istringstream stream(path);
  std::string part;
  while (std::getline(stream, part, '.')) {
    if (!part.empty()) {
      result.push_back(part);
    }
  }

  return result;
}

/**
 * @brief Navigate JSON object by dot-separated path
 *
 * @param json JSON object
 * @param path Dot-separated path (e.g., "mysql.port")
 * @return JSON value at path, the empty list a path leads through, or nullopt if not found
 */
std::optional<nlohmann::json> NavigateJsonPath(const nlohmann::json& json, const std::string& path) {
  if (path.empty()) {
    return json;
  }

  std::vector<std::string> parts = SplitPathComponents(path);
  nlohmann::json current = json;

  for (const auto& part : parts) {
    if (current.is_object() && current.contains(part)) {
      current = current[part];
    } else if (current.is_array() && current.empty()) {
      return current;
    } else if (current.is_array()) {
      // For array paths without index, return first element
      current = current[0];
      if (current.is_object() && current.contains(part)) {
        current = current[part];
      } else {
        return std::nullopt;
      }
    } else {
      return std::nullopt;
    }
  }

  return current;
}

/**
 * @brief Flatten a config JSON tree into dotted-path variable=value pairs
 *
 * Every leaf is masked through MaskSensitiveValue so this stays the single
 * choke point for SHOW VARIABLES / GET: the caller never sees a raw secret
 * it forgot to mask itself, matching what CONFIG SHOW already does via
 * FormatConfigForDisplay's MaskSensitiveFieldsRecursive.
 */
void FlattenConfigVariables(const nlohmann::json& value, const std::string& path,
                            std::map<std::string, std::string>& variables) {
  if (value.is_object()) {
    for (const auto& [key, child] : value.items()) {
      const std::string child_path = path.empty() ? key : path + "." + key;
      FlattenConfigVariables(child, child_path, variables);
    }
    return;
  }

  if (value.is_array()) {
    const bool scalar_array =
        std::all_of(value.begin(), value.end(), [](const auto& item) { return !item.is_object() && !item.is_array(); });
    if (scalar_array) {
      std::ostringstream joined;
      for (size_t index = 0; index < value.size(); ++index) {
        if (index > 0) {
          joined << ",";
        }
        if (value[index].is_string()) {
          joined << value[index].template get<std::string>();
        } else {
          joined << value[index].dump();
        }
      }
      variables[path] = MaskSensitiveValue(path, joined.str());
      return;
    }
    for (size_t index = 0; index < value.size(); ++index) {
      FlattenConfigVariables(value[index], path + "[" + std::to_string(index) + "]", variables);
    }
    return;
  }

  if (value.is_string()) {
    variables[path] = MaskSensitiveValue(path, value.get<std::string>());
  } else {
    variables[path] = MaskSensitiveValue(path, value.dump());
  }
}

/// Replace a sensitive value by its masked form; an unset one stays empty.
void MaskSensitiveJson(nlohmann::json& value, const std::string& path) {
  value = MaskSensitiveValue(path, value.is_string() ? value.get<std::string>() : value.dump());
}

/**
 * @brief Mask sensitive fields recursively in JSON
 *
 * @param json JSON object (modified in place)
 * @param path Current path (for field detection)
 */
void MaskSensitiveFieldsRecursive(nlohmann::json& json, const std::string& path) {
  if (json.is_object()) {
    for (const auto& [key, child] : json.items()) {
      std::string child_path;
      if (path.empty()) {
        child_path = key;
      } else {
        child_path.reserve(path.size() + 1 + key.size());
        child_path.assign(path);
        child_path.push_back('.');
        child_path.append(key);
      }
      if (IsSensitiveField(child_path)) {
        MaskSensitiveJson(json[key], child_path);
      } else if (child.is_object() || child.is_array()) {
        MaskSensitiveFieldsRecursive(json[key], child_path);
      }
    }
  } else if (json.is_array()) {
    for (auto& child : json) {
      MaskSensitiveFieldsRecursive(child, path);
    }
  }
}

/**
 * @brief Convert JSON to YAML-like string format
 *
 * Uses CRLF line endings for TCP protocol compatibility.
 *
 * @param json JSON object
 * @param indent Current indentation level
 * @return YAML-formatted string with CRLF line endings
 */
std::string JsonToYaml(const nlohmann::json& json, int indent = 0) {
  std::ostringstream oss;
  std::string indent_str(indent * 2, ' ');
  const auto is_block = [](const nlohmann::json& value) {
    return (value.is_object() || value.is_array()) && !value.empty();
  };

  if (json.is_object()) {
    for (const auto& [key, child] : json.items()) {
      oss << indent_str << key << ":";
      if (is_block(child)) {
        oss << "\r\n" << JsonToYaml(child, indent + 1);
      } else {
        oss << " " << JsonValueToString(child) << "\r\n";
      }
    }
  } else if (is_block(json)) {
    for (const auto& item : json) {
      oss << indent_str << "-";
      if (item.is_object()) {
        // First property on same line, rest indented
        bool first = true;
        for (const auto& [key, value] : item.items()) {
          if (first) {
            oss << " " << key << ":";
            if (is_block(value)) {
              oss << "\r\n" << JsonToYaml(value, indent + 2);
            } else {
              oss << " " << JsonValueToString(value) << "\r\n";
            }
            first = false;
          } else {
            oss << std::string((indent + 1) * 2, ' ') << key << ":";
            if (is_block(value)) {
              oss << "\r\n" << JsonToYaml(value, indent + 2);
            } else {
              oss << " " << JsonValueToString(value) << "\r\n";
            }
          }
        }
      } else {
        oss << " " << JsonValueToString(item) << "\r\n";
      }
    }
  } else {
    oss << indent_str << JsonValueToString(json) << "\r\n";
  }

  return oss.str();
}

}  // namespace

// ConfigSchemaExplorer implementation

mygram::utils::Expected<ConfigSchemaExplorer, mygram::utils::Error> ConfigSchemaExplorer::Create() {
  try {
    nlohmann::json schema = nlohmann::json::parse(kConfigSchemaJson);
    return ConfigSchemaExplorer(std::move(schema));
  } catch (const nlohmann::json::exception& e) {
    return mygram::utils::MakeUnexpected(
        mygram::utils::MakeError(mygram::utils::ErrorCode::kConfigSchemaError,
                                 "Failed to parse embedded JSON Schema: " + std::string(e.what())));
  }
}

std::optional<ConfigHelpInfo> ConfigSchemaExplorer::GetHelp(const std::string& path) const {
  auto node = FindSchemaNode(path);
  if (!node.has_value()) {
    return std::nullopt;
  }

  auto info = ExtractHelpInfo(path, node.value());
  if (path.empty()) {
    return info;
  }

  // JSON Schema expresses requiredness on the parent object, not on the
  // property itself. Traverse the path again to inspect the final property's
  // parent (including array item schemas for paths such as tables.name).
  nlohmann::json parent = schema_;
  const auto parts = SplitPath(path);
  for (size_t i = 0; i < parts.size(); ++i) {
    if (parent.value("type", nlohmann::json{}) == "array" && parent.contains("items")) {
      parent = parent["items"];
    }
    if (!parent.contains("properties") || !parent["properties"].contains(parts[i])) {
      return std::nullopt;
    }
    if (i + 1 == parts.size() && parent.contains("required") && parent["required"].is_array()) {
      info.required = std::any_of(
          parent["required"].begin(), parent["required"].end(),
          [&](const nlohmann::json& field) { return field.is_string() && field.get<std::string>() == parts[i]; });
    }
    parent = parent["properties"][parts[i]];
  }
  return info;
}

std::map<std::string, std::string> ConfigSchemaExplorer::ListPaths(const std::string& parent_path) const {
  std::map<std::string, std::string> result;

  auto node = parent_path.empty() ? std::make_optional(schema_) : FindSchemaNode(parent_path);
  if (!node.has_value()) {
    return result;
  }

  auto current = node.value();

  // Handle array type - navigate to items schema
  if (current.contains("type") && current["type"] == "array" && current.contains("items")) {
    current = current["items"];
  }

  // List properties
  if (current.contains("properties")) {
    const auto& properties = current["properties"];
    for (const auto& [key, property] : properties.items()) {
      std::string description;
      if (property.contains("description")) {
        description = property["description"].get<std::string>();
      }
      result[key] = description;
    }
  }

  return result;
}

std::string ConfigSchemaExplorer::FormatHelp(const ConfigHelpInfo& info) {
  std::ostringstream oss;

  oss << info.path << "\r\n\r\n";

  // Type information
  oss << "Type: " << info.type;
  if (!info.allowed_values.empty()) {
    oss << " (enum)";
  }
  oss << "\r\n";

  // Default value
  if (info.default_value.has_value()) {
    oss << "Default: " << info.default_value.value() << "\r\n";
  }

  // Range for numbers
  if (info.minimum.has_value() || info.maximum.has_value()) {
    oss << "Range: ";
    if (info.minimum.has_value()) {
      oss << info.minimum.value();
    } else {
      oss << "-∞";
    }
    oss << " - ";
    if (info.maximum.has_value()) {
      oss << info.maximum.value();
    } else {
      oss << "+∞";
    }
    oss << "\r\n";
  } else if (info.minimum_number.has_value() || info.maximum_number.has_value()) {
    oss << "Range: ";
    if (info.minimum_number.has_value()) {
      oss << info.minimum_number.value();
    } else {
      oss << "-∞";
    }
    oss << " - ";
    if (info.maximum_number.has_value()) {
      oss << info.maximum_number.value();
    } else {
      oss << "+∞";
    }
    oss << "\r\n";
  }

  // Allowed values for enums
  if (!info.allowed_values.empty()) {
    oss << "Allowed values:\r\n";
    for (const auto& value : info.allowed_values) {
      oss << "  - " << value << "\r\n";
    }
  }

  // Required flag
  if (info.required) {
    oss << "Required: yes\r\n";
  }

  // Description (last item, no trailing newline - SendResponse adds CRLF)
  if (!info.description.empty()) {
    oss << "Description: " << info.description;
  }

  return oss.str();
}

std::string ConfigSchemaExplorer::FormatPathList(const std::map<std::string, std::string>& paths,
                                                 const std::string& parent_path) {
  std::ostringstream oss;

  if (parent_path.empty()) {
    oss << "Available configuration sections:\r\n";
  } else {
    oss << "Available paths under '" << parent_path << "':\r\n";
  }

  // Find maximum key length for alignment
  size_t max_key_length = 0;
  for (const auto& [key, _] : paths) {
    max_key_length = std::max(max_key_length, key.length());
  }

  for (const auto& [key, description] : paths) {
    oss << "  " << key;
    if (!description.empty()) {
      // Pad for alignment
      for (size_t i = key.length(); i < max_key_length + 2; ++i) {
        oss << " ";
      }
      oss << "- " << description;
    }
    oss << "\r\n";
  }

  if (!parent_path.empty()) {
    oss << "\r\nUse \"CONFIG HELP " << parent_path << ".<path>\" for detailed information.";
  } else {
    oss << "\r\nUse \"CONFIG HELP <section>\" for detailed information.";
  }

  return oss.str();
}

std::optional<nlohmann::json> ConfigSchemaExplorer::FindSchemaNode(const std::string& path) const {
  if (path.empty()) {
    return schema_;
  }

  auto parts = SplitPath(path);
  nlohmann::json current = schema_;

  for (const auto& part : parts) {
    // Handle array type - navigate to items schema
    if (current.contains("type") && current["type"] == "array" && current.contains("items")) {
      current = current["items"];
    }

    // Navigate to property
    if (current.contains("properties") && current["properties"].contains(part)) {
      current = current["properties"][part];
    } else {
      return std::nullopt;  // Path not found
    }
  }

  return current;
}

ConfigHelpInfo ConfigSchemaExplorer::ExtractHelpInfo(const std::string& path, const nlohmann::json& node) {
  ConfigHelpInfo info;
  info.path = path;

  // Extract type
  if (node.contains("type")) {
    if (node["type"].is_string()) {
      info.type = node["type"].get<std::string>();
    } else if (node["type"].is_array()) {
      // Handle union types (e.g., ["string", "null"])
      std::ostringstream oss;
      bool first = true;
      for (const auto& type : node["type"]) {
        if (!first) {
          oss << " | ";
        }
        oss << type.get<std::string>();
        first = false;
      }
      info.type = oss.str();
    }
  }

  // Extract description
  if (node.contains("description")) {
    info.description = node["description"].get<std::string>();
  }

  // Extract default value
  if (node.contains("default")) {
    info.default_value = JsonValueToString(node["default"]);
  }

  // Extract enum values
  if (node.contains("enum")) {
    for (const auto& value : node["enum"]) {
      info.allowed_values.push_back(JsonValueToString(value));
    }
  }

  // Extract numeric constraints
  if (node.contains("minimum")) {
    if (node["minimum"].is_number_integer()) {
      info.minimum = node["minimum"].get<int64_t>();
    } else if (node["minimum"].is_number_float()) {
      info.minimum_number = node["minimum"].get<double>();
    }
  }

  if (node.contains("maximum")) {
    if (node["maximum"].is_number_integer()) {
      info.maximum = node["maximum"].get<int64_t>();
    } else if (node["maximum"].is_number_float()) {
      info.maximum_number = node["maximum"].get<double>();
    }
  }

  return info;
}

std::vector<std::string> ConfigSchemaExplorer::SplitPath(const std::string& path) {
  return SplitPathComponents(path);
}

// Standalone functions

bool IsSensitiveField(const std::string& path) {
  std::string lower_path = mygram::utils::ToLower(path);
  return lower_path.find("password") != std::string::npos || lower_path.find("secret") != std::string::npos ||
         lower_path.find("ssl_key") != std::string::npos || lower_path.find("api_key") != std::string::npos ||
         lower_path.find("auth_key") != std::string::npos || lower_path.find("private_key") != std::string::npos ||
         lower_path.find("access_key") != std::string::npos || lower_path.find("token") != std::string::npos;
}

std::string MaskSensitiveValue(const std::string& path, const std::string& value) {
  if (IsSensitiveField(path) && !value.empty()) {
    return "***";
  }
  return value;
}

std::map<std::string, std::string> ConfigToVariableMap(const Config& config) {
  std::map<std::string, std::string> variables;
  FlattenConfigVariables(ConfigToJson(config), "", variables);
  return variables;
}

mygram::utils::Expected<std::string, mygram::utils::Error> FormatConfigForDisplay(const Config& config,
                                                                                  const std::string& path) {
  // Convert config struct to JSON
  nlohmann::json config_json = ConfigToJson(config);

  // Navigate to specified path if provided
  if (!path.empty()) {
    auto node = NavigateJsonPath(config_json, path);
    // Below an empty list only the schema can tell a valid key from a misspelled one.
    if (node.has_value() && node->is_array() && node->empty()) {
      auto explorer = ConfigSchemaExplorer::Create();
      if (!explorer || !explorer->GetHelp(path).has_value()) {
        node.reset();
      }
    }
    if (!node.has_value()) {
      return mygram::utils::MakeUnexpected(
          mygram::utils::MakeError(mygram::utils::ErrorCode::kConfigInvalidValue, "Path not found: " + path));
    }
    config_json = node.value();
  }

  // A scalar CONFIG SHOW path has no child key for the recursive walker to
  // inspect. Mask it directly before formatting so `CONFIG SHOW
  // mysql.password` cannot reveal the raw value.
  if (!path.empty() && IsSensitiveField(path)) {
    MaskSensitiveJson(config_json, path);
  } else {
    MaskSensitiveFieldsRecursive(config_json, path);
  }

  // Convert to YAML format
  return JsonToYaml(config_json);
}

}  // namespace mygramdb::config
