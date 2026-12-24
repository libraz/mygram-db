/**
 * @file dump_format_v1_config.cpp
 * @brief Config serialization/deserialization for dump format V1
 */

#include <array>
#include <string>
#include <string_view>

#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "utils/binary_io.h"
#include "utils/string_utils.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_v1 {

using namespace mygram::utils;
using internal::ReadString;
using internal::WriteString;

namespace {

constexpr uint32_t kTableConfigIncludesDatabaseFlag = 0x80000000U;
using dump_format_limits::config::kMaxCidrCount;
using dump_format_limits::config::kMaxConcatColumnCount;
using dump_format_limits::config::kMaxOptionalFilterCount;
using dump_format_limits::config::kMaxRequiredFilterCount;
using dump_format_limits::config::kMaxTableCount;

Expected<void, Error> ValidateSerializedString(const std::string& field, std::string_view value, uint32_t max_length) {
  if (value.size() > max_length) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "Serialized field " + field + " length " + std::to_string(value.size()) +
                                        " exceeds maximum " + std::to_string(max_length)));
  }
  return {};
}

Expected<void, Error> ValidateSerializedCount(const std::string& field, size_t count, uint32_t max_count) {
  if (count > max_count) {
    return MakeUnexpected(MakeError(
        ErrorCode::kStorageDumpWriteError,
        "Serialized count " + field + " is " + std::to_string(count) + ", maximum is " + std::to_string(max_count)));
  }
  return {};
}

Expected<void, Error> ValidateConfigForSerialization(const config::Config& config) {
  const auto validate_string = [](const std::string& field, const std::string& value, uint32_t max_length) {
    return ValidateSerializedString(field, value, max_length);
  };

  if (auto result = validate_string("mysql.host", config.mysql.host, kMaxConfigValueLength); !result)
    return result;
  if (auto result = validate_string("mysql.database", config.mysql.database, kMaxIdentifierLength); !result)
    return result;
  if (auto result = validate_string("mysql.binlog_format", config.mysql.binlog_format, kMaxIdentifierLength); !result)
    return result;
  if (auto result = validate_string("mysql.binlog_row_image", config.mysql.binlog_row_image, kMaxIdentifierLength);
      !result)
    return result;
  if (auto result = ValidateSerializedCount("tables", config.tables.size(), kMaxTableCount); !result)
    return result;

  for (size_t table_index = 0; table_index < config.tables.size(); ++table_index) {
    const auto& table = config.tables[table_index];
    const std::string prefix = "tables[" + std::to_string(table_index) + "].";
    if (auto result = validate_string(prefix + "name", table.name, kMaxIdentifierLength); !result)
      return result;
    if (auto result = validate_string(prefix + "database", table.database, kMaxIdentifierLength); !result)
      return result;
    if (auto result = validate_string(prefix + "primary_key", table.primary_key, kMaxIdentifierLength); !result)
      return result;
    if (auto result = validate_string(prefix + "text_source.column", table.text_source.column, kMaxIdentifierLength);
        !result)
      return result;
    if (auto result = ValidateSerializedCount(prefix + "text_source.concat", table.text_source.concat.size(),
                                              kMaxConcatColumnCount);
        !result)
      return result;
    for (size_t column_index = 0; column_index < table.text_source.concat.size(); ++column_index) {
      if (auto result = validate_string(prefix + "text_source.concat[" + std::to_string(column_index) + "]",
                                        table.text_source.concat[column_index], kMaxIdentifierLength);
          !result)
        return result;
    }
    if (auto result =
            validate_string(prefix + "text_source.delimiter", table.text_source.delimiter, kMaxIdentifierLength);
        !result)
      return result;
    if (auto result = ValidateSerializedCount(prefix + "required_filters", table.required_filters.size(),
                                              kMaxRequiredFilterCount);
        !result)
      return result;
    for (size_t filter_index = 0; filter_index < table.required_filters.size(); ++filter_index) {
      const auto& filter = table.required_filters[filter_index];
      const std::string filter_prefix = prefix + "required_filters[" + std::to_string(filter_index) + "].";
      if (auto result = validate_string(filter_prefix + "name", filter.name, kMaxIdentifierLength); !result)
        return result;
      if (auto result = validate_string(filter_prefix + "type", filter.type, kMaxIdentifierLength); !result)
        return result;
      if (auto result = validate_string(filter_prefix + "op", filter.op, kMaxIdentifierLength); !result)
        return result;
      if (auto result = validate_string(filter_prefix + "value", filter.value, kMaxConfigValueLength); !result)
        return result;
    }
    if (auto result = ValidateSerializedCount(prefix + "filters", table.filters.size(), kMaxOptionalFilterCount);
        !result)
      return result;
    for (size_t filter_index = 0; filter_index < table.filters.size(); ++filter_index) {
      const auto& filter = table.filters[filter_index];
      const std::string filter_prefix = prefix + "filters[" + std::to_string(filter_index) + "].";
      if (auto result = validate_string(filter_prefix + "name", filter.name, kMaxIdentifierLength); !result)
        return result;
      if (auto result = validate_string(filter_prefix + "type", filter.type, kMaxIdentifierLength); !result)
        return result;
      if (auto result = validate_string(filter_prefix + "bucket", filter.bucket, kMaxIdentifierLength); !result)
        return result;
    }
    if (auto result = validate_string(prefix + "posting.use_roaring", table.posting.use_roaring, kMaxIdentifierLength);
        !result)
      return result;
  }

  if (auto result = validate_string("build.mode", config.build.mode, kMaxIdentifierLength); !result)
    return result;
  if (auto result = validate_string("replication.start_from", config.replication.start_from, kMaxPathLength); !result)
    return result;
  if (auto result = validate_string("memory.normalize.width", config.memory.normalize.width, kMaxIdentifierLength);
      !result)
    return result;
  if (auto result = validate_string("dump.dir", config.dump.dir, kMaxPathLength); !result)
    return result;
  if (auto result = validate_string("api.tcp.bind", config.api.tcp.bind, kMaxConfigValueLength); !result)
    return result;
  if (auto result = validate_string("api.http.bind", config.api.http.bind, kMaxConfigValueLength); !result)
    return result;
  if (auto result = ValidateSerializedCount("network.allow_cidrs", config.network.allow_cidrs.size(), kMaxCidrCount);
      !result)
    return result;
  for (size_t cidr_index = 0; cidr_index < config.network.allow_cidrs.size(); ++cidr_index) {
    if (auto result = validate_string("network.allow_cidrs[" + std::to_string(cidr_index) + "]",
                                      config.network.allow_cidrs[cidr_index], kMaxConfigValueLength);
        !result)
      return result;
  }
  if (auto result = validate_string("logging.level", config.logging.level, kMaxIdentifierLength); !result)
    return result;
  if (auto result = validate_string("logging.format", config.logging.format, kMaxIdentifierLength); !result)
    return result;
  return {};
}

/**
 * @brief Serialize FilterConfig to stream
 */
bool SerializeFilterConfig(std::ostream& output_stream, const config::FilterConfig& filter) {
  if (!WriteString(output_stream, filter.name)) {
    return false;
  }
  if (!WriteString(output_stream, filter.type)) {
    return false;
  }
  if (!WriteBinary(output_stream, filter.dict_compress)) {
    return false;
  }
  if (!WriteBinary(output_stream, filter.bitmap_index)) {
    return false;
  }
  if (!WriteString(output_stream, filter.bucket)) {
    return false;
  }
  return true;
}

/**
 * @brief Deserialize FilterConfig from stream
 */
bool DeserializeFilterConfig(std::istream& input_stream, config::FilterConfig& filter) {
  if (!ReadString(input_stream, filter.name, kMaxIdentifierLength)) {
    return false;
  }
  if (!ReadString(input_stream, filter.type, kMaxIdentifierLength)) {
    return false;
  }
  if (!ReadBinary(input_stream, filter.dict_compress)) {
    return false;
  }
  if (!ReadBinary(input_stream, filter.bitmap_index)) {
    return false;
  }
  if (!ReadString(input_stream, filter.bucket, kMaxIdentifierLength)) {
    return false;
  }
  return true;
}

/**
 * @brief Serialize RequiredFilterConfig to stream
 */
bool SerializeRequiredFilterConfig(std::ostream& output_stream, const config::RequiredFilterConfig& filter) {
  if (!WriteString(output_stream, filter.name)) {
    return false;
  }
  if (!WriteString(output_stream, filter.type)) {
    return false;
  }
  if (!WriteString(output_stream, filter.op)) {
    return false;
  }
  if (!WriteString(output_stream, filter.value)) {
    return false;
  }
  if (!WriteBinary(output_stream, filter.bitmap_index)) {
    return false;
  }
  return true;
}

/**
 * @brief Deserialize RequiredFilterConfig from stream
 */
bool DeserializeRequiredFilterConfig(std::istream& input_stream, config::RequiredFilterConfig& filter) {
  if (!ReadString(input_stream, filter.name, kMaxIdentifierLength)) {
    return false;
  }
  if (!ReadString(input_stream, filter.type, kMaxIdentifierLength)) {
    return false;
  }
  if (!ReadString(input_stream, filter.op, kMaxIdentifierLength)) {
    return false;
  }
  if (!ReadString(input_stream, filter.value, kMaxConfigValueLength)) {
    return false;
  }
  if (!ReadBinary(input_stream, filter.bitmap_index)) {
    return false;
  }
  return true;
}

/**
 * @brief Serialize TableConfig to stream
 */
bool SerializeTableConfig(std::ostream& output_stream, const config::TableConfig& table,
                          bool include_database = false) {
  if (!WriteString(output_stream, table.name)) {
    return false;
  }
  if (include_database && !WriteString(output_stream, table.database)) {
    return false;
  }
  if (!WriteString(output_stream, table.primary_key)) {
    return false;
  }

  // text_source
  if (!WriteString(output_stream, table.text_source.column)) {
    return false;
  }
  auto concat_size = static_cast<uint32_t>(table.text_source.concat.size());
  if (!WriteBinary(output_stream, concat_size)) {
    return false;
  }
  for (const auto& col : table.text_source.concat) {
    if (!WriteString(output_stream, col)) {
      return false;
    }
  }
  if (!WriteString(output_stream, table.text_source.delimiter)) {
    return false;
  }

  // required_filters
  auto req_filter_count = static_cast<uint32_t>(table.required_filters.size());
  if (!WriteBinary(output_stream, req_filter_count)) {
    return false;
  }
  for (const auto& filter : table.required_filters) {
    if (!SerializeRequiredFilterConfig(output_stream, filter)) {
      return false;
    }
  }

  // filters
  auto filter_count = static_cast<uint32_t>(table.filters.size());
  if (!WriteBinary(output_stream, filter_count)) {
    return false;
  }
  for (const auto& filter : table.filters) {
    if (!SerializeFilterConfig(output_stream, filter)) {
      return false;
    }
  }

  // ngram sizes
  if (!WriteBinary(output_stream, table.ngram_size)) {
    return false;
  }
  if (!WriteBinary(output_stream, table.kanji_ngram_size)) {
    return false;
  }

  // cross_boundary_ngrams
  uint8_t cross_boundary = table.cross_boundary_ngrams ? 1 : 0;
  if (!WriteBinary(output_stream, cross_boundary)) {
    return false;
  }

  // posting config
  if (!WriteBinary(output_stream, table.posting.block_size)) {
    return false;
  }
  if (!WriteBinary(output_stream, table.posting.freq_bits)) {
    return false;
  }
  if (!WriteString(output_stream, table.posting.use_roaring)) {
    return false;
  }

  return true;
}

/**
 * @brief Finish a little-endian int32 whose leading octet was already consumed
 *
 * Used where a byte read as a possible field turns out to belong to the value
 * that follows it, because the dump was written before that field existed.
 *
 * @param input_stream Stream positioned on the value's remaining three octets
 * @param leading_octet Least significant octet, already read
 * @param value Output value
 * @return True on success
 */
bool ReadInt32AfterLeadingOctet(std::istream& input_stream, uint8_t leading_octet, int& value) {
  std::array<char, 3> remaining{};
  input_stream.read(remaining.data(), static_cast<std::streamsize>(remaining.size()));
  if (!input_stream) {
    return false;
  }
  const uint32_t raw = static_cast<uint32_t>(leading_octet) |
                       (static_cast<uint32_t>(static_cast<unsigned char>(remaining[0])) << 8) |
                       (static_cast<uint32_t>(static_cast<unsigned char>(remaining[1])) << 16) |
                       (static_cast<uint32_t>(static_cast<unsigned char>(remaining[2])) << 24);
  value = static_cast<int>(raw);
  return true;
}

/**
 * @brief Deserialize TableConfig from stream
 */
bool DeserializeTableConfig(std::istream& input_stream, config::TableConfig& table, bool includes_database = false) {
  if (!ReadString(input_stream, table.name, kMaxIdentifierLength)) {
    return false;
  }
  if (includes_database && !ReadString(input_stream, table.database, kMaxIdentifierLength)) {
    return false;
  }
  if (!ReadString(input_stream, table.primary_key, kMaxIdentifierLength)) {
    return false;
  }

  // text_source
  if (!ReadString(input_stream, table.text_source.column, kMaxIdentifierLength)) {
    return false;
  }
  uint32_t concat_size = 0;
  if (!ReadBinary(input_stream, concat_size)) {
    return false;
  }
  if (concat_size > kMaxConcatColumnCount) {
    StructuredLog()
        .Event("storage_validation_error")
        .Field("type", "concat_columns_exceeded")
        .Field("count", static_cast<uint64_t>(concat_size))
        .Field("max_count", static_cast<uint64_t>(kMaxConcatColumnCount))
        .Error();
    return false;
  }
  table.text_source.concat.resize(concat_size);
  for (uint32_t i = 0; i < concat_size; ++i) {
    if (!ReadString(input_stream, table.text_source.concat[i], kMaxIdentifierLength)) {
      return false;
    }
  }
  if (!ReadString(input_stream, table.text_source.delimiter, kMaxIdentifierLength)) {
    return false;
  }

  // required_filters
  uint32_t req_filter_count = 0;
  if (!ReadBinary(input_stream, req_filter_count)) {
    return false;
  }
  if (req_filter_count > kMaxRequiredFilterCount) {
    StructuredLog()
        .Event("storage_validation_error")
        .Field("type", "required_filters_exceeded")
        .Field("count", static_cast<uint64_t>(req_filter_count))
        .Field("max_count", static_cast<uint64_t>(kMaxRequiredFilterCount))
        .Error();
    return false;
  }
  table.required_filters.resize(req_filter_count);
  for (uint32_t i = 0; i < req_filter_count; ++i) {
    if (!DeserializeRequiredFilterConfig(input_stream, table.required_filters[i])) {
      return false;
    }
  }

  // filters
  uint32_t filter_count = 0;
  if (!ReadBinary(input_stream, filter_count)) {
    return false;
  }
  if (filter_count > kMaxOptionalFilterCount) {
    StructuredLog()
        .Event("storage_validation_error")
        .Field("type", "filters_exceeded")
        .Field("count", static_cast<uint64_t>(filter_count))
        .Field("max_count", static_cast<uint64_t>(kMaxOptionalFilterCount))
        .Error();
    return false;
  }
  table.filters.resize(filter_count);
  for (uint32_t i = 0; i < filter_count; ++i) {
    if (!DeserializeFilterConfig(input_stream, table.filters[i])) {
      return false;
    }
  }

  // ngram sizes
  if (!ReadBinary(input_stream, table.ngram_size)) {
    return false;
  }
  if (!ReadBinary(input_stream, table.kanji_ngram_size)) {
    return false;
  }

  // cross_boundary_ngrams, which dumps written before the field existed do not
  // carry. It is a serialized bool, so any other value is the least significant
  // octet of the posting.block_size that directly follows it in that older
  // layout; an absent field leaves the caller's default in place.
  uint8_t cross_boundary = 0;
  if (!ReadBinary(input_stream, cross_boundary)) {
    return false;
  }
  const bool records_cross_boundary = cross_boundary <= 1;
  if (records_cross_boundary) {
    table.cross_boundary_ngrams = (cross_boundary != 0);
  }

  // posting config
  if (records_cross_boundary) {
    if (!ReadBinary(input_stream, table.posting.block_size)) {
      return false;
    }
  } else if (!ReadInt32AfterLeadingOctet(input_stream, cross_boundary, table.posting.block_size)) {
    return false;
  }
  if (!ReadBinary(input_stream, table.posting.freq_bits)) {
    return false;
  }
  if (!ReadString(input_stream, table.posting.use_roaring, kMaxIdentifierLength)) {
    return false;
  }

  return true;
}

}  // namespace

Expected<void, Error> SerializeConfig(std::ostream& output_stream, const config::Config& config) {
  if (auto result = ValidateConfigForSerialization(config); !result) {
    return result;
  }

  // MySQL config (excluding sensitive credentials)
  if (!WriteString(output_stream, config.mysql.host)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.host"));
  }
  if (!WriteBinary(output_stream, config.mysql.port)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.port"));
  }
  // Write empty strings for user and password (security: do not persist credentials)
  std::string empty_user;
  std::string empty_password;
  if (!WriteString(output_stream, empty_user)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.user"));
  }
  if (!WriteString(output_stream, empty_password)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.password"));
  }
  if (!WriteString(output_stream, config.mysql.database)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.database"));
  }
  if (!WriteBinary(output_stream, config.mysql.use_gtid)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.use_gtid"));
  }
  if (!WriteString(output_stream, config.mysql.binlog_format)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.binlog_format"));
  }
  if (!WriteString(output_stream, config.mysql.binlog_row_image)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.binlog_row_image"));
  }
  if (!WriteBinary(output_stream, config.mysql.connect_timeout_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.connect_timeout_ms"));
  }
  if (!WriteBinary(output_stream, config.mysql.read_timeout_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.read_timeout_ms"));
  }
  if (!WriteBinary(output_stream, config.mysql.write_timeout_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write mysql.write_timeout_ms"));
  }

  // Tables
  auto table_count = static_cast<uint32_t>(config.tables.size());
  table_count |= kTableConfigIncludesDatabaseFlag;
  if (!WriteBinary(output_stream, table_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write table_count"));
  }
  for (const auto& table : config.tables) {
    if (!SerializeTableConfig(output_stream, table, /*include_database=*/true)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write table config"));
    }
  }

  // Build config
  if (!WriteString(output_stream, config.build.mode)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write build.mode"));
  }
  if (!WriteBinary(output_stream, config.build.batch_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write build.batch_size"));
  }
  if (!WriteBinary(output_stream, config.build.parallelism)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write build.parallelism"));
  }
  if (!WriteBinary(output_stream, config.build.throttle_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write build.throttle_ms"));
  }

  // Replication config
  if (!WriteBinary(output_stream, config.replication.enable)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write replication.enable"));
  }
  if (!WriteBinary(output_stream, config.replication.server_id)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write replication.server_id"));
  }
  if (!WriteString(output_stream, config.replication.start_from)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write replication.start_from"));
  }
  if (!WriteBinary(output_stream, config.replication.queue_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write replication.queue_size"));
  }
  if (!WriteBinary(output_stream, config.replication.reconnect_backoff_min_ms)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write replication.reconnect_backoff_min_ms"));
  }
  if (!WriteBinary(output_stream, config.replication.reconnect_backoff_max_ms)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write replication.reconnect_backoff_max_ms"));
  }

  // Memory config
  if (!WriteBinary(output_stream, config.memory.hard_limit_mb)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.hard_limit_mb"));
  }
  if (!WriteBinary(output_stream, config.memory.soft_target_mb)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.soft_target_mb"));
  }
  if (!WriteBinary(output_stream, config.memory.arena_chunk_mb)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.arena_chunk_mb"));
  }
  if (!WriteBinary(output_stream, config.memory.roaring_threshold)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.roaring_threshold"));
  }
  if (!WriteBinary(output_stream, config.memory.minute_epoch)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.minute_epoch"));
  }
  if (!WriteBinary(output_stream, config.memory.normalize.nfkc)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.normalize.nfkc"));
  }
  if (!WriteString(output_stream, config.memory.normalize.width)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.normalize.width"));
  }
  if (!WriteBinary(output_stream, config.memory.normalize.lower)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.normalize.lower"));
  }

  // Snapshot config
  if (!WriteString(output_stream, config.dump.dir)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write dump.dir"));
  }
  if (!WriteBinary(output_stream, config.dump.interval_sec)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write dump.interval_sec"));
  }
  if (!WriteBinary(output_stream, config.dump.retain)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write dump.retain"));
  }

  // API config
  if (!WriteString(output_stream, config.api.tcp.bind)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.tcp.bind"));
  }
  if (!WriteBinary(output_stream, config.api.tcp.port)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.tcp.port"));
  }
  if (!WriteBinary(output_stream, config.api.http.enable)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.http.enable"));
  }
  if (!WriteString(output_stream, config.api.http.bind)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.http.bind"));
  }
  if (!WriteBinary(output_stream, config.api.http.port)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.http.port"));
  }
  if (!WriteBinary(output_stream, config.api.default_limit)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.default_limit"));
  }

  // Network config
  auto cidr_count = static_cast<uint32_t>(config.network.allow_cidrs.size());
  if (!WriteBinary(output_stream, cidr_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write cidr_count"));
  }
  for (const auto& cidr : config.network.allow_cidrs) {
    if (!WriteString(output_stream, cidr)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write network CIDR"));
    }
  }

  // Logging config
  if (!WriteString(output_stream, config.logging.level)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write logging.level"));
  }
  if (!WriteString(output_stream, config.logging.format)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write logging.format"));
  }

  // Query limits
  if (!WriteBinary(output_stream, config.api.max_query_length)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write api.max_query_length"));
  }

  return {};
}

Expected<void, Error> DeserializeConfig(std::istream& input_stream, config::Config& config) {
  // The legacy config payload never persisted this semantic setting. Keep an
  // explicit unknown sentinel until a flagged V1 extension or the dedicated
  // V2 compatibility section supplies it.
  config.memory.verify_text.clear();
  // MySQL config
  if (!ReadString(input_stream, config.mysql.host, kMaxConfigValueLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.host"));
  }
  if (!ReadBinary(input_stream, config.mysql.port)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.port"));
  }
  // Read user/password fields (will be empty in new dumps, ignored from old dumps)
  std::string unused_user;
  std::string unused_password;
  if (!ReadString(input_stream, unused_user, kMaxConfigValueLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.user"));
  }
  if (!ReadString(input_stream, unused_password, kMaxConfigValueLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.password"));
  }
  // Note: user/password from dump are intentionally ignored for security.
  // Credentials must be provided via config file at startup.
  if (!ReadString(input_stream, config.mysql.database, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.database"));
  }
  if (!ReadBinary(input_stream, config.mysql.use_gtid)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.use_gtid"));
  }
  if (!ReadString(input_stream, config.mysql.binlog_format, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.binlog_format"));
  }
  if (!ReadString(input_stream, config.mysql.binlog_row_image, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.binlog_row_image"));
  }
  if (!ReadBinary(input_stream, config.mysql.connect_timeout_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.connect_timeout_ms"));
  }
  if (!ReadBinary(input_stream, config.mysql.read_timeout_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.read_timeout_ms"));
  }
  if (!ReadBinary(input_stream, config.mysql.write_timeout_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read mysql.write_timeout_ms"));
  }

  // Tables
  uint32_t table_count = 0;
  if (!ReadBinary(input_stream, table_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read table_count"));
  }
  const bool table_configs_include_database = (table_count & kTableConfigIncludesDatabaseFlag) != 0;
  table_count &= ~kTableConfigIncludesDatabaseFlag;
  if (table_count > kMaxTableCount) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                    "Table count exceeds maximum allowed: " + std::to_string(table_count)));
  }
  config.tables.resize(table_count);
  for (uint32_t i = 0; i < table_count; ++i) {
    if (!DeserializeTableConfig(input_stream, config.tables[i], table_configs_include_database)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read table config"));
    }
    if (config.tables[i].database.empty()) {
      config.tables[i].database = config.mysql.database;
    }
  }

  // Build config
  if (!ReadString(input_stream, config.build.mode, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read build.mode"));
  }
  if (!ReadBinary(input_stream, config.build.batch_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read build.batch_size"));
  }
  if (!ReadBinary(input_stream, config.build.parallelism)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read build.parallelism"));
  }
  if (!ReadBinary(input_stream, config.build.throttle_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read build.throttle_ms"));
  }

  // Replication config
  if (!ReadBinary(input_stream, config.replication.enable)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read replication.enable"));
  }
  if (!ReadBinary(input_stream, config.replication.server_id)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read replication.server_id"));
  }
  if (!ReadString(input_stream, config.replication.start_from, kMaxPathLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read replication.start_from"));
  }
  if (!ReadBinary(input_stream, config.replication.queue_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read replication.queue_size"));
  }
  if (!ReadBinary(input_stream, config.replication.reconnect_backoff_min_ms)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError, "Failed to read replication.reconnect_backoff_min_ms"));
  }
  if (!ReadBinary(input_stream, config.replication.reconnect_backoff_max_ms)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError, "Failed to read replication.reconnect_backoff_max_ms"));
  }

  // Memory config
  if (!ReadBinary(input_stream, config.memory.hard_limit_mb)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.hard_limit_mb"));
  }
  if (!ReadBinary(input_stream, config.memory.soft_target_mb)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.soft_target_mb"));
  }
  if (!ReadBinary(input_stream, config.memory.arena_chunk_mb)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.arena_chunk_mb"));
  }
  if (!ReadBinary(input_stream, config.memory.roaring_threshold)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.roaring_threshold"));
  }
  if (!ReadBinary(input_stream, config.memory.minute_epoch)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.minute_epoch"));
  }
  if (!ReadBinary(input_stream, config.memory.normalize.nfkc)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.normalize.nfkc"));
  }
  if (!ReadString(input_stream, config.memory.normalize.width, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.normalize.width"));
  }
  if (!ReadBinary(input_stream, config.memory.normalize.lower)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.normalize.lower"));
  }

  // Snapshot config
  if (!ReadString(input_stream, config.dump.dir, kMaxPathLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read dump.dir"));
  }
  if (!ReadBinary(input_stream, config.dump.interval_sec)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read dump.interval_sec"));
  }
  if (!ReadBinary(input_stream, config.dump.retain)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read dump.retain"));
  }

  // API config
  if (!ReadString(input_stream, config.api.tcp.bind, kMaxConfigValueLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.tcp.bind"));
  }
  if (!ReadBinary(input_stream, config.api.tcp.port)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.tcp.port"));
  }
  if (!ReadBinary(input_stream, config.api.http.enable)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.http.enable"));
  }
  if (!ReadString(input_stream, config.api.http.bind, kMaxConfigValueLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.http.bind"));
  }
  if (!ReadBinary(input_stream, config.api.http.port)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.http.port"));
  }
  if (!ReadBinary(input_stream, config.api.default_limit)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.default_limit"));
  }

  // Network config
  uint32_t cidr_count = 0;
  if (!ReadBinary(input_stream, cidr_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read cidr_count"));
  }
  if (cidr_count > kMaxCidrCount) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                    "CIDR count exceeds maximum allowed: " + std::to_string(cidr_count)));
  }
  config.network.allow_cidrs.resize(cidr_count);
  for (uint32_t i = 0; i < cidr_count; ++i) {
    if (!ReadString(input_stream, config.network.allow_cidrs[i], kMaxConfigValueLength)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read network CIDR"));
    }
  }

  // Logging config
  if (!ReadString(input_stream, config.logging.level, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read logging.level"));
  }
  if (!ReadString(input_stream, config.logging.format, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read logging.format"));
  }

  // Query limits: older dumps end before this field; one that ends inside it is truncated
  if (!ReadBinary(input_stream, config.api.max_query_length)) {
    if (input_stream.eof() && input_stream.gcount() == 0) {
      input_stream.clear();
      config.api.max_query_length = config::defaults::kDefaultQueryLengthLimit;
      return {};
    }
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read api.max_query_length"));
  }

  return {};
}

namespace {

// Version 1 holds memory.verify_text, 2 appends the source server UUID, and 3
// appends the text normalization form.
constexpr uint32_t kFirstMetadataVersionWithSourceUuid = 2;
constexpr uint32_t kFirstMetadataVersionWithTextForm = 3;
constexpr uint32_t kCompatibilityMetadataVersion = 3;

}  // namespace

Expected<void, Error> SerializeCompatibilityMetadata(std::ostream& output_stream, const config::Config& config,
                                                     std::string_view source_server_uuid) {
  if (auto result = ValidateSerializedString("memory.verify_text", config.memory.verify_text, kMaxIdentifierLength);
      !result) {
    return result;
  }
  if (auto result = ValidateSerializedString("source_server_uuid", source_server_uuid, kMaxConfigValueLength);
      !result) {
    return result;
  }

  if (!WriteBinary(output_stream, kCompatibilityMetadataVersion)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write compatibility metadata version"));
  }
  if (!WriteString(output_stream, config.memory.verify_text)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write memory.verify_text"));
  }
  if (!WriteString(output_stream, std::string(source_server_uuid))) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write source server UUID"));
  }
  if (!WriteBinary(output_stream, mygramdb::utils::kTextNormalizationForm)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write text normalization form"));
  }
  return {};
}

Expected<void, Error> DeserializeCompatibilityMetadata(std::istream& input_stream, config::Config& config,
                                                       DumpSourceIdentity* source_identity,
                                                       uint32_t* text_normalization_form) {
  uint32_t version = 0;
  if (!ReadBinary(input_stream, version)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read compatibility metadata version"));
  }
  if (version == 0 || version > kCompatibilityMetadataVersion) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch,
                                    "Unsupported compatibility metadata version: " + std::to_string(version)));
  }
  if (!ReadString(input_stream, config.memory.verify_text, kMaxIdentifierLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read memory.verify_text"));
  }
  if (source_identity != nullptr) {
    // Version 1 predates the field, so it leaves the source unknown.
    *source_identity = {};
  }
  if (version >= kFirstMetadataVersionWithSourceUuid) {
    std::string loaded_source_server_uuid;
    if (!ReadString(input_stream, loaded_source_server_uuid, kMaxConfigValueLength)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read source server UUID"));
    }
    if (source_identity != nullptr) {
      source_identity->recorded = true;
      source_identity->uuid = std::move(loaded_source_server_uuid);
    }
  }
  uint32_t loaded_form = kUnrecordedTextNormalizationForm;
  if (version >= kFirstMetadataVersionWithTextForm && !ReadBinary(input_stream, loaded_form)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read text normalization form"));
  }
  if (loaded_form == 0 || loaded_form > mygramdb::utils::kTextNormalizationForm) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch,
                                    "Unsupported text normalization form: " + std::to_string(loaded_form)));
  }
  if (text_normalization_form != nullptr) {
    *text_normalization_form = loaded_form;
  }
  return {};
}

}  // namespace mygramdb::storage::dump_v1
