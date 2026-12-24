/**
 * @file dump_format_v2.cpp
 * @brief Dump file format Version 2 implementation
 *
 * Section envelope format with per-section CRC32.
 * Reuses V1 config/statistics serialization internally.
 */

#include "storage/dump_format_v2.h"

#include <zlib.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <fstream>
#include <limits>
#include <sstream>

#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_format_v2_internal.h"
#include "utils/binary_io.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_internal {

using namespace mygram::utils;

namespace {

uint32_t ExpectedHeaderSizeV2(const dump_v2::HeaderV2& header) {
  return static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + 4 + header.gtid.size());
}

}  // namespace

Expected<void, Error> ValidateHeaderIntegrityFields(const dump_v2::HeaderV2& header) {
  const uint32_t expected_header_size = ExpectedHeaderSizeV2(header);
  if (header.header_size != expected_header_size) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                    "Invalid V2 header size: expected " + std::to_string(expected_header_size) +
                                        ", got " + std::to_string(header.header_size)));
  }
  if (header.total_file_size == 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid V2 header: total_file_size is zero"));
  }
  if (header.section_count == 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid V2 header: section_count is zero"));
  }
  if ((header.flags & dump_format::flags_v2::kWithCRC) == 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid V2 header: file CRC32 is required"));
  }
  return {};
}

Expected<void, Error> ValidateSectionStreamConsumed(std::istream& input_stream, uint64_t file_size) {
  const std::streampos position = input_stream.tellg();
  if (position < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError, "Failed to determine position after V2 sections"));
  }

  const uint64_t consumed_bytes = static_cast<uint64_t>(position);
  if (consumed_bytes != file_size) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError, "V2 section count does not consume the entire file: expected " +
                                                        std::to_string(file_size) + " bytes, consumed " +
                                                        std::to_string(consumed_bytes)));
  }
  return {};
}

}  // namespace mygramdb::storage::dump_internal

namespace mygramdb::storage::dump_v2 {

using namespace mygram::utils;

namespace {

using dump_v1::internal::ReadString;
using dump_v1::internal::WriteString;
using mygram::utils::ReadBinary;
using mygram::utils::WriteBinary;

/**
 * @brief Compute CRC32 of a data buffer
 */
uint32_t ComputeCRC32(const std::string& data) {
  uLong checksum = crc32(0, Z_NULL, 0);
  size_t offset = 0;
  while (offset < data.size()) {
    const size_t chunk_size = std::min(data.size() - offset, static_cast<size_t>(std::numeric_limits<uInt>::max()));
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) - Required for zlib crc32 API
    checksum = crc32(checksum, reinterpret_cast<const Bytef*>(data.data() + offset), static_cast<uInt>(chunk_size));
    offset += chunk_size;
  }
  return static_cast<uint32_t>(checksum);
}

}  // namespace

// ============================================================================
// Header V2 Serialization
// ============================================================================

Expected<void, Error> WriteHeaderV2(std::ostream& output_stream, const HeaderV2& header) {
  if (header.gtid.size() > kMaxGtidLength) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "V2 GTID length exceeds maximum allowed " + std::to_string(kMaxGtidLength)));
  }
  if (!WriteBinary(output_stream, header.header_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 header size"));
  }
  if (!WriteBinary(output_stream, header.flags)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 header flags"));
  }
  if (!WriteBinary(output_stream, header.dump_timestamp)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 dump timestamp"));
  }
  if (!WriteBinary(output_stream, header.total_file_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 total file size"));
  }
  if (!WriteBinary(output_stream, header.file_crc32)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 file CRC32"));
  }
  if (!WriteBinary(output_stream, header.section_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 section count"));
  }
  if (!WriteString(output_stream, header.gtid)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write V2 GTID"));
  }
  return {};
}

Expected<void, Error> ReadHeaderV2(std::istream& input_stream, HeaderV2& header) {
  if (!ReadBinary(input_stream, header.header_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 header size"));
  }
  if (!ReadBinary(input_stream, header.flags)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 header flags"));
  }
  if (!ReadBinary(input_stream, header.dump_timestamp)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 dump timestamp"));
  }
  if (!ReadBinary(input_stream, header.total_file_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 total file size"));
  }
  if (!ReadBinary(input_stream, header.file_crc32)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 file CRC32"));
  }
  if (!ReadBinary(input_stream, header.section_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 section count"));
  }
  if (!ReadString(input_stream, header.gtid, kMaxGtidLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read V2 GTID"));
  }
  return {};
}

// ============================================================================
// Section Envelope Read/Write
// ============================================================================

Expected<void, Error> WriteSectionEnvelope(std::ostream& output_stream, dump_format::SectionType type,
                                           const std::string& data) {
  const auto length = static_cast<uint64_t>(data.size());
  if (!dump_format_limits::container::IsValidV2SectionDataLength(length)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Section exceeds the fixed 4 GiB V2 section limit"));
  }

  auto type_val = static_cast<uint32_t>(type);
  if (!WriteBinary(output_stream, type_val)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section type"));
  }

  uint32_t crc = ComputeCRC32(data);
  if (!WriteBinary(output_stream, crc)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section CRC32"));
  }

  if (!WriteBinary(output_stream, length)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section data length"));
  }

  if (!data.empty()) {
    output_stream.write(data.data(), static_cast<std::streamsize>(data.size()));
    if (!output_stream.good()) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section data"));
    }
  }

  return {};
}

Expected<void, Error> WriteSectionEnvelope(std::ostream& output_stream, dump_format::SectionType type,
                                           std::ostringstream& data_stream) {
  // Delegate to the string overload. std::ostringstream's internal stringbuf
  // is opened in output-only mode, so its get area is not configured for
  // reading. Using .str() is the safe way to extract the written data.
  return WriteSectionEnvelope(output_stream, type, data_stream.str());
}

Expected<void, Error> ReadSectionEnvelope(std::istream& input_stream, dump_format::SectionEnvelope& envelope) {
  uint32_t type_val = 0;
  if (!ReadBinary(input_stream, type_val)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read section type"));
  }
  envelope.type = static_cast<dump_format::SectionType>(type_val);

  if (!ReadBinary(input_stream, envelope.crc32)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read section CRC32"));
  }

  if (!ReadBinary(input_stream, envelope.data_length)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read section data length"));
  }

  // Validate data length against maximum
  if (!dump_format_limits::container::IsValidV2SectionDataLength(envelope.data_length)) {
    StructuredLog()
        .Event("storage_validation_error")
        .Field("type", "section_data_length_exceeded")
        .Field("section_type", static_cast<uint64_t>(type_val))
        .Field("data_length", static_cast<uint64_t>(envelope.data_length))
        .Field("max_length", static_cast<uint64_t>(kMaxSectionDataLength))
        .Error();
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError, "Section data length exceeds the fixed 4 GiB V2 limit"));
  }

  return {};
}

// ============================================================================
// Version Dispatch Functions
// ============================================================================

Expected<void, Error> WriteDump(
    const std::string& filepath, const std::string& gtid, const config::Config& config,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    const DumpStatistics* stats, const std::unordered_map<std::string, TableStatistics>* table_stats,
    const DumpTableProgressCallback& table_progress_callback, const RestoreLimits& restore_limits,
    std::string_view source_server_uuid, const DumpCancellationCallback& cancelled) {
  // Always write in the latest format (V2)
  return WriteDumpV2(filepath, gtid, config, table_contexts, stats, table_stats, table_progress_callback,
                     restore_limits, source_server_uuid, cancelled);
}

Expected<void, Error> ReadDump(
    const std::string& filepath, std::string& gtid, config::Config& config,
    std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts, DumpStatistics* stats,
    std::unordered_map<std::string, TableStatistics>* table_stats, dump_format::IntegrityError* integrity_error,
    const DumpConfigValidationCallback& config_validator, const RestoreLimits& restore_limits,
    DumpSourceIdentity* source_identity, const DumpCancellationCallback& cancelled,
    const DumpInstallCallback& before_install) {
  if (source_identity != nullptr) {
    // A V1 container has no field for the MySQL source, so its source stays
    // unknown unless the V2 reader below records one.
    *source_identity = {};
  }
  // Read magic + version to determine format
  std::ifstream ifs(filepath, std::ios::binary);
  if (!ifs) {
    LogStorageError("open_file", filepath, "Failed to open for reading");
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
  }

  std::array<char, 4> magic{};
  ifs.read(magic.data(), 4);
  if (!ifs.good() || std::memcmp(magic.data(), dump_format::kMagicNumber.data(), 4) != 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid magic number"));
  }

  uint32_t version = 0;
  if (!ReadBinary(ifs, version)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read version"));
  }
  ifs.close();

  if (version < dump_format::kMinSupportedVersion || version > dump_format::kMaxSupportedVersion) {
    StructuredLog()
        .Event("storage_validation_error")
        .Field("type", "unsupported_version")
        .Field("filepath", filepath)
        .Field("version", static_cast<uint64_t>(version))
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Unsupported dump version"));
  }

  if (version == static_cast<uint32_t>(dump_format::FormatVersion::V1)) {
    return dump_v1::ReadDumpV1(filepath, gtid, config, table_contexts, stats, table_stats, integrity_error,
                               config_validator, restore_limits, cancelled, before_install);
  }

  return ReadDumpV2(filepath, gtid, config, table_contexts, stats, table_stats, integrity_error, config_validator,
                    restore_limits, source_identity, cancelled, before_install);
}

}  // namespace mygramdb::storage::dump_v2
