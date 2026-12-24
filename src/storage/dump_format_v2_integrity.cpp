/**
 * @file dump_format_v2_integrity.cpp
 * @brief Integrity verification and dump info for format V2, with dispatch to V1
 */

#include <array>
#include <cstring>
#include <fstream>
#include <string>

#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "storage/dump_format_v2_internal.h"
#include "utils/binary_io.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_v2 {

using namespace mygram::utils;
using dump_internal::BoundedInputStream;
using dump_internal::ValidateHeaderIntegrityFields;
using dump_internal::ValidateSectionStreamConsumed;

// ============================================================================
// Snapshot Integrity Verification
// ============================================================================

Expected<void, Error> VerifyDumpIntegrity(const std::string& filepath, dump_format::IntegrityError& integrity_error,
                                          const RestoreLimits& restore_limits) {
  if (restore_limits.memory_budget_bytes == 0 || restore_limits.max_section_bytes == 0) {
    integrity_error.type = dump_format::CRCErrorType::FileCRC;
    integrity_error.message = "Dump verification limits must be greater than zero";
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
  }
  // Read version and dispatch
  std::ifstream ifs(filepath, std::ios::binary);
  if (!ifs) {
    integrity_error.type = dump_format::CRCErrorType::FileCRC;
    integrity_error.message = "Failed to open file: " + filepath;
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
  }

  std::array<char, 4> magic{};
  ifs.read(magic.data(), 4);
  if (!ifs.good() || std::memcmp(magic.data(), dump_format::kMagicNumber.data(), 4) != 0) {
    integrity_error.type = dump_format::CRCErrorType::FileCRC;
    integrity_error.message = "Invalid magic number";
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
  }

  uint32_t version = 0;
  if (!ReadBinary(ifs, version)) {
    integrity_error.type = dump_format::CRCErrorType::FileCRC;
    integrity_error.message = "Failed to read version";
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
  }

  if (version < dump_format::kMinSupportedVersion || version > dump_format::kMaxSupportedVersion) {
    integrity_error.type = dump_format::CRCErrorType::FileCRC;
    integrity_error.message = "Unsupported version: " + std::to_string(version);
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
  }

  ifs.close();

  if (version == static_cast<uint32_t>(dump_format::FormatVersion::V1)) {
    return dump_v1::VerifyDumpIntegrity(filepath, integrity_error);
  }

  // V2 integrity verification
  try {
    std::ifstream ifs2(filepath, std::ios::binary);
    if (!ifs2) {
      integrity_error.type = dump_format::CRCErrorType::FileCRC;
      integrity_error.message = "Failed to reopen file";
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
    }

    // Skip magic + version (already verified)
    ifs2.seekg(dump_format::kFixedHeaderSize);

    HeaderV2 header;
    if (auto result = ReadHeaderV2(ifs2, header); !result) {
      integrity_error.type = dump_format::CRCErrorType::FileCRC;
      integrity_error.message = "Failed to read V2 header: " + result.error().message();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
    }
    if (auto result = ValidateHeaderIntegrityFields(header); !result) {
      integrity_error.type = dump_format::CRCErrorType::FileCRC;
      integrity_error.message = result.error().message();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
    }
    const auto section_start = ifs2.tellg();

    // Verify file size
    ifs2.seekg(0, std::ios::end);
    auto actual_size = static_cast<uint64_t>(ifs2.tellg());
    if (actual_size != header.total_file_size) {
      integrity_error.type = dump_format::CRCErrorType::FileCRC;
      integrity_error.message = "File size mismatch: expected " + std::to_string(header.total_file_size) +
                                " bytes, got " + std::to_string(actual_size) + " bytes";
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
    }

    // V2 requires a whole-file CRC. A checksum value of zero is valid and is
    // compared normally after the mandatory flag check above.
    ifs2.seekg(0, std::ios::end);
    auto file_size = static_cast<uint64_t>(ifs2.tellg());
    const auto crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
    uint32_t calculated_crc = dump_internal::CalculateCRC32Streaming(ifs2, file_size, crc_offset);

    if (calculated_crc != header.file_crc32) {
      integrity_error.type = dump_format::CRCErrorType::FileCRC;
      integrity_error.message = "CRC32 checksum mismatch";
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
    }

    ifs2.clear();
    ifs2.seekg(section_start);
    for (uint32_t i = 0; i < header.section_count; ++i) {
      dump_format::SectionEnvelope envelope;
      if (auto result = ReadSectionEnvelope(ifs2, envelope); !result) {
        integrity_error.type = dump_format::CRCErrorType::SectionCRC;
        integrity_error.message = "Failed to read section envelope " + std::to_string(i + 1) + " of " +
                                  std::to_string(header.section_count) + ": " + result.error().message();
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
      }

      if (envelope.data_length > actual_size ||
          static_cast<uint64_t>(ifs2.tellg()) + envelope.data_length > actual_size) {
        integrity_error.type = dump_format::CRCErrorType::SectionCRC;
        integrity_error.message = "Section data extends beyond end of file";
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
      }
      if (envelope.data_length > restore_limits.max_section_bytes) {
        integrity_error.type = dump_format::CRCErrorType::SectionCRC;
        integrity_error.message =
            "Section data length exceeds configured restore section limit (dump.restore_max_section_mb)";
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
      }

      BoundedInputStream section_stream(ifs2, envelope.data_length, true);
      if (!section_stream.Drain()) {
        integrity_error.type = dump_format::CRCErrorType::SectionCRC;
        integrity_error.message = "Failed to read section data";
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
      }

      const uint32_t actual_crc = section_stream.Crc32();
      if (actual_crc != envelope.crc32) {
        integrity_error.type = dump_format::CRCErrorType::SectionCRC;
        integrity_error.message = "Section CRC32 mismatch";
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
      }
    }

    if (auto result = ValidateSectionStreamConsumed(ifs2, actual_size); !result) {
      integrity_error.type = dump_format::CRCErrorType::SectionCRC;
      integrity_error.message = result.error().message();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
    }

    integrity_error.type = dump_format::CRCErrorType::None;
    integrity_error.message = "";
    return {};

  } catch (const std::exception& e) {
    integrity_error.type = dump_format::CRCErrorType::FileCRC;
    integrity_error.message = std::string("Exception during verification: ") + e.what();
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Integrity verification failed"));
  }
}

Expected<void, Error> GetDumpInfo(const std::string& filepath, DumpV2Info& info) {
  try {
    std::ifstream ifs(filepath, std::ios::binary | std::ios::ate);
    if (!ifs) {
      LogStorageError("open_file", filepath, "Failed to open for dump info");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Get dump info failed"));
    }

    info.file_size = static_cast<uint64_t>(ifs.tellg());
    ifs.seekg(0, std::ios::beg);

    // Read magic
    std::array<char, 4> magic{};
    ifs.read(magic.data(), 4);
    if (!ifs.good() || std::memcmp(magic.data(), dump_format::kMagicNumber.data(), 4) != 0) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid magic number"));
    }

    // Read version
    if (!ReadBinary(ifs, info.version)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read version"));
    }

    if (info.version < dump_format::kMinSupportedVersion || info.version > dump_format::kMaxSupportedVersion) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Unsupported version"));
    }

    // V1 dispatch
    if (info.version == static_cast<uint32_t>(dump_format::FormatVersion::V1)) {
      dump_v1::DumpInfo v1_info;
      ifs.close();
      if (auto result = dump_v1::GetDumpInfo(filepath, v1_info); !result) {
        return result;
      }
      info.version = v1_info.version;
      info.gtid = v1_info.gtid;
      info.table_count = v1_info.table_count;
      info.flags = v1_info.flags;
      info.file_size = v1_info.file_size;
      info.timestamp = v1_info.timestamp;
      info.has_statistics = v1_info.has_statistics;
      info.section_count = 0;
      return {};
    }

    // V2: Read header
    HeaderV2 header;
    if (auto result = ReadHeaderV2(ifs, header); !result) {
      return result;
    }

    info.gtid = header.gtid;
    info.flags = header.flags;
    info.timestamp = header.dump_timestamp;
    info.section_count = header.section_count;
    info.has_statistics = (header.flags & dump_format::flags_v2::kWithStatistics) != 0;

    // Read section envelopes to catalog types and count tables
    uint32_t table_count = 0;
    for (uint32_t i = 0; i < header.section_count; ++i) {
      dump_format::SectionEnvelope envelope;
      if (auto result = ReadSectionEnvelope(ifs, envelope); !result) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                        "Failed to read section envelope " + std::to_string(i + 1) + " of " +
                                            std::to_string(header.section_count) + ": " + result.error().message()));
      }

      info.section_types.push_back(envelope.type);

      if (envelope.type == dump_format::SectionType::kTableData) {
        ++table_count;
      }

      // Skip section data
      if (envelope.data_length > 0) {
        if (envelope.data_length > info.file_size ||
            static_cast<uint64_t>(ifs.tellg()) + envelope.data_length > info.file_size) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Section data extends beyond end of file"));
        }
        ifs.seekg(static_cast<std::streamoff>(envelope.data_length), std::ios::cur);
        if (!ifs.good()) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to skip section data"));
        }
      }
    }

    info.table_count = table_count;
    return {};

  } catch (const std::exception& e) {
    LogStorageError("get_dump_info_exception", filepath, e.what());
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Get dump info failed"));
  }
}

}  // namespace mygramdb::storage::dump_v2
