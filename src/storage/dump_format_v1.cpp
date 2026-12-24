/**
 * @file dump_format_v1.cpp
 * @brief Dump file format Version 1 implementation
 */

#include "storage/dump_format_v1.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <limits>
#include <sstream>

#include "server/log_field_names.h"
#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1_internal.h"
#include "utils/atomic_file_writer.h"
#include "utils/binary_io.h"
#include "utils/fd_guard.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_v1 {

using namespace mygram::utils;

namespace {

// Use shared WriteBinary/ReadBinary from utils/binary_io.h
using internal::ReadString;
using internal::WriteString;
using mygram::utils::ReadBinary;
using mygram::utils::WriteBinary;

template <typename WritePayload>
Expected<void, Error> WriteSizedPayloadToFd(std::ostream& output_stream, int file_descriptor,
                                            WritePayload&& write_payload) {
  output_stream.flush();
  if (!output_stream.good()) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }

  off_t length_offset = lseek(file_descriptor, 0, SEEK_CUR);
  if (length_offset < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate payload length"));
  }

  uint64_t payload_length = 0;
  if (!WriteBinary(output_stream, payload_length)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }
  output_stream.flush();

  off_t payload_start = lseek(file_descriptor, 0, SEEK_CUR);
  if (payload_start < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate payload start"));
  }

  if (auto result = write_payload(output_stream); !result) {
    return result;
  }
  output_stream.flush();

  off_t payload_end = lseek(file_descriptor, 0, SEEK_CUR);
  if (payload_end < payload_start) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate payload end"));
  }
  payload_length = static_cast<uint64_t>(payload_end - payload_start);
  if (!dump_internal::WriteBinaryAt(file_descriptor, payload_length, length_offset)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write payload length"));
  }
  return {};
}

}  // namespace

// ============================================================================
// Header V1 Serialization
// ============================================================================

Expected<void, Error> WriteHeaderV1(std::ostream& output_stream, const HeaderV1& header) {
  if (header.gtid.size() > kMaxGtidLength) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "V1 GTID length exceeds maximum allowed " + std::to_string(kMaxGtidLength)));
  }
  if (!WriteBinary(output_stream, header.header_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write header size"));
  }
  if (!WriteBinary(output_stream, header.flags)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write header flags"));
  }
  if (!WriteBinary(output_stream, header.dump_timestamp)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write dump timestamp"));
  }
  if (!WriteBinary(output_stream, header.total_file_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total file size"));
  }
  if (!WriteBinary(output_stream, header.file_crc32)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write file CRC32"));
  }
  if (!WriteString(output_stream, header.gtid)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write GTID"));
  }
  return {};
}

Expected<void, Error> ReadHeaderV1(std::istream& input_stream, HeaderV1& header) {
  if (!ReadBinary(input_stream, header.header_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read header size"));
  }
  if (!ReadBinary(input_stream, header.flags)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read header flags"));
  }
  if (!ReadBinary(input_stream, header.dump_timestamp)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read dump timestamp"));
  }
  if (!ReadBinary(input_stream, header.total_file_size)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read total file size"));
  }
  if (!ReadBinary(input_stream, header.file_crc32)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read file CRC32"));
  }
  if (!ReadString(input_stream, header.gtid, kMaxGtidLength)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read GTID"));
  }
  return {};
}

uint32_t ExpectedHeaderSizeV1(const HeaderV1& header) {
  return static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + header.gtid.size());
}

Expected<void, Error> ValidateHeaderIntegrityFields(const HeaderV1& header) {
  const uint32_t expected_header_size = ExpectedHeaderSizeV1(header);
  // Releases up to and including v1.5.3 emitted this field as a literal zero
  // and never patched it, so zero marks such a release rather than a wrong
  // length. The V1 header layout is fixed, so parsing continues at the offset
  // the layout implies. Any other value still has to be exact.
  if (header.header_size != kUnrecordedHeaderSizeV1 && header.header_size != expected_header_size) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                    "Invalid V1 header size: expected " + std::to_string(expected_header_size) +
                                        ", got " + std::to_string(header.header_size)));
  }
  if (header.total_file_size == 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid V1 header: total_file_size is zero"));
  }
  return {};
}

// ============================================================================
// Statistics Serialization
// ============================================================================

Expected<void, Error> SerializeStatistics(std::ostream& output_stream, const DumpStatistics& stats) {
  if (!WriteBinary(output_stream, stats.total_documents)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_documents"));
  }
  if (!WriteBinary(output_stream, stats.total_terms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_terms"));
  }
  if (!WriteBinary(output_stream, stats.total_index_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_index_bytes"));
  }
  if (!WriteBinary(output_stream, stats.total_docstore_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_docstore_bytes"));
  }
  if (!WriteBinary(output_stream, stats.dump_time_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write dump_time_ms"));
  }
  return {};
}

Expected<void, Error> DeserializeStatistics(std::istream& input_stream, DumpStatistics& stats) {
  if (!ReadBinary(input_stream, stats.total_documents)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read total_documents"));
  }
  if (!ReadBinary(input_stream, stats.total_terms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read total_terms"));
  }
  if (!ReadBinary(input_stream, stats.total_index_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read total_index_bytes"));
  }
  if (!ReadBinary(input_stream, stats.total_docstore_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read total_docstore_bytes"));
  }
  if (!ReadBinary(input_stream, stats.dump_time_ms)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read dump_time_ms"));
  }
  return {};
}

Expected<void, Error> SerializeTableStatistics(std::ostream& output_stream, const TableStatistics& stats) {
  if (!WriteBinary(output_stream, stats.document_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write document_count"));
  }
  if (!WriteBinary(output_stream, stats.term_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write term_count"));
  }
  if (!WriteBinary(output_stream, stats.index_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write index_bytes"));
  }
  if (!WriteBinary(output_stream, stats.docstore_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write docstore_bytes"));
  }
  if (!WriteBinary(output_stream, stats.next_doc_id)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write next_doc_id"));
  }
  if (!WriteBinary(output_stream, stats.last_update_time)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write last_update_time"));
  }
  return {};
}

Expected<void, Error> DeserializeTableStatistics(std::istream& input_stream, TableStatistics& stats) {
  if (!ReadBinary(input_stream, stats.document_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read document_count"));
  }
  if (!ReadBinary(input_stream, stats.term_count)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read term_count"));
  }
  if (!ReadBinary(input_stream, stats.index_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read index_bytes"));
  }
  if (!ReadBinary(input_stream, stats.docstore_bytes)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read docstore_bytes"));
  }
  if (!ReadBinary(input_stream, stats.next_doc_id)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read next_doc_id"));
  }
  if (!ReadBinary(input_stream, stats.last_update_time)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read last_update_time"));
  }
  return {};
}

// ============================================================================
// Complete Snapshot Read/Write (Version 1)
// ============================================================================

Expected<void, Error> WriteDumpV1(
    const std::string& filepath, const std::string& gtid, const config::Config& config,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    const DumpStatistics* stats, const std::unordered_map<std::string, TableStatistics>* table_stats) {
  // Reject an over-length GTID before any byte reaches the filesystem: the
  // reader enforces the same bound, so writing one would produce a dump that
  // can never be loaded back.
  if (gtid.size() > kMaxGtidLength) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "V1 GTID length exceeds maximum allowed " + std::to_string(kMaxGtidLength)));
  }
  if (table_contexts.size() > dump_format_limits::config::kMaxTableCount) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Serialized table context count " +
                                                         std::to_string(table_contexts.size()) + " exceeds maximum " +
                                                         std::to_string(dump_format_limits::config::kMaxTableCount)));
  }
  for (const auto& [table_name, context] : table_contexts) {
    (void)context;
    if (table_name.size() > dump_format_limits::container::kMaxTableContextNameLength) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                      "Table context name length " + std::to_string(table_name.size()) +
                                          " exceeds maximum " +
                                          std::to_string(dump_format_limits::container::kMaxTableContextNameLength)));
    }
  }

  // Atomic write strategy:
  // 1. Write to temporary file with unique suffix to avoid concurrent write collisions
  // 2. fsync the temporary file
  // 3. Atomically rename to final path
  // This ensures the original file is never corrupted during write failures.

  // Generate unique temp filename to avoid collisions with concurrent writes
  AtomicFileWriter writer(filepath, true);  // true = unique PID+random suffix
  const auto& temp_filepath = writer.GetTempPath();

  try {
    // Ensure parent directory exists
    std::filesystem::path file_path(filepath);
    std::filesystem::path parent_dir = file_path.parent_path();

    if (!parent_dir.empty() && !std::filesystem::exists(parent_dir)) {
      std::error_code error_code;
      if (!std::filesystem::create_directories(parent_dir, error_code)) {
        LogStorageError("create_directory", parent_dir.string(), error_code.message());
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }
      StructuredLog()
          .Event("dump_directory_created")
          .Field(server::log_fields::kFieldFilepath, parent_dir.string())
          .Info();
    }

    // SECURITY: Validate dump directory exists and is not itself a symlink
    // Note: We allow symlinks in parent paths (like /var -> /private/var on macOS)
    // but not in the final directory component
    if (!parent_dir.empty() && std::filesystem::exists(parent_dir)) {
      if (std::filesystem::is_symlink(parent_dir)) {
        StructuredLog()
            .Event("storage_security_error")
            .Field("type", "symlink_directory")
            .Field("filepath", parent_dir.string())
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }
    }

    // SECURITY: Check if final path is a symlink before opening
    std::error_code error_code;
    // SECURITY: Reject symlinks regardless of whether target exists (prevent TOCTOU attacks)
    // Note: is_symlink() uses symlink_status() which checks the link itself, not the target
    if (std::filesystem::is_symlink(filepath, error_code)) {
      StructuredLog().Event("storage_security_error").Field("type", "symlink_file").Field("filepath", filepath).Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Remove any existing temp file
    std::filesystem::remove(temp_filepath, error_code);

    // SECURITY: The temp is created O_EXCL | O_NOFOLLOW with mode 600 and verified owned by this user
    auto created_temp = writer.CreateDumpTempFile();
    if (!created_temp) {
      LogStorageError("create_temp_file", temp_filepath, created_temp.error().message());
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    const int file_descriptor = *created_temp;
    FDGuard fd_guard(file_descriptor);

    // SECURITY: Use the already-open file descriptor directly to prevent TOCTOU attacks.
    // Closing the fd and reopening by path would allow an attacker to replace the file
    // with a symlink between close() and reopen().
    dump_internal::FdStreambuf fd_streambuf(file_descriptor);
    std::ostream ofs(&fd_streambuf);
    if (!ofs) {
      LogStorageError("create_stream", temp_filepath, "Failed to create stream from file descriptor");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Write fixed file header
    ofs.write(dump_format::kMagicNumber.data(), 4);
    auto version = static_cast<uint32_t>(dump_format::FormatVersion::V1);
    if (!WriteBinary(ofs, version)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Prepare Version 1 header
    HeaderV1 header;
    // Calculate actual header size: header_size(4) + flags(4) + dump_timestamp(8) +
    // total_file_size(8) + file_crc32(4) + gtid_length(4) + gtid_data(N)
    header.header_size = static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + gtid.size());
    header.flags = dump_format::flags_v1::kNone | dump_format::flags_v1::kWithCRC;
    header.flags |= dump_format::flags_v1::kHasCompatibilityMetadata;
    if (stats != nullptr) {
      header.flags |= dump_format::flags_v1::kWithStatistics;
    }
    header.dump_timestamp = static_cast<uint64_t>(std::time(nullptr));
    header.gtid = gtid;

    // Write V1 header
    if (auto result = WriteHeaderV1(ofs, header); !result) {
      LogStorageError("write_header", temp_filepath, result.error().message());
      return result;
    }

    // Write config section
    std::ostringstream config_stream;
    if (auto result = SerializeConfig(config_stream, config); !result) {
      LogStorageError("serialize_config", temp_filepath, result.error().message());
      return result;
    }
    if (auto result = SerializeCompatibilityMetadata(config_stream, config); !result) {
      LogStorageError("serialize_compatibility_metadata", temp_filepath, result.error().message());
      return result;
    }
    std::string config_data = config_stream.str();
    if (config_data.size() > kMaxConfigSectionLength) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                      "V1 combined config and compatibility metadata exceed maximum size " +
                                          std::to_string(kMaxConfigSectionLength)));
    }
    auto config_len = static_cast<uint32_t>(config_data.size());
    if (!WriteBinary(ofs, config_len)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    ofs.write(config_data.data(), static_cast<std::streamsize>(config_len));

    // Write statistics section (if present)
    if (stats != nullptr) {
      std::ostringstream stats_stream;
      if (auto result = SerializeStatistics(stats_stream, *stats); !result) {
        LogStorageError("serialize_statistics", temp_filepath, result.error().message());
        return result;
      }
      std::string stats_data = stats_stream.str();
      if (stats_data.size() > kMaxStatsSectionLength) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpWriteError,
                      "V1 statistics section exceeds maximum size " + std::to_string(kMaxStatsSectionLength)));
      }
      auto stats_len = static_cast<uint32_t>(stats_data.size());
      if (!WriteBinary(ofs, stats_len)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }
      ofs.write(stats_data.data(), static_cast<std::streamsize>(stats_len));
    } else {
      uint32_t stats_len = 0;
      if (!WriteBinary(ofs, stats_len)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }
    }

    // Write table data section
    auto table_count = static_cast<uint32_t>(table_contexts.size());
    if (!WriteBinary(ofs, table_count)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    for (const auto& table_context : table_contexts) {
      const auto& table_name = table_context.first;
      const auto& ctx_pair = table_context.second;
      index::Index* index = ctx_pair.first;
      DocumentStore* doc_store = ctx_pair.second;

      // Write table name
      if (!WriteString(ofs, table_name, dump_format_limits::container::kMaxTableContextNameLength)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }

      // Write table statistics (if present)
      if (table_stats != nullptr && table_stats->count(table_name) > 0) {
        std::ostringstream table_stats_stream;
        if (auto result = SerializeTableStatistics(table_stats_stream, table_stats->at(table_name)); !result) {
          StructuredLog()
              .Event("storage_error")
              .Field("operation", "serialize_table_statistics")
              .Field("filepath", temp_filepath)
              .Field("table", table_name)
              .Field("error", result.error().message())
              .Error();
          return result;
        }
        std::string table_stats_data = table_stats_stream.str();
        if (table_stats_data.size() > kMaxStatsSectionLength) {
          return MakeUnexpected(
              MakeError(ErrorCode::kStorageDumpWriteError,
                        "V1 table statistics section exceeds maximum size " + std::to_string(kMaxStatsSectionLength)));
        }
        auto table_stats_len = static_cast<uint32_t>(table_stats_data.size());
        if (!WriteBinary(ofs, table_stats_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
        ofs.write(table_stats_data.data(), static_cast<std::streamsize>(table_stats_len));
      } else {
        uint32_t table_stats_len = 0;
        if (!WriteBinary(ofs, table_stats_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
      }

      if (auto result = WriteSizedPayloadToFd(ofs, file_descriptor,
                                              [&](std::ostream& stream) -> Expected<void, Error> {
                                                if (auto index_result = index->SaveToStream(stream); !index_result) {
                                                  StructuredLog()
                                                      .Event("storage_error")
                                                      .Field("operation", "save_index")
                                                      .Field("filepath", temp_filepath)
                                                      .Field("table", table_name)
                                                      .Field("error", index_result.error().message())
                                                      .Error();
                                                  return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                                                                  "Write operation failed"));
                                                }
                                                return {};
                                              });
          !result) {
        return result;
      }

      if (auto result = WriteSizedPayloadToFd(
              ofs, file_descriptor,
              [&](std::ostream& stream) -> Expected<void, Error> {
                if (auto doc_result = doc_store->SaveToStream(stream, ""); !doc_result) {
                  StructuredLog()
                      .Event("storage_error")
                      .Field("operation", "save_documents")
                      .Field("filepath", temp_filepath)
                      .Field("table", table_name)
                      .Field("error", doc_result.error().message())
                      .Error();
                  return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
                }
                return {};
              });
          !result) {
        return result;
      }

      StructuredLog().Event("dump_table_saved").Field("table", table_name).Debug();
    }

    ofs.flush();
    if (!ofs.good()) {
      LogStorageError("write_dump", temp_filepath, "Stream error during write");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    // Calculate file size from the verified fd and patch header fields in place.
    // Reopening temp_filepath by name here would reintroduce a TOCTOU window.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init): stat struct is filled by fstat()
    struct stat file_stat {};
    if (fstat(file_descriptor, &file_stat) != 0) {
      LogStorageError("stat_temp_file", temp_filepath, std::strerror(errno));
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    uint64_t file_size = static_cast<uint64_t>(file_stat.st_size);

    // Update total_file_size in the header
    if (!dump_internal::WriteBinaryAt(file_descriptor, file_size, kHeaderTotalFileSizeOffset)) {
      LogStorageError("write_header_field", temp_filepath, "Failed to write total_file_size");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Calculate CRC32 of the file
    const size_t crc_offset = static_cast<size_t>(kHeaderFileCRC32Offset);
    auto crc_result = dump_internal::CalculateCRC32StreamingFd(file_descriptor, file_size, crc_offset);
    if (!crc_result) {
      LogStorageError("calculate_crc32", temp_filepath, crc_result.error().message());
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    uint32_t calculated_crc = crc_result.value();

    // Update header with CRC
    if (!dump_internal::WriteBinaryAt(file_descriptor, calculated_crc, kHeaderFileCRC32Offset)) {
      LogStorageError("write_header_field", temp_filepath, "Failed to write file_crc32");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Atomic commit: fsync temp file, rename to final path, fsync directory
    if (auto result = writer.Commit(); !result) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    StructuredLog()
        .Event("dump_saved_atomically")
        .Field("filepath", filepath)
        .Field("crc32", static_cast<uint64_t>(calculated_crc))
        .Field("file_size", file_size)
        .Info();

    return {};

  } catch (const std::exception& e) {
    // writer destructor will clean up temp file
    LogStorageError("write_dump_exception", filepath, e.what());
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }
}

}  // namespace mygramdb::storage::dump_v1
