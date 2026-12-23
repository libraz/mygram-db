/**
 * @file dump_format_v2.cpp
 * @brief Dump file format Version 2 implementation
 *
 * Section envelope format with per-section CRC32.
 * Reuses V1 config/statistics serialization internally.
 */

#include "storage/dump_format_v2.h"

#include <spdlog/spdlog.h>
#include <zlib.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <sstream>
#include <type_traits>
#include <unordered_set>
#include <vector>

#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_load_access.h"
#include "utils/atomic_file_writer.h"
#include "utils/binary_io.h"
#include "utils/fd_guard.h"
#include "utils/structured_log.h"

#ifdef _WIN32
#include <io.h>
#define CHMOD _chmod
#else
#include <fcntl.h>
#include <sys/fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#define CHMOD chmod

#ifndef O_NOFOLLOW
// NOLINTNEXTLINE(cppcoreguidelines-macro-usage): Platform compatibility constant for symlink protection
#define O_NOFOLLOW 0x00000100
#endif
#endif

namespace mygramdb::storage::dump_v2 {

using namespace mygram::utils;

namespace {

using dump_internal::ApplyPendingTableLoads;
using dump_internal::BoundedInputStream;
using dump_internal::CheckNotCancelled;
using dump_internal::LoadPendingDocumentStore;
using dump_internal::LoadPendingIndex;
using dump_internal::PendingTableLoad;
using dump_internal::ValidateDumpTableSet;
using dump_v1::internal::ReadString;
using dump_v1::internal::WriteString;
using mygram::utils::ReadBinary;
using mygram::utils::WriteBinary;

uint32_t ExpectedHeaderSizeV2(const HeaderV2& header) {
  return static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + 4 + header.gtid.size());
}

Expected<void, Error> ValidateHeaderIntegrityFields(const HeaderV2& header) {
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

class CountingStreambuf : public std::streambuf {
 public:
  explicit CountingStreambuf(std::ostream& destination, size_t prefix_capacity = 0)
      : destination_(destination), prefix_capacity_(prefix_capacity) {}

  [[nodiscard]] uint64_t bytes_written() const { return bytes_written_; }

  /// The first bytes written, up to the capacity given at construction.
  [[nodiscard]] const std::string& prefix() const { return prefix_; }

 protected:
  int overflow(int ch) override {
    if (ch == traits_type::eof()) {
      return traits_type::not_eof(ch);
    }
    char value = static_cast<char>(ch);
    if (!WriteAndTrack(&value, 1)) {
      return traits_type::eof();
    }
    return ch;
  }

  std::streamsize xsputn(const char* data, std::streamsize size) override {
    if (size <= 0) {
      return 0;
    }
    if (!WriteAndTrack(data, static_cast<size_t>(size))) {
      return 0;
    }
    return size;
  }

  int sync() override {
    destination_.flush();
    return destination_.good() ? 0 : -1;
  }

 private:
  bool WriteAndTrack(const char* data, size_t size) {
    destination_.write(data, static_cast<std::streamsize>(size));
    if (!destination_.good()) {
      return false;
    }
    if (prefix_.size() < prefix_capacity_) {
      prefix_.append(data, std::min(size, prefix_capacity_ - prefix_.size()));
    }
    bytes_written_ += size;
    return true;
  }

  std::ostream& destination_;
  size_t prefix_capacity_;
  std::string prefix_;
  uint64_t bytes_written_ = 0;
};

/// Leading bytes of a document-store payload that hold its document count:
/// magic, version, next DocID and GTID length, a dump's empty GTID, then the count.
constexpr size_t kDocumentSectionHeaderBytes = 4 + 4 + 4 + 4 + 8;

/**
 * @brief Sizes of a written table section, as ReadDumpV2 will read them back.
 */
struct WrittenTableSection {
  uint64_t section_length = 0;
  uint64_t index_length = 0;
  uint64_t document_length = 0;
  std::string document_prefix;  ///< Leading bytes of the document payload
};

/**
 * @brief Refuse a written table section that ReadDumpV2 would refuse under the same limits.
 *
 * Runs the reader's size checks in the reader's order, through the same
 * helpers. The live table's memory stands in for what the reader measures
 * after decoding.
 *
 * @param section Sizes of the section just written
 * @param staged_memory_bytes Memory the tables written before this one hold
 * @param index_memory Memory of this table's index
 * @param table_memory Memory of this table's index and document store
 * @param restore_limits Limits the dump must be restorable under
 */
Expected<void, Error> ValidateTableSectionRestorable(const WrittenTableSection& section, uint64_t staged_memory_bytes,
                                                     uint64_t index_memory, uint64_t table_memory,
                                                     const RestoreLimits& restore_limits) {
  auto refuse = [](const std::string& reason) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, reason + "; increase the limit before DUMP SAVE"));
  };
  if (!dump_format_limits::container::IsValidV2SectionDataLength(section.section_length)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Table section exceeds the fixed 4 GiB V2 section limit"));
  }
  const uint64_t budget = restore_limits.memory_budget_bytes;

  if (section.section_length > restore_limits.max_section_bytes) {
    return refuse("Table section exceeds dump.restore_max_section_mb");
  }
  if (staged_memory_bytes > budget || section.section_length > budget - staged_memory_bytes) {
    return refuse("Table section exceeds dump.restore_memory_budget_mb");
  }
  if (auto result = dump_internal::ValidateRestoreMaterializationBudget(staged_memory_bytes, section.index_length,
                                                                        budget, "Index data", "V2",
                                                                        dump_internal::kIndexMaterializationFactor);
      !result) {
    return refuse(result.error().message());
  }
  if (index_memory > budget - staged_memory_bytes) {
    return refuse("Index exceeds dump.restore_memory_budget_mb");
  }

  std::istringstream prefix_stream(section.document_prefix);
  dump_internal::DocumentSectionHeader doc_header;
  if (auto result = dump_internal::ReadDocumentSectionHeader(prefix_stream, section.document_length, doc_header);
      !result) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, result.error().message()));
  }
  if (auto result = dump_internal::ValidateRestoreDocumentBudget(
          staged_memory_bytes + index_memory, section.document_length, doc_header.document_count, budget, "V2");
      !result) {
    return refuse(result.error().message());
  }
  if (table_memory > budget - staged_memory_bytes) {
    return refuse("Table exceeds dump.restore_memory_budget_mb");
  }
  return {};
}

/**
 * @brief Refuse a written metadata section that ReadDumpV2 would refuse under the same limits.
 *
 * ReadDumpV2 bounds every section by both dump.restore_max_section_mb and
 * dump.restore_memory_budget_mb.
 *
 * @param section_length Encoded length of the section just serialized
 * @param section_name Section name used in the refusal message
 * @param restore_limits Limits the dump must be restorable under
 */
Expected<void, Error> ValidateMetadataSectionRestorable(uint64_t section_length, const std::string& section_name,
                                                        const RestoreLimits& restore_limits) {
  if (section_length > restore_limits.max_section_bytes) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    section_name +
                                        " section exceeds dump.restore_max_section_mb; increase the limit before "
                                        "DUMP SAVE"));
  }
  if (section_length > restore_limits.memory_budget_bytes) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    section_name +
                                        " section exceeds dump.restore_memory_budget_mb; increase the limit before "
                                        "DUMP SAVE"));
  }
  return {};
}

Expected<uint64_t, Error> GetV2SectionDataLength(std::ostringstream& section_stream, const std::string& section_name) {
  const std::streampos position = section_stream.tellp();
  if (position < 0) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Failed to determine " + section_name + " section length"));
  }
  const auto section_length = static_cast<uint64_t>(position);
  if (!dump_format_limits::container::IsValidV2SectionDataLength(section_length)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    section_name + " section exceeds the fixed 4 GiB V2 section limit"));
  }
  return section_length;
}

#ifndef _WIN32
Expected<void, Error> WriteStreamingTableSection(std::ostream& output_stream, int file_descriptor,
                                                 const std::string& table_name, index::Index* index,
                                                 DocumentStore* doc_store,
                                                 const std::unordered_map<std::string, TableStatistics>* table_stats,
                                                 const std::string& temp_filepath, WrittenTableSection& written) {
  if (table_name.size() > dump_format_limits::container::kMaxTableContextNameLength) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "Table context name length " + std::to_string(table_name.size()) +
                                        " exceeds maximum " +
                                        std::to_string(dump_format_limits::container::kMaxTableContextNameLength)));
  }
  output_stream.flush();
  if (!output_stream.good()) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }

  off_t section_start = lseek(file_descriptor, 0, SEEK_CUR);
  if (section_start < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate section start"));
  }

  auto type_val = static_cast<uint32_t>(dump_format::SectionType::kTableData);
  uint32_t crc_placeholder = 0;
  uint64_t length_placeholder = 0;
  if (!WriteBinary(output_stream, type_val) || !WriteBinary(output_stream, crc_placeholder) ||
      !WriteBinary(output_stream, length_placeholder)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section envelope"));
  }

  CountingStreambuf counting_streambuf(output_stream);
  std::ostream section_stream(&counting_streambuf);

  if (!dump_v1::internal::WriteString(section_stream, table_name)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }

  if (table_stats != nullptr && table_stats->count(table_name) > 0) {
    std::ostringstream ts_stream;
    if (auto result = dump_v1::SerializeTableStatistics(ts_stream, table_stats->at(table_name)); !result) {
      return result;
    }
    std::string ts_data = ts_stream.str();
    if (ts_data.size() > kMaxStatsSectionLength) {
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageDumpWriteError, "Table statistics section exceeds maximum size"));
    }
    auto ts_len = static_cast<uint32_t>(ts_data.size());
    if (!WriteBinary(section_stream, ts_len)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    section_stream.write(ts_data.data(), static_cast<std::streamsize>(ts_data.size()));
  } else {
    uint32_t ts_len = 0;
    if (!WriteBinary(section_stream, ts_len)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
  }

  auto write_sized_payload = [&](auto write_payload, uint64_t& written_length) -> Expected<void, Error> {
    output_stream.flush();
    off_t length_offset = lseek(file_descriptor, 0, SEEK_CUR);
    if (length_offset < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate payload length"));
    }
    uint64_t payload_length = 0;
    if (!WriteBinary(section_stream, payload_length)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    output_stream.flush();
    off_t payload_start = lseek(file_descriptor, 0, SEEK_CUR);
    if (payload_start < 0) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate payload start"));
    }

    if (auto result = write_payload(section_stream); !result) {
      return result;
    }

    section_stream.flush();
    output_stream.flush();
    off_t payload_end = lseek(file_descriptor, 0, SEEK_CUR);
    if (payload_end < payload_start) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to locate payload end"));
    }
    payload_length = static_cast<uint64_t>(payload_end - payload_start);
    written_length = payload_length;
    if (!dump_internal::WriteBinaryAt(file_descriptor, payload_length, length_offset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write payload length"));
    }
    return {};
  };

  if (auto result = write_sized_payload(
          [&](std::ostream& stream) -> Expected<void, Error> {
            if (auto index_result = index->SaveToStream(stream); !index_result) {
              StructuredLog()
                  .Event("storage_error")
                  .Field("operation", "save_index")
                  .Field("filepath", temp_filepath)
                  .Field("table", table_name)
                  .Field("error", index_result.error().message())
                  .Error();
              return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
            }
            return {};
          },
          written.index_length);
      !result) {
    return result;
  }

  if (auto result = write_sized_payload(
          [&](std::ostream& stream) -> Expected<void, Error> {
            CountingStreambuf doc_streambuf(stream, kDocumentSectionHeaderBytes);
            std::ostream doc_stream(&doc_streambuf);
            auto doc_result = doc_store->SaveToStream(doc_stream, "");
            doc_stream.flush();
            written.document_prefix = doc_streambuf.prefix();
            if (!doc_result) {
              StructuredLog()
                  .Event("storage_error")
                  .Field("operation", "save_documents")
                  .Field("filepath", temp_filepath)
                  .Field("table", table_name)
                  .Field("error", doc_result.error().message())
                  .Error();
              return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, doc_result.error().message()));
            }
            return {};
          },
          written.document_length);
      !result) {
    return result;
  }

  section_stream.flush();
  if (!section_stream.good() || !output_stream.good()) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }
  written.section_length = counting_streambuf.bytes_written();
  if (!dump_format_limits::container::IsValidV2SectionDataLength(written.section_length)) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpWriteError, "Table section exceeds the fixed 4 GiB V2 section limit"));
  }

  auto section_crc = dump_internal::CalculateCRC32RangeFd(
      file_descriptor, section_start + dump_format::kSectionEnvelopeSize, counting_streambuf.bytes_written());
  if (!section_crc) {
    return MakeUnexpected(section_crc.error());
  }
  if (!dump_internal::WriteBinaryAt(file_descriptor, section_crc.value(), section_start + 4)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section CRC32"));
  }
  if (!dump_internal::WriteBinaryAt(file_descriptor, counting_streambuf.bytes_written(), section_start + 8)) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section length"));
  }
  return {};
}
#endif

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
// WriteDumpV2
// ============================================================================

Expected<void, Error> WriteDumpV2(
    const std::string& filepath, const std::string& gtid, const config::Config& config,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    const DumpStatistics* stats, const std::unordered_map<std::string, TableStatistics>* table_stats,
    const DumpTableProgressCallback& table_progress_callback, const RestoreLimits& restore_limits,
    std::string_view source_server_uuid) {
  if (gtid.size() > kMaxGtidLength) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "V2 GTID length exceeds maximum allowed " + std::to_string(kMaxGtidLength)));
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
  if (restore_limits.memory_budget_bytes == 0 || restore_limits.max_section_bytes == 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError,
                                    "dump.restore_memory_budget_mb and dump.restore_max_section_mb must be positive"));
  }

  uint64_t live_memory_bytes = 0;
  for (const auto& [table_name, context] : table_contexts) {
    if (context.first == nullptr || context.second == nullptr) {
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageDumpWriteError, "Cannot save null table context: " + table_name));
    }
    const uint64_t index_memory = context.first->MemoryUsage();
    const uint64_t document_memory = context.second->MemoryUsage();
    if (index_memory > std::numeric_limits<uint64_t>::max() - document_memory) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Live table memory size overflow"));
    }
    const uint64_t table_memory = index_memory + document_memory;
    if (live_memory_bytes > restore_limits.memory_budget_bytes ||
        table_memory > restore_limits.memory_budget_bytes - live_memory_bytes) {
      return MakeUnexpected(MakeError(
          ErrorCode::kStorageDumpWriteError,
          "Dump cannot be restored within dump.restore_memory_budget_mb; increase the limit before DUMP SAVE"));
    }
    live_memory_bytes += table_memory;
  }

  AtomicFileWriter writer(filepath, true);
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
    }

#ifndef _WIN32
    // SECURITY: Validate dump directory is not a symlink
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

    // SECURITY: Check if final path is a symlink
    std::error_code error_code;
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

    dump_internal::FdStreambuf fd_streambuf(file_descriptor);
    std::ostream ofs(&fd_streambuf);
    if (!ofs) {
      LogStorageError("create_stream", temp_filepath, "Failed to create stream from file descriptor");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
#else
    std::error_code error_code;
    std::filesystem::remove(temp_filepath, error_code);

    std::ofstream ofs(temp_filepath, std::ios::binary | std::ios::trunc);
    if (!ofs) {
      LogStorageError("open_temp_file", temp_filepath, "Failed to open for writing");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
#endif

    // Track section count
    uint32_t section_count = 0;

    // Write fixed file header
    ofs.write(dump_format::kMagicNumber.data(), 4);
    auto version = static_cast<uint32_t>(dump_format::FormatVersion::V2);
    if (!WriteBinary(ofs, version)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Prepare V2 header (placeholders for file_size, CRC, section_count)
    HeaderV2 header;
    // header_size = header_size(4) + flags(4) + dump_timestamp(8) + total_file_size(8) +
    //               file_crc32(4) + section_count(4) + gtid_length(4) + gtid(N)
    //             = 36 + gtid.size()
    header.header_size = static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + 4 + gtid.size());
    header.flags = dump_format::flags_v2::kNone | dump_format::flags_v2::kWithCRC;
    if (stats != nullptr) {
      header.flags |= dump_format::flags_v2::kWithStatistics;
    }
    header.dump_timestamp = static_cast<uint64_t>(std::time(nullptr));
    header.gtid = gtid;

    if (auto result = WriteHeaderV2(ofs, header); !result) {
      LogStorageError("write_header_v2", temp_filepath, result.error().message());
      return result;
    }

    // Section 1: Config
    {
      std::ostringstream config_stream;
      if (auto result = dump_v1::SerializeConfig(config_stream, config); !result) {
        LogStorageError("serialize_config", temp_filepath, result.error().message());
        return result;
      }
      const auto config_length = GetV2SectionDataLength(config_stream, "Config");
      if (!config_length) {
        return MakeUnexpected(config_length.error());
      }
      if (auto result = ValidateMetadataSectionRestorable(config_length.value(), "Config", restore_limits); !result) {
        return result;
      }
      if (auto result = WriteSectionEnvelope(ofs, dump_format::SectionType::kConfig, config_stream); !result) {
        LogStorageError("write_config_section", temp_filepath, result.error().message());
        return result;
      }
      ++section_count;
    }

    // Versioned semantic compatibility metadata lives in its own optional
    // section. Older V2 readers skip unknown sections by contract, while new
    // readers can distinguish a legacy dump with missing metadata from an
    // explicit "off" value.
    {
      std::ostringstream compatibility_stream;
      if (auto result = dump_v1::SerializeCompatibilityMetadata(compatibility_stream, config, source_server_uuid);
          !result) {
        LogStorageError("serialize_compatibility_metadata", temp_filepath, result.error().message());
        return result;
      }
      const auto compatibility_length = GetV2SectionDataLength(compatibility_stream, "Compatibility");
      if (!compatibility_length) {
        return MakeUnexpected(compatibility_length.error());
      }
      if (auto result =
              ValidateMetadataSectionRestorable(compatibility_length.value(), "Compatibility", restore_limits);
          !result) {
        return result;
      }
      if (auto result =
              WriteSectionEnvelope(ofs, dump_format::SectionType::kCompatibilityMetadata, compatibility_stream);
          !result) {
        LogStorageError("write_compatibility_metadata_section", temp_filepath, result.error().message());
        return result;
      }
      ++section_count;
    }

    // Section 2: Statistics (optional)
    if (stats != nullptr) {
      std::ostringstream stats_stream;
      if (auto result = dump_v1::SerializeStatistics(stats_stream, *stats); !result) {
        LogStorageError("serialize_statistics", temp_filepath, result.error().message());
        return result;
      }
      const auto stats_length = GetV2SectionDataLength(stats_stream, "Statistics");
      if (!stats_length) {
        return MakeUnexpected(stats_length.error());
      }
      if (auto result = ValidateMetadataSectionRestorable(stats_length.value(), "Statistics", restore_limits);
          !result) {
        return result;
      }
      if (auto result = WriteSectionEnvelope(ofs, dump_format::SectionType::kStatistics, stats_stream); !result) {
        LogStorageError("write_stats_section", temp_filepath, result.error().message());
        return result;
      }
      ++section_count;
    }

    // Sections 3..N: TableData (one per table)
    size_t tables_processed = 0;
    uint64_t staged_memory_bytes = 0;
    for (const auto& [table_name, ctx_pair] : table_contexts) {
      index::Index* index = ctx_pair.first;
      DocumentStore* doc_store = ctx_pair.second;
      if (table_progress_callback) {
        table_progress_callback(table_name, tables_processed);
      }
      const uint64_t index_memory = index->MemoryUsage();
      const uint64_t table_memory = index_memory + doc_store->MemoryUsage();
      WrittenTableSection written;

#ifndef _WIN32
      if (auto result = WriteStreamingTableSection(ofs, file_descriptor, table_name, index, doc_store, table_stats,
                                                   temp_filepath, written);
          !result) {
        LogStorageError("write_table_section", temp_filepath, result.error().message());
        return result;
      }
      if (auto result =
              ValidateTableSectionRestorable(written, staged_memory_bytes, index_memory, table_memory, restore_limits);
          !result) {
        LogStorageError("write_table_section", temp_filepath, result.error().message());
        return result;
      }
#else
      // Serialize table data into a single buffer
      std::ostringstream table_stream;

      // Table name
      if (!dump_v1::internal::WriteString(table_stream, table_name,
                                          dump_format_limits::container::kMaxTableContextNameLength)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }

      // Table statistics (optional)
      if (table_stats != nullptr && table_stats->count(table_name) > 0) {
        std::ostringstream ts_stream;
        if (auto result = dump_v1::SerializeTableStatistics(ts_stream, table_stats->at(table_name)); !result) {
          return result;
        }
        std::string ts_data = ts_stream.str();
        if (ts_data.size() > kMaxStatsSectionLength) {
          return MakeUnexpected(
              MakeError(ErrorCode::kStorageDumpWriteError, "Table statistics section exceeds maximum size"));
        }
        auto ts_len = static_cast<uint32_t>(ts_data.size());
        if (!WriteBinary(table_stream, ts_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
        table_stream.write(ts_data.data(), static_cast<std::streamsize>(ts_data.size()));
      } else {
        uint32_t ts_len = 0;
        if (!WriteBinary(table_stream, ts_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
      }

      // Index data
      {
        std::ostringstream index_stream;
        if (auto index_result = index->SaveToStream(index_stream); !index_result) {
          StructuredLog()
              .Event("storage_error")
              .Field("operation", "save_index")
              .Field("filepath", temp_filepath)
              .Field("table", table_name)
              .Field("error", index_result.error().message())
              .Error();
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
        std::string index_data = index_stream.str();
        auto index_len = static_cast<uint64_t>(index_data.size());
        written.index_length = index_len;
        if (!WriteBinary(table_stream, index_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
        table_stream.write(index_data.data(), static_cast<std::streamsize>(index_data.size()));
      }

      // DocStore data
      {
        std::ostringstream doc_stream;
        if (auto result = doc_store->SaveToStream(doc_stream, ""); !result) {
          StructuredLog()
              .Event("storage_error")
              .Field("operation", "save_documents")
              .Field("filepath", temp_filepath)
              .Field("table", table_name)
              .Field("error", result.error().message())
              .Error();
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, result.error().message()));
        }
        std::string doc_data = doc_stream.str();
        auto doc_len = static_cast<uint64_t>(doc_data.size());
        written.document_length = doc_len;
        written.document_prefix = doc_data.substr(0, kDocumentSectionHeaderBytes);
        if (!WriteBinary(table_stream, doc_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
        }
        table_stream.write(doc_data.data(), static_cast<std::streamsize>(doc_data.size()));
      }

      // Write entire table as one section envelope
      written.section_length = static_cast<uint64_t>(table_stream.tellp());
      if (auto result =
              ValidateTableSectionRestorable(written, staged_memory_bytes, index_memory, table_memory, restore_limits);
          !result) {
        LogStorageError("write_table_section", temp_filepath, result.error().message());
        return result;
      }
      if (auto result = WriteSectionEnvelope(ofs, dump_format::SectionType::kTableData, table_stream); !result) {
        LogStorageError("write_table_section", temp_filepath, result.error().message());
        return result;
      }
#endif
      staged_memory_bytes += table_memory;
      ++section_count;
      ++tables_processed;

      StructuredLog().Event("dump_v2_table_saved").Field("table", table_name).Debug();
    }

    ofs.flush();
    if (!ofs.good()) {
      LogStorageError("write_dump_v2", temp_filepath, "Stream error during write");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

#ifndef _WIN32
    // Calculate file size from the verified fd and patch header fields in place.
    // Reopening temp_filepath by name here would reintroduce a TOCTOU window.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init): stat struct is filled by fstat()
    struct stat file_stat {};
    if (fstat(file_descriptor, &file_stat) != 0) {
      LogStorageError("stat_temp_file", temp_filepath, std::strerror(errno));
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    uint64_t file_size = static_cast<uint64_t>(file_stat.st_size);

    // Update header: total_file_size, section_count
    if (!dump_internal::WriteBinaryAt(file_descriptor, file_size, kV2HeaderTotalFileSizeOffset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_file_size"));
    }
    if (!dump_internal::WriteBinaryAt(file_descriptor, section_count, kV2HeaderSectionCountOffset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section_count"));
    }

    // Calculate and update file CRC32
    const auto crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
    auto crc_result = dump_internal::CalculateCRC32StreamingFd(file_descriptor, file_size, crc_offset);
    if (!crc_result) {
      LogStorageError("calculate_crc32", temp_filepath, crc_result.error().message());
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    uint32_t calculated_crc = crc_result.value();

    if (!dump_internal::WriteBinaryAt(file_descriptor, calculated_crc, kV2HeaderFileCRC32Offset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write file CRC32"));
    }
#else
    ofs.close();
    if (!ofs.good()) {
      LogStorageError("write_dump_v2", temp_filepath, "Stream error during write");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    // Calculate file size
    std::ifstream ifs_size(temp_filepath, std::ios::binary | std::ios::ate);
    if (!ifs_size) {
      LogStorageError("reopen_file", temp_filepath, "Failed to reopen for size calculation");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    uint64_t file_size = static_cast<uint64_t>(ifs_size.tellg());
    ifs_size.close();

    {
      std::fstream update_stream(temp_filepath, std::ios::in | std::ios::out | std::ios::binary);
      if (!update_stream) {
        LogStorageError("open_file", temp_filepath, "Failed to open for header update");
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }

      update_stream.seekp(kV2HeaderTotalFileSizeOffset);
      if (!WriteBinary(update_stream, file_size)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_file_size"));
      }
      update_stream.seekp(kV2HeaderSectionCountOffset);
      if (!WriteBinary(update_stream, section_count)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section_count"));
      }
      update_stream.close();
    }

    std::ifstream ifs(temp_filepath, std::ios::binary);
    if (!ifs) {
      LogStorageError("reopen_file", temp_filepath, "Failed to reopen for CRC calculation");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    const auto crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
    uint32_t calculated_crc = dump_internal::CalculateCRC32Streaming(ifs, file_size, crc_offset);
    ifs.close();

    {
      std::fstream update_stream(temp_filepath, std::ios::in | std::ios::out | std::ios::binary);
      if (!update_stream) {
        LogStorageError("open_file", temp_filepath, "Failed to open for CRC update");
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
      }

      update_stream.seekp(kV2HeaderFileCRC32Offset);
      if (!WriteBinary(update_stream, calculated_crc)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write file CRC32"));
      }

      update_stream.close();
      if (!update_stream.good()) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Stream error during header update"));
      }
    }
#endif

    // Atomic commit
    if (auto result = writer.Commit(); !result) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }

    StructuredLog()
        .Event("dump_v2_saved")
        .Field("filepath", filepath)
        .Field("version", static_cast<uint64_t>(2))
        .Field("sections", static_cast<uint64_t>(section_count))
        .Field("crc32", static_cast<uint64_t>(calculated_crc))
        .Field("file_size", file_size)
        .Info();

    return {};

  } catch (const std::exception& e) {
    LogStorageError("write_dump_v2_exception", filepath, e.what());
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
  }
}

// ============================================================================
// ReadDumpV2
// ============================================================================

Expected<void, Error> ReadDumpV2(
    const std::string& filepath, std::string& gtid, config::Config& config,
    std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts, DumpStatistics* stats,
    std::unordered_map<std::string, TableStatistics>* table_stats, dump_format::IntegrityError* integrity_error,
    const DumpConfigValidationCallback& config_validator, const RestoreLimits& restore_limits,
    DumpSourceIdentity* source_identity, const DumpCancellationCallback& cancelled,
    const DumpInstallCallback& before_install) {
  try {
    if (source_identity != nullptr) {
      *source_identity = {};
    }
    if (restore_limits.memory_budget_bytes == 0 || restore_limits.max_section_bytes == 0) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "V2 restore limits must be greater than zero"));
    }
    std::ifstream ifs(filepath, std::ios::binary);
    if (!ifs) {
      LogStorageError("open_file", filepath, "Failed to open for reading");
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }

    // Read and verify fixed file header
    std::array<char, 4> magic{};
    ifs.read(magic.data(), 4);
    if (std::memcmp(magic.data(), dump_format::kMagicNumber.data(), 4) != 0) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "invalid_magic_number")
          .Field("filepath", filepath)
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }

    uint32_t version = 0;
    if (!ReadBinary(ifs, version)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }

    if (version != static_cast<uint32_t>(dump_format::FormatVersion::V2)) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "version_mismatch")
          .Field("filepath", filepath)
          .Field("expected", static_cast<uint64_t>(2))
          .Field("actual", static_cast<uint64_t>(version))
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Not a V2 dump file"));
    }

    // Read V2 header
    HeaderV2 header;
    if (auto result = ReadHeaderV2(ifs, header); !result) {
      LogStorageError("read_header_v2", filepath, result.error().message());
      return result;
    }
    if (auto result = ValidateHeaderIntegrityFields(header); !result) {
      LogStorageError("validate_header_v2", filepath, result.error().message());
      if (integrity_error != nullptr) {
        integrity_error->type = dump_format::CRCErrorType::FileCRC;
        integrity_error->message = result.error().message();
      }
      return result;
    }
    // Verify file size
    uint64_t actual_file_size = 0;
    {
      std::streampos saved_pos = ifs.tellg();
      ifs.seekg(0, std::ios::end);
      actual_file_size = static_cast<uint64_t>(ifs.tellg());
      ifs.seekg(saved_pos);

      if (actual_file_size != header.total_file_size) {
        StructuredLog()
            .Event("storage_validation_error")
            .Field("type", "file_size_mismatch")
            .Field("filepath", filepath)
            .Field("expected_size", header.total_file_size)
            .Field("actual_size", actual_file_size)
            .Error();
        if (integrity_error != nullptr) {
          integrity_error->type = dump_format::CRCErrorType::FileCRC;
          integrity_error->message = "File size mismatch";
        }
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
      }
    }

    // V2 requires a whole-file CRC. A checksum value of zero is valid and is
    // compared normally after the mandatory flag check above.
    std::streampos current_pos = ifs.tellg();
    ifs.seekg(0, std::ios::end);
    auto file_size = static_cast<uint64_t>(ifs.tellg());

    const auto crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
    uint32_t calculated_crc = dump_internal::CalculateCRC32Streaming(ifs, file_size, crc_offset);

    if (calculated_crc != header.file_crc32) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "crc32_mismatch")
          .Field("filepath", filepath)
          .Field("expected_crc", static_cast<uint64_t>(header.file_crc32))
          .Field("actual_crc", static_cast<uint64_t>(calculated_crc))
          .Error();
      if (integrity_error != nullptr) {
        integrity_error->type = dump_format::CRCErrorType::FileCRC;
        integrity_error->message = "CRC32 checksum mismatch";
      }
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }

    ifs.seekg(current_pos);

    // Read sections
    bool config_found = false;
    bool compatibility_metadata_found = false;
    uint32_t text_normalization_form = dump_v1::kUnrecordedTextNormalizationForm;
    bool statistics_found = false;
    config::Config loaded_config;
    DumpStatistics loaded_stats;
    std::unordered_map<std::string, TableStatistics> loaded_table_stats;
    std::vector<PendingTableLoad> pending_table_loads;
    std::unordered_set<std::string> dump_tables;
    uint64_t staged_memory_bytes = 0;

    for (uint32_t i = 0; i < header.section_count; ++i) {
      if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
        return result;
      }
      dump_format::SectionEnvelope envelope;
      if (auto result = ReadSectionEnvelope(ifs, envelope); !result) {
        return result;
      }

      const std::streampos section_start = ifs.tellg();
      if (section_start < 0) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to locate section data"));
      }
      const uint64_t section_offset = static_cast<uint64_t>(section_start);
      if (section_offset > actual_file_size || envelope.data_length > actual_file_size - section_offset) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError, "Section data length exceeds bytes remaining in dump file"));
      }
      if (envelope.data_length > restore_limits.max_section_bytes) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                        "Section data length exceeds configured restore section limit "
                                        "(dump.restore_max_section_mb)"));
      }
      if (envelope.data_length > restore_limits.memory_budget_bytes ||
          (envelope.type == dump_format::SectionType::kTableData &&
           (staged_memory_bytes > restore_limits.memory_budget_bytes ||
            envelope.data_length > restore_limits.memory_budget_bytes - staged_memory_bytes))) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError,
                      "Section exceeds configured V2 restore memory budget (dump.restore_memory_budget_mb)"));
      }

      // Hash bytes while the decoder consumes them. This keeps file-level CRC
      // as the first pass and combines section CRC + decode into the second,
      // instead of reading every section once for CRC and again for decode.
      BoundedInputStream section_stream(ifs, envelope.data_length, true);

      // Dispatch by section type
      switch (envelope.type) {
        case dump_format::SectionType::kConfig: {
          if (config_found) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "V2 dump contains duplicate Config sections"));
          }
          BoundedInputStream config_stream(section_stream, envelope.data_length);
          if (auto result = dump_v1::DeserializeConfig(config_stream, loaded_config); !result) {
            LogStorageError("deserialize_config_v2", filepath, result.error().message());
            return result;
          }
          if (config_stream.Remaining() != 0) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Config section contains trailing or malformed data"));
          }
          config_found = true;
          break;
        }

        case dump_format::SectionType::kCompatibilityMetadata: {
          if (compatibility_metadata_found) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "V2 dump contains duplicate CompatibilityMetadata sections"));
          }
          if (!config_found) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "V2 CompatibilityMetadata section must follow the Config section"));
          }
          BoundedInputStream compatibility_stream(section_stream, envelope.data_length);
          if (auto result = dump_v1::DeserializeCompatibilityMetadata(compatibility_stream, loaded_config,
                                                                      source_identity, &text_normalization_form);
              !result) {
            LogStorageError("deserialize_compatibility_metadata_v2", filepath, result.error().message());
            return result;
          }
          if (compatibility_stream.Remaining() != 0) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "Compatibility metadata section contains trailing or malformed data"));
          }
          compatibility_metadata_found = true;
          break;
        }

        case dump_format::SectionType::kStatistics: {
          if (statistics_found) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "V2 dump contains duplicate Statistics sections"));
          }
          BoundedInputStream stats_stream(section_stream, envelope.data_length);
          if (stats != nullptr) {
            if (auto result = dump_v1::DeserializeStatistics(stats_stream, loaded_stats); !result) {
              LogStorageError("deserialize_statistics_v2", filepath, result.error().message());
              return result;
            }
          } else if (!stats_stream.Drain()) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to skip Statistics section"));
          }
          if (stats_stream.Remaining() != 0) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Statistics section contains trailing or malformed data"));
          }
          statistics_found = true;
          break;
        }

        case dump_format::SectionType::kTableData: {
          BoundedInputStream table_stream(section_stream, envelope.data_length);

          // Read table name
          std::string table_name;
          if (!dump_v1::internal::ReadString(table_stream, table_name, kMaxIdentifierLength)) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read table name"));
          }
          if (!dump_tables.insert(table_name).second) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "V2 dump contains duplicate table section for '" + table_name + "'"));
          }

          // Read table statistics
          uint32_t table_stats_len = 0;
          if (!ReadBinary(table_stream, table_stats_len)) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read table stats length"));
          }
          if (table_stats_len > table_stream.Remaining()) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "Table statistics length exceeds table section bytes remaining"));
          }
          if (table_stats_len > kMaxStatsSectionLength) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Table statistics section exceeds maximum size"));
          }
          if (table_stats_len > 0) {
            BoundedInputStream ts_stream(table_stream, table_stats_len);
            TableStatistics table_stat;
            if (table_stats != nullptr) {
              if (auto result = dump_v1::DeserializeTableStatistics(ts_stream, table_stat); !result)
                return result;
              loaded_table_stats.emplace(table_name, std::move(table_stat));
            } else if (!ts_stream.Drain()) {
              return MakeUnexpected(
                  MakeError(ErrorCode::kStorageDumpReadError, "Failed to skip table Statistics data"));
            }
            if (ts_stream.Remaining() != 0) {
              return MakeUnexpected(
                  MakeError(ErrorCode::kStorageDumpReadError, "Table Statistics data contains trailing bytes"));
            }
          }

          // Check if table context exists
          if (table_contexts.count(table_name) == 0) {
            StructuredLog()
                .Event("storage_warning")
                .Field("type", "table_not_found")
                .Field("operation", "load_dump_v2")
                .Field("table", table_name)
                .Warn();
            if (!table_stream.Drain()) {
              return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to skip unknown table data"));
            }
            break;
          }

          auto& ctx_pair = table_contexts[table_name];
          PendingTableLoad pending;
          pending.table_name = table_name;
          pending.index = ctx_pair.first;
          pending.doc_store = ctx_pair.second;
          if (pending.index == nullptr || pending.doc_store == nullptr) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Configured table has null restore target: " + table_name));
          }

          // Read index data
          uint64_t index_len = 0;
          if (!ReadBinary(table_stream, index_len)) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read index length"));
          }
          if (index_len == 0) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid index length"));
          }
          if (index_len > table_stream.Remaining()) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Index length exceeds table section bytes remaining"));
          }
          if (auto result = dump_internal::ValidateRestoreMaterializationBudget(
                  staged_memory_bytes, index_len, restore_limits.memory_budget_bytes, "Index data", "V2",
                  dump_internal::kIndexMaterializationFactor);
              !result) {
            return result;
          }
          {
            BoundedInputStream index_stream(table_stream, index_len);
            if (auto result = LoadPendingIndex(pending, index_stream); !result)
              return result;
          }
          const uint64_t index_memory = pending.loaded_index->MemoryUsage();
          if (staged_memory_bytes > restore_limits.memory_budget_bytes ||
              index_memory > restore_limits.memory_budget_bytes - staged_memory_bytes) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "Loaded index exceeds configured V2 restore memory budget "
                                            "(dump.restore_memory_budget_mb)"));
          }

          if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
            return result;
          }

          // Read docstore data
          uint64_t doc_len = 0;
          if (!ReadBinary(table_stream, doc_len)) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read docstore length"));
          }
          if (doc_len == 0 || doc_len > table_stream.Remaining()) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Docstore length exceeds table section bytes remaining"));
          }
          {
            BoundedInputStream doc_stream(table_stream, doc_len);
            dump_internal::DocumentSectionHeader doc_header;
            if (auto result = dump_internal::ReadDocumentSectionHeader(doc_stream, doc_len, doc_header); !result) {
              return result;
            }
            if (auto result = dump_internal::ValidateRestoreDocumentBudget(staged_memory_bytes + index_memory, doc_len,
                                                                           doc_header.document_count,
                                                                           restore_limits.memory_budget_bytes, "V2");
                !result) {
              return result;
            }
            dump_internal::PrefixedInputStream replayed_doc_stream(std::move(doc_header.consumed_prefix), doc_stream);
            if (auto result = LoadPendingDocumentStore(pending, replayed_doc_stream); !result)
              return result;
            if (doc_stream.Remaining() != 0) {
              return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                              "DocumentStore decoder did not consume its bounded payload"));
            }
          }
          if (table_stream.Remaining() != 0) {
            return MakeUnexpected(
                MakeError(ErrorCode::kStorageDumpReadError, "Table section contains trailing or malformed data"));
          }

          const uint64_t doc_memory = pending.loaded_doc_store->MemoryUsage();
          if (index_memory > std::numeric_limits<uint64_t>::max() - doc_memory) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Loaded table memory size overflow"));
          }
          const uint64_t table_memory = index_memory + doc_memory;
          if (staged_memory_bytes > restore_limits.memory_budget_bytes ||
              table_memory > restore_limits.memory_budget_bytes - staged_memory_bytes) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                            "Loaded tables exceed configured V2 restore memory budget "
                                            "(dump.restore_memory_budget_mb)"));
          }
          staged_memory_bytes += table_memory;
          pending_table_loads.push_back(std::move(pending));
          break;
        }

        default:
          // Unknown section type: skip (forward compatibility)
          StructuredLog()
              .Event("dump_v2_unknown_section")
              .Field("section_type", static_cast<uint64_t>(static_cast<uint32_t>(envelope.type)))
              .Field("data_length", envelope.data_length)
              .Warn();
          if (!section_stream.Drain()) {
            return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to skip unknown section"));
          }
          break;
      }

      if (section_stream.Remaining() != 0) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError, "Section decoder did not consume its bounded payload"));
      }
      const uint32_t actual_section_crc = section_stream.Crc32();
      if (actual_section_crc != envelope.crc32) {
        StructuredLog()
            .Event("storage_validation_error")
            .Field("type", "section_crc32_mismatch")
            .Field("filepath", filepath)
            .Field("section_type", static_cast<uint64_t>(static_cast<uint32_t>(envelope.type)))
            .Field("expected_crc", static_cast<uint64_t>(envelope.crc32))
            .Field("actual_crc", static_cast<uint64_t>(actual_section_crc))
            .Error();
        if (integrity_error != nullptr) {
          integrity_error->type = dump_format::CRCErrorType::SectionCRC;
          integrity_error->message = "Section CRC32 mismatch";
        }
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Section CRC32 verification failed"));
      }
    }

    if (auto result = ValidateSectionStreamConsumed(ifs, actual_file_size); !result) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "unconsumed_file_data")
          .Field("filepath", filepath)
          .Field("expected_file_size", actual_file_size)
          .Field("message", result.error().message())
          .Error();
      if (integrity_error != nullptr) {
        integrity_error->type = dump_format::CRCErrorType::SectionCRC;
        integrity_error->message = result.error().message();
      }
      return result;
    }

    // Validate required sections
    if (!config_found) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "missing_config_section")
          .Field("filepath", filepath)
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "V2 dump missing required Config section"));
    }

    if (auto result = ValidateDumpTableSet(dump_tables, table_contexts); !result) {
      return result;
    }

    if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
      return result;
    }
    if (config_validator) {
      if (auto result = config_validator(loaded_config, header.gtid); !result) {
        return result;
      }
    }

    std::string loaded_gtid = std::move(header.gtid);
    if (auto result = dump_internal::ConvertTextNormalization(pending_table_loads, text_normalization_form,
                                                              restore_limits.memory_budget_bytes, cancelled, filepath);
        !result) {
      return result;
    }
    if (before_install) {
      before_install();
    }
    if (auto result = ApplyPendingTableLoads(pending_table_loads); !result) {
      return result;
    }
    gtid.swap(loaded_gtid);
    config = std::move(loaded_config);
    if (stats != nullptr && statistics_found) {
      *stats = loaded_stats;
    }
    if (table_stats != nullptr) {
      *table_stats = std::move(loaded_table_stats);
    }

    StructuredLog()
        .Event("dump_v2_loaded")
        .Field("filepath", filepath)
        .Field("sections_read", static_cast<uint64_t>(header.section_count))
        .Info();

    return {};

  } catch (const std::exception& e) {
    LogStorageError("read_dump_v2_exception", filepath, e.what());
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
  }
}

// ============================================================================
// Version Dispatch Functions
// ============================================================================

Expected<void, Error> WriteDump(
    const std::string& filepath, const std::string& gtid, const config::Config& config,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    const DumpStatistics* stats, const std::unordered_map<std::string, TableStatistics>* table_stats,
    const DumpTableProgressCallback& table_progress_callback, const RestoreLimits& restore_limits,
    std::string_view source_server_uuid) {
  // Always write in the latest format (V2)
  return WriteDumpV2(filepath, gtid, config, table_contexts, stats, table_stats, table_progress_callback,
                     restore_limits, source_server_uuid);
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
