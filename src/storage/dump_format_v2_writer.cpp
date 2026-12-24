/**
 * @file dump_format_v2_writer.cpp
 * @brief Saving of dump format Version 2
 */

#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <limits>
#include <sstream>
#include <streambuf>
#include <string>
#include <unordered_map>

#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_format_v2.h"
#include "utils/atomic_file_writer.h"
#include "utils/binary_io.h"
#include "utils/fd_guard.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_v2 {

using namespace mygram::utils;

namespace {

using dump_internal::CheckSaveNotCancelled;
using mygram::utils::WriteBinary;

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
  if (auto result = dump_internal::ValidateRestoreDocumentBudget(staged_memory_bytes + index_memory,
                                                                 doc_header.document_count, budget, "V2");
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

Expected<void, Error> WriteStreamingTableSection(std::ostream& output_stream, int file_descriptor,
                                                 const std::string& table_name, index::Index* index,
                                                 DocumentStore* doc_store,
                                                 const std::unordered_map<std::string, TableStatistics>* table_stats,
                                                 const std::string& temp_filepath, WrittenTableSection& written,
                                                 const DumpCancellationCallback& cancelled) {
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
              if (auto result = CheckSaveNotCancelled(cancelled, temp_filepath); !result) {
                return result;
              }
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
              if (auto result = CheckSaveNotCancelled(cancelled, temp_filepath); !result) {
                return result;
              }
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

  auto section_crc =
      dump_internal::CalculateCRC32RangeFd(file_descriptor, section_start + dump_format::kSectionEnvelopeSize,
                                           counting_streambuf.bytes_written(), cancelled);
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

}  // namespace

// ============================================================================
// WriteDumpV2
// ============================================================================

Expected<void, Error> WriteDumpV2(
    const std::string& filepath, const std::string& gtid, const config::Config& config,
    const std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts,
    const DumpStatistics* stats, const std::unordered_map<std::string, TableStatistics>* table_stats,
    const DumpTableProgressCallback& table_progress_callback, const RestoreLimits& restore_limits,
    std::string_view source_server_uuid, const DumpCancellationCallback& cancelled) {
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
    fd_streambuf.FailWhen(cancelled);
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

      if (auto result = WriteStreamingTableSection(ofs, file_descriptor, table_name, index, doc_store, table_stats,
                                                   temp_filepath, written, cancelled);
          !result) {
        // A write that fails because of the cancellation reports only that it failed.
        if (auto still_wanted = CheckSaveNotCancelled(cancelled, filepath); !still_wanted) {
          return still_wanted;
        }
        LogStorageError("write_table_section", temp_filepath, result.error().message());
        return result;
      }
      if (auto result =
              ValidateTableSectionRestorable(written, staged_memory_bytes, index_memory, table_memory, restore_limits);
          !result) {
        LogStorageError("write_table_section", temp_filepath, result.error().message());
        return result;
      }
      staged_memory_bytes += table_memory;
      ++section_count;
      ++tables_processed;

      StructuredLog().Event("dump_v2_table_saved").Field("table", table_name).Debug();
    }

    ofs.flush();
    if (auto result = CheckSaveNotCancelled(cancelled, filepath); !result) {
      return result;
    }
    if (!ofs.good()) {
      LogStorageError("write_dump_v2", temp_filepath, "Stream error during write");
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

    // Update header: total_file_size, section_count
    if (!dump_internal::WriteBinaryAt(file_descriptor, file_size, kV2HeaderTotalFileSizeOffset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write total_file_size"));
    }
    if (!dump_internal::WriteBinaryAt(file_descriptor, section_count, kV2HeaderSectionCountOffset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write section_count"));
    }

    // Calculate and update file CRC32
    const auto crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
    auto crc_result = dump_internal::CalculateCRC32StreamingFd(file_descriptor, file_size, crc_offset, cancelled);
    if (auto result = CheckSaveNotCancelled(cancelled, filepath); !result) {
      return result;
    }
    if (!crc_result) {
      LogStorageError("calculate_crc32", temp_filepath, crc_result.error().message());
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Write operation failed"));
    }
    uint32_t calculated_crc = crc_result.value();

    if (!dump_internal::WriteBinaryAt(file_descriptor, calculated_crc, kV2HeaderFileCRC32Offset)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpWriteError, "Failed to write file CRC32"));
    }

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

}  // namespace mygramdb::storage::dump_v2
