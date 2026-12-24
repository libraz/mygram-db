/**
 * @file dump_format_v1_reader.cpp
 * @brief Loading of dump format Version 1
 */

#include <array>
#include <cstring>
#include <fstream>
#include <limits>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_load_access.h"
#include "utils/binary_io.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_v1 {

using namespace mygram::utils;

namespace {

using dump_internal::ApplyPendingTableLoads;
using dump_internal::BoundedInputStream;
using dump_internal::CheckNotCancelled;
using dump_internal::LoadPendingDocumentStore;
using dump_internal::LoadPendingIndex;
using dump_internal::PendingTableLoad;
using dump_internal::ValidateDumpTableSet;
using internal::ReadString;
using mygram::utils::ReadBinary;

Expected<uint64_t, Error> BytesRemaining(std::istream& input_stream, uint64_t file_size) {
  const std::streampos position = input_stream.tellg();
  if (position < 0) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to locate V1 section"));
  }
  const uint64_t offset = static_cast<uint64_t>(position);
  if (offset > file_size) {
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "V1 section starts past end of dump file"));
  }
  return file_size - offset;
}

/// Bound a section by the file and dump.restore_max_section_mb.
Expected<void, Error> ValidateEncodedLength(std::istream& input_stream, uint64_t file_size, uint64_t length,
                                            const RestoreLimits& restore_limits, const std::string& section_name) {
  auto remaining = BytesRemaining(input_stream, file_size);
  if (!remaining) {
    return MakeUnexpected(remaining.error());
  }
  if (length > *remaining) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError, section_name + " length exceeds bytes remaining in V1 dump file"));
  }
  if (length > restore_limits.max_section_bytes) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError,
                  section_name + " length exceeds configured restore section limit (dump.restore_max_section_mb)"));
  }
  return {};
}

/// Bound a section whose decoded form is no smaller than its encoding by the memory budget too.
Expected<void, Error> ValidateSectionLength(std::istream& input_stream, uint64_t file_size, uint64_t length,
                                            const RestoreLimits& restore_limits, const std::string& section_name,
                                            uint64_t staged_memory_bytes = 0) {
  if (auto result = ValidateEncodedLength(input_stream, file_size, length, restore_limits, section_name); !result) {
    return result;
  }
  if (staged_memory_bytes > restore_limits.memory_budget_bytes ||
      length > restore_limits.memory_budget_bytes - staged_memory_bytes) {
    return MakeUnexpected(
        MakeError(ErrorCode::kStorageDumpReadError,
                  section_name + " exceeds configured V1 restore memory budget (dump.restore_memory_budget_mb)"));
  }
  return {};
}

}  // namespace

Expected<void, Error> ReadDumpV1(
    const std::string& filepath, std::string& gtid, config::Config& config,
    std::unordered_map<std::string, std::pair<index::Index*, DocumentStore*>>& table_contexts, DumpStatistics* stats,
    std::unordered_map<std::string, TableStatistics>* table_stats, dump_format::IntegrityError* integrity_error,
    const DumpConfigValidationCallback& config_validator, const RestoreLimits& restore_limits,
    const DumpCancellationCallback& cancelled, const DumpInstallCallback& before_install) {
  try {
    if (restore_limits.memory_budget_bytes == 0 || restore_limits.max_section_bytes == 0) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "V1 restore limits must be greater than zero"));
    }
    std::string loaded_gtid;
    config::Config loaded_config;
    DumpStatistics loaded_stats;
    std::unordered_map<std::string, TableStatistics> loaded_table_stats;
    std::ifstream ifs(filepath, std::ios::binary);
    if (!ifs) {
      LogStorageError("open_file", filepath, "Failed to open for reading");
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageDumpReadError, "Failed to open dump file for reading", filepath));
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
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid magic number in dump file", filepath));
    }

    uint32_t version = 0;
    if (!ReadBinary(ifs, version)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to read dump file version", filepath));
    }

    // Version compatibility check
    if (version > dump_format::kMaxSupportedVersion) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "version_too_new")
          .Field("filepath", filepath)
          .Field("version", static_cast<uint64_t>(version))
          .Field("max_supported", static_cast<uint64_t>(dump_format::kMaxSupportedVersion))
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch, "Dump file version too new", filepath));
    }
    if (version < dump_format::kMinSupportedVersion) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "version_too_old")
          .Field("filepath", filepath)
          .Field("version", static_cast<uint64_t>(version))
          .Field("min_supported", static_cast<uint64_t>(dump_format::kMinSupportedVersion))
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch, "Dump file version too old", filepath));
    }

    // Currently only V1 is implemented
    if (version != static_cast<uint32_t>(dump_format::FormatVersion::V1)) {
      StructuredLog()
          .Event("storage_validation_error")
          .Field("type", "version_not_implemented")
          .Field("filepath", filepath)
          .Field("version", static_cast<uint64_t>(version))
          .Error();
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageVersionMismatch, "Dump file version not implemented", filepath));
    }

    // Read V1 header
    HeaderV1 header;
    if (auto result = ReadHeaderV1(ifs, header); !result) {
      LogStorageError("read_header", filepath, result.error().message());
      return result;
    }
    if (auto result = ValidateHeaderIntegrityFields(header); !result) {
      LogStorageError("validate_header_v1", filepath, result.error().message());
      if (integrity_error != nullptr) {
        integrity_error->type = dump_format::CRCErrorType::FileCRC;
        integrity_error->message = result.error().message();
      }
      return result;
    }
    loaded_gtid = header.gtid;

    uint64_t actual_file_size = 0;
    {
      std::streampos saved_pos = ifs.tellg();
      ifs.seekg(0, std::ios::end);
      const std::streampos end_pos = ifs.tellg();
      if (end_pos < 0) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Failed to determine V1 dump file size"));
      }
      actual_file_size = static_cast<uint64_t>(end_pos);
      ifs.seekg(saved_pos);  // Restore position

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

    // V1 dumps always carry a file CRC. Zero is a valid checksum value, not
    // an "absent" sentinel.
    // Use streaming CRC to avoid loading entire file into memory (prevents OOM for large files)
    {
      // Save current position
      std::streampos current_pos = ifs.tellg();

      // Get file size
      ifs.seekg(0, std::ios::end);
      auto file_size = static_cast<uint64_t>(ifs.tellg());

      // CRC field offset defined by kHeaderFileCRC32Offset
      const size_t crc_offset = static_cast<size_t>(kHeaderFileCRC32Offset);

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

      StructuredLog().Event("dump_crc_verified").Field("crc32", static_cast<uint64_t>(calculated_crc)).Debug();

      // Restore file position
      ifs.seekg(current_pos);
    }

    // Read config section
    uint32_t config_len = 0;
    if (!ReadBinary(ifs, config_len)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }
    if (config_len > kMaxConfigSectionLength) {
      LogStorageError("read_config_section", filepath, "Config section too large: " + std::to_string(config_len));
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Config section too large"));
    }
    if (auto result = ValidateSectionLength(ifs, actual_file_size, config_len, restore_limits, "Config section");
        !result) {
      return result;
    }
    BoundedInputStream config_stream(ifs, config_len);
    if (auto result = DeserializeConfig(config_stream, loaded_config); !result) {
      LogStorageError("deserialize_config", filepath, result.error().message());
      return result;
    }
    uint32_t text_normalization_form = kUnrecordedTextNormalizationForm;
    if ((header.flags & dump_format::flags_v1::kHasCompatibilityMetadata) != 0U) {
      if (auto result =
              DeserializeCompatibilityMetadata(config_stream, loaded_config, nullptr, &text_normalization_form);
          !result) {
        LogStorageError("deserialize_compatibility_metadata", filepath, result.error().message());
        return result;
      }
    }
    if (config_stream.Remaining() != 0) {
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageDumpReadError, "Config section contains trailing or malformed data"));
    }
    // Read statistics section
    uint32_t stats_len = 0;
    if (!ReadBinary(ifs, stats_len)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }
    if (stats_len > kMaxStatsSectionLength) {
      LogStorageError("read_stats_section", filepath, "Statistics section too large: " + std::to_string(stats_len));
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Statistics section exceeds maximum size"));
    }
    if (auto result = ValidateSectionLength(ifs, actual_file_size, stats_len, restore_limits, "Statistics section");
        !result) {
      return result;
    }
    if (stats_len > 0) {
      BoundedInputStream stats_stream(ifs, stats_len);
      if (stats != nullptr) {
        if (auto result = DeserializeStatistics(stats_stream, loaded_stats); !result) {
          LogStorageError("deserialize_statistics", filepath, result.error().message());
          return result;
        }
      } else if (!stats_stream.Drain()) {
        LogStorageError("skip_stats_section", filepath, "Statistics section is truncated");
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
      }
      if (stats_stream.Remaining() != 0) {
        LogStorageError("deserialize_statistics", filepath, "Statistics section contains trailing bytes");
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError, "Statistics section contains trailing or malformed data"));
      }
    }

    // Read table data section
    uint32_t table_count = 0;
    if (!ReadBinary(ifs, table_count)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
    }

    std::unordered_set<std::string> dump_tables;
    std::vector<PendingTableLoad> pending_table_loads;
    uint64_t staged_memory_bytes = 0;

    for (uint32_t i = 0; i < table_count; ++i) {
      if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
        return result;
      }
      std::string table_name;
      if (!ReadString(ifs, table_name, kMaxIdentifierLength)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
      }
      dump_tables.insert(table_name);

      // Read table statistics
      uint32_t table_stats_len = 0;
      if (!ReadBinary(ifs, table_stats_len)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
      }
      if (table_stats_len > kMaxStatsSectionLength) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError, "Table statistics section exceeds maximum size"));
      }
      if (auto result = ValidateSectionLength(ifs, actual_file_size, table_stats_len, restore_limits,
                                              "Table statistics section", staged_memory_bytes);
          !result) {
        return result;
      }
      if (table_stats_len > 0) {
        BoundedInputStream table_stats_stream(ifs, table_stats_len);
        if (table_stats != nullptr) {
          TableStatistics table_stat;
          if (auto result = DeserializeTableStatistics(table_stats_stream, table_stat); !result) {
            StructuredLog()
                .Event("storage_error")
                .Field("operation", "deserialize_table_statistics")
                .Field("filepath", filepath)
                .Field("table", table_name)
                .Field("error", result.error().message())
                .Error();
            return result;
          }
          loaded_table_stats.emplace(table_name, std::move(table_stat));
        } else if (!table_stats_stream.Drain()) {
          LogStorageError("skip_table_stats_section", filepath, "Table statistics section is truncated");
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
        }
        if (table_stats_stream.Remaining() != 0) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError,
                                          "Table statistics section contains trailing or malformed data"));
        }
      }

      // Check if table context exists
      if (table_contexts.count(table_name) == 0) {
        StructuredLog()
            .Event("storage_warning")
            .Field("type", "table_not_found")
            .Field("operation", "load_dump")
            .Field("filepath", filepath)
            .Field("table", table_name)
            .Warn();
        // Skip index and document data
        uint64_t index_len = 0;
        if (!ReadBinary(ifs, index_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
        }
        if (auto result = ValidateSectionLength(ifs, actual_file_size, index_len, restore_limits, "Index data",
                                                staged_memory_bytes);
            !result) {
          return result;
        }
        BoundedInputStream index_stream(ifs, index_len);
        if (!index_stream.Drain()) {
          LogStorageError("skip_index_section", filepath, "Index section is truncated");
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
        }

        uint64_t doc_len = 0;
        if (!ReadBinary(ifs, doc_len)) {
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
        }
        if (auto result = ValidateSectionLength(ifs, actual_file_size, doc_len, restore_limits, "Document data",
                                                staged_memory_bytes);
            !result) {
          return result;
        }
        BoundedInputStream doc_stream(ifs, doc_len);
        if (!doc_stream.Drain()) {
          LogStorageError("skip_document_section", filepath, "Document section is truncated");
          return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
        }
        continue;
      }

      auto& ctx_pair = table_contexts[table_name];
      PendingTableLoad pending;
      pending.table_name = table_name;
      pending.index = ctx_pair.first;
      pending.doc_store = ctx_pair.second;
      if (pending.index == nullptr || pending.doc_store == nullptr) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError, "Null index or doc_store for table: " + table_name));
      }

      // Read index data
      uint64_t index_len = 0;
      if (!ReadBinary(ifs, index_len)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
      }
      if (index_len == 0) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid index length"));
      }
      if (auto result = ValidateSectionLength(ifs, actual_file_size, index_len, restore_limits, "Index data",
                                              staged_memory_bytes);
          !result) {
        return result;
      }
      if (auto result = dump_internal::ValidateRestoreMaterializationBudget(
              staged_memory_bytes, index_len, restore_limits.memory_budget_bytes, "Index data", "V1",
              dump_internal::kIndexMaterializationFactor);
          !result) {
        return result;
      }
      {
        BoundedInputStream index_stream(ifs, index_len);
        if (auto result = LoadPendingIndex(pending, index_stream); !result) {
          return result;
        }
      }
      const uint64_t index_memory = pending.loaded_index->MemoryUsage();
      if (staged_memory_bytes > restore_limits.memory_budget_bytes ||
          index_memory > restore_limits.memory_budget_bytes - staged_memory_bytes) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError,
                      "Loaded index exceeds configured V1 restore memory budget (dump.restore_memory_budget_mb)"));
      }

      if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
        return result;
      }

      // Read document store data
      uint64_t doc_len = 0;
      if (!ReadBinary(ifs, doc_len)) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
      }
      if (doc_len == 0) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Invalid document data length"));
      }
      if (auto result = ValidateEncodedLength(ifs, actual_file_size, doc_len, restore_limits, "Document data");
          !result) {
        return result;
      }
      {
        BoundedInputStream doc_stream(ifs, doc_len);
        dump_internal::DocumentSectionHeader doc_header;
        if (auto result = dump_internal::ReadDocumentSectionHeader(doc_stream, doc_len, doc_header); !result) {
          return result;
        }
        if (auto result = dump_internal::ValidateRestoreDocumentBudget(staged_memory_bytes + index_memory,
                                                                       doc_header.document_count,
                                                                       restore_limits.memory_budget_bytes, "V1");
            !result) {
          return result;
        }
        dump_internal::PrefixedInputStream replayed_doc_stream(std::move(doc_header.consumed_prefix), doc_stream);
        if (auto result = LoadPendingDocumentStore(
                pending, replayed_doc_stream, restore_limits.memory_budget_bytes - staged_memory_bytes - index_memory);
            !result) {
          return result;
        }
        if (doc_stream.Remaining() != 0) {
          return MakeUnexpected(
              MakeError(ErrorCode::kStorageDumpReadError, "DocumentStore decoder did not consume its bounded payload"));
        }
      }
      const uint64_t doc_memory = pending.loaded_doc_store->MemoryUsage();
      if (index_memory > std::numeric_limits<uint64_t>::max() - doc_memory) {
        return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Loaded table memory size overflow"));
      }
      const uint64_t table_memory = index_memory + doc_memory;
      if (staged_memory_bytes > restore_limits.memory_budget_bytes ||
          table_memory > restore_limits.memory_budget_bytes - staged_memory_bytes) {
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageDumpReadError,
                      "Loaded tables exceed configured V1 restore memory budget (dump.restore_memory_budget_mb)"));
      }

      staged_memory_bytes += table_memory;
      pending_table_loads.push_back(std::move(pending));
    }

    if (auto result = ValidateDumpTableSet(dump_tables, table_contexts); !result) {
      return result;
    }

    if (auto result = CheckNotCancelled(cancelled, filepath); !result) {
      return result;
    }
    if (config_validator) {
      if (auto result = config_validator(loaded_config, loaded_gtid); !result) {
        return result;
      }
    }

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

    config = std::move(loaded_config);
    if (stats != nullptr && stats_len > 0) {
      *stats = loaded_stats;
    }
    if (table_stats != nullptr) {
      *table_stats = std::move(loaded_table_stats);
    }
    gtid = std::move(loaded_gtid);
    return {};

  } catch (const std::exception& e) {
    LogStorageError("read_dump_exception", filepath, e.what());
    return MakeUnexpected(MakeError(ErrorCode::kStorageDumpReadError, "Read operation failed"));
  }
}

}  // namespace mygramdb::storage::dump_v1
