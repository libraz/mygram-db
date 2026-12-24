/**
 * @file dump_format_v2_reader.cpp
 * @brief Loading of dump format Version 2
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
#include "storage/dump_format_v2.h"
#include "storage/dump_format_v2_internal.h"
#include "storage/dump_load_access.h"
#include "utils/binary_io.h"
#include "utils/structured_log.h"

namespace mygramdb::storage::dump_v2 {

using namespace mygram::utils;
using dump_internal::ApplyPendingTableLoads;
using dump_internal::BoundedInputStream;
using dump_internal::CheckNotCancelled;
using dump_internal::LoadPendingDocumentStore;
using dump_internal::LoadPendingIndex;
using dump_internal::PendingTableLoad;
using dump_internal::ValidateDumpTableSet;
using dump_internal::ValidateHeaderIntegrityFields;
using dump_internal::ValidateSectionStreamConsumed;
using mygram::utils::ReadBinary;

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
      // A table's memory is checked as its index and documents are decoded: its
      // encoding repeats filter-column names the store holds once.
      if (envelope.type != dump_format::SectionType::kTableData &&
          envelope.data_length > restore_limits.memory_budget_bytes) {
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
            if (auto result = dump_internal::ValidateRestoreDocumentBudget(staged_memory_bytes + index_memory,
                                                                           doc_header.document_count,
                                                                           restore_limits.memory_budget_bytes, "V2");
                !result) {
              return result;
            }
            dump_internal::PrefixedInputStream replayed_doc_stream(std::move(doc_header.consumed_prefix), doc_stream);
            if (auto result =
                    LoadPendingDocumentStore(pending, replayed_doc_stream,
                                             restore_limits.memory_budget_bytes - staged_memory_bytes - index_memory);
                !result)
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

}  // namespace mygramdb::storage::dump_v2
