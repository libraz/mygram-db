/**
 * @file dump_format_v1.cpp
 * @brief Dump file format Version 1 implementation
 */

#include "storage/dump_format_v1.h"

#include "storage/dump_format_v1_internal.h"
#include "utils/binary_io.h"

namespace mygramdb::storage::dump_v1 {

using namespace mygram::utils;

namespace {

// Use shared WriteBinary/ReadBinary from utils/binary_io.h
using internal::ReadString;
using internal::WriteString;
using mygram::utils::ReadBinary;
using mygram::utils::WriteBinary;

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

}  // namespace mygramdb::storage::dump_v1
