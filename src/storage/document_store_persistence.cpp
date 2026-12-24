/**
 * @file document_store_persistence.cpp
 * @brief Document store persistence (SaveToFile, LoadFromFile, SaveToStream, LoadFromStream)
 */

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <optional>
#include <variant>

#include "server/log_field_names.h"
#include "storage/document_field_validation.h"
#include "storage/document_store.h"
#include "storage/document_store_internal.h"
#include "storage/dump_format_internal.h"
#include "storage/dump_format_limits.h"
#include "storage/filter_index.h"
#include "utils/atomic_file_writer.h"
#include "utils/binary_io.h"
#include "utils/constants.h"
#include "utils/structured_log.h"

namespace mygramdb::storage {

using internal::kTypeIndexBool;
using internal::kTypeIndexDouble;
using internal::kTypeIndexInt16;
using internal::kTypeIndexInt32;
using internal::kTypeIndexInt64;
using internal::kTypeIndexInt8;
using internal::kTypeIndexMonostate;
using internal::kTypeIndexString;
using internal::kTypeIndexTimeValue;
using internal::kTypeIndexUInt16;
using internal::kTypeIndexUInt32;
using internal::kTypeIndexUInt64;
using internal::kTypeIndexUInt8;
using internal::ReadBinary;
using internal::WriteBinary;
using mygram::utils::ErrorCode;

namespace {

// Use shared byte unit constants from utils/constants.h
using mygram::constants::kBytesPerMegabyte;

// Validation constants for deserialization bounds checking
using dump_format_limits::docstore::kMaxDocumentCount;
using dump_format_limits::docstore::kMaxFilterCount;
using dump_format_limits::docstore::kMaxFilterNameLength;
using dump_format_limits::docstore::kMaxFilterStringLength;
using dump_format_limits::docstore::kMaxGtidLength;
using dump_format_limits::docstore::kMaxNormalizedTextLength;
using dump_format_limits::docstore::kMaxOriginalTextLength;
using dump_format_limits::docstore::kMaxPrimaryKeyLength;

// Longest primary key quoted verbatim in a serialization error.
constexpr size_t kMaxQuotedPrimaryKeyLength = 64;

}  // namespace

Expected<void, Error> DocumentStore::ValidateSerializableLocked(const std::string& replication_gtid) const {
  // Names the document by DocID; the primary key is quoted only while short.
  auto refuse = [](const std::string& field, uint64_t length, uint64_t limit, std::optional<DocId> doc_id,
                   const std::string& primary_key) {
    std::string message = field + " length " + std::to_string(length) + " exceeds maximum allowed " +
                          std::to_string(limit) + ", so the document store could not be loaded back";
    if (doc_id.has_value()) {
      message += " (document " + std::to_string(*doc_id);
      if (primary_key.size() <= kMaxQuotedPrimaryKeyLength) {
        message += ", primary key '" + primary_key + "'";
      }
      message += ")";
    }
    return MakeUnexpected(MakeError(ErrorCode::kStorageWriteError, message));
  };

  if (replication_gtid.size() > kMaxGtidLength) {
    return refuse("GTID", replication_gtid.size(), kMaxGtidLength, std::nullopt, "");
  }
  if (doc_id_to_pk_.size() > kMaxDocumentCount) {
    return refuse("Document count", doc_id_to_pk_.size(), kMaxDocumentCount, std::nullopt, "");
  }
  for (const auto& [doc_id, primary_key] : doc_id_to_pk_) {
    if (!IsDocumentFieldLengthValid(primary_key.size(), kMaxPrimaryKeyLength)) {
      return refuse("Primary key", primary_key.size(), kMaxPrimaryKeyLength, doc_id, primary_key);
    }
    if (auto filter_it = doc_filters_.find(doc_id); filter_it != doc_filters_.end()) {
      if (!IsDocumentFieldLengthValid(filter_it->second.entries.size(), kMaxFilterCount)) {
        return refuse("Filter count", filter_it->second.entries.size(), kMaxFilterCount, doc_id, primary_key);
      }
      for (const auto& [column_id, value] : filter_it->second.entries) {
        const std::string& name = filter_column_names_[column_id];
        if (!IsDocumentFieldLengthValid(name.size(), kMaxFilterNameLength)) {
          return refuse("Filter name", name.size(), kMaxFilterNameLength, doc_id, primary_key);
        }
        if (const auto* string_value = std::get_if<std::string>(&value);
            string_value != nullptr && !IsDocumentFieldLengthValid(string_value->size(), kMaxFilterStringLength)) {
          return refuse("Filter string '" + name + "'", string_value->size(), kMaxFilterStringLength, doc_id,
                        primary_key);
        }
      }
    }
    if (auto text_it = doc_texts_.find(doc_id);
        text_it != doc_texts_.end() && !IsDocumentFieldLengthValid(text_it->second.size(), kMaxNormalizedTextLength)) {
      return refuse("Normalized text", text_it->second.size(), kMaxNormalizedTextLength, doc_id, primary_key);
    }
    if (auto original_it = original_texts_.find(doc_id);
        original_it != original_texts_.end() &&
        !IsDocumentFieldLengthValid(original_it->second.size(), kMaxOriginalTextLength)) {
      return refuse("Original text", original_it->second.size(), kMaxOriginalTextLength, doc_id, primary_key);
    }
  }
  return {};
}

Expected<void, Error> DocumentStore::SerializeDocuments(std::ostream& out, const std::string& replication_gtid) const {
  // File format:
  // [4 bytes: magic "MGDS"] [4 bytes: version] [4 bytes: next_doc_id]
  // [4 bytes: gtid_length] [gtid_length bytes: GTID string]
  // [8 bytes: doc_count] [doc_id -> pk mappings...]
  // [filters...]
  // v2+: [4 bytes: normalized_text_length] [normalized_text_length bytes: text]
  // v3+: [4 bytes: original_text_length] [original_text_length bytes: text]
  const auto stream_error = [] {
    return MakeUnexpected(MakeError(ErrorCode::kStorageWriteError, "Stream error while serializing documents"));
  };

  std::shared_lock lock(mutex_);

  // Every field DeserializeDocuments bounds is checked before the first byte,
  // so a store that serializes is one that loads back.
  if (auto valid = ValidateSerializableLocked(replication_gtid); !valid) {
    return valid;
  }
  if (next_doc_id_ == 0) {
    mygram::utils::StructuredLog()
        .Event("document_ids_exhausted")
        .Field("operation", "save")
        .Field("documents", static_cast<uint64_t>(doc_id_to_pk_.size()))
        .Field("hint", "no document can be added to this table, nor after loading this dump; SYNC assigns new IDs")
        .Warn();
  }

  // Write magic number
  out.write("MGDS", 4);

  // Write version (v3 adds original_texts_ serialization)
  uint32_t version = 3;
  WriteBinary(out, version);

  // Write GTID (for replication position)
  auto gtid_len = static_cast<uint32_t>(replication_gtid.size());
  {
    // Write next_doc_id
    auto next_id = static_cast<uint32_t>(next_doc_id_);
    WriteBinary(out, next_id);

    WriteBinary(out, gtid_len);
    if (gtid_len > 0) {
      out.write(replication_gtid.data(), static_cast<std::streamsize>(gtid_len));
    }

    // Check stream after writing header section
    if (!out.good())
      return stream_error();

    // Write document count
    auto doc_count = static_cast<uint64_t>(doc_id_to_pk_.size());
    WriteBinary(out, doc_count);

    // Write doc_id -> pk mappings
    for (const auto& [doc_id, primary_key_str] : doc_id_to_pk_) {
      // Write doc_id
      auto doc_id_value = static_cast<uint32_t>(doc_id);
      WriteBinary(out, doc_id_value);

      // Write pk length and pk
      auto pk_len = static_cast<uint32_t>(primary_key_str.size());
      WriteBinary(out, pk_len);
      out.write(primary_key_str.data(), static_cast<std::streamsize>(pk_len));

      // Write filters for this document
      auto filter_it = doc_filters_.find(doc_id);
      uint32_t filter_count = 0;
      if (filter_it != doc_filters_.end()) {
        filter_count = static_cast<uint32_t>(filter_it->second.entries.size());
      }
      WriteBinary(out, filter_count);

      if (filter_count > 0) {
        // Column names live in the store's interned table, so the dump format
        // is unchanged: each entry still writes its own name.
        for (const auto& [column_id, value] : filter_it->second.entries) {
          const std::string& name = filter_column_names_[column_id];
          auto name_len = static_cast<uint32_t>(name.size());
          WriteBinary(out, name_len);
          out.write(name.data(), static_cast<std::streamsize>(name_len));

          // Write filter type and value
          auto type_idx = static_cast<uint8_t>(value.index());
          WriteBinary(out, type_idx);

          std::visit(
              [&out](const auto& filter_value) {
                using T = std::decay_t<decltype(filter_value)>;
                if constexpr (std::is_same_v<T, std::monostate>) {
                  // std::monostate (NULL) has no data to write
                } else if constexpr (std::is_same_v<T, std::string>) {
                  auto str_len = static_cast<uint32_t>(filter_value.size());
                  WriteBinary(out, str_len);
                  out.write(filter_value.data(), static_cast<std::streamsize>(str_len));
                } else if constexpr (std::is_same_v<T, TimeValue>) {
                  WriteBinary(out, filter_value.seconds);
                } else {
                  WriteBinary(out, filter_value);
                }
              },
              value);
        }
      }

      // Write normalized text (v2+)
      auto text_it = doc_texts_.find(doc_id);
      if (text_it != doc_texts_.end()) {
        auto text_len = static_cast<uint32_t>(text_it->second.size());
        WriteBinary(out, text_len);
        out.write(text_it->second.data(), static_cast<std::streamsize>(text_len));
      } else {
        uint32_t text_len = 0;
        WriteBinary(out, text_len);
      }

      auto original_it = original_texts_.find(doc_id);
      if (original_it != original_texts_.end()) {
        auto text_len = static_cast<uint32_t>(original_it->second.size());
        WriteBinary(out, text_len);
        out.write(original_it->second.data(), static_cast<std::streamsize>(text_len));
      } else {
        uint32_t text_len = 0;
        WriteBinary(out, text_len);
      }

      // Periodic check to detect write failures early (e.g., disk full)
      if (!out.good())
        return stream_error();
    }
  }

  if (!out.good()) {
    return stream_error();
  }
  return {};
}

Expected<void, Error> DocumentStore::DeserializeDocuments(std::istream& in, std::string* replication_gtid,
                                                          const std::string& context, uint64_t memory_budget_bytes) {
  // Read and verify magic number
  std::array<char, 4> magic{};
  in.read(magic.data(), magic.size());
  if (std::memcmp(magic.data(), "MGDS", 4) != 0) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                    "Invalid document store file format (bad magic number)", context));
  }

  // Read version
  uint32_t version = 0;
  if (!ReadBinary(in, version)) {
    return MakeUnexpected(
        MakeError(mygram::utils::ErrorCode::kStorageReadError, "Failed to read document store version", context));
  }
  if (version < 1 || version > 3) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                    "Unsupported document store file version: " + std::to_string(version), context));
  }

  // Read next_doc_id (will be set later under lock)
  uint32_t next_id = 0;
  if (!ReadBinary(in, next_id)) {
    return MakeUnexpected(
        MakeError(mygram::utils::ErrorCode::kStorageReadError, "Failed to read next_doc_id from snapshot", context));
  }

  // Read GTID (for replication position)
  uint32_t gtid_len = 0;
  if (!ReadBinary(in, gtid_len)) {
    return MakeUnexpected(
        MakeError(mygram::utils::ErrorCode::kStorageReadError, "Failed to read GTID length from snapshot", context));
  }
  if (gtid_len > kMaxGtidLength) {
    return MakeUnexpected(MakeError(
        mygram::utils::ErrorCode::kStorageCorrupted,
        "GTID length " + std::to_string(gtid_len) + " exceeds maximum allowed " + std::to_string(kMaxGtidLength),
        context));
  }
  std::string loaded_gtid(gtid_len, '\0');
  if (gtid_len > 0) {
    in.read(loaded_gtid.data(), static_cast<std::streamsize>(gtid_len));
    if (in.gcount() != static_cast<std::streamsize>(gtid_len)) {
      return MakeUnexpected(
          MakeError(mygram::utils::ErrorCode::kStorageReadError, "Failed to read GTID data from snapshot", context));
    }
  }

  // Read document count
  uint64_t doc_count = 0;
  if (!ReadBinary(in, doc_count)) {
    return MakeUnexpected(
        MakeError(mygram::utils::ErrorCode::kStorageReadError, "Failed to read document count from snapshot", context));
  }
  if (doc_count > kMaxDocumentCount) {
    return MakeUnexpected(MakeError(
        mygram::utils::ErrorCode::kStorageCorrupted,
        "Document count " + std::to_string(doc_count) + " exceeds maximum allowed " + std::to_string(kMaxDocumentCount),
        context));
  }

  // Load into new maps to minimize lock time
  absl::flat_hash_map<DocId, std::string> new_doc_id_to_pk;
  absl::flat_hash_map<std::string, DocId, mygram::utils::TransparentStringHash, mygram::utils::TransparentStringEqual>
      new_pk_to_doc_id;
  absl::flat_hash_map<DocId, DocumentFilterValues> new_doc_filters;
  absl::flat_hash_map<DocId, std::string> new_doc_texts;
  absl::flat_hash_map<DocId, std::string> new_original_texts;
  DocId max_loaded_doc_id = 0;

  // Everything is staged in this store before the live one is touched. Filter
  // columns are interned as they are read, so a name is held once throughout.
  DocumentStore loaded_store;
  auto loaded_lock = loaded_store.LockForWrite();

  // Lower bound of what MemoryUsage() will report for the documents read so far.
  uint64_t resident_floor = dump_internal::EstimateDocumentSectionResidentFloor(doc_count);

  // Reserve capacity to avoid rehashing during bulk insertion
  // Do not trust doc_count enough to reserve all of it up front: a tiny
  // truncated stream can otherwise request billions of buckets before the
  // first document boundary is validated.
  constexpr uint64_t kMaxInitialReserve = 65536;
  const size_t initial_reserve = static_cast<size_t>(std::min(doc_count, kMaxInitialReserve));
  new_doc_id_to_pk.reserve(initial_reserve);
  new_pk_to_doc_id.reserve(initial_reserve);
  new_doc_filters.reserve(initial_reserve);
  new_doc_texts.reserve(initial_reserve);
  new_original_texts.reserve(initial_reserve);

  // Read doc_id -> pk mappings and filters
  for (uint64_t i = 0; i < doc_count; ++i) {
    // Read doc_id
    uint32_t doc_id_value = 0;
    if (!ReadBinary(in, doc_id_value)) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                      "Failed to read doc_id for document " + std::to_string(i), context));
    }
    auto doc_id = static_cast<DocId>(doc_id_value);
    if (doc_id == 0) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Document " + std::to_string(i) + " uses the reserved doc_id 0", context));
    }
    if (doc_id > max_loaded_doc_id) {
      max_loaded_doc_id = doc_id;
    }

    // Read pk length and pk
    uint32_t pk_len = 0;
    if (!ReadBinary(in, pk_len)) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                      "Failed to read primary key length for doc_id " + std::to_string(doc_id),
                                      context));
    }
    if (pk_len > kMaxPrimaryKeyLength) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Primary key length " + std::to_string(pk_len) + " exceeds maximum allowed " +
                                          std::to_string(kMaxPrimaryKeyLength),
                                      context));
    }

    std::string primary_key_str(pk_len, '\0');
    in.read(primary_key_str.data(), static_cast<std::streamsize>(pk_len));
    if (in.gcount() != static_cast<std::streamsize>(pk_len)) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Failed to read primary key data at document " + std::to_string(i), context));
    }

    // Copied before the inserts: a copy that throws inside a slot leaves the table unusable
    std::string lookup_key(primary_key_str);
    if (!new_doc_id_to_pk.emplace(doc_id, std::move(primary_key_str)).second) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Duplicate document ID " + std::to_string(doc_id) + " in snapshot", context));
    }
    if (!new_pk_to_doc_id.emplace(std::move(lookup_key), doc_id).second) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Duplicate primary key in snapshot at document " + std::to_string(i), context));
    }

    resident_floor += 2 * static_cast<uint64_t>(pk_len);  // held by both key maps

    // Read filters
    uint32_t filter_count = 0;
    if (!ReadBinary(in, filter_count)) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                      "Failed to read filter count for doc_id " + std::to_string(doc_id), context));
    }
    if (filter_count > kMaxFilterCount) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Filter count " + std::to_string(filter_count) + " exceeds maximum allowed " +
                                          std::to_string(kMaxFilterCount),
                                      context));
    }

    if (filter_count > 0) {
      DocumentFilterValues filters;
      filters.entries.reserve(filter_count);

      for (uint32_t j = 0; j < filter_count; ++j) {
        // Read filter name
        uint32_t name_len = 0;
        if (!ReadBinary(in, name_len)) {
          return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                          "Failed to read filter name length for doc_id " + std::to_string(doc_id),
                                          context));
        }
        if (name_len > kMaxFilterNameLength) {
          return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                          "Filter name length " + std::to_string(name_len) +
                                              " exceeds maximum allowed " + std::to_string(kMaxFilterNameLength),
                                          context));
        }

        std::string name(name_len, '\0');
        in.read(name.data(), static_cast<std::streamsize>(name_len));
        if (in.gcount() != static_cast<std::streamsize>(name_len)) {
          return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                          "Failed to read filter name data at document " + std::to_string(i), context));
        }

        // Read filter type
        uint8_t type_idx = 0;
        if (!ReadBinary(in, type_idx)) {
          return MakeUnexpected(
              MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read filter type", context));
        }

        // Read filter value based on type
        FilterValue value;
        switch (type_idx) {
          case kTypeIndexMonostate: {  // std::monostate (NULL)
            value = std::monostate{};
            break;
          }
          case kTypeIndexBool: {  // bool
            bool bool_value = false;
            if (!ReadBinary(in, bool_value)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read bool filter value", context));
            }
            value = bool_value;
            break;
          }
          case kTypeIndexInt8: {  // int8_t
            int8_t int8_value = 0;
            if (!ReadBinary(in, int8_value)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read int8 filter value", context));
            }
            value = int8_value;
            break;
          }
          case kTypeIndexUInt8: {  // uint8_t
            uint8_t uint8_value = 0;
            if (!ReadBinary(in, uint8_value)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read uint8 filter value", context));
            }
            value = uint8_value;
            break;
          }
          case kTypeIndexInt16: {  // int16_t
            int16_t int16_value = 0;
            if (!ReadBinary(in, int16_value)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read int16 filter value", context));
            }
            value = int16_value;
            break;
          }
          case kTypeIndexUInt16: {  // uint16_t
            uint16_t uint16_value = 0;
            if (!ReadBinary(in, uint16_value)) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Failed to read uint16 filter value", context));
            }
            value = uint16_value;
            break;
          }
          case kTypeIndexInt32: {  // int32_t
            int32_t int32_value = 0;
            if (!ReadBinary(in, int32_value)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read int32 filter value", context));
            }
            value = int32_value;
            break;
          }
          case kTypeIndexUInt32: {  // uint32_t
            uint32_t uint32_value = 0;
            if (!ReadBinary(in, uint32_value)) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Failed to read uint32 filter value", context));
            }
            value = uint32_value;
            break;
          }
          case kTypeIndexInt64: {  // int64_t
            int64_t int64_value = 0;
            if (!ReadBinary(in, int64_value)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read int64 filter value", context));
            }
            value = int64_value;
            break;
          }
          case kTypeIndexUInt64: {  // uint64_t
            uint64_t uint64_value = 0;
            if (!ReadBinary(in, uint64_value)) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Failed to read uint64 filter value", context));
            }
            value = uint64_value;
            break;
          }
          case kTypeIndexTimeValue: {  // TimeValue
            TimeValue time_value{};
            if (!ReadBinary(in, time_value.seconds)) {
              return MakeUnexpected(
                  MakeError(mygram::utils::ErrorCode::kStorageCorrupted, "Failed to read time filter value", context));
            }
            value = time_value;
            break;
          }
          case kTypeIndexString: {  // std::string
            uint32_t str_len = 0;
            if (!ReadBinary(in, str_len)) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Failed to read string filter length", context));
            }
            if (str_len > kMaxFilterStringLength) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Filter string length " + std::to_string(str_len) +
                                                  " exceeds maximum allowed " + std::to_string(kMaxFilterStringLength),
                                              context));
            }
            std::string string_value(str_len, '\0');
            in.read(string_value.data(), static_cast<std::streamsize>(str_len));
            if (in.gcount() != static_cast<std::streamsize>(str_len)) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Failed to read filter string data at document " + std::to_string(i),
                                              context));
            }
            value = string_value;
            resident_floor += str_len;
            break;
          }
          case kTypeIndexDouble: {  // double
            double double_value = NAN;
            if (!ReadBinary(in, double_value)) {
              return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                              "Failed to read double filter value", context));
            }
            value = double_value;
            break;
          }
          default:
            return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                            "Unknown filter type index: " + std::to_string(type_idx), context));
        }

        const size_t known_columns = loaded_store.filter_column_names_.size();
        filters.entries.emplace_back(loaded_store.InternFilterColumnLocked(name), std::move(value));
        if (loaded_store.filter_column_names_.size() != known_columns) {
          resident_floor += 2 * static_cast<uint64_t>(name_len);  // held by the name table and its lookup map
        }
      }
      std::sort(filters.entries.begin(), filters.entries.end(),
                [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
      const auto duplicate =
          std::adjacent_find(filters.entries.begin(), filters.entries.end(),
                             [](const auto& lhs, const auto& rhs) { return lhs.first == rhs.first; });
      if (duplicate != filters.entries.end()) {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                        "Duplicate filter name '" +
                                            loaded_store.filter_column_names_[duplicate->first] + "' for doc_id " +
                                            std::to_string(doc_id),
                                        context));
      }
      resident_floor += filters.entries.size() * sizeof(filters.entries.front());

      new_doc_filters.emplace(doc_id, std::move(filters));
    }

    // Read normalized text (v2+)
    if (version >= 2) {
      uint32_t text_len = 0;
      if (!ReadBinary(in, text_len)) {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                        "Failed to read normalized text length for doc_id " + std::to_string(doc_id),
                                        context));
      }
      if (text_len > kMaxNormalizedTextLength) {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                        "Normalized text length " + std::to_string(text_len) +
                                            " exceeds maximum allowed " + std::to_string(kMaxNormalizedTextLength),
                                        context));
      }
      if (text_len > 0) {
        std::string text(text_len, '\0');
        in.read(text.data(), static_cast<std::streamsize>(text_len));
        if (in.gcount() != static_cast<std::streamsize>(text_len)) {
          return MakeUnexpected(
              MakeError(mygram::utils::ErrorCode::kStorageReadError,
                        "Stream error while reading normalized text for doc_id " + std::to_string(doc_id), context));
        }
        new_doc_texts.emplace(doc_id, std::move(text));
        resident_floor += text_len;
      }
    }
    if (version >= 3) {
      uint32_t text_len = 0;
      if (!ReadBinary(in, text_len)) {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                        "Failed to read original text length for doc_id " + std::to_string(doc_id),
                                        context));
      }
      if (text_len > kMaxOriginalTextLength) {
        return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                        "Original text length " + std::to_string(text_len) +
                                            " exceeds maximum allowed " + std::to_string(kMaxOriginalTextLength),
                                        context));
      }
      if (text_len > 0) {
        std::string text(text_len, '\0');
        in.read(text.data(), static_cast<std::streamsize>(text_len));
        if (in.gcount() != static_cast<std::streamsize>(text_len)) {
          return MakeUnexpected(
              MakeError(mygram::utils::ErrorCode::kStorageReadError,
                        "Stream error while reading original text for doc_id " + std::to_string(doc_id), context));
        }
        new_original_texts.emplace(doc_id, std::move(text));
        resident_floor += text_len;
      }
    }

    if (resident_floor > memory_budget_bytes) {
      return MakeUnexpected(
          MakeError(mygram::utils::ErrorCode::kStorageDumpReadError,
                    "Document data cannot be restored within the restore memory budget (dump.restore_memory_budget_mb)",
                    context));
    }
  }

  if (in.bad() || in.fail()) {
    return MakeUnexpected(
        MakeError(mygram::utils::ErrorCode::kStorageReadError, "Stream error after reading all documents", context));
  }

  // The reservation assumed every document carries filters and text. Release what
  // went unused, so a restored store measures no larger than the one that wrote it;
  // DUMP SAVE admits a table by the writer's measurement.
  new_doc_filters.rehash(0);
  new_doc_texts.rehash(0);
  new_original_texts.rehash(0);

  // Rebuild filter index from loaded data. A document the index cannot take
  // aborts the load: the alternative is a store that answers filters with fewer
  // documents than it holds.
  auto new_filter_index = std::make_shared<FilterIndex>();
  {
    std::vector<std::pair<DocId, const DocumentFilterValues*>> documents;
    documents.reserve(new_doc_filters.size());
    for (const auto& [doc_id, filters] : new_doc_filters) {
      documents.emplace_back(doc_id, &filters);
    }
    std::sort(documents.begin(), documents.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
    if (auto indexed = new_filter_index->AddAll(loaded_store.filter_column_names_, documents); !indexed) {
      return MakeUnexpected(std::move(indexed).error());
    }
  }

  if (next_id != 0 && doc_count > 0 && (max_loaded_doc_id == UINT32_MAX || next_id <= max_loaded_doc_id)) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                    "next_doc_id must be greater than every loaded document ID", context));
  }
  if (new_doc_id_to_pk.size() != doc_count || new_pk_to_doc_id.size() != doc_count) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                    "Document ID and primary key maps are not bijective", context));
  }
  for (const auto& [doc_id, primary_key] : new_doc_id_to_pk) {
    auto reverse = new_pk_to_doc_id.find(primary_key);
    if (reverse == new_pk_to_doc_id.end() || reverse->second != doc_id) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageCorrupted,
                                      "Document ID and primary key maps are not bijective", context));
    }
  }

  loaded_store.doc_id_to_pk_ = std::move(new_doc_id_to_pk);
  loaded_store.pk_to_doc_id_ = std::move(new_pk_to_doc_id);
  loaded_store.doc_filters_ = std::move(new_doc_filters);
  loaded_store.doc_texts_ = std::move(new_doc_texts);
  loaded_store.original_texts_ = std::move(new_original_texts);
  loaded_store.filter_index_ = std::move(new_filter_index);
  loaded_store.next_doc_id_ = next_id;
  if (auto recomputed = loaded_store.RecomputeListingSetsLocked(); !recomputed) {
    return MakeUnexpected(std::move(recomputed).error());
  }
  loaded_lock.unlock();

  // ReplaceWithLoaded only swaps staged state while holding both store locks;
  // no allocation remains after the live store starts changing.
  ReplaceWithLoaded(loaded_store);
  if (replication_gtid != nullptr) {
    replication_gtid->swap(loaded_gtid);
  }
  return {};
}

Expected<void, Error> DocumentStore::SaveToFile(const std::string& filepath,
                                                const std::string& replication_gtid) const {
  mygram::utils::AtomicFileWriter writer(filepath, true);
  const auto& temp_filepath = writer.GetTempPath();
  try {
    std::ofstream ofs(temp_filepath, std::ios::binary);
    if (!ofs) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageWriteError,
                                      "Failed to open temp file for writing", temp_filepath));
    }

    if (auto result = SerializeDocuments(ofs, replication_gtid); !result) {
      return MakeUnexpected(MakeError(result.error().code(), result.error().message(), temp_filepath));
    }

    ofs.close();
    if (!ofs) {
      return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageWriteError,
                                      "Failed to flush document store to temp file", temp_filepath));
    }

    // Atomic commit: fsync temp file, rename to final path, fsync directory
    if (auto result = writer.Commit(); !result) {
      return result;
    }

    mygram::utils::StructuredLog()
        .Event("document_store_saved")
        .Field(server::log_fields::kFieldFilepath, filepath)
        .Field("documents", static_cast<uint64_t>(Size()))
        .Field("memory_mb", static_cast<uint64_t>(MemoryUsage() / kBytesPerMegabyte))
        .Info();
    return {};
  } catch (const std::exception& e) {
    // writer destructor will clean up temp file
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageWriteError,
                                    std::string("Exception while saving document store: ") + e.what(), filepath));
  }
}

Expected<void, Error> DocumentStore::LoadFromFile(const std::string& filepath, std::string* replication_gtid) {
  try {
    std::ifstream ifs(filepath, std::ios::binary);
    if (!ifs) {
      return MakeUnexpected(
          MakeError(mygram::utils::ErrorCode::kStorageReadError, "Failed to open file for reading", filepath));
    }

    auto result = DeserializeDocuments(ifs, replication_gtid, filepath, std::numeric_limits<uint64_t>::max());
    if (!result) {
      return result;
    }

    mygram::utils::StructuredLog()
        .Event("document_store_loaded")
        .Field(server::log_fields::kFieldFilepath, filepath)
        .Field("documents", static_cast<uint64_t>(Size()))
        .Field("memory_mb", static_cast<uint64_t>(MemoryUsage() / kBytesPerMegabyte))
        .Info();
    return {};
  } catch (const std::exception& e) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                    std::string("Exception while loading document store: ") + e.what(), filepath));
  }
}

Expected<void, Error> DocumentStore::SaveToStream(std::ostream& output_stream,
                                                  const std::string& replication_gtid) const {
  try {
    if (auto result = SerializeDocuments(output_stream, replication_gtid); !result) {
      return result;
    }

    mygram::utils::StructuredLog()
        .Event("document_store_saved_to_stream")
        .Field("documents", static_cast<uint64_t>(Size()))
        .Debug();
    return {};
  } catch (const std::exception& e) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageWriteError,
                                    std::string("Exception while saving document store to stream: ") + e.what()));
  }
}

Expected<void, Error> DocumentStore::LoadFromStream(std::istream& input_stream, std::string* replication_gtid,
                                                    uint64_t memory_budget_bytes) {
  try {
    auto result = DeserializeDocuments(input_stream, replication_gtid, "stream", memory_budget_bytes);
    if (!result) {
      return result;
    }

    mygram::utils::StructuredLog()
        .Event("document_store_loaded_from_stream")
        .Field("documents", static_cast<uint64_t>(Size()))
        .Debug();
    return {};
  } catch (const std::exception& e) {
    return MakeUnexpected(MakeError(mygram::utils::ErrorCode::kStorageReadError,
                                    std::string("Exception while loading document store from stream: ") + e.what()));
  }
}

}  // namespace mygramdb::storage
