/**
 * @file index_serialization.cpp
 * @brief Index serialization/deserialization implementations (Save/Load)
 */

#include <spdlog/spdlog.h>

#include <cstring>
#include <fstream>

#include "index/index.h"
#include "index/index_format.h"
#include "server/log_field_names.h"
#include "utils/atomic_file_writer.h"
#include "utils/binary_io.h"
#include "utils/constants.h"
#include "utils/crc32.h"
#include "utils/endian_utils.h"
#include "utils/error.h"
#include "utils/expected.h"
#include "utils/structured_log.h"

namespace mygramdb::index {

using mygram::utils::Error;
using mygram::utils::ErrorCode;
using mygram::utils::Expected;
using mygram::utils::MakeError;
using mygram::utils::MakeUnexpected;

namespace {

using format::kCRC32Size;
using format::kCurrentFormatVersion;
using format::kFormatVersionV1;
using format::kFormatVersionV2;
using format::kFormatVersionV3;
using format::kFormatVersionV4;

// Guard against malformed index files that could cause excessive memory allocation.
// N-gram terms are typically under 40 UTF-8 bytes; 10000 is a generous safety
// limit to reject corrupted data without false positives on valid indices.
constexpr uint32_t kMaxTermLength = 10000;

// 100M bytes is far beyond any realistic serialized posting list and prevents OOM
// from corrupted size fields while still allowing very large production indices.
constexpr uint64_t kMaxPostingSize = 100'000'000;

}  // namespace

Expected<void, Error> Index::SaveToFile(const std::string& filepath) const {
  mygram::utils::AtomicFileWriter writer(filepath, true);
  const auto& temp_filepath = writer.GetTempPath();
  try {
    std::ofstream ofs(temp_filepath, std::ios::binary | std::ios::trunc);
    if (!ofs) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "file_open_failed")
          .Field("operation", "save")
          .Field("filepath", temp_filepath)
          .Error();
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageWriteError, "Failed to open temp file for writing", temp_filepath));
    }

    // Serialize to stream (includes the CRC32 trailer)
    auto result = SaveToStream(ofs);
    if (!result) {
      return result;
    }

    uint64_t term_count = 0;
    {
      std::shared_lock<std::shared_mutex> lock(postings_mutex_);
      term_count = term_postings_.size();
    }

    ofs.close();
    if (!ofs) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageWriteError,
                                      "Failed to flush index temp file before save completed", temp_filepath));
    }

    if (auto commit_result = writer.Commit(); !commit_result) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "atomic_commit_failed")
          .Field("filepath", filepath)
          .Field("error", commit_result.error().message())
          .Error();
      return commit_result;
    }

    mygram::utils::StructuredLog()
        .Event("index_saved")
        .Field(server::log_fields::kFieldFilepath, filepath)
        .Field("terms", term_count)
        .Field("memory_mb", static_cast<uint64_t>(MemoryUsage() / mygram::constants::kBytesPerMegabyte))
        .Info();
    return {};
  } catch (const std::exception& e) {
    mygram::utils::StructuredLog()
        .Event("index_io_error")
        .Field("type", "exception_during_save")
        .Field("operation", "save")
        .Field("error", e.what())
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kIndexSerializationFailed, "Exception during index save", e.what()));
  }
}

Expected<void, Error> Index::SaveToStream(std::ostream& output_stream) const {
  try {
    // V4 format:
    // [4 bytes: magic "MGIX"] [4 bytes: version=4] [4 bytes: ngram_size]
    // [4 bytes: kanji_ngram_size] [1 byte: cross_boundary_ngrams]
    // [1 byte: normalize_nfkc] [4 bytes: normalize_width_len] [normalize_width bytes]
    // [1 byte: normalize_lower]
    // [8 bytes: term_count] [terms and posting lists...]
    // [4 bytes: CRC32 of all preceding data]
    //
    // Write directly to the output stream while computing CRC32 incrementally.
    // This avoids the previous approach of buffering all data in an ostringstream
    // then copying it, which caused 2x peak memory usage for large indexes.

    uint32_t running_crc = 0;

    // Helper: write data to output stream and update CRC32 incrementally
    auto crc_write = [&](const void* data, size_t size) {
      output_stream.write(static_cast<const char*>(data), static_cast<std::streamsize>(size));
      running_crc = mygram::utils::UpdateCRC32(running_crc, data, size);
    };

    // Helper: write a binary value with CRC update
    auto crc_write_binary = [&](auto value) {
      auto le_value = mygram::utils::ToLittleEndian(value);
      crc_write(&le_value, sizeof(le_value));
    };

    // Write magic number
    crc_write(format::kMagic.data(), format::kMagic.size());

    // Write version
    crc_write_binary(kCurrentFormatVersion);

    // Write ngram_size
    crc_write_binary(static_cast<uint32_t>(ngram_size_));
    crc_write_binary(static_cast<uint32_t>(kanji_ngram_size_));
    const uint8_t cross_boundary = cross_boundary_ngrams_ ? 1 : 0;
    crc_write(&cross_boundary, sizeof(cross_boundary));
    const uint8_t normalize_nfkc = normalize_nfkc_ ? 1 : 0;
    crc_write(&normalize_nfkc, sizeof(normalize_nfkc));
    crc_write_binary(static_cast<uint32_t>(normalize_width_.size()));
    if (!normalize_width_.empty()) {
      crc_write(normalize_width_.data(), normalize_width_.size());
    }
    const uint8_t normalize_lower = normalize_lower_ ? 1 : 0;
    crc_write(&normalize_lower, sizeof(normalize_lower));

    // RCU snapshot: Take short shared_lock to copy term->PostingList pairs, then
    // serialize lock-free. This allows searches to proceed during serialization.
    std::vector<std::pair<std::string, std::shared_ptr<PostingList>>> snapshot;
    {
      std::shared_lock<std::shared_mutex> lock(postings_mutex_);
      snapshot.reserve(term_postings_.size());
      for (const auto& [term, posting] : term_postings_) {
        snapshot.emplace_back(term, posting);
      }
    }  // Lock released here — searches can proceed

    // Write term count
    auto term_count = static_cast<uint64_t>(snapshot.size());
    crc_write_binary(term_count);

    // Write each term and its posting list (lock-free). A term or posting list
    // LoadFromStream would refuse fails the save instead.
    for (const auto& [term, posting] : snapshot) {
      if (!output_stream.good()) {
        break;  // Reported below; the remaining terms could not be written either.
      }
      if (term.size() > kMaxTermLength) {
        return MakeUnexpected(MakeError(ErrorCode::kIndexSerializationFailed,
                                        "Term length " + std::to_string(term.size()) + " exceeds maximum allowed " +
                                            std::to_string(kMaxTermLength)));
      }
      // Write term length and term
      crc_write_binary(static_cast<uint32_t>(term.size()));
      crc_write(term.data(), term.size());

      // Serialize posting list to buffer
      std::vector<uint8_t> posting_data;
      if (!posting->Serialize(posting_data)) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "posting_serialization_failed")
            .Field("operation", "save_to_stream")
            .Field("term", term)
            .Error();
        return MakeUnexpected(
            MakeError(ErrorCode::kIndexSerializationFailed, "Failed to serialize posting list", term));
      }

      // Write posting list size and data
      auto posting_size = static_cast<uint64_t>(posting_data.size());
      if (posting_size > kMaxPostingSize) {
        return MakeUnexpected(MakeError(ErrorCode::kIndexSerializationFailed,
                                        "Posting list size " + std::to_string(posting_size) +
                                            " exceeds maximum allowed " + std::to_string(kMaxPostingSize),
                                        term));
      }
      crc_write_binary(posting_size);
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) - Required for binary I/O of raw bytes
      crc_write(reinterpret_cast<const char*>(posting_data.data()), posting_data.size());
    }

    // Write CRC32 trailer (not included in the checksum itself)
    mygram::utils::WriteBinary(output_stream, running_crc);

    if (!output_stream.good()) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "stream_error")
          .Field("operation", "save_to_stream")
          .Error();
      return MakeUnexpected(
          MakeError(ErrorCode::kIndexSerializationFailed, "Stream write error during index serialization"));
    }

    mygram::utils::StructuredLog().Event("index_saved_to_stream").Field("terms", term_count).Debug();
    return {};
  } catch (const std::exception& e) {
    mygram::utils::StructuredLog()
        .Event("index_io_error")
        .Field("type", "exception_during_save")
        .Field("operation", "save_to_stream")
        .Field("error", e.what())
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kIndexSerializationFailed, "Exception during stream save", e.what()));
  }
}

Expected<void, Error> Index::LoadFromFile(const std::string& filepath) {
  try {
    std::ifstream ifs(filepath, std::ios::binary);
    if (!ifs) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "file_open_failed")
          .Field("operation", "load")
          .Field("filepath", filepath)
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageFileNotFound, "Failed to open index file", filepath));
    }

    // Read file directly into a string and deserialize via LoadFromData.
    // This avoids the triple-copy path that LoadFromStream would introduce
    // (file → string → istringstream copy → LoadFromStream re-read).
    std::string file_data((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    ifs.close();

    auto result = LoadFromData(std::move(file_data));
    if (!result) {
      return result;
    }

    uint64_t term_count = 0;
    {
      std::shared_lock<std::shared_mutex> lock(postings_mutex_);
      term_count = term_postings_.size();
    }
    mygram::utils::StructuredLog()
        .Event("index_loaded")
        .Field(server::log_fields::kFieldFilepath, filepath)
        .Field("terms", term_count)
        .Field("memory_mb", static_cast<uint64_t>(MemoryUsage() / mygram::constants::kBytesPerMegabyte))
        .Info();
    return {};
  } catch (const std::exception& e) {
    mygram::utils::StructuredLog()
        .Event("index_io_error")
        .Field("type", "exception_during_load")
        .Field("operation", "load")
        .Field("error", e.what())
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kIndexDeserializationFailed, "Exception during index load", e.what()));
  }
}

Expected<void, Error> Index::LoadFromStream(std::istream& input_stream, uint64_t memory_budget_bytes) {
  // Read entire stream into memory, then delegate to LoadFromData
  std::string all_data((std::istreambuf_iterator<char>(input_stream)), std::istreambuf_iterator<char>());
  return LoadFromData(std::move(all_data), memory_budget_bytes);
}

Expected<void, Error> Index::LoadFromData(std::string all_data, uint64_t memory_budget_bytes) {
  try {
    // Minimum V1/V2 size: magic(4) + version(4) + ngram(4) + term_count(8) = 20 bytes
    // NOLINTBEGIN(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)
    // 20: minimum header size (magic + version + ngram_size + term_count)
    constexpr size_t kMinLegacyHeaderSize = 20;
    // 25: V3 adds kanji_ngram_size(4) + cross_boundary_ngrams(1)
    constexpr size_t kMinV3HeaderSize = 25;
    // 31: V4 adds normalize_nfkc(1) + normalize_width_len(4) + normalize_lower(1)
    constexpr size_t kMinV4HeaderSize = 31;
    if (all_data.size() < kMinLegacyHeaderSize) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "invalid_format")
          .Field("operation", "load_from_stream")
          .Field("error", "data_too_short")
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageInvalidFormat, "Index data too short to be valid"));
    }
    // NOLINTEND(cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers)

    // Verify magic number
    if (std::memcmp(all_data.data(), format::kMagic.data(), format::kMagic.size()) != 0) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "invalid_format")
          .Field("operation", "load_from_stream")
          .Field("error", "bad_magic_number")
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageInvalidFormat, "Invalid magic number in index data"));
    }

    // Read version (offset 4)
    uint32_t version = 0;
    std::memcpy(&version, all_data.data() + 4, sizeof(version));
    version = mygram::utils::FromLittleEndian(version);

    if (version != kFormatVersionV1 && version != kFormatVersionV2 && version != kFormatVersionV3 &&
        version != kFormatVersionV4) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "unsupported_version")
          .Field("operation", "load_from_stream")
          .Field("version", std::to_string(version))
          .Error();
      return MakeUnexpected(
          MakeError(ErrorCode::kStorageVersionMismatch, "Unsupported index format version", std::to_string(version)));
    }

    // For V2, verify CRC32 checksum before deserializing any data
    size_t data_size = all_data.size();
    if (version == kFormatVersionV2 || version == kFormatVersionV3 || version == kFormatVersionV4) {
      size_t min_header_size = kMinLegacyHeaderSize;
      if (version == kFormatVersionV3) {
        min_header_size = kMinV3HeaderSize;
      } else if (version == kFormatVersionV4) {
        min_header_size = kMinV4HeaderSize;
      }
      if (data_size < min_header_size + kCRC32Size) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "invalid_format")
            .Field("operation", "load_from_stream")
            .Field("error", "missing_crc32_trailer")
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageInvalidFormat, "Index data missing CRC32 trailer"));
      }

      // Split data: payload is everything except the trailing 4-byte CRC32
      size_t payload_size = data_size - kCRC32Size;

      // Read stored CRC32 from trailer
      uint32_t stored_crc = 0;
      std::memcpy(&stored_crc, all_data.data() + payload_size, sizeof(stored_crc));
      stored_crc = mygram::utils::FromLittleEndian(stored_crc);

      // Compute CRC32 over the payload
      uint32_t computed_crc = mygram::utils::ComputeCRC32(all_data.data(), payload_size);

      if (stored_crc != computed_crc) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "crc32_mismatch")
            .Field("operation", "load_from_stream")
            .Field("expected_crc", static_cast<uint64_t>(stored_crc))
            .Field("computed_crc", static_cast<uint64_t>(computed_crc))
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCRCMismatch, "CRC32 checksum mismatch in index data"));
      }

      // Truncate to payload only for deserialization
      data_size = payload_size;
    }

    // Deserialize from the validated payload using a memory stream
    // Skip past magic(4) + version(4) = 8 bytes
    size_t pos = 8;

    // Read ngram_size (offset 8)
    uint32_t ngram = 0;
    std::memcpy(&ngram, all_data.data() + pos, sizeof(ngram));
    ngram = mygram::utils::FromLittleEndian(ngram);
    pos += sizeof(ngram);

    if (static_cast<int>(ngram) != ngram_size_) {
      mygram::utils::StructuredLog()
          .Event("index_ngram_mismatch")
          .Field("stream_ngram", static_cast<uint64_t>(ngram))
          .Field("current_ngram", static_cast<uint64_t>(ngram_size_))
          .Error();
      return MakeUnexpected(MakeError(
          ErrorCode::kStorageVersionMismatch,
          "Index ngram_size mismatch: stream=" + std::to_string(ngram) + " current=" + std::to_string(ngram_size_)));
    }

    if (version == kFormatVersionV3 || version == kFormatVersionV4) {
      uint32_t kanji_ngram = 0;
      std::memcpy(&kanji_ngram, all_data.data() + pos, sizeof(kanji_ngram));
      kanji_ngram = mygram::utils::FromLittleEndian(kanji_ngram);
      pos += sizeof(kanji_ngram);

      uint8_t cross_boundary = 0;
      std::memcpy(&cross_boundary, all_data.data() + pos, sizeof(cross_boundary));
      pos += sizeof(cross_boundary);

      if (static_cast<int>(kanji_ngram) != kanji_ngram_size_) {
        mygram::utils::StructuredLog()
            .Event("index_ngram_mismatch")
            .Field("stream_kanji_ngram", static_cast<uint64_t>(kanji_ngram))
            .Field("current_kanji_ngram", static_cast<uint64_t>(kanji_ngram_size_))
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch,
                                        "Index kanji_ngram_size mismatch: stream=" + std::to_string(kanji_ngram) +
                                            " current=" + std::to_string(kanji_ngram_size_)));
      }

      const bool stream_cross_boundary = cross_boundary != 0;
      if (stream_cross_boundary != cross_boundary_ngrams_) {
        mygram::utils::StructuredLog()
            .Event("index_ngram_mismatch")
            .Field("stream_cross_boundary_ngrams", stream_cross_boundary)
            .Field("current_cross_boundary_ngrams", cross_boundary_ngrams_)
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageVersionMismatch,
                                        std::string("Index cross_boundary_ngrams mismatch: stream=") +
                                            (stream_cross_boundary ? "true" : "false") +
                                            " current=" + (cross_boundary_ngrams_ ? "true" : "false")));
      }

      if (version == kFormatVersionV4) {
        uint8_t stream_normalize_nfkc = 0;
        std::memcpy(&stream_normalize_nfkc, all_data.data() + pos, sizeof(stream_normalize_nfkc));
        pos += sizeof(stream_normalize_nfkc);

        uint32_t normalize_width_len = 0;
        std::memcpy(&normalize_width_len, all_data.data() + pos, sizeof(normalize_width_len));
        normalize_width_len = mygram::utils::FromLittleEndian(normalize_width_len);
        pos += sizeof(normalize_width_len);

        if (normalize_width_len > data_size - pos - sizeof(uint8_t)) {
          return MakeUnexpected(
              MakeError(ErrorCode::kStorageInvalidFormat, "Index normalize_width length exceeds payload size"));
        }

        std::string stream_normalize_width(all_data.data() + pos, normalize_width_len);
        pos += normalize_width_len;

        uint8_t stream_normalize_lower = 0;
        std::memcpy(&stream_normalize_lower, all_data.data() + pos, sizeof(stream_normalize_lower));
        pos += sizeof(stream_normalize_lower);

        const bool nfkc = stream_normalize_nfkc != 0;
        const bool lower = stream_normalize_lower != 0;
        if (nfkc != normalize_nfkc_ || stream_normalize_width != normalize_width_ || lower != normalize_lower_) {
          mygram::utils::StructuredLog()
              .Event("index_normalization_mismatch")
              .Field("stream_normalize_nfkc", nfkc)
              .Field("current_normalize_nfkc", normalize_nfkc_)
              .Field("stream_normalize_width", stream_normalize_width)
              .Field("current_normalize_width", normalize_width_)
              .Field("stream_normalize_lower", lower)
              .Field("current_normalize_lower", normalize_lower_)
              .Error();
          return MakeUnexpected(
              MakeError(ErrorCode::kStorageVersionMismatch, "Index normalization configuration mismatch"));
        }
      }
    }

    // The V4 normalization header is variable-length. Validate the fixed-width
    // term count separately so a width string that consumes the remaining
    // payload cannot make the following memcpy read past the buffer.
    if (pos > data_size || data_size - pos < sizeof(uint64_t)) {
      return MakeUnexpected(MakeError(ErrorCode::kStorageInvalidFormat, "Index data is truncated before term count"));
    }

    // Read term count
    uint64_t term_count = 0;
    std::memcpy(&term_count, all_data.data() + pos, sizeof(term_count));
    term_count = mygram::utils::FromLittleEndian(term_count);
    pos += sizeof(term_count);

    // Load into a new map to minimize lock time
    absl::flat_hash_map<std::string, std::shared_ptr<PostingList>, TransparentStringHash, TransparentStringEqual>
        new_postings;
    // Part of what MemoryUsage() will report, so it never exceeds the finished index
    uint64_t posting_bytes = 0;

    // Read each term and its posting list
    for (uint64_t i = 0; i < term_count; ++i) {
      if (pos + sizeof(uint32_t) > data_size) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "truncated_data")
            .Field("operation", "load_from_stream")
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Truncated index data at term header"));
      }

      // Read term length and term
      uint32_t term_len = 0;
      std::memcpy(&term_len, all_data.data() + pos, sizeof(term_len));
      term_len = mygram::utils::FromLittleEndian(term_len);
      pos += sizeof(term_len);

      if (term_len > kMaxTermLength) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "invalid_term_length")
            .Field("term_len", static_cast<uint64_t>(term_len))
            .Field("max_allowed", static_cast<uint64_t>(kMaxTermLength))
            .Field("operation", "load_from_stream")
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Term length exceeds maximum allowed size"));
      }

      if (pos + term_len > data_size) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "truncated_data")
            .Field("operation", "load_from_stream")
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Truncated index data at term string"));
      }

      std::string term(all_data.data() + pos, term_len);
      pos += term_len;

      if (pos + sizeof(uint64_t) > data_size) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "truncated_data")
            .Field("operation", "load_from_stream")
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Truncated index data at posting list header"));
      }

      // Read posting list size and data
      uint64_t posting_size = 0;
      std::memcpy(&posting_size, all_data.data() + pos, sizeof(posting_size));
      posting_size = mygram::utils::FromLittleEndian(posting_size);
      pos += sizeof(posting_size);

      if (posting_size > kMaxPostingSize) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "invalid_posting_size")
            .Field("posting_size", posting_size)
            .Field("max_allowed", kMaxPostingSize)
            .Field("operation", "load_from_stream")
            .Error();
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageCorrupted, "Posting list size exceeds maximum allowed size"));
      }

      if (pos + posting_size > data_size) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "truncated_data")
            .Field("operation", "load_from_stream")
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Truncated index data at posting list body"));
      }

      std::vector<uint8_t> posting_data(posting_size);
      std::memcpy(posting_data.data(), all_data.data() + pos, posting_size);
      pos += posting_size;

      // Deserialize posting list
      auto posting = std::make_shared<PostingList>(roaring_threshold_);
      size_t offset = 0;
      if (!posting->Deserialize(posting_data, offset)) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "deserialization_failed")
            .Field("operation", "load_from_stream")
            .Field("term", term)
            .Error();
        return MakeUnexpected(
            MakeError(ErrorCode::kIndexDeserializationFailed, "Failed to deserialize posting list", term));
      }
      if (offset != posting_data.size()) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "posting_list_trailing_bytes")
            .Field("operation", "load_from_stream")
            .Field("term", term)
            .Error();
        return MakeUnexpected(
            MakeError(ErrorCode::kStorageCorrupted, "Posting list payload has unconsumed trailing bytes", term));
      }

      // try_emplace moves from term only when it inserts, so a duplicate can still be named
      const auto [entry, inserted] = new_postings.try_emplace(std::move(term), std::move(posting));
      if (!inserted) {
        mygram::utils::StructuredLog()
            .Event("index_io_error")
            .Field("type", "duplicate_term")
            .Field("operation", "load_from_stream")
            .Field("term", term)
            .Error();
        return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Duplicate term in index data", term));
      }

      posting_bytes += PostingMemoryUsageLocked(entry->first, *entry->second);
      if (posting_bytes + PostingMapMemoryUsage(new_postings.capacity()) > memory_budget_bytes) {
        return MakeUnexpected(MakeError(
            ErrorCode::kStorageDumpReadError,
            "Index data cannot be restored within the restore memory budget (dump.restore_memory_budget_mb)"));
      }
    }

    if (pos != data_size) {
      mygram::utils::StructuredLog()
          .Event("index_io_error")
          .Field("type", "trailing_bytes")
          .Field("operation", "load_from_stream")
          .Error();
      return MakeUnexpected(MakeError(ErrorCode::kStorageCorrupted, "Index payload has unconsumed trailing bytes"));
    }

    // Swap the loaded data in with minimal lock time
    {
      std::scoped_lock lock(postings_mutex_);
      term_postings_ = std::move(new_postings);
      // Increment generation so any in-progress Optimize() discards stale results
      load_generation_.fetch_add(1, std::memory_order_release);
    }

    mygram::utils::StructuredLog()
        .Event("index_loaded_from_stream")
        .Field("terms", term_count)
        .Field("format_version", static_cast<uint64_t>(version))
        .Debug();
    return {};
  } catch (const std::exception& e) {
    mygram::utils::StructuredLog()
        .Event("index_io_error")
        .Field("type", "exception_during_load")
        .Field("operation", "load_from_stream")
        .Field("error", e.what())
        .Error();
    return MakeUnexpected(MakeError(ErrorCode::kIndexDeserializationFailed, "Exception during stream load", e.what()));
  }
}

}  // namespace mygramdb::index
