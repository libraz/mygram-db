#pragma once

#include <gtest/gtest.h>
#include <zlib.h>

#include <cstdint>
#include <fstream>
#include <iterator>
#include <sstream>
#include <string>

#include "config/config.h"
#include "storage/dump_format.h"
#include "storage/dump_format_v1.h"
#include "utils/binary_io.h"

namespace mygramdb::testing {

/**
 * Makes a written V2 dump record that its text has normalization form @p form.
 *
 * @p config and @p source_uuid must be those the dump was written with: the
 * record is found by its bytes, and both checksums over it are recomputed.
 */
inline void RecordTextForm(const std::string& path, const config::Config& config, const std::string& source_uuid,
                           uint32_t form) {
  const auto encode = [](uint32_t value) {
    std::ostringstream encoded;
    EXPECT_TRUE(mygramdb::utils::WriteBinary(encoded, value));
    return encoded.str();
  };
  const auto crc_of = [](const std::string& covered) {
    return static_cast<uint32_t>(
        crc32(0, reinterpret_cast<const Bytef*>(covered.data()), static_cast<uInt>(covered.size())));
  };

  std::ifstream input(path, std::ios::binary);
  std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
  std::ostringstream metadata_stream;
  ASSERT_TRUE(storage::dump_v1::SerializeCompatibilityMetadata(metadata_stream, config, source_uuid));
  std::string metadata = metadata_stream.str();
  const size_t at = bytes.find(metadata);
  ASSERT_NE(at, std::string::npos);

  metadata.replace(metadata.size() - sizeof(form), sizeof(form), encode(form));
  bytes.replace(at, metadata.size(), metadata);
  bytes.replace(at - storage::dump_format::kSectionEnvelopeSize + sizeof(uint32_t), sizeof(uint32_t),
                encode(crc_of(metadata)));
  const auto file_crc_at = static_cast<size_t>(storage::dump_v1::kHeaderFileCRC32Offset);
  bytes.replace(file_crc_at, sizeof(uint32_t), sizeof(uint32_t), '\0');
  bytes.replace(file_crc_at, sizeof(uint32_t), encode(crc_of(bytes)));
  std::ofstream(path, std::ios::binary | std::ios::trunc) << bytes;
}

}  // namespace mygramdb::testing
