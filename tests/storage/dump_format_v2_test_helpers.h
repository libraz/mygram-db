/**
 * @file dump_format_v2_test_helpers.h
 * @brief Dump files, sections and configuration that the tests of the dump format V2 build
 */

#pragma once

#include <gtest/gtest.h>
#include <zlib.h>

#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "config/config.h"
#include "index/index.h"
#include "storage/document_store.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_format_v2.h"
#include "utils/binary_io.h"

namespace mygramdb::storage::dump_v2_test {

using namespace mygramdb::storage::dump_v2;
using mygram::utils::WriteBinary;
using mygramdb::config::Config;
using mygramdb::config::TableConfig;
using mygramdb::index::Index;

/// Helper: create a minimal Config for testing
inline Config MakeTestConfig() {
  Config cfg;
  cfg.mysql.host = "127.0.0.1";
  cfg.mysql.port = 3306;
  cfg.mysql.database = "testdb";
  cfg.mysql.use_gtid = true;
  cfg.mysql.binlog_format = "ROW";
  cfg.mysql.binlog_row_image = "FULL";
  cfg.mysql.connect_timeout_ms = 5000;
  cfg.mysql.read_timeout_ms = 30000;
  cfg.mysql.write_timeout_ms = 30000;

  TableConfig table;
  table.name = "articles";
  table.primary_key = "id";
  table.text_source.column = "body";
  table.ngram_size = 2;
  table.kanji_ngram_size = 1;
  table.cross_boundary_ngrams = true;
  table.posting.block_size = 128;
  table.posting.freq_bits = 0;
  table.posting.use_roaring = "auto";
  cfg.tables.push_back(table);

  cfg.build.mode = "full";
  cfg.build.batch_size = 1000;
  cfg.build.parallelism = 4;
  cfg.build.throttle_ms = 0;

  cfg.replication.enable = true;
  cfg.replication.server_id = 12345;
  cfg.replication.start_from = "";
  cfg.replication.queue_size = 10000;
  cfg.replication.reconnect_backoff_min_ms = 1000;
  cfg.replication.reconnect_backoff_max_ms = 60000;

  cfg.memory.hard_limit_mb = 1024;
  cfg.memory.soft_target_mb = 768;
  cfg.memory.arena_chunk_mb = 64;
  cfg.memory.roaring_threshold = 256;
  cfg.memory.minute_epoch = false;
  cfg.memory.verify_text = "all";
  cfg.memory.normalize.nfkc = true;
  cfg.memory.normalize.width = "full";
  cfg.memory.normalize.lower = true;

  cfg.dump.dir = "/tmp/mygramdb_test_dumps";
  cfg.dump.interval_sec = 3600;
  cfg.dump.retain = 3;

  cfg.api.tcp.bind = "0.0.0.0";
  cfg.api.tcp.port = 11211;
  cfg.api.http.enable = true;
  cfg.api.http.bind = "0.0.0.0";
  cfg.api.http.port = 8080;
  cfg.api.default_limit = 100;
  cfg.api.max_query_length = 4096;

  cfg.logging.level = "info";
  cfg.logging.format = "json";

  return cfg;
}

/// Test directory under temp (avoids /tmp symlink issue on macOS)
inline const std::filesystem::path kTestDir = std::filesystem::temp_directory_path() / "mygramdb_v2_test";

/// Helper: create a temporary file path (ensures directory exists)
inline std::string TempFilePath(const std::string& suffix) {
  std::filesystem::create_directories(kTestDir);
  return (kTestDir / (suffix + ".dmp")).string();
}

/// Helper: cleanup temp file
inline void CleanupFile(const std::string& path) {
  std::filesystem::remove(path);
}

inline std::string SerializeIndex(Index& index) {
  std::ostringstream stream;
  auto result = index.SaveToStream(stream);
  EXPECT_TRUE(result.has_value()) << (result ? "" : result.error().message());
  return stream.str();
}

inline std::string SerializeDocStore(DocumentStore& doc_store) {
  std::ostringstream stream;
  auto result = doc_store.SaveToStream(stream, "");
  EXPECT_TRUE(result.has_value()) << (result ? "" : result.error().message());
  return stream.str();
}

inline std::string BuildTableSectionData(const std::string& table_name, const std::string& index_data,
                                         const std::string& doc_data) {
  std::ostringstream section;
  EXPECT_TRUE(dump_v1::internal::WriteString(section, table_name));
  uint32_t table_stats_len = 0;
  EXPECT_TRUE(WriteBinary(section, table_stats_len));
  auto index_len = static_cast<uint64_t>(index_data.size());
  EXPECT_TRUE(WriteBinary(section, index_len));
  section.write(index_data.data(), static_cast<std::streamsize>(index_data.size()));
  auto doc_len = static_cast<uint64_t>(doc_data.size());
  EXPECT_TRUE(WriteBinary(section, doc_len));
  section.write(doc_data.data(), static_cast<std::streamsize>(doc_data.size()));
  EXPECT_TRUE(section.good());
  return section.str();
}

inline void WriteManualV2Dump(const std::string& filepath, const Config& config,
                              const std::vector<std::string>& table_sections) {
  std::ofstream out(filepath, std::ios::binary);
  ASSERT_TRUE(out) << "Failed to open " << filepath;
  out.write(dump_format::kMagicNumber.data(), static_cast<std::streamsize>(dump_format::kMagicNumber.size()));
  auto version = static_cast<uint32_t>(dump_format::FormatVersion::V2);
  ASSERT_TRUE(WriteBinary(out, version));

  HeaderV2 header;
  header.header_size = static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + 4 + header.gtid.size());
  header.flags = dump_format::flags_v2::kWithCRC;
  header.dump_timestamp = 1700000000;
  header.section_count = static_cast<uint32_t>(1 + table_sections.size());
  ASSERT_TRUE(WriteHeaderV2(out, header).has_value());

  std::ostringstream config_stream;
  ASSERT_TRUE(dump_v1::SerializeConfig(config_stream, config).has_value());
  ASSERT_TRUE(WriteSectionEnvelope(out, dump_format::SectionType::kConfig, config_stream.str()).has_value());
  for (const auto& table_section : table_sections) {
    ASSERT_TRUE(WriteSectionEnvelope(out, dump_format::SectionType::kTableData, table_section).has_value());
  }
  ASSERT_TRUE(out.good());
  out.close();

  std::ifstream in(filepath, std::ios::binary);
  ASSERT_TRUE(in);
  std::vector<char> file_data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  in.close();

  auto total_size = static_cast<uint64_t>(file_data.size());
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderTotalFileSizeOffset)], &total_size, sizeof(total_size));
  std::memset(&file_data[static_cast<size_t>(kV2HeaderFileCRC32Offset)], 0, sizeof(uint32_t));
  auto crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(file_data.data()), static_cast<uInt>(file_data.size())));
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderFileCRC32Offset)], &crc, sizeof(crc));

  std::ofstream patched(filepath, std::ios::binary | std::ios::trunc);
  ASSERT_TRUE(patched);
  patched.write(file_data.data(), static_cast<std::streamsize>(file_data.size()));
  ASSERT_TRUE(patched.good());
}

inline std::vector<char> ReadFileBytes(const std::string& filepath) {
  std::ifstream input(filepath, std::ios::binary | std::ios::ate);
  EXPECT_TRUE(input);
  auto size = static_cast<size_t>(input.tellg());
  std::vector<char> file_data(size);
  input.seekg(0);
  input.read(file_data.data(), static_cast<std::streamsize>(size));
  EXPECT_TRUE(input.good());
  return file_data;
}

inline void WriteFileBytes(const std::string& filepath, const std::vector<char>& file_data) {
  std::ofstream output(filepath, std::ios::binary | std::ios::trunc);
  EXPECT_TRUE(output);
  output.write(file_data.data(), static_cast<std::streamsize>(file_data.size()));
  EXPECT_TRUE(output.good());
}

inline void RewriteFileCrc(std::vector<char>& file_data) {
  size_t file_crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
  std::memset(&file_data[file_crc_offset], 0, sizeof(uint32_t));
  auto crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(file_data.data()), static_cast<uInt>(file_data.size())));
  std::memcpy(&file_data[file_crc_offset], &crc, sizeof(crc));
}

inline void WriteCustomV2Dump(const std::string& filepath,
                              const std::vector<std::pair<dump_format::SectionType, std::string>>& sections) {
  std::ofstream out(filepath, std::ios::binary);
  ASSERT_TRUE(out);
  out.write(dump_format::kMagicNumber.data(), 4);
  ASSERT_TRUE(WriteBinary(out, static_cast<uint32_t>(dump_format::FormatVersion::V2)));
  HeaderV2 header;
  header.header_size = static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + 4);
  header.flags = dump_format::flags_v2::kWithCRC;
  header.section_count = static_cast<uint32_t>(sections.size());
  ASSERT_TRUE(WriteHeaderV2(out, header));
  for (const auto& [type, data] : sections)
    ASSERT_TRUE(WriteSectionEnvelope(out, type, data));
  out.close();
  auto bytes = ReadFileBytes(filepath);
  const auto size = static_cast<uint64_t>(bytes.size());
  std::memcpy(&bytes[static_cast<size_t>(kV2HeaderTotalFileSizeOffset)], &size, sizeof(size));
  RewriteFileCrc(bytes);
  WriteFileBytes(filepath, bytes);
}

/// RAII guard that cleans up a temp file on construction and destruction.
/// Ensures cleanup even if the test fails mid-way.
struct ScopedCleanup {
  std::string path;
  explicit ScopedCleanup(const std::string& p) : path(p) { CleanupFile(p); }
  ~ScopedCleanup() { CleanupFile(path); }
  ScopedCleanup(const ScopedCleanup&) = delete;
  ScopedCleanup& operator=(const ScopedCleanup&) = delete;
};

}  // namespace mygramdb::storage::dump_v2_test
