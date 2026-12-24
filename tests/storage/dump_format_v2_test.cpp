/**
 * @file dump_format_v2_test.cpp
 * @brief Unit tests for dump format V2 (section envelope format)
 */

#include "storage/dump_format_v2.h"

#include <gtest/gtest.h>
#include <zlib.h>

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <sstream>
#include <utility>
#include <vector>

#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "utils/binary_io.h"

using namespace mygramdb::storage;
using namespace mygramdb::storage::dump_v2;
using mygram::utils::ReadBinary;
using mygram::utils::WriteBinary;
using mygramdb::config::Config;
using mygramdb::config::TableConfig;
using mygramdb::index::Index;

namespace mygramdb::storage {

/// Inject a legacy invalid document so dump save validation remains covered
/// after admission rejects the same value through public mutation APIs.
struct DocumentStoreSerializationTestAccess {
  static void SetRawDocument(DocumentStore& store, std::string primary_key, const FilterMap& filters = {},
                             std::string normalized_text = {}, std::string original_text = {}) {
    std::unique_lock lock(store.mutex_);
    store.next_doc_id_ = 2;
    store.doc_id_to_pk_[1] = primary_key;
    store.pk_to_doc_id_[primary_key] = 1;
    if (!filters.empty()) {
      store.doc_filters_[1] = store.InternFilterMapLocked(filters);
    }
    if (!normalized_text.empty()) {
      store.doc_texts_[1] = std::move(normalized_text);
    }
    if (!original_text.empty()) {
      store.original_texts_[1] = std::move(original_text);
    }
  }
};

}  // namespace mygramdb::storage

namespace {

/// Helper: create a minimal Config for testing
Config MakeTestConfig() {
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
const std::filesystem::path kTestDir = std::filesystem::temp_directory_path() / "mygramdb_v2_test";

/// Helper: create a temporary file path (ensures directory exists)
std::string TempFilePath(const std::string& suffix) {
  std::filesystem::create_directories(kTestDir);
  return (kTestDir / (suffix + ".dmp")).string();
}

/// Helper: cleanup temp file
void CleanupFile(const std::string& path) {
  std::filesystem::remove(path);
}

void RewriteFileWithValidHeaderCRC(const std::string& filepath, std::vector<char> file_data) {
  const auto total_size = static_cast<uint64_t>(file_data.size());
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderTotalFileSizeOffset)], &total_size, sizeof(total_size));
  std::memset(&file_data[static_cast<size_t>(kV2HeaderFileCRC32Offset)], 0, sizeof(uint32_t));
  const auto crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(file_data.data()), static_cast<uInt>(file_data.size())));
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderFileCRC32Offset)], &crc, sizeof(crc));
  std::ofstream output(filepath, std::ios::binary | std::ios::trunc);
  output.write(file_data.data(), static_cast<std::streamsize>(file_data.size()));
  ASSERT_TRUE(output.good());
}

std::string SerializeIndex(Index& index) {
  std::ostringstream stream;
  auto result = index.SaveToStream(stream);
  EXPECT_TRUE(result.has_value()) << (result ? "" : result.error().message());
  return stream.str();
}

std::string SerializeDocStore(DocumentStore& doc_store) {
  std::ostringstream stream;
  auto result = doc_store.SaveToStream(stream, "");
  EXPECT_TRUE(result.has_value()) << (result ? "" : result.error().message());
  return stream.str();
}

std::string BuildTableSectionData(const std::string& table_name, const std::string& index_data,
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

void WriteManualV2Dump(const std::string& filepath, const Config& config,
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

std::vector<char> ReadFileBytes(const std::string& filepath) {
  std::ifstream input(filepath, std::ios::binary | std::ios::ate);
  EXPECT_TRUE(input);
  auto size = static_cast<size_t>(input.tellg());
  std::vector<char> file_data(size);
  input.seekg(0);
  input.read(file_data.data(), static_cast<std::streamsize>(size));
  EXPECT_TRUE(input.good());
  return file_data;
}

void WriteFileBytes(const std::string& filepath, const std::vector<char>& file_data) {
  std::ofstream output(filepath, std::ios::binary | std::ios::trunc);
  EXPECT_TRUE(output);
  output.write(file_data.data(), static_cast<std::streamsize>(file_data.size()));
  EXPECT_TRUE(output.good());
}

/**
 * @brief Offset of a bool config field within the serialized config section.
 *
 * The two configurations must differ in exactly one bool field, which shows up
 * as the single differing byte between their serializations.
 */
size_t FindSerializedConfigBoolOffset(const Config& with_false, const Config& with_true) {
  std::ostringstream false_stream;
  std::ostringstream true_stream;
  EXPECT_TRUE(dump_v1::SerializeConfig(false_stream, with_false).has_value());
  EXPECT_TRUE(dump_v1::SerializeConfig(true_stream, with_true).has_value());
  const std::string false_data = false_stream.str();
  const std::string true_data = true_stream.str();
  EXPECT_EQ(false_data.size(), true_data.size());

  const auto mismatch = std::mismatch(false_data.begin(), false_data.end(), true_data.begin());
  EXPECT_NE(mismatch.first, false_data.end()) << "configs serialize identically";
  return static_cast<size_t>(mismatch.first - false_data.begin());
}

void RewriteFileCrc(std::vector<char>& file_data) {
  size_t file_crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
  std::memset(&file_data[file_crc_offset], 0, sizeof(uint32_t));
  auto crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(file_data.data()), static_cast<uInt>(file_data.size())));
  std::memcpy(&file_data[file_crc_offset], &crc, sizeof(crc));
}

void AppendUnknownSectionWithoutChangingCount(std::vector<char>& file_data, const std::string& payload) {
  std::ostringstream section;
  ASSERT_TRUE(WriteBinary(section, uint32_t{99}));
  const auto section_crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(payload.data()), static_cast<uInt>(payload.size())));
  ASSERT_TRUE(WriteBinary(section, section_crc));
  ASSERT_TRUE(WriteBinary(section, static_cast<uint64_t>(payload.size())));
  section.write(payload.data(), static_cast<std::streamsize>(payload.size()));
  ASSERT_TRUE(section.good());

  const std::string section_data = section.str();
  file_data.insert(file_data.end(), section_data.begin(), section_data.end());
  const auto file_size = static_cast<uint64_t>(file_data.size());
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderTotalFileSizeOffset)], &file_size, sizeof(file_size));
  RewriteFileCrc(file_data);
}

void RewriteV1FileCrc(std::vector<char>& file_data) {
  const size_t file_crc_offset = static_cast<size_t>(dump_v1::kHeaderFileCRC32Offset);
  std::memset(&file_data[file_crc_offset], 0, sizeof(uint32_t));
  const auto crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(file_data.data()), static_cast<uInt>(file_data.size())));
  std::memcpy(&file_data[file_crc_offset], &crc, sizeof(crc));
}

struct V1SectionLengthOffsets {
  size_t config = 0;
  size_t statistics = 0;
  size_t table_statistics = 0;
  size_t index = 0;
  size_t document_store = 0;
};

V1SectionLengthOffsets LocateV1SectionLengths(const std::vector<char>& file_data) {
  std::istringstream input(std::string(file_data.begin(), file_data.end()));
  input.seekg(8);
  dump_v1::HeaderV1 header;
  EXPECT_TRUE(dump_v1::ReadHeaderV1(input, header).has_value());

  auto current_offset = [&input]() {
    const auto position = input.tellg();
    EXPECT_GE(position, std::streampos{0});
    return static_cast<size_t>(position);
  };
  auto skip_payload = [&input](uint64_t length) {
    input.seekg(static_cast<std::streamoff>(length), std::ios::cur);
    EXPECT_TRUE(input.good());
  };

  V1SectionLengthOffsets offsets;
  offsets.config = current_offset();
  uint32_t config_len = 0;
  EXPECT_TRUE(ReadBinary(input, config_len));
  skip_payload(config_len);

  offsets.statistics = current_offset();
  uint32_t statistics_len = 0;
  EXPECT_TRUE(ReadBinary(input, statistics_len));
  skip_payload(statistics_len);

  uint32_t table_count = 0;
  EXPECT_TRUE(ReadBinary(input, table_count));
  EXPECT_EQ(table_count, 1U);
  std::string table_name;
  EXPECT_TRUE(dump_v1::internal::ReadString(input, table_name, dump_v1::kMaxIdentifierLength));

  offsets.table_statistics = current_offset();
  uint32_t table_statistics_len = 0;
  EXPECT_TRUE(ReadBinary(input, table_statistics_len));
  skip_payload(table_statistics_len);

  offsets.index = current_offset();
  uint64_t index_len = 0;
  EXPECT_TRUE(ReadBinary(input, index_len));
  skip_payload(index_len);

  offsets.document_store = current_offset();
  uint64_t document_store_len = 0;
  EXPECT_TRUE(ReadBinary(input, document_store_len));
  skip_payload(document_store_len);
  EXPECT_EQ(current_offset(), file_data.size());
  return offsets;
}

void WriteTestV1Dump(const std::string& filepath) {
  Config config = MakeTestConfig();
  Index index;
  index.AddDocument(1, "dump text");
  DocumentStore document_store;
  ASSERT_TRUE(document_store.AddDocument("dump", {}, "dump text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &document_store}}};
  auto result = dump_v1::WriteDumpV1(filepath, "GTID:v1", config, contexts);
  ASSERT_TRUE(result.has_value()) << result.error().message();
}

void WriteCustomV2Dump(const std::string& filepath,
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

}  // namespace

// ============================================================================
// Header V2 Round-Trip
// ============================================================================

TEST(DumpFormatV2Test, HeaderV2RoundTrip) {
  HeaderV2 header;
  header.header_size = 42;
  header.flags = dump_format::flags_v2::kWithStatistics | dump_format::flags_v2::kWithCRC;
  header.dump_timestamp = 1700000000;
  header.total_file_size = 123456;
  header.file_crc32 = 0xDEADBEEF;
  header.section_count = 3;
  header.gtid = "3E11FA47-71CA-11E1-9E33-C80AA9429562:42";

  std::ostringstream oss;
  auto write_result = WriteHeaderV2(oss, header);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  std::istringstream iss(oss.str());
  HeaderV2 read_header;
  auto read_result = ReadHeaderV2(iss, read_header);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  EXPECT_EQ(read_header.header_size, header.header_size);
  EXPECT_EQ(read_header.flags, header.flags);
  EXPECT_EQ(read_header.dump_timestamp, header.dump_timestamp);
  EXPECT_EQ(read_header.total_file_size, header.total_file_size);
  EXPECT_EQ(read_header.file_crc32, header.file_crc32);
  EXPECT_EQ(read_header.section_count, header.section_count);
  EXPECT_EQ(read_header.gtid, header.gtid);
}

TEST(DumpFormatV2Test, HeaderV2EmptyGtid) {
  HeaderV2 header;
  header.gtid = "";
  header.section_count = 1;

  std::ostringstream oss;
  ASSERT_TRUE(WriteHeaderV2(oss, header).has_value());

  std::istringstream iss(oss.str());
  HeaderV2 read_header;
  ASSERT_TRUE(ReadHeaderV2(iss, read_header).has_value());
  EXPECT_EQ(read_header.gtid, "");
  EXPECT_EQ(read_header.section_count, 1u);
}

// ============================================================================
// Section Envelope Round-Trip
// ============================================================================

TEST(DumpFormatV2Test, SectionEnvelopeRoundTrip) {
  std::string data = "Hello, section data!";

  std::ostringstream oss;
  auto write_result = WriteSectionEnvelope(oss, dump_format::SectionType::kConfig, data);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  std::istringstream iss(oss.str());
  dump_format::SectionEnvelope envelope;
  auto read_result = ReadSectionEnvelope(iss, envelope);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  EXPECT_EQ(envelope.type, dump_format::SectionType::kConfig);
  EXPECT_EQ(envelope.data_length, data.size());

  // Read actual data and verify CRC
  std::string read_data(envelope.data_length, '\0');
  iss.read(read_data.data(), static_cast<std::streamsize>(envelope.data_length));
  EXPECT_EQ(read_data, data);

  // Verify CRC
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
  uint32_t expected_crc =
      static_cast<uint32_t>(crc32(0, reinterpret_cast<const Bytef*>(data.data()), static_cast<uInt>(data.size())));
  EXPECT_EQ(envelope.crc32, expected_crc);
}

TEST(DumpFormatV2Test, SectionEnvelopeEmptyData) {
  std::string data;

  std::ostringstream oss;
  ASSERT_TRUE(WriteSectionEnvelope(oss, dump_format::SectionType::kStatistics, data).has_value());

  std::istringstream iss(oss.str());
  dump_format::SectionEnvelope envelope;
  ASSERT_TRUE(ReadSectionEnvelope(iss, envelope).has_value());

  EXPECT_EQ(envelope.type, dump_format::SectionType::kStatistics);
  EXPECT_EQ(envelope.data_length, 0u);
}

TEST(DumpFormatV2Test, SectionEnvelopeSize) {
  // Verify envelope is exactly 16 bytes
  std::string data = "test";
  std::ostringstream oss;
  ASSERT_TRUE(WriteSectionEnvelope(oss, dump_format::SectionType::kConfig, data).has_value());

  // Expected size: type(4) + crc32(4) + data_length(8) + data(4) = 20
  EXPECT_EQ(oss.str().size(), dump_format::kSectionEnvelopeSize + data.size());
}

// ============================================================================
// Full V2 Dump Write + Read
// ============================================================================

TEST(DumpFormatV2Test, FullDumpRoundTrip) {
  auto filepath = TempFilePath("full_roundtrip");
  ScopedCleanup cleanup(filepath);

  Config write_config = MakeTestConfig();
  std::string write_gtid = "3E11FA47-71CA-11E1-9E33-C80AA9429562:100";

  // Create an index and docstore containing both normalized and original text.
  Index write_index;
  DocumentStore write_doc_store;
  auto write_doc_id = write_doc_store.AddDocument("article-1", {}, "tokyo tower", "Tokyo ＴＯＷＥＲ");
  ASSERT_TRUE(write_doc_id.has_value());
  ASSERT_TRUE(write_index.AddDocument(*write_doc_id, "tokyo tower"));

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["articles"] = {&write_index, &write_doc_store};

  // Write V2 dump
  auto write_result = WriteDumpV2(filepath, write_gtid, write_config, write_contexts);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  // Verify file exists
  ASSERT_TRUE(std::filesystem::exists(filepath));

  // Read V2 dump
  std::string read_gtid;
  Config read_config;
  Index read_index;
  DocumentStore read_doc_store;

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_index, &read_doc_store};

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  // Verify round-trip
  EXPECT_EQ(read_gtid, write_gtid);
  EXPECT_EQ(read_config.mysql.host, write_config.mysql.host);
  EXPECT_EQ(read_config.mysql.port, write_config.mysql.port);
  EXPECT_EQ(read_config.mysql.database, write_config.mysql.database);
  EXPECT_EQ(read_config.tables.size(), 1u);
  EXPECT_EQ(read_config.tables[0].name, "articles");
  EXPECT_EQ(read_config.tables[0].database, write_config.mysql.database);
  EXPECT_EQ(read_config.api.max_query_length, write_config.api.max_query_length);
  EXPECT_EQ(read_config.memory.verify_text, write_config.memory.verify_text);
  auto read_doc_id = read_doc_store.GetDocId("article-1");
  ASSERT_TRUE(read_doc_id.has_value());
  EXPECT_EQ(read_doc_store.GetNormalizedText(*read_doc_id), std::optional<std::string>("tokyo tower"));
  EXPECT_EQ(read_doc_store.GetOriginalText(*read_doc_id), std::optional<std::string>("Tokyo ＴＯＷＥＲ"));
  EXPECT_EQ(read_index.Count("to"), 1u);
}

TEST(DumpFormatV2Test, GtidAboveV1PathLimitRoundTrips) {
  auto filepath = TempFilePath("large_gtid_roundtrip");
  ScopedCleanup cleanup(filepath);

  Config write_config = MakeTestConfig();
  std::string write_gtid(dump_v1::kMaxPathLength + 1, 'g');

  Index write_index;
  DocumentStore write_doc_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["articles"] = {&write_index, &write_doc_store};

  auto write_result = WriteDumpV2(filepath, write_gtid, write_config, write_contexts);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  std::string read_gtid;
  Config read_config;
  Index read_index;
  DocumentStore read_doc_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_index, &read_doc_store};

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();
  EXPECT_EQ(read_gtid, write_gtid);
}

TEST(DumpFormatV2Test, RejectsGtidAboveV2LimitBeforeWriting) {
  auto filepath = TempFilePath("too_large_gtid");
  ScopedCleanup cleanup(filepath);

  Config write_config = MakeTestConfig();
  std::string write_gtid(kMaxGtidLength + 1, 'g');

  Index write_index;
  DocumentStore write_doc_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["articles"] = {&write_index, &write_doc_store};

  auto write_result = WriteDumpV2(filepath, write_gtid, write_config, write_contexts);
  ASSERT_FALSE(write_result.has_value());
  EXPECT_EQ(write_result.error().code(), mygram::utils::ErrorCode::kStorageDumpWriteError);
  EXPECT_NE(write_result.error().message().find("V2 GTID length exceeds maximum"), std::string::npos);
  EXPECT_FALSE(std::filesystem::exists(filepath));
}

TEST(DumpFormatV2Test, CrossDatabaseSameTableNameRoundTripUsesQualifiedKeys) {
  auto filepath = TempFilePath("cross_database_same_table_roundtrip");
  ScopedCleanup cleanup(filepath);

  Config write_config = MakeTestConfig();
  write_config.mysql.database = "default_db";
  write_config.tables.clear();

  TableConfig live;
  live.name = "articles";
  live.database = "live_db";
  live.primary_key = "id";
  live.text_source.column = "body";
  live.ngram_size = 2;
  live.kanji_ngram_size = 1;
  write_config.tables.push_back(live);

  TableConfig archive = live;
  archive.database = "archive_db";
  write_config.tables.push_back(archive);

  Index live_index(2, 1);
  DocumentStore live_store;
  auto live_doc_id = live_store.AddDocument("live-1", {}, "lively text");
  ASSERT_TRUE(live_doc_id.has_value()) << live_doc_id.error().message();
  ASSERT_TRUE(live_index.AddDocument(*live_doc_id, "lively text"));

  Index archive_index(2, 1);
  DocumentStore archive_store;
  auto archive_doc_id = archive_store.AddDocument("archive-1", {}, "zzzz record");
  ASSERT_TRUE(archive_doc_id.has_value()) << archive_doc_id.error().message();
  ASSERT_TRUE(archive_index.AddDocument(*archive_doc_id, "zzzz record"));

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["live_db.articles"] = {&live_index, &live_store};
  write_contexts["archive_db.articles"] = {&archive_index, &archive_store};

  auto write_result = WriteDumpV2(filepath, "GTID:cross-db", write_config, write_contexts);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  Index read_live_index(2, 1);
  DocumentStore read_live_store;
  Index read_archive_index(2, 1);
  DocumentStore read_archive_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["live_db.articles"] = {&read_live_index, &read_live_store};
  read_contexts["archive_db.articles"] = {&read_archive_index, &read_archive_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  EXPECT_EQ(read_gtid, "GTID:cross-db");
  ASSERT_EQ(read_config.tables.size(), 2u);
  EXPECT_EQ(read_config.tables[0].database, "live_db");
  EXPECT_EQ(read_config.tables[1].database, "archive_db");

  EXPECT_TRUE(read_live_store.GetDocId("live-1").has_value());
  EXPECT_EQ(read_live_store.GetDocId("archive-1"), std::nullopt);
  EXPECT_TRUE(read_archive_store.GetDocId("archive-1").has_value());
  EXPECT_EQ(read_archive_store.GetDocId("live-1"), std::nullopt);
  EXPECT_EQ(read_live_index.Count("li"), 1u);
  EXPECT_EQ(read_live_index.Count("zz"), 0u);
  EXPECT_EQ(read_archive_index.Count("zz"), 1u);
  EXPECT_EQ(read_archive_index.Count("li"), 0u);
}

TEST(DumpFormatV2Test, FullDumpWithStatistics) {
  auto filepath = TempFilePath("with_stats");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  std::string gtid = "GTID:42";
  DumpStatistics stats;
  stats.total_documents = 1000;
  stats.total_terms = 5000;
  stats.total_index_bytes = 1024 * 1024;
  stats.total_docstore_bytes = 2 * 1024 * 1024;
  stats.dump_time_ms = 150;

  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  auto write_result = WriteDumpV2(filepath, gtid, cfg, contexts, &stats);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  // Read back with stats
  std::string read_gtid;
  Config read_config;
  DumpStatistics read_stats;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, &read_stats);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  EXPECT_EQ(read_stats.total_documents, 1000u);
  EXPECT_EQ(read_stats.total_terms, 5000u);
  EXPECT_EQ(read_stats.total_index_bytes, 1024u * 1024);
  EXPECT_EQ(read_stats.total_docstore_bytes, 2u * 1024 * 1024);
  EXPECT_EQ(read_stats.dump_time_ms, 150u);
}

TEST(DumpFormatV2Test, DumpWithoutStatistics) {
  auto filepath = TempFilePath("no_stats");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  auto write_result = WriteDumpV2(filepath, "GTID:1", cfg, contexts);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  // Read back — stats should be untouched
  std::string read_gtid;
  Config read_config;
  DumpStatistics read_stats;
  read_stats.total_documents = 999;  // Should remain unchanged
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, &read_stats);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  // Stats should not have been overwritten (no stats section in dump)
  EXPECT_EQ(read_stats.total_documents, 999u);
}

TEST(DumpFormatV2Test, FailedMultiTableLoadLeavesExistingTablesUnchanged) {
  auto filepath = TempFilePath("failed_multitable_atomicity");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  TableConfig comments = cfg.tables[0];
  comments.name = "comments";
  cfg.tables.push_back(comments);

  Index source_articles_index(2, 1);
  ASSERT_TRUE(source_articles_index.AddDocument(1, "new article text"));
  DocumentStore source_articles_store;
  ASSERT_TRUE(source_articles_store.AddDocument("new-article", {}, "new article text").has_value());
  const auto articles_section = BuildTableSectionData("articles", SerializeIndex(source_articles_index),
                                                      SerializeDocStore(source_articles_store));

  Index source_comments_index(2, 1);
  ASSERT_TRUE(source_comments_index.AddDocument(1, "new comment text"));
  const auto comments_section =
      BuildTableSectionData("comments", SerializeIndex(source_comments_index), "not a valid document store");

  WriteManualV2Dump(filepath, cfg, {articles_section, comments_section});

  DocumentStore existing_articles_store;
  auto old_doc_id = existing_articles_store.AddDocument("old-article", {}, "old article text");
  ASSERT_TRUE(old_doc_id.has_value()) << old_doc_id.error().message();
  Index existing_articles_index(2, 1);
  ASSERT_TRUE(existing_articles_index.AddDocument(*old_doc_id, "old article text"));
  Index existing_comments_index(2, 1);
  DocumentStore existing_comments_store;

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&existing_articles_index, &existing_articles_store};
  read_contexts["comments"] = {&existing_comments_index, &existing_comments_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);

  ASSERT_FALSE(read_result.has_value());
  EXPECT_EQ(existing_articles_store.GetPrimaryKey(*old_doc_id), std::optional<std::string>("old-article"));
  EXPECT_EQ(existing_articles_index.Count("ol"), 1u);
  EXPECT_EQ(existing_articles_index.Count("ne"), 0u);
}

TEST(DumpFormatV2Test, SuccessfulMultiTableLoadReplacesAllTablesTogether) {
  auto filepath = TempFilePath("successful_multitable_atomicity");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  TableConfig comments = cfg.tables[0];
  comments.name = "comments";
  cfg.tables.push_back(comments);

  Index source_articles_index(2, 1);
  ASSERT_TRUE(source_articles_index.AddDocument(1, "new article text"));
  DocumentStore source_articles_store;
  ASSERT_TRUE(source_articles_store.AddDocument("new-article", {}, "new article text").has_value());
  const auto articles_section = BuildTableSectionData("articles", SerializeIndex(source_articles_index),
                                                      SerializeDocStore(source_articles_store));

  Index source_comments_index(2, 1);
  ASSERT_TRUE(source_comments_index.AddDocument(1, "new comment text"));
  DocumentStore source_comments_store;
  ASSERT_TRUE(source_comments_store.AddDocument("new-comment", {}, "new comment text").has_value());
  const auto comments_section = BuildTableSectionData("comments", SerializeIndex(source_comments_index),
                                                      SerializeDocStore(source_comments_store));

  WriteManualV2Dump(filepath, cfg, {articles_section, comments_section});

  DocumentStore existing_articles_store;
  auto old_article_doc_id = existing_articles_store.AddDocument("old-article", {}, "old article text");
  ASSERT_TRUE(old_article_doc_id.has_value()) << old_article_doc_id.error().message();
  Index existing_articles_index(2, 1);
  ASSERT_TRUE(existing_articles_index.AddDocument(*old_article_doc_id, "old article text"));

  DocumentStore existing_comments_store;
  auto old_comment_doc_id = existing_comments_store.AddDocument("old-comment", {}, "old comment text");
  ASSERT_TRUE(old_comment_doc_id.has_value()) << old_comment_doc_id.error().message();
  Index existing_comments_index(2, 1);
  ASSERT_TRUE(existing_comments_index.AddDocument(*old_comment_doc_id, "old comment text"));

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["comments"] = {&existing_comments_index, &existing_comments_store};
  read_contexts["articles"] = {&existing_articles_index, &existing_articles_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);

  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();
  EXPECT_EQ(existing_articles_store.GetDocId("old-article"), std::nullopt);
  EXPECT_EQ(existing_comments_store.GetDocId("old-comment"), std::nullopt);
  EXPECT_TRUE(existing_articles_store.GetDocId("new-article").has_value());
  EXPECT_TRUE(existing_comments_store.GetDocId("new-comment").has_value());
  EXPECT_EQ(existing_articles_index.Count("ne"), 1u);
  EXPECT_EQ(existing_comments_index.Count("ne"), 1u);
  EXPECT_EQ(existing_articles_index.Count("ol"), 0u);
  EXPECT_EQ(existing_comments_index.Count("ol"), 0u);
}

TEST(DumpFormatV2Test, LoadFailsWhenConfiguredTableIsMissingFromDump) {
  auto filepath = TempFilePath("missing_configured_table");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index source_index(2, 1);
  DocumentStore source_store;
  const auto articles_section =
      BuildTableSectionData("articles", SerializeIndex(source_index), SerializeDocStore(source_store));
  WriteManualV2Dump(filepath, cfg, {articles_section});

  Index articles_index(2, 1);
  DocumentStore articles_store;
  Index comments_index(2, 1);
  DocumentStore comments_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&articles_index, &articles_store};
  read_contexts["comments"] = {&comments_index, &comments_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);

  ASSERT_FALSE(read_result.has_value());
  EXPECT_NE(read_result.error().message().find("Missing configured tables"), std::string::npos);
}

TEST(DumpFormatV2Test, LoadFailsWhenDumpContainsUnexpectedTable) {
  auto filepath = TempFilePath("unexpected_dump_table");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  TableConfig comments = cfg.tables[0];
  comments.name = "comments";
  cfg.tables.push_back(comments);

  Index source_articles_index(2, 1);
  DocumentStore source_articles_store;
  const auto articles_section = BuildTableSectionData("articles", SerializeIndex(source_articles_index),
                                                      SerializeDocStore(source_articles_store));
  Index source_comments_index(2, 1);
  DocumentStore source_comments_store;
  const auto comments_section = BuildTableSectionData("comments", SerializeIndex(source_comments_index),
                                                      SerializeDocStore(source_comments_store));
  WriteManualV2Dump(filepath, cfg, {articles_section, comments_section});

  Index articles_index(2, 1);
  ASSERT_TRUE(articles_index.AddDocument(1, "old article text"));
  DocumentStore articles_store;
  ASSERT_TRUE(articles_store.AddDocument("old-article", {}, "old article text").has_value());
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&articles_index, &articles_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);

  ASSERT_FALSE(read_result.has_value());
  EXPECT_NE(read_result.error().message().find("unexpected dump tables"), std::string::npos);
  EXPECT_EQ(articles_index.Count("ol"), 1u);
}

// ============================================================================
// Version Dispatch (V1 Backward Compatibility)
// ============================================================================

TEST(DumpFormatV2Test, DispatchReadsV1File) {
  auto filepath = TempFilePath("v1_compat");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  // Write a V1 dump
  Config cfg = MakeTestConfig();
  std::string gtid = "V1_GTID:42";
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  auto write_result = dump_v1::WriteDumpV1(filepath, gtid, cfg, contexts);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  // Read through dispatch (should detect V1 and use V1 reader)
  std::string read_gtid;
  Config read_config;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};

  auto read_result = ReadDump(filepath, read_gtid, read_config, read_contexts);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  EXPECT_EQ(read_gtid, gtid);
  EXPECT_EQ(read_config.mysql.host, cfg.mysql.host);
  EXPECT_EQ(read_config.memory.verify_text, cfg.memory.verify_text);

  cleanup();
}

TEST(DumpFormatV2Test, LegacyV2WithoutCompatibilityMetadataLeavesVerifyTextUnknown) {
  const auto filepath = TempFilePath("legacy_v2_without_compatibility_metadata");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index source_index;
  DocumentStore source_store;
  WriteManualV2Dump(filepath, cfg,
                    {BuildTableSectionData("articles", SerializeIndex(source_index), SerializeDocStore(source_store))});

  std::string gtid;
  Config loaded_config;
  Index loaded_index;
  DocumentStore loaded_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{
      {"articles", {&loaded_index, &loaded_store}}};
  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts);
  ASSERT_TRUE(result.has_value()) << result.error().message();
  EXPECT_TRUE(loaded_config.memory.verify_text.empty());
}

TEST(DumpFormatV2Test, V1LoadFailsWhenConfiguredTableIsMissingFromDump) {
  auto filepath = TempFilePath("v1_missing_configured_table");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index source_index;
  DocumentStore source_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["articles"] = {&source_index, &source_store};
  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "V1_GTID:1", cfg, write_contexts).has_value());

  Index read_articles_index;
  DocumentStore read_articles_store;
  Index read_comments_index;
  DocumentStore read_comments_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_articles_index, &read_articles_store};
  read_contexts["comments"] = {&read_comments_index, &read_comments_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = dump_v1::ReadDumpV1(filepath, read_gtid, read_config, read_contexts);
  ASSERT_FALSE(read_result.has_value());
  EXPECT_NE(read_result.error().message().find("missing=comments"), std::string::npos);
}

TEST(DumpFormatV2Test, V1LoadFailsWhenDumpContainsUnexpectedTableAndLeavesExistingUnchanged) {
  auto filepath = TempFilePath("v1_unexpected_dump_table");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  TableConfig comments = cfg.tables[0];
  comments.name = "comments";
  cfg.tables.push_back(comments);

  Index source_articles_index(2, 1);
  ASSERT_TRUE(source_articles_index.AddDocument(1, "new article text"));
  DocumentStore source_articles_store;
  ASSERT_TRUE(source_articles_store.AddDocument("new-article", {}, "new article text").has_value());
  Index source_comments_index(2, 1);
  ASSERT_TRUE(source_comments_index.AddDocument(1, "new comment text"));
  DocumentStore source_comments_store;
  ASSERT_TRUE(source_comments_store.AddDocument("new-comment", {}, "new comment text").has_value());

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["articles"] = {&source_articles_index, &source_articles_store};
  write_contexts["comments"] = {&source_comments_index, &source_comments_store};
  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "V1_GTID:1", cfg, write_contexts).has_value());

  DocumentStore existing_articles_store;
  auto old_doc_id = existing_articles_store.AddDocument("old-article", {}, "old article text");
  ASSERT_TRUE(old_doc_id.has_value()) << old_doc_id.error().message();
  Index existing_articles_index(2, 1);
  ASSERT_TRUE(existing_articles_index.AddDocument(*old_doc_id, "old article text"));

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&existing_articles_index, &existing_articles_store};

  std::string read_gtid;
  Config read_config;
  auto read_result = dump_v1::ReadDumpV1(filepath, read_gtid, read_config, read_contexts);
  ASSERT_FALSE(read_result.has_value());
  EXPECT_NE(read_result.error().message().find("unexpected=comments"), std::string::npos);
  EXPECT_EQ(existing_articles_store.GetPrimaryKey(*old_doc_id), std::optional<std::string>("old-article"));
  EXPECT_EQ(existing_articles_index.Count("ol"), 1u);
  EXPECT_EQ(existing_articles_index.Count("ne"), 0u);
}

TEST(DumpFormatV2Test, DispatchV1RunsConfigValidatorBeforeApplyingTables) {
  auto filepath = TempFilePath("v1_config_validator");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index source_index(2, 1);
  ASSERT_TRUE(source_index.AddDocument(1, "new article text"));
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("new-article", {}, "new article text").has_value());

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> write_contexts;
  write_contexts["articles"] = {&source_index, &source_store};
  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "V1_GTID:1", cfg, write_contexts).has_value());

  DocumentStore existing_store;
  auto old_doc_id = existing_store.AddDocument("old-article", {}, "old article text");
  ASSERT_TRUE(old_doc_id.has_value()) << old_doc_id.error().message();
  Index existing_index(2, 1);
  ASSERT_TRUE(existing_index.AddDocument(*old_doc_id, "old article text"));

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&existing_index, &existing_store};

  bool validator_called = false;
  std::string read_gtid;
  Config read_config;
  auto read_result = ReadDump(
      filepath, read_gtid, read_config, read_contexts, nullptr, nullptr, nullptr, [&](const Config& loaded_config) {
        validator_called = true;
        EXPECT_EQ(loaded_config.tables.size(), 1u);
        return mygram::utils::MakeUnexpected(
            mygram::utils::MakeError(mygram::utils::ErrorCode::kStorageDumpReadError, "validator rejected"));
      });

  ASSERT_FALSE(read_result.has_value());
  EXPECT_TRUE(validator_called);
  EXPECT_EQ(existing_store.GetPrimaryKey(*old_doc_id), std::optional<std::string>("old-article"));
  EXPECT_EQ(existing_index.Count("ol"), 1u);
  EXPECT_EQ(existing_index.Count("ne"), 0u);
}

TEST(DumpFormatV2Test, DispatchReadsV2File) {
  auto filepath = TempFilePath("v2_dispatch");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  Config cfg = MakeTestConfig();
  std::string gtid = "V2_GTID:100";
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  auto write_result = WriteDump(filepath, gtid, cfg, contexts);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  std::string read_gtid;
  Config read_config;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};

  auto read_result = ReadDump(filepath, read_gtid, read_config, read_contexts);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();

  EXPECT_EQ(read_gtid, gtid);

  cleanup();
}

TEST(DumpFormatV2Test, WriteDumpReportsTableProgressAsTablesBegin) {
  auto filepath = TempFilePath("progress_callback");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index articles_idx;
  DocumentStore articles_ds;
  Index comments_idx;
  DocumentStore comments_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&articles_idx, &articles_ds};
  contexts["comments"] = {&comments_idx, &comments_ds};

  std::vector<std::pair<std::string, size_t>> progress_calls;
  auto result = WriteDump(filepath, "GTID:progress", cfg, contexts, nullptr, nullptr,
                          [&](const std::string& table_name, size_t tables_processed) {
                            progress_calls.emplace_back(table_name, tables_processed);
                          });

  ASSERT_TRUE(result.has_value()) << result.error().message();
  ASSERT_EQ(progress_calls.size(), contexts.size());

  std::unordered_map<std::string, size_t> processed_by_table;
  for (const auto& [table_name, tables_processed] : progress_calls) {
    processed_by_table[table_name] = tables_processed;
  }

  ASSERT_NE(processed_by_table.find("articles"), processed_by_table.end());
  ASSERT_NE(processed_by_table.find("comments"), processed_by_table.end());
  EXPECT_NE(processed_by_table["articles"], processed_by_table["comments"]);
  EXPECT_LT(processed_by_table["articles"], contexts.size());
  EXPECT_LT(processed_by_table["comments"], contexts.size());
}

// ============================================================================
// Integrity Verification
// ============================================================================

TEST(DumpFormatV2Test, IntegrityVerificationPasses) {
  auto filepath = TempFilePath("integrity_ok");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDump(filepath, "GTID:1", cfg, contexts).has_value());

  dump_format::IntegrityError error;
  auto result = VerifyDumpIntegrity(filepath, error);
  ASSERT_TRUE(result.has_value()) << error.message;
  EXPECT_EQ(error.type, dump_format::CRCErrorType::None);
}

TEST(DumpFormatV2Test, V2SectionLengthLimitIsInclusiveAndFixed) {
  EXPECT_TRUE(dump_format_limits::container::IsValidV2SectionDataLength(kMaxSectionDataLength));
  EXPECT_FALSE(dump_format_limits::container::IsValidV2SectionDataLength(kMaxSectionDataLength + 1));
}

TEST(DumpFormatV2Test, SaveRejectsConfigSectionAboveConfiguredLimitWithoutReplacingTarget) {
  const auto filepath = TempFilePath("save_config_section_ceiling");
  ScopedCleanup cleanup(filepath);
  const std::string previous_contents = "previous-good-dump";
  WriteFileBytes(filepath, std::vector<char>(previous_contents.begin(), previous_contents.end()));

  Index index;
  DocumentStore store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &store}}};
  const RestoreLimits limits{16 * 1024 * 1024, 1};
  const auto result = WriteDumpV2(filepath, "", MakeTestConfig(), contexts, nullptr, nullptr, {}, limits);

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Config section"), std::string::npos) << result.error().message();
  const auto bytes = ReadFileBytes(filepath);
  EXPECT_EQ(std::string(bytes.begin(), bytes.end()), previous_contents);
}

TEST(DumpFormatV2Test, V2ConfigCanExceedV1CombinedConfigLimit) {
  const auto filepath = TempFilePath("v2_config_above_v1_limit");
  ScopedCleanup cleanup(filepath);
  Config config = MakeTestConfig();
  config.network.allow_cidrs.assign(4097, std::string(kMaxConfigValueLength, 'x'));
  Index index;
  DocumentStore store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &store}}};

  const auto result = WriteDumpV2(filepath, "", config, contexts);
  ASSERT_TRUE(result.has_value()) << result.error().message();
  EXPECT_GT(std::filesystem::file_size(filepath), dump_format_limits::container::kMaxConfigSectionLength);
}

TEST(DumpFormatV2Test, SaveRejectsOverLengthTableContextNameWithoutReplacingTarget) {
  const auto filepath = TempFilePath("save_table_context_name_ceiling");
  ScopedCleanup cleanup(filepath);
  const std::string previous_contents = "previous-good-dump";
  WriteFileBytes(filepath, std::vector<char>(previous_contents.begin(), previous_contents.end()));

  Index index;
  DocumentStore store;
  const std::string table_name(dump_format_limits::container::kMaxTableContextNameLength + 1, 't');
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{table_name, {&index, &store}}};
  const auto result = WriteDumpV2(filepath, "", MakeTestConfig(), contexts);

  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Table context name"), std::string::npos) << result.error().message();
  const auto bytes = ReadFileBytes(filepath);
  EXPECT_EQ(std::string(bytes.begin(), bytes.end()), previous_contents);
}

TEST(DumpFormatV2Test, VerifyRejectsSectionAboveConfiguredRestoreLimitBeforeMaterializingIt) {
  const auto filepath = TempFilePath("verify_section_restore_limit");
  ScopedCleanup cleanup(filepath);
  const std::vector<std::pair<dump_format::SectionType, std::string>> sections = {
      {dump_format::SectionType::kConfig, std::string(4096, 'x')}};
  WriteCustomV2Dump(filepath, sections);

  dump_format::IntegrityError error;
  const RestoreLimits limits{/*memory_budget_bytes=*/8192, /*max_section_bytes=*/1024};
  const auto result = VerifyDumpIntegrity(filepath, error, limits);

  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(error.type, dump_format::CRCErrorType::SectionCRC);
  EXPECT_NE(error.message.find("dump.restore_max_section_mb"), std::string::npos) << error.message;
}

TEST(DumpFormatV2Test, V1OnlyMetadataApisRejectV2WithoutMisparsingHeader) {
  const auto filepath = TempFilePath("v1_api_rejects_v2");
  ScopedCleanup cleanup(filepath);
  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&idx, &store}}};
  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:v2", cfg, contexts).has_value());

  dump_format::IntegrityError integrity_error;
  auto verify = dump_v1::VerifyDumpIntegrity(filepath, integrity_error);
  ASSERT_FALSE(verify.has_value());
  EXPECT_EQ(verify.error().code(), mygramdb::utils::ErrorCode::kStorageVersionMismatch);
  EXPECT_NE(integrity_error.message.find("cannot read dump version 2"), std::string::npos);

  dump_v1::DumpInfo info;
  auto get_info = dump_v1::GetDumpInfo(filepath, info);
  ASSERT_FALSE(get_info.has_value());
  EXPECT_EQ(get_info.error().code(), mygramdb::utils::ErrorCode::kStorageVersionMismatch);
}

TEST(DumpFormatV2Test, IntegrityVerificationV1) {
  auto filepath = TempFilePath("integrity_v1");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "GTID:1", cfg, contexts).has_value());

  dump_format::IntegrityError error;
  auto result = VerifyDumpIntegrity(filepath, error);
  ASSERT_TRUE(result.has_value()) << error.message;
  EXPECT_EQ(error.type, dump_format::CRCErrorType::None);
}

TEST(DumpFormatV2Test, FileCRCCorruptionDetected) {
  auto filepath = TempFilePath("crc_corrupt");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDump(filepath, "GTID:1", cfg, contexts).has_value());

  // Corrupt a byte in the middle of the file
  {
    std::fstream fs(filepath, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(fs.good());
    fs.seekg(0, std::ios::end);
    auto size = fs.tellg();
    // Corrupt byte at file midpoint (avoiding header CRC field)
    auto corrupt_pos = size / 2;
    fs.seekp(corrupt_pos);
    char byte = 0;
    fs.read(&byte, 1);
    byte ^= 0xFF;  // Flip all bits
    fs.seekp(corrupt_pos);
    fs.write(&byte, 1);
  }

  dump_format::IntegrityError error;
  auto result = VerifyDumpIntegrity(filepath, error);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(error.type, dump_format::CRCErrorType::FileCRC);

  cleanup();
}

TEST(DumpFormatV2Test, VerifyRejectsDeclaredSectionCountPastEndWithValidFileCrc) {
  auto filepath = TempFilePath("verify_section_count_past_end");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:section-count", cfg, contexts).has_value());

  auto file_data = ReadFileBytes(filepath);
  uint32_t section_count = 0;
  std::memcpy(&section_count, &file_data[static_cast<size_t>(kV2HeaderSectionCountOffset)], sizeof(section_count));
  ++section_count;
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderSectionCountOffset)], &section_count, sizeof(section_count));
  RewriteFileCrc(file_data);
  WriteFileBytes(filepath, file_data);

  dump_format::IntegrityError error;
  auto result = VerifyDumpIntegrity(filepath, error);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(error.type, dump_format::CRCErrorType::SectionCRC);
  EXPECT_NE(error.message.find("section envelope"), std::string::npos) << error.message;
}

TEST(DumpFormatV2Test, GetDumpInfoRejectsDeclaredSectionCountPastEnd) {
  auto filepath = TempFilePath("info_section_count_past_end");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:section-count-info", cfg, contexts).has_value());

  auto file_data = ReadFileBytes(filepath);
  uint32_t section_count = 0;
  std::memcpy(&section_count, &file_data[static_cast<size_t>(kV2HeaderSectionCountOffset)], sizeof(section_count));
  ++section_count;
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderSectionCountOffset)], &section_count, sizeof(section_count));
  RewriteFileCrc(file_data);
  WriteFileBytes(filepath, file_data);

  DumpV2Info info;
  auto result = GetDumpInfo(filepath, info);
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("section envelope"), std::string::npos) << result.error().message();
}

TEST(DumpFormatV2Test, ReadRejectsZeroTotalFileSizeHeader) {
  auto filepath = TempFilePath("zero_total_file_size");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};
  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:1", cfg, contexts).has_value());

  {
    std::fstream fs(filepath, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(fs.good());
    fs.seekp(kV2HeaderTotalFileSizeOffset);
    uint64_t zero = 0;
    ASSERT_TRUE(WriteBinary(fs, zero));
  }

  std::string read_gtid;
  Config read_config;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};
  dump_format::IntegrityError error;

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, nullptr, nullptr, &error);
  EXPECT_FALSE(read_result.has_value());
  EXPECT_EQ(error.type, dump_format::CRCErrorType::FileCRC);
  EXPECT_NE(error.message.find("total_file_size is zero"), std::string::npos);
}

TEST(DumpFormatV2Test, ReadRejectsZeroFileCrcWhenCrcFlagSet) {
  auto filepath = TempFilePath("zero_file_crc");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};
  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:1", cfg, contexts).has_value());

  {
    std::fstream fs(filepath, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(fs.good());
    fs.seekp(kV2HeaderFileCRC32Offset);
    uint32_t zero = 0;
    ASSERT_TRUE(WriteBinary(fs, zero));
  }

  std::string read_gtid;
  Config read_config;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};
  dump_format::IntegrityError error;

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, nullptr, nullptr, &error);
  EXPECT_FALSE(read_result.has_value());
  EXPECT_EQ(error.type, dump_format::CRCErrorType::FileCRC);
  EXPECT_NE(error.message.find("CRC32 checksum mismatch"), std::string::npos);
}

TEST(DumpFormatV2Test, ReadAndVerifyRejectV2WithoutRequiredFileCrcFlag) {
  const auto filepath = TempFilePath("missing_file_crc_flag");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index source_index;
  DocumentStore source_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:crc-flag", cfg, source_contexts).has_value());

  auto file_data = ReadFileBytes(filepath);
  constexpr size_t kV2HeaderFlagsOffset = 12;
  uint32_t flags = 0;
  std::memcpy(&flags, &file_data[kV2HeaderFlagsOffset], sizeof(flags));
  flags &= ~static_cast<uint32_t>(dump_format::flags_v2::kWithCRC);
  std::memcpy(&file_data[kV2HeaderFlagsOffset], &flags, sizeof(flags));
  RewriteFileCrc(file_data);
  WriteFileBytes(filepath, file_data);

  std::string read_gtid = "unchanged";
  Config read_config;
  read_config.mysql.host = "unchanged-host";
  Index read_index;
  DocumentStore read_store;
  ASSERT_TRUE(read_store.AddDocument("preserved"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts{
      {"articles", {&read_index, &read_store}}};
  dump_format::IntegrityError load_error;

  const auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, nullptr, nullptr, &load_error);
  ASSERT_FALSE(read_result.has_value());
  EXPECT_EQ(read_result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_EQ(load_error.type, dump_format::CRCErrorType::FileCRC);
  EXPECT_NE(load_error.message.find("file CRC32 is required"), std::string::npos);
  EXPECT_EQ(read_gtid, "unchanged");
  EXPECT_EQ(read_config.mysql.host, "unchanged-host");
  EXPECT_TRUE(read_store.GetDocId("preserved").has_value());

  dump_format::IntegrityError verify_error;
  const auto verify_result = VerifyDumpIntegrity(filepath, verify_error);
  EXPECT_FALSE(verify_result.has_value());
  EXPECT_EQ(verify_result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_EQ(verify_error.type, dump_format::CRCErrorType::FileCRC);
  EXPECT_NE(verify_error.message.find("file CRC32 is required"), std::string::npos);
}

TEST(DumpFormatV2Test, ReadAndVerifyRejectValidTrailingSectionWithoutLiveMutation) {
  const auto filepath = TempFilePath("trailing_unknown_section");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  Index source_index;
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("from-dump", {}, "new value"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:trailing-section", cfg, source_contexts).has_value());

  auto file_data = ReadFileBytes(filepath);
  AppendUnknownSectionWithoutChangingCount(file_data, "valid uncounted section");
  WriteFileBytes(filepath, file_data);

  std::string read_gtid = "unchanged";
  Config read_config;
  read_config.mysql.host = "unchanged-host";
  Index read_index;
  DocumentStore read_store;
  ASSERT_TRUE(read_store.AddDocument("preserved", {}, "old value"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts{
      {"articles", {&read_index, &read_store}}};
  dump_format::IntegrityError load_error;

  const auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, nullptr, nullptr, &load_error);
  ASSERT_FALSE(read_result.has_value());
  EXPECT_EQ(read_result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_EQ(load_error.type, dump_format::CRCErrorType::SectionCRC);
  EXPECT_NE(load_error.message.find("does not consume the entire file"), std::string::npos);
  EXPECT_EQ(read_gtid, "unchanged");
  EXPECT_EQ(read_config.mysql.host, "unchanged-host");
  EXPECT_TRUE(read_store.GetDocId("preserved").has_value());
  EXPECT_FALSE(read_store.GetDocId("from-dump").has_value());

  dump_format::IntegrityError verify_error;
  const auto verify_result = VerifyDumpIntegrity(filepath, verify_error);
  EXPECT_FALSE(verify_result.has_value());
  EXPECT_EQ(verify_result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_EQ(verify_error.type, dump_format::CRCErrorType::SectionCRC);
  EXPECT_NE(verify_error.message.find("does not consume the entire file"), std::string::npos);
}

TEST(DumpFormatV2Test, SectionCRCCorruptionDetected) {
  auto filepath = TempFilePath("section_crc_corrupt");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:1", cfg, contexts).has_value());

  // Read the file, find the first section envelope, corrupt its CRC,
  // then recalculate file-level CRC to bypass file-level check
  {
    std::fstream fs(filepath, std::ios::in | std::ios::out | std::ios::binary);
    ASSERT_TRUE(fs.good());

    // Skip to after header to find first section envelope
    // magic(4) + version(4) = 8, then read V2 header
    fs.seekg(8);
    HeaderV2 header;
    ASSERT_TRUE(ReadHeaderV2(fs, header).has_value());

    // Now at start of first section envelope
    auto section_start = fs.tellg();
    // Section envelope: type(4) + crc32(4) + data_length(8)
    // Corrupt the CRC field (offset +4 from section start)
    auto crc_pos = static_cast<std::streamoff>(section_start) + 4;
    fs.seekg(crc_pos);
    uint32_t original_crc = 0;
    ReadBinary(fs, original_crc);
    uint32_t bad_crc = original_crc ^ 0xFFFFFFFF;
    fs.seekp(crc_pos);
    WriteBinary(fs, bad_crc);
    fs.close();

    // Now recalculate file-level CRC so file-level check passes
    std::ifstream ifs(filepath, std::ios::binary | std::ios::ate);
    auto file_size = static_cast<uint64_t>(ifs.tellg());
    ifs.seekg(0);

    // Read entire file, zero out file CRC field, compute CRC
    std::vector<char> file_data(file_size);
    ifs.read(file_data.data(), static_cast<std::streamsize>(file_size));
    ifs.close();

    // Zero out file CRC field at kV2HeaderFileCRC32Offset
    auto file_crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
    std::memset(&file_data[file_crc_offset], 0, 4);

    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    uint32_t new_file_crc =
        static_cast<uint32_t>(crc32(0, reinterpret_cast<const Bytef*>(file_data.data()), static_cast<uInt>(file_size)));

    // Write new file CRC
    std::fstream fs2(filepath, std::ios::in | std::ios::out | std::ios::binary);
    fs2.seekp(kV2HeaderFileCRC32Offset);
    WriteBinary(fs2, new_file_crc);
    fs2.close();
  }

  // Now try to read — should fail at section CRC level without publishing the
  // unvalidated header GTID to the caller.
  std::string read_gtid = "unchanged";
  Config read_config;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};
  dump_format::IntegrityError error;

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts, nullptr, nullptr, &error);
  EXPECT_FALSE(read_result.has_value());
  EXPECT_EQ(error.type, dump_format::CRCErrorType::SectionCRC);
  EXPECT_EQ(read_gtid, "unchanged");

  cleanup();
}

// ============================================================================
// DumpInfo
// ============================================================================

TEST(DumpFormatV2Test, GetDumpInfoV2) {
  auto filepath = TempFilePath("info_v2");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  Config cfg = MakeTestConfig();
  DumpStatistics stats;
  stats.total_documents = 500;
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:50", cfg, contexts, &stats).has_value());

  DumpV2Info info;
  auto result = GetDumpInfo(filepath, info);
  ASSERT_TRUE(result.has_value()) << result.error().message();

  EXPECT_EQ(info.version, 2u);
  EXPECT_EQ(info.gtid, "GTID:50");
  EXPECT_EQ(info.table_count, 1u);
  EXPECT_TRUE(info.has_statistics);
  EXPECT_GT(info.file_size, 0u);
  EXPECT_GT(info.timestamp, 0u);
  // Config + CompatibilityMetadata + Statistics + 1 TableData = 4 sections
  EXPECT_EQ(info.section_count, 4u);
  EXPECT_EQ(info.section_types.size(), 4u);
  EXPECT_EQ(info.section_types[0], dump_format::SectionType::kConfig);
  EXPECT_EQ(info.section_types[1], dump_format::SectionType::kCompatibilityMetadata);
  EXPECT_EQ(info.section_types[2], dump_format::SectionType::kStatistics);
  EXPECT_EQ(info.section_types[3], dump_format::SectionType::kTableData);

  cleanup();
}

TEST(DumpFormatV2Test, GetDumpInfoV1) {
  auto filepath = TempFilePath("info_v1");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "V1_GTID", cfg, contexts).has_value());

  DumpV2Info info;
  auto result = GetDumpInfo(filepath, info);
  ASSERT_TRUE(result.has_value()) << result.error().message();

  EXPECT_EQ(info.version, 1u);
  EXPECT_EQ(info.gtid, "V1_GTID");
  EXPECT_EQ(info.table_count, 1u);
  EXPECT_EQ(info.section_count, 0u);  // V1 has no sections
  EXPECT_TRUE(info.section_types.empty());

  cleanup();
}

// ============================================================================
// Unknown Section Skipping (Forward Compatibility)
// ============================================================================

TEST(DumpFormatV2Test, UnknownSectionSkipped) {
  auto filepath = TempFilePath("unknown_section");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  // Write a V2 dump normally
  Config cfg = MakeTestConfig();
  Index idx;
  DocumentStore ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  contexts["articles"] = {&idx, &ds};

  ASSERT_TRUE(WriteDumpV2(filepath, "GTID:1", cfg, contexts).has_value());

  // Read the file, insert a fake section between Config and TableData,
  // update section_count, recalculate file CRC
  std::vector<char> file_data;
  {
    std::ifstream ifs(filepath, std::ios::binary | std::ios::ate);
    auto size = static_cast<size_t>(ifs.tellg());
    file_data.resize(size);
    ifs.seekg(0);
    ifs.read(file_data.data(), static_cast<std::streamsize>(size));
  }

  // Find the position after the first section (Config)
  // Skip: magic(4) + version(4) + header
  size_t pos = 8;  // After fixed header

  // Read header_size to skip header
  uint32_t header_size = 0;
  std::memcpy(&header_size, &file_data[pos], 4);

  // The V2 header starts at pos=8, and its total byte size includes header_size field (4)
  // but header_size value = 4+4+8+8+4+4+4+gtid.size()
  // We need to skip the entire header. Let's parse it:
  // header_size(4) + flags(4) + timestamp(8) + file_size(8) + crc(4) + section_count(4) + gtid_len(4) + gtid(N)
  pos += 4;  // header_size
  pos += 4;  // flags
  pos += 8;  // timestamp
  pos += 8;  // file_size
  pos += 4;  // crc
  pos += 4;  // section_count
  uint32_t gtid_len = 0;
  std::memcpy(&gtid_len, &file_data[pos], 4);
  pos += 4 + gtid_len;

  // Now at start of first section. Read it to find where it ends.
  // type(4) + crc(4) + data_length(8)
  uint64_t first_data_length = 0;
  std::memcpy(&first_data_length, &file_data[pos + 8], 8);
  size_t first_section_end = pos + 16 + static_cast<size_t>(first_data_length);

  // Create a fake unknown section (type=99)
  std::string fake_payload = "fake unknown section data";
  std::ostringstream fake_section_stream;
  uint32_t fake_type = 99;
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
  uint32_t fake_crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(fake_payload.data()), static_cast<uInt>(fake_payload.size())));
  auto fake_len = static_cast<uint64_t>(fake_payload.size());
  WriteBinary(fake_section_stream, fake_type);
  WriteBinary(fake_section_stream, fake_crc);
  WriteBinary(fake_section_stream, fake_len);
  fake_section_stream.write(fake_payload.data(), static_cast<std::streamsize>(fake_payload.size()));
  std::string fake_section = fake_section_stream.str();

  // Insert fake section after first section
  std::vector<char> new_file_data;
  new_file_data.insert(new_file_data.end(), file_data.begin(),
                       file_data.begin() + static_cast<long>(first_section_end));
  new_file_data.insert(new_file_data.end(), fake_section.begin(), fake_section.end());
  new_file_data.insert(new_file_data.end(), file_data.begin() + static_cast<long>(first_section_end), file_data.end());

  // Update section_count (+1)
  size_t section_count_offset = static_cast<size_t>(kV2HeaderSectionCountOffset);
  uint32_t old_section_count = 0;
  std::memcpy(&old_section_count, &new_file_data[section_count_offset], 4);
  uint32_t new_section_count = old_section_count + 1;
  std::memcpy(&new_file_data[section_count_offset], &new_section_count, 4);

  // Update total_file_size
  auto new_total_size = static_cast<uint64_t>(new_file_data.size());
  size_t file_size_offset = static_cast<size_t>(kV2HeaderTotalFileSizeOffset);
  std::memcpy(&new_file_data[file_size_offset], &new_total_size, 8);

  // Recalculate file CRC (zero out CRC field, compute, write back)
  size_t file_crc_offset = static_cast<size_t>(kV2HeaderFileCRC32Offset);
  std::memset(&new_file_data[file_crc_offset], 0, 4);
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
  uint32_t new_crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(new_file_data.data()), static_cast<uInt>(new_file_data.size())));
  std::memcpy(&new_file_data[file_crc_offset], &new_crc, 4);

  // Write modified file
  {
    std::ofstream ofs(filepath, std::ios::binary | std::ios::trunc);
    ofs.write(new_file_data.data(), static_cast<std::streamsize>(new_file_data.size()));
  }

  // Read through dispatch — should succeed, skipping the unknown section
  std::string read_gtid;
  Config read_config;
  Index read_idx;
  DocumentStore read_ds;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  read_contexts["articles"] = {&read_idx, &read_ds};

  auto read_result = ReadDump(filepath, read_gtid, read_config, read_contexts);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();
  EXPECT_EQ(read_gtid, "GTID:1");

  dump_format::IntegrityError verify_error;
  auto verify_result = VerifyDumpIntegrity(filepath, verify_error);
  ASSERT_TRUE(verify_result.has_value()) << verify_error.message;
  EXPECT_EQ(verify_error.type, dump_format::CRCErrorType::None);

  // DumpInfo should show the unknown section
  DumpV2Info info;
  ASSERT_TRUE(GetDumpInfo(filepath, info).has_value());
  EXPECT_EQ(info.section_count, new_section_count);
  // Should contain Config, unknown(99), CompatibilityMetadata, TableData
  ASSERT_EQ(info.section_types.size(), 4u);
  EXPECT_EQ(static_cast<uint32_t>(info.section_types[1]), 99u);

  cleanup();
}

// ============================================================================
// Invalid Magic Number
// ============================================================================

TEST(DumpFormatV2Test, InvalidMagicNumber) {
  auto filepath = TempFilePath("bad_magic");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  // Write garbage
  {
    std::ofstream ofs(filepath, std::ios::binary);
    ofs.write("XXXX", 4);
    uint32_t version = 2;
    WriteBinary(ofs, version);
  }

  std::string gtid;
  Config cfg;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  auto result = ReadDump(filepath, gtid, cfg, contexts);
  EXPECT_FALSE(result.has_value());

  cleanup();
}

TEST(DumpFormatV2Test, UnsupportedVersion) {
  auto filepath = TempFilePath("bad_version");
  auto cleanup = [&]() { CleanupFile(filepath); };
  cleanup();

  {
    std::ofstream ofs(filepath, std::ios::binary);
    ofs.write(dump_format::kMagicNumber.data(), 4);
    uint32_t version = 99;
    WriteBinary(ofs, version);
  }

  std::string gtid;
  Config cfg;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  auto result = ReadDump(filepath, gtid, cfg, contexts);
  EXPECT_FALSE(result.has_value());

  cleanup();
}

TEST(DumpFormatV2Test, TinyFileWithHugeSectionLengthFailsBeforePayloadAllocation) {
  const auto filepath = TempFilePath("huge_section_length");
  CleanupFile(filepath);
  Config config = MakeTestConfig();
  Index source_index;
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("pk", {}, "text"));
  WriteManualV2Dump(filepath, config,
                    {BuildTableSectionData("articles", SerializeIndex(source_index), SerializeDocStore(source_store))});

  auto bytes = ReadFileBytes(filepath);
  ASSERT_GT(bytes.size(), 64u);
  uint32_t header_size = 0;
  std::memcpy(&header_size, &bytes[8], sizeof(header_size));
  const size_t first_envelope = 8 + header_size;
  const uint64_t impossible_length = 1024ULL * 1024 * 1024;
  std::memcpy(&bytes[first_envelope + 8], &impossible_length, sizeof(impossible_length));
  RewriteFileWithValidHeaderCRC(filepath, std::move(bytes));

  std::string gtid;
  Config loaded_config;
  Index live_index;
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("bytes remaining"), std::string::npos);
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  CleanupFile(filepath);
}

TEST(DumpFormatV2Test, V1AllSectionLengthsAreCheckedAgainstBytesRemainingBeforeRestore) {
  const auto base_filepath = TempFilePath("v1_section_bounds_base");
  ScopedCleanup base_cleanup(base_filepath);
  WriteTestV1Dump(base_filepath);
  const auto base_bytes = ReadFileBytes(base_filepath);
  const auto offsets = LocateV1SectionLengths(base_bytes);

  struct LengthField {
    const char* name;
    size_t offset;
    size_t width;
  };
  const std::array<LengthField, 5> fields{{
      {"config", offsets.config, sizeof(uint32_t)},
      {"statistics", offsets.statistics, sizeof(uint32_t)},
      {"table_statistics", offsets.table_statistics, sizeof(uint32_t)},
      {"index", offsets.index, sizeof(uint64_t)},
      {"document_store", offsets.document_store, sizeof(uint64_t)},
  }};

  for (const auto& field : fields) {
    const auto filepath = TempFilePath(std::string("v1_section_bounds_") + field.name);
    ScopedCleanup cleanup(filepath);
    auto bytes = base_bytes;
    const uint64_t impossible_length = static_cast<uint64_t>(bytes.size()) + 1024;
    if (field.width == sizeof(uint32_t)) {
      const auto length = static_cast<uint32_t>(impossible_length);
      std::memcpy(&bytes[field.offset], &length, sizeof(length));
    } else {
      std::memcpy(&bytes[field.offset], &impossible_length, sizeof(impossible_length));
    }
    RewriteV1FileCrc(bytes);
    WriteFileBytes(filepath, bytes);

    std::string gtid = "unchanged";
    Config loaded_config;
    Index live_index;
    live_index.AddDocument(1, "live text");
    DocumentStore live_store;
    ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{
        {"articles", {&live_index, &live_store}}};

    auto result = ReadDump(filepath, gtid, loaded_config, contexts);
    ASSERT_FALSE(result.has_value()) << field.name;
    EXPECT_NE(result.error().message().find("bytes remaining"), std::string::npos)
        << field.name << ": " << result.error().message();
    EXPECT_EQ(gtid, "unchanged") << field.name;
    EXPECT_TRUE(live_store.GetDocId("live").has_value()) << field.name;
    EXPECT_FALSE(live_store.GetDocId("dump").has_value()) << field.name;
  }
}

TEST(DumpFormatV2Test, V1DispatchAppliesConfiguredRestoreLimitsBeforeLiveReplacement) {
  const auto filepath = TempFilePath("v1_restore_limits");
  ScopedCleanup cleanup(filepath);
  WriteTestV1Dump(filepath);

  std::string gtid = "unchanged";
  Config loaded_config;
  Index live_index;
  live_index.AddDocument(1, "live text");
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{1, 1};

  auto result = ReadDump(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("configured restore section limit"), std::string::npos);
  EXPECT_EQ(gtid, "unchanged");
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  EXPECT_FALSE(live_store.GetDocId("dump").has_value());
}

TEST(DumpFormatV2Test, HugeInnerLengthFailsBeforeAllocationAndPreservesLiveStore) {
  const auto filepath = TempFilePath("huge_inner_length");
  CleanupFile(filepath);
  std::ostringstream malformed;
  ASSERT_TRUE(dump_v1::internal::WriteString(malformed, "articles"));
  ASSERT_TRUE(WriteBinary(malformed, uint32_t{0}));
  ASSERT_TRUE(WriteBinary(malformed, std::numeric_limits<uint64_t>::max()));
  WriteManualV2Dump(filepath, MakeTestConfig(), {malformed.str()});

  std::string gtid;
  Config loaded_config;
  Index live_index;
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Index length exceeds"), std::string::npos);
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  CleanupFile(filepath);
}

TEST(DumpFormatV2Test, DuplicateTableSectionIsRejectedWithoutApplyingEitherReplacement) {
  const auto filepath = TempFilePath("duplicate_table_section");
  CleanupFile(filepath);
  Index source_index;
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("dump", {}, "dump text"));
  const std::string table_section =
      BuildTableSectionData("articles", SerializeIndex(source_index), SerializeDocStore(source_store));
  WriteManualV2Dump(filepath, MakeTestConfig(), {table_section, table_section});

  std::string gtid;
  Config loaded_config;
  Index live_index;
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("duplicate table section"), std::string::npos);
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  EXPECT_FALSE(live_store.GetDocId("dump").has_value());
  CleanupFile(filepath);
}

TEST(DumpFormatV2Test, ConfiguredSectionAndMemoryLimitsRejectBeforeLiveReplacement) {
  const auto filepath = TempFilePath("restore_limits");
  CleanupFile(filepath);
  Index source_index;
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("dump", {}, "dump text"));
  WriteManualV2Dump(filepath, MakeTestConfig(),
                    {BuildTableSectionData("articles", SerializeIndex(source_index), SerializeDocStore(source_store))});

  std::string gtid;
  Config loaded_config;
  Index live_index;
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{1, 1};
  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  CleanupFile(filepath);
}

TEST(DumpFormatV2Test, RestoreMaterializationBudgetScalesEncodedLengthOverflowSafely) {
  auto boundary = dump_internal::ValidateRestoreMaterializationBudget(
      /*staged_memory_bytes=*/100, /*encoded_length=*/200, /*memory_budget_bytes=*/700, "Index data", "V2",
      /*materialization_factor=*/3);
  EXPECT_TRUE(boundary.has_value());

  auto above_boundary = dump_internal::ValidateRestoreMaterializationBudget(
      /*staged_memory_bytes=*/101, /*encoded_length=*/200, /*memory_budget_bytes=*/700, "Index data", "V2",
      /*materialization_factor=*/3);
  ASSERT_FALSE(above_boundary.has_value());
  EXPECT_NE(above_boundary.error().message().find("materialization estimate"), std::string::npos);
  EXPECT_NE(above_boundary.error().message().find("dump.restore_memory_budget_mb"), std::string::npos);

  auto huge_length = dump_internal::ValidateRestoreMaterializationBudget(
      /*staged_memory_bytes=*/0, std::numeric_limits<uint64_t>::max(), std::numeric_limits<uint64_t>::max(),
      "Index data", "V1", /*materialization_factor=*/3);
  ASSERT_FALSE(huge_length.has_value());
  EXPECT_NE(huge_length.error().message().find("V1"), std::string::npos);

  // A larger factor refuses an encoded length the smaller one admits.
  auto tighter = dump_internal::ValidateRestoreMaterializationBudget(
      /*staged_memory_bytes=*/100, /*encoded_length=*/200, /*memory_budget_bytes=*/700, "Document data", "V2",
      /*materialization_factor=*/4);
  ASSERT_FALSE(tighter.has_value());
  EXPECT_NE(tighter.error().message().find("Document data"), std::string::npos);
}

TEST(DumpFormatV2Test, V2RejectsIndexMaterializationEstimateBeforeLiveReplacement) {
  const auto filepath = TempFilePath("v2_index_materialization_budget");
  ScopedCleanup cleanup(filepath);

  Index source_index;
  for (uint32_t doc_id = 1; doc_id <= 128; ++doc_id) {
    source_index.AddDocument(doc_id, "unique index text " + std::to_string(doc_id));
  }
  DocumentStore source_store;
  const std::string index_data = SerializeIndex(source_index);
  const std::string table_section = BuildTableSectionData("articles", index_data, SerializeDocStore(source_store));
  const uint64_t budget = static_cast<uint64_t>(index_data.size()) * 3 - 1;
  ASSERT_LT(table_section.size(), budget);
  WriteManualV2Dump(filepath, MakeTestConfig(), {table_section});

  std::string gtid = "unchanged";
  Config loaded_config;
  Index live_index;
  live_index.AddDocument(1, "live text");
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{budget, budget};

  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("materialization estimate"), std::string::npos) << result.error().message();
  EXPECT_EQ(gtid, "unchanged");
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
}

TEST(DumpFormatV2Test, DocumentSectionFloorScalesWithDocumentCount) {
  EXPECT_EQ(dump_internal::EstimateDocumentSectionResidentFloor(0), 0U);
  EXPECT_EQ(dump_internal::EstimateDocumentSectionResidentFloor(4),
            4 * dump_internal::kMinimumResidentBytesPerDocument);

  // A count that cannot be multiplied out saturates rather than wrapping.
  EXPECT_EQ(dump_internal::EstimateDocumentSectionResidentFloor(std::numeric_limits<uint64_t>::max()),
            std::numeric_limits<uint64_t>::max());
}

TEST(DumpFormatV2Test, DocumentDecoderStopsWhereTheBudgetRunsOut) {
  DocumentStore source;
  const std::string text(64 * 1024, 't');
  for (uint32_t doc = 0; doc < 64; ++doc) {
    ASSERT_TRUE(source.AddDocument(std::to_string(doc), {}, text, text));
  }
  const std::string payload = SerializeDocStore(source);
  std::istringstream stream(payload);
  DocumentStore live;
  ASSERT_TRUE(live.AddDocument("live"));

  const auto result = live.LoadFromStream(stream, nullptr, 1024 * 1024);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_LT(static_cast<uint64_t>(stream.tellg()), 2U * 1024 * 1024);
  EXPECT_EQ(live.Size(), 1U);
}

TEST(DumpFormatV2Test, DocumentDecoderChargesEveryDistinctFilterName) {
  DocumentStore source;
  for (uint32_t doc = 0; doc < 2048; ++doc) {
    const std::string name = std::to_string(doc) + std::string(1000, 'x');
    ASSERT_TRUE(source.AddDocument(std::to_string(doc), {{name, static_cast<int64_t>(1)}}));
  }
  std::istringstream stream(SerializeDocStore(source));
  DocumentStore live;

  const auto result = live.LoadFromStream(stream, nullptr, 1024 * 1024);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
}

TEST(DumpFormatV2Test, DocumentSectionHeaderRejectsOversizedGtidLengthBeforeAllocating) {
  const uint32_t gtid_length = dump_format_limits::docstore::kMaxGtidLength + 1;
  std::string payload(16, '\0');
  const uint32_t le_length = mygramdb::utils::ToLittleEndian(gtid_length);
  std::memcpy(payload.data() + 12, &le_length, sizeof(le_length));
  // Enough trailing bytes that the section-length bound alone would accept the length.
  payload.append(gtid_length + 8, 'g');

  std::istringstream stream(payload);
  dump_internal::DocumentSectionHeader header;
  auto result = dump_internal::ReadDocumentSectionHeader(stream, payload.size(), header);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().message().find("GTID length exceeds maximum"), std::string::npos);
}

TEST(DumpFormatV2Test, V2RefusesDocumentSectionThatCannotFitBeforeDecoding) {
  const auto filepath = TempFilePath("v2_document_budget");
  ScopedCleanup cleanup(filepath);

  Index source_index;
  source_index.AddDocument(1, "text");
  DocumentStore source_store;
  for (uint32_t doc = 0; doc < 4096; ++doc) {
    ASSERT_TRUE(source_store.AddDocument(std::to_string(doc)));
  }
  const std::string index_data = SerializeIndex(source_index);
  const std::string doc_data = SerializeDocStore(source_store);
  const std::string table_section = BuildTableSectionData("articles", index_data, doc_data);
  WriteManualV2Dump(filepath, MakeTestConfig(), {table_section});

  const uint64_t floor_bytes = dump_internal::EstimateDocumentSectionResidentFloor(4096);
  ASSERT_GT(floor_bytes, 0U);
  // Room for the whole encoded file, but not for what the documents decode into.
  const uint64_t budget = floor_bytes - 1;
  ASSERT_GT(budget, table_section.size());

  std::string gtid = "unchanged";
  Config loaded_config;
  Index live_index;
  live_index.AddDocument(1, "live text");
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{budget, budget};

  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_NE(result.error().message().find("Document data"), std::string::npos) << result.error().message();
  EXPECT_NE(result.error().message().find("dump.restore_memory_budget_mb"), std::string::npos)
      << result.error().message();
  EXPECT_EQ(gtid, "unchanged");
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  EXPECT_EQ(live_store.Size(), 1U);
}

TEST(DumpFormatV2Test, V2AdmitsDocumentSectionThatFitsUnderTheSameGuard) {
  const auto filepath = TempFilePath("v2_document_budget_fits");
  ScopedCleanup cleanup(filepath);

  Index source_index;
  source_index.AddDocument(1, "text");
  DocumentStore source_store;
  for (uint32_t doc = 0; doc < 4096; ++doc) {
    ASSERT_TRUE(source_store.AddDocument(std::to_string(doc)));
  }
  const std::string index_data = SerializeIndex(source_index);
  const std::string doc_data = SerializeDocStore(source_store);
  WriteManualV2Dump(filepath, MakeTestConfig(), {BuildTableSectionData("articles", index_data, doc_data)});

  std::string gtid;
  Config loaded_config;
  Index live_index;
  DocumentStore live_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{64ULL * 1024 * 1024, 64ULL * 1024 * 1024};

  auto result = ReadDumpV2(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_TRUE(result.has_value()) << result.error().message();
  EXPECT_EQ(live_store.Size(), 4096U);
  EXPECT_TRUE(live_store.GetDocId("0").has_value());
  EXPECT_TRUE(live_store.GetDocId("4095").has_value());
}

/// A store whose filter names, repeated per document in the encoding, dwarf what it holds in memory.
void AddDocumentsWithLongFilterNames(DocumentStore& store) {
  mygramdb::storage::FilterMap filters;
  for (int column = 0; column < 64; ++column) {
    filters.emplace("column_" + std::to_string(column) + std::string(1000, 'x'), static_cast<int64_t>(1));
  }
  for (uint32_t doc = 0; doc < 256; ++doc) {
    ASSERT_TRUE(store.AddDocument(std::to_string(doc), filters));
  }
}

TEST(DumpFormatV2Test, SaveAdmitsLongFilterNamesTheStoreHoldsOnce) {
  const auto filepath = TempFilePath("save_long_filter_names");
  ScopedCleanup cleanup(filepath);
  Index index;
  ASSERT_TRUE(index.AddDocument(1, "text"));
  DocumentStore store;
  AddDocumentsWithLongFilterNames(store);
  const uint64_t budget = 2 * (index.MemoryUsage() + store.MemoryUsage());
  ASSERT_GT(SerializeDocStore(store).size(), budget);
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &store}}};

  const auto result = WriteDumpV2(filepath, "", MakeTestConfig(), contexts, nullptr, nullptr, {},
                                  RestoreLimits{budget, 1024ULL * 1024 * 1024});
  EXPECT_TRUE(result.has_value()) << result.error().message();
}

TEST(DumpFormatV2Test, LoadAdmitsLongFilterNamesTheStoreHoldsOnce) {
  Index source_index;
  ASSERT_TRUE(source_index.AddDocument(1, "text"));
  DocumentStore source_store;
  AddDocumentsWithLongFilterNames(source_store);
  const uint64_t budget = 2 * (source_index.MemoryUsage() + source_store.MemoryUsage());
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};

  for (const bool v1 : {true, false}) {
    SCOPED_TRACE(v1 ? "V1" : "V2");
    const auto filepath = TempFilePath("load_long_filter_names");
    ScopedCleanup cleanup(filepath);
    ASSERT_TRUE(v1 ? dump_v1::WriteDumpV1(filepath, "", MakeTestConfig(), source_contexts)
                   : WriteDumpV2(filepath, "", MakeTestConfig(), source_contexts));
    std::string gtid;
    Config loaded_config;
    Index live_index;
    DocumentStore live_store;
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{
        {"articles", {&live_index, &live_store}}};
    const auto result = ReadDump(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {},
                                 RestoreLimits{budget, 1024ULL * 1024 * 1024});
    ASSERT_TRUE(result.has_value()) << result.error().message();
    EXPECT_EQ(live_store.Size(), 256U);
    EXPECT_EQ(live_store.GetDocument(256)->filters, source_store.GetDocument(256)->filters);
  }
}

TEST(DumpFormatV2Test, TextAboveTheRestoreBudgetIsRefusedWithoutTouchingLiveTables) {
  Index source_index;
  ASSERT_TRUE(source_index.AddDocument(1, "text"));
  DocumentStore source_store;
  const std::string text(64 * 1024, 't');
  for (uint32_t doc = 0; doc < 64; ++doc) {
    ASSERT_TRUE(source_store.AddDocument(std::to_string(doc), {}, text, text));
  }
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  constexpr uint64_t kBudget = 1024 * 1024;

  for (const bool v1 : {true, false}) {
    SCOPED_TRACE(v1 ? "V1" : "V2");
    const auto filepath = TempFilePath("text_above_budget");
    ScopedCleanup cleanup(filepath);
    ASSERT_TRUE(v1 ? dump_v1::WriteDumpV1(filepath, "", MakeTestConfig(), source_contexts)
                   : WriteDumpV2(filepath, "", MakeTestConfig(), source_contexts));
    std::string gtid = "unchanged";
    Config loaded_config;
    Index live_index;
    ASSERT_TRUE(live_index.AddDocument(1, "live text"));
    DocumentStore live_store;
    ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{
        {"articles", {&live_index, &live_store}}};
    const auto result = ReadDump(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {},
                                 RestoreLimits{kBudget, 1024ULL * 1024 * 1024});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
    EXPECT_NE(result.error().message().find("dump.restore_memory_budget_mb"), std::string::npos)
        << result.error().message();
    EXPECT_EQ(gtid, "unchanged");
    EXPECT_EQ(live_store.Size(), 1U);
    EXPECT_TRUE(live_store.GetDocId("live").has_value());
    EXPECT_EQ(live_index.Count("li"), 1U);
  }
}

TEST(DumpFormatV2Test, V1RefusesDocumentSectionThatCannotFitBeforeDecoding) {
  const auto filepath = TempFilePath("v1_document_budget");
  ScopedCleanup cleanup(filepath);

  Index source_index;
  source_index.AddDocument(1, "text");
  DocumentStore source_store;
  for (uint32_t doc = 0; doc < 4096; ++doc) {
    ASSERT_TRUE(source_store.AddDocument(std::to_string(doc)));
  }
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "GTID:v1", MakeTestConfig(), source_contexts).has_value());

  const auto dump_bytes = ReadFileBytes(filepath);
  const uint64_t budget = dump_internal::EstimateDocumentSectionResidentFloor(4096) - 1;
  ASSERT_GT(budget, dump_bytes.size());

  std::string gtid = "unchanged";
  Config loaded_config;
  Index live_index;
  live_index.AddDocument(1, "live text");
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{budget, budget};

  auto result = dump_v1::ReadDumpV1(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpReadError);
  EXPECT_NE(result.error().message().find("Document data"), std::string::npos) << result.error().message();
  EXPECT_EQ(gtid, "unchanged");
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
  EXPECT_EQ(live_store.Size(), 1U);
}

TEST(DumpFormatV2Test, V1RejectsIndexMaterializationEstimateBeforeLiveReplacement) {
  const auto filepath = TempFilePath("v1_index_materialization_budget");
  ScopedCleanup cleanup(filepath);

  Index source_index;
  for (uint32_t doc_id = 1; doc_id <= 128; ++doc_id) {
    source_index.AddDocument(doc_id, "unique index text " + std::to_string(doc_id));
  }
  DocumentStore source_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  ASSERT_TRUE(dump_v1::WriteDumpV1(filepath, "GTID:v1", MakeTestConfig(), source_contexts).has_value());

  const auto dump_bytes = ReadFileBytes(filepath);
  const auto offsets = LocateV1SectionLengths(dump_bytes);
  uint64_t index_length = 0;
  std::memcpy(&index_length, dump_bytes.data() + offsets.index, sizeof(index_length));
  const uint64_t budget = index_length * 3 - 1;

  std::string gtid = "unchanged";
  Config loaded_config;
  Index live_index;
  live_index.AddDocument(1, "live text");
  DocumentStore live_store;
  ASSERT_TRUE(live_store.AddDocument("live", {}, "live text"));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&live_index, &live_store}}};
  const RestoreLimits limits{budget, budget};

  auto result = dump_v1::ReadDumpV1(filepath, gtid, loaded_config, contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("materialization estimate"), std::string::npos) << result.error().message();
  EXPECT_EQ(gtid, "unchanged");
  EXPECT_TRUE(live_store.GetDocId("live").has_value());
}

TEST(DumpFormatV2Test, DuplicateSingletonSectionsAreRejected) {
  std::ostringstream config_data;
  ASSERT_TRUE(dump_v1::SerializeConfig(config_data, MakeTestConfig()));
  std::ostringstream compatibility_data;
  ASSERT_TRUE(dump_v1::SerializeCompatibilityMetadata(compatibility_data, MakeTestConfig()));
  std::ostringstream statistics_data;
  ASSERT_TRUE(dump_v1::SerializeStatistics(statistics_data, DumpStatistics{}));

  for (const auto duplicate_type : {dump_format::SectionType::kConfig, dump_format::SectionType::kCompatibilityMetadata,
                                    dump_format::SectionType::kStatistics}) {
    std::string suffix;
    switch (duplicate_type) {
      case dump_format::SectionType::kConfig:
        suffix = "duplicate_config";
        break;
      case dump_format::SectionType::kCompatibilityMetadata:
        suffix = "duplicate_compatibility_metadata";
        break;
      case dump_format::SectionType::kStatistics:
        suffix = "duplicate_statistics";
        break;
      default:
        FAIL() << "unexpected singleton section type";
    }
    const auto filepath = TempFilePath(suffix);
    CleanupFile(filepath);
    std::vector<std::pair<dump_format::SectionType, std::string>> sections;
    sections.emplace_back(dump_format::SectionType::kConfig, config_data.str());
    if (duplicate_type == dump_format::SectionType::kConfig) {
      sections.emplace_back(dump_format::SectionType::kConfig, config_data.str());
    } else if (duplicate_type == dump_format::SectionType::kCompatibilityMetadata) {
      sections.emplace_back(dump_format::SectionType::kCompatibilityMetadata, compatibility_data.str());
      sections.emplace_back(dump_format::SectionType::kCompatibilityMetadata, compatibility_data.str());
    } else {
      sections.emplace_back(dump_format::SectionType::kStatistics, statistics_data.str());
      sections.emplace_back(dump_format::SectionType::kStatistics, statistics_data.str());
    }
    WriteCustomV2Dump(filepath, sections);
    std::string gtid;
    Config loaded;
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
    auto result = ReadDumpV2(filepath, gtid, loaded, contexts);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error().message().find("duplicate"), std::string::npos);
    CleanupFile(filepath);
  }
}

TEST(DumpFormatV2Test, LargeRestoreStaysWithinConfiguredStagingBudget) {
  const auto filepath = TempFilePath("large_restore_budget");
  CleanupFile(filepath);
  Index source_index;
  DocumentStore source_store;
  const std::string text(128, 'x');
  constexpr uint32_t kDocumentCount = 100000;
  for (uint32_t i = 0; i < kDocumentCount; ++i) {
    ASSERT_TRUE(source_store.AddDocument("pk-" + std::to_string(i), {}, text));
  }
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  ASSERT_TRUE(WriteDumpV2(filepath, "", MakeTestConfig(), source_contexts));

  std::string gtid;
  Config loaded_config;
  Index loaded_index;
  DocumentStore loaded_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> loaded_contexts{
      {"articles", {&loaded_index, &loaded_store}}};
  constexpr uint64_t kBudget = 256ULL * 1024 * 1024;
  const RestoreLimits limits{kBudget, kBudget};
  auto result = ReadDumpV2(filepath, gtid, loaded_config, loaded_contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_TRUE(result.has_value()) << result.error().message();
  EXPECT_EQ(loaded_store.Size(), kDocumentCount);
  EXPECT_LT(loaded_store.MemoryUsage() + loaded_index.MemoryUsage(), kBudget);
  CleanupFile(filepath);
}

TEST(DumpFormatV2Test, V1RejectsMetadataSectionsAboveTheirCeilingBeforeAllocation) {
  const auto base_filepath = TempFilePath("v1_metadata_ceiling_base");
  ScopedCleanup base_cleanup(base_filepath);
  WriteTestV1Dump(base_filepath);
  const auto base_bytes = ReadFileBytes(base_filepath);
  const auto offsets = LocateV1SectionLengths(base_bytes);

  struct Ceiling {
    const char* name;
    size_t offset;
    uint32_t limit;
    const char* refusal;
  };
  const std::array<Ceiling, 3> ceilings{{
      {"config", offsets.config, dump_v1::kMaxConfigSectionLength, "Config section too large"},
      {"statistics", offsets.statistics, dump_v1::kMaxStatsSectionLength, "Statistics section exceeds maximum size"},
      {"table_statistics", offsets.table_statistics, dump_v1::kMaxStatsSectionLength,
       "Table statistics section exceeds maximum size"},
  }};
  for (const auto& ceiling : ceilings) {
    // At the limit the length passes its ceiling and is refused for the bytes the file lacks.
    for (const uint32_t excess : {0U, 1U}) {
      SCOPED_TRACE(std::string(ceiling.name) + " limit + " + std::to_string(excess));
      auto bytes = base_bytes;
      const uint32_t length = ceiling.limit + excess;
      std::memcpy(bytes.data() + ceiling.offset, &length, sizeof(length));
      RewriteV1FileCrc(bytes);
      const auto filepath = TempFilePath(std::string("v1_metadata_ceiling_") + ceiling.name);
      ScopedCleanup cleanup(filepath);
      WriteFileBytes(filepath, bytes);

      std::string gtid;
      Config loaded_config;
      Index live_index;
      DocumentStore live_store;
      ASSERT_TRUE(live_store.AddDocument("live", {}, "live"));
      std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{
          {"articles", {&live_index, &live_store}}};
      const auto result = ReadDump(filepath, gtid, loaded_config, contexts);
      ASSERT_FALSE(result.has_value());
      const char* const expected = excess == 0 ? "length exceeds bytes remaining" : ceiling.refusal;
      EXPECT_NE(result.error().message().find(expected), std::string::npos) << result.error().message();
      EXPECT_TRUE(live_store.GetDocId("live").has_value());
    }
  }
}

TEST(DumpFormatV2Test, SaveRejectsLiveDatasetAboveRestoreBudgetWithoutReplacingTarget) {
  const auto filepath = TempFilePath("save_memory_ceiling");
  ScopedCleanup cleanup(filepath);
  const std::string previous_contents = "previous-good-dump";
  WriteFileBytes(filepath, std::vector<char>(previous_contents.begin(), previous_contents.end()));

  Index index;
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("large", {}, std::string(4096, 'x')));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &store}}};
  const RestoreLimits limits{1, 1024 * 1024};
  auto result = WriteDump(filepath, "", MakeTestConfig(), contexts, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("dump.restore_memory_budget_mb"), std::string::npos);
  const auto bytes = ReadFileBytes(filepath);
  EXPECT_EQ(std::string(bytes.begin(), bytes.end()), previous_contents);
}

TEST(DumpFormatV2Test, SaveRejectsEncodedTableAboveSectionCeilingWithoutReplacingTarget) {
  const auto filepath = TempFilePath("save_section_ceiling");
  ScopedCleanup cleanup(filepath);
  const std::string previous_contents = "previous-good-dump";
  WriteFileBytes(filepath, std::vector<char>(previous_contents.begin(), previous_contents.end()));

  Index index;
  DocumentStore store;
  ASSERT_TRUE(store.AddDocument("large", {}, std::string(128 * 1024, 'x')));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &store}}};
  const RestoreLimits limits{16 * 1024 * 1024, 64 * 1024};
  auto result = WriteDump(filepath, "", MakeTestConfig(), contexts, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_NE(result.error().message().find("Table section"), std::string::npos);
  EXPECT_NE(result.error().message().find("dump.restore_max_section_mb"), std::string::npos);
  const auto bytes = ReadFileBytes(filepath);
  EXPECT_EQ(std::string(bytes.begin(), bytes.end()), previous_contents);
}

TEST(DumpFormatV2Test, SaveRejectsConfigSectionAboveRestoreBudgetWithinSectionCeiling) {
  const auto filepath = TempFilePath("save_config_budget");
  ScopedCleanup cleanup(filepath);
  const std::string previous_contents = "previous-good-dump";
  WriteFileBytes(filepath, std::vector<char>(previous_contents.begin(), previous_contents.end()));

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts;
  const RestoreLimits limits{/*memory_budget_bytes=*/16, /*max_section_bytes=*/1024 * 1024};
  auto result = WriteDump(filepath, "GTID:config-budget", MakeTestConfig(), contexts, nullptr, nullptr, {}, limits);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpWriteError);
  EXPECT_NE(result.error().message().find("Config section"), std::string::npos) << result.error().message();
  EXPECT_NE(result.error().message().find("dump.restore_memory_budget_mb"), std::string::npos)
      << result.error().message();
  const auto bytes = ReadFileBytes(filepath);
  EXPECT_EQ(std::string(bytes.begin(), bytes.end()), previous_contents);
}

TEST(DumpFormatV2Test, DumpSavedWithinLimitsRestoresWithTheSameLimits) {
  const auto filepath = TempFilePath("save_restore_same_limits");
  ScopedCleanup cleanup(filepath);
  Index source_index;
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("article", {}, std::string(32 * 1024, 'x')));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  const RestoreLimits limits{8 * 1024 * 1024, 1024 * 1024};
  auto write_result =
      WriteDump(filepath, "GTID:same-limits", MakeTestConfig(), source_contexts, nullptr, nullptr, {}, limits);
  ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

  std::string gtid;
  Config loaded_config;
  Index loaded_index;
  DocumentStore loaded_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> loaded_contexts{
      {"articles", {&loaded_index, &loaded_store}}};
  auto read_result = ReadDump(filepath, gtid, loaded_config, loaded_contexts, nullptr, nullptr, nullptr, {}, limits);
  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();
  EXPECT_EQ(gtid, "GTID:same-limits");
  EXPECT_TRUE(loaded_store.GetDocId("article").has_value());
}

TEST(DumpFormatV2Test, SharedFdStreambufHandlesEveryEightKiBBoundaryForV1AndV2) {
  Index source_index;
  DocumentStore source_store;
  const std::string payload(64 * 1024 + 17, 'z');
  ASSERT_TRUE(source_store.AddDocument("boundary", {}, payload));
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};

  for (const bool write_v1 : {true, false}) {
    const auto filepath = TempFilePath(write_v1 ? "fd_boundary_v1" : "fd_boundary_v2");
    ScopedCleanup cleanup(filepath);
    auto write_result = write_v1 ? dump_v1::WriteDumpV1(filepath, "", MakeTestConfig(), source_contexts)
                                 : WriteDumpV2(filepath, "", MakeTestConfig(), source_contexts);
    ASSERT_TRUE(write_result.has_value()) << write_result.error().message();

    std::string gtid;
    Config loaded_config;
    Index loaded_index;
    DocumentStore loaded_store;
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> loaded_contexts{
        {"articles", {&loaded_index, &loaded_store}}};
    auto read_result = ReadDump(filepath, gtid, loaded_config, loaded_contexts);
    ASSERT_TRUE(read_result.has_value()) << read_result.error().message();
    const auto doc_id = loaded_store.GetDocId("boundary");
    ASSERT_TRUE(doc_id.has_value());
    EXPECT_EQ(loaded_store.GetNormalizedText(*doc_id), std::optional<std::string>(payload));
  }
}

TEST(DumpFormatV2Test, ConfigBoolFieldAcceptsAnyNonZeroByte) {
  const auto filepath = TempFilePath("config_bool_byte");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  cfg.memory.normalize.lower = false;
  Config flipped = cfg;
  flipped.memory.normalize.lower = true;
  const size_t bool_offset = FindSerializedConfigBoolOffset(cfg, flipped);

  Index source_index(2, 1);
  ASSERT_TRUE(source_index.AddDocument(1, "article text"));
  DocumentStore source_store;
  ASSERT_TRUE(source_store.AddDocument("article", {}, "article text").has_value());
  WriteManualV2Dump(filepath, cfg,
                    {BuildTableSectionData("articles", SerializeIndex(source_index), SerializeDocStore(source_store))});

  std::ostringstream config_stream;
  ASSERT_TRUE(dump_v1::SerializeConfig(config_stream, cfg).has_value());
  const std::string config_data = config_stream.str();

  auto file_data = ReadFileBytes(filepath);
  const auto config_start = std::search(file_data.begin(), file_data.end(), config_data.begin(), config_data.end());
  ASSERT_NE(config_start, file_data.end());
  const auto config_offset = static_cast<size_t>(config_start - file_data.begin());

  // A dump produced elsewhere can carry any byte in a bool field. Two is not a
  // value this process would ever write.
  file_data[config_offset + bool_offset] = static_cast<char>(0x02);

  // Section envelope: type(4) + crc32(4) + data_length(8) precede the data.
  const size_t section_crc_offset = config_offset - 16 + 4;
  const auto section_crc = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(&file_data[config_offset]), static_cast<uInt>(config_data.size())));
  std::memcpy(&file_data[section_crc_offset], &section_crc, sizeof(section_crc));
  RewriteFileCrc(file_data);
  WriteFileBytes(filepath, file_data);

  Index loaded_index;
  DocumentStore loaded_store;
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts{
      {"articles", {&loaded_index, &loaded_store}}};
  std::string read_gtid;
  Config read_config;

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);

  ASSERT_TRUE(read_result.has_value()) << read_result.error().message();
  EXPECT_TRUE(read_config.memory.normalize.lower);
}

TEST(DumpFormatV2Test, ConfigBoolFieldSurvivesATruncatedSection) {
  const auto filepath = TempFilePath("config_bool_truncated");
  ScopedCleanup cleanup(filepath);

  Config cfg = MakeTestConfig();
  cfg.memory.normalize.lower = false;
  Config flipped = cfg;
  flipped.memory.normalize.lower = true;
  const size_t bool_offset = FindSerializedConfigBoolOffset(cfg, flipped);

  std::ostringstream config_stream;
  ASSERT_TRUE(dump_v1::SerializeConfig(config_stream, cfg).has_value());
  std::string config_data = config_stream.str();
  // Cut the section one byte into the bool so the read runs out of input while
  // that field is the destination.
  config_data.resize(bool_offset);

  std::ofstream out(filepath, std::ios::binary);
  ASSERT_TRUE(out);
  out.write(dump_format::kMagicNumber.data(), static_cast<std::streamsize>(dump_format::kMagicNumber.size()));
  auto version = static_cast<uint32_t>(dump_format::FormatVersion::V2);
  ASSERT_TRUE(WriteBinary(out, version));
  HeaderV2 header;
  header.header_size = static_cast<uint32_t>(4 + 4 + 8 + 8 + 4 + 4 + 4 + header.gtid.size());
  header.flags = dump_format::flags_v2::kWithCRC;
  header.dump_timestamp = 1700000000;
  header.section_count = 1;
  ASSERT_TRUE(WriteHeaderV2(out, header).has_value());
  ASSERT_TRUE(WriteSectionEnvelope(out, dump_format::SectionType::kConfig, config_data).has_value());
  out.close();

  auto file_data = ReadFileBytes(filepath);
  const auto total_size = static_cast<uint64_t>(file_data.size());
  std::memcpy(&file_data[static_cast<size_t>(kV2HeaderTotalFileSizeOffset)], &total_size, sizeof(total_size));
  RewriteFileCrc(file_data);
  WriteFileBytes(filepath, file_data);

  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> read_contexts;
  std::string read_gtid;
  Config read_config;

  auto read_result = ReadDumpV2(filepath, read_gtid, read_config, read_contexts);

  ASSERT_FALSE(read_result.has_value());
  EXPECT_EQ(mygram::utils::ErrorCode::kStorageDumpReadError, read_result.error().code());
}

TEST(DumpFormatV2Test, BoundedDecodeStreamTracksSectionCrcWithoutASeparatePass) {
  std::string payload(200 * 1024 + 17, '\0');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>(i % 251);
  }
  std::istringstream source(payload);
  mygramdb::storage::dump_internal::BoundedInputStream section(source, payload.size(), true);

  EXPECT_EQ(section.get(), std::char_traits<char>::to_int_type(payload.front()));
  std::vector<char> middle(70 * 1024);
  section.read(middle.data(), static_cast<std::streamsize>(middle.size()));
  ASSERT_EQ(section.gcount(), static_cast<std::streamsize>(middle.size()));
  ASSERT_TRUE(section.Drain());
  EXPECT_EQ(section.Remaining(), 0U);

  const uint32_t expected = static_cast<uint32_t>(
      crc32(0, reinterpret_cast<const Bytef*>(payload.data()), static_cast<uInt>(payload.size())));
  EXPECT_EQ(section.Crc32(), expected);
}

/**
 * @brief DUMP SAVE admits a table only when DUMP LOAD under the same limits restores it.
 *
 * The reader pre-screens an index at three times its encoded length before
 * decoding it, which is stricter than the live memory the table occupies, so a
 * writer checking live memory alone admits dumps the reader then refuses.
 */
TEST(DumpFormatV2Test, SaveAdmitsOnlyWhatLoadRestoresUnderTheSameLimits) {
  Index source_index;
  DocumentStore source_store;
  for (uint32_t doc = 0; doc < 256; ++doc) {
    const std::string text = "unique index text " + std::to_string(doc * 7919);
    auto doc_id = source_store.AddDocument("pk-" + std::to_string(doc), {}, text);
    ASSERT_TRUE(doc_id.has_value());
    source_index.AddDocument(*doc_id, text);
  }
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> source_contexts{
      {"articles", {&source_index, &source_store}}};
  const uint64_t live_memory = source_index.MemoryUsage() + source_store.MemoryUsage();
  const uint64_t index_bytes = SerializeIndex(source_index).size();

  size_t refused_above_live_memory = 0;
  size_t admitted = 0;
  const uint64_t ceiling = std::max(live_memory, index_bytes * 3) * 2;
  for (uint64_t budget = live_memory / 2; budget <= ceiling; budget += std::max<uint64_t>(ceiling / 64, 1)) {
    SCOPED_TRACE("budget=" + std::to_string(budget));
    const auto filepath = TempFilePath("save_load_parity");
    ScopedCleanup cleanup(filepath);
    const RestoreLimits limits{budget, budget};

    auto saved = WriteDump(filepath, "", MakeTestConfig(), source_contexts, nullptr, nullptr, {}, limits);
    if (!saved) {
      EXPECT_EQ(saved.error().code(), mygram::utils::ErrorCode::kStorageDumpWriteError);
      if (budget >= live_memory) {
        ++refused_above_live_memory;
      }
      continue;
    }
    ++admitted;

    std::string gtid;
    Config loaded_config;
    Index loaded_index;
    DocumentStore loaded_store;
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> loaded_contexts{
        {"articles", {&loaded_index, &loaded_store}}};
    auto loaded = ReadDumpV2(filepath, gtid, loaded_config, loaded_contexts, nullptr, nullptr, nullptr, {}, limits);
    ASSERT_TRUE(loaded.has_value()) << "a dump that saved must load: " << loaded.error().message();
    EXPECT_EQ(loaded_store.Size(), 256U);
    // The writer admits by live memory, which holds only while a restore measures no larger.
    EXPECT_LE(loaded_index.MemoryUsage() + loaded_store.MemoryUsage(), live_memory);
  }
  EXPECT_GT(admitted, 0U);
  if (index_bytes * 3 > live_memory) {
    EXPECT_GT(refused_above_live_memory, 0U) << "the index pre-screen must bind before live memory does";
  }
}

TEST(DumpFormatV2Test, SaveRefusesDocumentTheLoaderWouldRejectWithoutReplacingTarget) {
  const auto filepath = TempFilePath("save_oversized_field");
  ScopedCleanup cleanup(filepath);
  const std::string previous_contents = "previous-good-dump";
  WriteFileBytes(filepath, std::vector<char>(previous_contents.begin(), previous_contents.end()));

  Index index;
  DocumentStore store;
  DocumentStoreSerializationTestAccess::SetRawDocument(store, "wide-row",
                                                       {{"category", std::string(64 * 1024 + 1, 's')}}, "text");
  std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{{"articles", {&index, &store}}};

  auto result = WriteDump(filepath, "", MakeTestConfig(), contexts);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageDumpWriteError);
  EXPECT_NE(result.error().message().find("'wide-row'"), std::string::npos) << result.error().message();
  const auto bytes = ReadFileBytes(filepath);
  EXPECT_EQ(std::string(bytes.begin(), bytes.end()), previous_contents);
}
