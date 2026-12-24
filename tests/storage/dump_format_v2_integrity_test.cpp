/**
 * @file dump_format_v2_integrity_test.cpp
 * @brief Size, checksum and section count checks of dump format V2, and dump info
 */

#include <gtest/gtest.h>
#include <zlib.h>

#include <cstring>
#include <fstream>
#include <iterator>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "dump_format_v2_test_helpers.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v2.h"
#include "utils/binary_io.h"

using namespace mygramdb::storage;
using namespace mygramdb::storage::dump_v2;
using namespace mygramdb::storage::dump_v2_test;
using mygram::utils::ReadBinary;
using mygram::utils::WriteBinary;
using mygramdb::config::Config;
using mygramdb::index::Index;

namespace {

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

}  // namespace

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
