/**
 * @file dump_format_v1_dispatch_test.cpp
 * @brief Files of dump format V1 read through the entry points of V2
 */

#include <gtest/gtest.h>
#include <zlib.h>

#include <cstring>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "dump_format_v2_test_helpers.h"
#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_format_v2.h"
#include "utils/binary_io.h"

using namespace mygramdb::storage;
using namespace mygramdb::storage::dump_v2;
using namespace mygramdb::storage::dump_v2_test;
using mygram::utils::ReadBinary;
using mygramdb::config::Config;
using mygramdb::index::Index;

namespace {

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

}  // namespace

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

TEST(DumpFormatV2Test, IndexWithOtherTokenizerSettingsIsRefusedAsAVersionMismatchInBothFormats) {
  const Config cfg = MakeTestConfig();
  Index bigram_index(2);
  DocumentStore documents;
  const std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> contexts{
      {"articles", {&bigram_index, &documents}}};

  for (const bool write_v1 : {true, false}) {
    SCOPED_TRACE(write_v1 ? "V1" : "V2");
    const auto filepath = TempFilePath("tokenizer_mismatch");
    ScopedCleanup cleanup(filepath);
    const auto written = write_v1 ? dump_v1::WriteDumpV1(filepath, "GTID:1", cfg, contexts)
                                  : WriteDump(filepath, "GTID:1", cfg, contexts);
    ASSERT_TRUE(written.has_value()) << written.error().message();

    Index trigram_index(3);
    DocumentStore restored;
    std::unordered_map<std::string, std::pair<Index*, DocumentStore*>> targets{
        {"articles", {&trigram_index, &restored}}};
    std::string gtid;
    Config loaded_config;
    const auto result = ReadDump(filepath, gtid, loaded_config, targets);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), mygram::utils::ErrorCode::kStorageVersionMismatch);
    EXPECT_NE(result.error().message().find("ngram_size mismatch"), std::string::npos) << result.error().message();
  }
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
