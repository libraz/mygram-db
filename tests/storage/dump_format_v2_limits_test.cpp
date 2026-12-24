/**
 * @file dump_format_v2_limits_test.cpp
 * @brief Limits on section lengths and restore memory in dump format V2
 */

#include <gtest/gtest.h>
#include <zlib.h>

#include <cstring>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "document_store_test_access.h"
#include "dump_format_v2_test_helpers.h"
#include "storage/dump_format_internal.h"
#include "storage/dump_format_v1.h"
#include "storage/dump_format_v1_internal.h"
#include "storage/dump_format_v2.h"
#include "utils/binary_io.h"

using namespace mygramdb::storage;
using namespace mygramdb::storage::dump_v2;
using namespace mygramdb::storage::dump_v2_test;
using mygram::utils::WriteBinary;
using mygramdb::config::Config;
using mygramdb::index::Index;

namespace {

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

}  // namespace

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
